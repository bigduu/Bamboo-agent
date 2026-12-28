//! Section-specific credential intents carry only the arguments accepted
//! by that store. The detached owner of the lock also owns publication.
use super::*;
use bamboo_config::{ConfigFacade, CredentialSectionTransactionCommit};

pub(super) enum CredentialEdit {
    Env {
        names: BTreeSet<String>,
        full_replace: bool,
    },
    Notification {
        names: BTreeSet<String>,
        reset_domain: bool,
    },
    Connect(bamboo_config::patch::ConnectSecretIntents),
    Access {
        password: bool,
        devices: BTreeSet<String>,
    },
}

impl CredentialEdit {
    fn target(&self) -> (SectionId, &'static str) {
        match self {
            Self::Env { .. } => (SectionId::Env, "env"),
            Self::Notification { .. } => (SectionId::Notifications, "notification"),
            Self::Connect(_) => (SectionId::Connect, "connect"),
            Self::Access { .. } => (SectionId::AccessControl, "access-control"),
        }
    }

    fn apply(
        &mut self,
        candidate: &mut Config,
        modular: bool,
        update: impl FnOnce(&mut Config) -> Result<(), AppError>,
    ) -> Result<(), AppError> {
        // Full replacement also removes untouched names from the exact base.
        if let Self::Env {
            names,
            full_replace: true,
        } = self
        {
            names.extend(candidate.env_vars.iter().map(|entry| entry.name.clone()));
        }
        update(candidate)?;
        if matches!(self, Self::Connect(_)) || (!modular && matches!(self, Self::Env { .. })) {
            candidate.assign_connect_platform_ids();
        }
        Ok(())
    }

    fn commit(
        &self,
        dir: &Path,
        config: &mut Config,
        revision: u64,
        facade: &ConfigFacade,
    ) -> Result<CredentialSectionTransactionCommit, ConfigStoreError> {
        use bamboo_config::{
            persist_access_control_credential_transaction_at_revision_with_adoption as access,
            persist_connect_credential_transaction_at_revision_with_adoption as connect,
            persist_env_var_credential_transaction_at_revision_with_adoption as env,
            persist_notification_credential_transaction_at_revision_with_reset_and_adoption as notification,
        };
        match self {
            Self::Env { names, .. } => env(dir, config, names, revision, facade),
            Self::Notification {
                names,
                reset_domain,
            } => notification(dir, config, names, *reset_domain, revision, facade),
            Self::Connect(intents) => connect(dir, config, intents, revision, facade),
            Self::Access { password, devices } => {
                access(dir, config, *password, devices, revision, facade)
            }
        }
    }

    fn commit_without_facade(
        &self,
        dir: &Path,
        config: &mut Config,
        revision: u64,
    ) -> Result<u64, ConfigStoreError> {
        match self {
            Self::Env { names, .. } => {
                bamboo_config::persist_env_var_credential_transaction_at_revision(
                    dir, config, names, revision,
                )
            }
            Self::Notification {
                names,
                reset_domain,
            } => bamboo_config::persist_notification_credential_transaction_at_revision_with_reset(
                dir,
                config,
                names,
                *reset_domain,
                revision,
            ),
            Self::Connect(intents) => {
                bamboo_config::persist_connect_credential_transaction_at_revision(
                    dir, config, intents, revision,
                )
            }
            Self::Access { password, devices } => {
                bamboo_config::persist_access_control_credential_transaction_at_revision(
                    dir, config, *password, devices, revision,
                )
            }
        }
    }
}

type PublishedSection = (
    Config,
    u64,
    bamboo_config::CredentialSectionRuntimeMetadata,
    Option<bamboo_config::SectionEnvelope<Value>>,
);

impl AppState {
    pub(super) async fn edit_credentials(
        &self,
        expected_revision: u64,
        mut edit: CredentialEdit,
        update: impl FnOnce(&mut Config) -> Result<(), AppError> + Send + 'static,
    ) -> Result<PublishedSection, AppError> {
        let (id, label) = edit.target();
        let task_error = move |error: tokio::task::JoinError| {
            AppError::InternalError(anyhow::anyhow!(
                "{label} credential transaction task failed: {error}"
            ))
        };
        let config_io_lock = self.config_io_lock.clone();
        let config = self.config.clone();
        let app_data_dir = self.app_data_dir.clone();
        let account_sink = self.account_sink.clone();
        let config_facade = self.config_facade.clone();
        let config_application = self.config_application.clone();
        let transaction = tokio::spawn(async move {
            let _io = config_io_lock.lock().await;
            let live_base = {
                let current = config.read().await;
                reject_if_recovery_pending(&current)?;
                current.clone()
            };
            let mut candidate = live_base.clone();
            if config_facade.is_some() {
                install_exact_credential_section_mutation_base(
                    app_data_dir.clone(),
                    id,
                    expected_revision,
                    &mut candidate,
                )
                .await?;
            }

            edit.apply(&mut candidate, config_facade.is_some(), update)?;
            let dir = app_data_dir.clone();
            let (candidate, revision, commit) = tokio::task::spawn_blocking(move || {
                if let Some(facade) = config_facade {
                    let commit = edit.commit(&dir, &mut candidate, expected_revision, &facade)?;
                    #[cfg(test)]
                    if id == SectionId::Env {
                        run_credential_after_commit_before_live_test_hook(&dir, id);
                    }
                    Ok::<_, ConfigStoreError>((candidate, commit.revision, Some(commit)))
                } else {
                    let revision =
                        edit.commit_without_facade(&dir, &mut candidate, expected_revision)?;
                    Ok((load_committed_effective_config(&dir)?, revision, None))
                }
            })
            .await
            .map_err(task_error)?
            .map_err(map_exact_credential_store_error)?;
            let (published, metadata, section, events) = match commit {
                Some(commit) => {
                    // Adopt the exact committed section on the prior live base.
                    // Unrelated candidate edits must not leak into the process.
                    let mut published = live_base;
                    let installed = install_credential_section_commit(
                        commit,
                        &mut published,
                        &config_application,
                        id,
                    )
                    .map_err(|error| {
                        AppError::InternalError(anyhow::anyhow!(
                            "{label} process adoption failed: {error}"
                        ))
                    })?;
                    (
                        published,
                        installed.metadata,
                        Some(installed.section),
                        installed.events,
                    )
                }
                None => {
                    let metadata =
                        read_credential_runtime_metadata(&app_data_dir).map_err(|error| {
                            AppError::InternalError(anyhow::anyhow!(
                                "{label} credential status unavailable after commit: {error}"
                            ))
                        })?;
                    (candidate, metadata, None, Vec::new())
                }
            };
            if id == SectionId::Env {
                published.publish_env_vars();
            }
            *config.write().await = published.clone();
            publish_exact_facade_events(&account_sink, &events).await?;
            Ok::<_, AppError>((published, revision, metadata, section))
        });
        transaction.await.map_err(task_error)?
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_full_replacement_includes_the_pre_edit_environment_names() {
        for full_replace in [false, true] {
            let mut config = Config::default();
            config.env_vars = vec![serde_json::from_value(
                serde_json::json!({"name":"OLD","value":"data","secret":false}),
            )
            .unwrap()];
            let mut edit = CredentialEdit::Env {
                names: BTreeSet::from(["NEW".to_string()]),
                full_replace,
            };
            edit.apply(&mut config, true, |config| {
                config.env_vars.clear();
                Ok(())
            })
            .unwrap();
            let CredentialEdit::Env { names, .. } = edit else {
                unreachable!()
            };
            assert!(names.contains("NEW"));
            assert_eq!(names.contains("OLD"), full_replace);
        }
    }
}
