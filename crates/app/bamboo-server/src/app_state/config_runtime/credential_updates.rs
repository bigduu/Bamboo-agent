use super::*;

type PublishedCredentialSection = (
    Config,
    u64,
    bamboo_config::CredentialSectionRuntimeMetadata,
    Option<bamboo_config::SectionEnvelope<Value>>,
);

enum CredentialUpdate {
    Env {
        intents: BTreeSet<String>,
        full_replace: bool,
    },
    Notifications {
        intents: BTreeSet<String>,
        reset_domain: bool,
    },
    Connect(bamboo_config::patch::ConnectSecretIntents),
    AccessControl {
        password_intent: bool,
        device_intents: BTreeSet<String>,
    },
}

impl CredentialUpdate {
    fn section(&self) -> (SectionId, &'static str) {
        match self {
            Self::Env { .. } => (SectionId::Env, "env"),
            Self::Notifications { .. } => (SectionId::Notifications, "notification"),
            Self::Connect(_) => (SectionId::Connect, "connect"),
            Self::AccessControl { .. } => (SectionId::AccessControl, "access-control"),
        }
    }

    fn persist_with_adoption(
        self,
        dir: &Path,
        config: &mut Config,
        revision: u64,
        facade: &bamboo_config::ConfigFacade,
    ) -> Result<bamboo_config::CredentialSectionTransactionCommit, ConfigStoreError> {
        match self {
            Self::Env { intents, .. } =>
                bamboo_config::persist_env_var_credential_transaction_at_revision_with_adoption(
                    dir, config, &intents, revision, facade,
                ),
            Self::Notifications { intents, reset_domain } =>
                bamboo_config::persist_notification_credential_transaction_at_revision_with_reset_and_adoption(
                    dir, config, &intents, reset_domain, revision, facade,
                ),
            Self::Connect(intents) =>
                bamboo_config::persist_connect_credential_transaction_at_revision_with_adoption(
                    dir, config, &intents, revision, facade,
                ),
            Self::AccessControl { password_intent, device_intents } =>
                bamboo_config::persist_access_control_credential_transaction_at_revision_with_adoption(
                    dir, config, password_intent, &device_intents, revision, facade,
                ),
        }
    }

    fn persist(
        self,
        dir: &Path,
        config: &mut Config,
        revision: u64,
    ) -> Result<u64, ConfigStoreError> {
        match self {
            Self::Env { intents, .. } => {
                bamboo_config::persist_env_var_credential_transaction_at_revision(
                    dir, config, &intents, revision,
                )
            }
            Self::Notifications {
                intents,
                reset_domain,
            } => bamboo_config::persist_notification_credential_transaction_at_revision_with_reset(
                dir,
                config,
                &intents,
                reset_domain,
                revision,
            ),
            Self::Connect(intents) => {
                bamboo_config::persist_connect_credential_transaction_at_revision(
                    dir, config, &intents, revision,
                )
            }
            Self::AccessControl {
                password_intent,
                device_intents,
            } => bamboo_config::persist_access_control_credential_transaction_at_revision(
                dir,
                config,
                password_intent,
                &device_intents,
                revision,
            ),
        }
    }
}

impl AppState {
    /// Update environment variables and their credentials in one recoverable transaction.
    pub async fn update_env_var_credentials<F>(
        &self,
        expected_revision: u64,
        env_intents: BTreeSet<String>,
        full_replace: bool,
        update: F,
    ) -> Result<PublishedCredentialSection, AppError>
    where
        F: FnOnce(&mut Config) -> Result<(), AppError> + Send + 'static,
    {
        self.update_credential_section(
            expected_revision,
            CredentialUpdate::Env {
                intents: env_intents,
                full_replace,
            },
            update,
        )
        .await
    }

    /// Update notification settings and ntfy/Bark credentials together.
    pub async fn update_notification_credentials<F>(
        &self,
        expected_revision: u64,
        secret_intents: BTreeSet<String>,
        reset_domain: bool,
        update: F,
    ) -> Result<PublishedCredentialSection, AppError>
    where
        F: FnOnce(&mut Config) -> Result<(), AppError> + Send + 'static,
    {
        self.update_credential_section(
            expected_revision,
            CredentialUpdate::Notifications {
                intents: secret_intents,
                reset_domain,
            },
            update,
        )
        .await
    }

    /// Replace Connect settings and only the explicitly touched platform credentials.
    pub async fn update_connect_credentials<F>(
        &self,
        expected_revision: u64,
        secret_intents: bamboo_config::patch::ConnectSecretIntents,
        update: F,
    ) -> Result<PublishedCredentialSection, AppError>
    where
        F: FnOnce(&mut Config) -> Result<(), AppError> + Send + 'static,
    {
        self.update_credential_section(
            expected_revision,
            CredentialUpdate::Connect(secret_intents),
            update,
        )
        .await
    }

    /// Update access-control settings and verifier records together.
    pub async fn update_access_control_credentials<F>(
        &self,
        expected_revision: u64,
        password_intent: bool,
        device_intents: BTreeSet<String>,
        update: F,
    ) -> Result<PublishedCredentialSection, AppError>
    where
        F: FnOnce(&mut Config) -> Result<(), AppError> + Send + 'static,
    {
        self.update_credential_section(
            expected_revision,
            CredentialUpdate::AccessControl {
                password_intent,
                device_intents,
            },
            update,
        )
        .await
    }

    async fn update_credential_section<F>(
        &self,
        expected_revision: u64,
        mut mutation: CredentialUpdate,
        update: F,
    ) -> Result<PublishedCredentialSection, AppError>
    where
        F: FnOnce(&mut Config) -> Result<(), AppError> + Send + 'static,
    {
        let (section, label) = mutation.section();
        let task_failed = move |error: tokio::task::JoinError| {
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

        // Keep the IO lock through live publication even if the request is cancelled.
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
                    section,
                    expected_revision,
                    &mut candidate,
                )
                .await?;
            }

            if let CredentialUpdate::Env {
                intents,
                full_replace: true,
            } = &mut mutation
            {
                intents.extend(candidate.env_vars.iter().map(|entry| entry.name.clone()));
            }
            update(&mut candidate)?;
            if section == SectionId::Connect
                || (section == SectionId::Env && config_facade.is_none())
            {
                candidate.assign_connect_platform_ids();
            }

            let transaction_dir = app_data_dir.clone();
            let commit_facade = config_facade.clone();
            let (candidate, revision, commit) = tokio::task::spawn_blocking(move || {
                if let Some(facade) = commit_facade {
                    let commit = mutation.persist_with_adoption(
                        &transaction_dir,
                        &mut candidate,
                        expected_revision,
                        &facade,
                    )?;
                    #[cfg(test)]
                    if section == SectionId::Env {
                        test_hooks::CREDENTIAL_AFTER_COMMIT.run(&(transaction_dir, section));
                    }
                    Ok::<_, ConfigStoreError>((candidate, commit.revision, Some(commit)))
                } else {
                    let revision =
                        mutation.persist(&transaction_dir, &mut candidate, expected_revision)?;
                    Ok((
                        load_committed_effective_config(&transaction_dir)?,
                        revision,
                        None,
                    ))
                }
            })
            .await
            .map_err(task_failed)?
            .map_err(map_exact_credential_store_error)?;

            // Install only the committed section. Other fields in the candidate
            // may differ from live runtime state without belonging to this write.
            let (published, installed) = match commit {
                Some(commit) => {
                    let mut published = live_base;
                    let installed = install_credential_section_commit(
                        commit,
                        &mut published,
                        &config_application,
                        section,
                    )
                    .map_err(|error| {
                        AppError::InternalError(anyhow::anyhow!(
                            "{label} process adoption failed: {error}"
                        ))
                    })?;
                    (published, installed)
                }
                None => (
                    candidate,
                    InstalledCredentialSectionCommit {
                        events: Vec::new(),
                        metadata: read_credential_runtime_metadata(&app_data_dir).map_err(
                            |error| {
                                AppError::InternalError(anyhow::anyhow!(
                                    "{label} credential status unavailable after commit: {error}"
                                ))
                            },
                        )?,
                        section: None,
                    },
                ),
            };

            if section == SectionId::Env {
                published.publish_env_vars();
            }
            *config.write().await = published.clone();
            publish_exact_facade_events(&account_sink, &installed.events).await?;
            Ok((published, revision, installed.metadata, installed.section))
        });
        transaction.await.map_err(task_failed)?
    }
}
