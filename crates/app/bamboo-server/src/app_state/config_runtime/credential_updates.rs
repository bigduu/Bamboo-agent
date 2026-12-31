use super::*;

type PublishedCredentialSection = (
    Config,
    u64,
    bamboo_config::CredentialSectionRuntimeMetadata,
    Option<bamboo_config::SectionEnvelope<Value>>,
);

enum CredentialUpdate {
    Proxy,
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
            Self::Proxy => (SectionId::Core, "proxy"),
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
            Self::Proxy => bamboo_config::persist_proxy_auth_credential_transaction_at_revision_with_adoption(
                dir, config, revision, facade,
            ),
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
            Self::Proxy => bamboo_config::persist_proxy_auth_credential_transaction_at_revision(
                dir, config, revision,
            ),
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
    /// Call under the detached writer's config I/O lock. Keep the update's
    /// result (e.g. the exact proxy reference) tied to the same candidate.
    async fn commit<T>(
        mut self,
        context: &ConfigRuntimeEffectContext,
        config: &tokio::sync::RwLock<Config>,
        expected_revision: u64,
        update: impl FnOnce(&mut Config) -> Result<T, AppError>,
    ) -> Result<(Config, u64, T, Option<InstalledCredentialSectionCommit>), AppError> {
        let (section, label) = self.section();
        let live_base = {
            let current = config.read().await;
            reject_if_recovery_pending(&current)?;
            current.clone()
        };
        let mut candidate = live_base.clone();
        if context.config_facade.is_some() {
            install_exact_credential_section_mutation_base(
                context.app_data_dir.clone(),
                section,
                expected_revision,
                &mut candidate,
            )
            .await?;
        }

        if let CredentialUpdate::Env {
            intents,
            full_replace: true,
        } = &mut self
        {
            intents.extend(candidate.env_vars.iter().map(|entry| entry.name.clone()));
        }
        let output = update(&mut candidate)?;
        if section == SectionId::Connect
            || (section == SectionId::Env && context.config_facade.is_none())
        {
            candidate.assign_connect_platform_ids();
        }

        let transaction_dir = context.app_data_dir.clone();
        let commit_facade = context.config_facade.clone();
        let (candidate, revision, commit) = tokio::task::spawn_blocking(move || {
            if let Some(facade) = commit_facade {
                let commit = self.persist_with_adoption(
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
                let revision = self.persist(&transaction_dir, &mut candidate, expected_revision)?;
                Ok((
                    load_committed_effective_config(&transaction_dir)?,
                    revision,
                    None,
                ))
            }
        })
        .await
        .map_err(|error| credential_task_error(label, error))?
        .map_err(map_exact_credential_store_error)?;

        let Some(commit) = commit else {
            return Ok((candidate, revision, output, None));
        };
        // A facade commit installs just its section. Other candidate fields
        // may differ from the live runtime without belonging to this write.
        let mut published = live_base;
        let installed = install_credential_section_commit(
            commit,
            &mut published,
            &context.config_application,
            section,
        )
        .map_err(|error| {
            AppError::InternalError(anyhow::anyhow!("{label} process adoption failed: {error}"))
        })?;
        Ok((published, revision, output, Some(installed)))
    }
}

fn credential_task_error(label: &str, error: tokio::task::JoinError) -> AppError {
    AppError::InternalError(anyhow::anyhow!(
        "{label} credential transaction task failed: {error}"
    ))
}

impl AppState {
    /// Persist proxy authentication through the isolated credential store and
    /// publish the detached runtime candidate only after the exact transaction
    /// has durably committed.
    pub async fn update_proxy_auth_credential(
        &self,
        auth: Option<bamboo_config::ProxyAuth>,
        expected_revision: u64,
        effects: ConfigUpdateEffects,
    ) -> Result<
        (
            Config,
            u64,
            bamboo_config::CredentialStatus,
            bamboo_config::CredentialStoreHealth,
            Option<bamboo_config::SectionEnvelope<Value>>,
        ),
        AppError,
    > {
        let config_io_lock = self.config_io_lock.clone();
        let config = self.config.clone();
        let context = self.dependent_runtime_context();
        let credential_store = self.credential_store.clone();

        // This task owns the mutation after dispatch. Dropping the request's
        // JoinHandle does not cancel it, so the blocking durable transaction,
        // live publication, and runtime convergence complete as one serialized
        // operation even when the caller disconnects.
        let transaction = tokio::spawn(async move {
            let _io = config_io_lock.lock().await;
            let (published, revision, reference, installed) = CredentialUpdate::Proxy
                .commit(&context, &config, expected_revision, |candidate| {
                    candidate.proxy_auth = auth;
                    candidate.proxy_auth_encrypted = None;
                    candidate.extra.remove("http_proxy_auth_encrypted");
                    candidate.extra.remove("https_proxy_auth_encrypted");
                    if context.config_facade.is_none() {
                        prepare_legacy_write(candidate)?;
                    }
                    Ok(candidate
                        .proxy_auth_credential_ref
                        .clone()
                        .unwrap_or_else(|| {
                            bamboo_config::CredentialRef::parse("proxy.default.auth")
                                .expect("canonical proxy credential reference is valid")
                        }))
                })
                .await?;
            published.publish_env_vars();
            *config.write().await = published.clone();
            if let Some(installed) = installed.as_ref() {
                publish_exact_facade_events(&context.account_sink, &installed.events).await?;
            }
            Self::apply_config_effects_owned(published.clone(), effects, context).await?;
            let (status, health, section) = match installed {
                Some(installed) => (
                    installed.metadata.status(&reference),
                    installed.metadata.credential_health,
                    Some(installed.section),
                ),
                None => {
                    let (status, health) = credential_store
                        .status_with_health(&reference)
                        .map_err(|error| match error {
                            ConfigStoreError::Validation(_)
                            | ConfigStoreError::CommitIndeterminate(_)
                            | ConfigStoreError::Json(_) => AppError::InternalError(
                                anyhow::anyhow!("credential store validation failed"),
                            ),
                            other => map_exact_credential_store_error(other),
                        })?;
                    (status, health, None)
                }
            };
            Ok::<_, AppError>((published, revision, status, health, section))
        });
        transaction.await.map_err(|error| {
            AppError::InternalError(anyhow::anyhow!(
                "proxy credential mutation task failed: {error}"
            ))
        })?
    }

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
        mutation: CredentialUpdate,
        update: F,
    ) -> Result<PublishedCredentialSection, AppError>
    where
        F: FnOnce(&mut Config) -> Result<(), AppError> + Send + 'static,
    {
        let (section, label) = mutation.section();
        let config_io_lock = self.config_io_lock.clone();
        let config = self.config.clone();
        let context = self.dependent_runtime_context();
        let transaction = tokio::spawn(async move {
            let _io = config_io_lock.lock().await;
            let (published, revision, (), installed) = mutation
                .commit(&context, &config, expected_revision, update)
                .await?;
            let (events, metadata, envelope) = match installed {
                Some(installed) => (
                    installed.events,
                    installed.metadata,
                    Some(installed.section),
                ),
                None => (
                    Vec::new(),
                    read_credential_runtime_metadata(&context.app_data_dir).map_err(|error| {
                        AppError::InternalError(anyhow::anyhow!(
                            "{label} credential status unavailable after commit: {error}"
                        ))
                    })?,
                    None,
                ),
            };
            if section == SectionId::Env {
                published.publish_env_vars();
            }
            *config.write().await = published.clone();
            publish_exact_facade_events(&context.account_sink, &events).await?;
            Ok((published, revision, metadata, envelope))
        });
        transaction
            .await
            .map_err(|error| credential_task_error(label, error))?
    }
}
