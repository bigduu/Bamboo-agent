//! Provider saves stage a working registry before commit. Resets must still
//! retire the credentials when no default provider can start. Both adopt
//! the exact durable revision before reporting success.
use super::*;
use bamboo_config::{
    persist_provider_credential_transaction_at_revision_with_adoption as save,
    persist_provider_reset_credential_transaction_at_revision_with_adoption as reset, ConfigFacade,
};
use ConfigSectionMutationError as MutationError;

type Intents = (BTreeSet<String>, BTreeSet<String>);
type Edit = dyn FnOnce(&Config, &mut Config) -> Result<Intents, MutationError> + Send;

enum ProviderWrite {
    Settings {
        allow_unbound: bool,
        update: Box<Edit>,
    },
    Reset,
}

struct ReadyProvider {
    registry: bamboo_llm::ProviderRegistry,
    provider: Arc<dyn LLMProvider>,
    inputs: ApplicationInputs,
}

impl ReadyProvider {
    fn publish(
        self,
        runtime: &ConfigRuntimeEffectContext,
        live: &mut Arc<dyn LLMProvider>,
        revision: Option<u64>,
    ) {
        runtime.provider_registry.replace_with(self.registry);
        *live = self.provider;
        record_application_success(
            &runtime.config_application,
            ConfigConsumer::ProviderRuntime,
            self.inputs,
            revision.map(|rev| (SectionId::Providers, rev)),
        );
    }
}

impl ConfigRuntimeEffectContext {
    async fn provider_failure(&self, message: &str) {
        record_application_failure(
            &self.config_application,
            ConfigConsumer::ProviderRuntime,
            ConfigApplyError::ProviderInitializationFailed,
        );
        publish_section_failure(
            &self.config_live_health,
            &self.account_sink,
            "providers",
            SectionStatus::Degraded,
            message.to_owned(),
        )
        .await;
    }

    async fn stage_provider(
        &self,
        candidate: Config,
        allow_unbound: bool,
    ) -> Result<(Config, ReadyProvider), MutationError> {
        let Ok((candidate, registry, provider)) =
            prepare_provider_candidate_with_unbound(candidate, &self.app_data_dir, allow_unbound)
                .await
        else {
            let message =
                "provider runtime initialization failed; retaining last-known-good runtime";
            self.provider_failure(message).await;
            return Err(MutationError::Runtime(message.to_owned()));
        };
        let mut inputs = capture_application_inputs(
            &self.config_application,
            &candidate,
            self.config_facade.as_deref(),
        );
        inputs.verify_provider_registry(&candidate, &registry);
        Ok((
            candidate,
            ReadyProvider {
                registry,
                provider,
                inputs,
            },
        ))
    }

    async fn activate_reset(&self, candidate: &Config) {
        let mut inputs = capture_application_inputs(
            &self.config_application,
            candidate,
            self.config_facade.as_deref(),
        );
        let registry = match bamboo_llm::ProviderRegistry::from_config(
            candidate,
            self.app_data_dir.clone(),
        )
        .await
        {
            Ok(registry) => registry,
            Err(error) => {
                tracing::warn!(error = %error, "provider reset committed but runtime initialization failed");
                self.provider_failure(
                    "provider reset committed; retaining last-known-good runtime",
                )
                .await;
                return;
            }
        };
        inputs.verify_provider_registry(candidate, &registry);
        let Some(provider) = registry.get_default().or_else(|| {
            candidate
                .has_retired_provider_default()
                .then(unconfigured_provider)
        }) else {
            self.provider_failure("provider reset committed; default provider is not initialized")
                .await;
            return;
        };
        // Reset swaps the registry before waiting for the live provider lock.
        self.provider_registry.replace_with(registry);
        *self.provider.write().await = provider;
        record_application_success(
            &self.config_application,
            ConfigConsumer::ProviderRuntime,
            inputs,
            None,
        );
    }

    fn record_provider_revision(&self, facade: &ConfigFacade) -> u64 {
        let snapshot = facade.registry().providers.snapshot();
        set_live_health_revision(
            &self.config_live_health,
            snapshot.revision,
            Some((snapshot.source_path.clone(), SectionSourceKind::File)),
        );
        snapshot.revision
    }
}

fn reset_candidate(mut current: Config) -> (Config, Intents) {
    let provider_intents =
        BTreeSet::from(["openai", "anthropic", "gemini", "bodhi"].map(String::from));
    let provider_instance_intents = current.provider_instances.keys().cloned().collect();
    let mut defaults = Config::default();
    defaults.preserve_provider_retirement(&current);
    defaults
        .providers_mut()
        .instance_create_receipts
        .clone_from(&current.providers().instance_create_receipts);
    if defaults
        .providers()
        .retired_provider_aliases
        .contains(&defaults.provider)
        || current.has_saved_retired_provider_default()
    {
        defaults.provider = "copilot".to_owned();
        defaults.providers_mut().copilot_default_retired = true;
    }
    apply_runtime_section(SectionId::Providers, &defaults, &mut current);
    (current, (provider_intents, provider_instance_intents))
}

impl AppState {
    /// Validate and stage a provider runtime before the first durable CAS
    /// write, then publish config/runtime/health/event under `config_io_lock`.
    pub(crate) async fn put_provider_section(
        &self,
        expected_revision: u64,
        mut providers: ProviderConfigs,
    ) -> Result<u64, MutationError> {
        let _io = self.config_io_lock.lock().await;
        ensure_provider_mcp_migration_ready(&self.app_data_dir).map_err(MutationError::Store)?;
        let mut current = self.config.read().await.clone();
        current.restore_saved_provider_metadata();
        retain_provider_credentials(current.providers(), &mut providers);

        *current.providers_mut() = providers.clone();
        let runtime = self.config_runtime_effects();
        let (candidate, ready) = runtime.stage_provider(current, false).await?;
        let durable_providers = provider_durable_document(&providers)?;
        // Acquire every async publication guard before crossing the durable
        // boundary. Once commit succeeds, cancellation cannot strand the file
        // ahead of the live config/provider snapshots.
        let mut live_config = self.config.write().await;
        let mut live_provider = self.provider.write().await;
        let (revision, source_path) = if let Some(facade) = self.config_facade.as_ref() {
            let mut section = facade.registry().providers.snapshot().data.as_ref().clone();
            section.providers = durable_providers;
            let event = facade
                .registry()
                .providers
                .commit(expected_revision, section)
                .map_err(MutationError::Store)?;
            let ConfigSectionEvent::Changed { revision, .. } = event else {
                unreachable!("a successful section commit is changed")
            };
            (
                revision,
                facade.registry().providers.snapshot().source_path.clone(),
            )
        } else {
            let store = AtomicJsonStore::new(self.app_data_dir.join("providers.json"), 1);
            let revision = store
                .commit_allowing_unversioned(
                    expected_revision,
                    durable_providers,
                    validate_provider_config,
                )
                .map_err(MutationError::Store)?;
            (revision, store.path().to_path_buf())
        };

        candidate.publish_env_vars();
        *live_config = candidate;
        ready.publish(&runtime, &mut live_provider, Some(revision));
        publish_section_success(
            &self.config_live_health,
            &self.account_sink,
            "providers",
            source_path,
            section_is_unhealthy(&self.config_live_health),
            Some(revision),
        )
        .await;
        Ok(revision)
    }

    /// Replace the complete provider-owned settings domain under the typed
    /// provider section revision. Provider metadata and explicitly touched
    /// built-in/instance credentials share one recoverable exact transaction;
    /// runtime construction is staged before the durable CAS boundary.
    pub(crate) async fn put_provider_settings<F>(
        &self,
        expected_revision: u64,
        update: F,
    ) -> Result<u64, MutationError>
    where
        F: FnOnce(&Config, &mut Config) -> Result<Intents, MutationError> + Send + 'static,
    {
        self.put_provider_settings_with_unbound(expected_revision, false, update)
            .await
    }

    // An explicitly confirmed local Magpie handoff may save a provider
    // without a default, or restore a previously unconfigured Host.
    pub(crate) async fn put_provider_settings_with_unbound<F>(
        &self,
        expected_revision: u64,
        allow_unbound: bool,
        update: F,
    ) -> Result<u64, MutationError>
    where
        F: FnOnce(&Config, &mut Config) -> Result<Intents, MutationError> + Send + 'static,
    {
        self.write_provider_credentials(
            expected_revision,
            ProviderWrite::Settings {
                allow_unbound,
                update: Box::new(update),
            },
        )
        .await
    }

    /// Reset the complete provider section and all provider-owned credentials
    /// in one recoverable exact transaction guarded by the typed section
    /// revision. Runtime publication remains last-known-good when the default
    /// provider cannot be initialized without credentials.
    pub(crate) async fn reset_provider_section(
        &self,
        expected_revision: u64,
    ) -> Result<u64, MutationError> {
        self.write_provider_credentials(expected_revision, ProviderWrite::Reset)
            .await
    }

    async fn write_provider_credentials(
        &self,
        revision: u64,
        write: ProviderWrite,
    ) -> Result<u64, MutationError> {
        let io = self.config_io_lock.clone();
        let config = self.config.clone();
        let runtime = self.config_runtime_effects();
        let (operation, missing) = match write {
            ProviderWrite::Settings { .. } => (
                "settings",
                "provider settings require the modular configuration facade",
            ),
            ProviderWrite::Reset => (
                "reset",
                "provider reset requires the modular configuration facade",
            ),
        };
        let task_error = move |error: tokio::task::JoinError| {
            MutationError::Runtime(format!(
                "provider {operation} transaction task failed: {error}"
            ))
        };
        // Keep the serializer and publication guards alive after caller cancellation.
        tokio::spawn(async move {
            let _io = io.lock().await;
            ensure_provider_mcp_migration_ready(&runtime.app_data_dir)
                .map_err(MutationError::Store)?;
            let facade = runtime
                .config_facade
                .as_ref()
                .ok_or_else(|| MutationError::Invalid(missing.to_owned()))?;
            let mut current = config.read().await.clone();
            let (mut candidate, (builtins, instances), publication) = match write {
                ProviderWrite::Settings {
                    allow_unbound,
                    update,
                } => {
                    current.restore_saved_provider_metadata();
                    let mut candidate = current.clone();
                    let intents = update(&current, &mut candidate)?;
                    let (candidate, ready) =
                        runtime.stage_provider(candidate, allow_unbound).await?;
                    // A save holds both guards across commit and event publication.
                    let live = config.write().await;
                    let provider = runtime.provider.write().await;
                    (candidate, intents, Some((ready, live, provider)))
                }
                ProviderWrite::Reset => {
                    let (candidate, intents) = reset_candidate(current);
                    (candidate, intents, None)
                }
            };
            let dir = runtime.app_data_dir.clone();
            let commit_facade = facade.clone();
            let persist = if publication.is_some() { save } else { reset };
            let (mut committed, commit) = tokio::task::spawn_blocking(move || {
                let commit = persist(
                    dir,
                    &mut candidate,
                    &builtins,
                    &instances,
                    revision,
                    &commit_facade,
                )?;
                Ok::<_, ConfigStoreError>((candidate, commit))
            })
            .await
            .map_err(task_error)?
            .map_err(MutationError::Store)?;
            let installed = install_credential_section_commit(
                commit,
                &mut committed,
                &runtime.config_application,
                SectionId::Providers,
            )
            .map_err(MutationError::Store)?;
            let events = async {
                publish_exact_facade_events(&runtime.account_sink, &installed.events)
                    .await
                    .map_err(|error| MutationError::Runtime(error.to_string()))
            };
            if let Some((mut ready, mut live, mut provider)) = publication {
                ready.inputs.bind_committed_credentials(
                    &committed,
                    installed.metadata.credential_health.revision,
                    Some(facade),
                );
                ready
                    .inputs
                    .set_revision(SectionId::Providers, installed.section.revision);
                committed.publish_env_vars();
                *live = committed;
                ready.publish(&runtime, &mut provider, None);
                events.await?;
                Ok(runtime.record_provider_revision(facade))
            } else {
                *config.write().await = committed.clone();
                let revision = runtime.record_provider_revision(facade);
                events.await?;
                runtime.activate_reset(&committed).await;
                Ok(revision)
            }
        })
        .await
        .map_err(task_error)?
    }
}
