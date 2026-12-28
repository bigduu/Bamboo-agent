//! A credential edit and a reset both cross the durable boundary inside the
//! manager's pre-publication callback. Keep metadata-only writes independent.
use super::*;
use bamboo_config::{ConfigFacade, CredentialRef, CredentialSectionTransactionCommit};
use bamboo_mcp::McpError;
use ConfigSectionMutationError as MutationError;

pub(super) enum McpWrite {
    Settings(BTreeSet<CredentialRef>),
    Reset,
}

pub(super) fn settings_task_error(error: tokio::task::JoinError) -> MutationError {
    MutationError::Runtime(format!("MCP settings transaction task failed: {error}"))
}

pub(super) fn persist_settings(
    dir: PathBuf,
    mut config: Config,
    intents: BTreeSet<CredentialRef>,
    revision: u64,
    facade: Arc<ConfigFacade>,
) -> tokio::task::JoinHandle<Result<(Config, CredentialSectionTransactionCommit), ConfigStoreError>>
{
    // The section API and legacy editor expose different error contracts.
    tokio::task::spawn_blocking(move || {
        let commit = bamboo_config::persist_mcp_credential_transaction_at_revision_with_adoption(
            &dir,
            &mut config,
            &intents,
            revision,
            &facade,
        )?;
        Ok((config, commit))
    })
}

impl McpWrite {
    fn prepare(&self, candidate: &mut McpConfig, current: &McpConfig) -> Result<(), MutationError> {
        if let Self::Settings(intents) = self {
            materialize_mcp_touched_replacements(candidate, intents)
                .map_err(MutationError::Invalid)?;
            retain_mcp_credentials(current, candidate, intents);
            validate_mcp_config(candidate).map_err(MutationError::Invalid)?;
        }
        Ok(())
    }

    async fn commit(
        self,
        data_dir: &Path,
        mut config: Config,
        revision: u64,
        facade: &Arc<ConfigFacade>,
    ) -> Result<(Config, CredentialSectionTransactionCommit), MutationError> {
        match self {
            Self::Settings(intents) => persist_settings(
                data_dir.to_path_buf(),
                config,
                intents,
                revision,
                facade.clone(),
            )
            .await
            .map_err(settings_task_error)?
            .map_err(MutationError::Store),
            Self::Reset => {
                // Reset runs inline. Keep adoption in the same poll as the
                // write, with no cancellation point after it commits.
                let commit = bamboo_config::persist_mcp_reset_credential_transaction_at_revision_with_adoption(
                    data_dir, &mut config, revision, facade,
                ).map_err(MutationError::Store)?;
                Ok((config, commit))
            }
        }
    }
}

pub(super) async fn initialization_failed(
    application: &std::sync::RwLock<ConfigApplicationState>,
    health: &std::sync::RwLock<ConfigLiveHealth>,
    sink: &bamboo_engine::events::AccountEventSink,
    reset: bool,
) -> MutationError {
    record_application_failure(
        application,
        ConfigConsumer::McpRuntime,
        ConfigApplyError::McpInitializationFailed,
    );
    let message = if reset {
        "MCP reset runtime initialization failed; retaining last-known-good runtime"
    } else {
        "MCP runtime initialization failed; retaining last-known-good runtime"
    };
    publish_section_failure(
        health,
        sink,
        "mcp",
        SectionStatus::Degraded,
        message.to_string(),
    )
    .await;
    MutationError::Runtime(message.to_string())
}

impl McpEditor {
    pub(super) async fn write_section(
        self,
        revision: u64,
        mut runtime: McpConfig,
        write: McpWrite,
    ) -> Result<u64, MutationError> {
        let _io = self.config_io_lock.lock().await;
        ensure_provider_mcp_migration_ready(&self.app_data_dir).map_err(MutationError::Store)?;
        let reset = matches!(write, McpWrite::Reset);
        let facade = self.config_facade.as_ref().ok_or_else(|| {
            let message = if reset {
                "MCP reset requires the modular configuration facade"
            } else {
                "MCP settings require the modular configuration facade"
            };
            MutationError::Invalid(message.to_owned())
        })?;
        let mut candidate = self.config.read().await.clone();
        write.prepare(&mut runtime, &candidate.mcp)?;
        candidate.mcp = runtime.clone();
        let mut inputs =
            capture_application_inputs(&self.config_application, &candidate, Some(facade));

        // Preserve the typed error for the HTTP caller. The manager only
        // needs to know it must discard the staged runtime.
        let mut failure = None;
        let mut events = None;
        let result = self
            .mcp_manager
            .reconcile_from_config_transactional_after(&runtime, || async {
                let mut live = self.config.write().await;
                let (mut committed, commit) = write
                    .commit(&self.app_data_dir, candidate, revision, facade)
                    .await
                    .map_err(|error| {
                        failure = Some(error);
                        let message = if reset {
                            "MCP reset durable commit failed"
                        } else {
                            "MCP settings durable transaction failed"
                        };
                        McpError::InvalidConfig(message.to_string())
                    })?;
                let installed = install_credential_section_commit(
                    commit,
                    &mut committed,
                    &self.config_application,
                    SectionId::Mcp,
                )
                .map_err(|error| {
                    failure = Some(MutationError::Store(error));
                    let message = if reset {
                        "MCP reset process adoption failed"
                    } else {
                        "MCP settings process adoption failed"
                    };
                    McpError::InvalidConfig(message.to_string())
                })?;
                inputs.bind_committed_credentials(
                    &committed,
                    installed.metadata.credential_health.revision,
                    Some(facade),
                );
                inputs.set_revision(SectionId::Mcp, installed.section.revision);
                *live = committed;
                events = Some(installed.events);
                Ok(())
            })
            .await;
        if let Some(error) = failure {
            return Err(error);
        }
        let Some(events) = events.filter(|_| result.is_ok()) else {
            return Err(initialization_failed(
                &self.config_application,
                &self.mcp_config_live_health,
                &self.account_sink,
                reset,
            )
            .await);
        };

        // A reset announces the revision observed at reconciliation. A settings
        // edit refreshes health from the snapshot after journal confirmation.
        let reset_revision = reset.then(|| facade.registry().mcp.snapshot().revision);
        record_application_success(
            &self.config_application,
            ConfigConsumer::McpRuntime,
            inputs,
            None,
        );
        publish_exact_facade_events(&self.account_sink, &events)
            .await
            .map_err(|error| MutationError::Runtime(error.to_string()))?;
        if let Some(revision) = reset_revision {
            publish_section_success(
                &self.mcp_config_live_health,
                &self.account_sink,
                "mcp",
                self.app_data_dir.join("mcp.json"),
                section_is_unhealthy(&self.mcp_config_live_health),
                Some(revision),
            )
            .await;
            Ok(revision)
        } else {
            let snapshot = facade.registry().mcp.snapshot();
            set_live_health_revision(
                &self.mcp_config_live_health,
                snapshot.revision,
                Some((snapshot.source_path.clone(), SectionSourceKind::File)),
            );
            Ok(snapshot.revision)
        }
    }
}
