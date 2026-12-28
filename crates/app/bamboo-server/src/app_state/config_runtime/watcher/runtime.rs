//! Provider and MCP changes share one observation and publication protocol.
//! Only the runtime transaction and the legacy file formats differ.
use super::*;

#[derive(Clone, Copy)]
pub(super) enum Target {
    Provider,
    Mcp,
}

impl Target {
    pub(super) fn id(self) -> SectionId {
        match self {
            Self::Provider => SectionId::Providers,
            Self::Mcp => SectionId::Mcp,
        }
    }
    fn invalid(self) -> &'static str {
        match self {
            Self::Provider => "provider section is invalid; retaining last-known-good runtime",
            Self::Mcp => "MCP section is invalid; retaining last-known-good runtime",
        }
    }
    fn hydration_failure(self) -> &'static str {
        match self {
            Self::Provider => {
                "provider credential hydration failed; retaining last-known-good runtime"
            }
            Self::Mcp => "MCP credential hydration failed; retaining last-known-good runtime",
        }
    }
    fn runtime_failure(self) -> &'static str {
        match self {
            Self::Provider => {
                "provider runtime initialization failed; retaining last-known-good runtime"
            }
            Self::Mcp => "MCP runtime initialization failed; retaining last-known-good runtime",
        }
    }
}

struct Applied {
    recovered: bool,
    revision: u64,
    healthy: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Publication {
    Startup,
    Root,
    Recovery,
    Change,
}

fn publication(
    forced: bool,
    applied: &Applied,
    pending: Option<&ConfigSectionEvent>,
    event: &ConfigSectionEvent,
) -> Publication {
    if forced && pending.is_none() && applied.healthy {
        Publication::Startup
    } else if pending.is_some_and(|p| config_section_event_revision(p) == applied.revision) {
        Publication::Root
    } else if matches!(event, ConfigSectionEvent::Recovered { .. }) {
        Publication::Recovery
    } else {
        Publication::Change
    }
}

impl ApplyWorker {
    fn health(&self, target: Target) -> &std::sync::RwLock<ConfigLiveHealth> {
        match target {
            Target::Provider => &self.effects.config_live_health,
            Target::Mcp => &self.effects.mcp_config_live_health,
        }
    }

    pub(super) async fn apply_runtime(
        &self,
        target: Target,
        initial_mcp_revision: Option<u64>,
        batch: &mut Batch,
    ) {
        let effects = &self.effects;
        let Some(facade) = &effects.config_facade else {
            self.apply_file(target, initial_mcp_revision).await;
            return;
        };
        let id = target.id();
        let section = id.descriptor().name;
        let health = self.health(target);
        let data_dir = &effects.app_data_dir;
        let account = &effects.account_sink;
        wait_for_section_file_settle(&data_dir.join(id.descriptor().file_name)).await;
        // The startup revision may be forced only if neither an adopted event
        // nor a newer filesystem generation was observed.
        let (observed, forced) = match batch
            .synthetic
            .remove(&id)
            .or_else(|| facade.registry().reload_if_changed(id))
        {
            Some(event) => (event, false),
            None if id == SectionId::Mcp
                && initial_mcp_revision.is_some_and(|revision| {
                    facade.registry().mcp.snapshot().revision == revision
                }) =>
            {
                (
                    ConfigSectionEvent::Changed {
                        section: section.to_string(),
                        revision: facade.registry().mcp.snapshot().revision,
                    },
                    true,
                )
            }
            None => return,
        };
        let Some(event) =
            pending_root_publication_event(data_dir, facade, account, &batch.pending, id, observed)
        else {
            batch.retry = true;
            return;
        };
        if matches!(event, ConfigSectionEvent::Invalid { .. }) {
            let status = match target {
                Target::Provider => facade.registry().providers.snapshot().status,
                Target::Mcp => facade.registry().mcp.snapshot().status,
            };
            publish_section_failure(health, account, section, status, target.invalid().into())
                .await;
            return;
        }

        let path = match target {
            Target::Provider => self.provider_store.path(),
            Target::Mcp => self.mcp_store.path(),
        };
        self.self_write_marker.mark_self_write(path);
        let materialized = materialize_facade_effective_config(facade, data_dir);
        let result = if materialized.failures.contains(&id) {
            Err(target.hydration_failure())
        } else {
            self.stage(target, facade, &materialized.config).await
        };
        let applied = match result {
            Ok(applied) => applied,
            Err(message) => {
                batch.retry |= publish_staged_facade_section_failure(
                    data_dir,
                    facade,
                    id,
                    message,
                    StagedFacadeSectionFailureContext {
                        health,
                        account_sink: account,
                        section,
                        pending_root_publications: &batch.pending,
                    },
                )
                .await;
                return;
            }
        };
        let revision = applied.revision;
        let action = publication(forced, &applied, batch.pending.get(&id), &event);
        if action != Publication::Change {
            set_live_health_revision(
                health,
                revision,
                Some((path.to_owned(), SectionSourceKind::File)),
            );
        }
        match action {
            Publication::Change => {
                publish_section_success(
                    health,
                    account,
                    section,
                    path.to_owned(),
                    applied.recovered,
                    Some(revision),
                )
                .await
            }
            Publication::Root => {
                batch.retry |= publish_registry_event_with_root_ack(
                    data_dir,
                    account,
                    &mut batch.pending,
                    id,
                    &event,
                )
                .await
            }
            Publication::Recovery => publish_registry_event(account, &event).await,
            // Startup only makes the existing configuration live. Do not
            // consume a sequence number in the account event feed.
            Publication::Startup => {}
        }
    }

    async fn stage(
        &self,
        target: Target,
        facade: &ConfigFacade,
        source: &Config,
    ) -> Result<Applied, &'static str> {
        let effects = &self.effects;
        let mut candidate = self.config.read().await.clone();
        match target {
            Target::Provider => {
                apply_runtime_section(SectionId::Providers, source, &mut candidate);
                let (candidate, registry, next) =
                    prepare_provider_candidate(candidate, &effects.app_data_dir)
                        .await
                        .map_err(|_| {
                            record_application_failure(
                                &effects.config_application,
                                ConfigConsumer::ProviderRuntime,
                                ConfigApplyError::ProviderInitializationFailed,
                            );
                            target.runtime_failure()
                        })?;
                let recovered = self
                    .install_provider(candidate, registry, next, Some(facade))
                    .await;
                Ok(Applied {
                    recovered,
                    revision: facade.registry().providers.snapshot().revision,
                    healthy: true,
                })
            }
            Target::Mcp => {
                candidate.mcp = source.mcp.clone();
                let inputs = capture_application_inputs(
                    &effects.config_application,
                    &candidate,
                    Some(facade),
                );
                self.install_mcp(&source.mcp).await.map_err(|_| {
                    record_application_failure(
                        &effects.config_application,
                        ConfigConsumer::McpRuntime,
                        ConfigApplyError::McpInitializationFailed,
                    );
                    target.runtime_failure()
                })?;
                let recovered = section_is_unhealthy(self.health(target));
                let snapshot = facade.registry().mcp.snapshot();
                record_application_success(
                    &effects.config_application,
                    ConfigConsumer::McpRuntime,
                    inputs,
                    Some((SectionId::Mcp, snapshot.revision)),
                );
                Ok(Applied {
                    recovered,
                    revision: snapshot.revision,
                    healthy: snapshot.status == SectionStatus::Healthy,
                })
            }
        }
    }

    async fn install_provider(
        &self,
        candidate: Config,
        registry: bamboo_llm::ProviderRegistry,
        next: Arc<dyn LLMProvider>,
        facade: Option<&ConfigFacade>,
    ) -> bool {
        let effects = &self.effects;
        let verified = facade.map(|facade| {
            let mut inputs =
                capture_application_inputs(&effects.config_application, &candidate, Some(facade));
            inputs.verify_provider_registry(&candidate, &registry);
            (facade, inputs)
        });
        let mut config = self.config.write().await;
        let mut provider = effects.provider.write().await;
        let recovered = section_is_unhealthy(&effects.config_live_health);
        candidate.publish_env_vars();
        *config = candidate;
        effects.provider_registry.replace_with(registry);
        *provider = next;
        if let Some((facade, inputs)) = verified {
            record_application_success(
                &effects.config_application,
                ConfigConsumer::ProviderRuntime,
                inputs,
                Some((
                    SectionId::Providers,
                    facade.registry().providers.snapshot().revision,
                )),
            );
        }
        recovered
    }

    async fn install_mcp(&self, source: &McpConfig) -> Result<(), ()> {
        let next = source.clone();
        let config = self.config.clone();
        self.effects
            .mcp_manager
            .reconcile_from_config_transactional_after(source, || async move {
                config.write().await.mcp = next;
                Ok(())
            })
            .await
            .map_err(|_| ())
    }

    async fn apply_file(&self, target: Target, initial_mcp_revision: Option<u64>) {
        let account = &self.effects.account_sink;
        let section = target.id().descriptor().name;
        let health = self.health(target);
        let current = self.config.read().await.clone();
        let revision = health
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .revision;
        let result = match target {
            Target::Provider => {
                match load_and_prepare_provider_candidate(&self.provider_store, revision, current)
                    .await
                {
                    Ok(candidate) if candidate.unchanged => return,
                    Ok(candidate) => {
                        if candidate.normalized_external_revision {
                            self.self_write_marker
                                .mark_self_write(self.provider_store.path());
                        }
                        let recovered = self
                            .install_provider(
                                candidate.config,
                                candidate.registry,
                                candidate.provider,
                                None,
                            )
                            .await;
                        Ok((recovered, candidate.revision))
                    }
                    Err(error) => Err(error),
                }
            }
            Target::Mcp => match load_and_validate_mcp_candidate(
                &self.mcp_store,
                revision,
                current,
                initial_mcp_revision == Some(revision),
            )
            .await
            {
                Ok(candidate) if candidate.unchanged => return,
                Ok(candidate) => {
                    let backup = candidate.source_kind == SectionSourceKind::Backup;
                    // Suppress only the normalization or quarantine write.
                    // A later external edit has a different fingerprint.
                    if candidate.normalized_external_revision || backup {
                        self.self_write_marker
                            .mark_self_write(self.mcp_store.path());
                    }
                    if self.install_mcp(&candidate.config.mcp).await.is_err() {
                        return publish_section_failure(
                            health,
                            account,
                            section,
                            SectionStatus::Degraded,
                            target.runtime_failure().into(),
                        )
                        .await;
                    }
                    let recovered = section_is_unhealthy(health);
                    if backup {
                        return publish_mcp_backup_lkg(
                            health,
                            account,
                            candidate.source_path,
                            candidate.revision,
                        )
                        .await;
                    }
                    Ok((recovered, candidate.revision))
                }
                Err(error) => Err(error),
            },
        };
        match result {
            Ok((recovered, revision)) => {
                publish_section_success(
                    health,
                    account,
                    section,
                    self.effects
                        .app_data_dir
                        .join(target.id().descriptor().file_name),
                    recovered,
                    Some(revision),
                )
                .await
            }
            Err(error) => {
                publish_section_failure(
                    health,
                    account,
                    section,
                    candidate_error_status(&error.kind),
                    error.message,
                )
                .await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn silent_startup_requires_a_healthy_snapshot_without_a_pending_root() {
        let changed = |revision| ConfigSectionEvent::Changed {
            section: "mcp".into(),
            revision,
        };
        let recovery = ConfigSectionEvent::Recovered {
            section: "mcp".into(),
            revision: 8,
        };
        let mut applied = Applied {
            revision: 8,
            recovered: true,
            healthy: true,
        };
        assert_eq!(
            publication(true, &applied, None, &changed(8)),
            Publication::Startup
        );
        assert_eq!(
            publication(false, &applied, None, &changed(8)),
            Publication::Change
        );
        assert_eq!(
            publication(true, &applied, Some(&changed(7)), &changed(8)),
            Publication::Change
        );
        assert_eq!(
            publication(false, &applied, Some(&changed(8)), &recovery),
            Publication::Root
        );
        assert_eq!(
            publication(false, &applied, Some(&changed(7)), &recovery),
            Publication::Recovery
        );
        applied.healthy = false;
        assert_eq!(
            publication(true, &applied, None, &changed(8)),
            Publication::Change
        );
    }
}
