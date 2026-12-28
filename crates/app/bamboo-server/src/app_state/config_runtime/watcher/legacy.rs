//! Preserve the compatibility root's durable outbox across restarts and
//! concurrent edits. An event is eligible only for its own revision.
use super::*;

impl Batch {
    pub(super) async fn reconcile(
        &mut self,
        effects: &ConfigRuntimeEffectContext,
        facade: &Arc<ConfigFacade>,
        changes: &mut ConfigPathChanges,
    ) -> Vec<PathBuf> {
        let data_dir = &effects.app_data_dir;
        let direct = self.sections.clone();
        let startup = changes.startup_legacy_root.is_some();
        let mut rejections = BTreeSet::new();
        if self.legacy_root {
            let reconciliation = match changes.startup_legacy_root.take() {
                Some(outcome) => Ok(Some(outcome)),
                None => {
                    let reconcile_facade = facade.clone();
                    tokio::task::spawn_blocking(move || {
                        reconcile_facade.reconcile_reappeared_legacy_root()
                    })
                    .await
                    .map_err(|_| {
                        ConfigStoreError::Validation(
                            "legacy root reconciliation task failed".to_string(),
                        )
                    })
                    .and_then(|result| result)
                }
            };

            let unavailable = match reconciliation {
                Ok(Some(outcome)) => {
                    self.adopt(
                        outcome,
                        facade,
                        &effects.account_sink,
                        startup,
                        &mut rejections,
                    )
                    .await;
                    None
                }
                Ok(None)
                    if bamboo_config::modular_authority_boundary_present(data_dir)
                        .unwrap_or(false) =>
                {
                    Some("completed modular configuration reconciliation is unavailable")
                }
                Ok(None) => None,
                Err(_) => Some("legacy config root reconciliation is unavailable"),
            };
            if let Some(reason) = unavailable {
                if let Some(event) = facade
                    .registry()
                    .mark_runtime_degraded(SectionId::Core, reason)
                {
                    publish_registry_event(&effects.account_sink, &event).await;
                }
            }
            // A typed writer may have advanced since migration released its
            // lock. Reload that generation and requeue the stale outbox.
            self.pending.retain(|&id, event| {
                let fresh = pending_root_publication_matches_fresh_durable(
                    data_dir,
                    facade,
                    id,
                    config_section_event_revision(event),
                );
                if !fresh {
                    self.synthetic.remove(&id);
                    self.sections.insert(id);
                    self.requeue_root = true;
                }
                fresh
            });
        }
        for (id, revision) in std::mem::take(&mut changes.startup_recoveries) {
            if !rejections.contains(&id) {
                queue_legacy_root_recovery(
                    facade,
                    id,
                    Some(revision),
                    &mut self.sections,
                    &mut self.synthetic,
                );
            }
        }
        // Catch up coalesced typed edits once, after the exact adopted event.
        self.synthetic
            .keys()
            .filter(|id| startup || direct.contains(id))
            .map(|id| data_dir.join(id.descriptor().file_name))
            .collect()
    }

    async fn adopt(
        &mut self,
        outcome: LegacyRootReconciliationOutcome,
        facade: &ConfigFacade,
        account_sink: &bamboo_engine::events::AccountEventSink,
        startup: bool,
        rejections: &mut BTreeSet<SectionId>,
    ) {
        self.requeue_root = outcome.partial || startup;
        // On first adoption, recoveries follow the committed events. On replay
        // they precede them so a healthy, exact outbox event wins.
        if !outcome.duplicate {
            self.committed(facade, &outcome.committed, false);
        }
        for id in &outcome.recovered {
            queue_legacy_root_recovery(facade, *id, None, &mut self.sections, &mut self.synthetic);
        }
        if outcome.duplicate {
            self.committed(facade, &outcome.committed, true);
        }
        for rejection in outcome.rejected {
            rejections.insert(rejection.section);
            if rejection.reason == bamboo_config::LegacyRootRejectionReason::RevisionConflict {
                self.sections.insert(rejection.section);
            }
            if let Some(event) = legacy_root_rejection_event(
                facade,
                rejection.section,
                rejection.reason.diagnostic(),
                startup,
            ) {
                publish_registry_event(account_sink, &event).await;
            }
        }
        if !outcome.duplicate && outcome.partial {
            tracing::warn!(
                "legacy config root changed during reconciliation; awaiting the newer generation"
            );
        }
    }

    fn committed(&mut self, facade: &ConfigFacade, events: &[ConfigSectionEvent], duplicate: bool) {
        for event in events {
            let section = match event {
                ConfigSectionEvent::Changed { section, .. }
                | ConfigSectionEvent::Recovered { section, .. } => section,
                ConfigSectionEvent::Invalid { .. } if duplicate => continue,
                ConfigSectionEvent::Invalid { section, .. } => section,
            };
            let Some(id) = SectionId::from_name(section) else {
                continue;
            };
            self.sections.insert(id);
            if !matches!(event, ConfigSectionEvent::Invalid { .. }) {
                self.pending.insert(id, event.clone());
            }
            // Another process can commit ahead of this in-memory registry.
            if !duplicate
                || facade.registry().envelope_value(id).is_ok_and(|envelope| {
                    envelope.revision == config_section_event_revision(event)
                        && envelope.status == SectionStatus::Healthy
                })
            {
                self.synthetic.insert(id, event.clone());
            }
        }
    }
}
