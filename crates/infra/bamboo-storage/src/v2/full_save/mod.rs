//! Reconcile full session saves against the last durable Main and runtime.
//! Checkpoint restore can validate the reconciled candidate before publication.

use super::*;

mod publication;

impl SessionStoreV2 {
    pub(super) async fn save_session_after_lock(
        &self,
        session: &Session,
        total_started: Instant,
        guards: &Arc<DefaultWriterGuards>,
        answer_permit: Option<&ParentQuestion>,
    ) -> io::Result<()> {
        self.save_session_after_lock_with_metadata_edit(
            session,
            total_started,
            guards,
            answer_permit,
            None,
            None,
        )
        .await
        .map(|_| ())
    }

    fn retain_provider_transcript_history(
        &self,
        transcript: &mut ProviderTranscriptState,
    ) -> io::Result<ProviderTranscriptRetentionOutcome> {
        match self.provider_transcript_retention {
            Some(retention) if !transcript.is_empty() => Ok(transcript.retain_history(retention)?),
            _ => Ok(ProviderTranscriptRetentionOutcome::default()),
        }
    }

    // Each phase borrows the same writer guards. Keep their futures out of
    // the caller's frame and drop one before constructing the next.
    pub(super) async fn save_session_after_lock_with_metadata_edit(
        &self,
        session: &Session,
        total_started: Instant,
        guards: &Arc<DefaultWriterGuards>,
        answer_permit: Option<&ParentQuestion>,
        mutation: Option<MetadataEdit>,
        paced_loop: Option<String>,
    ) -> io::Result<Option<Session>> {
        let save = boxed_for_debug(|| {
            self.read_full_save_state(
                Box::new(session.clone()),
                guards,
                answer_permit,
                paced_loop,
                None,
            )
        })
        .await?;
        self.commit_full_save(save, total_started, guards, mutation)
            .await
    }

    pub(super) async fn commit_full_save(
        &self,
        mut save: Box<FullSaveState>,
        total_started: Instant,
        guards: &Arc<DefaultWriterGuards>,
        mutation: Option<MetadataEdit>,
    ) -> io::Result<Option<Session>> {
        boxed_for_debug(|| Self::reconcile_full_save(&mut save, guards)).await?;
        boxed_for_debug(|| self.publish_full_save(&mut save, total_started, guards, mutation)).await
    }

    pub(super) async fn read_full_save_state(
        &self,
        candidate: Box<Session>,
        guards: &Arc<DefaultWriterGuards>,
        answer_permit: Option<&ParentQuestion>,
        paced_loop: Option<String>,
        checkpoint: Option<root_checkpoint::Base>,
    ) -> io::Result<Box<FullSaveState>> {
        let session = candidate.as_ref();
        reject_incompatible_session_write(session)?;
        if session
            .metadata
            .contains_key(bamboo_domain::SCOPED_LOOP_UNCERTAIN_KEY)
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "scoped Loop checkpoint outcome is uncertain; strict canonical reload required",
            ));
        }

        let intended_rel = Self::default_writer_rel_path(session)?;
        let (previous, checkpoint_main) = match checkpoint {
            Some(base) => {
                let (main, runtime) = base.into_parts();
                (Some(runtime), Some(main))
            }
            None => {
                self.check_root_birth_guards(session, guards, true).await?;
                let path = self
                    .abs_path_from_rel(&intended_rel)
                    .join(RUNTIME_SIDECAR_FILE);
                (
                    Self::read_effective_runtime_sidecar_at(&path, &session.id).await?,
                    None,
                )
            }
        };
        let (mut normalized, previous_runtime) = self
            .normalize_terminal_from_previous(candidate, &intended_rel, guards, previous)
            .await?;
        if let Some(value) = paced_loop {
            normalized.metadata.insert(
                bamboo_domain::session::PACED_LOOP_METADATA_KEY.into(),
                value,
            );
        }
        let session = &normalized;
        if checkpoint_main.is_none() {
            self.check_default_or_root_actor_context(
                session,
                &self.abs_path_from_rel(&intended_rel),
                true,
                guards,
            )
            .await?;
        }
        self.validate_authority_for_save(session).await?;
        let validated_root = if let Some(main) = checkpoint_main {
            let current = previous_runtime.as_deref().ok_or_else(|| {
                root_actor_runtime::conflict("checkpoint lost its canonical runtime")
            })?;
            Self::validate_root_checkpoint_context(session, current)?;
            Some(main)
        } else {
            self.validate_root_context_for_full_save(session).await?
        };
        self.validate_child_project_for_write(session, true, None)
            .await?;
        // Terminal normalization read the same effective canonical Root
        // sidecar while holding this task and session writer. Reuse that
        // observation, never the caller's candidate, for the task check.
        if session.kind == SessionKind::Root && guards.root_actor.is_some() {
            Self::check_runtime_task_base(session, previous_runtime.as_deref())?;
        } else {
            self.reject_regressing_runtime_task(session).await?;
        }
        // The per-instance LockedSessionStore mutex cannot close another
        // AppState's load→save window. Check the authoritative transcript while
        // holding V2's cross-process session write lock, before either file is
        // changed, so a stale checkpoint cannot erase a recorded decision.
        // Read only Main: the sidecar is not transcript authority, and a full
        // save must still be able to repair an interrupted creation whose Main
        // is missing.
        let current_main = self.abs_path_from_rel(&intended_rel).join("session.json");
        let mut previous_sidecar = None;
        // The context fence already decoded an existing Root under this same
        // physical writer. Reconcile that exact snapshot. Children and partial
        // creations still need their own canonical lookup.
        let previous = match validated_root {
            Some(main) => Ok(*main),
            None => cold_main::read_text(&current_main).await.and_then(|raw| {
                compact_main::validate_full_main(raw.as_bytes())?;
                serde_json::from_str(&raw)
                    .map_err(|error| other_io_error(format!("invalid session.json: {error}")))
            }),
        };
        let previous_main = match previous {
            Ok(durable) => {
                reject_conversation_generation_change(session, &durable)?;
                reject_session_version_change(session, &durable)?;
                resident_idle_assignment::reject_regressing_assignment(
                    &durable,
                    session,
                    guards.resident_idle_assignment.is_some(),
                )?;
                if let Some(mut previous_runtime) = previous_runtime.map(|session| *session) {
                    if resident_idle_assignment::prepared_assignment_committed(
                        &durable,
                        &mut previous_runtime,
                    ) {
                        previous_runtime = runtime_sidecar_snapshot(&durable);
                    }
                    previous_runtime.observe_main_session_version(durable.session_version);
                    reject_incompatible_session_write(&previous_runtime)?;
                    previous_sidecar = Some(previous_runtime);
                } else {
                    reject_incompatible_session_write(&durable)?;
                }
                reject_regressing_direct_parent_terminals(session, &durable)?;
                self.reject_rewriting_broker_receipts(
                    session,
                    &durable,
                    current_main.parent().expect("session.json has a parent"),
                    answer_permit,
                )
                .await?;
                Some(durable)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.reject_broker_receipts_without_main(
                    current_main.parent().expect("session.json has a parent"),
                )
                .await?;
                // Repairing an interrupted Main creation may reuse this exact
                // Root context, but cannot reset a future contract retained in
                // the runtime sidecar just because Main is absent.
                if let Some(previous_runtime) = previous_runtime {
                    reject_incompatible_session_write(&previous_runtime)?;
                }
                None
            }
            Err(error) => return Err(error),
        };

        Ok(Box::new(FullSaveState {
            current_main,
            candidate: normalized,
            previous_main,
            previous_sidecar,
        }))
    }

    pub(super) async fn reconcile_full_save(
        save: &mut FullSaveState,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        let normalized = &mut save.candidate;
        let previous_main = &save.previous_main;
        let current_main = &save.current_main;
        root_actor_input::retain_managed_workspace_bindings(normalized, previous_main.as_ref());
        root_actor_input::retain_root_chat_mode_pin(
            normalized,
            previous_main.as_ref(),
            guards.input.as_ref(),
            guards.root_outcome_finalized,
            current_main.parent().expect("session.json has a parent"),
        )
        .await?;
        if let Some(previous) = previous_main.as_ref() {
            normalized.adopt_model_selection(previous);
            retain_side_chat_clear_epoch(previous, normalized);
            let final_owner = guards
                .root_actor
                .as_ref()
                .filter(|_| guards.root_outcome_finalized);
            for &key in MAIN_RUN_CHECKPOINT_KEYS {
                if key == resident_idle_assignment::RECEIPT
                    && guards.resident_idle_assignment.is_some()
                {
                    continue;
                }
                let owns_checkpoint = final_owner.is_some_and(|actor| {
                    normalized.metadata.get(key)
                        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                        .is_some_and(|checkpoint| {
                            checkpoint["run_id"].as_str() == Some(actor.owner().fence.run_id.as_str())
                                && (key != bamboo_domain::session::SCHEDULE_NATIVE_CHECKPOINT_METADATA_KEY
                                    || previous.metadata.get("schedule_run_id").is_some_and(|run| {
                                        checkpoint["schedule_run_id"].as_str() == Some(run.as_str())
                                    }))
                        })
                });
                if !owns_checkpoint {
                    retain_main_run_checkpoint(previous, normalized, key);
                }
            }
        }
        let session = &*normalized;

        if let Some(previous) = previous_main.as_ref() {
            let marker_key = bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY;
            let prior = previous.metadata.get(marker_key);
            let proposed = session.metadata.get(marker_key);
            if prior.is_none() && proposed.is_none() {
                let confirming = if guards.root_actor.is_some() && guards.input.is_none() {
                    bamboo_domain::pending_permission_continuation(previous)
                } else {
                    None
                };
                crate::session_merge::reject_stale_permission_response(
                    previous,
                    session,
                    false,
                    confirming.as_ref(),
                )?;
            }
            if prior.is_some() && guards.once_response_handoff.is_none() {
                if proposed != prior
                    || !crate::session_merge::same_permission_response_control(previous, session)
                    || serde_json::to_value(&previous.messages)?
                        != serde_json::to_value(&session.messages)?
                {
                    return Err(root_actor_runtime::conflict(
                        "pending permission response must resume before changing its transcript or control",
                    ));
                }
            } else if let Some(marker) = proposed {
                let response: bamboo_domain::ResponseOccurrence = serde_json::from_str(marker)?;
                if bamboo_domain::consumed_pending_permission(previous, session).as_ref()
                    != Some(&response)
                {
                    return Err(root_actor_runtime::conflict(
                        "permission response occurrence changed",
                    ));
                }
            }
        } else if session
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
        {
            return Err(root_actor_runtime::conflict(
                "permission response requires a canonical pending occurrence",
            ));
        }

        // An incoming Session field is never authority to create or roll back
        // Main-owned facts. The bound Root writer adopts the current Main and,
        // only for its exact retained Inbox lease, derives the input transition.
        // Other writers must preserve the exact durable value.
        let incoming_outcomes = session
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref());
        let durable_outcomes = previous_main
            .as_ref()
            .and_then(|previous| previous.runtime_metadata.as_ref())
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref());

        if let Some(root_actor) = guards.root_actor.as_ref() {
            let durable = previous_main.as_ref().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::WouldBlock,
                    bamboo_domain::SessionAuthorityConflict(
                        "Root outcome source Main is missing".into(),
                    ),
                )
            })?;
            let (mut outcomes, workspace_binding) = if let Some(input) = guards.input.clone() {
                let root_actor = root_actor.clone();
                let durable = durable.clone();
                let runtime = save.previous_sidecar.clone();
                Self::default_writer_job(guards, move || {
                    input.outcomes_after_input(&root_actor, &durable, runtime.as_ref())
                })
                .await?
            } else {
                (durable_outcomes.cloned(), None)
            };
            if guards.input.is_none() {
                if let (Some(outcomes), Some(response)) = (
                    outcomes.as_mut(),
                    bamboo_domain::consumed_pending_permission(durable, session),
                ) {
                    let reset = durable
                        .conversation_reset_sha256()
                        .map_err(|error| other_io_error(error.to_string()))?;
                    outcomes
                        .reserve_permission_resume(
                            &root_actor.owner().fence,
                            reset.as_deref(),
                            &response,
                        )
                        .map_err(io::Error::other)?;
                }
            }
            if let (Some(outcomes), Some(response)) =
                (outcomes.as_mut(), guards.once_response_handoff.as_ref())
            {
                let reset = durable
                    .conversation_reset_sha256()
                    .map_err(io::Error::other)?;
                outcomes
                    .recover_permission_resume(
                        &root_actor.owner().fence,
                        reset.as_deref(),
                        response,
                    )
                    .map_err(io::Error::other)?;
            }
            let current = if incoming_outcomes != outcomes.as_ref()
                || durable_outcomes.is_some()
                || workspace_binding.is_some()
            {
                let mut current = session.clone();
                if let Some(durable_outcomes) = durable_outcomes {
                    rebase_supervised_input_transcript(&mut current, durable, durable_outcomes)?;
                }
                Some(current)
            } else {
                None
            };
            if guards.root_outcome_finalized {
                if guards.input.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "Root input and final outcome cannot share a transition",
                    ));
                }
                let owner = root_actor.owner();
                if let Some(outcomes) = outcomes.as_mut() {
                    if outcomes.facts.last().is_some_and(|fact| {
                        fact.result.is_none() && fact.run_id != owner.fence.run_id
                    }) {
                        let reset = durable.conversation_reset_sha256().map_err(|error| {
                            io::Error::new(
                                io::ErrorKind::WouldBlock,
                                bamboo_domain::SessionAuthorityConflict(error.to_string()),
                            )
                        })?;
                        outcomes
                            .mark_predecessor_interrupted(&owner.fence, reset.as_deref())
                            .map_err(|error| {
                                io::Error::new(
                                    io::ErrorKind::WouldBlock,
                                    bamboo_domain::SessionAuthorityConflict(error.into()),
                                )
                            })?;
                    }
                    if outcomes
                        .facts
                        .iter()
                        .any(|fact| fact.run_id == owner.fence.run_id)
                    {
                        let result = match session.last_run_status().as_deref() {
                            Some("completed") => {
                                bamboo_domain::SupervisedRootOutcomeResult::Completed
                            }
                            Some("error") => bamboo_domain::SupervisedRootOutcomeResult::Failed,
                            Some("cancelled") => {
                                bamboo_domain::SupervisedRootOutcomeResult::Cancelled
                            }
                            Some("suspended") => {
                                bamboo_domain::SupervisedRootOutcomeResult::Suspended
                            }
                            _ => {
                                return Err(io::Error::new(
                                    io::ErrorKind::WouldBlock,
                                    bamboo_domain::SessionAuthorityConflict(
                                        "final Root status is unavailable".into(),
                                    ),
                                ));
                            }
                        };
                        let final_main = current.as_ref().unwrap_or(session);
                        if result == bamboo_domain::SupervisedRootOutcomeResult::Suspended
                            && outcomes.facts.last().is_some_and(|fact| {
                                fact.run_id == owner.fence.run_id && fact.result.is_none()
                            })
                        {
                            if let Some(question) =
                                bamboo_domain::pending_permission_occurrence(final_main)
                            {
                                outcomes
                                    .record_question(&owner.fence, &question)
                                    .map_err(io::Error::other)?;
                            }
                        }
                        outcomes
                            .finalize_from_main(&owner.fence, result, final_main)
                            .map_err(|error| {
                                io::Error::new(
                                    io::ErrorKind::WouldBlock,
                                    bamboo_domain::SessionAuthorityConflict(error.into()),
                                )
                            })?;
                    }
                }
            }
            if let Some(mut current) = current {
                if let Some(binding) = workspace_binding {
                    let key = bamboo_domain::session::managed_workspace_binding_key(
                        &root_actor.owner().fence.run_id,
                    );
                    current.metadata.insert(key, binding);
                }
                if let Some(outcomes) = outcomes {
                    current
                        .runtime_metadata
                        .get_or_insert_with(Default::default)
                        .supervised_root_outcomes = Some(outcomes);
                } else if let Some(metadata) = current.runtime_metadata.as_mut() {
                    metadata.supervised_root_outcomes = None;
                }
                *normalized = current;
            }
        } else if incoming_outcomes != durable_outcomes {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                bamboo_domain::SessionAuthorityConflict(
                    "Root outcome facts require a fenced Main transition".into(),
                ),
            ));
        }
        if let Some(previous) = previous_main.as_ref() {
            normalized
                .provider_transcript
                .adopt_retention_floor(&previous.provider_transcript)
                .map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::WouldBlock,
                        bamboo_domain::SessionAuthorityConflict(error.to_string()),
                    )
                })?;
        }
        Ok(())
    }
}
