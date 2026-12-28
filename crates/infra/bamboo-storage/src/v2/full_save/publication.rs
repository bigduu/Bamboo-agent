//! Ordered publication of a reconciled full save under the original writer guards.

use super::*;

impl SessionStoreV2 {
    pub(in crate::v2) async fn publish_full_save(
        &self,
        save: &mut FullSaveState,
        total_started: Instant,
        guards: &Arc<DefaultWriterGuards>,
        edit: Option<MetadataEdit>,
    ) -> io::Result<Option<Session>> {
        let publication_started = Instant::now();
        let persisted = &mut save.candidate;
        let previous_sidecar = &save.previous_sidecar;
        let previous_version = save
            .previous_main
            .as_ref()
            .map(|main| main.metadata_version);
        let previous_projection = save
            .previous_main
            .as_ref()
            .zip(previous_sidecar.as_ref())
            .and_then(|(main, side)| actor_tree_runtime_projection(side, main));
        // Reconciliation has checked the complete previous transcript and
        // adopted its retention floor. Release it before encoding the next
        // generation. Only a resident handoff can still need Main as a
        // fallback for a missing runtime sidecar.
        if guards.resident_idle_assignment.is_none() || previous_sidecar.is_some() {
            save.previous_main = None;
        }
        let profile = matches!(edit, Some(MetadataEdit::ExecutionProfile));
        let mutation = match edit {
            Some(MetadataEdit::Presentation(mutation)) => Some(mutation),
            _ => None,
        };
        // Stamp only the reconciled candidate. The profile itself still needs
        // the full Main and runtime commit, unlike a presentation-only edit.
        let profile_observation = if profile {
            guards.hold_tree(self.acquire_actor_tree_write_guard(&persisted.id).await?);
            self.prepare_root_profile_observation(previous_sidecar.as_ref(), persisted)
                .await?
        } else {
            None
        };
        // A presentation-only commit validates the unpruned transcript and
        // leaves Main alone. The full-save candidate below owns any pruning.
        let mut presentation_candidate = mutation.map(|_| persisted.clone());
        let mut stages = SaveStageDurations::default();
        let serialization_started = Instant::now();
        let retention =
            self.retain_provider_transcript_history(&mut persisted.provider_transcript)?;
        let (session_bytes, rows) = if guards.resident_idle_assignment.is_some() {
            (compact_main::serialize_main(persisted)?, None)
        } else {
            let (main, rows) = history_log::encode_session(persisted)?;
            (main, Some(rows))
        };
        let session = &*persisted;
        let mut runtime_snapshot = runtime_sidecar_snapshot(session);
        Self::adopt_managed_task_blocker(&mut runtime_snapshot, previous_sidecar.as_ref(), None);
        let runtime_bytes = serde_json::to_vec_pretty(&runtime_snapshot)?;
        let serialized_bytes = runtime_bytes
            .len()
            .saturating_add(session_bytes.len())
            .saturating_add(rows.as_ref().map_or(0, |rows| rows.len().saturating_sub(1)));
        stages.serialization = serialization_started.elapsed();
        let root_id = if session.kind == SessionKind::Root {
            session.id.as_str()
        } else {
            session.root_session_id.as_str()
        };
        if !profile && !guards.retains_tree_for(root_id) {
            let tree = self.acquire_actor_tree_write_guard(root_id).await?;
            guards.hold_tree(tree);
        }
        if session.kind == SessionKind::Child && previous_version.is_none() {
            self.check_child_birth(session, guards).await?;
        }
        let directory_started = Instant::now();
        let rel_path = self.ensure_default_writer_dirs(session, guards).await?;
        let abs_dir = self.abs_path_from_rel(&rel_path);
        let path = abs_dir.join("session.json");
        stages.directory_preparation = directory_started.elapsed();

        let presentation_observations = if let (Some(candidate), Some(mutation)) =
            (presentation_candidate.as_mut(), mutation)
        {
            self.prepare_presentation_observations(candidate, mutation)
                .await?
        } else {
            None
        };
        if let (None, Some(candidate)) =
            (&presentation_observations, presentation_candidate.as_mut())
        {
            candidate
                .provider_transcript
                .clone_from(&persisted.provider_transcript);
        }
        let session = presentation_candidate.as_ref().unwrap_or(session);
        // A presentation-only publication does not replace runtime.json; never
        // announce an availability change from a buffer that will not be used.
        let runtime_availability_changed = presentation_observations.is_none()
            && self
                .actor_tree_runtime_availability_changed(session, &abs_dir, runtime_bytes.len())
                .await?;
        if previous_projection.as_ref() != Some(&actor_tree_session_projection(session))
            || runtime_availability_changed
        {
            if session.kind == SessionKind::Root {
                self.bump_actor_tree_revision_with_default_writer(session, guards)
                    .await?;
            } else if let Some(root) = self.actor_tree_root_for_child_write(root_id).await? {
                self.bump_actor_tree_revision_with_default_writer(&root, guards)
                    .await?;
            }
        }

        if let Some(observations) = presentation_observations {
            let base_version = previous_version
                .ok_or_else(|| other_io_error("presentation commit requires canonical Main"))?;
            self.write_default_bytes(
                &abs_dir.join(session_metadata::FILE_NAME),
                session_metadata::encode(session, Some(base_version))?,
                guards,
            )
            .await?;
            for (path, bytes) in observations {
                self.write_default_bytes(&path, bytes, guards).await?;
            }
            let (revision_path, revision) = self
                .publish_default_search_revision(&abs_dir, guards)
                .await?;
            self.upsert_index_from_session_inner(
                session,
                rel_path,
                false,
                None,
                Some(guards.clone()),
            )
            .await?;
            self.search_index_queue
                .enqueue_upsert(session, revision_path, revision);
            return Ok(presentation_candidate);
        }
        // Refresh the runtime sidecar BEFORE session.json. If the process
        // crashes between the two writes, the sidecar then carries a
        // control-plane that is at least as fresh as session.json, and the
        // load-time overlay (sidecar wins for non-message fields) stays correct.
        // Writing session.json first could leave a stale sidecar that silently
        // reverts the just-saved control-plane on the next load.
        // Both buffers were preflighted before this publisher prepared directories.

        #[cfg(any(test, feature = "test-utils"))]
        self.maybe_pause_full_save_at_main(&session.id, false).await;

        let filesystem_started = Instant::now();
        let root_proof_prepared = self
            .prepare_root_tool_proof_for_full_save(&abs_dir, session, guards)
            .await?;
        if root_proof_prepared {
            self.maybe_fail_root_tool_proof(root_context::RootToolProofFault::Prepared)?;
        }
        let supervisor_proof_prepared = self
            .prepare_supervisor_proof_for_full_save(&abs_dir, session, guards)
            .await?;
        if supervisor_proof_prepared {
            self.maybe_fail_supervisor_proof(supervisor_proof::SupervisorProofFault::Prepared)?;
        }
        let runtime_path = abs_dir.join(RUNTIME_SIDECAR_FILE);
        // Staging never publishes Main or the search revision. Join all jobs
        // even on failure. Authority is checked again at each ordered rename.
        let revision_path = abs_dir.join(SEARCH_INDEX_REVISION_FILE);
        let revision = Uuid::new_v4().to_string();
        let incremental = guards.root_actor.is_some()
            && session.kind == SessionKind::Root
            && session.authority_identity.is_ordinary()
            && guards.input.is_none()
            && guards.scoped_loop.is_none()
            && guards.root_mode_context.is_none()
            && guards.resident_idle_assignment.is_none()
            && guards.once_response_handoff.is_none()
            && guards.parent_question_answer.is_none()
            && guards.scoped_input.is_none()
            && !guards.root_outcome_finalized
            && !root_proof_prepared
            && !supervisor_proof_prepared
            && previous_version.is_some()
            && session.pending_question.is_none()
            && mutation.is_none()
            && session
                .agent_runtime_state
                .as_ref()
                .is_some_and(|s| s.status == bamboo_domain::AgentStatusState::Running);
        let staging_started = Instant::now();
        let (deferred_runtime, main, search) = if let Some(admission) =
            guards.resident_idle_assignment.as_ref()
        {
            if admission.is_cancelled() {
                return Err(resident_idle_assignment::cancelled());
            }
            let previous = previous_sidecar
                .as_ref()
                .or(save.previous_main.as_ref())
                .ok_or_else(|| {
                    other_io_error("idle resident assignment requires an existing Child")
                })?;
            // Keep the prior control plane readable until Main publishes the
            // matching receipt. After publication Main can also supply the
            // control plane if the final sidecar projection was interrupted.
            let mut prepared = runtime_sidecar_snapshot(previous);
            let receipt = session
                .metadata
                .get(resident_idle_assignment::RECEIPT)
                .ok_or_else(|| {
                    other_io_error("idle resident assignment is missing its Main receipt")
                })?;
            prepared
                .metadata
                .insert(resident_idle_assignment::PREPARED.into(), receipt.clone());
            self.write_default_bytes(&runtime_path, serde_json::to_vec_pretty(&prepared)?, guards)
                .await?;
            (
                Some(runtime_bytes),
                default_actor_context::MainWrite::Resident(session_bytes),
                None,
            )
        } else if guards.scoped_loop.is_some() {
            // A scoped writer retains the delivery guard continuously through
            // history preparation, rollback, publication and directory sync.
            self.write_default_bytes(&runtime_path, runtime_bytes, guards)
                .await?;
            (
                None,
                default_actor_context::MainWrite::Scoped(session_bytes, rows),
                None,
            )
        } else {
            let manifest_len = session_bytes.len();
            let write_runtime = async {
                if incremental {
                    let started = Instant::now();
                    let plan = joint_runtime::plan(
                        &runtime_path,
                        session,
                        &runtime_snapshot,
                        manifest_len,
                    )
                    .await?;
                    tracing::debug!(target: "bamboo.session_persistence", phase = "checkpoint_runtime",
                        action = match &plan {
                            joint_runtime::Publication::Reuse => "reuse",
                            joint_runtime::Publication::Install(_) => "install",
                            joint_runtime::Publication::Separate => "separate",
                        },
                        plan_us = started.elapsed().as_micros() as u64,
                        "Checkpoint runtime plan selected");
                    match plan {
                        joint_runtime::Publication::Reuse => return Ok(()),
                        joint_runtime::Publication::Install(marker) => {
                            return self
                                .write_default_bytes(&runtime_path, marker, guards)
                                .await
                        }
                        joint_runtime::Publication::Separate => {}
                    }
                }
                self.write_default_bytes(&runtime_path, runtime_bytes, guards)
                    .await
            };
            let (sidecar, main, search) = tokio::join!(
                write_runtime,
                Self::stage_default_write(&path, session_bytes, rows, guards, incremental),
                Self::stage_default_write(
                    &revision_path,
                    revision.as_bytes().to_vec(),
                    None,
                    guards,
                    incremental
                ),
            );
            sidecar?;
            (
                None,
                default_actor_context::MainWrite::Staged(main?),
                Some(search?),
            )
        };
        if root_proof_prepared {
            self.maybe_fail_root_tool_proof(root_context::RootToolProofFault::Runtime)?;
        }
        if supervisor_proof_prepared {
            self.maybe_fail_supervisor_proof(supervisor_proof::SupervisorProofFault::Runtime)?;
        }
        #[cfg(feature = "test-utils")]
        self.check_full_save_fault(&session.id, false)?;
        #[cfg(feature = "test-utils")]
        if guards.once_response_handoff.is_some() {
            let mut fault = self.once_handoff_claim_fault.lock().unwrap();
            if fault.as_deref() == Some(&session.id) {
                fault.take();
                return Err(io::Error::other(
                    "injected Once handoff interruption before Main",
                ));
            }
        }
        // Choose projection ownership before publication. Advancing the
        // revision and the local Session list remains part of the write.
        let checkpoint = match &main {
            default_actor_context::MainWrite::Staged(staged) if incremental => {
                // A late failure can leave a complete record on disk. Evict
                // before the first possible append, including cancellation.
                let manifest = staged.manifest_digest()?;
                recent_history::invalidate(&path);
                Some(manifest)
            }
            _ => None,
        };
        let main_started = Instant::now();
        match main {
            default_actor_context::MainWrite::Resident(bytes) => {
                let admission = guards
                    .resident_idle_assignment
                    .as_ref()
                    .expect("resident admission");
                self.write_resident_idle_assignment_main(&path, bytes, guards, admission)
                    .await?;
            }
            default_actor_context::MainWrite::Scoped(bytes, rows) => {
                self.write_default_bytes_with_root_lease(&path, bytes, guards, rows)
                    .await?;
            }
            default_actor_context::MainWrite::Staged(main) => {
                self.publish_staged_default(main).await?;
            }
        }
        let main_elapsed = main_started.elapsed();
        self.persistence_metrics
            .record_provider_transcript_retention(retention);
        #[cfg(any(test, feature = "test-utils"))]
        self.maybe_pause_full_save_at_main(&session.id, true).await;
        #[cfg(feature = "test-utils")]
        self.check_full_save_fault(&session.id, true)?;
        if let Some(runtime_bytes) = deferred_runtime {
            self.write_default_bytes(&runtime_path, runtime_bytes, guards)
                .await?;
        }
        if root_proof_prepared {
            self.maybe_fail_root_tool_proof(root_context::RootToolProofFault::Main)?;
        }
        self.commit_root_tool_proof_after_full_save(&abs_dir, session, root_proof_prepared, guards)
            .await?;
        if root_proof_prepared {
            self.maybe_fail_root_tool_proof(root_context::RootToolProofFault::Committed)?;
        }
        self.commit_supervisor_proof_after_full_save(
            &abs_dir,
            session,
            supervisor_proof_prepared,
            guards,
        )
        .await?;
        if supervisor_proof_prepared {
            self.maybe_fail_supervisor_proof(supervisor_proof::SupervisorProofFault::Committed)?;
        }
        if let Some((path, bytes)) = profile_observation {
            self.write_default_bytes(&path, bytes, guards).await?;
        }
        if mutation.is_some() || previous_version.is_none() {
            self.write_default_bytes(
                &abs_dir.join(session_metadata::FILE_NAME),
                session_metadata::encode(session, None)?,
                guards,
            )
            .await?;
        }
        let revision = if let Some(search) = search {
            let expected = search.expected_revision(revision);
            self.publish_staged_default(search).await?;
            expected
        } else {
            self.write_default_bytes(&revision_path, revision.as_bytes().to_vec(), guards)
                .await?;
            revision
        };
        stages.filesystem_commit = filesystem_started.elapsed();

        let index_started = Instant::now();
        self.upsert_index_from_session_inner(session, rel_path, false, None, Some(guards.clone()))
            .await?;
        stages.index_publication = index_started.elapsed();

        let enqueue_started = Instant::now();
        let search_generation = if let Some(manifest) = checkpoint {
            self.search_index_queue
                .enqueue(SearchIndexMutation::Checkpoint(
                    checkpoint_projection::CheckpointProjection {
                        session_id: session.id.clone(),
                        lock: self.session_write_lock_path(&session.id),
                        revision_path,
                        revision,
                        manifest,
                    },
                ))
        } else {
            let generation =
                self.search_index_queue
                    .enqueue_upsert(session, revision_path, revision);
            self.publish_recent_history(&path, session).await;
            generation
        };
        stages.search_enqueue = enqueue_started.elapsed();
        let index_entry_count = self.index.read().await.sessions.len();
        self.persistence_metrics
            .record_provider_transcript(&persisted.provider_transcript);
        let total = total_started.elapsed();
        if incremental {
            tracing::debug!(
                target: "bamboo.session_persistence",
                phase = "checkpoint_stages",
                before_publish_us = publication_started.duration_since(total_started).as_micros() as u64,
                serialization_us = stages.serialization.as_micros() as u64,
                staging_us = main_started.duration_since(staging_started).as_micros() as u64,
                main_publish_us = main_elapsed.as_micros() as u64,
                filesystem_us = stages.filesystem_commit.as_micros() as u64,
                index_us = stages.index_publication.as_micros() as u64,
                elapsed_us = total.as_micros() as u64,
                "Active Root checkpoint completed"
            );
        }
        self.persistence_metrics.record_save(
            SaveKind::Full,
            total,
            stages,
            serialized_bytes,
            session.messages.len(),
            index_entry_count,
        );
        tracing::debug!(
            target: "bamboo.session_persistence",
            session_id = %session.id,
            save_type = "full",
            phase = "durable_commit",
            serialized_bytes,
            message_count = session.messages.len(),
            index_entry_count,
            search_generation,
            total_ms = total.as_millis() as u64,
            "session durable commit completed; search indexing deferred"
        );
        Ok((profile || mutation.is_some()).then(|| session.clone()))
    }
}
