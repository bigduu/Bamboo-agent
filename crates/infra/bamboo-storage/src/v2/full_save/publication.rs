//! Ordered publication of a reconciled full save under the original writer guards.

use super::*;
use default_actor_context::StagedDefault;
use root_context::RootToolProofFault;
use supervisor_proof::SupervisorProofFault;

struct SaveBuffers {
    main: Vec<u8>,
    rows: Option<Vec<u8>>,
    runtime: Vec<u8>,
}

impl SaveBuffers {
    fn serialized_bytes(&self) -> usize {
        self.runtime
            .len()
            .saturating_add(self.main.len())
            .saturating_add(
                self.rows
                    .as_ref()
                    .map_or(0, |rows| rows.len().saturating_sub(1)),
            )
    }
}

struct PreparedProofs {
    root: bool,
    supervisor: bool,
}

// Keep the admission and deferred sidecar with the resident Main, and the
// search revision with the Main it was staged alongside. A scoped writer
// never owns a temporary file or a deferred sidecar.
enum MainWrite<'a> {
    Resident {
        main: Vec<u8>,
        admission: &'a bamboo_domain::AdmissionGate,
        runtime: Vec<u8>,
    },
    Scoped {
        main: Vec<u8>,
        rows: Option<Vec<u8>>,
    },
    Staged {
        search: StagedDefault,
        main: StagedDefault,
    },
}

// Only the resident path has a second sidecar write. Only the ordinary
// path can publish an already staged revision.
enum AfterMain {
    Runtime(Vec<u8>),
    Complete,
    Revision(StagedDefault),
}

struct Publication<'a> {
    store: &'a SessionStoreV2,
    session: &'a Session,
    guards: &'a Arc<DefaultWriterGuards>,
    directory: &'a Path,
    main: &'a Path,
    runtime: PathBuf,
    revision: PathBuf,
}

impl<'a> Publication<'a> {
    async fn prepare_proofs(&self) -> io::Result<PreparedProofs> {
        let root = self
            .store
            .prepare_root_tool_proof_for_full_save(self.directory, self.session, self.guards)
            .await?;
        if root {
            self.store
                .maybe_fail_root_tool_proof(RootToolProofFault::Prepared)?;
        }
        let supervisor = self
            .store
            .prepare_supervisor_proof_for_full_save(self.directory, self.session, self.guards)
            .await?;
        if supervisor {
            self.store
                .maybe_fail_supervisor_proof(SupervisorProofFault::Prepared)?;
        }
        Ok(PreparedProofs { root, supervisor })
    }

    fn incremental(&self, proofs: &PreparedProofs, has_previous: bool, presentation: bool) -> bool {
        let guards = self.guards;
        let session = self.session;
        guards.root_actor.is_some()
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
            && !proofs.root
            && !proofs.supervisor
            && has_previous
            && session.pending_question.is_none()
            && !presentation
            && session
                .agent_runtime_state
                .as_ref()
                .is_some_and(|s| s.status == bamboo_domain::AgentStatusState::Running)
    }

    async fn stage_runtime(
        &self,
        incremental: bool,
        manifest_len: usize,
        runtime_snapshot: &Session,
        runtime_bytes: Vec<u8>,
    ) -> io::Result<()> {
        if incremental {
            let started = Instant::now();
            let plan =
                joint_runtime::plan(&self.runtime, self.session, runtime_snapshot, manifest_len)
                    .await?;
            tracing::debug!(
                target: "bamboo.session_persistence",
                phase = "checkpoint_runtime",
                action = match &plan {
                    joint_runtime::Publication::Reuse => "reuse",
                    joint_runtime::Publication::Install(_) => "install",
                    joint_runtime::Publication::Separate => "separate",
                },
                plan_us = started.elapsed().as_micros() as u64,
                "Checkpoint runtime plan selected"
            );
            match plan {
                joint_runtime::Publication::Reuse => return Ok(()),
                joint_runtime::Publication::Install(marker) => {
                    return self
                        .store
                        .write_default_bytes(&self.runtime, marker, self.guards)
                        .await
                }
                joint_runtime::Publication::Separate => {}
            }
        }
        self.store
            .write_default_bytes(&self.runtime, runtime_bytes, self.guards)
            .await
    }

    async fn stage(
        &self,
        previous: Option<&Session>,
        buffers: SaveBuffers,
        runtime_snapshot: &Session,
        revision: &str,
        incremental: bool,
    ) -> io::Result<MainWrite<'a>> {
        let SaveBuffers {
            main,
            rows,
            runtime,
        } = buffers;
        if let Some(admission) = self.guards.resident_idle_assignment.as_ref() {
            if admission.is_cancelled() {
                return Err(resident_idle_assignment::cancelled());
            }
            let previous = previous.ok_or_else(|| {
                other_io_error("idle resident assignment requires an existing Child")
            })?;
            // Keep the prior control plane readable until Main publishes the
            // matching receipt. After publication Main can also supply the
            // control plane if the final sidecar projection was interrupted.
            let mut prepared = runtime_sidecar_snapshot(previous);
            let receipt = self
                .session
                .metadata
                .get(resident_idle_assignment::RECEIPT)
                .ok_or_else(|| {
                    other_io_error("idle resident assignment is missing its Main receipt")
                })?;
            prepared
                .metadata
                .insert(resident_idle_assignment::PREPARED.into(), receipt.clone());
            self.store
                .write_default_bytes(
                    &self.runtime,
                    serde_json::to_vec_pretty(&prepared)?,
                    self.guards,
                )
                .await?;

            return Ok(MainWrite::Resident {
                main,
                admission,
                runtime,
            });
        }
        if self.guards.scoped_loop.is_some() {
            // Keep the delivery guard through preparation, rollback and directory sync.
            self.store
                .write_default_bytes(&self.runtime, runtime, self.guards)
                .await?;
            return Ok(MainWrite::Scoped { main, rows });
        }
        // Join every job on failure. Check the sidecar first, then Main, then
        // the revision. Staging alone cannot publish Main or the revision.
        let (sidecar, main, search) = tokio::join!(
            self.stage_runtime(incremental, main.len(), runtime_snapshot, runtime),
            SessionStoreV2::stage_default_write(self.main, main, rows, self.guards, incremental),
            SessionStoreV2::stage_default_write(
                &self.revision,
                revision.as_bytes().to_vec(),
                None,
                self.guards,
                incremental
            )
        );
        sidecar?;
        Ok(MainWrite::Staged {
            main: main?,
            search: search?,
        })
    }

    fn before_main(&self, proofs: &PreparedProofs) -> io::Result<()> {
        if proofs.root {
            self.store
                .maybe_fail_root_tool_proof(RootToolProofFault::Runtime)?;
        }
        if proofs.supervisor {
            self.store
                .maybe_fail_supervisor_proof(SupervisorProofFault::Runtime)?;
        }
        #[cfg(feature = "test-utils")]
        self.store.check_full_save_fault(&self.session.id, false)?;
        #[cfg(feature = "test-utils")]
        if self.guards.once_response_handoff.is_some() {
            let mut fault = self.store.once_handoff_claim_fault.lock().unwrap();
            if fault.as_deref() == Some(&self.session.id) {
                fault.take();
                return Err(io::Error::other(
                    "injected Once handoff interruption before Main",
                ));
            }
        }

        Ok(())
    }

    async fn publish_main(&self, main: MainWrite<'_>) -> io::Result<AfterMain> {
        Ok(match main {
            MainWrite::Resident {
                main,
                admission,
                runtime,
            } => {
                self.store
                    .write_resident_idle_assignment_main(self.main, main, self.guards, admission)
                    .await?;
                AfterMain::Runtime(runtime)
            }
            MainWrite::Scoped { main, rows } => {
                self.store
                    .write_default_bytes_with_root_lease(self.main, main, self.guards, rows)
                    .await?;
                AfterMain::Complete
            }
            MainWrite::Staged { main, search } => {
                self.store.publish_staged_default(main).await?;
                AfterMain::Revision(search)
            }
        })
    }

    async fn commit_proofs(&self, proofs: PreparedProofs) -> io::Result<()> {
        if proofs.root {
            self.store
                .maybe_fail_root_tool_proof(RootToolProofFault::Main)?;
            self.store
                .commit_root_tool_proof_after_full_save(self.directory, self.session, self.guards)
                .await?;
            self.store
                .maybe_fail_root_tool_proof(RootToolProofFault::Committed)?;
        }
        if proofs.supervisor {
            self.store
                .commit_supervisor_proof_after_full_save(self.directory, self.session, self.guards)
                .await?;
            self.store
                .maybe_fail_supervisor_proof(SupervisorProofFault::Committed)?;
        }
        Ok(())
    }
}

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
        let (main, rows) = if guards.resident_idle_assignment.is_some() {
            (compact_main::serialize_main(persisted)?, None)
        } else {
            let (main, rows) = history_log::encode_session(persisted)?;
            (main, Some(rows))
        };
        let session = &*persisted;
        let runtime_snapshot =
            Self::runtime_snapshot_for_write(session, previous_sidecar.as_ref(), None);
        let buffers = SaveBuffers {
            main,
            rows,
            runtime: serde_json::to_vec_pretty(&runtime_snapshot)?,
        };
        let serialized_bytes = buffers.serialized_bytes();
        stages.serialization = serialization_started.elapsed();
        let root_id = Self::actor_tree_write_root(session);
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
                .actor_tree_runtime_availability_changed(session, &abs_dir, buffers.runtime.len())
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
        let publication = Publication {
            store: self,
            session,
            guards,
            directory: &abs_dir,
            main: &path,
            runtime: abs_dir.join(RUNTIME_SIDECAR_FILE),
            revision: abs_dir.join(SEARCH_INDEX_REVISION_FILE),
        };
        let proofs = publication.prepare_proofs().await?;
        let revision = Uuid::new_v4().to_string();
        let incremental =
            publication.incremental(&proofs, previous_version.is_some(), mutation.is_some());
        let staging_started = Instant::now();
        let main = publication
            .stage(
                previous_sidecar.as_ref().or(save.previous_main.as_ref()),
                buffers,
                &runtime_snapshot,
                &revision,
                incremental,
            )
            .await?;
        publication.before_main(&proofs)?;
        // Evict before the first possible append. Cancellation or a late
        // failure can still leave a complete checkpoint record on disk.
        let checkpoint = match &main {
            MainWrite::Staged { main, .. } if incremental => {
                let manifest = main.manifest_digest()?;
                recent_history::invalidate(&path);
                Some(manifest)
            }
            _ => None,
        };
        let main_started = Instant::now();
        let after_main = publication.publish_main(main).await?;
        let main_elapsed = main_started.elapsed();
        self.persistence_metrics
            .record_provider_transcript_retention(retention);
        #[cfg(any(test, feature = "test-utils"))]
        self.maybe_pause_full_save_at_main(&session.id, true).await;
        #[cfg(feature = "test-utils")]
        self.check_full_save_fault(&session.id, true)?;
        let search = match after_main {
            AfterMain::Runtime(runtime) => {
                self.write_default_bytes(&publication.runtime, runtime, guards)
                    .await?;
                None
            }
            AfterMain::Complete => None,
            AfterMain::Revision(search) => Some(search),
        };
        publication.commit_proofs(proofs).await?;
        let revision_path = publication.revision;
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
        Ok(presentation_candidate.or_else(|| profile.then(|| persisted.clone())))
    }
}
