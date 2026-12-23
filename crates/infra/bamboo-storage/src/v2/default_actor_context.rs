//! Default writers observe Actor authority; they never initialize or repair it.
//! This fence does not cover the independent Task/management/startup writers.

use super::*;
use bamboo_domain::{ActorDirectoryEntry, ActorLogicalState, SessionAuthorityConflict};

pub(super) enum MainWrite {
    Resident(Vec<u8>),
    Scoped(Vec<u8>, Option<Vec<u8>>),
    Staged(StagedDefault),
}

// Field order matters on cancellation. Roll back history before unlocking
// the Session, even when the blocking task returns after its caller exits.
pub(super) struct StagedDefault {
    replacement: StagedReplacement,
    guards: Arc<DefaultWriterGuards>,
}

impl StagedDefault {
    // Both rename and append publish history.main as the logical manifest.
    pub(super) fn manifest_digest(&self) -> io::Result<[u8; 32]> {
        self.replacement
            .history
            .as_ref()
            .map(|h| Sha256::digest(&h.main).into())
            .ok_or_else(|| io::Error::other("missing staged checkpoint manifest"))
    }

    pub(super) fn expected_revision(&self, fresh: String) -> String {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Replacement::Revision(append) = &self.replacement.action {
            return append.expected.clone();
        }
        fresh
    }
}

// Field order releases Session, Task, lifecycle, reversing acquisition order.
pub(super) struct DefaultWriterGuards {
    pub(super) root_mode_context: Option<super::root_context::RootModeContextWrite>,
    pub(super) root_actor: Option<super::root_actor_runtime::RootActorWriteProof>,
    pub(super) child_actor: Option<super::child_actor_runtime::ChildActorWriteProof>,
    pub(super) child_input: Option<super::child_actor_runtime::ChildActorInputProof>,
    pub(super) child_steering_draft: Option<Message>,
    pub(super) resident_idle_assignment: Option<bamboo_domain::AdmissionGate>,
    pub(super) root_origin: Option<super::root_actor_runtime::RootActorWriteProof>,
    pub(super) parent_question_answer:
        Option<super::parent_question_answer_proof::ParentQuestionAnswerProof>,
    pub(super) input: Option<super::root_actor_input::RootActorInputProof>,
    pub(super) root_outcome_finalized: bool,
    pub(super) once_response_handoff: Option<bamboo_domain::ResponseOccurrence>,
    pub(super) _input_filesystem: Option<crate::session_inbox::OwnedFilesystem>,
    pub(super) scoped_loop: Option<super::scoped_loop_control::ScopedLoopWriteProof>,
    pub(super) scoped_input: Option<super::scoped_loop_control::ScopedLoopInputProof>,
    pub(crate) physical: Arc<DefaultWriterPhysicalGuards>,
}

// Inbox jobs retain only these acquired guards, never the enclosing writer
// which also owns the Inbox filesystem. This keeps the ownership graph acyclic.
pub(crate) struct DefaultWriterPhysicalGuards {
    // Retain the complete acquired scope in canonical and Inbox jobs alike.
    tree: std::sync::Mutex<Option<ActorTreeWriteGuard>>,
    _session: Option<SessionWriteGuard>,
    _root_session: Option<SessionWriteGuard>,
    _supervisor: Option<Arc<super::supervisor_management::SupervisorFollowupGuard>>,
    authority: Option<RetainedWriterAuthority>,
    _task: Option<TaskGuard>,
    _lifecycle: Option<LifecycleGuard>,
}

enum RetainedWriterAuthority {
    SupervisedCreation {
        _guard: Arc<super::supervisor_management::SupervisorManagementGuards>,
    },
    HostScopedCreation {
        _guard: Arc<super::host_session_scope::HostScopedSessionGuards>,
    },
    SupervisorApproval {
        guard: Box<super::CurrentUserTargetGuard>,
    },
}

enum TaskGuard {
    Shared {
        _guard: RuntimeTaskTransactionReadGuard,
    },
    Exclusive {
        _guard: RuntimeTaskTransactionWriteGuard,
    },
}
pub(super) enum LifecycleGuard {
    Shared { _guard: SessionLifecycleReadGuard },
    Exclusive { _guard: SessionLifecycleWriteGuard },
}

impl LifecycleGuard {
    pub(super) fn retains_exclusive(&self) -> bool {
        matches!(self, Self::Exclusive { .. })
    }
}

impl DefaultWriterGuards {
    pub(super) fn shared(
        lifecycle: SessionLifecycleReadGuard,
        task: RuntimeTaskTransactionReadGuard,
        session: SessionWriteGuard,
    ) -> Arc<Self> {
        Self::shared_with_root_actor(lifecycle, task, session, None)
    }

    pub(super) fn shared_with_root_actor(
        lifecycle: SessionLifecycleReadGuard,
        task: RuntimeTaskTransactionReadGuard,
        session: SessionWriteGuard,
        root_actor: Option<super::root_actor_runtime::RootActorWriteProof>,
    ) -> Arc<Self> {
        Self::with_shared_task(
            LifecycleGuard::Shared { _guard: lifecycle },
            task,
            session,
            root_actor,
        )
    }

    pub(super) fn root_birth(
        lifecycle: SessionLifecycleWriteGuard,
        task: RuntimeTaskTransactionReadGuard,
        session: SessionWriteGuard,
    ) -> Arc<Self> {
        Self::with_shared_task(
            LifecycleGuard::Exclusive { _guard: lifecycle },
            task,
            session,
            None,
        )
    }

    fn with_shared_task(
        lifecycle: LifecycleGuard,
        task: RuntimeTaskTransactionReadGuard,
        session: SessionWriteGuard,
        root_actor: Option<super::root_actor_runtime::RootActorWriteProof>,
    ) -> Arc<Self> {
        Arc::new(Self {
            root_mode_context: None,
            root_actor,
            child_actor: None,
            child_input: None,
            child_steering_draft: None,
            resident_idle_assignment: None,
            root_origin: None,
            parent_question_answer: None,
            input: None,
            root_outcome_finalized: false,
            once_response_handoff: None,
            _input_filesystem: None,
            scoped_loop: None,
            scoped_input: None,
            physical: Arc::new(DefaultWriterPhysicalGuards {
                tree: std::sync::Mutex::new(None),
                _session: Some(session),
                _root_session: None,
                _supervisor: None,
                authority: None,
                _task: Some(TaskGuard::Shared { _guard: task }),
                _lifecycle: Some(lifecycle),
            }),
        })
    }

    /// Check the actual retained owner, including the creation scopes that
    /// enclose these physical guards. A preflight flag is never sufficient.
    pub(super) fn retains_exclusive_lifecycle(&self) -> bool {
        self.physical
            ._lifecycle
            .as_ref()
            .is_some_and(LifecycleGuard::retains_exclusive)
            || match self.physical.authority.as_ref() {
                Some(RetainedWriterAuthority::SupervisedCreation { _guard }) => {
                    _guard.retains_exclusive_lifecycle()
                }
                Some(RetainedWriterAuthority::HostScopedCreation { _guard }) => {
                    _guard.retains_exclusive_lifecycle()
                }
                _ => false,
            }
    }

    pub(super) fn exclusive(
        lifecycle: SessionLifecycleWriteGuard,
        task: RuntimeTaskTransactionWriteGuard,
        session: SessionWriteGuard,
    ) -> Arc<Self> {
        Arc::new(Self {
            root_mode_context: None,
            root_actor: None,
            child_actor: None,
            child_input: None,
            child_steering_draft: None,
            resident_idle_assignment: None,
            root_origin: None,
            parent_question_answer: None,
            input: None,
            root_outcome_finalized: false,
            once_response_handoff: None,
            _input_filesystem: None,
            scoped_loop: None,
            scoped_input: None,
            physical: Arc::new(DefaultWriterPhysicalGuards {
                tree: std::sync::Mutex::new(None),
                _session: Some(session),
                _root_session: None,
                _supervisor: None,
                authority: None,
                _task: Some(TaskGuard::Exclusive { _guard: task }),
                _lifecycle: Some(LifecycleGuard::Exclusive { _guard: lifecycle }),
            }),
        })
    }

    pub(super) fn scoped_loop(
        authority: super::supervisor_management::SupervisorFollowupGuard,
        root_actor: Option<super::root_actor_runtime::RootActorWriteProof>,
        proof: super::scoped_loop_control::ScopedLoopWriteProof,
    ) -> Arc<Self> {
        Arc::new(Self {
            root_mode_context: None,
            root_actor,
            child_actor: None,
            child_input: None,
            child_steering_draft: None,
            resident_idle_assignment: None,
            root_origin: None,
            parent_question_answer: None,
            input: None,
            root_outcome_finalized: false,
            once_response_handoff: None,
            _input_filesystem: None,
            scoped_loop: Some(proof),
            scoped_input: None,
            physical: Arc::new(DefaultWriterPhysicalGuards {
                tree: std::sync::Mutex::new(None),
                _session: None,
                _root_session: None,
                _supervisor: Some(Arc::new(authority)),
                authority: None,
                _task: None,
                _lifecycle: None,
            }),
        })
    }

    pub(super) fn supervisor_approval(
        authority: super::CurrentUserTargetGuard,
        root_actor: super::root_actor_runtime::RootActorWriteProof,
    ) -> Arc<Self> {
        Self::with_retained_authority(
            RetainedWriterAuthority::SupervisorApproval {
                guard: Box::new(authority),
            },
            Some(root_actor),
        )
    }

    pub(super) fn supervised_creation(
        authority: Arc<super::supervisor_management::SupervisorManagementGuards>,
    ) -> Arc<Self> {
        Self::with_retained_authority(
            RetainedWriterAuthority::SupervisedCreation { _guard: authority },
            None,
        )
    }

    pub(super) fn host_creation(
        authority: Arc<super::host_session_scope::HostScopedSessionGuards>,
    ) -> Arc<Self> {
        Self::with_retained_authority(
            RetainedWriterAuthority::HostScopedCreation { _guard: authority },
            None,
        )
    }

    fn with_retained_authority(
        authority: RetainedWriterAuthority,
        root_actor: Option<super::root_actor_runtime::RootActorWriteProof>,
    ) -> Arc<Self> {
        Arc::new(Self {
            root_mode_context: None,
            root_actor,
            child_actor: None,
            child_input: None,
            child_steering_draft: None,
            resident_idle_assignment: None,
            root_origin: None,
            parent_question_answer: None,
            input: None,
            root_outcome_finalized: false,
            once_response_handoff: None,
            _input_filesystem: None,
            scoped_loop: None,
            scoped_input: None,
            physical: Arc::new(DefaultWriterPhysicalGuards {
                tree: std::sync::Mutex::new(None),
                _session: None,
                _root_session: None,
                _supervisor: None,
                authority: Some(authority),
                _task: None,
                _lifecycle: None,
            }),
        })
    }

    pub(super) fn hold_tree(&self, tree: ActorTreeWriteGuard) {
        *self.physical.tree.lock().expect("Actor tree writer guard") = Some(tree);
    }

    pub(super) fn retains_tree_for(&self, root_id: &str) -> bool {
        match self.physical.authority.as_ref() {
            Some(RetainedWriterAuthority::HostScopedCreation { _guard }) => {
                _guard.holds_tree(root_id)
            }
            Some(RetainedWriterAuthority::SupervisorApproval { guard }) => {
                guard._authority.holds_tree(root_id)
            }
            _ => false,
        }
    }

    pub(super) fn shared_with_root_origin(
        lifecycle: SessionLifecycleReadGuard,
        task: RuntimeTaskTransactionReadGuard,
        child: SessionWriteGuard,
        root: Option<SessionWriteGuard>,
        origin: Option<super::root_actor_runtime::RootActorWriteProof>,
    ) -> Arc<Self> {
        let mut guards = Self::shared(lifecycle, task, child);
        let unique = Arc::get_mut(&mut guards).expect("fresh answer writer");
        unique.root_origin = origin;
        Arc::get_mut(&mut unique.physical)
            .expect("fresh physical guards")
            ._root_session = root;
        guards
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InitializedMarker {
    schema_version: u32,
    actor_id: String,
    session_created_at: DateTime<Utc>,
}

// Invalid includes nonregular files, read errors and malformed bytes. Two
// absent files alone retain the legacy boundary; arbitrary external deletion
// of both files is indistinguishable from legacy with the existing schema.
enum ObservedFile {
    Absent,
    Bytes(Vec<u8>),
    Invalid,
}

fn permits_unfenced_context(
    record: &ObservedFile,
    marker: &ObservedFile,
    durable: Option<&Session>,
) -> bool {
    if matches!(
        (record, marker),
        (ObservedFile::Absent, ObservedFile::Absent)
    ) {
        return true;
    }
    let (ObservedFile::Bytes(record), ObservedFile::Bytes(marker), Some(durable)) =
        (record, marker, durable)
    else {
        return false;
    };
    let Ok(record) = serde_json::from_slice::<ActorDirectoryEntry>(record) else {
        return false;
    };
    let Ok(marker) = serde_json::from_slice::<InitializedMarker>(marker) else {
        return false;
    };
    record.validate().is_ok()
        && record.actor.matches_session(durable)
        && marker.schema_version == bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION
        && marker.actor_id == durable.id
        && marker.session_created_at == durable.created_at
        && record.actor.current_attempt == 0
        && record.actor.state == ActorLogicalState::Cold
        && record.activation.is_none()
}

fn context_conflict() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        SessionAuthorityConflict(
            "Unfenced Actor context mutation is unsupported after activation or when authority is unknown".into(),
        ),
    )
}

async fn observe_file(path: &Path) -> ObservedFile {
    match fs::symlink_metadata(path).await {
        Ok(meta) if meta.file_type().is_file() => {
            match super::cold_main::read_state_file(path).await {
                Ok(bytes) => ObservedFile::Bytes(bytes),
                Err(_) => ObservedFile::Invalid,
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => ObservedFile::Absent,
        _ => ObservedFile::Invalid,
    }
}

fn parse_session(file: &ObservedFile, main: bool) -> Option<Session> {
    match file {
        ObservedFile::Bytes(bytes) => {
            if main {
                compact_main::validate_full_main(bytes).ok()?;
            }
            let mut session: Session = serde_json::from_slice(bytes).ok()?;
            // Same canonical legacy Root spelling accepted by strict V2 reads.
            if session.kind == SessionKind::Root && session.root_session_id.is_empty() {
                session.root_session_id = session.id.clone();
            }
            Some(session)
        }
        _ => None,
    }
}

fn runtime_context(session: &Session) -> io::Result<serde_json::Value> {
    serde_json::to_value((
        &session.conversation_summary,
        &session.compression_events,
        &session.model_context_state,
    ))
    .map_err(|error| other_io_error(error.to_string()))
}

fn main_context(session: &Session, messages: &[Message]) -> io::Result<serde_json::Value> {
    serde_json::to_value((
        messages,
        &session.provider_transcript,
        session
            .runtime_metadata
            .as_ref()
            .and_then(|meta| meta.session_inbox_admission.as_ref()),
    ))
    .map_err(|error| other_io_error(error.to_string()))
}

impl SessionStoreV2 {
    /// Reserve a Work on an existing ordinary Root. Its running Actor, a
    /// concurrent delivery, and the persisted Root are checked under the
    /// same physical writers that own ordinary input/activation. The Host
    /// publishes its dispatch intent only after these checks have passed.
    pub async fn bind_idle_work_root<T, E>(
        &self,
        inbox: &crate::session_inbox::FileSessionInbox,
        session_id: &str,
        prepare: impl FnOnce(&Session, Option<String>) -> Result<(String, T), E>,
    ) -> Result<T, E>
    where
        E: From<io::Error>,
    {
        use crate::session_inbox::{empty_live_bootstrap_generation_locked, InboxAuthority};
        use bamboo_domain::AgentStatusState;

        const DISPATCH: &str = "ticket.runtime.dispatch.v1";
        let conflict = |reason| io::Error::new(io::ErrorKind::WouldBlock, reason);
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self.acquire_session_maintenance_lock(session_id).await?;
        let mut guards = DefaultWriterGuards::shared(lifecycle, task, writer);
        let mut root = self.peer_delivery_session(session_id, session_id).await?;
        if root.kind != SessionKind::Root
            || !root.authority_identity.is_ordinary()
            || root.root_session_id != root.id
            || root.parent_session_id.is_some()
            || root.metadata.contains_key(DISPATCH)
            || root.has_runtime_wait()
            || bamboo_domain::pending_permission_occurrence(&root).is_some()
            || matches!(
                root.last_run_status().as_deref(),
                Some("pending" | "running" | "suspended")
            )
            || root.agent_runtime_state.as_ref().is_some_and(|runtime| {
                matches!(
                    runtime.status,
                    AgentStatusState::Initializing
                        | AgentStatusState::Running
                        | AgentStatusState::Suspended
                        | AgentStatusState::Finalizing
                ) || runtime.tools.active_tool_calls != 0
            })
        {
            return Err(conflict("Work requires an idle, unbound ordinary Root").into());
        }

        let root_dir = self.sessions_dir.join(session_id);
        let (record, marker) = self.default_actor_observation(&root_dir).await;
        let prior_activation = match (record, marker) {
            (ObservedFile::Absent, ObservedFile::Absent) => None,
            (ObservedFile::Bytes(record), ObservedFile::Bytes(marker)) => {
                let entry: ActorDirectoryEntry =
                    serde_json::from_slice(&record).map_err(io::Error::other)?;
                let marker: InitializedMarker =
                    serde_json::from_slice(&marker).map_err(io::Error::other)?;
                if entry.validate().is_err()
                    || !entry.actor.matches_session(&root)
                    || marker.actor_id != root.id
                    || marker.session_created_at != root.created_at
                    || marker.schema_version != bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION
                    || matches!(
                        entry.actor.state,
                        ActorLogicalState::Active | ActorLogicalState::Retired
                    )
                    || entry
                        .activation
                        .as_ref()
                        .is_some_and(|activation| activation.status.is_live())
                {
                    return Err(conflict("Work target Actor is busy or changed").into());
                }
                entry.activation.map(|activation| activation.activation_id)
            }
            _ => return Err(conflict("Work target Actor authority is unavailable").into()),
        };

        let (directory, filesystem) = inbox
            .filesystem_with_authority(
                session_id,
                InboxAuthority::Root {
                    _guard: guards.physical.clone(),
                },
            )
            .await
            .map_err(io::Error::other)?;
        if directory != root_dir.join("inbox") {
            return Err(conflict("Work target Inbox changed").into());
        }
        Arc::get_mut(&mut guards)
            .expect("new Work writer is private")
            ._input_filesystem = Some(filesystem.clone());
        Self::default_writer_job(&guards, move || {
            empty_live_bootstrap_generation_locked(&directory, &filesystem)
        })
        .await?;

        // Check the canonical writer before the Host commits its ledger intent.
        self.check_default_actor_context(&root, &root_dir, true, None)
            .await?;
        reject_incompatible_session_write(&root)?;
        let (dispatch, result) = prepare(&root, prior_activation)?;
        root.metadata.insert(DISPATCH.into(), dispatch);
        root.metadata_version = root
            .metadata_version
            .checked_add(1)
            .ok_or_else(|| io::Error::other("Work target metadata revision exhausted"))?;
        self.save_session_after_lock(&root, Instant::now(), &guards, None)
            .await?;
        Ok(result)
    }

    /// Ingress routing only: activated or unknown ordinary Root authority
    /// requires queued input. This never initializes authority or permits a
    /// default write; that writer rechecks its physical authority at commit.
    pub async fn root_actor_input_required(&self, session: &Session) -> io::Result<bool> {
        if session.kind != SessionKind::Root || !session.authority_identity.is_ordinary() {
            return Ok(false);
        }
        let directory = self.abs_path_from_rel(&Self::default_writer_rel_path(session)?);
        let (record, marker) = self.default_actor_observation(&directory).await;
        Ok(!permits_unfenced_context(&record, &marker, Some(session)))
    }

    /// Find the successful Actor that owns the saved wait. A read outside the
    /// physical writer only supplies an observation for the check under lock.
    pub(super) async fn child_wait_expiry_activation_id(
        &self,
        session: &Session,
        run_id: &str,
    ) -> io::Result<Option<String>> {
        let directory = self.abs_path_from_rel(&Self::default_writer_rel_path(session)?);
        let (ObservedFile::Bytes(record), ObservedFile::Bytes(marker)) =
            self.default_actor_observation(&directory).await
        else {
            return Ok(None);
        };
        let record = serde_json::from_slice::<ActorDirectoryEntry>(&record)?;
        let marker = serde_json::from_slice::<InitializedMarker>(&marker)?;
        if record.validate().is_err()
            || !record.actor.matches_session(session)
            || marker.schema_version != bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION
            || marker.actor_id != session.id
            || marker.session_created_at != session.created_at
        {
            return Ok(None);
        }
        let Some(activation) = record.activation.filter(|activation| {
            activation.status == bamboo_domain::ActorActivationStatus::Succeeded
        }) else {
            return Ok(None);
        };
        // Ordinary runtime records can use the Session ID as their run ID.
        // The writer observation binds the saved wait to the actual Actor.
        let owns_wait = if Self::has_root_runtime_observation(session) {
            super::child_wait_control_plane::runtime(session).run_id == run_id
                && Self::root_runtime_matches_activation(session, &activation.fence())?
        } else {
            // Older snapshots can prove ownership through an exact run match.
            activation.run_id == run_id
        };
        Ok(owns_wait.then_some(activation.activation_id))
    }

    /// File presence only selects a lock mode. It grants no identity, repair,
    /// permission or vacancy: the ordinary canonical pair/proof checks remain
    /// mandatory under the final physical writer guards.
    pub(super) async fn root_has_birth_files(&self, id: &str) -> io::Result<bool> {
        validate_session_id(id)?;
        let directory = self.sessions_dir.join(id);
        for name in ["session.json", RUNTIME_SIDECAR_FILE] {
            match fs::symlink_metadata(directory.join(name)).await {
                Ok(meta) if meta.file_type().is_file() => return Ok(true),
                Ok(_) => {
                    return Err(other_io_error("Root birth source is not a regular file"));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }

    /// Final fence shared by all default full/runtime writers, including
    /// callers other than Storage::save_session. Never recreate a missing
    /// Root from a runtime checkpoint or a caller retaining only shared scope.
    pub(super) async fn check_root_birth_guards(
        &self,
        session: &Session,
        guards: &DefaultWriterGuards,
        full: bool,
    ) -> io::Result<()> {
        if session.kind == SessionKind::Root
            && !self.root_has_birth_files(&session.id).await?
            && (!full || !guards.retains_exclusive_lifecycle())
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                SessionAuthorityConflict(
                    "new Root birth requires exclusive lifecycle ownership".into(),
                ),
            ));
        }
        Ok(())
    }

    pub(super) async fn lock_default_writer_lifecycle(
        &self,
    ) -> io::Result<SessionLifecycleReadGuard> {
        match self.lock_session_lifecycle_shared().await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Preserve the existing Task-lock first-use recovery when an
                // embedding removes an idle home. This initializes the lock
                // parent only; no Session/Actor context is published here.
                let home = self.bamboo_home_dir.clone();
                tokio::task::spawn_blocking(move || std::fs::create_dir_all(home))
                    .await
                    .map_err(|error| {
                        other_io_error(format!("join default lock-parent creation: {error}"))
                    })??;
                self.lock_session_lifecycle_shared().await
            }
            result => result,
        }
    }

    // This deterministic placement helper does no directory or authority work.
    pub(super) fn default_writer_rel_path(session: &Session) -> io::Result<String> {
        validate_session_id(&session.id)?;
        match session.kind {
            SessionKind::Root => Ok(Self::root_rel_path(&session.id)),
            SessionKind::Child => {
                let root = session.root_session_id.trim();
                let parent = session.parent_session_id.as_deref().unwrap_or("").trim();
                if root.is_empty() || parent.is_empty() {
                    return Err(other_io_error(
                        "child session missing root_session_id/parent_session_id",
                    ));
                }
                validate_session_id(root)?;
                Ok(Self::child_rel_path(root, &session.id))
            }
        }
    }

    async fn default_actor_observation(&self, directory: &Path) -> (ObservedFile, ObservedFile) {
        // Read-only: do not call ActorDirectoryPort or a load/repair path here.
        let record = observe_file(&directory.join("actor-authority.json")).await;
        let marker = observe_file(&directory.join("actor-authority.initialized.json")).await;
        (record, marker)
    }

    /// An idle reassignment may replace the task only after the exact
    /// preceding Child run has reached a durable Actor terminal state.
    pub(super) async fn check_resident_idle_assignment_context(
        &self,
        incoming: &Session,
        directory: &Path,
        full: bool,
    ) -> io::Result<()> {
        if !full || incoming.kind != SessionKind::Child {
            return Err(context_conflict());
        }
        let (record, marker) = self.default_actor_observation(directory).await;
        if permits_unfenced_context(&record, &marker, None) {
            return Ok(());
        }
        let main = parse_session(&observe_file(&directory.join("session.json")).await, true)
            .ok_or_else(context_conflict)?;
        if permits_unfenced_context(&record, &marker, Some(&main)) {
            return Ok(());
        }
        let (ObservedFile::Bytes(record), ObservedFile::Bytes(marker)) = (record, marker) else {
            return Err(context_conflict());
        };
        let project = main
            .project_id_meta()
            .map(|raw| raw.parse())
            .transpose()
            .map_err(|_| context_conflict())?;
        super::actor_directory::validate_census_witnesses(
            &record,
            &marker,
            &main,
            project.as_ref(),
        )
        .map_err(|_| context_conflict())?;
        let entry: ActorDirectoryEntry =
            serde_json::from_slice(&record).map_err(|_| context_conflict())?;
        let activation = entry.activation.as_ref().ok_or_else(context_conflict)?;
        let side = Self::read_runtime_sidecar_at(&directory.join(RUNTIME_SIDECAR_FILE), &main.id)
            .await?
            .ok_or_else(context_conflict)?;
        if !entry.actor.matches_session(incoming)
            || !entry.actor.matches_session(&side)
            || !matches!(
                entry.actor.state,
                ActorLogicalState::Cold | ActorLogicalState::Failed
            )
            || activation.status.is_live()
            || activation.finished_at.is_none()
            || side.host_run_id() != Some(activation.run_id.as_str())
            || side.has_runtime_wait()
            || incoming.host_run_id() != side.host_run_id()
            || side.child_launch_generation().checked_add(1)
                != Some(incoming.child_launch_generation())
            || incoming.last_run_status().as_deref() != Some("pending")
        {
            return Err(context_conflict());
        }
        Ok(())
    }

    pub(super) async fn check_default_actor_context(
        &self,
        incoming: &Session,
        directory: &Path,
        full: bool,
        child_steering_draft: Option<&Message>,
    ) -> io::Result<()> {
        let (record, marker) = self.default_actor_observation(directory).await;
        if permits_unfenced_context(&record, &marker, None) {
            return Ok(());
        }
        // Main is the durable birth and history authority; runtime is the
        // actual published summary/compression/model context. No fallback to
        // embedded main context may authorize a protected reconstruction.
        let main = parse_session(&observe_file(&directory.join("session.json")).await, true);
        if permits_unfenced_context(&record, &marker, main.as_ref()) {
            return Ok(());
        }
        let side = parse_session(
            &observe_file(&directory.join(RUNTIME_SIDECAR_FILE)).await,
            false,
        );
        let (Some(main), Some(mut side)) = (main, side) else {
            return Err(context_conflict());
        };
        if super::resident_idle_assignment::prepared_assignment_committed(&main, &mut side) {
            side = super::runtime_sidecar_snapshot(&main);
        }
        // Only the locked, stopped-Child transaction can authorize relaxing
        // the Main equality check by one exact trailing draft message.
        let mut original_messages = incoming.messages.as_slice();
        if let Some(draft) = child_steering_draft {
            let (appended, original) = original_messages
                .split_last()
                .ok_or_else(context_conflict)?;
            if !full
                || incoming.kind != SessionKind::Child
                || serde_json::to_value(appended)? != serde_json::to_value(draft)?
            {
                return Err(context_conflict());
            }
            original_messages = original;
        }
        if side.is_initializing_planned_update_resume() {
            let ObservedFile::Bytes(record) = &record else {
                return Err(context_conflict());
            };
            let entry: ActorDirectoryEntry =
                serde_json::from_slice(record).map_err(|_| context_conflict())?;
            if let Some(activation) = &entry.activation {
                if Self::root_has_unstarted_planned_update_projection(&side, activation)?
                    && !Self::root_has_unstarted_planned_update_projection(incoming, activation)?
                {
                    return Err(context_conflict());
                }
            }
        }
        // Incoming birth/Project/tool authority still pass the original final
        // guards below this classifier. Here compare the actual canonical pair.
        if main.id != incoming.id
            || side.id != main.id
            || side.created_at != main.created_at
            || side.kind != main.kind
            || side.root_session_id != main.root_session_id
            || side.parent_session_id != main.parent_session_id
            || side.parent_created_at != main.parent_created_at
            || side.spawn_depth != main.spawn_depth
            || side.authority_identity != main.authority_identity
            || runtime_context(incoming)? != runtime_context(&side)?
            || (full
                && main_context(incoming, original_messages)?
                    != main_context(&main, &main.messages)?)
        {
            return Err(context_conflict());
        }
        Ok(())
    }

    // Missing runtime has no exact-context shortcut: only legacy or proven
    // inert Cold authority can admit reconstruction from the actual main.
    pub(super) async fn check_actor_reconstruction(
        &self,
        main: &Session,
        directory: &Path,
    ) -> io::Result<()> {
        let (record, marker) = self.default_actor_observation(directory).await;
        if permits_unfenced_context(&record, &marker, Some(main)) {
            Ok(())
        } else {
            Err(context_conflict())
        }
    }

    pub(super) async fn check_default_actor_clear(&self, directory: &Path) -> io::Result<()> {
        let (record, marker) = self.default_actor_observation(directory).await;
        if permits_unfenced_context(&record, &marker, None) {
            return Ok(());
        }
        let main = parse_session(&observe_file(&directory.join("session.json")).await, true);
        if permits_unfenced_context(&record, &marker, main.as_ref()) {
            Ok(())
        } else {
            Err(context_conflict())
        }
    }

    pub(super) async fn default_writer_job<T: Send + 'static>(
        guards: &Arc<DefaultWriterGuards>,
        job: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        Self::default_writer_runtime_job(guards, move |_, runtime| {
            let _retained_runtime = runtime;
            job()
        })
        .await
    }

    async fn default_writer_runtime_job<T: Send + 'static>(
        guards: &Arc<DefaultWriterGuards>,
        job: impl FnOnce(
                &DefaultWriterGuards,
                Option<Arc<dyn bamboo_domain::SessionRunDeliveryGuard>>,
            ) -> io::Result<T>
            + Send
            + 'static,
    ) -> io::Result<T> {
        let guards = Arc::clone(guards);
        tokio::task::spawn_blocking(move || {
            let runtime = guards
                .scoped_loop
                .as_ref()
                .map(|proof| proof.retain())
                .transpose()?;
            job(&guards, runtime)
        })
        .await
        .map_err(|error| other_io_error(format!("join default Session filesystem job: {error}")))?
    }

    pub(super) async fn write_default_bytes(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        self.write_default_bytes_with_root_lease(path, bytes, guards, None)
            .await
            .map(|_| ())
    }

    pub(super) async fn write_default_bytes_with_root_lease(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        guards: &Arc<DefaultWriterGuards>,
        rows: Option<Vec<u8>>,
    ) -> io::Result<Option<chrono::DateTime<chrono::Utc>>> {
        let path = path.to_owned();
        self.replace_default(guards, move || {
            Self::prepare_default(&path, &bytes, rows, false)
        })
        .await
    }

    fn prepare_default(
        path: &Path,
        bytes: &[u8],
        rows: Option<Vec<u8>>,
        incremental: bool,
    ) -> io::Result<StagedReplacement> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if incremental && StagedReplacement::is_search_marker(path) {
            if let Some(append) = search_revision::Append::prepare(path, bytes) {
                return Ok(StagedReplacement {
                    path: path.to_owned(),
                    action: Replacement::Revision(append),
                    history: None,
                });
            }
        }
        if incremental && history_log::is_main(path) {
            let (history, append) = super::checkpoint_log::prepare(path, bytes, rows)?;
            if let Some(append) = append {
                return Ok(StagedReplacement {
                    path: path.to_owned(),
                    action: Replacement::Append(append),
                    history: Some(history),
                });
            }
            return StagedReplacement::prepare(path, bytes, Some(history));
        }
        let history = history_log::is_main(path)
            .then(|| history_log::prepare_with_rows(path, bytes, rows))
            .transpose()?;
        StagedReplacement::prepare(path, bytes, history)
    }

    pub(super) async fn stage_default_write(
        path: &Path,
        bytes: Vec<u8>,
        rows: Option<Vec<u8>>,
        guards: &Arc<DefaultWriterGuards>,
        incremental: bool,
    ) -> io::Result<StagedDefault> {
        let path = path.to_owned();
        let retained = guards.clone();
        let submitted = Instant::now();
        Self::default_writer_job(guards, move || {
            let started = Instant::now();
            let replacement = Self::prepare_default(&path, &bytes, rows, incremental)?;
            let search = StagedReplacement::is_search_marker(&path);
            if incremental && !search {
                tracing::debug!(
                    target: "bamboo.session_persistence",
                    phase = "checkpoint_prepare",
                    prepare_us = started.elapsed().as_micros() as u64,
                    "Active Root Main staged"
                );
            }
            tracing::debug!(target: "bamboo.session_persistence", phase = "checkpoint_worker",
                role = if search { "search" } else if incremental { "main" } else { "replace" },
                queue_us = started.duration_since(submitted).as_micros() as u64,
                work_us = started.elapsed().as_micros() as u64,
                "Checkpoint preparation worker finished");
            Ok(StagedDefault {
                replacement,
                guards: retained,
            })
        })
        .await
    }

    pub(super) async fn publish_staged_default(&self, staged: StagedDefault) -> io::Result<()> {
        self.replace_default(&staged.guards, move || Ok(staged.replacement))
            .await
            .map(|_| ())
    }

    async fn replace_default(
        &self,
        guards: &Arc<DefaultWriterGuards>,
        prepare: impl FnOnce() -> io::Result<StagedReplacement> + Send + 'static,
    ) -> io::Result<Option<chrono::DateTime<chrono::Utc>>> {
        #[cfg(test)]
        let hook = self.default_write_hook.lock().unwrap().clone();
        let submitted = Instant::now();
        Self::default_writer_runtime_job(guards, move |writer, runtime| {
            let started = Instant::now();
            let mut root_lease_expires_at = None;
            let staged = prepare()?;
            let prepared = Instant::now();
            let role = if StagedReplacement::is_search_marker(&staged.path) {
                "search"
            } else if staged.path.file_name() == Some(std::ffi::OsStr::new(RUNTIME_SIDECAR_FILE)) {
                "runtime"
            } else if history_log::is_main(&staged.path) {
                "main"
            } else {
                "other"
            };
            let mut checked = prepared;
            #[cfg(test)]
            let path = staged.path.clone();
            staged.publish(|phase| {
                #[cfg(test)]
                if let Some(hook) = &hook {
                    hook.visit(&path, phase)?;
                }
                if matches!(phase, DurableWritePhase::BeforeReplace) {
                    if let Some(proof) = &writer.scoped_loop {
                        proof.validate_retained(runtime.as_ref().ok_or_else(|| {
                            io::Error::other("scoped Loop physical guard missing")
                        })?)?;
                    }

                    if let Some(proof) = &writer.scoped_input {
                        proof.validate(false)?;
                    }
                    if let Some(proof) = &writer.root_mode_context {
                        proof.validate_actor_witnesses()?;
                    }
                    root_lease_expires_at = writer
                        .root_actor
                        .as_ref()
                        .map(|proof| proof.check_owner())
                        .transpose()?;
                    if let Some(proof) = &writer.child_actor {
                        proof.check_owner()?;
                    }
                    if let Some(proof) = &writer.child_input {
                        proof.validate(false)?;
                    }
                    if let Some(proof) = &writer.root_origin {
                        proof.validate()?;
                    }
                    if let Some(proof) = &writer.parent_question_answer {
                        proof.validate_publication()?;
                    }
                    if let Some(proof) = &writer.input {
                        // The retained guards pin the canonical owner for both
                        // checks. The claim must still pass a fresh clock check.
                        let expiry = root_lease_expires_at.ok_or_else(|| {
                            root_actor_runtime::conflict("Root input write has no bound owner")
                        })?;
                        proof.validate_locked_claim(expiry, false)?;
                    }
                    checked = Instant::now();
                }
                let _ = phase;
                Ok(())
            })?;
            tracing::debug!(target: "bamboo.session_persistence", phase = "checkpoint_publication",
                role, queue_us = started.duration_since(submitted).as_micros() as u64,
                prepare_us = prepared.duration_since(started).as_micros() as u64,
                check_us = checked.duration_since(prepared).as_micros() as u64,
                publish_us = checked.elapsed().as_micros() as u64,
                "Checkpoint publication worker finished");
            Ok(root_lease_expires_at)
        })
        .await
    }

    pub(super) async fn ensure_default_writer_dirs(
        &self,
        session: &Session,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<String> {
        let rel = Self::default_writer_rel_path(session)?;
        let directory = self.abs_path_from_rel(&rel);
        let root = session.kind == SessionKind::Root;
        Self::default_writer_job(guards, move || {
            std::fs::create_dir_all(directory.join("attachments"))?;
            if root {
                std::fs::create_dir_all(directory.join("children"))?;
            }
            Ok(())
        })
        .await?;
        Ok(rel)
    }

    pub(super) async fn publish_default_search_revision(
        &self,
        directory: &Path,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<(PathBuf, String)> {
        let path = directory.join(SEARCH_INDEX_REVISION_FILE);
        let revision = Uuid::new_v4().to_string();
        self.write_default_bytes(&path, revision.as_bytes().to_vec(), guards)
            .await?;
        Ok((path, revision))
    }

    pub(super) async fn clear_default_session_files(
        &self,
        directory: &Path,
        session: &Session,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<(PathBuf, String)> {
        reject_incompatible_session_write(session)?;
        let directory = directory.to_path_buf();
        let runtime = serde_json::to_vec_pretty(&runtime_sidecar_snapshot(session))
            .map_err(|error| other_io_error(error.to_string()))?;
        let main = compact_main::serialize_main(session)?;
        self.notify_runtime_availability_change(session, &directory, runtime.len(), guards)
            .await?;
        let revision_path = directory.join(SEARCH_INDEX_REVISION_FILE);
        let revision = Uuid::new_v4().to_string();
        let published_revision = revision.clone();
        let published_path = revision_path.clone();
        #[cfg(test)]
        let hook = self.default_write_hook.lock().unwrap().clone();
        Self::default_writer_job(guards, move || {
            let attachments = directory.join("attachments");
            #[cfg(test)]
            if let Some(hook) = &hook {
                hook.visit(&attachments, DurableWritePhase::BeforeReplace)?;
            }
            match std::fs::remove_dir_all(&attachments) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            #[cfg(unix)]
            std::fs::File::open(&directory)?.sync_all()?;
            std::fs::create_dir_all(&attachments)?;
            #[cfg(unix)]
            std::fs::File::open(&directory)?.sync_all()?;
            for (path, bytes) in [
                (directory.join(RUNTIME_SIDECAR_FILE), runtime),
                (directory.join("session.json"), main),
                (published_path, published_revision.into_bytes()),
            ] {
                durable_atomic_write_blocking(&path, &bytes, |phase| {
                    #[cfg(test)]
                    if let Some(hook) = &hook {
                        return hook.visit(&path, phase);
                    }
                    let _ = phase;
                    Ok(())
                })?;
            }
            if let Err(error) = std::fs::remove_file(directory.join(super::summary_segments::FILE))
            {
                if error.kind() != io::ErrorKind::NotFound {
                    tracing::warn!(%error, "could not remove invalidated summary segments");
                }
            }
            if let Err(error) = std::fs::remove_file(directory.join(super::repair_cases::FILE)) {
                if error.kind() != io::ErrorKind::NotFound {
                    tracing::warn!(%error, "could not remove invalidated repair cases");
                }
            }
            // Main already carries the new epoch. The previous side chat is
            // unreachable even if a crash or cleanup error leaves its file.
            if let Err(error) =
                std::fs::remove_file(directory.join(super::side_chat::SIDE_CHAT_FILE))
            {
                if error.kind() != io::ErrorKind::NotFound {
                    tracing::warn!(%error, "could not remove invalidated side chat record");
                }
            }
            Ok(())
        })
        .await?;
        Ok((revision_path, revision))
    }
}
