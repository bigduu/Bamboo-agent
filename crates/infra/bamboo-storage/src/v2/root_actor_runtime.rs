//! Ordinary Root runtime writes reuse V2's canonical publication protocol.
//! The capability belongs to one execution, never the default snapshot writer.

use super::*;
use bamboo_domain::storage::{
    RootActorRuntimePublisher, RootActorRuntimeWrite, SupervisorApprovalCommit,
    SupervisorApprovalResponseOrigin, SUPERVISOR_APPROVAL_RESPONSE_KEY,
};
use bamboo_domain::{ActorActivationStatus, ActorDirectoryEntry, SessionAuthorityConflict};

/// Decoded together under the caller's Root guards. Keep both views
/// until the reader has checked any additional publication proofs.
pub(super) struct RunningRoot {
    pub main: Session,
    pub side: Session,
    pub entry: ActorDirectoryEntry,
    expiry: DateTime<Utc>,
}

impl RunningRoot {
    fn into_session(self) -> (Session, DateTime<Utc>) {
        (
            overlay_runtime_sidecar(self.main, Some(self.side)),
            self.expiry,
        )
    }
}

type Heartbeat = std::sync::Weak<dyn bamboo_domain::RootActorHeartbeat>;

// One registration lifetime for renewal and the last validated Main. No
// authority or Inbox decisions survive a read. The proof only avoids decoding
// the same physical generation again while this execution remains registered.
struct RegisteredRoot {
    owner: RootActorRuntimeWrite,
    heartbeat: Heartbeat,
    main: control_main::ProofCache,
}

#[derive(Default, Clone)]
pub(super) struct RootExecutions(Arc<dashmap::DashMap<String, RegisteredRoot>>);

impl std::fmt::Debug for RootExecutions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RootExecutions").finish_non_exhaustive()
    }
}

struct Registration {
    routes: RootExecutions,
    activation_id: String,
    heartbeat: Heartbeat,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.routes
            .0
            .remove_if(&self.activation_id, |_, registered| {
                registered.heartbeat.ptr_eq(&self.heartbeat)
            });
    }
}

impl RootExecutions {
    pub(super) fn register(
        &self,
        owner: &RootActorRuntimeWrite,
        heartbeat: Heartbeat,
    ) -> Box<dyn Send + Sync> {
        let activation_id = owner.fence.activation_id.clone();
        self.0.insert(
            activation_id.clone(),
            RegisteredRoot {
                owner: owner.clone(),
                heartbeat: heartbeat.clone(),
                main: Default::default(),
            },
        );
        Box::new(Registration {
            routes: self.clone(),
            activation_id,
            heartbeat,
        })
    }

    fn registered<T>(
        &self,
        owner: &RootActorRuntimeWrite,
        project: impl FnOnce(&RegisteredRoot) -> T,
    ) -> Option<T> {
        let route = self.0.get(&owner.fence.activation_id)?;
        let bound = &route.owner;
        (bound.fence == owner.fence
            && bound.created_at == owner.created_at
            && bound.conversation_generation == owner.conversation_generation)
            .then(|| project(&route))
    }

    pub(super) fn main_for(
        &self,
        owner: &RootActorRuntimeWrite,
    ) -> Option<control_main::ProofCache> {
        self.registered(owner, |route| route.main.clone())
    }

    pub(super) fn proof(
        &self,
        directory: PathBuf,
        owner: &RootActorRuntimeWrite,
    ) -> RootActorWriteProof {
        RootActorWriteProof {
            directory,
            owner: owner.clone(),
            cache: self.main_for(owner).unwrap_or_default(),
        }
    }

    // Only an exact in-process execution can ask its own heartbeat to run.
    // Release the map before awaiting the Actor transaction.
    pub(super) async fn before_write(&self, owner: &RootActorRuntimeWrite) -> io::Result<()> {
        let heartbeat = self
            .registered(owner, |route| route.heartbeat.upgrade())
            .flatten();
        if let Some(heartbeat) = heartbeat {
            match heartbeat.renew_if_due().await {
                Ok(()) | Err(bamboo_domain::ActorDirectoryError::Storage(_)) => (),
                Err(error) => return Err(conflict(error)),
            }
        }
        Ok(())
    }
}

pub(super) fn conflict(reason: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        SessionAuthorityConflict(format!("Root Actor runtime authority rejected: {reason}")),
    )
}

fn validate_background_wait_startup(
    observed: &Session,
    current: &Session,
    proposed: &Session,
) -> io::Result<()> {
    use std::borrow::Cow;

    const REASON: &str = "runtime.suspend_reason";
    const EXEC_ID: &str = "runtime.background_exec_id";
    let has_background_wait = |session: &Session| {
        session.persisted_wait_presence().1
            || session.metadata.get(REASON).map(String::as_str) == Some("waiting_for_bash")
    };
    if !has_background_wait(observed) || has_background_wait(proposed) {
        return Ok(());
    }

    fn runtime(session: &Session) -> Option<Cow<'_, bamboo_domain::AgentRuntimeState>> {
        session
            .agent_runtime_state
            .as_ref()
            .map(Cow::Borrowed)
            .or_else(|| {
                let state =
                    serde_json::from_str(session.metadata.get("agent.runtime.state")?).ok()?;
                Some(Cow::Owned(state))
            })
    }
    let (Some(expected), Some(saved)) = (runtime(observed), runtime(current)) else {
        return Err(conflict(
            "background shell wait has no current runtime before startup",
        ));
    };
    let selected_handle = observed
        .metadata
        .get(EXEC_ID)
        .filter(|id| !id.is_empty())
        .or_else(
            || match expected.waiting_for_bash.as_ref()?.bash_ids.as_slice() {
                [handle] => Some(handle),
                _ => None,
            },
        );
    if expected.run_id != saved.run_id
        || expected.execution_id != saved.execution_id
        || expected.status != saved.status
        || expected.suspension != saved.suspension
        || expected.waiting_for_conditions != saved.waiting_for_conditions
        || expected.waiting_for_bash != saved.waiting_for_bash
        || expected.waiting_for_children != saved.waiting_for_children
        || (expected.suspension.is_none()
            && expected.waiting_for_bash.is_none()
            && observed.updated_at != current.updated_at)
        || observed.host_run_id() != current.host_run_id()
        || observed.last_run_status() != current.last_run_status()
        || observed.metadata.get(REASON) != current.metadata.get(REASON)
        || observed.metadata.get(EXEC_ID) != current.metadata.get(EXEC_ID)
        || observed
            .metadata
            .get(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
            != current
                .metadata
                .get(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
        || selected_handle.is_some_and(|handle| {
            current.metadata.contains_key(&format!(
                "{}{handle}",
                crate::session_merge::BACKGROUND_EXEC_STOP_RECEIPT_PREFIX
            ))
        })
    {
        return Err(conflict(
            "background shell wait changed before bound startup",
        ));
    }
    Ok(())
}

fn validate_missing_child_wait_startup(
    observed: &Session,
    current: &Session,
    proposed: &Session,
) -> io::Result<()> {
    use super::child_wait_control_plane::runtime;

    let expected = runtime(observed);
    let Some(suspended_at) = expected.missing_child_wait_since(observed) else {
        return Ok(());
    };
    if runtime(proposed)
        .missing_child_wait_since(proposed)
        .is_some()
    {
        return Ok(());
    }
    let saved = runtime(current);
    if expected != saved
        || saved.missing_child_wait_since(current) != Some(suspended_at)
        || observed.host_run_id() != current.host_run_id()
        || [
            "runtime.suspend_reason",
            "ticket.runtime.dispatch.v1",
            bamboo_domain::CHILD_WAIT_EXPIRY_RECEIPT_KEY,
        ]
        .iter()
        .any(|key| observed.metadata.get(*key) != current.metadata.get(*key))
        || serde_json::to_value(&observed.messages)? != serde_json::to_value(&current.messages)?
    {
        return Err(conflict(
            "missing child suspension changed before bound startup",
        ));
    }
    Ok(())
}

pub(super) fn sync_response_checkpoint(directory: &Path) -> io::Result<()> {
    for name in ["session.json", RUNTIME_SIDECAR_FILE] {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(cfg!(windows))
            .open(directory.join(name))?;
        file.sync_all()?;
    }
    #[cfg(unix)]
    std::fs::File::open(directory)?.sync_all()?;
    Ok(())
}

#[derive(Clone)]
pub(super) struct RootActorWriteProof {
    directory: PathBuf,
    owner: RootActorRuntimeWrite,
    cache: control_main::ProofCache,
}

pub(super) fn read_pair(
    directory: &Path,
    cache: &control_main::ProofCache,
    view: control_main::ProofView,
) -> io::Result<(Session, Session)> {
    if !std::fs::symlink_metadata(directory)?.is_dir() {
        return Err(conflict("expected regular Root directory"));
    }
    let side_path = directory.join(RUNTIME_SIDECAR_FILE);
    if !std::fs::symlink_metadata(&side_path)?.is_file() {
        return Err(conflict("expected regular Runtime"));
    }
    let side_bytes = std::fs::read(side_path)?;
    let main = cache
        .load(&directory.join("session.json"), view)
        .map_err(conflict)?;
    let mut side: Session = if joint_runtime::linked(&side_bytes) {
        joint_runtime::project(&main, &side_bytes).map_err(conflict)?
    } else {
        actor_transcript::decode(&side_bytes).map_err(conflict)?
    };
    supervisor::validate_overlay(&main, Some(&side)).map_err(conflict)?;
    if let Some(metadata) = session_metadata::read(directory).map_err(conflict)? {
        metadata.apply(&mut side).map_err(conflict)?;
    }
    Ok((main, side))
}

impl RootActorWriteProof {
    pub(super) fn new(directory: PathBuf, owner: RootActorRuntimeWrite) -> Self {
        Self {
            directory,
            owner,
            cache: Default::default(),
        }
    }

    pub(super) fn owner(&self) -> &RootActorRuntimeWrite {
        &self.owner
    }

    pub(super) fn validate(&self) -> io::Result<Session> {
        self.validate_with_lease_expiry()
            .map(|(session, _)| session)
    }

    // Pure reads at the final boundary; never ensure/repair/claim authority.
    pub(super) fn validate_with_lease_expiry(&self) -> io::Result<(Session, DateTime<Utc>)> {
        self.validate_main(control_main::ProofView::Snapshot)
            .map(RunningRoot::into_session)
    }

    #[cfg(test)]
    pub(super) fn main_proof(&self) -> control_main::ProofCache {
        self.cache.clone()
    }

    pub(super) fn check_owner(&self) -> io::Result<DateTime<Utc>> {
        self.validate_main(control_main::ProofView::Fields)
            .map(|pair| pair.expiry)
    }

    // The same writer has already validated this Main during candidate
    // admission. Always read fresh bytes. A changed file, a pending question
    // in Main or a cache miss requires the full typed decoder.
    pub(super) async fn runtime_guard_main(&self, directory: &Path) -> io::Result<Session> {
        let cache = self.cache.clone();
        let path = directory.join("session.json");
        tokio::task::spawn_blocking(move || cache.fields(&path)).await?
    }

    fn check_fields(&self) -> io::Result<(Session, DateTime<Utc>)> {
        self.validate_main(control_main::ProofView::Fields)
            .map(RunningRoot::into_session)
    }

    /// Use the writer's own directory for both identity and permission proofs.
    pub(super) fn checkpoint_source(&self) -> io::Result<RunningRoot> {
        let root = self.validate_main(control_main::ProofView::Snapshot)?;
        SessionStoreV2::validate_running_root_authority(&self.directory, &root.main, &root.side)?;
        Ok(root)
    }

    pub(super) fn validate_main(&self, view: control_main::ProofView) -> io::Result<RunningRoot> {
        let id = &self.owner.fence.actor_id;
        let regular = |name: &str| {
            actor_transcript::regular_bytes(&self.directory.join(name)).map_err(conflict)
        };
        let (mut main, mut side) = read_pair(&self.directory, &self.cache, view)?;
        main.check_conversation_generation(&side)
            .map_err(conflict)?;
        self.owner
            .conversation_generation
            .check_canonical(&side)
            .map_err(conflict)?;
        // Normalize the ordinary Root serializer's legacy empty root id. This
        // port retains the existing full/runtime validators and does not import
        // the bounded transcript append port's separate metadata/payload limits.
        for session in [&mut main, &mut side] {
            if session.root_session_id.is_empty() {
                session.root_session_id = id.clone();
            }
            if session.id != *id
                || session.kind != SessionKind::Root
                || !session.authority_identity.is_ordinary()
            {
                return Err(conflict("canonical Root identity changed"));
            }
        }
        let record = regular("actor-authority.json")?;
        let marker = regular("actor-authority.initialized.json")?;
        let project = side
            .project_id_meta()
            .map(bamboo_domain::ProjectId::parse)
            .transpose()
            .map_err(conflict)?;
        actor_directory::validate_census_witnesses(&record, &marker, &main, project.as_ref())
            .map_err(conflict)?;
        let entry = actor_directory::read_initialized_actor_record(
            &record,
            &marker,
            &side,
            project.as_ref(),
        )
        .map_err(conflict)?;
        let activation = actor_directory::current_live(&entry, &self.owner.fence, Utc::now())
            .map_err(conflict)?;
        if activation.status != ActorActivationStatus::Running
            || main.created_at != self.owner.created_at
            || side.created_at != main.created_at
            || main.project_id_meta() != side.project_id_meta()
        {
            return Err(conflict("execution birth or running owner changed"));
        }
        Ok(RunningRoot {
            main,
            side,
            expiry: activation.lease_expires_at,
            entry,
        })
    }

    pub(super) fn validate_inbox_cleanup(
        &self,
        validate_input: impl FnOnce(&Session) -> io::Result<()>,
    ) -> io::Result<DateTime<Utc>> {
        let (durable, lease_expires_at) = self.validate_with_lease_expiry()?;
        validate_input(&durable)?;
        drop(durable);
        // The retained guards pin the fence while transcript validation runs.
        // Check its deadline again before removing the committed claim.
        if lease_expires_at <= Utc::now() {
            return Err(conflict("Root lease expired before Inbox cleanup"));
        }
        Ok(lease_expires_at)
    }

    pub(super) fn validate_candidate(&self, incoming: &Session) -> io::Result<()> {
        let (durable, _) = self.check_fields()?;
        Self::validate_candidate_against(incoming, &durable)
    }

    fn validate_candidate_against(incoming: &Session, durable: &Session) -> io::Result<()> {
        incoming
            .check_conversation_generation(durable)
            .map_err(conflict)?;
        if incoming.id != durable.id
            || incoming.kind != SessionKind::Root
            || incoming.created_at != durable.created_at
            || incoming.parent_session_id != durable.parent_session_id
            || incoming.spawn_depth != 0
            || (!incoming.root_session_id.is_empty() && incoming.root_session_id != durable.id)
            || incoming.authority_identity != durable.authority_identity
            || incoming.project_id_meta() != durable.project_id_meta()
        {
            return Err(conflict("candidate Root identity or Project changed"));
        }
        Ok(())
    }

    pub(super) fn validate_deadline(&self, deadline: DateTime<Utc>) -> io::Result<()> {
        let current_deadline = self.check_owner()?;
        SessionStoreV2::validate_root_inbox_deadline(current_deadline, deadline)
    }
}

#[derive(Clone, Copy)]
pub(super) enum RootBoundStartup<'a> {
    Execution,
    Interrupted,
    Approval(&'a SupervisorApprovalCommit),
}

impl SessionStoreV2 {
    pub(crate) fn validate_root_inbox_deadline(
        current_deadline: DateTime<Utc>,
        deadline: DateTime<Utc>,
    ) -> io::Result<()> {
        let now = Utc::now();
        if current_deadline <= now {
            return Err(conflict("Root lease expired before Inbox write"));
        }
        if deadline > current_deadline {
            return Err(conflict("Inbox lease exceeds current Root lease"));
        }
        if deadline <= now {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                bamboo_domain::SessionInboxError::OwnedLeaseExpired,
            ));
        }
        Ok(())
    }

    /// Publish the pending turn for a User input already committed by this
    /// Root. The canonical transcript and its Inbox receipt remain in Main.
    pub async fn checkpoint_root_user_handoff(
        &self,
        owner: &RootActorRuntimeWrite,
        input: &SessionMessageEnvelope,
        should_mark: impl FnOnce(&Session) -> bool + Send,
        publish: impl FnOnce(&Session) + Send,
    ) -> io::Result<bool> {
        use bamboo_domain::{SessionMessageKind, SessionMessageSource};

        let started = Instant::now();
        let id = &owner.fence.actor_id;
        validate_session_id(id)?;
        if input.target_session_id != *id
            || input.source != SessionMessageSource::User
            || input.kind != SessionMessageKind::UserInput
        {
            return Err(conflict("pending turn requires an exact Root User input"));
        }
        let rel = Self::root_rel_path(id);
        let directory = self.abs_path_from_rel(&rel);
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self
            .acquire_session_write_lock(id, SaveKind::Runtime)
            .await?;
        let guards = DefaultWriterGuards::shared_with_root_actor(
            lifecycle,
            task,
            writer,
            Some(RootActorWriteProof::new(directory.clone(), owner.clone())),
        );
        let Some(mut current) = self
            .load_session_from_dir_strict(&directory, id, SessionKind::Root, id)
            .await?
        else {
            return Ok(false);
        };
        reject_incompatible_session_write(&current)?;
        owner
            .conversation_generation
            .check_canonical(&current)
            .map_err(conflict)?;
        if current.created_at != owner.created_at
            || current.host_run_id().is_some()
            || !Self::root_runtime_matches_activation(&current, &owner.fence)?
            || current
                .metadata
                .contains_key(bamboo_domain::SCOPED_LOOP_UNCERTAIN_KEY)
        {
            return Err(conflict("pending turn belongs to a different Root runtime"));
        }
        if !current
            .messages
            .last()
            .is_some_and(|message| is_matching_session_message(message, input))
            || !current
                .session_inbox_admission()
                .is_some_and(|cursor| cursor.contains(&input.id))
        {
            return Ok(false);
        }
        if !should_mark(&current) {
            return Ok(true);
        }
        if current
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
        {
            return Err(conflict(
                "pending permission response must resume before the User handoff",
            ));
        }
        crate::session_merge::reject_stale_permission_response(&current, &current, true, None)?;

        // Build the mutation from the canonical snapshot under the physical
        // lock. A concurrent writer's unrelated state is retained.
        current.mark_turn_pending_at(Utc::now());
        let mut stages = SaveStageDurations::default();
        let serialization = Instant::now();
        let bytes = serde_json::to_vec_pretty(&runtime_sidecar_snapshot(&current))?;
        let serialized_bytes = bytes.len();
        stages.serialization = serialization.elapsed();
        self.notify_runtime_availability_change(&current, &directory, bytes.len(), &guards)
            .await?;
        let filesystem = Instant::now();
        let lease_expires_at = self
            .write_default_bytes_with_root_lease(
                &directory.join(RUNTIME_SIDECAR_FILE),
                bytes,
                &guards,
                None,
            )
            .await?
            .ok_or_else(|| conflict("Root User handoff has no bound owner"))?;
        stages.filesystem_commit = filesystem.elapsed();
        let index = Instant::now();
        self.upsert_index_from_session_inner(&current, rel, false, None, Some(guards.clone()))
            .await?;
        stages.index_publication = index.elapsed();
        let index_entry_count = self.index.read().await.sessions.len();
        let total = started.elapsed();
        self.persistence_metrics.record_save(
            SaveKind::Runtime,
            total,
            stages,
            serialized_bytes,
            current.messages.len(),
            index_entry_count,
        );
        tracing::debug!(
            target: "bamboo.session_persistence",
            session_id = %id,
            save_type = "runtime",
            phase = "durable_commit",
            operation = "root_user_handoff",
            serialized_bytes,
            message_count = current.messages.len(),
            total_ms = total.as_millis() as u64,
            "Root User handoff committed"
        );
        // The writer guards still pin this actor, but its lease clock continued
        // through the durable replacement and index publication.
        if lease_expires_at <= Utc::now() {
            return Err(conflict(
                "Root lease expired before User handoff publication",
            ));
        }
        publish(&current);
        Ok(true)
    }

    pub(super) async fn claim_once_response_handoff_impl(
        &self,
        expected: &Session,
        owner: Option<&RootActorRuntimeWrite>,
        approval: Option<&SupervisorApprovalCommit>,
    ) -> io::Result<()> {
        let id = &expected.id;
        validate_session_id(id)?;
        let proof =
            owner.map(|owner| RootActorWriteProof::new(self.sessions_dir.join(id), owner.clone()));
        let mut guards = if let Some(approval) = approval {
            if approval.target.session_id != *id {
                return Err(conflict("delegated approval target changed"));
            }
            let root = proof
                .clone()
                .ok_or_else(|| conflict("delegated approval requires its Root writer"))?;
            let (authority, source, current) = self
                .lock_supervisor_approval(&approval.caller, &approval.supervisor, &approval.target)
                .await?;
            (approval.validate)(&source, &current)?;
            DefaultWriterGuards::supervisor_approval(authority, root)
        } else {
            let lifecycle = self.lock_default_writer_lifecycle().await?;
            let task = self.lock_runtime_task_sidecar_shared().await?;
            let session = self.acquire_session_write_lock(id, SaveKind::Full).await?;
            DefaultWriterGuards::shared_with_root_actor(lifecycle, task, session, proof.clone())
        };
        let mut current = if let Some(proof) = proof {
            Self::default_writer_job(&guards, move || proof.validate()).await?
        } else {
            self.load_execution_admission_unchecked(id)
                .await?
                .ok_or_else(|| conflict("permission handoff session is missing"))?
        };
        if owner.is_none()
            && current.kind == SessionKind::Root
            && current.authority_identity.is_ordinary()
        {
            return Err(conflict(
                "ordinary Root permission handoff requires its live Actor",
            ));
        }
        let marker_key = bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY;
        let marker = current
            .metadata
            .get(marker_key)
            .filter(|marker| expected.metadata.get(marker_key) == Some(*marker))
            .ok_or_else(|| conflict("permission handoff was already claimed or changed"))?;
        let occurrence: bamboo_domain::ResponseOccurrence = serde_json::from_str(marker)?;
        let result = |session: &Session| {
            session
                .messages
                .iter()
                .rev()
                .find(|message| message.id == occurrence.tool_result_message_id)
                .map(serde_json::to_value)
                .transpose()
        };
        let current_result = result(&current)?;
        if !bamboo_domain::SessionCallerReference::from(expected).matches_session(&current)
            || expected.metadata_version != current.metadata_version
            || current.pending_question.is_some()
            || bamboo_domain::latest_response_occurrence(&current, &occurrence.tool_call_id)
                .as_ref()
                != Some(&occurrence)
            || current_result.is_none()
            || current_result != result(expected)?
        {
            return Err(conflict("permission handoff identity changed"));
        }
        let recorded_claim = occurrence.record_continuation_claim(&mut current);
        current.metadata.remove(marker_key);
        for &key in crate::session_merge::PERMISSION_REPLAY_KEYS {
            current.metadata.remove(key);
        }
        Arc::get_mut(&mut guards)
            .expect("owned response claim")
            .once_response_handoff = Some(occurrence.clone());
        if let Err(error) = self
            .save_session_after_lock(&current, Instant::now(), &guards, None)
            .await
        {
            let after = self.load_execution_admission_unchecked(id).await?;
            if !after.as_ref().is_some_and(|after| {
                bamboo_domain::SessionCallerReference::from(&current).matches_session(after)
                    && after.pending_question.is_none()
                    && !after.metadata.contains_key(marker_key)
                    && crate::session_merge::PERMISSION_REPLAY_KEYS
                        .iter()
                        .all(|key| !after.metadata.contains_key(*key))
                    && bamboo_domain::latest_response_occurrence(after, &occurrence.tool_call_id)
                        .as_ref()
                        == Some(&occurrence)
                    && (!recorded_claim || occurrence.has_continuation_claim(after))
            }) {
                return Err(error);
            }
            let directory = self.abs_path_from_rel(&Self::default_writer_rel_path(&current)?);
            let proof = guards.root_actor.clone();
            Self::default_writer_job(&guards, move || {
                if let Some(proof) = proof {
                    proof.validate()?;
                }
                sync_response_checkpoint(&directory)
            })
            .await?;
        }
        Ok(())
    }

    pub(super) async fn confirm_root_response_checkpoint_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        approval: Option<&SupervisorApprovalCommit>,
    ) -> io::Result<Session> {
        let id = &owner.fence.actor_id;
        validate_session_id(id)?;
        let directory = self.sessions_dir.join(id);
        let proof = RootActorWriteProof::new(directory.clone(), owner.clone());
        let guards = if let Some(approval) = approval {
            if approval.target.session_id != *id {
                return Err(conflict(
                    "delegated approval does not match its Root writer",
                ));
            }
            let (authority, source, current) = self
                .lock_supervisor_approval(&approval.caller, &approval.supervisor, &approval.target)
                .await?;
            (approval.validate)(&source, &current)?;
            DefaultWriterGuards::supervisor_approval(authority, proof.clone())
        } else {
            let lifecycle = self.lock_default_writer_lifecycle().await?;
            let task = self.lock_runtime_task_sidecar_shared().await?;
            let session = self.acquire_session_maintenance_lock(id).await?;
            DefaultWriterGuards::shared(lifecycle, task, session)
        };
        Self::default_writer_job(&guards, move || {
            let current = proof.validate()?;
            sync_response_checkpoint(&directory)?;
            Ok(current)
        })
        .await
    }

    /// Pin an immutable control view at one admission boundary. No writer
    /// queue, Host cache or historical permission decision is consulted.
    /// The linked Main is read within its original bounded byte contract.
    pub(super) fn running_tool_snapshot(
        owner: &RootActorRuntimeWrite,
        directory: &Path,
        revocation: &Path,
        proof: &control_main::ProofCache,
    ) -> io::Result<Option<Arc<Session>>> {
        let id = &owner.fence.actor_id;
        let runtime = directory.join(RUNTIME_SIDECAR_FILE);
        if !std::fs::symlink_metadata(directory)?.is_dir()
            || !std::fs::symlink_metadata(&runtime)?.is_file()
            || !std::fs::symlink_metadata(directory.join("session.json"))?.is_file()
        {
            return Err(conflict("expected regular Root authority files"));
        }
        let bytes = std::fs::read(&runtime)?;
        let mut side: Box<Session> = if joint_runtime::linked(&bytes) {
            let main = joint_runtime::read_main(&runtime, Some(proof))?;
            Box::new(joint_runtime::project(&main, &bytes)?)
        } else {
            serde_json::from_slice(&bytes)?
        };
        if side.id != *id
            || side.kind != SessionKind::Root
            || !side.authority_identity.is_ordinary()
            || side.created_at != owner.created_at
        {
            return Err(conflict(
                "tool snapshot belongs to a different Root lifetime",
            ));
        }
        owner
            .conversation_generation
            .check_canonical(&side)
            .map_err(conflict)?;
        supervisor::validate_identity(&side)?;
        supervisor::reject_main_only_outcomes_in_sidecar(&side)?;
        if side
            .metadata
            .contains_key(resident_idle_assignment::PREPARED)
            || crate::session_merge::has_uncommitted_response_marker(&side)
        {
            return Ok(None);
        }
        if let Some(metadata) = session_metadata::read(directory)? {
            metadata.apply(&mut side)?;
        }
        side.clear_stale_root_token_budget();
        Self::check_tool_proof_at(directory, &side)?;
        if Self::read_revocation(revocation, id)?.is_some_and(|cutoff| side.created_at <= cutoff) {
            return Err(conflict("tool snapshot belongs to a revoked Root"));
        }
        Ok(Some(Arc::from(side)))
    }

    pub(super) async fn publish_root_actor_runtime_event_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        publish: bamboo_domain::storage::RootActorRuntimeEventPublisher,
    ) -> io::Result<()> {
        self.root_executions.before_write(owner).await?;
        let guards = self.lock_running_root(owner, SaveKind::Runtime).await?;
        let proof = guards
            .root_actor
            .clone()
            .ok_or_else(|| conflict("missing Root event writer"))?;
        Self::default_writer_job(&guards, move || {
            proof.check_owner()?;
            publish(&|| proof.check_owner().map(drop))
        })
        .await
    }

    pub(super) async fn check_default_or_root_actor_context(
        &self,
        incoming: &Session,
        directory: &Path,
        full: bool,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        if let Some(proof) = guards.root_mode_context.as_ref() {
            let incoming = incoming.clone();
            let proof = proof.clone();
            Self::default_writer_job(guards, move || proof.validate_candidate(&incoming, full))
                .await
        } else if let Some(proof) = guards.root_actor.as_ref() {
            let input = guards.input.clone();
            let incoming = if input.is_some() {
                incoming.clone()
            } else {
                incoming.clone_without_transcript()
            };
            let proof = proof.clone();
            Self::default_writer_job(guards, move || {
                let (durable, lease_expires_at) = proof.check_fields()?;
                RootActorWriteProof::validate_candidate_against(&incoming, &durable)?;
                drop(durable);
                if let Some(input) = input {
                    input.validate_locked_claim(lease_expires_at, false)?;
                    input.validate_transcript(&incoming)?;
                }
                Ok(())
            })
            .await
        } else if let Some(proof) = guards.child_actor.as_ref() {
            let input = guards.child_input.clone();
            let incoming = if input.is_some() {
                incoming.clone()
            } else {
                incoming.clone_without_transcript()
            };
            let proof = proof.clone();
            Self::default_writer_job(guards, move || {
                proof.validate_candidate(&incoming)?;
                if let Some(input) = input {
                    input.validate(false)?;
                    input.validate_transcript(&incoming)?;
                }
                Ok(())
            })
            .await
        } else if let Some(proof) = guards.parent_question_answer.as_ref() {
            let incoming = incoming.clone();
            let proof = proof.clone();
            Self::default_writer_job(guards, move || proof.validate_candidate(&incoming, full))
                .await
        } else if guards.resident_idle_assignment.is_some() {
            self.check_resident_idle_assignment_context(incoming, directory, full)
                .await
        } else {
            self.check_default_actor_context(
                incoming,
                directory,
                full,
                guards.child_steering_draft.as_ref(),
            )
            .await
        }
    }

    pub(super) async fn publish_root_actor_runtime(
        &self,
        guards: &Arc<DefaultWriterGuards>,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        if guards.child_actor.is_some() {
            return self.publish_child_actor_runtime(guards, publish).await;
        }
        Self::publish_confirmed_root(guards, publish)
            .await
            .map(drop)
    }

    pub(super) async fn publish_confirmed_root(
        guards: &Arc<DefaultWriterGuards>,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<Session> {
        let proof = guards
            .root_actor
            .clone()
            .ok_or_else(|| conflict("cache publication has no bound owner"))?;
        let input = guards.input.clone();
        Self::default_writer_job(guards, move || {
            let (committed, lease_expires_at) = proof.validate_with_lease_expiry()?;
            if let Some(input) = input {
                input.validate_locked_claim(lease_expires_at, false)?;
                input.validate_transcript(&committed)?;
            }
            publish(&committed);
            Ok(committed)
        })
        .await
    }

    /// Atomically check the canonical stopped run and its transcript before
    /// committing the next startup. The Root writer is still the only owner.
    pub async fn save_interrupted_root_startup(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        expected: &Session,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        let (publish, committed) = crate::session_merge::capture_root_publication(publish);
        self.save_root_actor_bound_startup_impl(
            owner,
            session,
            expected,
            None,
            RootBoundStartup::Interrupted,
            publish,
        )
        .await?;
        crate::session_merge::adopt_root_publication(session, &committed)
    }

    pub(super) async fn save_root_actor_bound_startup_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        expected: &Session,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
        mode: RootBoundStartup<'_>,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        let total_started = Instant::now();
        let approval = match mode {
            RootBoundStartup::Approval(approval) => Some(approval),
            _ => None,
        };
        let interrupted = matches!(mode, RootBoundStartup::Interrupted);
        validate_session_id(&session.id)?;
        if let Some(wait) = inherited {
            wait.validate_session(session)?;
        }
        let proof = RootActorWriteProof::new(self.sessions_dir.join(&session.id), owner.clone());
        let guards = if let Some(approval) = approval {
            if approval.target.session_id != session.id || owner.fence.actor_id != session.id {
                return Err(conflict(
                    "delegated approval does not match its Root writer",
                ));
            }
            let (authority, source, current) = self
                .lock_supervisor_approval(&approval.caller, &approval.supervisor, &approval.target)
                .await?;
            let Some(occurrence) = bamboo_domain::consumed_pending_permission(&current, session)
            else {
                return Err(conflict(
                    "delegated approval no longer consumes its exact occurrence",
                ));
            };
            (approval.validate)(&source, &current)?;
            let result = session
                .messages
                .iter_mut()
                .rev()
                .find(|message| message.id == occurrence.tool_result_message_id)
                .and_then(|message| message.metadata.as_mut())
                .and_then(serde_json::Value::as_object_mut)
                .filter(|metadata| metadata.contains_key("permission_decision_receipt"))
                .ok_or_else(|| conflict("delegated approval receipt is missing"))?;
            result.insert(
                SUPERVISOR_APPROVAL_RESPONSE_KEY.into(),
                serde_json::to_value(SupervisorApprovalResponseOrigin {
                    caller: approval.caller.clone(),
                    target: approval.target.clone(),
                    reference: approval.reference.clone(),
                    notice: approval.notice.clone(),
                    occurrence,
                })?,
            );
            DefaultWriterGuards::supervisor_approval(authority, proof.clone())
        } else {
            let lifecycle = self.lock_default_writer_lifecycle().await?;
            let task = self.lock_runtime_task_sidecar_shared().await?;
            let session_write = self
                .acquire_session_write_lock(&session.id, SaveKind::Full)
                .await?;
            DefaultWriterGuards::shared_with_root_actor(
                lifecycle,
                task,
                session_write,
                Some(proof.clone()),
            )
        };
        let observed = expected.clone();
        let proposed = session.clone();
        let planned_update =
            bamboo_domain::root_planned_update_predecessor_sha256(&owner.fence.lease_owner)
                .is_some();
        Self::default_writer_job(&guards, move || {
            let mut current = proof.validate()?;
            observed
                .check_conversation_generation(&current)
                .map_err(conflict)?;
            if interrupted {
                // Match the canonical session read, which discards the pre-#180
                // Root budget cache before a new runtime resolves its limits.
                current.clear_stale_root_token_budget();
                if serde_json::to_value(&observed)? != serde_json::to_value(&current)?
                    || serde_json::to_value(&observed.messages)?
                        != serde_json::to_value(&proposed.messages)?
                {
                    return Err(conflict("interrupted conversation changed before startup"));
                }
            }
            if planned_update {
                let history = serde_json::to_value(&observed.messages)?;
                let same_park = observed.is_parked_for_planned_update()
                    && current.is_parked_for_planned_update();
                let same_startup = observed.is_initializing_planned_update_resume()
                    && current.is_initializing_planned_update_resume();
                if !(same_park || same_startup)
                    || !proposed.is_initializing_planned_update_resume()
                    || !Self::same_root_runtime_observation(&observed, &current)
                    || history != serde_json::to_value(&current.messages)?
                    || history != serde_json::to_value(&proposed.messages)?
                    || observed.root_tool_authority_revision != current.root_tool_authority_revision
                    || observed.root_tool_authority_revision
                        != proposed.root_tool_authority_revision
                    || observed.workspace_path_meta() != current.workspace_path_meta()
                    || observed.workspace_path_meta() != proposed.workspace_path_meta()
                {
                    return Err(conflict("planned update checkpoint changed before startup"));
                }
            }
            let schedule = observed.metadata.get("created_by_schedule_id");
            let connect = observed
                .metadata
                .get(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY);
            let pending_result = |session: &Session| -> io::Result<Option<serde_json::Value>> {
                let Some(question) = observed.pending_question.as_ref() else {
                    return Ok(None);
                };
                session
                    .messages
                    .iter()
                    .rev()
                    .find(|message| {
                        message.tool_call_id.as_deref() == Some(question.tool_call_id.as_str())
                    })
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(conflict)
            };
            if observed.pending_question != current.pending_question
                || pending_result(&observed)? != pending_result(&current)?
                || observed
                    .metadata
                    .get(bamboo_domain::CONSUMED_CLARIFICATION_IDS_KEY)
                    != current
                        .metadata
                        .get(bamboo_domain::CONSUMED_CLARIFICATION_IDS_KEY)
                || observed
                    .metadata
                    .get(bamboo_domain::CONSUMED_RESPONSE_OCCURRENCES_KEY)
                    != current
                        .metadata
                        .get(bamboo_domain::CONSUMED_RESPONSE_OCCURRENCES_KEY)
                || schedule != current.metadata.get("created_by_schedule_id")
                || schedule != proposed.metadata.get("created_by_schedule_id")
                || connect
                    != current
                        .metadata
                        .get(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY)
                || connect
                    != proposed
                        .metadata
                        .get(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY)
                || observed.id != current.id
                || observed.created_at != current.created_at
                || observed.kind != current.kind
                || observed.authority_identity != current.authority_identity
                || observed.project_id_meta() != current.project_id_meta()
                || observed.model != current.model
                || observed.model_ref != current.model_ref
                || observed.provider_name() != current.provider_name()
                || observed.reasoning_effort != current.reasoning_effort
                || observed.metadata_version != current.metadata_version
            {
                return Err(conflict("bound startup execution profile changed"));
            }
            validate_background_wait_startup(&observed, &current, &proposed)?;
            validate_missing_child_wait_startup(&observed, &current, &proposed)?;
            proof.validate_candidate(&proposed)
        })
        .await?;
        let reconciled = if let Some(wait) = inherited {
            self.reconcile_inherited_runtime_snapshot(session, wait, false)
                .await?
        } else {
            session.clone()
        };
        if let Err(error) = self
            .save_session_after_lock(&reconciled, total_started, &guards, None)
            .await
        {
            let Some(occurrence) =
                bamboo_domain::consumed_pending_permission(expected, &reconciled)
            else {
                return Err(error);
            };
            let Some(result) = reconciled
                .messages
                .iter()
                .find(|message| message.id == occurrence.tool_result_message_id)
            else {
                return Err(error);
            };
            if !result
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.get("permission_decision_receipt").is_some())
            {
                return Err(error);
            }
            let expected = expected.clone();
            let result = serde_json::to_value(result)?;
            let directory = self.sessions_dir.join(&reconciled.id);
            let checked = guards
                .root_actor
                .clone()
                .expect("bound startup has its Root proof");
            let recovered = Self::default_writer_job(&guards, move || {
                let current = checked.validate()?;
                if bamboo_domain::consumed_pending_permission(&expected, &current).as_ref()
                    != Some(&occurrence)
                    || current
                        .messages
                        .iter()
                        .find(|message| message.id == occurrence.tool_result_message_id)
                        .map(serde_json::to_value)
                        .transpose()?
                        .as_ref()
                        != Some(&result)
                {
                    return Ok(false);
                }
                // The original error may have come from directory sync after
                // replacement. Confirm Main durability before dispatch.
                sync_response_checkpoint(&directory)?;
                Ok(true)
            })
            .await;
            if !matches!(recovered, Ok(true)) {
                return Err(error);
            }
            tracing::warn!(%error, session_id = %reconciled.id,
                "recovered committed permission response after checkpoint error");
        }
        #[cfg(feature = "test-utils")]
        self.check_response_publication_fault(&reconciled.id)?;
        self.publish_root_actor_runtime(&guards, publish).await?;
        *session = reconciled;
        Ok(())
    }

    pub(super) async fn save_root_actor_runtime_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &Session,
        runtime_only: bool,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        self.root_executions.before_write(owner).await?;
        if runtime_only {
            return self
                .save_runtime_state_with_owner(session, Some(owner), Some(publish))
                .await;
        }
        let total_started = Instant::now();
        let guards = self.lock_root_snapshot(owner, session).await?;
        self.save_session_after_lock(session, total_started, &guards, None)
            .await?;
        self.publish_root_actor_runtime(&guards, publish).await
    }

    pub(super) async fn lock_root_snapshot(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &Session,
    ) -> io::Result<Arc<DefaultWriterGuards>> {
        if session.id != owner.fence.actor_id {
            return Err(conflict("Root snapshot writer identity changed"));
        }
        self.lock_running_root(owner, SaveKind::Full).await
    }

    // Checkpoints and usage events take independent, short-lived guards.
    // Only the exact-byte decoder belongs to the execution across writes.
    async fn lock_running_root(
        &self,
        owner: &RootActorRuntimeWrite,
        kind: SaveKind,
    ) -> io::Result<Arc<DefaultWriterGuards>> {
        let id = &owner.fence.actor_id;
        validate_session_id(id)?;
        let start = Instant::now();
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task_start = Instant::now();
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session_start = Instant::now();
        let session_write = self.acquire_session_write_lock(id, kind).await?;
        tracing::debug!(target: "bamboo.session_persistence", phase="root_writer_admission",
            lifecycle_us=task_start.duration_since(start).as_micros() as u64,
            task_us=session_start.duration_since(task_start).as_micros() as u64,
            session_us=session_start.elapsed().as_micros() as u64,
            "Root writer guards acquired");
        let proof = self
            .root_executions
            .proof(self.sessions_dir.join(id), owner);
        Ok(DefaultWriterGuards::shared_with_root_actor(
            lifecycle,
            task,
            session_write,
            Some(proof),
        ))
    }

    pub(super) async fn save_finalized_root_actor_runtime_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        self.root_executions.before_write(owner).await?;
        let started = Instant::now();
        validate_session_id(&session.id)?;
        if let Some(inherited) = inherited {
            inherited.validate_session(session)?;
        }
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self
            .acquire_session_write_lock(&session.id, SaveKind::Full)
            .await?;
        let proof = RootActorWriteProof::new(self.sessions_dir.join(&session.id), owner.clone());
        let mut guards = DefaultWriterGuards::shared_with_root_actor(
            lifecycle,
            task,
            session_write,
            Some(proof.clone()),
        );
        Arc::get_mut(&mut guards)
            .expect("new Root final writer has no borrowers")
            .root_outcome_finalized = true;
        // Another Store may finish the Child after the outer read. Reconcile
        // once under the physical Root lock, while the original wait is still
        // available to finalize both the suspension and last_run_status.
        let latest = self
            .load_session_unlocked(&session.id)
            .await?
            .filter(|latest| latest.created_at == session.created_at)
            .ok_or_else(|| conflict("Root finalization source changed"))?;
        let confirmed = match inherited {
            Some(wait) => {
                crate::session_merge::matches_persisted_child_wait(session, &latest, wait)?
            }
            None => false,
        };
        let mut reconciled = session.clone();
        crate::session_merge::adopt_durable_background_exec_wait(&mut reconciled, &latest);
        if let Some(registered_at) =
            crate::session_merge::adopt_finalized_child_wait(&mut reconciled, &latest, confirmed)
        {
            crate::session_merge::preserve_finalized_hidden_child_resumes(
                &mut reconciled,
                &latest,
                registered_at,
            );
        }
        if let Some(registered_at) =
            crate::session_merge::adopt_durable_tagged_child_wait(&mut reconciled, &latest)
        {
            crate::session_merge::preserve_finalized_hidden_child_resumes(
                &mut reconciled,
                &latest,
                registered_at,
            );
        }
        self.save_session_after_lock(&reconciled, started, &guards, None)
            .await?;
        let committed = Self::default_writer_job(&guards, move || proof.validate()).await?;
        self.publish_root_actor_runtime(&guards, publish).await?;
        // Same #1053 constraint as session_merge::adopt_root_publication: the
        // persisted proof copy never carries `resolved_token_budget` or
        // `force_manual_compression`, so adopting it would erase the live
        // round's values. `observed_runtime_session_version` may be re-stamped
        // by the sidecar overlay; keeping the caller's observation is still
        // correct because this path already verified the finalized source.
        let mut adopted = committed;
        adopted.resolved_token_budget = session.resolved_token_budget.clone();
        adopted.observed_runtime_session_version = session.observed_runtime_session_version;
        adopted.force_manual_compression = session.force_manual_compression.clone();
        *session = adopted;
        Ok(())
    }
}
