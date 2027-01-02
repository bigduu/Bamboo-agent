use crate::JsonFields;
use std::io;
use std::sync::Arc;

use crate::session::task::TaskList;
use crate::session::types::Session;
use crate::session::PermissionAuditSeed;

/// Result of the retrieval-window-specific execute-boundary checkpoint.
///
/// `Rebased` means persistence observed a newer durable transcript, made no
/// write, and replaced the caller's staged value with a clean reconciled base
/// that must be planned and prepared again before dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetrievalWindowCheckpointOutcome {
    Committed,
    Rebased,
}

/// Immutable provenance for an already-persisted untagged Child wait.
/// The reservation freezes its initial observation once. A bound Root writer
/// can separately retain the confirmed publication of its own terminal wait.
/// Neither may be inferred from a later caller snapshot or Session metadata.
#[derive(Debug, Clone)]
pub struct InheritedChildWait {
    session_id: String,
    created_at: chrono::DateTime<chrono::Utc>,
    wait: crate::WaitingForChildrenState,
}

impl InheritedChildWait {
    pub fn capture(session: &Session) -> Option<Self> {
        let wait = session
            .agent_runtime_state
            .as_ref()?
            .waiting_for_children
            .as_ref()?;
        if wait.registered_by_tool_call_id.is_some() {
            return None;
        }
        Some(Self {
            session_id: session.id.clone(),
            created_at: session.created_at,
            wait: wait.clone(),
        })
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn wait(&self) -> &crate::WaitingForChildrenState {
        &self.wait
    }

    pub fn validate_session(&self, session: &Session) -> io::Result<()> {
        if session.id != self.session_id || session.created_at != self.created_at {
            return Err(io::Error::other(crate::SessionAuthorityConflict(
                "inherited child wait session changed identity or birth".into(),
            )));
        }
        Ok(())
    }
}

/// Provider-boundary admission through the bound Root writer. None from the
/// port below means this execution does not use ordinary Root authority.
#[derive(Debug, Default)]
pub struct RootInboxAdmission {
    pub merged: usize,
    pub committed_messages: Vec<crate::Message>,
    pub admission_error: Option<String>,
    pub rejected_root_chat_input: Option<crate::SessionInboxReceipt>,
}

/// Merge messages from a live runner snapshot into an already-durable
/// transcript without ever removing or rewriting a durable message.
///
/// Runtime sessions are append-oriented, and every newly-created message has a
/// stable id.  A runner may nevertheless be holding a snapshot that predates a
/// concurrent append (for example, an injected child-completion message).  A
/// terminal/error checkpoint must not full-save that stale snapshot: doing so
/// would shrink the transcript.  Keep the durable ordering and append only the
/// live messages whose ids are not durable yet.
pub fn append_missing_runtime_messages(session: &mut Session, durable: &Session) -> usize {
    // Keep matching messages in place. An ID alone does not establish that
    // the runner still has the durable content or compression state.
    let mut prefix = 0;
    for (live, saved) in session.messages.iter_mut().zip(&durable.messages) {
        if live.id != saved.id {
            break;
        }
        if live != saved {
            live.clone_from(saved);
        } else if saved.metadata.is_some() {
            // Equal JSON values can serialize differently (e.g. signed zero).
            live.metadata.clone_from(&saved.metadata);
        }
        prefix += 1;
    }

    let appended = merge_message_suffix(&mut session.messages, &durable.messages, prefix);
    // Provider-native groups are message-anchored and append-only as well. A
    // concurrent durable prefix must not be erased by a stale runner save, and
    // a runner's newly completed group must remain paired with its new message.
    session.merge_provider_transcript_from_durable(durable);
    appended
}

fn merge_message_suffix(
    live: &mut Vec<crate::Message>,
    durable: &[crate::Message],
    prefix: usize,
) -> usize {
    if live.len() == prefix {
        live.extend_from_slice(&durable[prefix..]);
        return 0;
    }

    // One new reply only needs a membership check. Keep it in place unless
    // its ID already occurs anywhere in the durable transcript.
    if prefix == durable.len() && live.len() == prefix + 1 {
        if durable.iter().any(|saved| saved.id == live[prefix].id) {
            live.pop();
            return 0;
        }
        return 1;
    }

    let mut seen = durable
        .iter()
        .map(|message| message.id.clone())
        .collect::<std::collections::HashSet<_>>();
    let missing = live
        .drain(prefix..)
        .filter(|message| seen.insert(message.id.clone()))
        .collect::<Vec<_>>();
    let appended = missing.len();
    live.extend_from_slice(&durable[prefix..]);
    live.extend(missing);
    appended
}

/// Merge the durable SessionInbox admitted-id cursor into a writer snapshot.
///
/// Runtime writers can hold a session clone from before another run admitted
/// an inbox message. No later full save may erase that durable dedupe state.
pub fn merge_session_inbox_admission(session: &mut Session, durable: &Session) {
    let Some(durable_state) = durable.session_inbox_admission().cloned() else {
        return;
    };
    session
        .session_inbox_admission_mut()
        .merge_from(&durable_state);
}

/// Restore durable provider messages identified by their typed
/// `metadata.session_message` marker into a stale writer without preserving
/// unrelated durable suffixes. The bounded cursor is only a fast recent index;
/// the transcript marker is the unbounded source of truth after cursor
/// eviction.
///
/// Insertion follows durable transcript neighbors so an admitted user/runtime
/// message remains ahead of any later assistant output held by the stale
/// runner. This is narrower than [`append_missing_runtime_messages`], retaining
/// the historical shrink semantics for unrelated concurrent messages while
/// making a cursor/tombstone incapable of outliving its transcript entry.
pub fn restore_missing_admitted_inbox_messages(session: &mut Session, durable: &Session) -> usize {
    let admission = durable.session_inbox_admission();
    // When the runner still has every durable ID, no admitted message can be
    // missing. Avoid scanning the cursor and transcript for each row. Leave
    // histories without a cursor on the existing marker-only path.
    if admission.is_some()
        && session.messages.len() >= durable.messages.len()
        && durable
            .messages
            .iter()
            .zip(&session.messages)
            .all(|(saved, current)| saved.id == current.id)
    {
        return 0;
    }

    let mut restored = 0;
    for (durable_index, message) in durable.messages.iter().enumerate() {
        let typed_marker = message
            .metadata_value("session_message")
            .is_some_and(|marker| {
                marker.str_field("id") == Some(message.id.as_str())
                    && marker.str_field("target_session_id") == Some(durable.id.as_str())
                    && crate::SessionMessageId::parse(message.id.clone()).is_ok()
            });
        let recent_cursor = admission.is_some_and(|state| state.contains_str(&message.id));
        if !(typed_marker || recent_cursor)
            || session
                .messages
                .iter()
                .any(|current| current.id == message.id)
        {
            continue;
        }

        let insertion = durable.messages[..durable_index]
            .iter()
            .rev()
            .find_map(|predecessor| {
                session
                    .messages
                    .iter()
                    .position(|current| current.id == predecessor.id)
                    .map(|index| index + 1)
            })
            .or_else(|| {
                durable.messages[durable_index + 1..]
                    .iter()
                    .find_map(|successor| {
                        session
                            .messages
                            .iter()
                            .position(|current| current.id == successor.id)
                    })
            })
            .unwrap_or(session.messages.len());
        session.messages.insert(insertion, message.clone());
        restored += 1;
    }
    restored
}

// Arc must forward *every* override, including methods with a fallback.
// Keep the required save and all optional operations in one declaration.
// The two call arms distinguish `fn name` from `async fn name`.
macro_rules! persistence_port {
    (
        $(#[$doc:meta])*
        pub trait $port:ident: Send + Sync {
            $(#[$save_doc:meta])*
            async fn $save:ident(&self, $session:ident: $session_ty:ty) -> $saved:ty;
            $(
                $(#[$attr:meta])*
                $kind:ident $name_or_fn:ident $($async_name:ident)?
                (&$this:ident $(, $arg:ident: $ty:ty)* $(,)?) -> $ret:ty $body:block
            )*
        }
    ) => {
        $(#[$doc])*
        pub trait $port: Send + Sync {
            $(#[$save_doc])*
            async fn $save(&self, $session: $session_ty) -> $saved;
            $(
                $(#[$attr])*
                $kind $name_or_fn $($async_name)? (&$this $(, $arg: $ty)*) -> $ret $body
            )*
        }

        #[async_trait::async_trait]
        impl<T: $port + ?Sized> $port for Arc<T> {
            async fn $save(&self, $session: $session_ty) -> $saved {
                (**self).$save($session).await
            }
            $(
                $kind $name_or_fn $($async_name)? (&$this $(, $arg: $ty)*) -> $ret {
                    persistence_port!(@call $kind $name_or_fn $($async_name)? ($this $(, $arg)*))
                }
            )*
        }
    };
    (@call fn $name:ident ($this:ident $(, $arg:ident)*)) => {
        (**$this).$name($($arg),*)
    };
    (@call async fn $name:ident ($this:ident $(, $arg:ident)*)) => {
        (**$this).$name($($arg),*).await
    };
}

persistence_port! {
/// Port for runtime (non-authoritative) session persistence.
///
/// Implementors must:
/// - Serialize concurrent saves per session ID.
/// - Merge on-disk authoritative metadata (`title`, `title_generated`, `pinned`, `title_version`,
///   `metadata_version`) before writing, so UI edits are never clobbered.
#[async_trait::async_trait]
pub trait RuntimeSessionPersistence: Send + Sync {
    /// Persist the session, merging any newer authoritative metadata from disk.
    async fn save_runtime_session(&self, session: &mut Session) -> io::Result<()>;

    /// An execution-private binding, never reconstructed from mutable state.
    fn inherited_child_wait(&self) -> Option<InheritedChildWait> {
        None
    }

    /// Return an execution-private view retaining the captured wait provenance
    /// through every intermediate save. Unsupported persisters fail closed.
    fn bind_inherited_child_wait(
        &self,
        _inherited: InheritedChildWait,
    ) -> io::Result<Arc<dyn RuntimeSessionPersistence>> {
        Err(crate::SessionAuthorityConflict::unsupported(
            "execution-scoped inherited child wait persistence is unsupported",
        ))
    }

    /// Immutable capability already captured by this concrete execution.
    /// An unbound Host/default persister never supplies a current owner.
    fn root_actor_writer(&self) -> Option<crate::RootActorRuntimeWrite> {
        None
    }

    /// Whether this execution owns a durable model call usage writer.
    fn records_model_call_usage(&self) -> bool {
        self.records_root_model_call_usage()
    }

    async fn commit_model_call_usage(
        &self,
        session_id: &str,
        session_birth: chrono::DateTime<chrono::Utc>,
        call: crate::ProviderModelCallUsage,
    ) -> io::Result<()> {
        self.commit_root_model_call_usage(session_id, session_birth, call)
            .await
    }

    /// An optional relaxation for read-only Root statistics. Errors, stops,
    /// effectful and final responses always use commit_model_call_usage.
    async fn publish_observation_usage(
        &self,
        session_id: &str,
        session_birth: chrono::DateTime<chrono::Utc>,
        call: crate::ProviderModelCallUsage,
    ) -> io::Result<()> {
        self.commit_model_call_usage(session_id, session_birth, call)
            .await
    }

    /// Whether this execution has a bound Root writer and durable usage storage.
    fn records_root_model_call_usage(&self) -> bool {
        false
    }

    async fn commit_root_model_call_usage(
        &self,
        _session_id: &str,
        _session_birth: chrono::DateTime<chrono::Utc>,
        _call: crate::ProviderModelCallUsage,
    ) -> io::Result<()> {
        crate::storage::unsupported_storage("execution does not support Root model call usage")
    }

    /// Execution-private input restriction. A selector carries no authority;
    /// only a persister already bound to a real Root writer may install it.
    /// Unsupported hosts fail closed. This introduces no durable state.
    fn bind_root_inbox_receipt(
        &self,
        _receipt: crate::SessionInboxReceipt,
    ) -> io::Result<Arc<dyn RuntimeSessionPersistence>> {
        crate::storage::unsupported_storage("Root receipt binding unsupported")
    }

    /// A separate Host-only selector for one runtime-owned paced loop input.
    /// The ordinary selected Human receipt path never admits these inputs.
    fn bind_paced_loop_inbox_receipt(
        &self,
        _receipt: crate::SessionInboxReceipt,
    ) -> io::Result<Arc<dyn RuntimeSessionPersistence>> {
        crate::storage::unsupported_storage("paced Loop receipt binding unsupported")
    }

    fn root_inbox_receipt(&self) -> Option<&crate::SessionInboxReceipt> {
        None
    }

    /// Whether this Host requires an explicit execution capability for the
    /// proposed Root. A route without a bound event/persistence handoff must
    /// reject before claiming or making a provider call.
    fn root_actor_execution_required(&self, _session: &Session) -> bool {
        false
    }

    /// Host execution binding, never a request DTO. Legacy embedders have no
    /// ActorDirectory; a host that enables one must reject unsupported storage
    /// before claiming rather than returning an unfenced writer.
    async fn bind_root_actor_execution(
        &self,
        _session: &Session,
        _run_id: &str,
    ) -> io::Result<Option<RootActorExecutionBinding>> {
        Ok(None)
    }

    async fn bind_root_actor_after_update(
        &self,
        _session: &Session,
        _run_id: &str,
        _predecessor: &crate::ActorActivationFence,
    ) -> io::Result<Option<RootActorExecutionBinding>> {
        crate::storage::unsupported_storage("planned update requires a fenced Root predecessor")
    }

    /// Claim the same fenced Root writer for direct compaction without
    /// attributing its writes or completion to a chat run.
    async fn bind_root_actor_compaction(
        &self,
        _session: &Session,
        _run_id: &str,
    ) -> io::Result<Option<RootActorExecutionBinding>> {
        Ok(None)
    }

    /// Whether this private writer supports the physical profile check.
    fn supports_bound_startup_session(&self) -> bool {
        false
    }

    /// Persist a Root-bound transition only if its original execution profile
    /// still matches under the backend's physical writer and Root authority.
    /// Unsupported persisters must never emulate this with a separate read/save.
    async fn save_bound_startup_session(
        &self,
        _session: &mut Session,
        _expected: &Session,
    ) -> io::Result<()> {
        Err(crate::SessionAuthorityConflict::unsupported(
            "conditional bound startup persistence is unsupported",
        ))
    }

    /// Persist a runner's final snapshot. Implementations with a per-session
    /// lock should reconcile a tool-registered child wait against the latest
    /// durable wait inside that lock: a child may finish after the runner's
    /// last read but before this save. The default retains compatibility for
    /// in-memory and test persisters without that concurrent completion path.
    async fn save_finalized_runtime_session(&self, session: &mut Session) -> io::Result<()> {
        self.save_runtime_session(session).await
    }

    /// Finalize a wait inherited by this execution. Backends must reconcile
    /// against durable state inside their cross-process write transaction.
    /// Unsupported adapters fail closed rather than reopen a read/save race.
    async fn save_finalized_runtime_with_inherited_child_wait(
        &self,
        session: &mut Session,
        inherited: &crate::session::runtime_state::WaitingForChildrenState,
    ) -> io::Result<()> {
        let _ = (session, inherited);
        Err(crate::SessionAuthorityConflict::unsupported(
            "atomic inherited child wait finalization is unsupported",
        ))
    }

    /// Authoritatively seed one validated actor activation.
    ///
    /// Unlike an ordinary runtime save, the incoming RunSpec posture and its
    /// complete audit record must replace any posture left by a previous warm
    /// activation. Implementations must still preserve durable SessionInbox
    /// admission/transcript proof and serialize the operation per session.
    ///
    /// There is no safe generic implementation through
    /// [`Self::save_runtime_session`]: that primitive is explicitly allowed to
    /// adopt a newer disk posture, which would make warm workers sticky across
    /// runs. Custom persisters therefore fail closed until they implement this
    /// authority boundary deliberately.
    async fn seed_runtime_activation(&self, _session: &mut Session) -> io::Result<()> {
        crate::storage::unsupported_storage(
            "runtime persistence does not support authoritative activation seeding",
        )
    }

    /// Atomically persist a worker-declared executor mapping for the current
    /// host-authoritative permission posture.
    ///
    /// The caller supplies the audit revision it observed before dispatch.
    /// Implementations must load and compare that revision while holding the
    /// per-session lock, reject a concurrent posture update, and allocate a new
    /// host revision/timestamp themselves. Remote audit clocks are never an
    /// authority at this boundary.
    async fn record_permission_posture_activation(
        &self,
        _session_id: &str,
        _expected_audit_revision: Option<u64>,
        _seed: &PermissionAuditSeed,
    ) -> io::Result<Option<Session>> {
        crate::storage::unsupported_storage(
            "runtime persistence does not support atomic permission posture activation",
        )
    }

    /// Persist only the runtime control-plane for a session.
    ///
    /// Task lists and other runtime metadata belong to the control-plane and do
    /// not require rewriting the potentially large message transcript. Built-in
    /// persistence implementations with a runtime sidecar should override this
    /// operation with their sidecar-only path. Custom/legacy implementations
    /// remain source-compatible and safely fall back to the full runtime save.
    ///
    /// Callers must not rely on this operation to persist message or
    /// `model_context_state` changes. The durable ledger is checkpoint-owned;
    /// sidecar implementations must preserve its latest committed value while
    /// applying the caller's narrow control-plane mutation.
    async fn save_runtime_control_plane(&self, session: &mut Session) -> io::Result<()> {
        self.save_runtime_session(session).await
    }

    /// Persist a full replacement of this Session's Task list. A backend with
    /// a Task-only writer may leave all other runtime fields in place.
    async fn save_task_plan(&self, session: &mut Session) -> io::Result<()> {
        self.save_runtime_control_plane(session).await
    }

    /// Commit a status-only Task update in the executing Session against the
    /// exact plan it observed.
    /// Return the committed version, at least `minimum_version`. None means
    /// the update cannot be confirmed, including unsupported
    /// persisters. The existing full-list write has its own compatibility path.
    async fn commit_task_status_updates(
        &self,
        _expected: &Session,
        _task_list: &TaskList,
        _minimum_version: u64,
    ) -> io::Result<Option<u64>> {
        Ok(None)
    }

    /// Commit the inferred plan at ordinary Root finalization. Atomic
    /// persisters should use their exact Task writer. Existing embeddings
    /// can retain their checkpoint contract without implementing the Task
    /// tool's compare-and-set port.
    async fn commit_inferred_task_progress(
        &self,
        session: &mut Session,
        task_list: &TaskList,
        minimum_version: u64,
    ) -> io::Result<Option<u64>> {
        if let Some(current) = self.load_runtime_control_plane(&session.id).await? {
            if current.id != session.id
                || current.created_at != session.created_at
                || current.kind != session.kind
                || current.task_list_version_meta() != session.task_list_version_meta()
                || serde_json::to_value(&current.task_list).map_err(io::Error::other)?
                    != serde_json::to_value(&session.task_list).map_err(io::Error::other)?
            {
                return Ok(None);
            }
        }
        let mut staged = session.clone();
        staged.set_task_list(task_list.clone());
        staged.set_task_list_version_meta(minimum_version.to_string());
        self.checkpoint_runtime_session(&mut staged).await?;
        let same_plan = serde_json::to_value(&staged.task_list).map_err(io::Error::other)?
            == serde_json::to_value(task_list).map_err(io::Error::other)?;
        let committed = staged
            .task_list_version_meta()
            .and_then(|version| version.parse::<u64>().ok())
            .filter(|version| same_plan && *version >= minimum_version);
        *session = staged;
        Ok(committed)
    }

    /// Load the representation paired with
    /// [`save_runtime_control_plane`](Self::save_runtime_control_plane).
    ///
    /// Sidecar-capable implementations should return their message-free
    /// control-plane snapshot. The default deliberately returns the full
    /// runtime session: when the paired save also falls back to a full save,
    /// retaining the transcript makes that fallback safe rather than replacing
    /// durable messages with an empty sidecar-shaped snapshot.
    async fn load_runtime_control_plane(&self, session_id: &str) -> io::Result<Option<Session>> {
        self.load_runtime_session(session_id).await
    }

    /// Atomically update only the shared Task list and its version.
    ///
    /// The default is safe for custom/legacy persistence: it loads the full
    /// runtime session, changes only Task-owned fields, then uses the paired
    /// control-plane save (which itself defaults to a full save). Returning
    /// `false` means the implementation could not load the target; callers that
    /// also hold a [`Storage`](crate::storage::Storage) may retain legacy
    /// behavior with an explicit full-load/full-save fallback.
    ///
    /// Implementations with per-session transactions should override this so
    /// the load, narrow mutation and save share one critical section.
    async fn update_task_list_control_plane(
        &self,
        session_id: &str,
        task_list: &TaskList,
        version: &str,
    ) -> io::Result<bool> {
        let Some(mut session) = self.load_runtime_session(session_id).await? else {
            return Ok(false);
        };
        session.set_task_list(task_list.clone());
        session.set_task_list_version_meta(version.to_string());
        self.save_runtime_control_plane(&mut session).await?;
        Ok(true)
    }

    /// Atomically update Task-owned control-plane fields only when the durable
    /// Task generation and exact list still match the expected snapshot.
    ///
    /// `false` covers an unsupported atomic compare-and-patch, a missing target,
    /// or a version conflict. Callers must treat it as a stale write and must
    /// not publish their staged Task state. The default fails closed because a
    /// load followed by a separately locked save is not an atomic CAS.
    async fn update_task_list_control_plane_if_version(
        &self,
        session_id: &str,
        expected_version: &str,
        expected_task_list: &TaskList,
        task_list: &TaskList,
        version: &str,
    ) -> io::Result<bool> {
        let _ = (
            session_id,
            expected_version,
            expected_task_list,
            task_list,
            version,
        );
        Ok(false)
    }

    /// Recoverably compare-and-patch the executing session and its shared root.
    /// Implementations must validate both generations before either target is
    /// written and may return `Ok(true)` only after both Task generations are
    /// durable with no undo record that could later revert them. An error after
    /// one physical write must restore both originals before returning or retain
    /// durable recovery state and fail subsequent paired access closed until
    /// recovery completes. Root-session callers pass the same id twice and
    /// receive the single-target CAS semantics above.
    async fn update_task_list_control_planes_if_version(
        &self,
        session_id: &str,
        shared_session_id: &str,
        expected_version: &str,
        expected_task_list: &TaskList,
        task_list: &TaskList,
        version: &str,
    ) -> io::Result<bool> {
        if session_id == shared_session_id {
            return self
                .update_task_list_control_plane_if_version(
                    session_id,
                    expected_version,
                    expected_task_list,
                    task_list,
                    version,
                )
                .await;
        }
        let _ = (
            session_id,
            shared_session_id,
            expected_version,
            expected_task_list,
            task_list,
            version,
        );
        Ok(false)
    }

    /// Append-safe checkpoint used at the shared engine execute boundary.
    ///
    /// Unlike [`save_runtime_session`](Self::save_runtime_session), this must
    /// preserve messages that were appended durably by a concurrent writer
    /// after the runner loaded its snapshot.  Implementations that can provide
    /// a per-session transaction should override this method and perform the
    /// load/merge/save under one lock.  The default still reconciles against a
    /// latest snapshot for lightweight/custom SDK persisters; the built-in
    /// storage implementation supplies the atomic variant.
    async fn checkpoint_runtime_session(&self, session: &mut Session) -> io::Result<()> {
        if let Some(durable) = self.load_runtime_session(&session.id).await? {
            session
                .check_conversation_generation(&durable)
                .map_err(|error| crate::SessionAuthorityConflict::would_block(error.to_string()))?;
            append_missing_runtime_messages(session, &durable);
            merge_session_inbox_admission(session, &durable);
        }
        self.save_runtime_session(session).await
    }

    /// Bound execution only; unsupported/custom adapters cannot authorize a
    /// continuation by falling back to generic checkpoint or snapshot reads.
    async fn checkpoint_live_bootstrap(
        &self,
        _session: &Session,
        _inbox: Arc<dyn crate::SessionInboxPort>,
        _gate: crate::AdmissionGate,
    ) -> io::Result<crate::LiveBootstrapProof> {
        crate::storage::unsupported_storage("live bootstrap checkpoint unsupported")
    }

    async fn confirm_live_bootstrap(
        &self,
        _proof: &crate::LiveBootstrapProof,
        _inbox: Arc<dyn crate::SessionInboxPort>,
        _publish: crate::RootActorRuntimeEventPublisher,
    ) -> io::Result<()> {
        crate::storage::unsupported_storage("live bootstrap confirmation unsupported")
    }

    /// Only the existing owner may claim structured Loop inputs. Unsupported
    /// adapters do not fall back to ordinary provider-message admission.
    async fn claim_scoped_loop_controls(
        &self,
        _session: &Session,
        _inbox: Arc<dyn crate::SessionInboxPort>,
        _active_run_id: &str,
        _limit: usize,
    ) -> io::Result<Vec<crate::ScopedLoopControlClaim>> {
        crate::storage::unsupported_storage("scoped Loop claims unsupported")
    }

    /// State, immutable control outcome and typed consumption proof share the
    /// actual target checkpoint; ACK is last. Err never means rollback.
    async fn checkpoint_scoped_loop_control(
        &self,
        _session: &mut Session,
        _bindings: &[crate::ScopedLoopControlBinding],
        _activation: Arc<dyn crate::SessionActivationPort>,
        _input: Option<(
            Arc<dyn crate::SessionInboxPort>,
            crate::ScopedLoopControlClaim,
        )>,
    ) -> io::Result<()> {
        crate::storage::unsupported_storage("scoped Loop checkpoint unsupported")
    }

    /// Canonical read after a failed/uncertain checkpoint. A cached Session or
    /// the proposed caller snapshot is not confirmation of what was written.
    async fn load_loop_control_checkpoint(&self, _session_id: &str) -> io::Result<Option<Session>> {
        crate::storage::unsupported_storage("strict Loop checkpoint reload unsupported")
    }

    /// Consume one selected Runtime receipt with this Root's exact writer.
    /// Return the newly checkpointed message after the owned ACK succeeds.
    /// A missing, stale or already committed input cannot authorize startup.
    async fn admit_root_runtime_startup(
        &self,
        _session: &mut Session,
        _inbox: Arc<dyn crate::SessionInboxPort>,
        _startup: &crate::SessionRuntimeStartup,
        _run_id: &str,
    ) -> io::Result<crate::Message> {
        crate::storage::unsupported_storage("exact Root Runtime Inbox startup unsupported")
    }

    /// Read control state only when this writer can prove an empty
    /// unselected Inbox and validate the exact provider turn's authority.
    async fn observe_empty_root_turn(
        &self,
        _session: &Session,
        _storage: &Arc<dyn crate::storage::Storage>,
        _inbox: Arc<dyn crate::SessionInboxPort>,
        _active_run_id: Option<&str>,
    ) -> io::Result<Option<Box<Session>>> {
        Ok(None)
    }

    /// Observe controls for one unselected provider turn. Older adapters
    /// retain their existing empty observation and full admission fallback.
    async fn observe_root_turn_controls(
        &self,
        session: &Session,
        storage: &Arc<dyn crate::storage::Storage>,
        inbox: Arc<dyn crate::SessionInboxPort>,
        active_run_id: Option<&str>,
    ) -> io::Result<Option<crate::RootTurnControls>> {
        Ok(self
            .observe_empty_root_turn(session, storage, inbox, active_run_id)
            .await?
            .map(|session| crate::RootTurnControls::new(session, true)))
    }

    async fn admit_root_inbox(
        &self,
        _session: &mut Session,
        _inbox: Arc<dyn crate::SessionInboxPort>,
        _active_run_id: Option<&str>,
    ) -> io::Result<Option<RootInboxAdmission>> {
        Ok(None)
    }

    /// A continuing provider turn may have a narrower input policy than
    /// ordinary Inbox admission. Preserve exact startup selection by default.
    async fn admit_root_inbox_for_turn(
        &self,
        session: &mut Session,
        inbox: Arc<dyn crate::SessionInboxPort>,
        active_run_id: Option<&str>,
    ) -> io::Result<Option<RootInboxAdmission>> {
        self.admit_root_inbox(session, inbox, active_run_id).await
    }

    /// Admit only the reserved first Work input through an existing owned
    /// Root writer. This selector alone does not grant dispatch or tool rights.
    async fn admit_managed_work_input(
        &self,
        _session: &mut Session,
        _inbox: Arc<dyn crate::SessionInboxPort>,
        _run_id: &str,
        _expected: &crate::SessionMessageId,
    ) -> io::Result<RootInboxAdmission> {
        crate::storage::unsupported_storage("managed Work Inbox unsupported")
    }

    /// Atomically commit a staged archive transcript rewrite.
    ///
    /// `expected_base` is the exact pre-archive Session used for planning.
    /// Implementations must compare it with the latest durable transcript while
    /// holding their per-session serialization lock. If a concurrent append or
    /// rewrite is present, they must perform no save, rebase `staged` onto that
    /// durable snapshot, and return [`RetrievalWindowCheckpointOutcome::Rebased`].
    /// Otherwise they must preserve the staged message archive flags and commit
    /// them with the compression event and model-context reset. The built-in
    /// implementation also accepts a MessageSummary archive through this same
    /// boundary, preserving raw history while replacing its derived summary.
    ///
    /// There is no safe fallback through the ordinary append-only checkpoint,
    /// because that path deliberately restores durable message clones and would
    /// erase the new archive flags. Custom persisters therefore fail closed
    /// until they implement this boundary explicitly.
    async fn checkpoint_retrieval_window(
        &self,
        _expected_base: &Session,
        _staged: &mut Session,
    ) -> io::Result<RetrievalWindowCheckpointOutcome> {
        crate::storage::unsupported_storage(
            "runtime persistence does not support retrieval-window checkpoints",
        )
    }

    /// Atomically commit a provider-visible System-prompt rewrite.
    ///
    /// This is deliberately separate from both the append-safe runtime
    /// checkpoint (which must restore durable message content) and the
    /// retrieval-window archive checkpoint (which requires a new archive
    /// event). Implementations compare `expected_base` under their per-session
    /// lock, return `Rebased` without writing on conflict, and accept only the
    /// bounded prompt rewrite plus its provider/model-context reset.
    async fn checkpoint_prompt_rewrite(
        &self,
        _expected_base: &Session,
        _staged: &mut Session,
    ) -> io::Result<RetrievalWindowCheckpointOutcome> {
        crate::storage::unsupported_storage(
            "runtime persistence does not support prompt-rewrite checkpoints",
        )
    }

    /// Atomically commit one permanently rejected `archive_context` result.
    ///
    /// This boundary permits only the correlated Tool result rewrite, the
    /// bounded consumed/rejection metadata, and the provider/model-context
    /// reset required to make that rewrite visible. Implementations compare
    /// `expected_base` under their per-session lock and return `Rebased`
    /// without writing when the durable transcript changed concurrently.
    async fn checkpoint_manual_archive_rejection(
        &self,
        _expected_base: &Session,
        _staged: &mut Session,
    ) -> io::Result<RetrievalWindowCheckpointOutcome> {
        crate::storage::unsupported_storage(
            "runtime persistence does not support manual archive-rejection checkpoints",
        )
    }

    /// Atomically consume one successful no-op `archive_context` request.
    ///
    /// This boundary permits only the correlated consumed-occurrence marker.
    /// Implementations compare `expected_base` under their per-session lock
    /// and return `Rebased` without writing when any durable transcript,
    /// metadata, runtime metadata, or execution-profile field changed. The
    /// caller must then restage the marker from the returned durable snapshot.
    async fn checkpoint_manual_archive_consumption(
        &self,
        _expected_base: &Session,
        _staged: &mut Session,
    ) -> io::Result<RetrievalWindowCheckpointOutcome> {
        crate::storage::unsupported_storage(
            "runtime persistence does not support manual archive-consumption checkpoints",
        )
    }

    /// Load the latest runtime-visible session snapshot when the persistence
    /// implementation can coordinate reads. Tools may update a repository-owned
    /// clone while an agent loop holds its own live Session; the loop uses this
    /// hook to merge narrowly-scoped tool side effects before its next save.
    async fn load_runtime_session(&self, _session_id: &str) -> io::Result<Option<Session>> {
        Ok(None)
    }

    /// Read a canonical snapshot for execution admission without publishing or
    /// trusting a cached clone. Preserve the same bound-reader checks as the
    /// runtime loader. A persister with a cache must override this operation to
    /// read its durable source (or return Unsupported); the default serves
    /// uncached/legacy loaders. This read never grants execution/write authority.
    async fn load_runtime_admission_snapshot(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Session>> {
        self.load_runtime_session(session_id).await
    }

    /// Clear the bounded compatibility queue iff it still equals the entries
    /// that were durably copied into SessionInbox. Implementations with a
    /// per-session transaction should override this method.
    async fn clear_legacy_pending_messages(
        &self,
        session_id: &str,
        expected: &[serde_json::Value],
    ) -> io::Result<bool> {
        let Some(mut latest) = self.load_runtime_session(session_id).await? else {
            return Ok(false);
        };
        if latest.pending_injected_messages().as_deref() != Some(expected) {
            return Ok(false);
        }
        latest.clear_pending_injected_messages();
        self.save_runtime_session(&mut latest).await?;
        Ok(true)
    }

    /// Append one JSON-line analysis record to the session's append-only
    /// token-usage log (see [`Storage::append_token_usage_record`]). Defaults to
    /// a no-op so non-file-backed persisters are unaffected.
    ///
    /// [`Storage::append_token_usage_record`]: crate::storage::Storage::append_token_usage_record
    async fn append_token_usage_record(&self, session_id: &str, json_line: &str) -> io::Result<()> {
        let _ = (session_id, json_line);
        Ok(())
    }
}
}

/// Ownership passed from the canonical repository into one concrete runtime.
/// The runtime owns renewal and finish; dropping an execution must release its
/// own fence without ever finishing a replacement owner.
pub struct RootActorExecutionBinding {
    pub persistence: Arc<dyn RuntimeSessionPersistence>,
    pub directory: Arc<dyn crate::ActorDirectoryPort>,
    pub owner: crate::RootActorRuntimeWrite,
    pub lease_duration: std::time::Duration,
    /// Deadline from the persisted claim, before the timer is scheduled.
    pub initial_lease_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Synchronous publication retained by the real terminal storage guards.
    pub terminal_publisher: Option<crate::storage::RootActorRuntimePublisher>,
    abandon: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl RootActorExecutionBinding {
    pub fn new(
        persistence: Arc<dyn RuntimeSessionPersistence>,
        directory: Arc<dyn crate::ActorDirectoryPort>,
        owner: crate::RootActorRuntimeWrite,
        lease_duration: std::time::Duration,
        abandon: impl FnOnce() + Send + Sync + 'static,
    ) -> Self {
        Self {
            persistence,
            directory,
            owner,
            lease_duration,
            initial_lease_expires_at: None,
            terminal_publisher: None,
            abandon: Some(Box::new(abandon)),
        }
    }

    pub fn with_terminal_publisher(
        mut self,
        publish: crate::storage::RootActorRuntimePublisher,
    ) -> Self {
        self.terminal_publisher = Some(publish);
        self
    }

    /// The runtime calls this only after handing finish to an owned detached
    /// job, so cancellation of the waiter cannot strand this execution.
    pub fn disarm_abandonment(&mut self) {
        self.abandon.take();
    }
}

impl Drop for RootActorExecutionBinding {
    fn drop(&mut self) {
        if let Some(abandon) = self.abandon.take() {
            abandon();
        }
    }
}

#[cfg(test)]
mod arc_forwarding_tests {
    use super::*;
    use std::task::{Context, Poll, Waker};

    struct Writer;

    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for Writer {
        async fn save_runtime_session(&self, _: &mut Session) -> io::Result<()> {
            Ok(())
        }

        fn records_model_call_usage(&self) -> bool {
            true
        }

        async fn append_token_usage_record(
            &self,
            session_id: &str,
            json_line: &str,
        ) -> io::Result<()> {
            assert_eq!((session_id, json_line), ("s", "{}"));
            Err(io::ErrorKind::Interrupted.into())
        }
    }

    #[test]
    fn arc_forwards_sync_and_async_overrides_instead_of_reusing_defaults() {
        let writer: Arc<dyn RuntimeSessionPersistence> = Arc::new(Writer);
        assert!(RuntimeSessionPersistence::records_model_call_usage(&writer));
        let mut result = RuntimeSessionPersistence::append_token_usage_record(&writer, "s", "{}");
        assert!(matches!(
            result.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(err)) if err.kind()==io::ErrorKind::Interrupted
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Message, SessionMessageEnvelope};

    #[test]
    fn checkpoint_without_new_messages_keeps_concurrent_history_and_provider_route() {
        let mut durable = Session::new("root", "model");
        durable.messages.push(Message::user("first"));
        let mut runner = durable.clone();
        durable.messages.push(Message::assistant("saved", None));
        durable
            .activate_provider_transcript_route(
                crate::ProviderFamily::OpenAi,
                crate::ProviderProtocol::OpenAiResponsesV1,
                &"a".repeat(64),
            )
            .unwrap();
        assert_ne!(runner.provider_transcript, durable.provider_transcript);

        for _ in 0..2 {
            assert_eq!(append_missing_runtime_messages(&mut runner, &durable), 0);
            assert_eq!(runner.messages, durable.messages);
            assert_eq!(runner.provider_transcript, durable.provider_transcript);
        }
    }

    #[test]
    fn checkpoint_drops_a_single_reply_reusing_an_earlier_id() {
        let mut durable = Session::new("root", "model");
        durable.messages = vec![Message::user("first"), Message::assistant("second", None)];
        let mut runner = durable.clone();
        let mut duplicate = runner.messages[0].clone();
        duplicate.content = "stale".into();
        runner.messages.push(duplicate);

        assert_eq!(append_missing_runtime_messages(&mut runner, &durable), 0);
        assert_eq!(runner.messages, durable.messages);
    }

    #[test]
    fn checkpoint_reuses_matching_history_and_moves_new_messages() {
        let mut durable = Session::new("root", "model");
        durable.messages = vec![Message::user("x".repeat(64 * 1024))];
        let mut runner = durable.clone();
        runner.messages.push(Message::assistant("answer", None));
        let history = runner.messages[0].content.as_ptr();
        let reply = runner.messages[1].content.as_ptr();

        assert_eq!(append_missing_runtime_messages(&mut runner, &durable), 1);
        assert_eq!(runner.messages[0].content.as_ptr(), history);
        assert_eq!(runner.messages[1].content.as_ptr(), reply);
        assert_eq!(runner.messages[0], durable.messages[0]);
        assert_eq!(runner.messages[1].content, "answer");
    }

    #[test]
    fn checkpoint_keeps_durable_edits_and_duplicates_before_first_missing_reply() {
        let mut durable = Session::new("root", "model");
        durable.messages = vec![Message::user("original"), Message::assistant("later", None)];
        let mut runner = durable.clone();
        let new = Message::user("new");
        runner.messages.insert(1, new.clone());
        let mut duplicate = new.clone();
        duplicate.content = "ignored".into();
        runner.messages.push(duplicate);

        durable.messages[0].content = "edited".into();
        durable.messages[0].compressed = true;
        durable.messages.insert(1, Message::user("concurrent"));
        durable.messages.push(durable.messages[0].clone());
        let mut expected = durable.messages.clone();
        expected.push(new);

        assert_eq!(append_missing_runtime_messages(&mut runner, &durable), 1);
        assert_eq!(runner.messages, expected);
        assert_eq!(append_missing_runtime_messages(&mut runner, &durable), 1);
        assert_eq!(runner.messages, expected);
    }

    #[test]
    fn checkpoint_retains_exact_durable_metadata_when_numbers_compare_equal() {
        let mut durable = Session::new("root", "model");
        durable.messages = vec![Message::user("same")];
        durable.messages[0].metadata = Some(serde_json::json!({"value": -0.0}));
        let mut runner = durable.clone();
        runner.messages[0].metadata = Some(serde_json::json!({"value": 0.0}));

        assert_eq!(append_missing_runtime_messages(&mut runner, &durable), 0);
        assert_eq!(
            serde_json::to_vec(&runner.messages).unwrap(),
            serde_json::to_vec(&durable.messages).unwrap()
        );
    }

    fn durable_history() -> Session {
        let mut durable = Session::new("root", "model");
        let old = SessionMessageEnvelope::user_input(&durable.id, "outside the cursor");
        let recent = SessionMessageEnvelope::user_input(&durable.id, "recent");
        durable.messages = vec![
            Message::system("start"),
            old.to_provider_message().unwrap(),
            recent.to_provider_message().unwrap(),
        ];
        durable.session_inbox_admission_mut().record(recent.id, 2);
        durable
    }

    #[test]
    fn matching_ids_keep_runner_edits_and_new_suffix() {
        let durable = durable_history();
        let mut runner = durable.clone();
        runner.messages[1].content = "edited".into();
        runner.messages.push(Message::assistant("reply", None));
        let before = runner.messages.clone();
        assert_eq!(
            restore_missing_admitted_inbox_messages(&mut runner, &durable),
            0
        );
        assert_eq!(runner.messages, before);
    }

    #[test]
    fn shorter_prefix_restores_missing_admitted_tail() {
        let durable = durable_history();
        let mut runner = durable.clone();
        runner.messages.pop();
        assert_eq!(
            restore_missing_admitted_inbox_messages(&mut runner, &durable),
            1
        );
        assert_eq!(runner.messages, durable.messages);
    }

    #[test]
    fn reordered_same_length_restores_evicted_marker_next_to_its_predecessor() {
        let durable = durable_history();
        let mut runner = durable.clone();
        runner.messages.remove(1);
        runner.messages.swap(0, 1);
        let reply = Message::assistant("reply", None);
        runner.messages.push(reply.clone());
        assert_eq!(
            restore_missing_admitted_inbox_messages(&mut runner, &durable),
            1
        );
        let [start, old, recent]: [Message; 3] = durable.messages.try_into().unwrap();
        assert_eq!(runner.messages, [recent, start, old, reply]);
    }
}
