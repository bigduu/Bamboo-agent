//! Storage port definitions — abstract interfaces for session persistence.
//!
//! These traits define the boundary between the domain layer and storage
//! implementations. Concrete implementations live in infrastructure crates.

use std::collections::HashSet;

mod peer_directory;
pub use peer_directory::{SessionPeerEntry, SessionPeerPage};

use crate::session::types::Session;
use crate::session::{RootModeOperationDecision, RootModeOperationRequest};
use crate::{
    SupervisorBootstrapReceipt, SupervisorLinkObservation, SupervisorManagementReceipt,
    SupervisorManagementRequest, SupervisorReference, SupervisorScopeObservation,
};

/// A concrete ordinary Root execution's write capability. This is never read
/// from Session metadata or an HTTP request.
#[derive(Debug, Clone)]
pub struct RootActorRuntimeWrite {
    pub fence: crate::ActorActivationFence,
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Immutable original-caller data, never replaced by a new activation.
    pub conversation_generation: crate::ConversationGenerationObservation,
}

/// Authority for a Task-only replacement made by a running Actor.
pub enum TaskControlPlaneWriter<'a> {
    Root(&'a RootActorRuntimeWrite),
    Child(&'a ChildActorRuntimeWrite),
}

/// Process-local storage result. It is not serializable and is not itself a grant.
/// The Host must retain the exact returned value; an HTTP caller supplies only
/// a selector, never this object. Concrete storage checks its own private type.
#[derive(Clone)]
pub struct LiveBootstrapProof {
    storage_value: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    gate: crate::AdmissionGate,
}

impl LiveBootstrapProof {
    /// Storage adapter hook. Confirm must downcast to the adapter's private
    /// type and independently revalidate its bound execution and state.
    #[doc(hidden)]
    pub fn from_storage<T: std::any::Any + Send + Sync>(
        value: T,
        gate: crate::AdmissionGate,
    ) -> Self {
        Self {
            storage_value: std::sync::Arc::new(value),
            gate,
        }
    }

    #[doc(hidden)]
    pub fn storage_ref<T: std::any::Any + Send + Sync>(&self) -> Option<&T> {
        self.storage_value.downcast_ref::<T>()
    }

    /// Match an execution-owned producer offer to the exact capture gate.
    pub fn matches_gate(&self, gate: &crate::AdmissionGate) -> bool {
        self.gate.same_instance(gate)
    }

    /// Cancel this exact proof's decision, not a separately supplied gate.
    pub fn cancel_if_pending(&self) {
        self.gate.cancel_if_pending();
    }

    /// Observation only; confirmation must still commit under its real locks.
    pub fn is_cancelled(&self) -> bool {
        self.gate.is_cancelled()
    }

    /// Observation only. The producer may check this after the decision
    /// callback has returned; never call it from inside the gate callback.
    pub fn is_committed(&self) -> bool {
        self.gate.is_committed()
    }

    #[doc(hidden)]
    pub fn storage_gate(&self) -> crate::AdmissionGate {
        self.gate.clone()
    }
}

/// Target-only transport disposal, issued by the actual registered owner.
/// `binding` identifies bytes to retire; it is NOT a retained Supervisor grant.
/// The callback must retain a closed exact owner and never notify or activate.
/// This operation does not publish Session state, cursor, or control receipts.
pub struct ScopedLoopTransportRetirement<'a> {
    pub binding: &'a crate::ScopedLoopControlBinding,
    pub inbox: std::sync::Arc<dyn crate::SessionInboxPort>,
    pub owner: Option<&'a RootActorRuntimeWrite>,
    pub retain: std::sync::Arc<
        dyn Fn() -> std::io::Result<std::sync::Arc<dyn crate::SessionRunDeliveryGuard>>
            + Send
            + Sync,
    >,
}

/// Exact native Child execution capability captured by its Host after Actor admission.
/// This is not serialized and never recovered from Session metadata.
#[derive(Debug, Clone)]
pub struct ChildActorRuntimeWrite {
    pub fence: crate::ActorActivationFence,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub root_session_id: String,
    pub parent_session_id: String,
    pub parent_created_at: chrono::DateTime<chrono::Utc>,
    pub spawn_depth: u32,
    pub project_id: Option<String>,
}

impl ChildActorRuntimeWrite {
    /// Capture identity only. Every actual operation independently checks the
    /// current canonical Actor fence, birth and complete ancestor chain.
    pub fn from_session(
        fence: crate::ActorActivationFence,
        session: &Session,
    ) -> std::io::Result<Self> {
        if session.kind != crate::SessionKind::Child
            || !session.authority_identity.is_ordinary()
            || fence.actor_id != session.id
        {
            return Err(std::io::Error::other(
                "native Child execution identity required",
            ));
        }
        Ok(Self {
            fence,
            created_at: session.created_at,
            root_session_id: session.root_session_id.clone(),
            parent_session_id: session
                .parent_session_id
                .clone()
                .ok_or_else(|| std::io::Error::other("Child parent missing"))?,
            parent_created_at: session
                .parent_created_at
                .ok_or_else(|| std::io::Error::other("Child parent birth missing"))?,
            spawn_depth: session.spawn_depth,
            project_id: session.project_id_meta(),
        })
    }
}

/// Full/runtime publication through the dedicated native Child capability.
/// Optional input is checkpointed and ACKed under the same physical guards.
pub struct ChildActorRuntimeSave<'a> {
    pub owner: &'a ChildActorRuntimeWrite,
    pub session: &'a mut Session,
    pub runtime_only: bool,
    pub inherited: Option<&'a crate::InheritedChildWait>,
    pub finalized_wait: Option<&'a crate::session::runtime_state::WaitingForChildrenState>,
    pub input: Option<(
        std::sync::Arc<dyn crate::SessionInboxPort>,
        crate::SessionInboxOwnedClaim,
    )>,
    pub publish: RootActorRuntimePublisher,
}

/// Synchronous cache publication at the storage commit boundary. Implementors
/// retain the same physical guards and revalidate the owner before invoking it.
/// Full Root writers must invoke this exactly once with the committed snapshot
/// before returning success. A caller that cannot confirm this publication
/// treats the result as unknown; it cannot use its candidate as committed data.
pub type RootActorRuntimePublisher = std::sync::Arc<dyn Fn(&Session) + Send + Sync>;

/// Original Supervisor and target observations for a delegated permission
/// response. The final writer rechecks these and the approval contract while
/// retaining its canonical authority locks.
pub struct SupervisorApprovalCommit {
    pub caller: crate::SessionCallerReference,
    pub supervisor: SupervisorReference,
    pub target: crate::SupervisorCurrentUserTarget,
    pub reference: String,
    pub notice: crate::SessionMessageEnvelope,
    /// Validate the retained source and target snapshots without reentering storage.
    pub validate: SupervisorApprovalValidator,
}

pub type SupervisorApprovalValidator =
    Box<dyn Fn(&Session, &Session) -> std::io::Result<()> + Send + Sync>;

/// Main message metadata written only by the fenced delegated response commit.
pub const SUPERVISOR_APPROVAL_RESPONSE_KEY: &str = "supervisor_approval_response.v1";

#[derive(PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SupervisorApprovalResponseOrigin {
    pub caller: crate::SessionCallerReference,
    pub target: crate::SupervisorCurrentUserTarget,
    pub reference: String,
    pub notice: crate::SessionMessageEnvelope,
    pub occurrence: crate::ResponseOccurrence,
}

/// The final sink receives a fresh owner check while the physical authority
/// guards remain owned by the publication job. Check immediately before each
/// final effect, including after any journal scan performed by the sink.
pub type RootActorRuntimeEventPublisher =
    Box<dyn FnOnce(&dyn Fn() -> std::io::Result<()>) -> std::io::Result<()> + Send>;

/// Explicit presentation-only intent. This is not authority to change other
/// Session fields or to refresh an already-stale Actor observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPresentationMutation {
    Title,
    Pinned,
    Category,
}

/// Identity of a derived history snapshot. Legacy clear changes the epoch
/// even when the conversation revision stays at zero.
#[derive(Clone, PartialEq, Eq)]
pub struct DerivedSessionScope {
    pub session_id: String,
    generation: [u8; 32],
}

pub type SummarySegmentScope = DerivedSessionScope;

impl DerivedSessionScope {
    pub fn for_session(session: &Session) -> Option<Self> {
        use sha2::{Digest, Sha256};
        let bytes = serde_json::to_vec(&(
            session.created_at,
            &session.conversation_reset,
            session.metadata.get(crate::SIDE_CHAT_CLEAR_EPOCH_KEY),
            &session.authority_identity,
            session.root_tool_authority_revision,
        ))
        .ok()?;
        Some(Self {
            session_id: session.id.clone(),
            generation: Sha256::digest(bytes).into(),
        })
    }

    pub fn generation(&self) -> &[u8; 32] {
        &self.generation
    }
}

/// Exact native invocations admitted by both capture and transcript review.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairRunner {
    #[default]
    Go,
    Rust,
    Typescript,
}

impl RepairRunner {
    pub const fn command(self) -> &'static str {
        match self {
            Self::Go => "go test -json -count=1 .",
            Self::Rust => "cargo test --quiet --locked --offline --test regression -- --format pretty --test-threads=1",
            Self::Typescript => "node --test --test-reporter=tap regression.test.ts",
        }
    }

    pub fn from_input(args: &serde_json::Value) -> Option<Self> {
        if !(args["workdir"].is_null() || args["workdir"] == ".")
            || !(args["interactive"].is_null() || args["interactive"] == false)
        {
            return None;
        }
        let cmd = args["cmd"].as_str()?;
        [Self::Go, Self::Rust, Self::Typescript]
            .into_iter()
            .find(|runner| runner.command() == cmd)
    }

    fn is_go(&self) -> bool {
        *self == Self::Go
    }
}

/// One complete native suite run under an unchanged workspace snapshot.
/// A passing result has no failure digest, even without a preceding regression.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestAttempt {
    pub runner: RepairRunner,
    pub section: Option<[u8; 32]>,
    pub workspace: [u8; 32],
    pub task: [u8; 32],
    pub call: [u8; 32],
    /// Frozen test files and manifests.
    pub tests: [u8; 32],
    /// Package and ordered test identities, independent of results.
    pub suite: [u8; 32],
    pub failure: Option<[u8; 32]>,
}

/// A native regression and subsequent green rerun. Runner, digests and a count only. The
/// evidence key is independent of task names, branch and session lifetime.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepairCase {
    #[serde(default, skip_serializing_if = "RepairRunner::is_go")]
    pub runner: RepairRunner,
    pub evidence: [u8; 32],
    pub task: [u8; 32],
    pub section: Option<[u8; 32]>,
    pub tests: [u8; 32],
    pub before: [u8; 32],
    pub after: [u8; 32],
    /// Distinct source paths added, deleted or modified. Absent on legacy rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_files: Option<u16>,
    pub regression: [u8; 32],
    pub controls: [u8; 32],
    pub failed_call: [u8; 32],
    pub passed_call: [u8; 32],
}

impl RepairCase {
    /// Each snapshot must include at least one test file within this cap.
    pub const SNAPSHOT_FILE_LIMIT: u16 = 128;
    pub const MAX_CHANGED_FILES: u16 = 2 * (Self::SNAPSHOT_FILE_LIMIT - 1);
}

/// A validated map result. Only the summarizer may combine these into a
/// candidate. No part is itself a conversation message or commit receipt.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct SummarySegment {
    pub namespace: [u8; 32],
    pub prompt: [u8; 32],
    pub start: [u8; 32],
    pub units: usize,
    pub content: String,
}

/// Atomic ordinary Root checkpoint. The writer holds the physical lock from
/// validating the complete read version through publication. Discard and
/// reconcile any stale preparation against the locked canonical state.
/// The writer owns the candidate. Only the confirmed view can return to the runner.
#[async_trait::async_trait]
pub trait RootCheckpointWriter: Send + Sync {
    async fn checkpoint_running_root(
        &self,
        owner: &RootActorRuntimeWrite,
        candidate: Box<Session>,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<Box<Session>>;
}

/// Trait for session storage backends.
///
/// Provides an abstract interface for persisting and retrieving session data.
/// Implementations can use different storage backends
/// (e.g., JSONL files, databases, cloud storage).
#[async_trait::async_trait]
pub trait Storage: Send + Sync {
    /// Backends without an atomic checkpoint retain the merge coordinator.
    fn root_checkpoint_writer(&self) -> Option<&dyn RootCheckpointWriter> {
        None
    }

    /// Optional host observation, independent of repair attribution.
    async fn save_test_attempt(
        &self,
        _scope: &DerivedSessionScope,
        _project: &str,
        _attempt: TestAttempt,
    ) -> std::io::Result<()> {
        Ok(())
    }

    async fn load_test_attempts(
        &self,
        _scope: &DerivedSessionScope,
        _project: &str,
    ) -> std::io::Result<Vec<TestAttempt>> {
        Err(std::io::ErrorKind::Unsupported.into())
    }

    /// Optional host observation only. Never counts as lesson feedback.
    async fn save_repair_case(
        &self,
        _scope: &DerivedSessionScope,
        _project: &str,
        _case: RepairCase,
    ) -> std::io::Result<()> {
        Ok(())
    }

    /// Host-only evidence for this session generation and project. Backends
    /// must exclude legacy observations without a source change count.
    async fn load_repair_cases(
        &self,
        _scope: &DerivedSessionScope,
        _project: &str,
    ) -> std::io::Result<Vec<RepairCase>> {
        Err(std::io::ErrorKind::Unsupported.into())
    }

    /// Optional derived data, isolated from session export and transcript reads.
    async fn load_summary_segments(
        &self,
        _scope: &SummarySegmentScope,
    ) -> std::io::Result<Vec<SummarySegment>> {
        Err(std::io::ErrorKind::Unsupported.into())
    }

    async fn save_summary_segment(
        &self,
        _scope: &SummarySegmentScope,
        _segment: SummarySegment,
    ) -> std::io::Result<()> {
        Ok(())
    }

    /// Commit one title, pin, or category mutation.
    /// Actor-aware backends compare the complete candidate with canonical
    /// state under their writer guards, require exact revision advances, and
    /// propagate only already-current observations. Return the exact committed
    /// snapshot, including backend-owned bookkeeping.
    async fn save_presentation_metadata_committed(
        &self,
        session: &Session,
        mutation: SessionPresentationMutation,
    ) -> std::io::Result<Session> {
        match mutation {
            SessionPresentationMutation::Title => self.save_manual_title_committed(session).await,
            SessionPresentationMutation::Pinned | SessionPresentationMutation::Category => {
                self.save_session(session).await?;
                Ok(session.clone())
            }
        }
    }

    /// Confirm committed presentation metadata, including a no-op. The legacy
    /// title port already validates the complete canonical Session and Actor
    /// observations, so existing adapters retain their validation behavior.
    async fn validate_presentation_metadata_observations(
        &self,
        expected: &Session,
    ) -> std::io::Result<()> {
        self.validate_title_observations(expected).await
    }

    /// Persist an explicit manual-title mutation. Actor-aware backends must
    /// compare it with current canonical state under the full writer guards,
    /// allowing only the title fields and exact version advances. Generic
    /// Session saves (for example resident frame resets) are a separate lane.
    /// Backends without Actor observations retain their ordinary save behavior.
    async fn save_manual_title(&self, session: &Session) -> std::io::Result<()> {
        self.save_session(session).await
    }

    /// Return the exact candidate committed by the title transaction, including
    /// backend-owned bookkeeping. Confirmation must still validate this value.
    /// Backends which normalize the candidate must override this method.
    async fn save_manual_title_committed(&self, session: &Session) -> std::io::Result<Session> {
        self.save_manual_title(session).await?;
        Ok(session.clone())
    }

    /// Validate a manual title before reporting success, including a no-op.
    /// Backends with Actor metadata observations must reread canonical state
    /// under their writer guards and reject stale or incomplete observations.
    /// This must not initialize, refresh or repair any authority. The default
    /// preserves title behavior for stores without Actor observations.
    async fn validate_title_observations(&self, expected: &Session) -> std::io::Result<()> {
        let _ = expected;
        Ok(())
    }

    /// Native Child support is separate from the ordinary Root contract.
    fn supports_child_actor_runtime_write(&self) -> bool {
        false
    }

    fn bind_child_actor_inbox(
        &self,
        owner: &ChildActorRuntimeWrite,
        inbox: std::sync::Arc<dyn crate::SessionInboxPort>,
    ) -> std::io::Result<std::sync::Arc<dyn crate::SessionInboxPort>> {
        let _ = (owner, inbox);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage does not support owned Child Inbox admission",
        ))
    }

    async fn save_child_actor_runtime(
        &self,
        request: ChildActorRuntimeSave<'_>,
    ) -> std::io::Result<()> {
        let _ = request;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage does not support fenced Child runtime writes",
        ))
    }

    async fn publish_child_actor_runtime_event(
        &self,
        owner: &ChildActorRuntimeWrite,
        publish: RootActorRuntimeEventPublisher,
    ) -> std::io::Result<()> {
        let _ = (owner, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage does not support fenced Child runtime events",
        ))
    }

    fn supports_child_model_call_usage(&self) -> bool {
        false
    }

    /// Commit one provider receipt under the exact active Child writer.
    /// A replay with the same contents is idempotent.
    async fn commit_child_model_call_usage(
        &self,
        _owner: &ChildActorRuntimeWrite,
        _call: crate::ProviderModelCallUsage,
    ) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support Child model call usage",
        ))
    }

    /// Bind an Inbox to this exact Root execution before opting into owned
    /// claims. Unsupported/custom queues fail closed, without a legacy claim.
    fn bind_root_actor_inbox(
        &self,
        owner: &RootActorRuntimeWrite,
        inbox: std::sync::Arc<dyn crate::SessionInboxPort>,
    ) -> std::io::Result<std::sync::Arc<dyn crate::SessionInboxPort>> {
        let _ = (owner, inbox);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support owned Root Inbox admission",
        ))
    }

    /// Commit the typed message and cursor through the existing full writer,
    /// then ACK while retaining the same Root and Inbox physical guards.
    async fn save_root_actor_input(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &Session,
        inbox: std::sync::Arc<dyn crate::SessionInboxPort>,
        claim: &crate::SessionInboxOwnedClaim,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<()> {
        let _ = (owner, session, inbox, claim, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support fenced Root input checkpoints",
        ))
    }

    /// Strict, uncached full observation under retained canonical Supervisor
    /// authority and the exact live host grant. This read is not a write grant.
    async fn load_scoped_loop_session(
        &self,
        binding: &crate::ScopedLoopControlBinding,
        activation: std::sync::Arc<dyn crate::SessionActivationPort>,
    ) -> std::io::Result<Option<Session>> {
        let _ = (binding, activation);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support scoped Loop observations",
        ))
    }

    /// Publish Loop state and typed consumption before ACK, retaining the same
    /// canonical and exact owner guards. Err is not a rollback receipt: callers
    /// must stop dispatch and must not save the proposed state generically.
    async fn checkpoint_scoped_loop(
        &self,
        request: crate::ScopedLoopControlCheckpoint<'_>,
    ) -> std::io::Result<()> {
        let _ = request;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support scoped Loop checkpoints",
        ))
    }

    /// Dispose exact closed-run Loop transports under the target's own real
    /// writer and Inbox locks. No Supervisor capability is acquired or renewed.
    async fn retire_scoped_loop_transport(
        &self,
        request: ScopedLoopTransportRetirement<'_>,
    ) -> std::io::Result<()> {
        let _ = request;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support target-owned Loop transport retirement",
        ))
    }

    fn supports_scoped_loop_transport_retirement(&self) -> bool {
        false
    }

    /// Probe before claiming an Actor; unsupported backends must not leave a
    /// claimed execution whose writes fall back to an ordinary snapshot save.
    fn supports_root_actor_runtime_write(&self) -> bool {
        false
    }

    fn supports_root_model_call_usage(&self) -> bool {
        false
    }

    /// Commit one provider receipt under the exact active Root writer.
    /// A replay with the same contents is idempotent.
    async fn commit_root_model_call_usage(
        &self,
        _owner: &RootActorRuntimeWrite,
        _call: crate::ProviderModelCallUsage,
    ) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support Root model call usage",
        ))
    }

    /// Successful native observation counters may lose their directory entry
    /// on power loss. Backends without this distinction stay fully durable.
    async fn publish_root_observation_usage(
        &self,
        owner: &RootActorRuntimeWrite,
        call: crate::ProviderModelCallUsage,
    ) -> std::io::Result<()> {
        self.commit_root_model_call_usage(owner, call).await
    }

    /// Publish a synchronous runtime event through the same current-owner
    /// boundary as canonical writes. The callback must be the actual sink,
    /// rather than an async queue that could publish after a replacement.
    async fn publish_root_actor_runtime_event(
        &self,
        owner: &RootActorRuntimeWrite,
        publish: RootActorRuntimeEventPublisher,
    ) -> std::io::Result<()> {
        let _ = (owner, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support fenced Root runtime events",
        ))
    }

    /// Checkpoint and confirm are separately fenced operations. The default
    /// never emulates either using a read followed by an ordinary save.
    async fn checkpoint_root_live_bootstrap(
        &self,
        _owner: &RootActorRuntimeWrite,
        _session: &Session,
        _inbox: std::sync::Arc<dyn crate::SessionInboxPort>,
        _gate: crate::AdmissionGate,
        _publish: RootActorRuntimePublisher,
    ) -> std::io::Result<LiveBootstrapProof> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "live bootstrap checkpoint unsupported",
        ))
    }

    async fn confirm_root_live_bootstrap(
        &self,
        _owner: &RootActorRuntimeWrite,
        _proof: &LiveBootstrapProof,
        _inbox: std::sync::Arc<dyn crate::SessionInboxPort>,
        _publish: RootActorRuntimeEventPublisher,
    ) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "live bootstrap confirmation unsupported",
        ))
    }

    /// Reuse the existing full/runtime publication protocol under a current
    /// ordinary Root fence. Validate birth/owner/expiry immediately before each
    /// canonical replacement and publish only a confirmed snapshot while the
    /// physical guards are still held. Never fall back to `save_session`.
    async fn save_root_actor_runtime(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &Session,
        runtime_only: bool,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<()> {
        let _ = (owner, session, runtime_only, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support fenced Root runtime writes",
        ))
    }

    /// Persist the final snapshot of this exact owned Root execution. The
    /// backend must commit any tracked outcome with the reconciled Main, under
    /// the same live Actor and Session guards. This is not a completion event.
    /// Legacy backends retain their original final save; they do not claim
    /// support for the V2 Root-outcome receipt contract.
    async fn save_finalized_root_actor_runtime(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        inherited: Option<&crate::InheritedChildWait>,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<()> {
        if let Some(inherited) = inherited {
            self.save_runtime_with_inherited_child_wait(
                session,
                inherited,
                false,
                Some((owner.clone(), publish)),
                None,
            )
            .await
        } else {
            self.save_root_actor_runtime(owner, session, false, publish)
                .await
        }
    }

    /// Probe before consuming a response that needs a bound profile check.
    fn supports_root_actor_bound_startup(&self) -> bool {
        false
    }

    /// Conditionally commit one bound startup through the exact existing
    /// Root writer. Comparison and publication must share the physical guard.
    async fn save_root_actor_bound_startup(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        expected: &Session,
        inherited: Option<&crate::InheritedChildWait>,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<()> {
        let _ = (owner, session, expected, inherited, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            crate::SessionAuthorityConflict("conditional Root bound startup is unsupported".into()),
        ))
    }

    /// Commit a delegated permission answer while the original Supervisor's
    /// authority and the reserved Root writer are both current.
    async fn save_supervisor_approval_response(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        expected: &Session,
        inherited: Option<&crate::InheritedChildWait>,
        approval: &SupervisorApprovalCommit,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<()> {
        let _ = (owner, session, expected, inherited, approval, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "guarded Supervisor approval response is unsupported",
        ))
    }

    /// Reload a committed response under the successor's Root fence and confirm
    /// Main and runtime are durable before a retry can dispatch its handoff.
    async fn confirm_root_response_checkpoint(
        &self,
        owner: &RootActorRuntimeWrite,
        approval: Option<&SupervisorApprovalCommit>,
    ) -> std::io::Result<Session> {
        let _ = (owner, approval);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Root response checkpoint recovery is unsupported",
        ))
    }

    /// The exact pending Once handoff is consumed at Main before the first
    /// tool or provider side effect. A stale or already claimed handoff fails.
    async fn claim_once_response_handoff(
        &self,
        session: &Session,
        owner: Option<&RootActorRuntimeWrite>,
        approval: Option<&SupervisorApprovalCommit>,
    ) -> std::io::Result<()> {
        let _ = (session, owner, approval);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Once response handoff claim is unsupported",
        ))
    }

    /// Re-read and reconcile an execution's inherited child wait under the
    /// physical session lock, retain birth/fence checks, then save and publish.
    async fn save_inherited_child_wait_finalized(
        &self,
        session: &mut Session,
        inherited: &crate::session::runtime_state::WaitingForChildrenState,
        root_writer: Option<(RootActorRuntimeWrite, RootActorRuntimePublisher)>,
    ) -> std::io::Result<()> {
        let _ = (session, inherited, root_writer);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            crate::SessionAuthorityConflict(
                "atomic inherited child wait finalization is unsupported".into(),
            ),
        ))
    }

    /// Reconcile only the execution's exact inherited wait at the final
    /// physical writer lock, preserving live run status and unrelated fields.
    /// Root input saves retain the same owner, transcript and ACK protocol.
    async fn save_runtime_with_inherited_child_wait(
        &self,
        session: &mut Session,
        inherited: &crate::InheritedChildWait,
        runtime_only: bool,
        root_writer: Option<(RootActorRuntimeWrite, RootActorRuntimePublisher)>,
        input: Option<(
            std::sync::Arc<dyn crate::SessionInboxPort>,
            crate::SessionInboxOwnedClaim,
        )>,
    ) -> std::io::Result<()> {
        let _ = (session, inherited, runtime_only, root_writer, input);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            crate::SessionAuthorityConflict(
                "atomic inherited child wait runtime persistence is unsupported".into(),
            ),
        ))
    }

    /// Whether this backend owns atomic child-wait mutations. Legacy backends
    /// retain LockedSessionStore's process-local serialized compatibility path.
    fn supports_atomic_child_wait_control_plane(&self) -> bool {
        false
    }

    /// Read one waited-for Child through its parent's canonical tree. Durable
    /// linkage must be checked before loading transcript content.
    async fn load_child_wait_session(
        &self,
        parent: &Session,
        child_id: &str,
        full: bool,
    ) -> std::io::Result<Option<Session>> {
        let control = self.load_runtime_control_plane(child_id).await?;
        let owned = control.filter(|child| {
            child.kind == crate::SessionKind::Child
                && child.parent_session_id.as_deref() == Some(&parent.id)
        });
        if !full || owned.is_none() {
            return Ok(owned);
        }
        Ok(self.load_session(child_id).await?.filter(|child| {
            child.kind == crate::SessionKind::Child
                && child.parent_session_id.as_deref() == Some(&parent.id)
        }))
    }

    /// Merge a child wait into the latest control plane under the physical
    /// session writer lock. Terminal filtering uses fresh durable child state,
    /// not a per-instance index. Explicit waits check terminality; pre-launch
    /// arms retain prior terminal generations until the new launch is queued.
    /// Zero means the requested explicit policy is satisfied.
    async fn register_child_wait_control_plane(
        &self,
        expected: &Session,
        batch: &[(String, Option<String>)],
        policy: crate::ChildWaitPolicy,
        check_terminal: bool,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<(Session, usize)> {
        let _ = (expected, batch, policy, check_terminal, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "atomic child wait registration is unsupported",
        ))
    }

    fn supports_atomic_child_delivery_wait(&self) -> bool {
        false
    }

    /// Arm one identified Inbox delivery under the same physical wait writer.
    async fn register_child_delivery_wait_control_plane(
        &self,
        _expected: &Session,
        _child_id: &str,
        _attempt: &crate::ChildDeliveryWaitAttempt,
        _publish: RootActorRuntimePublisher,
    ) -> std::io::Result<(Session, usize)> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "atomic Child Inbox wait registration is unsupported",
        ))
    }

    /// Commit a child completion only if the full observed wait and Session
    /// incarnation still match. A conflict performs no write or publication.
    async fn compare_exchange_child_wait_control_plane(
        &self,
        expected: &Session,
        updated: &mut Session,
        runtime_only: bool,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<bool> {
        let _ = (expected, updated, runtime_only, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "atomic child wait completion is unsupported",
        ))
    }

    async fn root_child_wait_requires_owned_expiry(
        &self,
        _session: &Session,
    ) -> std::io::Result<bool> {
        Ok(false)
    }

    /// Observe the installed successful attempt for this exact wait run.
    async fn observe_root_child_wait_expiry_activation(
        &self,
        _session: &Session,
        _run_id: &str,
    ) -> std::io::Result<Option<String>> {
        Ok(None)
    }

    /// Retire the exact child wait only while its staged notification is held.
    /// This control-plane write never grants execution or mutates transcript.
    async fn expire_root_child_wait_control_plane(
        &self,
        expected: &Session,
        committed: &crate::CommittedChildWaitExpiry,
        inbox: &dyn crate::SessionInboxPort,
        now: chrono::DateTime<chrono::Utc>,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<bool> {
        let _ = (expected, committed, inbox, now, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "durable Root child wait expiry is unsupported",
        ))
    }

    /// Durable Root-mode CAS and terminal recovery at the storage writer lock.
    /// A backend without this authority protocol fails closed.
    async fn root_mode_operation(
        &self,
        request: &RootModeOperationRequest,
    ) -> std::io::Result<RootModeOperationDecision> {
        let _ = request;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support recoverable Root mode operations",
        ))
    }

    /// Trusted explicit recreation of a previously deleted Ordinary Root ID.
    /// The backend constructs a blank Root and assigns a fresh birth marker;
    /// callers cannot supply an old snapshot or choose its lifetime. Retrying
    /// after a complete publication returns that surviving lifetime unchanged.
    /// This is a host/SDK port, never a model-callable creation capability.
    async fn recreate_root_session(
        &self,
        session_id: &str,
        initial_model: &str,
    ) -> std::io::Result<Session> {
        let _ = (session_id, initial_model);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support trusted Root recreation",
        ))
    }

    /// Trusted host bootstrap for one stable default Supervisor Root. Only the
    /// initial model is caller supplied and is used on first creation only.
    /// It may be empty before provider setup; bootstrap does not execute a run.
    /// Implementations must publish the complete identity atomically, protect it
    /// from ordinary writers, and return a receipt rather than a partial Session.
    async fn get_or_create_default_supervisor(
        &self,
        initial_model: &str,
    ) -> std::io::Result<SupervisorBootstrapReceipt> {
        let _ = initial_model;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support trusted Supervisor bootstrap",
        ))
    }

    /// Metadata for direct contact in the Host's current-user namespace.
    /// This is not a history, control, or delivery grant.
    async fn list_current_user_peers(
        &self,
        _caller: &crate::SessionCallerReference,
        _query: Option<&str>,
        _after: Option<&str>,
        _limit: usize,
    ) -> std::io::Result<SessionPeerPage> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "current_user_peer_directory_unsupported",
        ))
    }

    /// A candidate for an explicitly installed Host grant. This lookup is not
    /// final authority; consumers must use the integrated reads/admission port.
    async fn find_host_session_scope(
        &self,
        caller: &crate::SessionCallerReference,
    ) -> std::io::Result<Option<crate::HostSessionScopeToken>> {
        let _ = caller;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "host_session_scope_unsupported",
        ))
    }

    /// Finite metadata-only observations under caller/target/lineage locks.
    /// No global index or transcript is returned. Pagination is a tool concern.
    async fn list_host_scoped_targets(
        &self,
        token: &crate::HostSessionScopeToken,
        caller: &crate::SessionCallerReference,
    ) -> std::io::Result<Vec<crate::HostSessionTargetScope>> {
        let _ = (token, caller);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "host_session_scope_unsupported",
        ))
    }

    /// Strict one-target snapshot for the installed bounded-inspection adapter.
    /// A public lookup followed by load_session cannot replace this boundary.
    async fn load_host_scoped_target(
        &self,
        token: &crate::HostSessionScopeToken,
        caller: &crate::SessionCallerReference,
        target_id: &str,
    ) -> std::io::Result<Session> {
        let _ = (token, caller, target_id);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "host_session_scope_unsupported",
        ))
    }

    /// Durable history of one ordinary Session in this application user's data
    /// domain. Backends must validate the original ordinary Root caller and the
    /// target together, retaining the absence of an installed finite scope.
    async fn load_current_user_peer_session(
        &self,
        _caller: &crate::SessionCallerReference,
        _target_id: &str,
    ) -> std::io::Result<Session> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "current_user_peer_history_unsupported",
        ))
    }

    /// Read the control view of one independent ordinary Root in the original
    /// caller's current Project under the native Host's pairwise authority.
    async fn load_same_project_root_peer(
        &self,
        _caller: &crate::SessionCallerReference,
        _target_id: &str,
    ) -> std::io::Result<Session> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "native Project peer reads are unsupported",
        ))
    }

    /// Read one Project peer's transcript while retaining the same pairwise
    /// Project authority and Session lifetime guards as the control view.
    async fn load_same_project_root_history(
        &self,
        _caller: &crate::SessionCallerReference,
        _target_id: &str,
    ) -> std::io::Result<Session> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "native Project peer history is unsupported",
        ))
    }

    /// Strict metadata/runtime-only Root source for a bounded immutable view.
    /// Requires the independent installed ReadContextView right, never raw
    /// history or the older InspectBoundedProgress projection authority.
    /// Authority validation may inspect Main; this is not a total-I/O cap.
    async fn load_host_scoped_context_target(
        &self,
        token: &crate::HostSessionScopeToken,
        caller: &crate::SessionCallerReference,
        target_id: &str,
    ) -> std::io::Result<Session> {
        let _ = (token, caller, target_id);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "host_context_view_unsupported",
        ))
    }

    /// Trusted Supervisor's effective current-application-user domain. A
    /// custom backend must implement the canonical identity boundary; an old
    /// Project list, ordinary load or missing capability is not a fallback.
    async fn inspect_supervisor_current_user_scope(
        &self,
        supervisor: &SupervisorReference,
    ) -> std::io::Result<crate::SupervisorCurrentUserScope> {
        let _ = supervisor;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "supervisor_current_user_scope_unsupported",
        ))
    }

    /// Canonical metadata-only page in this store's current user domain.
    /// Target observations include birth/generation, never an acting grant.
    async fn list_supervisor_current_user_targets(
        &self,
        supervisor: &SupervisorReference,
        query: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> std::io::Result<crate::SupervisorCurrentUserPage> {
        let _ = (supervisor, query, after, limit);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "supervisor_current_user_directory_unsupported",
        ))
    }

    /// Canonical exact target selection for a new immutable management intent.
    /// The final reader/writer must revalidate this lifetime under its guards.
    async fn inspect_supervisor_current_user_target(
        &self,
        supervisor: &SupervisorReference,
        target: &str,
    ) -> std::io::Result<crate::SupervisorCurrentUserTarget> {
        let _ = (supervisor, target);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "supervisor_current_user_target_unsupported",
        ))
    }

    /// Whether this backend supports the guarded, target-bound durable history read.
    fn supports_supervisor_current_user_bound_history(&self) -> bool {
        false
    }

    /// Match the original target and read its durable Session under the same
    /// canonical Supervisor, target and ancestry guards. A cache with the same
    /// identity is not necessarily as fresh as durable history. Custom stores
    /// fail closed until they implement the same atomic contract.
    async fn load_supervisor_current_user_bound_history(
        &self,
        _supervisor: &crate::SupervisorReference,
        _expected: &crate::SupervisorCurrentUserTarget,
    ) -> std::io::Result<(Session, crate::SupervisorCurrentUserTarget)> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "guarded current-user Session history is unsupported",
        ))
    }

    /// Read the bound durable Session and sample a Host execution observation
    /// while the same target/ancestry guards are retained. The callback must
    /// be synchronous, nonblocking, and must not re-enter storage. A busy or
    /// unsupported Host must return an error rather than fabricate idleness.
    async fn load_supervisor_current_user_bound_clear_readback(
        &self,
        _supervisor: &crate::SupervisorReference,
        _expected: &crate::SupervisorCurrentUserTarget,
        _observe_execution: &(dyn Fn() -> std::io::Result<bool> + Send + Sync),
    ) -> std::io::Result<(Session, crate::SupervisorCurrentUserTarget, bool)> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "guarded current-user clear readback is unsupported",
        ))
    }

    /// Return history and its target selector from one retained canonical read.
    /// A second unguarded load must not pair old progress with a replacement
    /// Session's new selector. Custom stores fail closed until implemented.
    async fn load_supervisor_current_user_observed_session(
        &self,
        _supervisor: &crate::SupervisorReference,
        _target: &str,
    ) -> std::io::Result<(Session, crate::SupervisorCurrentUserTarget)> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "atomic current-user Session observation is unsupported",
        ))
    }

    /// Legacy host scope metadata, retained for compatibility and Observer CAS.
    async fn inspect_supervisor_scope(
        &self,
        supervisor: &SupervisorReference,
    ) -> std::io::Result<SupervisorScopeObservation> {
        let _ = supervisor;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support Supervisor management",
        ))
    }

    /// Trusted management CAS at the final durable boundary. Implementations
    /// must revalidate identity/revision and any attach target under lifecycle,
    /// Task and ordered Session locks retained through publication. A stale
    /// revision returns WouldBlock; the caller must reload before a fresh retry.
    async fn mutate_supervisor_management(
        &self,
        request: &SupervisorManagementRequest,
    ) -> std::io::Result<SupervisorManagementReceipt> {
        let _ = request;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support Supervisor management",
        ))
    }

    /// Strict single-link observation under the same authority locks as CAS.
    /// Returned authorization expires when those locks are released. A later
    /// command needs an integrated final authorization + durable admission fence.
    async fn inspect_supervisor_link(
        &self,
        supervisor: &SupervisorReference,
        target_session_id: &str,
    ) -> std::io::Result<SupervisorLinkObservation> {
        let _ = (supervisor, target_session_id);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support Supervisor management",
        ))
    }

    /// Immutable history snapshot read while canonical Supervisor and target
    /// authority are locked. A public inspect_link followed by load_session is
    /// not equivalent: its observation expires before the read starts.
    async fn load_supervisor_managed_session(
        &self,
        supervisor: &SupervisorReference,
        target_session_id: &str,
    ) -> std::io::Result<Option<Session>> {
        let _ = (supervisor, target_session_id);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support scoped Supervisor history",
        ))
    }

    /// Exact historical Observer classification from protected canonical state.
    /// Cosmetic roles never exempt work, and revoked registrations classify
    /// only their original Child and parent lifetimes.
    async fn is_supervisor_observer_child(
        &self,
        parent: &Session,
        child_id: &str,
    ) -> std::io::Result<bool> {
        let _ = (parent, child_id);
        Ok(false)
    }

    /// Current admission, separate from historical classification. A disabled
    /// or stale registered Observer returns an error, never ordinary fallback.
    async fn supervisor_observer_activation(&self, child: &Session) -> std::io::Result<bool> {
        let _ = child;
        Ok(false)
    }

    /// A fixed-view read under an explicit durable Observer registration.
    /// Called only after the Host namespace proves never-installed absence.
    async fn load_supervisor_observer_context_target(
        &self,
        caller: &crate::SessionCallerReference,
        target_id: &str,
    ) -> std::io::Result<(Session, crate::SupervisorObserverContext)> {
        let _ = (caller, target_id);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support Supervisor Observer context",
        ))
    }

    /// A strict control-plane source and its exact relationship epoch, read
    /// under one retained canonical Supervisor/target authority lock set.
    /// The projection receives no messages; strict authority checks may read Main.
    async fn load_supervisor_context_target(
        &self,
        supervisor: &SupervisorReference,
        target_id: &str,
    ) -> std::io::Result<(Session, SupervisorLinkObservation)> {
        let _ = (supervisor, target_id);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "supervisor_context_view_unsupported",
        ))
    }

    /// Trusted Host file publication while the current canonical Supervisor's
    /// incarnation, Ultra mode and authority revision remain physically locked.
    /// This is a transient critical section, never a durable permission grant.
    /// A backend must retain the complete lock set after caller cancellation
    /// until its synchronous job returns; unsupported backends never run it.
    async fn with_supervisor_orchestration_authority(
        &self,
        supervisor: &SupervisorReference,
        expected_revision: u64,
        operation: Box<dyn FnOnce() -> std::io::Result<()> + Send>,
    ) -> std::io::Result<()> {
        let _ = (supervisor, expected_revision, operation);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support locked Supervisor publication",
        ))
    }

    /// Strict canonical Root control-plane read for authority decisions.
    /// `None` means absent; partial/corrupt/mismatched published authority is an
    /// error, never a fallback to stale session.json. Returned messages are empty;
    /// this observation must not replace a full Session in a history cache.
    async fn load_root_authority(&self, session_id: &str) -> std::io::Result<Option<Session>> {
        let _ = session_id;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support strict Root authority reads",
        ))
    }

    /// Saves a session's metadata. A backend may allow initial creation for a
    /// never-deleted ID, but an ordinary snapshot must not recreate a deleted
    /// lifetime. Use the trusted recreation port for an explicitly reused ID.
    async fn save_session(&self, session: &Session) -> std::io::Result<()>;

    /// Loads a session by ID, returns None if not found.
    async fn load_session(&self, session_id: &str) -> std::io::Result<Option<Session>>;

    /// Observe durable control fields without requiring an in-memory transcript.
    /// The result may omit messages and provider transcript groups. It must
    /// never be used to save or admit a run on the Session.
    async fn load_session_status(&self, session_id: &str) -> std::io::Result<Option<Session>> {
        self.load_session(session_id).await
    }

    /// Read the newest committed visible messages. A storage adapter may keep
    /// this bounded projection in memory after verifying its canonical source.
    async fn load_recent_session_history(
        &self,
        session_id: &str,
    ) -> std::io::Result<Option<crate::session::history::SessionHistoryWindow>> {
        use crate::session::history::{SessionHistoryWindow, RECENT_HISTORY_MESSAGE_LIMIT};
        Ok(self.load_session(session_id).await?.map(|session| {
            SessionHistoryWindow::from_session(session, RECENT_HISTORY_MESSAGE_LIMIT)
        }))
    }

    /// Read a page preceding a visible ordinal, with its boundary occurrence
    /// taken from the same committed snapshot. Other adapters retain full-load semantics.
    async fn load_session_history_before(
        &self,
        session_id: &str,
        end: usize,
        limit: usize,
    ) -> std::io::Result<Option<crate::session::history::SessionHistoryBefore>> {
        use crate::session::history::SessionHistoryBefore;
        Ok(self
            .load_session(session_id)
            .await?
            .map(|session| SessionHistoryBefore::from_session(session, end, limit)))
    }

    /// Read a full durable Session for execution admission without repairing an
    /// index or granting execution/write authority. Canonical backends retain
    /// their strict identity and lifetime checks, including the complete main
    /// history needed to detect pending input. Uncached legacy backends keep
    /// their existing full loader; a control-only snapshot is not sufficient.
    async fn load_execution_admission_snapshot(
        &self,
        session_id: &str,
    ) -> std::io::Result<Option<Session>> {
        self.load_session(session_id).await
    }

    /// Deletes a session, returns true if anything was deleted.
    async fn delete_session(&self, session_id: &str) -> std::io::Result<bool>;

    /// Persist ONLY the runtime control-plane (everything except the potentially
    /// large `messages` history) for an already-existing session.
    ///
    /// Backends that keep a small runtime sidecar use this to make frequent
    /// runtime-state updates (e.g. registering a parent's wait for spawned
    /// children) O(1) in conversation length instead of rewriting the whole
    /// message history. Backends without a sidecar fall back to a full
    /// [`save_session`](Self::save_session), so this is always safe to call.
    async fn save_runtime_state(&self, session: &Session) -> std::io::Result<()> {
        self.save_session(session).await
    }

    /// Load only the runtime control-plane snapshot — a [`Session`] whose
    /// `messages` are left empty — when the backend keeps one.
    ///
    /// Used to merge authoritative metadata before a runtime-only save without
    /// paying to deserialize the full message history. Backends without a
    /// sidecar fall back to a full [`load_session`](Self::load_session).
    async fn load_runtime_control_plane(
        &self,
        session_id: &str,
    ) -> std::io::Result<Option<Session>> {
        self.load_session(session_id).await
    }

    /// Fresh permission and tool authority read. A bound execution may reuse
    /// decoding work from a checkpoint or receipt, never a prior grant.
    async fn load_tool_control_plane(
        &self,
        session_id: &str,
        _owner: Option<&RootActorRuntimeWrite>,
    ) -> std::io::Result<Option<std::sync::Arc<Session>>> {
        Ok(self
            .load_runtime_control_plane(session_id)
            .await?
            .map(std::sync::Arc::new))
    }

    /// Load the Task view without requiring a full runtime or history read.
    async fn load_task_control_plane(&self, session_id: &str) -> std::io::Result<Option<Session>> {
        self.load_runtime_control_plane(session_id).await
    }

    fn supports_scoped_task_control_plane(&self) -> bool {
        false
    }

    /// Apply only Task fields and publish under the same physical Session
    /// guard. The optional writer still has to prove its current Actor lease.
    async fn save_scoped_task_control_plane(
        &self,
        original: &Session,
        updated: &Session,
        writer: Option<TaskControlPlaneWriter<'_>>,
        publish: Option<RootActorRuntimePublisher>,
    ) -> std::io::Result<Option<Session>> {
        let _ = (original, updated, writer, publish);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support scoped Task commits",
        ))
    }

    /// Prove a live Root with this birth token has no earlier lifetime.
    /// Used for legacy Project sidebar assignments saved without a birth token.
    async fn first_root_lifetime_matches(
        &self,
        _session_id: &str,
        _birth_token: &str,
    ) -> std::io::Result<bool> {
        Ok(false)
    }

    /// Recover an interrupted two-session Task control-plane transaction for
    /// this exact, lexically ordered session pair before either snapshot is
    /// read. Backends without a recovery journal have nothing to do.
    ///
    /// Implementations that retain an undo journal after a failed rollback must
    /// fail closed on ordinary control-plane reads/writes until this operation
    /// succeeds; otherwise callers could continue from a permanently divergent
    /// child/root Task generation in the same process.
    async fn recover_task_control_plane_transaction(
        &self,
        first_session_id: &str,
        second_session_id: &str,
    ) -> std::io::Result<()> {
        let _ = (first_session_id, second_session_id);
        Ok(())
    }

    /// Final-CAS one Task-owned control-plane snapshot. The backend must
    /// re-read the durable Task list/generation under the same lock as its
    /// atomic sidecar replacement, compare them with `original`, and build the
    /// physical write from that current snapshot while patching only Task-owned
    /// fields from `updated`.
    ///
    /// `Ok(true)` commits, `Ok(false)` reports a stale/missing target without
    /// writing, and unsupported backends must fail before mutation. This port
    /// prevents independent [`crate::RuntimeSessionPersistence`] wrappers from
    /// both publishing candidates staged from the same generation.
    async fn save_task_control_plane_if_matches(
        &self,
        original: &Session,
        updated: &Session,
    ) -> std::io::Result<bool> {
        let _ = (original, updated);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support atomic Task control-plane CAS",
        ))
    }

    /// Commit two already-existing runtime control planes as one recoverable
    /// Task transaction. Arguments must be ordered lexically by session id and
    /// each updated snapshot must have the same id as its original snapshot.
    ///
    /// `Ok(true)` is the commit point: both Task lists/generations are durable
    /// and no recovery journal may remain that could later undo them. The
    /// backend must revalidate both Task-owned original snapshots while holding
    /// its final transaction lock; `Ok(false)` reports a stale-generation
    /// conflict and must not write either target or publish a journal. `Err`
    /// requires both originals to remain durable, or a retained recovery
    /// journal plus fail-closed access until recovery restores them.
    /// Implementations unable to provide that contract must return
    /// `Unsupported` before writing.
    async fn save_task_control_planes_atomically(
        &self,
        first_original: &Session,
        first_updated: &Session,
        second_original: &Session,
        second_updated: &Session,
    ) -> std::io::Result<bool> {
        let _ = (
            first_original,
            first_updated,
            second_original,
            second_updated,
        );
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage backend does not support recoverable paired Task control-plane writes",
        ))
    }

    /// List `(child_session_id, last_run_status)` for every direct child of the
    /// given parent session, sourced from the index/metadata the backend keeps.
    ///
    /// This is the single source of truth for the parent→child relationship and
    /// each child's status; callers reconstruct active/completed child sets from
    /// it instead of reading a denormalized copy out of the parent file. Backends
    /// without a child-aware index return an empty list by default.
    async fn list_child_run_statuses(
        &self,
        parent_session_id: &str,
    ) -> std::io::Result<Vec<(String, Option<String>)>> {
        let _ = parent_session_id;
        Ok(Vec::new())
    }

    /// Read the indexed statuses of the requested direct Children.
    /// The default filters the existing parent-scoped list.
    async fn list_child_run_statuses_for_ids(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
    ) -> std::io::Result<Vec<(String, Option<String>)>> {
        if child_session_ids.is_empty() {
            return Ok(Vec::new());
        }
        let requested: HashSet<_> = child_session_ids.iter().map(String::as_str).collect();
        let mut statuses = self.list_child_run_statuses(parent_session_id).await?;
        statuses.retain(|(id, _)| requested.contains(id.as_str()));
        Ok(statuses)
    }

    /// List `(session_id, parent_session_id)` for every session whose
    /// `last_run_status` equals `status`, sourced from the backend's index.
    ///
    /// The child-wait watchdog (issue #546) uses this to cheaply enumerate
    /// candidates — sessions suspended on children (`status == "suspended"`)
    /// and orphaned children left `"running"` by a process restart — without
    /// loading every session. Backends without an index return an empty list
    /// by default, which degrades the watchdog to a no-op (never an error).
    async fn list_sessions_by_run_status(
        &self,
        status: &str,
    ) -> std::io::Result<Vec<(String, Option<String>)>> {
        let _ = status;
        Ok(Vec::new())
    }

    /// Boot-only candidates. Always re-read the exact task and Session lifetime.
    async fn delivery_watch_candidates(&self) -> std::io::Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// Bind a reserved Host run before executing it. Implementations with
    /// durable runtime state must CAS the old Host identity under their physical
    /// Session lock; ordinary final-save cannot replace this identity.
    async fn begin_host_run(&self, expected: &Session, run_id: &str) -> std::io::Result<()> {
        let _ = (expected, run_id);
        Ok(())
    }

    /// The owner has not entered Child execution. Close only that reserved
    /// Host run after startup publication fails, comparing birth, generation
    /// and the original input/control identity under the physical writer lock.
    /// A successor or an already executing/finalized run must be left alone.
    /// The callback is synchronous cache publication, never a Worker stop proof.
    async fn fail_child_host_startup(
        &self,
        expected: &Session,
        run_id: &str,
        error: &str,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<Option<Session>> {
        let _ = (expected, run_id, error, publish);
        Ok(None)
    }

    /// Reconcile a selected Child snapshot under the physical Session/Actor
    /// locks. Return None when superseded, waiting, still leased or lacking a
    /// trusted terminal fact. The error describes a newly expired Actor only;
    /// callers cannot supply a terminal outcome. A terminal return proves
    /// logical closure, never physical Worker termination.
    async fn reconcile_child_runtime(
        &self,
        expected: &Session,
        before: chrono::DateTime<chrono::Utc>,
        error: Option<&str>,
    ) -> std::io::Result<Option<Session>> {
        let _ = (expected, before, error);
        Ok(None)
    }

    /// Targeted logical terminal repair. The backend compares the complete
    /// expected control snapshot and publishes only after a durable repair,
    /// while the same physical Session/Actor/tree guards are retained. The
    /// callback must be a synchronous cache publication, never execution or IO.
    /// Unsupported backends remain unknown. This grants no Worker stop proof.
    async fn reconcile_session_runtime(
        &self,
        expected: &Session,
        before: chrono::DateTime<chrono::Utc>,
        error: Option<&str>,
        publish: RootActorRuntimePublisher,
    ) -> std::io::Result<Option<Session>> {
        let _ = (expected, before, error, publish);
        Ok(None)
    }

    /// Confirm that this exact repaired Child run lost its Actor lease before
    /// a Host completion was committed. The time describes logical failure,
    /// not proof that a Worker stopped or that its work had no side effects.
    async fn confirmed_reconciled_child_failure(
        &self,
        _expected: &Session,
    ) -> std::io::Result<Option<chrono::DateTime<chrono::Utc>>> {
        Ok(None)
    }

    /// Append one analysis record — a single JSON line — to the session's
    /// dedicated, append-only token-usage log, stored alongside the session's
    /// other files in its per-session directory.
    ///
    /// One line is written per LLM call so the full per-round history (cache
    /// read/creation, output, budget breakdown) survives for offline cost/cache
    /// analysis — unlike `session.json`, which only keeps the latest overwritten
    /// usage snapshot. Backends without a per-session directory keep the default
    /// no-op, so this is always safe to call.
    async fn append_token_usage_record(
        &self,
        session_id: &str,
        json_line: &str,
    ) -> std::io::Result<()> {
        let _ = (session_id, json_line);
        Ok(())
    }
}

/// Attachment reader for `bamboo-attachment://<session_id>/<attachment_id>` references.
///
/// This is used to keep session storage free of base64 while still allowing the
/// agent loop to send data URLs upstream (most providers expect either HTTP(S)
/// URLs or `data:` URLs for images).
#[async_trait::async_trait]
pub trait AttachmentReader: Send + Sync {
    async fn read_attachment(
        &self,
        session_id: &str,
        attachment_id: &str,
    ) -> std::io::Result<Option<(Vec<u8>, String)>>;
}
