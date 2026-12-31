//! Bounded Root outcome facts carried by the existing canonical Main.
//!
//! These values are not authority, an Inbox, or an ACK. Storage must validate
//! the retained Actor fence and owned Inbox claim before applying a transition.
//! No transition silently removes a reserved, terminal, or decision fact.

mod child_wait;
pub use child_wait::SupervisedChildWait;

use crate::is_lowercase_hex_64;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    ActorActivationFence, BackgroundExecStopReceipt, Message, MessagePhase, ResponseOccurrence,
    Role, Session, SessionActivationPolicy, SessionInboxActivationIntent, SessionInboxReceipt,
    SessionKind, SessionMessageBody, SessionMessageEnvelope, SessionMessageId, SessionMessageKind,
    SupervisorReference, BACKGROUND_EXEC_STOP_RECEIPT_PREFIX,
};
use crate::SupervisorCurrentUserTarget;

pub const SUPERVISED_ROOT_OUTCOMES_VERSION: u32 = 1;
pub const MAX_SUPERVISED_ROOT_OUTCOMES: usize = 64;
pub const MAX_SUPERVISED_ROOT_OUTCOME_INPUTS: usize = 128;
pub const MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS: usize = 8;
pub const MAX_SUPERVISED_ROOT_OUTCOMES_BYTES: usize = 256 * 1024;
// Each question keeps its digest and the input prefix seen at that moment.
// Reserve all eight bounded entries and a terminal variant before side effects.
const OUTCOME_TERMINAL_HEADROOM: usize = 128;
const OUTCOME_MANAGED_TERMINAL_HEADROOM: usize = 256;
const OUTCOME_QUESTION_HEADROOM: usize = 160;
const MAX_FINAL_MESSAGE_ID_BYTES: usize = 64;
const OWNED_INPUT_CHECKPOINT_KEY: &str = "_bamboo_owned_input_checkpoint";

/// An admitted input is historical evidence, not proof of provider consumption
/// or of the sender's authority. Its original envelope remains in Main.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisedRootOutcomeInput {
    pub receipt_id: SessionMessageId,
    pub generation: u64,
    /// Intended historical source for the original authorized Inbox writer.
    /// None stays unknown; a later retry must not upgrade it into authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_origin: Option<SupervisedRootOutcomeInputOrigin>,
}

/// Pinned at first admission so a reconciled notice keeps its original body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedRootHandoffFormat {
    Excerpt,
    StrictSummary,
    WorkerSummary,
    /// The committed outcome identifies delivery; the summary is presentation.
    PresentationSummary,
}

/// A retained observation, not a capability. Storage must capture it while
/// the original caller/target guards are held and revalidate before use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "route", rename_all = "snake_case", deny_unknown_fields)]
pub enum SupervisedRootOutcomeInputOrigin {
    CurrentUser {
        supervisor: SupervisorReference,
        supervisor_created_at: DateTime<Utc>,
        /// Captured from the original executing operation, never reconstructed
        /// from the current Supervisor after a restart.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<crate::SessionCallerReference>,
        /// True if the original operation retained a finite Host scope; false
        /// only when its writer actually retained a never-installed fence.
        /// None is historical uncertainty, not permission to replay.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        requires_host_scope: Option<bool>,
        /// Explicit request captured by the original physical Inbox writer.
        #[serde(default, skip_serializing_if = "is_false")]
        notify_on_material_event: bool,
        target: SupervisorCurrentUserTarget,
        operation_id: SessionMessageId,
    },
    LegacyOrCreatedRoot {
        supervisor: SupervisorReference,
        supervisor_created_at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<crate::SessionCallerReference>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        requires_host_scope: Option<bool>,
        /// Captured by the created Root's first-input writer while holding its
        /// exact authority. Legacy admissions have no notification target.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notification_target: Option<SupervisorCurrentUserTarget>,
        /// Retains the format used by the original strict summary receipts.
        #[serde(default, skip_serializing_if = "is_false")]
        structured_handoff: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handoff_format: Option<ManagedRootHandoffFormat>,
        target_created_at: DateTime<Utc>,
        operation_id: SessionMessageId,
    },
}

fn is_false(value: &bool) -> bool {
    !value
}

/// A reconciliation selector derived from a recorded opted-in input.
/// The Inbox writer revalidates its source and authority before delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedRootNotification {
    pub caller: crate::SessionCallerReference,
    pub target: SupervisorCurrentUserTarget,
    pub run_id: String,
    pub after_sequence: u64,
    pub input_receipt_id: SessionMessageId,
    pub blocker_cursor: Option<u64>,
}

impl SupervisedRootOutcomeInputOrigin {
    pub fn material_notifications_requested(&self) -> bool {
        matches!(
            self,
            Self::CurrentUser {
                notify_on_material_event: true,
                ..
            } | Self::LegacyOrCreatedRoot {
                notification_target: Some(_),
                ..
            }
        )
    }

    pub fn handoff_format(&self) -> Option<ManagedRootHandoffFormat> {
        match self {
            Self::LegacyOrCreatedRoot {
                notification_target: Some(_),
                structured_handoff,
                handoff_format,
                ..
            } => Some(handoff_format.unwrap_or(if *structured_handoff {
                ManagedRootHandoffFormat::StrictSummary
            } else {
                ManagedRootHandoffFormat::Excerpt
            })),
            _ => None,
        }
    }

    pub fn current_user_target(&self) -> Option<&SupervisorCurrentUserTarget> {
        match self {
            Self::CurrentUser { target, .. } => Some(target),
            Self::LegacyOrCreatedRoot {
                notification_target,
                ..
            } => notification_target.as_ref(),
        }
    }

    /// Historical evidence is not a grant. Storage separately retains and
    /// validates current authority; an originally finite source cannot be
    /// widened merely because a restarted registry has no installation.
    pub fn permits_scope_replay(&self, scoped: bool) -> bool {
        match self.requires_host_scope() {
            Some(true) => scoped,
            Some(false) => true,
            None => false,
        }
    }
    pub fn requires_host_scope(&self) -> Option<bool> {
        match self {
            Self::CurrentUser {
                requires_host_scope,
                ..
            }
            | Self::LegacyOrCreatedRoot {
                requires_host_scope,
                ..
            } => *requires_host_scope,
        }
    }
    /// Historical executing identity. Absence is not permission to synthesize
    /// a caller from a later load of the Supervisor.
    pub fn original_caller(&self) -> Option<&crate::SessionCallerReference> {
        match self {
            Self::CurrentUser { caller, .. } | Self::LegacyOrCreatedRoot { caller, .. } => {
                caller.as_ref()
            }
        }
    }

    fn reference_and_operation(&self) -> (&SupervisorReference, &SessionMessageId) {
        match self {
            Self::CurrentUser {
                supervisor,
                operation_id,
                ..
            }
            | Self::LegacyOrCreatedRoot {
                supervisor,
                operation_id,
                ..
            } => (supervisor, operation_id),
        }
    }

    /// Historical identifier, not permission to use the referenced Session.
    pub fn operation_id(&self) -> &SessionMessageId {
        self.reference_and_operation().1
    }

    pub fn supervisor(&self) -> &SupervisorReference {
        self.reference_and_operation().0
    }

    pub fn supervisor_created_at(&self) -> DateTime<Utc> {
        match self {
            Self::CurrentUser {
                supervisor_created_at,
                ..
            }
            | Self::LegacyOrCreatedRoot {
                supervisor_created_at,
                ..
            } => *supervisor_created_at,
        }
    }

    /// Structural consistency only. The storage writer must separately retain
    /// and validate the original caller, target and Inbox guards.
    pub fn matches_receipt(
        &self,
        root_id: &str,
        root_created_at: DateTime<Utc>,
        receipt_id: &SessionMessageId,
    ) -> bool {
        let (supervisor, operation) = self.reference_and_operation();
        if supervisor.session_id != crate::DEFAULT_SUPERVISOR_SESSION_ID
            || supervisor.incarnation_id.is_nil()
            || supervisor.session_id == root_id
        {
            return false;
        }
        if self.original_caller().is_some_and(|caller| {
            caller.session_id != supervisor.session_id
                || caller.authority_identity
                    != (crate::SessionAuthorityIdentity::Supervisor {
                        incarnation_id: supervisor.incarnation_id,
                    })
                || match self {
                    Self::CurrentUser {
                        supervisor_created_at,
                        ..
                    }
                    | Self::LegacyOrCreatedRoot {
                        supervisor_created_at,
                        ..
                    } => caller.created_at != *supervisor_created_at,
                }
        }) {
            return false;
        }
        let matches_target = |target: &SupervisorCurrentUserTarget| {
            target.session_id == root_id
                && target.created_at == root_created_at
                && target.kind == SessionKind::Root
                && target.parent_session_id.is_none()
                && (target.root_session_id.is_empty() || target.root_session_id == root_id)
                && is_lowercase_hex_64(&target.authority_sha256)
                && is_lowercase_hex_64(&target.ancestry_sha256)
        };
        match self {
            Self::CurrentUser { target, .. } => {
                matches_target(target)
                    && crate::supervisor_current_user_message_id(
                        supervisor,
                        target,
                        operation.as_str(),
                    ) == *receipt_id
            }
            Self::LegacyOrCreatedRoot {
                target_created_at,
                notification_target,
                structured_handoff,
                handoff_format,
                ..
            } => {
                *target_created_at == root_created_at
                    && (!structured_handoff || handoff_format.is_none())
                    && ((!structured_handoff && handoff_format.is_none())
                        || notification_target.is_some())
                    && notification_target.as_ref().is_none_or(matches_target)
                    && crate::supervisor_followup_message_id(
                        supervisor,
                        root_id,
                        operation.as_str(),
                    ) == *receipt_id
            }
        }
    }

    /// Check that an envelope is consistent with this historical observation.
    /// This does not prove who wrote it or authorize its target.
    pub fn matches_input_envelope(&self, envelope: &SessionMessageEnvelope) -> bool {
        let (supervisor, operation) = self.reference_and_operation();
        let target_birth = match self {
            Self::CurrentUser { target, .. } => target.created_at,
            Self::LegacyOrCreatedRoot {
                target_created_at, ..
            } => *target_created_at,
        };
        self.matches_receipt(&envelope.target_session_id, target_birth, &envelope.id)
            && envelope.source
                == (crate::SessionMessageSource::Session {
                    session_id: supervisor.session_id.clone(),
                })
            && envelope.kind == SessionMessageKind::PeerMessage
            && envelope.correlation_id.as_deref() == Some(operation.as_str())
    }

    /// Exact operation identity for an Inbox retry. Current-user target
    /// metadata may advance; the caller must validate the new observation and
    /// retain the first admitted observation rather than replacing it.
    pub fn same_operation(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::CurrentUser {
                    supervisor: left_supervisor,
                    supervisor_created_at: left_birth,
                    caller: _,
                    requires_host_scope: _,
                    notify_on_material_event: left_notify,
                    target: left_target,
                    operation_id: left_operation,
                },
                Self::CurrentUser {
                    supervisor: right_supervisor,
                    supervisor_created_at: right_birth,
                    caller: _,
                    requires_host_scope: _,
                    notify_on_material_event: right_notify,
                    target: right_target,
                    operation_id: right_operation,
                },
            ) => {
                left_supervisor == right_supervisor
                    && left_birth == right_birth
                    && left_target.session_id == right_target.session_id
                    && left_target.created_at == right_target.created_at
                    && left_target.kind == right_target.kind
                    && left_operation == right_operation
                    && left_notify == right_notify
            }
            (
                Self::LegacyOrCreatedRoot {
                    supervisor: left_supervisor,
                    supervisor_created_at: left_birth,
                    caller: _,
                    requires_host_scope: _,
                    notification_target: left_notify,
                    target_created_at: left_target_birth,
                    operation_id: left_operation,
                    ..
                },
                Self::LegacyOrCreatedRoot {
                    supervisor: right_supervisor,
                    supervisor_created_at: right_birth,
                    caller: _,
                    requires_host_scope: _,
                    notification_target: right_notify,
                    target_created_at: right_target_birth,
                    operation_id: right_operation,
                    ..
                },
            ) => {
                left_supervisor == right_supervisor
                    && left_birth == right_birth
                    && left_target_birth == right_target_birth
                    && left_operation == right_operation
                    // The original receipt also retains the presentation
                    // contract across an upgrade while first-input retry is pending.
                    && left_notify.is_some() == right_notify.is_some()
            }
            _ => false,
        }
    }
}

/// Bounded correlation projection of an actual Main transcript entry. It
/// returns an operation ID only when the input has a recorded Supervisor
/// origin; arbitrary correlation text is represented by a deterministic digest,
/// which is not a secrecy mechanism. Receipt and operation IDs may themselves
/// be sensitive. Nothing here proves sender, delivery or provider consumption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisedRootOutcomeInputProjection {
    pub receipt_id: SessionMessageId,
    pub generation: u64,
    pub correlation_id_sha256: Option<String>,
    /// Historical operation only; its presence does not authorize disclosure.
    pub recorded_supervisor_operation_id: Option<SessionMessageId>,
}

/// Bounded data returned by an integrated Observer source read after the
/// current relationship, Root lifetime and original input ACKs are checked.
/// This value is an observation, not permission to send or mutate a Session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserverSupervisedRootInput {
    pub receipt_id: SessionMessageId,
    pub generation: u64,
    pub operation_id: SessionMessageId,
}

/// The exact owned run that incorporated an input, verified against Main and
/// its Inbox ACK. Admission is independent of liveness and outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedRootAdmission {
    pub target_session_id: String,
    pub target_created_at: DateTime<Utc>,
    pub run_id: String,
    pub input: ObserverSupervisedRootInput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserverSupervisedRootOutcome {
    pub target_session_id: String,
    pub target_created_at: DateTime<Utc>,
    pub sequence: u64,
    pub run_id: String,
    pub status: SupervisedRootOutcomeResult,
    pub inputs: Vec<ObserverSupervisedRootInput>,
}

/// A verified reference to one retained assistant message's text bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootFinalMessageReference {
    pub message_id: String,
    pub content_sha256: String,
}

impl RootFinalMessageReference {
    pub fn capture(message: &Message) -> Option<Self> {
        if message.compressed
            || message.compressed_by_event_id.is_some()
            || message.compression_level != 0
        {
            return None;
        }
        Self::from_retained_message(message)
    }

    // Later context compaction can archive this message while retaining its
    // canonical ID and exact text. Only a change to the bound evidence matters.
    fn from_retained_message(message: &Message) -> Option<Self> {
        (message.role == Role::Assistant
            && message.phase == Some(MessagePhase::FinalAnswer)
            && message.tool_calls.as_ref().is_none_or(Vec::is_empty)
            && !message.content.trim().is_empty()
            && valid_final_message_id(&message.id))
        .then(|| Self {
            message_id: message.id.clone(),
            content_sha256: hex::encode(Sha256::digest(message.content.as_bytes())),
        })
    }

    fn is_valid(&self) -> bool {
        valid_final_message_id(&self.message_id) && is_lowercase_hex_64(&self.content_sha256)
    }
}

/// Passed by the live runner to its existing terminal writer. Never serialized.
#[derive(Debug, Clone)]
pub struct RootFinalMessageCandidate {
    pub run_id: String,
    pub message: RootFinalMessageReference,
}

/// Managed Supervisor wait projection. Observer and notification wire formats
/// retain their existing shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ManagedRootOutcome {
    #[serde(flatten)]
    pub observed: ObserverSupervisedRootOutcome,
    pub final_message: Option<RootFinalMessageReference>,
}

/// The historical view is derived from the canonical fact, rather than from
/// an independently replaceable snapshot. Values are escaped and bounded;
/// full identities remain in the individually verified Supervisor notices.
pub fn observer_root_outcome_status(outcome: &ObserverSupervisedRootOutcome) -> String {
    fn preview(value: &str) -> String {
        let mut result = String::new();
        for ch in value.chars() {
            let escaped = match ch {
                '<' => "&lt;".to_string(),
                '>' => "&gt;".to_string(),
                '&' => "&amp;".to_string(),
                '\\' | '`' | '*' | '_' | '[' | ']' | '#' | '!' | '|' => format!("\\{ch}"),
                ch if ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}') => " ".to_string(),
                ch => ch.to_string(),
            };
            if result.len() + escaped.len() > 297 {
                result.push_str("...");
                break;
            }
            result.push_str(&escaped);
        }
        result
    }
    fn identity(output: &mut String, label: &str, value: &str) {
        output.push_str(&format!("- {label} preview: {}\n", preview(value)));
        let encoded = hex::encode(value.as_bytes());
        if encoded.len() <= 800 {
            for (index, chunk) in encoded.as_bytes().chunks(400).enumerate() {
                output.push_str(&format!(
                    "- {label} UTF-8 hex part {}: {}\n",
                    index + 1,
                    std::str::from_utf8(chunk).expect("hex is ASCII")
                ));
            }
        } else {
            output.push_str(&format!(
                "- {label} SHA-256: {} (full value in structured Inbox data)\n",
                hex::encode(Sha256::digest(value.as_bytes()))
            ));
        }
    }
    let mut output = format!("# Session status\n\nRecorded Root outcome; not live progress.\n\n- Root: {}\n- Last persisted status: {}\n\n## Recorded Root outcome\n", preview(&outcome.target_session_id), outcome.status.observer_status());
    identity(&mut output, "Root identity", &outcome.target_session_id);
    identity(&mut output, "Run", &outcome.run_id);
    if let Some(input) = outcome.inputs.first() {
        identity(&mut output, "Input receipt", input.receipt_id.as_str());
        identity(
            &mut output,
            "Supervisor operation",
            input.operation_id.as_str(),
        );
    }
    if outcome.inputs.len() > 1 {
        output.push_str(&format!(
            "- Verified inputs: {} (first shown; each has a separate Supervisor notice)\n",
            outcome.inputs.len()
        ));
    }
    output
}

pub const OBSERVER_ROOT_OUTCOME_BRIEF: &str =
    "# Session task brief\n\nHistorical outcome only; task details are not included.\n";

/// The historical lane is opt-in for a current status subscription. Legacy
/// snapshots continue their original behavior and never become source cursors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObserverRootOutcomeRead {
    LegacySnapshot,
    CaughtUp,
    /// Main is committed but its owned input ACK has not yet appeared.
    PendingSource,
    Next(ObserverSupervisedRootOutcome),
}

/// Managed waits use two independent cursors: the Main outcome sequence and
/// the blocker cursor. The referenced Task revision may advance without
/// changing the blocker cursor. Observing a blocker does not consume an outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ManagedRootBlockerEvidence {
    pub target_session_id: String,
    pub target_created_at: DateTime<Utc>,
    pub run_id: String,
    pub cursor: u64,
    pub task_version: u64,
    pub task_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedRootEvent {
    Outcome(ManagedRootOutcome),
    Blocker(ManagedRootBlockerEvidence),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedRootEventRead {
    CaughtUp,
    PendingSource,
    Next(ManagedRootEvent),
}

impl SupervisedRootOutcomeResult {
    /// Whitelisted persisted labels; never a provider error message.
    pub fn observer_status(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "error",
            Self::Cancelled => "cancelled",
            Self::Suspended => "suspended",
            Self::InterruptedUnknown => "interrupted_unknown",
        }
    }
}

/// No question text, error string or provider output is copied into this record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SupervisedRootOutcomeResult {
    Completed,
    Failed,
    Cancelled,
    Suspended,
    /// The retained owner was conclusively lost before a final commit. This is
    /// never a fabricated completion, failure or cancellation.
    InterruptedUnknown,
}

/// The input prefix observed when a clarification was persisted. Later
/// admitted inputs must not be attributed to an earlier decision request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisedRootOutcomeQuestion {
    pub question_id_sha256: String,
    pub admitted_input_count: usize,
}

/// A position within one Root lifetime. A question and a later outcome in the
/// same run are separate positions; this is not an Inbox receipt or grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisedRootOutcomeEventPosition {
    pub run_sequence: u64,
    pub ordinal: u8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SupervisedRootOutcomeEventKind {
    DecisionRequired(SupervisedRootOutcomeQuestion),
    /// Suspended is nonterminal; InterruptedUnknown does not prove physical
    /// termination or the outcome of any side effect.
    ActivationOutcome(SupervisedRootOutcomeResult),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisedRootOutcomeEvent {
    pub position: SupervisedRootOutcomeEventPosition,
    pub run_id: String,
    pub kind: SupervisedRootOutcomeEventKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisedRootOutcomeFact {
    pub sequence: u64,
    pub activation_id: String,
    pub attempt: u64,
    pub lease_epoch: u64,
    /// Historical owner commitment, not a lease or permission to publish.
    pub lease_owner_sha256: String,
    pub run_id: String,
    /// Historical projection of the exact canonical reset ledger observed at
    /// reservation. It is not a replacement for the live generation proof.
    pub conversation_reset_sha256: Option<String>,
    /// The preceding suspended fact whose verified continuation started this run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumed_from: Option<u64>,
    pub inputs: Vec<SupervisedRootOutcomeInput>,
    /// Separately persisted clarification identities and their input prefixes.
    /// A pending question can coexist with a failed or cancelled run.
    pub questions: Vec<SupervisedRootOutcomeQuestion>,
    /// None is an unresolved reservation, including after an unconfirmed crash.
    pub result: Option<SupervisedRootOutcomeResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_message: Option<RootFinalMessageReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_wait: Option<SupervisedChildWait>,
}

/// Main metadata occupied by the owned managed input writer.
pub const MANAGED_WORKSPACE_BINDING_PREFIX: &str = "runtime.managed_workspace_binding:";

pub fn managed_workspace_binding_key(run_id: &str) -> String {
    format!("{MANAGED_WORKSPACE_BINDING_PREFIX}{run_id}")
}

pub fn managed_workspace_binding_digest(session: &Session) -> Option<String> {
    let workspace = session
        .workspace_path_meta()
        .filter(|path| !path.is_empty())?;
    let snapshot = serde_json::to_vec(&(session.project_id_meta(), workspace)).ok()?;
    Some(hex::encode(Sha256::digest(snapshot)))
}

impl SupervisedRootOutcomeFact {
    /// Exact Workspace and Project observed in the first committed managed input.
    pub fn assigned_workspace_digest<'a>(&self, main: &'a Session) -> Option<&'a str> {
        main.metadata
            .get(&managed_workspace_binding_key(&self.run_id))
            .map(String::as_str)
            .filter(|digest| is_lowercase_hex_64(digest))
    }

    /// Project the confirmed Stop of a monitored wait as a cancellation for
    /// its managed subscription. The runner's original suspension stays recorded.
    pub fn material_notification_result(
        &self,
        session: &Session,
    ) -> Option<SupervisedRootOutcomeResult> {
        let result = self.result.as_ref()?;
        if *result == SupervisedRootOutcomeResult::Suspended
            && BackgroundExecStopReceipt::confirms_run(
                session,
                &self.run_id,
                self.conversation_reset_sha256.as_deref(),
            )
        {
            return Some(SupervisedRootOutcomeResult::Cancelled);
        }
        Some(result.clone())
    }

    pub fn handoff_format(
        &self,
        input: &SupervisedRootOutcomeInput,
    ) -> Option<ManagedRootHandoffFormat> {
        let origin = input.supervisor_origin.as_ref()?;
        if self.resumed_from.is_some() && origin.material_notifications_requested() {
            return Some(ManagedRootHandoffFormat::PresentationSummary);
        }
        origin.handoff_format()
    }

    pub fn verified_final_message<'a>(
        &'a self,
        main: &Session,
    ) -> Option<&'a RootFinalMessageReference> {
        let reference = self.final_message.as_ref()?;
        (self.result == Some(SupervisedRootOutcomeResult::Completed)
            && self.matches_final_message(main, reference))
        .then_some(reference)
    }

    fn has_supervisor_input(&self) -> bool {
        self.resumed_from.is_some()
            || self
                .inputs
                .iter()
                .any(|input| input.supervisor_origin.is_some())
    }

    fn matches_final_message(&self, main: &Session, reference: &RootFinalMessageReference) -> bool {
        if !self.has_supervisor_input() {
            return false;
        }
        let mut inputs: std::collections::BTreeMap<_, _> = self
            .inputs
            .iter()
            .map(|input| (input.receipt_id.as_str(), false))
            .collect();
        let mut remaining = inputs.len();
        let mut matched = false;
        for message in &main.messages {
            if let Some(seen) = inputs.get_mut(message.id.as_str()) {
                if *seen || message.role != Role::User {
                    return false;
                }
                *seen = true;
                remaining -= 1;
            }
            if message.id == reference.message_id {
                if matched
                    || remaining != 0
                    || RootFinalMessageReference::from_retained_message(message).as_ref()
                        != Some(reference)
                {
                    return false;
                }
                matched = true;
            }
        }
        matched
    }
}

/// Ordered source facts, not a delivery cursor. Reclamation must be performed
/// separately under the actual Observer/target authority locks after durable
/// cursor proof; this type deliberately has no automatic eviction operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisedRootOutcomes {
    pub version: u32,
    pub root_session_id: String,
    pub root_created_at: DateTime<Utc>,
    pub facts: Vec<SupervisedRootOutcomeFact>,
}

/// An existing reservation is not permission to start the same run again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisedRootOutcomeReservation {
    New(u64),
    Existing { sequence: u64, finalized: bool },
}

// Actor Directory accepts any nonempty activation ID and any run ID whose
// trimmed form is nonempty. Do not silently narrow those identities to the
// separate Inbox expected-run wire format. The complete serialized ledger is
// still subject to its byte budget before a transition can be accepted.
fn valid_activation_id(value: &str) -> bool {
    !value.is_empty()
}

fn valid_run_id(value: &str) -> bool {
    !value.trim().is_empty()
}

fn valid_final_message_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_FINAL_MESSAGE_ID_BYTES
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn lease_owner_digest(owner: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"bamboo.supervised-root-outcome-owner.v1\0");
    digest.update(owner.as_bytes());
    hex::encode(digest.finalize())
}

fn correlation_digest(correlation: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"bamboo.supervised-root-outcome-correlation.v1\0");
    digest.update(correlation.as_bytes());
    hex::encode(digest.finalize())
}

/// Hash one concrete response occurrence, not a provider tool-call ID alone.
/// A storage writer still has to prove that this occurrence is the actual
/// pending decision in the committed Main; the digest is not authority.
pub fn supervised_root_question_occurrence_digest(occurrence: &ResponseOccurrence) -> String {
    // Stream existing values without adding a limit or normalization rule to
    // provider IDs. Length prefixes and an option tag prevent ambiguity.
    let mut digest = Sha256::new();
    digest.update(b"bamboo.supervised-root-question-occurrence.v1\0");
    for value in [&occurrence.tool_call_id, &occurrence.tool_result_message_id] {
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value.as_bytes());
    }
    match &occurrence.permission_generation {
        None => digest.update([0]),
        Some(value) => {
            digest.update([1]);
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        }
    }
    hex::encode(digest.finalize())
}

fn fact_matches_fence(fact: &SupervisedRootOutcomeFact, fence: &ActorActivationFence) -> bool {
    fact.run_id == fence.run_id
        && fact.activation_id == fence.activation_id
        && fact.attempt == fence.attempt
        && fact.lease_epoch == fence.lease_epoch
        && fact.lease_owner_sha256 == lease_owner_digest(&fence.lease_owner)
}

// Projection-only decoding of the existing Actor input checkpoint metadata.
// Message metadata is already a Value, so duplicate raw JSON keys may have
// been folded before this check. The physical Actor/Inbox proof and strict raw
// transcript parsing remain exclusively in storage.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedInputCheckpointProjection {
    version: u32,
    envelope_id: String,
    target_session_id: String,
    session_created_at: DateTime<Utc>,
    generation: u64,
    activation_intent: Option<SessionInboxActivationIntent>,
    activation_policy: SessionActivationPolicy,
}

fn validate_projected_input(
    message: &Message,
    envelope: &SessionMessageEnvelope,
    input: &SupervisedRootOutcomeInput,
    fact: &SupervisedRootOutcomeFact,
    session: &Session,
) -> Result<(), &'static str> {
    let Some(checkpoint) = message.metadata_value(OWNED_INPUT_CHECKPOINT_KEY) else {
        if input.supervisor_origin.is_some() {
            return Err("Supervisor input origin has no owned checkpoint");
        }
        return super::inbox::validate_session_message_match(message, envelope);
    };
    let fields = checkpoint
        .as_object()
        .ok_or("invalid owned input checkpoint")?;
    let names = [
        "version",
        "envelope_id",
        "target_session_id",
        "session_created_at",
        "generation",
        "activation_intent",
        "activation_policy",
    ];
    if fields.len() != names.len() || names.iter().any(|name| !fields.contains_key(*name)) {
        return Err("invalid owned input checkpoint fields");
    }
    let checkpoint: OwnedInputCheckpointProjection =
        serde_json::from_value(checkpoint.clone()).map_err(|_| "invalid owned input checkpoint")?;
    if input.supervisor_origin.is_some()
        && checkpoint
            .activation_intent
            .as_ref()
            .and_then(SessionInboxActivationIntent::supervised_root_origin)
            != input.supervisor_origin.as_ref()
    {
        return Err("Supervisor input origin differs from its owned checkpoint");
    }
    let intent_conflicts = checkpoint.activation_intent.as_ref().is_some_and(|intent| {
        let Ok(policy) = intent.policy() else {
            return true;
        };
        !intent.admits_run(Some(&fact.run_id))
            || if intent.delivery().is_some() {
                checkpoint.activation_policy != SessionActivationPolicy::RespectSpecificWait
            } else {
                policy == SessionActivationPolicy::InterruptSpecificWait
                    && checkpoint.activation_policy
                        != SessionActivationPolicy::InterruptSpecificWait
            }
    });
    for (matches, detail) in [
        (
            checkpoint.version == 1,
            "owned input checkpoint version differs",
        ),
        (
            matches!(
                envelope.kind,
                SessionMessageKind::UserInput | SessionMessageKind::PeerMessage
            ),
            "owned input envelope.kind differs",
        ),
        (
            matches!(&envelope.body, SessionMessageBody::Content(content)
            if content.parts.is_empty() && !content.text.trim().is_empty()),
            "owned input envelope.body differs",
        ),
        (
            checkpoint.envelope_id == input.receipt_id.as_str(),
            "owned input checkpoint envelope_id differs",
        ),
        (
            checkpoint.target_session_id == session.id,
            "owned input checkpoint target_session_id differs",
        ),
        (
            checkpoint.session_created_at == session.created_at,
            "owned input checkpoint session_created_at differs",
        ),
        (
            checkpoint.generation == input.generation,
            "owned input checkpoint generation differs",
        ),
        (
            !intent_conflicts,
            "owned input checkpoint activation intent or policy differs",
        ),
    ] {
        if !matches {
            return Err(detail);
        }
    }
    // A coordinator watermark may upgrade a legacy Respect intent to an
    // effective Interrupt policy; that evidence is not reconstructed here.
    let mut plain = message.clone();
    plain
        .metadata
        .as_mut()
        .and_then(serde_json::Value::as_object_mut)
        .ok_or("invalid owned input metadata")?
        .remove(OWNED_INPUT_CHECKPOINT_KEY);
    super::inbox::validate_session_message_match(&plain, envelope)
}

impl SupervisedRootOutcomes {
    /// Read opted-in inputs of this run and its proven approval predecessors.
    /// The original input and its Inbox ACK retain their original run identity.
    pub fn material_inputs<'a>(
        &'a self,
        fact: &'a SupervisedRootOutcomeFact,
    ) -> impl Iterator<Item = &'a SupervisedRootOutcomeInput> {
        let mut seen = std::collections::BTreeSet::new();
        std::iter::successors(Some(fact), |fact| {
            let sequence = fact
                .resumed_from
                .filter(|sequence| *sequence < fact.sequence)?;
            self.facts
                .get(usize::try_from(sequence.checked_sub(1)?).ok()?)
        })
        .flat_map(|fact| &fact.inputs)
        .filter(move |input| {
            input
                .supervisor_origin
                .as_ref()
                .is_some_and(SupervisedRootOutcomeInputOrigin::material_notifications_requested)
                && seen.insert(input.receipt_id.as_str())
        })
    }

    /// A new resume invalidates a discovery hint cached for the suspended run.
    pub fn material_hint_for(&self, fact: &SupervisedRootOutcomeFact) -> Option<String> {
        if fact.resumed_from.is_some() {
            let input = self.material_inputs(fact).next()?;
            Some(
                SessionMessageId::stable(
                    "managed-root-resume-hint:v1",
                    &serde_json::json!([input.receipt_id, fact.run_id]),
                )
                .to_string(),
            )
        } else {
            fact.inputs
                .iter()
                .rev()
                .find(|input| {
                    input.supervisor_origin.as_ref().is_some_and(
                        SupervisedRootOutcomeInputOrigin::material_notifications_requested,
                    )
                })
                .map(|input| input.receipt_id.to_string())
        }
    }

    /// A confirmed Stop adds material evidence to an existing Run. Use a new
    /// discovery identity even when the original wait's hint was retired.
    pub fn material_source_hint(&self, session: &Session) -> Option<String> {
        let base = self
            .facts
            .iter()
            .rev()
            .find_map(|fact| self.material_hint_for(fact))?;
        if !session
            .metadata
            .keys()
            .any(|key| key.starts_with(BACKGROUND_EXEC_STOP_RECEIPT_PREFIX))
        {
            return Some(base);
        }
        let stopped: Vec<_> = self
            .facts
            .iter()
            .filter(|fact| {
                fact.result == Some(SupervisedRootOutcomeResult::Suspended)
                    && fact.material_notification_result(session)
                        == Some(SupervisedRootOutcomeResult::Cancelled)
                    && self.material_inputs(fact).next().is_some()
            })
            .map(|fact| (fact.sequence, fact.run_id.as_str()))
            .collect();
        if stopped.is_empty() {
            return Some(base);
        }
        Some(
            SessionMessageId::stable(
                "managed-root-background-stop-hint:v1",
                &serde_json::json!([base, stopped]),
            )
            .to_string(),
        )
    }

    pub fn new(
        root_session_id: &str,
        root_created_at: DateTime<Utc>,
    ) -> Result<Self, &'static str> {
        crate::validate_supervisor_target_id(root_session_id)?;
        Ok(Self {
            version: SUPERVISED_ROOT_OUTCOMES_VERSION,
            root_session_id: root_session_id.into(),
            root_created_at,
            facts: Vec::new(),
        })
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        self.validate_with_terminal_headroom(false)
    }

    /// Select one candidate from validated facts. Recovery can record the
    /// same input in more than one activation. Storage still has to verify
    /// the caller, conversation and physical ACK for a unique match.
    pub fn unique_input_run(
        &self,
        receipt: &SessionInboxReceipt,
    ) -> Option<(&SupervisedRootOutcomeFact, &SupervisedRootOutcomeInput)> {
        let mut owners = self.facts.iter().filter_map(|fact| {
            fact.inputs
                .iter()
                .find(|input| {
                    input.receipt_id == receipt.id && input.generation == receipt.generation
                })
                .map(|input| (fact, input))
        });
        let owner = owners.next()?;
        owners.next().is_none().then_some(owner)
    }

    fn validate_with_terminal_headroom(&self, managed: bool) -> Result<(), &'static str> {
        crate::validate_supervisor_target_id(&self.root_session_id)?;
        if self.version != SUPERVISED_ROOT_OUTCOMES_VERSION
            // Each valid fact alone contains a 64-byte lease-owner digest.
            || self.facts.len() > MAX_SUPERVISED_ROOT_OUTCOMES_BYTES / 64
        {
            return Err("unsupported or oversized Root outcome facts");
        }
        if self
            .facts
            .iter()
            .filter(|fact| fact.resumed_from.is_none())
            .count()
            > MAX_SUPERVISED_ROOT_OUTCOMES
        {
            return Err("Root outcome capacity exhausted before execution");
        }
        let mut previous_sequence = 0_u64;
        let mut previous_attempt = 0_u64;
        let mut previous_lease_epoch = 0_u64;
        let mut previous_notifying = false;
        let mut run_ids = std::collections::BTreeSet::new();
        let mut final_message_ids = std::collections::BTreeSet::new();
        let mut activation_ids = std::collections::BTreeSet::new();
        let mut receipt_generations = std::collections::BTreeMap::new();
        let mut generation_receipts = std::collections::BTreeMap::new();
        let mut receipt_origins = std::collections::BTreeMap::new();
        for (index, fact) in self.facts.iter().enumerate() {
            // Version 1 does not reclaim any prefix. Gaps (including a
            // removed first fact) are corruption, not evidence of delivery.
            if previous_sequence.checked_add(1) != Some(fact.sequence)
                || fact.attempt <= previous_attempt
                || !valid_activation_id(&fact.activation_id)
                || !valid_run_id(&fact.run_id)
                || fact
                    .conversation_reset_sha256
                    .as_deref()
                    .is_some_and(|digest| !is_lowercase_hex_64(digest))
                || fact.lease_epoch < fact.attempt
                || fact.lease_epoch <= previous_lease_epoch
                || !is_lowercase_hex_64(&fact.lease_owner_sha256)
                || !activation_ids.insert(&fact.activation_id)
                || !run_ids.insert(&fact.run_id)
                || fact.inputs.len() > MAX_SUPERVISED_ROOT_OUTCOME_INPUTS
                || fact.questions.len() > MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS
                || (fact.result.is_none() && index + 1 != self.facts.len())
            {
                return Err("invalid Root outcome identity or order");
            }
            if let Some(wait) = &fact.child_wait {
                if !matches!(
                    fact.result,
                    Some(
                        SupervisedRootOutcomeResult::Suspended
                            | SupervisedRootOutcomeResult::Completed
                    )
                ) || fact.final_message.is_some()
                    || !fact.questions.is_empty()
                    || !wait.valid()
                {
                    return Err("invalid supervised child wait");
                }
            }
            if let Some(resumed_from) = fact.resumed_from {
                if !index.checked_sub(1).is_some_and(|prior| {
                    let predecessor = &self.facts[prior];
                    predecessor.sequence == resumed_from
                        && (predecessor.result == Some(SupervisedRootOutcomeResult::Suspended)
                            || (predecessor.result == Some(SupervisedRootOutcomeResult::Completed)
                                && predecessor.child_wait.is_some()))
                        && predecessor.conversation_reset_sha256 == fact.conversation_reset_sha256
                        && previous_notifying
                }) {
                    return Err("invalid Root continuation predecessor");
                }
            }
            if fact.final_message.as_ref().is_some_and(|reference| {
                fact.result != Some(SupervisedRootOutcomeResult::Completed)
                    || !fact.has_supervisor_input()
                    || !reference.is_valid()
                    || !final_message_ids.insert(&reference.message_id)
            }) {
                return Err("invalid or reused Root final message reference");
            }
            previous_sequence = fact.sequence;
            previous_attempt = fact.attempt;
            previous_lease_epoch = fact.lease_epoch;
            previous_notifying = fact.resumed_from.is_some()
                || fact.inputs.iter().any(|input| {
                    input.supervisor_origin.as_ref().is_some_and(
                        SupervisedRootOutcomeInputOrigin::material_notifications_requested,
                    )
                });
            let mut questions = std::collections::BTreeSet::new();
            let mut previous_input_count = 0;
            for question in &fact.questions {
                if !is_lowercase_hex_64(&question.question_id_sha256)
                    || !questions.insert(&question.question_id_sha256)
                    || question.admitted_input_count < previous_input_count
                    || question.admitted_input_count > fact.inputs.len()
                {
                    return Err("invalid or repeated Root outcome question digest");
                }
                previous_input_count = question.admitted_input_count;
            }
            let mut ids = std::collections::BTreeSet::new();
            let mut generations = std::collections::BTreeSet::new();
            for input in &fact.inputs {
                if input.generation == 0
                    || input.supervisor_origin.as_ref().is_some_and(|origin| {
                        !origin.matches_receipt(
                            &self.root_session_id,
                            self.root_created_at,
                            &input.receipt_id,
                        )
                    })
                    || !ids.insert(input.receipt_id.as_str())
                    || !generations.insert(input.generation)
                    || receipt_origins
                        // Inbox tombstones are lifetime-wide and do not reset
                        // with the conversation generation.
                        .insert(input.receipt_id.as_str(), input.supervisor_origin.as_ref())
                        .is_some_and(|old| old != input.supervisor_origin.as_ref())
                    || receipt_generations
                        .insert(input.receipt_id.as_str(), input.generation)
                        .is_some_and(|old| old != input.generation)
                    || generation_receipts
                        .insert(input.generation, input.receipt_id.as_str())
                        .is_some_and(|old| old != input.receipt_id.as_str())
                {
                    return Err("invalid Root outcome input receipt");
                }
            }
        }
        let bytes = serde_json::to_vec(self)
            .map_err(|_| "Root outcome facts cannot be encoded")?
            .len();
        // Reserve every remaining question and the terminal result before
        // accepting inputs or starting a run. Each newly recorded digest
        // consumes its reserved allowance instead of reserving it twice.
        let finalization_headroom = self
            .facts
            .last()
            .filter(|fact| fact.result.is_none())
            .map_or(0, |fact| {
                let terminal = if managed && fact.has_supervisor_input() {
                    OUTCOME_MANAGED_TERMINAL_HEADROOM
                } else {
                    OUTCOME_TERMINAL_HEADROOM
                };
                terminal
                    + (MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS - fact.questions.len())
                        * OUTCOME_QUESTION_HEADROOM
            });
        if bytes
            .checked_add(finalization_headroom)
            .is_none_or(|total| total > MAX_SUPERVISED_ROOT_OUTCOMES_BYTES)
        {
            return Err("Root outcome byte capacity exhausted");
        }
        Ok(())
    }

    /// Read one historical fact after an existing event position. A caller
    /// must bind the position to the Root birth and its authorized Observer,
    /// and advance it only with a real Inbox receipt. This pure selector does
    /// not publish or acknowledge anything.
    pub fn next_event_after(
        &self,
        after: Option<&SupervisedRootOutcomeEventPosition>,
    ) -> Result<Option<SupervisedRootOutcomeEvent>, &'static str> {
        self.validate()?;
        let mut found = after.is_none();
        for fact in &self.facts {
            let mut events = fact
                .questions
                .iter()
                .enumerate()
                .map(|(index, question)| SupervisedRootOutcomeEvent {
                    position: SupervisedRootOutcomeEventPosition {
                        run_sequence: fact.sequence,
                        ordinal: (index + 1) as u8,
                    },
                    run_id: fact.run_id.clone(),
                    kind: SupervisedRootOutcomeEventKind::DecisionRequired(question.clone()),
                })
                .collect::<Vec<_>>();
            if let Some(result) = &fact.result {
                events.push(SupervisedRootOutcomeEvent {
                    position: SupervisedRootOutcomeEventPosition {
                        run_sequence: fact.sequence,
                        ordinal: (fact.questions.len() + 1) as u8,
                    },
                    run_id: fact.run_id.clone(),
                    kind: SupervisedRootOutcomeEventKind::ActivationOutcome(result.clone()),
                });
            }
            for event in events {
                if found {
                    return Ok(Some(event));
                }
                if after == Some(&event.position) {
                    found = true;
                }
            }
        }
        if found {
            Ok(None)
        } else {
            Err("Root outcome event position is missing")
        }
    }

    /// Read the input markers for one fact from a complete Main snapshot.
    /// This checks identity and marker consistency, but cannot authenticate a
    /// caller, prove the original owned claim, or grant Observer access. The
    /// integrated caller must hold the real storage/relationship authorities.
    pub fn project_inputs_from_main(
        &self,
        session: &Session,
        sequence: u64,
    ) -> Result<Vec<SupervisedRootOutcomeInputProjection>, &'static str> {
        self.project_input_prefix_from_main(session, sequence, None)
    }

    /// Project only the inputs present at a particular question boundary.
    /// The index is zero-based and refers to this fact's immutable question
    /// order. This remains a consistency check, not Observer authorization.
    pub fn project_question_inputs_from_main(
        &self,
        session: &Session,
        sequence: u64,
        question_index: usize,
    ) -> Result<Vec<SupervisedRootOutcomeInputProjection>, &'static str> {
        self.project_input_prefix_from_main(session, sequence, Some(question_index))
    }

    fn project_input_prefix_from_main(
        &self,
        session: &Session,
        sequence: u64,
        question_index: Option<usize>,
    ) -> Result<Vec<SupervisedRootOutcomeInputProjection>, &'static str> {
        self.validate()?;
        if session.id != self.root_session_id
            || session.created_at != self.root_created_at
            || session.kind != SessionKind::Root
            || !session.authority_identity.is_ordinary()
            || session.parent_session_id.is_some()
            || session.parent_created_at.is_some()
            || session.spawn_depth != 0
            || (!session.root_session_id.is_empty() && session.root_session_id != session.id)
        {
            return Err("Root outcome Main identity differs");
        }
        if session
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
            != Some(self)
        {
            return Err("Root outcome facts differ from Main snapshot");
        }
        let fact = self
            .facts
            .iter()
            .find(|fact| fact.sequence == sequence)
            .ok_or("Root outcome sequence is missing")?;
        let input_count = match question_index {
            Some(index) => {
                fact.questions
                    .get(index)
                    .ok_or("Root outcome question is missing")?
                    .admitted_input_count
            }
            None => fact.inputs.len(),
        };
        let inputs = &fact.inputs[..input_count];
        let reset = session
            .conversation_reset_sha256()
            .map_err(|_| "Root outcome Main generation is invalid")?;
        if fact.conversation_reset_sha256 != reset {
            return Err("Root outcome Main generation differs");
        }
        let wanted: std::collections::BTreeSet<_> = inputs
            .iter()
            .map(|input| input.receipt_id.as_str())
            .collect();
        let mut messages = std::collections::BTreeMap::new();
        for message in &session.messages {
            if wanted.contains(message.id.as_str())
                && messages.insert(message.id.as_str(), message).is_some()
            {
                return Err("Root outcome Main repeats an input receipt");
            }
        }
        inputs
            .iter()
            .map(|input| {
                let message = messages
                    .get(input.receipt_id.as_str())
                    .ok_or("Root outcome Main input receipt is missing")?;
                let marker = message
                    .metadata_value("session_message")
                    .ok_or("Root outcome Main input marker is missing")?;
                let envelope: SessionMessageEnvelope = serde_json::from_value(marker.clone())
                    .map_err(|_| "Root outcome Main input marker is invalid")?;
                if envelope.id != input.receipt_id
                    || envelope.target_session_id != self.root_session_id
                {
                    return Err("Root outcome Main input marker differs");
                }
                validate_projected_input(message, &envelope, input, fact, session)?;
                if let Some(origin) = &input.supervisor_origin {
                    let (supervisor, operation) = origin.reference_and_operation();
                    if envelope.source
                        != (crate::SessionMessageSource::Session {
                            session_id: supervisor.session_id.clone(),
                        })
                        || envelope.kind != SessionMessageKind::PeerMessage
                        || envelope.correlation_id.as_deref() != Some(operation.as_str())
                    {
                        return Err("Root outcome Supervisor input marker differs");
                    }
                }
                Ok(SupervisedRootOutcomeInputProjection {
                    receipt_id: input.receipt_id.clone(),
                    generation: input.generation,
                    correlation_id_sha256: envelope
                        .correlation_id
                        .as_deref()
                        .map(correlation_digest),
                    recorded_supervisor_operation_id: input
                        .supervisor_origin
                        .as_ref()
                        .map(|origin| origin.reference_and_operation().1.clone()),
                })
            })
            .collect()
    }

    /// Pure transition only. The caller must first prove the Running Actor and
    /// persist this reservation before any provider or tool side effect.
    pub fn reserve(
        &mut self,
        fence: &ActorActivationFence,
        conversation_reset_sha256: Option<&str>,
    ) -> Result<SupervisedRootOutcomeReservation, &'static str> {
        self.reserve_with_predecessor(fence, conversation_reset_sha256, None)
    }

    /// Called by the fenced Main writer only for the exact consumed permission
    /// occurrence. A legacy fact with no occurrence proof is usable only when
    /// no other Actor activation could have written the pending question.
    pub fn reserve_permission_resume(
        &mut self,
        fence: &ActorActivationFence,
        conversation_reset_sha256: Option<&str>,
        occurrence: &ResponseOccurrence,
    ) -> Result<(), &'static str> {
        let Some(predecessor) = self.facts.last().filter(|fact| {
            fact.result == Some(SupervisedRootOutcomeResult::Suspended)
                && fact.conversation_reset_sha256.as_deref() == conversation_reset_sha256
                && self.material_inputs(fact).next().is_some()
        }) else {
            return Ok(());
        };
        let exact = predecessor.questions.last().is_some_and(|question| {
            question.question_id_sha256 == supervised_root_question_occurrence_digest(occurrence)
        });
        let legacy = predecessor.questions.is_empty()
            && predecessor.attempt.checked_add(1) == Some(fence.attempt)
            && predecessor.lease_epoch.checked_add(1) == Some(fence.lease_epoch);
        if occurrence.permission_generation.is_some() && (exact || legacy) {
            self.reserve_with_predecessor(
                fence,
                conversation_reset_sha256,
                Some(predecessor.sequence),
            )?;
        }
        Ok(())
    }

    /// Rebind an unstarted permission continuation after loss of its owner.
    /// The storage writer proves the exact undispatched Main marker and fence.
    pub fn recover_permission_resume(
        &mut self,
        successor: &ActorActivationFence,
        reset: Option<&str>,
        occurrence: &ResponseOccurrence,
    ) -> Result<(), &'static str> {
        self.validate()?;
        let [.., previous, pending] = self.facts.as_slice() else {
            return Ok(());
        };
        if pending.resumed_from != Some(previous.sequence) || pending.result.is_some() {
            return Ok(());
        }
        if fact_matches_fence(pending, successor) {
            return Ok(());
        }
        if !pending.inputs.is_empty()
            || !pending.questions.is_empty()
            || pending.conversation_reset_sha256.as_deref() != reset
            || previous.questions.last().is_some_and(|question| {
                question.question_id_sha256
                    != supervised_root_question_occurrence_digest(occurrence)
            })
            || successor.attempt <= pending.attempt
            || successor.lease_epoch <= pending.lease_epoch
        {
            return Err("permission continuation owner or occurrence changed");
        }
        let mut candidate = self.clone();
        candidate.facts.pop();
        candidate.reserve_with_predecessor(successor, reset, Some(previous.sequence))?;
        *self = candidate;
        Ok(())
    }

    /// Only the writer holding the native completion's exact owned Inbox
    /// claim can apply this transition. The pre-admission Main still ends at
    /// the runtime's wait notice even though its live wait has been cleared.
    pub fn reserve_background_exec_resume(
        &mut self,
        fence: &ActorActivationFence,
        durable: &Session,
        completion: &SessionMessageEnvelope,
        generation: u64,
    ) -> Result<bool, &'static str> {
        if durable.id != self.root_session_id
            || durable.created_at != self.root_created_at
            || completion.target_session_id != durable.id
            || generation == 0
            || durable
                .session_inbox_admission()
                .is_some_and(|cursor| generation <= cursor.last_admitted_sequence)
        {
            return Ok(false);
        }
        let Some(handle) = completion.background_exec_completion_handle() else {
            return Ok(false);
        };
        let Some(wait) = durable
            .messages
            .last()
            .filter(|message| message.role == Role::Assistant)
            .and_then(|message| message.metadata.as_ref())
            .filter(|metadata| {
                metadata["runtime_kind"] == "background_exec_wait"
                    && metadata["source"] == "runtime"
                    && metadata["exec_session_id"] == handle
            })
        else {
            return Ok(false);
        };
        let reset = durable
            .conversation_reset_sha256()
            .map_err(|_| "Root outcome Main generation is invalid")?;
        let Some(predecessor) = self.facts.last().filter(|fact| {
            fact.result == Some(SupervisedRootOutcomeResult::Suspended)
                && fact.conversation_reset_sha256 == reset
                && fact.run_id != fence.run_id
                && fact.attempt < fence.attempt
                && fact.lease_epoch < fence.lease_epoch
                && self.material_inputs(fact).next().is_some()
        }) else {
            return Ok(false);
        };
        let exact = match wait.get("run_id") {
            Some(run) => run.as_str() == Some(predecessor.run_id.as_str()),
            // An older notice can bind only the immediate next activation.
            // It cannot distinguish a gap with an unrelated untracked Run.
            None => {
                predecessor.questions.is_empty()
                    && predecessor.attempt.checked_add(1) == Some(fence.attempt)
                    && predecessor.lease_epoch.checked_add(1) == Some(fence.lease_epoch)
            }
        };
        if !exact {
            return Ok(false);
        }
        self.reserve_with_predecessor(fence, reset.as_deref(), Some(predecessor.sequence))?;
        Ok(true)
    }

    fn reserve_with_predecessor(
        &mut self,
        fence: &ActorActivationFence,
        conversation_reset_sha256: Option<&str>,
        resumed_from: Option<u64>,
    ) -> Result<SupervisedRootOutcomeReservation, &'static str> {
        self.validate()?;
        if fence.actor_id != self.root_session_id
            || !valid_activation_id(&fence.activation_id)
            || !valid_run_id(&fence.run_id)
            || fence.attempt == 0
            || fence.lease_epoch < fence.attempt
            || fence.lease_owner.trim().is_empty()
            || fence.schema_version != crate::ACTOR_DIRECTORY_SCHEMA_VERSION
            || conversation_reset_sha256.is_some_and(|digest| !is_lowercase_hex_64(digest))
        {
            return Err("Root outcome reservation identity differs");
        }
        if let Some(existing) = self.facts.iter().find(|fact| fact.run_id == fence.run_id) {
            return if existing.activation_id == fence.activation_id
                && existing.attempt == fence.attempt
                && existing.lease_epoch == fence.lease_epoch
                && existing.lease_owner_sha256 == lease_owner_digest(&fence.lease_owner)
                && existing.conversation_reset_sha256.as_deref() == conversation_reset_sha256
            {
                Ok(SupervisedRootOutcomeReservation::Existing {
                    sequence: existing.sequence,
                    finalized: existing.result.is_some(),
                })
            } else {
                Err("Root outcome run identity conflicts")
            };
        }
        if self.facts.last().is_some_and(|fact| fact.result.is_none()) {
            return Err("prior Root outcome reservation remains unresolved");
        }
        let sequence = self
            .facts
            .last()
            .map_or(Some(1), |fact| fact.sequence.checked_add(1))
            .ok_or("Root outcome sequence exhausted")?;
        let mut candidate = self.clone();
        candidate.facts.push(SupervisedRootOutcomeFact {
            sequence,
            activation_id: fence.activation_id.clone(),
            attempt: fence.attempt,
            lease_epoch: fence.lease_epoch,
            lease_owner_sha256: lease_owner_digest(&fence.lease_owner),
            run_id: fence.run_id.clone(),
            conversation_reset_sha256: conversation_reset_sha256.map(str::to_owned),
            resumed_from,
            inputs: Vec::new(),
            questions: Vec::new(),
            result: None,
            child_wait: None,
            final_message: None,
        });
        candidate.validate_with_terminal_headroom(resumed_from.is_some())?;
        *self = candidate;
        Ok(SupervisedRootOutcomeReservation::New(sequence))
    }

    /// Apply only after the actual owned claim has been checked under the same
    /// Main/Inbox locks. Full capacity leaves the original claim unacknowledged.
    pub fn record_input(
        &mut self,
        fence: &ActorActivationFence,
        input: SupervisedRootOutcomeInput,
    ) -> Result<bool, &'static str> {
        self.validate()?;
        if !self.matches_fence_shape(fence) {
            return Err("Root outcome target differs");
        }
        if let Some(existing) = self
            .facts
            .iter()
            .find(|fact| fact_matches_fence(fact, fence))
        {
            if let Some(recorded) = existing
                .inputs
                .iter()
                .find(|entry| entry.receipt_id == input.receipt_id)
            {
                return if recorded == &input {
                    Ok(false)
                } else {
                    Err("Root input receipt conflicts")
                };
            }
        }
        let mut candidate = self.clone();
        let fact = candidate.current_mut(fence)?;
        if fact.result.is_some() || fact.inputs.len() >= MAX_SUPERVISED_ROOT_OUTCOME_INPUTS {
            return Err("Root outcome input capacity exhausted or already finalized");
        }
        fact.inputs.push(input);
        candidate.validate_with_terminal_headroom(true)?;
        *self = candidate;
        Ok(true)
    }

    /// Pure transition only. The caller must prove the exact response
    /// occurrence in the retained Actor's durable question checkpoint.
    pub fn record_question(
        &mut self,
        fence: &ActorActivationFence,
        occurrence: &ResponseOccurrence,
    ) -> Result<bool, &'static str> {
        self.validate()?;
        if !self.matches_fence_shape(fence) {
            return Err("Root outcome question identity differs");
        }
        let question_id_sha256 = supervised_root_question_occurrence_digest(occurrence);
        if let Some(existing) = self
            .facts
            .iter()
            .find(|fact| fact_matches_fence(fact, fence))
        {
            if existing
                .questions
                .iter()
                .any(|question| question.question_id_sha256 == question_id_sha256)
            {
                return Ok(false);
            }
        }
        let mut candidate = self.clone();
        let fact = candidate.current_mut(fence)?;
        if fact.result.is_some() || fact.questions.len() >= MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS {
            return Err("Root outcome question capacity exhausted or already finalized");
        }
        fact.questions.push(SupervisedRootOutcomeQuestion {
            question_id_sha256,
            admitted_input_count: fact.inputs.len(),
        });
        candidate.validate()?;
        *self = candidate;
        Ok(true)
    }

    /// Select an existing Main-owned result for this exact fence and reset
    /// generation. This pure read does not prove Main's durable commit or grant
    /// execution authority; Storage must validate its current Actor and sync
    /// Main under the physical guards before relying on it.
    pub fn finalized_for_fence(
        &self,
        main: &Session,
        fence: &ActorActivationFence,
    ) -> Result<Option<SupervisedRootOutcomeResult>, &'static str> {
        self.validate()?;
        if !self.matches_fence_shape(fence) {
            return Err("Root outcome target differs");
        }
        let Some(fact) = self
            .facts
            .iter()
            .find(|fact| fact_matches_fence(fact, fence))
        else {
            return Ok(None);
        };
        let Some(result) = fact.result.clone() else {
            return Ok(None);
        };
        // The ordinary Root owned-input port authenticates the original
        // transport intent while creating these protected Main-only facts. It
        // deliberately does not add the Child append port's checkpoint marker.
        // A background exec completion uses the same owned Root writer and
        // retains its exact admission receipt in Main.
        if main.id != self.root_session_id
            || main.created_at != self.root_created_at
            || main.kind != SessionKind::Root
            || !main.authority_identity.is_ordinary()
            || main.parent_session_id.is_some()
            || main.parent_created_at.is_some()
            || main.spawn_depth != 0
            || (!main.root_session_id.is_empty() && main.root_session_id != main.id)
            || main
                .runtime_metadata
                .as_ref()
                .and_then(|m| m.supervised_root_outcomes.as_ref())
                != Some(self)
            || main
                .conversation_reset_sha256()
                .map_err(|_| "Root Main generation is invalid")?
                != fact.conversation_reset_sha256
        {
            return Err("Root finalized Main lifetime differs");
        }
        for input in &fact.inputs {
            let mut messages = main
                .messages
                .iter()
                .filter(|m| m.id == input.receipt_id.as_str());
            let message = messages.next().ok_or("Root Main input is missing")?;
            if messages.next().is_some() {
                return Err("Root Main input is repeated");
            }
            let marker = message
                .metadata_value("session_message")
                .ok_or("Root Main typed input is missing")?;
            let envelope: SessionMessageEnvelope = serde_json::from_value(marker.clone())
                .map_err(|_| "Root Main typed input is invalid")?;
            if envelope.id != input.receipt_id {
                return Err("Root Main input envelope.id differs from its receipt");
            }
            if envelope.target_session_id != self.root_session_id {
                return Err("Root Main input envelope.target_session_id differs");
            }
            let checkpoint = message.metadata_value(OWNED_INPUT_CHECKPOINT_KEY);
            if checkpoint.is_some() {
                validate_projected_input(message, &envelope, input, fact, main)?;
            } else {
                let ordinary_kind = matches!(
                    envelope.kind,
                    SessionMessageKind::UserInput | SessionMessageKind::PeerMessage
                );
                let ordinary_body = matches!(&envelope.body, SessionMessageBody::Content(content)
                    if content.parts.is_empty() && !content.text.trim().is_empty());
                if !ordinary_kind || !ordinary_body {
                    if input.supervisor_origin.is_none()
                        && (envelope.is_exact_runtime_startup()
                            || child_wait::coordinator_child(&envelope).is_some())
                    {
                        if !main.session_inbox_admission().is_some_and(|cursor| {
                            cursor.contains_at_sequence(&input.receipt_id, input.generation)
                        }) {
                            return Err("Root Main input admission receipt differs");
                        }
                    } else if !ordinary_kind {
                        return Err("Root Main input envelope.kind differs");
                    } else {
                        return Err("Root Main input envelope.body differs");
                    }
                }
                super::inbox::validate_session_message_match(message, &envelope)?;
            }
            if let Some(origin) = &input.supervisor_origin {
                let (supervisor, operation) = origin.reference_and_operation();
                if envelope.source
                    != (crate::SessionMessageSource::Session {
                        session_id: supervisor.session_id.clone(),
                    })
                {
                    return Err(
                        "Root Main input envelope.source differs from the Supervisor origin",
                    );
                }
                if envelope.kind != SessionMessageKind::PeerMessage {
                    return Err("Root Main input envelope.kind differs from the Supervisor origin");
                }
                if envelope.correlation_id.as_deref() != Some(operation.as_str()) {
                    return Err("Root Main input envelope.correlation_id differs from the Supervisor operation");
                }
            }
        }
        Ok(Some(result))
    }

    /// The durable final writer must derive this value after its last state
    /// reconciliation. This function does not itself prove the final commit.
    pub fn finalize(
        &mut self,
        fence: &ActorActivationFence,
        result: SupervisedRootOutcomeResult,
    ) -> Result<bool, &'static str> {
        self.finalize_with_reference(fence, result, None, None)
    }

    /// Run under the owned final writer, after reconciling Main's input
    /// transcript. A runner can name only a message it produced in this run.
    pub fn finalize_from_main(
        &mut self,
        fence: &ActorActivationFence,
        result: SupervisedRootOutcomeResult,
        main: &Session,
    ) -> Result<bool, &'static str> {
        let reference = main
            .root_final_message_candidate
            .as_deref()
            .filter(|candidate| {
                result == SupervisedRootOutcomeResult::Completed
                    && candidate.run_id == fence.run_id
                    && main.id == self.root_session_id
                    && main.created_at == self.root_created_at
            })
            .filter(|candidate| {
                self.facts
                    .iter()
                    .find(|fact| fact.result.is_none() && fact_matches_fence(fact, fence))
                    .is_some_and(|fact| fact.matches_final_message(main, &candidate.message))
                    && !self.facts.iter().any(|fact| {
                        fact.final_message.as_ref().is_some_and(|reference| {
                            reference.message_id == candidate.message.message_id
                        })
                    })
            })
            .map(|candidate| candidate.message.clone());
        let child_wait = (main.id == self.root_session_id
            && main.created_at == self.root_created_at
            && self.facts.last().is_some_and(|fact| {
                fact_matches_fence(fact, fence)
                    && fact.questions.is_empty()
                    && self.material_inputs(fact).next().is_some()
            }))
        .then(|| match result {
            SupervisedRootOutcomeResult::Suspended => SupervisedChildWait::capture(main, fence)
                .or_else(|| SupervisedChildWait::released(main, fence)),
            // The Actor may have exited normally with the next Inbox input
            // already committed. That is not an empty Manager report.
            SupervisedRootOutcomeResult::Completed if reference.is_none() => {
                SupervisedChildWait::released(main, fence)
            }
            _ => None,
        })
        .flatten();
        self.finalize_with_reference(fence, result, reference, child_wait)
    }

    fn finalize_with_reference(
        &mut self,
        fence: &ActorActivationFence,
        result: SupervisedRootOutcomeResult,
        reference: Option<RootFinalMessageReference>,
        child_wait: Option<SupervisedChildWait>,
    ) -> Result<bool, &'static str> {
        self.validate()?;
        if result == SupervisedRootOutcomeResult::InterruptedUnknown {
            return Err("interrupted Root outcome requires separate loss recovery");
        }
        if !self.matches_fence_shape(fence) {
            return Err("Root outcome target differs");
        }
        if let Some(existing) = self
            .facts
            .iter()
            .find(|fact| fact_matches_fence(fact, fence))
        {
            if let Some(current) = &existing.result {
                return if current == &result {
                    Ok(false)
                } else {
                    Err("Root outcome result conflicts")
                };
            }
        }
        let mut candidate = self.clone();
        let fact = candidate.current_mut(fence)?;
        fact.result = Some(result);
        fact.final_message = reference;
        fact.child_wait = child_wait;
        // A pending fact written by an older binary reserved only the result
        // status. It can still finalize if its legacy byte budget is full.
        if (fact.final_message.is_some() || fact.child_wait.is_some())
            && serde_json::to_vec(&candidate)
                .map_err(|_| "Root outcome facts cannot be encoded")?
                .len()
                > MAX_SUPERVISED_ROOT_OUTCOMES_BYTES
        {
            let fact = candidate.current_mut(fence)?;
            fact.final_message = None;
            fact.child_wait = None;
        }
        candidate.validate()?;
        *self = candidate;
        Ok(true)
    }

    /// Atomically record an uncommitted predecessor as unknown and reserve its
    /// successor. The caller must independently prove the successor's live
    /// Actor fence, Root birth, reset generation and predecessor supersession
    /// under physical locks. Counters alone never grant that authority.
    pub fn recover_predecessor_and_reserve(
        &mut self,
        successor: &ActorActivationFence,
        conversation_reset_sha256: Option<&str>,
    ) -> Result<SupervisedRootOutcomeReservation, &'static str> {
        self.validate()?;
        if !self.matches_fence_shape(successor)
            || conversation_reset_sha256.is_some_and(|digest| !is_lowercase_hex_64(digest))
        {
            return Err("Root outcome successor identity differs");
        }
        if let Some((index, existing)) = self
            .facts
            .iter()
            .enumerate()
            .find(|(_, fact)| fact.run_id == successor.run_id)
        {
            let previous = index.checked_sub(1).and_then(|index| self.facts.get(index));
            return if fact_matches_fence(existing, successor)
                && existing.conversation_reset_sha256.as_deref() == conversation_reset_sha256
                && previous.is_some_and(|fact| {
                    fact.result == Some(SupervisedRootOutcomeResult::InterruptedUnknown)
                        && fact.conversation_reset_sha256.as_deref() == conversation_reset_sha256
                }) {
                Ok(SupervisedRootOutcomeReservation::Existing {
                    sequence: existing.sequence,
                    finalized: existing.result.is_some(),
                })
            } else {
                Err("Root outcome recovery replay conflicts")
            };
        }
        let Some(previous) = self.facts.last() else {
            return Err("Root outcome predecessor is missing");
        };
        if previous.conversation_reset_sha256.as_deref() != conversation_reset_sha256 {
            return Err("Root outcome predecessor generation changed");
        }
        if successor.attempt <= previous.attempt || successor.lease_epoch <= previous.lease_epoch {
            return Err("Root outcome predecessor was not superseded");
        }
        if previous.result.is_some() {
            return Err("Root outcome predecessor already finalized");
        }
        let mut candidate = self.clone();
        candidate
            .facts
            .last_mut()
            .expect("predecessor checked")
            .result = Some(SupervisedRootOutcomeResult::InterruptedUnknown);
        // Reserve on the clone: ID reuse, byte limits and full capacity leave
        // the original predecessor unresolved rather than partially committed.
        let reservation = candidate.reserve(successor, conversation_reset_sha256)?;
        *self = candidate;
        Ok(reservation)
    }

    /// Close a lost predecessor without creating a fact for an unrelated
    /// successor. Storage must prove this successor is the live owner under
    /// the Root's physical guard; counters alone are never authority.
    pub fn mark_predecessor_interrupted(
        &mut self,
        successor: &ActorActivationFence,
        conversation_reset_sha256: Option<&str>,
    ) -> Result<bool, &'static str> {
        self.validate()?;
        if !self.matches_fence_shape(successor)
            || conversation_reset_sha256.is_some_and(|digest| !is_lowercase_hex_64(digest))
        {
            return Err("Root outcome successor identity differs");
        }
        let previous = self
            .facts
            .last()
            .ok_or("Root outcome predecessor is missing")?;
        if previous.conversation_reset_sha256.as_deref() != conversation_reset_sha256
            || successor.attempt <= previous.attempt
            || successor.lease_epoch <= previous.lease_epoch
            || self.facts.iter().any(|fact| {
                fact.run_id == successor.run_id || fact.activation_id == successor.activation_id
            })
        {
            return Err("Root outcome predecessor was not superseded");
        }
        match previous.result.as_ref() {
            Some(SupervisedRootOutcomeResult::InterruptedUnknown) => return Ok(false),
            Some(_) => return Err("Root outcome predecessor already finalized"),
            None => {}
        }
        let mut candidate = self.clone();
        candidate
            .facts
            .last_mut()
            .expect("predecessor checked")
            .result = Some(SupervisedRootOutcomeResult::InterruptedUnknown);
        candidate.validate()?;
        *self = candidate;
        Ok(true)
    }

    fn current_mut(
        &mut self,
        fence: &ActorActivationFence,
    ) -> Result<&mut SupervisedRootOutcomeFact, &'static str> {
        if !self.matches_fence_shape(fence) {
            return Err("Root outcome target differs");
        }
        self.facts
            .last_mut()
            .filter(|fact| fact_matches_fence(fact, fence))
            .ok_or("Root outcome owner differs")
    }

    // This is a structural check, not proof of ownership. Storage must
    // validate the full live fence, including lease_owner, before *every*
    // transition and before returning an idempotent replay.
    fn matches_fence_shape(&self, fence: &ActorActivationFence) -> bool {
        fence.schema_version == crate::ACTOR_DIRECTORY_SCHEMA_VERSION
            && fence.actor_id == self.root_session_id
            && fence.attempt > 0
            && fence.lease_epoch >= fence.attempt
            && !fence.lease_owner.trim().is_empty()
            && valid_activation_id(&fence.activation_id)
            && valid_run_id(&fence.run_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SessionMessageSource;

    fn occurrence(id: &str) -> ResponseOccurrence {
        ResponseOccurrence {
            tool_call_id: format!("call-{id}"),
            tool_result_message_id: format!("result-{id}"),
            permission_generation: None,
        }
    }

    fn fence(attempt: u64) -> ActorActivationFence {
        ActorActivationFence {
            schema_version: crate::ACTOR_DIRECTORY_SCHEMA_VERSION,
            actor_id: "test-root".into(),
            activation_id: format!("activation-{attempt}"),
            attempt,
            run_id: format!("run-{attempt}"),
            lease_owner: "test-owner".into(),
            lease_epoch: attempt,
        }
    }

    fn input(id: &str, generation: u64) -> SupervisedRootOutcomeInput {
        SupervisedRootOutcomeInput {
            receipt_id: SessionMessageId::parse(id).unwrap(),
            generation,
            supervisor_origin: None,
        }
    }

    fn managed_root() -> (Session, SupervisedRootOutcomes, SupervisedRootOutcomeInput) {
        let root = Session::new("test-root", "model");
        let target = SupervisorCurrentUserTarget::capture(&root).unwrap();
        let supervisor = SupervisorReference {
            session_id: crate::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let operation_id = SessionMessageId::parse("managed-operation").unwrap();
        let receipt_id =
            crate::supervisor_current_user_message_id(&supervisor, &target, operation_id.as_str());
        let subscribed = SupervisedRootOutcomeInput {
            receipt_id,
            generation: 1,
            supervisor_origin: Some(SupervisedRootOutcomeInputOrigin::CurrentUser {
                supervisor,
                supervisor_created_at: Utc::now(),
                caller: None,
                requires_host_scope: None,
                notify_on_material_event: true,
                target,
                operation_id,
            }),
        };
        let mut outcomes = SupervisedRootOutcomes::new(&root.id, root.created_at).unwrap();
        outcomes.reserve(&fence(1), None).unwrap();
        outcomes
            .record_input(&fence(1), subscribed.clone())
            .unwrap();
        (root, outcomes, subscribed)
    }

    fn child_event(child: &str) -> SessionMessageEnvelope {
        SessionMessageEnvelope {
            id: SessionMessageId::stable(
                "session_child_completion",
                &serde_json::json!({"child":child}),
            ),
            source: SessionMessageSource::Runtime {
                subsystem: "child_completion_coordinator".into(),
            },
            target_session_id: "test-root".into(),
            kind: SessionMessageKind::ChildOutcome,
            body: SessionMessageBody::ChildOutcome(crate::SessionChildOutcome {
                child_session_id: child.into(),
                status: "completed".into(),
                result: Some("result".into()),
                error: None,
                provider_message: Some(crate::SessionProviderMessage {
                    content: crate::SessionMessageContent::text("Child report"),
                    metadata: serde_json::Map::from_iter([
                        ("runtime_kind".into(), "child_completion_resume".into()),
                        ("child_session_id".into(), child.into()),
                        ("child_status".into(), "completed".into()),
                    ]),
                    never_compress: false,
                }),
            }),
            created_at: Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: Some(format!("child_completion:{child}")),
        }
    }

    fn park(root: &mut Session, outcomes: &mut SupervisedRootOutcomes, attempt: u64) {
        let owner = fence(attempt);
        let mut runtime = crate::AgentRuntimeState::new(&root.id);
        runtime.status = crate::AgentStatusState::Suspended;
        runtime.waiting_for_children = Some(crate::WaitingForChildrenState {
            child_session_ids: vec!["worker".into()],
            wait_for: Default::default(),
            registered_at: Utc::now(),
            timeout_at: None,
            registered_by_tool_call_id: Some("call".into()),
            provisional_deliveries: Default::default(),
        });
        root.agent_runtime_state = Some(runtime);
        outcomes
            .finalize_from_main(&owner, SupervisedRootOutcomeResult::Suspended, root)
            .unwrap();
        assert!(outcomes.facts.last().unwrap().child_wait.is_some());
    }

    #[test]
    fn child_wait_survives_reload_and_only_the_admitted_successor_inherits() {
        let (mut root, mut outcomes, subscribed) = managed_root();
        root.session_inbox_admission_mut()
            .record(subscribed.receipt_id.clone(), 1);
        park(&mut root, &mut outcomes, 1);
        let mut outcomes: SupervisedRootOutcomes =
            serde_json::from_slice(&serde_json::to_vec(&outcomes).unwrap()).unwrap();
        let mut completion = child_event("worker");
        let mut stale = completion.clone();
        stale.created_at = root.created_at - chrono::Duration::seconds(1);
        let mut foreign = completion.clone();
        foreign.correlation_id = Some("child_completion_after_run:old".into());
        let mut forged = completion.clone();
        forged.source = SessionMessageSource::User;
        for event in [
            child_event("other"),
            stale,
            foreign,
            forged,
            SessionMessageEnvelope::user_input(&root.id, "continue"),
        ] {
            assert!(!outcomes
                .reserve_child_wait_resume(&fence(2), &root, &event, 2)
                .unwrap());
        }
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(2), &root, &completion, 1)
            .unwrap());
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(3), &root, &completion, 2)
            .unwrap());
        let mut changed = root.clone();
        changed.created_at += chrono::Duration::seconds(1);
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(2), &changed, &completion, 2)
            .unwrap());
        let mut changed = root.clone();
        changed
            .session_inbox_admission_mut()
            .record(input("steering", 2).receipt_id, 2);
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(2), &changed, &completion, 3)
            .unwrap());
        assert!(outcomes
            .clone()
            .reserve_child_wait_resume(&fence(2), &root, &completion, 2)
            .unwrap());
        completion.correlation_id = Some("child_completion_after_run:run-1".into());
        assert!(outcomes
            .reserve_child_wait_resume(&fence(2), &root, &completion, 2)
            .unwrap());
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(2), &root, &completion, 2)
            .unwrap());
        let resumed = &outcomes.facts[1];
        assert_eq!(resumed.resumed_from, Some(1));
        assert_eq!(
            outcomes.material_inputs(resumed).collect::<Vec<_>>(),
            vec![&subscribed]
        );
        outcomes
            .record_input(&fence(2), input(completion.id.as_str(), 2))
            .unwrap();
        root.session_inbox_admission_mut()
            .record(completion.id.clone(), 2);
        root.add_message(completion.to_provider_message().unwrap());
        park(&mut root, &mut outcomes, 2);
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(3), &root, &completion, 3)
            .unwrap());
        let expiry = crate::ChildWaitExpiry::observe(
            &root,
            root.agent_runtime_state.as_ref().unwrap(),
            fence(2).activation_id,
            root.agent_runtime_state
                .as_ref()
                .unwrap()
                .waiting_for_children
                .clone()
                .unwrap(),
        )
        .unwrap();
        assert!(outcomes
            .reserve_child_wait_resume(&fence(3), &root, &expiry.envelope(&root.id).unwrap(), 3)
            .unwrap());
        assert_eq!(
            outcomes
                .material_inputs(&outcomes.facts[2])
                .collect::<Vec<_>>(),
            vec![&subscribed]
        );
    }

    #[test]
    fn a_fenced_sibling_can_arrive_between_partial_review_and_rework() {
        let (mut root, mut ledger, subscribed) = managed_root();
        root.session_inbox_admission_mut()
            .record(subscribed.receipt_id.clone(), 1);
        let mut runtime = crate::AgentRuntimeState::new(&root.id);
        runtime.status = crate::AgentStatusState::Suspended;
        runtime.waiting_for_children = Some(crate::WaitingForChildrenState::for_children(
            vec!["counter".into(), "late".into()],
            crate::ChildWaitPolicy::All,
            Utc::now(),
        ));
        root.agent_runtime_state = Some(runtime);
        ledger
            .finalize_from_main(&fence(1), SupervisedRootOutcomeResult::Suspended, &root)
            .unwrap();
        let first = child_event("counter");
        assert!(ledger
            .reserve_child_wait_resume(&fence(2), &root, &first, 2)
            .unwrap());
        ledger
            .record_input(&fence(2), input(first.id.as_str(), 2))
            .unwrap();
        root.session_inbox_admission_mut()
            .record(first.id.clone(), 2);
        root.add_message(first.to_provider_message().unwrap());
        let mut late = child_event("late");
        let mut other = child_event("stray");
        let mut duplicate = child_event("counter");
        duplicate.id = SessionMessageId::stable("another", &serde_json::json!("old"));
        park(&mut root, &mut ledger, 2);
        assert!(!ledger
            .reserve_child_wait_resume(&fence(3), &root, &late, 3)
            .unwrap());
        for event in [&mut late, &mut other, &mut duplicate] {
            event.correlation_id = Some("child_completion_after_run:run-2".into());
        }
        for negative in [&other, &duplicate] {
            assert!(!ledger
                .reserve_child_wait_resume(&fence(3), &root, negative, 3)
                .unwrap());
        }
        let mut reset = root.clone();
        reset.messages.clear();
        assert!(!ledger
            .reserve_child_wait_resume(&fence(3), &reset, &late, 3)
            .unwrap());
        let mut restored: SupervisedRootOutcomes =
            serde_json::from_slice(&serde_json::to_vec(&ledger).unwrap()).unwrap();
        assert!(restored
            .reserve_child_wait_resume(&fence(3), &root, &late, 3)
            .unwrap());
        assert_eq!(
            restored.material_inputs(&restored.facts[2]).next(),
            Some(&subscribed)
        );
    }

    #[test]
    fn fast_goal_sibling_requires_a_bound_create_in_the_same_batch() {
        let (mut root, mut ledger, subscribed) = managed_root();
        root.session_inbox_admission_mut()
            .record(subscribed.receipt_id.clone(), 1);
        let mut trigger = Message::user("goal");
        trigger.id = subscribed.receipt_id.to_string();
        root.add_message(trigger);
        root.add_message(Message::assistant(
            "",
            Some(vec![crate::ToolCall {
                id: "launch".into(),
                tool_type: "function".into(),
                function: crate::FunctionCall {
                    name: "SubAgent".into(),
                    arguments: r#"{"message":"read only"}"#.into(),
                },
            }]),
        ));
        let mut receipt = Message::tool_result(
            "launch",
            r#"{"actor_id":"fast","observed_status":"running_in_background"}"#,
        );
        let event = child_event("fast");
        let registered = Utc::now();
        receipt.metadata = Some(
            serde_json::json!({"tool_name":"SubAgent",(SupervisedChildWait::JOIN):{
                "run_id":"run-1","admitted_through":1,"targets":["worker"],"registered_at":registered
            }}),
        );
        root.add_message(receipt);
        let mut runtime = crate::AgentRuntimeState::new(&root.id);
        runtime.status = crate::AgentStatusState::Suspended;
        runtime.waiting_for_children = Some(crate::WaitingForChildrenState::for_children(
            vec!["worker".into()],
            crate::ChildWaitPolicy::All,
            registered,
        ));
        root.agent_runtime_state = Some(runtime);
        ledger
            .finalize_from_main(&fence(1), SupervisedRootOutcomeResult::Suspended, &root)
            .unwrap();
        let mut wrong = root.clone();
        wrong.messages[1].tool_calls.as_mut().unwrap()[0]
            .function
            .arguments = r#"{"target":"fast","message":"correct"}"#.into();
        assert!(!ledger
            .reserve_child_wait_resume(&fence(2), &wrong, &event, 2)
            .unwrap());
        assert!(ledger
            .reserve_child_wait_resume(&fence(2), &root, &event, 2)
            .unwrap());
    }

    #[test]
    fn released_goal_wait_survives_restart_without_accepting_an_unrelated_successor() {
        let (mut root, reserved, subscribed) = managed_root();
        root.session_inbox_admission_mut()
            .record(subscribed.receipt_id.clone(), 1);
        let mut runtime = crate::AgentRuntimeState::new(&root.id);
        runtime.status = crate::AgentStatusState::Idle;
        root.agent_runtime_state = Some(runtime);
        let mut receipt = Message::tool_result("launch", "queued");
        receipt.metadata = Some(serde_json::json!({
            "tool_name":"SubAgent", (SupervisedChildWait::JOIN): {
                "run_id": fence(1).run_id, "admitted_through": 1,
                "targets":["worker"], "registered_at":Utc::now()
            }
        }));
        root.add_message(receipt);
        let finalize = |s: &Session| {
            let mut facts = reserved.clone();
            facts
                .finalize_from_main(&fence(1), SupervisedRootOutcomeResult::Completed, s)
                .unwrap();
            serde_json::from_slice::<SupervisedRootOutcomes>(&serde_json::to_vec(&facts).unwrap())
                .unwrap()
        };
        let mut ledger = finalize(&root);
        assert!(ledger.facts[0].child_wait.is_some());
        assert!(!ledger
            .reserve_child_wait_resume(&fence(2), &root, &child_event("stray"), 2)
            .unwrap());
        assert!(ledger
            .reserve_child_wait_resume(&fence(2), &root, &child_event("worker"), 2)
            .unwrap());
        assert_eq!(
            ledger.material_inputs(&ledger.facts[1]).next(),
            Some(&subscribed)
        );
        root.messages.last_mut().unwrap().metadata.as_mut().unwrap()[SupervisedChildWait::JOIN]
            ["run_id"] = "older".into();
        assert!(finalize(&root).facts[0].child_wait.is_none());
    }

    #[test]
    fn wait_all_accepts_a_fenced_launch_that_finished_before_registration() {
        let (mut root, mut outcomes, subscribed) = managed_root();
        root.session_inbox_admission_mut()
            .record(subscribed.receipt_id.clone(), 1);
        let mut trigger = Message::user("review each fixture");
        trigger.id = subscribed.receipt_id.to_string();
        root.add_message(trigger);
        let mut launch = Message::tool_result(
            "launch",
            r#"{"actor_id":"early","observed_status":"running_in_background"}"#,
        );
        launch.metadata = Some(serde_json::json!({"tool_name":"SubAgent"}));
        root.add_message(launch);
        let mut early = child_event("early");
        let mut wait = Message::tool_result("call", r#"{"status":"waiting"}"#);
        wait.metadata = Some(serde_json::json!({"tool_name":"SubAgent","subagent_wait_all":true}));
        root.add_message(wait);
        park(&mut root, &mut outcomes, 1);
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(2), &root, &early, 2)
            .unwrap());
        early.correlation_id = Some("child_completion_after_run:run-1".to_owned());
        let mut unrelated = root.clone();
        unrelated.messages.remove(1);
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(2), &unrelated, &early, 2)
            .unwrap());
        let mut targeted = root.clone();
        targeted
            .messages
            .last_mut()
            .unwrap()
            .metadata
            .as_mut()
            .unwrap()["subagent_wait_all"] = false.into();
        assert!(!outcomes
            .reserve_child_wait_resume(&fence(2), &targeted, &early, 2)
            .unwrap());
        assert!(outcomes
            .reserve_child_wait_resume(&fence(2), &root, &early, 2)
            .unwrap());
    }

    #[test]
    fn child_result_closure_requires_the_coordinator_and_exact_owned_receipt() {
        let (mut root, mut outcomes, _) = managed_root();
        // Model a resumed run so only the child outcome needs a new admission.
        root.session_inbox_admission_mut().last_admitted_sequence = 1;
        park(&mut root, &mut outcomes, 1);
        let event = child_event("worker");
        let owner = fence(2);
        assert!(outcomes
            .reserve_child_wait_resume(&owner, &root, &event, 2)
            .unwrap());
        outcomes
            .record_input(&owner, input(event.id.as_str(), 2))
            .unwrap();
        outcomes
            .finalize(&owner, SupervisedRootOutcomeResult::Failed)
            .unwrap();
        root.runtime_metadata
            .get_or_insert_with(Default::default)
            .supervised_root_outcomes = Some(outcomes.clone());
        root.add_message(event.to_provider_message().unwrap());
        assert!(outcomes.finalized_for_fence(&root, &owner).is_err());
        root.session_inbox_admission_mut()
            .record(event.id.clone(), 2);
        assert_eq!(
            outcomes.finalized_for_fence(&root, &owner),
            Ok(Some(SupervisedRootOutcomeResult::Failed))
        );
        let mut altered = event.clone();
        altered.source = SessionMessageSource::Runtime {
            subsystem: "other".into(),
        };
        root.messages = vec![altered.to_provider_message().unwrap()];
        assert!(outcomes.finalized_for_fence(&root, &owner).is_err());
        let mut altered = event.to_provider_message().unwrap();
        altered.content.push_str(" forged");
        root.messages = vec![altered];
        assert!(outcomes.finalized_for_fence(&root, &owner).is_err());
    }

    #[test]
    fn background_exec_resume_binds_the_latest_wait_and_its_original_run() {
        let (mut root, mut outcomes, subscribed) = managed_root();
        outcomes
            .finalize(&fence(1), SupervisedRootOutcomeResult::Suspended)
            .unwrap();
        root.session_inbox_admission_mut().last_admitted_sequence = 1;

        let data = serde_json::json!({
            "session_id":root.id, "exec_session_id":"exec-1", "status":"completed", "exit_code":0,
        });
        let completion = SessionMessageEnvelope::runtime_instruction(
            SessionMessageId::stable("background_exec_completion", &data),
            "background_exec".into(),
            root.id.clone(),
            crate::SessionRuntimeInstruction {
                instruction: "background_exec_completed".into(),
                content: None,
                data: Some(data),
                provider_message: None,
            },
            Utc::now(),
            Some("exec-1".into()),
        );
        let mut wait = Message::assistant("Waiting on command.", None);
        for (handle, run) in [("other-exec", "run-1"), ("exec-1", "other-run")] {
            wait.metadata = Some(serde_json::json!({
                "runtime_kind":"background_exec_wait", "source":"runtime",
                "exec_session_id":handle, "run_id":run,
            }));
            root.messages = vec![wait.clone()];
            assert!(!outcomes
                .reserve_background_exec_resume(&fence(2), &root, &completion, 2)
                .unwrap());
        }

        let metadata = wait.metadata.as_mut().unwrap();
        metadata.as_object_mut().unwrap().remove("run_id");
        root.messages = vec![wait.clone()];
        assert!(!outcomes
            .reserve_background_exec_resume(&fence(3), &root, &completion, 2)
            .unwrap());
        let mut legacy = outcomes.clone();
        assert!(legacy
            .reserve_background_exec_resume(&fence(2), &root, &completion, 2)
            .unwrap());

        wait.metadata.as_mut().unwrap()["run_id"] = serde_json::json!("run-1");
        root.messages = vec![wait];
        assert!(!outcomes
            .reserve_background_exec_resume(&fence(2), &root, &completion, 1)
            .unwrap());
        root.messages
            .push(Message::user("I am taking over this Session."));
        assert!(!outcomes
            .reserve_background_exec_resume(&fence(3), &root, &completion, 2)
            .unwrap());
        root.messages.pop();
        assert!(outcomes
            .reserve_background_exec_resume(&fence(3), &root, &completion, 2)
            .unwrap());
        let continuation = outcomes.facts.last().unwrap();
        assert_eq!(continuation.resumed_from, Some(1));
        assert_eq!(
            outcomes.material_inputs(continuation).collect::<Vec<_>>(),
            vec![&subscribed]
        );

        let owner = fence(3);
        outcomes
            .record_input(&owner, input(completion.id.as_str(), 2))
            .unwrap();
        outcomes
            .finalize(&owner, SupervisedRootOutcomeResult::Completed)
            .unwrap();
        root.session_inbox_admission_mut()
            .record(completion.id.clone(), 2);
        root.add_message(completion.to_provider_message().unwrap());
        root.runtime_metadata
            .get_or_insert_with(Default::default)
            .supervised_root_outcomes = Some(outcomes.clone());

        assert_eq!(
            outcomes.finalized_for_fence(&root, &owner),
            Ok(Some(SupervisedRootOutcomeResult::Completed))
        );

        let mut wrong_receipt = root.clone();
        let cursor = wrong_receipt.session_inbox_admission_mut();
        *cursor = Default::default();
        cursor.record(completion.id.clone(), 3);
        assert!(outcomes
            .finalized_for_fence(&wrong_receipt, &owner)
            .is_err());

        let mut wrong_origin = completion.clone();
        wrong_origin.source = SessionMessageSource::Runtime {
            subsystem: "other-runtime".into(),
        };
        let mut wrong_handle = completion.clone();
        wrong_handle.correlation_id = Some("other-exec".into());
        for invalid_completion in [wrong_origin, wrong_handle] {
            *root.messages.last_mut().unwrap() = invalid_completion.to_provider_message().unwrap();
            assert!(outcomes.finalized_for_fence(&root, &owner).is_err());
        }
    }

    #[test]
    fn approval_resume_keeps_the_original_receipt_across_runs() {
        use SupervisedRootOutcomeResult::Suspended;

        let root = Session::new("test-root", "model");
        let target = SupervisorCurrentUserTarget::capture(&root).unwrap();
        let supervisor = SupervisorReference {
            session_id: crate::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let operation_id = SessionMessageId::parse("permission-resume-operation").unwrap();
        let receipt_id =
            crate::supervisor_current_user_message_id(&supervisor, &target, operation_id.as_str());
        let admitted = SupervisedRootOutcomeInput {
            receipt_id: receipt_id.clone(),
            generation: 1,
            supervisor_origin: Some(SupervisedRootOutcomeInputOrigin::CurrentUser {
                supervisor,
                supervisor_created_at: Utc::now(),
                caller: None,
                requires_host_scope: None,
                notify_on_material_event: true,
                target,
                operation_id,
            }),
        };
        let mut outcomes = SupervisedRootOutcomes::new(&root.id, root.created_at).unwrap();
        outcomes.reserve(&fence(1), None).unwrap();
        outcomes.record_input(&fence(1), admitted.clone()).unwrap();
        let mut question = occurrence("one");
        question.permission_generation = Some("permission-1".into());

        let mut legacy = outcomes.clone();
        legacy.finalize(&fence(1), Suspended).unwrap();
        legacy
            .reserve_permission_resume(&fence(3), None, &question)
            .unwrap();
        assert_eq!(legacy.facts.len(), 1);
        legacy
            .reserve_permission_resume(&fence(2), None, &question)
            .unwrap();
        assert_eq!(legacy.facts[1].resumed_from, Some(1));

        outcomes.record_question(&fence(1), &question).unwrap();
        outcomes.finalize(&fence(1), Suspended).unwrap();
        let wrong = ResponseOccurrence {
            permission_generation: Some("wrong".into()),
            ..question.clone()
        };
        outcomes
            .reserve_permission_resume(&fence(3), None, &wrong)
            .unwrap();
        outcomes
            .reserve_permission_resume(&fence(3), Some(&"a".repeat(64)), &question)
            .unwrap();
        assert_eq!(outcomes.facts.len(), 1);

        outcomes
            .reserve_permission_resume(&fence(3), None, &question)
            .unwrap();
        let mut recovered = outcomes.clone();
        assert!(recovered
            .recover_permission_resume(&fence(4), None, &wrong)
            .is_err());
        recovered
            .recover_permission_resume(&fence(4), None, &question)
            .unwrap();
        assert_eq!(recovered.facts[1].resumed_from, Some(1));
        assert_eq!(recovered.facts[1].run_id, fence(4).run_id);
        assert_eq!(
            recovered
                .material_inputs(&recovered.facts[1])
                .collect::<Vec<_>>(),
            vec![&admitted]
        );
        let mut next_question = occurrence("two");
        next_question.permission_generation = Some("permission-2".into());
        outcomes.record_question(&fence(3), &next_question).unwrap();
        outcomes.finalize(&fence(3), Suspended).unwrap();
        outcomes
            .reserve_permission_resume(&fence(4), None, &next_question)
            .unwrap();
        let resumed = &outcomes.facts[2];
        assert_eq!(resumed.resumed_from, Some(2));
        assert!(resumed.inputs.is_empty());
        assert_eq!(
            outcomes.material_inputs(resumed).collect::<Vec<_>>(),
            vec![&admitted]
        );
        assert_ne!(
            outcomes.material_hint_for(resumed),
            outcomes.material_hint_for(&outcomes.facts[1])
        );
        let receipt = SessionInboxReceipt {
            id: receipt_id,
            generation: 1,
        };
        assert_eq!(
            outcomes.unique_input_run(&receipt),
            Some((&outcomes.facts[0], &admitted))
        );

        let mut long = outcomes.clone();
        for attempt in 5..=(MAX_SUPERVISED_ROOT_OUTCOMES as u64 + 5) {
            let mut question = occurrence(&attempt.to_string());
            question.permission_generation = Some(format!("permission-{attempt}"));
            long.record_question(&fence(attempt - 1), &question)
                .unwrap();
            long.finalize(&fence(attempt - 1), Suspended).unwrap();
            long.reserve_permission_resume(&fence(attempt), None, &question)
                .unwrap();
        }
        assert!(long.facts.len() > MAX_SUPERVISED_ROOT_OUTCOMES);
        assert_eq!(
            long.material_inputs(long.facts.last().unwrap())
                .collect::<Vec<_>>(),
            vec![&admitted]
        );

        outcomes.finalize(&fence(4), Suspended).unwrap();
        outcomes.reserve(&fence(5), None).unwrap();
        assert!(outcomes
            .material_inputs(&outcomes.facts[3])
            .next()
            .is_none());
    }

    #[test]
    fn final_message_proof_is_run_scoped_and_cannot_backfill_a_legacy_completion() {
        use SupervisedRootOutcomeResult::{Completed, Failed};

        let mut main = Session::new("test-root", "synthetic-model");
        let target = SupervisorCurrentUserTarget::capture(&main).unwrap();
        let supervisor = SupervisorReference {
            session_id: crate::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let operation_id = SessionMessageId::parse("exact-output-operation").unwrap();
        let receipt =
            crate::supervisor_current_user_message_id(&supervisor, &target, operation_id.as_str());
        let admitted = SupervisedRootOutcomeInput {
            receipt_id: receipt.clone(),
            generation: 1,
            supervisor_origin: Some(SupervisedRootOutcomeInputOrigin::CurrentUser {
                supervisor,
                supervisor_created_at: Utc::now(),
                caller: None,
                requires_host_scope: None,
                notify_on_material_event: false,
                target,
                operation_id,
            }),
        };
        let mut user = Message::user("one owned input");
        user.id = receipt.to_string();
        let answer = Message::assistant("verified answer", None);
        let reference = RootFinalMessageReference::capture(&answer).unwrap();
        main.messages = vec![user.clone(), answer.clone()];
        let owner = fence(1);
        let mut pending = SupervisedRootOutcomes::new(&main.id, main.created_at).unwrap();
        pending.reserve(&owner, None).unwrap();
        pending.record_input(&owner, admitted.clone()).unwrap();
        main.root_final_message_candidate = Some(Box::new(RootFinalMessageCandidate {
            run_id: owner.run_id.clone(),
            message: reference.clone(),
        }));

        let mut exact = pending.clone();
        assert!(exact.finalize_from_main(&owner, Completed, &main).unwrap());
        assert_eq!(
            exact.facts[0].verified_final_message(&main),
            Some(&reference)
        );
        let encoded = serde_json::to_vec(&exact).unwrap();
        let reopened: SupervisedRootOutcomes = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(reopened, exact);
        let durable_main: Session =
            serde_json::from_value(serde_json::to_value(&main).unwrap()).unwrap();
        assert!(durable_main.root_final_message_candidate.is_none());

        let mut changed = main.clone();
        changed.messages[1].content.push('!');
        assert_eq!(reopened.facts[0].verified_final_message(&changed), None);
        let mut archived = durable_main;
        archived.messages[1].compressed = true;
        archived.messages[1].compressed_by_event_id = Some("later-compaction".into());
        archived.messages[1].compression_level = 1;
        assert!(RootFinalMessageReference::capture(&archived.messages[1]).is_none());
        assert_eq!(
            reopened.facts[0].verified_final_message(&archived),
            Some(&reference)
        );
        archived.messages[1].content.push('!');
        assert_eq!(reopened.facts[0].verified_final_message(&archived), None);
        let mut reversed = main.clone();
        reversed.messages.swap(0, 1);
        let mut duplicate = main.clone();
        duplicate.messages.push(answer);
        let mut stale = main.clone();
        stale.root_final_message_candidate.as_mut().unwrap().run_id = "different-run".into();
        for (candidate, status) in [
            (changed, Completed),
            (reversed, Completed),
            (duplicate, Completed),
            (stale, Completed),
            (main.clone(), Failed),
        ] {
            let mut observed = pending.clone();
            observed
                .finalize_from_main(&owner, status, &candidate)
                .unwrap();
            assert!(observed.facts[0].final_message.is_none());
        }
        let mut tool = Message::assistant("tool progress", None);
        tool.phase = Some(MessagePhase::Commentary);
        assert!(RootFinalMessageReference::capture(&tool).is_none());
        assert!(RootFinalMessageReference::capture(&Message::assistant("", None)).is_none());
        assert!(
            RootFinalMessageReference::capture(&Message::tool_result("call", "value")).is_none()
        );

        let mut full_legacy_pending = pending.clone();
        for question in 0..MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS {
            full_legacy_pending
                .record_question(&owner, &occurrence(&question.to_string()))
                .unwrap();
        }
        let current_bytes = serde_json::to_vec(&full_legacy_pending).unwrap().len();
        let padding =
            MAX_SUPERVISED_ROOT_OUTCOMES_BYTES - OUTCOME_TERMINAL_HEADROOM - current_bytes;
        let mut wide_owner = owner.clone();
        wide_owner.activation_id.push_str(&"x".repeat(padding));
        full_legacy_pending.facts[0].activation_id = wide_owner.activation_id.clone();
        full_legacy_pending.validate().unwrap();
        assert!(full_legacy_pending
            .validate_with_terminal_headroom(true)
            .is_err());
        full_legacy_pending
            .finalize_from_main(&wide_owner, Completed, &main)
            .unwrap();
        assert_eq!(full_legacy_pending.facts[0].result, Some(Completed));
        assert!(full_legacy_pending.facts[0].final_message.is_none());

        pending.finalize(&owner, Completed).unwrap();
        let legacy = serde_json::to_value(pending).unwrap();
        assert!(legacy["facts"][0].get("final_message").is_none());
        let mut legacy: SupervisedRootOutcomes = serde_json::from_value(legacy).unwrap();
        assert!(!legacy.finalize_from_main(&owner, Completed, &main).unwrap());
        assert!(legacy.facts[0].final_message.is_none());

        // Reusing the input receipt in a successor cannot reuse a sealed result.
        let next = fence(2);
        exact.reserve(&next, None).unwrap();
        exact.record_input(&next, admitted).unwrap();
        main.root_final_message_candidate.as_mut().unwrap().run_id = next.run_id.clone();
        exact.finalize_from_main(&next, Completed, &main).unwrap();
        assert_eq!(
            exact.facts[0].verified_final_message(&main),
            Some(&reference)
        );
        assert!(exact.facts[1].final_message.is_none());
    }

    #[test]
    fn outcome_facts_keep_same_status_runs_and_exact_receipt_retries_distinct() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let first = fence(1);
        let second = fence(3); // Actor attempts need not be contiguous.
        assert_eq!(
            facts.reserve(&first, None).unwrap(),
            SupervisedRootOutcomeReservation::New(1)
        );
        assert!(facts.record_input(&first, input("receipt-1", 1)).unwrap());
        assert!(!facts.record_input(&first, input("receipt-1", 1)).unwrap());
        assert!(facts
            .finalize(&first, SupervisedRootOutcomeResult::Completed)
            .unwrap());
        assert_eq!(
            facts.reserve(&second, None).unwrap(),
            SupervisedRootOutcomeReservation::New(2)
        );
        assert!(facts.record_input(&second, input("receipt-2", 2)).unwrap());
        assert!(facts
            .finalize(&second, SupervisedRootOutcomeResult::Completed)
            .unwrap());
        assert!(!facts
            .finalize(&first, SupervisedRootOutcomeResult::Completed)
            .unwrap());
        assert!(!facts.record_input(&first, input("receipt-1", 1)).unwrap());
        assert_eq!(facts.facts[0].run_id, "run-1");
        assert_eq!(facts.facts[1].run_id, "run-3");
        let saved = serde_json::to_vec(&facts).unwrap();
        let reopened: SupervisedRootOutcomes = serde_json::from_slice(&saved).unwrap();
        reopened.validate().unwrap();
        assert_eq!(reopened, facts);
    }

    #[test]
    fn outcome_capacity_and_unresolved_owner_never_evict_committed_facts() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let first = fence(1);
        facts.reserve(&first, None).unwrap();
        let before = facts.clone();
        assert!(facts.reserve(&fence(2), None).is_err());
        assert_eq!(facts, before);
        assert_eq!(
            facts
                .recover_predecessor_and_reserve(&fence(2), None)
                .unwrap(),
            SupervisedRootOutcomeReservation::New(2)
        );
        facts
            .finalize(&fence(2), SupervisedRootOutcomeResult::Completed)
            .unwrap();
        for attempt in 3..=MAX_SUPERVISED_ROOT_OUTCOMES as u64 {
            let current = fence(attempt);
            facts.reserve(&current, None).unwrap();
            facts
                .finalize(&current, SupervisedRootOutcomeResult::Completed)
                .unwrap();
        }
        let before = facts.clone();
        assert!(facts
            .reserve(&fence(MAX_SUPERVISED_ROOT_OUTCOMES as u64 + 1), None)
            .is_err());
        assert_eq!(
            facts.reserve(&first, None).unwrap(),
            SupervisedRootOutcomeReservation::Existing {
                sequence: 1,
                finalized: true
            }
        );
        assert_eq!(facts, before);
        let mut pending_full = facts.clone();
        pending_full.facts.last_mut().unwrap().result = None;
        pending_full.validate().unwrap();
        let before = pending_full.clone();
        assert!(pending_full
            .recover_predecessor_and_reserve(&fence(MAX_SUPERVISED_ROOT_OUTCOMES as u64 + 1), None)
            .is_err());
        assert_eq!(pending_full, before);
    }

    #[test]
    fn outcome_input_limit_and_conflicting_replay_preserve_reservation() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let current = fence(1);
        facts.reserve(&current, None).unwrap();
        for generation in 1..=MAX_SUPERVISED_ROOT_OUTCOME_INPUTS as u64 {
            facts
                .record_input(
                    &current,
                    input(&format!("receipt-{generation}"), generation),
                )
                .unwrap();
        }
        let before = facts.clone();
        assert!(facts.record_input(&current, input("extra", 999)).is_err());
        assert!(facts
            .record_input(&current, input("receipt-1", 999))
            .is_err());
        assert_eq!(facts, before);
        let question = occurrence("a");
        assert!(facts.record_question(&current, &question).unwrap());
        assert!(!facts.record_question(&current, &question).unwrap());
        assert!(facts
            .finalize(&current, SupervisedRootOutcomeResult::Failed)
            .unwrap());
        assert_eq!(
            facts.facts[0].questions,
            vec![SupervisedRootOutcomeQuestion {
                question_id_sha256: supervised_root_question_occurrence_digest(&question),
                admitted_input_count: MAX_SUPERVISED_ROOT_OUTCOME_INPUTS,
            }]
        );
        assert!(facts.record_question(&current, &occurrence("b")).is_err());
        assert!(facts
            .finalize(&current, SupervisedRootOutcomeResult::Completed)
            .is_err());
    }

    #[test]
    fn outcome_wrong_root_or_duplicate_run_fails_closed() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let current = fence(1);
        facts.reserve(&current, None).unwrap();
        facts
            .finalize(&current, SupervisedRootOutcomeResult::Failed)
            .unwrap();
        let mut wrong_root = current.clone();
        wrong_root.actor_id = "other-root".into();
        assert!(facts
            .finalize(&wrong_root, SupervisedRootOutcomeResult::Failed)
            .is_err());
        let mut forged = facts.clone();
        let mut duplicate = forged.facts[0].clone();
        duplicate.sequence = 2;
        duplicate.attempt = 2;
        forged.facts.push(duplicate);
        assert!(forged.validate().is_err());
    }

    #[test]
    fn outcome_keeps_actor_run_ids_without_the_inbox_wire_restriction() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let mut first = fence(1);
        first.run_id = "run with 空格".into();
        facts.reserve(&first, None).unwrap();
        facts
            .finalize(&first, SupervisedRootOutcomeResult::Completed)
            .unwrap();

        let mut second = fence(2);
        second.run_id = "r".repeat(129);
        facts.reserve(&second, None).unwrap();
        facts
            .finalize(&second, SupervisedRootOutcomeResult::Completed)
            .unwrap();
        let restored: SupervisedRootOutcomes =
            serde_json::from_slice(&serde_json::to_vec(&facts).unwrap()).unwrap();
        restored.validate().unwrap();
        assert_eq!(restored.facts[0].run_id, first.run_id);
        assert_eq!(restored.facts[1].run_id, second.run_id);

        let mut empty = fence(3);
        empty.run_id = " \t\n".into();
        let before = facts.clone();
        assert!(facts.reserve(&empty, None).is_err());
        assert_eq!(facts, before);

        // The ledger's total serialized limit still applies. Production must
        // check that capacity before any provider or tool side effect.
        let mut oversized = fence(3);
        oversized.run_id = "r".repeat(MAX_SUPERVISED_ROOT_OUTCOMES_BYTES + 1);
        assert!(facts.reserve(&oversized, None).is_err());
        assert_eq!(facts, before);
    }

    #[test]
    fn outcome_receipt_recovery_preserves_exact_global_generation() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let first = fence(1);
        let receipt = SessionInboxReceipt {
            id: SessionMessageId::parse("receipt-1").unwrap(),
            generation: 1,
        };
        facts.reserve(&first, None).unwrap();
        facts.record_input(&first, input("receipt-1", 1)).unwrap();
        assert_eq!(
            facts.unique_input_run(&receipt).unwrap().0.run_id,
            first.run_id
        );
        let second = fence(2);
        assert_eq!(
            facts
                .recover_predecessor_and_reserve(&second, None)
                .unwrap(),
            SupervisedRootOutcomeReservation::New(2)
        );
        // A successor can encounter the exact receipt after an uncertain ACK.
        facts.record_input(&second, input("receipt-1", 1)).unwrap();
        assert!(facts.unique_input_run(&receipt).is_none());
        let before = facts.clone();
        assert!(facts
            .record_input(&second, input("receipt-other", 1))
            .is_err());
        assert!(facts.record_input(&second, input("receipt-1", 2)).is_err());
        assert_eq!(facts, before);
        let mut gap = facts.clone();
        gap.facts[1].sequence = 3;
        assert!(gap.validate().is_err());
        let mut epoch_regression = facts.clone();
        epoch_regression.facts[1].lease_epoch = 1;
        assert!(epoch_regression.validate().is_err());
    }

    #[test]
    fn unrelated_live_successor_marks_only_lost_predecessor_unknown() {
        let mut outcomes = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let first = fence(1);
        outcomes.reserve(&first, None).unwrap();
        let before = outcomes.clone();
        assert!(outcomes.mark_predecessor_interrupted(&first, None).is_err());
        assert!(outcomes
            .mark_predecessor_interrupted(&fence(2), Some(&"a".repeat(64)))
            .is_err());
        assert_eq!(outcomes, before);

        let successor = fence(2);
        assert!(outcomes
            .mark_predecessor_interrupted(&successor, None)
            .unwrap());
        assert!(!outcomes
            .mark_predecessor_interrupted(&successor, None)
            .unwrap());
        assert_eq!(outcomes.facts.len(), 1);
        assert_eq!(outcomes.facts[0].run_id, first.run_id);
        assert_eq!(
            outcomes.facts[0].result,
            Some(SupervisedRootOutcomeResult::InterruptedUnknown)
        );
    }

    #[test]
    fn recorded_supervisor_origin_is_lifetime_bound_and_cannot_be_retroactively_upgraded() {
        let mut session = Session::new("test-root", "synthetic-model");
        let supervisor = SupervisorReference {
            session_id: crate::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let target = SupervisorCurrentUserTarget::capture(&session).unwrap();
        let operation = SessionMessageId::parse("operation-1").unwrap();
        let receipt =
            crate::supervisor_current_user_message_id(&supervisor, &target, operation.as_str());
        let origin = SupervisedRootOutcomeInputOrigin::CurrentUser {
            supervisor: supervisor.clone(),
            supervisor_created_at: Utc::now(),
            caller: None,
            requires_host_scope: None,
            notify_on_material_event: false,
            target: target.clone(),
            operation_id: operation.clone(),
        };
        assert!(!origin.permits_scope_replay(false));
        assert!(!origin.permits_scope_replay(true));
        let mut finite = origin.clone();
        if let SupervisedRootOutcomeInputOrigin::CurrentUser {
            requires_host_scope,
            ..
        } = &mut finite
        {
            *requires_host_scope = Some(true);
        }
        assert!(!finite.permits_scope_replay(false));
        assert!(finite.permits_scope_replay(true));
        let mut default_current_user = finite.clone();
        if let SupervisedRootOutcomeInputOrigin::CurrentUser {
            requires_host_scope,
            ..
        } = &mut default_current_user
        {
            *requires_host_scope = Some(false);
        }
        assert!(default_current_user.permits_scope_replay(false));
        assert!(default_current_user.permits_scope_replay(true));
        assert!(origin.same_operation(&finite));
        assert!(finite.same_operation(&default_current_user));
        let encoded = serde_json::to_value(&origin).unwrap();
        assert!(encoded.get("notify_on_material_event").is_none());
        let decoded: SupervisedRootOutcomeInputOrigin = serde_json::from_value(encoded).unwrap();
        assert!(!decoded.material_notifications_requested());
        let mut notifying = origin.clone();
        if let SupervisedRootOutcomeInputOrigin::CurrentUser {
            notify_on_material_event,
            ..
        } = &mut notifying
        {
            *notify_on_material_event = true;
        }
        assert!(notifying.material_notifications_requested());
        assert!(!origin.same_operation(&notifying));
        let owned_input = SupervisedRootOutcomeInput {
            receipt_id: receipt.clone(),
            generation: 1,
            supervisor_origin: Some(origin.clone()),
        };
        let owner = fence(1);
        let mut facts = SupervisedRootOutcomes::new(&session.id, session.created_at).unwrap();
        facts.reserve(&owner, None).unwrap();
        facts.record_input(&owner, owned_input.clone()).unwrap();

        let mut envelope = SessionMessageEnvelope::user_input(&session.id, "instruction");
        envelope.id = receipt.clone();
        envelope.source = crate::SessionMessageSource::Session {
            session_id: supervisor.session_id.clone(),
        };
        envelope.kind = SessionMessageKind::PeerMessage;
        envelope.correlation_id = Some(operation.to_string());
        let intent =
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait)
                .with_supervised_root_origin(origin.clone())
                .unwrap();
        let mut message = envelope.to_provider_message().unwrap();
        message
            .metadata
            .get_or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .unwrap()
            .insert(
                OWNED_INPUT_CHECKPOINT_KEY.into(),
                serde_json::json!({
                    "version":1,
                    "envelope_id":receipt.as_str(),
                    "target_session_id":session.id,
                    "session_created_at":session.created_at,
                    "generation":1,
                    "activation_intent":intent,
                    "activation_policy":SessionActivationPolicy::RespectSpecificWait,
                }),
            );
        session.add_message(message);
        session
            .runtime_metadata
            .get_or_insert_with(Default::default)
            .supervised_root_outcomes = Some(facts.clone());
        let projected = facts.project_inputs_from_main(&session, 1).unwrap();
        assert_eq!(
            projected[0].recorded_supervisor_operation_id,
            Some(operation)
        );
        let mut no_checkpoint = session.clone();
        no_checkpoint.messages[0]
            .metadata
            .as_mut()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove(OWNED_INPUT_CHECKPOINT_KEY);
        assert!(facts.project_inputs_from_main(&no_checkpoint, 1).is_err());
        let mut changed_checkpoint = session.clone();
        let mut changed_origin = origin.clone();
        if let SupervisedRootOutcomeInputOrigin::CurrentUser {
            supervisor_created_at,
            ..
        } = &mut changed_origin
        {
            *supervisor_created_at += chrono::Duration::seconds(1);
        }
        let changed_intent =
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait)
                .with_supervised_root_origin(changed_origin)
                .unwrap();
        changed_checkpoint.messages[0].metadata.as_mut().unwrap()[OWNED_INPUT_CHECKPOINT_KEY]
            ["activation_intent"] = serde_json::to_value(changed_intent).unwrap();
        assert!(facts
            .project_inputs_from_main(&changed_checkpoint, 1)
            .is_err());
        let mut wrong_sender = session.clone();
        envelope.source = crate::SessionMessageSource::Session {
            session_id: "other-session".into(),
        };
        let checkpoint =
            wrong_sender.messages[0].metadata.as_ref().unwrap()[OWNED_INPUT_CHECKPOINT_KEY].clone();
        let mut replacement = envelope.to_provider_message().unwrap();
        replacement
            .metadata
            .as_mut()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert(OWNED_INPUT_CHECKPOINT_KEY.into(), checkpoint);
        wrong_sender.messages[0] = replacement;
        assert!(facts.project_inputs_from_main(&wrong_sender, 1).is_err());

        let mut wrong_birth = facts.clone();
        if let Some(SupervisedRootOutcomeInputOrigin::CurrentUser { target, .. }) =
            &mut wrong_birth.facts[0].inputs[0].supervisor_origin
        {
            target.created_at += chrono::Duration::seconds(1);
        }
        assert!(wrong_birth.validate().is_err());

        let mut unknown = SupervisedRootOutcomes::new(&session.id, session.created_at).unwrap();
        unknown.reserve(&owner, None).unwrap();
        let mut unproven = owned_input.clone();
        unproven.supervisor_origin = None;
        unknown.record_input(&owner, unproven).unwrap();
        let before = unknown.clone();
        assert!(unknown.record_input(&owner, owned_input.clone()).is_err());
        assert_eq!(
            unknown, before,
            "a retry must not manufacture historical authority"
        );
        unknown
            .finalize(&owner, SupervisedRootOutcomeResult::Completed)
            .unwrap();
        let successor = fence(2);
        let mut changed_reset = unknown.clone();
        changed_reset
            .reserve(&successor, Some(&"a".repeat(64)))
            .unwrap();
        let before_reset = changed_reset.clone();
        assert!(changed_reset
            .record_input(&successor, owned_input.clone())
            .is_err());
        assert_eq!(
            changed_reset, before_reset,
            "reset must not upgrade an old receipt"
        );
        unknown.reserve(&successor, None).unwrap();
        let before = unknown.clone();
        assert!(unknown.record_input(&successor, owned_input).is_err());
        assert_eq!(
            unknown, before,
            "a successor must not upgrade an old receipt either"
        );
    }

    #[test]
    fn legacy_origin_shape_rejects_a_different_target_birth() {
        let birth = Utc::now();
        let supervisor = SupervisorReference {
            session_id: crate::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let operation = SessionMessageId::parse("operation-legacy").unwrap();
        let receipt =
            crate::supervisor_followup_message_id(&supervisor, "test-root", operation.as_str());
        let mut facts = SupervisedRootOutcomes::new("test-root", birth).unwrap();
        let owner = fence(1);
        facts.reserve(&owner, None).unwrap();
        facts
            .record_input(
                &owner,
                SupervisedRootOutcomeInput {
                    receipt_id: receipt,
                    generation: 1,
                    supervisor_origin: Some(
                        SupervisedRootOutcomeInputOrigin::LegacyOrCreatedRoot {
                            supervisor,
                            supervisor_created_at: birth,
                            caller: None,
                            requires_host_scope: None,
                            notification_target: None,
                            structured_handoff: false,
                            handoff_format: None,
                            target_created_at: birth,
                            operation_id: operation,
                        },
                    ),
                },
            )
            .unwrap();
        let mut recreated = facts.clone();
        if let Some(SupervisedRootOutcomeInputOrigin::LegacyOrCreatedRoot {
            target_created_at,
            ..
        }) = &mut recreated.facts[0].inputs[0].supervisor_origin
        {
            *target_created_at += chrono::Duration::seconds(1);
        }
        assert!(recreated.validate().is_err());
    }

    #[test]
    fn outcome_question_and_terminal_fact_are_independent_and_bounded() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let current = fence(1);
        facts.reserve(&current, None).unwrap();
        for index in 0..MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS {
            assert!(facts
                .record_question(&current, &occurrence(&index.to_string()))
                .unwrap());
        }
        let before = facts.clone();
        assert!(facts
            .record_question(&current, &occurrence("extra"))
            .is_err());
        assert_eq!(facts, before);
        facts
            .finalize(&current, SupervisedRootOutcomeResult::Cancelled)
            .unwrap();
        assert_eq!(
            facts.facts[0].questions.len(),
            MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS
        );
        assert_eq!(
            facts.facts[0].result,
            Some(SupervisedRootOutcomeResult::Cancelled)
        );
        assert!(!facts.record_question(&current, &occurrence("0")).unwrap());
    }

    #[test]
    fn outcome_questions_retain_the_input_prefix_at_their_own_boundary() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let current = fence(1);
        facts.reserve(&current, None).unwrap();
        facts.record_input(&current, input("receipt-1", 1)).unwrap();
        let first = ResponseOccurrence {
            tool_call_id: "reused".into(),
            tool_result_message_id: "result-first".into(),
            permission_generation: None,
        };
        let second = ResponseOccurrence {
            tool_call_id: "reused".into(),
            tool_result_message_id: "result-second".into(),
            permission_generation: None,
        };
        facts.record_question(&current, &first).unwrap();
        facts.record_input(&current, input("receipt-2", 2)).unwrap();
        facts.record_question(&current, &second).unwrap();
        assert!(!facts.record_question(&current, &first).unwrap());
        assert_ne!(
            facts.facts[0].questions[0].question_id_sha256,
            facts.facts[0].questions[1].question_id_sha256
        );
        let mut new_permission_generation = first.clone();
        new_permission_generation.permission_generation = Some("next-generation".into());
        assert_ne!(
            supervised_root_question_occurrence_digest(&first),
            supervised_root_question_occurrence_digest(&new_permission_generation)
        );
        assert_eq!(facts.facts[0].questions[0].admitted_input_count, 1);
        assert_eq!(facts.facts[0].questions[1].admitted_input_count, 2);

        let mut beyond_inputs = facts.clone();
        beyond_inputs.facts[0].questions[1].admitted_input_count = 3;
        assert!(beyond_inputs.validate().is_err());
        let mut regressed = facts.clone();
        regressed.facts[0].questions[0].admitted_input_count = 2;
        regressed.facts[0].questions[1].admitted_input_count = 1;
        assert!(regressed.validate().is_err());
    }

    #[test]
    fn question_occurrence_hash_preserves_exact_ids_and_option_boundaries() {
        let left = ResponseOccurrence {
            tool_call_id: "ab".into(),
            tool_result_message_id: "c".into(),
            permission_generation: None,
        };
        let right = ResponseOccurrence {
            tool_call_id: "a".into(),
            tool_result_message_id: "bc".into(),
            permission_generation: None,
        };
        assert_ne!(
            supervised_root_question_occurrence_digest(&left),
            supervised_root_question_occurrence_digest(&right)
        );
        let mut empty_generation = left.clone();
        empty_generation.permission_generation = Some(String::new());
        assert_ne!(
            supervised_root_question_occurrence_digest(&left),
            supervised_root_question_occurrence_digest(&empty_generation)
        );
        let mut untrimmed = left.clone();
        untrimmed.tool_call_id = format!(" {} ", "a".repeat(300));
        assert_ne!(
            supervised_root_question_occurrence_digest(&left),
            supervised_root_question_occurrence_digest(&untrimmed)
        );
    }

    #[test]
    fn question_and_later_outcome_have_distinct_stable_event_positions() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let first_run = fence(1);
        facts.reserve(&first_run, None).unwrap();
        facts
            .record_input(&first_run, input("receipt-1", 1))
            .unwrap();
        facts
            .record_question(&first_run, &occurrence("one"))
            .unwrap();
        let first = facts.next_event_after(None).unwrap().unwrap();
        assert_eq!(first.position.run_sequence, 1);
        assert_eq!(first.position.ordinal, 1);
        assert!(facts
            .next_event_after(Some(&first.position))
            .unwrap()
            .is_none());

        facts
            .record_input(&first_run, input("receipt-2", 2))
            .unwrap();
        facts
            .record_question(&first_run, &occurrence("two"))
            .unwrap();
        assert_eq!(facts.next_event_after(None).unwrap(), Some(first.clone()));
        let second = facts
            .next_event_after(Some(&first.position))
            .unwrap()
            .unwrap();
        assert_eq!(second.position.ordinal, 2);
        assert_ne!(first.kind, second.kind);
        facts
            .finalize(&first_run, SupervisedRootOutcomeResult::Suspended)
            .unwrap();
        let stopped = facts
            .next_event_after(Some(&second.position))
            .unwrap()
            .unwrap();
        assert_eq!(stopped.position.ordinal, 3);
        assert_eq!(
            stopped.kind,
            SupervisedRootOutcomeEventKind::ActivationOutcome(
                SupervisedRootOutcomeResult::Suspended,
            )
        );

        let next_run = fence(2);
        facts.reserve(&next_run, None).unwrap();
        facts
            .finalize(&next_run, SupervisedRootOutcomeResult::Completed)
            .unwrap();
        let next = facts
            .next_event_after(Some(&stopped.position))
            .unwrap()
            .unwrap();
        assert_eq!(next.position.run_sequence, 2);
        assert_eq!(next.position.ordinal, 1);
        assert!(facts
            .next_event_after(Some(&next.position))
            .unwrap()
            .is_none());
        let missing = SupervisedRootOutcomeEventPosition {
            run_sequence: 1,
            ordinal: 4,
        };
        assert!(facts.next_event_after(Some(&missing)).is_err());
    }

    #[test]
    fn question_input_projection_never_includes_a_later_admission() {
        let mut session = Session::new("test-root", "synthetic-model");
        let first = SessionMessageEnvelope::user_input(&session.id, "first input");
        let later = SessionMessageEnvelope::user_input(&session.id, "later input");
        session.add_message(first.to_provider_message().unwrap());
        session.add_message(later.to_provider_message().unwrap());
        let mut facts = SupervisedRootOutcomes::new(&session.id, session.created_at).unwrap();
        let current = fence(1);
        facts.reserve(&current, None).unwrap();
        facts
            .record_input(
                &current,
                SupervisedRootOutcomeInput {
                    receipt_id: first.id.clone(),
                    generation: 1,
                    supervisor_origin: None,
                },
            )
            .unwrap();
        facts.record_question(&current, &occurrence("one")).unwrap();
        facts
            .record_input(
                &current,
                SupervisedRootOutcomeInput {
                    receipt_id: later.id.clone(),
                    generation: 2,
                    supervisor_origin: None,
                },
            )
            .unwrap();
        session
            .runtime_metadata
            .get_or_insert_with(Default::default)
            .supervised_root_outcomes = Some(facts.clone());

        let question = facts
            .project_question_inputs_from_main(&session, 1, 0)
            .unwrap();
        assert_eq!(question.len(), 1);
        assert_eq!(question[0].receipt_id, first.id);
        assert_eq!(
            facts.project_inputs_from_main(&session, 1).unwrap().len(),
            2
        );
        assert!(facts
            .project_question_inputs_from_main(&session, 1, 1)
            .is_err());

        session
            .messages
            .retain(|message| message.id != later.id.as_str());
        assert_eq!(
            facts
                .project_question_inputs_from_main(&session, 1, 0)
                .unwrap(),
            question
        );
        assert!(facts.project_inputs_from_main(&session, 1).is_err());
    }

    #[test]
    fn outcome_full_ledger_rejects_input_before_consuming_terminal_headroom() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let mut generation = 0_u64;
        // Construct a valid historical prefix to reach the byte boundary without
        // repeatedly serializing thousands of prior input transitions.
        for attempt in 1..=7 {
            let current = fence(attempt);
            let inputs = (0..MAX_SUPERVISED_ROOT_OUTCOME_INPUTS)
                .map(|_| {
                    generation += 1;
                    input(
                        &format!("receipt-{generation:08}{}", "x".repeat(230)),
                        generation,
                    )
                })
                .collect();
            facts.facts.push(SupervisedRootOutcomeFact {
                sequence: attempt,
                activation_id: current.activation_id,
                attempt,
                lease_epoch: current.lease_epoch,
                lease_owner_sha256: lease_owner_digest(&current.lease_owner),
                run_id: current.run_id,
                conversation_reset_sha256: None,
                resumed_from: None,
                inputs,
                questions: Vec::new(),
                result: Some(SupervisedRootOutcomeResult::Completed),
                child_wait: None,
                final_message: None,
            });
        }
        facts.validate().unwrap();
        let current = fence(8);
        facts.reserve(&current, None).unwrap();
        let mut rejected = false;
        for _ in 0..MAX_SUPERVISED_ROOT_OUTCOME_INPUTS {
            generation += 1;
            let before = facts.clone();
            if facts
                .record_input(
                    &current,
                    input(
                        &format!("receipt-{generation:08}{}", "x".repeat(230)),
                        generation,
                    ),
                )
                .is_err()
            {
                assert_eq!(facts, before);
                rejected = true;
                break;
            }
        }
        assert!(rejected, "fixture must reach the encoded byte limit");
        for index in 0..MAX_SUPERVISED_ROOT_OUTCOME_QUESTIONS {
            facts
                .record_question(&current, &occurrence(&index.to_string()))
                .unwrap();
        }
        facts
            .finalize(&current, SupervisedRootOutcomeResult::Failed)
            .unwrap();
        assert!(serde_json::to_vec(&facts).unwrap().len() <= MAX_SUPERVISED_ROOT_OUTCOMES_BYTES);
    }

    #[test]
    fn outcome_reset_projection_is_bound_to_each_reservation() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let first = fence(1);
        facts.reserve(&first, None).unwrap();
        facts.record_input(&first, input("receipt-1", 1)).unwrap();
        facts
            .finalize(&first, SupervisedRootOutcomeResult::Completed)
            .unwrap();
        let second = fence(2);
        let reset = "a".repeat(64);
        facts.reserve(&second, Some(&reset)).unwrap();
        // Conversation reset does not reset the Root Inbox's lifetime-wide
        // generation. A different receipt cannot reuse the earlier generation.
        let before = facts.clone();
        assert!(facts.record_input(&second, input("receipt-2", 1)).is_err());
        assert_eq!(facts, before);
        facts.record_input(&second, input("receipt-2", 2)).unwrap();
        let before = facts.clone();
        assert!(facts.record_input(&second, input("receipt-1", 3)).is_err());
        assert_eq!(facts, before);
        assert!(facts.reserve(&second, None).is_err());
        assert!(facts.reserve(&second, Some("invalid")).is_err());
        let saved = serde_json::to_vec(&facts).unwrap();
        let reopened: SupervisedRootOutcomes = serde_json::from_slice(&saved).unwrap();
        reopened.validate().unwrap();
        assert_eq!(reopened, facts);
    }

    #[test]
    fn interrupted_predecessor_requires_distinct_successor_and_never_invents_completion() {
        let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
        let first = fence(1);
        facts.reserve(&first, None).unwrap();
        let before = facts.clone();
        assert!(facts.recover_predecessor_and_reserve(&first, None).is_err());
        assert!(facts
            .finalize(&first, SupervisedRootOutcomeResult::InterruptedUnknown)
            .is_err());
        assert!(facts
            .recover_predecessor_and_reserve(&fence(2), Some(&"a".repeat(64)))
            .is_err());
        let mut collision = fence(2);
        collision.run_id = first.run_id.clone();
        assert!(facts
            .recover_predecessor_and_reserve(&collision, None)
            .is_err());
        collision = fence(2);
        collision.activation_id = first.activation_id.clone();
        assert!(facts
            .recover_predecessor_and_reserve(&collision, None)
            .is_err());
        assert_eq!(facts, before);
        let second = fence(2);
        assert_eq!(
            facts
                .recover_predecessor_and_reserve(&second, None)
                .unwrap(),
            SupervisedRootOutcomeReservation::New(2)
        );
        assert_eq!(
            facts.facts[0].result,
            Some(SupervisedRootOutcomeResult::InterruptedUnknown)
        );
        assert_eq!(
            facts
                .recover_predecessor_and_reserve(&second, None)
                .unwrap(),
            SupervisedRootOutcomeReservation::Existing {
                sequence: 2,
                finalized: false
            }
        );
        facts
            .finalize(&second, SupervisedRootOutcomeResult::Failed)
            .unwrap();
        assert_eq!(
            facts
                .recover_predecessor_and_reserve(&second, None)
                .unwrap(),
            SupervisedRootOutcomeReservation::Existing {
                sequence: 2,
                finalized: true
            }
        );
        let mut different_owner = second.clone();
        different_owner.lease_owner = "different-owner".into();
        assert!(facts
            .recover_predecessor_and_reserve(&different_owner, None)
            .is_err());
    }

    #[test]
    fn recovery_never_replaces_a_known_terminal_or_suspension() {
        for result in [
            SupervisedRootOutcomeResult::Completed,
            SupervisedRootOutcomeResult::Failed,
            SupervisedRootOutcomeResult::Cancelled,
            SupervisedRootOutcomeResult::Suspended,
        ] {
            let mut facts = SupervisedRootOutcomes::new("test-root", Utc::now()).unwrap();
            let first = fence(1);
            facts.reserve(&first, None).unwrap();
            facts.finalize(&first, result).unwrap();
            let before = facts.clone();
            assert!(facts
                .recover_predecessor_and_reserve(&fence(2), None)
                .is_err());
            assert_eq!(facts, before);
        }
    }

    #[test]
    fn input_projection_requires_matching_main_receipt_and_omits_correlation_text() {
        let mut session = Session::new("test-root", "synthetic-model");
        let mut envelope = SessionMessageEnvelope::user_input(&session.id, "private input");
        // Exercise the PeerMessage shape used by Supervisor followups. This
        // fixture does not itself prove sender authorization.
        envelope.source = crate::SessionMessageSource::Session {
            session_id: "synthetic-supervisor".into(),
        };
        envelope.kind = crate::SessionMessageKind::PeerMessage;
        envelope.correlation_id = Some("request/a".into());
        session.add_message(envelope.to_provider_message().unwrap());
        let mut facts = SupervisedRootOutcomes::new(&session.id, session.created_at).unwrap();
        let owner = fence(1);
        facts.reserve(&owner, None).unwrap();
        facts
            .record_input(
                &owner,
                SupervisedRootOutcomeInput {
                    receipt_id: envelope.id.clone(),
                    generation: 7,
                    supervisor_origin: None,
                },
            )
            .unwrap();
        session
            .runtime_metadata
            .get_or_insert_with(Default::default)
            .supervised_root_outcomes = Some(facts.clone());
        let projection = facts.project_inputs_from_main(&session, 1).unwrap();
        assert_eq!(projection.len(), 1);
        assert_eq!(projection[0].receipt_id, envelope.id);
        assert_eq!(projection[0].generation, 7);
        assert_eq!(
            projection[0].correlation_id_sha256.as_deref(),
            Some("08705077fcd5163bbd2296b98d4f75066deacedb8047f4ab31c4e8f92ef990a4")
        );
        assert!(!format!("{projection:?}").contains("request/a"));
        assert!(!format!("{projection:?}").contains("private input"));

        let mut owned = session.clone();
        owned.messages[0].metadata.as_mut().unwrap().as_object_mut().unwrap().insert(
            OWNED_INPUT_CHECKPOINT_KEY.into(), serde_json::json!({
                "version": 1,
                "envelope_id": envelope.id.as_str(),
                "target_session_id": &session.id,
                "session_created_at": session.created_at,
                "generation": 7,
                "activation_intent": SessionInboxActivationIntent::for_expected_run("run-1").unwrap(),
                "activation_policy": SessionActivationPolicy::RespectSpecificWait,
            }));
        assert_eq!(
            facts.project_inputs_from_main(&owned, 1).unwrap(),
            projection
        );
        let mut promoted = owned.clone();
        promoted.messages[0].metadata.as_mut().unwrap()[OWNED_INPUT_CHECKPOINT_KEY]
            ["activation_intent"] = serde_json::json!(SessionInboxActivationIntent::new(
            SessionActivationPolicy::RespectSpecificWait
        ));
        promoted.messages[0].metadata.as_mut().unwrap()[OWNED_INPUT_CHECKPOINT_KEY]
            ["activation_policy"] =
            serde_json::json!(SessionActivationPolicy::InterruptSpecificWait);
        assert_eq!(
            facts.project_inputs_from_main(&promoted, 1).unwrap(),
            projection
        );
        for (key, value) in [
            ("version", serde_json::json!(2)),
            ("generation", serde_json::json!(8)),
            ("target_session_id", serde_json::json!("other-root")),
            (
                "session_created_at",
                serde_json::json!(session.created_at + chrono::Duration::seconds(1)),
            ),
            (
                "activation_intent",
                serde_json::json!(
                    SessionInboxActivationIntent::for_expected_run("other-run").unwrap()
                ),
            ),
            (
                "activation_policy",
                serde_json::json!(SessionActivationPolicy::InterruptSpecificWait),
            ),
        ] {
            let mut bad = owned.clone();
            bad.messages[0].metadata.as_mut().unwrap()[OWNED_INPUT_CHECKPOINT_KEY][key] = value;
            assert!(facts.project_inputs_from_main(&bad, 1).is_err(), "{key}");
        }
        let mut extra = owned.clone();
        extra.messages[0].metadata.as_mut().unwrap()[OWNED_INPUT_CHECKPOINT_KEY]["unexpected"] =
            serde_json::json!(true);
        assert!(facts.project_inputs_from_main(&extra, 1).is_err());

        let mut altered = session.clone();
        altered.messages[0].content = "different input".into();
        assert!(facts.project_inputs_from_main(&altered, 1).is_err());
        let mut altered_marker = session.clone();
        altered_marker.messages[0].metadata.as_mut().unwrap()["session_message"]
            ["correlation_id"] = serde_json::json!("other");
        assert!(facts.project_inputs_from_main(&altered_marker, 1).is_err());
        let mut duplicate = session.clone();
        duplicate.messages.push(duplicate.messages[0].clone());
        assert!(facts.project_inputs_from_main(&duplicate, 1).is_err());
        let mut recreated = session.clone();
        recreated.created_at += chrono::Duration::seconds(1);
        assert!(facts.project_inputs_from_main(&recreated, 1).is_err());
        let mut fake_facts = facts.clone();
        fake_facts.facts[0].inputs[0].generation = 8;
        assert!(fake_facts.project_inputs_from_main(&session, 1).is_err());
        let mut missing_facts = session.clone();
        missing_facts
            .runtime_metadata
            .as_mut()
            .unwrap()
            .supervised_root_outcomes = None;
        assert!(facts.project_inputs_from_main(&missing_facts, 1).is_err());
        assert!(facts.project_inputs_from_main(&session, 2).is_err());
    }
}
