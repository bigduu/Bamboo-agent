//! Durable SessionInbox adapter backed by the proven sub-agent Maildir.
//!
//! Every inbox lives beside the authoritative logical session:
//! `sessions/<root>[/children/<child>]/inbox/`. The address is always
//! `Session.id`; the current worker/process/placement never enters the path.

use std::collections::HashMap;
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;
use bamboo_domain::{
    SessionActivationPolicy, SessionInboxActivationIntent, SessionInboxBackgroundChatReceipt,
    SessionInboxBacklog, SessionInboxClaim, SessionInboxDeliveryReceipt, SessionInboxError,
    SessionInboxLimits, SessionInboxPort, SessionInboxReceipt, SessionMessageDeliveryIntent,
    SessionMessageEnvelope, SessionMessageId, SessionMessageSource,
};
#[cfg(test)]
use bamboo_subagent::Mailbox;
use bamboo_subagent::{AgentRef, InboxKind, InboxMessage, MsgId};
use base64::Engine;
use chrono::{TimeZone, Utc};
use fs2::FileExt;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

#[cfg(test)]
use crate::v2::atomic_write;
use crate::SessionStoreV2;

const INBOX_DIR: &str = "inbox";
const GENERATION_FILE: &str = "generation";
const ACTIVATION_GENERATION_FILE: &str = "activation-generation";
const INTERRUPT_GENERATION_FILE: &str = "interrupt-generation";
const ADMITTED_DIR: &str = "admitted";
const OPERATION_LOCK_FILE: &str = ".session-inbox.lock";
const WORK_PEER_BINDING: &str = "session_inbox_work_peer_binding_sha256";
const ACTIVATION_INTENT_KEY: &str = "session_inbox_activation_intent";
const COORDINATOR_INTENT_KEY: &str = "session_inbox_coordinator_activation_intent";
const MAX_INTENT_TRANSPORT_BYTES: usize = 32 * 1024 * 1024;

/// Strict observation while the caller retains the matching OwnedFilesystem.
/// Never reacquire the Inbox lock or quarantine entries inside this operation.
pub(crate) fn empty_live_bootstrap_generation_locked(
    dir: &Path,
    _filesystem: &OwnedFilesystem,
) -> std::io::Result<u64> {
    let metadata = std::fs::symlink_metadata(dir)?;
    if !metadata.file_type().is_dir() {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "invalid Inbox directory",
        ));
    }
    for queue in ["new", "cur"] {
        let path = dir.join(queue);
        match std::fs::symlink_metadata(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
            Ok(metadata) if !metadata.file_type().is_dir() => {
                return Err(std::io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid Inbox queue",
                ));
            }
            Ok(_) => {}
        }
        // Treat even an unrecognized entry as pending rather than ignoring or
        // quarantining it while deciding whether an old request is safe.
        if std::fs::read_dir(path)?.next().transpose()?.is_some() {
            return Err(std::io::Error::new(
                ErrorKind::WouldBlock,
                "Inbox is not empty",
            ));
        }
    }
    let path = dir.join(GENERATION_FILE);
    let generation = match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => 0,
        Err(error) => return Err(error),
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                "invalid Inbox generation file",
            ));
        }
        Ok(_) => std::fs::read_to_string(path)?
            .trim()
            .parse::<u64>()
            .map_err(|error| std::io::Error::new(ErrorKind::InvalidData, error))?,
    };
    // The ordinary producer currently saturates here, so an enqueue then ACK
    // at MAX could otherwise return to the same empty-queue observation.
    if generation == u64::MAX {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "Inbox generation exhausted",
        ));
    }
    Ok(generation)
}

#[path = "session_inbox_anchor.rs"]
mod anchor;

#[path = "session_inbox_owned.rs"]
mod owned;
use owned::{AckAuthority, StoredLease};
pub(crate) use owned::{InboxAuthority, OwnedFilesystem};

struct StoredInboxReceipt {
    delivery: SessionInboxReceipt,
    intent: Option<SessionInboxActivationIntent>,
    lease: Option<StoredLease>,
}

/// Strictly parsed physical ACK proof. Unknown or repeated fields fail closed.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmittedInputReceipt<'a> {
    id: SessionMessageId,
    generation: u64,
    semantic_digest: String,
    admitted_at: chrono::DateTime<Utc>,
    #[serde(default)]
    session_inbox_activation_intent: Option<SessionInboxActivationIntent>,
    #[serde(default)]
    session_inbox_coordinator_activation_intent: Option<SessionInboxActivationIntent>,
    #[serde(default, borrow)]
    session_inbox_lease: Option<&'a serde_json::value::RawValue>,
}

// A receipt cannot prove an event if two JSON keys could denote different
// values. Validate recursively before the existing transport decoder sees it.
struct UniqueJson;
impl<'de> serde::Deserialize<'de> for UniqueJson {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = UniqueJson;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("JSON without duplicate object keys")
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                while seq.next_element::<UniqueJson>()?.is_some() {}
                Ok(UniqueJson)
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut keys = std::collections::BTreeSet::new();
                while let Some(key) = map.next_key::<String>()? {
                    if !keys.insert(key) {
                        return Err(serde::de::Error::custom("duplicate JSON key"));
                    }
                    map.next_value::<UniqueJson>()?;
                }
                Ok(UniqueJson)
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

fn require_unique_json(bytes: &[u8]) -> Result<(), SessionInboxError> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    <UniqueJson as serde::Deserialize>::deserialize(&mut deserializer)
        .map_err(|_| SessionInboxError::InvalidClaim("ambiguous Inbox receipt".into()))?;
    deserializer
        .end()
        .map_err(|_| SessionInboxError::InvalidClaim("invalid Inbox receipt".into()))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn retained_observer_proof(anchor: &Path, path: &Path, limit: usize) -> std::io::Result<Vec<u8>> {
    use std::{
        ffi::CString,
        io::Read,
        os::fd::{AsRawFd, FromRawFd},
        os::unix::ffi::OsStrExt,
        path::Component,
    };
    let invalid = || std::io::Error::new(ErrorKind::InvalidInput, "invalid receipt path");
    let relative = path.strip_prefix(anchor).map_err(|_| invalid())?;
    let components: Vec<_> = relative
        .components()
        .map(|component| match component {
            Component::Normal(name) => Ok(name.to_owned()),
            _ => Err(invalid()),
        })
        .collect::<std::io::Result<_>>()?;
    if components.is_empty() {
        return Err(invalid());
    }
    let canonical_anchor = std::fs::canonicalize(anchor)?;
    let name = CString::new(canonical_anchor.as_os_str().as_bytes()).map_err(|_| invalid())?;
    let fd = unsafe {
        libc::open(
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut current = unsafe { File::from_raw_fd(fd) };
    for (index, name) in components.iter().enumerate() {
        let name = CString::new(name.as_os_str().as_bytes()).map_err(|_| invalid())?;
        let is_dir = index + 1 != components.len();
        let flags = libc::O_RDONLY
            | libc::O_CLOEXEC
            | libc::O_NOFOLLOW
            | libc::O_NONBLOCK
            | if is_dir { libc::O_DIRECTORY } else { 0 };
        let fd = unsafe { libc::openat(current.as_raw_fd(), name.as_ptr(), flags) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        current = unsafe { File::from_raw_fd(fd) };
    }
    let metadata = current.metadata()?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "invalid receipt type or size",
        ));
    }
    let mut bytes = Vec::new();
    current.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "receipt exceeds byte limit",
        ));
    }
    Ok(bytes)
}

#[cfg(windows)]
fn retained_observer_proof(anchor: &Path, path: &Path, limit: usize) -> std::io::Result<Vec<u8>> {
    use crate::v2::actor_snapshot_reader::{Directory, ReadBudget};
    use std::path::Component;
    let invalid = || std::io::Error::new(ErrorKind::InvalidInput, "invalid receipt path");
    let relative = path.strip_prefix(anchor).map_err(|_| invalid())?;
    let components: Vec<_> = relative
        .components()
        .map(|component| match component {
            Component::Normal(name) => Ok(name.to_owned()),
            _ => Err(invalid()),
        })
        .collect::<std::io::Result<_>>()?;
    let (name, parents) = components.split_last().ok_or_else(invalid)?;
    let to_io = |error| {
        std::io::Error::new(
            ErrorKind::PermissionDenied,
            format!("receipt authority: {error:?}"),
        )
    };
    let mut directory = Directory::open_absolute(anchor).map_err(to_io)?;
    for parent in parents {
        directory = directory
            .child(parent)
            .map_err(to_io)?
            .ok_or_else(|| std::io::Error::new(ErrorKind::NotFound, "receipt directory missing"))?;
    }
    let limits = bamboo_domain::ActorSnapshotLimits {
        file_bytes: limit,
        aggregate_read_bytes: limit,
        ..Default::default()
    };
    let mut budget = ReadBudget::new(limits);
    directory
        .read(name.to_str().ok_or_else(invalid)?, limit, &mut budget)
        .map_err(to_io)?
        .ok_or_else(|| std::io::Error::new(ErrorKind::NotFound, "receipt missing"))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn retained_observer_proof(_: &Path, _: &Path, _: usize) -> std::io::Result<Vec<u8>> {
    Err(std::io::Error::new(
        ErrorKind::Unsupported,
        "Observer receipt proof requires retained no-follow directories",
    ))
}

/// Reconstructed only from a verified Root fact/input. The timestamp is not
/// part of Inbox semantic identity, so a crash retry retains the same ID.
pub(crate) fn supervised_root_outcome_envelope(
    supervisor: &bamboo_domain::SupervisorReference,
    supervisor_created_at: chrono::DateTime<Utc>,
    outcome: &bamboo_domain::ObserverSupervisedRootOutcome,
    input: &bamboo_domain::ObserverSupervisedRootInput,
    now: chrono::DateTime<Utc>,
) -> SessionMessageEnvelope {
    let status = match &outcome.status {
        bamboo_domain::SupervisedRootOutcomeResult::Completed => "completed",
        bamboo_domain::SupervisedRootOutcomeResult::Failed => "failed",
        bamboo_domain::SupervisedRootOutcomeResult::Cancelled => "cancelled",
        bamboo_domain::SupervisedRootOutcomeResult::Suspended => "suspended",
        bamboo_domain::SupervisedRootOutcomeResult::InterruptedUnknown => "interrupted_unknown",
    };
    let data = serde_json::json!({
        "target_session_id":&outcome.target_session_id,
        "target_created_at":outcome.target_created_at,
        "run_id":&outcome.run_id,
        "sequence":outcome.sequence,
        "status":status,
        "inputs":[input],
    });
    let one_input = bamboo_domain::ObserverSupervisedRootOutcome {
        inputs: vec![input.clone()],
        ..outcome.clone()
    };
    SessionMessageEnvelope {
        id: SessionMessageId::stable(
            "supervised-root-outcome:v1",
            &serde_json::json!({"supervisor":supervisor,"supervisor_created_at":supervisor_created_at,"outcome":&data}),
        ),
        source: SessionMessageSource::Runtime {
            subsystem: "supervised_root_outcome".into(),
        },
        target_session_id: supervisor.session_id.clone(),
        kind: bamboo_domain::SessionMessageKind::RuntimeInstruction,
        body: bamboo_domain::SessionMessageBody::RuntimeInstruction(
            bamboo_domain::SessionRuntimeInstruction {
                instruction: "supervised_root_outcome_v1".into(),
                content: Some(bamboo_domain::SessionMessageContent::text(format!(
                    "{}\nThis notice does not grant authority or answer a pending question.",
                    bamboo_domain::observer_root_outcome_status(&one_input)
                ))),
                data: Some(data),
                provider_message: None,
            },
        ),
        created_at: now,
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: Some(input.operation_id.to_string()),
    }
}

fn managed_root_blocker_envelope(
    supervisor: &bamboo_domain::SupervisorReference,
    supervisor_created_at: chrono::DateTime<Utc>,
    blocker: &bamboo_domain::ManagedRootBlockerEvidence,
    input_receipt_id: &SessionMessageId,
    now: chrono::DateTime<Utc>,
) -> SessionMessageEnvelope {
    let data = serde_json::json!({
        "blocker":{
            "target_session_id":blocker.target_session_id,
            "target_created_at":blocker.target_created_at,
            "run_id":blocker.run_id,
            "cursor":blocker.cursor,
            "task_id":blocker.task_id,
        },
        "input_receipt_id":input_receipt_id,
    });
    SessionMessageEnvelope {
        id: SessionMessageId::stable(
            "managed-root-blocker:v1",
            &serde_json::json!({
                "supervisor":supervisor,
                "supervisor_created_at":supervisor_created_at,
                "event":data,
            }),
        ),
        source: SessionMessageSource::Runtime { subsystem: "supervised_root_outcome".into() },
        target_session_id: supervisor.session_id.clone(),
        kind: bamboo_domain::SessionMessageKind::RuntimeInstruction,
        body: bamboo_domain::SessionMessageBody::RuntimeInstruction(
            bamboo_domain::SessionRuntimeInstruction {
                instruction: "managed_root_blocker_v1".into(),
                content: Some(bamboo_domain::SessionMessageContent::text(
                    format!("A managed Session recorded a Task blocker. Inspect the cited Task and decide whether intervention is required. Evidence reference: {data}"),
                )),
                data: Some(data),
                provider_message: None,
            },
        ),
        created_at: now,
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: Some(input_receipt_id.to_string()),
    }
}

#[derive(Clone)]
struct ExpectedRunAdmission {
    target_session_id: String,
    target_created_at: chrono::DateTime<Utc>,
    expected_run_id: String,
    activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    scoped_loop: Option<bamboo_domain::ScopedLoopControlBinding>,
    // Canonical Stop observed while the original Supervisor authority locks
    // remain held through this delivery. Applies only to new carrier ids.
    scoped_loop_stopped: bool,
    native_census: Option<crate::v2::scoped_transport_expiry::ScopedTransportCensus>,
}

enum RunDeliveryAuthority<'a> {
    General(InboxAuthority),
    PacedLoop(&'a bamboo_domain::RootActorRuntimeWrite),
}

struct ManagedRootEventSelection<'a> {
    target: &'a bamboo_domain::SupervisorCurrentUserTarget,
    run_id: &'a str,
    after_sequence: u64,
    after_blocker_cursor: Option<u64>,
    notifying_input: Option<&'a SessionMessageId>,
}

fn managed_root_input_matches_caller(
    input: &bamboo_domain::SupervisedRootOutcomeInput,
    caller: &bamboo_domain::SessionCallerReference,
    guarded: &GuardedSupervisorRoot,
    scoped: bool,
    notifying_input: Option<&SessionMessageId>,
) -> bool {
    input.supervisor_origin.as_ref().is_some_and(|origin| {
        origin.original_caller() == Some(caller)
            && origin.permits_scope_replay(scoped)
            && notifying_input.is_none_or(|id| {
                id == &input.receipt_id && origin.material_notifications_requested()
            })
            && guarded.owns_recorded_origin(origin, &input.receipt_id)
    })
}

impl ExpectedRunAdmission {
    // Used only in an owned blocking job. The same check is repeated at the
    // actual Maildir rename; this early check is never publication authority.
    fn retain(&self) -> Result<Arc<dyn bamboo_domain::SessionRunDeliveryGuard>, SessionInboxError> {
        let guard = match &self.scoped_loop {
            Some(binding) => self.activation.retain_supervisor_loop_blocking(binding)?,
            None => self.activation.retain_expected_run_blocking(
                &self.target_session_id,
                self.target_created_at,
                &self.expected_run_id,
            )?,
        };
        let guard = match (&self.native_census, &self.scoped_loop) {
            (Some(census), Some(binding)) => census
                .wrap_live_guard(binding, guard)
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?,
            _ => guard,
        };
        if !guard.matches(
            &self.target_session_id,
            self.target_created_at,
            &self.expected_run_id,
        ) {
            return Err(SessionInboxError::InvalidClaim(
                "runtime run guard identity mismatch".into(),
            ));
        }
        Ok(guard)
    }
}

struct StoredDeliveryState {
    receipt: SessionInboxDeliveryReceipt,
    replayed: bool,
    replayed_legacy_child_chat: bool,
    active_delivery_notified: bool,
}

/// A current identity observed under the original retained authority guards.
/// It compares a retry to the first receipt; it does not recreate that receipt.
struct GuardedSupervisorRoot {
    supervisor: bamboo_domain::SupervisorReference,
    supervisor_created_at: chrono::DateTime<Utc>,
    target_id: String,
    target_created_at: chrono::DateTime<Utc>,
}

impl GuardedSupervisorRoot {
    fn owns_recorded_origin(
        &self,
        origin: &bamboo_domain::SupervisedRootOutcomeInputOrigin,
        receipt_id: &SessionMessageId,
    ) -> bool {
        if origin.original_caller().is_none()
            || origin.requires_host_scope().is_none()
            || !origin.matches_receipt(&self.target_id, self.target_created_at, receipt_id)
        {
            return false;
        }
        match origin {
            bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser {
                supervisor,
                supervisor_created_at,
                ..
            }
            | bamboo_domain::SupervisedRootOutcomeInputOrigin::LegacyOrCreatedRoot {
                supervisor,
                supervisor_created_at,
                ..
            } => {
                supervisor == &self.supervisor
                    && *supervisor_created_at == self.supervisor_created_at
            }
        }
    }

    fn from_caller(
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
        target_created_at: chrono::DateTime<Utc>,
        target_kind: bamboo_domain::SessionKind,
    ) -> Option<Self> {
        let bamboo_domain::SessionAuthorityIdentity::Supervisor { incarnation_id } =
            &caller.authority_identity
        else {
            return None;
        };
        if caller.session_id != bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
            || incarnation_id.is_nil()
            || target_kind != bamboo_domain::SessionKind::Root
            || caller.session_id == target_id
        {
            return None;
        }
        Some(Self {
            supervisor: bamboo_domain::SupervisorReference {
                session_id: caller.session_id.clone(),
                incarnation_id: *incarnation_id,
            },
            supervisor_created_at: caller.created_at,
            target_id: target_id.into(),
            target_created_at,
        })
    }

    fn from_sessions(
        source: &bamboo_domain::Session,
        target: &bamboo_domain::Session,
    ) -> Option<Self> {
        Self::from_caller(
            &bamboo_domain::SessionCallerReference::from(source),
            &target.id,
            target.created_at,
            target.kind,
        )
    }

    fn from_authority(authority: &InboxAuthority) -> Option<Self> {
        match authority {
            InboxAuthority::CurrentSupervisor { _guard } => {
                Self::from_sessions(&_guard.source, &_guard.target)
            }
            InboxAuthority::Unscoped { _guard } => _guard
                .supervisor_sessions()
                .and_then(|(source, target)| Self::from_sessions(source, target)),
            InboxAuthority::HostScoped { _guard } => Self::from_caller(
                &_guard.caller,
                &_guard.target.identity.session_id,
                _guard.target.identity.created_at,
                _guard.target.identity.kind,
            ),
            InboxAuthority::HostCreation { _guard } => Self::from_caller(
                &_guard.caller,
                &_guard.target_id,
                _guard.target_created_at,
                bamboo_domain::SessionKind::Root,
            ),
            _ => None,
        }
    }

    fn matches_origin(
        &self,
        origin: &bamboo_domain::SupervisedRootOutcomeInputOrigin,
        envelope: &SessionMessageEnvelope,
    ) -> bool {
        if !origin.matches_input_envelope(envelope) || envelope.target_session_id != self.target_id
        {
            return false;
        }
        match origin {
            bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser {
                supervisor,
                supervisor_created_at,
                target,
                ..
            } => {
                supervisor == &self.supervisor
                    && *supervisor_created_at == self.supervisor_created_at
                    && target.created_at == self.target_created_at
                    && target.session_id == self.target_id
            }
            bamboo_domain::SupervisedRootOutcomeInputOrigin::LegacyOrCreatedRoot {
                supervisor,
                supervisor_created_at,
                target_created_at,
                ..
            } => {
                supervisor == &self.supervisor
                    && *supervisor_created_at == self.supervisor_created_at
                    && *target_created_at == self.target_created_at
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReceiptLookupMode<'a> {
    Enqueue,
    Observe { max_bytes: usize },
    WorkerReceipt { max_bytes: usize, delivered: u64 },
    ObserverProof { max_bytes: usize, anchor: &'a Path },
}

impl ReceiptLookupMode<'_> {
    const WORKER_CONFLICT: &'static str = "observation_or_operation_conflict";

    // Only a successful comparison against the same message ID can prove
    // conflicting intent or content. Invalid unrelated queue data cannot.
    fn conflict(self, detail: String) -> SessionInboxError {
        SessionInboxError::InvalidClaim(if matches!(self, Self::WorkerReceipt { .. }) {
            Self::WORKER_CONFLICT.into()
        } else {
            detail
        })
    }

    fn check_worker_generation(self, generation: u64) -> Result<(), SessionInboxError> {
        if let Self::WorkerReceipt { delivered, .. } = self {
            if generation == 0 || generation > delivered {
                return Err(SessionInboxError::Storage(
                    "Worker receipt outside delivered generation range".into(),
                ));
            }
        }
        Ok(())
    }

    fn lookup_error(self, error: SessionInboxError) -> SessionInboxError {
        match error {
            SessionInboxError::InvalidClaim(reason)
                if matches!(self, Self::WorkerReceipt { .. })
                    && reason != Self::WORKER_CONFLICT =>
            {
                SessionInboxError::Storage(reason)
            }
            other => other,
        }
    }

    fn is_observation(self) -> bool {
        !matches!(self, Self::Enqueue)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct VersionedActivationWatermark {
    version: u32,
    generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    interrupt_snapshot: Option<u64>,
}

struct FileOperationLock(File);

impl Drop for FileOperationLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

/// Holds the same cross-process Inbox lock as claim/ACK while an Actor-fenced
/// pre-dispatch context seed verifies the physical `cur/` entries and writes
/// main. It does not admit or acknowledge those entries.
pub(crate) struct UnownedActorClaimGuard {
    _process: OwnedMutexGuard<()>,
    _file: FileOperationLock,
    dir: PathBuf,
    target: String,
    max_transport_bytes: usize,
}

impl UnownedActorClaimGuard {
    pub(crate) fn directory(&self) -> &Path {
        &self.dir
    }

    pub(crate) fn verify(
        &self,
        claim: &SessionInboxClaim,
        active_run_id: &str,
    ) -> Result<(), SessionInboxError> {
        use std::io::Read;

        FileSessionInbox::validate_claim_name(&claim.claim_id)?;
        if FileSessionInbox::claim_generation(&claim.claim_id)? != claim.generation
            || claim.envelope.target_session_id != self.target
        {
            return Err(SessionInboxError::InvalidClaim(
                "Actor claim identity changed before dispatch".into(),
            ));
        }
        let path = self.dir.join("cur").join(&claim.claim_id);
        let file = File::open(path)
            .map_err(|_| SessionInboxError::InvalidClaim("Actor claim disappeared".into()))?;
        if !file
            .metadata()
            .map_err(|_| SessionInboxError::InvalidClaim("Actor claim unreadable".into()))?
            .is_file()
        {
            return Err(SessionInboxError::InvalidClaim(
                "Actor claim is not a regular file".into(),
            ));
        }
        let mut bytes = Vec::new();
        file.take(self.max_transport_bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| SessionInboxError::InvalidClaim("Actor claim unreadable".into()))?;
        if bytes.len() > self.max_transport_bytes {
            return Err(SessionInboxError::InvalidClaim(
                "Actor claim exceeds transport limit".into(),
            ));
        }
        let wrapper: InboxMessage = serde_json::from_slice(&bytes)
            .map_err(|_| SessionInboxError::InvalidClaim("Actor claim is invalid".into()))?;
        if wrapper.kind != InboxKind::SessionEnvelope {
            return Err(SessionInboxError::InvalidClaim(
                "Actor claim kind changed".into(),
            ));
        }
        if FileSessionInbox::activation_intent(&wrapper.body)?
            .as_ref()
            .is_some_and(|intent| !intent.admits_run(Some(active_run_id)))
        {
            return Err(SessionInboxError::InvalidClaim(
                "Actor claim belongs to another run".into(),
            ));
        }
        let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
            .map_err(|_| SessionInboxError::InvalidClaim("Actor envelope is invalid".into()))?;
        envelope
            .validate()
            .map_err(|_| SessionInboxError::InvalidClaim("Actor envelope is invalid".into()))?;
        if envelope != claim.envelope {
            return Err(SessionInboxError::InvalidClaim(
                "Actor claim envelope changed".into(),
            ));
        }
        Ok(())
    }
}

type ManagedHandoffProjection = fn(
    &bamboo_domain::ObserverSupervisedRootOutcome,
    Option<&bamboo_domain::RootFinalMessageReference>,
    Option<&str>,
    bamboo_domain::ManagedRootHandoffFormat,
) -> String;

type ManagedNoticePresentation = fn(
    &bamboo_domain::SupervisorReference,
    &bamboo_domain::Session,
    &bamboo_domain::SupervisedRootOutcomeFact,
    Option<&str>,
) -> Option<bamboo_domain::SessionProviderMessage>;

#[cfg(feature = "test-utils")]
#[derive(Clone, Copy, PartialEq, Eq)]
enum RootLeasePhase {
    ClaimMove,
    AckReceipt,
    AckCleanup,
}

#[cfg(feature = "test-utils")]
struct RootLeaseExpiry {
    phase: RootLeasePhase,
    expired: Arc<tokio::sync::Notify>,
}

#[cfg(any(test, feature = "test-utils"))]
async fn wait_for_root_lease_deadline(
    deadline: chrono::DateTime<Utc>,
    mut now: impl FnMut() -> chrono::DateTime<Utc>,
) {
    // Tokio sleeps on a monotonic clock. Only the persisted UTC deadline
    // establishes expiry, even if the clocks advance at different rates.
    while let Ok(remaining) = (deadline - now()).to_std() {
        if remaining.is_zero() {
            break;
        }
        tokio::time::sleep(remaining).await;
    }
}

/// Filesystem SessionInbox implementation. Clone/share one instance per
/// runtime so concurrent senders serialize only the small generation/backlog
/// transaction for their target session.
#[derive(Clone)]
pub struct FileSessionInbox {
    sessions: Arc<SessionStoreV2>,
    root_owner: Option<bamboo_domain::RootActorRuntimeWrite>,
    child_owner: Option<bamboo_domain::ChildActorRuntimeWrite>,
    limits: SessionInboxLimits,
    material_handoff:
        Arc<std::sync::OnceLock<(ManagedHandoffProjection, ManagedNoticePresentation)>>,
    #[cfg(any(test, feature = "test-utils"))]
    observer_cursor_failure: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(any(test, feature = "test-utils"))]
    observer_cursor_pause: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    #[cfg(any(test, feature = "test-utils"))]
    observer_fault_failure: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "test-utils")]
    root_lease_expiry: Arc<Mutex<Option<RootLeaseExpiry>>>,
    /// Runtime-owned path registry. Clones of this adapter share it, while
    /// independent AppState/SDK runtimes remain fully isolated.
    operation_locks: Arc<Mutex<HashMap<PathBuf, Weak<AsyncMutex<()>>>>>,
    scoped_runtime: Arc<Mutex<Option<(Weak<dyn bamboo_domain::SessionActivationPort>, Arc<()>)>>>,
    #[cfg(test)]
    followup_authority_pause: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    #[cfg(test)]
    admission_commit_pause: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    #[cfg(test)]
    activation_write_failure: bool,
    #[cfg(test)]
    intent_scan_pause: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    #[cfg(test)]
    owned_after_write_failure: bool,
    #[cfg(test)]
    owned_renew_pause: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    #[cfg(test)]
    owned_ack_pause: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    #[cfg(test)]
    owned_ack_after_receipt_failure: bool,
    #[cfg(test)]
    owned_after_header_failure: bool,
    #[cfg(test)]
    owned_fs_hook: Option<owned::FilesystemHook>,
    #[cfg(test)]
    owned_scope_drop: Option<Arc<std::sync::atomic::AtomicBool>>,
}

#[path = "session_inbox_scoped_retirement.rs"]
mod scoped_retirement;

impl FileSessionInbox {
    /// Wiring identity only; this does not grant access to either store.
    pub fn belongs_to_store(&self, store: &Arc<SessionStoreV2>) -> bool {
        Arc::ptr_eq(&self.sessions, store)
    }

    pub fn new(sessions: Arc<SessionStoreV2>, limits: SessionInboxLimits) -> Self {
        Self {
            sessions,
            root_owner: None,
            child_owner: None,
            limits,
            material_handoff: Arc::new(std::sync::OnceLock::new()),
            #[cfg(any(test, feature = "test-utils"))]
            observer_cursor_failure: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(any(test, feature = "test-utils"))]
            observer_cursor_pause: None,
            #[cfg(any(test, feature = "test-utils"))]
            observer_fault_failure: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(feature = "test-utils")]
            root_lease_expiry: Arc::default(),
            operation_locks: Arc::new(Mutex::new(HashMap::new())),
            scoped_runtime: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            followup_authority_pause: None,
            #[cfg(test)]
            admission_commit_pause: None,
            #[cfg(test)]
            activation_write_failure: false,
            #[cfg(test)]
            intent_scan_pause: None,
            #[cfg(test)]
            owned_after_write_failure: false,
            #[cfg(test)]
            owned_renew_pause: None,
            #[cfg(test)]
            owned_ack_pause: None,
            #[cfg(test)]
            owned_ack_after_receipt_failure: false,
            #[cfg(test)]
            owned_after_header_failure: false,
            #[cfg(test)]
            owned_fs_hook: None,
            #[cfg(test)]
            owned_scope_drop: None,
        }
    }

    /// The native Host installs the reconciler and its projection before admission.
    pub fn enable_material_notifications(
        &self,
        handoff: ManagedHandoffProjection,
        presentation: ManagedNoticePresentation,
    ) {
        self.material_handoff
            .get_or_init(|| (handoff, presentation));
    }

    /// Recover the identity of a previously submitted User input without
    /// claiming it or requesting activation. The caller durably bound the
    /// requested input ID to the post-hook payload before queue admission.
    pub fn user_input_digest(
        envelope: &SessionMessageEnvelope,
    ) -> Result<String, SessionInboxError> {
        if envelope.kind != bamboo_domain::SessionMessageKind::UserInput
            || envelope.source != SessionMessageSource::User
        {
            return Err(SessionInboxError::InvalidClaim(
                "expected a User input".into(),
            ));
        }
        Self::semantic_digest(envelope)
    }

    /// Read the exact receipt for a prepared User input from the canonical Inbox.
    pub async fn observe_user_input_receipt(
        &self,
        target_session_id: &str,
        input_id: &SessionMessageId,
        input_digest: &str,
    ) -> Result<Option<SessionInboxReceipt>, SessionInboxError> {
        let (dir, filesystem) = self.owned_filesystem(target_session_id).await?;
        let mode = ReceiptLookupMode::ObserverProof {
            max_bytes: self.max_transport_bytes(),
            anchor: &dir,
        };
        let storage_error = |error: std::io::Error| SessionInboxError::Storage(error.to_string());
        let admitted = Self::admitted_path(&dir, input_id);
        match Self::read_receipt_bytes_retaining(&admitted, mode, Some(&filesystem)).await {
            Ok(bytes) => {
                let receipt: AdmittedInputReceipt<'_> = serde_json::from_slice(&bytes)
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                if receipt.id == *input_id
                    && receipt.generation > 0
                    && receipt.semantic_digest == input_digest
                {
                    return Ok(Some(SessionInboxReceipt {
                        id: input_id.clone(),
                        generation: receipt.generation,
                    }));
                }
                return Err(SessionInboxError::InvalidClaim(
                    "the admitted input receipt has a different identity".into(),
                ));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(storage_error(error)),
        }
        for queue in ["new", "cur", "cancelled", "dead"] {
            for (generation, _, path) in
                Self::queue_entries(&dir, queue, &filesystem, false).await?
            {
                let bytes = Self::read_receipt_bytes_retaining(&path, mode, Some(&filesystem))
                    .await
                    .map_err(storage_error)?;
                let (wrapper, lease) = Self::decode_owned_wrapper(&bytes)?;
                if wrapper.kind != InboxKind::SessionEnvelope {
                    continue;
                }
                let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                if envelope.id == *input_id {
                    if lease.is_some() && !Self::owned_enabled(&dir).await? {
                        return Err(SessionInboxError::InvalidClaim(
                            "owned lease requires v3 watermarks".into(),
                        ));
                    }
                    if envelope.target_session_id != target_session_id
                        || generation == 0
                        || Self::user_input_digest(&envelope)? != input_digest
                    {
                        return Err(SessionInboxError::InvalidClaim(
                            "the queued input receipt has a different identity".into(),
                        ));
                    }
                    envelope
                        .validate()
                        .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
                    return Ok(Some(SessionInboxReceipt {
                        id: input_id.clone(),
                        generation,
                    }));
                }
            }
        }
        Ok(None)
    }

    /// Verify an exact permanent RuntimeInstruction ACK. Queued or claimed
    /// envelopes cannot prove that the recipient admitted the instruction.
    pub async fn verify_admitted_runtime_instruction(
        &self,
        envelope: &SessionMessageEnvelope,
    ) -> Result<bool, SessionInboxError> {
        envelope
            .validate()
            .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
        if !matches!(&envelope.source, SessionMessageSource::Runtime { .. })
            || envelope.kind != bamboo_domain::SessionMessageKind::RuntimeInstruction
        {
            return Err(SessionInboxError::InvalidClaim(
                "RuntimeInstruction is required for permanent receipt proof".into(),
            ));
        }
        let (dir, filesystem) = self.owned_filesystem(&envelope.target_session_id).await?;
        Self::admitted_receipt_in_mode_retaining(
            &dir,
            envelope,
            ReceiptLookupMode::ObserverProof {
                max_bytes: self.max_transport_bytes(),
                anchor: self.sessions.bamboo_home_dir(),
            },
            Some(&filesystem),
        )
        .await
        .map(|receipt| receipt.is_some())
    }

    /// Called only while the canonical Root and its Inbox operation guard are
    /// retained. An origin in Main is not sufficient without its actual ACK.
    async fn verify_supervised_root_input_ack(
        &self,
        root: &bamboo_domain::Session,
        guarded: &GuardedSupervisorRoot,
        input: &bamboo_domain::SupervisedRootOutcomeInput,
        root_inbox: &Path,
        filesystem: &OwnedFilesystem,
    ) -> Result<bamboo_domain::ObserverSupervisedRootInput, SessionInboxError> {
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let origin = input
            .supervisor_origin
            .as_ref()
            .ok_or_else(|| invalid("Root outcome input origin is unknown"))?;
        let mut matching = root
            .messages
            .iter()
            .filter(|message| message.id == input.receipt_id.as_str());
        let message = matching
            .next()
            .ok_or_else(|| invalid("Root outcome input transcript is unavailable"))?;
        if matching.next().is_some() {
            return Err(invalid("Root outcome input transcript is ambiguous"));
        }
        let envelope: SessionMessageEnvelope = serde_json::from_value(
            message
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("session_message"))
                .cloned()
                .ok_or_else(|| invalid("Root outcome input marker is unavailable"))?,
        )
        .map_err(|_| invalid("Root outcome input marker is invalid"))?;
        if !bamboo_domain::is_matching_session_message(message, &envelope)
            || !guarded.matches_origin(origin, &envelope)
        {
            return Err(invalid("Root outcome input identity differs"));
        }
        let receipt_path = Self::admitted_path(root_inbox, &input.receipt_id);
        let metadata = tokio::fs::symlink_metadata(&receipt_path)
            .await
            .map_err(|_| invalid("Root outcome input ACK is unavailable"))?;
        if !metadata.file_type().is_file() {
            return Err(invalid("Root outcome input ACK is not a regular file"));
        }
        let bytes = Self::read_receipt_bytes_retaining(
            &receipt_path,
            ReceiptLookupMode::ObserverProof {
                max_bytes: self.max_transport_bytes(),
                anchor: self.sessions.bamboo_home_dir(),
            },
            Some(filesystem),
        )
        .await
        .map_err(|_| invalid("Root outcome input ACK is unreadable"))?;
        let receipt: AdmittedInputReceipt<'_> = serde_json::from_slice(&bytes)
            .map_err(|_| invalid("Root outcome input ACK is invalid"))?;
        let _admitted_at = receipt.admitted_at;
        let lease = receipt
            .session_inbox_lease
            .map(StoredLease::from_raw)
            .transpose()?;
        let intent = receipt.session_inbox_activation_intent.as_ref();
        if receipt.id != input.receipt_id
            || receipt.generation != input.generation
            || receipt.generation == 0
            || receipt.semantic_digest != Self::delivery_digest(&envelope, intent.cloned())?
            || intent.is_some_and(|intent| intent.policy().is_err())
            || intent.and_then(SessionInboxActivationIntent::supervised_root_origin) != Some(origin)
            || lease.is_none()
            || receipt
                .session_inbox_coordinator_activation_intent
                .as_ref()
                .is_some_and(|intent| intent.policy().is_err())
        {
            return Err(invalid("Root outcome input ACK differs"));
        }
        Ok(bamboo_domain::ObserverSupervisedRootInput {
            receipt_id: input.receipt_id.clone(),
            generation: input.generation,
            operation_id: origin.operation_id().clone(),
        })
    }

    /// Read one historical Root status under the existing Observer relation and
    /// Root Inbox locks. `use_subscription_cursor` is the production producer
    /// path; the alternate fingerprint lookup is read-only view pagination and
    /// cannot advance a producer cursor.
    pub async fn read_observer_root_outcome(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target_id: &str,
        use_subscription_cursor: bool,
        previous_fingerprint: Option<&str>,
    ) -> Result<bamboo_domain::ObserverRootOutcomeRead, SessionInboxError> {
        use bamboo_domain::ObserverRootOutcomeRead as Read;
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let authority = self
            .sessions
            .observer_root_outcome_authority(caller, supervisor, target_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let root = &authority.main;
        let Some(outcomes) = root
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
        else {
            return Ok(Read::LegacySnapshot);
        };
        outcomes.validate().map_err(invalid)?;
        if outcomes.root_session_id != root.id || outcomes.root_created_at != root.created_at {
            return Err(invalid("Observer Root outcome lifetime differs"));
        }
        let guarded = GuardedSupervisorRoot::from_sessions(&authority.parent, &authority.target)
            .ok_or_else(|| invalid("Observer Root outcome authority is invalid"))?;
        let facts: Vec<_> = outcomes
            .facts
            .iter()
            .filter(|fact| {
                fact.result.is_some()
                    && fact.inputs.iter().any(|input| {
                        input.supervisor_origin.as_ref().is_some_and(|origin| {
                            guarded.owns_recorded_origin(origin, &input.receipt_id)
                        })
                    })
            })
            .collect();
        if facts.is_empty() {
            return Ok(Read::LegacySnapshot);
        }
        let index = if use_subscription_cursor {
            match &authority.cursor {
                // Older subscriptions have no source baseline. Preserve their
                // old latest-snapshot behavior; do not infer a receipt.
                None => return Ok(Read::LegacySnapshot),
                Some(cursor) if cursor.root_created_at == root.created_at => {
                    if cursor.sequence != 0
                        && !outcomes
                            .facts
                            .iter()
                            .any(|fact| fact.sequence == cursor.sequence && fact.result.is_some())
                    {
                        return Err(invalid("Observer Root outcome cursor is unavailable"));
                    }
                    facts
                        .iter()
                        .position(|fact| fact.sequence > cursor.sequence)
                        .unwrap_or(facts.len())
                }
                Some(_) => return Err(invalid("Observer Root outcome cursor lifetime changed")),
            }
        } else if let Some(previous) = previous_fingerprint {
            let position = facts.iter().position(|fact| {
                let status = fact
                    .result
                    .as_ref()
                    .expect("filtered result")
                    .observer_status();
                let status_digest = format!(
                    "{:x}",
                    Sha256::digest(bamboo_domain::session::inbox::canonical_json_bytes(
                        &serde_json::json!({
                            "status":status, "run_id":&fact.run_id
                        })
                    ),)
                );
                bamboo_domain::observer_filtered_fingerprint(
                    &std::collections::BTreeSet::from([bamboo_domain::ObserverChangeKind::Status]),
                    &std::collections::BTreeMap::from([(
                        bamboo_domain::ObserverChangeKind::Status,
                        status_digest,
                    )]),
                )
                .ok()
                .as_deref()
                    == Some(previous)
            });
            let Some(index) = position else {
                return Ok(Read::LegacySnapshot);
            };
            index + 1
        } else {
            0
        };
        let Some(fact) = facts.get(index).copied() else {
            return Ok(Read::CaughtUp);
        };
        let (directory, filesystem) = self
            .filesystem_with_authority(
                target_id,
                InboxAuthority::ObserverRootOutcomeRead {
                    inbox_dir: authority.inbox_dir.clone(),
                    _guard: Arc::clone(&authority),
                },
            )
            .await?;
        let mut inputs = Vec::new();
        for input in &fact.inputs {
            if input
                .supervisor_origin
                .as_ref()
                .is_some_and(|origin| guarded.owns_recorded_origin(origin, &input.receipt_id))
            {
                let path = Self::admitted_path(&directory, &input.receipt_id);
                match tokio::fs::symlink_metadata(&path).await {
                    Err(error) if error.kind() == ErrorKind::NotFound => {
                        return Ok(Read::PendingSource);
                    }
                    Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
                    Ok(_) => {}
                }
                inputs.push(
                    self.verify_supervised_root_input_ack(
                        root,
                        &guarded,
                        input,
                        &directory,
                        &filesystem,
                    )
                    .await?,
                );
            }
        }
        drop(filesystem);
        if inputs.is_empty() {
            return Err(invalid("Observer Root outcome has no verified inputs"));
        }
        Ok(Read::Next(bamboo_domain::ObserverSupervisedRootOutcome {
            target_session_id: root.id.clone(),
            target_created_at: root.created_at,
            sequence: fact.sequence,
            run_id: fact.run_id.clone(),
            status: fact.result.clone().expect("filtered result"),
            inputs,
        }))
    }

    async fn load_managed_root_main(
        &self,
        authority: &crate::v2::CurrentUserTargetGuard,
    ) -> Result<bamboo_domain::Session, SessionInboxError> {
        let target = &authority.reference;
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let root = self
            .sessions
            .load_execution_admission_unchecked(&target.session_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?
            .ok_or_else(|| invalid("Root outcome source disappeared"))?;
        if let Some(outcomes) = root
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
        {
            outcomes.validate().map_err(invalid)?;
            if outcomes.root_session_id != target.session_id
                || outcomes.root_created_at != target.created_at
            {
                return Err(invalid("Root outcome source lifetime differs"));
            }
        }
        Ok(root)
    }

    /// Read a selected input's unique recorded run under the original
    /// Supervisor's authority. An ACK for the delivery and its exact Main
    /// evidence must both survive. This read never changes the activation.
    pub async fn read_managed_root_admission(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        receipt: &SessionInboxReceipt,
    ) -> Result<Option<bamboo_domain::ManagedRootAdmission>, SessionInboxError> {
        let authority = Arc::new(
            self.sessions
                .lock_unscoped_supervisor_root(caller, supervisor, target)
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?,
        );
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let root = self.load_managed_root_main(&authority).await?;
        let Some((fact, input)) = root
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
            .and_then(|outcomes| outcomes.unique_input_run(receipt))
        else {
            return Ok(None);
        };
        if !bamboo_domain::valid_session_run_id(&fact.run_id)
            || root
                .conversation_reset_sha256()
                .map_err(|_| invalid("Root outcome conversation generation is invalid"))?
                != fact.conversation_reset_sha256
        {
            return Ok(None);
        }
        let guarded = GuardedSupervisorRoot::from_sessions(&authority.source, &authority.target)
            .ok_or_else(|| invalid("Root outcome authority is not canonical"))?;
        if !managed_root_input_matches_caller(input, caller, &guarded, false, None) {
            return Ok(None);
        }
        let (inbox, filesystem) = self
            .filesystem_with_authority(
                &target.session_id,
                InboxAuthority::SupervisedRootOutcome {
                    inbox_dir: authority.inbox_dir.clone(),
                    _guard: authority,
                },
            )
            .await?;
        if let Err(error) =
            tokio::fs::symlink_metadata(Self::admitted_path(&inbox, &receipt.id)).await
        {
            return match error.kind() {
                ErrorKind::NotFound => Ok(None),
                _ => Err(SessionInboxError::Storage(error.to_string())),
            };
        }
        let input = self
            .verify_supervised_root_input_ack(&root, &guarded, input, &inbox, &filesystem)
            .await?;
        Ok(Some(bamboo_domain::ManagedRootAdmission {
            target_session_id: root.id.clone(),
            target_created_at: root.created_at,
            run_id: fact.run_id.clone(),
            input,
        }))
    }

    /// Read one exact Root event under the original Supervisor's authority.
    /// Canonical evidence and an owned input ACK are required. This neither delivers an
    /// Inbox message nor consumes the caller's evidence cursor.
    pub async fn read_managed_root_event(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        run_id: &str,
        after_sequence: u64,
        after_blocker_cursor: Option<u64>,
    ) -> Result<bamboo_domain::ManagedRootEventRead, SessionInboxError> {
        let authority = Arc::new(
            self.sessions
                .lock_unscoped_supervisor_root(caller, supervisor, target)
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?,
        );
        let root = self.load_managed_root_main(&authority).await?;
        self.read_managed_root_event_guarded(
            caller,
            ManagedRootEventSelection {
                target,
                run_id,
                after_sequence,
                after_blocker_cursor,
                notifying_input: None,
            },
            &authority,
            &root,
        )
        .await
    }

    async fn read_managed_root_event_guarded(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        selected: ManagedRootEventSelection<'_>,
        authority: &Arc<crate::v2::CurrentUserTargetGuard>,
        root: &bamboo_domain::Session,
    ) -> Result<bamboo_domain::ManagedRootEventRead, SessionInboxError> {
        use bamboo_domain::{
            ManagedRootBlockerEvidence, ManagedRootEvent, ManagedRootEventRead as Read,
            ManagedRootOutcome,
        };
        let ManagedRootEventSelection {
            target,
            run_id,
            after_sequence,
            after_blocker_cursor,
            notifying_input,
        } = selected;
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let Some(outcomes) = root
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
        else {
            return Ok(Read::CaughtUp);
        };
        let Some(fact) = outcomes
            .facts
            .iter()
            .find(|fact| fact.run_id == run_id && fact.sequence > after_sequence)
        else {
            return Ok(Read::CaughtUp);
        };
        if root
            .conversation_reset_sha256()
            .map_err(|_| invalid("Root outcome conversation generation is invalid"))?
            != fact.conversation_reset_sha256
        {
            return Ok(Read::CaughtUp);
        }
        let result = if notifying_input.is_some() {
            fact.material_notification_result(root)
        } else {
            fact.result.clone()
        };
        let result = result.as_ref().filter(|result| {
            **result != bamboo_domain::SupervisedRootOutcomeResult::InterruptedUnknown
        });
        let blocker = after_blocker_cursor.and_then(|cursor| {
            let blocker = root
                .runtime_metadata
                .as_ref()?
                .managed_task_blocker
                .as_ref()?;
            let version = root.task_list_version_meta()?.parse::<u64>().ok()?;
            (blocker.run_id == run_id
                && blocker.cursor > cursor
                && root.task_list.as_ref().is_some_and(|tasks| {
                    tasks.session_id == root.id && blocker.matches_revision(version, tasks)
                }))
            .then_some(blocker)
        });
        if result.is_none() && blocker.is_none() {
            return Ok(Read::CaughtUp);
        }
        let guarded = GuardedSupervisorRoot::from_sessions(&authority.source, &authority.target)
            .ok_or_else(|| invalid("Root outcome authority is not canonical"))?;
        let scoped = matches!(
            authority._send_scope.as_ref(),
            Some(crate::v2::host_session_scope::CurrentUserSendScope::Scoped { .. })
        );
        let mut inputs = match notifying_input {
            Some(receipt_id) => outcomes
                .material_inputs(fact)
                .find(|input| &input.receipt_id == receipt_id)
                .cloned()
                .into_iter()
                .collect(),
            None => fact.inputs.clone(),
        };
        inputs.retain(|input| {
            managed_root_input_matches_caller(input, caller, &guarded, scoped, notifying_input)
        });
        if inputs.is_empty() {
            return Ok(Read::CaughtUp);
        }
        let (inbox, filesystem) = self
            .filesystem_with_authority(
                &target.session_id,
                InboxAuthority::SupervisedRootOutcome {
                    inbox_dir: authority.inbox_dir.clone(),
                    _guard: authority.clone(),
                },
            )
            .await?;
        let mut invalid_ack = None;
        let mut pending_ack = false;
        for input in &inputs {
            match tokio::fs::symlink_metadata(Self::admitted_path(&inbox, &input.receipt_id)).await
            {
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    pending_ack = true;
                    continue;
                }
                Err(error) => {
                    invalid_ack
                        .get_or_insert_with(|| SessionInboxError::Storage(error.to_string()));
                    continue;
                }
                Ok(_) => {}
            }
            match self
                .verify_supervised_root_input_ack(root, &guarded, input, &inbox, &filesystem)
                .await
            {
                Ok(input) => {
                    let event = if let Some(result) = result {
                        ManagedRootEvent::Outcome(ManagedRootOutcome {
                            observed: bamboo_domain::ObserverSupervisedRootOutcome {
                                target_session_id: root.id.clone(),
                                target_created_at: root.created_at,
                                sequence: fact.sequence,
                                run_id: fact.run_id.clone(),
                                status: result.clone(),
                                inputs: vec![input],
                            },
                            final_message: notifying_input
                                .is_none()
                                .then(|| fact.verified_final_message(root).cloned())
                                .flatten(),
                        })
                    } else {
                        let blocker = blocker.expect("filtered blocker");
                        ManagedRootEvent::Blocker(ManagedRootBlockerEvidence {
                            target_session_id: root.id.clone(),
                            target_created_at: root.created_at,
                            run_id: fact.run_id.clone(),
                            cursor: blocker.cursor,
                            task_version: blocker.task_version,
                            task_id: blocker.task_id.clone(),
                        })
                    };
                    return Ok(Read::Next(event));
                }
                Err(error) => {
                    invalid_ack.get_or_insert(error);
                }
            }
        }
        if pending_ack {
            return Ok(Read::PendingSource);
        }
        invalid_ack.map_or(Ok(Read::CaughtUp), Err)
    }

    /// The recorded input is the notification opt-in. Its original scope and
    /// material source remain physically retained through Supervisor delivery.
    pub async fn deliver_managed_root_notification(
        &self,
        selected: &bamboo_domain::ManagedRootNotification,
        now: chrono::DateTime<Utc>,
    ) -> Result<Option<SessionInboxDeliveryReceipt>, SessionInboxError> {
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let bamboo_domain::SessionAuthorityIdentity::Supervisor { incarnation_id } =
            selected.caller.authority_identity
        else {
            return Err(invalid("material notice requires its original Supervisor"));
        };
        let supervisor = bamboo_domain::SupervisorReference {
            session_id: selected.caller.session_id.clone(),
            incarnation_id,
        };
        let send_scope = self
            .sessions
            .retain_current_user_send_scope(&selected.caller)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let mut authority = self
            .sessions
            .try_lock_current_user_target(&supervisor, &selected.target.session_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if !selected.caller.matches_session(&authority.source)
            || selected.target != authority.reference
            || selected.target.kind != bamboo_domain::SessionKind::Root
        {
            return Err(invalid("material notice caller or target changed"));
        }
        self.sessions
            .validate_current_user_send_scope(&send_scope, &authority)
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        authority._send_scope = Some(send_scope);
        let authority = Arc::new(authority);
        let root = self.load_managed_root_main(&authority).await?;
        let observed = self
            .read_managed_root_event_guarded(
                &selected.caller,
                ManagedRootEventSelection {
                    target: &selected.target,
                    run_id: &selected.run_id,
                    after_sequence: selected.after_sequence,
                    after_blocker_cursor: Some(0),
                    notifying_input: Some(&selected.input_receipt_id),
                },
                &authority,
                &root,
            )
            .await?;
        let bamboo_domain::ManagedRootEventRead::Next(event) = observed else {
            return Ok(None);
        };
        match &event {
            bamboo_domain::ManagedRootEvent::Blocker(blocker)
                if selected.blocker_cursor != Some(blocker.cursor) =>
            {
                return Ok(None)
            }
            bamboo_domain::ManagedRootEvent::Outcome(_) if selected.blocker_cursor.is_some() => {
                return Ok(None);
            }
            _ => {}
        }
        let envelope = match event {
            bamboo_domain::ManagedRootEvent::Outcome(outcome) => {
                self.root_outcome_notice(
                    &supervisor,
                    &authority,
                    &root,
                    &outcome.observed,
                    &outcome.observed.inputs[0],
                    now,
                )
                .await?
            }
            bamboo_domain::ManagedRootEvent::Blocker(blocker) => managed_root_blocker_envelope(
                &supervisor,
                authority.source.created_at,
                &blocker,
                &selected.input_receipt_id,
                now,
            ),
        };
        let parent_inbox = self
            .sessions
            .sessions_root_dir()
            .join(&supervisor.session_id)
            .join("inbox");
        self.deliver_with_lifecycle_held_state(
            &envelope,
            InboxAuthority::SupervisedRootOutcome {
                _guard: authority,
                inbox_dir: parent_inbox,
            },
            None,
            Some(SessionInboxActivationIntent::new(
                SessionActivationPolicy::RespectSpecificWait,
            )),
        )
        .await
        .map(Some)
    }

    /// Both outcome writers use the same body for the same admitted input.
    /// Follow-up presentation can include a summary without rewriting the retained body.
    async fn root_outcome_notice(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        authority: &crate::v2::CurrentUserTargetGuard,
        root: &bamboo_domain::Session,
        outcome: &bamboo_domain::ObserverSupervisedRootOutcome,
        input: &bamboo_domain::ObserverSupervisedRootInput,
        now: chrono::DateTime<Utc>,
    ) -> Result<SessionMessageEnvelope, SessionInboxError> {
        let mut envelope = supervised_root_outcome_envelope(
            supervisor,
            authority.source.created_at,
            outcome,
            input,
            now,
        );
        let Some((fact, admitted)) = root
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
            .and_then(|outcomes| {
                let fact = outcomes.facts.iter().find(|fact| {
                    fact.sequence == outcome.sequence && fact.run_id == outcome.run_id
                })?;
                let admitted = fact
                    .inputs
                    .iter()
                    .chain(outcomes.material_inputs(fact))
                    .find(|admitted| {
                        admitted.receipt_id == input.receipt_id
                            && admitted.generation == input.generation
                    })?;
                Some((fact, admitted))
            })
        else {
            return Ok(envelope);
        };
        let format = fact.handoff_format(admitted);
        let subscribed = admitted
            .supervisor_origin
            .as_ref()
            .is_some_and(|origin| origin.material_notifications_requested());
        if format.is_none() && !subscribed {
            return Ok(envelope);
        }
        if root
            .conversation_reset_sha256()
            .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?
            != fact.conversation_reset_sha256
        {
            if format.is_none() {
                return Ok(envelope);
            }
            return Err(SessionInboxError::InvalidClaim(
                "handoff conversation generation changed".into(),
            ));
        }
        let Some((project, present)) = self.material_handoff.get() else {
            if format.is_some() {
                return Err(SessionInboxError::Storage(
                    "managed Session handoff projection is unavailable".into(),
                ));
            }
            return Ok(envelope);
        };
        let bamboo_domain::SessionMessageBody::RuntimeInstruction(instruction) = &mut envelope.body
        else {
            unreachable!("Root outcome envelope has a RuntimeInstruction")
        };
        let mut presented_handoff = None;
        if let Some(format) = format {
            let reference = fact.verified_final_message(root);
            let content = reference.and_then(|reference| {
                root.messages
                    .iter()
                    .find(|message| message.id == reference.message_id)
                    .map(|message| message.content.as_str())
            });
            let text = project(outcome, reference, content, format);
            let final_message =
                if format == bamboo_domain::ManagedRootHandoffFormat::PresentationSummary {
                    presented_handoff = Some(text);
                    // The terminal fact pins the reference. History edits can
                    // change presentation but cannot change delivery identity.
                    fact.final_message.as_ref()
                } else {
                    instruction.content = Some(bamboo_domain::SessionMessageContent::text(text));
                    reference
                };
            if let (Some(data), Some(reference)) = (instruction.data.as_mut(), final_message) {
                data["final_message"] = serde_json::json!(reference);
            }
        }
        if subscribed {
            let handoff_text = presented_handoff.as_deref().or_else(|| {
                instruction
                    .content
                    .as_ref()
                    .filter(|_| format.is_some())
                    .map(|content| content.text.as_str())
            });
            let mut provider_message =
                present(supervisor, root, fact, handoff_text).or_else(|| {
                    presented_handoff.map(|text| bamboo_domain::SessionProviderMessage {
                        content: bamboo_domain::SessionMessageContent::text(text),
                        metadata: Default::default(),
                        never_compress: false,
                    })
                });
            if outcome.status == bamboo_domain::SupervisedRootOutcomeResult::Failed {
                if let (Some(diagnostic), Some(status)) = (
                    self.sessions
                        .managed_root_failure_diagnostic(authority, root, &outcome.run_id)
                        .await,
                    instruction.content.as_ref(),
                ) {
                    // Keep the typed notice and its idempotency identity stable.
                    // The validated diagnostic contains no raw provider output.
                    let message = provider_message.get_or_insert_with(|| {
                        bamboo_domain::SessionProviderMessage {
                            content: status.clone(),
                            metadata: Default::default(),
                            never_compress: false,
                        }
                    });
                    message.content.text.push_str(&format!(
                        "\n\nThe provider reported an error. {}\nCheck the Worker's current run and recorded task effects before deciding whether the same Session can safely continue.",
                        diagnostic.error_message(),
                    ));
                }
            }
            instruction.provider_message = provider_message;
        }
        Ok(envelope)
    }

    /// Publish one immutable Root result through the existing Supervisor
    /// Inbox. The caller supplies selectors only; current authority, Main,
    /// the original input ACK and the final event are all re-read under the
    /// retained physical guards. Repeating this call uses one stable Inbox ID.
    pub(crate) async fn deliver_supervised_root_outcome(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        root_id: &str,
        sequence: u64,
        input_id: &SessionMessageId,
        now: chrono::DateTime<Utc>,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        if caller.session_id != supervisor.session_id
            || caller.authority_identity
                != (bamboo_domain::SessionAuthorityIdentity::Supervisor {
                    incarnation_id: supervisor.incarnation_id,
                })
        {
            return Err(invalid("Root outcome caller differs from Supervisor"));
        }
        let send_scope = self
            .sessions
            .retain_current_user_send_scope(caller)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let scoped = matches!(
            &send_scope,
            crate::v2::host_session_scope::CurrentUserSendScope::Scoped { .. }
        );
        let mut authority = self
            .sessions
            .lock_current_user_target(supervisor, root_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if !caller.matches_session(&authority.source)
            || authority.target.kind != bamboo_domain::SessionKind::Root
        {
            return Err(invalid("Root outcome caller or target changed"));
        }
        self.sessions
            .validate_current_user_send_scope(&send_scope, &authority)
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        authority._send_scope = Some(send_scope);
        let authority = Arc::new(authority);
        let guarded = GuardedSupervisorRoot::from_sessions(&authority.source, &authority.target)
            .ok_or_else(|| invalid("Root outcome authority is not canonical"))?;
        let root = self
            .sessions
            .load_execution_admission_unchecked(root_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?
            .ok_or_else(|| invalid("Root outcome source disappeared"))?;
        let outcomes = root
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
            .ok_or_else(|| invalid("Root outcome facts are unavailable"))?;
        outcomes.validate().map_err(invalid)?;
        if outcomes.root_session_id != root.id || outcomes.root_created_at != root.created_at {
            return Err(invalid("Root outcome source lifetime differs"));
        }
        let fact = outcomes
            .facts
            .iter()
            .find(|fact| fact.sequence == sequence)
            .ok_or_else(|| invalid("Root outcome sequence is unavailable"))?;
        let result = fact
            .result
            .as_ref()
            .ok_or_else(|| invalid("Root outcome has not been finalized"))?;
        let input = fact
            .inputs
            .iter()
            .find(|input| &input.receipt_id == input_id)
            .ok_or_else(|| invalid("Root outcome input is unavailable"))?;
        let origin = input
            .supervisor_origin
            .as_ref()
            .ok_or_else(|| invalid("Root outcome input origin is unknown"))?;
        if origin.original_caller() != Some(caller) || !origin.permits_scope_replay(scoped) {
            return Err(invalid("Root outcome original Host scope is unavailable"));
        }
        let (root_inbox, root_filesystem) = self
            .filesystem_with_authority(
                root_id,
                InboxAuthority::SupervisedRootOutcome {
                    inbox_dir: authority.inbox_dir.clone(),
                    _guard: Arc::clone(&authority),
                },
            )
            .await?;
        let input = self
            .verify_supervised_root_input_ack(&root, &guarded, input, &root_inbox, &root_filesystem)
            .await?;
        drop(root_filesystem);

        let outcome = bamboo_domain::ObserverSupervisedRootOutcome {
            target_session_id: root.id.clone(),
            target_created_at: root.created_at,
            sequence: fact.sequence,
            run_id: fact.run_id.clone(),
            status: result.clone(),
            inputs: vec![input.clone()],
        };
        let event = self
            .root_outcome_notice(supervisor, &authority, &root, &outcome, &input, now)
            .await?;
        let parent_inbox = self
            .sessions
            .sessions_root_dir()
            .join(&supervisor.session_id)
            .join("inbox");
        self.deliver_with_lifecycle_held_state(
            &event,
            InboxAuthority::SupervisedRootOutcome {
                _guard: authority,
                inbox_dir: parent_inbox,
            },
            None,
            Some(SessionInboxActivationIntent::new(
                SessionActivationPolicy::RespectSpecificWait,
            )),
        )
        .await
    }

    /// Deliver all verified Supervisor inputs for the next pending status.
    /// Each attempt reuses its original executing caller and the ordinary
    /// current send-scope guard. A partial delivery is retried by exact ID.
    pub async fn deliver_observer_root_outcome_to_supervisor(
        &self,
        observer: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target_id: &str,
        sequence: u64,
        now: chrono::DateTime<Utc>,
    ) -> Result<Option<Vec<SessionInboxDeliveryReceipt>>, SessionInboxError> {
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let observed = self
            .read_observer_root_outcome(observer, supervisor, target_id, true, None)
            .await?;
        let observed = match observed {
            bamboo_domain::ObserverRootOutcomeRead::Next(observed) => observed,
            bamboo_domain::ObserverRootOutcomeRead::PendingSource => return Ok(None),
            _ => return Err(invalid("Observer has no next Root outcome")),
        };
        if observed.sequence != sequence {
            return Err(invalid("Observer Root outcome position changed"));
        }
        let authority = self
            .sessions
            .observer_root_outcome_authority(observer, supervisor, target_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if authority.pending.as_ref().is_none_or(|pending| {
            pending.target_session_id != target_id
                || pending.root_outcome.as_ref().is_none_or(|position| {
                    position.root_created_at != observed.target_created_at
                        || position.sequence != sequence
                })
        }) {
            return Err(invalid("Observer pending Root outcome changed"));
        }
        let facts = authority
            .main
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
            .ok_or_else(|| invalid("Root outcome source disappeared"))?;
        let fact = facts
            .facts
            .iter()
            .find(|fact| fact.sequence == sequence && fact.run_id == observed.run_id)
            .ok_or_else(|| invalid("Root outcome changed before delivery"))?;
        let mut deliveries = Vec::with_capacity(observed.inputs.len());
        for verified in &observed.inputs {
            let input = fact
                .inputs
                .iter()
                .find(|input| {
                    input.receipt_id == verified.receipt_id
                        && input.generation == verified.generation
                })
                .ok_or_else(|| invalid("Root outcome input changed before delivery"))?;
            let origin = input
                .supervisor_origin
                .as_ref()
                .ok_or_else(|| invalid("Root outcome origin disappeared"))?;
            let caller = origin
                .original_caller()
                .ok_or_else(|| invalid("original Supervisor caller is unavailable"))?;
            deliveries.push((caller.clone(), verified.receipt_id.clone()));
        }
        // The direct port reacquires ordered Supervisor/Root guards. Do not
        // retain the Observer guard across that acquisition.
        drop(authority);
        let mut receipts = Vec::with_capacity(deliveries.len());
        for (caller, input_id) in deliveries {
            receipts.push(
                self.deliver_supervised_root_outcome(
                    &caller, supervisor, target_id, sequence, &input_id, now,
                )
                .await?,
            );
        }
        Ok(Some(receipts))
    }

    /// Deliver only the currently persisted canonical pending observation. The
    /// same authority guard spans physical admission and producer publication.
    pub async fn deliver_supervisor_observation(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        observer_id: &str,
        now: chrono::DateTime<Utc>,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        let authority = self
            .sessions
            .begin_observer_notice(supervisor, observer_id, now)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if !authority.supervisor_receipts.is_empty() {
            let (parent_inbox, parent_filesystem) = self
                .filesystem_with_authority(
                    &supervisor.session_id,
                    InboxAuthority::ObserverSupervisorReceipt {
                        inbox_dir: authority.supervisor_inbox_dir.clone(),
                        _guard: Arc::clone(&authority),
                    },
                )
                .await?;
            let intent = Some(SessionInboxActivationIntent::new(
                SessionActivationPolicy::RespectSpecificWait,
            ));
            for event in &authority.supervisor_receipts {
                let receipt = Self::lookup_receipt(
                    &parent_inbox,
                    event,
                    intent.clone(),
                    &parent_filesystem,
                    ReceiptLookupMode::ObserverProof {
                        max_bytes: self.max_transport_bytes(),
                        anchor: self.sessions.bamboo_home_dir(),
                    },
                    None,
                )
                .await?;
                if receipt.is_none_or(|(receipt, _)| receipt.delivery.generation == 0) {
                    return Err(SessionInboxError::InvalidClaim(
                        "Observer Root outcome lacks its Supervisor Inbox receipt".into(),
                    ));
                }
            }
            drop(parent_filesystem);
        }
        let receipt = self
            .deliver_with_lifecycle_held_state(
                &authority.envelope,
                InboxAuthority::Observer {
                    _guard: Arc::clone(&authority),
                },
                None,
                Some(SessionInboxActivationIntent::new(
                    SessionActivationPolicy::RespectSpecificWait,
                )),
            )
            .await?;
        #[cfg(any(test, feature = "test-utils"))]
        if self
            .observer_cursor_failure
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(SessionInboxError::Storage(
                "injected interruption after Observer Inbox receipt".into(),
            ));
        }
        #[cfg(any(test, feature = "test-utils"))]
        if let Some((reached, resume)) = &self.observer_cursor_pause {
            reached.notify_one();
            resume.notified().await;
        }
        self.sessions
            .finish_observer_notice(&authority, &receipt.delivery, now)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        Ok(receipt)
    }

    /// Only the canonical terminal diagnostic can enter the original parent
    /// Maildir. A real receipt precedes its protected reported checkpoint.
    pub async fn deliver_supervisor_observer_fault(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        observer_id: &str,
        now: chrono::DateTime<Utc>,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        let authority = match self
            .sessions
            .begin_observer_fault(supervisor, observer_id, now)
            .await
        {
            Ok(authority) => authority,
            Err(error) => {
                self.sessions
                    .record_observer_fault_delivery_failure(supervisor, observer_id, now)
                    .await
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                return Err(SessionInboxError::Storage(error.to_string()));
            }
        };
        let result = self
            .deliver_with_lifecycle_held_state(
                &authority.envelope,
                InboxAuthority::Observer {
                    _guard: Arc::clone(&authority),
                },
                None,
                Some(SessionInboxActivationIntent::new(
                    SessionActivationPolicy::RespectSpecificWait,
                )),
            )
            .await;
        let receipt = match result {
            Ok(receipt) => receipt,
            Err(error) => {
                self.sessions
                    .finish_observer_fault(&authority, None, now)
                    .await
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                return Err(error);
            }
        };
        #[cfg(any(test, feature = "test-utils"))]
        if self
            .observer_fault_failure
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(SessionInboxError::Storage(
                "injected interruption after parent diagnostic receipt".into(),
            ));
        }
        self.sessions
            .finish_observer_fault(&authority, Some(&receipt.delivery), now)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        Ok(receipt)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn interrupt_next_observer_fault_checkpoint_for_testing(&self) {
        self.observer_fault_failure
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Deterministic crash boundary for real-Maildir integration fixtures. It
    /// never fabricates a receipt or changes the production transition.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn interrupt_next_observer_cursor_for_testing(&self) {
        self.observer_cursor_failure
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Pause a test-owned producer after the real Inbox commit, while the
    /// original authority guards are still held and before cursor publication.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn pause_observer_cursor_for_testing(
        &mut self,
        reached: Arc<tokio::sync::Notify>,
        resume: Arc<tokio::sync::Notify>,
    ) {
        self.observer_cursor_pause = Some((reached, resume));
    }

    /// Expire the persisted transport lease before its initial move into cur.
    #[cfg(feature = "test-utils")]
    pub fn expire_next_root_claim_move_for_testing(&self) -> Arc<tokio::sync::Notify> {
        self.expire_next_root_lease_for_testing(RootLeasePhase::ClaimMove)
    }

    /// Cross the Inbox lease boundary after the next owned Root receipt commits.
    #[cfg(feature = "test-utils")]
    pub fn expire_next_root_ack_cleanup_for_testing(&self) -> Arc<tokio::sync::Notify> {
        self.expire_next_root_lease_for_testing(RootLeasePhase::AckCleanup)
    }

    /// Checkpoint Main, then expire before writing the permanent Root receipt.
    #[cfg(feature = "test-utils")]
    pub fn expire_next_root_ack_receipt_for_testing(&self) -> Arc<tokio::sync::Notify> {
        self.expire_next_root_lease_for_testing(RootLeasePhase::AckReceipt)
    }

    #[cfg(feature = "test-utils")]
    fn expire_next_root_lease_for_testing(
        &self,
        phase: RootLeasePhase,
    ) -> Arc<tokio::sync::Notify> {
        let expired = Arc::new(tokio::sync::Notify::new());
        let previous = self
            .root_lease_expiry
            .lock()
            .unwrap()
            .replace(RootLeaseExpiry {
                phase,
                expired: expired.clone(),
            });
        assert!(
            previous.is_none(),
            "a Root lease expiry fixture is already armed"
        );
        expired
    }

    #[cfg(feature = "test-utils")]
    async fn wait_for_root_lease_expiry_for_testing(
        &self,
        lease: Option<&StoredLease>,
        phase: RootLeasePhase,
    ) {
        let Some(lease) = lease.filter(|_| self.root_owner.is_some()) else {
            return;
        };
        let expired = {
            let mut armed = self.root_lease_expiry.lock().unwrap();
            if armed.as_ref().is_some_and(|pause| pause.phase == phase) {
                armed.take().map(|pause| pause.expired)
            } else {
                None
            }
        };
        if let Some(expired) = expired {
            wait_for_root_lease_deadline(lease.expires_at_for_testing(), Utc::now).await;
            expired.notify_one();
        }
    }

    /// Read the real permanent receipt and validate this envelope's existing
    /// idempotency semantics. This helper neither delivers nor acknowledges.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn admitted_receipt_for_testing(
        &self,
        envelope: &SessionMessageEnvelope,
    ) -> Result<
        Option<(
            SessionInboxReceipt,
            Option<SessionInboxActivationIntent>,
            Option<SessionActivationPolicy>,
        )>,
        SessionInboxError,
    > {
        let _lifecycle = self.lock_lifecycle().await?;
        let dir = self.inbox_dir(&envelope.target_session_id).await?;
        Self::admitted_receipt(&dir, envelope).await.map(|receipt| {
            receipt.map(|receipt| {
                let policy = receipt
                    .lease
                    .as_ref()
                    .map(StoredLease::effective_policy_for_testing);
                (receipt.delivery, receipt.intent, policy)
            })
        })
    }

    pub(crate) fn bind_root_owner(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        sessions_dir: &Path,
    ) -> std::io::Result<Self> {
        if self.sessions.root_sessions_directory() != sessions_dir {
            return Err(std::io::Error::other(
                "Root Inbox belongs to a different storage directory",
            ));
        }
        let mut bound = self.clone();
        bound.root_owner = Some(owner.clone());
        bound.child_owner = None;
        Ok(bound)
    }

    pub(crate) fn bind_child_owner(
        &self,
        owner: &bamboo_domain::ChildActorRuntimeWrite,
        sessions_dir: &Path,
    ) -> std::io::Result<Self> {
        if self.sessions.root_sessions_directory() != sessions_dir {
            return Err(std::io::Error::other(
                "Child Inbox belongs to a different storage directory",
            ));
        }
        let mut bound = self.clone();
        bound.root_owner = None;
        bound.child_owner = Some(owner.clone());
        Ok(bound)
    }

    #[cfg(test)]
    pub(crate) fn with_owned_filesystem_hook_for_test(
        &self,
        hook: Arc<dyn Fn(&str, &Path) -> std::io::Result<()> + Send + Sync>,
    ) -> Self {
        let mut inbox = self.clone();
        inbox.owned_fs_hook = Some(hook);
        inbox
    }

    /// Storage-only opt-in; this result is not provider or worker admission.
    pub async fn checkpoint_actor_input(
        &self,
        request: crate::ActorInputCheckpoint,
    ) -> Result<crate::ActorInputCheckpointResult, crate::ActorInputCheckpointError> {
        self.sessions
            .checkpoint_owned_input(self.clone(), request)
            .await
    }

    pub(crate) async fn actor_input_filesystem(
        &self,
        target: &str,
        guards: Arc<crate::v2::ActorInputGuards>,
    ) -> Result<(PathBuf, OwnedFilesystem), SessionInboxError> {
        self.filesystem_with_authority(target, InboxAuthority::Actor { _guard: guards })
            .await
    }

    /// Prove the exact, unclaimed notice under the physical Session and Inbox
    /// locks. Hold the returned Inbox authority until the wait is committed.
    pub(crate) async fn retain_staged_child_wait_expiry(
        &self,
        sessions_dir: &Path,
        envelope: &SessionMessageEnvelope,
        receipt: &SessionInboxReceipt,
        physical: Arc<crate::v2::DefaultWriterPhysicalGuards>,
    ) -> Result<Option<OwnedFilesystem>, SessionInboxError> {
        if envelope.id != receipt.id
            || receipt.generation == 0
            || receipt.generation > i64::MAX as u64
        {
            return Ok(None);
        }
        if self.sessions.root_sessions_directory() != sessions_dir {
            return Err(SessionInboxError::InvalidClaim(
                "Root child wait expiry Inbox belongs to another store".into(),
            ));
        }
        let (dir, filesystem) = self
            .filesystem_with_authority(
                &envelope.target_session_id,
                InboxAuthority::Root { _guard: physical },
            )
            .await?;
        if dir
            != sessions_dir
                .join(&envelope.target_session_id)
                .join(INBOX_DIR)
        {
            return Err(SessionInboxError::InvalidClaim(
                "Root child wait expiry Inbox directory changed".into(),
            ));
        }
        let expected = Self::wrapper(envelope, receipt.generation, None);
        let admitted = Self::admitted_path(&dir, &receipt.id);
        let found = filesystem
            .has_staged_child_wait_expiry(&dir, expected, admitted, self.max_transport_bytes())
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        Ok(found.then_some(filesystem))
    }

    pub(crate) async fn lock_unowned_actor_claims(
        &self,
        target: &str,
    ) -> Result<UnownedActorClaimGuard, SessionInboxError> {
        let dir = self.inbox_dir(target).await?;
        let (process, file) = self.lock_operation(&dir).await?;
        if Self::owned_enabled(&dir).await? {
            return Err(SessionInboxError::InvalidClaim(
                "unowned Actor claim required".into(),
            ));
        }
        Ok(UnownedActorClaimGuard {
            _process: process,
            _file: file,
            dir,
            target: target.to_owned(),
            max_transport_bytes: self.max_transport_bytes(),
        })
    }

    pub fn limits(&self) -> SessionInboxLimits {
        self.limits
    }

    fn max_transport_bytes(&self) -> usize {
        self.limits
            .max_payload_bytes
            .saturating_mul(8)
            .saturating_add(4096)
            .min(MAX_INTENT_TRANSPORT_BYTES)
    }

    fn process_lock(&self, dir: &Path) -> Arc<AsyncMutex<()>> {
        let key = dir.to_path_buf();
        let mut locks = self
            .operation_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        locks.retain(|_, lock| lock.strong_count() > 0);
        match locks.get(&key).and_then(Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(AsyncMutex::new(()));
                locks.insert(key, Arc::downgrade(&lock));
                lock
            }
        }
    }

    async fn lock_process(&self, dir: &Path) -> OwnedMutexGuard<()> {
        self.process_lock(dir).lock_owned().await
    }

    async fn lock_file(dir: &Path) -> Result<FileOperationLock, SessionInboxError> {
        let path = dir.to_owned();
        tokio::task::spawn_blocking(move || {
            // Legacy queue operations take the same advisory lock as retained
            // Inbox writers. Open the lock name relative to the Inbox handle so
            // a link at either name fails closed during acquisition.
            let anchor = anchor::InboxAnchor::acquire(&path).map_err(|error| {
                SessionInboxError::Storage(format!(
                    "create session inbox directory {}: {error}",
                    path.display()
                ))
            })?;
            let file = anchor.open_lock(OPERATION_LOCK_FILE).map_err(|error| {
                SessionInboxError::Storage(format!(
                    "open session inbox lock {}: {error}",
                    path.display()
                ))
            })?;
            file.lock_exclusive().map_err(|error| {
                SessionInboxError::Storage(format!(
                    "lock session inbox {}: {error}",
                    path.display()
                ))
            })?;
            Ok(FileOperationLock(file))
        })
        .await
        .map_err(|error| SessionInboxError::Storage(format!("join inbox lock task: {error}")))?
    }

    async fn lock_operation(
        &self,
        dir: &Path,
    ) -> Result<(OwnedMutexGuard<()>, FileOperationLock), SessionInboxError> {
        // Advisory locks do not reliably serialize two file descriptors in one
        // process on every platform. The path-keyed process mutex covers that
        // case; the file lock coordinates separate Bamboo processes.
        let process = self.lock_process(dir).await;
        let file = Self::lock_file(dir).await?;
        Ok((process, file))
    }

    async fn lock_lifecycle(
        &self,
    ) -> Result<crate::v2::SessionLifecycleReadGuard, SessionInboxError> {
        self.sessions
            .lock_session_lifecycle_shared()
            .await
            .map_err(|error| {
                SessionInboxError::Storage(format!(
                    "lock session lifecycle for inbox operation: {error}"
                ))
            })
    }

    async fn inbox_dir(&self, session_id: &str) -> Result<PathBuf, SessionInboxError> {
        let session_dir = if let Some(owner) = &self.child_owner {
            if session_id != owner.fence.actor_id {
                return Err(SessionInboxError::InvalidClaim(
                    "Child Inbox target differs from its owner".into(),
                ));
            }
            // A bound execution uses its canonical physical tree, never a
            // stale mutable index hint from another Store instance.
            self.sessions
                .sessions_root_dir()
                .join(&owner.root_session_id)
                .join("children")
                .join(session_id)
        } else {
            let rel = self
                .sessions
                .resolve_rel_path(session_id)
                .await
                .ok_or_else(|| SessionInboxError::TargetNotFound(session_id.to_string()))?;
            self.sessions.bamboo_home_dir().join(rel)
        };
        match tokio::fs::try_exists(session_dir.join("session.json")).await {
            Ok(true) => Ok(session_dir.join(INBOX_DIR)),
            Ok(false) => Err(SessionInboxError::TargetNotFound(session_id.to_string())),
            Err(error) => Err(SessionInboxError::Storage(format!(
                "validate SessionInbox target {session_id}: {error}"
            ))),
        }
    }

    async fn read_generation(dir: &Path) -> Result<u64, SessionInboxError> {
        let path = dir.join(GENERATION_FILE);
        match tokio::fs::read_to_string(&path).await {
            Ok(raw) => raw.trim().parse::<u64>().map_err(|error| {
                SessionInboxError::Storage(format!(
                    "decode inbox generation {}: {error}",
                    path.display()
                ))
            }),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
            Err(error) => Err(SessionInboxError::Storage(format!(
                "read inbox generation {}: {error}",
                path.display()
            ))),
        }
    }

    async fn next_generation(
        dir: &Path,
        filesystem: &OwnedFilesystem,
    ) -> Result<u64, SessionInboxError> {
        let next = Self::read_generation(dir).await?.saturating_add(1);
        filesystem
            .write(&dir.join(GENERATION_FILE), next.to_string().as_bytes())
            .await
            .map_err(|error| {
                SessionInboxError::Storage(format!("persist inbox generation: {error}"))
            })?;
        Ok(next)
    }

    async fn read_activation_generation(dir: &Path) -> Result<u64, SessionInboxError> {
        Self::read_activation_watermark(dir)
            .await
            .map(|(generation, _)| generation)
    }

    async fn read_activation_watermark(dir: &Path) -> Result<(u64, bool), SessionInboxError> {
        let path = dir.join(ACTIVATION_GENERATION_FILE);
        match tokio::fs::read_to_string(&path).await {
            Ok(raw) => {
                if let Ok(generation) = raw.trim().parse::<u64>() {
                    return Ok((generation, false));
                }
                let watermark: VersionedActivationWatermark =
                    serde_json::from_str(&raw).map_err(|_| {
                        SessionInboxError::Storage("invalid inbox activation watermark".into())
                    })?;
                if !matches!(watermark.version, 2 | 3) {
                    return Err(SessionInboxError::Storage(
                        "unsupported inbox activation watermark version".into(),
                    ));
                }
                if watermark.version == 3 && watermark.interrupt_snapshot.is_none() {
                    return Err(SessionInboxError::Storage(
                        "owned watermark lacks interrupt snapshot".into(),
                    ));
                }
                Ok((watermark.generation, true))
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Ok((0, false)),
            Err(error) => Err(SessionInboxError::Storage(format!(
                "read inbox activation generation {}: {error}",
                path.display()
            ))),
        }
    }

    async fn write_activation_watermark(
        dir: &Path,
        generation: u64,
        versioned: bool,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        let owned = Self::owned_enabled(dir).await?;
        let bytes = if versioned {
            serde_json::to_vec(&VersionedActivationWatermark {
                version: if owned { 3 } else { 2 },
                generation,
                interrupt_snapshot: if owned {
                    Some(Self::read_interrupt_generation(dir).await?)
                } else {
                    None
                },
            })
            .map_err(|_| SessionInboxError::Storage("encode inbox activation watermark".into()))?
        } else {
            generation.to_string().into_bytes()
        };
        filesystem
            .write(&dir.join(ACTIVATION_GENERATION_FILE), &bytes)
            .await
            .map_err(|error| {
                SessionInboxError::Storage(format!("persist inbox activation generation: {error}"))
            })
    }

    async fn read_interrupt_generation(dir: &Path) -> Result<u64, SessionInboxError> {
        let path = dir.join(INTERRUPT_GENERATION_FILE);
        match tokio::fs::read_to_string(&path).await {
            Ok(raw) => {
                if let Ok(generation) = raw.trim().parse::<u64>() {
                    return Ok(Self::activation_interrupt_snapshot(dir)
                        .await?
                        .unwrap_or(generation));
                }
                let watermark: VersionedActivationWatermark =
                    serde_json::from_str(&raw).map_err(|_| {
                        SessionInboxError::Storage("invalid inbox interrupt watermark".into())
                    })?;
                if watermark.version != 3 {
                    return Err(SessionInboxError::Storage(
                        "unsupported inbox interrupt watermark version".into(),
                    ));
                }
                Ok(watermark.generation)
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                Ok(Self::activation_interrupt_snapshot(dir).await?.unwrap_or(0))
            }
            Err(error) => Err(SessionInboxError::Storage(format!(
                "read inbox interrupt generation {}: {error}",
                path.display()
            ))),
        }
    }

    async fn oldest_backlog_generation(
        dir: &Path,
        filesystem: &OwnedFilesystem,
    ) -> Result<Option<u64>, SessionInboxError> {
        let mut oldest = None;
        for queue in ["new", "cur"] {
            for (generation, _, _) in Self::owned_queue_entries(dir, queue, filesystem).await? {
                oldest = Some(oldest.map_or(generation, |current: u64| current.min(generation)));
            }
        }
        Ok(oldest)
    }

    pub(crate) fn work_peer_binding_digest(binding: &str) -> String {
        hex::encode(Sha256::digest(binding.as_bytes()))
    }

    fn wrapper(
        envelope: &SessionMessageEnvelope,
        generation: u64,
        intent: Option<SessionInboxActivationIntent>,
    ) -> InboxMessage {
        let from = match &envelope.source {
            SessionMessageSource::User => AgentRef {
                session_id: "user".to_string(),
                role: None,
            },
            SessionMessageSource::Session { session_id } => AgentRef {
                session_id: session_id.clone(),
                role: None,
            },
            SessionMessageSource::Runtime { subsystem } => AgentRef {
                session_id: format!("runtime:{subsystem}"),
                role: None,
            },
        };
        // The Maildir filename sorts on this transport timestamp. The original
        // sender timestamp remains intact inside the typed envelope body.
        let transport_time = Utc.timestamp_nanos(generation.min(i64::MAX as u64) as i64);
        let mut body = serde_json::to_value(envelope).unwrap_or(serde_json::Value::Null);
        if let (Some(intent), Some(fields)) = (intent, body.as_object_mut()) {
            // Provider admission strips this transport-owned field. Maildir
            // publishes permission with the message in the same rename.
            fields.insert(
                ACTIVATION_INTENT_KEY.into(),
                serde_json::to_value(intent).expect("activation intent serialization"),
            );
        }
        InboxMessage {
            // Maildir filenames include MsgId. Hashing keeps the filename well
            // below NAME_MAX even when the accepted logical id is 256 bytes.
            // The original id remains authoritative inside the envelope.
            id: MsgId(format!(
                "sm-{}",
                base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .encode(Sha256::digest(envelope.id.as_str().as_bytes()))
            )),
            from,
            kind: InboxKind::SessionEnvelope,
            body,
            created_at: transport_time,
            correlation_id: envelope
                .correlation_id
                .as_ref()
                .map(|value| MsgId(value.clone())),
        }
    }

    fn pending_transport_name(wrapper: &InboxMessage) -> String {
        let nanos = wrapper.created_at.timestamp_nanos_opt().unwrap_or(0).max(0);
        format!("{nanos:020}-{}.json", wrapper.id.0)
    }

    fn activation_intent(
        body: &serde_json::Value,
    ) -> Result<Option<SessionInboxActivationIntent>, SessionInboxError> {
        Self::activation_intent_field(body, ACTIVATION_INTENT_KEY)
    }

    fn activation_intent_field(
        body: &serde_json::Value,
        key: &str,
    ) -> Result<Option<SessionInboxActivationIntent>, SessionInboxError> {
        let Some(raw) = body.get(key) else {
            return Ok(None);
        };
        let intent: SessionInboxActivationIntent =
            serde_json::from_value(raw.clone()).map_err(|_| {
                SessionInboxError::InvalidClaim("invalid SessionInbox activation intent".into())
            })?;
        intent.policy()?;
        Ok(Some(intent))
    }

    /// Coordinator promotion is separate from immutable delivery intent, so
    /// a staged producer can retry its original envelope before or after ACK.
    fn message_activation_intent(
        body: &serde_json::Value,
    ) -> Result<Option<SessionInboxActivationIntent>, SessionInboxError> {
        let original = Self::activation_intent(body)?;
        let coordinator = Self::activation_intent_field(body, COORDINATOR_INTENT_KEY)?;
        // Explicit peer intent cannot be promoted by another producer's broad
        // prefix or per-message steering grant. It keeps its wait policy.
        if original
            .as_ref()
            .is_some_and(|intent| intent.delivery().is_some())
        {
            return Ok(original);
        }
        if [original.as_ref(), coordinator.as_ref()]
            .into_iter()
            .flatten()
            .any(|intent| {
                intent.policy().ok() == Some(SessionActivationPolicy::InterruptSpecificWait)
            })
        {
            Ok(Some(SessionInboxActivationIntent::new(
                SessionActivationPolicy::InterruptSpecificWait,
            )))
        } else {
            Ok(original.or(coordinator))
        }
    }

    /// An immediate grant applies to one message, never an earlier sibling.
    fn eligible(
        generation: u64,
        prefix: u64,
        intent: Option<SessionInboxActivationIntent>,
    ) -> bool {
        generation > 0 && (generation <= prefix || intent.is_some())
    }

    /// Claimability and permission to schedule a new run are distinct.
    fn wake_eligible(
        generation: u64,
        prefix: u64,
        intent: Option<SessionInboxActivationIntent>,
    ) -> bool {
        !intent.as_ref().is_some_and(|intent| intent.is_queue_only())
            && Self::eligible(generation, prefix, intent)
    }

    fn effective_activation_policy(
        generation: u64,
        prefix: u64,
        interrupt_prefix: u64,
        intent: Option<SessionInboxActivationIntent>,
    ) -> Result<SessionActivationPolicy, SessionInboxError> {
        if intent
            .as_ref()
            .is_some_and(|intent| intent.delivery().is_some())
        {
            return Ok(SessionActivationPolicy::RespectSpecificWait);
        }
        let own_interrupt = intent.as_ref().map(|intent| intent.policy()).transpose()?
            == Some(SessionActivationPolicy::InterruptSpecificWait);
        Ok(
            if own_interrupt || (generation <= prefix && generation <= interrupt_prefix) {
                SessionActivationPolicy::InterruptSpecificWait
            } else {
                SessionActivationPolicy::RespectSpecificWait
            },
        )
    }

    async fn queue_intent(
        &self,
        path: &Path,
        versioned: bool,
        terminal_receipt: Option<(&Path, &str, u64)>,
    ) -> Result<(Option<SessionInboxActivationIntent>, bool), SessionInboxError> {
        let file = tokio::fs::File::open(path).await.map_err(|error| {
            SessionInboxError::Storage(format!("read inbox activation intent: {error}"))
        })?;
        let limit = self.max_transport_bytes();
        let size = file
            .metadata()
            .await
            .map_err(|error| {
                SessionInboxError::Storage(format!("inspect inbox activation bytes: {error}"))
            })?
            .len();
        if size > limit as u64 {
            return Err(SessionInboxError::InvalidClaim(
                "inbox activation scan exceeds byte limit".into(),
            ));
        }
        #[cfg(test)]
        if let Some((entered, release)) = &self.intent_scan_pause {
            entered.notify_one();
            release.notified().await;
        }
        // Metadata is only a precheck: growth after stat must not bypass the
        // bound, even when the transport subsequently fails JSON decoding.
        let mut bytes = Vec::new();
        file.take(limit as u64 + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|error| {
                SessionInboxError::Storage(format!("read inbox activation bytes: {error}"))
            })?;
        if bytes.len() > limit {
            return Err(SessionInboxError::InvalidClaim(
                "inbox activation scan exceeds byte limit".into(),
            ));
        }
        // Corrupt legacy transports remain claim-time quarantine work. Their
        // presence alone must never grant immediate execution permission.
        let Ok((wrapper, lease)) = Self::decode_owned_wrapper(&bytes) else {
            return Ok((None, false));
        };
        if lease.is_some()
            && !Self::owned_enabled(path.parent().and_then(Path::parent).ok_or_else(|| {
                SessionInboxError::InvalidClaim("invalid inbox queue path".into())
            })?)
            .await?
        {
            return Err(SessionInboxError::InvalidClaim(
                "owned lease requires v3 watermarks".into(),
            ));
        }
        if wrapper.kind != InboxKind::SessionEnvelope {
            return Ok((None, false));
        }
        let intent = Self::message_activation_intent(&wrapper.body)?;
        if intent.is_some() && !versioned {
            return Err(SessionInboxError::InvalidClaim(
                "activation intent requires its v2 watermark".into(),
            ));
        }
        // Wake inspection must agree with exact lease readiness after an ACK
        // receipt commits but cur removal fails. Claims keep their existing
        // cleanup path; inspection never removes or reclaims an item.
        let mut acknowledged = false;
        if let Some((dir, target, generation)) = terminal_receipt {
            if let Ok(envelope) =
                serde_json::from_value::<SessionMessageEnvelope>(wrapper.body.clone())
            {
                if let Some(receipt) = Self::admitted_receipt(dir, &envelope).await? {
                    if envelope.target_session_id != target
                        || receipt.delivery.generation != generation
                        || receipt.intent != Self::activation_intent(&wrapper.body)?
                        || !StoredLease::same_optional_identity(
                            receipt.lease.as_ref(),
                            lease.as_ref(),
                        )
                    {
                        return Err(SessionInboxError::InvalidClaim(
                            "Inbox terminal lease mismatch".into(),
                        ));
                    }
                    acknowledged = true;
                }
            }
        }
        Ok((intent, acknowledged))
    }

    fn claim_generation(claim_id: &str) -> Result<u64, SessionInboxError> {
        claim_id
            .split_once('-')
            .and_then(|(prefix, _)| prefix.parse::<u64>().ok())
            .filter(|generation| *generation > 0)
            .ok_or_else(|| {
                SessionInboxError::InvalidClaim(format!(
                    "claim filename has no ordered generation: {claim_id}"
                ))
            })
    }

    fn admitted_path(dir: &Path, id: &SessionMessageId) -> PathBuf {
        // Fixed-size digest avoids an admitted tombstone filename exceeding
        // NAME_MAX for a valid maximum-length id. The receipt body retains and
        // verifies the original id, so a theoretical hash collision fails
        // closed rather than silently aliasing a receipt.
        let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(id.as_str().as_bytes()));
        dir.join(ADMITTED_DIR).join(format!("{encoded}.json"))
    }

    /// Observe the immutable ACK while the caller owns the Root writer.
    pub(crate) async fn has_owned_admitted_receipt(
        session_dir: &Path,
        id: &SessionMessageId,
        generation: u64,
    ) -> bool {
        let path = Self::admitted_path(&session_dir.join(INBOX_DIR), id);
        let mode = ReceiptLookupMode::Observe {
            max_bytes: 64 * 1024,
        };
        Self::read_receipt_bytes_retaining(&path, mode, None)
            .await
            .ok()
            .and_then(|bytes| {
                let stored: AdmittedInputReceipt<'_> = serde_json::from_slice(&bytes).ok()?;
                Some(
                    &stored.id == id
                        && stored.generation == generation
                        && stored.session_inbox_lease.is_some(),
                )
            })
            .unwrap_or(false)
    }

    fn check_ticket_input(
        target: &bamboo_domain::Session,
        expected_dispatch: Option<&str>,
    ) -> Result<(), SessionInboxError> {
        // A previously captured target selector can predate an owner binding.
        // Check under the delivery locks before any notification or write.
        if target
            .metadata
            .get(bamboo_domain::session::inbox::TICKET_DISPATCH_KEY)
            .map(String::as_str)
            != expected_dispatch
        {
            return Err(SessionInboxError::InvalidClaim(
                "tracked_work: inspect the Ticket and its Assignment before continuing".into(),
            ));
        }
        Ok(())
    }

    fn validate_peer_route(
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        reply_to: Option<&SessionMessageEnvelope>,
    ) -> Result<(), SessionInboxError> {
        Self::validate_peer_ids(envelope, &source.actor_id, &target.actor_id, reply_to)
    }

    fn validate_peer_ids(
        envelope: &SessionMessageEnvelope,
        source_id: &str,
        target_id: &str,
        reply_to: Option<&SessionMessageEnvelope>,
    ) -> Result<(), SessionInboxError> {
        let reply_route_matches = match (&envelope.in_reply_to, reply_to) {
            (None, None) => true,
            (Some(id), Some(proof)) => {
                id == &proof.id
                    && proof.kind == bamboo_domain::SessionMessageKind::PeerMessage
                    && proof.thread_id.is_some()
                    && proof.thread_id == envelope.thread_id
                    && proof.target_session_id == source_id
                    && proof.source
                        == (SessionMessageSource::Session {
                            session_id: target_id.to_owned(),
                        })
            }
            _ => false,
        };
        if !reply_route_matches
            || envelope.source
                != (SessionMessageSource::Session {
                    session_id: source_id.to_owned(),
                })
            || envelope.target_session_id != target_id
            || envelope.kind != bamboo_domain::SessionMessageKind::PeerMessage
        {
            return Err(SessionInboxError::InvalidClaim(
                "peer delivery identity differs from its observations".into(),
            ));
        }
        Ok(())
    }

    fn validate_peer_text(
        envelope: &SessionMessageEnvelope,
        source_id: &str,
        source_birth: chrono::DateTime<Utc>,
        target_id: &str,
        target_birth: chrono::DateTime<Utc>,
    ) -> Result<(), SessionInboxError> {
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        envelope
            .validate()
            .map_err(|error| invalid(&error.to_string()))?;
        let operation = envelope
            .correlation_id
            .as_deref()
            .ok_or_else(|| invalid("peer message requires its stable operation id"))?;
        SessionMessageId::parse(operation).map_err(|error| invalid(&error.to_string()))?;
        let id = bamboo_domain::session_peer_message_id(
            source_id,
            source_birth,
            target_id,
            target_birth,
            operation,
        );
        if envelope.id != id
            || (envelope.in_reply_to.is_none()
                && envelope.thread_id.as_deref() != Some(id.as_str()))
            || envelope.attempt.is_some()
            || !matches!(&envelope.body, bamboo_domain::SessionMessageBody::Content(content)
                if content.parts.is_empty()
                    && content.skill_request.is_none()
                    && !content.text.trim().is_empty()
                    && !content.text.contains('\0')
                    && content.text.len() <= bamboo_domain::MAX_SESSION_PEER_MESSAGE_BYTES)
        {
            return Err(invalid(
                "peer message must be bounded text with its canonical identity",
            ));
        }
        Ok(())
    }

    async fn deliver_peer_impl(
        &self,
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        reply_to: Option<&SessionMessageEnvelope>,
        intent: Option<SessionMessageDeliveryIntent>,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        Self::validate_peer_route(envelope, source, target, reply_to)?;
        let authority = self
            .sessions
            .lock_peer_delivery(source, target, reply_to)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::Peer { _guard: authority },
            None,
            Some(intent.map_or_else(
                || {
                    SessionInboxActivationIntent::new(
                        SessionActivationPolicy::InterruptSpecificWait,
                    )
                },
                SessionInboxActivationIntent::with_delivery,
            )),
        )
        .await
    }

    /// Digest the idempotency-defining semantics of an envelope.
    ///
    /// `created_at` and `attempt` are deliberately excluded: a crash retry
    /// (notably deterministic legacy-queue migration) may reconstruct those
    /// transport/retry attributes while still representing the same logical
    /// delivery. Target, source, kind, body and correlation/thread edges are
    /// immutable; reusing an id with any of those changed fails closed.
    fn semantic_digest(envelope: &SessionMessageEnvelope) -> Result<String, SessionInboxError> {
        let canonical = bamboo_domain::canonical_json_bytes(&envelope.idempotency_semantics());
        Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(canonical)))
    }

    /// Preserve historical digest bytes, while binding explicit delivery and
    /// supervised-root origin into the receipt retained after ACK and restart.
    fn delivery_digest(
        envelope: &SessionMessageEnvelope,
        intent: Option<SessionInboxActivationIntent>,
    ) -> Result<String, SessionInboxError> {
        if !intent.as_ref().is_some_and(|intent| {
            intent.delivery().is_some() || intent.supervised_root_origin().is_some()
        }) {
            return Self::semantic_digest(envelope);
        }
        let canonical = bamboo_domain::canonical_json_bytes(&serde_json::json!({
            "envelope": envelope.idempotency_semantics(), "activation_intent": intent,
        }));
        Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(canonical)))
    }

    async fn owned_queue_entries(
        dir: &Path,
        queue: &str,
        filesystem: &OwnedFilesystem,
    ) -> Result<Vec<(u64, String, PathBuf)>, SessionInboxError> {
        Self::queue_entries(dir, queue, filesystem, true).await
    }

    /// Enumerate ordered transport entries. When quarantine is enabled, move
    /// malformed names through the retained Inbox filesystem before continuing.
    async fn queue_entries(
        dir: &Path,
        queue: &str,
        filesystem: &OwnedFilesystem,
        quarantine_malformed: bool,
    ) -> Result<Vec<(u64, String, PathBuf)>, SessionInboxError> {
        let queue_dir = dir.join(queue);
        let mut reader = match tokio::fs::read_dir(&queue_dir).await {
            Ok(reader) => reader,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => {
                return Err(SessionInboxError::Storage(format!(
                    "read SessionInbox queue {}: {error}",
                    queue_dir.display()
                )));
            }
        };
        let mut valid = Vec::new();
        while let Some(entry) = reader.next_entry().await.map_err(|error| {
            SessionInboxError::Storage(format!(
                "scan SessionInbox queue {}: {error}",
                queue_dir.display()
            ))
        })? {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') || !name.ends_with(".json") {
                continue;
            }
            match Self::claim_generation(&name) {
                Ok(generation) => valid.push((generation, name, entry.path())),
                Err(error) if !quarantine_malformed => return Err(error),
                Err(error) => {
                    filesystem
                        .quarantine(dir, &entry.path(), &error.to_string())
                        .await?;
                }
            }
        }
        Ok(valid)
    }

    #[cfg(test)]
    async fn count_json(dir: &Path) -> Result<usize, SessionInboxError> {
        let mut reader = match tokio::fs::read_dir(dir).await {
            Ok(reader) => reader,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
            Err(error) => {
                return Err(SessionInboxError::Storage(format!(
                    "read inbox directory {}: {error}",
                    dir.display()
                )));
            }
        };
        let mut count = 0;
        while let Some(entry) = reader.next_entry().await.map_err(|error| {
            SessionInboxError::Storage(format!("scan inbox directory {}: {error}", dir.display()))
        })? {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.starts_with('.') && name.ends_with(".json") {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Observation reads are bounded even when persisted evidence is corrupt.
    async fn read_receipt_bytes(
        path: &Path,
        mode: ReceiptLookupMode<'_>,
    ) -> std::io::Result<Vec<u8>> {
        Self::read_receipt_bytes_retaining(path, mode, None).await
    }

    async fn read_receipt_bytes_retaining(
        path: &Path,
        mode: ReceiptLookupMode<'_>,
        filesystem: Option<&OwnedFilesystem>,
    ) -> std::io::Result<Vec<u8>> {
        if let ReceiptLookupMode::ObserverProof { max_bytes, anchor } = mode {
            let filesystem = filesystem.ok_or_else(|| {
                std::io::Error::new(
                    ErrorKind::InvalidInput,
                    "receipt proof requires its retained authority",
                )
            })?;
            let anchor = anchor.to_path_buf();
            let bytes = filesystem
                .job("observer-receipt-proof", path, move |_, path| {
                    retained_observer_proof(&anchor, path, max_bytes)
                })
                .await?;
            require_unique_json(&bytes)
                .map_err(|error| std::io::Error::new(ErrorKind::InvalidData, error))?;
            return Ok(bytes);
        }
        let max_bytes = match mode {
            ReceiptLookupMode::Enqueue => return tokio::fs::read(path).await,
            ReceiptLookupMode::Observe { max_bytes } => max_bytes,
            ReceiptLookupMode::WorkerReceipt { max_bytes, .. } => {
                let filesystem = filesystem.ok_or_else(|| {
                    std::io::Error::new(
                        ErrorKind::InvalidInput,
                        "Worker receipt requires its retained authority",
                    )
                })?;
                return filesystem.read_worker_file(path, max_bytes).await;
            }
            ReceiptLookupMode::ObserverProof { .. } => unreachable!("proof handled above"),
        };
        let mut options = tokio::fs::OpenOptions::new();
        options.read(true);
        let file = options.open(path).await?;
        let metadata = file.metadata().await?;
        if metadata.len() > max_bytes as u64 {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                "peer receipt exceeds byte limit",
            ));
        }
        let mut bytes = Vec::new();
        file.take(max_bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() > max_bytes {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                "peer receipt exceeds byte limit",
            ));
        }
        Ok(bytes)
    }

    /// Look up only the permanent admitted tombstone.
    ///
    /// This is deliberately distinct from [`existing_receipt`], which also
    /// scans pending/claimed queues for enqueue idempotency. Ack retry may
    /// succeed after `cur/` disappeared only with this permanent proof.
    async fn admitted_receipt(
        dir: &Path,
        requested: &SessionMessageEnvelope,
    ) -> Result<Option<StoredInboxReceipt>, SessionInboxError> {
        Self::admitted_receipt_in_mode(dir, requested, ReceiptLookupMode::Enqueue).await
    }

    async fn admitted_receipt_in_mode(
        dir: &Path,
        requested: &SessionMessageEnvelope,
        mode: ReceiptLookupMode<'_>,
    ) -> Result<Option<StoredInboxReceipt>, SessionInboxError> {
        Self::admitted_receipt_in_mode_retaining(dir, requested, mode, None).await
    }

    async fn admitted_receipt_in_mode_retaining(
        dir: &Path,
        requested: &SessionMessageEnvelope,
        mode: ReceiptLookupMode<'_>,
        filesystem: Option<&OwnedFilesystem>,
    ) -> Result<Option<StoredInboxReceipt>, SessionInboxError> {
        let admitted_path = Self::admitted_path(dir, &requested.id);
        let read = Self::read_receipt_bytes_retaining(&admitted_path, mode, filesystem).await;
        Self::decode_admitted_receipt(&admitted_path, requested, mode, read)
    }

    async fn ack_admitted_receipt(
        dir: &Path,
        requested: &SessionMessageEnvelope,
        authority: &AckAuthority<'_>,
    ) -> Result<Option<StoredInboxReceipt>, SessionInboxError> {
        let admitted_path = Self::admitted_path(dir, &requested.id);
        let read = authority.read(&admitted_path).await;
        Self::decode_admitted_receipt(&admitted_path, requested, ReceiptLookupMode::Enqueue, read)
    }

    fn decode_admitted_receipt(
        admitted_path: &Path,
        requested: &SessionMessageEnvelope,
        mode: ReceiptLookupMode<'_>,
        read: std::io::Result<Vec<u8>>,
    ) -> Result<Option<StoredInboxReceipt>, SessionInboxError> {
        let id = &requested.id;
        match read {
            Ok(bytes) => {
                if matches!(mode, ReceiptLookupMode::ObserverProof { .. }) {
                    let receipt: AdmittedInputReceipt<'_> = serde_json::from_slice(&bytes)
                        .map_err(|_| {
                            SessionInboxError::InvalidClaim("invalid admitted proof".into())
                        })?;
                    let intent = receipt.session_inbox_activation_intent;
                    if receipt.id != *id
                        || receipt.generation == 0
                        || receipt.semantic_digest
                            != Self::delivery_digest(requested, intent.clone())?
                        || intent
                            .as_ref()
                            .is_some_and(|intent| intent.policy().is_err())
                        || receipt
                            .session_inbox_coordinator_activation_intent
                            .as_ref()
                            .is_some_and(|intent| intent.policy().is_err())
                    {
                        return Err(SessionInboxError::InvalidClaim(
                            "admitted proof differs".into(),
                        ));
                    }
                    let lease = receipt
                        .session_inbox_lease
                        .map(StoredLease::from_raw)
                        .transpose()?;
                    return Ok(Some(StoredInboxReceipt {
                        delivery: SessionInboxReceipt {
                            id: id.clone(),
                            generation: receipt.generation,
                        },
                        intent,
                        lease,
                    }));
                }
                let receipt: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                let stored_id = receipt["id"].as_str().ok_or_else(|| {
                    SessionInboxError::Storage(format!(
                        "admitted receipt {} has no message id",
                        admitted_path.display()
                    ))
                })?;
                if stored_id != id.as_str() {
                    return Err(SessionInboxError::InvalidClaim(format!(
                        "admitted receipt digest collision: requested {}, stored {}",
                        id, stored_id
                    )));
                }
                let generation = receipt["generation"].as_u64().ok_or_else(|| {
                    SessionInboxError::Storage(format!(
                        "admitted receipt {} has no generation",
                        admitted_path.display()
                    ))
                })?;
                let stored_digest = receipt["semantic_digest"].as_str().ok_or_else(|| {
                    SessionInboxError::InvalidClaim(format!(
                        "admitted receipt has no semantic digest for {}",
                        id
                    ))
                })?;
                mode.check_worker_generation(generation)?;
                if matches!(mode, ReceiptLookupMode::WorkerReceipt { .. })
                    && !base64::engine::general_purpose::URL_SAFE_NO_PAD
                        .decode(stored_digest)
                        .is_ok_and(|digest| digest.len() == 32)
                {
                    return Err(SessionInboxError::Storage(
                        "Invalid Worker receipt digest".into(),
                    ));
                }
                let intent = Self::activation_intent(&receipt)?;
                if stored_digest != Self::delivery_digest(requested, intent.clone())? {
                    return Err(mode.conflict(format!(
                        "message id {} was reused with different delivery semantics",
                        id
                    )));
                }
                return Ok(Some(StoredInboxReceipt {
                    delivery: SessionInboxReceipt {
                        id: id.clone(),
                        generation,
                    },
                    intent,
                    lease: StoredLease::from_value(&receipt)?,
                }));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(SessionInboxError::Storage(format!(
                    "read admitted receipt {}: {error}",
                    admitted_path.display()
                )));
            }
        }
        Ok(None)
    }

    async fn existing_receipt(
        dir: &Path,
        requested: &SessionMessageEnvelope,
        requested_intent: Option<SessionInboxActivationIntent>,
        filesystem: &OwnedFilesystem,
    ) -> Result<Option<SessionInboxDeliveryReceipt>, SessionInboxError> {
        Self::lookup_receipt(
            dir,
            requested,
            requested_intent,
            filesystem,
            ReceiptLookupMode::Enqueue,
            None,
        )
        .await
        .map(|matched| matched.map(|(receipt, _)| receipt))
    }

    fn is_legacy_child_chat_retry(
        stored: &Option<SessionInboxActivationIntent>,
        requested: &Option<SessionInboxActivationIntent>,
    ) -> bool {
        stored.as_ref()
            == Some(&SessionInboxActivationIntent::new(
                SessionActivationPolicy::InterruptSpecificWait,
            ))
            && requested.as_ref()
                == Some(&SessionInboxActivationIntent::for_background_child_chat())
    }

    // A guarded Supervisor writer may retry a delivery first admitted before
    // provenance was recorded. Retain the first intent; never add provenance
    // to that old receipt or accept a different policy, caller or operation.
    fn matching_first_intent(
        stored: &Option<SessionInboxActivationIntent>,
        requested: &Option<SessionInboxActivationIntent>,
        envelope: &SessionMessageEnvelope,
        authority: Option<&GuardedSupervisorRoot>,
    ) -> bool {
        if stored == requested
            || Self::is_legacy_child_chat_retry(stored, requested)
            || Self::is_legacy_child_chat_retry(requested, stored)
        {
            return true;
        }
        let (Some(authority), Some(stored), Some(requested)) =
            (authority, stored.as_ref(), requested.as_ref())
        else {
            return false;
        };
        if stored.policy().ok() != Some(SessionActivationPolicy::RespectSpecificWait)
            || requested.policy().ok() != Some(SessionActivationPolicy::RespectSpecificWait)
            || stored.delivery() != requested.delivery()
        {
            return false;
        }
        let legacy = match requested.delivery() {
            None => SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait),
            Some(delivery) => SessionInboxActivationIntent::with_delivery(delivery),
        };
        let first = stored.supervised_root_origin();
        let next = requested.supervised_root_origin();
        if first.is_none() && stored != &legacy || next.is_none() && requested != &legacy {
            return false;
        }
        match (first, next) {
            (Some(first), Some(next)) => {
                authority.matches_origin(first, envelope)
                    && authority.matches_origin(next, envelope)
                    && first.same_operation(next)
            }
            (Some(first), None) => authority.matches_origin(first, envelope),
            (None, Some(next)) => authority.matches_origin(next, envelope),
            (None, None) => false,
        }
    }

    // Call only after the original caller/target authority has been retained.
    // Historical legacy requests without the stable operation address remain
    // valid, but their source cannot be upgraded into a proven observation.
    fn legacy_supervisor_root_intent(
        base: SessionInboxActivationIntent,
        caller: &bamboo_domain::SessionCallerReference,
        target_birth: chrono::DateTime<Utc>,
        envelope: &SessionMessageEnvelope,
        requires_host_scope: Option<bool>,
        notification_target: Option<bamboo_domain::SupervisorCurrentUserTarget>,
    ) -> Result<SessionInboxActivationIntent, SessionInboxError> {
        let bamboo_domain::SessionAuthorityIdentity::Supervisor { incarnation_id } =
            &caller.authority_identity
        else {
            return Ok(base);
        };
        let Some(operation) = envelope
            .correlation_id
            .as_deref()
            .and_then(|value| SessionMessageId::parse(value).ok())
        else {
            return Ok(base);
        };
        let notification_requested = notification_target.is_some();
        let origin = bamboo_domain::SupervisedRootOutcomeInputOrigin::LegacyOrCreatedRoot {
            supervisor: bamboo_domain::SupervisorReference {
                session_id: caller.session_id.clone(),
                incarnation_id: *incarnation_id,
            },
            supervisor_created_at: caller.created_at,
            caller: Some(caller.clone()),
            requires_host_scope,
            notification_target,
            structured_handoff: false,
            handoff_format: notification_requested
                .then_some(bamboo_domain::ManagedRootHandoffFormat::PresentationSummary),
            target_created_at: target_birth,
            operation_id: operation,
        };
        if origin.matches_input_envelope(envelope) {
            base.with_supervised_root_origin(origin)
        } else if notification_requested {
            Err(SessionInboxError::InvalidClaim(
                "created Root notification source differs from its first input".into(),
            ))
        } else {
            Ok(base)
        }
    }

    async fn lookup_receipt(
        dir: &Path,
        requested: &SessionMessageEnvelope,
        requested_intent: Option<SessionInboxActivationIntent>,
        filesystem: &OwnedFilesystem,
        mode: ReceiptLookupMode<'_>,
        authority: Option<&GuardedSupervisorRoot>,
    ) -> Result<Option<(SessionInboxDeliveryReceipt, bool)>, SessionInboxError> {
        if let Some(receipt) =
            Self::admitted_receipt_in_mode_retaining(dir, requested, mode, Some(filesystem)).await?
        {
            if !Self::matching_first_intent(
                &receipt.intent,
                &requested_intent,
                requested,
                authority,
            ) {
                return Err(
                    mode.conflict("message id was reused with different activation intent".into())
                );
            }
            return Ok(Some((
                SessionInboxDeliveryReceipt {
                    delivery: receipt.delivery,
                    pending: false,
                },
                Self::is_legacy_child_chat_retry(&receipt.intent, &requested_intent),
            )));
        }
        let id = &requested.id;
        for queue in ["new", "cur", "cancelled", "dead"] {
            if matches!(mode, ReceiptLookupMode::ObserverProof { .. })
                && matches!(queue, "cancelled" | "dead")
            {
                continue;
            }
            let entries = match mode {
                ReceiptLookupMode::Enqueue => {
                    Self::owned_queue_entries(dir, queue, filesystem).await?
                }
                // Observing a receipt cannot repair the queue as a side effect.
                ReceiptLookupMode::Observe { .. }
                | ReceiptLookupMode::WorkerReceipt { .. }
                | ReceiptLookupMode::ObserverProof { .. } => {
                    Self::queue_entries(dir, queue, filesystem, false).await?
                }
            };
            for (generation, _name, path) in entries {
                let bytes =
                    match Self::read_receipt_bytes_retaining(&path, mode, Some(filesystem)).await {
                        Ok(bytes) => bytes,
                        Err(error) if mode.is_observation() => {
                            return Err(SessionInboxError::Storage(error.to_string()));
                        }
                        Err(_) => continue,
                    };
                let (wrapper, lease) = match Self::decode_owned_wrapper(&bytes) {
                    Ok(decoded) => decoded,
                    Err(error) if mode.is_observation() => return Err(error),
                    Err(_) => continue,
                };
                if lease.is_some() && !Self::owned_enabled(dir).await? {
                    return Err(SessionInboxError::InvalidClaim(
                        "owned lease requires v3 watermarks".into(),
                    ));
                }
                if wrapper.kind != InboxKind::SessionEnvelope {
                    if mode.is_observation() {
                        return Err(SessionInboxError::InvalidClaim(
                            "unsupported peer receipt transport kind".into(),
                        ));
                    }
                    continue;
                }
                let intent = Self::activation_intent(&wrapper.body)?;
                let envelope = match serde_json::from_value::<SessionMessageEnvelope>(wrapper.body)
                {
                    Ok(envelope) => envelope,
                    Err(_) if mode.is_observation() => {
                        return Err(SessionInboxError::InvalidClaim(
                            "invalid peer receipt envelope".into(),
                        ));
                    }
                    Err(_) => continue,
                };
                if mode.is_observation() {
                    envelope
                        .validate()
                        .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
                }
                if &envelope.id == id {
                    mode.check_worker_generation(generation)?;
                    if Self::delivery_digest(&envelope, intent.clone())?
                        != Self::delivery_digest(requested, intent.clone())?
                        || !Self::matching_first_intent(
                            &intent,
                            &requested_intent,
                            requested,
                            authority,
                        )
                    {
                        return Err(mode.conflict(format!(
                            "message id {} was reused with different delivery semantics",
                            id
                        )));
                    }
                    return Ok(Some((
                        SessionInboxDeliveryReceipt {
                            delivery: SessionInboxReceipt {
                                id: id.clone(),
                                generation,
                            },
                            pending: matches!(queue, "new" | "cur"),
                        },
                        Self::is_legacy_child_chat_retry(&intent, &requested_intent),
                    )));
                }
            }
        }
        Ok(None)
    }

    /// Host-only Worker result notification. The Inbox owns both the
    /// permanent receipt and the exact activation intent in a single write.
    pub async fn deliver_project_notice(
        &self,
        manager: &bamboo_domain::SessionCallerReference,
        worker: &str,
        proof: &dyn bamboo_domain::ProjectWorkerFollowupProof,
        envelope: &SessionMessageEnvelope,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        if envelope.target_session_id != manager.session_id
            || !matches!(&envelope.source, SessionMessageSource::Runtime { subsystem } if subsystem == "project_worker")
            || envelope.kind != bamboo_domain::SessionMessageKind::RuntimeInstruction
        {
            return Err(SessionInboxError::InvalidClaim(
                "invalid Manager notice".into(),
            ));
        }
        let guard = self
            .sessions
            .lock_project_manager_notice(manager, worker, proof)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::ProjectNotice {
                _guard: Box::new(guard),
            },
            None,
            Some(SessionInboxActivationIntent::new(
                bamboo_domain::SessionActivationPolicy::RespectSpecificWait,
            )),
        )
        .await
    }

    async fn deliver_runtime_for_lifetime(
        &self,
        envelope: &SessionMessageEnvelope,
        target_created_at: chrono::DateTime<Utc>,
        intent: Option<SessionInboxActivationIntent>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if !matches!(envelope.source, SessionMessageSource::Runtime { .. })
            || envelope.kind != bamboo_domain::SessionMessageKind::RuntimeInstruction
        {
            return Err(SessionInboxError::InvalidClaim(
                "lifetime-bound Runtime admission requires RuntimeInstruction".into(),
            ));
        }
        let lifecycle = self.lock_lifecycle().await?;
        let target = bamboo_domain::Storage::load_runtime_control_plane(
            self.sessions.as_ref(),
            &envelope.target_session_id,
        )
        .await
        .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if target.is_none_or(|session| session.created_at != target_created_at) {
            return Err(SessionInboxError::InvalidClaim(
                "Runtime completion target lifetime changed".into(),
            ));
        }
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::Lifecycle { _guard: lifecycle },
            None,
            intent,
        )
        .await
    }

    async fn deliver_with_lifecycle_held(
        &self,
        envelope: &SessionMessageEnvelope,
        authority: InboxAuthority,
        gate: Option<&bamboo_domain::AdmissionGate>,
        intent: Option<SessionInboxActivationIntent>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        self.deliver_with_lifecycle_held_state(envelope, authority, gate, intent)
            .await
            .map(|receipt| receipt.delivery)
    }

    async fn deliver_with_lifecycle_held_state(
        &self,
        envelope: &SessionMessageEnvelope,
        authority: InboxAuthority,
        gate: Option<&bamboo_domain::AdmissionGate>,
        intent: Option<SessionInboxActivationIntent>,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        self.deliver_with_lifecycle_held_run(envelope, authority, gate, intent, None)
            .await
            .map(|state| state.receipt)
    }

    async fn deliver_with_lifecycle_held_run(
        &self,
        envelope: &SessionMessageEnvelope,
        authority: InboxAuthority,
        gate: Option<&bamboo_domain::AdmissionGate>,
        intent: Option<SessionInboxActivationIntent>,
        expected: Option<ExpectedRunAdmission>,
    ) -> Result<StoredDeliveryState, SessionInboxError> {
        self.deliver_with_run_authority(
            envelope,
            RunDeliveryAuthority::General(authority),
            gate,
            intent,
            expected,
        )
        .await
    }

    async fn deliver_peer_for_run(
        &self,
        envelope: &SessionMessageEnvelope,
        target_created_at: chrono::DateTime<Utc>,
        expected_run_id: &str,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
        authority: InboxAuthority,
    ) -> Result<bamboo_domain::SessionInboxSteerReceipt, SessionInboxError> {
        let intent = SessionInboxActivationIntent::for_expected_run(expected_run_id)?;
        let state = self
            .deliver_with_lifecycle_held_run(
                envelope,
                authority,
                None,
                Some(intent),
                Some(ExpectedRunAdmission {
                    target_session_id: envelope.target_session_id.clone(),
                    target_created_at,
                    expected_run_id: expected_run_id.into(),
                    activation,
                    scoped_loop: None,
                    scoped_loop_stopped: false,
                    native_census: None,
                }),
            )
            .await?;
        Ok(bamboo_domain::SessionInboxSteerReceipt {
            delivery: state.receipt.delivery,
            replayed: state.replayed,
            active_delivery_notified: state.active_delivery_notified,
        })
    }

    async fn deliver_with_run_authority(
        &self,
        envelope: &SessionMessageEnvelope,
        authority: RunDeliveryAuthority<'_>,
        gate: Option<&bamboo_domain::AdmissionGate>,
        intent: Option<SessionInboxActivationIntent>,
        expected: Option<ExpectedRunAdmission>,
    ) -> Result<StoredDeliveryState, SessionInboxError> {
        use bamboo_domain::session::inbox::{PACED_LOOP_INSTRUCTION, PACED_LOOP_SUBSYSTEM};

        let general_authority = match &authority {
            RunDeliveryAuthority::General(authority) => Some(authority),
            RunDeliveryAuthority::PacedLoop(_) => None,
        };
        let child_steering_admission_matches =
            general_authority.and_then(|authority| match authority {
                InboxAuthority::Peer { _guard } => _guard.child_steering_admission_matches,
                _ => None,
            });
        let work_peer_binding = match general_authority {
            Some(InboxAuthority::Unscoped { _guard }) => _guard
                .current_user_ticket_binding()
                .map(Self::work_peer_binding_digest),
            _ => None,
        };
        let tracked_peer = match general_authority {
            Some(InboxAuthority::Peer { _guard }) => _guard.ticket_bound,
            Some(InboxAuthority::Unscoped { _guard }) => _guard.peer_requires_worker_gate(
                expected.is_none() && intent.as_ref().is_some_and(|intent| intent.is_queue_only()),
            ),
            Some(InboxAuthority::HostScoped { _guard }) => _guard.ticket_bound,
            Some(InboxAuthority::ProjectPeer { _guard }) => _guard
                .target
                .metadata
                .contains_key(bamboo_domain::session::inbox::TICKET_DISPATCH_KEY),
            _ => false,
        };
        // Exact Run corrections can replay an earlier receipt without
        // notifying an owner. Ordinary sends could activate the bound Worker.
        let worker_admission = match general_authority {
            _ if tracked_peer && expected.is_none() => {
                return Err(SessionInboxError::InvalidClaim("tracked_work".into()));
            }
            _ if tracked_peer => Some(Some("tracked_work")),
            Some(InboxAuthority::ProjectPeer { _guard }) if _guard.is_manager_followup() => {
                Some(_guard.worker_blocker())
            }
            _ => None,
        };
        let supervisor_guard = general_authority.and_then(GuardedSupervisorRoot::from_authority);
        if let Some(intent) = &intent {
            intent.policy()?;
            if intent.supervised_root_origin().is_some_and(|origin| {
                !supervisor_guard
                    .as_ref()
                    .is_some_and(|guard| guard.matches_origin(origin, envelope))
            }) {
                return Err(SessionInboxError::InvalidClaim(
                    "Supervisor input origin requires its guarded writer".into(),
                ));
            }
        }
        let root_outcome_notice = matches!(&envelope.source,
            SessionMessageSource::Runtime { subsystem } if subsystem == "supervised_root_outcome")
            || matches!(&envelope.body, bamboo_domain::SessionMessageBody::RuntimeInstruction(instruction)
                if matches!(instruction.instruction.as_str(), "supervised_root_outcome_v1" | "managed_root_blocker_v1"));
        if root_outcome_notice
            && !matches!(
                general_authority,
                Some(InboxAuthority::SupervisedRootOutcome { .. })
            )
        {
            return Err(SessionInboxError::InvalidClaim(
                "Root outcome notice requires its guarded source and receipt".into(),
            ));
        }
        let observer_notice = matches!(&envelope.source,
            SessionMessageSource::Runtime { subsystem } if subsystem == "supervisor_observation")
            || matches!(&envelope.body, bamboo_domain::SessionMessageBody::RuntimeInstruction(instruction)
                if matches!(instruction.instruction.as_str(),"observer_view_available_v1"|"observer_subscription_fault_v1"));
        if observer_notice && !matches!(general_authority, Some(InboxAuthority::Observer { .. })) {
            return Err(SessionInboxError::InvalidClaim(
                "Observer notice requires canonical integrated admission".into(),
            ));
        }
        if bamboo_domain::is_scoped_loop_control(envelope)
            && expected
                .as_ref()
                .and_then(|expected| expected.scoped_loop.as_ref())
                .is_none()
        {
            return Err(SessionInboxError::InvalidClaim(
                "typed Loop control requires its dedicated admission port".into(),
            ));
        }
        let paced_marker = matches!(&envelope.source,
            SessionMessageSource::Runtime { subsystem } if subsystem == PACED_LOOP_SUBSYSTEM)
            || matches!(&envelope.body,
                bamboo_domain::SessionMessageBody::RuntimeInstruction(instruction)
                    if instruction.instruction == PACED_LOOP_INSTRUCTION);
        if paced_marker && !matches!(&authority, RunDeliveryAuthority::PacedLoop(_)) {
            return Err(SessionInboxError::InvalidClaim(
                "paced Loop input requires its exact reserved Root".into(),
            ));
        }
        if intent.as_ref().and_then(|intent| intent.expected_run_id())
            != expected
                .as_ref()
                .map(|expected| expected.expected_run_id.as_str())
            || expected
                .as_ref()
                .is_some_and(|expected| expected.target_session_id != envelope.target_session_id)
        {
            return Err(SessionInboxError::InvalidClaim(
                "run intent and publication guard identity differ".into(),
            ));
        }
        #[cfg(test)]
        let _scope_drop = owned::ScopeDrop(self.owned_scope_drop.clone());
        envelope
            .validate()
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let payload = serde_json::to_vec(envelope)
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if payload.len() > self.limits.max_payload_bytes {
            return Err(SessionInboxError::PayloadTooLarge {
                actual: payload.len(),
                limit: self.limits.max_payload_bytes,
            });
        }

        let retry = matches!(general_authority, Some(InboxAuthority::TaskRetry { .. }));
        let worker_blocked = worker_admission.flatten().is_some();
        let (dir, filesystem) = match authority {
            // Receipt-only reads must not retire unrelated Loop transports.
            RunDeliveryAuthority::General(authority) if worker_blocked => {
                self.filesystem_with_authority(&envelope.target_session_id, authority)
                    .await?
            }
            RunDeliveryAuthority::General(authority) => {
                self.delivery_filesystem_with_transport_expiry(
                    &envelope.target_session_id,
                    authority,
                )
                .await?
            }
            RunDeliveryAuthority::PacedLoop(owner) => {
                let (dir, filesystem) = self
                    .sessions
                    .root_owned_inbox_filesystem(self, &envelope.target_session_id, owner)
                    .await
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                self.retire_stale_paced_loop_deliveries(&dir, &filesystem, owner)
                    .await?;
                (dir, filesystem)
            }
        };
        if retry
            && Self::oldest_backlog_generation(&dir, &filesystem)
                .await?
                .is_some()
        {
            return Err(SessionInboxError::RootChatModeConflict);
        }
        // Enqueue idempotency is independent from consumer admission dedupe.
        // This closes the legacy-migration crash window (deliver succeeded,
        // source clear did not) without letting deterministic retries fill the
        // bounded backlog.
        let mode = if worker_blocked || (worker_admission.is_some() && expected.is_some()) {
            ReceiptLookupMode::WorkerReceipt {
                max_bytes: self.max_transport_bytes(),
                delivered: filesystem.worker_generation(&dir).await?,
            }
        } else if expected.is_some() {
            ReceiptLookupMode::Observe {
                max_bytes: self.max_transport_bytes(),
            }
        } else {
            ReceiptLookupMode::Enqueue
        };
        if let Some((mut receipt, replayed_legacy_child_chat)) = Self::lookup_receipt(
            &dir,
            envelope,
            intent.clone(),
            &filesystem,
            mode,
            supervisor_guard.as_ref(),
        )
        .await
        .map_err(|error| mode.lookup_error(error))?
        {
            if intent.is_some() {
                let versioned = if matches!(mode, ReceiptLookupMode::WorkerReceipt { .. }) {
                    Self::watermark_version_retaining(
                        &dir,
                        ACTIVATION_GENERATION_FILE,
                        Some(&filesystem),
                    )
                    .await
                    .map_err(|error| mode.lookup_error(error))?
                        >= 2
                } else {
                    Self::read_activation_watermark(&dir).await?.1
                };
                if !versioned {
                    return Err(mode.lookup_error(SessionInboxError::InvalidClaim(
                        "activation intent requires its v2 watermark".into(),
                    )));
                }
            }
            if expected.is_some() && worker_admission.is_none() {
                let high = Self::read_generation(&dir).await?;
                if receipt.delivery.generation == 0 || receipt.delivery.generation > high {
                    return Err(SessionInboxError::InvalidClaim(
                        "steer receipt is outside delivered generation range".into(),
                    ));
                }
            }
            // Ordinary steer keeps its exact-retry contract. A Loop command
            // retry still requires the current live host grant; it never
            // borrows a historical owner or asks for a successor activation.
            if let Some(expected) = expected
                .as_ref()
                .filter(|expected| expected.scoped_loop.is_some())
            {
                let expected = expected.clone();
                filesystem
                    .job("scoped_loop_retry", &dir, move |_, _| {
                        expected.retain().map(|_| ()).map_err(std::io::Error::other)
                    })
                    .await
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            }
            if child_steering_admission_matches == Some(false) {
                // Report the exact historical delivery without waking a
                // successor whose generation no longer matches the stop.
                receipt.pending = false;
            }
            return Ok(StoredDeliveryState {
                receipt,
                replayed: true,
                replayed_legacy_child_chat,
                active_delivery_notified: false,
            });
        }
        if let Some(Some(reason)) = worker_admission {
            return Err(SessionInboxError::InvalidClaim(reason.into()));
        }
        if child_steering_admission_matches == Some(false) {
            return Err(SessionInboxError::InvalidClaim(
                bamboo_domain::CHILD_STEERING_PREDECESSOR_CHANGED.into(),
            ));
        }
        if expected
            .as_ref()
            .is_some_and(|expected| expected.scoped_loop_stopped)
        {
            return Err(SessionInboxError::InvalidClaim(
                "scoped Loop execution stopped before new carrier admission".into(),
            ));
        }
        if let Some(expected) = &expected {
            let expected = expected.clone();
            filesystem
                .job("expected_run_preflight", &dir, move |_, _| {
                    Ok(expected.retain().map(|_| ()))
                })
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))??;
        }
        if let Some(gate) = gate {
            if gate.is_cancelled() {
                return Err(SessionInboxError::AdmissionCancelled);
            }
            if gate.is_committed() {
                return Err(SessionInboxError::Storage(
                    "committed inbox admission has no matching durable receipt".into(),
                ));
            }
        }
        let mut current = 0;
        for queue in ["new", "cur"] {
            let entries = Self::queue_entries(&dir, queue, &filesystem, expected.is_none()).await?;
            if worker_admission.is_some() {
                // The transcript's Human mark advances only at consumption. Also
                // fence queued and claimed interactive input under the Inbox lock.
                for (_, _, path) in &entries {
                    let (wrapper, _) = self.read_owned_transport(path).await?;
                    let pending: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
                        .map_err(|_| {
                            SessionInboxError::InvalidClaim("invalid pending input".into())
                        })?;
                    if pending.is_human_interactive_input() {
                        return Err(SessionInboxError::InvalidClaim(
                            "pending_human_input".into(),
                        ));
                    }
                }
            }
            current += entries.len();
        }
        if current >= self.limits.max_backlog {
            return Err(SessionInboxError::BacklogFull {
                current,
                limit: self.limits.max_backlog,
            });
        }

        let generation = Self::next_generation(&dir, &filesystem).await?;
        let mut wrapper = Self::wrapper(envelope, generation, intent.clone());
        if let Some(binding) = work_peer_binding {
            // A transport-only observation from the guarded current-user writer.
            // Preserve the existing QueueOnly contract and envelope identity.
            wrapper.body[WORK_PEER_BINDING] = binding.into();
        }
        if intent.is_some() {
            let bytes = serde_json::to_vec_pretty(&wrapper).map_err(|_| {
                SessionInboxError::Storage("encode immediate inbox transport".into())
            })?;
            if bytes.len() > self.max_transport_bytes() {
                return Err(SessionInboxError::PayloadTooLarge {
                    actual: bytes.len(),
                    limit: self.max_transport_bytes(),
                });
            }
            let (prefix, versioned) = Self::read_activation_watermark(&dir).await?;
            if !versioned {
                // Fence v1-only readers/writers before publishing any intent.
                // This preserves the existing coordinator permission exactly;
                // cancellation may leave this safe upgrade without a message.
                Self::write_activation_watermark(&dir, prefix, true, &filesystem).await?;
            }
        }
        #[cfg(test)]
        if gate.is_some() {
            if let Some((entered, release)) = &self.admission_commit_pause {
                entered.notify_one();
                release.notified().await;
            }
        }
        let (committed, active_delivery_notified) = filesystem
            .deliver(&dir, &wrapper, gate, expected, generation)
            .await?;
        match committed {
            bamboo_domain::AdmissionCommit::Committed(_) => {}
            bamboo_domain::AdmissionCommit::Cancelled => {
                return Err(SessionInboxError::AdmissionCancelled)
            }
            bamboo_domain::AdmissionCommit::AlreadyCommitted => {
                return Err(SessionInboxError::Storage(
                    "committed inbox admission has no matching durable receipt".into(),
                ))
            }
        }
        Ok(StoredDeliveryState {
            receipt: SessionInboxDeliveryReceipt {
                delivery: SessionInboxReceipt {
                    id: envelope.id.clone(),
                    generation,
                },
                pending: true,
            },
            replayed: false,
            replayed_legacy_child_chat: false,
            active_delivery_notified,
        })
    }

    async fn ack_unlocked(
        &self,
        dir: &Path,
        target_session_id: &str,
        claim: &SessionInboxClaim,
        authority: AckAuthority<'_>,
    ) -> Result<(), SessionInboxError> {
        let expected_lease = authority.lease();
        let cur_path = dir.join("cur").join(&claim.claim_id);
        let bytes = match authority.read(&cur_path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                // Idempotent retry only when the exact permanent receipt is
                // already present. A missing claim without that proof is stale.
                return match Self::ack_admitted_receipt(dir, &claim.envelope, &authority).await? {
                    Some(receipt)
                        if receipt.delivery.generation == claim.generation
                            && StoredLease::same_optional_identity(
                                receipt.lease.as_ref(),
                                expected_lease,
                            ) =>
                    {
                        Ok(())
                    }
                    _ => Err(SessionInboxError::InvalidClaim(format!(
                        "canonical claim no longer exists: {}",
                        claim.claim_id
                    ))),
                };
            }
            Err(error) => {
                return Err(SessionInboxError::Storage(format!(
                    "read claimed message {}: {error}",
                    cur_path.display()
                )));
            }
        };
        let (wrapper, stored_lease) = Self::decode_owned_wrapper(&bytes)?;
        if !StoredLease::same_optional_identity(stored_lease.as_ref(), expected_lease) {
            return Err(SessionInboxError::InvalidClaim(
                "Inbox lease identity mismatch".into(),
            ));
        }
        if wrapper.kind != InboxKind::SessionEnvelope {
            return Err(SessionInboxError::InvalidClaim(format!(
                "canonical claim {} has kind {:?}",
                claim.claim_id, wrapper.kind
            )));
        }
        let intent = Self::activation_intent(&wrapper.body)?;
        let coordinator_intent =
            Self::activation_intent_field(&wrapper.body, COORDINATOR_INTENT_KEY)?;
        let persisted: SessionMessageEnvelope =
            serde_json::from_value(wrapper.body).map_err(|error| {
                SessionInboxError::InvalidClaim(format!(
                    "decode canonical envelope {}: {error}",
                    claim.claim_id
                ))
            })?;
        let filename_generation = Self::claim_generation(&claim.claim_id)?;
        if filename_generation != claim.generation
            || persisted.id != claim.envelope.id
            || persisted.target_session_id != target_session_id
            || persisted != claim.envelope
        {
            return Err(SessionInboxError::InvalidClaim(format!(
                "canonical claim mismatch for {}",
                claim.claim_id
            )));
        }

        let admitted_path = Self::admitted_path(dir, &claim.envelope.id);
        if let Some(existing) = Self::ack_admitted_receipt(dir, &claim.envelope, &authority).await?
        {
            if existing.delivery.generation != claim.generation
                || existing.intent != intent
                || !StoredLease::same_optional_identity(existing.lease.as_ref(), expected_lease)
            {
                return Err(SessionInboxError::InvalidClaim(format!(
                    "admitted receipt generation mismatch for {}",
                    claim.envelope.id
                )));
            }
        }
        let mut receipt = serde_json::json!({
            "id": claim.envelope.id,
            "generation": claim.generation,
            "semantic_digest": Self::delivery_digest(&claim.envelope, intent.clone())?,
            "admitted_at": Utc::now(),
        });
        if let Some(intent) = intent {
            receipt.as_object_mut().expect("receipt object").insert(
                ACTIVATION_INTENT_KEY.into(),
                serde_json::to_value(intent).expect("activation intent serialization"),
            );
        }
        if let Some(intent) = coordinator_intent {
            receipt.as_object_mut().expect("receipt object").insert(
                COORDINATOR_INTENT_KEY.into(),
                serde_json::to_value(intent).expect("activation intent serialization"),
            );
        }
        if let Some(lease) = expected_lease {
            receipt.as_object_mut().expect("receipt object").insert(
                owned::LEASE_KEY.into(),
                serde_json::to_value(lease).expect("lease serialization"),
            );
        }
        let receipt = serde_json::to_vec_pretty(&receipt)
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let admitted_dir = admitted_path.parent().ok_or_else(|| {
            SessionInboxError::Storage(format!(
                "admitted receipt has no parent: {}",
                admitted_path.display()
            ))
        })?;
        authority.create_dir(admitted_dir).await.map_err(|error| {
            owned::lease_job_error(error, |error| {
                format!(
                    "create admitted receipt directory {}: {error}",
                    admitted_dir.display()
                )
            })
        })?;
        #[cfg(feature = "test-utils")]
        self.wait_for_root_lease_expiry_for_testing(expected_lease, RootLeasePhase::AckReceipt)
            .await;
        authority
            .write(&admitted_path, &receipt)
            .await
            .map_err(|error| {
                owned::lease_job_error(error, |error| format!("persist admitted receipt: {error}"))
            })?;

        #[cfg(test)]
        if expected_lease.is_some() && self.owned_ack_after_receipt_failure {
            return Err(SessionInboxError::Storage(
                "injected post-receipt ACK failure".into(),
            ));
        }

        #[cfg(feature = "test-utils")]
        self.wait_for_root_lease_expiry_for_testing(expected_lease, RootLeasePhase::AckCleanup)
            .await;

        match authority.remove_committed_claim(&cur_path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            Err(error) => Err(SessionInboxError::Storage(format!(
                "remove claimed message {}: {error}",
                cur_path.display()
            ))),
        }
    }

    fn validate_claim_name(claim_id: &str) -> Result<(), SessionInboxError> {
        let path = Path::new(claim_id);
        if claim_id.is_empty()
            || path.components().count() != 1
            || claim_id.contains('/')
            || claim_id.contains('\\')
            || !claim_id.ends_with(".json")
        {
            return Err(SessionInboxError::InvalidClaim(claim_id.to_string()));
        }
        Ok(())
    }
}

impl FileSessionInbox {
    async fn claim_for_turn_selected(
        &self,
        target_session_id: &str,
        limit: usize,
        active_run_id: Option<&str>,
        scoped_only: bool,
    ) -> Result<Vec<SessionInboxClaim>, SessionInboxError> {
        let lifecycle = self.lock_lifecycle().await?;
        let (dir, filesystem) = self
            .filesystem_with_authority(
                target_session_id,
                InboxAuthority::Lifecycle { _guard: lifecycle },
            )
            .await?;
        if Self::owned_enabled_retaining(&dir, Some(&filesystem)).await? {
            return Err(SessionInboxError::InvalidClaim(
                "owned Inbox claim API required".into(),
            ));
        }
        for queue in ["new", "cur", "corrupt"] {
            let path = dir.join(queue);
            filesystem.create_dir(&path).await.map_err(|error| {
                SessionInboxError::Storage(format!(
                    "create SessionInbox mailbox directory {}: {error}",
                    path.display()
                ))
            })?;
        }
        let (activation_generation, versioned) = Self::read_activation_watermark(&dir).await?;
        let limit = limit.min(self.limits.max_claim_batch);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let interrupt_prefix = Self::read_interrupt_generation(&dir).await?;

        // The coordinator grants a prefix; an immediate producer grants only
        // its own message. Recovery cannot promote an earlier staged sibling.
        let mut eligible = Vec::new();
        for queue in ["cur", "new"] {
            for (generation, name, path) in
                Self::queue_entries(&dir, queue, &filesystem, true).await?
            {
                let (intent, _) = self.queue_intent(&path, versioned, None).await?;
                if intent
                    .as_ref()
                    .is_some_and(|intent| !intent.admits_run(active_run_id))
                {
                    continue;
                }
                if Self::eligible(generation, activation_generation, intent.clone()) {
                    {
                        let path = dir.join(queue).join(&name);
                        let bytes = tokio::fs::read(&path)
                            .await
                            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                        if let Ok(wrapper) = serde_json::from_slice::<InboxMessage>(&bytes) {
                            if Self::activation_intent(&wrapper.body)?
                                .as_ref()
                                .and_then(SessionInboxActivationIntent::root_chat_mode)
                                .is_some()
                            {
                                // Old Hosts could publish V5 to the Supervisor
                                // under their publication-only contract. Keep
                                // that existing queue consumable. Ordinary
                                // Roots always require the owned writer.
                                let historical_supervisor = target_session_id
                                    == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
                                    && self
                                        .sessions
                                        .load_session_unlocked(target_session_id)
                                        .await
                                        .map_err(|error| {
                                            SessionInboxError::Storage(error.to_string())
                                        })?
                                        .is_some_and(|session| {
                                            session.supervisor_incarnation_id().is_some()
                                        });
                                if !historical_supervisor {
                                    continue;
                                }
                            }
                            if let Ok(envelope) =
                                serde_json::from_value::<SessionMessageEnvelope>(wrapper.body)
                            {
                                if let Some(handle) = envelope.background_exec_completion_handle() {
                                    let target = self
                                        .sessions
                                        .background_exec_completion_target_under_lifecycle(
                                            &envelope, handle, generation,
                                        )
                                        .await
                                        .map_err(|error| {
                                            SessionInboxError::Storage(error.to_string())
                                        })?;
                                    if !matches!(target, Some((_, false)))
                                        || intent.as_ref().and_then(|intent| intent.policy().ok())
                                            != Some(SessionActivationPolicy::RespectSpecificWait)
                                    {
                                        continue;
                                    }
                                }
                                if envelope.is_child_wait_expiry_notice()
                                    || envelope.mcp_task_completion().is_some()
                                    || bamboo_domain::is_scoped_loop_control(&envelope)
                                        != scoped_only
                                    || active_run_id.is_some_and(|run_id| {
                                        envelope.waits_for_successor_of_run(run_id)
                                    })
                                {
                                    continue;
                                }
                            }
                        }
                    }
                    eligible.push((
                        generation,
                        name,
                        queue == "cur",
                        Self::effective_activation_policy(
                            generation,
                            activation_generation,
                            interrupt_prefix,
                            intent,
                        )?,
                    ));
                }
            }
        }
        eligible.sort_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.cmp(&right.1))
                // A recovered canonical claim wins over an impossible duplicate
                // filename in `new/`.
                .then_with(|| right.2.cmp(&left.2))
        });

        let mut claims = Vec::new();
        for (_generation, claim_id, already_claimed, activation_policy) in eligible {
            if claims.len() >= limit {
                break;
            }
            let cur_path = dir.join("cur").join(&claim_id);
            if !already_claimed {
                let new_path = dir.join("new").join(&claim_id);
                match filesystem.rotate(&new_path, &cur_path).await {
                    Ok(()) => {}
                    Err(error) if error.kind() == ErrorKind::NotFound => continue,
                    Err(error) => {
                        return Err(SessionInboxError::Storage(format!(
                            "claim SessionInbox message {}: {error}",
                            new_path.display()
                        )));
                    }
                }
            }
            let decoded = async {
                let bytes = tokio::fs::read(&cur_path)
                    .await
                    .map_err(|error| error.to_string())?;
                let wrapper = serde_json::from_slice::<InboxMessage>(&bytes)
                    .map_err(|error| error.to_string())?;
                if wrapper.kind != InboxKind::SessionEnvelope {
                    return Err(format!("unexpected inbox kind {:?}", wrapper.kind));
                }
                let generation =
                    Self::claim_generation(&claim_id).map_err(|error| error.to_string())?;
                let envelope = serde_json::from_value::<SessionMessageEnvelope>(wrapper.body)
                    .map_err(|error| error.to_string())?;
                envelope.validate().map_err(|error| error.to_string())?;
                if envelope.target_session_id != target_session_id {
                    return Err(format!(
                        "claim target {} does not match inbox {target_session_id}",
                        envelope.target_session_id
                    ));
                }
                Ok(SessionInboxClaim {
                    envelope,
                    generation,
                    activation_policy,
                    claim_id,
                })
            }
            .await;
            match decoded {
                Ok(claim) => claims.push(claim),
                Err(reason) => {
                    filesystem.quarantine(&dir, &cur_path, &reason).await?;
                }
            }
        }
        Ok(claims)
    }
}

impl FileSessionInbox {
    /// Remove only previous paced deliveries whose exact run can no longer
    /// consume them. The successor holds the same physical Root/Inbox fence
    /// as an owned claim. No cursor or admission receipt is fabricated.
    async fn retire_stale_paced_loop_deliveries(
        &self,
        dir: &Path,
        filesystem: &OwnedFilesystem,
        owner: &bamboo_domain::RootActorRuntimeWrite,
    ) -> Result<(), SessionInboxError> {
        for queue in ["new", "cur"] {
            for (_, _, path) in Self::owned_queue_entries(dir, queue, filesystem).await? {
                let bytes = match Self::read_receipt_bytes(
                    &path,
                    ReceiptLookupMode::Observe {
                        max_bytes: self.max_transport_bytes(),
                    },
                )
                .await
                {
                    Ok(bytes) => bytes,
                    Err(error)
                        if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::InvalidData) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
                };
                let Ok((wrapper, _)) = Self::decode_owned_wrapper(&bytes) else {
                    continue;
                };
                let Ok(envelope) =
                    serde_json::from_value::<SessionMessageEnvelope>(wrapper.body.clone())
                else {
                    continue;
                };
                if !envelope.is_paced_loop_iteration()
                    || envelope.target_session_id != owner.fence.actor_id
                {
                    continue;
                }
                let Some(intent) = Self::activation_intent(&wrapper.body)? else {
                    continue;
                };
                if intent.is_queue_only()
                    && intent.expected_run_id() == envelope.paced_loop_run_id()
                    && intent
                        .expected_run_id()
                        .is_some_and(|run| run != owner.fence.run_id)
                {
                    filesystem
                        .remove(&path)
                        .await
                        .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn bind_scoped_checkpoint(
        &self,
        owner: Option<&bamboo_domain::RootActorRuntimeWrite>,
        sessions_dir: &Path,
    ) -> std::io::Result<Self> {
        if self.sessions.root_sessions_directory() != sessions_dir || self.child_owner.is_some() {
            return Err(std::io::Error::other(
                "scoped Loop Inbox storage identity mismatch",
            ));
        }
        match owner {
            Some(owner) => self.bind_root_owner(owner, sessions_dir),
            None if self.root_owner.is_none() => Ok(self.clone()),
            None => Err(std::io::Error::other(
                "scoped Loop requires the bound Root writer",
            )),
        }
    }

    /// Synchronous proof only while the original Inbox operation lock is held.
    pub(crate) fn locked_scoped_legacy_claim(
        &self,
        dir: &Path,
        claim: &SessionInboxClaim,
        allow_terminal: bool,
    ) -> Result<(), SessionInboxError> {
        Self::validate_claim_name(&claim.claim_id)?;
        use std::io::Read;
        let path = dir.join("cur").join(&claim.claim_id);
        if !std::fs::symlink_metadata(&path)
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?
            .file_type()
            .is_file()
        {
            return Err(SessionInboxError::InvalidClaim(
                "Loop claim is not a regular file".into(),
            ));
        }
        let file =
            File::open(&path).map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let mut bytes = Vec::new();
        file.take(self.max_transport_bytes() as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if bytes.len() > self.max_transport_bytes() {
            return Err(SessionInboxError::InvalidClaim(
                "claim exceeds transport limit".into(),
            ));
        }
        let (wrapper, lease) = Self::decode_owned_wrapper(&bytes)?;
        let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
            .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
        if lease.is_some()
            || wrapper.kind != InboxKind::SessionEnvelope
            || Self::claim_generation(&claim.claim_id)? != claim.generation
            || envelope != claim.envelope
            || !bamboo_domain::is_scoped_loop_control(&envelope)
        {
            return Err(SessionInboxError::InvalidClaim(
                "legacy Loop claim identity changed".into(),
            ));
        }
        if !allow_terminal {
            match std::fs::symlink_metadata(Self::admitted_path(dir, &envelope.id)) {
                Ok(_) => {
                    return Err(SessionInboxError::InvalidClaim(
                        "Loop claim already terminal".into(),
                    ))
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
            }
        }
        Ok(())
    }

    pub(crate) async fn ack_scoped_legacy_with_filesystem(
        &self,
        dir: &Path,
        target: &str,
        claim: &SessionInboxClaim,
        filesystem: OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        self.ack_unlocked(dir, target, claim, AckAuthority::ScopedLegacy(&filesystem))
            .await
    }

    /// Stop is already committed, and its exact claim has not been ACKed yet.
    /// The supplied filesystem owns canonical, real writer, Inbox and exact
    /// live-owner guards. Retiring a transport is not consumer admission.
    pub(crate) async fn retire_scoped_loop_tail_with_filesystem(
        &self,
        dir: &Path,
        binding: &bamboo_domain::ScopedLoopControlBinding,
        stop: &bamboo_domain::ScopedLoopControlClaim,
        committed: &bamboo_domain::Session,
        filesystem: &OwnedFilesystem,
    ) -> Result<(), SessionInboxError> {
        let invalid = |reason: &str| SessionInboxError::InvalidClaim(reason.into());
        let stop_input = bamboo_domain::scoped_loop_control_input(stop.envelope())
            .map_err(SessionInboxError::InvalidClaim)?
            .ok_or_else(|| invalid("scoped Stop input required for retirement"))?;
        if stop_input.binding != *binding
            || !matches!(
                stop_input.command,
                bamboo_domain::LoopControlRequest::Stop { .. }
            )
            || !SessionStoreV2::scoped_loop_execution_stopped(committed, binding)
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?
            || !bamboo_domain::has_scoped_loop_consumption(committed, stop.envelope())
            || !bamboo_domain::scoped_loop_consumptions(committed)
                .map_err(SessionInboxError::InvalidClaim)?
                .iter()
                .any(|record| record.input_id == stop.envelope().id && record.configured)
            || !committed.session_inbox_admission().is_some_and(|cursor| {
                cursor.contains(&stop.envelope().id)
                    && cursor.last_admitted_sequence >= stop.generation()
            })
        {
            return Err(invalid("scoped Stop retirement proof changed"));
        }
        let mut entries = Vec::new();
        for queue in ["new", "cur"] {
            // Read-only selection: malformed names/non-regular entries remain
            // the normal corruption handler's work, never this scope's proof.
            let mut reader = match tokio::fs::read_dir(dir.join(queue)).await {
                Ok(reader) => reader,
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
            };
            while let Some(entry) = reader
                .next_entry()
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?
            {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.ends_with(".json") || name.starts_with('.') {
                    continue;
                }
                let Ok(generation) = Self::claim_generation(&name) else {
                    continue;
                };
                if !entry
                    .file_type()
                    .await
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?
                    .is_file()
                {
                    continue;
                }
                entries.push((generation, name, entry.path()));
            }
        }
        if entries.len() > self.limits.max_backlog {
            return Err(invalid("scoped Stop backlog exceeds configured bound"));
        }
        entries.sort_by_key(|entry| entry.0);
        let expected_intent = Some(SessionInboxActivationIntent::for_expected_run(
            &binding.owner_run_id,
        )?);
        for (generation, name, path) in entries {
            if generation <= stop.generation() {
                continue;
            }
            let bytes = match Self::read_receipt_bytes(
                &path,
                ReceiptLookupMode::Observe {
                    max_bytes: self.max_transport_bytes(),
                },
            )
            .await
            {
                Ok(bytes) => bytes,
                // An overlarge unknown transport is not authority to delete it.
                Err(error) if error.kind() == ErrorKind::InvalidData => continue,
                Err(error) => return Err(SessionInboxError::Storage(error.to_string())),
            };
            let Ok(raw) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
                continue;
            };
            let Some(body) = raw.get("body") else {
                continue;
            };
            let Some(candidate) = scoped_retirement::scoped_transport_binding(body) else {
                continue;
            };
            if candidate != *binding {
                continue;
            }
            // Only a fixed instruction with this exact full binding reaches
            // strict decoding. A foreign/User corrupt body is not our input.
            let (wrapper, lease) = Self::decode_owned_wrapper(&bytes)?;
            if wrapper.kind != InboxKind::SessionEnvelope {
                return Err(invalid("scoped Stop tail transport kind changed"));
            }
            if let Some(lease) = &lease {
                if !Self::owned_enabled(dir).await?
                    || !lease.matches_transport_name(generation, &name)
                {
                    return Err(invalid("scoped Stop tail lease transport changed"));
                }
            }
            if !Self::read_activation_watermark(dir).await?.1 {
                return Err(invalid("scoped Stop tail requires its v2 watermark"));
            }
            let intent = Self::activation_intent(&wrapper.body)?;
            let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
                .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
            envelope
                .validate()
                .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
            let Some(input) = bamboo_domain::scoped_loop_control_input(&envelope)
                .map_err(SessionInboxError::InvalidClaim)?
            else {
                continue;
            };
            if input.binding != *binding {
                continue;
            }
            if envelope.target_session_id != binding.target_session_id || intent != expected_intent
            {
                return Err(invalid("scoped Stop tail binding/intent changed"));
            }
            if committed
                .session_inbox_admission()
                .is_some_and(|cursor| cursor.contains(&envelope.id))
                || bamboo_domain::has_scoped_loop_consumption(committed, &envelope)
                || Self::admitted_receipt_in_mode(
                    dir,
                    &envelope,
                    ReceiptLookupMode::Observe {
                        max_bytes: self.max_transport_bytes(),
                    },
                )
                .await?
                .is_some()
            {
                // A durable application is not an unadmitted cancellation.
                return Err(invalid("scoped Stop tail already has admission proof"));
            }
            filesystem
                .cancel_if_absent(dir, &path, &name)
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        }
        Ok(())
    }

    async fn claim_root_selected(
        &self,
        target: &str,
        run: &str,
        receipt: Option<&SessionInboxReceipt>,
        consumer: &bamboo_domain::SessionInboxConsumerId,
        filter: owned::InputFilter,
    ) -> Result<Option<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        if !self
            .root_owner
            .as_ref()
            .is_some_and(|owner| owner.fence.run_id == run)
        {
            return Err(SessionInboxError::InvalidClaim(
                "Root Inbox run differs from its execution capability".into(),
            ));
        }
        let inbox = self.clone();
        let target = target.to_owned();
        let run = run.to_owned();
        let receipt = receipt.cloned();
        let consumer = consumer.clone();
        owned::complete_owned(async move {
            let claim = async |receipt: Option<&SessionInboxReceipt>| {
                let mut selected = None;
                let result = inbox
                    .claim_owned_impl(
                        &target,
                        1,
                        Some(&run),
                        owned::LeaseTiming::ActorInput {
                            consumer: &consumer,
                            selected: receipt.is_none().then_some(&mut selected),
                        },
                        receipt,
                        filter.clone(),
                    )
                    .await
                    .map(|mut claims| claims.pop());
                (result, selected)
            };
            match claim(receipt.as_ref()).await {
                (Err(SessionInboxError::OwnedLeaseExpired), Some(receipt)) => {
                    // Reacquire the writer and Inbox guards for the same input. A
                    // missing receipt cannot turn a selected input into an empty run.
                    let (recovered, _) = claim(Some(&receipt)).await;
                    Ok(Some(
                        recovered?.ok_or(SessionInboxError::OwnedLeaseExpired)?,
                    ))
                }
                (result, _) => result,
            }
        })
        .await
    }
}

#[async_trait]
impl SessionInboxPort for FileSessionInbox {
    fn bind_scoped_transport_runtime(
        &self,
        runtime: Weak<dyn bamboo_domain::SessionActivationPort>,
        instance: Arc<()>,
    ) -> bool {
        let mut slot = self
            .scoped_runtime
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match slot.as_ref() {
            Some((previous, identity)) if previous.upgrade().is_some() => {
                Arc::ptr_eq(identity, &instance)
            }
            _ => {
                *slot = Some((runtime, instance));
                true
            }
        }
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    async fn deliver_supervisor_loop_control(
        &self,
        binding: &bamboo_domain::ScopedLoopControlBinding,
        envelope: &SessionMessageEnvelope,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    ) -> Result<bamboo_domain::SessionInboxSteerReceipt, SessionInboxError> {
        if let Some((_, expected)) = self
            .scoped_runtime
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            if !activation
                .scoped_transport_runtime_instance()
                .is_some_and(|actual| Arc::ptr_eq(&actual, expected))
            {
                return Err(SessionInboxError::InvalidClaim(
                    "scoped Loop delivery belongs to another runtime".into(),
                ));
            }
        }
        let input = bamboo_domain::scoped_loop_control_input(envelope)
            .map_err(SessionInboxError::InvalidClaim)?
            .ok_or_else(|| SessionInboxError::InvalidClaim("typed Loop input required".into()))?;
        if input.binding != *binding {
            return Err(SessionInboxError::InvalidClaim(
                "Loop input binding mismatch".into(),
            ));
        }
        let authority = self
            .sessions
            .lock_scoped_loop_authority(binding)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let scoped_loop_stopped = authority.scoped_loop_stopped();
        let native_census = authority.scoped_native();
        let state = self
            .deliver_with_lifecycle_held_run(
                envelope,
                InboxAuthority::Supervisor { _guard: authority },
                None,
                Some(SessionInboxActivationIntent::for_expected_run(
                    &binding.owner_run_id,
                )?),
                Some(ExpectedRunAdmission {
                    target_session_id: binding.target_session_id.clone(),
                    target_created_at: binding.target_created_at,
                    expected_run_id: binding.owner_run_id.clone(),
                    activation,
                    scoped_loop: Some(binding.clone()),
                    scoped_loop_stopped,
                    native_census,
                }),
            )
            .await?;
        Ok(bamboo_domain::SessionInboxSteerReceipt {
            delivery: state.receipt.delivery,
            replayed: state.replayed,
            active_delivery_notified: state.active_delivery_notified,
        })
    }

    async fn claim_scoped_loop_controls(
        &self,
        target: &str,
        limit: usize,
        run: Option<&str>,
    ) -> Result<Vec<SessionInboxClaim>, SessionInboxError> {
        self.claim_for_turn_selected(target, limit, run, true).await
    }

    async fn claim_owned_scoped_loop_controls(
        &self,
        target: &str,
        limit: usize,
        run: Option<&str>,
        request: &bamboo_domain::SessionInboxLeaseRequest,
    ) -> Result<Vec<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let run = run.map(str::to_owned);
        let request = request.clone();
        owned::complete_owned(async move {
            inbox
                .claim_owned_impl(
                    &target,
                    limit,
                    run.as_deref(),
                    owned::LeaseTiming::Absolute(&request),
                    None,
                    owned::InputFilter::ScopedControl,
                )
                .await
        })
        .await
    }

    async fn claim_owned(
        &self,
        target: &str,
        limit: usize,
        run: Option<&str>,
        request: &bamboo_domain::SessionInboxLeaseRequest,
    ) -> Result<Vec<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let run = run.map(str::to_owned);
        let request = request.clone();
        owned::complete_owned(async move {
            inbox
                .claim_owned_impl(
                    &target,
                    limit,
                    run.as_deref(),
                    owned::LeaseTiming::Absolute(&request),
                    None,
                    owned::InputFilter::Ordinary,
                )
                .await
        })
        .await
    }

    async fn claim_owned_receipt(
        &self,
        target: &str,
        receipt: &SessionInboxReceipt,
        run: Option<&str>,
        request: &bamboo_domain::SessionInboxLeaseRequest,
    ) -> Result<Option<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let receipt = receipt.clone();
        let run = run.map(str::to_owned);
        let request = request.clone();
        owned::complete_owned(async move {
            inbox
                .claim_owned_impl(
                    &target,
                    1,
                    run.as_deref(),
                    owned::LeaseTiming::Absolute(&request),
                    Some(&receipt),
                    owned::InputFilter::Ordinary,
                )
                .await
                .map(|mut claims| claims.pop())
        })
        .await
    }

    async fn has_ready_discussion_mention(
        &self,
        session: &bamboo_domain::Session,
        limit: usize,
    ) -> Result<bool, SessionInboxError> {
        self.ready_discussion_mention(session, limit).await
    }

    async fn claim_root_input(
        &self,
        target: &str,
        run: &str,
        receipt: Option<&SessionInboxReceipt>,
        consumer: &bamboo_domain::SessionInboxConsumerId,
    ) -> Result<Option<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        self.claim_root_selected(target, run, receipt, consumer, owned::InputFilter::Ordinary)
            .await
    }

    async fn claim_work_root_input(
        &self,
        target: &str,
        run: &str,
        selection: bamboo_domain::session::inbox::WorkRootInput<'_>,
        consumer: &bamboo_domain::SessionInboxConsumerId,
    ) -> Result<Option<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        use bamboo_domain::session::inbox::WorkRootInput;
        let filter = match selection {
            WorkRootInput::Dispatch(id) => owned::InputFilter::WorkDispatch(id.clone()),
            WorkRootInput::Peer { binding } => {
                owned::InputFilter::WorkPeer(Self::work_peer_binding_digest(binding))
            }
        };
        self.claim_root_selected(target, run, None, consumer, filter)
            .await
    }

    async fn claim_root_interjection(
        &self,
        target: &str,
        run: &str,
        consumer: &bamboo_domain::SessionInboxConsumerId,
    ) -> Result<Option<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        self.claim_root_selected(
            target,
            run,
            None,
            consumer,
            owned::InputFilter::Interjection,
        )
        .await
    }

    async fn claim_child_input(
        &self,
        target: &str,
        run: &str,
        consumer: &bamboo_domain::SessionInboxConsumerId,
    ) -> Result<Option<bamboo_domain::SessionInboxOwnedClaim>, SessionInboxError> {
        let Some(owner) = &self.child_owner else {
            return Err(SessionInboxError::InvalidClaim(
                "Child input requires a bound Child Inbox".into(),
            ));
        };
        if owner.fence.actor_id != target || owner.fence.run_id != run {
            return Err(SessionInboxError::InvalidClaim(
                "Child Inbox target or run differs from its execution capability".into(),
            ));
        }
        let inbox = self.clone();
        let fence = owner.fence.clone();
        let consumer = consumer.clone();
        owned::complete_owned(async move {
            inbox
                .claim_owned_impl(
                    &fence.actor_id,
                    1,
                    Some(&fence.run_id),
                    owned::LeaseTiming::ActorInput {
                        consumer: &consumer,
                        selected: None,
                    },
                    None,
                    owned::InputFilter::Ordinary,
                )
                .await
                .map(|mut claims| claims.pop())
        })
        .await
    }

    async fn renew_owned(
        &self,
        target: &str,
        claim: &bamboo_domain::SessionInboxOwnedClaim,
        request: &bamboo_domain::SessionInboxLeaseRequest,
    ) -> Result<bamboo_domain::SessionInboxOwnedClaim, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let claim = claim.clone();
        let request = request.clone();
        owned::complete_owned(
            async move { inbox.renew_owned_impl(&target, &claim, &request).await },
        )
        .await
    }

    async fn ack_owned(
        &self,
        target: &str,
        claim: &bamboo_domain::SessionInboxOwnedClaim,
        now: chrono::DateTime<Utc>,
    ) -> Result<(), SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let claim = claim.clone();
        owned::complete_owned(async move { inbox.ack_owned_impl(&target, &claim, now).await }).await
    }

    async fn release_owned(
        &self,
        target: &str,
        claim: &bamboo_domain::SessionInboxOwnedClaim,
    ) -> Result<(), SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let claim = claim.clone();
        owned::complete_owned(async move { inbox.release_owned_impl(&target, &claim).await }).await
    }

    async fn inspect_owned_leases(
        &self,
        target: &str,
        limit: usize,
        now: chrono::DateTime<Utc>,
    ) -> Result<Vec<bamboo_domain::SessionInboxLeaseInspection>, SessionInboxError> {
        self.inspect_owned_impl(target, limit, now).await
    }

    async fn inspect_wake_readiness(
        &self,
        target: &str,
        now: chrono::DateTime<Utc>,
    ) -> Result<bamboo_domain::SessionInboxWakeReadiness, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        owned::complete_owned(async move { inbox.inspect_wake_readiness_impl(&target, now).await })
            .await
    }

    async fn inspect_runtime_startup(
        &self,
        target: &str,
        generation: u64,
    ) -> Result<Option<bamboo_domain::SessionRuntimeStartup>, SessionInboxError> {
        self.inspect_runtime_startup_impl(target, generation).await
    }

    async fn fail_owned(
        &self,
        target: &str,
        claim: &bamboo_domain::SessionInboxOwnedClaim,
        report: &bamboo_domain::SessionInboxFailureReport,
    ) -> Result<bamboo_domain::SessionInboxFailureOutcome, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let claim = claim.clone();
        let report = report.clone();
        owned::complete_owned(async move { inbox.fail_owned_impl(&target, &claim, &report).await })
            .await
    }

    async fn inspect_dead_letters(
        &self,
        target: &str,
        limit: usize,
        principal: &bamboo_domain::SessionInboxAdministrationPrincipal,
    ) -> Result<Vec<bamboo_domain::SessionInboxDeadLetterInspection>, SessionInboxError> {
        self.inspect_dead_letters_impl(target, limit, principal)
            .await
    }

    async fn retry_dead_letter(
        &self,
        target: &str,
        id: &SessionMessageId,
        generation: u64,
        now: chrono::DateTime<Utc>,
        principal: &bamboo_domain::SessionInboxAdministrationPrincipal,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        let inbox = self.clone();
        let target = target.to_owned();
        let id = id.clone();
        let principal = principal.clone();
        owned::complete_owned(async move {
            inbox
                .retry_dead_letter_impl(&target, &id, generation, now, &principal)
                .await
        })
        .await
    }

    async fn deliver(
        &self,
        envelope: &SessionMessageEnvelope,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        self.deliver_with_freshness(envelope)
            .await
            .map(|(receipt, _)| receipt)
    }

    async fn deliver_with_freshness(
        &self,
        envelope: &SessionMessageEnvelope,
    ) -> Result<(SessionInboxReceipt, bool), SessionInboxError> {
        let lifecycle = self.lock_lifecycle().await?;
        let state = self
            .deliver_with_lifecycle_held_run(
                envelope,
                InboxAuthority::Lifecycle { _guard: lifecycle },
                None,
                None,
                None,
            )
            .await?;
        Ok((state.receipt.delivery, !state.replayed))
    }

    fn supports_runtime_target_lifetime(&self) -> bool {
        true
    }

    async fn deliver_runtime_for_target(
        &self,
        envelope: &SessionMessageEnvelope,
        target_created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        self.deliver_runtime_for_lifetime(envelope, target_created_at, None)
            .await
    }

    async fn queue_runtime_for_target(
        &self,
        envelope: &SessionMessageEnvelope,
        target_created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if envelope.is_exact_runtime_startup() {
            return Err(SessionInboxError::InvalidClaim(
                "queue-only Runtime admission cannot schedule a startup".into(),
            ));
        }
        self.deliver_runtime_for_lifetime(
            envelope,
            target_created_at,
            Some(SessionInboxActivationIntent::with_delivery(
                SessionMessageDeliveryIntent::QueueOnly,
            )),
        )
        .await
    }

    async fn trigger_runtime_for_target(
        &self,
        envelope: &SessionMessageEnvelope,
        target_created_at: chrono::DateTime<Utc>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        self.deliver_runtime_for_lifetime(
            envelope,
            target_created_at,
            Some(SessionInboxActivationIntent::with_delivery(
                SessionMessageDeliveryIntent::TriggerTurn,
            )),
        )
        .await
    }

    fn supports_mcp_task_completion(&self) -> bool {
        true
    }

    async fn deliver_mcp_task_completion(
        &self,
        envelope: &SessionMessageEnvelope,
        intent: SessionMessageDeliveryIntent,
        gate: &bamboo_domain::AdmissionGate,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        let completion = envelope
            .mcp_task_completion()
            .ok_or_else(|| SessionInboxError::InvalidClaim("invalid MCP task completion".into()))?;
        let lifecycle = self.lock_lifecycle().await?;
        if !self
            .sessions
            .mcp_task_conversation_is_current(&envelope.target_session_id, &completion.conversation)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?
        {
            return Err(SessionInboxError::InvalidClaim(
                "MCP task completion target conversation changed".into(),
            ));
        }
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::Lifecycle { _guard: lifecycle },
            Some(gate),
            Some(SessionInboxActivationIntent::with_delivery(intent)),
        )
        .await
    }

    async fn deliver_paced_loop_for_run(
        &self,
        envelope: &SessionMessageEnvelope,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if envelope.paced_loop_run_id() != Some(owner.fence.run_id.as_str())
            || envelope.target_session_id != owner.fence.actor_id
        {
            return Err(SessionInboxError::InvalidClaim(
                "invalid paced Loop runtime input or Root target".into(),
            ));
        }
        let expected_run_id = &owner.fence.run_id;
        self.deliver_with_run_authority(
            envelope,
            RunDeliveryAuthority::PacedLoop(owner),
            None,
            Some(SessionInboxActivationIntent::for_expected_run(
                expected_run_id,
            )?),
            Some(ExpectedRunAdmission {
                target_session_id: owner.fence.actor_id.clone(),
                target_created_at: owner.created_at,
                expected_run_id: expected_run_id.clone(),
                activation,
                scoped_loop: None,
                scoped_loop_stopped: false,
                native_census: None,
            }),
        )
        .await
        .map(|state| state.receipt.delivery)
    }

    async fn existing_staged_delivery(
        &self,
        envelope: &SessionMessageEnvelope,
    ) -> Result<Option<SessionInboxReceipt>, SessionInboxError> {
        envelope
            .validate()
            .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
        let (dir, filesystem) = self.owned_filesystem(&envelope.target_session_id).await?;
        Self::existing_receipt(&dir, envelope, None, &filesystem)
            .await
            .map(|receipt| receipt.map(|receipt| receipt.delivery))
    }

    async fn pending_child_outcomes(
        &self,
        target_session_id: &str,
        child_session_id: &str,
    ) -> Result<Vec<SessionMessageEnvelope>, SessionInboxError> {
        self.pending_child_outcomes_impl(target_session_id, child_session_id)
            .await
    }

    async fn deliver_with_gate(
        &self,
        envelope: &SessionMessageEnvelope,
        gate: &bamboo_domain::AdmissionGate,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        let lifecycle = self.lock_lifecycle().await?;
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::Lifecycle { _guard: lifecycle },
            Some(gate),
            None,
        )
        .await
    }

    async fn deliver_with_activation_intent(
        &self,
        envelope: &SessionMessageEnvelope,
        policy: SessionActivationPolicy,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        let lifecycle = self.lock_lifecycle().await?;
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::Lifecycle { _guard: lifecycle },
            gate,
            Some(SessionInboxActivationIntent::new(policy)),
        )
        .await
    }

    async fn deliver_background_child_chat(
        &self,
        envelope: &SessionMessageEnvelope,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<SessionInboxBackgroundChatReceipt, SessionInboxError> {
        let lifecycle = self.lock_lifecycle().await?;
        let state = self
            .deliver_with_lifecycle_held_run(
                envelope,
                InboxAuthority::Lifecycle { _guard: lifecycle },
                gate,
                Some(SessionInboxActivationIntent::for_background_child_chat()),
                None,
            )
            .await?;
        Ok(SessionInboxBackgroundChatReceipt {
            delivery: state.receipt.delivery,
            replayed_legacy_delivery: state.replayed_legacy_child_chat,
        })
    }

    async fn deliver_with_root_chat_mode(
        &self,
        envelope: &SessionMessageEnvelope,
        policy: SessionActivationPolicy,
        mode: &bamboo_domain::RootChatModePrecondition,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if !envelope.is_human_interactive_input() {
            return Err(SessionInboxError::InvalidClaim(
                "Root mode precondition requires a chat input".into(),
            ));
        }
        let intent = SessionInboxActivationIntent::for_root_chat_mode(policy, mode)?;
        // The mode operation and the lifetime writer cannot advance between
        // this canonical read and the owned Inbox rename.
        let guard = self
            .sessions
            .lock_root_chat_mode(&envelope.target_session_id, mode, None)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?
            .ok_or(SessionInboxError::RootChatModeConflict)?;
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::Root { _guard: guard },
            None,
            Some(intent),
        )
        .await
    }

    async fn deliver_task_retry(
        &self,
        envelope: &SessionMessageEnvelope,
        expected: &bamboo_domain::TaskRequestGuard,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if !envelope.is_human_interactive_input() {
            return Err(SessionInboxError::InvalidClaim(
                "Task retry requires a user input".into(),
            ));
        }
        let intent = SessionInboxActivationIntent::for_root_chat_mode(
            SessionActivationPolicy::RespectSpecificWait,
            &expected.mode,
        )?;
        let guard = self
            .sessions
            .lock_root_chat_mode(&envelope.target_session_id, &expected.mode, Some(expected))
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?
            .ok_or(SessionInboxError::RootChatModeConflict)?;
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::TaskRetry { _guard: guard },
            None,
            Some(intent),
        )
        .await
    }

    async fn deliver_supervisor_followup(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        target_created_at: chrono::DateTime<Utc>,
        envelope: &SessionMessageEnvelope,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if envelope.source
            != (SessionMessageSource::Session {
                session_id: supervisor.session_id.clone(),
            })
            || envelope.kind != bamboo_domain::SessionMessageKind::PeerMessage
        {
            return Err(SessionInboxError::InvalidClaim(
                "Supervisor followup requires its own typed Session peer origin".into(),
            ));
        }
        let authority = self
            .sessions
            .lock_current_user_target(supervisor, &envelope.target_session_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        // The legacy operation ID omits birth. Retain the caller's original
        // observation under the same physical guards before receipt lookup;
        // neither a fresh ID lookup nor a new empty Inbox may retarget it.
        if authority.target.created_at != target_created_at {
            return Err(SessionInboxError::InvalidClaim(
                "Supervisor followup target lifetime changed".into(),
            ));
        }
        let base = SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait);
        Self::check_ticket_input(&authority.target, None)?;
        let intent = if authority.target.kind == bamboo_domain::SessionKind::Root {
            Self::legacy_supervisor_root_intent(
                base,
                &bamboo_domain::SessionCallerReference::from(&authority.source),
                authority.target.created_at,
                envelope,
                None,
                None,
            )?
        } else {
            base
        };
        #[cfg(test)]
        if let Some((entered, release)) = &self.followup_authority_pause {
            entered.notify_one();
            release.notified().await;
        }
        // Never call public deliver here: a queued lifecycle writer would make
        // that nested shared acquisition deadlock. This is the same adapter,
        // operation lock, semantic receipt and Maildir transaction as deliver.
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::CurrentSupervisor {
                _guard: Box::new(authority),
            },
            None,
            Some(intent),
        )
        .await
    }

    async fn deliver_supervisor_current_user_followup(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        envelope: &SessionMessageEnvelope,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        self.deliver_supervisor_followup_with_material_notifications(
            caller, supervisor, target, envelope, false,
        )
        .await
    }

    async fn deliver_supervisor_followup_with_material_notifications(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        envelope: &SessionMessageEnvelope,
        notify_on_material_event: bool,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        self.deliver_supervisor_input(
            caller,
            supervisor,
            target,
            envelope,
            bamboo_domain::session::inbox::SupervisorInput::Followup {
                notify_on_material_event,
            },
        )
        .await
    }

    async fn deliver_supervisor_input(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        envelope: &SessionMessageEnvelope,
        input: bamboo_domain::session::inbox::SupervisorInput<'_>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        use bamboo_domain::session::inbox::SupervisorInput;
        let (notify_on_material_event, expected_dispatch) = match input {
            SupervisorInput::Followup {
                notify_on_material_event,
            } => (notify_on_material_event, None),
            SupervisorInput::BoundTicket { expected_dispatch } => (false, Some(expected_dispatch)),
        };
        if notify_on_material_event && self.material_handoff.get().is_none() {
            return Err(SessionInboxError::Storage(
                "managed Session material notifications require the installed native Host".into(),
            ));
        }
        let invalid = |message: &str| SessionInboxError::InvalidClaim(message.into());
        let operation = envelope
            .correlation_id
            .as_deref()
            .ok_or_else(|| invalid("current-user followup operation is missing"))?;
        bamboo_domain::SessionMessageId::parse(operation)
            .map_err(|error| invalid(&error.to_string()))?;
        let text = match &envelope.body {
            bamboo_domain::SessionMessageBody::Content(content)
                if content.parts.is_empty() && content.skill_request.is_none() =>
            {
                &content.text
            }
            _ => return Err(invalid("current-user followup requires bounded text")),
        };
        if caller.session_id != supervisor.session_id
            || caller.authority_identity
                != (bamboo_domain::SessionAuthorityIdentity::Supervisor {
                    incarnation_id: supervisor.incarnation_id,
                })
            || envelope.source
                != (SessionMessageSource::Session {
                    session_id: caller.session_id.clone(),
                })
            || envelope.target_session_id != target.session_id
            || envelope.id
                != bamboo_domain::supervisor_current_user_message_id(supervisor, target, operation)
            || envelope.kind != bamboo_domain::SessionMessageKind::PeerMessage
            || envelope.thread_id.is_some()
            || envelope.in_reply_to.is_some()
            || envelope.attempt.is_some()
            || text.trim().is_empty()
            || text.contains('\0')
            || text.len() > bamboo_domain::MAX_SESSION_PEER_MESSAGE_BYTES
        {
            return Err(invalid(
                "current-user followup identity or envelope mismatch",
            ));
        }
        // Respect an installed finite Host send capability, or retain the
        // never-installed namespace. This fence outlives every started writer.
        let send_scope = self
            .sessions
            .retain_current_user_send_scope(caller)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let requires_host_scope = matches!(
            &send_scope,
            crate::v2::host_session_scope::CurrentUserSendScope::Scoped { .. }
        );
        let mut authority = self
            .sessions
            .lock_current_user_target(supervisor, &target.session_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        if !caller.matches_session(&authority.source) || *target != authority.reference {
            return Err(invalid(
                "current-user original caller or target lifetime changed",
            ));
        }
        Self::check_ticket_input(&authority.target, expected_dispatch)?;
        if notify_on_material_event && authority.target.kind != bamboo_domain::SessionKind::Root {
            return Err(invalid("material notices require an independent Root"));
        }
        if notify_on_material_event {
            self.sessions
                .mark_material_notification_hint(
                    &authority.target.id,
                    authority.target.created_at,
                    envelope.id.as_str(),
                )
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        }
        self.sessions
            .validate_current_user_send_scope(&send_scope, &authority)
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        authority._send_scope = Some(send_scope);
        let base = SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait);
        let intent = if authority.target.kind == bamboo_domain::SessionKind::Root {
            let origin = bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser {
                supervisor: supervisor.clone(),
                supervisor_created_at: authority.source.created_at,
                caller: Some(caller.clone()),
                requires_host_scope: Some(requires_host_scope),
                notify_on_material_event,
                target: target.clone(),
                operation_id: SessionMessageId::parse(operation)
                    .map_err(|error| invalid(&error.to_string()))?,
            };
            if !origin.matches_input_envelope(envelope) {
                return Err(invalid("current-user Supervisor origin differs"));
            }
            base.with_supervised_root_origin(origin)?
        } else {
            base
        };
        #[cfg(test)]
        if let Some((entered, release)) = &self.followup_authority_pause {
            entered.notify_one();
            release.notified().await;
        }
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::CurrentSupervisor {
                _guard: Box::new(authority),
            },
            None,
            Some(intent),
        )
        .await
    }

    async fn stage_supervisor_patrol_notice(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        orchestration_revision: u64,
        envelope: &SessionMessageEnvelope,
        gate: &bamboo_domain::AdmissionGate,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if envelope.target_session_id != supervisor.session_id
            || envelope.source
                != (SessionMessageSource::Runtime {
                    subsystem: "ticket_patrol".into(),
                })
            || envelope.kind != bamboo_domain::SessionMessageKind::RuntimeInstruction
            || !matches!(&envelope.body,
                bamboo_domain::SessionMessageBody::RuntimeInstruction(instruction)
                if instruction.instruction == "ticket_patrol_escalation_v1"
                    && instruction.provider_message.is_none())
        {
            return Err(SessionInboxError::InvalidClaim(
                "Patrol notice requires its canonical runtime origin and Supervisor target".into(),
            ));
        }
        let authority = self
            .sessions
            .lock_supervisor_patrol_notice(supervisor, orchestration_revision)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::Supervisor { _guard: authority },
            Some(gate),
            None,
        )
        .await
    }

    async fn deliver_peer_message(
        &self,
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        reply_to: Option<&SessionMessageEnvelope>,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        self.deliver_peer_impl(envelope, source, target, reply_to, None)
            .await
            .map(|receipt| receipt.delivery)
    }

    async fn deliver_peer_steer(
        &self,
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        expected_run_id: &str,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    ) -> Result<bamboo_domain::SessionInboxSteerReceipt, SessionInboxError> {
        Self::validate_peer_route(envelope, source, target, None)?;
        let authority = self
            .sessions
            .lock_peer_delivery(source, target, None)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_peer_for_run(
            envelope,
            target.session_created_at,
            expected_run_id,
            activation,
            InboxAuthority::Peer { _guard: authority },
        )
        .await
    }

    async fn deliver_unscoped_peer_for_run(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        expected_run_id: &str,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    ) -> Result<bamboo_domain::SessionInboxSteerReceipt, SessionInboxError> {
        Self::validate_peer_route(envelope, source, target, None)?;
        let authority = self
            .sessions
            .lock_unscoped_peer_delivery(caller, source, target)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_peer_for_run(
            envelope,
            target.session_created_at,
            expected_run_id,
            activation,
            InboxAuthority::Unscoped { _guard: authority },
        )
        .await
    }

    async fn deliver_peer_message_with_intent(
        &self,
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        reply_to: Option<&SessionMessageEnvelope>,
        intent: SessionMessageDeliveryIntent,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        self.deliver_peer_impl(envelope, source, target, reply_to, Some(intent))
            .await
    }

    async fn deliver_current_user_peer_message(
        &self,
        envelope: &SessionMessageEnvelope,
        caller: &bamboo_domain::SessionCallerReference,
        target: &bamboo_domain::Session,
        reply_to: Option<&SessionMessageEnvelope>,
        intent: SessionMessageDeliveryIntent,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        Self::validate_peer_ids(envelope, &caller.session_id, &target.id, reply_to)?;
        Self::validate_peer_text(
            envelope,
            &caller.session_id,
            caller.created_at,
            &target.id,
            target.created_at,
        )?;
        if let Some(proof) = reply_to {
            // A received message from an earlier incarnation of this same
            // logical address cannot authorize a reply to its replacement.
            Self::validate_peer_text(
                proof,
                &target.id,
                target.created_at,
                &caller.session_id,
                caller.created_at,
            )?;
        }
        let authority = self
            .sessions
            .lock_current_user_peer_delivery(caller, target, reply_to)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::Unscoped { _guard: authority },
            None,
            Some(SessionInboxActivationIntent::with_delivery(intent)),
        )
        .await
    }

    async fn deliver_remote_peer_to_parent(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        parent: &bamboo_domain::ActorSession,
        fence: &bamboo_domain::ActorActivationFence,
        placement: &bamboo_domain::ActorPlacementRef,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        Self::validate_peer_route(envelope, source, parent, None)?;
        Self::validate_peer_text(
            envelope,
            &source.actor_id,
            source.session_created_at,
            &parent.actor_id,
            parent.session_created_at,
        )?;
        let (authority, gate) = self
            .sessions
            .lock_remote_peer_to_parent(caller, source, parent, fence, placement)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::Unscoped { _guard: authority },
            Some(&gate),
            Some(SessionInboxActivationIntent::with_delivery(
                SessionMessageDeliveryIntent::QueueOnly,
            )),
        )
        .await
    }

    async fn deliver_stopped_child_steering(
        &self,
        envelope: &SessionMessageEnvelope,
        parent: &bamboo_domain::ActorSession,
        child: &bamboo_domain::ActorSession,
        record: &bamboo_domain::ChildSteeringRecord,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        Self::validate_peer_route(envelope, parent, child, None)?;
        let authority = self
            .sessions
            .lock_child_steering_delivery(parent, child, record)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::Peer { _guard: authority },
            None,
            Some(SessionInboxActivationIntent::with_delivery(
                SessionMessageDeliveryIntent::TriggerTurn,
            )),
        )
        .await
    }

    async fn deliver_host_scoped_peer_message(
        &self,
        token: &bamboo_domain::HostSessionScopeToken,
        caller: &bamboo_domain::SessionCallerReference,
        envelope: &SessionMessageEnvelope,
        intent: SessionMessageDeliveryIntent,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        let authority = self
            .sessions
            .lock_host_scoped_peer_delivery(token, caller, envelope, false)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let base = authority.identity.activation_intent(intent);
        let observation = token
            .binding()
            .targets
            .get(&envelope.target_session_id)
            .map(|scope| &scope.observation);
        let intent = if let Some(observation) = observation
            .filter(|observation| observation.identity.kind == bamboo_domain::SessionKind::Root)
        {
            Self::legacy_supervisor_root_intent(
                base,
                caller,
                observation.identity.created_at,
                envelope,
                Some(true),
                None,
            )?
        } else {
            base
        };
        // The same private Inbox transaction and owned filesystem jobs retain
        // the original scope publication and complete physical authority set.
        // Never reenter public delivery or widen the ordinary same-tree port.
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::HostScoped {
                _guard: Box::new(authority),
            },
            None,
            Some(intent),
        )
        .await
    }

    async fn deliver_host_scoped_peer_for_run(
        &self,
        token: &bamboo_domain::HostSessionScopeToken,
        caller: &bamboo_domain::SessionCallerReference,
        envelope: &SessionMessageEnvelope,
        expected_run_id: &str,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    ) -> Result<bamboo_domain::SessionInboxSteerReceipt, SessionInboxError> {
        let authority = self
            .sessions
            .lock_host_scoped_peer_delivery(token, caller, envelope, true)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_peer_for_run(
            envelope,
            authority.target.identity.created_at,
            expected_run_id,
            activation,
            InboxAuthority::HostScoped {
                _guard: Box::new(authority),
            },
        )
        .await
    }

    async fn deliver_project_root_peer_for_run(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        envelope: &SessionMessageEnvelope,
        expected_run_id: &str,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    ) -> Result<bamboo_domain::SessionInboxSteerReceipt, SessionInboxError> {
        let authority = self
            .sessions
            .lock_same_project_root_peer(caller, &envelope.target_session_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        crate::v2::host_session_scope::validate_host_peer_envelope(
            caller,
            authority.target.created_at,
            envelope,
            true,
        )
        .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        self.deliver_peer_for_run(
            envelope,
            authority.target.created_at,
            expected_run_id,
            activation,
            InboxAuthority::ProjectPeer {
                _guard: Box::new(authority),
            },
        )
        .await
    }

    async fn deliver_project_worker_followup(
        &self,
        proof: &dyn bamboo_domain::ProjectWorkerFollowupProof,
        caller: &bamboo_domain::SessionCallerReference,
        envelope: &SessionMessageEnvelope,
        run: Option<(&str, Arc<dyn bamboo_domain::SessionActivationPort>)>,
    ) -> Result<bamboo_domain::ProjectWorkerDelivery, SessionInboxError> {
        use bamboo_domain::ProjectWorkerDelivery;
        let mut guard = self
            .sessions
            .lock_same_project_root_peer(caller, &envelope.target_session_id)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let birth = guard.target.created_at;
        let identity = crate::v2::host_session_scope::validate_host_peer_envelope(
            caller,
            birth,
            envelope,
            run.is_some(),
        )
        .map_err(|error| SessionInboxError::InvalidClaim(error.to_string()))?;
        guard.retain_manager(proof).map_err(|error| {
            if error.kind() == std::io::ErrorKind::PermissionDenied {
                SessionInboxError::InvalidClaim("Project Worker observation changed".into())
            } else {
                SessionInboxError::Storage(error.to_string())
            }
        })?;
        let defer_activation = guard.worker_blocker().is_some();
        let authority = InboxAuthority::ProjectPeer {
            _guard: Box::new(guard),
        };
        if let Some((expected, activation)) = run {
            return self
                .deliver_peer_for_run(envelope, birth, expected, activation, authority)
                .await
                .map(ProjectWorkerDelivery::Correction);
        }
        self.deliver_with_lifecycle_held_state(
            envelope,
            authority,
            None,
            Some(identity.activation_intent(SessionMessageDeliveryIntent::TriggerTurn)),
        )
        .await
        .map(|receipt| {
            if defer_activation && receipt.pending {
                ProjectWorkerDelivery::Deferred(receipt.delivery)
            } else {
                ProjectWorkerDelivery::Continuation(receipt)
            }
        })
    }

    async fn deliver_host_root_first_input(
        &self,
        token: &bamboo_domain::HostSessionScopeToken,
        caller: &bamboo_domain::SessionCallerReference,
        operation_id: uuid::Uuid,
        reserved_root: &bamboo_domain::Session,
        envelope: &SessionMessageEnvelope,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        let authority = self
            .sessions
            .lock_host_root_first_input(token, caller, operation_id, reserved_root, envelope)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let intent = Self::legacy_supervisor_root_intent(
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait),
            caller,
            reserved_root.created_at,
            envelope,
            Some(true),
            None,
        )?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::HostCreation {
                _guard: Box::new(authority),
            },
            None,
            Some(intent),
        )
        .await
    }

    async fn deliver_project_manager_root_first_input(
        &self,
        proof: &dyn bamboo_domain::ProjectManagerRootProof,
        caller: &bamboo_domain::SessionCallerReference,
        operation_id: uuid::Uuid,
        reserved_root: &bamboo_domain::Session,
        envelope: &SessionMessageEnvelope,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        let authority = self
            .sessions
            .lock_project_manager_root_first_input(
                proof,
                caller,
                operation_id,
                reserved_root,
                envelope,
            )
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let intent = Self::legacy_supervisor_root_intent(
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait),
            caller,
            reserved_root.created_at,
            envelope,
            Some(true),
            None,
        )?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::HostCreation {
                _guard: Box::new(authority),
            },
            None,
            Some(intent),
        )
        .await
    }

    fn supports_root_creation_material_notifications(&self) -> bool {
        self.material_handoff.get().is_some()
    }

    async fn deliver_unscoped_supervisor_root_first_input(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        operation_id: uuid::Uuid,
        reserved_root: &bamboo_domain::Session,
        envelope: &SessionMessageEnvelope,
        notify_on_material_event: bool,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        if notify_on_material_event && !self.supports_root_creation_material_notifications() {
            return Err(SessionInboxError::Storage(
                "managed Session material notifications require the installed native Host".into(),
            ));
        }
        let authority = self
            .sessions
            .lock_unscoped_supervisor_root_first_input(
                caller,
                supervisor,
                operation_id,
                reserved_root,
                envelope,
            )
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let notification_target = if notify_on_material_event {
            let (_, target) = authority.supervisor_sessions().ok_or_else(|| {
                SessionInboxError::InvalidClaim(
                    "first-input Supervisor authority is missing".into(),
                )
            })?;
            let reference = bamboo_domain::SupervisorCurrentUserTarget::capture(target)
                .map_err(|error| SessionInboxError::InvalidClaim(error.into()))?;
            self.sessions
                .mark_material_notification_hint(
                    &target.id,
                    target.created_at,
                    envelope.id.as_str(),
                )
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            Some(reference)
        } else {
            None
        };
        // This retained guard proves the unscoped source. An exact retry
        // keeps the original published Inbox intent.
        let intent = Self::legacy_supervisor_root_intent(
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait),
            caller,
            reserved_root.created_at,
            envelope,
            Some(false),
            notification_target,
        )?;
        self.deliver_with_lifecycle_held_state(
            envelope,
            InboxAuthority::Unscoped { _guard: authority },
            None,
            Some(intent),
        )
        .await
    }

    async fn deliver_unscoped_peer_message(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        envelope: &SessionMessageEnvelope,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        intent: Option<SessionMessageDeliveryIntent>,
    ) -> Result<SessionInboxDeliveryReceipt, SessionInboxError> {
        Self::validate_peer_route(envelope, source, target, None)?;
        let authority = self
            .sessions
            .lock_unscoped_peer_delivery(caller, source, target)
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let mut receipt = self
            .deliver_with_lifecycle_held_state(
                envelope,
                InboxAuthority::Unscoped { _guard: authority },
                None,
                Some(intent.map_or_else(
                    || {
                        SessionInboxActivationIntent::new(
                            SessionActivationPolicy::InterruptSpecificWait,
                        )
                    },
                    SessionInboxActivationIntent::with_delivery,
                )),
            )
            .await?;
        if intent.is_none() {
            // The old omitted-intent API always requests legacy activation,
            // including its exact retries. Explicit intents use real pending.
            receipt.pending = true;
        }
        Ok(receipt)
    }

    async fn deliver_unscoped_supervisor_followup(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target_created_at: chrono::DateTime<Utc>,
        envelope: &SessionMessageEnvelope,
    ) -> Result<SessionInboxReceipt, SessionInboxError> {
        if envelope.source
            != (SessionMessageSource::Session {
                session_id: supervisor.session_id.clone(),
            })
            || envelope.kind != bamboo_domain::SessionMessageKind::PeerMessage
        {
            return Err(SessionInboxError::InvalidClaim(
                "Supervisor followup requires its original Session origin".into(),
            ));
        }
        let authority = self
            .sessions
            .lock_unscoped_supervisor_delivery(
                caller,
                supervisor,
                &envelope.target_session_id,
                target_created_at,
            )
            .await
            .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
        let base = SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait);
        let (_, target) = authority.supervisor_sessions().ok_or_else(|| {
            SessionInboxError::InvalidClaim("Supervisor target unavailable".into())
        })?;
        Self::check_ticket_input(target, None)?;
        let intent = if authority.is_supervisor_root_target() {
            Self::legacy_supervisor_root_intent(
                base,
                caller,
                target_created_at,
                envelope,
                None,
                None,
            )?
        } else {
            base
        };
        self.deliver_with_lifecycle_held(
            envelope,
            InboxAuthority::Unscoped { _guard: authority },
            None,
            Some(intent),
        )
        .await
    }

    async fn mark_activation_eligible(
        &self,
        target_session_id: &str,
        generation: u64,
        policy: SessionActivationPolicy,
    ) -> Result<(), SessionInboxError> {
        #[cfg(test)]
        let _scope_drop = owned::ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target_session_id).await?;
        let delivered_generation = Self::read_generation(&dir).await?;
        if generation == 0 || generation > delivered_generation {
            return Err(SessionInboxError::InvalidClaim(format!(
                "activation generation {generation} is outside delivered range 1..={delivered_generation}"
            )));
        }
        // Publish the interrupt policy before the activation watermark. The
        // two values live in separate atomic files, so a crash may expose
        // `interrupt > activation`; it must never expose a newly eligible
        // explicit steering prefix as RespectSpecificWait.
        if policy == SessionActivationPolicy::InterruptSpecificWait {
            let current_interrupt = Self::read_interrupt_generation(&dir).await?;
            if generation > current_interrupt {
                Self::write_interrupt_watermark(&dir, generation, &filesystem).await?;
            }
        }
        let (current, versioned) = Self::read_activation_watermark(&dir).await?;
        if generation > current {
            #[cfg(test)]
            if self.activation_write_failure {
                return Err(SessionInboxError::Storage(
                    "injected activation watermark write failure".into(),
                ));
            }
            Self::write_activation_watermark(&dir, generation, versioned, &filesystem).await?;
        }
        Ok(())
    }

    async fn mark_message_activation_eligible(
        &self,
        target_session_id: &str,
        receipt: &SessionInboxReceipt,
        policy: SessionActivationPolicy,
    ) -> Result<(), SessionInboxError> {
        let inbox = self.clone();
        let target = target_session_id.to_owned();
        let receipt = receipt.clone();
        owned::complete_owned(async move {
            inbox
                .mark_message_activation_eligible_impl(&target, &receipt, policy)
                .await
        })
        .await
    }

    async fn coordinator_activation_generation(
        &self,
        target_session_id: &str,
    ) -> Result<u64, SessionInboxError> {
        let _lifecycle = self.lock_lifecycle().await?;
        let dir = self.inbox_dir(target_session_id).await?;
        let _guard = self.lock_operation(&dir).await?;
        Self::read_activation_generation(&dir).await
    }

    async fn claim(
        &self,
        target_session_id: &str,
        limit: usize,
    ) -> Result<Vec<SessionInboxClaim>, SessionInboxError> {
        self.claim_for_turn(target_session_id, limit, None).await
    }

    async fn claim_for_turn(
        &self,
        target_session_id: &str,
        limit: usize,
        active_run_id: Option<&str>,
    ) -> Result<Vec<SessionInboxClaim>, SessionInboxError> {
        self.claim_for_turn_selected(target_session_id, limit, active_run_id, false)
            .await
    }

    async fn was_admitted(
        &self,
        target_session_id: &str,
        id: &SessionMessageId,
    ) -> Result<bool, SessionInboxError> {
        let _lifecycle = self.lock_lifecycle().await?;
        let dir = self.inbox_dir(target_session_id).await?;
        let path = Self::admitted_path(&dir, id);
        match tokio::fs::read(&path).await {
            Ok(bytes) => {
                let receipt: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                let stored_id = receipt["id"].as_str().ok_or_else(|| {
                    SessionInboxError::Storage(format!(
                        "admitted receipt {} has no message id",
                        path.display()
                    ))
                })?;
                if stored_id != id.as_str() {
                    return Err(SessionInboxError::InvalidClaim(format!(
                        "admitted receipt digest collision: requested {}, stored {}",
                        id, stored_id
                    )));
                }
                Ok(true)
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(error) => Err(SessionInboxError::Storage(format!(
                "read admitted receipt {}: {error}",
                path.display()
            ))),
        }
    }

    async fn ack(
        &self,
        target_session_id: &str,
        claim: &SessionInboxClaim,
    ) -> Result<(), SessionInboxError> {
        if bamboo_domain::is_scoped_loop_control(&claim.envelope) {
            return Err(SessionInboxError::InvalidClaim(
                "Loop controls require checkpoint-before-ACK".into(),
            ));
        }
        Self::validate_claim_name(&claim.claim_id)?;
        if claim.envelope.target_session_id != target_session_id {
            return Err(SessionInboxError::InvalidClaim(
                "claim target mismatch".into(),
            ));
        }
        let lifecycle = self.lock_lifecycle().await?;
        let (dir, filesystem) = self
            .filesystem_with_authority(
                target_session_id,
                InboxAuthority::Lifecycle { _guard: lifecycle },
            )
            .await?;
        if Self::owned_enabled_retaining(&dir, Some(&filesystem)).await? {
            return Err(SessionInboxError::InvalidClaim(
                "owned Inbox ACK API required".into(),
            ));
        }
        self.ack_unlocked(
            &dir,
            target_session_id,
            claim,
            AckAuthority::Legacy(&filesystem),
        )
        .await
    }

    async fn pending_guidance(
        &self,
        target_session_id: &str,
    ) -> Result<Vec<SessionMessageEnvelope>, SessionInboxError> {
        #[cfg(test)]
        let _scope_drop = owned::ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target_session_id).await?;
        let mut entries = Self::owned_queue_entries(&dir, "new", &filesystem).await?;
        entries.sort_by_key(|entry| entry.0);
        let mut result = Vec::new();
        for (_, _, path) in entries {
            let bytes = tokio::fs::read(path)
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            let wrapper: InboxMessage = serde_json::from_slice(&bytes)
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            if envelope.is_guidance() && envelope.target_session_id == target_session_id {
                result.push(envelope);
            }
        }
        Ok(result)
    }

    async fn cancel_guidance(
        &self,
        target_session_id: &str,
        id: &SessionMessageId,
    ) -> Result<bool, SessionInboxError> {
        #[cfg(test)]
        let _scope_drop = owned::ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target_session_id).await?;
        // The same operation lock protects claim and withdrawal across adapters.
        // Retain the original envelope as a permanent deduplication tombstone.
        for (_, name, path) in Self::owned_queue_entries(&dir, "new", &filesystem).await? {
            let bytes = tokio::fs::read(&path)
                .await
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            let wrapper: InboxMessage = serde_json::from_slice(&bytes)
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            let envelope: SessionMessageEnvelope = serde_json::from_value(wrapper.body)
                .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
            if &envelope.id == id
                && envelope.is_guidance()
                && envelope.target_session_id == target_session_id
            {
                filesystem
                    .cancel(&dir, &path, &name)
                    .await
                    .map_err(|error| SessionInboxError::Storage(error.to_string()))?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn inspect(
        &self,
        target_session_id: &str,
    ) -> Result<SessionInboxBacklog, SessionInboxError> {
        #[cfg(test)]
        let _scope_drop = owned::ScopeDrop(self.owned_scope_drop.clone());
        let (dir, filesystem) = self.owned_filesystem(target_session_id).await?;
        let pending = Self::owned_queue_entries(&dir, "new", &filesystem)
            .await?
            .len();
        let claimed = Self::owned_queue_entries(&dir, "cur", &filesystem)
            .await?
            .len();
        let (prefix, versioned) = Self::read_activation_watermark(&dir).await?;
        let interrupt_prefix = Self::read_interrupt_generation(&dir).await?;
        let mut activation_generation = prefix;
        let mut interrupt_generation = 0;
        let mut wake_pending = false;
        for queue in ["new", "cur"] {
            for (generation, _, path) in Self::owned_queue_entries(&dir, queue, &filesystem).await?
            {
                let (intent, acknowledged) = self
                    .queue_intent(
                        &path,
                        versioned,
                        Some((&dir, target_session_id, generation)),
                    )
                    .await?;
                if !acknowledged && Self::wake_eligible(generation, prefix, intent.clone()) {
                    wake_pending = true;
                    activation_generation = activation_generation.max(generation);
                    if Self::effective_activation_policy(
                        generation,
                        prefix,
                        interrupt_prefix,
                        intent,
                    )? == SessionActivationPolicy::InterruptSpecificWait
                    {
                        interrupt_generation = interrupt_generation.max(generation);
                    }
                }
            }
        }
        let oldest_generation = Self::oldest_backlog_generation(&dir, &filesystem).await?;
        // Keep the historical prefix observation, but an inert QueueOnly item
        // below that prefix must not make activation_pending() true.
        if !wake_pending {
            if let Some(oldest) = oldest_generation {
                activation_generation = activation_generation.min(oldest.saturating_sub(1));
            }
        }
        Ok(SessionInboxBacklog {
            pending,
            claimed,
            generation: Self::read_generation(&dir).await?,
            activation_generation,
            coordinator_generation: prefix,
            interrupt_generation,
            oldest_generation,
        })
    }
}

#[cfg(test)]
#[path = "session_inbox_supervisor_tests.rs"]
mod supervisor_tests;

#[cfg(test)]
#[path = "session_inbox_activation_tests.rs"]
mod activation_intent_tests;

#[cfg(test)]
#[path = "session_inbox_owned_tests.rs"]
mod owned_tests;

#[cfg(test)]
#[path = "session_inbox_receipt_tests.rs"]
mod receipt_tests;

#[cfg(test)]
#[path = "session_inbox_current_user_peer_tests.rs"]
mod current_user_peer_tests;
#[cfg(test)]
#[path = "session_inbox_host_scope_tests.rs"]
mod host_scope_tests;

#[cfg(test)]
#[path = "session_inbox_host_create_tests.rs"]
mod host_create_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{
        Session, SessionChildOutcome, SessionMessageBody, SessionMessageKind, SessionMessageSource,
        Storage,
    };
    use tempfile::TempDir;

    #[tokio::test]
    async fn root_lease_wait_rechecks_utc_after_an_early_wake() {
        let deadline = Utc::now();
        let mut readings = [
            deadline - chrono::Duration::milliseconds(2),
            deadline - chrono::Duration::milliseconds(1),
            deadline,
        ]
        .into_iter();
        wait_for_root_lease_deadline(deadline, || readings.next().expect("already expired")).await;
        assert_eq!(readings.len(), 0, "returned before the persisted deadline");
    }

    async fn fixture(
        limits: SessionInboxLimits,
    ) -> (TempDir, Arc<SessionStoreV2>, FileSessionInbox) {
        let temp = TempDir::new().unwrap();
        let sessions = Arc::new(
            SessionStoreV2::new(temp.path().to_path_buf())
                .await
                .unwrap(),
        );
        sessions
            .save_session(&Session::new("session-1", "model"))
            .await
            .unwrap();
        let inbox = FileSessionInbox::new(sessions.clone(), limits);
        (temp, sessions, inbox)
    }

    async fn authorize_latest(inbox: &FileSessionInbox) {
        let generation = inbox.inspect("session-1").await.unwrap().generation;
        inbox
            .mark_activation_eligible(
                "session-1",
                generation,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn mcp_task_completion_requires_the_original_conversation_and_reuses_its_receipt() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let session = sessions.load_session("session-1").await.unwrap().unwrap();
        let from_session = |origin: &Session| {
            bamboo_domain::SessionMcpTaskCompletion {
                conversation: bamboo_domain::SessionConversationFence::capture(origin).unwrap(),
                run_id: "original-run".into(),
                tool_call_id: "original-call".into(),
            }
            .into_envelope(
                SessionMessageId::new(),
                origin.id.clone(),
                bamboo_domain::SessionMessageContent::text("MCP result"),
            )
        };
        let intent = SessionMessageDeliveryIntent::TriggerTurn;
        let gate = bamboo_domain::AdmissionGate::default();
        let mut older = session.clone();
        older.created_at -= chrono::Duration::seconds(1);
        assert!(matches!(
            inbox
                .deliver_mcp_task_completion(&from_session(&older), intent, &gate)
                .await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
        let completion = from_session(&session);
        let receipt = inbox
            .deliver_mcp_task_completion(&completion, intent, &gate)
            .await
            .unwrap();
        assert_eq!(
            inbox
                .deliver_mcp_task_completion(&completion, intent, &gate)
                .await
                .unwrap(),
            receipt
        );
        assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 1);
        let startup = inbox
            .inspect_runtime_startup(&session.id, receipt.generation)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(startup.receipt, receipt);
        assert_eq!(startup.target_created_at, session.created_at);

        assert!(sessions.clear_session(&session.id).await.unwrap());
        assert!(matches!(
            inbox
                .deliver_mcp_task_completion(&from_session(&session), intent, &gate)
                .await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        assert!(inbox
            .inspect_wake_readiness(&session.id, Utc::now())
            .await
            .unwrap()
            .ready
            .is_none());
    }

    #[test]
    fn root_outcome_ack_lease_rejects_duplicate_nested_fields() {
        let lease = r#"{"version":1,"token":{"consumer":"consumer","epoch":1,"expires_at":"2026-10-29T00:00:00Z","incarnation":"00000000-0000-4000-8000-000000000001"},"policy":"respect_specific_wait"}"#;
        let parse = |lease: &str| {
            let receipt = format!(
                r#"{{"id":"input","generation":1,"semantic_digest":"digest","admitted_at":"2026-10-29T00:00:00Z","session_inbox_lease":{lease}}}"#
            );
            let receipt: AdmittedInputReceipt<'_> = serde_json::from_str(&receipt).unwrap();
            StoredLease::from_raw(receipt.session_inbox_lease.unwrap()).is_ok()
        };
        assert!(parse(lease));
        assert!(!parse(
            &lease.replace("\"epoch\":1", "\"epoch\":1,\"epoch\":1")
        ));
        assert!(!parse(
            &lease.replace("\"version\":1", "\"version\":1,\"version\":1")
        ));
        assert!(!parse(&lease.replace("\"epoch\":1", "\"epoch\":0")));
    }

    #[tokio::test]
    async fn material_proof_does_not_wait_for_a_local_or_peer_inbox_writer() {
        let (_home, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let bootstrap = sessions
            .get_or_create_default_supervisor("model")
            .await
            .unwrap();
        let reference = bamboo_domain::SupervisorReference::from(&bootstrap);
        let dir = inbox.inbox_dir("session-1").await.unwrap();
        let held = inbox.lock_operation(&dir).await.unwrap();
        let peer = FileSessionInbox::new(sessions.clone(), SessionInboxLimits::default());
        for reader in [&inbox, &peer] {
            let guard = sessions
                .try_lock_current_user_target(&reference, "session-1")
                .await
                .unwrap();
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                reader.filesystem_with_authority(
                    "session-1",
                    InboxAuthority::SupervisedRootOutcome {
                        inbox_dir: dir.clone(),
                        _guard: Arc::new(guard),
                    },
                ),
            )
            .await
            .expect("busy Inbox proof must return with its writer still retained");
            assert!(result
                .err()
                .expect("retained operation lock must exclude the proof")
                .to_string()
                .contains("busy"));
        }
        drop(held);
        let guard = sessions
            .try_lock_current_user_target(&reference, "session-1")
            .await
            .unwrap();
        inbox
            .filesystem_with_authority(
                "session-1",
                InboxAuthority::SupervisedRootOutcome {
                    inbox_dir: dir,
                    _guard: Arc::new(guard),
                },
            )
            .await
            .unwrap();
    }

    #[test]
    fn observer_receipt_proof_rejects_duplicate_fields_at_any_depth() {
        assert!(require_unique_json(br#"{"id":"a","body":{"items":[{"key":1}]}}"#).is_ok());
        assert!(require_unique_json(br#"{"id":"a","id":"a"}"#).is_err());
        assert!(require_unique_json(br#"{"body":{"items":[{"key":1,"key":1}]}}"#).is_err());
        assert!(require_unique_json(br#"{"id":"a"} false"#).is_err());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn supervised_root_outcome_does_not_follow_inbox_or_lock_symlinks() {
        use std::os::unix::fs::symlink;

        let mut violations = Vec::new();
        for link in ["inbox", "lock"] {
            let (temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
            let mut root = sessions.load_session("session-1").await.unwrap().unwrap();
            root.set_project_id_meta("synthetic-project");
            // A Project change must advance the canonical metadata revision, or
            // the Root context CAS rejects the save before this fixture reaches
            // the Inbox boundary it is meant to exercise.
            root.metadata_version += 1;
            sessions.save_session(&root).await.unwrap();
            let parent = sessions
                .get_or_create_default_supervisor("model")
                .await
                .unwrap();
            let supervisor = bamboo_domain::SupervisorReference::from(&parent);
            let authority = Arc::new(
                sessions
                    .lock_current_user_target(&supervisor, "session-1")
                    .await
                    .unwrap(),
            );
            let inbox_dir = sessions.sessions_root_dir().join("session-1").join("inbox");
            let outside = temp.path().join("outside");
            std::fs::create_dir(&outside).unwrap();
            assert!(!inbox_dir.exists(), "fixture must not already own an Inbox");
            let escaped = if link == "inbox" {
                symlink(&outside, &inbox_dir).unwrap();
                outside.join(OPERATION_LOCK_FILE)
            } else {
                std::fs::create_dir(&inbox_dir).unwrap();
                let escaped = outside.join("escaped-lock");
                symlink(&escaped, inbox_dir.join(OPERATION_LOCK_FILE)).unwrap();
                escaped
            };
            let result = inbox
                .filesystem_with_authority(
                    "session-1",
                    InboxAuthority::SupervisedRootOutcome {
                        _guard: authority,
                        inbox_dir,
                    },
                )
                .await;
            let rejected = result.is_err();
            drop(result);
            if escaped.exists() {
                violations.push(format!("{link} link wrote outside the canonical Inbox"));
            }
            if !rejected {
                violations.push(format!("{link} link did not fail closed"));
            }
        }
        assert!(violations.is_empty(), "{}", violations.join("; "));
    }

    /// Public legacy ACK opens the Inbox and its advisory lock through the
    /// retained filesystem. Both names must reject links during acquisition.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn legacy_ack_does_not_follow_inbox_or_lock_symlinks() {
        use std::os::unix::fs::symlink;

        let mut violations = Vec::new();
        for link in ["inbox", "lock"] {
            let (temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
            let inbox_dir = sessions.sessions_root_dir().join("session-1").join("inbox");
            let outside = temp.path().join("outside");
            std::fs::create_dir(&outside).unwrap();
            assert!(!inbox_dir.exists(), "fixture must not already own an Inbox");
            let escaped = if link == "inbox" {
                symlink(&outside, &inbox_dir).unwrap();
                outside.join(OPERATION_LOCK_FILE)
            } else {
                std::fs::create_dir(&inbox_dir).unwrap();
                let escaped = outside.join("escaped-lock");
                symlink(&escaped, inbox_dir.join(OPERATION_LOCK_FILE)).unwrap();
                escaped
            };
            let claim = SessionInboxClaim {
                envelope: SessionMessageEnvelope::user_input("session-1", "instruction"),
                generation: 1,
                activation_policy: SessionActivationPolicy::RespectSpecificWait,
                claim_id: "00000000000000000001.json".into(),
            };
            let result = inbox.ack("session-1", &claim).await;
            if escaped.exists() {
                violations.push(format!(
                    "{link} link took a lock outside the canonical Inbox"
                ));
            }
            if !matches!(result, Err(SessionInboxError::Storage(_))) {
                violations.push(format!(
                    "{link} link did not fail closed at the lock boundary: {result:?}"
                ));
            }
        }
        assert!(violations.is_empty(), "{}", violations.join("; "));
    }

    #[tokio::test]
    async fn root_outcome_notice_cannot_use_generic_inbox_admission() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let before = inbox.inspect("session-1").await.unwrap();
        for (subsystem, instruction) in [
            ("other_runtime", "supervised_root_outcome_v1"),
            ("supervised_root_outcome", "other_instruction"),
            ("other_runtime", "managed_root_blocker_v1"),
        ] {
            let envelope = SessionMessageEnvelope {
                id: SessionMessageId::new(),
                source: SessionMessageSource::Runtime {
                    subsystem: subsystem.into(),
                },
                target_session_id: "session-1".into(),
                kind: SessionMessageKind::RuntimeInstruction,
                body: SessionMessageBody::RuntimeInstruction(
                    bamboo_domain::SessionRuntimeInstruction {
                        instruction: instruction.into(),
                        content: Some(bamboo_domain::SessionMessageContent::text("untrusted")),
                        data: None,
                        provider_message: None,
                    },
                ),
                created_at: Utc::now(),
                thread_id: None,
                in_reply_to: None,
                attempt: None,
                correlation_id: None,
            };
            assert!(matches!(
                inbox.deliver(&envelope).await,
                Err(SessionInboxError::InvalidClaim(_))
            ));
        }
        let after = inbox.inspect("session-1").await.unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.pending, before.pending);
        assert_eq!(after.claimed, before.claimed);
    }

    #[test]
    fn supervised_root_origin_is_bound_without_changing_legacy_digest() {
        let target = Session::new("session-1", "model");
        let supervisor = bamboo_domain::SupervisorReference {
            session_id: bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let operation = SessionMessageId::parse("origin-operation").unwrap();
        let observation = bamboo_domain::SupervisorCurrentUserTarget::capture(&target).unwrap();
        let origin = bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser {
            supervisor: supervisor.clone(),
            supervisor_created_at: Utc::now(),
            caller: None,
            requires_host_scope: None,
            notify_on_material_event: false,
            target: observation.clone(),
            operation_id: operation.clone(),
        };
        let mut envelope = SessionMessageEnvelope::user_input(&target.id, "instruction");
        envelope.id = bamboo_domain::supervisor_current_user_message_id(
            &supervisor,
            &observation,
            operation.as_str(),
        );
        envelope.source = SessionMessageSource::Session {
            session_id: supervisor.session_id.clone(),
        };
        envelope.kind = SessionMessageKind::PeerMessage;
        envelope.correlation_id = Some(operation.to_string());
        let legacy =
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait);
        let upgraded = legacy
            .clone()
            .with_supervised_root_origin(origin.clone())
            .unwrap();
        let old_digest = FileSessionInbox::semantic_digest(&envelope).unwrap();
        assert_eq!(
            FileSessionInbox::delivery_digest(&envelope, Some(legacy)).unwrap(),
            old_digest
        );
        let digest = FileSessionInbox::delivery_digest(&envelope, Some(upgraded)).unwrap();
        assert_ne!(digest, old_digest);

        let mut changed_origin = origin;
        if let bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser { target, .. } =
            &mut changed_origin
        {
            target.metadata_version += 1;
        }
        let changed =
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait)
                .with_supervised_root_origin(changed_origin)
                .unwrap();
        assert_ne!(
            FileSessionInbox::delivery_digest(&envelope, Some(changed)).unwrap(),
            digest
        );
    }

    #[test]
    fn guarded_supervisor_retry_preserves_first_intent_and_rejects_changed_identity() {
        let target = Session::new("session-1", "model");
        let supervisor = bamboo_domain::SupervisorReference {
            session_id: bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let operation = SessionMessageId::parse("retry-operation").unwrap();
        let target_ref = bamboo_domain::SupervisorCurrentUserTarget::capture(&target).unwrap();
        let supervisor_birth = Utc::now();
        let origin = bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser {
            supervisor: supervisor.clone(),
            supervisor_created_at: supervisor_birth,
            caller: None,
            requires_host_scope: None,
            notify_on_material_event: false,
            target: target_ref.clone(),
            operation_id: operation.clone(),
        };
        let mut envelope = SessionMessageEnvelope::user_input(&target.id, "instruction");
        envelope.id = bamboo_domain::supervisor_current_user_message_id(
            &supervisor,
            &target_ref,
            operation.as_str(),
        );
        envelope.source = SessionMessageSource::Session {
            session_id: supervisor.session_id.clone(),
        };
        envelope.kind = SessionMessageKind::PeerMessage;
        envelope.correlation_id = Some(operation.to_string());
        let guard = GuardedSupervisorRoot {
            supervisor,
            supervisor_created_at: supervisor_birth,
            target_id: target.id.clone(),
            target_created_at: target.created_at,
        };
        let legacy = Some(SessionInboxActivationIntent::new(
            SessionActivationPolicy::RespectSpecificWait,
        ));
        let requested = Some(
            legacy
                .clone()
                .unwrap()
                .with_supervised_root_origin(origin.clone())
                .unwrap(),
        );
        assert!(FileSessionInbox::matching_first_intent(
            &legacy,
            &requested,
            &envelope,
            Some(&guard)
        ));
        assert!(!FileSessionInbox::matching_first_intent(
            &legacy, &requested, &envelope, None
        ));
        assert!(!FileSessionInbox::matching_first_intent(
            &None,
            &requested,
            &envelope,
            Some(&guard)
        ));
        // A legacy port may retry the same current-user ID without inventing
        // a new selected-target observation for the already written message.
        assert!(FileSessionInbox::matching_first_intent(
            &requested,
            &legacy,
            &envelope,
            Some(&guard)
        ));
        let queue_only = Some(SessionInboxActivationIntent::with_delivery(
            SessionMessageDeliveryIntent::QueueOnly,
        ));
        assert!(!FileSessionInbox::matching_first_intent(
            &queue_only,
            &requested,
            &envelope,
            Some(&guard)
        ));

        let mut refreshed = origin.clone();
        if let bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser { target, .. } =
            &mut refreshed
        {
            target.metadata_version += 1;
        }
        let refreshed = Some(
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait)
                .with_supervised_root_origin(refreshed)
                .unwrap(),
        );
        assert!(FileSessionInbox::matching_first_intent(
            &requested,
            &refreshed,
            &envelope,
            Some(&guard)
        ));

        let mut replacement = origin;
        if let bamboo_domain::SupervisedRootOutcomeInputOrigin::CurrentUser {
            supervisor_created_at,
            ..
        } = &mut replacement
        {
            *supervisor_created_at += chrono::Duration::seconds(1);
        }
        let replacement = Some(
            SessionInboxActivationIntent::new(SessionActivationPolicy::RespectSpecificWait)
                .with_supervised_root_origin(replacement)
                .unwrap(),
        );
        assert!(!FileSessionInbox::matching_first_intent(
            &requested,
            &replacement,
            &envelope,
            Some(&guard)
        ));
        let mut wrong_message = envelope.clone();
        wrong_message.correlation_id = Some("other-operation".into());
        assert!(!FileSessionInbox::matching_first_intent(
            &requested,
            &refreshed,
            &wrong_message,
            Some(&guard)
        ));
    }

    #[tokio::test]
    async fn cancellation_at_inbox_commit_publishes_no_message_after_restart() {
        let (_temp, sessions, mut inbox) = fixture(SessionInboxLimits::default()).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        inbox.admission_commit_pause = Some((entered.clone(), release.clone()));
        let inbox = Arc::new(inbox);
        let envelope = SessionMessageEnvelope::user_input("session-1", "cancel me");
        let gate = Arc::new(bamboo_domain::AdmissionGate::default());
        let delivery = {
            let inbox = inbox.clone();
            let gate = gate.clone();
            tokio::spawn(async move { inbox.deliver_with_gate(&envelope, &gate).await })
        };
        entered.notified().await;
        gate.cancel_if_pending();
        release.notify_one();
        assert!(matches!(
            delivery.await.unwrap(),
            Err(SessionInboxError::AdmissionCancelled)
        ));
        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        let backlog = reopened.inspect("session-1").await.unwrap();
        assert_eq!(backlog.pending + backlog.claimed, 0);
        assert_eq!(backlog.activation_generation, 0);
        let dir = reopened.inbox_dir("session-1").await.unwrap().join("new");
        let mut entries = tokio::fs::read_dir(dir).await.unwrap();
        assert!(entries.next_entry().await.unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn patrol_notice_cancelled_at_physical_rename_cannot_publish_late() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let bootstrap = sessions
            .get_or_create_default_supervisor("model")
            .await
            .unwrap();
        let reference = bamboo_domain::SupervisorReference::from(&bootstrap);
        let mut supervisor = sessions
            .load_session(&bootstrap.session_id)
            .await
            .unwrap()
            .unwrap();
        supervisor.set_root_orchestration_only(true).unwrap();
        sessions.save_session(&supervisor).await.unwrap();
        let mut envelope = SessionMessageEnvelope::user_input(&bootstrap.session_id, "");
        envelope.source = SessionMessageSource::Runtime {
            subsystem: "ticket_patrol".into(),
        };
        envelope.kind = bamboo_domain::SessionMessageKind::RuntimeInstruction;
        envelope.body = bamboo_domain::SessionMessageBody::RuntimeInstruction(
            bamboo_domain::SessionRuntimeInstruction {
                instruction: "ticket_patrol_escalation_v1".into(),
                content: Some(bamboo_domain::SessionMessageContent::text(
                    "Current decision pending",
                )),
                data: None,
                provider_message: None,
            },
        );
        let (send, entered) = tokio::sync::oneshot::channel();
        let send = std::sync::Mutex::new(Some(send));
        let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        struct Release(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
        impl Drop for Release {
            fn drop(&mut self) {
                *self.0 .0.lock().unwrap() = true;
                self.0 .1.notify_all();
            }
        }
        let cleanup = Release(release.clone());
        let inbox = Arc::new(inbox.with_owned_filesystem_hook_for_test(Arc::new(
            move |phase, _| {
                if phase == "maildir_replace" {
                    if let Some(send) = send.lock().unwrap().take() {
                        let _ = send.send(());
                    }
                    let mut released = release.0.lock().unwrap();
                    while !*released {
                        released = release.1.wait(released).unwrap();
                    }
                }
                Ok(())
            },
        )));
        let gate = bamboo_domain::AdmissionGate::default();
        let delivery_gate = gate.clone();
        let delivery_inbox = inbox.clone();
        let delivery = tokio::spawn(async move {
            delivery_inbox
                .stage_supervisor_patrol_notice(
                    &reference,
                    supervisor.root_tool_authority_revision,
                    &envelope,
                    &delivery_gate,
                )
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), entered)
            .await
            .unwrap()
            .unwrap();
        // This is the cancellation performed by the Host's drop guard when
        // Ready revoke wins its outer select, while the disk job is still live.
        gate.cancel_if_pending();
        delivery.abort();
        assert!(delivery.await.unwrap_err().is_cancelled());
        drop(cleanup);
        let backlog = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            inbox.inspect(&bootstrap.session_id),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(backlog.pending + backlog.claimed, 0);
        assert!(!backlog.activation_pending());
    }

    #[tokio::test]
    async fn committed_gate_reuses_exact_receipt_after_retry_and_restart() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let envelope = SessionMessageEnvelope::user_input("session-1", "once");
        let gate = bamboo_domain::AdmissionGate::default();
        let first = inbox.deliver_with_gate(&envelope, &gate).await.unwrap();
        gate.cancel_if_pending();
        assert!(gate.is_committed());
        assert_eq!(
            inbox.deliver_with_gate(&envelope, &gate).await.unwrap(),
            first
        );
        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        assert_eq!(
            reopened.deliver_with_gate(&envelope, &gate).await.unwrap(),
            first
        );
        let backlog = reopened.inspect("session-1").await.unwrap();
        assert_eq!(backlog.pending + backlog.claimed, 1);
        assert_eq!(backlog.generation, first.generation);
    }

    #[tokio::test]
    async fn deferred_guidance_keeps_its_run_fence_across_retries_and_reopen() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut deferred = SessionMessageEnvelope::user_input("session-1", "after task");
        deferred.correlation_id = Some("session-guidance-after-run:run-a".into());
        let original = inbox.deliver(&deferred).await.unwrap();
        let mut later = SessionMessageEnvelope::user_input("session-1", "after round");
        later.correlation_id = Some("session-guidance".into());
        inbox.deliver(&later).await.unwrap();
        authorize_latest(&inbox).await;
        let claims = inbox
            .claim_for_turn("session-1", 128, Some("run-a"))
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, later.id);
        inbox.ack("session-1", &claims[0]).await.unwrap();
        let mut retry = deferred.clone();
        retry.correlation_id = Some("session-guidance-after-run:run-b".into());
        assert_eq!(inbox.deliver(&retry).await.unwrap(), original);
        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        assert_eq!(
            reopened.pending_guidance("session-1").await.unwrap()[0],
            deferred
        );
        assert!(reopened
            .claim_for_turn("session-1", 128, Some("run-a"))
            .await
            .unwrap()
            .is_empty());
        let claims = reopened
            .claim_for_turn("session-1", 128, Some("run-b"))
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, deferred.id);
        reopened.ack("session-1", &claims[0]).await.unwrap();
        assert_eq!(reopened.deliver(&retry).await.unwrap(), original);
        assert!(!reopened
            .inspect("session-1")
            .await
            .unwrap()
            .activation_pending());
    }

    #[tokio::test]
    async fn child_outcome_admitted_during_run_is_claimable_only_by_successor() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut outcome = SessionMessageEnvelope {
            id: bamboo_domain::SessionMessageId::parse("grandchild-outcome").unwrap(),
            source: SessionMessageSource::Runtime {
                subsystem: "child_completion_coordinator".into(),
            },
            target_session_id: "session-1".into(),
            kind: SessionMessageKind::ChildOutcome,
            body: SessionMessageBody::ChildOutcome(SessionChildOutcome {
                child_session_id: "grandchild".into(),
                status: "completed".into(),
                result: Some("done".into()),
                error: None,
                provider_message: None,
            }),
            created_at: Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: Some("child_completion_after_run:old-run".into()),
        };
        let first = inbox.deliver(&outcome).await.unwrap();
        authorize_latest(&inbox).await;
        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        assert!(reopened
            .claim_for_turn("session-1", 1, Some("old-run"))
            .await
            .unwrap()
            .is_empty());
        outcome.correlation_id = Some("child_completion_after_run:new-run".into());
        assert_eq!(reopened.deliver(&outcome).await.unwrap(), first);
        let claims = reopened
            .claim_for_turn("session-1", 1, Some("new-run"))
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, outcome.id);
        assert_eq!(
            claims[0].envelope.correlation_id.as_deref(),
            Some("child_completion_after_run:old-run")
        );
    }

    #[tokio::test]
    async fn withdrawal_is_durable_and_never_retracts_a_claim() {
        let (_temp, store, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut message = SessionMessageEnvelope::user_input("session-1", "guidance");
        message.correlation_id = Some("session-guidance".into());
        inbox.deliver(&message).await.unwrap();
        assert_eq!(inbox.pending_guidance("session-1").await.unwrap().len(), 1);
        assert!(inbox
            .cancel_guidance("session-1", &message.id)
            .await
            .unwrap());
        let reopened = FileSessionInbox::new(store, SessionInboxLimits::default());
        reopened.deliver(&message).await.unwrap();
        assert!(reopened
            .pending_guidance("session-1")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            reopened
                .inspect("session-1")
                .await
                .unwrap()
                .oldest_generation,
            None
        );
        message.id = SessionMessageId::new();
        reopened.deliver(&message).await.unwrap();
        authorize_latest(&reopened).await;
        let claims = reopened.claim("session-1", 1).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert!(!reopened
            .cancel_guidance("session-1", &message.id)
            .await
            .unwrap());
        assert_eq!(reopened.inspect("session-1").await.unwrap().claimed, 1);
    }

    #[tokio::test]
    async fn concurrent_delivery_is_ordered_and_survives_reopen() {
        let (_temp, sessions, _fixture_inbox) = fixture(SessionInboxLimits::default()).await;
        // Construct independent adapters over the same durable store. They do
        // not share the runtime-owned mutex registry, so this exercises the
        // per-session file lock that coordinates separate runtime adapters (and
        // separate processes), not merely Arc clones of one adapter.
        let first = Arc::new(FileSessionInbox::new(
            sessions.clone(),
            SessionInboxLimits::default(),
        ));
        let second = Arc::new(FileSessionInbox::new(
            sessions.clone(),
            SessionInboxLimits::default(),
        ));
        let mut tasks = Vec::new();
        for index in 0..40 {
            let inbox = if index % 2 == 0 {
                first.clone()
            } else {
                second.clone()
            };
            tasks.push(tokio::spawn(async move {
                let mut envelope =
                    SessionMessageEnvelope::user_input("session-1", format!("message-{index}"));
                envelope.id = SessionMessageId::parse(format!("id-{index}")).unwrap();
                inbox.deliver(&envelope).await.unwrap()
            }));
        }
        let mut receipts = Vec::new();
        for task in tasks {
            receipts.push(task.await.unwrap());
        }
        receipts.sort_by_key(|receipt| receipt.generation);
        assert_eq!(
            receipts
                .iter()
                .map(|receipt| receipt.generation)
                .collect::<Vec<_>>(),
            (1..=40).collect::<Vec<_>>()
        );
        second
            .mark_activation_eligible(
                "session-1",
                40,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();

        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        let claims = reopened.claim("session-1", 100).await.unwrap();
        assert_eq!(claims.len(), 40);
        assert_eq!(
            claims
                .iter()
                .map(|claim| claim.generation)
                .collect::<Vec<_>>(),
            (1..=40).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn activation_watermark_is_monotonic_and_tracks_oldest_backlog_across_reopen() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let first = SessionMessageEnvelope::user_input("session-1", "first");
        let second = SessionMessageEnvelope::user_input("session-1", "second");
        let first_receipt = inbox.deliver(&first).await.unwrap();
        let second_receipt = inbox.deliver(&second).await.unwrap();

        let backlog = inbox.inspect("session-1").await.unwrap();
        assert_eq!(backlog.pending, 2);
        assert_eq!(backlog.claimed, 0);
        assert_eq!(backlog.oldest_generation, Some(first_receipt.generation));
        assert_eq!(backlog.activation_generation, 0);
        assert!(!backlog.activation_pending());

        inbox
            .mark_activation_eligible(
                "session-1",
                first_receipt.generation,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();
        assert!(inbox
            .inspect("session-1")
            .await
            .unwrap()
            .activation_pending());

        // Only the authorized prefix moves to `cur`; the newer staged item
        // remains inert in `new/`, including across reopen.
        let first_claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        let claimed = inbox.inspect("session-1").await.unwrap();
        assert_eq!(claimed.pending, 1);
        assert_eq!(claimed.claimed, 1);
        assert_eq!(claimed.oldest_generation, Some(first_receipt.generation));
        assert!(claimed.activation_pending());

        inbox.ack("session-1", &first_claim).await.unwrap();
        let after_ack = inbox.inspect("session-1").await.unwrap();
        assert_eq!(after_ack.pending, 1);
        assert_eq!(after_ack.claimed, 0);
        assert_eq!(after_ack.oldest_generation, Some(second_receipt.generation));
        assert_eq!(after_ack.activation_generation, first_receipt.generation);
        assert!(
            !after_ack.activation_pending(),
            "a stale activation watermark cannot wake a newer staged item"
        );
        assert!(inbox.claim("session-1", 1).await.unwrap().is_empty());

        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        let reopened_backlog = reopened.inspect("session-1").await.unwrap();
        assert_eq!(reopened_backlog, after_ack);
        assert!(reopened.claim("session-1", 1).await.unwrap().is_empty());

        // Lower/equal retries are idempotent and cannot move the watermark
        // backward; authorizing the newer prefix makes the remaining claim
        // restart-eligible.
        reopened
            .mark_activation_eligible(
                "session-1",
                first_receipt.generation,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();
        assert_eq!(
            reopened
                .inspect("session-1")
                .await
                .unwrap()
                .activation_generation,
            first_receipt.generation
        );
        reopened
            .mark_activation_eligible(
                "session-1",
                second_receipt.generation,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
        let eligible = reopened.inspect("session-1").await.unwrap();
        assert_eq!(eligible.activation_generation, second_receipt.generation);
        assert!(eligible.activation_pending());
        assert_eq!(eligible.interrupt_generation, second_receipt.generation);
        assert!(eligible.interrupt_pending());
        let second_claim = reopened.claim("session-1", 1).await.unwrap().remove(0);
        assert_eq!(second_claim.generation, second_receipt.generation);
        assert!(reopened
            .mark_activation_eligible(
                "session-1",
                second_receipt.generation + 1,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn interrupt_policy_is_durable_before_activation_publish_failure() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let receipt = inbox
            .deliver(&SessionMessageEnvelope::user_input(
                "session-1",
                "explicit steering",
            ))
            .await
            .unwrap();
        let dir = inbox.inbox_dir("session-1").await.unwrap();
        let activation_path = dir.join(ACTIVATION_GENERATION_FILE);

        // Force the second atomic publication to fail. The first publication
        // (interrupt policy) must already be durable, while no readable
        // activation watermark is exposed to a restarting process.
        tokio::fs::create_dir(&activation_path).await.unwrap();
        assert!(inbox
            .mark_activation_eligible(
                "session-1",
                receipt.generation,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .is_err());
        assert_eq!(
            FileSessionInbox::read_interrupt_generation(&dir)
                .await
                .unwrap(),
            receipt.generation
        );
        assert!(
            !activation_path.is_file(),
            "a failed activation publish must not expose a downgraded prefix"
        );

        // Restart/retry completes publication. Any visible activation prefix
        // now has an interrupt watermark at least as new.
        tokio::fs::remove_dir(&activation_path).await.unwrap();
        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        reopened
            .mark_activation_eligible(
                "session-1",
                receipt.generation,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
        let backlog = reopened.inspect("session-1").await.unwrap();
        assert_eq!(backlog.activation_generation, receipt.generation);
        assert!(backlog.interrupt_generation >= backlog.activation_generation);
        assert!(backlog.interrupt_pending());
    }

    #[tokio::test]
    async fn admitted_receipt_is_permanent_across_restart_and_duplicate_filename() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut envelope = SessionMessageEnvelope::user_input("session-1", "first");
        envelope.id = SessionMessageId::parse("same-id").unwrap();
        inbox.deliver(&envelope).await.unwrap();
        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        inbox.ack("session-1", &claim).await.unwrap();

        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        assert!(reopened
            .was_admitted("session-1", &envelope.id)
            .await
            .unwrap());
        envelope.created_at = Utc::now();
        let duplicate_receipt = reopened.deliver(&envelope).await.unwrap();
        assert_eq!(duplicate_receipt.generation, claim.generation);
        assert!(reopened.claim("session-1", 1).await.unwrap().is_empty());
        assert_eq!(reopened.inspect("session-1").await.unwrap().pending, 0);
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[tokio::test]
    async fn runtime_receipt_proof_requires_a_permanent_exact_ack() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let envelope = SessionMessageEnvelope {
            id: SessionMessageId::parse("exact-runtime-instruction").unwrap(),
            source: SessionMessageSource::Runtime {
                subsystem: "approval_handoff".into(),
            },
            target_session_id: "session-1".into(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(
                bamboo_domain::SessionRuntimeInstruction {
                    instruction: "approval_handoff_v1".into(),
                    content: None,
                    data: Some(serde_json::json!({"operation": "one"})),
                    provider_message: None,
                },
            ),
            created_at: Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        inbox.deliver(&envelope).await.unwrap();
        assert!(!inbox
            .verify_admitted_runtime_instruction(&envelope)
            .await
            .unwrap());
        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        assert!(!inbox
            .verify_admitted_runtime_instruction(&envelope)
            .await
            .unwrap());
        inbox.ack("session-1", &claim).await.unwrap();

        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        assert!(reopened
            .verify_admitted_runtime_instruction(&envelope)
            .await
            .unwrap());
        let mut changed = envelope.clone();
        let SessionMessageBody::RuntimeInstruction(instruction) = &mut changed.body else {
            unreachable!("test runtime instruction");
        };
        instruction.data = Some(serde_json::json!({"operation": "different"}));
        assert!(reopened
            .verify_admitted_runtime_instruction(&changed)
            .await
            .is_err());

        let dir = reopened.inbox_dir("session-1").await.unwrap();
        let path = FileSessionInbox::admitted_path(&dir, &envelope.id);
        let bytes = tokio::fs::read(&path).await.unwrap();
        let mut receipt: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        receipt["generation"] = serde_json::json!(0);
        atomic_write(&path, &serde_json::to_vec(&receipt).unwrap())
            .await
            .unwrap();
        assert!(reopened
            .verify_admitted_runtime_instruction(&envelope)
            .await
            .is_err());

        let malformed = serde_json::json!({"id": envelope.id});
        atomic_write(&path, &serde_json::to_vec(&malformed).unwrap())
            .await
            .unwrap();
        assert!(reopened
            .verify_admitted_runtime_instruction(&envelope)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn repeated_delivery_is_idempotent_before_claim_and_after_ack() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut envelope = SessionMessageEnvelope::user_input("session-1", "same");
        envelope.id = SessionMessageId::parse("stable-id").unwrap();

        let first = inbox.deliver(&envelope).await.unwrap();
        let second = inbox.deliver(&envelope).await.unwrap();
        assert_eq!(first, second);
        let backlog = inbox.inspect("session-1").await.unwrap();
        assert_eq!(backlog.pending, 1);
        assert_eq!(backlog.generation, 1);

        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        inbox.ack("session-1", &claim).await.unwrap();
        let third = inbox.deliver(&envelope).await.unwrap();
        assert_eq!(third, first);
        let backlog = inbox.inspect("session-1").await.unwrap();
        assert_eq!(backlog.pending + backlog.claimed, 0);
        assert_eq!(backlog.generation, 1);
    }

    #[tokio::test]
    async fn reordered_nested_json_uses_the_same_semantic_receipt() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut first_inner = serde_json::Map::new();
        first_inner.insert("z".to_string(), serde_json::json!({"b": 2, "a": 1}));
        first_inner.insert("a".to_string(), serde_json::json!([{"y": 2, "x": 1}]));
        let mut second_nested = serde_json::Map::new();
        second_nested.insert("x".to_string(), serde_json::json!(1));
        second_nested.insert("y".to_string(), serde_json::json!(2));
        let mut second_inner = serde_json::Map::new();
        second_inner.insert(
            "a".to_string(),
            serde_json::Value::Array(vec![serde_json::Value::Object(second_nested)]),
        );
        second_inner.insert("z".to_string(), serde_json::json!({"a": 1, "b": 2}));

        let make = |data| SessionMessageEnvelope {
            id: SessionMessageId::parse("nested-canonical-id").unwrap(),
            source: SessionMessageSource::Runtime {
                subsystem: "canonical-test".to_string(),
            },
            target_session_id: "session-1".to_string(),
            kind: bamboo_domain::SessionMessageKind::RuntimeInstruction,
            body: bamboo_domain::SessionMessageBody::RuntimeInstruction(
                bamboo_domain::SessionRuntimeInstruction {
                    instruction: "nested".to_string(),
                    content: None,
                    data: Some(data),
                    provider_message: None,
                },
            ),
            created_at: Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: Some("canonical-json".to_string()),
        };
        let first = make(serde_json::Value::Object(first_inner));
        let mut second = make(serde_json::Value::Object(second_inner));
        second.created_at = Utc::now();
        second.attempt = Some(9);

        let first_receipt = inbox.deliver(&first).await.unwrap();
        let retry_receipt = inbox.deliver(&second).await.unwrap();
        assert_eq!(retry_receipt, first_receipt);
        let backlog = inbox.inspect("session-1").await.unwrap();
        assert_eq!(backlog.generation, 1);
        assert_eq!(backlog.pending, 1);
    }

    #[tokio::test]
    async fn reused_id_with_changed_semantics_fails_before_claim_and_after_ack_restart() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut original = SessionMessageEnvelope::user_input("session-1", "original");
        original.id = SessionMessageId::parse("semantic-id").unwrap();
        inbox.deliver(&original).await.unwrap();

        let mut changed = original.clone();
        changed.body = bamboo_domain::SessionMessageBody::Content(
            bamboo_domain::SessionMessageContent::text("different"),
        );
        assert!(matches!(
            inbox.deliver(&changed).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        assert_eq!(inbox.inspect("session-1").await.unwrap().pending, 1);

        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        inbox.ack("session-1", &claim).await.unwrap();
        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        assert!(matches!(
            reopened.deliver(&changed).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        assert_eq!(
            reopened.inspect("session-1").await.unwrap().pending
                + reopened.inspect("session-1").await.unwrap().claimed,
            0
        );
    }

    #[tokio::test]
    async fn deterministic_legacy_retry_ignores_only_retry_metadata() {
        let (_temp, sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let value = serde_json::json!({"content": "legacy retry"});
        let mut original = SessionMessageEnvelope {
            id: SessionMessageId::legacy("session-1", 0, &value),
            source: SessionMessageSource::Runtime {
                subsystem: "legacy_pending_injected_messages".to_string(),
            },
            target_session_id: "session-1".to_string(),
            kind: bamboo_domain::SessionMessageKind::RuntimeInstruction,
            body: bamboo_domain::SessionMessageBody::RuntimeInstruction(
                bamboo_domain::SessionRuntimeInstruction {
                    instruction: "legacy_pending_injected_message".to_string(),
                    content: Some(bamboo_domain::SessionMessageContent::text("legacy retry")),
                    data: Some(value),
                    provider_message: None,
                },
            ),
            created_at: Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: Some("legacy_pending_injected_messages".to_string()),
        };
        let first = inbox.deliver(&original).await.unwrap();
        original.created_at += chrono::Duration::seconds(5);
        original.attempt = Some(2);
        assert_eq!(inbox.deliver(&original).await.unwrap(), first);

        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        inbox.ack("session-1", &claim).await.unwrap();
        let reopened = FileSessionInbox::new(sessions, SessionInboxLimits::default());
        original.created_at += chrono::Duration::seconds(5);
        original.attempt = Some(3);
        assert_eq!(reopened.deliver(&original).await.unwrap(), first);
    }

    #[tokio::test]
    async fn maximum_length_id_uses_bounded_transport_and_receipt_names() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut envelope = SessionMessageEnvelope::user_input("session-1", "long id");
        envelope.id = SessionMessageId::parse("x".repeat(256)).unwrap();
        inbox.deliver(&envelope).await.unwrap();
        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        inbox.ack("session-1", &claim).await.unwrap();
        assert!(inbox.was_admitted("session-1", &envelope.id).await.unwrap());
    }

    #[tokio::test]
    async fn admitted_digest_mismatch_fails_closed() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let requested = SessionMessageId::parse("requested").unwrap();
        let dir = inbox.inbox_dir("session-1").await.unwrap();
        let path = FileSessionInbox::admitted_path(&dir, &requested);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        atomic_write(
            &path,
            serde_json::to_vec(&serde_json::json!({
                "id": "different",
                "generation": 1,
            }))
            .unwrap()
            .as_slice(),
        )
        .await
        .unwrap();

        assert!(matches!(
            inbox.was_admitted("session-1", &requested).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        let mut envelope = SessionMessageEnvelope::user_input("session-1", "collision");
        envelope.id = requested;
        assert!(matches!(
            inbox.deliver(&envelope).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
    }

    #[tokio::test]
    async fn ack_rejects_mismatched_id_and_generation_without_deleting_claim() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut envelope = SessionMessageEnvelope::user_input("session-1", "exact");
        envelope.id = SessionMessageId::parse("exact-id").unwrap();
        inbox.deliver(&envelope).await.unwrap();
        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);

        let mut wrong_generation = claim.clone();
        wrong_generation.generation += 1;
        assert!(matches!(
            inbox.ack("session-1", &wrong_generation).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));

        let mut wrong_id = claim.clone();
        wrong_id.envelope.id = SessionMessageId::parse("other-id").unwrap();
        assert!(matches!(
            inbox.ack("session-1", &wrong_id).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        let backlog = inbox.inspect("session-1").await.unwrap();
        assert_eq!(backlog.claimed, 1);
        assert!(!inbox.was_admitted("session-1", &envelope.id).await.unwrap());

        inbox.ack("session-1", &claim).await.unwrap();
        assert!(inbox.was_admitted("session-1", &envelope.id).await.unwrap());
    }

    #[tokio::test]
    async fn ack_cannot_treat_matching_unclaimed_new_entry_as_permanent_proof() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut envelope = SessionMessageEnvelope::user_input("session-1", "still pending");
        envelope.id = SessionMessageId::parse("pending-is-not-admitted").unwrap();
        let receipt = inbox.deliver(&envelope).await.unwrap();
        let dir = inbox.inbox_dir("session-1").await.unwrap();
        let mut entries = tokio::fs::read_dir(dir.join("new")).await.unwrap();
        let claim_id = loop {
            let entry = entries.next_entry().await.unwrap().unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".json") && !name.starts_with('.') {
                break name;
            }
        };
        let fabricated = SessionInboxClaim {
            envelope: envelope.clone(),
            generation: receipt.generation,
            activation_policy: SessionActivationPolicy::RespectSpecificWait,
            claim_id,
        };

        assert!(matches!(
            inbox.ack("session-1", &fabricated).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        let backlog = inbox.inspect("session-1").await.unwrap();
        assert_eq!(backlog.pending, 1);
        assert_eq!(backlog.claimed, 0);
        assert!(!inbox.was_admitted("session-1", &envelope.id).await.unwrap());
    }

    #[tokio::test]
    async fn ack_completes_receipt_then_remove_crash_window_idempotently() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let mut envelope = SessionMessageEnvelope::user_input("session-1", "exactly once");
        envelope.id = SessionMessageId::parse("receipt-before-remove").unwrap();
        inbox.deliver(&envelope).await.unwrap();
        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);

        // Simulate a crash after the permanent receipt was committed but before
        // the canonical cur file was removed.
        let dir = inbox.inbox_dir("session-1").await.unwrap();
        let admitted_path = FileSessionInbox::admitted_path(&dir, &envelope.id);
        tokio::fs::create_dir_all(admitted_path.parent().unwrap())
            .await
            .unwrap();
        let receipt = serde_json::to_vec(&serde_json::json!({
            "id": envelope.id,
            "generation": claim.generation,
            "semantic_digest": FileSessionInbox::semantic_digest(&envelope).unwrap(),
            "admitted_at": Utc::now(),
        }))
        .unwrap();
        atomic_write(&admitted_path, &receipt).await.unwrap();
        assert_eq!(inbox.inspect("session-1").await.unwrap().claimed, 1);

        inbox.ack("session-1", &claim).await.unwrap();
        assert_eq!(inbox.inspect("session-1").await.unwrap().claimed, 0);
        assert!(inbox.was_admitted("session-1", &envelope.id).await.unwrap());
        // Retrying after both steps completed is also an exact no-op.
        inbox.ack("session-1", &claim).await.unwrap();
    }

    #[tokio::test]
    async fn malformed_typed_envelope_is_quarantined_without_poisoning_drain() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let dir = inbox.inbox_dir("session-1").await.unwrap();
        let mailbox = Mailbox::at(&dir);
        mailbox
            .deliver(&InboxMessage {
                id: MsgId("malformed".to_string()),
                from: AgentRef {
                    session_id: "runtime:test".to_string(),
                    role: None,
                },
                kind: InboxKind::SessionEnvelope,
                body: serde_json::json!({"not": "an envelope"}),
                created_at: Utc.timestamp_nanos(0),
                correlation_id: None,
            })
            .await
            .unwrap();
        let valid = SessionMessageEnvelope::user_input("session-1", "valid");
        inbox.deliver(&valid).await.unwrap();
        authorize_latest(&inbox).await;

        let claims = inbox.claim("session-1", 10).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, valid.id);
        assert_eq!(
            FileSessionInbox::count_json(&dir.join("corrupt"))
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn worker_generation_reads_only_bounded_regular_inbox_evidence() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let (dir, filesystem) = inbox.owned_filesystem("session-1").await.unwrap();
        let path = dir.join(GENERATION_FILE);
        assert_eq!(filesystem.worker_generation(&dir).await.unwrap(), 0);
        tokio::fs::write(&path, u64::MAX.to_string()).await.unwrap();
        assert_eq!(filesystem.worker_generation(&dir).await.unwrap(), u64::MAX);
        for bytes in [b"x".as_slice(), &[b'0'; 65]] {
            tokio::fs::write(&path, bytes).await.unwrap();
            assert!(matches!(
                filesystem.worker_generation(&dir).await,
                Err(SessionInboxError::Storage(_))
            ));
        }
        tokio::fs::remove_file(&path).await.unwrap();
        tokio::fs::create_dir(&path).await.unwrap();
        assert!(matches!(
            filesystem.worker_generation(&dir).await,
            Err(SessionInboxError::Storage(_))
        ));
    }

    #[tokio::test]
    async fn worker_receipt_rejects_damaged_admission_evidence() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let envelope = SessionMessageEnvelope::user_input("session-1", "durable instruction");
        let original = inbox.deliver(&envelope).await.unwrap();
        authorize_latest(&inbox).await;
        let claim = inbox.claim("session-1", 1).await.unwrap().remove(0);
        inbox.ack("session-1", &claim).await.unwrap();
        let (dir, filesystem) = inbox.owned_filesystem("session-1").await.unwrap();
        let mode = ReceiptLookupMode::WorkerReceipt {
            max_bytes: inbox.max_transport_bytes(),
            delivered: FileSessionInbox::read_generation(&dir).await.unwrap(),
        };
        let path = FileSessionInbox::admitted_path(&dir, &envelope.id);
        let bytes = tokio::fs::read(&path).await.unwrap();
        for (key, value) in [
            ("generation", serde_json::json!(0)),
            ("generation", serde_json::json!(original.generation + 1)),
            ("semantic_digest", serde_json::json!("broken")),
        ] {
            let mut ack: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            ack[key] = value;
            atomic_write(&path, &serde_json::to_vec(&ack).unwrap())
                .await
                .unwrap();
            let result =
                FileSessionInbox::lookup_receipt(&dir, &envelope, None, &filesystem, mode, None)
                    .await
                    .map_err(|error| mode.lookup_error(error));
            assert!(matches!(result, Err(SessionInboxError::Storage(_))));
        }
    }

    #[tokio::test]
    async fn worker_receipt_distinguishes_an_unreadable_queue_from_a_conflicting_message() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let envelope = SessionMessageEnvelope::user_input("session-1", "first payload");
        inbox.deliver(&envelope).await.unwrap();
        let (dir, filesystem) = inbox.owned_filesystem("session-1").await.unwrap();
        let mode = ReceiptLookupMode::WorkerReceipt {
            max_bytes: inbox.max_transport_bytes(),
            delivered: FileSessionInbox::read_generation(&dir).await.unwrap(),
        };
        let malformed = dir.join("new").join("unordered.json");
        tokio::fs::write(&malformed, b"{}").await.unwrap();
        let result =
            FileSessionInbox::lookup_receipt(&dir, &envelope, None, &filesystem, mode, None)
                .await
                .map_err(|error| mode.lookup_error(error));
        assert!(matches!(result, Err(SessionInboxError::Storage(_))));
        // Observation neither quarantines nor rewrites the unrelated entry.
        assert_eq!(tokio::fs::read(&malformed).await.unwrap(), b"{}");
        tokio::fs::remove_file(malformed).await.unwrap();
        let mut changed = SessionMessageEnvelope::user_input("session-1", "second payload");
        changed.id = envelope.id;
        let result =
            FileSessionInbox::lookup_receipt(&dir, &changed, None, &filesystem, mode, None)
                .await
                .map_err(|error| mode.lookup_error(error));
        assert!(
            matches!(result, Err(SessionInboxError::InvalidClaim(reason)) if reason == ReceiptLookupMode::WORKER_CONFLICT)
        );
    }

    #[tokio::test]
    async fn malformed_json_filename_is_quarantined_without_blocking_backlog_or_claim() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits {
            max_payload_bytes: 256 * 1024,
            max_backlog: 1,
            max_claim_batch: 128,
        })
        .await;
        let dir = inbox.inbox_dir("session-1").await.unwrap();
        let new_dir = dir.join("new");
        tokio::fs::create_dir_all(&new_dir).await.unwrap();
        tokio::fs::write(new_dir.join("not-a-generation.json"), b"{}")
            .await
            .unwrap();

        // Inspection quarantines the malformed transport artifact, so it is
        // neither the oldest generation nor a capacity-consuming message.
        let empty = inbox.inspect("session-1").await.unwrap();
        assert_eq!(empty.pending + empty.claimed, 0);
        assert_eq!(empty.oldest_generation, None);
        let valid = SessionMessageEnvelope::user_input("session-1", "valid after poison");
        let receipt = inbox.deliver(&valid).await.unwrap();
        inbox
            .mark_activation_eligible(
                "session-1",
                receipt.generation,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
        let claims = inbox.claim("session-1", 10).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, valid.id);
        assert_eq!(
            FileSessionInbox::count_json(&dir.join("corrupt"))
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn legacy_claim_bootstraps_empty_mailbox_with_zero_limit() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let dir = inbox.inbox_dir("session-1").await.unwrap();

        assert!(inbox.claim("session-1", 0).await.unwrap().is_empty());

        for queue in ["new", "cur", "corrupt"] {
            assert!(dir.join(queue).symlink_metadata().unwrap().is_dir());
        }
    }

    #[tokio::test]
    async fn legacy_claim_retries_after_retained_promotion_fails() {
        let (_temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
        let envelope = SessionMessageEnvelope::user_input("session-1", "retry pending delivery");
        inbox.deliver(&envelope).await.unwrap();
        authorize_latest(&inbox).await;

        let interrupted = inbox.with_owned_filesystem_hook_for_test(Arc::new(|operation, _| {
            if operation == "rotate" {
                return Err(std::io::Error::new(
                    ErrorKind::PermissionDenied,
                    "injected retained promotion failure",
                ));
            }
            Ok(())
        }));
        let error = interrupted.claim("session-1", 1).await.unwrap_err();
        assert!(
            matches!(error, SessionInboxError::Storage(ref message)
                if message.contains("injected retained promotion failure")),
            "{error}"
        );
        let queued = inbox.inspect("session-1").await.unwrap();
        assert_eq!((queued.pending, queued.claimed), (1, 0));

        let claims = inbox.claim("session-1", 1).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, envelope.id);
        let queued = inbox.inspect("session-1").await.unwrap();
        assert_eq!((queued.pending, queued.claimed), (0, 1));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_claim_rejects_replaced_mailbox_directory_and_retries() {
        for queue in ["new", "cur", "corrupt"] {
            let (temp, _sessions, inbox) = fixture(SessionInboxLimits::default()).await;
            let dir = inbox.inbox_dir("session-1").await.unwrap();
            let mailbox_dir = dir.join(queue);
            let retained_dir = dir.join("retained-mailbox-directory");
            let unrelated = temp.path().join("unrelated");
            tokio::fs::create_dir(&unrelated).await.unwrap();
            assert!(inbox.claim("session-1", 0).await.unwrap().is_empty());

            let intercepted = inbox.with_owned_filesystem_hook_for_test(Arc::new({
                let mailbox_dir = mailbox_dir.clone();
                let retained_dir = retained_dir.clone();
                let unrelated = unrelated.clone();
                move |event, path| {
                    if event == "mkdir" && path == mailbox_dir {
                        std::fs::rename(path, &retained_dir)?;
                        std::os::unix::fs::symlink(&unrelated, path)?;
                    }
                    Ok(())
                }
            }));
            let error = intercepted.claim("session-1", 0).await.unwrap_err();
            assert!(
                matches!(error, SessionInboxError::Storage(ref message)
                    if message.contains("create SessionInbox mailbox directory")),
                "{queue}: {error}"
            );
            assert!(unrelated.read_dir().unwrap().next().is_none());

            tokio::fs::remove_file(&mailbox_dir).await.unwrap();
            tokio::fs::rename(&retained_dir, &mailbox_dir)
                .await
                .unwrap();
            assert!(inbox.claim("session-1", 0).await.unwrap().is_empty());
            assert!(mailbox_dir.symlink_metadata().unwrap().is_dir());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_quarantine_rejects_replaced_directory_and_retries() {
        for name in ["bad-filename.json", "1-malformed.json"] {
            let (temp, _sessions, mut inbox) = fixture(SessionInboxLimits::default()).await;
            let dir = inbox.inbox_dir("session-1").await.unwrap();
            let claim = dir.join("cur").join(name);
            let corrupt = dir.join("corrupt");
            let retained = dir.join("corrupt-retained");
            let unrelated = temp.path().join("unrelated");
            tokio::fs::create_dir_all(dir.join("cur")).await.unwrap();
            tokio::fs::create_dir(&unrelated).await.unwrap();
            tokio::fs::write(&claim, b"{}").await.unwrap();
            tokio::fs::write(dir.join(ACTIVATION_GENERATION_FILE), b"1")
                .await
                .unwrap();

            inbox.owned_fs_hook = Some(Arc::new({
                let (claim, corrupt, retained, unrelated) = (
                    claim.clone(),
                    corrupt.clone(),
                    retained.clone(),
                    unrelated.clone(),
                );
                move |event, path| {
                    if event == "quarantine" && path == claim {
                        std::fs::rename(&corrupt, &retained)?;
                        std::os::unix::fs::symlink(&unrelated, &corrupt)?;
                    }
                    Ok(())
                }
            }));
            assert!(matches!(
                inbox.claim("session-1", 1).await,
                Err(SessionInboxError::Storage(_))
            ));
            assert_eq!(tokio::fs::read(&claim).await.unwrap(), b"{}"[..]);
            assert!(unrelated.read_dir().unwrap().next().is_none());

            inbox.owned_fs_hook = None;
            tokio::fs::remove_file(&corrupt).await.unwrap();
            tokio::fs::rename(&retained, &corrupt).await.unwrap();
            assert!(inbox.claim("session-1", 1).await.unwrap().is_empty());
            assert!(!tokio::fs::try_exists(&claim).await.unwrap());
            assert_eq!(
                tokio::fs::read(corrupt.join(name)).await.unwrap(),
                b"{}"[..]
            );
        }
    }

    #[tokio::test]
    async fn payload_and_backlog_limits_are_explicit() {
        let limits = SessionInboxLimits {
            max_payload_bytes: 512,
            max_backlog: 1,
            max_claim_batch: 1,
        };
        let (_temp, _sessions, inbox) = fixture(limits).await;
        let oversized = SessionMessageEnvelope::user_input("session-1", "x".repeat(1024));
        assert!(matches!(
            inbox.deliver(&oversized).await,
            Err(SessionInboxError::PayloadTooLarge { .. })
        ));
        inbox
            .deliver(&SessionMessageEnvelope::user_input("session-1", "one"))
            .await
            .unwrap();
        assert!(matches!(
            inbox
                .deliver(&SessionMessageEnvelope::user_input("session-1", "two"))
                .await,
            Err(SessionInboxError::BacklogFull {
                current: 1,
                limit: 1
            })
        ));
    }
}

#[cfg(test)]
#[path = "session_inbox_owned_lifetime_tests.rs"]
mod owned_lifetime_tests;

#[cfg(test)]
#[path = "session_inbox_producer_lifetime_tests.rs"]
mod producer_lifetime_tests;
