//! Session storage V2 (folder-per-session + global index).
//!
//! Storage layout under `bamboo_home_dir`:
//! - `sessions-index.sqlite3` (derived directory of Session locations, SQLite WAL)
//! - `sessions.json` (legacy-format snapshot exported once the index is idle)
//! - `sessions/<root_id>/session.json`
//! - `sessions/<root_id>/children/<child_id>/session.json`
//! - `.../session.messages-<generation>.jsonl` (messages committed by session.json)
//! - `.../session.provider-<generation>.jsonl` (provider groups under the same commit)
//! - `.../runtime.json` (recoverable execution state)
//! - `.../metadata.json` (versioned presentation fields)
//! - `.../attachments/` (files; session.json stores references, never base64)
//!
//! The session files remain authoritative. The index imports an existing
//! `sessions.json` at first open. A corrupt legacy file is backed up and invokes
//! [`SessionStoreV2::rebuild_index_from_disk`] to recover rows from session files.

use bamboo_domain::future::boxed_for_debug;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use base64::Engine;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::fs;
use tokio::sync::{
    mpsc, Mutex, Notify, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock,
};
use uuid::Uuid;

use bamboo_domain::ProviderModelRef;
use bamboo_domain::ReasoningEffort;
use bamboo_domain::SessionPresentationMutation;
use bamboo_domain::{
    is_matching_session_message, Message, MessagePart, ParentQuestion, ParentQuestionResolution,
    ParentRequest, ParentResolution, ProjectId, ProviderTranscriptRetention,
    ProviderTranscriptRetentionOutcome, ProviderTranscriptState, Role, RootModeOperationAction,
    RootModeOperationDecision, RootModeOperationOutcome, RootModeOperationReceipt,
    RootModeOperationRequest, RootToolAuthorityError, Session, SessionAuthorityIdentity,
    SessionKind, SessionMessageEnvelope, SupervisorBootstrapReceipt, TaskList, TokenBudgetUsage,
    DEFAULT_SUPERVISOR_SESSION_ID,
};

mod actor_checkpoint_lineage;
#[cfg(test)]
mod actor_checkpoint_lineage_tests;
mod actor_directory;
mod checkpoint_restore;
pub mod team_board;
pub use actor_directory::{
    terminal_recovery_blocked_detail, RecoveryCandidates, TerminalRecoveryCandidate,
    TerminalRecoveryVersion,
};
pub use checkpoint_restore::{PreparedMessageRestore, RestorePublication};
mod actor_input;
pub(crate) mod child_wait_control_plane;
// A private observation port, deliberately without an acting caller.
#[allow(dead_code)]
mod canonical_birth_census;
#[cfg(test)]
mod canonical_birth_census_tests;
pub(crate) use actor_input::ActorInputGuards;
pub use actor_input::{
    ActorClaimContextSeed, ActorInputCheckpoint, ActorInputCheckpointError,
    ActorInputCheckpointResult, ActorInputCheckpointStatus,
};
#[cfg(test)]
mod actor_input_tests;
mod actor_model_context;
mod actor_transcript;
mod broker_receipt;
pub use actor_model_context::{
    ActorModelContextCheckpoint, ActorModelContextError, ActorModelContextOutcome,
};
pub use actor_transcript::{
    ActorTranscriptAppend, ActorTranscriptAppendError, ActorTranscriptGroupAppend,
};
pub use broker_receipt::{
    BrokerTerminalCompleteness, BrokerTerminalReceipt, BrokerTerminalRoute,
    HostTerminalCompleteness, HostToolYield,
};
#[cfg(test)]
mod actor_directory_lifetime_tests;
mod actor_snapshot;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod actor_snapshot_reader;
#[cfg(windows)]
pub(crate) mod actor_snapshot_reader;
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod actor_snapshot_tests;
#[cfg(all(test, windows))]
mod actor_snapshot_windows_tests;
#[cfg(test)]
mod actor_transcript_tests;
#[cfg(test)]
mod browser_cleanup_observation_tests;
mod checkpoint_log;
mod checkpoint_projection;
mod child_actor_runtime;
#[cfg(test)]
mod child_actor_runtime_tests;
#[cfg(test)]
mod child_deletion_tests;
mod child_project;
pub mod child_steering;
mod cold_main;
mod compact_main;
#[cfg(test)]
mod compact_main_tests;
mod control_main;
mod conversation_task_undo;
mod default_actor_context;
pub(crate) mod history_log;
mod host_registry;
mod idle_child_draft;
mod joint_runtime;
mod resident_idle_assignment;
mod root_child_budget;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod search_revision;
pub use root_child_budget::RootChildBudget;
mod provider_transcript_metrics;
use provider_transcript_metrics::{
    ProviderTranscriptFootprint, ProviderTranscriptMetrics, SAMPLE_EVERY as TRANSCRIPT_SAMPLE_EVERY,
};
pub use provider_transcript_metrics::{
    ProviderTranscriptMetricDistribution, ProviderTranscriptPersistenceMetricsSnapshot,
    ProviderTranscriptRetentionMetrics,
};
mod history_pages;
mod model_call_usage;
mod projected_main;
mod recent_history;
mod root_actor_input;
#[cfg(test)]
mod root_actor_input_tests;
mod root_actor_runtime;
#[cfg(test)]
mod root_birth_tests;
mod root_checkpoint;
#[cfg(test)]
mod root_live_bootstrap_tests;
mod scoped_loop_control;
#[cfg(test)]
mod scoped_loop_control_tests;
pub(crate) mod scoped_transport_expiry;
mod session_archive;
mod session_fork;
mod session_status;
mod task_session;
mod task_status_update;
pub use session_fork::SessionForkError;
pub(crate) use task_session::task_targets_match;
mod repair_cases;
mod side_chat;
mod summary_segments;
mod test_attempts;
pub use side_chat::{SideChatRunLease, SIDE_CHAT_CLEAR_EPOCH_KEY, SIDE_CHAT_MAX_RECORD_BYTES};
#[cfg(test)]
mod session_compatibility_tests;
pub use session_archive::{
    SessionArchiveOperation, SessionArchiveOutcome, DEFAULT_SESSION_ARCHIVE_IDLE_DAYS,
};
mod session_version_migration;
pub use session_version_migration::{
    SessionVersionMigrationBlocker, SessionVersionMigrationDecision,
    SessionVersionMigrationObservation, SessionVersionMigrationReceipt,
    SessionVersionMigrationRequest,
};

#[cfg(test)]
mod session_version_migration_tests;
mod title_observations;
pub use host_registry::FileHostRegistry;
pub use task_status_update::with_task_edit_guard;
pub(crate) use task_status_update::{
    validate_task_status_update_base, with_task_status_update_base,
};
#[cfg(test)]
mod default_actor_context_tests;
#[cfg(test)]
mod host_registry_tests;
mod parent_question_answer_proof;
mod parent_question_checkpoint;
#[cfg(test)]
mod startup_sidecar_tests;
#[cfg(test)]
mod task_publication_lifetime_tests;
use conversation_task_undo::TaskConversationWitness;
use default_actor_context::DefaultWriterGuards;
pub(crate) use default_actor_context::DefaultWriterPhysicalGuards;
#[cfg(test)]
mod conversation_generation_tests;
pub(crate) mod host_root_create;
pub(crate) mod host_session_scope;
mod root_context;
#[cfg(test)]
mod root_context_tests;
mod root_lifetime;
mod session_list_index;
mod session_metadata;
mod session_peer_directory;
mod session_projection_changes;
use session_list_index::{SessionListIndex, Write as IndexWrite};
use session_projection_changes::ProjectionChanges;
#[cfg(test)]
mod root_lifetime_tests;
#[cfg(test)]
mod root_mode_actor_context_tests;
mod supervisor;
mod supervisor_management;
pub(crate) use supervisor_management::{
    subscriptions::{ObserverNoticeAuthority, ObserverRootOutcomeAuthority},
    CurrentUserTargetGuard, ProjectPeerDeliveryGuard, SupervisorFollowupGuard,
};
#[cfg(test)]
mod session_directory_tests;
#[cfg(test)]
mod supervisor_management_lifetime_tests;
#[cfg(test)]
mod supervisor_management_tests;
mod supervisor_proof;
#[cfg(test)]
mod supervisor_proof_tests;
#[cfg(test)]
mod supervisor_tests;

use crate::search_index::{should_index_session, SessionSearchIndex};
use bamboo_domain::AttachmentReader;
use bamboo_domain::Storage;

pub(crate) fn other_io_error(message: impl Into<String>) -> io::Error {
    io::Error::other(message.into())
}

/// A full-save snapshot predates a durable direct-parent decision. Callers that
/// checkpoint transcripts may reload and append the missing proof before retrying.
#[derive(Debug, thiserror::Error)]
#[error("durable direct-parent terminal changed while saving session")]
pub(crate) struct DirectParentTerminalConflict;

#[derive(Debug, thiserror::Error)]
#[error("invalid direct-parent terminal proof")]
pub(crate) struct DirectParentTerminalProofError;

fn canonical_session_message(message: &Message, envelope: &SessionMessageEnvelope) -> bool {
    is_matching_session_message(message, envelope)
        && envelope.to_provider_message().ok().is_some_and(|expected| {
            serde_json::to_value(message).ok() == serde_json::to_value(expected).ok()
        })
}

fn reject_regressing_direct_parent_terminals(
    incoming: &Session,
    durable: &Session,
) -> io::Result<()> {
    const PERMISSION_TERMINAL: &str = "direct_parent_forced_permission_terminal_v1";
    const CLARIFICATION_TERMINAL: &str = "direct_parent_clarification_terminal_v1";
    for (terminal_index, terminal_message) in durable.messages.iter().enumerate() {
        let Some(marker) = terminal_message
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("session_message"))
        else {
            continue;
        };
        let instruction = marker
            .pointer("/body/instruction")
            .and_then(serde_json::Value::as_str);
        if instruction != Some(PERMISSION_TERMINAL) && instruction != Some(CLARIFICATION_TERMINAL) {
            continue;
        }
        let invalid_proof =
            || io::Error::new(io::ErrorKind::InvalidData, DirectParentTerminalProofError);
        let terminal: SessionMessageEnvelope =
            serde_json::from_value(marker.clone()).map_err(|_| invalid_proof())?;
        if !canonical_session_message(terminal_message, &terminal)
            || durable
                .messages
                .iter()
                .filter(|message| message.id == terminal_message.id)
                .count()
                != 1
        {
            return Err(invalid_proof());
        }
        let request_id = terminal.in_reply_to.as_ref().ok_or_else(invalid_proof)?;
        let mut requests = durable.messages[..terminal_index]
            .iter()
            .filter(|message| message.id == request_id.as_str());
        let request_message = requests.next().ok_or_else(invalid_proof)?;
        if requests.next().is_some()
            || durable.messages[terminal_index + 1..]
                .iter()
                .any(|message| {
                    message.id == request_id.as_str() || message.id == terminal_message.id
                })
        {
            return Err(invalid_proof());
        }
        let request_marker = request_message
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("session_message"))
            .ok_or_else(invalid_proof)?;
        let request: SessionMessageEnvelope =
            serde_json::from_value(request_marker.clone()).map_err(|_| invalid_proof())?;
        let typed_proof = if instruction == Some(PERMISSION_TERMINAL) {
            ParentRequest::from_forced_permission_envelope(&request).is_some_and(|typed_request| {
                typed_request.parent.session_id == durable.id
                    && typed_request.parent.created_at == durable.created_at
                    && typed_request.root_session_id == durable.root_session_id
                    && ParentResolution::from_forced_permission_terminal(&request, &terminal)
                        .is_some()
            })
        } else {
            ParentQuestion::from_envelope(&request).is_some_and(|typed_request| {
                typed_request.parent.session_id == durable.id
                    && typed_request.parent.created_at == durable.created_at
                    && typed_request.root_session_id == durable.root_session_id
                    && ParentQuestionResolution::from_terminal(&request, &terminal).is_some()
            })
        };
        if !canonical_session_message(request_message, &request) || !typed_proof {
            return Err(invalid_proof());
        }

        for durable_message in [request_message, terminal_message] {
            let mut matching = incoming
                .messages
                .iter()
                .filter(|message| message.id == durable_message.id);
            let Some(matched) = matching.next() else {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    DirectParentTerminalConflict,
                ));
            };
            if matching.next().is_some()
                || serde_json::to_value(matched).ok() != serde_json::to_value(durable_message).ok()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    DirectParentTerminalProofError,
                ));
            }
        }
    }
    Ok(())
}

/// Filename of the runtime control-plane sidecar, stored alongside
/// `session.json` in each session directory.
const RUNTIME_SIDECAR_FILE: &str = "runtime.json";
const ROOT_OBSERVATION: &str = bamboo_domain::ROOT_RUNTIME_OBSERVATION_KEY;
/// Private undo journals for recoverable two-session Task sidecar commits.
/// Filenames are random UUIDs; untrusted session ids are never used as paths.
const RUNTIME_TASK_TRANSACTION_DIR: &str = ".runtime-task-transactions";
const RUNTIME_TASK_TRANSACTION_LOCK_FILE: &str = ".runtime-task-transactions.lock";
const RUNTIME_TASK_TRANSACTION_VERSION: u32 = 2;
/// Private rollback markers for crash-safe session copies. A live `.json`
/// marker means the copy has not crossed its success boundary yet, so startup
/// must remove every target projection before exposing the store.
const SESSION_COPY_TRANSACTION_DIR: &str = ".session-copy-transactions";
const SESSION_COPY_TRANSACTION_VERSION: u32 = 1;
// The rebuild reprojects wait presence for sessions saved before it was indexed.
const SESSIONS_INDEX_VERSION: u32 = 5;

/// Filename of the append-only per-LLM-call token-usage log, stored alongside
/// `session.json` in each session directory. One JSON line per call.
const TOKEN_USAGE_FILE: &str = "token-usage.jsonl";

/// Marker (under `bamboo_home_dir`) recording that the one-shot runtime sidecar
/// migration has completed, so it is skipped on subsequent boots.
const RUNTIME_SIDECAR_MIGRATION_MARKER: &str = ".runtime_sidecar_migrated";
const SESSION_LIFECYCLE_LOCK_FILE: &str = ".session-lifecycle.lock";
const SESSION_INDEX_LOCK_FILE: &str = ".sessions-index.lock";
const SESSION_WRITE_LOCK_DIR: &str = ".session-write-locks";
const ACTOR_TREE_LOCK_DIR: &str = ".actor-tree-locks";
const ACTOR_TREE_REVISION_FILE: &str = ".actor-tree-revision.json";
pub const NATIVE_CHILD_PLACEMENT_KEY: &str = "runtime.local_task.native_placement_v1";
const MAX_ACTOR_TREE_REVISION: u64 = (1_u64 << 53) - 1;

/// The revision is published before a tree-visible write. A failed write can
/// cause a harmless extra snapshot; a crash cannot leave changed public state
/// behind an unchanged cursor. The epoch distinguishes Root ID reuse.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActorTreeRevision {
    version: u32,
    root_id: String,
    root_created_at: DateTime<Utc>,
    project_id: Option<String>,
    epoch: Uuid,
    revision: u64,
}

impl ActorTreeRevision {
    fn new(root: &Session) -> Self {
        Self {
            version: 1,
            root_id: root.id.clone(),
            root_created_at: root.created_at,
            project_id: normalized_project_id(root),
            epoch: Uuid::new_v4(),
            revision: 1,
        }
    }

    fn matches_root(&self, root: &Session) -> bool {
        self.version == 1
            && self.root_id == root.id
            && self.root_created_at == root.created_at
            && self.revision > 0
            && self.revision <= MAX_ACTOR_TREE_REVISION
            && root.project_id_meta() == normalized_project_id(root)
            && self.project_id == normalized_project_id(root)
    }

    fn cursor(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(b"actor-tree-cursor-v1\0");
        hash.update(self.root_id.as_bytes());
        hash.update(b"\0");
        hash.update(self.root_created_at.to_rfc3339().as_bytes());
        hash.update(b"\0");
        hash.update(self.project_id.as_deref().unwrap_or("").as_bytes());
        hash.update(b"\0");
        hash.update(self.epoch.as_bytes());
        format!("at1-{:x}-{}", hash.finalize(), self.revision)
    }
}

struct PreparedTaskSidecar {
    path: PathBuf,
    snapshot: Session,
    bytes: Vec<u8>,
    availability_changed: bool,
}

/// Acquired after lifecycle, Task and exact Session locks. Its file lock spans
/// all background filesystem jobs through the owning writer guard.
struct ActorTreeWriteGuard {
    file: std::fs::File,
}

impl Drop for ActorTreeWriteGuard {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}
const SEARCH_INDEX_REVISION_FILE: &str = ".search-index-revision";
const PERSISTENCE_METRIC_WINDOW: usize = 1024;
const SEARCH_INDEX_MAX_ATTEMPTS: usize = 3;

struct SessionIndexFileGuard {
    file: std::fs::File,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TaskControlPlaneUndo {
    session_id: String,
    task_list: Option<TaskList>,
    task_list_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    managed_task_blocker: Option<bamboo_domain::ManagedTaskBlocker>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    conversation_witness: Option<TaskConversationWitness>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RuntimeTaskTransactionJournal {
    version: u32,
    transaction_id: String,
    first: TaskControlPlaneUndo,
    second: TaskControlPlaneUndo,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SessionCopyTransactionJournal {
    version: u32,
    transaction_id: String,
    source_id: String,
    target_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeTaskJournalMarkerState {
    Prepared,
    Committing,
    Committed,
}

impl RuntimeTaskJournalMarkerState {
    fn from_path(path: &Path) -> Option<Self> {
        match path.extension().and_then(|value| value.to_str()) {
            Some("json") => Some(Self::Prepared),
            Some("committing") => Some(Self::Committing),
            Some("committed") => Some(Self::Committed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SessionCopyJournalMarkerState {
    Prepared,
    Committing,
    Committed,
    // The payload is transaction-owned staging. This phase must never revisit
    // the canonical ID, even when staging cleanup already completed.
    Deleting,
}

impl SessionCopyJournalMarkerState {
    fn from_path(path: &Path) -> Option<Self> {
        match path.extension().and_then(|value| value.to_str()) {
            Some("json") => Some(Self::Prepared),
            Some("committing") => Some(Self::Committing),
            Some("committed") => Some(Self::Committed),
            Some("deleting") => Some(Self::Deleting),
            _ => None,
        }
    }
}

enum RuntimeTaskJournalFinalizeError {
    Rollback(io::Error),
    RecoveryRequired(io::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeTaskTransactionFault {
    FirstUpdatedWrite,
    SecondUpdatedWrite,
    JournalRemove,
    FirstRollbackWrite,
    SecondRollbackWrite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeTaskDurabilityEvent {
    JournalPublished,
    SingleUpdatedSidecarPublished,
    FirstUpdatedSidecarPublished,
    SecondUpdatedSidecarPublished,
    FirstRollbackSidecarPublished,
    SecondRollbackSidecarPublished,
    JournalDeactivated,
}

struct RuntimeTaskTransactionReadGuard {
    _process: OwnedRwLockReadGuard<()>,
    file: std::fs::File,
}

impl Drop for RuntimeTaskTransactionReadGuard {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

/// Clones retain the same exclusive process gate and physical file lock.
/// A started filesystem job owns a clone independently of its async waiter.
#[derive(Clone)]
struct RuntimeTaskTransactionWriteGuard {
    _lease: Arc<RuntimeTaskTransactionWriteLease>,
}

struct RuntimeTaskTransactionWriteLease {
    _process: OwnedRwLockWriteGuard<()>,
    file: std::fs::File,
}

type RuntimeTaskPairGuard = Arc<(Vec<SessionWriteGuard>, RuntimeTaskTransactionWriteGuard)>;

impl Drop for RuntimeTaskTransactionWriteLease {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

#[cfg(test)]
#[derive(Debug, Clone)]
struct RuntimeTaskFirstWritePause {
    reached: std::sync::Arc<tokio::sync::Barrier>,
    release: std::sync::Arc<tokio::sync::Barrier>,
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone)]
struct FullSavePause {
    session_id: String,
    after_main: bool,
    reached: Arc<tokio::sync::Barrier>,
    release: Arc<tokio::sync::Barrier>,
}

impl Drop for SessionIndexFileGuard {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

async fn lock_index_file_exclusive_at(bamboo_home_dir: &Path) -> io::Result<SessionIndexFileGuard> {
    let path = bamboo_home_dir.join(SESSION_INDEX_LOCK_FILE);
    let file = tokio::task::spawn_blocking(move || {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        FileExt::lock_exclusive(&file)?;
        Ok::<_, io::Error>(file)
    })
    .await
    .map_err(|error| other_io_error(format!("join session index lock task: {error}")))??;
    Ok(SessionIndexFileGuard { file })
}

pub(crate) struct SessionLifecycleReadGuard {
    _process: OwnedRwLockReadGuard<()>,
    file: std::fs::File,
}

impl Drop for SessionLifecycleReadGuard {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

/// Existing authority locks retained by one peer Inbox admission.
pub(crate) struct PeerDeliveryGuard {
    pub(crate) inbox_dir: PathBuf,
    pub(crate) child_steering_admission_matches: Option<bool>,
    pub(crate) ticket_bound: bool,
    tree: Option<ActorTreeWriteGuard>,
    sessions: Vec<SessionWriteGuard>,
    _task: RuntimeTaskTransactionReadGuard,
    _lifecycle: SessionLifecycleReadGuard,
    _reply_scope: Option<crate::host_session_scope::HostSessionScopeAbsence>,
}

impl Drop for PeerDeliveryGuard {
    fn drop(&mut self) {
        drop(self.tree.take());
        while let Some(_guard) = self.sessions.pop() {}
    }
}

#[derive(Clone)]
pub(crate) struct SessionLifecycleWriteGuard {
    _lease: Arc<SessionLifecycleWriteLease>,
}

struct SessionLifecycleWriteLease {
    _process: OwnedRwLockWriteGuard<()>,
    file: std::fs::File,
}

impl Drop for SessionLifecycleWriteLease {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

// Field order releases Task before lifecycle, reversing acquisition order.
// Started Child removal jobs share these actual guards with their async caller.
struct SessionDeletionGuards {
    runtime_task: RuntimeTaskTransactionWriteGuard,
    _lifecycle: SessionLifecycleWriteGuard,
}

/// Keeps the just-published copy isolated from cross-process storage writers
/// while the HTTP layer mirrors it into process-local projections.
pub struct SessionCopyProjectionGuard {
    _claim: SessionCopyClaim,
}

type SessionCopyClaim = Arc<(
    Vec<SessionWriteGuard>,
    RuntimeTaskTransactionWriteGuard,
    SessionLifecycleWriteGuard,
)>;

fn reject_incompatible_session_write(session: &Session) -> io::Result<()> {
    session.check_execution_compatibility().map_err(|error| {
        // Existing publisher fences already suppress cache publication of a
        // rejected Session snapshot; do not turn this refusal into a checkpoint.
        io::Error::new(
            io::ErrorKind::Unsupported,
            bamboo_domain::SessionAuthorityConflict(error.to_string()),
        )
    })?;
    session.validate_conversation_state().map_err(|error| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            bamboo_domain::SessionAuthorityConflict(error.to_string()),
        )
    })
}

fn reject_conversation_generation_change(
    incoming: &Session,
    canonical: &Session,
) -> io::Result<()> {
    incoming
        .check_conversation_generation(canonical)
        .map_err(|error| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                bamboo_domain::SessionAuthorityConflict(error.to_string()),
            )
        })
}

fn reject_session_version_change(incoming: &Session, durable: &Session) -> io::Result<()> {
    // Main owns the behavior stamp, while the runtime sidecar owns the latest
    // retained control state. Do not mistake Main's older control snapshot for
    // the current state when a valid, compatible sidecar exists.
    // Self-comparison rejects unsupported behavior stamps only. The current
    // sidecar control schema is checked separately before either file is saved.
    if !bamboo_domain::same_session_tool_contract(durable.session_version, durable.session_version)
    {
        reject_incompatible_session_write(durable)?;
    }
    if incoming.created_at == durable.created_at
        && incoming.session_version != durable.session_version
    {
        return Err(io::Error::new(io::ErrorKind::Unsupported, bamboo_domain::SessionAuthorityConflict(
            "session_version_change_requires_new_session: existing behavior stamps are not migrated by ordinary saves".into(),
        )));
    }
    Ok(())
}

/// Control-plane decoding retains the exact Session/caller fields and shared
/// pair validation, but serde skips the two transcript payloads entirely.
/// Whole-Main framing is still validated; a prefix alone never grants authority.
struct SessionControlPlane {
    session: Session,
}

fn decode_main_control_plane(raw: &str, side: Option<&Session>) -> serde_json::Result<Session> {
    let main = serde_json::from_str::<SessionControlPlane>(raw)?.session;
    if side.is_some_and(|side| {
        crate::session_merge::main_may_have_uncommitted_response_control(&main, side)
    }) {
        // Only an ambiguous response pair needs its actual pending result ID.
        // The caller still projects away all transcript fields.
        serde_json::from_str(raw)
    } else {
        Ok(main)
    }
}

impl<'de> Deserialize<'de> for SessionControlPlane {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_map(projected_main::View::Control)
            .map(|main| Self {
                session: main.session,
            })
    }
}

const MAIN_RUN_CHECKPOINT_KEYS: &[&str] = &[
    bamboo_domain::session::PACED_LOOP_OUTCOME_METADATA_KEY,
    bamboo_domain::session::SCHEDULE_NATIVE_CHECKPOINT_METADATA_KEY,
    resident_idle_assignment::RECEIPT,
];

fn retain_main_run_checkpoint(main: &Session, target: &mut Session, key: &str) {
    match main.metadata.get(key) {
        Some(checkpoint) => {
            target.metadata.insert(key.into(), checkpoint.clone());
        }
        None => {
            target.metadata.remove(key);
        }
    }
}

/// Build the runtime sidecar from control state. Main owns the transcripts
/// and the receipts that commit with them.
pub(crate) fn runtime_sidecar_snapshot(session: &Session) -> Session {
    // Native transcript groups and their anchors share the Main boundary.
    let mut snapshot = session.clone_without_transcript();
    snapshot.metadata.remove(SIDE_CHAT_CLEAR_EPOCH_KEY);
    snapshot.metadata.remove(resident_idle_assignment::PREPARED);
    if let Some(receipt) = session.metadata.get(resident_idle_assignment::RECEIPT) {
        snapshot
            .metadata
            .insert(resident_idle_assignment::BASE.into(), receipt.clone());
    }
    // The handoff's acknowledgement shares the response's Main boundary.
    // Runtime-only writes cannot publish or consume it.
    snapshot
        .metadata
        .remove(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY);
    snapshot
        .metadata
        .remove(bamboo_domain::PENDING_PERMISSION_CONTINUATION_KEY);
    for key in MAIN_RUN_CHECKPOINT_KEYS {
        snapshot.metadata.remove(*key);
    }
    if let Some(metadata) = snapshot.runtime_metadata.as_mut() {
        // Admission ids must be committed atomically with their transcript
        // messages in session.json. Duplicating them into runtime.json would
        // allow a crash between the two files to expose dedupe state without
        // the corresponding message.
        metadata.session_inbox_admission = None;
        // Outcome facts share Main's final-input/output commit boundary. A
        // leading runtime sidecar cannot prove the final Main was committed.
        metadata.supervised_root_outcomes = None;
    }
    // Workspace bindings share the same Main boundary as the managed inputs.
    root_actor_input::retain_managed_workspace_bindings(&mut snapshot, None);
    snapshot
}

fn retain_side_chat_clear_epoch(main: &Session, target: &mut Session) {
    match main.metadata.get(SIDE_CHAT_CLEAR_EPOCH_KEY) {
        Some(epoch) => {
            target
                .metadata
                .insert(SIDE_CHAT_CLEAR_EPOCH_KEY.into(), epoch.clone());
        }
        None => {
            target.metadata.remove(SIDE_CHAT_CLEAR_EPOCH_KEY);
        }
    }
}

/// Overlay the runtime sidecar onto the session loaded from `session.json`.
///
/// The sidecar holds the freshest control-plane (metadata, `agent_runtime_state`,
/// title group, …) because every save — full or runtime-only — writes it. The
/// large `messages` history is only ever written by full saves into
/// `session.json`, so it is preserved from `main`.
fn overlay_runtime_sidecar(main: Session, sidecar: Option<Session>) -> Session {
    match sidecar {
        Some(mut side) => {
            if resident_idle_assignment::prepared_assignment_committed(&main, &mut side) {
                return main;
            }
            side.observe_main_session_version(main.session_version);
            crate::session_merge::retain_pending_permission_until_main(&main, &mut side);
            for key in MAIN_RUN_CHECKPOINT_KEYS {
                retain_main_run_checkpoint(&main, &mut side, key);
            }
            retain_side_chat_clear_epoch(&main, &mut side);
            root_actor_input::retain_managed_workspace_bindings(&mut side, Some(&main));
            let admission = main
                .runtime_metadata
                .as_ref()
                .and_then(|metadata| metadata.session_inbox_admission.clone());
            let outcomes = main
                .runtime_metadata
                .as_ref()
                .and_then(|metadata| metadata.supervised_root_outcomes.clone());
            side.messages = main.messages;
            side.provider_transcript = main.provider_transcript;
            if let Some(admission) = admission {
                side.runtime_metadata
                    .get_or_insert_with(Default::default)
                    .session_inbox_admission = Some(admission);
            } else if let Some(metadata) = side.runtime_metadata.as_mut() {
                metadata.session_inbox_admission = None;
            }
            if let Some(outcomes) = outcomes {
                side.runtime_metadata
                    .get_or_insert_with(Default::default)
                    .supervised_root_outcomes = Some(outcomes);
            } else if let Some(metadata) = side.runtime_metadata.as_mut() {
                metadata.supervised_root_outcomes = None;
            }
            side
        }
        None => main,
    }
}

/// Validate tracked inputs against both transcripts, then borrow only the
/// messages that would be inserted. A restore preview uses the same plan
/// without making or mutating a copy of the Session.
fn supervised_input_insertions<'a>(
    incoming: &[Message],
    durable: &'a Session,
    outcomes: &bamboo_domain::SupervisedRootOutcomes,
) -> io::Result<Vec<(usize, &'a Message)>> {
    let conflict = |message: &str| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            bamboo_domain::SessionAuthorityConflict(message.into()),
        )
    };
    let mut tracked: HashMap<&str, Vec<_>> = HashMap::new();
    for input in outcomes.facts.iter().flat_map(|fact| &fact.inputs) {
        tracked
            .entry(input.receipt_id.as_str())
            .or_default()
            .push(input);
    }
    let mut durable_tracked = HashMap::new();
    for message in &durable.messages {
        if tracked.contains_key(message.id.as_str())
            && durable_tracked
                .insert(message.id.as_str(), message)
                .is_some()
        {
            return Err(conflict("tracked Root input is ambiguous"));
        }
    }
    let mut existing = HashMap::new();
    for (index, message) in incoming.iter().enumerate() {
        match existing.entry(message.id.as_str()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(index);
            }
            std::collections::hash_map::Entry::Occupied(_)
                if tracked.contains_key(message.id.as_str()) =>
            {
                return Err(conflict("tracked Root input changed"));
            }
            std::collections::hash_map::Entry::Occupied(_) => {}
        }
    }
    for (id, inputs) in &tracked {
        let message = durable_tracked
            .get(id)
            .ok_or_else(|| conflict("tracked Root input is missing"))?;
        let envelope: SessionMessageEnvelope = serde_json::from_value(
            message
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("session_message"))
                .cloned()
                .ok_or_else(|| conflict("tracked Root input marker is missing"))?,
        )
        .map_err(|_| conflict("invalid tracked Root input"))?;
        if envelope.target_session_id != durable.id
            || !bamboo_domain::is_matching_session_message(message, &envelope)
            || inputs.iter().any(|input| {
                input
                    .supervisor_origin
                    .as_ref()
                    .is_some_and(|origin| !origin.matches_input_envelope(&envelope))
            })
        {
            return Err(conflict("tracked Root input marker differs"));
        }
        if let Some(index) = existing.get(id) {
            if !bamboo_domain::is_matching_session_message(&incoming[*index], &envelope) {
                return Err(conflict("tracked Root input changed"));
            }
        }
    }

    // Reproduce the ordinary admitted-input rebase without its repeated
    // transcript scans. Existing neighbours anchor missing messages in
    // durable order; a contradictory anchor order fails closed.
    let admission = durable.session_inbox_admission();
    let is_admitted = |message: &bamboo_domain::Message| {
        let typed = message
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("session_message"))
            .is_some_and(|marker| {
                marker.get("id").and_then(serde_json::Value::as_str) == Some(message.id.as_str())
                    && marker
                        .get("target_session_id")
                        .and_then(serde_json::Value::as_str)
                        == Some(durable.id.as_str())
                    && bamboo_domain::SessionMessageId::parse(message.id.clone()).is_ok()
            });
        typed || admission.is_some_and(|state| state.contains_str(&message.id))
    };

    // Before the first shared message there is no left anchor. Initially
    // append those inputs, then move the entire prefix before the first
    // shared message if we encounter one. Later inputs follow their left
    // anchor. Preserve durable order within each group.
    let mut previous = None;
    let mut reordered = false;
    let mut restored = HashSet::new();
    let mut insertions: Vec<(usize, &Message)> = Vec::new();
    for message in &durable.messages {
        if let Some(&position) = existing.get(message.id.as_str()) {
            if let Some(prior) = previous {
                reordered |= prior > position;
            } else {
                for (anchor, _) in &mut insertions {
                    *anchor = position;
                }
            }
            previous = Some(position);
        } else if is_admitted(message) && restored.insert(message.id.as_str()) {
            insertions.push((previous.map_or(incoming.len(), |prior| prior + 1), message));
        }
    }
    if reordered && !insertions.is_empty() {
        return Err(conflict("Root transcript anchor order changed"));
    }
    Ok(insertions)
}

/// A same-owner full save may race another Store's Main+Inbox checkpoint.
/// Retain each already tracked typed input and its admission cursor under the
/// physical Root lock; a conflicting same-ID message must never be rebased.
fn rebase_supervised_input_transcript(
    incoming: &mut Session,
    durable: &Session,
    outcomes: &bamboo_domain::SupervisedRootOutcomes,
) -> io::Result<()> {
    let insertions = supervised_input_insertions(&incoming.messages, durable, outcomes)?;
    if !insertions.is_empty() {
        let original = std::mem::take(&mut incoming.messages);
        let mut merged = Vec::with_capacity(original.len() + insertions.len());
        let mut pending = insertions.into_iter().peekable();
        for (index, message) in original.into_iter().enumerate() {
            while pending
                .peek()
                .is_some_and(|(position, _)| *position == index)
            {
                merged.push(pending.next().expect("checked insertion").1.clone());
            }
            merged.push(message);
        }
        merged.extend(pending.map(|(_, message)| message.clone()));
        incoming.messages = merged;
    }
    bamboo_domain::merge_session_inbox_admission(incoming, durable);
    Ok(())
}

/// Normalize the persisted compatibility metadata through the authoritative
/// typed Project id parser before mirroring it into the rebuildable index.
/// Malformed legacy metadata is isolated to that session instead of poisoning
/// the entire session index.
fn normalized_project_id(session: &Session) -> Option<String> {
    let raw = session.project_id_meta()?;
    match raw.trim().parse::<ProjectId>() {
        Ok(project_id) => Some(project_id.into_string()),
        Err(error) => {
            tracing::warn!(
                session_id = %session.id,
                %error,
                "ignoring malformed Project id while updating session index"
            );
            None
        }
    }
}

/// Exactly the Session-owned inputs to PublicActorSnapshotNode, plus the
/// authority scope that makes a cursor unsafe across Project/Root rebinding.
/// Private transcript, model context and runtime heartbeats do not advance the
/// tree stream, except when a Root runtime source crosses the default readable
/// size boundary and changes the Host diagnostic view's completeness.
fn actor_tree_session_projection(session: &Session) -> serde_json::Value {
    serde_json::json!({
        "id": session.id,
        "created_at": session.created_at,
        "title": compact_main::public_title(&session.title),
        "metadata_version": session.metadata_version,
        "kind": session.kind,
        "parent_session_id": session.parent_session_id,
        "root_session_id": session.root_session_id,
        "spawn_depth": session.spawn_depth,
        "project_id": session.project_id_meta(),
        "authority_identity": session.authority_identity,
        "root_tool_authority_revision": session.root_tool_authority_revision,
        // Narrow diagnostic evidence changes wake existing at1 subscribers.
        // No private payload, resource instance or query-time expiry is a
        // public event; this tuple is only an internal equality comparison.
        "local_task": [
            session.metadata.get("runtime.local_task.state"),
            session.metadata.get("runtime.local_task.run_id"),
            session.metadata.get("runtime.local_task.child_birth"),
            session.metadata.get("runtime.local_task.observed_at"),
            session.metadata.get("runtime.local_task.reason"),
            session.metadata.get("runtime.local_task.instance"),
            session.metadata.get(NATIVE_CHILD_PLACEMENT_KEY),
            session.metadata.get("runtime.kind"),
            session.metadata.get("external.agent_id"),
            session.metadata.get("external.protocol"),
        ],
    })
}

fn actor_tree_runtime_projection(side: &Session, expected: &Session) -> Option<serde_json::Value> {
    if side.id != expected.id
        || side.created_at != expected.created_at
        || side.kind != expected.kind
        || side.parent_session_id != expected.parent_session_id
        || side.root_session_id != expected.root_session_id
        || side.spawn_depth != expected.spawn_depth
        || side.project_id_meta() != expected.project_id_meta()
    {
        return None;
    }
    Some(actor_tree_session_projection(side))
}

/// Reject a session id that could escape the storage directory (empty, or
/// containing a path separator or `..`). Shared with [`crate::jsonl`] so every
/// store applies the same guard. #31.
pub(crate) fn validate_session_id(session_id: &str) -> io::Result<()> {
    if session_id.is_empty()
        || session_id.contains('/')
        || session_id.contains('\\')
        || session_id.contains("..")
    {
        return Err(other_io_error(format!("invalid session id: {session_id}")));
    }
    Ok(())
}

/// Where a session's agent physically runs: the deployment kind plus the host.
/// Mirrored into the index from `session.metadata["placement"]` so the frontend
/// can show "which machine this session runs on" without loading session.json.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionPlacement {
    /// Deployment kind: `"local"` (this backend's own host), `"docker"`, or
    /// `"ssh"` (a remote node the child was deployed to).
    pub kind: String,
    /// Host the agent runs on — the backend's hostname for `local`, or the
    /// target host for a remote/ssh deployment.
    pub host: String,
}

/// Indexed Session count and latest activity for a Project.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProjectSessionSummary {
    pub session_count: usize,
    pub last_activity_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SessionIndexEntry {
    pub id: String,
    pub kind: SessionKind,
    /// Derived discovery hint. Main and the original Inbox receipt own the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub material_notification_hint: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delivery_watch_hint: bool,
    /// Path relative to `bamboo_home_dir` (e.g. "sessions/<id>" or "sessions/<root>/children/<id>").
    pub rel_path: String,
    pub title: String,
    #[serde(default)]
    pub title_version: u64,
    #[serde(default = "default_title_generated")]
    pub title_generated: bool,
    pub pinned: bool,
    pub parent_session_id: Option<String>,
    pub root_session_id: String,
    pub spawn_depth: u32,
    #[serde(default)]
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_ref: Option<ProviderModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Workspace path mirrored from the session's typed runtime metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    /// Stable Project identity mirrored from typed session runtime metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// User-assigned Root category mirrored from the authoritative Session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    /// Raw session-level Gold config JSON mirrored from `session.metadata["gold_config"]`.
    /// Kept as a string here to avoid making infrastructure depend on bamboo-engine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gold_config_json: Option<String>,
    /// If the session was created by a schedule, store the schedule id here for fast filtering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_schedule_id: Option<String>,
    /// Creation provenance mirrored from `session.metadata["session.origin.v1"]`
    /// for the supervisor session directory. Currently only
    /// `Some("supervisor_created")` is minted, by the Host Root creation route.
    /// An observation label only; it never grants authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_origin: Option<String>,
    /// If the session was created by a specific schedule run, keep the run id here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_run_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub last_activity_at: DateTime<Utc>,
    pub message_count: usize,
    pub has_attachments: bool,
    /// Whether the session currently has a pending question awaiting user response.
    /// Mirrored into the index from `session.has_pending_question()` so the frontend
    /// can display the question dialog badge without loading session.json.
    #[serde(default)]
    pub has_pending_question: bool,
    /// Discovery only. The timed generation and its decision live in Main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_permission_since: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pending_timeout_handoff: bool,
    /// The latest run has a material subscriber while this Session has a
    /// pending question. Its delivery hint can retire before the question clears.
    /// Absent on older index rows or Sessions with no pending question.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_material_run: Option<bool>,
    /// Whether this session has yielded to a delegated child, mirrored from
    /// `session.agent_runtime_state.waiting_for_children`. A yielding Root stops
    /// counting as a running runner, so without this mirror a list read cannot
    /// tell "delegating" apart from "idle" — the two windows are the delegation
    /// wait itself and the gap between the last child finishing and this Root
    /// resuming. Only presence is mirrored; the awaited ids stay in session.json.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting_for_children: bool,
    /// Whether this session has yielded to a background shell, mirrored from
    /// `session.agent_runtime_state.waiting_for_bash`. The shell's result resumes
    /// the run, so the wait is live work even though no runner is executing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting_for_bash: bool,
    /// Latest canonical Human UI engagement mark, mirrored from
    /// `session.agent_runtime_state.last_human_input`. Absent means no human
    /// input was admitted through the interactive route since creation. This is
    /// an observation fact for directory-style views; it grants no authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_human_input: Option<bamboo_domain::HumanInputMark>,
    /// Active plan mode runtime state mirrored into the index from
    /// `session.agent_runtime_state.plan_mode`, so lightweight session-list/detail
    /// APIs can surface plan mode without loading every session.json.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_mode: Option<bamboo_domain::PlanModeState>,
    /// Compatibility indicator mirrored from the effective permission mode, so
    /// old session-list clients still see a permissive session without loading
    /// every session.json. True for both Bypass and Auto.
    #[serde(default)]
    pub bypass_permissions: bool,
    /// Typed permission mode mirrored from the session runtime state.
    #[serde(default)]
    pub permission_mode: bamboo_domain::SessionPermissionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_profile_revision: Option<u64>,
    /// Last known run status for this session
    /// ("pending" | "running" | "completed" | "error" | "cancelled" | "skipped").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_status: Option<String>,
    /// Last known terminal error message, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_error: Option<String>,
    /// Last token usage information (updated after each LLM call).
    ///
    /// Stored in the global index so the frontend can display token usage without
    /// loading full session.json for every row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_usage: Option<TokenBudgetUsage>,
    /// SubAgent profile id for child sessions spawned by `SubAgent.create`.
    /// Mirrored into the index from `session.metadata["subagent_type"]` so the
    /// frontend can render role badges (e.g. "general-purpose", "plan") on the
    /// child-session list without loading each session.json.
    /// `None` for root sessions and for legacy children created before this
    /// field was introduced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_type: Option<String>,
    /// Child lifecycle: `Some("resident")` for a reusable resident agent (a
    /// stable session reused for successive tasks); `None`/absent for the
    /// default one-shot child. Mirrored from `session.metadata["lifecycle"]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<String>,
    /// For a resident agent, the stable reuse key (scoped to `root_session_id`).
    /// Mirrored from `session.metadata["resident_name"]`; lets a later
    /// `SubAgent.create` find and reuse the resident without loading session.json.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resident_name: Option<String>,
    /// Where this session's agent physically runs (deployment kind + host).
    /// Mirrored from `session.metadata["placement"]`. `None` for legacy rows and
    /// for local sessions that were never stamped; the session DTO layer defaults
    /// `None` to the backend's own local host so the frontend always has a value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<SessionPlacement>,
}

impl SessionIndexEntry {
    fn direct_parent(&self) -> Option<&str> {
        if self.kind == SessionKind::Child {
            self.parent_session_id.as_deref()
        } else {
            None
        }
    }

    fn recovery_status(&self) -> Option<&'static str> {
        self.last_run_status
            .as_deref()
            .and_then(ActiveRunStatusIndex::indexed_status)
    }

    fn project_activity(&self) -> Option<(&str, DateTime<Utc>)> {
        self.project_id
            .as_deref()
            .map(|project| (project, self.last_activity_at))
    }

    fn root_project_category(&self) -> Option<(&str, &str)> {
        if self.kind != SessionKind::Root {
            return None;
        }
        self.project_id.as_deref().zip(self.category.as_deref())
    }

    fn same_location(&self, other: &Self) -> bool {
        self.id == other.id
            && self.created_at == other.created_at
            && self.kind == other.kind
            && self.rel_path == other.rel_path
            && self.parent_session_id == other.parent_session_id
            && self.root_session_id == other.root_session_id
            && self.spawn_depth == other.spawn_depth
    }
}

fn default_title_generated() -> bool {
    true
}

#[derive(Debug, Clone, Copy)]
enum ProjectionStamp {
    Full(SystemTime),
    Partial(SystemTime),
}

impl ProjectionStamp {
    fn observed_at(self) -> SystemTime {
        match self {
            Self::Full(at) | Self::Partial(at) => at,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct ProjectCategoryCounts {
    by_project: HashMap<String, BTreeMap<String, usize>>,
}

impl ProjectCategoryCounts {
    fn increment(&mut self, project: &str, category: &str) {
        *self
            .by_project
            .entry(project.to_owned())
            .or_default()
            .entry(category.to_owned())
            .or_default() += 1;
    }

    fn replace(&mut self, previous: Option<(&str, &str)>, next: Option<(&str, &str)>) {
        if previous == next {
            return;
        }
        if let Some((project, category)) = previous {
            if let Some(counts) = self.by_project.get_mut(project) {
                if let Some(count) = counts.get_mut(category) {
                    *count -= 1;
                    if *count == 0 {
                        counts.remove(category);
                    }
                }
                if counts.is_empty() {
                    self.by_project.remove(project);
                }
            }
        }
        if let Some((project, category)) = next {
            self.increment(project, category);
        }
    }
}

#[derive(Debug, Clone, Default)]
struct ProjectActivity {
    session_count: usize,
    timestamps: BTreeMap<DateTime<Utc>, usize>,
}

#[derive(Debug, Clone, Default)]
struct ProjectActivityIndex {
    by_project: HashMap<String, ProjectActivity>,
}

impl ProjectActivityIndex {
    fn increment(&mut self, project: &str, timestamp: DateTime<Utc>) {
        let activity = self.by_project.entry(project.to_owned()).or_default();
        activity.session_count += 1;
        *activity.timestamps.entry(timestamp).or_default() += 1;
    }

    fn replace(
        &mut self,
        previous: Option<(&str, DateTime<Utc>)>,
        next: Option<(&str, DateTime<Utc>)>,
    ) {
        if previous == next {
            return;
        }
        if let Some((project, timestamp)) = previous {
            if let Some(activity) = self.by_project.get_mut(project) {
                if let Some(count) = activity.timestamps.get_mut(&timestamp) {
                    activity.session_count -= 1;
                    *count -= 1;
                    if *count == 0 {
                        activity.timestamps.remove(&timestamp);
                    }
                }
                if activity.session_count == 0 {
                    self.by_project.remove(project);
                }
            }
        }
        if let Some((project, timestamp)) = next {
            self.increment(project, timestamp);
        }
    }

    fn summary(&self, project: &str) -> ProjectSessionSummary {
        let Some(activity) = self.by_project.get(project) else {
            return ProjectSessionSummary::default();
        };
        ProjectSessionSummary {
            session_count: activity.session_count,
            last_activity_at: activity.timestamps.last_key_value().map(|(date, _)| *date),
        }
    }
}

/// The statuses queried by restart reconciliation and the periodic watchdog.
/// Finished runs do not occupy this index.
#[derive(Debug, Clone, Default)]
struct ActiveRunStatusIndex {
    by_status: HashMap<&'static str, BTreeSet<String>>,
}

impl ActiveRunStatusIndex {
    fn indexed_status(status: &str) -> Option<&'static str> {
        ["running", "suspended"]
            .into_iter()
            .find(|candidate| *candidate == status)
    }

    fn replace(&mut self, id: &str, previous: Option<&'static str>, next: Option<&'static str>) {
        if previous == next {
            return;
        }
        if let Some(ids) = previous.and_then(|status| self.by_status.get_mut(status)) {
            ids.remove(id);
        }
        if let Some(status) = next {
            self.by_status
                .entry(status)
                .or_default()
                .insert(id.to_owned());
        }
    }
}

#[derive(Debug, Clone, Default)]
struct DirectChildrenIndex {
    by_parent: HashMap<String, BTreeSet<String>>,
}

impl DirectChildrenIndex {
    fn replace(&mut self, child: &str, previous_parent: Option<&str>, next_parent: Option<&str>) {
        if previous_parent == next_parent {
            return;
        }
        if let Some(parent) = previous_parent {
            if let Some(children) = self.by_parent.get_mut(parent) {
                children.remove(child);
                if children.is_empty() {
                    self.by_parent.remove(parent);
                }
            }
        }
        if let Some(parent) = next_parent {
            self.by_parent
                .entry(parent.to_owned())
                .or_default()
                .insert(child.to_owned());
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionsIndex {
    pub version: u32,
    pub updated_at: DateTime<Utc>,
    pub sessions: HashMap<String, SessionIndexEntry>,
    #[serde(skip)]
    projected_at: HashMap<String, ProjectionStamp>,
    /// Derived from the live catalog rows under the same cache lock.
    #[serde(skip)]
    project_categories: ProjectCategoryCounts,
    #[serde(skip)]
    project_activity: ProjectActivityIndex,
    #[serde(skip)]
    active_runs: ActiveRunStatusIndex,
    #[serde(skip)]
    direct_children: DirectChildrenIndex,
    /// Durable crash-resume marker for an old/corrupt index rebuild. It lets a
    /// second constructor join an in-progress rebuild without clearing entries
    /// already recovered (or concurrently published by live session saves).
    #[serde(default)]
    rebuild_in_progress: bool,
}

impl SessionsIndex {
    fn entries(&self, projected_only: bool) -> impl Iterator<Item = &SessionIndexEntry> {
        self.sessions.iter().filter_map(move |(id, entry)| {
            (!projected_only || self.projected_at.contains_key(id)).then_some(entry)
        })
    }

    fn empty() -> Self {
        Self {
            version: SESSIONS_INDEX_VERSION,
            updated_at: Utc::now(),
            sessions: HashMap::new(),
            projected_at: HashMap::new(),
            project_categories: ProjectCategoryCounts::default(),
            project_activity: ProjectActivityIndex::default(),
            active_runs: ActiveRunStatusIndex::default(),
            direct_children: DirectChildrenIndex::default(),
            rebuild_in_progress: false,
        }
    }

    fn retain_projections(&mut self, previous: &Self) {
        for (id, entry) in &mut self.sessions {
            if let Some(cached) = previous.sessions.get(id).filter(|cached| {
                entry.same_location(cached) && cached.updated_at >= entry.updated_at
            }) {
                entry.clone_from(cached);
                if let Some(at) = previous.projected_at.get(id) {
                    self.projected_at.insert(id.clone(), *at);
                }
            }
        }
    }

    fn rebuild_derived_indexes(&mut self) {
        let mut categories = ProjectCategoryCounts::default();
        let mut activity = ProjectActivityIndex::default();
        let mut active_runs = ActiveRunStatusIndex::default();
        let mut direct_children = DirectChildrenIndex::default();
        for (id, entry) in &self.sessions {
            if let Some((project, category)) = entry.root_project_category() {
                categories.increment(project, category);
            }
            if let Some((project, timestamp)) = entry.project_activity() {
                activity.increment(project, timestamp);
            }
            active_runs.replace(id, None, entry.recovery_status());
            direct_children.replace(id, None, entry.direct_parent());
        }
        self.project_categories = categories;
        self.project_activity = activity;
        self.active_runs = active_runs;
        self.direct_children = direct_children;
    }

    fn replace_cached_snapshot(&mut self, mut snapshot: Self) {
        snapshot.retain_projections(self);
        snapshot.rebuild_derived_indexes();
        *self = snapshot;
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DurationMetricsSnapshot {
    pub count: u64,
    pub total_ms: u64,
    pub last_ms: u64,
    pub max_ms: u64,
    pub p50_ms: u64,
    pub p95_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SavePersistenceMetricsSnapshot {
    pub lock_wait: DurationMetricsSnapshot,
    pub lock_hold: DurationMetricsSnapshot,
    pub total: DurationMetricsSnapshot,
    pub directory_preparation: DurationMetricsSnapshot,
    pub serialization: DurationMetricsSnapshot,
    pub filesystem_commit: DurationMetricsSnapshot,
    pub index_publication: DurationMetricsSnapshot,
    pub search_enqueue: DurationMetricsSnapshot,
    pub last_serialized_bytes: usize,
    pub last_message_count: usize,
    pub last_index_entry_count: usize,
}

/// Bounded, aggregate persistence telemetry. Session ids are deliberately not
/// retained as metric labels; they appear only in structured traces for local
/// correlation, avoiding unbounded cardinality.
#[derive(Debug, Clone, Default, Serialize)]
pub struct SessionPersistenceMetricsSnapshot {
    pub full_save: SavePersistenceMetricsSnapshot,
    pub runtime_save: SavePersistenceMetricsSnapshot,
    pub provider_transcript: ProviderTranscriptPersistenceMetricsSnapshot,
    pub index_lock_wait: DurationMetricsSnapshot,
    pub index_lock_hold: DurationMetricsSnapshot,
    pub search_index: DurationMetricsSnapshot,
    pub create_latency: DurationMetricsSnapshot,
    pub waiting_saves: usize,
    pub active_saves: usize,
    pub pending_search_jobs: usize,
    pub active_search_jobs: usize,
}

#[derive(Debug, Default)]
struct DurationMetrics {
    count: u64,
    total_ms: u64,
    last_ms: u64,
    max_ms: u64,
    recent_ms: VecDeque<u64>,
}

impl DurationMetrics {
    fn record(&mut self, duration: Duration) {
        let millis = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        self.count = self.count.saturating_add(1);
        self.total_ms = self.total_ms.saturating_add(millis);
        self.last_ms = millis;
        self.max_ms = self.max_ms.max(millis);
        if self.recent_ms.len() == PERSISTENCE_METRIC_WINDOW {
            self.recent_ms.pop_front();
        }
        self.recent_ms.push_back(millis);
    }

    fn snapshot(&self) -> DurationMetricsSnapshot {
        let mut samples = self.recent_ms.iter().copied().collect::<Vec<_>>();
        samples.sort_unstable();
        let percentile = |percent: usize| {
            if samples.is_empty() {
                return 0;
            }
            let index = ((samples.len() - 1) * percent).div_ceil(100);
            samples[index]
        };
        DurationMetricsSnapshot {
            count: self.count,
            total_ms: self.total_ms,
            last_ms: self.last_ms,
            max_ms: self.max_ms,
            p50_ms: percentile(50),
            p95_ms: percentile(95),
        }
    }
}

#[derive(Debug, Default)]
struct SavePersistenceMetrics {
    lock_wait: DurationMetrics,
    lock_hold: DurationMetrics,
    total: DurationMetrics,
    directory_preparation: DurationMetrics,
    serialization: DurationMetrics,
    filesystem_commit: DurationMetrics,
    index_publication: DurationMetrics,
    search_enqueue: DurationMetrics,
    last_serialized_bytes: usize,
    last_message_count: usize,
    last_index_entry_count: usize,
}

impl SavePersistenceMetrics {
    fn snapshot(&self) -> SavePersistenceMetricsSnapshot {
        SavePersistenceMetricsSnapshot {
            lock_wait: self.lock_wait.snapshot(),
            lock_hold: self.lock_hold.snapshot(),
            total: self.total.snapshot(),
            directory_preparation: self.directory_preparation.snapshot(),
            serialization: self.serialization.snapshot(),
            filesystem_commit: self.filesystem_commit.snapshot(),
            index_publication: self.index_publication.snapshot(),
            search_enqueue: self.search_enqueue.snapshot(),
            last_serialized_bytes: self.last_serialized_bytes,
            last_message_count: self.last_message_count,
            last_index_entry_count: self.last_index_entry_count,
        }
    }
}

#[derive(Debug, Default)]
struct PersistenceMetricsState {
    full_save: SavePersistenceMetrics,
    runtime_save: SavePersistenceMetrics,
    provider_transcript: ProviderTranscriptMetrics,
    index_lock_wait: DurationMetrics,
    index_lock_hold: DurationMetrics,
    search_index: DurationMetrics,
    create_latency: DurationMetrics,
}

#[derive(Debug, Default)]
struct SessionPersistenceMetrics {
    state: std::sync::Mutex<PersistenceMetricsState>,
    transcript_full_saves: AtomicU64,
    waiting_saves: AtomicUsize,
    active_saves: AtomicUsize,
}

#[derive(Debug, Clone, Copy)]
enum SaveKind {
    Full,
    Runtime,
}

impl SaveKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Runtime => "runtime",
        }
    }
}

enum MetadataEdit {
    Presentation(SessionPresentationMutation),
    ExecutionProfile,
}

/// Strict views normally load the matching runtime from disk. A Child
/// writer already holds both canonical files under the same physical lock.
enum StrictRuntimeSource<'a> {
    Disk { control_main: Option<&'a str> },
    VerifiedChild(Vec<u8>),
}

struct FullSaveState {
    current_main: PathBuf,
    candidate: Arc<Session>,
    previous_main: Option<Session>,
    previous_sidecar: Option<Session>,
    child_runtime_bytes: Option<Vec<u8>>,
}

impl FullSaveState {
    fn search_snapshot(&self, presentation: Option<&Session>) -> Arc<Session> {
        // Ordinary saves already own the published history. A presentation
        // edit can have a different visible transcript and needs its own copy.
        match presentation {
            Some(visible) => Arc::new(visible.clone()),
            None => Arc::clone(&self.candidate),
        }
    }
}

#[derive(Debug, Default)]
struct SaveStageDurations {
    directory_preparation: Duration,
    serialization: Duration,
    filesystem_commit: Duration,
    index_publication: Duration,
    search_enqueue: Duration,
}

impl SessionPersistenceMetrics {
    fn with_save_mut<T>(
        &self,
        kind: SaveKind,
        f: impl FnOnce(&mut SavePersistenceMetrics) -> T,
    ) -> T {
        let mut state = self.state.lock().expect("session persistence metrics lock");
        match kind {
            SaveKind::Full => f(&mut state.full_save),
            SaveKind::Runtime => f(&mut state.runtime_save),
        }
    }

    fn record_lock_wait(&self, kind: SaveKind, duration: Duration) {
        self.with_save_mut(kind, |metrics| metrics.lock_wait.record(duration));
    }

    fn record_lock_hold(&self, kind: SaveKind, duration: Duration) {
        self.with_save_mut(kind, |metrics| metrics.lock_hold.record(duration));
    }

    fn record_save(
        &self,
        kind: SaveKind,
        total: Duration,
        stages: SaveStageDurations,
        serialized_bytes: usize,
        message_count: usize,
        index_entry_count: usize,
    ) {
        self.with_save_mut(kind, |metrics| {
            metrics.total.record(total);
            metrics
                .directory_preparation
                .record(stages.directory_preparation);
            metrics.serialization.record(stages.serialization);
            metrics.filesystem_commit.record(stages.filesystem_commit);
            metrics.index_publication.record(stages.index_publication);
            metrics.search_enqueue.record(stages.search_enqueue);
            metrics.last_serialized_bytes = serialized_bytes;
            metrics.last_message_count = message_count;
            metrics.last_index_entry_count = index_entry_count;
        });
    }

    fn record_provider_transcript(&self, transcript: &ProviderTranscriptState) {
        if transcript.is_empty() {
            return;
        }
        let preceding_saves = self.transcript_full_saves.fetch_add(1, Ordering::Relaxed);
        if !preceding_saves.is_multiple_of(TRANSCRIPT_SAMPLE_EVERY) {
            return;
        }
        if let Some(footprint) = ProviderTranscriptFootprint::measure(transcript) {
            self.state
                .lock()
                .expect("session persistence metrics lock")
                .provider_transcript
                .record(footprint);
        }
    }

    fn record_provider_transcript_retention(&self, outcome: ProviderTranscriptRetentionOutcome) {
        if outcome.pruned_epochs == 0
            && !outcome.active_overflow.retained_groups
            && !outcome.active_overflow.compact_json_bytes
        {
            return;
        }
        self.state
            .lock()
            .expect("session persistence metrics lock")
            .provider_transcript
            .record_retention(outcome);
    }

    fn record_index_lock_wait(&self, duration: Duration) {
        self.state
            .lock()
            .expect("session persistence metrics lock")
            .index_lock_wait
            .record(duration);
    }

    fn record_index_lock_hold(&self, duration: Duration) {
        self.state
            .lock()
            .expect("session persistence metrics lock")
            .index_lock_hold
            .record(duration);
    }

    fn record_search_index(&self, duration: Duration) {
        self.state
            .lock()
            .expect("session persistence metrics lock")
            .search_index
            .record(duration);
    }

    fn record_create_latency(&self, duration: Duration) {
        self.state
            .lock()
            .expect("session persistence metrics lock")
            .create_latency
            .record(duration);
    }

    fn snapshot(
        &self,
        pending_search_jobs: usize,
        active_search_jobs: usize,
    ) -> SessionPersistenceMetricsSnapshot {
        let state = self.state.lock().expect("session persistence metrics lock");
        SessionPersistenceMetricsSnapshot {
            full_save: state.full_save.snapshot(),
            runtime_save: state.runtime_save.snapshot(),
            provider_transcript: state
                .provider_transcript
                .snapshot(self.transcript_full_saves.load(Ordering::Relaxed)),
            index_lock_wait: state.index_lock_wait.snapshot(),
            index_lock_hold: state.index_lock_hold.snapshot(),
            search_index: state.search_index.snapshot(),
            create_latency: state.create_latency.snapshot(),
            waiting_saves: self.waiting_saves.load(Ordering::Relaxed),
            active_saves: self.active_saves.load(Ordering::Relaxed),
            pending_search_jobs,
            active_search_jobs,
        }
    }
}

#[derive(Debug)]
struct SessionWriteGuard {
    guard: Option<OwnedMutexGuard<()>>,
    file: Option<std::fs::File>,
    locks: Arc<DashMap<String, Arc<Mutex<()>>>>,
    session_id: String,
    kind: Option<SaveKind>,
    acquired: Instant,
    metrics: Arc<SessionPersistenceMetrics>,
}

#[derive(Clone, Copy)]
pub(super) enum SessionLockWait {
    Wait,
    Try,
}

impl SessionLockWait {
    pub(crate) fn lock_exclusive(self, file: &std::fs::File) -> io::Result<()> {
        match self {
            Self::Wait => FileExt::lock_exclusive(file),
            Self::Try => FileExt::try_lock_exclusive(file).map_err(|error| {
                let contended = error.kind() == io::ErrorKind::WouldBlock
                    || error.raw_os_error().is_some_and(|code| {
                        Some(code) == fs2::lock_contended_error().raw_os_error()
                    });
                if contended {
                    io::Error::new(io::ErrorKind::WouldBlock, "Session proof I/O is busy")
                } else {
                    error
                }
            }),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct MaterialNotificationStamps {
    pub main: (u64, std::time::SystemTime),
    pub runtime: (u64, std::time::SystemTime),
}

#[derive(Debug)]
struct WaitingSaveCounter {
    metrics: Arc<SessionPersistenceMetrics>,
}

impl Drop for WaitingSaveCounter {
    fn drop(&mut self) {
        self.metrics.waiting_saves.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for SessionWriteGuard {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            let _ = FileExt::unlock(&file);
        }
        self.guard.take();
        if let Some(kind) = self.kind {
            self.metrics.active_saves.fetch_sub(1, Ordering::Relaxed);
            let held = self.acquired.elapsed();
            self.metrics.record_lock_hold(kind, held);
            tracing::debug!(
                target: "bamboo.session_persistence",
                session_id = %self.session_id,
                save_type = kind.as_str(),
                phase = "session_lock_released",
                lock_hold_ms = held.as_millis() as u64,
                "session persistence lock released"
            );
        }
        self.locks
            .remove_if(&self.session_id, |_, lock| Arc::strong_count(lock) == 1);
    }
}

#[derive(Debug)]
enum SearchIndexMutation {
    Checkpoint(checkpoint_projection::CheckpointProjection),
    Upsert {
        // Share one immutable snapshot across blocking attempts and retries.
        session: Arc<Session>,
        revision_path: PathBuf,
        expected_revision: String,
    },
    Delete {
        session_id: String,
        revision_path: PathBuf,
    },
}

impl SearchIndexMutation {
    fn session_id(&self) -> &str {
        match self {
            Self::Checkpoint(job) => &job.session_id,
            Self::Upsert { session, .. } => &session.id,
            Self::Delete { session_id, .. } => session_id,
        }
    }
}

#[derive(Debug)]
struct PendingSearchIndexMutation {
    ready: Instant,
    deadline: Instant,
    generation: u64,
    mutation: SearchIndexMutation,
}

#[derive(Debug, Default)]
struct SearchIndexQueueState {
    pending: HashMap<String, PendingSearchIndexMutation>,
    order: VecDeque<String>,
}

#[derive(Debug)]
struct SearchIndexQueue {
    state: Arc<std::sync::Mutex<SearchIndexQueueState>>,
    signal: mpsc::Sender<()>,
    next_generation: AtomicU64,
    in_flight: Arc<AtomicUsize>,
    idle: Arc<Notify>,
}

impl SearchIndexQueue {
    fn new(index: SessionSearchIndex, metrics: Arc<SessionPersistenceMetrics>) -> Self {
        let state = Arc::new(std::sync::Mutex::new(SearchIndexQueueState::default()));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let idle = Arc::new(Notify::new());
        // The signal only means "inspect the coalescing map". One buffered
        // wake-up is sufficient even under a large save burst, so the channel
        // itself cannot become another unbounded queue.
        let (signal, mut receiver) = mpsc::channel(1);
        let worker_state = state.clone();
        let worker_in_flight = in_flight.clone();
        let worker_idle = idle.clone();
        tokio::spawn(async move {
            while receiver.recv().await.is_some() {
                loop {
                    // A busy Root may defer only its own derived work. Pick a
                    // ready peer or wait for the earliest deadline/new signal.
                    let (next, deadline) = {
                        let mut state = worker_state.lock().expect("session search queue lock");
                        let now = Instant::now();
                        let mut deadline = None::<Instant>;
                        let ready = state.order.iter().position(|id| {
                            let due = state.pending[id].ready;
                            deadline = Some(deadline.map_or(due, |old| old.min(due)));
                            due <= now
                        });
                        let next = ready
                            .and_then(|i| state.order.remove(i))
                            .and_then(|id| state.pending.remove(&id));
                        if next.is_some() {
                            worker_in_flight.fetch_add(1, Ordering::Relaxed);
                        }
                        (next, deadline)
                    };
                    let Some(job) = next else {
                        if let Some(due) = deadline {
                            let delay = tokio::time::sleep_until(due.into());
                            tokio::pin!(delay);
                            tokio::select! {
                                _ = &mut delay => {},
                                wake = receiver.recv() => if wake.is_none() {delay.await;},
                            }
                            continue;
                        }
                        worker_idle.notify_waiters();
                        break;
                    };

                    let session_id = job.mutation.session_id().to_string();
                    let started = Instant::now();
                    let operation = match &job.mutation {
                        SearchIndexMutation::Checkpoint(_) => "checkpoint",
                        SearchIndexMutation::Upsert { .. } => "upsert",
                        SearchIndexMutation::Delete { .. } => "delete",
                    };
                    let mut result = Ok(());
                    for attempt in 1..=SEARCH_INDEX_MAX_ATTEMPTS {
                        result = match &job.mutation {
                            SearchIndexMutation::Checkpoint(job) => job.apply(&index).await,
                            SearchIndexMutation::Upsert {
                                session,
                                revision_path,
                                expected_revision,
                            } => {
                                index
                                    .upsert_session_if_current(
                                        Arc::clone(session),
                                        revision_path,
                                        expected_revision,
                                    )
                                    .await
                            }
                            SearchIndexMutation::Delete {
                                session_id,
                                revision_path,
                            } => {
                                index
                                    .delete_session_if_source_missing(session_id, revision_path)
                                    .await
                            }
                        };
                        if result.is_ok() {
                            break;
                        }
                        if attempt < SEARCH_INDEX_MAX_ATTEMPTS {
                            tokio::time::sleep(Duration::from_millis(25 * attempt as u64)).await;
                        }
                    }
                    let elapsed = started.elapsed();
                    metrics.record_search_index(elapsed);
                    if let Err(error) = result {
                        tracing::warn!(
                            target: "bamboo.session_persistence",
                            session_id,
                            generation = job.generation,
                            operation,
                            elapsed_ms = elapsed.as_millis() as u64,
                            %error,
                            "deferred session search-index mutation failed; startup rebuild will retry"
                        );
                    } else {
                        tracing::debug!(
                            target: "bamboo.session_persistence",
                            session_id,
                            generation = job.generation,
                            operation,
                            elapsed_ms = elapsed.as_millis() as u64,
                            "deferred session search-index mutation completed"
                        );
                    }
                    worker_in_flight.fetch_sub(1, Ordering::Relaxed);
                    worker_idle.notify_waiters();
                }
            }
        });
        Self {
            state,
            signal,
            next_generation: AtomicU64::new(1),
            in_flight,
            idle,
        }
    }

    fn enqueue(&self, mutation: SearchIndexMutation) -> u64 {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let session_id = mutation.session_id().to_string();
        let mut state = self.state.lock().expect("session search queue lock");
        if !state.pending.contains_key(&session_id) {
            state.order.push_back(session_id.clone());
        }
        // Coalesce bursts without starving searches during a long stream.
        let now = Instant::now();
        let deadline = state
            .pending
            .get(&session_id)
            .map_or(now + Duration::from_secs(3), |job| job.deadline);
        let ready = if matches!(&mutation, SearchIndexMutation::Checkpoint(_)) {
            deadline.min(now + Duration::from_millis(350))
        } else {
            now
        };
        state.pending.insert(
            session_id,
            PendingSearchIndexMutation {
                ready,
                deadline,
                generation,
                mutation,
            },
        );
        drop(state);
        if let Err(mpsc::error::TrySendError::Closed(_)) = self.signal.try_send(()) {
            tracing::error!(
                target: "bamboo.session_persistence",
                generation,
                "session search-index worker stopped unexpectedly"
            );
        }
        generation
    }

    fn enqueue_upsert(
        &self,
        session: &Session,
        revision_path: PathBuf,
        expected_revision: String,
    ) -> u64 {
        self.enqueue_snapshot(Arc::new(session.clone()), revision_path, expected_revision)
    }

    fn enqueue_snapshot(
        &self,
        session: Arc<Session>,
        revision_path: PathBuf,
        expected_revision: String,
    ) -> u64 {
        self.enqueue(SearchIndexMutation::Upsert {
            session,
            revision_path,
            expected_revision,
        })
    }

    fn enqueue_delete(&self, session_id: &str, revision_path: PathBuf) -> u64 {
        self.enqueue(SearchIndexMutation::Delete {
            session_id: session_id.to_string(),
            revision_path,
        })
    }

    fn pending_len(&self) -> usize {
        self.state
            .lock()
            .expect("session search queue lock")
            .pending
            .len()
    }

    async fn flush(&self) {
        {
            let mut state = self.state.lock().expect("session search queue lock");
            let now = Instant::now();
            for job in state.pending.values_mut() {
                job.ready = now;
                job.deadline = now;
            }
        }
        let _ = self.signal.try_send(());
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            // Register before observing the queue. `notify_waiters` does not
            // retain a permit, so checking first would leave a lost-wakeup
            // window between the idle observation and `.await`.
            notified.as_mut().enable();
            if self.pending_len() == 0 && self.in_flight.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Debug)]
pub struct SessionStoreV2 {
    bamboo_home_dir: PathBuf,
    sessions_dir: PathBuf,
    index_path: PathBuf,
    search_index: SessionSearchIndex,
    search_index_queue: SearchIndexQueue,
    session_list_index: SessionListIndex,
    current_user_directory: Mutex<Option<Arc<supervisor_management::DirectorySnapshot>>>,
    projection_changes: ProjectionChanges,
    projection_refresh: Mutex<()>,
    index: Arc<RwLock<SessionsIndex>>,
    /// Serializes full and runtime-only writes for the same session while
    /// allowing unrelated session ids to make progress independently.
    session_write_locks: Arc<DashMap<String, Arc<Mutex<()>>>>,
    persistence_metrics: Arc<SessionPersistenceMetrics>,
    provider_transcript_retention: Option<ProviderTranscriptRetention>,
    root_child_budget: RootChildBudget,
    /// Shared by the Host's native Child runner and Actor snapshot reader.
    /// Opening the same store in another runtime gets a new identity.
    native_child_placement_runtime: Uuid,
    #[cfg(test)]
    recent_history_cold_reads: AtomicUsize,
    /// Coordinates destructive target lifecycle transitions with durable inbox
    /// operations. The Tokio lock covers one runtime; the file lock covers
    /// independent Bamboo processes sharing the same data directory.
    session_lifecycle_lock: std::sync::Arc<RwLock<()>>,
    /// Coordinates every runtime-sidecar read/write with paired Task commits
    /// and orphan recovery. The Tokio gate prevents same-instance re-entry;
    /// the dedicated fs2 file lock covers independent store instances and
    /// processes sharing this Bamboo home.
    runtime_task_transaction_gate: std::sync::Arc<RwLock<()>>,
    /// Empty unless a trusted Host explicitly installs a finite caller scope.
    host_scope_registry: crate::host_session_scope::HostSessionScopeRegistry,
    root_executions: root_actor_runtime::RootExecutions,
    /// When true, ordinary control-plane access fails closed until the retained
    /// undo journal has restored both sides of an interrupted transaction.
    runtime_task_recovery_required: AtomicBool,
    #[cfg(test)]
    runtime_task_faults: std::sync::Mutex<Vec<RuntimeTaskTransactionFault>>,
    #[cfg(test)]
    session_version_migration_fault:
        std::sync::Mutex<Option<session_version_migration::MigrationFault>>,
    #[cfg(test)]
    runtime_task_first_write_pause: std::sync::Mutex<Option<RuntimeTaskFirstWritePause>>,
    #[cfg(test)]
    runtime_task_durability_events: std::sync::Mutex<Vec<RuntimeTaskDurabilityEvent>>,
    #[cfg(any(test, feature = "test-utils"))]
    full_save_pause: std::sync::Mutex<Option<FullSavePause>>,
    #[cfg(feature = "test-utils")]
    full_save_fault: std::sync::Mutex<Option<(String, bool)>>,
    #[cfg(feature = "test-utils")]
    full_response_publication_fault: std::sync::Mutex<Option<String>>,
    #[cfg(feature = "test-utils")]
    once_handoff_claim_fault: std::sync::Mutex<Option<String>>,
    #[cfg(test)]
    root_publication_fault: std::sync::Mutex<Option<root_lifetime::RootPublicationFault>>,
    #[cfg(test)]
    root_tool_proof_fault: std::sync::Mutex<Option<root_context::RootToolProofFault>>,
    #[cfg(test)]
    supervisor_proof_fault: std::sync::Mutex<Option<supervisor_proof::SupervisorProofFault>>,
    #[cfg(test)]
    management_write_hook:
        std::sync::Mutex<Option<Arc<supervisor_management_lifetime_tests::ManagementWriteHook>>>,
    #[cfg(test)]
    actor_write_hook: std::sync::Mutex<Option<Arc<actor_directory_lifetime_tests::ActorWriteHook>>>,
    #[cfg(test)]
    transcript_write_hook:
        std::sync::Mutex<Option<Arc<actor_transcript_tests::TranscriptWriteHook>>>,
    #[cfg(any(test, feature = "test-utils"))]
    child_wait_registration_pause:
        std::sync::Mutex<Option<(Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>)>>,
    #[cfg(test)]
    default_write_hook:
        std::sync::Mutex<Option<Arc<default_actor_context_tests::DefaultWriteHook>>>,
    #[cfg(test)]
    child_delete_hook: std::sync::Mutex<Option<Arc<child_deletion_tests::ChildDeleteHook>>>,
    #[cfg(test)]
    migration_scan_pause: std::sync::Mutex<Option<startup_sidecar_tests::ScanPause>>,
    #[cfg(test)]
    task_write_hook: std::sync::Mutex<Option<Arc<task_publication_lifetime_tests::TaskWriteHook>>>,
    #[cfg(test)]
    census_read_hook: std::sync::Mutex<Option<Arc<canonical_birth_census_tests::ReadHook>>>,
}

const COPY_TRANSIENT_METADATA_KEYS: &[&str] = &[
    bamboo_domain::CHILD_WAIT_EXPIRY_RECEIPT_KEY,
    bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY,
    bamboo_domain::session::PACED_LOOP_METADATA_KEY,
    bamboo_domain::session::PACED_LOOP_OUTCOME_METADATA_KEY,
    bamboo_domain::session::SCHEDULE_NATIVE_POLICY_METADATA_KEY,
    bamboo_domain::session::SCHEDULE_NATIVE_CHECKPOINT_METADATA_KEY,
    "runtime.host_run_id",
    NATIVE_CHILD_PLACEMENT_KEY,
    "runtime.root_writer_observation_v1",
    "runtime.host_launch_generation",
    "runtime.host_prior_activation_fence",
    "runtime.reconciled_activation_fence",
    "runtime.reconciled_terminal_generation",
    "agent.runtime.state",
    "assignment_prompt",
    "clarification_resume_pending",
    "conclusion_with_options_resume_pending",
    bamboo_domain::CONNECT_SESSION_ORIGIN_KEY,
    "created_by_schedule_id",
    "disabled_tools",
    "external_memory_rendered",
    "runtime.ledger_and_usage_context.v1",
    "execute.startup_handoff_at",
    "execute.pending_turn_message_id",
    "goal.state",
    "gold.auto_continue_count",
    "gold.evaluation_count",
    "guardian.config",
    "guardian.state",
    "context_pressure_last_level",
    "llm_request_render",
    "last_run_error",
    "last_run_status",
    "lifecycle",
    "pending_injected_messages",
    "placement",
    "project_resources_rendered",
    "prompt_component_flags",
    "prompt_component_lengths",
    "prompt_composer_version",
    "prompt_fingerprint",
    "permission.reexecute_request_generation",
    "permission.reexecute_tool_call_id",
    "resident_context",
    "resident_name",
    "responses.previous_response_id",
    "responsibility",
    "retry_resume_pending",
    "retry_resume_reason",
    "runtime.budget_exceeded_kind",
    "runtime.completion_reason",
    "runtime.kind",
    "runtime.session_start_source",
    "runtime.suspend_reason",
    "schedule_run_id",
    "skill.context",
    "spawned_by",
    "subagent_type",
    "task_list_version",
    "todo_list_version",
];

fn copied_session_snapshot(source: &Session, new_id: &str, is_fork: bool) -> Session {
    let now = Utc::now();
    let mut copy = source.clone();
    copy.session_version = Some(bamboo_domain::CURRENT_SESSION_VERSION);
    copy.observed_runtime_session_version = None;
    copy.authority_identity = SessionAuthorityIdentity::Ordinary;
    copy.supervisor_management = None;
    copy.conversation_reset = None;
    // Creation provenance is birth-specific: the copy is a fresh independent
    // user-created session and must not inherit the source's
    // supervisor_created origin mark (same reset discipline as id/created_at).
    copy.metadata.remove("session.origin.v1");
    copy.metadata.remove(SIDE_CHAT_CLEAR_EPOCH_KEY);
    copy.id = new_id.to_string();
    copy.kind = SessionKind::Root;
    copy.parent_session_id = None;
    copy.parent_created_at = None;
    copy.root_session_id = new_id.to_string();
    copy.spawn_depth = 0;
    let suffix = if is_fork { "fork" } else { "copy" };
    copy.title = format!("{} ({suffix})", source.title.trim_end());
    copy.title_version = 0;
    copy.title_generated = true;
    copy.metadata_version = 0;
    copy.root_mode_transition_epoch = 0;
    copy.root_mode_operations.clear();
    copy.pinned = false;
    copy.created_at = now;
    copy.updated_at = now;
    copy.pending_question = None;
    // A child budget belongs to its original tree. The independent root must
    // resolve the current model limit on its first execution instead.
    copy.token_budget = None;
    copy.resolved_token_budget = None;
    let source_permission_mode = match source.agent_runtime_state.as_ref() {
        Some(state) => Some(state.effective_permission_mode()),
        // Match the engine's typed-first read of older persisted sessions.
        None if is_fork => source
            .metadata
            .get("agent.runtime.state")
            .and_then(|raw| serde_json::from_str::<bamboo_domain::AgentRuntimeState>(raw).ok())
            .map(|state| state.effective_permission_mode()),
        None => None,
    };
    copy.agent_runtime_state = source_permission_mode.map(|mode| {
        let mut clean = bamboo_domain::AgentRuntimeState::default();
        clean.set_permission_mode(mode);
        clean
    });
    copy.force_manual_compression = None;
    // Preserve every transcript message, but detach it from the source's
    // provider cache/compression epoch so the first copied turn is a clean
    // history reconstruction rather than a continuation of the source run.
    // A trailing system-resume user message is still pending execution. It is
    // control-plane state rather than completed conversation history, so strip
    // only the consecutive tail. A resume message followed by an assistant
    // response has already been consumed and remains part of the transcript.
    while copy
        .messages
        .last()
        .is_some_and(bamboo_domain::is_system_resume_message)
    {
        copy.messages.pop();
    }
    copy.clear_derived_context_state();
    // A copied conversation is a normalized history fork, not a continuation
    // of the source provider's native loading/cache epoch.
    copy.provider_transcript = Default::default();
    copy.model_context_state = None;
    copy.prompt_snapshot = None;
    for message in &mut copy.messages {
        message.compression_level = 0;
    }
    // Task progress/generations belong to the source execution control plane,
    // not to the copied conversation transcript.
    copy.task_list = None;

    for key in COPY_TRANSIENT_METADATA_KEYS {
        copy.metadata.remove(*key);
    }
    for key in bamboo_domain::PERMISSION_AUDIT_METADATA_KEYS {
        copy.metadata.remove(*key);
    }
    copy.metadata.retain(|key, _| {
        let durable_workflow_config = matches!(
            key.as_str(),
            "workflow.selection.v1"
                | "workflow.orchestration_opt_in"
                | "workflow.active.v1"
                | "workflow.active.snapshot.v1"
        );
        !key.starts_with("a2a.")
            && !key.starts_with("execute.")
            && !key.starts_with("external.")
            && !key.starts_with("gold.last_")
            && !key.starts_with("prefix_cache_")
            && !key.starts_with("runtime_prompt_")
            && !key.starts_with("skill_runtime_")
            && (!key.starts_with("workflow.") || durable_workflow_config)
    });
    if is_fork {
        // These bindings and receipts belong to the original Child lifetime.
        copy.metadata.retain(|key, _| !key.starts_with("child."));
        for key in [
            bamboo_domain::PARENT_QUESTION_REQUEST_KEY,
            bamboo_domain::PARENT_QUESTION_RESOLUTION_KEY,
            broker_receipt::COMPLETION_SOURCE_KEY,
        ] {
            copy.metadata.remove(key);
        }
    }
    if let Some(runtime) = copy.runtime_metadata.as_mut() {
        runtime.subagent_type = None;
        if is_fork {
            runtime.child_launch_generation = None;
            runtime.child_cancelled_generation = None;
            runtime.child_auto_run_launch_intent_generation = None;
        }
        runtime.last_run_status = None;
        runtime.last_run_error = None;
        runtime.pending_injected_messages = None;
        runtime.task_list_version = None;
        runtime.managed_task_blocker = None;
        runtime.todo_list_version = None;
        runtime.session_inbox_admission = None;
        runtime.supervised_root_outcomes = None;
        if runtime.is_empty() {
            copy.runtime_metadata = None;
        }
    }
    copy
}

fn rewrite_attachment_session_urls(
    session: &mut Session,
    source_id: &str,
    new_id: &str,
    mut retained_attachments: Option<&mut HashSet<String>>,
) {
    let source_prefix = format!("bamboo-attachment://{source_id}/");
    let target_prefix = format!("bamboo-attachment://{new_id}/");
    let mut rewrite = |url: &mut String| {
        if let Some(attachment_id) = url.strip_prefix(&source_prefix) {
            if let Some(retained_attachments) = retained_attachments.as_deref_mut() {
                retained_attachments.insert(attachment_id.to_string());
            }
            *url = format!("{target_prefix}{attachment_id}");
        }
    };
    for message in &mut session.messages {
        if let Some(parts) = message.content_parts.as_mut() {
            for part in parts {
                if let MessagePart::ImageUrl { image_url } = part {
                    rewrite(&mut image_url.url);
                }
            }
        }
        if let Some(results) = message.image_ocr.as_mut() {
            for result in results {
                rewrite(&mut result.image_url);
            }
        }
    }
}

impl SessionStoreV2 {
    /// Open (or create) the V2 session store rooted at `bamboo_home_dir`.
    ///
    /// Loading the global index (`sessions.json`) is fault-tolerant, because it
    /// is only a cache over the authoritative per-session `session.json` files:
    /// - **missing** → start with a fresh empty index (normal first boot);
    /// - **valid** → use it as-is;
    /// - **corrupt/unparseable** → back it up to `sessions.json.bak`, log an
    ///   error, start empty, and rebuild the index from disk (see
    ///   [`Self::rebuild_index_from_disk`]) so a single bad byte can never make
    ///   the server refuse to boot or orphan intact sessions on disk.
    pub async fn new(bamboo_home_dir: PathBuf) -> io::Result<Self> {
        Self::new_with_root_child_budget(bamboo_home_dir, RootChildBudget::default()).await
    }

    /// Open the shared Session store with the Host's Root Child limits.
    pub async fn new_with_root_child_budget(
        bamboo_home_dir: PathBuf,
        root_child_budget: RootChildBudget,
    ) -> io::Result<Self> {
        let provider_transcript_retention =
            match std::env::var("BAMBOO_PROVIDER_TRANSCRIPT_RETENTION") {
                Ok(config) => Some(serde_json::from_str(&config).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "BAMBOO_PROVIDER_TRANSCRIPT_RETENTION must be a JSON object with \
                         historical_epochs, retained_groups, and compact_json_bytes as nonnegative integers",
                    )
                })?),
                Err(std::env::VarError::NotPresent) => None,
                Err(std::env::VarError::NotUnicode(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "BAMBOO_PROVIDER_TRANSCRIPT_RETENTION must be UTF-8",
                    ));
                }
            };
        Self::open(
            bamboo_home_dir,
            provider_transcript_retention,
            root_child_budget,
        )
        .await
    }

    #[cfg(test)]
    async fn new_with_provider_transcript_retention(
        bamboo_home_dir: PathBuf,
        provider_transcript_retention: Option<ProviderTranscriptRetention>,
    ) -> io::Result<Self> {
        Self::open(
            bamboo_home_dir,
            provider_transcript_retention,
            RootChildBudget::default(),
        )
        .await
    }

    async fn open(
        bamboo_home_dir: PathBuf,
        provider_transcript_retention: Option<ProviderTranscriptRetention>,
        root_child_budget: RootChildBudget,
    ) -> io::Result<Self> {
        let sessions_dir = bamboo_home_dir.join("sessions");
        let index_path = bamboo_home_dir.join("sessions.json");
        let search_index = SessionSearchIndex::new(bamboo_home_dir.join("session_search.db"));

        fs::create_dir_all(&sessions_dir).await?;
        search_index.init().await?;

        let (session_list_index, index, needs_rebuild) =
            SessionListIndex::open(&bamboo_home_dir).await?;

        let persistence_metrics = Arc::new(SessionPersistenceMetrics::default());
        let search_index_queue =
            SearchIndexQueue::new(search_index.clone(), persistence_metrics.clone());
        #[cfg(test)]
        let task_write_hook = task_publication_lifetime_tests::constructor_hook(&bamboo_home_dir);
        let storage = Self {
            bamboo_home_dir,
            projection_changes: ProjectionChanges::new(&sessions_dir),
            projection_refresh: Mutex::new(()),
            sessions_dir,
            index_path,
            search_index,
            search_index_queue,
            session_list_index,
            current_user_directory: Mutex::new(None),
            index,
            session_write_locks: Arc::new(DashMap::new()),
            persistence_metrics,
            provider_transcript_retention,
            root_child_budget,
            native_child_placement_runtime: Uuid::new_v4(),
            #[cfg(test)]
            recent_history_cold_reads: AtomicUsize::new(0),
            session_lifecycle_lock: std::sync::Arc::new(RwLock::new(())),
            runtime_task_transaction_gate: std::sync::Arc::new(RwLock::new(())),
            host_scope_registry: crate::host_session_scope::HostSessionScopeRegistry::default(),
            root_executions: Default::default(),
            runtime_task_recovery_required: AtomicBool::new(false),
            #[cfg(test)]
            runtime_task_faults: std::sync::Mutex::new(Vec::new()),
            #[cfg(test)]
            session_version_migration_fault: std::sync::Mutex::new(None),
            #[cfg(test)]
            runtime_task_first_write_pause: std::sync::Mutex::new(None),
            #[cfg(test)]
            runtime_task_durability_events: std::sync::Mutex::new(Vec::new()),
            #[cfg(any(test, feature = "test-utils"))]
            full_save_pause: std::sync::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            full_save_fault: std::sync::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            full_response_publication_fault: std::sync::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            once_handoff_claim_fault: std::sync::Mutex::new(None),
            #[cfg(test)]
            root_publication_fault: std::sync::Mutex::new(None),
            #[cfg(test)]
            root_tool_proof_fault: std::sync::Mutex::new(None),
            #[cfg(test)]
            supervisor_proof_fault: std::sync::Mutex::new(None),
            #[cfg(test)]
            management_write_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            actor_write_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            transcript_write_hook: std::sync::Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            child_wait_registration_pause: std::sync::Mutex::new(None),
            #[cfg(test)]
            default_write_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            child_delete_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            migration_scan_pause: std::sync::Mutex::new(None),
            #[cfg(test)]
            task_write_hook: std::sync::Mutex::new(task_write_hook),
            #[cfg(test)]
            census_read_hook: std::sync::Mutex::new(None),
        };

        // Neither recovery's guards nor its futures belong to index hydration.
        // Both phases borrow this store and complete on the opening task.
        boxed_for_debug(|| storage.recover_before_index()).await?;
        boxed_for_debug(|| storage.initialize_session_index(needs_rebuild)).await?;
        Ok(storage)
    }

    async fn recover_before_index(&self) -> io::Result<()> {
        // Create and permission the private journal directory once at store
        // initialization. Clean hot-path reads only probe it and never repeat
        // mkdir/chmod work; journal creation also revalidates it before write.
        self.ensure_runtime_task_transaction_dir().await?;
        self.ensure_session_copy_transaction_dir().await?;
        self.ensure_session_write_lock_dir().await?;
        self.ensure_session_version_migration_dir().await?;
        self.recover_session_version_migrations().await?;

        // Constructor recovery takes the same cross-process exclusive gate as
        // a live commit. A second store can therefore recover an orphan, but
        // can never mistake another process's in-flight journal for one.
        {
            let _lifecycle = self.lock_session_lifecycle_exclusive().await?;
            let _runtime_task = self.lock_runtime_task_transaction_exclusive().await?;
            // Upgrade old valid Root pairs before journal recovery invokes the
            // strict sidecar writer. Scan again afterward for any Root a copy
            // recovery completed, then publish the one-shot migration marker.
            self.migrate_root_tool_authority_proofs(false).await?;
            self.migrate_supervisor_proof(false).await?;
            self.recover_all_runtime_task_transactions_locked(&_runtime_task)
                .await?;
            self.recover_all_session_copy_transactions_locked().await?;
            self.migrate_root_tool_authority_proofs(true).await?;
            self.migrate_supervisor_proof(true).await?;
            self.reconcile_root_revocations().await?;
        }
        Ok(())
    }

    async fn initialize_session_index(&self, needs_rebuild: bool) -> io::Result<()> {
        if needs_rebuild {
            self.rebuild_index_from_disk().await?;
            // Compatibility rebuild reads can recover children or a main-file
            // fallback from an unavailable recreated Root. Reconcile the same
            // canonical revocation evidence after the scan as well, without
            // introducing another durable quarantine or recovery state.
            let _lifecycle = self.lock_session_lifecycle_exclusive().await?;
            let _runtime_task = self.lock_runtime_task_transaction_exclusive().await?;
            self.recover_all_runtime_task_transactions_locked(&_runtime_task)
                .await?;
            self.recover_all_session_copy_transactions_locked().await?;
            self.reconcile_root_revocations().await?;
        } else {
            let (first, second) = {
                let index = self.index.read().await;
                let mut locations = index.sessions.values().cloned();
                let first = locations.by_ref().take(index.sessions.len() / 2).collect();
                (first, locations.collect())
            };
            // Limit the number of in-flight full Main reads before returning the Store.
            tokio::join!(
                boxed_for_debug(|| self.hydrate_index_projections(first)),
                boxed_for_debug(|| self.hydrate_index_projections(second)),
            );
        }

        if needs_rebuild || !fs::try_exists(&self.index_path).await? {
            self.export_session_index().await?;
        }
        Ok(())
    }

    /// Rebuild the global index by scanning the on-disk session tree.
    ///
    /// Called by [`Self::new`] after a corrupt `sessions.json` was backed up and
    /// replaced with an empty index. The layout is deterministic:
    /// - `sessions/<root_id>/session.json`
    /// - `sessions/<root_id>/children/<child_id>/session.json`
    ///
    /// so every session is recoverable without the index. Each session is loaded
    /// from its directory via [`Self::load_session_from_dir`] — which parses
    /// `session.json` and **overlays the `runtime.json` sidecar exactly like
    /// [`Storage::load_session`]**, so recovered index entries reflect the
    /// freshest control-plane (a runtime-only save updates only the sidecar) and
    /// agree with the FTS index that [`Self::rebuild_search_index`] builds via
    /// `load_session`. The result is folded back in via the guarded,
    /// no-regression index repair path with the same `rel_path`
    /// [`Self::save_session`] would compute — derived from the on-disk directory
    /// names (the physical location), which is what `abs_path_from_rel` + load
    /// rely on. A single unreadable/corrupt session is skipped with a warning,
    /// and directory-level read errors are logged + tolerated (never
    /// `?`-propagated) so one bad file/dir never re-introduces a boot-fatal
    /// failure or aborts recovery of the rest.
    /// Explicit recovery after a verified offline Session tree import. Reuses
    /// the normal derived-index rebuild and its lifecycle/index publication
    /// locks; callers must stop the importing Host before copying the tree.
    /// This does not confer execution, Supervisor, or owned-Inbox authority.
    pub async fn rebuild_index_from_disk(&self) -> io::Result<()> {
        let mut recovered = 0usize;

        let mut root_dirs = match fs::read_dir(&self.sessions_dir).await {
            Ok(rd) => rd,
            // No sessions directory at all — nothing to recover.
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };

        loop {
            // Directory-iteration errors are tolerated, not `?`-propagated: an
            // error here would abort the whole rebuild and make `new()` return
            // Err — the exact boot-fatal failure this rebuild exists to prevent.
            let root_entry = match root_dirs.next_entry().await {
                Ok(Some(entry)) => entry,
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!("index rebuild: error scanning sessions dir: {error}");
                    break;
                }
            };
            if !root_entry
                .file_type()
                .await
                .map(|t| t.is_dir())
                .unwrap_or(false)
            {
                continue;
            }
            let Ok(root_id) = root_entry.file_name().into_string() else {
                // Non-UTF-8 directory name cannot be a valid session id.
                continue;
            };

            // Re-probe and publish under the shared lifecycle boundary so a
            // concurrent exclusive delete either completes before this read or
            // removes the entry after this upsert; a late rebuild can never
            // resurrect a deleted directory.
            match self
                .rebuild_index_entry_from_dir(
                    &root_entry.path(),
                    &root_id,
                    Self::root_rel_path(&root_id),
                )
                .await
            {
                Ok(true) => recovered += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!("index rebuild: failed to index root {root_id}: {error}")
                }
            }

            // Recover its children (a flat `children/<child_id>/` layer).
            let children_dir = root_entry.path().join("children");
            let mut child_dirs = match fs::read_dir(&children_dir).await {
                Ok(rd) => rd,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    tracing::warn!("index rebuild: cannot read children of {root_id}: {error}");
                    continue;
                }
            };
            loop {
                let child_entry = match child_dirs.next_entry().await {
                    Ok(Some(entry)) => entry,
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!(
                            "index rebuild: error scanning children of {root_id}: {error}"
                        );
                        break;
                    }
                };
                if !child_entry
                    .file_type()
                    .await
                    .map(|t| t.is_dir())
                    .unwrap_or(false)
                {
                    continue;
                }
                let Ok(child_id) = child_entry.file_name().into_string() else {
                    continue;
                };
                match self
                    .rebuild_index_entry_from_dir(
                        &child_entry.path(),
                        &child_id,
                        Self::child_rel_path(&root_id, &child_id),
                    )
                    .await
                {
                    Ok(true) => recovered += 1,
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!("index rebuild: failed to index child {child_id}: {error}")
                    }
                }
            }
        }

        // The per-entry lifecycle -> shared-Task probes above must not be held
        // across this final phase: deletion owns lifecycle -> shared-Task, so
        // taking Task first and then attempting another lifecycle probe would
        // invert that order. A single shared Task guard here instead seals the
        // scan result against a new paired transaction and rejects any durable
        // journal left by a transaction that crashed between entry probes. In
        // that case the old rebuild marker remains retryable for the next boot.
        {
            let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;

            // Publishing the current version is the commit point for a complete rebuild.
            self.update_index(|index| {
                index.version = SESSIONS_INDEX_VERSION;
                index.rebuild_in_progress = false;
                Ok(())
            })
            .await?;
        }

        tracing::info!("index rebuild from disk complete: recovered {recovered} session(s)");

        // Pair transactions only modify Task list/generation, neither of which
        // is indexed by FTS. Keep this best-effort pass outside the final guard
        // so the server's background rebuild retains per-session lock scope.
        if let Err(error) = self.rebuild_search_index().await {
            tracing::warn!("index rebuild: failed to rebuild search index: {error}");
        }
        Ok(())
    }

    async fn rebuild_index_entry_from_dir(
        &self,
        abs_dir: &Path,
        session_id: &str,
        rel_path: String,
    ) -> io::Result<bool> {
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let Some((session, count)) = self.load_session_from_dir(abs_dir, session_id).await else {
            return Ok(false);
        };
        let entry = self
            .project_index_entry(&session, count, rel_path, None)
            .await;
        self.upsert_index_entry(
            &session,
            entry,
            true,
            Some(Arc::new((_lifecycle, _runtime_task))),
        )
        .await?;
        Ok(true)
    }

    /// Load a session from a known on-disk directory during index rebuild,
    /// mirroring [`Storage::load_session`] but resolving the directory by scan
    /// (the index is not yet populated during rebuild): parse `session.json`,
    /// overlay the `runtime.json` sidecar via the shared
    /// [`Self::read_runtime_sidecar_at`] + [`overlay_runtime_sidecar`] so the
    /// freshest control-plane wins, then drop a stale Root token_budget. A
    /// missing `session.json` yields `None` silently; a corrupt/unreadable one is
    /// skipped with a warning; a sidecar read error degrades to "no sidecar"
    /// rather than failing recovery. `id` is used only for log context.
    async fn load_session_from_dir(&self, abs_dir: &Path, id: &str) -> Option<(Session, usize)> {
        let raw = match cold_main::read_text(abs_dir.join("session.json")).await {
            Ok(raw) => raw,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
            Err(error) => {
                tracing::warn!("index rebuild: skipping unreadable session {id}: {error}");
                return None;
            }
        };
        if let Err(error) = compact_main::validate_full_main(raw.as_bytes()) {
            tracing::warn!("index rebuild: skipping invalid compact Main for {id}: {error}");
            return None;
        }
        let (mut main, count) = match projected_main::View::Index.decode(&raw) {
            Ok(main) => (main.session, main.raw_count),
            Err(error) => {
                tracing::warn!("index rebuild: skipping corrupt session {id}: {error}");
                return None;
            }
        };
        drop(raw);
        match self.session_lifetime_is_live(&main).await {
            Ok(true) => {}
            Ok(false) => return None,
            Err(error) => {
                tracing::warn!("index rebuild: skipping unavailable Root lifetime {id}: {error}");
                return None;
            }
        }
        let sidecar = match Self::read_runtime_sidecar_boxed_at(
            &abs_dir.join(RUNTIME_SIDECAR_FILE),
            id,
        )
        .await
        {
            Ok(sidecar) => sidecar.map(|side| *side),
            Err(error) => {
                tracing::warn!("index rebuild: cannot read runtime sidecar for {id}: {error}");
                None
            }
        };
        if let Err(error) = supervisor::validate_overlay(&main, sidecar.as_ref()) {
            tracing::warn!("index rebuild: skipping invalid authority for {id}: {error}");
            return None;
        }
        if let Err(error) = self
            .validate_root_tool_authority_overlay(id, &main, sidecar.as_ref())
            .await
        {
            // Preserve a valid Root's lookup row so direct reads report the
            // concrete recovery conflict. Never project an unverified runtime
            // sidecar into the rebuildable index.
            if main.kind == SessionKind::Root && main.id == id {
                tracing::warn!("index rebuild: Root {id} is unavailable: {error}");
                main.clear_stale_root_token_budget();
                return Some((main, count));
            }
            tracing::warn!("index rebuild: skipping invalid authority for {id}: {error}");
            return None;
        }
        let has_runtime = sidecar.is_some();
        if sidecar
            .as_ref()
            .is_some_and(|side| !resident_idle_assignment::views_match(&main, side))
        {
            // The concurrent assignment owner publishes the index entry.
            return None;
        }
        let mut session = overlay_runtime_sidecar(main, sidecar);
        if !has_runtime {
            if let Err(error) = session_metadata::overlay(abs_dir, &mut session).await {
                tracing::warn!(%error, session_id = id, "index rebuild could not read Session metadata");
            }
        }
        session.clear_stale_root_token_budget();
        Some((session, count))
    }

    /// Strict operation loader: unlike rebuild recovery, copy must distinguish
    /// a missing source from corrupt/unreadable authoritative state and must
    /// never silently fall back to stale `session.json` control-plane data.
    async fn load_session_from_dir_strict(
        &self,
        abs_dir: &Path,
        id: &str,
        expected_kind: SessionKind,
        expected_root_id: &str,
    ) -> io::Result<Option<Session>> {
        self.load_session_from_dir_strict_view(abs_dir, id, expected_kind, expected_root_id, false)
            .await
    }

    /// Same canonical pair, revocation and proof validation as the full reader.
    /// The control view discards private messages and provider history.
    async fn load_session_from_dir_strict_view(
        &self,
        abs_dir: &Path,
        id: &str,
        expected_kind: SessionKind,
        expected_root_id: &str,
        control_only: bool,
    ) -> io::Result<Option<Session>> {
        let path = abs_dir.join("session.json");
        let source = if control_only {
            control_main::read(&path).await
        } else {
            cold_main::read(&path).await.and_then(|bytes| {
                compact_main::validate_full_main(&bytes)?;
                Ok(Arc::new(bytes))
            })
        };
        let bytes = match source {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let raw = std::str::from_utf8(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let main = Self::decode_strict_main(raw, control_only)?;
        boxed_for_debug(|| {
            self.finish_strict_view(
                abs_dir,
                id,
                expected_kind,
                expected_root_id,
                main,
                StrictRuntimeSource::Disk {
                    control_main: control_only.then_some(raw),
                },
            )
        })
        .await
    }

    fn decode_strict_main(raw: &str, control_only: bool) -> io::Result<Session> {
        if control_only {
            serde_json::from_str::<SessionControlPlane>(raw).map(|value| value.session)
        } else {
            serde_json::from_str::<Session>(raw)
        }
        .map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid source session.json: {error}"),
            )
        })
    }

    async fn finish_strict_view(
        &self,
        abs_dir: &Path,
        id: &str,
        expected_kind: SessionKind,
        expected_root_id: &str,
        mut main: Session,
        source: StrictRuntimeSource<'_>,
    ) -> io::Result<Option<Session>> {
        let canonical_legacy_root = expected_kind == SessionKind::Root
            && expected_root_id == id
            && main.root_session_id.is_empty();
        if main.id != id
            || main.kind != expected_kind
            || (!canonical_legacy_root && main.root_session_id != expected_root_id)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "session identity does not match its expected canonical path",
            ));
        }
        // `root_session_id` predates some on-disk root sessions and therefore
        // deserializes to an empty string through serde(default). Only a root
        // found at its own canonical root path may use that legacy encoding;
        // normalize it before comparing/overlaying the runtime sidecar.
        if canonical_legacy_root {
            main.root_session_id = id.to_string();
        }
        if !self.session_lifetime_is_live(&main).await? {
            return Ok(None);
        }
        let runtime_path = abs_dir.join(RUNTIME_SIDECAR_FILE);
        let (control_source, runtime) = match source {
            StrictRuntimeSource::Disk { control_main } => {
                (control_main, fs::read(&runtime_path).await)
            }
            StrictRuntimeSource::VerifiedChild(raw) => (None, Ok(raw)),
        };
        let sidecar = match runtime {
            // Project the exact generation whose messages were validated.
            // A concurrent append must not mix newer controls with older rows.
            Ok(raw) if joint_runtime::linked(&raw) => Some(joint_runtime::project(&main, &raw)?),
            Ok(raw) => {
                let raw = std::str::from_utf8(&raw).map_err(io::Error::other)?;
                let mut sidecar = if control_source.is_some() {
                    serde_json::from_str::<SessionControlPlane>(raw).map(|value| value.session)
                } else {
                    serde_json::from_str::<Session>(raw)
                }
                .map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid source runtime.json: {error}"),
                    )
                })?;
                if expected_kind == SessionKind::Root
                    && expected_root_id == id
                    && sidecar.root_session_id.is_empty()
                {
                    sidecar.root_session_id = id.to_string();
                }
                if sidecar.id != id
                    || sidecar.kind != main.kind
                    || sidecar.root_session_id != main.root_session_id
                    || sidecar.parent_session_id != main.parent_session_id
                    || sidecar.parent_created_at != main.parent_created_at
                    || sidecar.spawn_depth != main.spawn_depth
                    || sidecar.created_at != main.created_at
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "source runtime sidecar identity does not match session.json",
                    ));
                }
                Some(sidecar)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        supervisor::validate_overlay(&main, sidecar.as_ref())?;
        self.validate_root_tool_authority_overlay(id, &main, sidecar.as_ref())
            .await?;
        if sidecar
            .as_ref()
            .is_some_and(|side| !resident_idle_assignment::views_match(&main, side))
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "resident assignment changed during read",
            ));
        }
        if let Some(raw) = control_source.filter(|_| {
            sidecar.as_ref().is_some_and(|side| {
                crate::session_merge::main_may_have_uncommitted_response_control(&main, side)
            })
        }) {
            let transcript: Session = serde_json::from_str(raw)?;
            main.messages = transcript.messages;
        }
        let mut session = overlay_runtime_sidecar(main, sidecar);
        session_metadata::overlay(abs_dir, &mut session).await?;
        if control_source.is_some() {
            session.messages.clear();
        }
        session.clear_stale_root_token_budget();
        Ok(Some(session))
    }

    async fn directory_has_regular_files(path: &Path) -> io::Result<bool> {
        let mut entries = match fs::read_dir(path).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_file() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn copy_source_identity_from_rel(
        source_id: &str,
        source_rel: &str,
    ) -> io::Result<(SessionKind, String)> {
        let parts = source_rel.split('/').collect::<Vec<_>>();
        match parts.as_slice() {
            ["sessions", id] if *id == source_id => Ok((SessionKind::Root, source_id.to_string())),
            ["sessions", root_id, "children", id] if *id == source_id => {
                validate_session_id(root_id)?;
                Ok((SessionKind::Child, (*root_id).to_string()))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "source session index path is not canonical",
            )),
        }
    }

    pub fn search_index(&self) -> &SessionSearchIndex {
        &self.search_index
    }

    /// Wait until every search-index mutation accepted before this observation
    /// has completed or exhausted its bounded retries. Durable session reads do
    /// not require this; it exists for callers that require search read-after-write.
    pub async fn flush_search_index(&self) {
        self.search_index_queue.flush().await;
    }

    /// Read the durable source revision paired with a Session's derived search
    /// snapshot. Callers compare this marker with the revision stored in SQLite
    /// after a queue flush; absence or mismatch means search completeness is
    /// unknown and must fail over to canonical Session data.
    pub async fn search_source_revision(&self, session_id: &str) -> io::Result<Option<String>> {
        let Some(session_json) = self.session_json_path(session_id).await? else {
            return Ok(None);
        };
        let session_dir = session_json.parent().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "session path has no parent")
        })?;
        match fs::read_to_string(session_dir.join(SEARCH_INDEX_REVISION_FILE)).await {
            Ok(revision) => {
                let revision = revision.trim();
                if revision.is_empty() {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "empty search-index revision marker",
                    ))
                } else {
                    Ok(Some(revision.to_string()))
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn persistence_metrics(&self) -> SessionPersistenceMetricsSnapshot {
        self.persistence_metrics.snapshot(
            self.search_index_queue.pending_len(),
            self.search_index_queue.in_flight.load(Ordering::Relaxed),
        )
    }

    pub fn record_session_create_latency(&self, duration: Duration) {
        self.persistence_metrics.record_create_latency(duration);
    }

    /// Publish a tiny, atomic revision marker after `session.json` is visible.
    /// The FTS worker checks this marker while holding SQLite's write
    /// transaction, so a delayed upsert cannot resurrect a deleted session or
    /// overwrite a later full save. Directory durability is not required for
    /// the marker: startup rebuild publishes a fresh revision after a crash.
    async fn publish_search_revision(&self, abs_dir: &Path) -> io::Result<(PathBuf, String)> {
        let revision_path = abs_dir.join(SEARCH_INDEX_REVISION_FILE);
        let revision = Uuid::new_v4().to_string();
        let tmp = revision_path.with_extension(format!("tmp.{}", Uuid::new_v4()));
        if let Err(error) = fs::write(&tmp, revision.as_bytes()).await {
            let _ = fs::remove_file(&tmp).await;
            return Err(error);
        }
        if let Err(error) = atomic_rename(&tmp, &revision_path).await {
            let _ = fs::remove_file(&tmp).await;
            return Err(error);
        }
        Ok((revision_path, revision))
    }

    async fn acquire_session_write_lock(
        &self,
        session_id: &str,
        kind: SaveKind,
    ) -> io::Result<SessionWriteGuard> {
        self.acquire_session_lock(session_id, Some(kind), SessionLockWait::Wait)
            .await
    }

    async fn acquire_session_maintenance_lock(
        &self,
        session_id: &str,
    ) -> io::Result<SessionWriteGuard> {
        self.acquire_session_lock(session_id, None, SessionLockWait::Wait)
            .await
    }

    async fn acquire_session_maintenance_locks(
        &self,
        mut ids: Vec<&str>,
    ) -> io::Result<Vec<SessionWriteGuard>> {
        ids.sort_unstable();
        ids.dedup();
        let mut guards = Vec::with_capacity(ids.len());
        for id in ids {
            guards.push(self.acquire_session_maintenance_lock(id).await?);
        }
        Ok(guards)
    }

    async fn try_acquire_session_maintenance_lock(
        &self,
        session_id: &str,
    ) -> io::Result<SessionWriteGuard> {
        self.acquire_session_lock(session_id, None, SessionLockWait::Try)
            .await
    }

    async fn acquire_actor_tree_write_guard(
        &self,
        root_id: &str,
    ) -> io::Result<ActorTreeWriteGuard> {
        self.acquire_actor_tree_write_guard_with_wait(root_id, SessionLockWait::Wait)
            .await
    }

    async fn acquire_actor_tree_write_guard_with_wait(
        &self,
        root_id: &str,
        wait: SessionLockWait,
    ) -> io::Result<ActorTreeWriteGuard> {
        validate_session_id(root_id)?;
        let mut hash = Sha256::new();
        hash.update(root_id.as_bytes());
        let directory = self.bamboo_home_dir.join(ACTOR_TREE_LOCK_DIR);
        fs::create_dir_all(&directory).await?;
        let path = directory.join(format!("{:x}.lock", hash.finalize()));
        let file = tokio::task::spawn_blocking(move || {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            wait.lock_exclusive(&file)?;
            Ok::<_, io::Error>(file)
        })
        .await
        .map_err(|error| other_io_error(format!("join Actor tree lock task: {error}")))??;
        Ok(ActorTreeWriteGuard { file })
    }

    async fn canonical_actor_tree_root(&self, root_id: &str) -> io::Result<Session> {
        let root = self
            .load_session_from_dir_strict(
                &self.sessions_dir.join(root_id),
                root_id,
                SessionKind::Root,
                root_id,
            )
            .await?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Actor tree Root is missing"))?;
        if !self.session_lifetime_is_live(&root).await? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "Actor tree Root was revoked",
            ));
        }
        Ok(root)
    }

    /// An isolated worker cache stores the host's canonical Child without a
    /// local Root. Such a cache has no public Actor tree or cursor to advance.
    /// Only the bare `children/` layout qualifies: any Root file, index entry,
    /// or revocation evidence means a Host Root is missing or damaged instead.
    async fn actor_tree_root_for_child_write(&self, root_id: &str) -> io::Result<Option<Session>> {
        match self.canonical_actor_tree_root(root_id).await {
            Ok(root) => return Ok(Some(root)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        if self.get_index_entry(root_id).await.is_some()
            || self.root_revocation(root_id).await?.is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "Actor tree Root is missing",
            ));
        }
        let directory = self.sessions_dir.join(root_id);
        let metadata = fs::symlink_metadata(&directory).await?;
        if !metadata.file_type().is_dir() {
            return Err(other_io_error(
                "Actor tree Root path is not a real directory",
            ));
        }
        let mut entries = fs::read_dir(&directory).await?;
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_name() != "children" || !entry.file_type().await?.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "Actor tree Root is missing",
                ));
            }
        }
        Ok(None)
    }

    /// Compare only the default Root runtime availability class, using the
    /// already serialized candidate length and the old regular source's stat.
    /// Callers retain the exact writer; no private body is read or serialized a
    /// second time, and same-class private size changes remain non-events.
    async fn actor_tree_runtime_availability_changed(
        &self,
        session: &Session,
        directory: &Path,
        candidate_bytes: usize,
    ) -> io::Result<bool> {
        if session.kind != SessionKind::Root {
            return Ok(false);
        }
        let previous = match fs::symlink_metadata(directory.join(RUNTIME_SIDECAR_FILE)).await {
            Ok(metadata) if metadata.file_type().is_file() => metadata.len(),
            Ok(_) => {
                return Err(other_io_error(
                    "Root runtime availability source is not regular",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let cap = bamboo_domain::ActorSnapshotLimits::default().file_bytes as u64;
        Ok((previous > cap) != (candidate_bytes as u64 > cap))
    }

    async fn notify_runtime_availability_change(
        &self,
        session: &Session,
        directory: &Path,
        candidate_bytes: usize,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        if self
            .actor_tree_runtime_availability_changed(session, directory, candidate_bytes)
            .await?
        {
            let tree = self.acquire_actor_tree_write_guard(&session.id).await?;
            guards.hold_tree(tree);
            self.bump_actor_tree_revision_with_default_writer(session, guards)
                .await?;
        }
        Ok(())
    }

    /// Caller holds lifecycle, Task, exact Session and Root tree locks, in that
    /// order. This publication precedes every public tree write, so an
    /// interrupted operation creates at most an unnecessary gap.
    async fn bump_actor_tree_revision(&self, root: &Session) -> io::Result<()> {
        let (path, bytes) = self.prepare_actor_tree_revision(root).await?;
        durable_atomic_write(&path, &bytes).await
    }

    async fn bump_actor_tree_revision_with_default_writer(
        &self,
        root: &Session,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        let (path, bytes) = self.prepare_actor_tree_revision(root).await?;
        self.write_default_bytes(&path, bytes, guards).await
    }

    async fn prepare_actor_tree_revision(&self, root: &Session) -> io::Result<(PathBuf, Vec<u8>)> {
        if root.kind != SessionKind::Root
            || (!root.root_session_id.is_empty() && root.id != root.root_session_id)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Actor tree revision requires canonical Root identity",
            ));
        }
        let path = self
            .sessions_dir
            .join(&root.id)
            .join(ACTOR_TREE_REVISION_FILE);
        let mut marker = match fs::symlink_metadata(&path).await {
            Ok(metadata) if metadata.file_type().is_file() => {
                let bytes = fs::read(&path).await?;
                if bytes.len() > 4096 {
                    return Err(other_io_error("Actor tree revision marker is oversized"));
                }
                let marker: ActorTreeRevision = serde_json::from_slice(&bytes)
                    .map_err(|_| other_io_error("Actor tree revision marker is invalid"))?;
                if marker.version != 1
                    || marker.root_id != root.id
                    || marker.root_created_at != root.created_at
                    || marker.revision == 0
                    || marker.revision > MAX_ACTOR_TREE_REVISION
                {
                    return Err(other_io_error("Actor tree revision identity mismatch"));
                }
                marker
            }
            Ok(_) => return Err(other_io_error("Actor tree revision marker is not regular")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => ActorTreeRevision::new(root),
            Err(error) => return Err(error),
        };
        if path.exists() {
            marker.revision = marker
                .revision
                .checked_add(1)
                .filter(|revision| *revision <= MAX_ACTOR_TREE_REVISION)
                .ok_or_else(|| other_io_error("Actor tree revision exhausted"))?;
        }
        marker.project_id = normalized_project_id(root);
        let bytes = serde_json::to_vec(&marker).map_err(io::Error::other)?;
        Ok((path, bytes))
    }

    /// For a Root that is still invisible in a staging directory. The marker
    /// and both Session files become visible together at directory rename.
    async fn stage_actor_tree_revision(directory: &Path, root: &Session) -> io::Result<()> {
        let marker = ActorTreeRevision::new(root);
        let bytes = serde_json::to_vec(&marker).map_err(io::Error::other)?;
        durable_atomic_write(&directory.join(ACTOR_TREE_REVISION_FILE), &bytes).await
    }

    async fn open_session_write_lock_file_at(
        path: PathBuf,
        wait: SessionLockWait,
    ) -> io::Result<std::fs::File> {
        tokio::task::spawn_blocking(move || {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            wait.lock_exclusive(&file)?;
            Ok(file)
        })
        .await
        .map_err(|error| other_io_error(format!("join session write-lock task: {error}")))?
    }

    async fn open_session_write_lock_file(
        &self,
        session_id: &str,
        wait: SessionLockWait,
    ) -> io::Result<std::fs::File> {
        let path = self.session_write_lock_path(session_id);
        match Self::open_session_write_lock_file_at(path.clone(), wait).await {
            Ok(file) => Ok(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.ensure_session_write_lock_dir().await?;
                Self::open_session_write_lock_file_at(path, wait).await
            }
            Err(error) => Err(error),
        }
    }

    async fn acquire_session_lock(
        &self,
        session_id: &str,
        kind: Option<SaveKind>,
        wait: SessionLockWait,
    ) -> io::Result<SessionWriteGuard> {
        validate_session_id(session_id)?;
        let waiting = kind.map(|_| {
            self.persistence_metrics
                .waiting_saves
                .fetch_add(1, Ordering::Relaxed);
            WaitingSaveCounter {
                metrics: self.persistence_metrics.clone(),
            }
        });
        let started = Instant::now();
        let lock = self
            .session_write_locks
            .entry(session_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        // Arm cleanup before either the process-local or cross-process wait.
        let mut session_guard = SessionWriteGuard {
            guard: None,
            file: None,
            locks: self.session_write_locks.clone(),
            session_id: session_id.to_string(),
            kind: None,
            acquired: Instant::now(),
            metrics: self.persistence_metrics.clone(),
        };
        session_guard.guard = Some(match wait {
            SessionLockWait::Wait => lock.lock_owned().await,
            SessionLockWait::Try => lock.try_lock_owned().map_err(|_| {
                io::Error::new(io::ErrorKind::WouldBlock, "Session proof I/O is busy")
            })?,
        });
        let file = self.open_session_write_lock_file(session_id, wait).await?;
        session_guard.file = Some(file);
        drop(waiting);
        if let Some(kind) = kind {
            self.persistence_metrics
                .active_saves
                .fetch_add(1, Ordering::Relaxed);
            let waited = started.elapsed();
            self.persistence_metrics.record_lock_wait(kind, waited);
            tracing::debug!(
                target: "bamboo.session_persistence",
                session_id,
                save_type = kind.as_str(),
                phase = "session_lock_acquired",
                lock_wait_ms = waited.as_millis() as u64,
                waiting_saves = self.persistence_metrics.waiting_saves.load(Ordering::Relaxed),
                "session persistence lock acquired"
            );
            session_guard.kind = Some(kind);
            session_guard.acquired = Instant::now();
        }
        Ok(session_guard)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn pause_full_save_before_filesystem_commit_for_test(
        &self,
        session_id: &str,
    ) -> (Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>) {
        self.pause_full_save_at_main_for_test(session_id, false)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn pause_full_save_at_main_for_test(
        &self,
        session_id: &str,
        after_main: bool,
    ) -> (Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>) {
        let reached = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Barrier::new(2));
        *self.full_save_pause.lock().expect("full save pause lock") = Some(FullSavePause {
            session_id: session_id.to_string(),
            after_main,
            reached: reached.clone(),
            release: release.clone(),
        });
        (reached, release)
    }

    #[cfg(any(test, feature = "test-utils"))]
    async fn maybe_pause_full_save_at_main(&self, session_id: &str, after_main: bool) {
        let pause = {
            let mut configured = self.full_save_pause.lock().expect("full save pause lock");
            if configured.as_ref().is_some_and(|pause| {
                pause.session_id == session_id && pause.after_main == after_main
            }) {
                configured.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.reached.wait().await;
            pause.release.wait().await;
        }
    }

    /// Interrupt the next full save for a test-owned Session at the Main boundary.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn interrupt_full_save_at_main_for_test(&self, session_id: &str, after_main: bool) {
        *self.full_save_fault.lock().unwrap() = Some((session_id.into(), after_main));
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn interrupt_response_publication_for_test(&self, session_id: &str) {
        *self.full_response_publication_fault.lock().unwrap() = Some(session_id.into());
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn interrupt_once_handoff_claim_for_test(&self, session_id: &str) {
        *self.once_handoff_claim_fault.lock().unwrap() = Some(session_id.into());
    }

    #[cfg(feature = "test-utils")]
    fn check_response_publication_fault(&self, session_id: &str) -> io::Result<()> {
        let mut fault = self.full_response_publication_fault.lock().unwrap();
        if fault.as_deref() == Some(session_id) {
            fault.take();
            return Err(io::Error::other(
                "injected response publication interruption",
            ));
        }
        Ok(())
    }

    #[cfg(feature = "test-utils")]
    fn check_full_save_fault(&self, session_id: &str, after_main: bool) -> io::Result<()> {
        let mut fault = self.full_save_fault.lock().unwrap();
        if fault
            .as_ref()
            .is_some_and(|(id, after)| id == session_id && *after == after_main)
        {
            *fault = None;
            return Err(io::Error::other("injected full save interruption at Main"));
        }
        Ok(())
    }

    pub fn bamboo_home_dir(&self) -> &Path {
        &self.bamboo_home_dir
    }

    pub(crate) async fn lock_root_chat_mode(
        &self,
        session_id: &str,
        mode: &bamboo_domain::RootChatModePrecondition,
        retry: Option<&bamboo_domain::TaskRequestGuard>,
    ) -> io::Result<Option<Arc<DefaultWriterPhysicalGuards>>> {
        validate_session_id(session_id)?;
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self.acquire_session_maintenance_lock(session_id).await?;
        let guards = DefaultWriterGuards::shared(lifecycle, task, writer);
        let current = self.load_root_authority_unchecked(session_id).await?;
        if let Some(retry) = retry {
            let retry = retry.clone();
            // A different Host may have claimed a still-idle Root during
            // review. The same writer excludes new claims through publication.
            let directory = self.sessions_dir.join(session_id);
            let idle = Self::default_writer_job(&guards, move || {
                Ok(
                    scoped_transport_expiry::ScopedTransportCensus::read(&directory)?.is_some_and(
                        |census| !census.has_live_activation() && retry.matches(&census.session),
                    ),
                )
            })
            .await?;
            if !idle {
                return Ok(None);
            }
        }
        Ok(current
            .filter(|current| mode.matches_session(current))
            .map(|_| guards.physical.clone()))
    }

    async fn open_session_lifecycle_file(&self, exclusive: bool) -> io::Result<std::fs::File> {
        let path = self.bamboo_home_dir.join(SESSION_LIFECYCLE_LOCK_FILE);
        tokio::task::spawn_blocking(move || {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)?;
            if exclusive {
                #[cfg(test)]
                session_version_migration_tests::lifecycle_attempted(&path);
                FileExt::lock_exclusive(&file)?;
            } else {
                FileExt::lock_shared(&file)?;
            }
            Ok(file)
        })
        .await
        .map_err(|error| other_io_error(format!("join session lifecycle lock task: {error}")))?
    }

    async fn open_runtime_task_transaction_file(
        &self,
        exclusive: bool,
    ) -> io::Result<std::fs::File> {
        let path = self
            .bamboo_home_dir
            .join(RUNTIME_TASK_TRANSACTION_LOCK_FILE);
        let open = |path: PathBuf| async move {
            tokio::task::spawn_blocking(move || {
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&path)?;
                if exclusive {
                    FileExt::lock_exclusive(&file)?;
                } else {
                    FileExt::lock_shared(&file)?;
                }
                Ok::<_, io::Error>(file)
            })
            .await
            .map_err(|error| other_io_error(format!("join runtime Task lock task: {error}")))?
        };

        match open(path.clone()).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Keep the existing save-session recovery contract when an
                // embedding removes an otherwise idle Bamboo home between
                // construction and first use. The normal hot path performs no
                // mkdir; only a missing lock-file parent takes this retry.
                fs::create_dir_all(&self.bamboo_home_dir).await?;
                open(path).await
            }
            result => result,
        }
    }

    pub(crate) async fn lock_session_lifecycle_shared(
        &self,
    ) -> io::Result<SessionLifecycleReadGuard> {
        let process = self.session_lifecycle_lock.clone().read_owned().await;
        let file = self.open_session_lifecycle_file(false).await?;
        Ok(SessionLifecycleReadGuard {
            _process: process,
            file,
        })
    }

    /// Validate both observations under the locks held through Inbox commit.
    /// Private canonical reads avoid reentering Task or Session locks.
    pub(crate) async fn lock_peer_delivery(
        &self,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
        reply_to: Option<&SessionMessageEnvelope>,
    ) -> io::Result<PeerDeliveryGuard> {
        let denied = || other_io_error("peer Session identity or tree changed");
        if source.actor_id == target.actor_id
            || source.root_actor_id != target.root_actor_id
            || source.project_id != target.project_id
        {
            return Err(denied());
        }
        for id in [&source.actor_id, &target.actor_id, &source.root_actor_id] {
            validate_session_id(id)?;
        }
        // A same-tree reply may reference a message delivered via another
        // channel. Receiving one never bypasses a Host grant or revocation.
        let reply_scope = if reply_to.is_some() {
            Some(
                self.host_scope_registry
                    .retain_never_installed(&source.actor_id)
                    .await?,
            )
        } else {
            None
        };
        let matches = |current: &bamboo_domain::ActorSession,
                       expected: &bamboo_domain::ActorSession| {
            current.schema_version == expected.schema_version
                && current.actor_id == expected.actor_id
                && current.session_created_at == expected.session_created_at
                && current.parent_actor_id == expected.parent_actor_id
                && current.root_actor_id == expected.root_actor_id
                && current.spawn_depth == expected.spawn_depth
                && current.project_id == expected.project_id
        };
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let mut ids = vec![(0, source.root_actor_id.as_str())];
        for expected in [source, target] {
            let current = self
                .peer_delivery_actor(&expected.actor_id, &expected.root_actor_id)
                .await?;
            if !matches(&current, expected) {
                return Err(denied());
            }
            ids.push((current.spawn_depth, expected.actor_id.as_str()));
        }
        // ParentQuestion also locks ancestor before child. Canonical depths
        // prevent forged observations from selecting a conflicting order.
        ids.sort_unstable();
        ids.dedup();
        let mut sessions = Vec::with_capacity(ids.len());
        for (_, id) in ids {
            sessions.push(self.acquire_session_maintenance_lock(id).await?);
        }
        // Writers take the same tree lock after their Session lock. It freezes
        // ancestor context without acquiring ancestor Session locks out of order.
        let tree = self
            .acquire_actor_tree_write_guard(&source.root_actor_id)
            .await?;
        let mut guard = PeerDeliveryGuard {
            inbox_dir: self
                .abs_path_from_rel(&if target.actor_id == target.root_actor_id {
                    Self::root_rel_path(&target.actor_id)
                } else {
                    Self::child_rel_path(&target.root_actor_id, &target.actor_id)
                })
                .join("inbox"),
            child_steering_admission_matches: None,
            ticket_bound: false,
            tree: Some(tree),
            sessions,
            _task: task,
            _lifecycle: lifecycle,
            _reply_scope: reply_scope,
        };
        for expected in [source, target] {
            let mut current = {
                let session = self
                    .peer_delivery_session(&expected.actor_id, &expected.root_actor_id)
                    .await?;
                // A Child may observe its parent before the owner binds a
                // Ticket. Use the target read protected through Inbox commit.
                if expected.actor_id == target.actor_id {
                    if reply_to.is_some_and(|proof| {
                        session
                            .conversation_reset
                            .as_ref()
                            .and_then(|reset| reset.receipts.last())
                            .is_some_and(|receipt| proof.created_at <= receipt.reset_at)
                    }) {
                        return Err(denied());
                    }
                    guard.ticket_bound = session
                        .metadata
                        .contains_key(bamboo_domain::session::inbox::TICKET_DISPATCH_KEY);
                }
                bamboo_domain::ActorSession::from_session(&session)
                    .map_err(|error| other_io_error(error.to_string()))?
            };
            if !matches(&current, expected) {
                return Err(denied());
            }
            let mut seen = HashSet::from([current.actor_id.clone()]);
            while let Some(parent_id) = &current.parent_actor_id {
                if !seen.insert(parent_id.clone()) || seen.len() > 5000 {
                    return Err(denied());
                }
                let parent = self
                    .peer_delivery_actor(parent_id, &expected.root_actor_id)
                    .await?;
                // Preserve the existing owned-tree reader's legacy semantics:
                // no new parent_created_at or Actor-ledger prerequisite.
                if parent.project_id != expected.project_id
                    || parent.spawn_depth.checked_add(1) != Some(current.spawn_depth)
                    || parent.session_created_at > current.session_created_at
                {
                    return Err(denied());
                }
                current = parent;
            }
            if current.actor_id != expected.root_actor_id
                || current.spawn_depth != 0
                || seen.len() != expected.spawn_depth as usize + 1
            {
                return Err(denied());
            }
        }
        if let Some(proof) = reply_to {
            self.check_peer_reply_proof(&source.actor_id, &source.root_actor_id, proof)
                .await?;
        }
        Ok(guard)
    }

    async fn check_peer_reply_proof(
        &self,
        source: &str,
        root: &str,
        proof: &bamboo_domain::SessionMessageEnvelope,
    ) -> io::Result<()> {
        // Use a private canonical read while the source Session writer and
        // lifecycle locks are retained. Reentering the public loader could
        // deadlock behind a queued lifecycle writer. The same guard keeps
        // this received proof present through the physical Inbox commit.
        let current = self.peer_delivery_session(source, root).await?;
        if !current
            .messages
            .iter()
            .any(|message| is_matching_session_message(message, proof))
        {
            return Err(other_io_error("peer reply proof changed before admission"));
        }
        Ok(())
    }

    pub(crate) async fn lock_child_steering_delivery(
        &self,
        parent: &bamboo_domain::ActorSession,
        child: &bamboo_domain::ActorSession,
        record: &bamboo_domain::ChildSteeringRecord,
    ) -> io::Result<PeerDeliveryGuard> {
        let mut guard = self.lock_peer_delivery(parent, child, None).await?;
        let current_parent = self
            .peer_delivery_control_session(&parent.actor_id, &parent.root_actor_id)
            .await?;
        let current_child = self
            .peer_delivery_control_session(&child.actor_id, &child.root_actor_id)
            .await?;
        if !record.key.matches_sessions(&current_parent, &current_child) {
            return Err(other_io_error("Child steering delivery lifetime changed"));
        }
        let stopped = current_child
            .last_run_status()
            .as_deref()
            .is_some_and(|status| {
                matches!(
                    status,
                    "completed" | "error" | "timeout" | "cancelled" | "skipped"
                )
            });
        guard.child_steering_admission_matches = Some(
            current_child.child_launch_generation() == record.predecessor_generation
                && stopped
                && self
                    .steering_actor_still_stopped(&current_child, record)
                    .await
                    .unwrap_or(false),
        );
        Ok(guard)
    }

    async fn peer_delivery_actor(
        &self,
        id: &str,
        root_id: &str,
    ) -> io::Result<bamboo_domain::ActorSession> {
        let session = self.peer_delivery_session(id, root_id).await?;
        bamboo_domain::ActorSession::from_session(&session)
            .map_err(|error| other_io_error(error.to_string()))
    }

    async fn peer_delivery_control_session(&self, id: &str, root_id: &str) -> io::Result<Session> {
        self.peer_delivery_session_view(id, root_id, true).await
    }

    async fn peer_delivery_session(&self, id: &str, root_id: &str) -> io::Result<Session> {
        self.peer_delivery_session_view(id, root_id, false).await
    }

    async fn peer_delivery_session_view(
        &self,
        id: &str,
        root_id: &str,
        control_only: bool,
    ) -> io::Result<Session> {
        let kind = if id == root_id {
            SessionKind::Root
        } else {
            SessionKind::Child
        };
        let rel = if kind == SessionKind::Root {
            Self::root_rel_path(id)
        } else {
            Self::child_rel_path(root_id, id)
        };
        let directory = self.abs_path_from_rel(&rel);
        let Some(session) = self
            .load_session_from_dir_strict_view(&directory, id, kind, root_id, control_only)
            .await?
        else {
            let message = "peer Session no longer exists";
            if fs::symlink_metadata(&directory)
                .await
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
            {
                return Err(io::Error::new(io::ErrorKind::NotFound, message));
            }
            return Err(other_io_error(message));
        };
        if session
            .runtime_metadata
            .as_ref()
            .and_then(|m| m.project_id.as_ref())
            .zip(session.metadata.get("project_id"))
            .is_some_and(|(typed, legacy)| typed != legacy)
        {
            return Err(other_io_error("peer Session Project mirror changed"));
        }
        Ok(session)
    }

    async fn lock_session_lifecycle_exclusive(&self) -> io::Result<SessionLifecycleWriteGuard> {
        let process = self.session_lifecycle_lock.clone().write_owned().await;
        let file = self.open_session_lifecycle_file(true).await?;
        Ok(SessionLifecycleWriteGuard {
            _lease: Arc::new(SessionLifecycleWriteLease {
                _process: process,
                file,
            }),
        })
    }

    async fn lock_runtime_task_transaction_shared(
        &self,
    ) -> io::Result<RuntimeTaskTransactionReadGuard> {
        let process = self
            .runtime_task_transaction_gate
            .clone()
            .read_owned()
            .await;
        let file = self.open_runtime_task_transaction_file(false).await?;
        Ok(RuntimeTaskTransactionReadGuard {
            _process: process,
            file,
        })
    }

    async fn lock_runtime_task_transaction_exclusive(
        &self,
    ) -> io::Result<RuntimeTaskTransactionWriteGuard> {
        let process = self
            .runtime_task_transaction_gate
            .clone()
            .write_owned()
            .await;
        let file = self.open_runtime_task_transaction_file(true).await?;
        Ok(RuntimeTaskTransactionWriteGuard {
            _lease: Arc::new(RuntimeTaskTransactionWriteLease {
                _process: process,
                file,
            }),
        })
    }

    pub fn index_path(&self) -> &Path {
        &self.index_path
    }

    pub async fn rebuild_search_index(&self) -> io::Result<()> {
        let session_ids = {
            let index = self.index.read().await;
            index.sessions.keys().cloned().collect::<Vec<_>>()
        };
        for session_id in session_ids {
            // Use the same lock order as foreground saves. Serializing the
            // load+enqueue pair with that session's durable commit prevents a
            // background rebuild snapshot from being assigned a later queue
            // generation than a newer foreground save.
            let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
            let _session_write = self.acquire_session_maintenance_lock(&session_id).await?;
            // The runtime sidecar holds the newest timestamp. Most archives
            // are older than the search window and need no history decode on
            // startup. Retain the full-load fallback for legacy/missing sides.
            if self
                .get_index_entry(&session_id)
                .await
                .is_some_and(|entry| !should_index_session(entry.updated_at))
                && self
                    .read_runtime_sidecar(&session_id)
                    .await?
                    .is_some_and(|side| !should_index_session(side.updated_at))
            {
                continue;
            }
            if let Some(session) = self.load_session_unlocked(&session_id).await? {
                if !should_index_session(session.updated_at) {
                    continue;
                }
                let Some(session_path) = self.session_json_path(&session_id).await? else {
                    continue;
                };
                let abs_dir = session_path.parent().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "session path has no parent")
                })?;
                let (revision_path, revision) = self.publish_search_revision(abs_dir).await?;
                self.search_index_queue
                    .enqueue_upsert(&session, revision_path, revision);
            }
        }
        self.flush_search_index().await;
        Ok(())
    }

    pub fn sessions_root_dir(&self) -> &Path {
        &self.sessions_dir
    }

    fn root_rel_path(session_id: &str) -> String {
        format!("sessions/{session_id}")
    }

    fn child_rel_path(root_id: &str, child_id: &str) -> String {
        format!("sessions/{root_id}/children/{child_id}")
    }

    fn abs_path_from_rel(&self, rel: &str) -> PathBuf {
        self.bamboo_home_dir.join(rel)
    }

    /// Flush the compatibility snapshot at a controlled boundary.
    pub async fn export_session_index(&self) -> io::Result<()> {
        self.refresh_session_list_snapshot().await?;
        self.session_list_index.export_now().await
    }

    #[cfg(test)]
    async fn fixture_legacy_index(&self) -> io::Result<()> {
        self.export_session_index().await?;
        self.session_list_index
            .test_sql(
                "BEGIN IMMEDIATE; DELETE FROM index_entries; DELETE FROM index_metadata; COMMIT;",
            )
            .await
    }

    /// Inject a transaction failure at the final session list publication boundary.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn fail_index_publication(&self, enabled: bool) -> io::Result<()> {
        self.session_list_index
            .test_sql(if enabled {
                "CREATE TRIGGER fail_index_publication BEFORE UPDATE OF generation ON index_metadata
             BEGIN SELECT RAISE(ABORT, 'injected index publication failure'); END;"
            } else {
                "DROP TRIGGER fail_index_publication;"
            })
            .await
    }

    async fn update_index<T: Send + 'static>(
        &self,
        edit: impl FnOnce(&mut SessionsIndex) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let write = self.session_list_index.edit(edit).await?;
        Ok(self.record_index_write(write))
    }

    async fn update_index_entry<T: Send + 'static>(
        &self,
        id: &str,
        guards: Option<Arc<dyn Send + Sync>>,
        edit: impl FnOnce(&mut Option<SessionIndexEntry>) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let write = self
            .session_list_index
            .edit_entry(id.to_owned(), guards, edit)
            .await?;
        Ok(self.record_index_write(write))
    }

    #[cfg(feature = "test-utils")]
    pub async fn edit_session_index_for_test(
        &self,
        id: &str,
        edit: impl FnOnce(&mut Option<SessionIndexEntry>) + Send + 'static,
    ) -> io::Result<()> {
        self.update_index_entry(id, None, move |row| {
            edit(row);
            Ok(())
        })
        .await
    }

    fn record_index_write<T>(&self, write: IndexWrite<T>) -> T {
        self.persistence_metrics.record_index_lock_wait(write.wait);
        self.persistence_metrics.record_index_lock_hold(write.hold);
        tracing::debug!(
            target: "bamboo.session_persistence",
            phase = "index_published",
            index_lock_wait_ms = write.wait.as_millis() as u64,
            index_lock_hold_ms = write.hold.as_millis() as u64,
            outcome = "ok",
            "session index mutation completed"
        );
        write.result
    }

    pub async fn list_index_entries(&self) -> Vec<SessionIndexEntry> {
        self.refresh_index_for_read().await;
        self.snapshot_index_entries(false).await
    }

    /// Count direct running children and all descendants rooted at this ID.
    /// Both counts use the same refreshed index snapshot.
    pub async fn session_child_counts(
        &self,
        session_id: &str,
        running_session_ids: &HashSet<String>,
    ) -> (u32, u32) {
        self.refresh_index_for_read().await;
        let index = self.index.read().await;
        let mut running_children = 0_usize;
        let mut descendants = 0_usize;
        for entry in index.sessions.values() {
            if entry.parent_session_id.as_deref() == Some(session_id)
                && running_session_ids.contains(&entry.id)
            {
                running_children += 1;
            }
            if entry.kind == SessionKind::Child && entry.root_session_id == session_id {
                descendants += 1;
            }
        }
        (running_children as u32, descendants as u32)
    }

    async fn refresh_index_for_read(&self) {
        if let Err(error) = self.refresh_session_list_snapshot().await {
            tracing::warn!(%error, "could not refresh the session list index");
        }
    }

    /// The published Session list, without waiting for the catalog database or
    /// filesystem. Local commits publish before returning. A serving Host
    /// refreshes changes from other stores in the background.
    pub async fn session_list_snapshot(&self) -> Vec<SessionIndexEntry> {
        self.snapshot_index_entries(true).await
    }

    /// Inspect published entries while the in-memory catalog is read-locked.
    /// The callback can filter and select rows before cloning the result.
    pub async fn with_published_session_entries<T>(
        &self,
        read: impl FnOnce(&mut dyn Iterator<Item = &SessionIndexEntry>) -> T,
    ) -> T {
        let index = self.index.read().await;
        let mut entries = index.entries(true);
        read(&mut entries)
    }

    async fn snapshot_index_entries(&self, projected_only: bool) -> Vec<SessionIndexEntry> {
        let mut items: Vec<_> = {
            let index = self.index.read().await;
            index.entries(projected_only).cloned().collect()
        };
        items.sort_by_key(|entry| std::cmp::Reverse(entry.updated_at));
        items
    }

    /// Read parent links for the requested Session IDs from the in-memory
    /// catalog. Callers can combine the links with their own live run snapshot.
    pub async fn session_parent_links<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a str>,
    ) -> Vec<(String, String)> {
        let index = self.index.read().await;
        ids.into_iter()
            .filter_map(|id| {
                let parent = index.sessions.get(id)?.parent_session_id.as_ref()?;
                Some((id.to_owned(), parent.clone()))
            })
            .collect()
    }

    /// Bring the durable catalog and changed Session projections into memory.
    /// Serialize refreshers so a foreground freshness read cannot overtake a
    /// background pass that has already taken the file notifications.
    pub async fn refresh_session_list_snapshot(&self) -> io::Result<()> {
        let _refresh = self.projection_refresh.lock().await;
        let mut locations: HashMap<_, _> = self
            .session_list_index
            .refresh()
            .await?
            .into_iter()
            .map(|entry| (entry.id.clone(), entry))
            .collect();
        let changed = self.projection_changes.take();
        if changed.rescan || !changed.paths.is_empty() {
            let index = self.index.read().await;
            if changed.rescan {
                locations.extend(index.sessions.clone());
            } else {
                for relative in changed.paths {
                    let Some(directory) = relative.parent() else {
                        continue;
                    };
                    let Some(id) = directory.file_name().and_then(|id| id.to_str()) else {
                        continue;
                    };
                    if let Some(entry) = index.sessions.get(id).filter(|entry| {
                        Path::new(&entry.rel_path).strip_prefix("sessions").ok() == Some(directory)
                    }) {
                        // A temporary file can have an old mtime when its
                        // rename commits. Coalesce by Session, and reload the
                        // affected directory for every observed replacement.
                        locations
                            .entry(entry.id.clone())
                            .or_insert_with(|| entry.clone());
                    }
                }
            }
        }
        self.hydrate_index_projections(locations.into_values().collect())
            .await;
        Ok(())
    }

    async fn hydrate_index_projections(&self, locations: Vec<SessionIndexEntry>) {
        for location in locations {
            let observed_at = SystemTime::now();
            self.hydrate_index_projection(&location, observed_at).await;
            self.session_list_index
                .finish_projection_attempt(&location, observed_at)
                .await;
        }
    }

    async fn hydrate_index_projection(
        &self,
        location: &SessionIndexEntry,
        observed_at: SystemTime,
    ) {
        if validate_session_id(&location.id).is_err() {
            return;
        }
        let expected = match location.kind {
            SessionKind::Root => Self::root_rel_path(&location.id),
            SessionKind::Child if validate_session_id(&location.root_session_id).is_ok() => {
                Self::child_rel_path(&location.root_session_id, &location.id)
            }
            SessionKind::Child => return,
        };
        if location.rel_path != expected {
            return;
        }
        let directory = self.abs_path_from_rel(&expected);
        if let Some((session, count)) = self.load_session_from_dir(&directory, &location.id).await {
            let mut entry = self
                .project_index_entry(&session, count, expected, None)
                .await;
            let keep_cached_hint = self.overlay_notification_hint(&session, &mut entry).await;
            let _ = self
                .session_list_index
                .publish_existing(entry, true, observed_at, keep_cached_hint)
                .await;
        }
    }

    /// Summarize the requested Projects from one snapshot of the Session index.
    pub async fn project_session_summaries<'a>(
        &self,
        project_ids: impl IntoIterator<Item = &'a ProjectId>,
    ) -> HashMap<String, ProjectSessionSummary> {
        let mut summaries: HashMap<_, _> = project_ids
            .into_iter()
            .map(|id| (id.as_str().to_owned(), ProjectSessionSummary::default()))
            .collect();
        if summaries.is_empty() {
            return summaries;
        }

        let index = self.index.read().await;
        for (project, summary) in &mut summaries {
            *summary = index.project_activity.summary(project);
        }
        summaries
    }

    pub async fn project_session_category_counts(
        &self,
        project_id: &ProjectId,
    ) -> BTreeMap<String, usize> {
        self.index
            .read()
            .await
            .project_categories
            .by_project
            .get(project_id.as_str())
            .cloned()
            .unwrap_or_default()
    }

    pub async fn recent_index_entries_matching(
        &self,
        limit: usize,
        matches: impl Fn(&SessionIndexEntry) -> bool,
    ) -> Vec<SessionIndexEntry> {
        let index = self.index.read().await;
        let mut items: Vec<_> = index
            .sessions
            .values()
            .filter(|entry| matches(entry))
            .collect();
        let newest = |left: &&SessionIndexEntry, right: &&SessionIndexEntry| {
            right
                .updated_at
                .cmp(&left.updated_at)
                .then_with(|| left.id.cmp(&right.id))
        };
        if items.len() > limit {
            items.select_nth_unstable_by(limit, newest);
            items.truncate(limit);
        }
        items.sort_unstable_by(newest);
        items.into_iter().cloned().collect()
    }

    pub async fn get_index_entry(&self, session_id: &str) -> Option<SessionIndexEntry> {
        let index = self.index.read().await;
        index.sessions.get(session_id).cloned()
    }

    pub(crate) async fn mark_material_notification_hint(
        &self,
        session_id: &str,
        created_at: DateTime<Utc>,
        receipt_id: &str,
    ) -> io::Result<()> {
        validate_session_id(session_id)?;
        if self.get_index_entry(session_id).await.is_none() {
            self.refresh_session_list_snapshot().await?;
        }
        let entry = self
            .get_index_entry(session_id)
            .await
            .filter(|entry| {
                entry.created_at == created_at
                    && entry.kind == SessionKind::Root
                    && entry.rel_path == Self::root_rel_path(session_id)
            })
            .ok_or_else(|| io::Error::other("material notification source index is unavailable"))?;
        // Both Inbox callers retain the target's canonical writer guards.
        let receipt_id = receipt_id.to_owned();
        session_metadata::NotificationHint {
            created_at,
            status: session_metadata::NotificationHintStatus::Pending {
                receipt_id: receipt_id.clone(),
            },
        }
        .write(&self.abs_path_from_rel(&entry.rel_path))
        .await?;
        self.session_list_index
            .edit_cached(session_id, move |entry| {
                if entry.created_at == created_at {
                    entry.material_notification_hint = Some(receipt_id);
                }
            })
            .await;
        Ok(())
    }

    /// Retire a derived hint only if a newer request has not replaced it.
    pub async fn clear_material_notification_hint(
        &self,
        session_id: &str,
        created_at: DateTime<Utc>,
        expected_hint: &str,
    ) -> io::Result<()> {
        validate_session_id(session_id)?;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        let _session = self.acquire_session_maintenance_lock(session_id).await?;
        let Some(session) = self
            .load_authoritative_root_session(session_id)
            .await?
            .filter(|session| session.created_at == created_at)
        else {
            return Ok(());
        };
        let Some(entry) = self.get_index_entry(session_id).await.filter(|entry| {
            entry.created_at == created_at
                && entry.kind == SessionKind::Root
                && entry.rel_path == Self::root_rel_path(session_id)
        }) else {
            return Ok(());
        };
        let directory = self.abs_path_from_rel(&entry.rel_path);
        let canonical = Self::session_material_notification_hint(&session);
        let current = match session_metadata::NotificationHint::read(&directory).await? {
            Some(hint) if hint.created_at == created_at => hint.project(&session, canonical),
            Some(_) => return Ok(()),
            None => entry.material_notification_hint.or(canonical),
        };
        if current.as_deref() == Some(expected_hint) {
            session_metadata::NotificationHint {
                created_at,
                status: session_metadata::NotificationHintStatus::Retired {
                    hint: expected_hint.to_owned(),
                },
            }
            .write(&directory)
            .await?;
            self.session_list_index
                .edit_cached(session_id, |entry| {
                    if entry.created_at == created_at
                        && entry.material_notification_hint.as_deref() == Some(expected_hint)
                    {
                        entry.material_notification_hint = None;
                    }
                })
                .await;
        }
        Ok(())
    }

    /// File metadata is a cache hint. Physical notification admission reads Main.
    pub async fn material_notification_stamps(
        &self,
        session_id: &str,
    ) -> io::Result<MaterialNotificationStamps> {
        validate_session_id(session_id)?;
        let directory = self.sessions_dir.join(session_id);
        if !fs::symlink_metadata(&directory).await?.file_type().is_dir() {
            return Err(io::Error::other(
                "material notification source is unavailable",
            ));
        }
        let runtime = fs::symlink_metadata(directory.join(RUNTIME_SIDECAR_FILE)).await?;
        if !runtime.file_type().is_file() {
            return Err(io::Error::other(
                "material notification runtime is unavailable",
            ));
        }
        let metadata = fs::symlink_metadata(directory.join("session.json")).await?;
        if !metadata.file_type().is_file() {
            return Err(io::Error::other(
                "material notification Main is not a regular file",
            ));
        }
        Ok(MaterialNotificationStamps {
            main: (metadata.len(), metadata.modified()?),
            runtime: (runtime.len(), runtime.modified()?),
        })
    }

    /// A notification may retry later while an ordinary writer owns this Root.
    /// Preserve canonical snapshot validation without waiting on its lock.
    pub async fn try_load_material_notification_source(
        &self,
        id: &str,
    ) -> io::Result<Option<Session>> {
        validate_session_id(id)?;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let _session = self.try_acquire_session_maintenance_lock(id).await?;
        self.load_execution_admission_unchecked(id).await
    }

    /// Claim a reminder or an undelivered timeout notice. A single bounded
    /// receipt follows Session deletion and never rewrites Main or Actor state.
    pub async fn claim_permission_notice(
        &self,
        id: &str,
        occurrence: &bamboo_domain::ResponseOccurrence,
        reminder_since: Option<DateTime<Utc>>,
    ) -> io::Result<bool> {
        validate_session_id(id)?;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        let _session = self.try_acquire_session_maintenance_lock(id).await?;
        let Some(current) = self.load_execution_admission_unchecked(id).await? else {
            return Ok(false);
        };
        let live = if let Some(since) = reminder_since {
            bamboo_domain::pending_permission_since(&current) == Some(since)
                && bamboo_domain::pending_permission_occurrence(&current).as_ref()
                    == Some(occurrence)
        } else {
            bamboo_domain::pending_timeout_handoff(&current).as_ref() == Some(occurrence)
        };
        if !live {
            return Ok(false);
        }
        let directory = match current.kind {
            SessionKind::Root => self.sessions_dir.join(id),
            SessionKind::Child => {
                validate_session_id(&current.root_session_id)?;
                self.abs_path_from_rel(&Self::child_rel_path(&current.root_session_id, id))
            }
        };
        let path = directory.join("permission-reminder");
        let key = bamboo_domain::SessionMessageId::stable(
            "permission-reminder:v1",
            &serde_json::json!([current.created_at, occurrence, reminder_since]),
        );
        match fs::symlink_metadata(&path).await {
            Ok(meta) if meta.is_file() && meta.len() <= 128 => {
                if fs::read(&path).await? == key.as_str().as_bytes() {
                    return Ok(false);
                }
            }
            Ok(_) => return Err(io::Error::other("Invalid permission reminder record")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        durable_atomic_write(&path, key.as_str().as_bytes()).await?;
        Ok(true)
    }

    /// Recover a root session by its deterministic authoritative directory,
    /// without trusting the rebuildable global index.
    ///
    /// Session-create idempotency uses this after an ambiguous commit: a crash
    /// can happen after `session.json` is durable but before its index row is
    /// published. When the authoritative file exists, this method loads it
    /// directly (including the runtime sidecar overlay) and repairs the global
    /// index before returning. FTS remains best-effort and is deliberately not
    /// part of this recovery barrier.
    pub async fn recover_root_session_from_disk(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Session>> {
        validate_session_id(session_id)?;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let Some(session) = self.load_authoritative_root_session(session_id).await? else {
            return Ok(None);
        };
        self.repair_index_from_authoritative_session(
            &session,
            Self::root_rel_path(session_id),
            Arc::new((_lifecycle, _runtime_task)),
        )
        .await?;
        Ok(Some(session))
    }

    /// Strictly probe the deterministic root `session.json` without consulting
    /// or mutating the rebuildable index. Missing is distinct from corrupt or
    /// unreadable so an idempotent pending retry never overwrites damaged
    /// authoritative data with the reserved UUID.
    pub async fn probe_root_session_from_disk(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Session>> {
        validate_session_id(session_id)?;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        self.load_authoritative_root_session(session_id).await
    }

    async fn load_authoritative_root_session(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Session>> {
        if self.root_directory_is_revoked(session_id).await? {
            return Ok(None);
        }
        let abs_dir = self.sessions_dir.join(session_id);
        let raw = match cold_main::read_text(abs_dir.join("session.json")).await {
            Ok(raw) => raw,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        compact_main::validate_full_main(raw.as_bytes()).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("invalid authoritative session.json: {error}"),
            )
        })?;
        // Unlike best-effort global-index rebuild, operation recovery must not
        // collapse an unreadable/corrupt authoritative result into "missing":
        // doing so could turn a repairable failure into terminal 410 truth.
        let main: Session = serde_json::from_str(&raw).map_err(|error| {
            other_io_error(format!("invalid authoritative session.json: {error}"))
        })?;
        let sidecar =
            Self::read_runtime_sidecar_at(&abs_dir.join(RUNTIME_SIDECAR_FILE), session_id).await?;
        supervisor::validate_overlay(&main, sidecar.as_ref())?;
        self.validate_root_tool_authority_overlay(session_id, &main, sidecar.as_ref())
            .await?;
        let mut session = overlay_runtime_sidecar(main, sidecar);
        session.clear_stale_root_token_budget();
        if session.id != session_id || session.kind != SessionKind::Root {
            return Err(other_io_error(
                "authoritative root session identity or kind mismatch",
            ));
        }
        Ok(Some(session))
    }

    pub async fn resolve_rel_path(&self, session_id: &str) -> Option<String> {
        self.get_index_entry(session_id).await.map(|e| e.rel_path)
    }

    async fn ensure_session_dirs(&self, session: &Session) -> io::Result<String> {
        validate_session_id(&session.id)?;

        let rel_path = match session.kind {
            SessionKind::Root => Self::root_rel_path(&session.id),
            SessionKind::Child => {
                let root_id = session.root_session_id.trim();
                let parent_id = session.parent_session_id.as_deref().unwrap_or("").trim();
                if root_id.is_empty() || parent_id.is_empty() {
                    return Err(other_io_error(
                        "child session missing root_session_id/parent_session_id",
                    ));
                }
                // Nesting is allowed: a child's parent may itself be a child.
                // All descendants live flat under the tree root's directory
                // (`child_rel_path` keys on `root_id`, which stays constant for
                // the whole tree), so depth needs no path change.
                validate_session_id(root_id)?;
                Self::child_rel_path(root_id, &session.id)
            }
        };

        let abs_dir = self.abs_path_from_rel(&rel_path);
        fs::create_dir_all(&abs_dir).await?;
        // Ensure expected subdirs (lazy; cheap).
        fs::create_dir_all(abs_dir.join("attachments")).await?;
        if session.kind == SessionKind::Root {
            fs::create_dir_all(abs_dir.join("children")).await?;
        }
        Ok(rel_path)
    }

    async fn session_json_path(&self, session_id: &str) -> io::Result<Option<PathBuf>> {
        if let Some(rel) = self.resolve_rel_path(session_id).await {
            Ok(Some(self.abs_path_from_rel(&rel).join("session.json")))
        } else {
            Ok(None)
        }
    }

    async fn runtime_json_path(&self, session_id: &str) -> io::Result<Option<PathBuf>> {
        if let Some(rel) = self.resolve_rel_path(session_id).await {
            Ok(Some(
                self.abs_path_from_rel(&rel).join(RUNTIME_SIDECAR_FILE),
            ))
        } else {
            Ok(None)
        }
    }

    fn runtime_task_transaction_dir(&self) -> PathBuf {
        self.bamboo_home_dir.join(RUNTIME_TASK_TRANSACTION_DIR)
    }

    fn session_copy_transaction_dir(&self) -> PathBuf {
        self.bamboo_home_dir.join(SESSION_COPY_TRANSACTION_DIR)
    }

    fn session_write_lock_dir(&self) -> PathBuf {
        self.bamboo_home_dir.join(SESSION_WRITE_LOCK_DIR)
    }

    fn session_write_lock_path(&self, session_id: &str) -> PathBuf {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let digest = Sha256::digest(session_id.as_bytes());
        let mut name = String::with_capacity(digest.len() * 2 + 5);
        for byte in digest {
            name.push(HEX[(byte >> 4) as usize] as char);
            name.push(HEX[(byte & 0x0f) as usize] as char);
        }
        name.push_str(".lock");
        self.session_write_lock_dir().join(name)
    }

    fn session_copy_staging_dir(&self, journal: &SessionCopyTransactionJournal) -> PathBuf {
        self.bamboo_home_dir
            .join(format!(".session-copy-{}", journal.transaction_id))
    }

    async fn ensure_private_transaction_dir(&self, path: PathBuf) -> io::Result<PathBuf> {
        let home_existed = fs::try_exists(&self.bamboo_home_dir).await?;
        fs::create_dir_all(&self.bamboo_home_dir).await?;
        if !home_existed {
            sync_parent_directory_entry(&self.bamboo_home_dir).await?;
        }
        let path_existed = fs::try_exists(&path).await?;
        fs::create_dir_all(&path).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).await?;
        }
        if !path_existed {
            sync_parent_directory_entry(&path).await?;
        }
        Ok(path)
    }

    async fn ensure_runtime_task_transaction_dir(&self) -> io::Result<PathBuf> {
        self.ensure_private_transaction_dir(self.runtime_task_transaction_dir())
            .await
    }

    async fn ensure_session_copy_transaction_dir(&self) -> io::Result<PathBuf> {
        self.ensure_private_transaction_dir(self.session_copy_transaction_dir())
            .await
    }

    async fn ensure_session_write_lock_dir(&self) -> io::Result<PathBuf> {
        self.ensure_private_transaction_dir(self.session_write_lock_dir())
            .await
    }

    fn runtime_task_recovery_error() -> io::Error {
        other_io_error("runtime Task transaction recovery is required before control-plane access")
    }

    async fn ensure_no_runtime_task_journal_locked(&self) -> io::Result<()> {
        if !self.session_version_migration_journals().await?.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Session version migration recovery is required before control-plane access",
            ));
        }
        match self.runtime_task_journal_paths().await {
            Ok(paths) if paths.is_empty() => {
                self.runtime_task_recovery_required
                    .store(false, Ordering::Release);
                Ok(())
            }
            Ok(_) => {
                self.runtime_task_recovery_required
                    .store(true, Ordering::Release);
                Err(Self::runtime_task_recovery_error())
            }
            Err(error) => {
                self.runtime_task_recovery_required
                    .store(true, Ordering::Release);
                Err(error)
            }
        }
    }

    /// Acquire the ordinary shared sidecar boundary, then consult the durable
    /// journal directory rather than this instance's in-memory flag. Once the
    /// shared file lock is held no live commit can create/remove a journal, so
    /// an existing entry is necessarily recovery-required and access fails
    /// closed even in a freshly constructed independent store.
    async fn lock_runtime_task_sidecar_shared(
        &self,
    ) -> io::Result<RuntimeTaskTransactionReadGuard> {
        let guard = self.lock_runtime_task_transaction_shared().await?;
        self.ensure_no_runtime_task_journal_locked().await?;
        Ok(guard)
    }

    #[cfg(test)]
    pub(crate) fn inject_runtime_task_transaction_fault(&self, fault: RuntimeTaskTransactionFault) {
        self.runtime_task_faults
            .lock()
            .expect("runtime task fault lock")
            .push(fault);
    }

    fn record_runtime_task_durability_event(&self, event: RuntimeTaskDurabilityEvent) {
        #[cfg(test)]
        self.runtime_task_durability_events
            .lock()
            .expect("runtime task durability event lock")
            .push(event);
        #[cfg(not(test))]
        let _ = event;
    }

    #[cfg(test)]
    fn take_runtime_task_durability_events(&self) -> Vec<RuntimeTaskDurabilityEvent> {
        std::mem::take(
            &mut *self
                .runtime_task_durability_events
                .lock()
                .expect("runtime task durability event lock"),
        )
    }

    #[cfg(test)]
    fn pause_runtime_task_transaction_after_first_write(
        &self,
    ) -> (
        std::sync::Arc<tokio::sync::Barrier>,
        std::sync::Arc<tokio::sync::Barrier>,
    ) {
        let pause = RuntimeTaskFirstWritePause {
            reached: std::sync::Arc::new(tokio::sync::Barrier::new(2)),
            release: std::sync::Arc::new(tokio::sync::Barrier::new(2)),
        };
        *self
            .runtime_task_first_write_pause
            .lock()
            .expect("runtime task pause lock") = Some(pause.clone());
        (pause.reached, pause.release)
    }

    #[cfg(test)]
    async fn maybe_pause_runtime_task_transaction_after_first_write(&self) {
        let pause = self
            .runtime_task_first_write_pause
            .lock()
            .expect("runtime task pause lock")
            .take();
        if let Some(pause) = pause {
            pause.reached.wait().await;
            pause.release.wait().await;
        }
    }

    fn maybe_fail_runtime_task_transaction(
        &self,
        fault: RuntimeTaskTransactionFault,
    ) -> io::Result<()> {
        #[cfg(test)]
        {
            let mut faults = self
                .runtime_task_faults
                .lock()
                .expect("runtime task fault lock");
            if let Some(index) = faults.iter().position(|candidate| *candidate == fault) {
                faults.remove(index);
                return Err(other_io_error(format!(
                    "injected runtime Task transaction fault: {fault:?}"
                )));
            }
        }
        #[cfg(not(test))]
        let _ = fault;
        Ok(())
    }

    /// Scheduling hint read by the Inbox under its retained lifecycle scope.
    /// It must not acquire Task or Session guards in reverse Inbox order.
    pub(crate) async fn background_exec_completion_target_under_lifecycle(
        &self,
        envelope: &bamboo_domain::SessionMessageEnvelope,
        handle: &str,
        generation: u64,
    ) -> io::Result<Option<(DateTime<Utc>, bool)>> {
        let Some(mut session) = self
            .load_runtime_control_plane_unchecked(&envelope.target_session_id)
            .await?
        else {
            return Ok(None);
        };
        let allowed = match envelope.background_exec_wait_owner() {
            Ok(Some(owner)) if owner.permits_completion(&session, handle) => true,
            Err(_) => false,
            Ok(owner) => {
                if owner
                    .as_ref()
                    .is_some_and(|owner| !owner.permits_checkpoint_recovery(&session, handle))
                {
                    return Ok(None);
                }
                let Some(path) = self.session_json_path(&session.id).await? else {
                    return Ok(None);
                };
                let (mut main, _) = Self::load_session_main_at(&path).await?;
                session
                    .check_conversation_generation(&main)
                    .map_err(io::Error::other)?;
                if session.created_at != main.created_at || session.id != main.id {
                    return Ok(None);
                }
                // The Root input write advances its writer fence before ACK.
                // Recover only the exact final Main input under that same
                // startup checkpoint, with no later admission or runtime wait.
                let checkpointed = !session.has_runtime_wait()
                    && Self::has_root_runtime_observation(&main)
                    && Self::same_root_runtime_observation(&session, &main)
                    && main.agent_runtime_state.as_ref().is_some_and(|runtime| {
                        runtime.status == bamboo_domain::AgentStatusState::Idle
                    })
                    && main.session_inbox_admission().is_some_and(|cursor| {
                        cursor.last_admitted_sequence == generation
                            && cursor
                                .receipt_for(envelope.id.as_str())
                                .is_some_and(|receipt| receipt.generation == generation)
                    })
                    && main.messages.last().is_some_and(|message| {
                        bamboo_domain::is_matching_session_message(message, envelope)
                    });
                if owner.is_some() {
                    checkpointed
                } else {
                    // Legacy transport has no Run fence. Its handoff must
                    // still end Main, immediately before any matching input.
                    if checkpointed {
                        main.messages.pop();
                    }
                    session.messages = main.messages;
                    session.has_legacy_background_exec_completion_wait(handle, envelope.created_at)
                }
            }
        };
        if !allowed {
            return Ok(None);
        }
        Ok(Some((
            session.created_at,
            self.root_actor_input_required(&session).await?,
        )))
    }

    pub(crate) async fn child_wait_expiry_birth_under_lifecycle(
        &self,
        envelope: &bamboo_domain::SessionMessageEnvelope,
        generation: u64,
    ) -> io::Result<Option<DateTime<Utc>>> {
        let Some(session) = self
            .load_runtime_control_plane_unchecked(&envelope.target_session_id)
            .await?
        else {
            return Ok(None);
        };
        Ok(
            bamboo_domain::CommittedChildWaitExpiry::matches_input(&session, envelope, generation)
                .then_some(session.created_at),
        )
    }

    pub(crate) async fn mcp_task_conversation_is_current(
        &self,
        session_id: &str,
        conversation: &bamboo_domain::SessionConversationFence,
    ) -> io::Result<bool> {
        validate_session_id(session_id)?;
        // Inbox admission and claim hold the Session lifecycle guard. Main
        // owns the conversation ledger and the legacy clear epoch.
        let path = self.sessions_dir.join(session_id).join("session.json");
        let bytes = match control_main::read(&path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let main = serde_json::from_slice::<SessionControlPlane>(&bytes)
            .map_err(io::Error::other)?
            .session;
        Ok(main.id == session_id
            && main.kind == SessionKind::Root
            && main.authority_identity.is_ordinary()
            && conversation.matches(&main))
    }

    async fn load_runtime_control_plane_unchecked(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Session>> {
        Ok(self
            .load_runtime_control_plane_boxed_unchecked(session_id)
            .await?
            .map(|session| *session))
    }

    async fn load_runtime_control_plane_boxed_unchecked(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Box<Session>>> {
        validate_session_id(session_id)?;
        if session_id == DEFAULT_SUPERVISOR_SESSION_ID {
            if let Some(root) = self.load_root_authority_unchecked(session_id).await? {
                return Ok(Some(Box::new(root)));
            }
            // An Ordinary Child may already own this ID in another tree.
            // Only canonical Root absence permits its normal control-plane read.
        }
        if let Some(mut side) = self.read_runtime_sidecar_boxed(session_id).await? {
            self.validate_root_tool_authority_against_proof(session_id, &side)
                .await?;
            if crate::session_merge::has_uncommitted_response_marker(&side) {
                if let Some(path) = self.session_json_path(session_id).await? {
                    let raw = cold_main::read_text(path).await?;
                    compact_main::validate_full_main(raw.as_bytes())?;
                    let main = decode_main_control_plane(&raw, Some(&side))?;
                    supervisor::validate_overlay(&main, Some(&side))?;
                    crate::session_merge::retain_pending_permission_until_main(&main, &mut side);
                }
            }
            return Ok(self.session_lifetime_is_live(&side).await?.then_some(side));
        }
        let Some(path) = self.session_json_path(session_id).await? else {
            self.ensure_no_unindexed_root(session_id).await?;
            return Ok(None);
        };
        let raw = match cold_main::read_text(path).await {
            Ok(raw) => raw,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.ensure_no_unindexed_root(session_id).await?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        compact_main::validate_full_main(raw.as_bytes())?;
        let mut session: Box<Session> = serde_json::from_str(&raw)
            .map_err(|error| other_io_error(format!("invalid session.json: {error}")))?;
        supervisor::validate_identity(&session)?;
        self.validate_root_tool_authority_overlay(session_id, &session, None)
            .await?;
        if !self.session_lifetime_is_live(&session).await? {
            return Ok(None);
        }
        session.messages.clear();
        if let Some(metadata) = session.runtime_metadata.as_mut() {
            metadata.supervised_root_outcomes = None;
        }
        session.clear_stale_root_token_budget();
        Ok(Some(session))
    }

    fn validate_runtime_task_recovery_identity(
        session: &Session,
        session_id: &str,
        expected_kind: SessionKind,
        expected_root_id: &str,
    ) -> io::Result<()> {
        if session.id != session_id
            || session.kind != expected_kind
            || session.root_session_id != expected_root_id
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "runtime Task recovery identity mismatch for {session_id}: found id={}, kind={:?}, root={}",
                    session.id, session.kind, session.root_session_id
                ),
            ));
        }
        Ok(())
    }

    async fn runtime_task_recovery_real_directory(path: &Path) -> io::Result<bool> {
        let metadata = match fs::symlink_metadata(path).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "runtime Task recovery candidate is not a real directory: {}",
                    path.display()
                ),
            ));
        }
        Ok(true)
    }

    async fn runtime_task_recovery_real_file(path: &Path) -> io::Result<bool> {
        let metadata = match fs::symlink_metadata(path).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "runtime Task recovery candidate is not a real file: {}",
                    path.display()
                ),
            ));
        }
        Ok(true)
    }

    async fn read_runtime_task_recovery_main_at(
        abs_dir: &Path,
        session_id: &str,
        expected_kind: SessionKind,
        expected_root_id: &str,
    ) -> io::Result<Option<Session>> {
        if !Self::runtime_task_recovery_real_directory(abs_dir).await? {
            return Ok(None);
        }
        let path = abs_dir.join("session.json");
        if !Self::runtime_task_recovery_real_file(&path).await? {
            return Ok(None);
        }
        let raw = cold_main::read_text(&path).await?;
        compact_main::validate_full_main(raw.as_bytes())?;
        let session: Session = serde_json::from_str(&raw).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "invalid authoritative session.json for runtime Task recovery at {}: {error}",
                    path.display()
                ),
            )
        })?;
        Self::validate_runtime_task_recovery_identity(
            &session,
            session_id,
            expected_kind,
            expected_root_id,
        )?;
        Ok(Some(session))
    }

    /// Resolve one journal target without consulting the rebuildable index.
    ///
    /// Constructor recovery deliberately runs before corrupt-index rebuild so
    /// no half-published Task sidecar can be folded into index/FTS state. The
    /// caller holds the cross-process runtime-Task lock exclusively: session
    /// deletion therefore cannot mutate the tree while this strict scan finds
    /// either `sessions/<id>` or the unique
    /// `sessions/*/children/<id>`. Corrupt identity or duplicate candidates
    /// fail closed instead of selecting an arbitrary sidecar.
    async fn load_runtime_task_recovery_target(
        &self,
        session_id: &str,
    ) -> io::Result<Option<(PathBuf, Session)>> {
        validate_session_id(session_id)?;
        if !Self::runtime_task_recovery_real_directory(&self.sessions_dir).await? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "runtime Task recovery sessions directory is missing",
            ));
        }
        let mut candidates = Vec::new();

        let root_dir = self.sessions_dir.join(session_id);
        if let Some(session) = Self::read_runtime_task_recovery_main_at(
            &root_dir,
            session_id,
            SessionKind::Root,
            session_id,
        )
        .await?
        {
            candidates.push((root_dir, session));
        }

        let mut root_dirs = match fs::read_dir(&self.sessions_dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(candidates.pop()),
            Err(error) => return Err(error),
        };
        while let Some(root_entry) = root_dirs.next_entry().await? {
            if !root_entry.file_type().await?.is_dir() {
                continue;
            }
            let Ok(root_id) = root_entry.file_name().into_string() else {
                continue;
            };
            if validate_session_id(&root_id).is_err() {
                continue;
            }
            let children_dir = root_entry.path().join("children");
            let children_metadata = match fs::symlink_metadata(&children_dir).await {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            // This is an intermediate container rather than an exact journal
            // target. Match rebuild semantics by ignoring malformed/symlinked
            // children trees; the exact target will then remain missing and
            // recovery fails closed without following it outside sessions/.
            if children_metadata.file_type().is_symlink() || !children_metadata.is_dir() {
                continue;
            }
            let child_dir = children_dir.join(session_id);
            if let Some(session) = Self::read_runtime_task_recovery_main_at(
                &child_dir,
                session_id,
                SessionKind::Child,
                &root_id,
            )
            .await?
            {
                if Self::read_runtime_task_recovery_main_at(
                    &root_entry.path(),
                    &root_id,
                    SessionKind::Root,
                    &root_id,
                )
                .await?
                .is_none()
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "runtime Task recovery child {session_id} has no authoritative root {root_id}"
                        ),
                    ));
                }
                candidates.push((child_dir, session));
            }
        }

        match candidates.len() {
            0 => Ok(None),
            1 => Ok(candidates.pop()),
            count => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "runtime Task recovery target {session_id} is ambiguous across {count} authoritative directories"
                ),
            )),
        }
    }

    async fn validate_runtime_task_recovery_write_target(
        &self,
        abs_dir: &Path,
        current: &Session,
    ) -> io::Result<()> {
        if !Self::runtime_task_recovery_real_directory(&self.sessions_dir).await? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "runtime Task recovery sessions directory is missing",
            ));
        }
        let expected_dir = match current.kind {
            SessionKind::Root => self.sessions_dir.join(&current.id),
            SessionKind::Child => self
                .sessions_dir
                .join(&current.root_session_id)
                .join("children")
                .join(&current.id),
        };
        if abs_dir != expected_dir {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "runtime Task recovery path mismatch for {}: {}",
                    current.id,
                    abs_dir.display()
                ),
            ));
        }

        if current.kind == SessionKind::Child {
            let root_dir = self.sessions_dir.join(&current.root_session_id);
            if Self::read_runtime_task_recovery_main_at(
                &root_dir,
                &current.root_session_id,
                SessionKind::Root,
                &current.root_session_id,
            )
            .await?
            .is_none()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "runtime Task recovery child {} lost authoritative root {}",
                        current.id, current.root_session_id
                    ),
                ));
            }
            let children_dir = root_dir.join("children");
            if !Self::runtime_task_recovery_real_directory(&children_dir).await? {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "runtime Task recovery children directory disappeared for {}",
                        current.id
                    ),
                ));
            }
        }
        let Some(main) = Self::read_runtime_task_recovery_main_at(
            abs_dir,
            &current.id,
            current.kind,
            &current.root_session_id,
        )
        .await?
        else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "runtime Task recovery target disappeared for {}",
                    current.id
                ),
            ));
        };
        if main.parent_session_id != current.parent_session_id
            || main.parent_created_at != current.parent_created_at
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "runtime Task recovery parent identity changed for {}",
                    current.id
                ),
            ));
        }
        reject_conversation_generation_change(current, &main)?;

        let runtime_path = abs_dir.join(RUNTIME_SIDECAR_FILE);
        let _ = Self::runtime_task_recovery_real_file(&runtime_path).await?;
        Ok(())
    }

    async fn load_runtime_task_recovery_control_plane(
        &self,
        session_id: &str,
    ) -> io::Result<Option<(PathBuf, Session)>> {
        let Some((abs_dir, main)) = self.load_runtime_task_recovery_target(session_id).await?
        else {
            return Ok(None);
        };
        let runtime_path = abs_dir.join(RUNTIME_SIDECAR_FILE);
        let sidecar = if Self::runtime_task_recovery_real_file(&runtime_path).await? {
            Self::read_runtime_sidecar_at(&runtime_path, session_id).await?
        } else {
            None
        };
        if let Some(sidecar) = sidecar.as_ref() {
            Self::validate_runtime_task_recovery_identity(
                sidecar,
                session_id,
                main.kind,
                &main.root_session_id,
            )?;
            reject_conversation_generation_change(sidecar, &main)?;
            if sidecar.parent_session_id != main.parent_session_id
                || sidecar.parent_created_at != main.parent_created_at
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("runtime Task recovery parent identity mismatch for {session_id}"),
                ));
            }
        }
        supervisor::validate_overlay(&main, sidecar.as_ref())?;
        let mut session = overlay_runtime_sidecar(main, sidecar);
        session.messages.clear();
        session.clear_stale_root_token_budget();
        self.validate_root_context_for_save(&session).await?;
        Ok(Some((abs_dir, session)))
    }

    async fn write_existing_runtime_sidecar_durable_unchecked(
        &self,
        session: &Session,
        event: RuntimeTaskDurabilityEvent,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        self.ensure_no_session_version_migration_locked().await?;
        validate_session_id(&session.id)?;
        let Some(rel) = self.resolve_rel_path(&session.id).await else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("session {} has no persisted runtime target", session.id),
            ));
        };
        self.write_runtime_sidecar_durable(&self.abs_path_from_rel(&rel), session, guard)
            .await?;
        self.record_runtime_task_durability_event(event);
        Ok(())
    }

    async fn runtime_task_journal_paths(&self) -> io::Result<Vec<PathBuf>> {
        let dir = self.runtime_task_transaction_dir();
        let mut entries = match fs::read_dir(dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let mut paths = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry
                .file_type()
                .await
                .map(|kind| kind.is_file())
                .unwrap_or(false)
                && RuntimeTaskJournalMarkerState::from_path(&path).is_some()
            {
                paths.push(path);
            }
        }
        paths.sort();
        Ok(paths)
    }

    fn validate_runtime_task_journal(
        path: &Path,
        journal: &RuntimeTaskTransactionJournal,
    ) -> io::Result<()> {
        if !matches!(journal.version, 1 | RUNTIME_TASK_TRANSACTION_VERSION) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "unsupported runtime Task transaction journal version {}",
                    journal.version
                ),
            ));
        }
        let file_id = path
            .file_stem()
            .and_then(|value| value.to_str())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid journal name"))?;
        Uuid::parse_str(file_id).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid runtime Task transaction journal UUID: {error}"),
            )
        })?;
        if journal.transaction_id != file_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "runtime Task transaction journal id does not match its filename",
            ));
        }
        validate_session_id(&journal.first.session_id)?;
        validate_session_id(&journal.second.session_id)?;
        if journal.first.session_id >= journal.second.session_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "runtime Task transaction journal pair is not lexically ordered",
            ));
        }
        for undo in [&journal.first, &journal.second] {
            if (journal.version == RUNTIME_TASK_TRANSACTION_VERSION)
                != undo.conversation_witness.is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Task journal version and conversation witness disagree",
                ));
            }
        }
        Ok(())
    }

    async fn read_runtime_task_journal(
        &self,
        path: &Path,
    ) -> io::Result<RuntimeTaskTransactionJournal> {
        let raw = fs::read_to_string(path).await?;
        let journal: RuntimeTaskTransactionJournal =
            serde_json::from_str(&raw).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid runtime Task transaction journal: {error}"),
                )
            })?;
        Self::validate_runtime_task_journal(path, &journal)?;
        Ok(journal)
    }

    #[cfg(test)]
    async fn write_runtime_task_journal(
        &self,
        journal: &RuntimeTaskTransactionJournal,
    ) -> io::Result<PathBuf> {
        self.write_runtime_task_journal_owned(journal, &()).await
    }

    async fn write_runtime_task_journal_owned(
        &self,
        journal: &RuntimeTaskTransactionJournal,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<PathBuf> {
        let dir = self.ensure_runtime_task_transaction_dir().await?;
        let path = dir.join(format!("{}.json", journal.transaction_id));
        let bytes = serde_json::to_vec(journal)
            .map_err(|error| other_io_error(format!("serialize Task undo journal: {error}")))?;
        let target = path.clone();
        owned_filesystem_job(guard, move || {
            durable_atomic_write_blocking(&target, &bytes, |_| Ok(()))
        })
        .await?;
        self.record_runtime_task_durability_event(RuntimeTaskDurabilityEvent::JournalPublished);
        Ok(path)
    }

    async fn remove_runtime_task_journal_owned(
        &self,
        path: &Path,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        let path = path.to_path_buf();
        owned_filesystem_job(guard, move || {
            let tombstone = path.with_extension(format!("removed.{}", Uuid::new_v4()));
            atomic_rename_blocking(&path, &tombstone)?;
            sync_parent_directory_entry_blocking(&tombstone)?;
            if std::fs::remove_file(&tombstone).is_ok() {
                let _ = sync_parent_directory_entry_blocking(&tombstone);
            }
            Ok(())
        })
        .await?;
        self.record_runtime_task_durability_event(RuntimeTaskDurabilityEvent::JournalDeactivated);
        Ok(())
    }

    async fn remove_runtime_task_journal_family(
        &self,
        journal: &RuntimeTaskTransactionJournal,
        guard: &RuntimeTaskPairGuard,
    ) -> io::Result<()> {
        let dir = self.runtime_task_transaction_dir();
        for extension in ["json", "committing", "committed"] {
            let path = dir.join(format!("{}.{}", journal.transaction_id, extension));
            match fs::try_exists(&path).await {
                Ok(true) => self.remove_runtime_task_journal_owned(&path, guard).await?,
                Ok(false) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Transition a prepared undo journal through a fail-closed intermediate
    /// name to a committed marker, then durably deactivate it. Recovery rolls
    /// back `.json`/`.committing`, but never rolls back `.committed`; a failure
    /// after the committed rename therefore cannot turn two durable sidecars
    /// into a later undo.
    async fn finalize_runtime_task_journal(
        &self,
        path: &Path,
        guard: &RuntimeTaskPairGuard,
    ) -> Result<(), RuntimeTaskJournalFinalizeError> {
        self.maybe_fail_runtime_task_transaction(RuntimeTaskTransactionFault::JournalRemove)
            .map_err(RuntimeTaskJournalFinalizeError::Rollback)?;

        use RuntimeTaskJournalFinalizeError::{RecoveryRequired, Rollback};
        let path = path.to_path_buf();
        let guard_for_rename = guard.clone();
        let committed = tokio::task::spawn_blocking(move || {
            let _guard = guard_for_rename;
            let committing = path.with_extension("committing");
            atomic_rename_blocking(&path, &committing).map_err(Rollback)?;
            sync_parent_directory_entry_blocking(&committing).map_err(Rollback)?;
            let committed = path.with_extension("committed");
            atomic_rename_blocking(&committing, &committed).map_err(Rollback)?;
            sync_parent_directory_entry_blocking(&committed).map_err(RecoveryRequired)?;
            Ok(committed)
        })
        .await
        .map_err(|error| RecoveryRequired(io::Error::other(error)))??;
        self.remove_runtime_task_journal_owned(&committed, guard)
            .await
            .map_err(RuntimeTaskJournalFinalizeError::RecoveryRequired)
    }

    async fn prepare_runtime_task_undo(
        &self,
        undo: &TaskControlPlaneUndo,
    ) -> io::Result<(PathBuf, Session)> {
        let Some((abs_dir, mut current)) = self
            .load_runtime_task_recovery_control_plane(&undo.session_id)
            .await?
        else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("cannot recover missing session {}", undo.session_id),
            ));
        };
        reject_incompatible_session_write(&current)?;
        match undo.conversation_witness.as_ref() {
            Some(witness) => witness.check_current(&current)?,
            None => conversation_task_undo::check_legacy_zero_target(&current)?,
        }
        current.task_list = undo.task_list.clone();
        current.set_task_list_version_meta(undo.task_list_version.clone());
        current
            .runtime_metadata
            .as_mut()
            .expect("Task metadata was set")
            .managed_task_blocker = undo.managed_task_blocker.clone();
        self.validate_runtime_task_recovery_write_target(&abs_dir, &current)
            .await?;
        Ok((abs_dir, current))
    }

    async fn restore_runtime_task_undo(
        &self,
        prepared: &(PathBuf, Session),
        fault: RuntimeTaskTransactionFault,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        self.maybe_fail_runtime_task_transaction(fault)?;
        let (abs_dir, current) = prepared;
        let event = match fault {
            RuntimeTaskTransactionFault::FirstRollbackWrite => {
                RuntimeTaskDurabilityEvent::FirstRollbackSidecarPublished
            }
            RuntimeTaskTransactionFault::SecondRollbackWrite => {
                RuntimeTaskDurabilityEvent::SecondRollbackSidecarPublished
            }
            _ => unreachable!("rollback helper only accepts rollback write faults"),
        };
        self.validate_runtime_task_recovery_write_target(abs_dir, current)
            .await?;
        self.write_runtime_sidecar_durable(abs_dir, current, guard)
            .await?;
        self.record_runtime_task_durability_event(event);
        Ok(())
    }

    async fn rollback_runtime_task_journal(
        &self,
        journal: &RuntimeTaskTransactionJournal,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        // Preflight the entire undo before either publication. A guard only
        // inside each physical write would still permit a partial rollback.
        let first = self.prepare_runtime_task_undo(&journal.first).await?;
        let second = self.prepare_runtime_task_undo(&journal.second).await?;
        let mut errors = Vec::new();
        if let Err(error) = self
            .restore_runtime_task_undo(
                &first,
                RuntimeTaskTransactionFault::FirstRollbackWrite,
                guard,
            )
            .await
        {
            errors.push(format!("{}: {error}", journal.first.session_id));
        }
        if let Err(error) = self
            .restore_runtime_task_undo(
                &second,
                RuntimeTaskTransactionFault::SecondRollbackWrite,
                guard,
            )
            .await
        {
            errors.push(format!("{}: {error}", journal.second.session_id));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(other_io_error(format!(
                "runtime Task transaction rollback failed for {}",
                errors.join(", ")
            )))
        }
    }

    async fn recover_runtime_task_journal(
        &self,
        path: &Path,
        journal: &RuntimeTaskTransactionJournal,
        guard: &RuntimeTaskTransactionWriteGuard,
    ) -> io::Result<()> {
        let state = RuntimeTaskJournalMarkerState::from_path(path).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid runtime Task journal marker extension",
            )
        })?;
        if state != RuntimeTaskJournalMarkerState::Committed {
            let guard = self
                .lock_task_pair_sessions(
                    &journal.first.session_id,
                    &journal.second.session_id,
                    guard,
                )
                .await?;
            self.rollback_runtime_task_journal(journal, &guard).await?;
            return self.remove_runtime_task_journal_owned(path, &guard).await;
        }
        self.remove_runtime_task_journal_owned(path, guard).await
    }

    async fn recover_all_runtime_task_transactions_locked(
        &self,
        guard: &RuntimeTaskTransactionWriteGuard,
    ) -> io::Result<()> {
        if !self.session_version_migration_journals().await?.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Session version migration must recover before Task transactions",
            ));
        }
        let paths = self.runtime_task_journal_paths().await?;
        for path in paths {
            let journal = match self.read_runtime_task_journal(&path).await {
                Ok(journal) => journal,
                Err(error) => {
                    self.runtime_task_recovery_required
                        .store(true, Ordering::Release);
                    return Err(error);
                }
            };
            if let Err(error) = self
                .recover_runtime_task_journal(&path, &journal, guard)
                .await
            {
                self.runtime_task_recovery_required
                    .store(true, Ordering::Release);
                return Err(error);
            }
        }
        self.runtime_task_recovery_required
            .store(false, Ordering::Release);
        Ok(())
    }

    async fn session_copy_journal_paths(&self) -> io::Result<Vec<PathBuf>> {
        let mut entries = match fs::read_dir(self.session_copy_transaction_dir()).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let mut paths = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry.file_type().await?.is_file()
                && SessionCopyJournalMarkerState::from_path(&path).is_some()
            {
                paths.push(path);
            }
        }
        paths.sort();
        Ok(paths)
    }

    fn validate_session_copy_journal(
        path: &Path,
        journal: &SessionCopyTransactionJournal,
    ) -> io::Result<()> {
        if journal.version != SESSION_COPY_TRANSACTION_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "unsupported session copy transaction journal version {}",
                    journal.version
                ),
            ));
        }
        let file_id = path
            .file_stem()
            .and_then(|value| value.to_str())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid copy journal name")
            })?;
        Uuid::parse_str(file_id).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid session copy transaction UUID: {error}"),
            )
        })?;
        if journal.transaction_id != file_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "session copy transaction id does not match its filename",
            ));
        }
        validate_session_id(&journal.source_id)?;
        validate_session_id(&journal.target_id)?;
        if journal.source_id == journal.target_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "session copy transaction source and target must differ",
            ));
        }
        Ok(())
    }

    async fn read_session_copy_journal(
        &self,
        path: &Path,
    ) -> io::Result<SessionCopyTransactionJournal> {
        let raw = fs::read_to_string(path).await?;
        let journal = serde_json::from_str(&raw).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid session copy transaction journal: {error}"),
            )
        })?;
        Self::validate_session_copy_journal(path, &journal)?;
        Ok(journal)
    }

    async fn write_session_copy_journal(
        &self,
        journal: &SessionCopyTransactionJournal,
    ) -> io::Result<PathBuf> {
        let dir = self.ensure_session_copy_transaction_dir().await?;
        let path = dir.join(format!("{}.json", journal.transaction_id));
        let bytes = serde_json::to_vec(journal)
            .map_err(|error| other_io_error(format!("serialize session copy journal: {error}")))?;
        durable_atomic_write(&path, &bytes).await?;
        Ok(path)
    }

    async fn remove_session_copy_journal_family(
        &self,
        journal: &SessionCopyTransactionJournal,
    ) -> io::Result<()> {
        // Remove the irreversible decision last. A failed lower-state cleanup
        // must leave Deleting dominant over every surviving sibling marker.
        for extension in ["json", "committing", "committed", "deleting"] {
            let path = self
                .session_copy_transaction_dir()
                .join(format!("{}.{}", journal.transaction_id, extension));
            match fs::try_exists(&path).await {
                Ok(true) => durable_deactivate_recovery_marker(&path).await?,
                Ok(false) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Establish the durable, staging-only deletion phase under lifecycle EX
    /// then Task EX. Keeping this separate from recursive cleanup also lets a
    /// synthetic fixture stop at the actual production crash boundary.
    async fn prepare_session_copy_rollback_deletion(
        &self,
        marker_path: &Path,
        journal: &SessionCopyTransactionJournal,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<PathBuf> {
        let state = SessionCopyJournalMarkerState::from_path(marker_path).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid copy rollback marker")
        })?;
        if state == SessionCopyJournalMarkerState::Committed {
            return Err(other_io_error("copy rollback decision is not durable"));
        }
        if !Self::runtime_task_recovery_real_file(marker_path).await?
            || &self.read_session_copy_journal(marker_path).await? != journal
        {
            return Err(other_io_error("copy rollback marker identity changed"));
        }
        let staging_dir = self.session_copy_staging_dir(journal);
        let staging_exists = match fs::symlink_metadata(&staging_dir).await {
            Ok(metadata) if metadata.file_type().is_dir() => true,
            Ok(_) => {
                return Err(other_io_error(
                    "copy rollback staging is not a real directory",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        let deleting = marker_path.with_extension("deleting");
        if state == SessionCopyJournalMarkerState::Deleting {
            // No canonical/index lookup here: a live writer may have created a
            // different Root at the same ID after the previous attempt ended.
            sync_parent_directory_entry(&deleting).await?;
            return Ok(staging_dir);
        }
        match fs::symlink_metadata(&deleting).await {
            Ok(metadata) if metadata.file_type().is_file() => {
                if &self.read_session_copy_journal(&deleting).await? != journal {
                    return Err(other_io_error(
                        "copy rollback deleting marker identity changed",
                    ));
                }
                sync_parent_directory_entry(&deleting).await?;
                return Ok(staging_dir);
            }
            Ok(_) => {
                return Err(other_io_error(
                    "copy rollback deleting marker is not a real file",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }

        let target_dir = self.sessions_dir.join(&journal.target_id);
        let mut target_created_at = None;
        let target_exists = match fs::symlink_metadata(&target_dir).await {
            Ok(_) if staging_exists => true,
            Ok(metadata) if metadata.file_type().is_dir() => {
                // V1 has no original birth witness. Preserve its existing
                // zero-generation compatibility, never infer ownership from an
                // incomplete pair, and never act on a reset Root.
                let main_path = target_dir.join("session.json");
                let runtime_path = target_dir.join(RUNTIME_SIDECAR_FILE);
                for path in [&main_path, &runtime_path] {
                    if !Self::runtime_task_recovery_real_file(path).await? {
                        return Err(other_io_error("copy rollback target pair is unavailable"));
                    }
                }
                let raw = cold_main::read(&main_path).await?;
                compact_main::validate_full_main(&raw)?;
                let main: Session = serde_json::from_slice(&raw).map_err(io::Error::other)?;
                let side = Self::read_runtime_sidecar_at(&runtime_path, &journal.target_id)
                    .await?
                    .ok_or_else(|| other_io_error("copy rollback target runtime is unavailable"))?;
                if main.id != journal.target_id || main.kind != SessionKind::Root {
                    return Err(other_io_error("copy rollback target identity changed"));
                }
                reject_incompatible_session_write(&main)?;
                reject_incompatible_session_write(&side)?;
                reject_conversation_generation_change(&main, &side)?;
                conversation_task_undo::check_legacy_zero_target(&main)?;
                target_created_at = Some(main.created_at);
                true
            }
            Ok(_) => {
                return Err(other_io_error(
                    "copy rollback target is not a real directory",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        if !staging_exists {
            // Failure to durably hide a verified target stops before rename or
            // deletion. An in-memory-only removal is not a recovery boundary.
            let target_id = journal.target_id.clone();
            self.update_index_entry(
                &journal.target_id,
                Some(Arc::new(guard.clone())),
                move |row| {
                    if let Some(entry) = row.as_ref() {
                        let canonical = entry.kind == SessionKind::Root
                            && entry.rel_path == Self::root_rel_path(&target_id)
                            && (entry.root_session_id.is_empty()
                                || entry.root_session_id == target_id);
                        if target_exists
                            && (!canonical
                                || target_created_at.is_some_and(|birth| birth != entry.created_at))
                        {
                            return Err(other_io_error(
                                "copy rollback target index identity changed",
                            ));
                        }
                        if canonical {
                            *row = None;
                        }
                    }
                    Ok(())
                },
            )
            .await?;
            if target_exists {
                // The UUID staging path was absent under lifecycle EX + Task
                // EX. Never overwrite existing staging; that branch above owns
                // only its payload and preserves any current canonical Root.
                rename_owned(&target_dir, &staging_dir, guard).await?;
            }
        } else if !target_exists {
            // Prepared staging also covers a prepublication failure or a crash
            // between target rename and phase publication. Only an absent
            // canonical Root permits removal of its stale canonical index row.
            let target_id = journal.target_id.clone();
            self.update_index_entry(&journal.target_id, None, move |row| {
                let stale = row.as_ref().is_some_and(|entry| {
                    entry.kind == SessionKind::Root
                        && entry.rel_path == Self::root_rel_path(&target_id)
                        && entry.root_session_id == target_id
                });
                if stale {
                    *row = None;
                }
                Ok(())
            })
            .await?;
        }
        // These directories have different parents: sessions/ and BAMBOO_HOME.
        // A retry must also complete either sync left uncertain by a prior move.
        sync_parent_directory_entry(&target_dir).await?;
        sync_parent_directory_entry(&staging_dir).await?;
        atomic_rename(marker_path, &deleting).await?;
        sync_parent_directory_entry(&deleting).await?;
        if target_exists && !staging_exists {
            self.search_index_queue.enqueue_delete(
                &journal.target_id,
                target_dir.join(SEARCH_INDEX_REVISION_FILE),
            );
        }
        Ok(staging_dir)
    }

    async fn rollback_session_copy_transaction(
        &self,
        marker_path: &Path,
        journal: &SessionCopyTransactionJournal,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        let staging_dir = self
            .prepare_session_copy_rollback_deletion(marker_path, journal, guard)
            .await?;
        // The durable Deleting marker owns only this UUID staging path. Partial
        // recursive cleanup can remove Main/runtime without losing ownership.
        match fs::remove_dir_all(&staging_dir).await {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        sync_parent_directory_entry(&staging_dir).await
    }

    async fn recover_session_copy_journal(
        &self,
        path: &Path,
        journal: &SessionCopyTransactionJournal,
    ) -> io::Result<()> {
        let state = SessionCopyJournalMarkerState::from_path(path).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid session copy journal marker extension",
            )
        })?;
        let guard = Arc::new(
            self.acquire_session_maintenance_lock(&journal.target_id)
                .await?,
        );
        if state == SessionCopyJournalMarkerState::Committed {
            let target_dir = self.sessions_dir.join(&journal.target_id);
            let target = self
                .load_session_from_dir_strict(
                    &target_dir,
                    &journal.target_id,
                    SessionKind::Root,
                    &journal.target_id,
                )
                .await?
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        "committed copied session target is missing",
                    )
                })?;
            if target.kind != SessionKind::Root || target.root_session_id != target.id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "committed copied session is not an independent root",
                ));
            }
            let has_attachments =
                Self::directory_has_regular_files(&target_dir.join("attachments")).await?;
            self.upsert_index_from_session_inner(
                &target,
                Self::root_rel_path(&target.id),
                false,
                Some(has_attachments),
                Some(guard.clone()),
            )
            .await?;
            let (revision_path, revision) = self.publish_search_revision(&target_dir).await?;
            self.search_index_queue
                .enqueue_upsert(&target, revision_path, revision);
        } else {
            self.rollback_session_copy_transaction(path, journal, &guard)
                .await?;
        }
        self.remove_session_copy_journal_family(journal).await
    }

    async fn recover_all_session_copy_transactions_locked(&self) -> io::Result<()> {
        if !self.session_version_migration_journals().await?.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Session version migration must recover before copy transactions",
            ));
        }
        let mut families: HashMap<String, Vec<PathBuf>> = HashMap::new();
        for path in self.session_copy_journal_paths().await? {
            let id = path
                .file_stem()
                .and_then(|value| value.to_str())
                .ok_or_else(|| other_io_error("invalid session copy journal name"))?
                .to_string();
            families.entry(id).or_default().push(path);
        }
        let mut families: Vec<_> = families.into_iter().collect();
        families.sort_by(|first, second| first.0.cmp(&second.0));
        for (_, mut paths) in families {
            paths.sort_by_key(|path| SessionCopyJournalMarkerState::from_path(path));
            let selected = paths.last().expect("nonempty copy journal family");
            let journal = self.read_session_copy_journal(selected).await?;
            // Validate all same-UUID records before any action. Deleting wins
            // over a stale Committed marker and is deactivated only after every
            // lower-state sibling, so retries never return to the canonical ID.
            for path in &paths {
                if self.read_session_copy_journal(path).await? != journal {
                    return Err(other_io_error("conflicting session copy journal family"));
                }
            }
            self.recover_session_copy_journal(selected, &journal)
                .await?;
        }
        // A previous marker deactivation may have completed its rename to an
        // inert tombstone but failed the directory sync. Lifecycle mutations
        // that could remove a target must not proceed until every such visible
        // rename is itself durable, or power loss could resurrect a committed
        // marker after the target was deleted.
        sync_directory(&self.session_copy_transaction_dir()).await?;
        Ok(())
    }

    async fn recover_runtime_task_transaction_for_pair_locked(
        &self,
        first_session_id: &str,
        second_session_id: &str,
        guard: &RuntimeTaskTransactionWriteGuard,
    ) -> io::Result<()> {
        self.ensure_no_session_version_migration_locked().await?;
        validate_session_id(first_session_id)?;
        validate_session_id(second_session_id)?;
        if first_session_id >= second_session_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "runtime Task recovery pair must be lexically ordered",
            ));
        }

        let paths = self.runtime_task_journal_paths().await?;
        for path in paths {
            let journal = self.read_runtime_task_journal(&path).await?;
            if RuntimeTaskJournalMarkerState::from_path(&path)
                == Some(RuntimeTaskJournalMarkerState::Committed)
            {
                self.recover_runtime_task_journal(&path, &journal, guard)
                    .await?;
                continue;
            }
            if journal.first.session_id != first_session_id
                || journal.second.session_id != second_session_id
            {
                self.runtime_task_recovery_required
                    .store(true, Ordering::Release);
                return Err(other_io_error(format!(
                    "pending runtime Task transaction for {}/{} must be recovered before accessing {}/{}",
                    journal.first.session_id,
                    journal.second.session_id,
                    first_session_id,
                    second_session_id
                )));
            }
            if let Err(error) = self
                .recover_runtime_task_journal(&path, &journal, guard)
                .await
            {
                self.runtime_task_recovery_required
                    .store(true, Ordering::Release);
                return Err(error);
            }
        }
        self.runtime_task_recovery_required
            .store(false, Ordering::Release);
        Ok(())
    }

    async fn fail_runtime_task_transaction_with_rollback(
        &self,
        _path: &Path,
        journal: &RuntimeTaskTransactionJournal,
        primary: io::Error,
        guard: &RuntimeTaskPairGuard,
    ) -> io::Result<()> {
        let primary_kind = primary.kind();
        let primary_message = primary.to_string();
        match self.rollback_runtime_task_journal(journal, guard).await {
            Ok(()) => match self
                .remove_runtime_task_journal_family(journal, guard)
                .await
            {
                Ok(()) => {
                    self.runtime_task_recovery_required
                        .store(false, Ordering::Release);
                    Err(io::Error::new(
                        primary_kind,
                        format!(
                            "runtime Task transaction failed and was rolled back: {primary_message}"
                        ),
                    ))
                }
                Err(cleanup_error) => {
                    self.runtime_task_recovery_required
                        .store(true, Ordering::Release);
                    Err(other_io_error(format!(
                        "runtime Task transaction failed ({primary_message}); rollback succeeded but journal cleanup failed ({cleanup_error}); recovery required"
                    )))
                }
            },
            Err(rollback_error) => {
                self.runtime_task_recovery_required
                    .store(true, Ordering::Release);
                Err(other_io_error(format!(
                    "runtime Task transaction failed ({primary_message}); {rollback_error}; recovery required"
                )))
            }
        }
    }

    /// Assess canonical Main and retained runtime under the caller's Session
    /// guard. Keep the side-only snapshot as the narrow commit
    /// source: reading history for this fence must not copy it into Task state
    /// or change a compatible legacy sidecar's behavior-stamp encoding.
    async fn validate_runtime_task_execution_contract(
        &self,
        current: &Session,
    ) -> io::Result<(PathBuf, Session)> {
        let edit = task_status_update::task_edit_guard();
        if edit.is_none() {
            validate_task_status_update_base(&current.id, Some(current))?;
        }
        reject_incompatible_session_write(current)?;
        let rel = self.resolve_rel_path(&current.id).await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "Task target has no canonical path")
        })?;
        let (kind, root_id) = Self::copy_source_identity_from_rel(&current.id, &rel)?;
        let directory = self.abs_path_from_rel(&rel);
        // An owner-approved edit binds the reviewed message IDs. Load history
        // only for that comparison, keeping normal progress on the control view.
        let durable = self
            .load_session_from_dir_strict_view(
                &directory,
                &current.id,
                kind,
                &root_id,
                edit.is_none(),
            )
            .await?
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "Task target has no live Main")
            })?;
        reject_incompatible_session_write(&durable)?;
        reject_conversation_generation_change(current, &durable)?;
        if edit.is_some() {
            // Main alone carries the legacy clear epoch.
            validate_task_status_update_base(&current.id, Some(&durable))?;
        }
        if edit.is_some_and(|guard| !guard.matches(&durable)) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                bamboo_domain::SessionAuthorityConflict("Task approval changed".into()),
            ));
        }
        Ok((directory, durable))
    }

    async fn prepare_task_control_plane_if_matches(
        &self,
        original: &Session,
        updated: &Session,
        proof: Option<&task_session::TaskActorProof>,
    ) -> io::Result<Option<(Session, PreparedTaskSidecar)>> {
        validate_session_id(&original.id)?;
        validate_session_id(&updated.id)?;
        if original.id != updated.id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "single Task snapshots must preserve the session id",
            ));
        }
        reject_incompatible_session_write(original)?;
        reject_incompatible_session_write(updated)?;
        if Self::runtime_task_non_task_snapshot(original)?
            != Self::runtime_task_non_task_snapshot(updated)?
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "single Task update modifies fields outside Task list/generation",
            ));
        }
        if updated.task_list.is_none() || updated.task_list_version_meta().is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "single Task update requires a list and generation",
            ));
        }
        let Some(current) = self
            .load_runtime_control_plane_unchecked(&original.id)
            .await?
        else {
            return Ok(None);
        };
        if current.id != original.id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Task snapshot does not match its Session ID",
            ));
        }
        let (directory, canonical) = self
            .validate_runtime_task_execution_contract(&current)
            .await?;
        reject_conversation_generation_change(original, &current)?;
        if !task_targets_match(original, &canonical)?
            || current.supervisor_management != original.supervisor_management
            || !Self::runtime_task_owned_snapshot_matches(&current, original)?
        {
            return Ok(None);
        }
        let mut committed = Self::apply_unowned_task_update(&current, updated)?;
        if let Some(root) = proof.and_then(task_session::TaskActorProof::root) {
            Self::adopt_managed_task_blocker(&mut committed, Some(&current), Some(root));
        }
        let sidecar = self.prepare_task_sidecar(&directory, &committed).await?;
        Ok(Some((committed, sidecar)))
    }

    async fn save_runtime_task_pair_transaction(
        &self,
        first_original: &Session,
        first_updated: &Session,
        second_original: &Session,
        second_updated: &Session,
        guard: &RuntimeTaskTransactionWriteGuard,
    ) -> io::Result<bool> {
        self.ensure_no_session_version_migration_locked().await?;
        for session in [
            first_original,
            first_updated,
            second_original,
            second_updated,
        ] {
            validate_session_id(&session.id)?;
            reject_incompatible_session_write(session)?;
        }
        if first_original.id != first_updated.id
            || second_original.id != second_updated.id
            || first_original.id >= second_original.id
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "paired Task snapshots must preserve ids and be lexically ordered",
            ));
        }
        for (label, original, updated) in [
            ("first", first_original, first_updated),
            ("second", second_original, second_updated),
        ] {
            if Self::runtime_task_non_task_snapshot(original)?
                != Self::runtime_task_non_task_snapshot(updated)?
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "{label} paired Task update modifies fields outside Task list/generation"
                    ),
                ));
            }
        }
        if first_updated.task_list.is_none()
            || first_updated.task_list_version_meta().is_none()
            || first_updated.task_list_version_meta() != second_updated.task_list_version_meta()
            || serde_json::to_value(&first_updated.task_list)
                .map_err(|error| other_io_error(error.to_string()))?
                != serde_json::to_value(&second_updated.task_list)
                    .map_err(|error| other_io_error(error.to_string()))?
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "paired Task updates must publish identical Task lists/generations",
            ));
        }
        let guard = &self
            .lock_task_pair_sessions(&first_original.id, &second_original.id, guard)
            .await?;
        // This is the final CAS boundary. Different LockedSessionStore
        // instances have independent lexical mutexes, so both may stage from
        // the same generation before either reaches this storage transaction.
        // Re-read both Task-owned snapshots while the cross-process exclusive
        // lock is held; a loser returns a typed stale result without creating a
        // journal or touching either sidecar.
        let Some(current_first) = self
            .load_runtime_control_plane_unchecked(&first_original.id)
            .await?
        else {
            return Ok(false);
        };
        let Some(current_second) = self
            .load_runtime_control_plane_unchecked(&second_original.id)
            .await?
        else {
            return Ok(false);
        };
        // Both members must pass before the journal or first sidecar exists.
        self.validate_runtime_task_execution_contract(&current_first)
            .await?;
        self.validate_runtime_task_execution_contract(&current_second)
            .await?;
        self.validate_root_context_for_save(&current_first).await?;
        self.validate_root_context_for_save(&current_second).await?;
        reject_conversation_generation_change(first_original, &current_first)?;
        reject_conversation_generation_change(second_original, &current_second)?;
        if current_first.authority_identity != first_original.authority_identity
            || current_second.authority_identity != second_original.authority_identity
            || current_first.supervisor_management != first_original.supervisor_management
            || current_second.supervisor_management != second_original.supervisor_management
            || !Self::runtime_task_owned_snapshot_matches(&current_first, first_original)?
            || !Self::runtime_task_owned_snapshot_matches(&current_second, second_original)?
        {
            return Ok(false);
        }

        let first_version = current_first.task_list_version_meta().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "first current Task snapshot has no generation",
            )
        })?;
        let second_version = current_second.task_list_version_meta().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "second current Task snapshot has no generation",
            )
        })?;
        // The staging snapshots may predate unrelated status/round/inbox or
        // metadata writes from another store. Build the physical writes from
        // the just-revalidated durable snapshots and patch only Task-owned
        // fields, so the transaction remains narrowly targeted.
        let first_commit = Self::apply_unowned_task_update(&current_first, first_updated)?;
        let second_commit = Self::apply_unowned_task_update(&current_second, second_updated)?;

        let transaction_id = Uuid::new_v4().to_string();
        let journal = RuntimeTaskTransactionJournal {
            version: RUNTIME_TASK_TRANSACTION_VERSION,
            transaction_id,
            first: TaskControlPlaneUndo {
                session_id: current_first.id.clone(),
                conversation_witness: Some(TaskConversationWitness::capture(&current_first)?),
                task_list: current_first.task_list.clone(),
                task_list_version: first_version,
                managed_task_blocker: current_first
                    .runtime_metadata
                    .as_ref()
                    .and_then(|metadata| metadata.managed_task_blocker.clone()),
            },
            second: TaskControlPlaneUndo {
                session_id: current_second.id.clone(),
                conversation_witness: Some(TaskConversationWitness::capture(&current_second)?),
                task_list: current_second.task_list.clone(),
                task_list_version: second_version,
                managed_task_blocker: current_second
                    .runtime_metadata
                    .as_ref()
                    .and_then(|metadata| metadata.managed_task_blocker.clone()),
            },
        };
        let journal_path = self
            .write_runtime_task_journal_owned(&journal, guard)
            .await?;
        self.runtime_task_recovery_required
            .store(true, Ordering::Release);

        if let Err(error) =
            self.maybe_fail_runtime_task_transaction(RuntimeTaskTransactionFault::FirstUpdatedWrite)
        {
            return self
                .fail_runtime_task_transaction_with_rollback(&journal_path, &journal, error, guard)
                .await
                .map(|()| true);
        }
        if let Err(error) = self
            .write_existing_runtime_sidecar_durable_unchecked(
                &first_commit,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
                guard,
            )
            .await
        {
            return self
                .fail_runtime_task_transaction_with_rollback(&journal_path, &journal, error, guard)
                .await
                .map(|()| true);
        }

        #[cfg(test)]
        self.maybe_pause_runtime_task_transaction_after_first_write()
            .await;

        if let Err(error) = self
            .maybe_fail_runtime_task_transaction(RuntimeTaskTransactionFault::SecondUpdatedWrite)
        {
            return self
                .fail_runtime_task_transaction_with_rollback(&journal_path, &journal, error, guard)
                .await
                .map(|()| true);
        }
        if let Err(error) = self
            .write_existing_runtime_sidecar_durable_unchecked(
                &second_commit,
                RuntimeTaskDurabilityEvent::SecondUpdatedSidecarPublished,
                guard,
            )
            .await
        {
            return self
                .fail_runtime_task_transaction_with_rollback(&journal_path, &journal, error, guard)
                .await
                .map(|()| true);
        }

        match self
            .finalize_runtime_task_journal(&journal_path, guard)
            .await
        {
            Ok(()) => {}
            Err(RuntimeTaskJournalFinalizeError::Rollback(error)) => {
                return self
                    .fail_runtime_task_transaction_with_rollback(
                        &journal_path,
                        &journal,
                        error,
                        guard,
                    )
                    .await
                    .map(|()| true);
            }
            Err(RuntimeTaskJournalFinalizeError::RecoveryRequired(error)) => {
                // Both sidecars were synchronized before the committed marker
                // transition began. Never roll them back after a committed
                // marker may be visible: exclusive recovery will retain the
                // committed pair and durably deactivate that marker.
                self.runtime_task_recovery_required
                    .store(true, Ordering::Release);
                return Err(other_io_error(format!(
                    "runtime Task transaction committed durably but marker cleanup requires recovery: {error}"
                )));
            }
        }
        self.runtime_task_recovery_required
            .store(false, Ordering::Release);
        Ok(true)
    }

    fn apply_unowned_task_update(current: &Session, updated: &Session) -> io::Result<Session> {
        let mut committed = current.clone();
        committed.task_list = updated.task_list.clone();
        committed.set_task_list_version_meta(
            updated
                .task_list_version_meta()
                .expect("validated updated Task generation"),
        );
        if !Self::runtime_task_owned_snapshot_matches(current, updated)? {
            if let Some(metadata) = committed.runtime_metadata.as_mut() {
                metadata.managed_task_blocker = None;
            }
        }
        Ok(committed)
    }

    fn runtime_task_owned_snapshot_matches(
        current: &Session,
        expected: &Session,
    ) -> io::Result<bool> {
        Ok(
            current.task_list_version_meta() == expected.task_list_version_meta()
                && serde_json::to_value(&current.task_list)
                    .map_err(|error| other_io_error(error.to_string()))?
                    == serde_json::to_value(&expected.task_list)
                        .map_err(|error| other_io_error(error.to_string()))?,
        )
    }

    fn ordinary_task_write_would_regress(
        incoming: &Session,
        durable: &Session,
    ) -> io::Result<bool> {
        if Self::runtime_task_owned_snapshot_matches(incoming, durable)? {
            return Ok(false);
        }
        let incoming_version = incoming.task_list_version_meta();
        let durable_version = durable.task_list_version_meta();
        match (incoming_version.as_deref(), durable_version.as_deref()) {
            (_, None) => Ok(false),
            (None, Some(_)) => Ok(true),
            (Some(incoming), Some(durable)) => {
                match (incoming.parse::<u64>(), durable.parse::<u64>()) {
                    (Ok(incoming), Ok(durable)) => Ok(incoming <= durable),
                    // Production Task generations are monotonic integers. An
                    // incomparable legacy/custom generation cannot prove it is
                    // newer, so preserve the durable Task snapshot fail-closed.
                    _ => Ok(true),
                }
            }
        }
    }

    /// Ordinary full/runtime saves may have queued on the shared file lock
    /// while a paired transaction advanced the durable generation. They must
    /// not silently report success after substituting a different Task
    /// snapshot: upper layers would then publish the caller's stale value into
    /// their cache. Fail before any write so the locked persistence boundary
    /// can adopt the durable Task fields and retry with one coherent snapshot.
    async fn reject_regressing_runtime_task(&self, incoming: &Session) -> io::Result<()> {
        let durable = if incoming.kind == SessionKind::Root {
            // Root writers also operate with an out-of-date local index. The
            // final Root fence has validated this canonical sidecar already.
            Self::read_runtime_sidecar_at(
                &self
                    .sessions_dir
                    .join(&incoming.id)
                    .join(RUNTIME_SIDECAR_FILE),
                &incoming.id,
            )
            .await?
            .map(Box::new)
        } else {
            self.load_runtime_control_plane_boxed_unchecked(&incoming.id)
                .await?
        };
        Self::check_runtime_task_base(incoming, durable.as_deref())
    }

    fn check_runtime_task_base(incoming: &Session, durable: Option<&Session>) -> io::Result<()> {
        validate_task_status_update_base(&incoming.id, durable)?;
        if let Some(durable) = durable {
            if Self::ordinary_task_write_would_regress(incoming, durable)? {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "Task control-plane changed while saving session {}",
                        incoming.id
                    ),
                ));
            }
        }
        Ok(())
    }

    fn actor_tree_write_root(session: &Session) -> &str {
        if session.kind == SessionKind::Root {
            session.id.as_str()
        } else {
            session.root_session_id.as_str()
        }
    }

    fn runtime_snapshot_for_write(
        session: &Session,
        previous: Option<&Session>,
        writer: Option<&root_actor_runtime::RootActorWriteProof>,
    ) -> Session {
        let mut snapshot = runtime_sidecar_snapshot(session);
        Self::adopt_managed_task_blocker(&mut snapshot, previous, writer);
        snapshot
    }

    /// Recompute provenance under the same physical guard as the Task write.
    /// The caller's snapshot never grants itself attribution, and a full save
    /// may only carry forward a matching sidecar revision.
    fn adopt_managed_task_blocker(
        snapshot: &mut Session,
        previous: Option<&Session>,
        writer: Option<&root_actor_runtime::RootActorWriteProof>,
    ) {
        let blocker = previous
            .filter(|previous| {
                snapshot.kind == SessionKind::Root && snapshot.created_at == previous.created_at
            })
            .and_then(|previous| {
                let version: u64 = snapshot.task_list_version_meta()?.parse().ok()?;
                let tasks = snapshot
                    .task_list
                    .as_ref()
                    .filter(|tasks| tasks.session_id == snapshot.id)?;
                let previous_version = match previous.task_list_version_meta() {
                    Some(value) => value.parse::<u64>().ok()?,
                    None => 0,
                };
                let previous_tasks = previous.task_list.as_ref();
                let previous_blocker = previous
                    .runtime_metadata
                    .as_ref()
                    .and_then(|metadata| metadata.managed_task_blocker.as_ref())
                    .filter(|blocker| {
                        previous_tasks
                            .is_some_and(|tasks| blocker.matches_revision(previous_version, tasks))
                    });
                if version == previous_version {
                    return previous_blocker
                        .filter(|blocker| blocker.matches_revision(version, tasks))
                        .cloned();
                }
                let owner = writer.filter(|_| version > previous_version)?.owner();
                let blocked = |task: &&bamboo_domain::TaskItem| {
                    task.status == bamboo_domain::TaskItemStatus::Blocked
                        && !task.id.is_empty()
                        && task.id.len() <= 128
                };
                let mut blocked_tasks = tasks.items.iter().filter(blocked);
                let new_blocker = blocked_tasks.find(|task| {
                    !previous_tasks.is_some_and(|previous| {
                        previous.items.iter().any(|item| {
                            item.id == task.id
                                && item.status == task.status
                                && item.description == task.description
                                && item.blockers == task.blockers
                        })
                    })
                });
                let (cursor, task_id) = match new_blocker {
                    Some(task) => (version, task.id.clone()),
                    None => {
                        let retained = previous_blocker.filter(|blocker| {
                            blocker.run_id == owner.fence.run_id
                                && tasks
                                    .items
                                    .iter()
                                    .filter(blocked)
                                    .any(|task| task.id == blocker.task_id)
                        })?;
                        (retained.cursor, retained.task_id.clone())
                    }
                };
                bamboo_domain::ManagedTaskBlocker::from_committed_revision(
                    owner.fence.run_id.clone(),
                    cursor,
                    version,
                    task_id,
                    tasks,
                )
                .ok()
            });
        if blocker.is_some() || snapshot.runtime_metadata.is_some() {
            snapshot
                .runtime_metadata
                .get_or_insert_with(Default::default)
                .managed_task_blocker = blocker;
        }
    }

    fn runtime_task_non_task_snapshot(session: &Session) -> io::Result<serde_json::Value> {
        let mut snapshot = session.clone();
        snapshot.task_list = None;
        snapshot
            .metadata
            .remove(bamboo_domain::session::runtime_metadata::keys::TASK_LIST_VERSION);
        if let Some(runtime_metadata) = snapshot.runtime_metadata.as_mut() {
            runtime_metadata.task_list_version = None;
        }
        if snapshot
            .runtime_metadata
            .as_ref()
            .is_some_and(bamboo_domain::session::SessionRuntimeMetadata::is_empty)
        {
            snapshot.runtime_metadata = None;
        }
        serde_json::to_value(snapshot).map_err(|error| {
            other_io_error(format!("serialize Task transaction snapshot: {error}"))
        })
    }

    /// Task CAS/transaction replacement with a file+directory durability
    /// boundary.
    async fn write_runtime_sidecar_durable(
        &self,
        abs_dir: &Path,
        session: &Session,
        guard: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        let sidecar = self.prepare_task_sidecar(abs_dir, session).await?;
        self.publish_task_sidecar(sidecar, guard, None, None).await
    }

    async fn prepare_task_sidecar(
        &self,
        abs_dir: &Path,
        session: &Session,
    ) -> io::Result<PreparedTaskSidecar> {
        reject_incompatible_session_write(session)?;
        self.validate_root_context_for_save(session).await?;
        let path = abs_dir.join(RUNTIME_SIDECAR_FILE);
        let snapshot = runtime_sidecar_snapshot(session);
        let bytes = serde_json::to_vec_pretty(&snapshot)
            .map_err(|error| other_io_error(error.to_string()))?;
        let availability_changed = self
            .actor_tree_runtime_availability_changed(session, abs_dir, bytes.len())
            .await?;
        Ok(PreparedTaskSidecar {
            path,
            snapshot,
            bytes,
            availability_changed,
        })
    }

    // A pair already owns the exclusive Task gate. Single writers join the
    // shared gate only on availability changes, before locking the Session.
    async fn publish_task_sidecar(
        &self,
        sidecar: PreparedTaskSidecar,
        guard: &(impl Clone + Send + Sync + 'static),
        proof: Option<task_session::TaskActorProof>,
        publish: Option<bamboo_domain::RootActorRuntimePublisher>,
    ) -> io::Result<()> {
        let PreparedTaskSidecar {
            path,
            snapshot,
            bytes,
            availability_changed,
        } = sidecar;
        let revision = if availability_changed {
            let tree = self.acquire_actor_tree_write_guard(&snapshot.id).await?;
            Some((tree, self.prepare_actor_tree_revision(&snapshot).await?))
        } else {
            None
        };
        let guard = (*guard).clone();
        #[cfg(test)]
        let hook = self.task_write_hook.lock().unwrap().clone();
        tokio::task::spawn_blocking(move || {
            let _task_guard = guard;
            // The blocking job retains all locks across both replacements,
            // including when the caller cancels after the job starts.
            if let Some((_, (marker, data))) = &revision {
                durable_atomic_write_blocking(marker, data, |_| Ok(()))?;
            }
            durable_atomic_write_blocking(&path, &bytes, |phase| {
                #[cfg(test)]
                if let Some(hook) = hook.as_ref() {
                    hook.visit(&path, phase)?;
                }
                if phase == DurableWritePhase::BeforeReplace {
                    if let Some(proof) = proof.as_ref() {
                        proof.validate(&snapshot)?;
                    }
                }
                Ok(())
            })?;
            if let Some(publish) = publish {
                if let Some(proof) = proof {
                    publish(&proof.current()?);
                } else {
                    publish(&snapshot);
                }
            }
            Ok(())
        })
        .await
        .map_err(|error| other_io_error(format!("join Task runtime publication job: {error}")))?
    }

    /// One-shot migration of legacy Child sidecars (`runtime.json`).
    ///
    /// Child loading tolerates a missing sidecar by falling back to the
    /// embedded control-plane in `session.json`. A main-only Root is
    /// indistinguishable from one that lost a newer Project or tool revision,
    /// so operational Root reads and writes reject it. Its canonical runtime
    /// must be restored; this migration cannot establish that authority.
    ///
    /// Idempotent and cheap on later boots: guarded by a marker file, and any
    /// session that already has a sidecar is skipped. Returns the number of
    /// sidecars created.
    pub async fn migrate_runtime_sidecars(&self) -> io::Result<usize> {
        let marker = self.bamboo_home_dir.join(RUNTIME_SIDECAR_MIGRATION_MARKER);
        if fs::try_exists(&marker).await.unwrap_or(false) {
            return Ok(0);
        }

        // Index/marker observations route work; each candidate owns its final
        // lifecycle -> Task -> Session boundary. No outer Task guard re-entry.
        let entries = self.list_index_entries().await;
        let mut migrated = 0usize;
        for entry in entries {
            #[cfg(test)]
            {
                let pause = self.migration_scan_pause.lock().unwrap().clone();
                if let Some(pause) = pause.filter(|pause| pause.id == entry.id) {
                    pause.reached.wait().await;
                    pause.release.wait().await;
                }
            }
            if self.migrate_runtime_candidate(&entry).await? {
                migrated += 1;
            }
        }

        // Persist the marker last, atomically, so an interrupted migration simply
        // re-runs (it is idempotent) instead of being falsely marked complete.
        let tmp = marker.with_extension(format!("tmp.{}", Uuid::new_v4()));
        fs::write(&tmp, b"runtime-sidecar-v1\n").await?;
        atomic_rename(&tmp, &marker).await?;

        if migrated > 0 {
            tracing::info!("runtime sidecar migration: created {migrated} sidecar(s)");
        }
        Ok(migrated)
    }

    async fn migrate_runtime_candidate(&self, entry: &SessionIndexEntry) -> io::Result<bool> {
        // Reject an index escape before opening any hinted target. The hint is
        // not authority for birth/lineage; compare against the locked raw main.
        validate_session_id(&entry.id)?;
        let (kind, root) = Self::copy_source_identity_from_rel(&entry.id, &entry.rel_path)?;
        if entry.kind != kind || entry.root_session_id != root {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "migration index identity mismatch",
            ));
        }
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session_guard = self.acquire_session_maintenance_lock(&entry.id).await?;
        let guards = DefaultWriterGuards::shared(lifecycle, task, session_guard);
        let directory = self.abs_path_from_rel(&entry.rel_path);
        match fs::symlink_metadata(&directory).await {
            Ok(meta) if meta.file_type().is_dir() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "migration target is not a real directory",
                ))
            }
        }
        let path = directory.join(RUNTIME_SIDECAR_FILE);
        match fs::symlink_metadata(&path).await {
            Ok(meta) if meta.file_type().is_file() => return Ok(false),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "migration sidecar is not a regular file",
                ))
            }
        }
        let main = directory.join("session.json");
        match fs::symlink_metadata(&main).await {
            Ok(meta) if meta.file_type().is_file() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "migration main is not a regular file",
                ))
            }
        }
        let raw = match cold_main::read(&main).await {
            Ok(raw) => raw,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if let Err(error) = compact_main::validate_full_main(&raw) {
            tracing::warn!(session_id = %entry.id, %error, "runtime migration skipped invalid compact Main");
            return Ok(false);
        }
        let mut session: Session = match serde_json::from_slice(&raw) {
            Ok(session) => session,
            Err(error) => {
                tracing::warn!(
                    "runtime sidecar migration: skipping unreadable session {}: {}",
                    entry.id,
                    error
                );
                return Ok(false);
            }
        };
        if session.kind == SessionKind::Root && session.root_session_id.is_empty() {
            session.root_session_id = session.id.clone();
        }
        if session.id != entry.id
            || session.kind != kind
            || session.root_session_id != root
            || session.parent_session_id != entry.parent_session_id
            || session.spawn_depth != entry.spawn_depth
            || session.created_at != entry.created_at
            || Self::default_writer_rel_path(&session)? != entry.rel_path
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "migration main creation identity mismatch",
            ));
        }
        // Local typed identity validation; no Actor ensure, repair or lineage
        // enumeration. Existing Root/Supervisor proof checks retain their gate.
        bamboo_domain::ActorSession::from_session(&session).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "migration main lineage is invalid",
            )
        })?;
        supervisor::validate_identity(&session)?;
        if !matches!(
            session.authority_identity,
            SessionAuthorityIdentity::Ordinary
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cannot reconstruct missing Supervisor authority from session.json",
            ));
        }
        self.validate_root_context_for_save(&session).await?;
        self.check_actor_reconstruction(&session, &directory)
            .await?;
        reject_incompatible_session_write(&session)?;
        let bytes = serde_json::to_vec_pretty(&runtime_sidecar_snapshot(&session))
            .map_err(|error| other_io_error(error.to_string()))?;
        self.write_default_bytes(&path, bytes, &guards).await?;
        Ok(true)
    }

    /// Read the runtime sidecar (a Session snapshot with empty `messages`), if it
    /// exists. Returns `None` when the session has no sidecar yet (e.g. legacy
    /// sessions not yet migrated). Path is resolved through the index.
    async fn read_runtime_sidecar(&self, session_id: &str) -> io::Result<Option<Session>> {
        Ok(self
            .read_runtime_sidecar_boxed(session_id)
            .await?
            .map(|session| *session))
    }

    async fn read_runtime_sidecar_boxed(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Box<Session>>> {
        let Some(path) = self.runtime_json_path(session_id).await? else {
            return Ok(None);
        };
        Self::read_effective_runtime_sidecar_at(&path, session_id).await
    }

    /// Read + deserialize a runtime sidecar (`runtime.json`) from a known path.
    /// A missing file yields `None`; a corrupt one is ignored with a warning
    /// for Ordinary compatibility. Supervisor callers validate the canonical
    /// pair and reject missing or corrupt runtime authority. Shared by
    /// [`Self::read_runtime_sidecar`] (index-resolved path) and the index
    /// rebuild (directory-scanned path) so both overlay the sidecar identically.
    async fn read_runtime_sidecar_at(path: &Path, id: &str) -> io::Result<Option<Session>> {
        Ok(Self::read_effective_runtime_sidecar_at(path, id)
            .await?
            .map(|session| *session))
    }

    /// Readers using only the runtime plane still honor Main publication of an
    /// idle assignment. Full readers compare the raw sidecar with their Main.
    async fn read_effective_runtime_sidecar_at(
        path: &Path,
        id: &str,
    ) -> io::Result<Option<Box<Session>>> {
        let Some(mut side) = Self::read_runtime_sidecar_boxed_at(path, id).await? else {
            return Ok(None);
        };
        if side
            .metadata
            .remove(resident_idle_assignment::PREPARED)
            .is_some()
        {
            let directory = path
                .parent()
                .ok_or_else(|| other_io_error("runtime sidecar has no session directory"))?;
            let raw = cold_main::read_text(directory.join("session.json")).await?;
            compact_main::validate_full_main(raw.as_bytes())?;
            let main = decode_main_control_plane(&raw, Some(&side))?;
            supervisor::validate_overlay(&main, Some(&side))?;
            if main.id != side.id || main.created_at != side.created_at {
                return Err(other_io_error(
                    "idle resident assignment sidecar birth changed",
                ));
            }
            if main.metadata.get(resident_idle_assignment::RECEIPT)
                != side.metadata.get(resident_idle_assignment::BASE)
            {
                *side = runtime_sidecar_snapshot(&main);
                session_metadata::overlay(directory, &mut side).await?;
            }
        }
        Ok(Some(side))
    }

    async fn read_runtime_sidecar_boxed_at(
        path: &Path,
        id: &str,
    ) -> io::Result<Option<Box<Session>>> {
        if !path.exists() {
            return Ok(None);
        }
        let raw = fs::read(path).await?;
        let decoded = if joint_runtime::linked(&raw) {
            Ok(joint_runtime::projected(path, raw).await?)
        } else {
            let raw = std::str::from_utf8(&raw)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            serde_json::from_str::<Box<Session>>(raw)
        };
        match decoded {
            Ok(mut side) => {
                supervisor::validate_identity(&side)?;
                supervisor::reject_main_only_outcomes_in_sidecar(&side)?;
                if side.id == id {
                    if let Some(directory) = path.parent() {
                        session_metadata::overlay(directory, &mut side).await?;
                    }
                }
                // The control-plane path (`load_runtime_control_plane`) returns
                // this directly, so migrate a stale Root token_budget here too (#230).
                side.clear_stale_root_token_budget();
                Ok(Some(side))
            }
            Err(error) => {
                // Ordinary Sessions may recover from session.json. Supervisor
                // pair validation rejects this fallback before use or writes.
                tracing::warn!("ignoring corrupt runtime sidecar for {id}: {error}");
                Ok(None)
            }
        }
    }

    async fn attachments_dir(&self, session_id: &str) -> io::Result<Option<PathBuf>> {
        if let Some(rel) = self.resolve_rel_path(session_id).await {
            Ok(Some(self.abs_path_from_rel(&rel).join("attachments")))
        } else {
            Ok(None)
        }
    }

    async fn compute_has_attachments(&self, session_id: &str) -> bool {
        let Ok(Some(dir)) = self.attachments_dir(session_id).await else {
            return false;
        };
        let Ok(mut rd) = fs::read_dir(dir).await else {
            return false;
        };
        rd.next_entry().await.ok().flatten().is_some()
    }

    async fn repair_index_from_authoritative_session(
        &self,
        session: &Session,
        rel_path: String,
        guards: Arc<dyn Send + Sync>,
    ) -> io::Result<()> {
        self.upsert_index_from_session_inner(session, rel_path, true, None, Some(guards))
            .await
    }

    async fn upsert_index_from_session_inner(
        &self,
        session: &Session,
        rel_path: String,
        preserve_newer: bool,
        known_has_attachments: Option<bool>,
        guards: Option<Arc<dyn Send + Sync>>,
    ) -> io::Result<()> {
        let entry = self
            .project_index_entry(
                session,
                session.messages.len(),
                rel_path,
                known_has_attachments,
            )
            .await;
        self.upsert_index_entry(session, entry, preserve_newer, guards)
            .await
    }

    async fn upsert_index_entry(
        &self,
        session: &Session,
        mut entry: SessionIndexEntry,
        preserve_newer: bool,
        guards: Option<Arc<dyn Send + Sync>>,
    ) -> io::Result<()> {
        // Unmanaged Sessions have no material outcome to reconcile. Their
        // saves preserve an existing pending hint without touching its file.
        let keep_cached_hint = entry.material_notification_hint.is_none()
            || self.overlay_notification_hint(session, &mut entry).await;
        let Some(mut entry) = self
            .session_list_index
            .publish_existing(entry, preserve_newer, SystemTime::now(), keep_cached_hint)
            .await
        else {
            return Ok(());
        };
        let session_id = entry.id.clone();
        self.update_index_entry(&session_id, guards, move |row| {
            if keep_cached_hint && entry.material_notification_hint.is_none() {
                entry.material_notification_hint = row
                    .as_ref()
                    .filter(|previous| previous.created_at == entry.created_at)
                    .and_then(|previous| previous.material_notification_hint.clone());
            }
            if let Some(existing) = row
                .as_mut()
                .filter(|existing| preserve_newer && existing.updated_at > entry.updated_at)
            {
                // Repair the placement without regressing a live projection.
                existing.id = entry.id.clone();
                existing.kind = entry.kind;
                existing.rel_path = entry.rel_path.clone();
                existing.parent_session_id = entry.parent_session_id.clone();
                existing.root_session_id = entry.root_session_id.clone();
                existing.spawn_depth = entry.spawn_depth;
            } else {
                *row = Some(entry);
            }
            Ok(())
        })
        .await
    }

    // False means the durable hint also establishes an explicit retirement,
    // so an old cached value must not be copied back over this projection.
    async fn overlay_notification_hint(
        &self,
        session: &Session,
        entry: &mut SessionIndexEntry,
    ) -> bool {
        let Some(hint) =
            session_metadata::NotificationHint::read(&self.abs_path_from_rel(&entry.rel_path))
                .await
                .ok()
                .flatten()
                .filter(|hint| hint.created_at == entry.created_at)
        else {
            return true;
        };
        entry.material_notification_hint =
            hint.project(session, entry.material_notification_hint.take());
        false
    }

    fn session_material_notification_hint(session: &Session) -> Option<String> {
        let outcomes = session
            .runtime_metadata
            .as_ref()?
            .supervised_root_outcomes
            .as_ref()?;
        outcomes.material_source_hint(session)
    }

    async fn project_index_entry(
        &self,
        session: &Session,
        message_count: usize,
        rel_path: String,
        known_has_attachments: Option<bool>,
    ) -> SessionIndexEntry {
        let has_attachments = match known_has_attachments {
            Some(value) => value,
            None => self.compute_has_attachments(&session.id).await,
        };
        // Read the well-known runtime keys via the typed accessors, which prefer
        // `runtime_metadata` and fall back to the legacy `metadata` strings.
        let last_run_status = session
            .last_run_status()
            .filter(|value| !value.trim().is_empty());
        let last_run_error = session
            .last_run_error()
            .filter(|value| !value.trim().is_empty());
        let created_by_schedule_id = session
            .metadata
            .get("created_by_schedule_id")
            .cloned()
            .filter(|v| !v.trim().is_empty());
        let session_origin = session
            .metadata
            .get("session.origin.v1")
            .cloned()
            .filter(|v| !v.trim().is_empty());
        let schedule_run_id = session
            .metadata
            .get("schedule_run_id")
            .cloned()
            .filter(|v| !v.trim().is_empty());
        let subagent_type = session.subagent_type().filter(|v| !v.trim().is_empty());
        let lifecycle = session
            .metadata
            .get("lifecycle")
            .cloned()
            .filter(|v| !v.trim().is_empty());
        let resident_name = session
            .metadata
            .get("resident_name")
            .cloned()
            .filter(|v| !v.trim().is_empty());
        let gold_config_json = session
            .metadata
            .get("gold_config")
            .cloned()
            .filter(|v| !v.trim().is_empty());
        let plan_mode = session
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.plan_mode.clone());
        let permission_mode = session
            .agent_runtime_state
            .as_ref()
            .map(|state| state.effective_permission_mode())
            .unwrap_or_default();
        let last_human_input = session
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.last_human_input.clone());
        let bypass_permissions = permission_mode != bamboo_domain::SessionPermissionMode::Default;
        // Placement (which machine the agent runs on) is stamped by the spawn
        // path into `metadata["placement"]` as a JSON `{kind,host}` object for
        // remote/deployed children; local sessions leave it unset and the DTO
        // layer defaults them to this backend's own host.
        let placement = session
            .metadata
            .get("placement")
            .and_then(|v| serde_json::from_str::<SessionPlacement>(v).ok());
        let workspace_path = session
            .workspace_path_meta()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let project_id = normalized_project_id(session);
        let outcomes = session
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref());
        let material_notification_hint = Self::session_material_notification_hint(session);
        let has_pending_question = session.has_pending_question();
        let pending_material_run = has_pending_question.then(|| {
            outcomes.is_some_and(|outcomes| {
                outcomes
                    .facts
                    .last()
                    .is_some_and(|fact| outcomes.material_inputs(fact).next().is_some())
            })
        });
        let (waiting_for_children, waiting_for_bash) = session.persisted_wait_presence();
        SessionIndexEntry {
            id: session.id.clone(),
            kind: session.kind,
            material_notification_hint,
            delivery_watch_hint: session
                .metadata
                .contains_key(bamboo_domain::DELIVERY_WATCH_HINT),
            rel_path,
            title: session.title.clone(),
            title_version: session.title_version,
            title_generated: session.title_generated,
            pinned: session.pinned,
            parent_session_id: session.parent_session_id.clone(),
            root_session_id: session.root_session_id.clone(),
            spawn_depth: session.spawn_depth,
            model: session.model.clone(),
            model_ref: session.model_ref.clone(),
            reasoning_effort: session.reasoning_effort,
            workspace_path,
            project_id,
            category: session.category().map(str::to_owned),
            gold_config_json,
            created_by_schedule_id,
            session_origin,
            schedule_run_id,
            created_at: session.created_at,
            updated_at: session.updated_at,
            last_activity_at: session.updated_at,
            message_count,
            has_attachments,
            has_pending_question,
            pending_permission_since: bamboo_domain::pending_permission_since(session),
            pending_timeout_handoff: bamboo_domain::pending_timeout_handoff(session).is_some(),
            pending_material_run,
            waiting_for_children,
            waiting_for_bash,
            last_human_input,
            plan_mode,
            bypass_permissions,
            permission_mode,
            supervisor_profile_revision: session
                .supervisor_incarnation_id()
                .map(|_| session.metadata_version),
            last_run_status,
            last_run_error,
            token_usage: session.token_usage.clone(),
            subagent_type,
            lifecycle,
            resident_name,
            placement,
        }
    }

    pub async fn write_image_attachment(
        &self,
        session: &Session,
        raw_base64_or_data_url: &str,
        mime_hint: Option<&str>,
    ) -> io::Result<(String, String)> {
        self.write_image_attachment_inner(session, raw_base64_or_data_url, mime_hint, false)
            .await
    }

    /// Store immutable image content under a repeatable reference for durable
    /// message admission retries. Ordinary chat attachment naming is unchanged.
    pub async fn write_image_attachment_deduplicated(
        &self,
        session: &Session,
        raw_base64_or_data_url: &str,
        mime_hint: Option<&str>,
    ) -> io::Result<(String, String)> {
        self.write_image_attachment_inner(session, raw_base64_or_data_url, mime_hint, true)
            .await
    }

    async fn write_image_attachment_inner(
        &self,
        session: &Session,
        raw_base64_or_data_url: &str,
        mime_hint: Option<&str>,
        deduplicate: bool,
    ) -> io::Result<(String, String)> {
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let (mime, base64_data) =
            parse_data_url_base64(raw_base64_or_data_url).unwrap_or_else(|| {
                (
                    mime_hint.unwrap_or("image/png").trim().to_string(),
                    raw_base64_or_data_url.trim().to_string(),
                )
            });

        let bytes = base64::engine::general_purpose::STANDARD
            .decode(base64_data.as_bytes())
            .map_err(|e| other_io_error(format!("invalid base64 image data: {e}")))?;

        let attachment_id = if deduplicate {
            use sha2::{Digest, Sha256};
            let mut digest = Sha256::new();
            digest.update(mime.as_bytes());
            digest.update([0]);
            digest.update(&bytes);
            digest
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        } else {
            Uuid::new_v4().to_string()
        };
        let ext = mime_to_extension(mime.as_str()).unwrap_or("bin");

        let rel_path = self.ensure_session_dirs(session).await?;
        let abs_dir = self.abs_path_from_rel(&rel_path);
        let attachments_dir = abs_dir.join("attachments");
        fs::create_dir_all(&attachments_dir).await?;

        let path = attachments_dir.join(format!("{attachment_id}.{ext}"));
        let tmp = path.with_extension(format!("{ext}.tmp.{}", Uuid::new_v4()));
        fs::write(&tmp, &bytes).await?;
        atomic_rename(&tmp, &path).await?;

        Ok((
            attachment_id.clone(),
            format!("bamboo-attachment://{}/{}", session.id, attachment_id),
        ))
    }

    /// Read an attachment by id, returning bytes + inferred MIME.
    pub async fn read_attachment(
        &self,
        session_id: &str,
        attachment_id: &str,
    ) -> io::Result<Option<(Vec<u8>, String)>> {
        validate_session_id(session_id)?;
        validate_session_id(attachment_id)?;
        let Some(dir) = self.attachments_dir(session_id).await? else {
            return Ok(None);
        };
        if !dir.exists() {
            return Ok(None);
        }

        let mut rd = fs::read_dir(&dir).await?;
        while let Some(entry) = rd.next_entry().await? {
            let file_name = entry.file_name();
            let file_name = file_name.to_string_lossy();
            if !file_name.starts_with(attachment_id) {
                continue;
            }
            // Match "<id>.<ext>"
            if file_name.len() <= attachment_id.len() + 1
                || !file_name.as_bytes()[attachment_id.len()].eq(&b'.')
            {
                continue;
            }
            let ext = file_name.split('.').next_back().unwrap_or("bin");
            let mime = extension_to_mime(ext).unwrap_or("application/octet-stream");
            let bytes = fs::read(entry.path()).await?;
            return Ok(Some((bytes, mime.to_string())));
        }

        Ok(None)
    }

    /// Copy one session into a new, independent root session.
    ///
    /// The caller must serialize the source with the ordinary per-session
    /// persistence lock before invoking this method. The lifecycle write lock
    /// prevents a concurrent delete/rebuild from racing the source attachment
    /// snapshot or observing the private staging directory. The source and
    /// target Session locks also exclude scoped Task writers. The fully written
    /// directory is renamed into place before the index entry is published;
    /// any pre-commit error removes every target artifact and index projection.
    /// Once the durable committed marker is published, recovery completes the
    /// successful copy instead of reverting it.
    pub async fn copy_session(&self, source_id: &str, new_id: &str) -> io::Result<Option<Session>> {
        Ok(self
            .copy_session_with_projection_guard(source_id, new_id)
            .await?
            .map(|(session, guard)| {
                drop(guard);
                session
            }))
    }

    /// Copy a session while retaining the cross-process publication boundary.
    /// The caller must drop the returned guard only after all process-local
    /// cache/workspace/feed projections derived from the returned snapshot are
    /// visible.
    pub async fn copy_session_with_projection_guard(
        &self,
        source_id: &str,
        new_id: &str,
    ) -> io::Result<Option<(Session, SessionCopyProjectionGuard)>> {
        self.copy_session_snapshot(source_id, new_id, None)
            .await
            .map_err(|error| match error {
                SessionForkError::Io(error) => error,
                error => io::Error::new(io::ErrorKind::InvalidInput, error),
            })
    }

    /// Fork the authoritative transcript through one exact user or assistant message.
    /// Uses the same durable transaction and projection guard as a full copy.
    pub async fn fork_session_with_projection_guard(
        &self,
        source_id: &str,
        new_id: &str,
        up_to_message_id: &str,
    ) -> Result<Option<(Session, SessionCopyProjectionGuard)>, SessionForkError> {
        self.copy_session_snapshot(source_id, new_id, Some(up_to_message_id))
            .await
    }

    async fn copy_session_snapshot(
        &self,
        source_id: &str,
        new_id: &str,
        up_to_message_id: Option<&str>,
    ) -> Result<Option<(Session, SessionCopyProjectionGuard)>, SessionForkError> {
        validate_session_id(source_id)?;
        validate_session_id(new_id)?;
        if source_id == new_id {
            return Err(other_io_error("source and copied session ids must differ").into());
        }

        let _lifecycle = self.lock_session_lifecycle_exclusive().await?;
        let _runtime_task = self.lock_runtime_task_transaction_exclusive().await?;
        self.recover_all_runtime_task_transactions_locked(&_runtime_task)
            .await?;
        self.recover_all_session_copy_transactions_locked().await?;
        let sessions = self
            .acquire_session_maintenance_locks(vec![source_id, new_id])
            .await?;
        let index_guards = Arc::new((sessions, _runtime_task, _lifecycle));
        let Some(source_rel) = self.resolve_rel_path(source_id).await else {
            return Ok(None);
        };
        let (expected_source_kind, expected_source_root) =
            Self::copy_source_identity_from_rel(source_id, &source_rel)?;
        if self.resolve_rel_path(new_id).await.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "copied session id already exists",
            )
            .into());
        }
        if self.root_revocation(new_id).await?.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "copied session ID was deleted; use a new ID or trusted Root recreation",
            )
            .into());
        }

        let source_dir = self.abs_path_from_rel(&source_rel);
        let mut source = self
            .load_session_from_dir_strict(
                &source_dir,
                source_id,
                expected_source_kind,
                &expected_source_root,
            )
            .await?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "indexed source session.json is missing",
                )
            })?;
        if let Some(message_id) = up_to_message_id {
            session_fork::retain_message_prefix(&mut source.messages, message_id)?;
        }
        let target_rel = Self::root_rel_path(new_id);
        let target_dir = self.abs_path_from_rel(&target_rel);
        if fs::try_exists(&target_dir).await? {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "copied session directory already exists",
            )
            .into());
        }
        let transaction_id = Uuid::new_v4().to_string();
        let journal = SessionCopyTransactionJournal {
            version: SESSION_COPY_TRANSACTION_VERSION,
            transaction_id,
            source_id: source_id.to_string(),
            target_id: new_id.to_string(),
        };
        let staging_dir = self.session_copy_staging_dir(&journal);
        let mut copied = copied_session_snapshot(&source, new_id, up_to_message_id.is_some());
        let mut retained_attachments = up_to_message_id.map(|_| HashSet::new());
        rewrite_attachment_session_urls(
            &mut copied,
            source_id,
            new_id,
            retained_attachments.as_mut(),
        );
        let main_bytes = compact_main::serialize_main(&copied)?;
        let journal_path = self.write_session_copy_journal(&journal).await?;
        let has_attachments = match self
            .write_copied_session(
                &source_dir,
                &staging_dir,
                &target_dir,
                &copied,
                &main_bytes,
                retained_attachments.as_ref(),
                &index_guards,
            )
            .await
        {
            Ok(has_attachments) => has_attachments,
            Err(error) => {
                return Err(self
                    .rollback_session_copy_error(&journal_path, &journal, error, &index_guards)
                    .await
                    .into());
            }
        };
        let (search_revision_path, search_revision) =
            match self.publish_search_revision(&target_dir).await {
                Ok(revision) => revision,
                Err(error) => {
                    return Err(self
                        .rollback_session_copy_error(&journal_path, &journal, error, &index_guards)
                        .await
                        .into());
                }
            };
        let committing = journal_path.with_extension("committing");
        if let Err(error) = atomic_rename(&journal_path, &committing).await {
            return Err(self
                .rollback_session_copy_error(&journal_path, &journal, error, &index_guards)
                .await
                .into());
        }
        if let Err(error) = sync_parent_directory_entry(&committing).await {
            return Err(self
                .rollback_session_copy_error(&committing, &journal, error, &index_guards)
                .await
                .into());
        }
        let committed = journal_path.with_extension("committed");
        if let Err(error) = atomic_rename(&committing, &committed).await {
            return Err(self
                .rollback_session_copy_error(&committing, &journal, error, &index_guards)
                .await
                .into());
        }
        if let Err(error) = sync_parent_directory_entry(&committed).await {
            // A rename is not a durable commit boundary until its containing
            // directory is synchronized. Do not acknowledge a copy whose
            // recovery decision could revert to `.committing` after power loss.
            return Err(self
                .rollback_session_copy_error(&committed, &journal, error, &index_guards)
                .await
                .into());
        }
        // Only a durable committed marker may precede public index visibility.
        // A crash from here is completed by startup recovery; while this call
        // remains alive, any publication error is synchronously rolled back.
        if let Err(error) = self
            .upsert_index_from_session_inner(
                &copied,
                target_rel,
                false,
                Some(has_attachments),
                Some(index_guards.clone()),
            )
            .await
        {
            return Err(self
                .rollback_session_copy_error(&committed, &journal, error, &index_guards)
                .await
                .into());
        }
        self.search_index_queue
            .enqueue_upsert(&copied, search_revision_path, search_revision);
        // A retained committed marker is safe: every target-removing lifecycle
        // operation recovers committed copies before it mutates the tree. This
        // marker cleanup is therefore retryable maintenance after the durable
        // commit decision, not a reason to report a committed copy as failed.
        if let Err(error) = durable_deactivate_recovery_marker(&committed).await {
            tracing::warn!(session_id = new_id, %error, "copied session committed; journal cleanup deferred to lifecycle recovery");
        }
        Ok(Some((
            copied,
            SessionCopyProjectionGuard {
                _claim: index_guards,
            },
        )))
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_copied_session(
        &self,
        source_dir: &Path,
        staging_dir: &Path,
        target_dir: &Path,
        copied: &Session,
        main_bytes: &[u8],
        retained_attachments: Option<&HashSet<String>>,
        guard: &SessionCopyClaim,
    ) -> io::Result<bool> {
        fs::create_dir(staging_dir).await?;
        fs::create_dir(staging_dir.join("children")).await?;
        let source_attachments = source_dir.join("attachments");
        let staging_attachments = staging_dir.join("attachments");
        fs::create_dir(&staging_attachments).await?;
        let mut has_attachments = false;
        if fs::try_exists(&source_attachments).await? {
            let mut entries = fs::read_dir(&source_attachments).await?;
            while let Some(entry) = entries.next_entry().await? {
                let file_name = entry.file_name();
                if !entry.file_type().await?.is_file()
                    || retained_attachments.is_some_and(|ids| {
                        !file_name
                            .to_str()
                            .and_then(|name| name.rsplit_once('.'))
                            .is_some_and(|(id, _)| ids.contains(id))
                    })
                {
                    continue;
                }
                durable_copy_file(&entry.path(), &staging_attachments.join(file_name)).await?;
                has_attachments = true;
            }
        }
        // Persist copied file names after each file's contents have reached
        // stable storage. The later staging-directory sync only persists the
        // `attachments/` directory entry, not entries inside that directory.
        sync_directory(&staging_attachments).await?;

        let runtime_snapshot = runtime_sidecar_snapshot(copied);
        let runtime_bytes = serde_json::to_vec_pretty(&runtime_snapshot)
            .map_err(|error| other_io_error(error.to_string()))?;
        durable_atomic_write(&staging_dir.join(RUNTIME_SIDECAR_FILE), &runtime_bytes).await?;
        durable_atomic_write(&staging_dir.join("session.json"), main_bytes).await?;
        session_metadata::write_initial(staging_dir, copied).await?;
        Self::stage_actor_tree_revision(staging_dir, copied).await?;
        Self::write_staged_root_tool_proof(staging_dir, copied).await?;
        Self::write_staged_supervisor_proof(staging_dir, copied).await?;
        // Flush the staging directory after its children/attachments are all
        // complete, before its name is published under `sessions/`.
        sync_parent_directory_entry(&staging_dir.join("session.json")).await?;
        rename_owned(staging_dir, target_dir, guard).await?;
        Ok(has_attachments)
    }

    async fn rollback_session_copy_error(
        &self,
        marker_path: &Path,
        journal: &SessionCopyTransactionJournal,
        primary: io::Error,
        guard: &SessionCopyClaim,
    ) -> io::Error {
        let primary_kind = primary.kind();
        let primary_message = primary.to_string();
        // A durable `.committed` marker tells startup to finish the copy. If a
        // live caller has not acknowledged success and chooses rollback, first
        // durably move that decision back to a rollback state. Otherwise a
        // partial cleanup could leave a committed marker pointing at a removed
        // target and make every subsequent startup fail closed forever.
        let mut rollback_marker = marker_path.to_path_buf();
        if SessionCopyJournalMarkerState::from_path(marker_path)
            == Some(SessionCopyJournalMarkerState::Committed)
        {
            rollback_marker = marker_path.with_extension("committing");
            if let Err(error) = async {
                atomic_rename(marker_path, &rollback_marker).await?;
                sync_parent_directory_entry(&rollback_marker).await
            }
            .await
            {
                return other_io_error(format!(
                    "session copy failed ({primary_message}); could not persist rollback decision ({error}); recovery required"
                ));
            }
        }
        match self
            .rollback_session_copy_transaction(&rollback_marker, journal, guard)
            .await
        {
            Ok(()) => match self.remove_session_copy_journal_family(journal).await {
                Ok(()) => io::Error::new(
                    primary_kind,
                    format!("session copy failed and was rolled back: {primary_message}"),
                ),
                Err(cleanup_error) => other_io_error(format!(
                    "session copy failed ({primary_message}); rollback succeeded but journal cleanup failed ({cleanup_error}); recovery required"
                )),
            },
            Err(rollback_error) => other_io_error(format!(
                "session copy failed ({primary_message}); rollback failed ({rollback_error}); recovery required"
            )),
        }
    }

    /// Compare and set only the paced-loop record of an existing ordinary Root.
    /// Reload under the same writer locks as normal Session saves so another
    /// Host cannot replace the record or change the Session before publication.
    pub async fn save_paced_loop_metadata(
        &self,
        expected: &Session,
        value: String,
    ) -> io::Result<Session> {
        self.save_paced_loop_metadata_with_owner(expected, value, None)
            .await
    }

    /// Apply a model-initiated loop change under its executing Root writer.
    pub async fn save_paced_loop_metadata_with_owner(
        &self,
        expected: &Session,
        value: String,
        owner: Option<&bamboo_domain::RootActorRuntimeWrite>,
    ) -> io::Result<Session> {
        use bamboo_domain::session::{SessionCallerReference, PACED_LOOP_METADATA_KEY};

        let caller = SessionCallerReference::from(expected);
        if !caller.is_ordinary_root() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "paced loop requires an ordinary Root",
            ));
        }
        let id = &expected.id;
        validate_session_id(id)?;
        let missing = || io::Error::new(io::ErrorKind::NotFound, "paced loop Session not found");
        let started = Instant::now();
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        if !self.root_has_birth_files(id).await? {
            return Err(missing());
        }
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self.acquire_session_write_lock(id, SaveKind::Full).await?;
        let directory = self.sessions_dir.join(id);
        let proof = owner.map(|owner| {
            root_actor_runtime::RootActorWriteProof::new(directory.clone(), owner.clone())
        });
        let guards =
            DefaultWriterGuards::shared_with_root_actor(lifecycle, task, session_write, proof);
        let current = self
            .load_session_from_dir_strict(&directory, id, SessionKind::Root, id)
            .await?
            .ok_or_else(missing)?;
        if !caller.matches_session(&current)
            || current.project_id_meta() != expected.project_id_meta()
            || current.metadata.get(PACED_LOOP_METADATA_KEY)
                != expected.metadata.get(PACED_LOOP_METADATA_KEY)
        {
            return Err(root_actor_runtime::conflict(
                "paced loop Session authority or record changed",
            ));
        }
        self.save_session_after_lock_with_metadata_edit(
            &current,
            started,
            &guards,
            None,
            None,
            Some(value),
        )
        .await?;
        self.load_session_from_dir_strict(&directory, id, SessionKind::Root, id)
            .await?
            .ok_or_else(missing)
    }

    pub async fn clear_session(&self, session_id: &str) -> io::Result<bool> {
        validate_session_id(session_id)?;
        let lifecycle = self.lock_session_lifecycle_exclusive().await?;
        let runtime_task = self.lock_runtime_task_transaction_exclusive().await?;
        self.recover_all_runtime_task_transactions_locked(&runtime_task)
            .await?;
        self.recover_all_session_copy_transactions_locked().await?;
        let session_write = self.acquire_session_maintenance_lock(session_id).await?;
        let guards = DefaultWriterGuards::exclusive(lifecycle, runtime_task, session_write);

        let Some(entry) = self.get_index_entry(session_id).await else {
            return Ok(false);
        };
        let rel_path = entry.rel_path.clone();
        let abs_dir = self.abs_path_from_rel(&rel_path);
        self.check_default_actor_clear(&abs_dir).await?;
        let Some(mut session) = self
            .load_session_from_dir_strict(&abs_dir, session_id, entry.kind, &entry.root_session_id)
            .await?
        else {
            return Ok(false);
        };

        reject_incompatible_session_write(&session)?;
        self.validate_root_context_for_save(&session).await?;

        if session
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
        {
            return Err(root_actor_runtime::conflict(
                "pending permission response must resume before clearing history",
            ));
        }
        if session.conversation_reset.is_some() {
            return Err(io::Error::new(io::ErrorKind::Unsupported, bamboo_domain::SessionAuthorityConflict(
                "conversation generation requires a fenced reset transaction; legacy clear is unavailable".into(),
            )));
        }
        if session
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
            .is_some()
        {
            return Err(io::Error::new(io::ErrorKind::Unsupported, bamboo_domain::SessionAuthorityConflict(
                "Root outcome facts require a fenced reset transaction; legacy clear is unavailable".into(),
            )));
        }
        // Keep only the first System message if present; drop all other messages.
        let system_msg = session
            .messages
            .iter()
            .find(|m| matches!(m.role, Role::System))
            .cloned();
        session.messages.clear();
        if let Some(system) = system_msg {
            session.messages.push(system);
        }

        // Clearing history invalidates derived context state.
        session.token_usage = None;
        session.conversation_summary = None;
        // A scheduled prompt belongs to the conversation that authorized it.
        session
            .metadata
            .remove(bamboo_domain::session::PACED_LOOP_METADATA_KEY);
        session
            .metadata
            .remove(bamboo_domain::session::PACED_LOOP_OUTCOME_METADATA_KEY);
        session
            .metadata
            .remove(bamboo_domain::session::SCHEDULE_NATIVE_POLICY_METADATA_KEY);
        session
            .metadata
            .remove(bamboo_domain::session::SCHEDULE_NATIVE_CHECKPOINT_METADATA_KEY);
        session.updated_at = Utc::now();

        // Commit the epoch with Main so a first-question retry cannot cross
        // this clear, including when no attached side chat existed yet.
        session
            .metadata
            .insert(SIDE_CHAT_CLEAR_EPOCH_KEY.into(), Uuid::new_v4().to_string());

        // One started job owns cleanup and the resulting canonical files.
        let (revision_path, revision) = self
            .clear_default_session_files(&abs_dir, &session, &guards)
            .await?;
        self.upsert_index_from_session_inner(&session, rel_path, false, Some(false), Some(guards))
            .await?;
        self.search_index_queue
            .enqueue_upsert(&session, revision_path, revision);
        Ok(true)
    }

    pub async fn cleanup(&self, mode: CleanupMode, keep_pinned: bool) -> io::Result<CleanupResult> {
        self.cleanup_with_progress(mode, keep_pinned)
            .await
            .map_err(|failure| failure.error)
    }

    /// Preserve the actual locked batch on partial failure. Callers may then
    /// confirm canonical absence and finish terminal resources for deleted IDs.
    pub async fn cleanup_with_progress(
        &self,
        mode: CleanupMode,
        keep_pinned: bool,
    ) -> Result<CleanupResult, CleanupFailure> {
        let lifecycle = self.lock_session_lifecycle_exclusive().await?;
        let runtime_task = self.lock_runtime_task_transaction_exclusive().await?;
        let guards = Arc::new(SessionDeletionGuards {
            runtime_task,
            _lifecycle: lifecycle,
        });
        self.recover_all_runtime_task_transactions_locked(&guards.runtime_task)
            .await?;
        self.recover_all_session_copy_transactions_locked().await?;

        // All decisions are index-only.
        let entries = {
            self.index
                .read()
                .await
                .sessions
                .values()
                .cloned()
                .collect::<Vec<_>>()
        };

        let pinned_child_roots: HashSet<String> = if keep_pinned {
            entries
                .iter()
                .filter(|e| e.kind == SessionKind::Child && e.pinned)
                .filter_map(|e| e.parent_session_id.clone())
                .collect()
        } else {
            HashSet::new()
        };

        // The public JSONL conversation owns these Actor lineages. The
        // empty canonical Root is an execution anchor, not a blank chat.
        let local_chat_roots: HashSet<&str> = entries
            .iter()
            .filter(|entry| {
                entry.kind == SessionKind::Root
                    && entry.session_origin.as_deref()
                        == Some(crate::local_chat::DELEGATION_LINEAGE_ORIGIN)
            })
            .map(|entry| entry.id.as_str())
            .collect();
        let is_protected = |e: &SessionIndexEntry| -> bool {
            if local_chat_roots.contains(e.id.as_str())
                || local_chat_roots.contains(e.root_session_id.as_str())
            {
                return true;
            }
            if !keep_pinned {
                return false;
            }
            if e.pinned {
                return true;
            }
            // A root with pinned child cannot be deleted.
            if e.kind == SessionKind::Root && pinned_child_roots.contains(&e.id) {
                return true;
            }
            false
        };

        // Determine deletions as a set of session ids (roots and/or children).
        let mut delete_child_ids = HashSet::<String>::new();
        let mut delete_root_ids = HashSet::<String>::new();

        match mode {
            CleanupMode::Children => {
                for e in entries.iter().filter(|e| e.kind == SessionKind::Child) {
                    if is_protected(e) {
                        continue;
                    }
                    delete_child_ids.insert(e.id.clone());
                }
            }
            CleanupMode::All | CleanupMode::Empty => {
                // First decide which roots can be deleted.
                for root in entries.iter().filter(|e| e.kind == SessionKind::Root) {
                    if is_protected(root) {
                        continue;
                    }
                    // A recurring controller can use the schedule ID as its
                    // durable Session ID, independent of chat message count.
                    // Per-run scheduled Sessions have their own separate IDs.
                    let schedule_controller =
                        root.created_by_schedule_id.as_deref() == Some(root.id.as_str());
                    if mode == CleanupMode::Empty && (root.message_count > 1 || schedule_controller)
                    {
                        continue;
                    }
                    delete_root_ids.insert(root.id.clone());
                }

                // For roots we keep, we may still delete some children (e.g., unpinned, or empty).
                for child in entries.iter().filter(|e| e.kind == SessionKind::Child) {
                    if delete_root_ids.contains(&child.root_session_id) {
                        continue; // will be deleted with root.
                    }
                    if is_protected(child) {
                        continue;
                    }
                    if mode == CleanupMode::Empty && child.message_count > 1 {
                        continue;
                    }
                    delete_child_ids.insert(child.id.clone());
                }
            }
        }

        // Pre-compute full deleted id set for a truthful response payload.
        let mut deleted_ids = HashSet::<String>::new();
        for root_id in delete_root_ids.iter() {
            // Legacy Roots may have an empty root_session_id in their index
            // row. The selected Root itself is always part of its deletion.
            deleted_ids.insert(root_id.clone());
            for e in entries.iter().filter(|e| e.root_session_id == *root_id) {
                deleted_ids.insert(e.id.clone());
            }
        }
        for child_id in delete_child_ids.iter() {
            deleted_ids.insert(child_id.clone());
        }
        // A Root removal unlinks the canonical children tree even if its
        // rebuildable index omits a Child. Census before any batch deletion,
        // under the same exclusive lifecycle guard as the physical removals.
        for root_id in &delete_root_ids {
            match self.canonical_root_child_ids(root_id).await {
                Ok(children) => deleted_ids.extend(children),
                Err(error) => {
                    let mut candidate_session_ids: Vec<_> = deleted_ids.into_iter().collect();
                    candidate_session_ids.sort();
                    return Err(CleanupFailure {
                        error,
                        candidate_session_ids,
                    });
                }
            }
        }
        let mut deleted_session_ids: Vec<String> = deleted_ids.into_iter().collect();
        deleted_session_ids.sort();

        // Apply deletions (roots first; they delete children implicitly).
        for root_id in delete_root_ids.iter() {
            if let Err(error) = self
                .delete_session_recursive_locked(root_id, true, &guards)
                .await
            {
                return Err(CleanupFailure {
                    error,
                    candidate_session_ids: deleted_session_ids,
                });
            }
        }
        for child_id in delete_child_ids.iter() {
            if let Err(error) = self
                .delete_session_recursive_locked(child_id, true, &guards)
                .await
            {
                return Err(CleanupFailure {
                    error,
                    candidate_session_ids: deleted_session_ids,
                });
            }
        }
        Ok(CleanupResult {
            deleted_count: deleted_session_ids.len(),
            deleted_session_ids,
        })
    }

    /// Development-only: hard reset all sessions and the index.
    ///
    /// This is the supported "greenfield" history/index mechanism. It deletes:
    /// - `bamboo_home_dir/sessions/`
    /// - The session list index (cleared before the next compatibility export)
    ///
    /// Root revocations remain canonical so surviving processes cannot restore
    /// their deleted snapshots after this reset.
    pub async fn dev_reset(&self) -> io::Result<()> {
        self.dev_reset_with_progress()
            .await
            .map(|_| ())
            .map_err(|failure| failure.error)
    }

    /// Return exact canonical cleanup candidates, preserving partial failure.
    /// The legacy ioResult API keeps the same revocation/write boundary.
    pub async fn dev_reset_with_progress(&self) -> Result<CleanupResult, CleanupFailure> {
        let mut candidates = Vec::new();
        let result: io::Result<()> = async {
            let _lifecycle = self.lock_session_lifecycle_exclusive().await?;
            let _runtime_task = self.lock_runtime_task_transaction_exclusive().await?;
            self.recover_all_runtime_task_transactions_locked(&_runtime_task)
                .await?;
            self.recover_all_session_copy_transactions_locked().await?;

            let deleted_search_sources = self
                .index
                .read()
                .await
                .sessions
                .values()
                .map(|entry| {
                    (
                        entry.id.clone(),
                        self.abs_path_from_rel(&entry.rel_path)
                            .join(SEARCH_INDEX_REVISION_FILE),
                    )
                })
                .collect::<Vec<_>>();

            // Revoke canonical Roots before removing the tree, including Roots
            // omitted by this process's stale index. Preserve the revocations
            // outside sessions/: stale writers may survive this development reset.
            let mut root_ids = Vec::new();
            match fs::read_dir(&self.sessions_dir).await {
                Ok(mut roots) => {
                    while let Some(root) = roots.next_entry().await? {
                        if root.file_type().await?.is_dir() {
                            if let Some(id) = root.file_name().to_str() {
                                // Census actual canonical IDs under the same exclusive
                                // lifecycle/Task guards, including unindexed Children.
                                candidates.push(id.to_owned());
                                candidates.extend(self.canonical_root_child_ids(id).await?);
                                root_ids.push(id.to_owned());
                            }
                        }
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            let sessions = self
                .acquire_session_maintenance_locks(candidates.iter().map(String::as_str).collect())
                .await?;
            let guards = Arc::new((sessions, _runtime_task, _lifecycle));
            for id in root_ids {
                self.revoke_root_lifetime_owned(&id, &guards).await?;
            }
            remove_session_directory_owned(self.sessions_dir.clone(), &guards).await?;
            fs::create_dir_all(&self.sessions_dir).await?;
            sync_parent_directory_entry(&self.sessions_dir).await?;

            // Reset through the same cross-process rebase/publish boundary as every
            // other index mutation; dev reset must not race a stale direct writer.
            let _guards = self
                .update_index(move |index| {
                    *index = SessionsIndex::empty();
                    Ok(guards)
                })
                .await?;
            for (session_id, revision_path) in deleted_search_sources {
                self.search_index_queue
                    .enqueue_delete(&session_id, revision_path);
            }
            Ok(())
        }
        .await;
        candidates.sort();
        candidates.dedup();
        match result {
            Ok(()) => Ok(CleanupResult {
                deleted_count: candidates.len(),
                deleted_session_ids: candidates,
            }),
            Err(error) => Err(CleanupFailure {
                error,
                candidate_session_ids: candidates,
            }),
        }
    }

    /// Delete a session. If the session is a root, deletes its entire directory (and all child sessions).
    /// If the session is a child, deletes only that child directory.
    ///
    /// `force=true` ignores pinned protection; callers must enforce confirmations at the API/UI layer.
    pub async fn delete_session_recursive(
        &self,
        session_id: &str,
        force: bool,
    ) -> io::Result<bool> {
        self.delete_session_recursive_with_progress(session_id, force)
            .await
            .map(|result| result.deleted)
            .map_err(|failure| failure.error)
    }

    // The caller holds lifecycle/Task exclusivity. Do not trust derived index
    // rows to describe everything remove_dir_all will unlink below a Root.
    async fn canonical_root_child_ids(&self, root_id: &str) -> io::Result<Vec<String>> {
        validate_session_id(root_id)?;
        let root = self.sessions_dir.join(root_id);
        let children = root.join("children");
        for directory in [&self.sessions_dir, &root, &children] {
            match fs::symlink_metadata(directory).await {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(error) => return Err(error),
                Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
                Ok(_) => {
                    return Err(other_io_error(
                        "canonical session tree is not a real directory",
                    ))
                }
            }
        }
        let mut entries = fs::read_dir(children).await?;
        let mut ids = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_dir() {
                let id = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| other_io_error("invalid canonical Child directory name"))?;
                validate_session_id(&id)?;
                ids.push(id);
            }
        }
        ids.sort();
        Ok(ids)
    }

    /// Report the true locked subtree candidates, including children admitted
    /// after a caller's preflight and children whose Root index row is absent.
    pub async fn delete_session_recursive_with_progress(
        &self,
        session_id: &str,
        force: bool,
    ) -> Result<SessionDeletionResult, CleanupFailure> {
        let lifecycle = self.lock_session_lifecycle_exclusive().await?;
        let runtime_task = self.lock_runtime_task_transaction_exclusive().await?;
        let guards = Arc::new(SessionDeletionGuards {
            runtime_task,
            _lifecycle: lifecycle,
        });
        self.recover_all_runtime_task_transactions_locked(&guards.runtime_task)
            .await?;
        self.recover_all_session_copy_transactions_locked().await?;
        validate_session_id(session_id)?;
        let mut candidate_session_ids: Vec<String> = self
            .index
            .read()
            .await
            .sessions
            .values()
            .filter(|entry| entry.id == session_id || entry.root_session_id == session_id)
            .map(|entry| entry.id.clone())
            .collect();
        candidate_session_ids.push(session_id.to_string());
        match self.canonical_root_child_ids(session_id).await {
            Ok(children) => candidate_session_ids.extend(children),
            Err(error) => {
                return Err(CleanupFailure {
                    error,
                    candidate_session_ids,
                })
            }
        }
        candidate_session_ids.sort();
        candidate_session_ids.dedup();
        match self
            .delete_session_recursive_locked(session_id, force, &guards)
            .await
        {
            Ok(deleted) => Ok(SessionDeletionResult {
                deleted,
                candidate_session_ids,
            }),
            Err(error) => Err(CleanupFailure {
                error,
                candidate_session_ids,
            }),
        }
    }

    async fn remove_child_directory(
        &self,
        directory: &Path,
        guards: &Arc<SessionDeletionGuards>,
        tree: &Arc<ActorTreeWriteGuard>,
        session: &Arc<SessionWriteGuard>,
    ) -> io::Result<()> {
        let directory = directory.to_path_buf();
        let guards = Arc::clone(guards);
        let tree = Arc::clone(tree);
        let session = Arc::clone(session);
        #[cfg(test)]
        let hook = self.child_delete_hook.lock().unwrap().clone();
        tokio::task::spawn_blocking(move || {
            // Tokio filesystem jobs outlive a cancelled waiter or runtime.
            // Retain the acquired guards until this physical removal ends.
            let _guards = guards;
            let _tree = tree;
            let _session = session;
            #[cfg(test)]
            let _finished = hook.as_ref().map(|hook| hook.enter());
            std::fs::remove_dir_all(directory)
        })
        .await
        .map_err(|_| other_io_error("background task failed"))?
    }

    async fn delete_session_recursive_locked(
        &self,
        session_id: &str,
        force: bool,
        guards: &Arc<SessionDeletionGuards>,
    ) -> io::Result<bool> {
        validate_session_id(session_id)?;
        let entry = self.get_index_entry(session_id).await;
        let root_birth = self.canonical_root_birth(session_id).await?;
        let revoked_directory = root_birth.is_none()
            && self.root_revocation(session_id).await?.is_some()
            && fs::try_exists(self.sessions_dir.join(session_id)).await?;
        if root_birth.is_some()
            || revoked_directory
            || entry
                .as_ref()
                .is_some_and(|entry| entry.kind == SessionKind::Root)
        {
            if !force
                && (entry.as_ref().is_some_and(|entry| entry.pinned)
                    || self
                        .load_authoritative_root_session(session_id)
                        .await?
                        .is_some_and(|root| root.pinned))
            {
                return Err(other_io_error(
                    "refusing to delete pinned session without force",
                ));
            }
            let children = self.canonical_root_child_ids(session_id).await?;
            let mut ids = children.iter().map(String::as_str).collect::<Vec<_>>();
            ids.push(session_id);
            let sessions = self.acquire_session_maintenance_locks(ids).await?;
            let scoped = Arc::new((sessions, guards.clone()));
            if !self.revoke_root_lifetime_owned(session_id, &scoped).await? {
                return Err(other_io_error(
                    "cannot revoke Root without canonical birth evidence",
                ));
            }
            remove_session_directory_owned(self.sessions_dir.join(session_id), &scoped).await?;
            let target_id = session_id.to_owned();
            let index_guards = scoped;
            let (removed, _guards) = self
                .update_index(move |index| {
                    let removed = index
                        .sessions
                        .values()
                        .filter(|entry| entry.id == target_id || entry.root_session_id == target_id)
                        .map(|entry| (entry.id.clone(), entry.rel_path.clone()))
                        .collect::<Vec<_>>();
                    for (id, _) in &removed {
                        index.sessions.remove(id);
                    }
                    Ok((removed, index_guards))
                })
                .await?;
            for (id, rel) in removed {
                self.search_index_queue.enqueue_delete(
                    &id,
                    self.abs_path_from_rel(&rel)
                        .join(SEARCH_INDEX_REVISION_FILE),
                );
            }
            return Ok(true);
        }
        let Some(entry) = entry else {
            return Ok(false);
        };

        if !force && entry.pinned {
            return Err(other_io_error(
                "refusing to delete pinned session without force",
            ));
        }

        match entry.kind {
            SessionKind::Child => {
                let session = Arc::new(self.acquire_session_maintenance_lock(session_id).await?);
                let tree = Arc::new(
                    self.acquire_actor_tree_write_guard(&entry.root_session_id)
                        .await?,
                );
                if let Some(root) = self
                    .actor_tree_root_for_child_write(&entry.root_session_id)
                    .await?
                {
                    self.bump_actor_tree_revision(&root).await?;
                }
                self.cancel_descendant_activations_before_child_delete(
                    &entry.root_session_id,
                    session_id,
                    guards,
                    &tree,
                )
                .await?;
                let abs_dir = self.abs_path_from_rel(&entry.rel_path);
                self.record_retiring_child(
                    &entry.root_session_id,
                    session_id,
                    &abs_dir,
                    &(session.clone(), tree.clone(), guards.clone()),
                )
                .await?;
                let _ = self
                    .remove_child_directory(&abs_dir, guards, &tree, &session)
                    .await;
                self.update_index_entry(
                    session_id,
                    Some(Arc::new((session, tree, guards.clone()))),
                    |row| {
                        *row = None;
                        Ok(())
                    },
                )
                .await?;
                self.search_index_queue
                    .enqueue_delete(session_id, abs_dir.join(SEARCH_INDEX_REVISION_FILE));
                Ok(true)
            }
            SessionKind::Root => unreachable!("Root deletion handled from canonical placement"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupMode {
    All,
    Empty,
    Children,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CleanupResult {
    pub deleted_count: usize,
    pub deleted_session_ids: Vec<String>,
}

#[derive(Debug)]
pub struct CleanupFailure {
    pub error: io::Error,
    /// Selected while holding the same lifecycle lock as the actual deletes.
    /// These are candidates, not proof that every ID was removed.
    pub candidate_session_ids: Vec<String>,
}

#[derive(Debug)]
pub struct SessionDeletionResult {
    pub deleted: bool,
    pub candidate_session_ids: Vec<String>,
}

impl From<io::Error> for CleanupFailure {
    fn from(error: io::Error) -> Self {
        Self {
            error,
            candidate_session_ids: Vec::new(),
        }
    }
}

/// Atomically write `bytes` to `path`: write a uniquely-named temp file in the
/// same directory, fsync it to durable storage, then atomically rename over the
/// target. A crash (OOM, panic, power loss) mid-write can therefore never leave
/// `path` truncated or half-written — a reader sees either the old content or the
/// complete new content, never a torn write. The temp is cleaned up on a write
/// failure. Shared by the persistence layers (vs. a plain `fs::write` overwrite).
/// #35.
///
/// Residuals (tracked in #166): the rename + parent directory are not fsync'd, so
/// after a power loss the file may revert to the OLD complete content (still never
/// torn), and a crash BETWEEN temp-create and rename leaks an orphan `*.tmp.*`
/// (disk litter, not corruption — no sweep yet). Windows replacement is a true
/// `MoveFileExW(REPLACE_EXISTING | WRITE_THROUGH)`, so it has no remove-first gap.
/// Task CAS/transaction paths use [`durable_atomic_write`] below, which also
/// synchronizes the published directory entry.
#[cfg(test)]
pub(crate) async fn atomic_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;

    let tmp = path.with_extension(format!("tmp.{}", Uuid::new_v4()));
    let write_result = async {
        let mut file = fs::File::create(&tmp).await?;
        file.write_all(bytes).await?;
        // fsync so the bytes are durable before the rename publishes them.
        file.sync_all().await
    }
    .await;
    if let Err(e) = write_result {
        let _ = fs::remove_file(&tmp).await;
        return Err(e);
    }
    atomic_rename(&tmp, path).await
}

async fn atomic_rename(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(not(windows))]
    {
        fs::rename(from, to).await
    }
    #[cfg(windows)]
    {
        atomic_rename_blocking(from, to)
    }
}

// Owned writer jobs retain their authority while the complete rename and
// caller-owned directory synchronization run on the same blocking worker.
fn atomic_rename_blocking(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(not(windows))]
    {
        std::fs::rename(from, to)
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };

        let source: Vec<u16> = from.as_os_str().encode_wide().chain(Some(0)).collect();
        let destination: Vec<u16> = to.as_os_str().encode_wide().chain(Some(0)).collect();
        let result = unsafe {
            MoveFileExW(
                source.as_ptr(),
                destination.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if result == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}

/// Flush the directory entry containing `path` after a create/rename/remove.
/// Unix exposes directory handles through `std`; Windows does not, so Windows
/// transaction renames use `MoveFileExW(..., MOVEFILE_WRITE_THROUGH)` above as
/// the strongest portable completion boundary available here.
async fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || std::fs::File::open(path)?.sync_all())
            .await
            .map_err(|error| other_io_error(format!("join directory sync task: {error}")))?
    }
    #[cfg(windows)]
    {
        let _ = path;
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        Ok(())
    }
}

async fn sync_parent_directory_entry(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no parent"))?;
    sync_directory(parent).await
}

fn sync_parent_directory_entry_blocking(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no parent"))?;
        std::fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

async fn owned_filesystem_job<T: Send + 'static>(
    guard: &(impl Clone + Send + Sync + 'static),
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let guard = guard.clone();
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        operation()
    })
    .await
    .map_err(io::Error::other)?
}

async fn rename_owned(
    from: &Path,
    to: &Path,
    guard: &(impl Clone + Send + Sync + 'static),
) -> io::Result<()> {
    let from = from.to_path_buf();
    let to = to.to_path_buf();
    owned_filesystem_job(guard, move || {
        atomic_rename_blocking(&from, &to)?;
        if from.parent() != to.parent() {
            sync_parent_directory_entry_blocking(&from)?;
        }
        sync_parent_directory_entry_blocking(&to)
    })
    .await
}

async fn remove_session_directory_owned(
    directory: PathBuf,
    guard: &(impl Clone + Send + Sync + 'static),
) -> io::Result<()> {
    owned_filesystem_job(guard, move || match std::fs::remove_dir_all(&directory) {
        Ok(()) => sync_parent_directory_entry_blocking(&directory),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    })
    .await
}

async fn durable_copy_file(source: &Path, target: &Path) -> io::Result<u64> {
    let copied = fs::copy(source, target).await?;
    fs::File::open(target).await?.sync_all().await?;
    Ok(copied)
}

/// Decode a trusted, local Session Main and its committed histories for
/// offline inspection. This blocking read does not overlay runtime.json or
/// check actor authority. Use Storage::load_session for live requests.
pub fn read_session_main_snapshot_bounded(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    if !history_log::is_main(path) || !std::fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular session.json",
        ));
    }
    let bytes = cold_main::read_blocking(path, limit)?;
    compact_main::validate_full_main(&bytes)?;
    Ok(bytes)
}

#[cfg(feature = "test-utils")]
pub fn read_session_main_snapshot(path: &Path) -> io::Result<Vec<u8>> {
    read_session_main_snapshot_bounded(path, usize::MAX)
}

/// Transaction-only durable replacement. Unlike ordinary sidecar writes, the
/// temp contents and the published directory entry are both synchronized
/// before this returns. Windows uses a true replace-existing primitive, never
/// the target-loss-prone remove-then-rename fallback.
pub(crate) async fn durable_atomic_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;

    if history_log::is_main(path) {
        let path = path.to_owned();
        let bytes = bytes.to_owned();
        return tokio::task::spawn_blocking(move || {
            durable_atomic_write_blocking(&path, &bytes, |_| Ok(()))
        })
        .await?;
    }
    let tmp = path.with_extension(format!("durable.tmp.{}", Uuid::new_v4()));
    let write_result = async {
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)
            .await?;
        file.write_all(bytes).await?;
        file.sync_all().await
    }
    .await;
    if let Err(error) = write_result {
        let _ = fs::remove_file(&tmp).await;
        return Err(error);
    }
    if let Err(error) = atomic_rename(&tmp, path).await {
        let _ = fs::remove_file(&tmp).await;
        return Err(error);
    }
    sync_parent_directory_entry(path).await
}

fn gated_replace(
    path: &Path,
    bytes: &[u8],
    gate: &bamboo_domain::AdmissionGate,
) -> io::Result<bamboo_domain::AdmissionCommit<()>> {
    use std::io::Write;

    let mut history = history_log::is_main(path)
        .then(|| history_log::prepare(path, bytes))
        .transpose()?;
    let staging = path.with_extension(format!("staged.{}", Uuid::new_v4()));
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&staging)?;
        file.write_all(history.as_ref().map_or(bytes, |log| log.main.as_slice()))?;
        file.sync_all()?;
        drop(file);
        match gate.commit(|| {
            atomic_rename_blocking(&staging, path)?;
            if let Some(log) = history.as_mut() {
                log.published();
            }
            Ok::<_, io::Error>(sync_parent_directory_entry_blocking(path))
        })? {
            bamboo_domain::AdmissionCommit::Committed(sync) => {
                sync?;
                if let Some(log) = history {
                    log.durable();
                }
                Ok(bamboo_domain::AdmissionCommit::Committed(()))
            }
            bamboo_domain::AdmissionCommit::Cancelled => {
                Ok(bamboo_domain::AdmissionCommit::Cancelled)
            }
            bamboo_domain::AdmissionCommit::AlreadyCommitted => {
                Ok(bamboo_domain::AdmissionCommit::AlreadyCommitted)
            }
        }
    })();
    if !matches!(result, Ok(bamboo_domain::AdmissionCommit::Committed(()))) {
        let _ = std::fs::remove_file(staging);
    }
    result
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DurableWritePhase {
    BeforeReplace,
    AfterReplace,
    #[cfg(test)]
    BeforeErrorCleanup,
}

/// Owned authority and Task writes run the complete replacement in one blocking job.
/// Its caller owns the lock holder across temp creation, sync, publication,
/// directory sync and error cleanup; no filesystem subtask can outlive it.
fn durable_atomic_write_blocking(
    path: &Path,
    bytes: &[u8],
    publication_hook: impl FnMut(DurableWritePhase) -> io::Result<()>,
) -> io::Result<()> {
    let history = history_log::is_main(path)
        .then(|| history_log::prepare(path, bytes))
        .transpose()?;
    replace_blocking(path, bytes, history, publication_hook)
}

fn replace_blocking(
    path: &Path,
    bytes: &[u8],
    history: Option<history_log::Pending>,
    publication_hook: impl FnMut(DurableWritePhase) -> io::Result<()>,
) -> io::Result<()> {
    StagedReplacement::prepare(path, bytes, history)?.publish(publication_hook)
}

/// A staged rename or an in-memory checkpoint. Only publish() can make
/// either authoritative. Dropping the stage rolls back unpublished rows.
enum Replacement {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    Revision(search_revision::Append),
    Rename(PathBuf),
    Append(checkpoint_log::Append),
    Published,
}
struct StagedReplacement {
    path: PathBuf,
    action: Replacement,
    history: Option<history_log::Pending>,
}

impl Drop for StagedReplacement {
    fn drop(&mut self) {
        if let Replacement::Rename(path) = &self.action {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl StagedReplacement {
    fn is_search_marker(path: &Path) -> bool {
        path.file_name() == Some(std::ffi::OsStr::new(SEARCH_INDEX_REVISION_FILE))
    }

    fn prepare(
        path: &Path,
        bytes: &[u8],
        history: Option<history_log::Pending>,
    ) -> io::Result<Self> {
        Self::prepare_for_publication(path, bytes, history, |file| file.sync_all())
    }

    fn prepare_for_publication(
        path: &Path,
        bytes: &[u8],
        history: Option<history_log::Pending>,
        order_data: impl FnOnce(&std::fs::File) -> io::Result<()>,
    ) -> io::Result<Self> {
        use std::io::Write;
        let tmp = path.with_extension(format!("durable.tmp.{}", Uuid::new_v4()));
        let file = std::fs::File::options()
            .create_new(true)
            .write(true)
            .open(&tmp)?;
        let staged = Self {
            path: path.to_owned(),
            action: Replacement::Rename(tmp),
            history,
        };
        let mut file = file;
        file.write_all(
            staged
                .history
                .as_ref()
                .map_or(bytes, |log| log.main.as_slice()),
        )?;
        // The search marker is a derived fence regenerated at startup.
        // Keep its guarded atomic rename, without either durability barrier.
        if !Self::is_search_marker(path) {
            order_data(&file)?;
        }
        Ok(staged)
    }

    fn publish(
        self,
        publication_hook: impl FnMut(DurableWritePhase) -> io::Result<()>,
    ) -> io::Result<()> {
        let sync = !Self::is_search_marker(&self.path);
        self.publish_with_directory_sync(sync, publication_hook)
    }

    fn publish_with_directory_sync(
        mut self,
        sync_directory: bool,
        mut publication_hook: impl FnMut(DurableWritePhase) -> io::Result<()>,
    ) -> io::Result<()> {
        #[cfg(not(unix))]
        let _ = sync_directory;
        let path = &self.path;
        if matches!(self.action, Replacement::Append(_)) {
            let Replacement::Append(append) =
                std::mem::replace(&mut self.action, Replacement::Published)
            else {
                unreachable!()
            };
            return append.commit(
                self.history.take().expect("checkpoint history"),
                publication_hook,
            );
        }
        let result = (|| {
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            if let Replacement::Revision(append) = &mut self.action {
                publication_hook(DurableWritePhase::BeforeReplace)?;
                append.commit(path)?;
                return publication_hook(DurableWritePhase::AfterReplace);
            }
            let Replacement::Rename(tmp) = &self.action else {
                unreachable!()
            };
            publication_hook(DurableWritePhase::BeforeReplace)?;
            #[cfg(not(windows))]
            std::fs::rename(tmp, path)?;
            #[cfg(windows)]
            {
                use std::os::windows::ffi::OsStrExt;
                use windows_sys::Win32::Storage::FileSystem::{
                    MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
                };
                let source: Vec<u16> = tmp.as_os_str().encode_wide().chain(Some(0)).collect();
                let destination: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
                if unsafe {
                    MoveFileExW(
                        source.as_ptr(),
                        destination.as_ptr(),
                        MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
                    )
                } == 0
                {
                    return Err(io::Error::last_os_error());
                }
            }
            self.action = Replacement::Published;
            if let Some(log) = self.history.as_mut() {
                log.published();
            }
            publication_hook(DurableWritePhase::AfterReplace)?;
            #[cfg(unix)]
            if sync_directory {
                std::fs::File::open(path.parent().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "path has no parent")
                })?)?
                .sync_all()?;
            }
            if let Some(log) = self.history.take() {
                log.durable();
            }
            Ok(())
        })();
        #[cfg(test)]
        if result.is_err() {
            let _ = publication_hook(DurableWritePhase::BeforeErrorCleanup);
        }
        result
    }
}

/// Durably remove an active recovery marker without relying on directory
/// unlink persistence. The marker is first renamed to an extension the scanner
/// never treats as active; a resurrected cleanup tombstone is therefore inert.
async fn durable_deactivate_recovery_marker(path: &Path) -> io::Result<()> {
    let tombstone = path.with_extension(format!("removed.{}", Uuid::new_v4()));
    atomic_rename(path, &tombstone).await?;
    sync_parent_directory_entry(&tombstone).await?;

    // Once the rename above is durable, cleanup cannot affect recovery
    // correctness. A power-loss-resurrected tombstone remains non-scannable.
    if fs::remove_file(&tombstone).await.is_ok() {
        let _ = sync_parent_directory_entry(&tombstone).await;
    }
    Ok(())
}

fn parse_data_url_base64(url: &str) -> Option<(String, String)> {
    // data:<mime>;base64,<data...>
    let trimmed = url.trim();
    if !trimmed.starts_with("data:") {
        return None;
    }
    let trimmed = trimmed.strip_prefix("data:")?;
    let (header, data) = trimmed.split_once(',')?;
    if !header.contains(";base64") {
        return None;
    }
    let mime = header.split(';').next()?.trim().to_string();
    Some((mime, data.trim().to_string()))
}

fn mime_to_extension(mime: &str) -> Option<&'static str> {
    match mime.trim().to_ascii_lowercase().as_str() {
        "image/png" => Some("png"),
        "image/jpeg" => Some("jpg"),
        "image/webp" => Some("webp"),
        "image/gif" => Some("gif"),
        "image/bmp" => Some("bmp"),
        _ => None,
    }
}

fn extension_to_mime(ext: &str) -> Option<&'static str> {
    match ext.trim().to_ascii_lowercase().as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "webp" => Some("image/webp"),
        "gif" => Some("image/gif"),
        "bmp" => Some("image/bmp"),
        _ => None,
    }
}

impl SessionStoreV2 {
    pub(crate) async fn load_session_unlocked(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Session>> {
        validate_session_id(session_id)?;
        let Some(path) = self.session_json_path(session_id).await? else {
            self.ensure_no_unindexed_root(session_id).await?;
            return Ok(None);
        };
        let session = match Self::load_session_main_at(&path).await {
            Ok((session, _)) => session,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.ensure_no_unindexed_root(session_id).await?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        self.finish_session_read(session_id, session).await
    }

    async fn load_session_main_at(
        path: &Path,
    ) -> io::Result<(Session, Option<compact_main::CompactMainAuthority>)> {
        Self::read_validated_main(path, |raw| serde_json::from_str(raw)).await
    }

    async fn read_validated_main<T>(
        path: &Path,
        decode: fn(&str) -> serde_json::Result<T>,
    ) -> io::Result<(T, Option<compact_main::CompactMainAuthority>)> {
        let raw = cold_main::read_text(path).await?;
        let authority = compact_main::validate_full_main(raw.as_bytes())?;
        let session = decode(&raw)
            .map_err(|error| other_io_error(format!("invalid session.json: {error}")))?;
        Ok((session, authority))
    }

    async fn read_checked_runtime_sidecar(
        &self,
        session_id: &str,
        main: &Session,
    ) -> io::Result<Option<Session>> {
        let sidecar = if let Some(path) = self.runtime_json_path(session_id).await? {
            Self::read_runtime_sidecar_boxed_at(&path, session_id)
                .await?
                .map(|side| *side)
        } else {
            None
        };
        supervisor::validate_overlay(main, sidecar.as_ref())?;
        self.validate_root_tool_authority_overlay(session_id, main, sidecar.as_ref())
            .await?;
        Ok(sidecar)
    }

    async fn finish_session_read(
        &self,
        session_id: &str,
        session: Session,
    ) -> io::Result<Option<Session>> {
        self.finish_session_read_with(session_id, session, None::<()>)
            .await
            .map(|read| read.map(|(session, _)| session))
    }

    async fn finish_session_read_with<T>(
        &self,
        session_id: &str,
        mut session: Session,
        mut original_main_projection: Option<T>,
    ) -> io::Result<Option<(Session, Option<T>)>> {
        const PAIR_ATTEMPTS: usize = 3;
        for attempt in 0..PAIR_ATTEMPTS {
            if !self.session_lifetime_is_live(&session).await? {
                return Ok(None);
            }
            let sidecar = self
                .read_checked_runtime_sidecar(session_id, &session)
                .await?;
            if !sidecar
                .as_ref()
                .is_some_and(|side| !resident_idle_assignment::views_match(&session, side))
            {
                let mut session = overlay_runtime_sidecar(session, sidecar);
                // Drop a stale pre-#180 Root token_budget cache so it re-resolves (#230).
                session.clear_stale_root_token_budget();
                return Ok(Some((session, original_main_projection)));
            }
            if attempt + 1 == PAIR_ATTEMPTS {
                break;
            }
            let Some(path) = self.session_json_path(session_id).await? else {
                return Ok(None);
            };
            let (newer_main, _) = Self::load_session_main_at(&path).await?;
            if newer_main.created_at != session.created_at {
                return Ok(None);
            }
            original_main_projection = None;
            session = newer_main;
        }
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "resident assignment changed during read",
        ))
    }
    async fn save_runtime_state_with_owner(
        &self,
        session: &Session,
        owner: Option<&bamboo_domain::storage::RootActorRuntimeWrite>,
        publish: Option<bamboo_domain::storage::RootActorRuntimePublisher>,
    ) -> io::Result<()> {
        self.save_runtime_state_with_owner_and_inherited(session, owner, publish, None)
            .await
            .map(|_| ())
    }

    async fn reconcile_inherited_runtime_snapshot(
        &self,
        session: &Session,
        inherited: &bamboo_domain::InheritedChildWait,
        runtime_only: bool,
    ) -> io::Result<Session> {
        inherited.validate_session(session)?;
        let latest = if runtime_only {
            self.load_runtime_control_plane_unchecked(&session.id)
                .await?
        } else {
            self.load_session_unlocked(&session.id).await?
        }
        .ok_or_else(|| {
            io::Error::other(bamboo_domain::SessionAuthorityConflict(
                "inherited child wait session disappeared".into(),
            ))
        })?;
        let mut reconciled = session.clone();
        crate::session_merge::reconcile_inherited_child_wait(&mut reconciled, &latest, inherited)?;
        Ok(reconciled)
    }

    async fn save_runtime_state_with_owner_and_inherited(
        &self,
        session: &Session,
        owner: Option<&bamboo_domain::storage::RootActorRuntimeWrite>,
        publish: Option<bamboo_domain::storage::RootActorRuntimePublisher>,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
    ) -> io::Result<Option<Session>> {
        // Fast path: write ONLY the small runtime sidecar (no messages), leaving
        // session.json — which carries the full conversation history — untouched.
        // Legacy sessions retain O(1) I/O in conversation length. Initialized
        // Actor protection compares actual durable context, including main birth.
        validate_session_id(&session.id)?;
        let mut rel = self.resolve_rel_path(&session.id).await;
        if rel.is_none() && session.kind == SessionKind::Root {
            // The index is only a hint. Another Store may have created this
            // Root since our index loaded. Keep the existing Root on the
            // runtime path so a context update cannot overwrite its history.
            // Either canonical file is enough to select this path, never to
            // authorize it: the final guard requires the complete valid pair.
            let directory = self.sessions_dir.join(&session.id);
            for file in ["session.json", RUNTIME_SIDECAR_FILE] {
                match fs::symlink_metadata(directory.join(file)).await {
                    Ok(_) => {
                        rel = Some(Self::root_rel_path(&session.id));
                        break;
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
        let Some(rel) = rel else {
            // Session was never fully persisted yet — fall back to a full save so
            // session.json and the index get created. Deliberately acquire no
            // shared Task guard before this call: `save_session` owns that
            // boundary, avoiding a same-instance shared-lock re-entry.
            if owner.is_some() || inherited.is_some() {
                return Err(root_actor_runtime::conflict(
                    "Root runtime source is missing",
                ));
            }
            return self.save_session(session).await.map(|_| None);
        };
        let total_started = Instant::now();
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self
            .acquire_session_write_lock(&session.id, SaveKind::Runtime)
            .await?;
        let guards = DefaultWriterGuards::shared_with_root_actor(
            lifecycle,
            runtime_task,
            session_write,
            owner.map(|owner| {
                self.root_executions
                    .proof(self.sessions_dir.join(&session.id), owner)
            }),
        );
        self.save_runtime_state_after_lock(
            session,
            &rel,
            total_started,
            &guards,
            publish,
            inherited,
        )
        .await
    }

    /// Reuse the runtime publication protocol after the caller owns the same
    /// lifecycle, Task and physical Session guards as the ordinary writer.
    async fn save_runtime_state_after_lock(
        &self,
        session: &Session,
        rel: &str,
        total_started: Instant,
        guards: &Arc<DefaultWriterGuards>,
        publish: Option<bamboo_domain::RootActorRuntimePublisher>,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
    ) -> io::Result<Option<Session>> {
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

        let reconciled = match inherited {
            Some(inherited) => Some(
                self.reconcile_inherited_runtime_snapshot(session, inherited, true)
                    .await?,
            ),
            None => None,
        };
        let session = reconciled.as_ref().unwrap_or(session);
        let (normalized, previous) = self
            .normalize_terminal_runtime_write(session, rel, guards)
            .await?;
        let session = &normalized;
        self.check_root_birth_guards(session, guards, false).await?;
        self.check_default_or_root_actor_context(
            session,
            &self.abs_path_from_rel(rel),
            false,
            guards,
        )
        .await?;
        self.validate_authority_for_save(session).await?;
        self.validate_root_context_for_save(session).await?;
        let child_base = self
            .validate_child_project_for_write(session, false, Some(rel))
            .await?;
        self.reject_regressing_runtime_task(session).await?;
        // Keep existing Actor/authority refusals typed before the additional
        // strict read. Compatibility still precedes all physical/index writes.
        // Main owns the behavior contract. A stale compatible caller and
        // sidecar cannot authorize a checkpoint over a future Main. Reuse the
        // internal strict reader while these physical writer guards are held;
        // the public admission reader would acquire the same locks again.
        // Legacy runtime-only saves now inspect Main too: this correctness
        // check reads/decodes history and is not an O(1) checkpoint promise.
        let expected_root_id = if session.kind == SessionKind::Root {
            session.id.as_str()
        } else {
            session.root_session_id.as_str()
        };
        // Reopening a permission prompt requires the original occurrence in
        // history. Otherwise this guard needs only validated control fields.
        // The publisher below always reads the complete committed transcript.
        let directory = self.abs_path_from_rel(rel);
        let durable = match (guards.root_actor.as_ref(), child_base) {
            (_, Some(child)) => {
                // The birth check already performed the strict Main read under
                // this writer. The runtime overlay, lifetime and proofs still
                // have to be checked, including any pending permission prompt.
                let main = Self::decode_strict_main(&child.main, false)?;
                boxed_for_debug(|| {
                    self.finish_strict_view(
                        &directory,
                        &session.id,
                        session.kind,
                        expected_root_id,
                        main,
                        StrictRuntimeSource::VerifiedChild(child.runtime),
                    )
                })
                .await?
            }
            (Some(proof), None) if session.pending_question.is_none() => {
                let main = proof.runtime_guard_main(&directory).await?;
                boxed_for_debug(|| {
                    self.finish_strict_view(
                        &directory,
                        &session.id,
                        session.kind,
                        expected_root_id,
                        main,
                        StrictRuntimeSource::Disk { control_main: None },
                    )
                })
                .await?
            }
            _ => {
                self.load_session_from_dir_strict(
                    &directory,
                    &session.id,
                    session.kind,
                    expected_root_id,
                )
                .await?
            }
        };
        if let Some(durable) = durable {
            reject_incompatible_session_write(&durable)?;
            reject_conversation_generation_change(session, &durable)?;
            resident_idle_assignment::reject_regressing_assignment(&durable, session, false)?;
            crate::session_merge::reject_stale_permission_response(&durable, session, true, None)?;
            let marker_key = bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY;
            let marker = durable.metadata.get(marker_key);
            if (marker.is_some() || session.metadata.contains_key(marker_key))
                && (marker != session.metadata.get(marker_key)
                    || !crate::session_merge::same_permission_response_control(&durable, session))
            {
                return Err(root_actor_runtime::conflict(
                    "pending permission response control changed",
                ));
            }
        }
        // Normalization read the effective sidecar under the same physical
        // writer guards. The strict Main/runtime checks above still apply.
        let previous = previous.as_deref();
        if let Some(previous) = previous {
            reject_incompatible_session_write(previous)?;
            reject_conversation_generation_change(session, previous)?;
            // Runtime does not own Main's stamp. Legacy absence and v1 have
            // identical semantics; never turn this compatible pair into a
            // false conflict or rewrite Main from the runtime-only path.
            if session.session_version != previous.session_version
                && !bamboo_domain::same_session_tool_contract(
                    session.session_version,
                    previous.session_version,
                )
            {
                reject_session_version_change(session, previous)?;
            }
        }
        if session.kind == SessionKind::Root && self.get_index_entry(&session.id).await.is_none() {
            let globally_indexed = self
                .session_list_index
                .entry(&session.id)
                .await?
                .is_some_and(|entry| {
                    entry.kind == SessionKind::Root
                        && entry.root_session_id == session.id
                        && entry.rel_path == Self::root_rel_path(&session.id)
                });
            if !globally_indexed {
                // A cold, indexless Root may be damaged. Check its complete pair
                // before publishing even a runtime checkpoint. The established
                // indexed path remains bounded independently of transcript size.
                self.load_authoritative_root_session(&session.id)
                    .await
                    .map_err(|error| {
                        io::Error::new(
                            io::ErrorKind::WouldBlock,
                            bamboo_domain::SessionAuthorityConflict(format!(
                                "Root canonical index recovery unavailable: {error}"
                            )),
                        )
                    })?
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::WouldBlock,
                            bamboo_domain::SessionAuthorityConflict(
                                "Root canonical index recovery is missing".into(),
                            ),
                        )
                    })?;
            }
        }
        let abs_dir = self.abs_path_from_rel(rel);
        let mut stages = SaveStageDurations::default();
        let serialization_started = Instant::now();
        let runtime_snapshot =
            Self::runtime_snapshot_for_write(session, previous, guards.root_actor.as_ref());
        let runtime_bytes = serde_json::to_vec_pretty(&runtime_snapshot)
            .map_err(|error| other_io_error(error.to_string()))?;
        stages.serialization = serialization_started.elapsed();
        let serialized_bytes = runtime_bytes.len();
        let root_id = Self::actor_tree_write_root(session);
        let tree = self.acquire_actor_tree_write_guard(root_id).await?;
        guards.hold_tree(tree);
        let tree_projection_changed = previous
            .and_then(|side| actor_tree_runtime_projection(side, session))
            .as_ref()
            != Some(&actor_tree_session_projection(session))
            || self
                .actor_tree_runtime_availability_changed(session, &abs_dir, runtime_bytes.len())
                .await?;
        if tree_projection_changed {
            let root = if session.kind == SessionKind::Root {
                Some(session.clone())
            } else {
                self.actor_tree_root_for_child_write(root_id).await?
            };
            if let Some(root) = root.as_ref() {
                self.bump_actor_tree_revision(root).await?;
            }
        }
        let filesystem_started = Instant::now();
        self.write_default_bytes(&abs_dir.join(RUNTIME_SIDECAR_FILE), runtime_bytes, guards)
            .await?;
        stages.filesystem_commit = filesystem_started.elapsed();

        // Reflect runtime-only changes to fields exposed by the list API.
        let workspace_path = session
            .workspace_path_meta()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let project_id = normalized_project_id(session);
        let waits = runtime_snapshot.persisted_wait_presence();
        // A different store may have registered a wait after this store
        // cached its index. Compare the previous durable sidecar too, so a
        // clear still updates the shared row when our cached row says no wait.
        let waits_changed = previous.is_none_or(|saved| saved.persisted_wait_presence() != waits);
        let runtime_index_changed = waits_changed
            || self.get_index_entry(&session.id).await.is_none_or(|entry| {
                entry.workspace_path != workspace_path
                    || entry.project_id != project_id
                    || (entry.waiting_for_children, entry.waiting_for_bash) != waits
            });
        if runtime_index_changed {
            let index_started = Instant::now();
            let index_updated = self
                .session_list_index
                .edit_cached(&session.id, move |entry| {
                    entry.workspace_path = workspace_path;
                    entry.project_id = project_id;
                    (entry.waiting_for_children, entry.waiting_for_bash) = waits;
                })
                .await;
            if index_updated.is_none() && session.kind == SessionKind::Root {
                // Exceptional recovery of a globally missing index entry must
                // preserve the real history count, not the caller's snapshot.
                // This index recovery reads main too. Legacy runtime saves
                // without Actor authority retain the transcript-independent path.
                let authoritative = self
                    .load_authoritative_root_session(&session.id)
                    .await
                    .map_err(|error| {
                        io::Error::new(
                            io::ErrorKind::WouldBlock,
                            bamboo_domain::SessionAuthorityConflict(format!(
                                "Root canonical index recovery unavailable: {error}"
                            )),
                        )
                    })?
                    .ok_or_else(|| {
                        other_io_error("runtime Root disappeared during index repair")
                    })?;
                self.repair_index_from_authoritative_session(
                    &authoritative,
                    rel.to_string(),
                    guards.clone(),
                )
                .await?;
            }
            stages.index_publication = index_started.elapsed();
        }
        let index_entry_count = self.index.read().await.sessions.len();
        let total = total_started.elapsed();
        self.persistence_metrics.record_save(
            SaveKind::Runtime,
            total,
            stages,
            serialized_bytes,
            session.messages.len(),
            index_entry_count,
        );
        tracing::debug!(
            target: "bamboo.session_persistence",
            session_id = %session.id,
            save_type = "runtime",
            phase = "durable_commit",
            serialized_bytes,
            message_count = session.messages.len(),
            index_entry_count,
            total_ms = total.as_millis() as u64,
            "session runtime-state commit completed"
        );
        // Publication revalidates and reads the committed Root independently.
        // The normalized input can release its transcript before that read.
        drop(normalized);
        if let Some(publish) = publish {
            self.publish_root_actor_runtime(guards, publish).await?;
        }
        Ok(reconciled)
    }

    async fn save_session_after_lock(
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
    async fn save_session_after_lock_with_metadata_edit(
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

    async fn commit_full_save(
        &self,
        mut save: Box<FullSaveState>,
        total_started: Instant,
        guards: &Arc<DefaultWriterGuards>,
        mutation: Option<MetadataEdit>,
    ) -> io::Result<Option<Session>> {
        boxed_for_debug(|| Self::reconcile_full_save(&mut save, guards)).await?;
        boxed_for_debug(|| self.publish_full_save(&mut save, total_started, guards, mutation)).await
    }

    async fn read_full_save_state(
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
        let child_base = self
            .validate_child_project_for_write(session, true, None)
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
        // Reuse only the snapshot verified under this physical writer.
        // Partial creations still require the canonical lookup.
        let mut child_runtime_bytes = None;
        let previous = match (validated_root, child_base) {
            (Some(main), _) => Ok(*main),
            (None, Some(child)) => {
                child_runtime_bytes = Some(child.runtime);
                serde_json::from_str(&child.main)
                    .map_err(|error| other_io_error(format!("invalid session.json: {error}")))
            }
            (None, None) => cold_main::read_text(&current_main).await.and_then(|raw| {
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
            candidate: Arc::new(normalized),
            previous_main,
            previous_sidecar,
            child_runtime_bytes,
        }))
    }

    async fn reconcile_full_save(
        save: &mut FullSaveState,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<()> {
        let normalized = Arc::make_mut(&mut save.candidate);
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

    async fn publish_full_save(
        &self,
        save: &mut FullSaveState,
        total_started: Instant,
        guards: &Arc<DefaultWriterGuards>,
        edit: Option<MetadataEdit>,
    ) -> io::Result<Option<Session>> {
        let publication_started = Instant::now();
        let persisted = Arc::make_mut(&mut save.candidate);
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
        let session = save.candidate.as_ref();
        let runtime_snapshot =
            Self::runtime_snapshot_for_write(session, previous_sidecar.as_ref(), None);
        let runtime_bytes = serde_json::to_vec_pretty(&runtime_snapshot)?;
        let serialized_bytes = runtime_bytes
            .len()
            .saturating_add(session_bytes.len())
            .saturating_add(rows.as_ref().map_or(0, |rows| rows.len().saturating_sub(1)));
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
                .clone_from(&session.provider_transcript);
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
        let mut birth_metadata = None;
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
            use default_actor_context::StageMode;
            // Only an existing, fenced and running Child may retain its short
            // append inside Main. Finalization, input admission and ordinary
            // full saves materialize the suffix in the physical stream.
            let normal = if incremental {
                StageMode::ActiveRoot
            } else {
                StageMode::Replace
            };
            let main_mode = if guards.child_actor.is_some()
                && guards.child_input.is_none()
                && session.kind == SessionKind::Child
                && session.authority_identity.is_ordinary()
                && session.pending_question.is_none()
                && previous_version.is_some()
                && mutation.is_none()
                && session
                    .agent_runtime_state
                    .as_ref()
                    .is_some_and(|s| s.status == bamboo_domain::AgentStatusState::Running)
            {
                StageMode::ActiveChild
            } else {
                normal
            };
            let manifest_len = session_bytes.len();
            // Only a running, fenced Child can reuse an already durable
            // sidecar. Compare the exact bytes read under this writer, not
            // an overlaid or metadata-normalized Session. Main and the search
            // revision always complete their ordinary fenced publication.
            let reuse_child = main_mode == StageMode::ActiveChild
                && save.child_runtime_bytes.as_deref() == Some(runtime_bytes.as_slice());
            let write_runtime = async {
                if reuse_child {
                    tracing::debug!(target: "bamboo.session_persistence", phase="child_runtime_reuse", "Child runtime already matches");
                    return Ok(());
                }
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
            // The presentation file for a new ordinary session is independent
            // of the transcript. Prepare its private temp file concurrently,
            // then publish it at the existing fence after Main. A failed or
            // cancelled save drops the staged replacement with its guards.
            let stage_birth = async {
                if previous_version.is_some()
                    || mutation.is_some()
                    || profile
                    || !session.authority_identity.is_ordinary()
                    || root_proof_prepared
                    || supervisor_proof_prepared
                {
                    return Ok::<_, io::Error>(None);
                }
                Self::stage_default_write(
                    &abs_dir.join(session_metadata::FILE_NAME),
                    session_metadata::encode(session, None)?,
                    None,
                    guards,
                    StageMode::Replace,
                )
                .await
                .map(Some)
            };
            let (sidecar, main, search, metadata) = tokio::join!(
                write_runtime,
                Self::stage_default_write(&path, session_bytes, rows, guards, main_mode),
                Self::stage_default_write(
                    &revision_path,
                    revision.as_bytes().to_vec(),
                    None,
                    guards,
                    normal
                ),
                stage_birth,
            );
            sidecar?;
            birth_metadata = metadata?;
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
            self.commit_root_tool_proof_after_full_save(&abs_dir, session, guards)
                .await?;
            self.maybe_fail_root_tool_proof(root_context::RootToolProofFault::Committed)?;
        }
        if supervisor_proof_prepared {
            self.commit_supervisor_proof_after_full_save(&abs_dir, session, guards)
                .await?;
            self.maybe_fail_supervisor_proof(supervisor_proof::SupervisorProofFault::Committed)?;
        }
        if let Some((path, bytes)) = profile_observation {
            self.write_default_bytes(&path, bytes, guards).await?;
        }
        if let Some(staged) = birth_metadata {
            self.publish_staged_default(staged).await?;
            tracing::debug!(target: "bamboo.session_persistence", phase = "birth_metadata",
                "Published pre-staged session metadata after Main");
        } else if mutation.is_some() || previous_version.is_none() {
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
            let snapshot = save.search_snapshot(presentation_candidate.as_ref());
            let generation =
                self.search_index_queue
                    .enqueue_snapshot(snapshot, revision_path, revision);
            self.publish_recent_history(&path, session).await;
            generation
        };
        stages.search_enqueue = enqueue_started.elapsed();
        let index_entry_count = self.index.read().await.sessions.len();
        self.persistence_metrics
            .record_provider_transcript(&save.candidate.provider_transcript);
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

#[async_trait::async_trait]
impl Storage for SessionStoreV2 {
    fn root_checkpoint_writer(&self) -> Option<&dyn bamboo_domain::RootCheckpointWriter> {
        Some(self)
    }

    async fn save_test_attempt(
        &self,
        scope: &bamboo_domain::storage::DerivedSessionScope,
        project: &str,
        attempt: bamboo_domain::storage::TestAttempt,
    ) -> io::Result<()> {
        self.test_attempts(scope, project, Some(attempt))
            .await
            .map(|_| ())
    }

    async fn load_test_attempts(
        &self,
        scope: &bamboo_domain::storage::DerivedSessionScope,
        project: &str,
    ) -> io::Result<Vec<bamboo_domain::storage::TestAttempt>> {
        self.test_attempts(scope, project, None).await
    }

    async fn save_repair_case(
        &self,
        scope: &bamboo_domain::storage::DerivedSessionScope,
        project: &str,
        case: bamboo_domain::storage::RepairCase,
    ) -> io::Result<()> {
        self.repair_cases(scope, project, Some(case))
            .await
            .map(|_| ())
    }

    async fn load_repair_cases(
        &self,
        scope: &bamboo_domain::storage::DerivedSessionScope,
        project: &str,
    ) -> io::Result<Vec<bamboo_domain::storage::RepairCase>> {
        self.repair_cases(scope, project, None).await
    }

    async fn load_summary_segments(
        &self,
        scope: &bamboo_domain::storage::SummarySegmentScope,
    ) -> io::Result<Vec<bamboo_domain::storage::SummarySegment>> {
        self.summary_segments(scope, None).await
    }

    async fn save_summary_segment(
        &self,
        scope: &bamboo_domain::storage::SummarySegmentScope,
        segment: bamboo_domain::storage::SummarySegment,
    ) -> io::Result<()> {
        self.summary_segments(scope, Some(segment))
            .await
            .map(|_| ())
    }

    async fn begin_host_run(&self, expected: &Session, run_id: &str) -> io::Result<()> {
        self.begin_host_run_impl(expected, run_id).await
    }

    async fn fail_child_host_startup(
        &self,
        expected: &Session,
        run_id: &str,
        error: &str,
        publish: bamboo_domain::storage::RootActorRuntimePublisher,
    ) -> io::Result<Option<Session>> {
        self.fail_child_host_startup_impl(expected, run_id, error, &publish)
            .await
    }

    async fn reconcile_child_runtime(
        &self,
        expected: &Session,
        before: DateTime<Utc>,
        error: Option<&str>,
    ) -> io::Result<Option<Session>> {
        self.reconcile_child_runtime_impl(expected, before, error, None)
            .await
    }

    async fn reconcile_session_runtime(
        &self,
        expected: &Session,
        before: DateTime<Utc>,
        error: Option<&str>,
        publish: bamboo_domain::storage::RootActorRuntimePublisher,
    ) -> io::Result<Option<Session>> {
        if expected.kind == SessionKind::Root {
            self.reconcile_root_runtime_impl(expected, before, &publish)
                .await
        } else {
            self.reconcile_child_runtime_impl(expected, before, error, Some(&publish))
                .await
        }
    }

    async fn confirmed_reconciled_child_failure(
        &self,
        expected: &Session,
    ) -> io::Result<Option<DateTime<Utc>>> {
        self.observe_reconciled_child_failure(expected).await
    }

    async fn find_host_session_scope(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
    ) -> io::Result<Option<bamboo_domain::HostSessionScopeToken>> {
        self.host_scope_registry.lookup(caller).await
    }

    async fn list_host_scoped_targets(
        &self,
        token: &bamboo_domain::HostSessionScopeToken,
        caller: &bamboo_domain::SessionCallerReference,
    ) -> io::Result<Vec<bamboo_domain::HostSessionTargetScope>> {
        self.list_host_scoped_targets_impl(token, caller).await
    }

    async fn load_host_scoped_target(
        &self,
        token: &bamboo_domain::HostSessionScopeToken,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        self.load_host_scoped_target_impl(token, caller, target_id)
            .await
    }

    async fn load_current_user_peer_session(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        self.current_user_peer_session(caller, target_id).await
    }

    async fn load_same_project_root_peer(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        let error = match self.lock_same_project_root_peer(caller, target_id).await {
            Ok(guard) => return Ok(guard.target),
            Err(error) => error,
        };
        let locator_error = error
            .get_ref()
            .and_then(|source| source.downcast_ref::<bamboo_domain::ActorDirectoryError>());
        // A Project index row may outlive a deleted Root. An incomplete Root
        // directory still signals an authority error, as in Supervisor listing.
        if matches!(locator_error, Some(bamboo_domain::ActorDirectoryError::NotFound(id)) if id == target_id)
            && fs::symlink_metadata(self.abs_path_from_rel(&Self::root_rel_path(target_id)))
                .await
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
        {
            return Err(io::Error::new(io::ErrorKind::NotFound, error));
        }
        Err(error)
    }

    async fn load_same_project_root_history(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        let guard = self.lock_same_project_root_peer(caller, target_id).await?;
        self.peer_delivery_session(target_id, &guard.target.root_session_id)
            .await
    }

    async fn load_host_scoped_context_target(
        &self,
        token: &bamboo_domain::HostSessionScopeToken,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        self.load_host_scoped_context_target_impl(token, caller, target_id)
            .await
    }

    async fn save_manual_title(&self, session: &Session) -> io::Result<()> {
        self.save_manual_title_committed(session).await.map(|_| ())
    }

    async fn save_manual_title_committed(&self, session: &Session) -> io::Result<Session> {
        self.save_presentation_metadata_committed(session, SessionPresentationMutation::Title)
            .await
    }

    async fn save_presentation_metadata_committed(
        &self,
        session: &Session,
        mutation: SessionPresentationMutation,
    ) -> io::Result<Session> {
        let total_started = Instant::now();
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        if session.kind == SessionKind::Root && !self.root_has_birth_files(&session.id).await? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "presentation metadata target has no canonical Root source",
            ));
        }
        let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self
            .acquire_session_write_lock(&session.id, SaveKind::Full)
            .await?;
        let guards = DefaultWriterGuards::shared(lifecycle, runtime_task, session_write);
        let committed = self
            .save_session_after_lock_with_metadata_edit(
                session,
                total_started,
                &guards,
                None,
                Some(MetadataEdit::Presentation(mutation)),
                None,
            )
            .await?;
        Ok(committed.expect("presentation transaction returns its committed candidate"))
    }

    async fn validate_title_observations(&self, expected: &Session) -> io::Result<()> {
        self.validate_unchanged_title(expected).await
    }

    fn supports_child_actor_runtime_write(&self) -> bool {
        true
    }

    fn bind_child_actor_inbox(
        &self,
        owner: &bamboo_domain::ChildActorRuntimeWrite,
        inbox: Arc<dyn bamboo_domain::SessionInboxPort>,
    ) -> io::Result<Arc<dyn bamboo_domain::SessionInboxPort>> {
        Ok(Arc::new(self.bound_child_inbox(owner, &inbox)?))
    }

    async fn save_child_actor_runtime(
        &self,
        request: bamboo_domain::ChildActorRuntimeSave<'_>,
    ) -> io::Result<()> {
        self.save_child_actor_runtime_impl(request).await
    }

    async fn publish_child_actor_runtime_event(
        &self,
        owner: &bamboo_domain::ChildActorRuntimeWrite,
        publish: bamboo_domain::RootActorRuntimeEventPublisher,
    ) -> io::Result<()> {
        self.publish_child_actor_runtime_event_impl(owner, publish)
            .await
    }

    fn supports_child_model_call_usage(&self) -> bool {
        true
    }

    async fn commit_child_model_call_usage(
        &self,
        owner: &bamboo_domain::ChildActorRuntimeWrite,
        call: bamboo_domain::ProviderModelCallUsage,
    ) -> io::Result<()> {
        self.commit_child_model_call_usage_impl(owner, call).await
    }

    fn bind_root_actor_inbox(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        inbox: Arc<dyn bamboo_domain::SessionInboxPort>,
    ) -> io::Result<Arc<dyn bamboo_domain::SessionInboxPort>> {
        let inbox = self.bound_root_inbox(owner, &inbox)?;
        Ok(Arc::new(inbox))
    }

    async fn save_root_actor_input(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        session: &Session,
        inbox: Arc<dyn bamboo_domain::SessionInboxPort>,
        claim: &bamboo_domain::SessionInboxOwnedClaim,
        publish: bamboo_domain::RootActorRuntimePublisher,
    ) -> io::Result<()> {
        let mut candidate = session.clone();
        boxed_for_debug(|| {
            self.save_root_actor_input_impl(owner, &mut candidate, inbox, claim, publish, None)
        })
        .await
    }

    async fn load_scoped_loop_session(
        &self,
        binding: &bamboo_domain::ScopedLoopControlBinding,
        activation: Arc<dyn bamboo_domain::SessionActivationPort>,
    ) -> io::Result<Option<Session>> {
        self.load_scoped_loop_session_impl(binding, activation)
            .await
    }

    fn supports_scoped_loop_transport_retirement(&self) -> bool {
        true
    }

    async fn retire_scoped_loop_transport(
        &self,
        request: bamboo_domain::storage::ScopedLoopTransportRetirement<'_>,
    ) -> io::Result<()> {
        self.retire_scoped_loop_transport_impl(request).await
    }

    async fn checkpoint_scoped_loop(
        &self,
        request: bamboo_domain::ScopedLoopControlCheckpoint<'_>,
    ) -> io::Result<()> {
        self.checkpoint_scoped_loop_impl(request).await
    }

    fn supports_root_actor_runtime_write(&self) -> bool {
        true
    }

    fn supports_root_model_call_usage(&self) -> bool {
        true
    }

    async fn commit_root_model_call_usage(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        call: bamboo_domain::ProviderModelCallUsage,
    ) -> io::Result<()> {
        self.commit_root_model_call_usage_impl(owner, call, model_call_usage::Receipt::Durable)
            .await
    }

    async fn publish_root_observation_usage(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        call: bamboo_domain::ProviderModelCallUsage,
    ) -> io::Result<()> {
        self.commit_root_model_call_usage_impl(owner, call, model_call_usage::Receipt::Observation)
            .await
    }

    async fn publish_root_actor_runtime_event(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        publish: bamboo_domain::storage::RootActorRuntimeEventPublisher,
    ) -> io::Result<()> {
        self.publish_root_actor_runtime_event_impl(owner, publish)
            .await
    }

    async fn checkpoint_root_live_bootstrap(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        session: &Session,
        inbox: Arc<dyn bamboo_domain::SessionInboxPort>,
        gate: bamboo_domain::AdmissionGate,
        publish: bamboo_domain::RootActorRuntimePublisher,
    ) -> io::Result<bamboo_domain::LiveBootstrapProof> {
        self.checkpoint_root_live_bootstrap_impl(owner, session, inbox, gate, publish)
            .await
    }

    async fn confirm_root_live_bootstrap(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        proof: &bamboo_domain::LiveBootstrapProof,
        inbox: Arc<dyn bamboo_domain::SessionInboxPort>,
        publish: bamboo_domain::RootActorRuntimeEventPublisher,
    ) -> io::Result<()> {
        self.confirm_root_live_bootstrap_impl(owner, proof, inbox, publish)
            .await
    }

    async fn save_root_actor_runtime(
        &self,
        owner: &bamboo_domain::storage::RootActorRuntimeWrite,
        session: &Session,
        runtime_only: bool,
        publish: bamboo_domain::storage::RootActorRuntimePublisher,
    ) -> io::Result<()> {
        self.save_root_actor_runtime_impl(owner, session, runtime_only, publish)
            .await
    }

    async fn save_finalized_root_actor_runtime(
        &self,
        owner: &bamboo_domain::storage::RootActorRuntimeWrite,
        session: &mut Session,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
        publish: bamboo_domain::storage::RootActorRuntimePublisher,
    ) -> io::Result<()> {
        self.save_finalized_root_actor_runtime_impl(owner, session, inherited, publish)
            .await
    }

    fn supports_root_actor_bound_startup(&self) -> bool {
        true
    }

    async fn save_root_actor_bound_startup(
        &self,
        owner: &bamboo_domain::storage::RootActorRuntimeWrite,
        session: &mut Session,
        expected: &Session,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
        publish: bamboo_domain::storage::RootActorRuntimePublisher,
    ) -> io::Result<()> {
        self.save_root_actor_bound_startup_impl(
            owner,
            session,
            expected,
            inherited,
            root_actor_runtime::RootBoundStartup::Execution,
            publish,
        )
        .await
    }

    async fn save_supervisor_approval_response(
        &self,
        owner: &bamboo_domain::storage::RootActorRuntimeWrite,
        session: &mut Session,
        expected: &Session,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
        approval: &bamboo_domain::storage::SupervisorApprovalCommit,
        publish: bamboo_domain::storage::RootActorRuntimePublisher,
    ) -> io::Result<()> {
        self.save_root_actor_bound_startup_impl(
            owner,
            session,
            expected,
            inherited,
            root_actor_runtime::RootBoundStartup::Approval(approval),
            publish,
        )
        .await
    }

    async fn confirm_root_response_checkpoint(
        &self,
        owner: &bamboo_domain::storage::RootActorRuntimeWrite,
        approval: Option<&bamboo_domain::storage::SupervisorApprovalCommit>,
    ) -> io::Result<Session> {
        self.confirm_root_response_checkpoint_impl(owner, approval)
            .await
    }

    async fn claim_once_response_handoff(
        &self,
        session: &Session,
        owner: Option<&bamboo_domain::storage::RootActorRuntimeWrite>,
        approval: Option<&bamboo_domain::storage::SupervisorApprovalCommit>,
    ) -> io::Result<()> {
        self.claim_once_response_handoff_impl(session, owner, approval)
            .await
    }

    async fn root_mode_operation(
        &self,
        request: &RootModeOperationRequest,
    ) -> io::Result<RootModeOperationDecision> {
        validate_session_id(&request.session_id)?;
        if !bamboo_domain::root_mode_operation_id_matches_epoch(
            &request.operation_id,
            request.expected_epoch,
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Root mode operation_id must be <expected_epoch>:<canonical UUID>",
            ));
        }
        let total_started = Instant::now();
        // Deletion and trusted same-ID recreation hold the exclusive form.
        // Keep one Root birth stable from the authoritative load through the
        // completed operation proof, before taking runtime-task and writer locks.
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self
            .acquire_session_write_lock(&request.session_id, SaveKind::Full)
            .await?;
        let mut guards = DefaultWriterGuards::shared(lifecycle, runtime_task, session_write);
        let Some(mut session) = self.load_session_unlocked(&request.session_id).await? else {
            return Ok(RootModeOperationDecision::NotFound);
        };
        if session.kind != SessionKind::Root || session.parent_session_id.is_some() {
            return Ok(RootModeOperationDecision::NotRoot);
        }
        if session.root_mode_birth_token() != request.birth_token {
            return Ok(RootModeOperationDecision::BirthMismatch);
        }
        if let Some(receipt) = session.root_mode_operation(&request.operation_id) {
            if receipt.expected_epoch != request.expected_epoch
                || receipt.requested_enabled != request.requested_enabled
            {
                return Ok(RootModeOperationDecision::OperationConflict);
            }
            return Ok(RootModeOperationDecision::Terminal(receipt.clone()));
        }
        if request.expected_epoch > session.root_mode_transition_epoch {
            return Ok(RootModeOperationDecision::FutureEpoch);
        }
        if request.expected_epoch < session.root_mode_transition_epoch {
            return Ok(RootModeOperationDecision::FencedBySuccessor {
                operation_id: request.operation_id.clone(),
                expected_epoch: request.expected_epoch,
                current_epoch: session.root_mode_transition_epoch,
                current_enabled: session.root_orchestration_only_enabled(),
                current_tool_revision: session.root_tool_authority_revision,
            });
        }
        if request.action == RootModeOperationAction::Select
            && request.requested_enabled != session.root_orchestration_only_enabled()
        {
            if let Some((cursor, pin)) = session
                .session_inbox_admission()
                .and_then(|cursor| cursor.root_chat_mode_pin.as_ref().map(|pin| (cursor, pin)))
            {
                let directory = self.sessions_dir.join(&session.id);
                if !pin.terminal_checkpointed
                    || !root_actor_input::root_chat_mode_acks_complete(cursor, pin, &directory)
                        .await
                {
                    return Ok(RootModeOperationDecision::ChatModePinned {
                        message_id: pin.message_id.clone(),
                    });
                }
            }
        }

        let original = session.clone();
        let outcome = match request.action {
            RootModeOperationAction::Recover => RootModeOperationOutcome::Fenced,
            RootModeOperationAction::Select => {
                let mut candidate = session.clone();
                let compatible =
                    match candidate.set_root_orchestration_only(request.requested_enabled) {
                        Ok(()) => true,
                        Err(RootToolAuthorityError::LegacyPlanActive)
                        | Err(RootToolAuthorityError::WorkflowSelected) => false,
                        Err(error) => return Err(other_io_error(error.to_string())),
                    } && (!request.requested_enabled
                        || !candidate.model_orchestration_only_enabled()
                        || {
                            let pending = candidate
                                .metadata
                                .contains_key(bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY);
                            let active = candidate
                                .metadata
                                .get(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
                                .is_some_and(|raw| {
                                    serde_json::from_str::<bamboo_skills::ActiveWorkflow>(raw)
                                        .map(|workflow| {
                                            workflow.status
                                            != bamboo_skills::WorkflowActivationStatus::Deactivated
                                        })
                                        .unwrap_or(true)
                                });
                            !pending && !active
                        });
                if compatible {
                    session = candidate;
                    RootModeOperationOutcome::Committed
                } else {
                    RootModeOperationOutcome::RejectedIncompatible
                }
            }
        };
        let receipt = RootModeOperationReceipt {
            operation_id: request.operation_id.clone(),
            expected_epoch: request.expected_epoch,
            resulting_epoch: 0,
            requested_enabled: request.requested_enabled,
            enabled_at_completion: false,
            tool_authority_revision: 0,
            outcome,
        };
        session
            .record_root_mode_operation(receipt)
            .map_err(|error| other_io_error(error.to_string()))?;
        // A pending ledger reset may coalesce across a quick mode round trip,
        // while the native transcript still invalidates on each selection.
        if session.authority_identity.is_ordinary()
            && (session.model_context_state != original.model_context_state
                || session.provider_transcript != original.provider_transcript)
        {
            let directory = self.sessions_dir.join(&session.id);
            let candidate = session.clone();
            let proof = Self::default_writer_job(&guards, move || {
                root_context::RootModeContextWrite::capture(directory, &original, &candidate)
            })
            .await?;
            Arc::get_mut(&mut guards)
                .expect("Root mode writer owns its acquired guards")
                .root_mode_context = Some(proof);
        }
        self.save_session_after_lock(&session, total_started, &guards, None)
            .await?;
        Ok(RootModeOperationDecision::Terminal(
            session
                .root_mode_operation(&request.operation_id)
                .expect("just-recorded terminal Root mode operation")
                .clone(),
        ))
    }

    async fn recreate_root_session(
        &self,
        session_id: &str,
        initial_model: &str,
    ) -> io::Result<Session> {
        self.recreate_ordinary_root(session_id, initial_model).await
    }

    async fn get_or_create_default_supervisor(
        &self,
        initial_model: &str,
    ) -> io::Result<SupervisorBootstrapReceipt> {
        self.bootstrap_default_supervisor(initial_model).await
    }

    async fn with_supervisor_orchestration_authority(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        expected_revision: u64,
        operation: Box<dyn FnOnce() -> io::Result<()> + Send>,
    ) -> io::Result<()> {
        self.supervisor_orchestration_job(supervisor, expected_revision, operation)
            .await
    }

    async fn load_root_authority(&self, session_id: &str) -> io::Result<Option<Session>> {
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        let _session = self.acquire_session_maintenance_lock(session_id).await?;
        self.load_root_authority_unchecked(session_id).await
    }

    async fn inspect_supervisor_scope(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
    ) -> io::Result<bamboo_domain::SupervisorScopeObservation> {
        self.management_scope(supervisor).await
    }

    async fn inspect_supervisor_current_user_scope(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
    ) -> io::Result<bamboo_domain::SupervisorCurrentUserScope> {
        self.current_user_supervisor_scope(supervisor).await
    }

    async fn list_current_user_peers(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        query: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> io::Result<bamboo_domain::SessionPeerPage> {
        self.current_user_peer_page(caller, query, after, limit)
            .await
    }

    async fn list_supervisor_current_user_targets(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        query: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> io::Result<bamboo_domain::SupervisorCurrentUserPage> {
        self.current_user_supervisor_page(supervisor, query, after, limit)
            .await
    }

    async fn inspect_supervisor_current_user_target(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        target: &str,
    ) -> io::Result<bamboo_domain::SupervisorCurrentUserTarget> {
        use bamboo_domain::ActorDirectoryError;

        let target = match self
            .current_user_supervisor_target(supervisor, target)
            .await
        {
            Err(error)
                if matches!(
                    error
                        .get_ref()
                        .and_then(|source| source.downcast_ref::<ActorDirectoryError>()),
                    Some(ActorDirectoryError::NotFound(_))
                ) =>
            {
                None
            }
            result => result?,
        };
        // Exact inspection treats missing Actors and excluded pre-schema
        // Children (#2424) as absent from its result.
        target
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "current-user target not found"))
    }

    fn supports_supervisor_current_user_bound_history(&self) -> bool {
        true
    }

    async fn load_supervisor_current_user_bound_history(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        expected: &bamboo_domain::SupervisorCurrentUserTarget,
    ) -> io::Result<(Session, bamboo_domain::SupervisorCurrentUserTarget)> {
        let guard = self
            .lock_current_user_target(supervisor, &expected.session_id)
            .await?;
        if guard.reference != *expected {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "target observation changed",
            ));
        }
        let durable = self
            .peer_delivery_session(&expected.session_id, &guard.target.root_session_id)
            .await?;
        Ok((durable, guard.reference.clone()))
    }

    async fn load_supervisor_current_user_bound_clear_readback(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        expected: &bamboo_domain::SupervisorCurrentUserTarget,
        observe_execution: &(dyn Fn() -> io::Result<bool> + Send + Sync),
    ) -> io::Result<(Session, bamboo_domain::SupervisorCurrentUserTarget, bool)> {
        let guard = self
            .lock_current_user_target(supervisor, &expected.session_id)
            .await?;
        if guard.reference != *expected {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "target observation changed",
            ));
        }
        let durable = self
            .peer_delivery_session(&expected.session_id, &guard.target.root_session_id)
            .await?;
        // Host callback is nonblocking and executes before guard drop.
        let execution_active = observe_execution()?;
        Ok((durable, guard.reference.clone(), execution_active))
    }

    async fn load_supervisor_current_user_observed_session(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        target: &str,
    ) -> io::Result<(Session, bamboo_domain::SupervisorCurrentUserTarget)> {
        let guard = self.lock_current_user_target(supervisor, target).await?;
        // History is requested explicitly. Retain the same physical guard set
        // while reading it, so its observation cannot come from another birth.
        let full = self
            .peer_delivery_session(target, &guard.target.root_session_id)
            .await?;
        Ok((full, guard.reference.clone()))
    }

    async fn mutate_supervisor_management(
        &self,
        request: &bamboo_domain::SupervisorManagementRequest,
    ) -> io::Result<bamboo_domain::SupervisorManagementReceipt> {
        self.management_mutate(request).await
    }

    async fn inspect_supervisor_link(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        target_session_id: &str,
    ) -> io::Result<bamboo_domain::SupervisorLinkObservation> {
        self.management_link(supervisor, target_session_id).await
    }

    async fn load_supervisor_managed_session(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        target_session_id: &str,
    ) -> io::Result<Option<Session>> {
        self.management_history(supervisor, target_session_id).await
    }

    async fn is_supervisor_observer_child(
        &self,
        parent: &Session,
        child_id: &str,
    ) -> io::Result<bool> {
        self.observer_classification(parent, child_id).await
    }

    async fn supervisor_observer_activation(&self, child: &Session) -> io::Result<bool> {
        self.observer_activation(child).await
    }

    async fn load_supervisor_observer_context_target(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<(Session, bamboo_domain::SupervisorObserverContext)> {
        self.observer_context_target(caller, target_id).await
    }

    async fn load_supervisor_context_target(
        &self,
        supervisor: &bamboo_domain::SupervisorReference,
        target_id: &str,
    ) -> io::Result<(Session, bamboo_domain::SupervisorLinkObservation)> {
        self.management_context(supervisor, target_id).await
    }

    async fn save_session(&self, session: &Session) -> io::Result<()> {
        let total_started = Instant::now();
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        if session.kind == SessionKind::Root && !self.root_has_birth_files(&session.id).await? {
            // Release shared lifecycle before requesting exclusive ownership;
            // no Task, Session or tree guard is retained across this change.
            drop(lifecycle);
            let lifecycle = self.lock_session_lifecycle_exclusive().await?;
            let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
            let session_write = self
                .acquire_session_write_lock(&session.id, SaveKind::Full)
                .await?;
            let guards = DefaultWriterGuards::root_birth(lifecycle, runtime_task, session_write);
            return self
                .save_session_after_lock(session, total_started, &guards, None)
                .await;
        }
        let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self
            .acquire_session_write_lock(&session.id, SaveKind::Full)
            .await?;
        let guards = DefaultWriterGuards::shared(lifecycle, runtime_task, session_write);
        self.save_session_after_lock(session, total_started, &guards, None)
            .await
    }

    async fn save_inherited_child_wait_finalized(
        &self,
        session: &mut Session,
        inherited: &bamboo_domain::session::runtime_state::WaitingForChildrenState,
        root_writer: Option<(
            bamboo_domain::RootActorRuntimeWrite,
            bamboo_domain::RootActorRuntimePublisher,
        )>,
    ) -> io::Result<()> {
        let started = Instant::now();
        validate_session_id(&session.id)?;
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self
            .acquire_session_write_lock(&session.id, SaveKind::Full)
            .await?;
        let proof = root_writer.as_ref().map(|(owner, _)| {
            root_actor_runtime::RootActorWriteProof::new(
                self.sessions_dir.join(&session.id),
                owner.clone(),
            )
        });
        let mut guards =
            DefaultWriterGuards::shared_with_root_actor(lifecycle, task, session_write, proof);
        if root_writer.is_some() {
            Arc::get_mut(&mut guards)
                .expect("new inherited Root final writer has no borrowers")
                .root_outcome_finalized = true;
        }
        let latest = self
            .load_session_unlocked(&session.id)
            .await?
            .filter(|latest| latest.created_at == session.created_at)
            .ok_or_else(|| {
                io::Error::other(bamboo_domain::SessionAuthorityConflict(
                    "inherited child wait session disappeared or changed birth".into(),
                ))
            })?;
        let mut reconciled = session.clone();
        if reconciled
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.waiting_for_children.as_ref())
            == Some(inherited)
        {
            if let Some(registered_at) =
                crate::session_merge::adopt_finalized_child_wait(&mut reconciled, &latest, true)
            {
                crate::session_merge::preserve_finalized_hidden_child_resumes(
                    &mut reconciled,
                    &latest,
                    registered_at,
                );
            }
        }
        self.save_session_after_lock(&reconciled, started, &guards, None)
            .await?;
        let committed = match guards.root_actor.clone() {
            Some(proof) => Some(Self::default_writer_job(&guards, move || proof.validate()).await?),
            None => None,
        };
        if let Some((_, publish)) = root_writer {
            self.publish_root_actor_runtime(&guards, publish).await?;
        }
        *session = committed.unwrap_or(reconciled);
        Ok(())
    }

    async fn save_runtime_with_inherited_child_wait(
        &self,
        session: &mut Session,
        inherited: &bamboo_domain::InheritedChildWait,
        runtime_only: bool,
        root_writer: Option<(
            bamboo_domain::RootActorRuntimeWrite,
            bamboo_domain::RootActorRuntimePublisher,
        )>,
        input: Option<(
            Arc<dyn bamboo_domain::SessionInboxPort>,
            bamboo_domain::SessionInboxOwnedClaim,
        )>,
    ) -> io::Result<()> {
        inherited.validate_session(session)?;
        if let Some((inbox, claim)) = input {
            if runtime_only {
                return Err(io::Error::other("Root input requires a full checkpoint"));
            }
            let (owner, publish) = root_writer
                .ok_or_else(|| io::Error::other("Root input checkpoint requires a bound writer"))?;
            return self
                .save_root_actor_input_impl(
                    &owner,
                    session,
                    inbox,
                    &claim,
                    publish,
                    Some(inherited),
                )
                .await;
        }
        if runtime_only {
            let (owner, publish) = match root_writer.as_ref() {
                Some((owner, publish)) => (Some(owner), Some(publish.clone())),
                None => (None, None),
            };
            let reconciled = self
                .save_runtime_state_with_owner_and_inherited(
                    session,
                    owner,
                    publish,
                    Some(inherited),
                )
                .await?;
            *session = reconciled.expect("inherited runtime writer reconciled its snapshot");
            return Ok(());
        }
        let started = Instant::now();
        validate_session_id(&session.id)?;
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session_write = self
            .acquire_session_write_lock(&session.id, SaveKind::Full)
            .await?;
        let proof = root_writer.as_ref().map(|(owner, _)| {
            root_actor_runtime::RootActorWriteProof::new(
                self.sessions_dir.join(&session.id),
                owner.clone(),
            )
        });
        let guards =
            DefaultWriterGuards::shared_with_root_actor(lifecycle, task, session_write, proof);
        let reconciled = self
            .reconcile_inherited_runtime_snapshot(session, inherited, false)
            .await?;
        self.save_session_after_lock(&reconciled, started, &guards, None)
            .await?;
        if let Some((_, publish)) = root_writer {
            self.publish_root_actor_runtime(&guards, publish).await?;
        }
        *session = reconciled;
        Ok(())
    }

    async fn load_session(&self, session_id: &str) -> io::Result<Option<Session>> {
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        match self.load_session_unlocked(session_id).await {
            Err(error) if history_log::history_was_replaced(&error) => {
                // Take a stable window only after repeated generation changes.
                // Keep the normal lock order and retry the full read just once.
                let _session = self.acquire_session_maintenance_lock(session_id).await?;
                self.load_session_unlocked(session_id).await
            }
            result => result,
        }
    }

    async fn load_session_status(&self, session_id: &str) -> io::Result<Option<Session>> {
        self.read_session_status(session_id).await
    }

    async fn load_recent_session_history(
        &self,
        session_id: &str,
    ) -> io::Result<Option<bamboo_domain::session::history::SessionHistoryWindow>> {
        self.read_recent_history(session_id).await
    }

    async fn load_session_history_before(
        &self,
        session_id: &str,
        end: usize,
        limit: usize,
    ) -> io::Result<Option<bamboo_domain::session::history::SessionHistoryBefore>> {
        self.read_history_before(session_id, end, limit).await
    }

    async fn load_execution_admission_snapshot(
        &self,
        session_id: &str,
    ) -> io::Result<Option<Session>> {
        validate_session_id(session_id)?;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let _session = self.acquire_session_maintenance_lock(session_id).await?;
        let current = self.load_execution_admission_unchecked(session_id).await?;
        if let Some(session) = current.as_ref().filter(|session| {
            session
                .metadata
                .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
        }) {
            let directory = self.abs_path_from_rel(&Self::default_writer_rel_path(session)?);
            root_actor_runtime::sync_response_checkpoint(&directory)?;
        }
        Ok(current)
    }

    async fn delete_session(&self, session_id: &str) -> io::Result<bool> {
        // Historical API deletes sessions. In V2, treat this as recursive and forced.
        self.delete_session_recursive(session_id, true).await
    }

    async fn save_runtime_state(&self, session: &Session) -> io::Result<()> {
        self.save_runtime_state_with_owner(session, None, None)
            .await
    }

    async fn load_runtime_control_plane(&self, session_id: &str) -> io::Result<Option<Session>> {
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        self.load_runtime_control_plane_unchecked(session_id).await
    }

    async fn load_tool_control_plane(
        &self,
        session_id: &str,
        owner: Option<&bamboo_domain::RootActorRuntimeWrite>,
    ) -> io::Result<Option<Arc<Session>>> {
        validate_session_id(session_id)?;
        let start = Instant::now();
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let acquired = Instant::now();
        if let Some((owner, proof)) = owner
            .filter(|o| {
                o.fence.actor_id == session_id && session_id != DEFAULT_SUPERVISOR_SESSION_ID
            })
            .and_then(|o| {
                self.root_executions
                    .main_for(o)
                    .map(|proof| (o.clone(), proof))
            })
        {
            let directory = self.sessions_dir.join(session_id);
            let revocation = self.root_revocation_path(session_id);
            let (snapshot, task) = tokio::task::spawn_blocking(move || {
                let reading = Instant::now();
                let snapshot =
                    Self::running_tool_snapshot(&owner, &directory, &revocation, &proof)?;
                tracing::debug!(target:"bamboo.session_persistence",phase="tool_snapshot",
                    admission_us=acquired.duration_since(start).as_micros() as u64,
                    queue_us=reading.duration_since(acquired).as_micros() as u64,
                    read_us=reading.elapsed().as_micros() as u64,
                    "Read current tool authority");
                Ok::<_, io::Error>((snapshot, task))
            })
            .await??;
            if let Some(snapshot) = snapshot {
                return Ok(Some(snapshot));
            }
            // Interrupted assignment and permission handoff require the
            // full reconciliation rules under the same task recovery guard.
            let value = self
                .load_runtime_control_plane_unchecked(session_id)
                .await?;
            drop(task);
            return Ok(value.map(Arc::new));
        }
        Ok(self
            .load_runtime_control_plane_unchecked(session_id)
            .await?
            .map(Arc::new))
    }

    async fn load_task_control_plane(&self, session_id: &str) -> io::Result<Option<Session>> {
        self.load_scoped_task_session(session_id).await
    }

    fn supports_scoped_task_control_plane(&self) -> bool {
        true
    }

    async fn save_scoped_task_control_plane(
        &self,
        original: &Session,
        updated: &Session,
        writer: Option<bamboo_domain::TaskControlPlaneWriter<'_>>,
        publish: Option<bamboo_domain::RootActorRuntimePublisher>,
    ) -> io::Result<Option<Session>> {
        self.commit_scoped_task_session(original, updated, writer, publish)
            .await
    }

    async fn first_root_lifetime_matches(
        &self,
        session_id: &str,
        birth_token: &str,
    ) -> io::Result<bool> {
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        if self.root_revocation(session_id).await?.is_some() {
            return Ok(false);
        }
        Ok(self
            .load_runtime_control_plane_unchecked(session_id)
            .await?
            .is_some_and(|root| {
                root.id == session_id
                    && root.kind == SessionKind::Root
                    && root.root_mode_birth_token() == birth_token
            }))
    }

    async fn recover_task_control_plane_transaction(
        &self,
        first_session_id: &str,
        second_session_id: &str,
    ) -> io::Result<()> {
        let _guard = self.lock_runtime_task_transaction_exclusive().await?;
        self.recover_runtime_task_transaction_for_pair_locked(
            first_session_id,
            second_session_id,
            &_guard,
        )
        .await
    }

    async fn save_task_control_plane_if_matches(
        &self,
        original: &Session,
        updated: &Session,
    ) -> io::Result<bool> {
        Ok(self
            .commit_scoped_task_session(original, updated, None, None)
            .await?
            .is_some())
    }

    async fn save_task_control_planes_atomically(
        &self,
        first_original: &Session,
        first_updated: &Session,
        second_original: &Session,
        second_updated: &Session,
    ) -> io::Result<bool> {
        let _guard = self.lock_runtime_task_transaction_exclusive().await?;
        if let Some(owner) = task_status_update::task_status_update_child_writer() {
            let ids = [&first_original.id, &second_original.id];
            if !ids.contains(&&owner.fence.actor_id) || !ids.contains(&&owner.root_session_id) {
                return Ok(false);
            }
            // Actor and Session mutations take the shared Task guard. Hold the
            // exclusive transaction across proof validation and both writes.
            let proof =
                child_actor_runtime::ChildActorWriteProof::new(self.sessions_dir.clone(), owner)?;
            let task_guard = _guard.clone();
            tokio::task::spawn_blocking(move || {
                let _task_guard = task_guard;
                proof.validate().map(|_| ())
            })
            .await
            .map_err(io::Error::other)??;
        }
        self.recover_runtime_task_transaction_for_pair_locked(
            &first_original.id,
            &second_original.id,
            &_guard,
        )
        .await?;
        self.save_runtime_task_pair_transaction(
            first_original,
            first_updated,
            second_original,
            second_updated,
            &_guard,
        )
        .await
    }

    async fn load_child_wait_session(
        &self,
        parent: &Session,
        child_id: &str,
        full: bool,
    ) -> io::Result<Option<Session>> {
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        SessionStoreV2::load_child_wait_session(self, parent, child_id, full).await
    }

    fn supports_atomic_child_wait_control_plane(&self) -> bool {
        true
    }

    async fn register_child_wait_control_plane(
        &self,
        expected: &Session,
        batch: &[(String, Option<String>)],
        policy: bamboo_domain::ChildWaitPolicy,
        check_terminal: bool,
        publish: bamboo_domain::RootActorRuntimePublisher,
    ) -> io::Result<(Session, usize)> {
        self.register_child_wait(expected, batch, policy, check_terminal, publish)
            .await
    }

    fn supports_atomic_child_delivery_wait(&self) -> bool {
        true
    }

    async fn register_child_delivery_wait_control_plane(
        &self,
        expected: &Session,
        child_id: &str,
        attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
        publish: bamboo_domain::RootActorRuntimePublisher,
    ) -> io::Result<(Session, usize)> {
        let batch = [(child_id.to_owned(), Some(attempt.tool_call_id.clone()))];
        self.register_child_wait_with_delivery(
            expected,
            &batch,
            bamboo_domain::ChildWaitPolicy::All,
            false,
            Some(attempt),
            publish,
        )
        .await
    }

    async fn compare_exchange_child_wait_control_plane(
        &self,
        expected: &Session,
        updated: &mut Session,
        runtime_only: bool,
        publish: bamboo_domain::RootActorRuntimePublisher,
    ) -> io::Result<bool> {
        self.compare_exchange_child_wait(expected, updated, runtime_only, publish)
            .await
    }

    async fn root_child_wait_requires_owned_expiry(&self, session: &Session) -> io::Result<bool> {
        self.root_actor_input_required(session).await
    }

    async fn observe_root_child_wait_expiry_activation(
        &self,
        session: &Session,
        run_id: &str,
    ) -> io::Result<Option<String>> {
        self.child_wait_expiry_activation_id(session, run_id).await
    }

    async fn expire_root_child_wait_control_plane(
        &self,
        expected: &Session,
        committed: &bamboo_domain::CommittedChildWaitExpiry,
        inbox: &dyn bamboo_domain::SessionInboxPort,
        now: DateTime<Utc>,
        publish: bamboo_domain::RootActorRuntimePublisher,
    ) -> io::Result<bool> {
        self.expire_root_child_wait(expected, committed, inbox, now, publish)
            .await
    }

    async fn list_child_run_statuses(
        &self,
        parent_session_id: &str,
    ) -> io::Result<Vec<(String, Option<String>)>> {
        let index = self.index.read().await;
        Ok(index
            .direct_children
            .by_parent
            .get(parent_session_id)
            .into_iter()
            .flatten()
            .filter_map(|id| index.sessions.get(id))
            .map(|entry| (entry.id.clone(), entry.last_run_status.clone()))
            .collect())
    }

    async fn list_child_run_statuses_for_ids(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
    ) -> io::Result<Vec<(String, Option<String>)>> {
        let indexed: Vec<_> = {
            let index = self.index.read().await;
            child_session_ids
                .iter()
                .filter_map(|id| {
                    index
                        .sessions
                        .get(id)
                        .filter(|entry| {
                            entry.id == *id && entry.direct_parent() == Some(parent_session_id)
                        })
                        .map(|entry| {
                            (
                                entry.id.clone(),
                                entry.last_run_status.clone(),
                                entry.resident_name.is_some(),
                            )
                        })
                })
                .collect()
        };
        let mut statuses = Vec::with_capacity(indexed.len());
        for (id, mut status, resident) in indexed {
            if resident
                && status
                    .as_deref()
                    .is_some_and(child_wait_control_plane::terminal)
            {
                // The index can retain the previous terminal run while an
                // already-committed resident draft awaits projection.
                status = self
                    .load_runtime_control_plane_boxed_unchecked(&id)
                    .await?
                    .filter(|child| {
                        child.kind == SessionKind::Child
                            && child.parent_session_id.as_deref() == Some(parent_session_id)
                    })
                    .and_then(|child| child.last_run_status());
            }
            statuses.push((id, status));
        }
        Ok(statuses)
    }

    async fn delivery_watch_candidates(&self) -> io::Result<Vec<String>> {
        Ok(self
            .index
            .read()
            .await
            .sessions
            .values()
            .filter(|row| row.delivery_watch_hint)
            .map(|row| row.id.clone())
            .collect())
    }

    async fn list_sessions_by_run_status(
        &self,
        status: &str,
    ) -> io::Result<Vec<(String, Option<String>)>> {
        let index = self.index.read().await;
        let result_row =
            |entry: &SessionIndexEntry| (entry.id.clone(), entry.parent_session_id.clone());
        if let Some(status) = ActiveRunStatusIndex::indexed_status(status) {
            return Ok(index
                .active_runs
                .by_status
                .get(status)
                .into_iter()
                .flatten()
                .filter_map(|id| index.sessions.get(id))
                .map(result_row)
                .collect());
        }
        Ok(index
            .sessions
            .values()
            .filter(|entry| entry.last_run_status.as_deref() == Some(status))
            .map(result_row)
            .collect())
    }

    async fn append_token_usage_record(&self, session_id: &str, json_line: &str) -> io::Result<()> {
        use std::io::Write;

        validate_session_id(session_id)?;
        // Resolve the session's own directory. If it isn't indexed yet (no
        // initial save has happened), skip silently — this is an analysis
        // sidecar, never authoritative state.
        let Some(rel) = self.resolve_rel_path(session_id).await else {
            return Ok(());
        };
        let path = self.abs_path_from_rel(&rel).join(TOKEN_USAGE_FILE);

        // Exactly one line per record, regardless of how the caller framed it.
        let mut line = json_line.trim_end_matches('\n').to_string();
        line.push('\n');

        // One blocking operation owns the whole append. std::fs::File is
        // unbuffered, so completion still guarantees immediate readback and
        // propagates write errors (#378/#486). This sidecar needs no fsync.
        tokio::task::spawn_blocking(move || {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)?
                .write_all(line.as_bytes())
        })
        .await
        .map_err(io::Error::other)?
    }
}

#[async_trait::async_trait]
impl AttachmentReader for SessionStoreV2 {
    async fn read_attachment(
        &self,
        session_id: &str,
        attachment_id: &str,
    ) -> io::Result<Option<(Vec<u8>, String)>> {
        SessionStoreV2::read_attachment(self, session_id, attachment_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{
        ImageOcrResult, ImageUrlRef, Message, MessagePart, SessionInboxError, SessionInboxPort,
        SessionMessageEnvelope, TaskItem, TaskItemStatus,
    };
    use std::io;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[tokio::test]
    async fn canonical_child_main_read_preserves_filesystem_errors() -> io::Result<()> {
        let directory = TempDir::new()?;
        let store = SessionStoreV2::new(directory.path().to_path_buf()).await?;
        let parent = Session::new("canonical-read-parent", "model");
        let child = Session::new_child("canonical-read-child", &parent.id, "model", "Child");
        store.save_session(&parent).await?;
        store.save_session(&child).await?;
        assert_eq!(store.load_session(&child.id).await?.unwrap().id, child.id);

        let main = store.session_json_path(&child.id).await?.unwrap();
        fs::remove_file(&main).await?;
        assert!(store.load_session(&child.id).await?.is_none());
        fs::create_dir(&main).await?;
        let directory_error = fs::read(&main).await.unwrap_err();
        assert_eq!(
            store.load_session(&child.id).await.unwrap_err().kind(),
            directory_error.kind()
        );
        fs::remove_dir(&main).await?;

        let child_directory = main.parent().unwrap();
        fs::rename(child_directory, directory.path().join("previous-child")).await?;
        fs::write(child_directory, b"occupied").await?;
        let read_error = fs::read(&main).await.unwrap_err();
        let loaded = store.load_session(&child.id).await;
        if read_error.kind() == io::ErrorKind::NotFound {
            // Some platforms report a missing path when a parent is now a file.
            assert!(loaded?.is_none());
        } else {
            let error = loaded.expect_err("a non-missing Main read error must reach the caller");
            assert_eq!(error.kind(), read_error.kind());
        }
        Ok(())
    }

    #[test]
    fn admitted_input_prefix_follows_the_first_shared_anchor_or_appends() {
        let mut durable = Session::new("root-anchor", "model");
        let outcomes =
            bamboo_domain::SupervisedRootOutcomes::new(&durable.id, durable.created_at).unwrap();
        let first = SessionMessageEnvelope::user_input(&durable.id, "first")
            .to_provider_message()
            .unwrap();
        let second = SessionMessageEnvelope::user_input(&durable.id, "second")
            .to_provider_message()
            .unwrap();
        let middle = Message::user("shared anchor");
        let last = SessionMessageEnvelope::user_input(&durable.id, "last")
            .to_provider_message()
            .unwrap();
        durable.messages = vec![
            first.clone(),
            second.clone(),
            first.clone(),
            middle.clone(),
            last.clone(),
        ];
        let private = Message::user("local");
        let mut incoming = durable.clone_without_transcript();
        for (messages, expected) in [
            (
                vec![private.clone(), middle.clone()],
                vec![&private, &first, &second, &middle, &last],
            ),
            (
                vec![private.clone()],
                vec![&private, &first, &second, &last],
            ),
            (vec![], vec![&first, &second, &last]),
        ] {
            incoming.messages = messages;
            rebase_supervised_input_transcript(&mut incoming, &durable, &outcomes).unwrap();
            assert_eq!(
                incoming.messages.iter().map(|m| &m.id).collect::<Vec<_>>(),
                expected.iter().map(|m| &m.id).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn reordered_anchors_fail_only_if_rebase_needs_an_insertion() {
        let mut durable = Session::new("root-order", "model");
        let outcomes =
            bamboo_domain::SupervisedRootOutcomes::new(&durable.id, durable.created_at).unwrap();
        let input = SessionMessageEnvelope::user_input(&durable.id, "input")
            .to_provider_message()
            .unwrap();
        let (left, right) = (Message::user("left"), Message::user("right"));
        durable.messages = vec![left.clone(), input.clone(), right.clone()];
        let mut incoming = vec![right.clone(), left];
        let result = supervised_input_insertions(&incoming, &durable, &outcomes);
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        incoming.push(input);
        assert!(supervised_input_insertions(&incoming, &durable, &outcomes)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn supervised_input_rebase_preserves_admitted_order_and_rejects_wrong_root() {
        let mut durable = Session::new("root-rebase", "model");
        let before = Message::user("before input");
        let after = Message::user("after input");
        let envelope = SessionMessageEnvelope::user_input(&durable.id, "tracked input");
        let receipt_id = envelope.id.clone();
        durable.add_message(before.clone());
        durable.add_message(envelope.to_provider_message().unwrap());
        durable.add_message(after.clone());
        durable
            .session_inbox_admission_mut()
            .record(receipt_id.clone(), 1);
        let fence = bamboo_domain::ActorActivationFence {
            schema_version: bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION,
            actor_id: durable.id.clone(),
            activation_id: "activation-1".into(),
            attempt: 1,
            run_id: "run-1".into(),
            lease_owner: "owner".into(),
            lease_epoch: 1,
        };
        let mut outcomes =
            bamboo_domain::SupervisedRootOutcomes::new(&durable.id, durable.created_at).unwrap();
        outcomes.reserve(&fence, None).unwrap();
        outcomes
            .record_input(
                &fence,
                bamboo_domain::SupervisedRootOutcomeInput {
                    receipt_id: receipt_id.clone(),
                    generation: 1,
                    supervisor_origin: None,
                },
            )
            .unwrap();

        let mut protected = durable.clone();
        protected
            .runtime_metadata
            .get_or_insert_with(Default::default)
            .supervised_root_outcomes = Some(outcomes.clone());
        assert!(SessionStoreV2::check_message_prefix(&protected, 1).is_err());
        assert!(SessionStoreV2::check_message_prefix(&protected, 2).is_ok());

        let mut stale = durable.clone();
        stale
            .messages
            .retain(|message| message.id != receipt_id.as_str());
        let later = Message::user("private later output");
        stale.add_message(later.clone());
        rebase_supervised_input_transcript(&mut stale, &durable, &outcomes).unwrap();
        assert_eq!(
            stale
                .messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                before.id.as_str(),
                receipt_id.as_str(),
                after.id.as_str(),
                later.id.as_str()
            ]
        );
        assert!(stale
            .session_inbox_admission()
            .unwrap()
            .contains_str(receipt_id.as_str()));

        let mut reordered = durable.clone();
        reordered.messages.swap(0, 2);
        rebase_supervised_input_transcript(&mut reordered, &durable, &outcomes).unwrap();
        assert_eq!(reordered.messages[0].id, after.id);

        let mut wrong = SessionMessageEnvelope::user_input("another-root", "tracked input");
        wrong.id = receipt_id;
        let mut corrupt = durable.clone();
        corrupt.messages[1] = wrong.to_provider_message().unwrap();
        assert!(rebase_supervised_input_transcript(&mut stale, &corrupt, &outcomes).is_err());
    }

    async fn create_temp_storage() -> io::Result<(SessionStoreV2, TempDir)> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let storage = SessionStoreV2::new(bamboo_home).await?;
        Ok((storage, temp_dir))
    }

    #[tokio::test]
    async fn stale_second_store_cannot_erase_clarification_terminal() -> io::Result<()> {
        use bamboo_domain::{FunctionCall, PendingQuestionSource, ToolCall};

        let (first, home) = create_temp_storage().await?;
        let mut parent = Session::new("clarification-terminal-parent", "model");
        let mut child =
            Session::new_child_of("clarification-terminal-child", &parent, "model", "Child");
        child.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "clarification-call".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "AskUserQuestion".into(),
                    arguments: "{}".into(),
                },
            }]),
        ));
        child.add_message(Message::tool_result_with_status(
            "clarification-call",
            "Clarification needed: Which option?",
            true,
        ));
        child.set_pending_question_with_source(
            "clarification-call".into(),
            "AskUserQuestion".into(),
            "Which option?".into(),
            vec!["A".into(), "B".into()],
            true,
            PendingQuestionSource::DirectParent,
        );
        child.metadata.insert(
            "runtime.suspend_reason".into(),
            "awaiting_clarification".into(),
        );
        let question = ParentQuestion::issue_at(&parent, &child, Utc::now()).unwrap();
        parent.add_message(question.envelope().to_provider_message().unwrap());
        first.save_session(&parent).await?;

        let second = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let stale = second.load_session(&parent.id).await?.unwrap();
        let resolution = ParentQuestionResolution::answered(
            &question,
            question.issued_at + chrono::Duration::milliseconds(1),
            "A",
        )
        .unwrap();
        let terminal = resolution.terminal_envelope().unwrap();
        assert_eq!(
            ParentQuestionResolution::from_terminal(&question.envelope(), &terminal),
            Some(resolution)
        );
        parent.add_message(terminal.to_provider_message().unwrap());
        first.save_session(&parent).await?;

        let error = second.save_session(&stale).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(error
            .get_ref()
            .is_some_and(|cause| cause.is::<DirectParentTerminalConflict>()));
        let retained = first.load_session(&parent.id).await?.unwrap();
        assert_eq!(
            serde_json::to_value(retained.messages).unwrap(),
            serde_json::to_value(parent.messages).unwrap()
        );
        Ok(())
    }

    pub(super) fn transaction_task_list(root_id: &str, title: &str) -> TaskList {
        let now = Utc::now();
        TaskList {
            session_id: root_id.to_string(),
            title: title.to_string(),
            items: vec![TaskItem {
                id: "task-1".to_string(),
                description: format!("{title} work"),
                status: TaskItemStatus::InProgress,
                ..TaskItem::default()
            }],
            created_at: now,
            updated_at: now,
        }
    }

    pub(super) async fn seed_runtime_task_transaction_pair(
        storage: &SessionStoreV2,
    ) -> io::Result<(Session, Session, Session, Session)> {
        let root_id = "tx-root";
        let child_id = "tx-child";

        let mut root = Session::new(root_id, "model");
        root.add_message(Message::user("root transcript secret"));
        root.metadata.insert(
            "unrelated.root".to_string(),
            "root metadata secret".to_string(),
        );
        root.set_task_list(transaction_task_list(root_id, "original root"));
        root.set_task_list_version_meta("1");
        storage.save_session(&root).await?;

        let mut child = Session::new_child_of(child_id, &root, "model", "child");
        child.add_message(Message::user("child transcript secret"));
        child.metadata.insert(
            "unrelated.child".to_string(),
            "child metadata secret".to_string(),
        );
        child.set_task_list(transaction_task_list(root_id, "original child"));
        child.set_task_list_version_meta("1");
        storage.save_session(&child).await?;

        let child_original = storage
            .load_runtime_control_plane(child_id)
            .await?
            .expect("child control plane");
        let root_original = storage
            .load_runtime_control_plane(root_id)
            .await?
            .expect("root control plane");
        let evaluated = transaction_task_list(root_id, "evaluated");
        let mut child_updated = child_original.clone();
        child_updated.task_list = Some(evaluated.clone());
        child_updated.set_task_list_version_meta("2");
        let mut root_updated = root_original.clone();
        root_updated.task_list = Some(evaluated);
        root_updated.set_task_list_version_meta("2");

        // child < root lexically, matching the Storage transaction contract.
        Ok((child_original, child_updated, root_original, root_updated))
    }

    async fn assert_original_runtime_task_pair(storage: &SessionStoreV2) -> io::Result<()> {
        let child = storage
            .load_session("tx-child")
            .await?
            .expect("child remains");
        let root = storage
            .load_session("tx-root")
            .await?
            .expect("root remains");
        for (session, title, transcript, metadata_key, metadata_value) in [
            (
                &child,
                "original child",
                "child transcript secret",
                "unrelated.child",
                "child metadata secret",
            ),
            (
                &root,
                "original root",
                "root transcript secret",
                "unrelated.root",
                "root metadata secret",
            ),
        ] {
            assert_eq!(session.task_list_version_meta().as_deref(), Some("1"));
            assert_eq!(
                session.task_list.as_ref().map(|list| list.title.as_str()),
                Some(title)
            );
            assert_eq!(session.messages.len(), 1);
            assert_eq!(session.messages[0].content, transcript);
            assert_eq!(
                session.metadata.get(metadata_key).map(String::as_str),
                Some(metadata_value)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn child_task_cas_commits_with_another_store_reading() -> io::Result<()> {
        let (storage, temp) = create_temp_storage().await?;
        let (child, mut updated, root, _) = seed_runtime_task_transaction_pair(&storage).await?;
        updated
            .task_list
            .as_mut()
            .unwrap()
            .session_id
            .clone_from(&child.id);
        let reader = SessionStoreV2::new(temp.path().to_path_buf()).await?;
        let read_guard = reader.lock_runtime_task_sidecar_shared().await?;

        let committed = tokio::time::timeout(
            Duration::from_secs(3),
            storage.save_task_control_plane_if_matches(&child, &updated),
        )
        .await;
        drop(read_guard);
        assert!(committed.expect("a local Task CAS can share the profile read gate")?);
        assert_eq!(
            storage.take_runtime_task_durability_events(),
            vec![RuntimeTaskDurabilityEvent::SingleUpdatedSidecarPublished],
        );
        let saved = reader.load_runtime_control_plane(&child.id).await?.unwrap();
        assert_eq!(saved.task_list_version_meta().as_deref(), Some("2"));
        assert_eq!(saved.task_list.unwrap().session_id, child.id);
        let parent = reader.load_runtime_control_plane(&root.id).await?.unwrap();
        assert!(SessionStoreV2::runtime_task_owned_snapshot_matches(
            &parent, &root
        )?);
        Ok(())
    }

    #[tokio::test]
    async fn paired_task_success_records_durable_publish_order() -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let (child_original, child_updated, root_original, root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        assert!(storage.take_runtime_task_durability_events().is_empty());

        assert!(
            storage
                .save_task_control_planes_atomically(
                    &child_original,
                    &child_updated,
                    &root_original,
                    &root_updated,
                )
                .await?
        );
        assert_eq!(
            storage.take_runtime_task_durability_events(),
            vec![
                RuntimeTaskDurabilityEvent::JournalPublished,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
                RuntimeTaskDurabilityEvent::SecondUpdatedSidecarPublished,
                RuntimeTaskDurabilityEvent::JournalDeactivated,
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn paired_task_second_write_failure_rolls_back_both_originals() -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let (child_original, child_updated, root_original, root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        assert!(storage.take_runtime_task_durability_events().is_empty());
        storage
            .inject_runtime_task_transaction_fault(RuntimeTaskTransactionFault::SecondUpdatedWrite);

        let error = storage
            .save_task_control_planes_atomically(
                &child_original,
                &child_updated,
                &root_original,
                &root_updated,
            )
            .await
            .expect_err("second write must fail");
        assert!(error.to_string().contains("rolled back"), "{error}");
        assert_original_runtime_task_pair(&storage).await?;
        assert!(storage.runtime_task_journal_paths().await?.is_empty());
        assert_eq!(
            storage.take_runtime_task_durability_events(),
            vec![
                RuntimeTaskDurabilityEvent::JournalPublished,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
                RuntimeTaskDurabilityEvent::FirstRollbackSidecarPublished,
                RuntimeTaskDurabilityEvent::SecondRollbackSidecarPublished,
                RuntimeTaskDurabilityEvent::JournalDeactivated,
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn paired_task_commit_marker_removal_failure_rolls_back_before_error() -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let (child_original, child_updated, mut root_original, mut root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        // Seed the sidecar as it would look after an exact Root Task write.
        let tasks = root_original.task_list.as_mut().unwrap();
        tasks.items[0].status = TaskItemStatus::Blocked;
        let proof = bamboo_domain::ManagedTaskBlocker::from_committed_revision(
            "recorded-run".into(),
            1,
            1,
            tasks.items[0].id.clone(),
            tasks,
        )?;
        for snapshot in [&mut root_original, &mut root_updated] {
            snapshot
                .runtime_metadata
                .as_mut()
                .unwrap()
                .managed_task_blocker = Some(proof.clone());
        }
        fs::write(
            storage.runtime_json_path(&root_original.id).await?.unwrap(),
            serde_json::to_vec(&runtime_sidecar_snapshot(&root_original))?,
        )
        .await?;
        storage.inject_runtime_task_transaction_fault(RuntimeTaskTransactionFault::JournalRemove);

        let error = storage
            .save_task_control_planes_atomically(
                &child_original,
                &child_updated,
                &root_original,
                &root_updated,
            )
            .await
            .expect_err("journal removal failure cannot publish success");
        assert!(error.to_string().contains("rolled back"), "{error}");
        assert_original_runtime_task_pair(&storage).await?;
        let restored = storage
            .load_runtime_control_plane(&root_original.id)
            .await?
            .unwrap();
        assert_eq!(
            restored.runtime_metadata.unwrap().managed_task_blocker,
            Some(proof)
        );
        assert!(storage.runtime_task_journal_paths().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn paired_task_rollback_failure_retains_journal_and_fails_closed_until_recovery(
    ) -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let (child_original, child_updated, root_original, root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        storage
            .inject_runtime_task_transaction_fault(RuntimeTaskTransactionFault::SecondUpdatedWrite);
        storage
            .inject_runtime_task_transaction_fault(RuntimeTaskTransactionFault::FirstRollbackWrite);

        let error = storage
            .save_task_control_planes_atomically(
                &child_original,
                &child_updated,
                &root_original,
                &root_updated,
            )
            .await
            .expect_err("rollback failure must surface");
        assert!(error.to_string().contains("recovery required"), "{error}");
        assert_eq!(storage.runtime_task_journal_paths().await?.len(), 1);
        assert!(
            storage.load_session("tx-child").await.is_err(),
            "ordinary access must fail closed while an undo journal remains"
        );

        storage
            .recover_task_control_plane_transaction("tx-child", "tx-root")
            .await?;
        assert_original_runtime_task_pair(&storage).await?;
        assert!(storage.runtime_task_journal_paths().await?.is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn independent_store_sidecar_access_and_constructor_wait_for_live_pair_commit(
    ) -> io::Result<()> {
        let temp = TempDir::new().map_err(io::Error::other)?;
        let home = temp.path().to_path_buf();
        let first_store = Arc::new(SessionStoreV2::new(home.clone()).await?);
        let (child_original, child_updated, root_original, root_updated) =
            seed_runtime_task_transaction_pair(&first_store).await?;
        // This store starts with its own recovery flag clear. Correctness must
        // therefore come from the shared file lock + durable journal check.
        let second_store = Arc::new(SessionStoreV2::new(home.clone()).await?);

        let (first_write_reached, release_first_write) =
            first_store.pause_runtime_task_transaction_after_first_write();
        let commit_store = first_store.clone();
        let commit_child_original = child_original.clone();
        let commit_child_updated = child_updated.clone();
        let commit_root_original = root_original.clone();
        let commit_root_updated = root_updated.clone();
        let commit = tokio::spawn(async move {
            commit_store
                .save_task_control_planes_atomically(
                    &commit_child_original,
                    &commit_child_updated,
                    &commit_root_original,
                    &commit_root_updated,
                )
                .await
        });
        first_write_reached.wait().await;
        assert_eq!(first_store.runtime_task_journal_paths().await?.len(), 1);

        let load_store = second_store.clone();
        let mut full_load = tokio::spawn(async move { load_store.load_session("tx-child").await });
        let control_store = second_store.clone();
        let mut control_load =
            tokio::spawn(async move { control_store.load_runtime_control_plane("tx-root").await });
        let save_store = second_store.clone();
        // Queue an actually stale v1 writer. Once the shared lock is granted it
        // must fail before writing rather than silently substitute the durable
        // v2 Task fields while reporting the caller's v1 snapshot as saved.
        let mut save_snapshot = child_original.clone();
        save_snapshot
            .metadata
            .insert("independent.writer".to_string(), "preserved".to_string());
        let mut runtime_save =
            tokio::spawn(async move { save_store.save_runtime_state(&save_snapshot).await });
        let full_save_store = second_store.clone();
        let mut full_save_snapshot = root_original.clone();
        full_save_snapshot.metadata.insert(
            "independent.full-writer".to_string(),
            "preserved".to_string(),
        );
        let mut full_save =
            tokio::spawn(async move { full_save_store.save_session(&full_save_snapshot).await });
        let constructor_home = home.clone();
        let mut constructor =
            tokio::spawn(async move { SessionStoreV2::new(constructor_home).await });

        let blocked_for = std::time::Duration::from_millis(100);
        assert!(
            tokio::time::timeout(blocked_for, &mut full_load)
                .await
                .is_err(),
            "full load must not observe the first published sidecar"
        );
        assert!(
            tokio::time::timeout(blocked_for, &mut control_load)
                .await
                .is_err(),
            "control-plane load must not observe the first published sidecar"
        );
        assert!(
            tokio::time::timeout(blocked_for, &mut runtime_save)
                .await
                .is_err(),
            "runtime save must not overwrite a half-published transaction"
        );
        assert!(
            tokio::time::timeout(blocked_for, &mut full_save)
                .await
                .is_err(),
            "full save must not overwrite a half-published transaction"
        );
        assert!(
            tokio::time::timeout(blocked_for, &mut constructor)
                .await
                .is_err(),
            "a second constructor must not recover another store's live journal"
        );

        release_first_write.wait().await;
        assert!(commit.await.map_err(io::Error::other)??);

        let full = full_load
            .await
            .map_err(io::Error::other)??
            .expect("child remains");
        let control = control_load
            .await
            .map_err(io::Error::other)??
            .expect("root remains");
        let runtime_error = runtime_save
            .await
            .map_err(io::Error::other)?
            .expect_err("stale runtime save must report a Task conflict");
        assert_eq!(runtime_error.kind(), io::ErrorKind::WouldBlock);
        let full_save_error = full_save
            .await
            .map_err(io::Error::other)?
            .expect_err("stale full save must report a Task conflict");
        assert_eq!(full_save_error.kind(), io::ErrorKind::WouldBlock);
        let constructed = constructor.await.map_err(io::Error::other)??;
        for session in [&full, &control] {
            assert_eq!(session.task_list_version_meta().as_deref(), Some("2"));
            assert_eq!(
                session.task_list.as_ref().map(|list| list.title.as_str()),
                Some("evaluated")
            );
        }
        for storage in [second_store.as_ref(), &constructed] {
            let child = storage.load_session("tx-child").await?.expect("child");
            let root = storage.load_session("tx-root").await?.expect("root");
            for session in [&child, &root] {
                assert_eq!(session.task_list_version_meta().as_deref(), Some("2"));
                assert_eq!(
                    session.task_list.as_ref().map(|list| list.title.as_str()),
                    Some("evaluated")
                );
            }
            assert!(!child.metadata.contains_key("independent.writer"));
            assert!(!root.metadata.contains_key("independent.full-writer"));
        }
        assert!(first_store.runtime_task_journal_paths().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn paired_task_commit_rebases_on_current_non_task_control_plane() -> io::Result<()> {
        let temp = TempDir::new().map_err(io::Error::other)?;
        let home = temp.path().to_path_buf();
        let first_store = SessionStoreV2::new(home.clone()).await?;
        let (child_original, child_updated, root_original, root_updated) =
            seed_runtime_task_transaction_pair(&first_store).await?;
        let second_store = SessionStoreV2::new(home).await?;

        let mut current_child = second_store
            .load_runtime_control_plane("tx-child")
            .await?
            .expect("child");
        current_child.metadata.insert(
            "concurrent.child.status".to_string(),
            "must survive".to_string(),
        );
        second_store.save_runtime_state(&current_child).await?;
        let mut current_root = second_store
            .load_runtime_control_plane("tx-root")
            .await?
            .expect("root");
        current_root.metadata.insert(
            "concurrent.root.round".to_string(),
            "must survive".to_string(),
        );
        second_store.save_runtime_state(&current_root).await?;

        assert!(
            first_store
                .save_task_control_planes_atomically(
                    &child_original,
                    &child_updated,
                    &root_original,
                    &root_updated,
                )
                .await?,
            "Task-owned originals still match, so the narrow CAS should commit"
        );
        let child = first_store.load_session("tx-child").await?.expect("child");
        let root = first_store.load_session("tx-root").await?.expect("root");
        for session in [&child, &root] {
            assert_eq!(session.task_list_version_meta().as_deref(), Some("2"));
            assert_eq!(
                session.task_list.as_ref().map(|list| list.title.as_str()),
                Some("evaluated")
            );
        }
        assert_eq!(
            child
                .metadata
                .get("concurrent.child.status")
                .map(String::as_str),
            Some("must survive")
        );
        assert_eq!(
            root.metadata
                .get("concurrent.root.round")
                .map(String::as_str),
            Some("must survive")
        );
        Ok(())
    }

    #[tokio::test]
    async fn paired_task_cas_accepts_legacy_only_generation_metadata() -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let root_id = "legacy-task-root";
        let child_id = "legacy-task-child";
        let generation_key =
            bamboo_domain::session::runtime_metadata::keys::TASK_LIST_VERSION.to_string();
        let mut root = Session::new(root_id, "model");
        root.task_list = Some(transaction_task_list(root_id, "legacy root"));
        root.metadata
            .insert(generation_key.clone(), "1".to_string());
        assert!(root.runtime_metadata.is_none());
        storage.save_session(&root).await?;
        let mut child = Session::new_child(child_id, root_id, "model", "child");
        child.task_list = Some(transaction_task_list(root_id, "legacy child"));
        child.metadata.insert(generation_key, "1".to_string());
        assert!(child.runtime_metadata.is_none());
        storage.save_session(&child).await?;

        let child_original = storage
            .load_runtime_control_plane(child_id)
            .await?
            .expect("child");
        let root_original = storage
            .load_runtime_control_plane(root_id)
            .await?
            .expect("root");
        assert!(child_original.runtime_metadata.is_none());
        assert!(root_original.runtime_metadata.is_none());
        let evaluated = transaction_task_list(root_id, "legacy evaluated");
        let mut child_updated = child_original.clone();
        child_updated.task_list = Some(evaluated.clone());
        child_updated.set_task_list_version_meta("2");
        let mut root_updated = root_original.clone();
        root_updated.task_list = Some(evaluated);
        root_updated.set_task_list_version_meta("2");

        assert!(
            storage
                .save_task_control_planes_atomically(
                    &child_original,
                    &child_updated,
                    &root_original,
                    &root_updated,
                )
                .await?,
            "typed setter normalization must not look like a non-Task mutation"
        );
        for id in [child_id, root_id] {
            let session = storage.load_session(id).await?.expect("session");
            assert_eq!(session.task_list_version_meta().as_deref(), Some("2"));
            assert_eq!(
                session.task_list.as_ref().map(|list| list.title.as_str()),
                Some("legacy evaluated")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn ordinary_task_save_accepts_newer_generation_and_rejects_same_generation_divergence(
    ) -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let mut initial = Session::new("ordinary-task-rebase", "model");
        initial.set_task_list(transaction_task_list(&initial.id, "generation one"));
        initial.set_task_list_version_meta("1");
        storage.save_session(&initial).await?;

        let mut newer = initial.clone();
        newer.set_task_list(transaction_task_list(&newer.id, "generation two"));
        newer.set_task_list_version_meta("2");
        storage.save_runtime_state(&newer).await?;
        let durable_newer = storage
            .load_session(&newer.id)
            .await?
            .expect("newer session");
        assert_eq!(
            durable_newer
                .task_list
                .as_ref()
                .map(|list| list.title.as_str()),
            Some("generation two"),
            "a legitimate monotonic Taskwrite must not be rebased away"
        );

        let mut divergent = durable_newer.clone();
        divergent.set_task_list(transaction_task_list(
            &divergent.id,
            "same generation divergent",
        ));
        divergent.set_task_list_version_meta("2");
        divergent
            .metadata
            .insert("ordinary.non-task".to_string(), "must persist".to_string());
        let conflict = storage
            .save_runtime_state(&divergent)
            .await
            .expect_err("same-generation divergence must fail before writing");
        assert_eq!(conflict.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(
            divergent.task_list.as_ref().map(|list| list.title.as_str()),
            Some("same generation divergent"),
            "save must not mutate the caller-owned snapshot"
        );
        let durable = storage
            .load_session(&divergent.id)
            .await?
            .expect("durable session");
        assert_eq!(durable.task_list_version_meta().as_deref(), Some("2"));
        assert_eq!(
            durable.task_list.as_ref().map(|list| list.title.as_str()),
            Some("generation two"),
            "same-generation divergent content must preserve durable truth"
        );
        assert!(!durable.metadata.contains_key("ordinary.non-task"));
        Ok(())
    }

    async fn assert_corrupt_index_orphan_task_journal_recovers(
        marker_state: RuntimeTaskJournalMarkerState,
    ) -> io::Result<()> {
        assert!(matches!(
            marker_state,
            RuntimeTaskJournalMarkerState::Prepared | RuntimeTaskJournalMarkerState::Committing
        ));
        let (storage, temp) = create_temp_storage().await?;
        let (child_original, child_updated, root_original, _root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        let transaction_id = Uuid::new_v4().to_string();
        let journal = RuntimeTaskTransactionJournal {
            version: RUNTIME_TASK_TRANSACTION_VERSION,
            transaction_id,
            first: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: child_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&child_original).unwrap(),
                ),
                task_list: child_original.task_list.clone(),
                task_list_version: child_original
                    .task_list_version_meta()
                    .expect("child generation"),
            },
            second: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: root_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&root_original).unwrap(),
                ),
                task_list: root_original.task_list.clone(),
                task_list_version: root_original
                    .task_list_version_meta()
                    .expect("root generation"),
            },
        };
        let mut journal_path = storage.write_runtime_task_journal(&journal).await?;
        let journal_json = fs::read_to_string(&journal_path).await?;
        assert!(!journal_json.contains("transcript secret"));
        assert!(!journal_json.contains("metadata secret"));
        assert!(!journal_json.contains("unrelated.child"));
        assert!(!journal_json.contains("unrelated.root"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(storage.runtime_task_transaction_dir())
                .await?
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0, "journal directory must be private");
        }

        // Simulate process death after the first rename: leave the durable undo
        // journal and only the lexically first target at generation 2.
        storage
            .write_existing_runtime_sidecar_durable_unchecked(
                &child_updated,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
                &storage.lock_runtime_task_transaction_exclusive().await?,
            )
            .await?;
        if marker_state == RuntimeTaskJournalMarkerState::Committing {
            let committing = journal_path.with_extension("committing");
            atomic_rename(&journal_path, &committing).await?;
            sync_parent_directory_entry(&committing).await?;
            journal_path = committing;
        }
        assert!(journal_path.exists());
        let child_sidecar = storage
            .runtime_json_path("tx-child")
            .await?
            .expect("child runtime sidecar path");
        let root_sidecar = storage
            .runtime_json_path("tx-root")
            .await?
            .expect("root runtime sidecar path");
        assert!(child_sidecar.exists());
        assert!(root_sidecar.exists());

        // Exercise the constructor ordering hazard: corrupt-index handling
        // publishes an empty rebuild marker before orphan Task recovery. Undo
        // must therefore locate these intact authoritative session directories
        // without consulting that temporarily empty index.
        storage.fixture_legacy_index().await?;
        fs::write(storage.index_path(), b"{ corrupt sessions index").await?;
        drop(storage);

        let reopened = SessionStoreV2::new(temp.path().to_path_buf()).await?;
        assert_eq!(
            reopened.take_runtime_task_durability_events(),
            vec![
                RuntimeTaskDurabilityEvent::FirstRollbackSidecarPublished,
                RuntimeTaskDurabilityEvent::SecondRollbackSidecarPublished,
                RuntimeTaskDurabilityEvent::JournalDeactivated,
            ]
        );
        assert_original_runtime_task_pair(&reopened).await?;
        assert!(reopened.runtime_task_journal_paths().await?.is_empty());
        assert!(temp.path().join("sessions.json.bak").exists());
        let rebuilt_raw = fs::read_to_string(reopened.index_path()).await?;
        let rebuilt: SessionsIndex = serde_json::from_str(&rebuilt_raw)
            .map_err(|error| other_io_error(format!("parse rebuilt sessions index: {error}")))?;
        assert_eq!(rebuilt.version, SESSIONS_INDEX_VERSION);
        assert!(!rebuilt.rebuild_in_progress);
        assert_eq!(rebuilt.sessions.len(), 2);
        assert_eq!(
            rebuilt
                .sessions
                .get("tx-root")
                .map(|entry| entry.rel_path.as_str()),
            Some("sessions/tx-root")
        );
        assert_eq!(
            rebuilt
                .sessions
                .get("tx-child")
                .map(|entry| entry.rel_path.as_str()),
            Some("sessions/tx-root/children/tx-child")
        );
        Ok(())
    }

    #[tokio::test]
    async fn reopening_store_recovers_orphan_task_journal_without_transcript_or_metadata_copy(
    ) -> io::Result<()> {
        for marker_state in [
            RuntimeTaskJournalMarkerState::Prepared,
            RuntimeTaskJournalMarkerState::Committing,
        ] {
            assert_corrupt_index_orphan_task_journal_recovers(marker_state).await?;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rebuild_keeps_retry_marker_when_pair_transaction_crashes_mid_scan() -> io::Result<()> {
        let temp = TempDir::new().map_err(io::Error::other)?;
        let home = temp.path().to_path_buf();
        let rebuild_store = Arc::new(SessionStoreV2::new(home.clone()).await?);
        let (child_original, child_updated, root_original, root_updated) =
            seed_runtime_task_transaction_pair(&rebuild_store).await?;
        // Independent in-memory locks model the second Bamboo process that can
        // start a Task pair commit after constructor recovery releases its
        // exclusive cross-process guard.
        let commit_store = Arc::new(SessionStoreV2::new(home.clone()).await?);

        rebuild_store
            .update_index(|index| {
                *index = SessionsIndex::empty();
                index.version = 0;
                index.rebuild_in_progress = true;
                Ok(())
            })
            .await?;

        // Freeze the first per-entry lifecycle probe. Pair commits do not own
        // lifecycle, so the independent store can publish its journal and
        // first sidecar while rebuild is demonstrably mid-scan.
        let lifecycle = rebuild_store.lock_session_lifecycle_exclusive().await?;
        let rebuilding = Arc::clone(&rebuild_store);
        let rebuild = tokio::spawn(async move { rebuilding.rebuild_index_from_disk().await });
        tokio::task::yield_now().await;

        let (first_write_reached, _release_first_write) =
            commit_store.pause_runtime_task_transaction_after_first_write();
        let committing = Arc::clone(&commit_store);
        let commit = tokio::spawn(async move {
            committing
                .save_task_control_planes_atomically(
                    &child_original,
                    &child_updated,
                    &root_original,
                    &root_updated,
                )
                .await
        });
        first_write_reached.wait().await;
        assert_eq!(commit_store.runtime_task_journal_paths().await?.len(), 1);
        assert_eq!(
            commit_store.take_runtime_task_durability_events(),
            vec![
                RuntimeTaskDurabilityEvent::JournalPublished,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
            ]
        );

        // Cancellation models process death: the exclusive file guard drops,
        // while the prepared undo journal and first durable sidecar remain.
        commit.abort();
        assert!(
            commit
                .await
                .expect_err("commit task must be cancelled")
                .is_cancelled(),
            "cancelled commit must release the cross-process Task guard"
        );
        drop(lifecycle);

        let rebuild_error = rebuild
            .await
            .map_err(io::Error::other)?
            .expect_err("a pending journal must prevent rebuild finalization");
        assert!(
            rebuild_error.to_string().contains("recovery is required"),
            "{rebuild_error}"
        );
        {
            // The compatibility snapshot can still show the previous version.
            // Check the durable rebuild marker using an independent connection.
            let sqlite = rusqlite::Connection::open_with_flags(
                home.join("sessions-index.sqlite3"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .map_err(io::Error::other)?;
            let (version, rebuilding, rows): (u32, bool, i64) = sqlite
                .query_row(
                    "SELECT version, rebuilding, (SELECT COUNT(*) FROM index_entries)
                     FROM index_metadata WHERE id = 1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(io::Error::other)?;
            assert_eq!((version, rebuilding, rows), (0, true, 0));
        }
        assert_eq!(commit_store.runtime_task_journal_paths().await?.len(), 1);

        drop(commit_store);
        drop(rebuild_store);
        let reopened = SessionStoreV2::new(home).await?;
        assert_eq!(
            reopened.take_runtime_task_durability_events(),
            vec![
                RuntimeTaskDurabilityEvent::FirstRollbackSidecarPublished,
                RuntimeTaskDurabilityEvent::SecondRollbackSidecarPublished,
                RuntimeTaskDurabilityEvent::JournalDeactivated,
            ]
        );
        assert_original_runtime_task_pair(&reopened).await?;
        assert!(reopened.runtime_task_journal_paths().await?.is_empty());
        let rebuilt: SessionsIndex =
            serde_json::from_slice(&fs::read(reopened.index_path()).await?)
                .map_err(io::Error::other)?;
        assert_eq!(rebuilt.version, SESSIONS_INDEX_VERSION);
        assert!(!rebuilt.rebuild_in_progress);
        assert_eq!(rebuilt.sessions.len(), 2);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orphan_recovery_rejects_symlinked_child_without_writing_outside_sessions(
    ) -> io::Result<()> {
        use std::os::unix::fs::symlink;

        let (storage, temp) = create_temp_storage().await?;
        let (child_original, child_updated, root_original, _root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        let journal = RuntimeTaskTransactionJournal {
            version: RUNTIME_TASK_TRANSACTION_VERSION,
            transaction_id: Uuid::new_v4().to_string(),
            first: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: child_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&child_original).unwrap(),
                ),
                task_list: child_original.task_list.clone(),
                task_list_version: child_original
                    .task_list_version_meta()
                    .expect("child generation"),
            },
            second: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: root_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&root_original).unwrap(),
                ),
                task_list: root_original.task_list.clone(),
                task_list_version: root_original
                    .task_list_version_meta()
                    .expect("root generation"),
            },
        };
        let journal_path = storage.write_runtime_task_journal(&journal).await?;
        storage
            .write_existing_runtime_sidecar_durable_unchecked(
                &child_updated,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
                &storage.lock_runtime_task_transaction_exclusive().await?,
            )
            .await?;

        let child_dir = temp.path().join("sessions/tx-root/children/tx-child");
        let outside_dir = temp.path().join("outside-session-tree");
        fs::rename(&child_dir, &outside_dir).await?;
        symlink(&outside_dir, &child_dir).map_err(io::Error::other)?;
        let outside_runtime = outside_dir.join(RUNTIME_SIDECAR_FILE);
        let outside_before = fs::read(&outside_runtime).await?;
        storage.fixture_legacy_index().await?;
        fs::write(storage.index_path(), b"{ corrupt sessions index").await?;
        drop(storage);

        let error = SessionStoreV2::new(temp.path().to_path_buf())
            .await
            .expect_err("symlinked journal target must fail closed");
        assert!(
            error.to_string().contains("not a real directory"),
            "{error}"
        );
        assert_eq!(
            fs::read(&outside_runtime).await?,
            outside_before,
            "recovery must not rewrite runtime.json outside sessions/"
        );
        assert!(fs::symlink_metadata(&child_dir)
            .await?
            .file_type()
            .is_symlink());
        assert!(journal_path.exists(), "failed recovery must retain undo");
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orphan_recovery_rejects_symlinked_sessions_root_without_writing_outside_home(
    ) -> io::Result<()> {
        use std::os::unix::fs::symlink;

        let (storage, temp) = create_temp_storage().await?;
        let (child_original, child_updated, root_original, _root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        let journal = RuntimeTaskTransactionJournal {
            version: RUNTIME_TASK_TRANSACTION_VERSION,
            transaction_id: Uuid::new_v4().to_string(),
            first: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: child_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&child_original).unwrap(),
                ),
                task_list: child_original.task_list.clone(),
                task_list_version: child_original
                    .task_list_version_meta()
                    .expect("child generation"),
            },
            second: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: root_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&root_original).unwrap(),
                ),
                task_list: root_original.task_list.clone(),
                task_list_version: root_original
                    .task_list_version_meta()
                    .expect("root generation"),
            },
        };
        let journal_path = storage.write_runtime_task_journal(&journal).await?;
        storage
            .write_existing_runtime_sidecar_durable_unchecked(
                &child_updated,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
                &storage.lock_runtime_task_transaction_exclusive().await?,
            )
            .await?;

        let sessions_dir = temp.path().join("sessions");
        let outside_home = TempDir::new().map_err(io::Error::other)?;
        let outside_dir = outside_home.path().join("sessions");
        fs::rename(&sessions_dir, &outside_dir).await?;
        symlink(&outside_dir, &sessions_dir).map_err(io::Error::other)?;
        let outside_runtime = outside_dir.join("tx-root/children/tx-child/runtime.json");
        let outside_before = fs::read(&outside_runtime).await?;
        storage.fixture_legacy_index().await?;
        fs::write(storage.index_path(), b"{ corrupt sessions index").await?;
        drop(storage);

        let error = SessionStoreV2::new(temp.path().to_path_buf())
            .await
            .expect_err("symlinked sessions root must fail closed");
        assert!(
            error.to_string().contains("not a real directory"),
            "{error}"
        );
        assert_eq!(
            fs::read(&outside_runtime).await?,
            outside_before,
            "recovery must not rewrite runtime.json outside Bamboo home"
        );
        assert!(fs::symlink_metadata(&sessions_dir)
            .await?
            .file_type()
            .is_symlink());
        assert!(journal_path.exists(), "failed recovery must retain undo");
        Ok(())
    }

    #[tokio::test]
    async fn reopening_store_keeps_durable_pair_when_committed_marker_survives() -> io::Result<()> {
        let (storage, temp) = create_temp_storage().await?;
        let (child_original, child_updated, root_original, root_updated) =
            seed_runtime_task_transaction_pair(&storage).await?;
        let journal = RuntimeTaskTransactionJournal {
            version: RUNTIME_TASK_TRANSACTION_VERSION,
            transaction_id: Uuid::new_v4().to_string(),
            first: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: child_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&child_original).unwrap(),
                ),
                task_list: child_original.task_list.clone(),
                task_list_version: child_original
                    .task_list_version_meta()
                    .expect("child generation"),
            },
            second: TaskControlPlaneUndo {
                managed_task_blocker: None,
                session_id: root_original.id.clone(),
                conversation_witness: Some(
                    TaskConversationWitness::capture(&root_original).unwrap(),
                ),
                task_list: root_original.task_list.clone(),
                task_list_version: root_original
                    .task_list_version_meta()
                    .expect("root generation"),
            },
        };
        let prepared = storage.write_runtime_task_journal(&journal).await?;
        storage
            .write_existing_runtime_sidecar_durable_unchecked(
                &child_updated,
                RuntimeTaskDurabilityEvent::FirstUpdatedSidecarPublished,
                &storage.lock_runtime_task_transaction_exclusive().await?,
            )
            .await?;
        storage
            .write_existing_runtime_sidecar_durable_unchecked(
                &root_updated,
                RuntimeTaskDurabilityEvent::SecondUpdatedSidecarPublished,
                &storage.lock_runtime_task_transaction_exclusive().await?,
            )
            .await?;
        let committing = prepared.with_extension("committing");
        atomic_rename(&prepared, &committing).await?;
        sync_parent_directory_entry(&committing).await?;
        let committed = prepared.with_extension("committed");
        atomic_rename(&committing, &committed).await?;
        sync_parent_directory_entry(&committed).await?;
        drop(storage);

        let reopened = SessionStoreV2::new(temp.path().to_path_buf()).await?;
        assert_eq!(
            reopened.take_runtime_task_durability_events(),
            vec![RuntimeTaskDurabilityEvent::JournalDeactivated],
            "committed recovery must clean the marker without publishing either undo"
        );
        assert!(reopened.runtime_task_journal_paths().await?.is_empty());
        let child = reopened
            .load_session("tx-child")
            .await?
            .expect("child remains");
        let root = reopened
            .load_session("tx-root")
            .await?
            .expect("root remains");
        for (session, transcript, metadata_key, metadata_value) in [
            (
                &child,
                "child transcript secret",
                "unrelated.child",
                "child metadata secret",
            ),
            (
                &root,
                "root transcript secret",
                "unrelated.root",
                "root metadata secret",
            ),
        ] {
            assert_eq!(session.task_list_version_meta().as_deref(), Some("2"));
            assert_eq!(
                session.task_list.as_ref().map(|list| list.title.as_str()),
                Some("evaluated")
            );
            assert_eq!(session.messages[0].content, transcript);
            assert_eq!(
                session.metadata.get(metadata_key).map(String::as_str),
                Some(metadata_value)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_new_creates_sessions_directory() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let sessions_dir = bamboo_home.join("sessions");

        assert!(!sessions_dir.exists());
        let _storage = SessionStoreV2::new(bamboo_home).await?;
        assert!(sessions_dir.exists());

        Ok(())
    }

    #[tokio::test]
    async fn first_save_recreates_removed_home_before_opening_task_lock() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().join("removed-bamboo-home");
        let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
        fs::remove_dir_all(&bamboo_home).await?;

        let session = Session::new("first-save-after-home-removal", "model");
        storage.save_session(&session).await?;

        assert!(
            bamboo_home
                .join(RUNTIME_TASK_TRANSACTION_LOCK_FILE)
                .exists(),
            "the Task transaction lock parent must be recreated on first use"
        );
        assert!(storage.load_session(&session.id).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn clean_sidecar_reads_do_not_create_or_rechmod_journal_directory() -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let session = Session::new("clean-journal-probe", "model");
        storage.save_session(&session).await?;
        let journal_dir = storage.runtime_task_transaction_dir();
        fs::remove_dir(&journal_dir).await?;

        assert!(storage.load_session(&session.id).await?.is_some());
        assert!(
            !journal_dir.exists(),
            "ordinary clean reads must treat a missing journal directory as empty"
        );

        fs::create_dir(&journal_dir).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&journal_dir, std::fs::Permissions::from_mode(0o750)).await?;
            assert!(storage
                .load_runtime_control_plane(&session.id)
                .await?
                .is_some());
            let mode = fs::metadata(&journal_dir).await?.permissions().mode();
            assert_eq!(
                mode & 0o777,
                0o750,
                "ordinary clean reads must not repeat constructor/write chmod"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn root_token_budget_cleared_on_load_child_preserved() -> io::Result<()> {
        // #230: a Root persisted with a token_budget (pre-#180 stale cache) loads
        // with token_budget == None so it re-resolves; a Child's assigned
        // sub-budget survives the reload.
        let (storage, dir) = create_temp_storage().await?;

        let mut root = Session::new("root-1", "m");
        root.token_budget = Some(bamboo_domain::TokenBudget::for_model(1000));
        storage.save_session(&root).await?;
        let loaded = storage.load_session("root-1").await?.expect("root present");
        assert!(
            loaded.token_budget.is_none(),
            "stale Root token_budget must be cleared on load"
        );

        let mut explicit = Session::new_child_of("child-1", &loaded, "m", "c");
        let mut assigned = bamboo_domain::TokenBudget::for_model(48_000);
        assigned.max_output_tokens = 6_144;
        assigned.output_reserve_tokens = Some(1_024);
        explicit.token_budget = Some(assigned);
        let mut unknown = Session::new_child_of("child-2", &loaded, "m", "c");
        unknown.token_budget = Some(bamboo_domain::TokenBudget::for_model(48_000));
        storage.save_session(&explicit).await?;
        storage.save_session(&unknown).await?;
        let loaded_child = storage
            .load_session(&unknown.id)
            .await?
            .expect("child present");
        assert_eq!(loaded_child.token_budget, unknown.token_budget);
        drop(storage);

        // Check both the first cold load and the next load after a save. An
        // unknown output ceiling must not turn into a concrete default.
        for pass in 0..2 {
            let reopened = SessionStoreV2::new(dir.path().to_owned()).await?;
            for child in [&explicit, &unknown] {
                let loaded_child = reopened
                    .load_session(&child.id)
                    .await?
                    .expect("child present");
                assert_eq!(loaded_child.token_budget, child.token_budget);
                if pass == 0 {
                    reopened.save_session(&loaded_child).await?;
                }
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_new_creates_index_file() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let index_path = bamboo_home.join("sessions.json");

        assert!(!index_path.exists());
        let _storage = SessionStoreV2::new(bamboo_home).await?;
        assert!(index_path.exists());

        Ok(())
    }

    #[tokio::test]
    async fn sqlite_index_survives_stale_snapshot_and_exports_after_idle() -> io::Result<()> {
        let (storage, home) = create_temp_storage().await?;
        let first = Session::new("index-archived", "model");
        let second = Session::new("index-active", "model");
        storage.save_session(&first).await?;
        storage.export_session_index().await?;
        let cold = fs::read(storage.index_path()).await?;

        storage.save_session(&second).await?;
        assert!(storage.delete_session(&first.id).await?);
        assert_eq!(fs::read(storage.index_path()).await?, cold);
        let reopened = SessionStoreV2::new(home.path().to_owned()).await?;
        assert!(reopened.get_index_entry(&first.id).await.is_none());
        assert!(reopened.get_index_entry(&second.id).await.is_some());

        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                let snapshot: SessionsIndex =
                    serde_json::from_slice(&fs::read(storage.index_path()).await?)?;
                if snapshot.sessions.contains_key(&second.id) {
                    assert!(!snapshot.sessions.contains_key(&first.id));
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .map_err(io::Error::other)?
    }

    #[tokio::test]
    async fn title_lifecycle_is_indexed_and_legacy_rows_fail_safe() -> io::Result<()> {
        let (storage, _dir) = create_temp_storage().await?;
        let session = Session::new("pending-title", "m");
        storage.save_session(&session).await?;

        let entry = storage
            .get_index_entry(&session.id)
            .await
            .expect("saved session is indexed");
        assert!(!entry.title_generated);

        let mut legacy = serde_json::to_value(&entry).unwrap();
        legacy.as_object_mut().unwrap().remove("title_generated");
        let decoded: SessionIndexEntry = serde_json::from_value(legacy).unwrap();
        assert!(decoded.title_generated);

        Ok(())
    }

    // ── Runtime sidecar (③) ───────────────────────────────────────────────

    use bamboo_domain::AgentRuntimeState;

    fn session_with_history(id: &str, messages: usize, run_id: &str) -> Session {
        let mut s = Session::new(id.to_string(), "test-model".to_string());
        for i in 0..messages {
            s.add_message(Message::user(format!("msg-{i}")));
        }
        s.agent_runtime_state = Some(AgentRuntimeState::new(run_id));
        s
    }

    async fn read_session_json_raw(storage: &SessionStoreV2, id: &str) -> String {
        let path = storage.session_json_path(id).await.unwrap().unwrap();
        tokio::fs::read_to_string(path).await.unwrap()
    }

    #[tokio::test]
    async fn append_token_usage_record_writes_jsonl_in_session_dir() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;
        let s = session_with_history("tu-1", 1, "run-A");
        storage.save_session(&s).await?;

        storage
            .append_token_usage_record("tu-1", r#"{"round":1,"cache_read_input_tokens":0}"#)
            .await?;
        // A trailing newline in the caller's line must not produce a blank line.
        storage
            .append_token_usage_record("tu-1", "{\"round\":2,\"cache_read_input_tokens\":9000}\n")
            .await?;

        let rel = storage.resolve_rel_path("tu-1").await.unwrap();
        let path = storage.abs_path_from_rel(&rel).join(TOKEN_USAGE_FILE);
        assert!(
            path.exists(),
            "token-usage.jsonl should sit in the session dir"
        );

        let contents = tokio::fs::read_to_string(&path).await?;
        let lines: Vec<&str> = contents.lines().collect();
        // Storage is a unique per-test TempDir and every path resolves off the
        // instance `bamboo_home_dir` (not a process-global), so nothing outside
        // this test can write here — exactly two sequential appends ⇒ two lines.
        // If CI ever trips this again (#378), dump the file so the failure is
        // diagnosable (extra line + its source, or a lost append) instead of an
        // opaque count mismatch. Do NOT relax this to "records present": that
        // would mask a real double-write / lost-write regression.
        assert_eq!(
            lines.len(),
            2,
            "one line per appended record; actual token-usage.jsonl = {contents:?}"
        );
        assert!(lines[0].contains("\"round\":1"));
        assert!(lines[1].contains("\"round\":2"));
        // Each line is valid standalone JSON.
        for line in lines {
            serde_json::from_str::<serde_json::Value>(line).expect("each line is valid JSON");
        }
        Ok(())
    }

    #[tokio::test]
    async fn append_token_usage_record_is_noop_for_unindexed_session() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;
        // No save_session → not indexed yet. Must not error, must not create a file.
        storage
            .append_token_usage_record("never-saved", r#"{"round":1}"#)
            .await?;
        assert!(storage.resolve_rel_path("never-saved").await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn save_session_writes_runtime_sidecar() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;
        let mut s = session_with_history("sc-1", 2, "run-A");
        let assistant = Message::assistant("discovery", None);
        let anchor = assistant.id.clone();
        s.add_message(assistant);
        let item = bamboo_domain::ProviderTranscriptItem::try_from_payload(
            bamboo_domain::ProviderFamily::OpenAi,
            bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
            bamboo_domain::ProviderTranscriptOrigin::Provider,
            bamboo_domain::ProviderTranscriptAuthor::Model,
            serde_json::json!({
                "type":"tool_search_call","id":"tsc_search_sidecar","execution":"client","call_id":"search_sidecar",
                "status":"completed","arguments":{"query":"weather"}
            }),
        )
        .unwrap();
        s.append_provider_transcript_group(&anchor, None, vec![item])
            .unwrap();
        storage.save_session(&s).await?;

        let sidecar_path = storage.runtime_json_path("sc-1").await?.unwrap();
        assert!(
            sidecar_path.exists(),
            "save_session must write runtime.json"
        );

        // Sidecar must NOT carry the message history.
        let side = storage.read_runtime_sidecar("sc-1").await?.unwrap();
        assert!(side.messages.is_empty(), "sidecar messages must be cleared");
        assert!(side.provider_transcript.is_empty());
        assert_eq!(side.agent_runtime_state.as_ref().unwrap().run_id, "run-A");
        let loaded = storage.load_session("sc-1").await?.unwrap();
        assert_eq!(loaded.provider_transcript.groups().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn model_context_ledger_round_trips_through_session_persistence() -> io::Result<()> {
        use bamboo_domain::{
            deterministic_model_context_event_id, model_context_block_sha256,
            render_model_context_snapshot, ContextBlock, ContextBlockBaseline,
            ContextBlockPriority, ContextBlockStability, ContextBlockType, ModelContextEvent,
            ModelContextEventKind, ModelContextState,
        };

        let (storage, _t) = create_temp_storage().await?;
        let mut session = session_with_history("ledger-persistence", 2, "run-ledger");
        let block = ContextBlock::new(
            ContextBlockType::TaskSnapshot,
            ContextBlockPriority::High,
            ContextBlockStability::RoundDynamic,
            "Task",
            "durable context bytes",
        );
        let digest = model_context_block_sha256(&block);
        let id = deterministic_model_context_event_id(
            &session.id,
            3,
            ContextBlockType::TaskSnapshot,
            1,
            &digest,
        );
        let rendered_text = render_model_context_snapshot(&id, 3, 0, &block, 1, None);
        let state = ModelContextState {
            prefix_epoch: 3,
            next_sequence: 1,
            baselines: std::collections::BTreeMap::from([(
                ContextBlockType::TaskSnapshot,
                ContextBlockBaseline {
                    revision: 1,
                    content_sha256: digest.clone(),
                },
            )]),
            events: vec![ModelContextEvent {
                id,
                epoch: 3,
                sequence: 0,
                anchor_message_id: None,
                block_type: ContextBlockType::TaskSnapshot,
                revision: 1,
                supersedes_revision: None,
                kind: ModelContextEventKind::Snapshot,
                content_sha256: digest,
                rendered_text,
            }],
            cache_scope_sha256: Some("scope-hash".to_string()),
            transcript_item_sha256: vec!["item-hash".to_string()],
            ..ModelContextState::default()
        };
        session.model_context_state = Some(state.clone());

        storage.save_session(&session).await?;

        let sidecar = storage
            .read_runtime_sidecar(&session.id)
            .await?
            .expect("runtime sidecar");
        assert_eq!(sidecar.model_context_state.as_ref(), Some(&state));
        assert!(sidecar.messages.is_empty());

        let loaded = storage
            .load_session(&session.id)
            .await?
            .expect("persisted session");
        assert_eq!(loaded.model_context_state.as_ref(), Some(&state));
        assert_eq!(loaded.messages.len(), session.messages.len());
        assert!(loaded
            .messages
            .iter()
            .zip(&session.messages)
            .all(|(loaded, original)| {
                loaded.id == original.id
                    && loaded.role == original.role
                    && loaded.content == original.content
            }));
        Ok(())
    }

    #[tokio::test]
    async fn save_runtime_state_does_not_rewrite_session_json_messages() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;

        // Full save: 3 messages + run-A.
        let s = session_with_history("sc-2", 3, "run-A");
        storage.save_session(&s).await?;
        let raw_before = read_session_json_raw(&storage, "sc-2").await;
        assert!(!raw_before.contains("msg-2"));
        let path = storage.session_json_path("sc-2").await?.unwrap();
        let history = cold_main::read_text(&path).await?;
        assert!(history.contains("msg-2"));

        // Runtime-only save: bump control-plane to run-B AND (deviously) add a
        // 4th in-memory message. The sidecar must persist run-B but IGNORE the
        // message, and session.json must be left byte-identical.
        let mut s2 = s.clone();
        s2.agent_runtime_state = Some(AgentRuntimeState::new("run-B"));
        s2.add_message(Message::user("msg-3-should-not-persist"));
        storage.save_runtime_state(&s2).await?;

        let raw_after = read_session_json_raw(&storage, "sc-2").await;
        assert_eq!(cold_main::read_text(&path).await?, history);
        assert_eq!(
            raw_before, raw_after,
            "save_runtime_state must not touch session.json"
        );

        // Load overlays the sidecar: run-B control-plane + original 3 messages.
        let loaded = storage.load_session("sc-2").await?.unwrap();
        assert_eq!(loaded.agent_runtime_state.as_ref().unwrap().run_id, "run-B");
        assert_eq!(
            loaded.messages.len(),
            3,
            "runtime-only save must not add a message"
        );
        Ok(())
    }

    #[tokio::test]
    async fn save_runtime_state_falls_back_to_full_save_when_unpersisted() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;
        // Session was never saved: no index entry, no dir. save_runtime_state
        // must fall back to a full save so session.json + index get created.
        let s = session_with_history("sc-3", 1, "run-A");
        storage.save_runtime_state(&s).await?;

        let loaded = storage.load_session("sc-3").await?;
        assert!(
            loaded.is_some(),
            "fallback full save must create the session"
        );
        assert_eq!(loaded.unwrap().messages.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn paused_full_save_does_not_block_unrelated_full_save() -> io::Result<()> {
        let temp = TempDir::new().map_err(io::Error::other)?;
        let storage = Arc::new(SessionStoreV2::new(temp.path().to_path_buf()).await?);
        let paused = session_with_history("convoy-full-a", 2, "run-a");
        let unrelated = session_with_history("convoy-full-b", 2, "run-b");
        // Existing Root updates share lifecycle authority; first births do not.
        storage.save_session(&paused).await?;
        storage.save_session(&unrelated).await?;
        let (reached, release) =
            storage.pause_full_save_before_filesystem_commit_for_test(&paused.id);

        let paused_store = storage.clone();
        let paused_save = tokio::spawn(async move { paused_store.save_session(&paused).await });
        reached.wait().await;

        let unrelated_store = storage.clone();
        let unrelated_save =
            tokio::spawn(async move { unrelated_store.save_session(&unrelated).await });
        tokio::time::timeout(Duration::from_secs(2), unrelated_save)
            .await
            .expect("unrelated full save must not wait for paused session")
            .expect("unrelated full-save task")?;

        release.wait().await;
        paused_save.await.expect("paused full-save task")?;
        assert!(storage.session_write_locks.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn paused_full_save_does_not_block_unrelated_runtime_save() -> io::Result<()> {
        let temp = TempDir::new().map_err(io::Error::other)?;
        let storage = Arc::new(SessionStoreV2::new(temp.path().to_path_buf()).await?);
        let paused = session_with_history("convoy-runtime-a", 2, "run-a");
        let mut unrelated = session_with_history("convoy-runtime-b", 2, "run-b");
        storage.save_session(&paused).await?;
        storage.save_session(&unrelated).await?;
        unrelated.agent_runtime_state = Some(AgentRuntimeState::new("run-b-next"));
        let (reached, release) =
            storage.pause_full_save_before_filesystem_commit_for_test(&paused.id);

        let paused_store = storage.clone();
        let paused_save = tokio::spawn(async move { paused_store.save_session(&paused).await });
        reached.wait().await;

        let unrelated_store = storage.clone();
        let unrelated_save =
            tokio::spawn(async move { unrelated_store.save_runtime_state(&unrelated).await });
        tokio::time::timeout(Duration::from_secs(2), unrelated_save)
            .await
            .expect("unrelated runtime save must not wait for paused session")
            .expect("unrelated runtime-save task")?;

        release.wait().await;
        paused_save.await.expect("paused full-save task")?;
        assert!(storage.session_write_locks.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn paused_full_save_serializes_same_session_runtime_save() -> io::Result<()> {
        let temp = TempDir::new().map_err(io::Error::other)?;
        let storage = Arc::new(SessionStoreV2::new(temp.path().to_path_buf()).await?);
        let paused = session_with_history("same-session-order", 2, "run-a");
        storage.save_session(&paused).await?;
        let mut runtime = paused.clone();
        runtime.agent_runtime_state = Some(AgentRuntimeState::new("run-after-full"));
        let (reached, release) =
            storage.pause_full_save_before_filesystem_commit_for_test(&paused.id);

        let paused_store = storage.clone();
        let paused_save = tokio::spawn(async move { paused_store.save_session(&paused).await });
        reached.wait().await;

        let runtime_store = storage.clone();
        let mut runtime_save =
            tokio::spawn(async move { runtime_store.save_runtime_state(&runtime).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut runtime_save)
                .await
                .is_err(),
            "same-session runtime save must wait for the paused full save"
        );

        release.wait().await;
        paused_save.await.expect("paused full-save task")?;
        runtime_save.await.expect("runtime-save task")?;
        let loaded = storage
            .load_session("same-session-order")
            .await?
            .expect("session remains readable");
        assert_eq!(
            loaded
                .agent_runtime_state
                .as_ref()
                .map(|state| state.run_id.as_str()),
            Some("run-after-full")
        );
        assert!(storage.session_write_locks.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn peer_delivery_waits_for_ancestor_without_holding_reverse_lexical_child(
    ) -> io::Result<()> {
        use std::future::Future;
        let (store, _temp) = create_temp_storage().await?;
        let root = Session::new("z-root", "model");
        let child = Session::new_child_of("a-child", &root, "model", "child");
        store.save_session(&root).await?;
        store.save_session(&child).await?;
        let source = bamboo_domain::ActorSession::from_session(&child).unwrap();
        let target = bamboo_domain::ActorSession::from_session(&root).unwrap();
        // ParentQuestion acquires the ancestor Session before its child.
        let ancestor = store.acquire_session_maintenance_lock(&root.id).await?;
        let root_lock = store
            .session_write_locks
            .get(&root.id)
            .unwrap()
            .value()
            .clone();
        let owners = Arc::strong_count(&root_lock);
        let mut peer = Box::pin(store.lock_peer_delivery(&source, &target, None));
        tokio::time::timeout(
            Duration::from_secs(10),
            std::future::poll_fn(|cx| {
                assert!(peer.as_mut().poll(cx).is_pending());
                // The owned Mutex waiter retains an Arc as soon as it queues.
                if Arc::strong_count(&root_lock) > owners {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            }),
        )
        .await
        .expect("peer must reach the held ancestor lock");
        // Once peer is waiting for the ancestor, the answer writer must still
        // acquire the child. Child-first ordering would deadlock this step.
        let descendant = tokio::time::timeout(
            Duration::from_secs(10),
            store.acquire_session_maintenance_lock(&child.id),
        )
        .await
        .expect("peer must not hold child while waiting for ancestor")?;
        drop(descendant);
        drop(ancestor);
        drop(root_lock);
        drop(
            tokio::time::timeout(Duration::from_secs(10), peer)
                .await
                .expect("peer must proceed after the answer writer releases")?,
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_last_waiter_reclaims_session_write_locks() -> io::Result<()> {
        let temp = TempDir::new()?;
        let store = SessionStoreV2::new(temp.path().to_path_buf()).await?;
        for index in 0..512 {
            let id = format!("cancelled-child-{index}");
            let held = store.acquire_session_maintenance_lock(&id).await?;
            let mut waiter = Box::pin(store.acquire_session_write_lock(&id, SaveKind::Runtime));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    std::future::Future::poll(waiter.as_mut(), cx).is_pending()
                ))
                .await
            );
            drop(held);
            drop(waiter);
        }
        assert!(store.session_write_locks.is_empty());
        assert_eq!(
            store
                .persistence_metrics
                .waiting_saves
                .load(Ordering::Relaxed),
            0
        );
        Ok(())
    }

    #[tokio::test]
    async fn material_notification_proof_does_not_wait_for_another_roots_writer() -> io::Result<()>
    {
        let (store, home) = create_temp_storage().await?;
        for id in ["notification-busy", "notification-ready"] {
            store
                .save_session(&session_with_history(id, 2, "original-run"))
                .await?;
        }
        let peer = SessionStoreV2::new(home.path().to_owned()).await?;
        let held = store
            .acquire_session_maintenance_lock("notification-busy")
            .await?;
        for reader in [&store, &peer] {
            let busy = tokio::time::timeout(
                Duration::from_secs(2),
                reader.try_load_material_notification_source("notification-busy"),
            )
            .await
            .expect("proof acquisition must return while the Root remains locked");
            assert_eq!(busy.unwrap_err().kind(), io::ErrorKind::WouldBlock);
            assert!(reader
                .try_load_material_notification_source("notification-ready")
                .await?
                .is_some());
        }
        drop(held);
        assert!(store
            .try_load_material_notification_source("notification-busy")
            .await?
            .is_some());
        let tree = store
            .acquire_actor_tree_write_guard("notification-busy")
            .await?;
        assert_eq!(
            peer.acquire_actor_tree_write_guard_with_wait(
                "notification-busy",
                SessionLockWait::Try
            )
            .await
            .err()
            .expect("a retained tree proof must refuse nonblocking acquisition")
            .kind(),
            io::ErrorKind::WouldBlock
        );
        drop(tree);
        Ok(())
    }

    #[tokio::test]
    async fn independent_stores_serialize_same_session_without_blocking_other_ids() -> io::Result<()>
    {
        let temp = TempDir::new().map_err(io::Error::other)?;
        let first = Arc::new(SessionStoreV2::new(temp.path().to_path_buf()).await?);
        let shared = session_with_history("cross-store-shared", 2, "run-a");
        first.save_session(&shared).await?;
        let second = Arc::new(SessionStoreV2::new(temp.path().to_path_buf()).await?);

        let unrelated = session_with_history("cross-store-unrelated", 2, "run-b");
        second.save_session(&unrelated).await?;
        let mut runtime = shared.clone();
        runtime.agent_runtime_state = Some(AgentRuntimeState::new("run-after-cross-store-full"));
        let (reached, release) =
            first.pause_full_save_before_filesystem_commit_for_test(&shared.id);

        let first_save_store = first.clone();
        let paused = shared.clone();
        let first_save = tokio::spawn(async move { first_save_store.save_session(&paused).await });
        reached.wait().await;

        let unrelated_store = second.clone();
        let unrelated_save =
            tokio::spawn(async move { unrelated_store.save_session(&unrelated).await });
        tokio::time::timeout(Duration::from_secs(2), unrelated_save)
            .await
            .expect("another store must persist an unrelated id independently")
            .expect("unrelated cross-store save task")?;

        let cancelled_store = second.clone();
        let cancelled_runtime = runtime.clone();
        let cancelled =
            tokio::spawn(
                async move { cancelled_store.save_runtime_state(&cancelled_runtime).await },
            );
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancelled.abort();
        assert!(cancelled.await.is_err(), "contended save must be cancelled");
        assert_eq!(second.persistence_metrics().waiting_saves, 0);
        assert!(
            second.session_write_locks.is_empty(),
            "cancellation while the file lock is contended must reclaim the local lock entry"
        );

        let runtime_store = second.clone();
        let mut runtime_save =
            tokio::spawn(async move { runtime_store.save_runtime_state(&runtime).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut runtime_save)
                .await
                .is_err(),
            "the cross-process session lock must serialize the same id"
        );

        release.wait().await;
        first_save.await.expect("cross-store full-save task")?;
        runtime_save.await.expect("cross-store runtime-save task")?;
        let loaded = second
            .load_session("cross-store-shared")
            .await?
            .expect("shared session remains readable");
        assert_eq!(
            loaded
                .agent_runtime_state
                .as_ref()
                .map(|state| state.run_id.as_str()),
            Some("run-after-cross-store-full")
        );
        assert!(first.session_write_locks.is_empty());
        assert!(second.session_write_locks.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn deferred_search_index_shares_the_published_history_until_an_edit() -> io::Result<()> {
        let (storage, temp) = create_temp_storage().await?;
        let revision = temp.path().join("session.revision");
        fs::write(&revision, "r1").await?;
        let mut session = session_with_history("shared-search-snapshot", 1, "run-a");
        session.messages[0].content = "originalword".into();
        let mut save = FullSaveState {
            current_main: temp.path().join("session.json"),
            candidate: Arc::new(session),
            previous_main: None,
            previous_sidecar: None,
            child_runtime_bytes: None,
        };
        let queue = &storage.search_index_queue;
        queue.enqueue_snapshot(save.search_snapshot(None), revision.clone(), "r1".into());
        {
            // The single-threaded runtime cannot drain this job until we yield.
            let jobs = queue.state.lock().unwrap();
            let SearchIndexMutation::Upsert { session, .. } =
                &jobs.pending[&save.candidate.id].mutation
            else {
                panic!("full save should enqueue the published snapshot");
            };
            assert!(Arc::ptr_eq(session, &save.candidate));
        }
        Arc::make_mut(&mut save.candidate).messages[0].content = "laterword".into();
        storage.flush_search_index().await;
        let index = storage.search_index();
        let id = &save.candidate.id;
        let original = index
            .search_messages_in_session(id, "originalword", usize::MAX, &[], 1)
            .await?;
        assert_eq!(original.indexed_source_revision.as_deref(), Some("r1"));
        assert_eq!(original.matches.len(), 1);
        let later = index
            .search_messages_in_session(id, "laterword", usize::MAX, &[], 1)
            .await?;
        assert!(later.matches.is_empty());

        // A separate presentation candidate takes precedence over the saved buffer.
        let mut visible = save.candidate.as_ref().clone();
        visible.messages[0].content = "visibleword".into();
        fs::write(&revision, "r2").await?;
        queue.enqueue_snapshot(save.search_snapshot(Some(&visible)), revision, "r2".into());
        storage.flush_search_index().await;
        let edited = index
            .search_messages_in_session(id, "visibleword", usize::MAX, &[], 1)
            .await?;
        assert_eq!(edited.indexed_source_revision.as_deref(), Some("r2"));
        assert_eq!(edited.matches.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn deferred_search_index_keeps_the_snapshot_taken_at_enqueue() -> io::Result<()> {
        let (storage, temp) = create_temp_storage().await?;
        let revision = temp.path().join("session.revision");
        fs::write(&revision, "r1").await?;
        let mut session = session_with_history("search-snapshot", 1, "run-a");
        session.messages[0].content = "queuedword".into();
        storage
            .search_index_queue
            .enqueue_upsert(&session, revision, "r1".into());

        // On the single-thread runtime the worker cannot start until we yield.
        session.messages[0].content = "lateredit".into();
        storage.flush_search_index().await;
        let index = storage.search_index();
        let queued = index
            .search_messages_in_session(&session.id, "queuedword", usize::MAX, &[], 1)
            .await?;
        assert_eq!(queued.indexed_source_revision.as_deref(), Some("r1"));
        assert_eq!(queued.matches.len(), 1);
        let edited = index
            .search_messages_in_session(&session.id, "lateredit", usize::MAX, &[], 1)
            .await?;
        assert!(edited.matches.is_empty());
        Ok(())
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[tokio::test]
    async fn search_revision_append_fences_delayed_upsert() -> io::Result<()> {
        let (storage, temp) = create_temp_storage().await?;
        let path = temp.path().join(SEARCH_INDEX_REVISION_FILE);
        let old = Uuid::new_v4().to_string();
        fs::write(&path, &old).await?;
        let mut session = session_with_history("search-append", 1, "run-a");
        session.messages[0].content = "staleversion".into();
        let stale = Arc::new(session.clone());
        let fresh = Uuid::new_v4().to_string();
        let mut pending = search_revision::Append::prepare(&path, fresh.as_bytes()).unwrap();
        pending.commit(&path)?;
        session.messages[0].content = "currentversion".into();
        let index = storage.search_index();
        index
            .upsert_session_if_current(Arc::new(session.clone()), &path, &pending.expected)
            .await?;
        index.upsert_session_if_current(stale, &path, &old).await?;
        let page = index
            .search_messages_in_session(&session.id, "currentversion", usize::MAX, &[], 1)
            .await?;
        assert_eq!(
            page.indexed_source_revision.as_deref(),
            Some(pending.expected.as_str())
        );
        assert_eq!(page.matches.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn deferred_search_index_coalesces_to_latest_session_and_delete() -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        let mut session = session_with_history("search-generation", 1, "run-a");
        session.title = "old queued title".to_string();
        storage.save_session(&session).await?;
        let stale_session = session.clone();
        let revision_path = storage
            .sessions_root_dir()
            .join(&session.id)
            .join(SEARCH_INDEX_REVISION_FILE);
        let stale_revision = fs::read_to_string(&revision_path).await?;
        session.title = "newest queued title".to_string();
        session.updated_at = Utc::now() + chrono::Duration::milliseconds(1);
        storage.save_session(&session).await?;
        storage.flush_search_index().await;

        let published_revision = storage
            .search_source_revision(&session.id)
            .await?
            .expect("saved Session publishes a search revision");
        let page = storage
            .search_index()
            .search_messages_in_session(&session.id, "msg", usize::MAX, &[], 10)
            .await?;
        assert_eq!(
            page.indexed_source_revision.as_deref(),
            Some(published_revision.as_str())
        );
        assert_eq!(page.indexed_updated_at, Some(session.updated_at));

        storage
            .search_index()
            .upsert_session_if_current(Arc::new(stale_session), &revision_path, &stale_revision)
            .await?;

        let newest = storage.search_index().search("newest", 10).await?;
        assert!(newest
            .iter()
            .any(|entry| entry.session_id == "search-generation"));
        let stale = storage.search_index().search("old queued", 10).await?;
        assert!(stale
            .iter()
            .all(|entry| entry.session_id != "search-generation"));

        let current_revision = fs::read_to_string(&revision_path).await?;
        assert!(
            storage
                .delete_session_recursive("search-generation", true)
                .await?
        );
        storage.flush_search_index().await;
        storage
            .search_index()
            .upsert_session_if_current(Arc::new(session.clone()), &revision_path, &current_revision)
            .await?;
        let deleted = storage.search_index().search("newest", 10).await?;
        assert!(deleted
            .iter()
            .all(|entry| entry.session_id != "search-generation"));

        session = storage
            .recreate_root_session(&session.id, &session.model)
            .await?;
        session.title = "recreated searchable title".to_string();
        session.updated_at = Utc::now() + chrono::Duration::milliseconds(2);
        storage.save_session(&session).await?;
        storage.flush_search_index().await;
        storage
            .search_index()
            .delete_session_if_source_missing(&session.id, &revision_path)
            .await?;
        let recreated = storage.search_index().search("recreated", 10).await?;
        assert!(recreated
            .iter()
            .any(|entry| entry.session_id == "search-generation"));
        Ok(())
    }

    #[tokio::test]
    async fn search_rebuild_repairs_unchanged_snapshots_without_replacing_message_ids(
    ) -> io::Result<()> {
        let (storage, temp) = create_temp_storage().await?;
        let mut session = session_with_history("search-repair", 2, "run-a");
        session.title = "repairable beacon".into();
        session.messages[0].content = "repairable quartz".into();
        storage.save_session(&session).await?;
        storage.flush_search_index().await;
        let conn = rusqlite::Connection::open(storage.search_index().db_path()).unwrap();
        let identities = |conn: &rusqlite::Connection| {
            conn.prepare(
                "SELECT message_id, search_rowid FROM session_messages_search ORDER BY message_id",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
        };
        let before = identities(&conn);
        conn.execute_batch(
            "DELETE FROM sessions_search_fts;
            UPDATE session_messages_search_fts SET content='stale payload';",
        )
        .unwrap();
        drop(storage);

        // Reopen the store and run the same rebuild used by server startup.
        let reopened = SessionStoreV2::new(temp.path().to_path_buf()).await?;
        reopened.rebuild_search_index().await?;
        assert_eq!(identities(&conn), before);
        assert_eq!(reopened.search_index().search("beacon", 10).await?.len(), 1);
        assert_eq!(reopened.search_index().search("quartz", 10).await?.len(), 1);
        assert!(reopened
            .search_index()
            .search("stale", 10)
            .await?
            .is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn persistence_metrics_report_bounded_create_latency_percentiles() -> io::Result<()> {
        let (storage, _temp) = create_temp_storage().await?;
        for millis in [10, 20, 30, 40, 50] {
            storage.record_session_create_latency(Duration::from_millis(millis));
        }
        let metrics = storage.persistence_metrics();
        assert_eq!(metrics.create_latency.count, 5);
        assert_eq!(metrics.create_latency.p50_ms, 30);
        assert_eq!(metrics.create_latency.p95_ms, 50);
        assert_eq!(metrics.create_latency.max_ms, 50);
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_child_sidecar_is_ignored_and_session_still_loads() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;
        let parent = Session::new("sc-parent", "test-model");
        storage.save_session(&parent).await?;
        let mut s = Session::new_child("sc-4", &parent.id, "test-model", "child");
        s.add_message(Message::user("msg-0"));
        s.add_message(Message::user("msg-1"));
        s.agent_runtime_state = Some(AgentRuntimeState::new("run-A"));
        storage.save_session(&s).await?;

        // Corrupt the sidecar.
        let sidecar_path = storage.runtime_json_path("sc-4").await?.unwrap();
        tokio::fs::write(&sidecar_path, b"{ not valid json").await?;

        // A Child still loads from session.json; its corrupt sidecar is ignored.
        let loaded = storage.load_session("sc-4").await?.unwrap();
        assert_eq!(loaded.messages.len(), 2);
        assert_eq!(loaded.agent_runtime_state.as_ref().unwrap().run_id, "run-A");
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_index_is_backed_up_and_rebuilt_from_disk() -> io::Result<()> {
        // #342: a corrupt sessions.json must NOT be boot-fatal. On construction
        // the store backs it up to sessions.json.bak, rebuilds the index by
        // scanning the on-disk session tree, and every intact session.json (root
        // AND child) becomes reachable again.
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();

        // Persist a root and a child under it, then drop the store.
        {
            let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
            let root = Session::new("root-1", "m");
            storage.save_session(&root).await?;
            let child = Session::new_child_of("child-1", &root, "m", "c");
            storage.save_session(&child).await?;
            storage.fixture_legacy_index().await?;
        }

        // Corrupt the global index (truncated / invalid JSON).
        let index_path = bamboo_home.join("sessions.json");
        tokio::fs::write(&index_path, b"{ not valid json").await?;

        // (a) Re-opening on the same dir must SUCCEED, not hard-error.
        let recovered = SessionStoreV2::new(bamboo_home.clone()).await?;

        // (b) Both sessions are indexed again, with the correct rel_paths, so
        // they actually resolve + load from disk.
        assert_eq!(
            recovered.resolve_rel_path("root-1").await.as_deref(),
            Some("sessions/root-1"),
            "root must be recovered with its on-disk rel_path"
        );
        assert_eq!(
            recovered.resolve_rel_path("child-1").await.as_deref(),
            Some("sessions/root-1/children/child-1"),
            "child must be recovered with its on-disk rel_path"
        );
        assert!(
            recovered.get_index_entry("root-1").await.is_some(),
            "root index entry must exist after rebuild"
        );
        assert!(
            recovered.load_session("root-1").await?.is_some(),
            "recovered root must load from disk"
        );
        let loaded_child = recovered
            .load_session("child-1")
            .await?
            .expect("recovered child must load from disk");
        assert_eq!(loaded_child.parent_session_id.as_deref(), Some("root-1"));
        assert_eq!(loaded_child.root_session_id, "root-1");

        // (c) The corrupt index was preserved as sessions.json.bak, and a fresh
        // valid sessions.json was re-materialized.
        assert!(
            bamboo_home.join("sessions.json.bak").exists(),
            "corrupt sessions.json must be backed up to sessions.json.bak"
        );
        assert!(
            index_path.exists(),
            "a fresh sessions.json must be written after rebuild"
        );

        Ok(())
    }

    #[tokio::test]
    async fn v2_index_migrates_workspace_paths_from_root_and_child_sessions() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();

        {
            let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
            let mut root = Session::new("workspace-root", "m");
            root.set_workspace_path_meta("  /workspaces/root  ");
            storage.save_session(&root).await?;

            let mut child = Session::new_child_of("workspace-child", &root, "m", "child");
            child.set_workspace_path_meta("/workspaces/child");
            storage.save_session(&child).await?;

            let legacy_without_workspace = Session::new("workspace-missing", "m");
            storage.save_session(&legacy_without_workspace).await?;

            // A malformed sibling must not prevent recovery of intact sessions.
            let broken_dir = bamboo_home.join("sessions/broken");
            tokio::fs::create_dir_all(&broken_dir).await?;
            tokio::fs::write(broken_dir.join("session.json"), b"{ invalid json").await?;
            storage.fixture_legacy_index().await?;
        }

        let index_path = bamboo_home.join("sessions.json");
        let mut legacy: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&index_path).await?)
                .map_err(|error| other_io_error(error.to_string()))?;
        legacy["version"] = serde_json::json!(2);
        for entry in legacy["sessions"]
            .as_object_mut()
            .expect("sessions object")
            .values_mut()
        {
            entry
                .as_object_mut()
                .expect("entry")
                .remove("workspace_path");
        }
        tokio::fs::write(
            &index_path,
            serde_json::to_vec_pretty(&legacy)
                .map_err(|error| other_io_error(error.to_string()))?,
        )
        .await?;

        let migrated = SessionStoreV2::new(bamboo_home.clone()).await?;
        assert_eq!(
            migrated
                .get_index_entry("workspace-root")
                .await
                .and_then(|entry| entry.workspace_path),
            Some("/workspaces/root".to_string())
        );
        assert_eq!(
            migrated
                .get_index_entry("workspace-child")
                .await
                .and_then(|entry| entry.workspace_path),
            Some("/workspaces/child".to_string())
        );
        assert!(migrated.get_index_entry("broken").await.is_none());
        assert_eq!(
            migrated
                .get_index_entry("workspace-missing")
                .await
                .and_then(|entry| entry.workspace_path),
            None
        );

        let persisted: SessionsIndex = serde_json::from_slice(&tokio::fs::read(index_path).await?)
            .map_err(|error| other_io_error(error.to_string()))?;
        assert_eq!(persisted.version, SESSIONS_INDEX_VERSION);
        Ok(())
    }

    #[tokio::test]
    async fn v4_index_rebuilds_session_activity_waits_from_runtime_sidecars() -> io::Result<()> {
        use bamboo_domain::{
            AgentRuntimeState, ChildWaitPolicy, WaitingForBashState, WaitingForChildrenState,
        };

        let home = TempDir::new()?;
        let path = home.path().to_path_buf();
        let now = Utc::now();
        {
            let storage = SessionStoreV2::new(path.clone()).await?;
            let mut shell = Session::new("shell-wait", "m");
            storage.save_session(&shell).await?;
            let mut shell_runtime = AgentRuntimeState::new("shell-run");
            shell_runtime.waiting_for_bash =
                Some(WaitingForBashState::for_bash(vec!["shell".into()], now));
            shell.metadata.insert(
                "agent.runtime.state".into(),
                serde_json::to_string(&shell_runtime)?,
            );
            storage.save_runtime_state(&shell).await?;
            assert!(
                storage
                    .get_index_entry("shell-wait")
                    .await
                    .unwrap()
                    .waiting_for_bash
            );

            let mut parent = Session::new("child-wait", "m");
            let mut parent_runtime = AgentRuntimeState::new("child-run");
            parent_runtime.waiting_for_children = Some(WaitingForChildrenState::for_children(
                vec!["child".into()],
                ChildWaitPolicy::All,
                now,
            ));
            parent.agent_runtime_state = Some(parent_runtime);
            storage.save_session(&parent).await?;
            storage.fixture_legacy_index().await?;
        }

        let index_path = path.join("sessions.json");
        let mut index: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&index_path).await?)?;
        index["version"] = serde_json::json!(4);
        for entry in index["sessions"].as_object_mut().unwrap().values_mut() {
            let fields = entry.as_object_mut().unwrap();
            fields.remove("waiting_for_children");
            fields.remove("waiting_for_bash");
        }
        tokio::fs::write(&index_path, serde_json::to_vec(&index)?).await?;

        let storage = SessionStoreV2::new(path).await?;
        let shell = storage.get_index_entry("shell-wait").await.unwrap();
        let parent = storage.get_index_entry("child-wait").await.unwrap();
        assert!(shell.waiting_for_bash);
        assert!(!shell.waiting_for_children);
        assert!(parent.waiting_for_children);
        assert!(!parent.waiting_for_bash);
        Ok(())
    }

    #[tokio::test]
    async fn v3_index_migrates_project_ids_from_root_and_child_sessions() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();

        {
            let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
            let mut root = Session::new("project-root", "m");
            root.set_project_id_meta("01JROOTPROJECT00000000000000");
            storage.save_session(&root).await?;

            let mut child = Session::new_child_of("project-child", &root, "m", "child");
            child.metadata.insert(
                "project_id".to_string(),
                "01JCHILDPROJECT000000000000".to_string(),
            );
            storage.save_session(&child).await?;

            let unassigned = Session::new("project-unassigned", "m");
            storage.save_session(&unassigned).await?;
            storage.fixture_legacy_index().await?;
        }

        let index_path = bamboo_home.join("sessions.json");
        let mut legacy: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&index_path).await?)
                .map_err(|error| other_io_error(error.to_string()))?;
        legacy["version"] = serde_json::json!(3);
        for entry in legacy["sessions"]
            .as_object_mut()
            .expect("sessions object")
            .values_mut()
        {
            entry.as_object_mut().expect("entry").remove("project_id");
        }
        tokio::fs::write(
            &index_path,
            serde_json::to_vec_pretty(&legacy)
                .map_err(|error| other_io_error(error.to_string()))?,
        )
        .await?;

        let migrated = SessionStoreV2::new(bamboo_home.clone()).await?;
        assert_eq!(
            migrated
                .get_index_entry("project-root")
                .await
                .and_then(|entry| entry.project_id),
            Some("01JROOTPROJECT00000000000000".to_string())
        );
        assert_eq!(
            migrated
                .get_index_entry("project-child")
                .await
                .and_then(|entry| entry.project_id),
            Some("01JCHILDPROJECT000000000000".to_string())
        );
        assert_eq!(
            migrated
                .get_index_entry("project-unassigned")
                .await
                .and_then(|entry| entry.project_id),
            None
        );

        let persisted: SessionsIndex = serde_json::from_slice(&tokio::fs::read(index_path).await?)
            .map_err(|error| other_io_error(error.to_string()))?;
        assert_eq!(persisted.version, SESSIONS_INDEX_VERSION);
        Ok(())
    }

    #[tokio::test]
    async fn workspace_path_updates_index_on_full_and_runtime_only_saves() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let mut session = Session::new("workspace-update", "m");
        session.set_workspace_path_meta("  /workspaces/first  ");
        storage.save_session(&session).await?;
        assert_eq!(
            storage
                .get_index_entry(&session.id)
                .await
                .and_then(|entry| entry.workspace_path),
            Some("/workspaces/first".to_string())
        );

        session.set_workspace_path_meta(" /workspaces/latest ");
        storage.save_runtime_state(&session).await?;
        assert_eq!(
            storage
                .get_index_entry(&session.id)
                .await
                .and_then(|entry| entry.workspace_path),
            Some("/workspaces/latest".to_string())
        );
        Ok(())
    }

    #[tokio::test]
    async fn project_id_updates_index_on_full_and_runtime_only_saves() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let mut session = Session::new("project-update", "m");
        session.set_project_id_meta(" 01JPROJECTFIRST000000000000 ");
        storage.save_session(&session).await?;
        assert_eq!(
            storage
                .get_index_entry(&session.id)
                .await
                .and_then(|entry| entry.project_id),
            Some("01JPROJECTFIRST000000000000".to_string())
        );

        session.set_project_id_meta(" 01JPROJECTLATEST00000000000 ");
        session.metadata_version += 1;
        storage.save_runtime_state(&session).await?;
        assert_eq!(
            storage
                .get_index_entry(&session.id)
                .await
                .and_then(|entry| entry.project_id),
            Some("01JPROJECTLATEST00000000000".to_string())
        );
        Ok(())
    }

    #[tokio::test]
    async fn malformed_legacy_project_id_isolated_from_session_index() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let mut malformed = Session::new("project-malformed", "m");
        malformed
            .metadata
            .insert("project_id".to_string(), "../unsafe".to_string());
        storage.save_session(&malformed).await?;

        let healthy = Session::new("project-healthy", "m");
        storage.save_session(&healthy).await?;

        assert_eq!(
            storage
                .get_index_entry(&malformed.id)
                .await
                .and_then(|entry| entry.project_id),
            None
        );
        assert!(storage.get_index_entry(&healthy.id).await.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_overlays_runtime_sidecar_control_plane() -> io::Result<()> {
        // #342 review: rebuild must overlay runtime.json (the freshest
        // control-plane) on top of session.json, exactly like load_session.
        // A runtime-only save updates ONLY the sidecar, so a session that
        // completed that way must be recovered as "completed", not the stale
        // "running" still baked into session.json.
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();

        {
            let storage = SessionStoreV2::new(bamboo_home.clone()).await?;

            // Full save: session.json + sidecar both carry "running".
            let mut root = Session::new("rb-overlay", "m");
            root.metadata
                .insert("last_run_status".into(), "running".into());
            storage.save_session(&root).await?;

            // Runtime-only save: bump ONLY the sidecar to "completed".
            // session.json is left byte-identical (still "running").
            let mut updated = root.clone();
            updated
                .metadata
                .insert("last_run_status".into(), "completed".into());
            storage.save_runtime_state(&updated).await?;

            // Sanity: session.json on disk still carries the stale status.
            let raw = read_session_json_raw(&storage, "rb-overlay").await;
            assert!(
                raw.contains("running"),
                "session.json must still carry the pre-sidecar status"
            );
            storage.fixture_legacy_index().await?;
        }

        // Corrupt the index, then reopen → triggers rebuild-from-disk.
        tokio::fs::write(bamboo_home.join("sessions.json"), b"{ not valid json").await?;
        let recovered = SessionStoreV2::new(bamboo_home.clone()).await?;

        // The rebuilt index entry must reflect the SIDECAR's fresh "completed",
        // NOT session.json's stale "running". Without the overlay fix the rebuild
        // reads session.json only and this is "running", so the test fails.
        let entry = recovered
            .get_index_entry("rb-overlay")
            .await
            .expect("root recovered into rebuilt index");
        assert_eq!(
            entry.last_run_status.as_deref(),
            Some("completed"),
            "rebuild must overlay runtime.json control-plane, not the stale session.json"
        );
        Ok(())
    }

    #[tokio::test]
    async fn missing_index_starts_empty_and_does_not_back_up() -> io::Result<()> {
        // A *missing* sessions.json keeps the fresh-empty-index behavior: no
        // rebuild is triggered and no sessions.json.bak is produced.
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();

        let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
        assert!(storage.list_index_entries().await.is_empty());
        assert!(
            !bamboo_home.join("sessions.json.bak").exists(),
            "a missing index must not produce a .bak backup"
        );
        Ok(())
    }

    #[tokio::test]
    async fn fresh_constructor_waits_for_index_claim_then_reloads_published_index() -> io::Result<()>
    {
        // Prepare valid index bytes containing one entry without pre-populating
        // the fresh target directory used by the race below.
        let seed_dir = TempDir::new().map_err(io::Error::other)?;
        let seed_store = SessionStoreV2::new(seed_dir.path().to_path_buf()).await?;
        let seeded = Session::new("init-race-survivor", "test-model");
        seed_store.save_session(&seeded).await?;
        seed_store.export_session_index().await?;
        let seeded_index = fs::read(seed_dir.path().join("sessions.json")).await?;

        let target_dir = TempDir::new().map_err(io::Error::other)?;
        let target_home = target_dir.path().to_path_buf();
        let claim = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(target_home.join(SESSION_INDEX_LOCK_FILE))?;
        FileExt::lock_exclusive(&claim)?;

        let contender_home = target_home.clone();
        let mut contender = tokio::spawn(async move { SessionStoreV2::new(contender_home).await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut contender)
                .await
                .is_err(),
            "fresh initialization must inspect and publish only after acquiring the index claim"
        );

        // Simulate the process currently owning the claim publishing an index
        // between the contender's start and its eventual inspection.
        fs::write(target_home.join("sessions.json"), seeded_index).await?;
        FileExt::unlock(&claim)?;

        let storage = tokio::time::timeout(std::time::Duration::from_secs(2), contender)
            .await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)??;
        assert!(storage
            .get_index_entry("init-race-survivor")
            .await
            .is_some());
        let persisted: SessionsIndex =
            serde_json::from_slice(&fs::read(target_home.join("sessions.json")).await?)
                .map_err(io::Error::other)?;
        assert!(persisted.sessions.contains_key("init-race-survivor"));
        Ok(())
    }

    // ── ⑤ Runtime sidecar migration ──────────────────────────────────────

    #[tokio::test]
    async fn migration_backfills_sidecars_for_legacy_children() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let storage = SessionStoreV2::new(bamboo_home.clone()).await?;

        // Child migration remains compatible. A main-only Root is ambiguous
        // and cannot establish a current Project revision through migration.
        let parent = Session::new("migration-root", "model");
        storage.save_session(&parent).await?;
        let mut a = Session::new_child("mig-a", &parent.id, "model", "child");
        a.messages = session_with_history("history-a", 3, "run-A").messages;
        a.agent_runtime_state = Some(AgentRuntimeState::new("run-A"));
        let mut b = Session::new_child("mig-b", &parent.id, "model", "child");
        b.messages = session_with_history("history-b", 1, "run-B").messages;
        b.agent_runtime_state = Some(AgentRuntimeState::new("run-B"));
        storage.save_session(&a).await?;
        storage.save_session(&b).await?;
        for id in ["mig-a", "mig-b"] {
            let sidecar = storage.runtime_json_path(id).await?.unwrap();
            tokio::fs::remove_file(&sidecar).await?;
            assert!(!sidecar.exists());
        }

        let migrated = storage.migrate_runtime_sidecars().await?;
        assert_eq!(migrated, 2, "both legacy sessions get a sidecar");

        // Sidecars now exist and carry the control-plane (no messages).
        for (id, run) in [("mig-a", "run-A"), ("mig-b", "run-B")] {
            let side = storage.read_runtime_sidecar(id).await?.unwrap();
            assert!(side.messages.is_empty());
            assert_eq!(side.agent_runtime_state.as_ref().unwrap().run_id, run);
        }
        // Full load still returns the messages from session.json.
        assert_eq!(
            storage.load_session("mig-a").await?.unwrap().messages.len(),
            3
        );

        // Marker written; a second run is a no-op.
        let marker = bamboo_home.join(RUNTIME_SIDECAR_MIGRATION_MARKER);
        assert!(marker.exists());
        assert_eq!(storage.migrate_runtime_sidecars().await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn migration_is_idempotent_and_skips_existing_sidecars() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;
        // Fresh save already writes a sidecar — migration must not double-count it.
        storage
            .save_session(&session_with_history("mig-c", 2, "run-C"))
            .await?;
        let first = storage.migrate_runtime_sidecars().await?;
        assert_eq!(first, 0, "session saved in new format needs no migration");
        // And a re-run remains a no-op.
        assert_eq!(storage.migrate_runtime_sidecars().await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn migration_drops_legacy_denormalized_children_from_sidecar() -> io::Result<()> {
        // A legacy session.json whose embedded runtime state still carries the
        // old denormalized children id vectors. After migration the sidecar must
        // not contain them (they are now derived from the index).
        let (storage, _t) = create_temp_storage().await?;
        let parent = Session::new("migration-root", "model");
        storage.save_session(&parent).await?;
        let mut s = Session::new_child("mig-legacy", &parent.id, "model", "child");
        s.messages = session_with_history("history-legacy", 1, "run-L").messages;
        s.agent_runtime_state = Some(AgentRuntimeState::new("run-L"));
        storage.save_session(&s).await?;

        // Hand-write a legacy session.json containing children.active_ids and
        // remove the sidecar, simulating pre-split on-disk data.
        let dir = storage.abs_path_from_rel(&storage.resolve_rel_path("mig-legacy").await.unwrap());
        s.agent_runtime_state = Some(AgentRuntimeState::new("run-L"));
        let mut value = serde_json::to_value(&s).unwrap();
        value["agent_runtime_state"]["children"]["active_ids"] = serde_json::json!(["ghost-child"]);
        tokio::fs::write(
            dir.join("session.json"),
            serde_json::to_vec_pretty(&value).unwrap(),
        )
        .await?;
        tokio::fs::remove_file(storage.runtime_json_path("mig-legacy").await?.unwrap()).await?;

        assert_eq!(storage.migrate_runtime_sidecars().await?, 1);

        let raw_sidecar =
            tokio::fs::read_to_string(storage.runtime_json_path("mig-legacy").await?.unwrap())
                .await?;
        assert!(
            !raw_sidecar.contains("ghost-child") && !raw_sidecar.contains("active_ids"),
            "legacy denormalized children must not survive migration: {raw_sidecar}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_child_run_statuses_filters_by_parent_and_reports_status() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;

        // Parent root + two children with distinct statuses, plus an unrelated
        // child under a different parent that must NOT appear.
        let parent = Session::new("p-root".to_string(), "m".to_string());
        storage.save_session(&parent).await?;
        let other = Session::new("p-other".to_string(), "m".to_string());
        storage.save_session(&other).await?;

        let mut c1 = Session::new_child("ch-done", "p-root", "m", "c1");
        c1.metadata
            .insert("last_run_status".to_string(), "completed".to_string());
        storage.save_session(&c1).await?;

        let c2 = Session::new_child("ch-pending", "p-root", "m", "c2");
        storage.save_session(&c2).await?;

        let foreign = Session::new_child("ch-foreign", "p-other", "m", "x");
        storage.save_session(&foreign).await?;

        let mut got = storage.list_child_run_statuses("p-root").await?;
        got.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(got.len(), 2, "only p-root's children: {got:?}");
        assert_eq!(got[0].0, "ch-done");
        assert_eq!(got[0].1.as_deref(), Some("completed"));
        assert_eq!(got[1].0, "ch-pending");
        // pending child has no terminal status mirrored yet.
        assert!(got[1].1.as_deref() != Some("completed"));
        let misplaced = storage.get_index_entry("ch-done").await.unwrap();
        storage
            .index
            .write()
            .await
            .sessions
            .insert("ch-alias".into(), misplaced);
        let requested = [
            "ch-done",
            "ch-pending",
            "ch-foreign",
            "p-root",
            "not-saved",
            "ch-alias",
        ]
        .map(String::from);
        assert_eq!(
            storage
                .list_child_run_statuses_for_ids("p-root", &requested)
                .await?,
            got
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_sessions_by_run_status_matches_index_and_reports_parent() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;

        let mut root = Session::new("r-susp".to_string(), "m".to_string());
        root.metadata
            .insert("last_run_status".to_string(), "suspended".to_string());
        storage.save_session(&root).await?;

        let mut child = Session::new_child("ch-run", "r-susp", "m", "c");
        child
            .metadata
            .insert("last_run_status".to_string(), "running".to_string());
        storage.save_session(&child).await?;

        let mut done = Session::new("r-done".to_string(), "m".to_string());
        done.metadata
            .insert("last_run_status".to_string(), "completed".to_string());
        storage.save_session(&done).await?;

        let suspended = storage.list_sessions_by_run_status("suspended").await?;
        assert_eq!(suspended, vec![("r-susp".to_string(), None)]);

        let running = storage.list_sessions_by_run_status("running").await?;
        assert_eq!(
            running,
            vec![("ch-run".to_string(), Some("r-susp".to_string()))]
        );

        assert!(storage
            .list_sessions_by_run_status("timeout")
            .await?
            .is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn load_runtime_control_plane_reads_sidecar_without_messages() -> io::Result<()> {
        let (storage, _t) = create_temp_storage().await?;
        let s = session_with_history("sc-5", 5, "run-A");
        storage.save_session(&s).await?;

        let cp = storage.load_runtime_control_plane("sc-5").await?.unwrap();
        assert!(
            cp.messages.is_empty(),
            "control-plane load must skip the message history"
        );
        assert_eq!(cp.agent_runtime_state.as_ref().unwrap().run_id, "run-A");
        Ok(())
    }

    #[tokio::test]
    async fn test_save_and_load_session() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let session = Session::new("session-1", "test-model");

        storage.save_session(&session).await?;
        let loaded = storage.load_session(&session.id).await?;

        assert!(loaded.is_some());
        let loaded = loaded.unwrap();
        assert_eq!(loaded.id, session.id);
        assert_eq!(loaded.model, session.model);

        Ok(())
    }

    #[tokio::test]
    async fn recover_root_session_repairs_missing_global_index_from_authoritative_file(
    ) -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let session = Session::new("ambiguous-create", "test-model");
        storage.save_session(&session).await?;

        storage
            .update_index_entry(&session.id, None, |row| {
                *row = None;
                Ok(())
            })
            .await?;
        assert!(storage.get_index_entry(&session.id).await.is_none());
        let error = storage.load_session(&session.id).await.unwrap_err();
        assert!(error
            .get_ref()
            .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()));

        let recovered = storage
            .recover_root_session_from_disk(&session.id)
            .await?
            .expect("authoritative session.json must survive index loss");
        assert_eq!(recovered.id, session.id);
        assert!(storage.get_index_entry(&session.id).await.is_some());
        assert!(storage.load_session(&session.id).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn authoritative_recovery_repairs_path_without_regressing_newer_index_fields(
    ) -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let session = Session::new("ambiguous-newer-index", "test-model");
        storage.save_session(&session).await?;
        let newer_at = session.updated_at + chrono::Duration::hours(1);
        storage
            .update_index_entry(&session.id, None, move |row| {
                let entry = row.as_mut().unwrap();
                entry.title = "newer-live-title".to_string();
                entry.updated_at = newer_at;
                entry.rel_path = "sessions/wrong-root".to_string();
                Ok(())
            })
            .await?;

        storage
            .recover_root_session_from_disk(&session.id)
            .await?
            .expect("authoritative root remains available");
        let repaired = storage.get_index_entry(&session.id).await.unwrap();
        assert_eq!(repaired.rel_path, format!("sessions/{}", session.id));
        assert_eq!(repaired.title, "newer-live-title");
        assert_eq!(repaired.updated_at, newer_at);
        assert_eq!(repaired.kind, SessionKind::Root);
        assert_eq!(repaired.root_session_id, session.id);
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_entry_waits_for_delete_and_does_not_resurrect_removed_session(
    ) -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let storage =
            std::sync::Arc::new(SessionStoreV2::new(temp_dir.path().to_path_buf()).await?);
        let session = Session::new("rebuild-delete-race", "test-model");
        storage.save_session(&session).await?;
        let abs_dir = storage.sessions_dir.join(&session.id);
        let rel_path = SessionStoreV2::root_rel_path(&session.id);

        let delete_claim = storage.lock_session_lifecycle_exclusive().await?;
        let rebuilding = std::sync::Arc::clone(&storage);
        let session_id = session.id.clone();
        let mut late_rebuild = tokio::spawn(async move {
            rebuilding
                .rebuild_index_entry_from_dir(&abs_dir, &session_id, rel_path)
                .await
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut late_rebuild)
                .await
                .is_err(),
            "rebuild probe must wait behind the exclusive delete lifecycle claim"
        );

        fs::remove_dir_all(storage.sessions_dir.join(&session.id)).await?;
        storage
            .update_index_entry(&session.id, None, |row| {
                *row = None;
                Ok(())
            })
            .await?;
        drop(delete_claim);

        assert!(!late_rebuild.await.map_err(io::Error::other)??);
        assert!(storage.get_index_entry(&session.id).await.is_none());
        storage.export_session_index().await?;
        let persisted: SessionsIndex =
            serde_json::from_slice(&fs::read(storage.index_path()).await?)
                .map_err(io::Error::other)?;
        assert!(!persisted.sessions.contains_key(&session.id));
        Ok(())
    }

    #[tokio::test]
    async fn recover_root_session_does_not_treat_corrupt_authoritative_file_as_missing(
    ) -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let session = Session::new("ambiguous-corrupt-create", "test-model");
        storage.save_session(&session).await?;
        fs::write(
            storage.sessions_dir.join(&session.id).join("session.json"),
            b"not-json",
        )
        .await?;

        let error = storage
            .recover_root_session_from_disk(&session.id)
            .await
            .expect_err("corrupt authoritative data must remain retryable, not look deleted");
        assert!(error
            .to_string()
            .contains("invalid authoritative session.json"));
        Ok(())
    }

    #[tokio::test]
    async fn independent_store_index_updates_rebase_without_losing_entries() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        // Construct both before either write so the second instance starts with
        // the exact stale empty snapshot that previously lost the first entry.
        let first = SessionStoreV2::new(bamboo_home.clone()).await?;
        let second = SessionStoreV2::new(bamboo_home.clone()).await?;
        let first_session = Session::new("cross-process-index-first", "test-model");
        let second_session = Session::new("cross-process-index-second", "test-model");

        tokio::try_join!(
            first.save_session(&first_session),
            second.save_session(&second_session)
        )?;
        assert_eq!(first.list_index_entries().await.len(), 2);
        second.export_session_index().await?;

        let persisted: SessionsIndex =
            serde_json::from_slice(&fs::read(bamboo_home.join("sessions.json")).await?)
                .map_err(io::Error::other)?;
        assert!(persisted.sessions.contains_key(&first_session.id));
        assert!(persisted.sessions.contains_key(&second_session.id));

        let reopened = SessionStoreV2::new(bamboo_home).await?;
        assert!(reopened.get_index_entry(&first_session.id).await.is_some());
        assert!(reopened.get_index_entry(&second_session.id).await.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn test_load_session_returns_none_when_not_found() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let loaded = storage.load_session("nonexistent").await?;
        assert!(loaded.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn nested_grandchild_persists_under_root() -> io::Result<()> {
        // Nesting: a grandchild whose parent is itself a child (parent != root)
        // must persist (previously rejected with "no nesting") and load back
        // with its real parent lineage. All descendants live flat under the
        // tree root's directory.
        let (storage, _t) = create_temp_storage().await?;
        let root = Session::new("root-1", "m");
        storage.save_session(&root).await?;
        let child = Session::new_child_of("child-1", &root, "m", "c");
        storage.save_session(&child).await?;
        let grandchild = Session::new_child_of("gc-1", &child, "m", "g");
        storage.save_session(&grandchild).await?;

        let loaded = storage.load_session("gc-1").await?.expect("grandchild");
        assert_eq!(loaded.parent_session_id.as_deref(), Some("child-1"));
        assert_eq!(loaded.root_session_id, "root-1");
        assert_eq!(loaded.spawn_depth, 2);

        // The grandchild is indexed under the tree root, keyed by its real parent.
        let entry = storage.get_index_entry("gc-1").await.expect("indexed");
        assert_eq!(entry.parent_session_id.as_deref(), Some("child-1"));
        assert_eq!(entry.root_session_id, "root-1");
        Ok(())
    }

    #[tokio::test]
    async fn test_list_index_entries_empty() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let entries = storage.list_index_entries().await;
        assert!(entries.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_list_index_entries_with_sessions() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;

        let session1 = Session::new("session-1", "model-1");
        let session2 = Session::new("session-2", "model-2");

        storage.save_session(&session1).await?;
        storage.save_session(&session2).await?;

        let entries = storage.list_index_entries().await;
        assert_eq!(entries.len(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn session_child_counts_refreshes_membership_from_another_store() -> io::Result<()> {
        let (writer, home) = create_temp_storage().await?;
        let root = Session::new("count-root", "test-model");
        writer.save_session(&root).await?;

        let reader = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let direct = Session::new_child_of("count-direct", &root, "test-model", "direct");
        let idle = Session::new_child_of("count-idle", &root, "test-model", "idle");
        let mut grandchild =
            Session::new_child_of("count-grandchild", &direct, "test-model", "nested");
        grandchild.set_last_run_status("running");
        let other_root = Session::new("other-count-root", "test-model");
        let other = Session::new_child_of("other-count-child", &other_root, "test-model", "other");
        let running = HashSet::from([
            direct.id.clone(),
            grandchild.id.clone(),
            other.id.clone(),
            "missing-count-child".to_owned(),
        ]);

        assert_eq!(
            reader.session_child_counts(&root.id, &running).await,
            (0, 0)
        );
        for session in [&direct, &idle, &grandchild, &other_root, &other] {
            writer.save_session(session).await?;
        }
        assert_eq!(
            reader.session_child_counts(&root.id, &running).await,
            (1, 3)
        );
        assert_eq!(
            reader.session_child_counts(&direct.id, &running).await,
            (1, 0)
        );
        assert_eq!(
            reader.session_child_counts(&other_root.id, &running).await,
            (1, 1)
        );
        let mut children = reader.list_child_run_statuses(&root.id).await?;
        children.sort_unstable();
        assert_eq!(
            children,
            vec![(direct.id.clone(), None), (idle.id.clone(), None)]
        );
        assert_eq!(
            reader.list_child_run_statuses(&direct.id).await?,
            vec![(grandchild.id.clone(), Some("running".into()))]
        );

        assert!(writer.delete_session(&grandchild.id).await?);
        assert_eq!(
            reader.session_child_counts(&root.id, &running).await,
            (1, 2)
        );
        assert_eq!(
            reader.session_child_counts(&direct.id, &running).await,
            (0, 0)
        );
        assert!(reader.list_child_run_statuses(&direct.id).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_get_index_entry() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let session = Session::new("session-1", "test-model");

        storage.save_session(&session).await?;

        let entry = storage.get_index_entry(&session.id).await;
        assert!(entry.is_some());
        let entry = entry.unwrap();
        assert_eq!(entry.id, session.id);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_index_entry_returns_none_when_not_found() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let entry = storage.get_index_entry("nonexistent").await;
        assert!(entry.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn stale_runtime_and_full_writes_keep_another_hosts_selected_model() -> io::Result<()> {
        let (store, home) = create_temp_storage().await?;
        let mut root = Session::new("live-model-profile", "before");
        root.add_message(Message::user("original history"));
        store.save_session(&root).await?;
        let other = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut stale = other.load_session(&root.id).await?.unwrap();
        // The old in-flight response completes after the Host changes provider.
        stale.metadata.insert(
            "responses.previous_response_id".into(),
            "response-from-first".into(),
        );
        stale
            .agent_runtime_state
            .get_or_insert_with(Default::default)
            .llm
            .responses_previous_id = Some("response-from-first".into());
        let (selected, _) = store
            .update_session_execution_profile(&root, |session| {
                session.model = "after".into();
                session.set_provider_name("provider-b");
                session.reasoning_effort = Some(bamboo_domain::ReasoningEffort::High);
                session.advance_model_selection_revision().unwrap();
                Ok::<(), io::Error>(())
            })
            .await??;
        other.save_runtime_state(&stale).await?;
        let saved = store.load_session(&root.id).await?.unwrap();
        assert_eq!(saved.model, selected.model);
        assert_eq!(saved.reasoning_effort, selected.reasoning_effort);
        assert_eq!(saved.model_selection_revision(), Some(1));
        assert!(!saved
            .metadata
            .contains_key("responses.previous_response_id"));
        assert!(saved
            .agent_runtime_state
            .as_ref()
            .and_then(|r| r.llm.responses_previous_id.as_ref())
            .is_none());
        other.save_session(&stale).await?;
        let saved = store.load_session(&root.id).await?.unwrap();
        assert_eq!(saved.provider_name(), selected.provider_name());
        assert_eq!(saved.model_selection_revision(), Some(1));
        assert!(!saved
            .metadata
            .contains_key("responses.previous_response_id"));
        assert!(saved
            .agent_runtime_state
            .as_ref()
            .and_then(|r| r.llm.responses_previous_id.as_ref())
            .is_none());
        assert_eq!(saved.messages[0].content, "original history");
        Ok(())
    }

    #[tokio::test]
    async fn paced_loop_metadata_cas_preserves_a_live_actor_and_rejects_a_stale_host(
    ) -> io::Result<()> {
        use bamboo_domain::session::PACED_LOOP_METADATA_KEY;
        use bamboo_domain::{ActorActivationClaim, ActorDirectoryPort};

        let (storage, home) = create_temp_storage().await?;
        let mut root = Session::new("paced-loop-live", "test-model");
        root.add_message(Message::user("existing history"));
        storage.save_session(&root).await?;
        let other_host = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let now = Utc::now();
        let activation = storage
            .claim_activation(&ActorActivationClaim {
                actor_id: root.id.clone(),
                run_id: "live-run".into(),
                lease_owner: "owner".into(),
                lease_expires_at: now + chrono::Duration::minutes(5),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .map_err(io::Error::other)?;
        storage
            .start_activation(&activation.fence(), now)
            .await
            .map_err(io::Error::other)?;

        let (first, second) = tokio::join!(
            storage.save_paced_loop_metadata(&root, "first".into()),
            other_host.save_paced_loop_metadata(&root, "second".into())
        );
        let (saved, stale) = match (first, second) {
            (Ok(saved), Err(stale)) | (Err(stale), Ok(saved)) => (saved, stale),
            result => panic!("one writer must win the exact compare-and-set: {result:?}"),
        };
        assert_eq!(stale.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(saved.messages[0].content, "existing history");
        let stopped = storage
            .save_paced_loop_metadata(&saved, "stopped".into())
            .await?;
        assert_eq!(
            stopped
                .metadata
                .get(PACED_LOOP_METADATA_KEY)
                .map(String::as_str),
            Some("stopped")
        );
        assert_eq!(stopped.metadata_version, root.metadata_version);
        // Bypass the process-local merge and submit the older snapshot to a
        // separate V2 owner. Both physical save paths must keep the stop.
        other_host.save_session(&saved).await?;
        other_host.save_runtime_state(&saved).await?;
        let durable = storage.load_session(&root.id).await?.unwrap();
        assert_eq!(
            durable.metadata.get(PACED_LOOP_METADATA_KEY),
            stopped.metadata.get(PACED_LOOP_METADATA_KEY)
        );
        let current = storage
            .inspect_actor(&root.id)
            .await
            .map_err(io::Error::other)?;
        assert_eq!(current.activation.unwrap().fence(), activation.fence());
        Ok(())
    }

    #[tokio::test]
    async fn paced_loop_outcome_follows_the_main_transcript_checkpoint() -> io::Result<()> {
        use bamboo_domain::session::PACED_LOOP_OUTCOME_METADATA_KEY as OUTCOME;

        let (storage, _temp_dir) = create_temp_storage().await?;
        let mut root = Session::new("paced-loop-main-outcome", "test-model");
        root.add_message(Message::user("scheduled prompt"));
        let previous = serde_json::json!({ "run_id": "previous-run", "status": "failed" });
        root.metadata.insert(OUTCOME.into(), previous.to_string());
        storage.save_session(&root).await?;

        let completed = serde_json::json!({ "run_id": "scheduled-run", "status": "completed" });
        root.metadata.insert(OUTCOME.into(), completed.to_string());
        root.add_message(Message::assistant("scheduled result", None));
        storage.save_runtime_state(&root).await?;

        let directory = storage.sessions_dir.join(&root.id);
        let runtime = SessionStoreV2::read_runtime_sidecar_at(
            &directory.join(RUNTIME_SIDECAR_FILE),
            &root.id,
        )
        .await?
        .unwrap();
        assert!(!runtime.metadata.contains_key(OUTCOME));
        let before_main = storage.load_session(&root.id).await?.unwrap();
        assert_eq!(before_main.metadata[OUTCOME], previous.to_string());
        assert_eq!(before_main.messages.len(), 1);

        // Cross the existing Main publication boundary without refreshing the
        // sidecar. Compact Main must carry both the outcome and its transcript.
        fs::write(
            directory.join("session.json"),
            compact_main::serialize_main(&root)?,
        )
        .await?;
        let after_main = storage.load_session(&root.id).await?.unwrap();
        assert_eq!(after_main.metadata[OUTCOME], completed.to_string());
        assert_eq!(after_main.messages[1].content, "scheduled result");
        Ok(())
    }

    #[tokio::test]
    async fn native_schedule_checkpoint_cannot_lead_the_main_transcript() -> io::Result<()> {
        use bamboo_domain::session::SCHEDULE_NATIVE_CHECKPOINT_METADATA_KEY as CHECKPOINT;

        let (storage, _temp_dir) = create_temp_storage().await?;
        let mut session = Session::new("native-schedule-main-checkpoint", "test-model");
        session.add_message(Message::user("original schedule prompt"));
        storage.save_session(&session).await?;
        session.add_message(Message::assistant("scheduled result", None));
        session.metadata.insert(CHECKPOINT.into(), serde_json::json!({
            "run_id": "final-execution", "schedule_run_id": "original-occurrence", "status": "success"
        }).to_string());
        session.set_last_run_status("completed");
        storage.save_runtime_state(&session).await?;

        let directory = storage.sessions_dir.join(&session.id);
        let sidecar = SessionStoreV2::read_runtime_sidecar_at(
            &directory.join(RUNTIME_SIDECAR_FILE),
            &session.id,
        )
        .await?
        .unwrap();
        assert!(!sidecar.metadata.contains_key(CHECKPOINT));
        let before_main = storage.load_session(&session.id).await?.unwrap();
        assert_eq!(before_main.last_run_status().as_deref(), Some("completed"));
        assert!(!before_main.metadata.contains_key(CHECKPOINT));
        assert_eq!(before_main.messages.len(), 1);

        fs::write(
            directory.join("session.json"),
            compact_main::serialize_main(&session)?,
        )
        .await?;
        let after_main = storage.load_session(&session.id).await?.unwrap();
        assert_eq!(
            after_main.metadata[CHECKPOINT],
            session.metadata[CHECKPOINT]
        );
        assert_eq!(after_main.messages[1].content, "scheduled result");
        Ok(())
    }

    #[tokio::test]
    async fn paced_loop_is_removed_from_copied_and_cleared_sessions() -> io::Result<()> {
        use bamboo_domain::session::{PACED_LOOP_METADATA_KEY, PACED_LOOP_OUTCOME_METADATA_KEY};

        let (storage, _temp_dir) = create_temp_storage().await?;
        let mut source = Session::new("paced-loop-source", "test-model");
        source.add_message(Message::user("original context"));
        source.metadata.insert(
            PACED_LOOP_OUTCOME_METADATA_KEY.into(),
            serde_json::json!({ "run_id": "scheduled-run", "status": "completed" }).to_string(),
        );
        storage.save_session(&source).await?;
        storage
            .save_paced_loop_metadata(&source, "registered".into())
            .await?;

        let copy = storage
            .copy_session(&source.id, "paced-loop-copy")
            .await?
            .unwrap();
        assert!(!copy.metadata.contains_key(PACED_LOOP_METADATA_KEY));
        assert!(!copy.metadata.contains_key(PACED_LOOP_OUTCOME_METADATA_KEY));
        let original = storage.load_session(&source.id).await?.unwrap();
        assert!(original.metadata.contains_key(PACED_LOOP_METADATA_KEY));
        assert!(original
            .metadata
            .contains_key(PACED_LOOP_OUTCOME_METADATA_KEY));

        assert!(storage.clear_session(&source.id).await?);
        let cleared = storage.load_session(&source.id).await?.unwrap();
        assert!(!cleared.metadata.contains_key(PACED_LOOP_METADATA_KEY));
        assert!(!cleared
            .metadata
            .contains_key(PACED_LOOP_OUTCOME_METADATA_KEY));
        assert_eq!(cleared.metadata_version, original.metadata_version);
        let stale = storage
            .save_paced_loop_metadata(&original, "stale".into())
            .await
            .unwrap_err();
        assert_eq!(stale.kind(), io::ErrorKind::WouldBlock);

        assert!(storage.clear_session(&source.id).await?);
        let cleared_again = storage.load_session(&source.id).await?.unwrap();
        assert_eq!(cleared_again.metadata_version, cleared.metadata_version);

        assert!(storage.delete_session_recursive(&source.id, true).await?);
        let deleted = storage
            .save_paced_loop_metadata(&cleared_again, "stale".into())
            .await
            .unwrap_err();
        assert_eq!(deleted.kind(), io::ErrorKind::NotFound);
        assert!(storage.load_session(&source.id).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn copy_session_creates_independent_root_and_copies_attachments() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let root = Session::new("root-source", "model");
        storage.save_session(&root).await?;
        let mut source = Session::new_child("child-source", &root.id, "gpt-5", "Research");
        source.pinned = true;
        source.model_ref = Some(ProviderModelRef::new("openai-instance", "gpt-5"));
        source.reasoning_effort = Some(ReasoningEffort::High);
        source.set_project_id_meta("project-1");
        source.set_workspace_path_meta("/workspaces/project-1");
        source.set_provider_name("openai-instance");
        source
            .metadata
            .insert("base_system_prompt".into(), "You are exact.".into());
        source.set_pending_question(
            "call-1".into(),
            "Question".into(),
            "Proceed?".into(),
            vec![],
            true,
        );
        source.set_last_run_status("running");
        source.set_last_run_error("old failure");
        source.set_pending_injected_messages(vec![serde_json::json!({"content":"queued"})]);
        source
            .metadata
            .insert("gold_config".into(), r#"{"goal":"ship"}"#.into());
        source
            .metadata
            .insert("a2a.context_id".into(), "remote-context".into());
        source
            .metadata
            .insert("created_by_schedule_id".into(), "schedule-1".into());
        source
            .metadata
            .insert("assignment_prompt".into(), "child-only".into());
        source
            .metadata
            .insert("goal.state".into(), r#"{"status":"active"}"#.into());
        source
            .metadata
            .insert("permission.audit_revision".into(), "42".into());
        source
            .metadata
            .insert("runtime_prompt_snapshot".into(), "stale".into());
        source
            .metadata
            .insert("workflow.run_ids.v1".into(), "[]".into());
        source.metadata.insert(
            "workflow.selection.v1".into(),
            r#"{"id":"review","source":"user","revision":1,"args":{}}"#.into(),
        );
        source
            .metadata
            .insert("workflow.orchestration_opt_in".into(), "true".into());
        source
            .metadata
            .insert("workflow.active.v1".into(), "stale-active".into());
        source.metadata.insert(
            "workflow.active.snapshot.v1".into(),
            "durable-snapshot".into(),
        );
        source
            .metadata
            .insert("workflow.activation_event.v1".into(), "stale-event".into());
        source.metadata.insert(
            "skill_runtime_selected_skill_ids".into(),
            r#"["stale"]"#.into(),
        );
        source
            .metadata
            .insert("selected_skill_ids".into(), r#"["review"]"#.into());
        source.metadata.insert("skill_mode".into(), "code".into());
        source
            .metadata
            .insert("workspace_source".into(), "project_default".into());
        source.metadata.insert(
            "execute.pending_turn_message_id".into(),
            "message-old".into(),
        );
        source
            .metadata
            .insert("context_pressure_last_level".into(), "high".into());
        source
            .metadata
            .insert("permission.reexecute_tool_call_id".into(), "call-1".into());
        source.metadata.insert(
            "permission.reexecute_request_generation".into(),
            "generation-call-1".into(),
        );
        source
            .metadata
            .insert("prefix_cache_section_state".into(), "stale".into());
        source
            .metadata
            .insert("llm_request_render".into(), "stale".into());
        source
            .metadata
            .insert("custom.copy_config".into(), "preserve-me".into());
        source.task_list = Some(transaction_task_list(&source.id, "Source tasks"));
        source.set_task_list_version_meta("7");
        source.token_budget = Some(bamboo_domain::TokenBudget::for_model(1024));
        source.token_usage = Some(TokenBudgetUsage {
            system_tokens: 1,
            summary_tokens: 2,
            window_tokens: 3,
            total_tokens: 6,
            max_context_tokens: 1024,
            budget_limit: 900,
            truncation_occurred: false,
            segments_removed: 0,
            context_pressure: None,
            prompt_cached_tool_outputs: 0,
            prompt_cached_tool_tokens_saved: 0,
            thinking_tokens: 0,
            cache_read_input_tokens: 0,
            provider_prompt_usage: None,
        });
        source.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::new("run-1"));
        source
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .set_permission_mode(bamboo_domain::SessionPermissionMode::Auto);
        storage.save_session(&source).await?;

        let (attachment_id, attachment_url) = storage
            .write_image_attachment(&source, "data:image/png;base64,aGVsbG8=", Some("image/png"))
            .await?;
        let mut message = Message::user_with_parts(
            "look",
            vec![MessagePart::ImageUrl {
                image_url: ImageUrlRef {
                    url: attachment_url.clone(),
                    detail: None,
                },
            }],
        );
        message.image_ocr = Some(vec![ImageOcrResult {
            image_url: attachment_url,
            lines: vec![],
            error: None,
        }]);
        source.add_message(message);
        storage.save_session(&source).await?;
        let source_before = serde_json::to_value(&source).expect("serialize source snapshot");

        let copied = storage
            .copy_session(&source.id, "copy-root")
            .await?
            .expect("source exists");
        assert_eq!(copied.kind, SessionKind::Root);
        assert_eq!(copied.id, "copy-root");
        assert_eq!(copied.root_session_id, "copy-root");
        assert!(copied.parent_session_id.is_none());
        assert_eq!(copied.spawn_depth, 0);
        assert_eq!(copied.title, "Research (copy)");
        assert!(copied.title_generated);
        assert!(!copied.pinned);
        assert_eq!(copied.model_ref, source.model_ref);
        assert_eq!(copied.project_id_meta().as_deref(), Some("project-1"));
        assert_eq!(
            copied.workspace_path_meta().as_deref(),
            Some("/workspaces/project-1")
        );
        assert_eq!(copied.provider_name().as_deref(), Some("openai-instance"));
        assert_eq!(copied.reasoning_effort, Some(ReasoningEffort::High));
        assert_eq!(
            copied
                .metadata
                .get("base_system_prompt")
                .map(String::as_str),
            Some("You are exact.")
        );
        assert_eq!(
            copied.metadata.get("gold_config").map(String::as_str),
            Some(r#"{"goal":"ship"}"#)
        );
        assert!(!copied.has_pending_question());
        assert!(copied.last_run_status().is_none());
        assert!(copied.last_run_error().is_none());
        assert!(!copied.has_pending_injected_messages());
        assert!(!copied.metadata.contains_key("a2a.context_id"));
        assert!(!copied.metadata.contains_key("created_by_schedule_id"));
        assert!(!copied.metadata.contains_key("assignment_prompt"));
        assert!(!copied.metadata.contains_key("goal.state"));
        assert!(!copied.metadata.contains_key("permission.audit_revision"));
        assert!(!copied.metadata.contains_key("runtime_prompt_snapshot"));
        assert!(!copied.metadata.contains_key("workflow.run_ids.v1"));
        assert_eq!(
            copied.metadata.get("workflow.active.v1"),
            Some(&"stale-active".to_string())
        );
        assert_eq!(
            copied.metadata.get("workflow.active.snapshot.v1"),
            Some(&"durable-snapshot".to_string())
        );
        assert!(!copied.metadata.contains_key("workflow.activation_event.v1"));
        assert_eq!(
            copied.metadata.get("workflow.selection.v1"),
            source.metadata.get("workflow.selection.v1")
        );
        assert_eq!(
            copied.metadata.get("workflow.orchestration_opt_in"),
            Some(&"true".to_string())
        );
        assert!(!copied
            .metadata
            .contains_key("skill_runtime_selected_skill_ids"));
        assert_eq!(
            copied.metadata.get("selected_skill_ids"),
            Some(&r#"["review"]"#.to_string())
        );
        assert_eq!(copied.metadata.get("skill_mode"), Some(&"code".to_string()));
        assert_eq!(
            copied.metadata.get("workspace_source"),
            Some(&"project_default".to_string())
        );
        for key in [
            "execute.pending_turn_message_id",
            "context_pressure_last_level",
            "permission.reexecute_tool_call_id",
            "permission.reexecute_request_generation",
            "prefix_cache_section_state",
            "llm_request_render",
        ] {
            assert!(!copied.metadata.contains_key(key), "{key} must be cleared");
        }
        assert_eq!(
            copied.metadata.get("custom.copy_config"),
            Some(&"preserve-me".to_string())
        );
        assert!(copied.token_budget.is_none());
        assert!(copied.token_usage.is_none());
        assert!(copied.task_list.is_none());
        assert!(copied.task_list_version_meta().is_none());
        assert!(copied.prompt_snapshot.is_none());
        assert!(copied.model_context_state.is_none());
        assert_eq!(
            copied
                .agent_runtime_state
                .as_ref()
                .unwrap()
                .effective_permission_mode(),
            bamboo_domain::SessionPermissionMode::Auto
        );
        assert!(copied
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .run_id
            .is_empty());
        let copied_url = match &copied
            .messages
            .last()
            .unwrap()
            .content_parts
            .as_ref()
            .unwrap()[0]
        {
            MessagePart::ImageUrl { image_url } => image_url.url.as_str(),
            _ => panic!("expected image"),
        };
        assert_eq!(
            copied_url,
            format!("bamboo-attachment://copy-root/{attachment_id}")
        );
        assert_eq!(
            copied.messages.last().unwrap().image_ocr.as_ref().unwrap()[0].image_url,
            format!("bamboo-attachment://copy-root/{attachment_id}")
        );
        assert_eq!(
            storage
                .read_attachment("copy-root", &attachment_id)
                .await?
                .expect("copied attachment")
                .0,
            b"hello"
        );
        let source_after_copy = storage
            .load_session(&source.id)
            .await?
            .expect("source remains after copy");
        assert_eq!(
            serde_json::to_value(source_after_copy).expect("serialize source after copy"),
            source_before
        );

        storage.delete_session(&source.id).await?;
        assert!(storage
            .read_attachment("copy-root", &attachment_id)
            .await?
            .is_some());
        assert!(storage.load_session("copy-root").await?.is_some());
        let parent_after = storage
            .load_session("root-source")
            .await?
            .expect("unrelated parent remains");
        assert_eq!(parent_after.id, root.id);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_copy_requests_create_independent_sessions() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let storage = Arc::new(SessionStoreV2::new(bamboo_home).await?);
        let mut source = Session::new("copy-source", "model");
        source.add_message(Message::user("same snapshot"));
        storage.save_session(&source).await?;

        let first_store = storage.clone();
        let second_store = storage.clone();
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                async move { first_store.copy_session("copy-source", "copy-one").await },
                async move { second_store.copy_session("copy-source", "copy-two").await }
            )
        })
        .await
        .expect("projection guards must be released before concurrent copy returns");
        let first = first?.expect("first copy");
        let second = second?.expect("second copy");
        assert_ne!(first.id, second.id);
        assert_eq!(first.messages.len(), source.messages.len());
        assert_eq!(second.messages.len(), source.messages.len());
        assert!(storage.get_index_entry(&first.id).await.is_some());
        assert!(storage.get_index_entry(&second.id).await.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn copy_session_missing_source_leaves_no_target() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        assert!(storage
            .copy_session("missing", "copy-root")
            .await?
            .is_none());
        assert!(storage.get_index_entry("copy-root").await.is_none());
        assert!(!storage.sessions_root_dir().join("copy-root").exists());
        Ok(())
    }

    #[tokio::test]
    async fn copy_session_rolls_back_directory_when_index_publish_fails() -> io::Result<()> {
        let (storage, temp_dir) = create_temp_storage().await?;
        let source = Session::new("copy-source", "model");
        storage.save_session(&source).await?;

        // The transaction fails before publishing the new location. Rollback
        // can confirm the row is absent without issuing another catalog write.
        storage.fail_index_publication(true).await?;
        let error = storage
            .copy_session(&source.id, "copy-root")
            .await
            .expect_err("corrupt index must fail publication");
        assert!(error
            .to_string()
            .contains("injected index publication failure"));
        assert!(storage.get_index_entry("copy-root").await.is_none());
        let target = storage.sessions_root_dir().join("copy-root");
        assert!(!target.exists());
        assert!(storage.session_copy_journal_paths().await?.is_empty());

        // Reopening confirms that the failed copy has no durable row or files.
        storage.fail_index_publication(false).await?;
        storage.flush_search_index().await;
        drop(storage);
        let reopened = SessionStoreV2::new(temp_dir.path().to_path_buf()).await?;
        assert!(reopened.get_index_entry("copy-root").await.is_none());
        assert!(!target.exists());
        assert!(reopened.session_copy_journal_paths().await?.is_empty());
        let mut home_entries = fs::read_dir(reopened.bamboo_home_dir()).await?;
        while let Some(entry) = home_entries.next_entry().await? {
            let name = entry.file_name().to_string_lossy().into_owned();
            assert!(
                !name.starts_with(".session-copy-") || name == SESSION_COPY_TRANSACTION_DIR,
                "staging directory leaked after recovery: {name}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn copy_session_rejects_corrupt_source_main_and_runtime_sidecar() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let source = Session::new("copy-source", "model");
        storage.save_session(&source).await?;
        let source_dir = storage.sessions_root_dir().join(&source.id);
        let main_path = source_dir.join("session.json");
        let before_main = fs::read(&main_path).await?;

        fs::write(&main_path, b"not-json").await?;
        let error = storage
            .copy_session(&source.id, "copy-main-corrupt")
            .await
            .expect_err("corrupt authoritative source must fail");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(storage.get_index_entry("copy-main-corrupt").await.is_none());

        // A corrupt Root main cannot be republished from runtime alone.
        // Restore independently recorded bytes before testing sidecar damage.
        fs::write(&main_path, before_main).await?;
        fs::write(source_dir.join(RUNTIME_SIDECAR_FILE), b"not-json").await?;
        let error = storage
            .copy_session(&source.id, "copy-sidecar-corrupt")
            .await
            .expect_err("corrupt source sidecar must fail instead of copying stale state");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(storage
            .get_index_entry("copy-sidecar-corrupt")
            .await
            .is_none());
        Ok(())
    }

    #[tokio::test]
    async fn copy_session_rejects_noncanonical_or_mismatched_index_identity() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let source = Session::new("copy-source", "model");
        storage.save_session(&source).await?;

        storage
            .update_index_entry(&source.id, None, |row| {
                row.as_mut().expect("source index").rel_path = "sessions/another-root".to_string();
                Ok(())
            })
            .await?;
        let error = storage
            .copy_session(&source.id, "copy-target")
            .await
            .expect_err("noncanonical indexed source path must fail closed");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(storage.get_index_entry("copy-target").await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn copy_session_accepts_legacy_root_without_root_session_id() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let source = Session::new("legacy-root", "model");
        storage.save_session(&source).await?;
        let source_dir = storage.sessions_root_dir().join(&source.id);

        for filename in ["session.json", RUNTIME_SIDECAR_FILE] {
            let path = source_dir.join(filename);
            let mut value: serde_json::Value =
                serde_json::from_slice(&fs::read(&path).await?).map_err(io::Error::other)?;
            let fields = value.as_object_mut().expect("session snapshot object");
            // Actual legacy Main has no compact section; Runtime remains legacy.
            fields.remove(compact_main::MEMBER);
            fields.remove("root_session_id");
            fs::write(
                path,
                serde_json::to_vec_pretty(&value).map_err(io::Error::other)?,
            )
            .await?;
        }

        let copied = storage
            .copy_session(&source.id, "legacy-root-copy")
            .await?
            .expect("legacy root remains copyable");
        assert_eq!(copied.id, "legacy-root-copy");
        assert_eq!(copied.kind, SessionKind::Root);
        assert_eq!(copied.root_session_id, copied.id);
        assert!(storage.get_index_entry("legacy-root-copy").await.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn startup_rolls_back_prepared_session_copy_transaction() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
        let source = Session::new("copy-source", "model");
        storage.save_session(&source).await?;
        let copied = storage
            .copy_session(&source.id, "copy-target")
            .await?
            .expect("copy succeeds");
        let journal = SessionCopyTransactionJournal {
            version: SESSION_COPY_TRANSACTION_VERSION,
            transaction_id: Uuid::new_v4().to_string(),
            source_id: source.id.clone(),
            target_id: copied.id.clone(),
        };
        storage.write_session_copy_journal(&journal).await?;
        drop(storage);

        let reopened = SessionStoreV2::new(bamboo_home).await?;
        assert!(reopened.get_index_entry(&copied.id).await.is_none());
        assert!(!reopened.sessions_root_dir().join(&copied.id).exists());
        assert!(reopened.session_copy_journal_paths().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn startup_finishes_committed_session_copy_transaction() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
        let source = Session::new("copy-source", "model");
        storage.save_session(&source).await?;
        let copied = storage
            .copy_session(&source.id, "copy-target")
            .await?
            .expect("copy succeeds");
        let journal = SessionCopyTransactionJournal {
            version: SESSION_COPY_TRANSACTION_VERSION,
            transaction_id: Uuid::new_v4().to_string(),
            source_id: source.id.clone(),
            target_id: copied.id.clone(),
        };
        let prepared = storage.write_session_copy_journal(&journal).await?;
        let committed = prepared.with_extension("committed");
        atomic_rename(&prepared, &committed).await?;
        sync_parent_directory_entry(&committed).await?;
        storage
            .update_index_entry(&copied.id, None, |row| {
                *row = None;
                Ok(())
            })
            .await?;
        drop(storage);

        let reopened = SessionStoreV2::new(bamboo_home).await?;
        assert!(reopened.get_index_entry(&copied.id).await.is_some());
        assert!(reopened.load_session(&copied.id).await?.is_some());
        assert!(reopened.session_copy_journal_paths().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn delete_recovers_retained_committed_copy_marker_before_removal() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let bamboo_home = temp_dir.path().to_path_buf();
        let storage = SessionStoreV2::new(bamboo_home.clone()).await?;
        let source = Session::new("copy-source", "model");
        storage.save_session(&source).await?;
        let copied = storage
            .copy_session(&source.id, "copy-target")
            .await?
            .expect("copy succeeds");

        // Model a successful copy whose post-commit marker deactivation was
        // interrupted. Deletion must settle that marker before removing the
        // target so restart cannot resurrect it or fail on a missing target.
        let journal = SessionCopyTransactionJournal {
            version: SESSION_COPY_TRANSACTION_VERSION,
            transaction_id: Uuid::new_v4().to_string(),
            source_id: source.id.clone(),
            target_id: copied.id.clone(),
        };
        let prepared = storage.write_session_copy_journal(&journal).await?;
        let committed = prepared.with_extension("committed");
        atomic_rename(&prepared, &committed).await?;
        sync_parent_directory_entry(&committed).await?;

        assert!(storage.delete_session(&copied.id).await?);
        assert!(storage.get_index_entry(&copied.id).await.is_none());
        assert!(!storage.sessions_root_dir().join(&copied.id).exists());
        assert!(storage.session_copy_journal_paths().await?.is_empty());
        drop(storage);

        let reopened = SessionStoreV2::new(bamboo_home).await?;
        assert!(reopened.get_index_entry(&copied.id).await.is_none());
        assert!(reopened.load_session(&copied.id).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_delete_session() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let session = Session::new("session-1", "test-model");

        storage.save_session(&session).await?;
        assert!(storage.load_session(&session.id).await?.is_some());

        let deleted = storage.delete_session(&session.id).await?;
        assert!(deleted);
        assert!(storage.load_session(&session.id).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_delete_session_returns_false_when_not_found() -> io::Result<()> {
        let (storage, _temp_dir) = create_temp_storage().await?;
        let deleted = storage.delete_session("nonexistent").await?;
        assert!(!deleted);
        Ok(())
    }

    #[tokio::test]
    async fn delete_wins_before_delivery_without_recreating_an_orphan_inbox() -> io::Result<()> {
        let temp_dir = TempDir::new().map_err(io::Error::other)?;
        let storage = Arc::new(SessionStoreV2::new(temp_dir.path().to_path_buf()).await?);
        let session = Session::new("delete-inbox-race", "model");
        storage.save_session(&session).await?;
        let rel_path = storage
            .resolve_rel_path(&session.id)
            .await
            .expect("saved session has an indexed path");
        let session_dir = storage.abs_path_from_rel(&rel_path);
        // A second store instance models another Bamboo process: its in-memory
        // index stays stale after the first instance deletes the target, so
        // correctness also depends on the shared file lock and post-lock
        // `session.json` validation.
        let delivery_storage = Arc::new(SessionStoreV2::new(temp_dir.path().to_path_buf()).await?);
        let inbox = crate::FileSessionInbox::new(
            delivery_storage,
            bamboo_domain::SessionInboxLimits::default(),
        );

        // Hold the exact lifecycle exclusion that deletion owns. A delivery
        // started now cannot resolve or recreate the target until the deletion
        // and index removal have linearized.
        let lifecycle = storage.lock_session_lifecycle_exclusive().await?;
        let runtime_task = storage.lock_runtime_task_transaction_exclusive().await?;
        let guards = Arc::new(SessionDeletionGuards {
            runtime_task,
            _lifecycle: lifecycle,
        });
        let target = session.id.clone();
        let delivery = tokio::spawn(async move {
            inbox
                .deliver(&SessionMessageEnvelope::user_input(target, "late"))
                .await
        });
        tokio::task::yield_now().await;
        assert!(!delivery.is_finished());

        assert!(
            storage
                .delete_session_recursive_locked(&session.id, true, &guards)
                .await?
        );
        assert!(!session_dir.exists());
        drop(guards);

        let error = tokio::time::timeout(std::time::Duration::from_secs(2), delivery)
            .await
            .expect("blocked delivery must resume after deletion")
            .expect("delivery task must not panic")
            .expect_err("a deleted target cannot acknowledge a new inbox");
        assert!(matches!(
            error,
            SessionInboxError::TargetNotFound(ref id) if id == &session.id
        ));
        assert!(
            !session_dir.exists(),
            "failed delivery must not recreate an orphan session/inbox tree"
        );
        Ok(())
    }

    #[test]
    fn test_validate_session_id_empty() {
        assert!(validate_session_id("").is_err());
    }

    #[test]
    fn test_validate_session_id_with_slash() {
        assert!(validate_session_id("session/1").is_err());
    }

    #[test]
    fn test_validate_session_id_with_backslash() {
        assert!(validate_session_id("session\\1").is_err());
    }

    #[test]
    fn test_validate_session_id_with_double_dot() {
        assert!(validate_session_id("session..1").is_err());
    }

    #[test]
    fn test_validate_session_id_valid() {
        assert!(validate_session_id("session-123").is_ok());
    }

    #[test]
    fn test_root_rel_path() {
        let path = SessionStoreV2::root_rel_path("session-123");
        assert_eq!(path, "sessions/session-123");
    }

    #[test]
    fn test_child_rel_path() {
        let path = SessionStoreV2::child_rel_path("root-1", "child-2");
        assert_eq!(path, "sessions/root-1/children/child-2");
    }

    #[test]
    fn test_mime_to_extension() {
        assert_eq!(mime_to_extension("image/png"), Some("png"));
        assert_eq!(mime_to_extension("image/jpeg"), Some("jpg"));
        assert_eq!(mime_to_extension("image/webp"), Some("webp"));
        assert_eq!(mime_to_extension("image/gif"), Some("gif"));
        assert_eq!(mime_to_extension("image/bmp"), Some("bmp"));
        assert_eq!(mime_to_extension("unknown/type"), None);
    }

    #[test]
    fn test_extension_to_mime() {
        assert_eq!(extension_to_mime("png"), Some("image/png"));
        assert_eq!(extension_to_mime("jpg"), Some("image/jpeg"));
        assert_eq!(extension_to_mime("jpeg"), Some("image/jpeg"));
        assert_eq!(extension_to_mime("webp"), Some("image/webp"));
        assert_eq!(extension_to_mime("gif"), Some("image/gif"));
        assert_eq!(extension_to_mime("bmp"), Some("image/bmp"));
        assert_eq!(extension_to_mime("unknown"), None);
    }

    #[test]
    fn test_extension_to_mime_case_insensitive() {
        assert_eq!(extension_to_mime("PNG"), Some("image/png"));
        assert_eq!(extension_to_mime("JPG"), Some("image/jpeg"));
        assert_eq!(extension_to_mime("JPEG"), Some("image/jpeg"));
    }

    #[test]
    fn test_extension_to_mime_with_whitespace() {
        assert_eq!(extension_to_mime("  png  "), Some("image/png"));
        assert_eq!(extension_to_mime("\tjpg\t"), Some("image/jpeg"));
    }
}
