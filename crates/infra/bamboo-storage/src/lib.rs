//! Session storage backends for Bamboo agents.
//!
//! Provides persistent storage implementations:
//! - **JsonlStorage**: JSON metadata with committed JSONL histories
//! - **SessionStoreV2**: Per-session JSONL histories and SQLite search index
//! - **SessionSearchIndex**: Full-text search for session content
//! - **merge_save_session**: Merge-aware session save with concurrent edit protection

pub mod context_view;
mod host_session_scope;
pub mod jsonl;
pub mod local_chat;
pub mod model_usage;
pub mod search_index;
pub mod session_inbox;
mod session_inbox_budget;
pub mod session_merge;
pub mod v2;
pub mod v3;

use bamboo_domain::io_error::invalid_data;

pub use jsonl::JsonlStorage;
pub use search_index::{SessionSearchIndex, SessionSearchMatch};
pub use session_inbox::FileSessionInbox;
pub use session_inbox_budget::ChildOutcomeBudget;
pub use session_merge::{merge_save_session, LockedSessionStore};
pub use v2::{
    ActorClaimContextSeed, ActorInputCheckpoint, ActorInputCheckpointError,
    ActorInputCheckpointResult, ActorInputCheckpointStatus, ActorModelContextCheckpoint,
    ActorModelContextError, ActorModelContextOutcome, ActorTranscriptAppend,
    ActorTranscriptAppendError, ActorTranscriptGroupAppend, CleanupFailure, CleanupMode,
    CleanupResult, DurationMetricsSnapshot, ProjectSessionSummary,
    ProviderTranscriptMetricDistribution, ProviderTranscriptPersistenceMetricsSnapshot,
    ProviderTranscriptRetentionMetrics, RootChildBudget, SavePersistenceMetricsSnapshot,
    SessionCopyProjectionGuard, SessionDeletionResult, SessionForkError, SessionIndexEntry,
    SessionPersistenceMetricsSnapshot, SessionPlacement, SessionStoreV2, SessionsIndex,
};

// Preserve the distinction between malformed stored data and bad caller input.
fn invalid_data_if(invalid: bool, reason: &'static str) -> std::io::Result<()> {
    if invalid {
        Err(invalid_data(reason))
    } else {
        Ok(())
    }
}
fn invalid_input_if(invalid: bool, reason: &'static str) -> std::io::Result<()> {
    if invalid {
        Err(bamboo_domain::io_error::invalid_input(reason))
    } else {
        Ok(())
    }
}
