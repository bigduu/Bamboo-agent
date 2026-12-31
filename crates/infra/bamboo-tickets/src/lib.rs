//! Trusted-host application service. No model, network or Worker runs under its lock.
//! This store owns contracts, not Session transcripts or Jiandu memory.
mod claiming;
mod controls;
mod execution_budget;
mod file_reconciliation;
mod migration;
mod model;
mod objective;
mod planning;
mod project;
mod query;
mod resolution;
mod service;
mod sprint;
mod sprint_query;
pub mod store;
mod submission_verification;
mod workspace_files;

pub use claiming::*;
pub use controls::WorkControlFacts;
pub use execution_budget::*;
pub use file_reconciliation::*;
pub use migration::*;
pub use model::*;
pub use objective::{ObjectiveScope, Outcome};
pub use project::*;
pub use query::*;
pub use resolution::*;
pub use service::{validate_native_tool_ceiling, Authority, Principal, TicketService};
pub use sprint::*;
pub use sprint_query::*;
pub use store::{FaultPoint, Health, PublicationFault};
pub use workspace_files::{
    FileOperation, FileReply, PatchSource, ReadPageInfo, FILE_BYTES_LIMIT, READ_SOURCE_BYTES_LIMIT,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("scope_denied: {0}")]
    ScopeDenied(String),
    #[error("revision_conflict")]
    RevisionConflict,
    #[error("idempotency_conflict")]
    IdempotencyConflict,
    #[error("invalid_transition: {0}")]
    InvalidTransition(String),
    #[error("dependency_cycle")]
    DependencyCycle,
    #[error("resource_blocked: {0}")]
    ResourceBlocked(String),
    #[error("authority_unavailable: {0}")]
    AuthorityUnavailable(String),
    #[error("resync_required")]
    ResyncRequired,
    #[error("context_budget_exceeded")]
    ContextBudgetExceeded,
    #[error("context_budget_exceeded")]
    InspectBudgetExceeded {
        minimum_budget_bytes: usize,
        largest_section: &'static str,
    },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Only missing inputs classified as invalid transitions use this conversion.
/// Absent permissions, unavailable storage and blocked resources stay distinct.
trait TransitionInput<T> {
    fn or_invalid(self, reason: &'static str) -> Result<T>;
}

impl<T> TransitionInput<T> for Option<T> {
    fn or_invalid(self, reason: &'static str) -> Result<T> {
        self.ok_or_else(|| Error::invalid(reason))
    }
}

impl Error {
    /// Reject a request outside the caller’s authority.
    pub fn denied(reason: impl std::fmt::Display) -> Self {
        Self::ScopeDenied(reason.to_string())
    }

    /// Report a missing or unhealthy authority.
    pub fn unavailable(reason: impl std::fmt::Display) -> Self {
        Self::AuthorityUnavailable(reason.to_string())
    }

    /// Reject a transition that the current state does not allow.
    pub fn invalid(reason: impl std::fmt::Display) -> Self {
        Self::InvalidTransition(reason.to_string())
    }

    /// Report a blocked resource without classifying it as a permission failure.
    pub fn blocked(reason: impl std::fmt::Display) -> Self {
        Self::ResourceBlocked(reason.to_string())
    }

    /// Reject an invalid state transition if the condition is true.
    pub fn invalid_if(condition: bool, reason: &'static str) -> Result<()> {
        if condition {
            Err(Self::invalid(reason))
        } else {
            Ok(())
        }
    }

    /// Reject an operation outside the caller’s authority if the condition is true.
    pub fn deny_if(condition: bool, reason: &'static str) -> Result<()> {
        if condition {
            Err(Self::denied(reason))
        } else {
            Ok(())
        }
    }

    /// Report an operation blocked by a resource if the condition is true.
    pub fn block_if(condition: bool, reason: &'static str) -> Result<()> {
        if condition {
            Err(Self::blocked(reason))
        } else {
            Ok(())
        }
    }

    /// Report missing or unhealthy authority if the condition is true.
    pub fn unavailable_if(condition: bool, reason: &'static str) -> Result<()> {
        if condition {
            Err(Self::unavailable(reason))
        } else {
            Ok(())
        }
    }

    pub fn status_code(&self) -> u16 {
        match self {
            Self::ScopeDenied(_) => 403,
            Self::RevisionConflict | Self::IdempotencyConflict => 409,
            Self::InvalidTransition(_)
            | Self::DependencyCycle
            | Self::ContextBudgetExceeded
            | Self::InspectBudgetExceeded { .. } => 422,
            Self::ResourceBlocked(_) => 423,
            Self::ResyncRequired => 410,
            _ => 503,
        }
    }
}

/// Recursively sorted JSON, including nested client-provided values.
pub fn canonical_bytes<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    fn sort(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let sorted: std::collections::BTreeMap<_, _> =
                    map.into_iter().map(|(k, v)| (k, sort(v))).collect();
                serde_json::to_value(sorted).expect("JSON values serialize")
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(sort).collect())
            }
            other => other,
        }
    }
    Ok(serde_json::to_vec(&sort(serde_json::to_value(value)?))?)
}

pub fn content_hash(bytes: &[u8]) -> String {
    bamboo_domain::sha256_hex(bytes)
}
