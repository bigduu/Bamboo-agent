//! Authoritative, read-only session directory for the Supervisor.
//!
//! The directory answers "which sessions exist in my authorized scope, who
//! opened them, has a human engaged them, and what is their persisted
//! progress" without relying on the Supervisor's own conversational memory.
//! Every entry is an observation; none grants control authority. Followup,
//! loop and attach still require their existing explicit link/CAS contracts.

use async_trait::async_trait;
use bamboo_agent_core::tools::{ToolCtx, ToolError};
use bamboo_domain::HumanInputMark;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Upper bound shared by the Supervisor directory and authorized Session lists.
pub const MAX_DIRECTORY_PAGE_SIZE: usize = 20;
/// Upper bound for a lexical query filter, in bytes.
pub const MAX_DIRECTORY_QUERY_BYTES: usize = 128;
/// Upper bound for an opaque cursor, in bytes.
pub const MAX_DIRECTORY_CURSOR_BYTES: usize = 4_096;

#[derive(Debug, Clone, Default)]
pub struct SupervisorDirectoryRequest {
    pub query: Option<String>,
    pub limit: Option<usize>,
    pub cursor: Option<String>,
}

impl SupervisorDirectoryRequest {
    pub fn validate(&self) -> Result<(), ToolError> {
        check_bounds(self.query.as_deref(), self.limit, self.cursor.as_deref())
            .map_err(|message| invalid(&format!("directory {message}")))
    }
}

pub(crate) fn check_bounds(
    query: Option<&str>,
    limit: Option<usize>,
    cursor: Option<&str>,
) -> Result<(), &'static str> {
    if limit.is_some_and(|limit| !(1..=MAX_DIRECTORY_PAGE_SIZE).contains(&limit)) {
        return Err("limit must be between 1 and 20");
    }
    if query.is_some_and(|query| query.len() > MAX_DIRECTORY_QUERY_BYTES)
        || cursor.is_some_and(|cursor| cursor.len() > MAX_DIRECTORY_CURSOR_BYTES)
    {
        return Err("query or cursor exceeds its bound");
    }
    Ok(())
}

/// Normalize only after validation, which limits the original byte lengths.
pub fn directory_query(query: Option<&str>, limit: Option<usize>) -> (Option<String>, usize) {
    (
        query
            .and_then(bamboo_domain::trim_nonempty)
            .map(str::to_lowercase),
        limit.unwrap_or(MAX_DIRECTORY_PAGE_SIZE),
    )
}

/// Consume an authorized list sorted by Session ID. A cursor must still be a
/// member of that exact list. Each port checks and encodes its own scope.
pub fn directory_page<T>(
    mut entries: Vec<T>,
    after: Option<&str>,
    limit: usize,
    id: impl Fn(&T) -> &str,
) -> Option<(Vec<T>, Option<String>)> {
    if !(1..=MAX_DIRECTORY_PAGE_SIZE).contains(&limit) {
        return None;
    }
    let start = if let Some(after) = after {
        let end = entries.partition_point(|entry| id(entry) <= after);
        if end == 0 || id(&entries[end - 1]) != after {
            return None;
        }
        end
    } else {
        0
    };
    let end = (start + limit).min(entries.len());
    let next = (end < entries.len()).then(|| id(&entries[end - 1]).to_owned());
    Some((entries.drain(start..end).collect(), next))
}

/// Where a directory entry came from. The Host records `SupervisorCreated`
/// at creation. Project-bound sessions without that origin are `UserOpened`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessionDirectoryOrigin {
    SupervisorCreated,
    UserOpened,
}

/// One observed session. Metadata only: no transcript, no credentials, and no
/// control grant of any kind.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionDirectoryEntry {
    pub session_id: String,
    pub origin: SessionDirectoryOrigin,
    /// Whether a live management link exists (followup/loop control routes
    /// remain available). Tombstoned or never-linked entries are `false`.
    pub linked: bool,
    pub project_id: Option<String>,
    pub title: String,
    pub created_at: DateTime<Utc>,
    pub last_activity_at: DateTime<Utc>,
    /// Mirrored index value ("running" | "completed" | ... | "unknown").
    pub last_run_status: String,
    pub has_pending_question: bool,
    /// Human engagement mark; `None` means no canonical Human UI input was
    /// admitted since creation. Host/tool dispatch never sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_human_input: Option<HumanInputMark>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SupervisorDirectoryPage {
    pub caller_session_id: String,
    pub scope_revision: u64,
    pub entries: Vec<SessionDirectoryEntry>,
    pub next_cursor: Option<String>,
}

/// Host-installed capability. The model cannot select or manufacture this
/// port; its presence in the tool schema is the capability boundary.
#[async_trait]
pub trait SupervisorDirectoryPort: Send + Sync {
    async fn directory(
        &self,
        ctx: &ToolCtx,
        request: SupervisorDirectoryRequest,
    ) -> Result<SupervisorDirectoryPage, ToolError>;
}

fn invalid(message: &str) -> ToolError {
    ToolError::InvalidArguments(format!("session_directory_invalid_request: {message}"))
}
