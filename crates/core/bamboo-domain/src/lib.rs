//! Bamboo domain types — kernel types, session, schedule, workflow, storage models.

// From bamboo-shared-types
pub mod bounded_dedup;
pub mod browser_input;
pub mod capability_discovery;
pub mod capability_loading;
pub mod child_context_packet;
mod error_context;
pub mod future;
pub mod host_session_create;
pub mod host_session_scope;
pub mod io_error;
mod json_fields;
pub mod json_size;
#[cfg(unix)]
pub mod unix_path;
#[cfg(windows)]
pub mod windows_path;
mod wire_enum;
pub use error_context::ResultContext;
pub use json_fields::JsonFields;
pub mod llm_request_diagnostic;
pub mod model_usage;
pub mod observer_subscription;
pub mod patrol_model_limits;
pub mod poison;
pub mod prompt_frame;
pub mod reasoning;
pub mod token_usage;

// From bamboo-application-tool-types
pub mod mcp_config;
pub mod tool_names;
pub mod tool_types;

// Provider/Model first-class types
pub mod project;
pub mod provider_catalog;
pub mod provider_model_ref;

// From bamboo-domain-session (was root-level modules, now under session/)
pub mod session;

// From bamboo-domain-schedule
pub mod schedule;

// Ledger: prospective-memory records (todos, events, reminders, habits)
pub mod ledger;

// From bamboo-domain-workflow
pub mod workflow;

// Storage port definitions (moved from application-agent)
pub mod storage;
pub mod supervisor_current_user;

// Shared prompt markers (deduped from server/engine).
pub mod prompt_markers;

// Flat re-exports for backward-compatible access
pub use capability_discovery::*;
pub use capability_loading::*;
pub use child_context_packet::*;
pub use host_session_create::*;
pub use host_session_scope::*;
pub use ledger::*;
pub use llm_request_diagnostic::*;
pub use mcp_config::*;
pub use model_usage::*;
pub use observer_subscription::*;
pub use project::*;
pub use prompt_markers::{LEGACY_TODO_LIST_END_MARKER, LEGACY_TODO_LIST_START_MARKER};
pub use provider_catalog::*;
pub use provider_model_ref::ProviderModelRef;
pub use reasoning::{ReasoningEffort, DEFAULT_REASONING_EFFORT};
pub use schedule::*;
pub use session::*;
pub use storage::*;
pub use supervisor_current_user::*;
pub use token_usage::{TokenUsage, MAX_DURABLE_TOKEN_COUNT};
pub use tool_names::*;
pub use tool_types::*;
pub use workflow::*;

/// Format check for persisted 64-character lowercase hexadecimal identifiers.
pub fn is_lowercase_hex_64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Keep at most `limit` Unicode scalar values, appending three ASCII dots only
/// when text was omitted. The dots do not count against the limit.
pub fn truncate_with_dots(value: &str, limit: usize) -> String {
    match value.char_indices().nth(limit) {
        Some((end, _)) => format!("{}...", &value[..end]),
        None => value.to_owned(),
    }
}

/// Trim surrounding whitespace and treat a whitespace-only value as absent.
pub fn trim_nonempty(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

/// Owned counterpart of [`trim_nonempty`] for values kept beyond the input's lifetime.
pub fn trim_nonempty_owned(value: &str) -> Option<String> {
    trim_nonempty(value).map(str::to_owned)
}

/// Normalize an optional string, reusing its allocation when no trim is needed.
pub fn trim_optional_string(value: Option<String>) -> Option<String> {
    let value = value?;
    let trimmed = trim_nonempty(&value)?;
    if trimmed.len() == value.len() {
        Some(value)
    } else {
        Some(trimmed.to_owned())
    }
}
