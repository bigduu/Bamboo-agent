//! Public failure classes for offline grouping. These are observational hints,
//! never authority or instructions to retry. Only static labels may leave here:
//! arguments, free text, JSON keys/values and hashes are not signatures.

use super::ToolErrorKind;

pub(super) fn classify(canonical: &str, kind: ToolErrorKind, failure: &str) -> &'static str {
    let peer = matches!(
        canonical,
        "session_message" | bamboo_domain::SESSION_COORDINATION_TOOL_NAME
    );
    if peer && matches!(kind, ToolErrorKind::Soft) {
        return peer_result(canonical, failure).unwrap_or("soft_failure");
    }

    // The executor has already rendered ToolError by this point. Task also
    // returns rendered validation errors as unsuccessful completed results.
    let (message, fallback) = if let Some(message) = failure.strip_prefix("Invalid arguments: ") {
        (message, "invalid_arguments")
    } else if let Some(message) = failure.strip_prefix("Execution failed: ") {
        (message, "execution")
    } else if failure.starts_with("Tool not found: ") {
        return "tool_not_found";
    } else if failure.starts_with("Invalid JSON arguments for tool '") {
        return "invalid_json";
    } else if failure.starts_with("Tool policy blocked '") {
        return "policy_blocked";
    } else {
        let fallback = match kind {
            ToolErrorKind::Hard => "hard_failure",
            ToolErrorKind::Soft => "soft_failure",
        };
        (failure, fallback)
    };

    if peer {
        return peer_error(message).unwrap_or(fallback);
    }
    match canonical {
        "read"
            if matches!(kind, ToolErrorKind::Hard)
                && failure.strip_prefix("Execution failed: ")
                    == Some(bamboo_tools::tools::read::MISSING_PATH_MESSAGE) =>
        {
            "read_path_missing"
        }
        "browser" | "browser_eval" => browser_error(message).unwrap_or(fallback),
        "edit" if message.starts_with("Edit would touch ") => "edit_scope_limit",
        "edit" if message == "old_string not found in target file" => "edit_no_match",
        "edit" | "write" if message.starts_with("Target file changed after last Read;") => {
            "snapshot_changed"
        }
        "edit" | "write"
            if message.starts_with("No current Read snapshot ")
                || message.starts_with("Write found an existing file at this path.")
                || message.starts_with("Session history records a successful ") =>
        {
            "snapshot_missing"
        }
        "write_stdin" if message.starts_with("Exec session not found or not owned") => {
            "exec_session_unavailable"
        }
        "write_stdin"
            if message.starts_with("Shell '")
                && message.contains("' has no interactive stdin pipe.") =>
        {
            "stdin_unavailable"
        }
        "task" if message.starts_with("Cannot revise Task plan:") => "task_replan_rejected",
        "task" if message.starts_with("Invalid Task graph.") => "task_invalid_graph",
        _ => fallback,
    }
}

fn peer_error(message: &str) -> Option<&'static str> {
    Some(
        match message.split_once(':').map_or(message, |(code, _)| code) {
            "scoped_session_send_invalid_request" => "peer_invalid_request",
            "scoped_session_send_authority_unavailable" => "peer_authority_unavailable",
            "scoped_session_send_caller_changed" => "peer_caller_changed",
            "scoped_session_send_read_only"
            | "session_message send/reply/steer is unavailable in Plan/read-only mode" => {
                "peer_read_only"
            }
            "scoped_session_send_intent_unsupported" => "peer_intent_unsupported",
            "scoped_session_send_target_reference_required" => "peer_target_reference_required",
            "scoped_session_send_outcome_uncertain" => "peer_outcome_uncertain",
            "peer target is unavailable"
            | "Session coordination target is unavailable in the current scope" => {
                "peer_unavailable"
            }
            s if s.starts_with("session inbox payload is ") => "peer_payload_too_large",
            s if s.starts_with("session inbox backlog is full (") => "peer_backlog_full",
            _ => return None,
        },
    )
}

fn browser_error(message: &str) -> Option<&'static str> {
    Some(match message {
        "browser session not open" => "browser_not_open",
        "browser runtime busy" => "browser_busy",
        "browser page changed; refresh state and retry" => "browser_page_changed",
        "browser dialog is no longer pending" => "browser_dialog_changed",
        "close this chat browser before changing profile mode" => "browser_profile_conflict",
        s if s.starts_with("answer the pending browser dialog first;") => "browser_dialog_pending",
        s if s.starts_with("browser runtime unavailable: ") => "browser_unavailable",
        s if s.starts_with("invalid browser request: ") => "browser_invalid_request",
        s if s.starts_with("browser action failed: ") => "browser_action_failed",
        _ => return None,
    })
}

fn peer_result(canonical: &str, result: &str) -> Option<&'static str> {
    // Parse only bounded receipts. Malformed or truncated results are opaque.
    if result.len() > 8192 {
        return None;
    }
    let value = serde_json::from_str::<serde_json::Value>(result).ok()?;
    if canonical == bamboo_domain::SESSION_COORDINATION_TOOL_NAME {
        return (value["accepted"] == false && value["reason"] == "target_run_changed")
            .then_some("peer_run_conflict");
    }
    if value["accepted"] == true && value["activation_error"] == "receiver_activation_ineligible" {
        return Some("peer_activation_ineligible");
    }
    if value["accepted"] == false && value["action"] == "steer" {
        let _: bamboo_domain::SessionRunConflictReason =
            serde::Deserialize::deserialize(&value["conflict"]["reason"]).ok()?;
        return Some("peer_run_conflict");
    }
    None
}
