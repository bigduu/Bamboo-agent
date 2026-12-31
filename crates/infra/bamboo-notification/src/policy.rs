//! Pure classification of agent events into candidate notifications.
//!
//! [`classify`] is the single source of truth for *which* events are
//! notification-worthy, *how* they are categorised and prioritised, and *what*
//! their dedup key is. It is intentionally side-effect free: it reads an
//! [`AgentEvent`] and the user's [`NotificationPreferences`] and returns an
//! optional [`ClassifiedNotification`]. Dedup timing and id/timestamp minting
//! happen one layer up in [`crate::service`].

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use bamboo_agent_core::{agent::events::USER_CANCELLATION_MESSAGE, AgentEvent};

use crate::preferences::NotificationPreferences;

/// Maximum body length for a clarification notification, in characters.
const CLARIFICATION_BODY_MAX: usize = 120;

/// Maximum body length for a background-task-completed notification, in characters.
const BACKGROUND_TASK_BODY_MAX: usize = 120;

/// Maximum body length for a run-failed notification, in characters.
const RUN_FAILED_BODY_MAX: usize = 200;

/// The kind of user-facing notification a classified event maps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationCategory {
    /// A tool is requesting explicit user approval before running.
    NeedsApproval,
    /// The agent is asking the user a free-form clarifying question.
    NeedsClarification,
    /// Context usage has reached a critical level.
    ContextCritical,
    /// A background sub-agent task has completed.
    SubagentCompleted,
    /// A background shell/command (Bash `run_in_background`) has finished.
    BackgroundTaskCompleted,
    /// A run finished successfully (`AgentEvent::Complete`).
    RunCompleted,
    /// A run failed (`AgentEvent::Error`).
    RunFailed,
    /// A per-run token/tool-call/subagent budget tripped and the run was
    /// gracefully stopped (`AgentEvent::BudgetExceeded`, issue #221).
    BudgetExceeded,
    /// A caller-supplied notification minted directly by the `notify` tool
    /// rather than derived from a specific `AgentEvent` variant.
    Custom,
}

impl NotificationCategory {
    /// Returns the stable wire string for this category.
    pub fn as_str(&self) -> &'static str {
        match self {
            NotificationCategory::NeedsApproval => "needs_approval",
            NotificationCategory::NeedsClarification => "needs_clarification",
            NotificationCategory::ContextCritical => "context_critical",
            NotificationCategory::SubagentCompleted => "subagent_completed",
            NotificationCategory::BackgroundTaskCompleted => "background_task_completed",
            NotificationCategory::RunCompleted => "run_completed",
            NotificationCategory::RunFailed => "run_failed",
            NotificationCategory::BudgetExceeded => "budget_exceeded",
            NotificationCategory::Custom => "custom",
        }
    }
}

/// The urgency of a notification, surfaced to the client for sorting/styling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationPriority {
    /// Needs prompt user attention (e.g. the agent is blocked on input).
    High,
    /// Informational but worth surfacing.
    Normal,
    /// Low-signal; can be quietly delivered.
    Low,
}

impl NotificationPriority {
    /// Returns the stable wire string for this priority.
    pub fn as_str(&self) -> &'static str {
        match self {
            NotificationPriority::High => "high",
            NotificationPriority::Normal => "normal",
            NotificationPriority::Low => "low",
        }
    }
}

/// A notification candidate produced by [`classify`].
///
/// This carries everything the policy decided; the service layer adds the
/// volatile bits (unique id, creation timestamp) when materialising the
/// outgoing [`AgentEvent::Notification`].
#[derive(Debug, Clone, PartialEq)]
pub struct ClassifiedNotification {
    /// Category the event was classified into.
    pub category: NotificationCategory,
    /// Priority assigned to the notification.
    pub priority: NotificationPriority,
    /// Short title line.
    pub title: String,
    /// Body text.
    pub body: String,
    /// Stable key used to coalesce duplicate notifications within a window.
    pub dedup_key: String,
}

/// Returns `true` when a clarification question is actually a permission prompt.
///
/// Permission prompts are produced by the permission gate / `request_permissions`
/// tool and carry one of these markers in their question text; we route them to
/// the `NeedsApproval` category rather than `NeedsClarification`.
fn is_permission_prompt(question: &str) -> bool {
    question.contains("Permission required") || question.contains("Permission Request")
}

/// Truncates `text` to at most `max` characters, appending an ellipsis when cut.
///
/// Operates on Unicode scalar values (chars), not bytes, so it never splits a
/// multi-byte character.
pub fn truncate_chars(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

/// Classifies an agent event into an optional notification candidate.
///
/// Returns `None` immediately when notifications are disabled, when the event is
/// not notification-worthy, or when the specific per-category preference is off.
/// The match uses a catch-all arm, so adding new [`AgentEvent`] variants never
/// breaks this function.
pub fn classify(
    session_id: &str,
    event: &AgentEvent,
    prefs: &NotificationPreferences,
) -> Option<ClassifiedNotification> {
    if !prefs.enabled {
        return None;
    }

    match event {
        AgentEvent::NeedClarification {
            question,
            tool_call_id,
            ..
        } => {
            let (category, title) = if is_permission_prompt(question) {
                if !prefs.on_tool_approval {
                    return None;
                }
                (NotificationCategory::NeedsApproval, "Approval needed")
            } else {
                if !prefs.on_clarification {
                    return None;
                }
                (
                    NotificationCategory::NeedsClarification,
                    "Your input needed",
                )
            };
            Some(ClassifiedNotification {
                category,
                priority: NotificationPriority::High,
                title: title.to_string(),
                body: truncate_chars(question, CLARIFICATION_BODY_MAX),
                dedup_key: format!(
                    "clarification:{session_id}:{}",
                    tool_call_id.as_deref().unwrap_or("")
                ),
            })
        }

        AgentEvent::ContextPressureNotification { level, message, .. } => {
            if level != "critical" {
                return None;
            }
            if !prefs.on_context_pressure {
                return None;
            }
            Some(ClassifiedNotification {
                category: NotificationCategory::ContextCritical,
                priority: NotificationPriority::Normal,
                title: "Context almost full".to_string(),
                body: message.clone(),
                dedup_key: format!("context:{session_id}"),
            })
        }

        AgentEvent::SubAgentCompleted {
            child_session_id,
            status,
            ..
        } => {
            if status != "completed" {
                return None;
            }
            if !prefs.on_subagent_complete {
                return None;
            }
            Some(ClassifiedNotification {
                category: NotificationCategory::SubagentCompleted,
                priority: NotificationPriority::Normal,
                title: "Background task done".to_string(),
                body: format!("A background task finished ({}).", child_session_id),
                dedup_key: format!("subagent:{}", child_session_id),
            })
        }

        AgentEvent::BashCompleted {
            bash_id,
            command,
            exit_code,
            status,
        } => {
            // A killed shell was terminated by the user (KillShell) — they already
            // know; don't ping. Notify when a background command reaches a terminal
            // state on its own ("completed" — any exit code — or an internal
            // "error").
            if status == "killed" {
                return None;
            }
            if !prefs.on_background_task_complete {
                return None;
            }
            let exit = match exit_code {
                Some(code) => format!("exit {code}"),
                None => "no exit code".to_string(),
            };
            Some(ClassifiedNotification {
                category: NotificationCategory::BackgroundTaskCompleted,
                priority: NotificationPriority::Normal,
                title: "Background command finished".to_string(),
                // Dedup by the shell id: the live `BashCompleted` fires once, but
                // key on `bash_id` (not session) so distinct shells each notify.
                body: truncate_chars(
                    &format!("{command} — {status}, {exit}"),
                    BACKGROUND_TASK_BODY_MAX,
                ),
                dedup_key: format!("bash:{bash_id}"),
            })
        }

        AgentEvent::Complete { usage } => {
            if !prefs.on_run_complete {
                return None;
            }
            Some(ClassifiedNotification {
                category: NotificationCategory::RunCompleted,
                priority: NotificationPriority::Normal,
                title: "Run complete".to_string(),
                body: format!(
                    "Session {session_id} finished ({} tokens).",
                    usage.total_tokens
                ),
                dedup_key: format!("run:{session_id}:done"),
            })
        }

        AgentEvent::Error { message } => {
            // Native cancellation retains its historical Error frame for stream clients.
            if message == USER_CANCELLATION_MESSAGE || !prefs.on_run_failed {
                return None;
            }
            Some(ClassifiedNotification {
                category: NotificationCategory::RunFailed,
                priority: NotificationPriority::High,
                title: "Run failed".to_string(),
                body: truncate_chars(message, RUN_FAILED_BODY_MAX),
                dedup_key: format!("run:{session_id}:failed"),
            })
        }

        AgentEvent::BudgetExceeded {
            kind,
            limit,
            actual,
            ..
        } => {
            // No dedicated preference for this category yet; gated on
            // `on_run_failed` since a budget-exceeded stop is, like a failure,
            // an abnormal (non-`Complete`) run termination the user should
            // learn about promptly.
            if !prefs.on_run_failed {
                return None;
            }
            Some(ClassifiedNotification {
                category: NotificationCategory::BudgetExceeded,
                priority: NotificationPriority::High,
                title: "Run stopped: budget exceeded".to_string(),
                body: truncate_chars(
                    &format!("{kind} reached {actual}/{limit}; the run was stopped."),
                    RUN_FAILED_BODY_MAX,
                ),
                dedup_key: format!("run:{session_id}:budget_exceeded"),
            })
        }

        _ => None,
    }
}

/// Classifies a caller-supplied notification (from the `notify` tool) into a
/// candidate notification.
///
/// Unlike [`classify`], this does not gate on a per-category preference —
/// there is no dedicated preference for arbitrary agent-chosen content, only
/// the master [`NotificationPreferences::enabled`] switch applies here. The
/// dedup key hashes `title` + `body` so an identical repeated call within the
/// dedup window is coalesced while distinct content from the same session
/// still notifies. Kept in `policy` (not `service`) to stay pure and
/// unit-testable without a service instance.
pub fn classify_custom(
    session_id: &str,
    title: &str,
    body: &str,
    priority: NotificationPriority,
    prefs: &NotificationPreferences,
) -> Option<ClassifiedNotification> {
    if !prefs.enabled {
        return None;
    }
    let mut hasher = DefaultHasher::new();
    title.hash(&mut hasher);
    body.hash(&mut hasher);
    let digest = hasher.finish();
    Some(ClassifiedNotification {
        category: NotificationCategory::Custom,
        priority,
        title: title.to_string(),
        body: body.to_string(),
        dedup_key: format!("custom:{session_id}:{digest:x}"),
    })
}

/// Classifies a schedule-run completion/failure into a notification.
///
/// Unlike [`classify`], `title`/`body` are caller-supplied rather than
/// derived from a raw `AgentEvent` — the schedule manager can name the
/// schedule and quote the run's final assistant message, which the generic
/// `AgentEvent::Complete`/`Error` path has no way to know. Everything else
/// (category, priority, prefs gate, and — critically — the dedup key) is
/// deliberately IDENTICAL to what [`classify`] derives for
/// `AgentEvent::Complete`/`Error`: `"run:{session_id}:done"` /
/// `"run:{session_id}:failed"`. A scheduled run's agent loop still emits that
/// raw event, which the always-on notification relay independently
/// classifies via [`classify`] — sharing the dedup key means whichever of the
/// two sources reaches [`crate::service::NotificationService`] first wins the
/// user-visible copy and the second is coalesced within
/// [`crate::service::NotificationService::DEDUP_WINDOW`], so a scheduled run
/// can never double-notify its owner. See
/// `bamboo_server::schedule_app::manager`'s completion hook for the call
/// site.
pub fn classify_schedule_run(
    session_id: &str,
    success: bool,
    title: String,
    body: String,
    prefs: &NotificationPreferences,
) -> Option<ClassifiedNotification> {
    if !prefs.enabled {
        return None;
    }
    if success {
        if !prefs.on_run_complete {
            return None;
        }
        Some(ClassifiedNotification {
            category: NotificationCategory::RunCompleted,
            priority: NotificationPriority::Normal,
            title,
            body,
            dedup_key: format!("run:{session_id}:done"),
        })
    } else {
        if !prefs.on_run_failed {
            return None;
        }
        Some(ClassifiedNotification {
            category: NotificationCategory::RunFailed,
            priority: NotificationPriority::High,
            title,
            body,
            dedup_key: format!("run:{session_id}:failed"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clarification(question: &str, tool_call_id: Option<&str>) -> AgentEvent {
        AgentEvent::NeedClarification {
            question: question.to_string(),
            options: None,
            tool_call_id: tool_call_id.map(str::to_string),
            tool_name: None,
            allow_custom: true,
            source: None,
        }
    }

    fn context(level: &str) -> AgentEvent {
        AgentEvent::ContextPressureNotification {
            percent: 95.0,
            level: level.to_string(),
            message: "Context is nearly full.".to_string(),
        }
    }

    fn subagent(status: &str) -> AgentEvent {
        AgentEvent::SubAgentCompleted {
            parent_session_id: "parent".to_string(),
            child_session_id: "child-1".to_string(),
            status: status.to_string(),
            error: None,
        }
    }

    fn bash(bash_id: &str, status: &str, exit_code: Option<i32>) -> AgentEvent {
        AgentEvent::BashCompleted {
            bash_id: bash_id.to_string(),
            command: "npm run build".to_string(),
            exit_code,
            status: status.to_string(),
        }
    }

    fn complete(total_tokens: u64) -> AgentEvent {
        AgentEvent::Complete {
            usage: bamboo_agent_core::TokenUsage {
                prompt_tokens: total_tokens / 2,
                completion_tokens: total_tokens - total_tokens / 2,
                total_tokens,
            },
        }
    }

    fn error(message: &str) -> AgentEvent {
        AgentEvent::Error {
            message: message.to_string(),
        }
    }

    #[test]
    fn plain_clarification_is_needs_clarification() {
        let prefs = NotificationPreferences::default();
        let event = clarification("Which file should I edit?", Some("tc-1"));
        let result = classify("sess", &event, &prefs).unwrap();
        assert_eq!(result.category, NotificationCategory::NeedsClarification);
        assert_eq!(result.priority, NotificationPriority::High);
        assert_eq!(result.title, "Your input needed");
        assert_eq!(result.dedup_key, "clarification:sess:tc-1");
    }

    #[test]
    fn approval_markers_preserve_the_tool_call_id_when_present() {
        for (question, id, key) in [
            (
                "**Permission required** to run a command",
                Some("tc-2"),
                "clarification:sess:tc-2",
            ),
            (
                "Permission Request: write to disk",
                None,
                "clarification:sess:",
            ),
        ] {
            let event = clarification(question, id);
            let result = classify("sess", &event, &NotificationPreferences::default()).unwrap();
            assert_eq!(result.category, NotificationCategory::NeedsApproval);
            assert_eq!(result.priority, NotificationPriority::High);
            assert_eq!(result.title, "Approval needed");
            assert_eq!(result.dedup_key, key);
        }
    }

    #[test]
    fn long_messages_only_truncate_beyond_the_character_limit() {
        for (limit, make) in [
            (
                CLARIFICATION_BODY_MAX,
                (|s: &str| clarification(s, None)) as fn(&str) -> AgentEvent,
            ),
            (RUN_FAILED_BODY_MAX, error),
        ] {
            let text = "问".repeat(limit);
            for (input, expected) in [
                (text.clone(), text.clone()),
                (format!("{text}a"), format!("{text}…")),
            ] {
                let result =
                    classify("sess", &make(&input), &NotificationPreferences::default()).unwrap();
                assert_eq!(result.body, expected);
            }
        }
    }

    #[test]
    fn context_critical_fires() {
        let prefs = NotificationPreferences::default();
        let result = classify("sess", &context("critical"), &prefs).unwrap();
        assert_eq!(result.category, NotificationCategory::ContextCritical);
        assert_eq!(result.priority, NotificationPriority::Normal);
        assert_eq!(result.title, "Context almost full");
        assert_eq!(result.body, "Context is nearly full.");
        assert_eq!(result.dedup_key, "context:sess");
    }

    #[test]
    fn context_warning_is_none() {
        let prefs = NotificationPreferences::default();
        assert!(classify("sess", &context("warning"), &prefs).is_none());
    }

    #[test]
    fn subagent_completed_fires() {
        let prefs = NotificationPreferences::default();
        let result = classify("sess", &subagent("completed"), &prefs).unwrap();
        assert_eq!(result.category, NotificationCategory::SubagentCompleted);
        assert_eq!(result.priority, NotificationPriority::Normal);
        assert_eq!(result.title, "Background task done");
        assert_eq!(result.body, "A background task finished (child-1).");
        assert_eq!(result.dedup_key, "subagent:child-1");
    }

    #[test]
    fn subagent_error_is_none() {
        let prefs = NotificationPreferences::default();
        assert!(classify("sess", &subagent("error"), &prefs).is_none());
    }

    #[test]
    fn bash_completion_uses_shell_id_and_reports_exit_status() {
        for (id, status, code, exit) in [
            ("sh-9", "completed", Some(0), "exit 0"),
            ("sh-e", "error", None, "no exit code"),
        ] {
            let result = classify(
                "sess",
                &bash(id, status, code),
                &NotificationPreferences::default(),
            )
            .unwrap();
            assert_eq!(
                result.category,
                NotificationCategory::BackgroundTaskCompleted
            );
            assert_eq!(result.priority, NotificationPriority::Normal);
            assert_eq!(result.title, "Background command finished");
            assert_eq!(result.body, format!("npm run build — {status}, {exit}"));
            assert_eq!(result.dedup_key, format!("bash:{id}"));
        }
    }

    #[test]
    fn bash_killed_is_none() {
        // A user-killed shell must not ping (the user initiated the kill).
        let prefs = NotificationPreferences::default();
        assert!(classify("sess", &bash("sh-k", "killed", None), &prefs).is_none());
    }

    #[test]
    fn each_preference_suppresses_only_its_events() {
        type Disable = fn(&mut NotificationPreferences);
        let cases: [(AgentEvent, Disable); 7] = [
            (clarification("question", None), |p| {
                p.on_clarification = false
            }),
            (clarification("Permission required", None), |p| {
                p.on_tool_approval = false
            }),
            (context("critical"), |p| p.on_context_pressure = false),
            (subagent("completed"), |p| p.on_subagent_complete = false),
            (bash("sh-1", "completed", Some(0)), |p| {
                p.on_background_task_complete = false
            }),
            (complete(100), |p| p.on_run_complete = false),
            (error("boom"), |p| p.on_run_failed = false),
        ];
        let off = NotificationPreferences {
            enabled: false,
            ..Default::default()
        };
        for (event_index, (event, _)) in cases.iter().enumerate() {
            assert!(classify("sess", event, &off).is_none());
            for (disabled, (_, disable)) in cases.iter().enumerate() {
                let mut prefs = NotificationPreferences::default();
                disable(&mut prefs);
                assert_eq!(
                    classify("sess", event, &prefs).is_some(),
                    event_index != disabled,
                    "event {event_index}, disabled preference {disabled}"
                );
            }
        }
    }

    #[test]
    fn unrelated_variant_is_none() {
        let prefs = NotificationPreferences::default();
        let event = AgentEvent::Token {
            content: "hello".to_string(),
        };
        assert!(classify("sess", &event, &prefs).is_none());
    }

    #[test]
    fn run_completed_fires_with_token_usage_in_body() {
        let prefs = NotificationPreferences::default();
        let result = classify("sess-1", &complete(1234), &prefs).unwrap();
        assert_eq!(result.category, NotificationCategory::RunCompleted);
        assert_eq!(result.priority, NotificationPriority::Normal);
        assert_eq!(result.title, "Run complete");
        assert!(result.body.contains("sess-1"));
        assert!(result.body.contains("1234"));
        assert_eq!(result.dedup_key, "run:sess-1:done");
    }

    #[test]
    fn native_user_cancellation_does_not_publish_a_failure_notification() {
        let prefs = NotificationPreferences::default();
        assert!(classify("sess", &error(USER_CANCELLATION_MESSAGE), &prefs).is_none());
        let failure = error(&format!("LLM error: {USER_CANCELLATION_MESSAGE}"));
        assert_eq!(
            classify("sess", &failure, &prefs).unwrap().category,
            NotificationCategory::RunFailed
        );
    }

    #[test]
    fn run_failed_reports_message_and_session() {
        let prefs = NotificationPreferences::default();
        let message = "failed to read config";
        let result = classify("sess-2", &error(message), &prefs).unwrap();
        assert_eq!(result.category, NotificationCategory::RunFailed);
        assert_eq!(result.priority, NotificationPriority::High);
        assert_eq!(result.title, "Run failed");
        assert_eq!(result.body, message);
        assert_eq!(result.dedup_key, "run:sess-2:failed");
    }

    #[test]
    fn custom_notifications_only_use_the_master_switch() {
        let mut prefs = NotificationPreferences {
            on_clarification: false,
            on_tool_approval: false,
            on_context_pressure: false,
            on_subagent_complete: false,
            on_background_task_complete: false,
            on_run_complete: false,
            on_run_failed: false,
            ..Default::default()
        };
        let result =
            classify_custom("sess", "Title", "Body", NotificationPriority::Low, &prefs).unwrap();
        assert_eq!(result.category, NotificationCategory::Custom);
        assert_eq!(result.priority, NotificationPriority::Low);
        assert_eq!(result.title, "Title");
        assert_eq!(result.body, "Body");
        prefs.enabled = false;
        assert!(
            classify_custom("sess", "Title", "Body", NotificationPriority::Low, &prefs).is_none()
        );
    }

    #[test]
    fn custom_dedup_key_depends_on_session_title_and_body() {
        let key = |session: &str, title: &str, body: &str| {
            classify_custom(
                session,
                title,
                body,
                NotificationPriority::Low,
                &NotificationPreferences::default(),
            )
            .unwrap()
            .dedup_key
        };
        let first = key("sess", "Title", "Body");
        assert!(first.starts_with("custom:sess:"));
        assert_eq!(first, key("sess", "Title", "Body"));
        assert_ne!(first, key("other", "Title", "Body"));
        assert_ne!(first, key("sess", "Other", "Body"));
        assert_ne!(first, key("sess", "Title", "Other"));
    }

    #[test]
    fn scheduled_runs_share_event_keys_priorities_and_preferences() {
        for (success, event) in [(true, complete(10)), (false, error("boom"))] {
            let scheduled = |prefs: &NotificationPreferences| {
                classify_schedule_run("sess", success, "Nightly".into(), "Result".into(), prefs)
            };
            let mut prefs = NotificationPreferences::default();
            let raw = classify("sess", &event, &prefs).unwrap();
            let result = scheduled(&prefs).unwrap();
            assert_eq!(result.dedup_key, raw.dedup_key);
            assert_eq!(result.category, raw.category);
            assert_eq!(result.priority, raw.priority);
            assert_eq!(result.title, "Nightly");
            assert_eq!(result.body, "Result");
            prefs.enabled = false;
            assert!(scheduled(&prefs).is_none());
            prefs.enabled = true;
            for complete_enabled in [false, true] {
                prefs.on_run_complete = complete_enabled;
                prefs.on_run_failed = !complete_enabled;
                assert_eq!(scheduled(&prefs).is_some(), success == complete_enabled);
            }
        }
    }
}
