use crate::reasoning::ReasoningEffort;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Scheduler-owned schedule definition used by the redesigned scheduling domain.
///
/// This coexists with the legacy `ScheduleEntry` model during the transition away
/// from interval-only schedules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleSpec {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub trigger: ScheduleTrigger,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub misfire_policy: MisFirePolicy,
    #[serde(default)]
    pub overlap_policy: OverlapPolicy,
    #[serde(default)]
    pub run_config: ScheduleRunConfig,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl ScheduleSpec {
    pub fn window(&self) -> ScheduleWindow {
        ScheduleWindow {
            start_at: self.start_at,
            end_at: self.end_at,
        }
    }
}

/// Canonical trigger definition for future schedule implementations.
///
/// Kept intentionally independent from any concrete recurrence library so Bamboo
/// can swap trigger engines without changing the persisted domain model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ScheduleTrigger {
    Interval {
        every_seconds: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor_at: Option<DateTime<Utc>>,
    },
    /// One-shot trigger: fires exactly once at the given absolute UTC instant.
    Once {
        at: DateTime<Utc>,
    },
    Daily {
        hour: u8,
        minute: u8,
        #[serde(default)]
        second: u8,
    },
    Weekly {
        weekdays: Vec<ScheduleWeekday>,
        hour: u8,
        minute: u8,
        #[serde(default)]
        second: u8,
    },
    Monthly {
        days: Vec<u8>,
        hour: u8,
        minute: u8,
        #[serde(default)]
        second: u8,
    },
    Cron {
        expr: String,
    },
}

impl ScheduleTrigger {
    pub fn legacy_interval(every_seconds: u64, anchor_at: Option<DateTime<Utc>>) -> Self {
        Self::Interval {
            every_seconds,
            anchor_at,
        }
    }

    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::Interval { .. } => "interval",
            Self::Once { .. } => "once",
            Self::Daily { .. } => "daily",
            Self::Weekly { .. } => "weekly",
            Self::Monthly { .. } => "monthly",
            Self::Cron { .. } => "cron",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleWeekday {
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MisFirePolicy {
    #[default]
    RunOnce,
    Skip,
    CatchUpAll,
    CatchUpWindow {
        max_catch_up_runs: u32,
        max_lateness_seconds: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OverlapPolicy {
    Allow,
    Skip,
    #[default]
    QueueOne,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ScheduleWindow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ScheduleState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_scheduled_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_finished_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub queued_run_count: u32,
    #[serde(default)]
    pub running_run_count: u32,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default)]
    pub total_run_count: u64,
    #[serde(default)]
    pub total_success_count: u64,
    #[serde(default)]
    pub total_failure_count: u64,
    #[serde(default)]
    pub total_missed_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleRunStatus {
    Queued,
    Running,
    Success,
    Failed,
    Skipped,
    Missed,
    Cancelled,
}

impl ScheduleRunStatus {
    /// Whether the run has reached a final state (no further transitions). Used
    /// to decide which run records are safe to prune from history.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Success | Self::Failed | Self::Skipped | Self::Missed | Self::Cancelled
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleRunRecord {
    pub run_id: String,
    pub schedule_id: String,
    pub scheduled_for: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub status: ScheduleRunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_reason: Option<String>,
    /// Marker captured at claim, cleared when the definition changes or the run ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_marker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// User message that starts this occurrence in its conversation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_message_id: Option<String>,
    /// Lifetime of the Session attached by the native schedule executor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_created_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_lag_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_duration_ms: Option<u64>,
    #[serde(default)]
    pub was_catch_up: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn once_trigger_serializes_with_once_tag_and_round_trips() {
        let at = DateTime::parse_from_rfc3339("2026-08-01T09:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let trigger = ScheduleTrigger::Once { at };
        assert_eq!(trigger.kind_name(), "once");

        let json = serde_json::to_value(&trigger).unwrap();
        assert_eq!(json["type"], "once");
        assert_eq!(json["at"], "2026-08-01T09:00:00Z");

        let parsed: ScheduleTrigger = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, trigger);
    }
}

/// Explicit Workflow catalog revision requested by a human-configured schedule.
/// The existing Workflow admission boundary pins the definition when it fires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledWorkflowTarget {
    pub workflow_id: String,
    pub revision: u64,
    #[serde(default)]
    pub args: serde_json::Value,
}

/// Runtime configuration for schedule-executed sessions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ScheduleRunConfig {
    /// Stable Project membership inherited by every session created from this
    /// schedule. Unlike `workspace_path`, this does not change during a run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<crate::ProjectId>,
    /// Optional system prompt override for new sessions created by this schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    /// Optional task message to add to the new session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_target: Option<ScheduledWorkflowTarget>,
    /// Model used when auto-executing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Optional reasoning effort override used when auto-executing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Optional workspace path context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    /// Optional enhancement prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enhance_prompt: Option<String>,
    /// If true, execute the task message or the explicitly configured Workflow target.
    #[serde(default)]
    pub auto_execute: bool,
    /// Start each recurring chat in a separate conversation instead of
    /// appending the next task to this schedule's conversation.
    #[serde(default)]
    pub isolated_context: bool,
    /// Stop recurrence when a successful final assistant reply equals this line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_marker: Option<String>,
}

impl ScheduleRunConfig {
    pub fn validate_terminal_marker(&self) -> Result<(), &'static str> {
        let Some(marker) = &self.terminal_marker else {
            return Ok(());
        };
        if !self.auto_execute || self.workflow_target.is_some() {
            return Err("run_config.terminal_marker requires an auto-executed chat task");
        }
        if marker.is_empty()
            || marker.trim() != marker
            || marker.chars().count() > 128
            || marker.chars().any(char::is_control)
        {
            return Err("run_config.terminal_marker must be one nonempty line of up to 128 characters without surrounding whitespace");
        }
        Ok(())
    }
}

#[cfg(test)]
mod workflow_target_tests {
    use super::*;

    #[test]
    fn task_only_config_remains_compatible_and_workflow_target_round_trips() {
        let legacy = serde_json::json!({"task_message":"existing task","auto_execute":true});
        let config: ScheduleRunConfig = serde_json::from_value(legacy).unwrap();
        assert!(config.workflow_target.is_none());
        assert!(!config.isolated_context);
        let isolated = ScheduleRunConfig {
            isolated_context: true,
            ..config.clone()
        };
        assert_eq!(
            serde_json::from_value::<ScheduleRunConfig>(serde_json::to_value(&isolated).unwrap())
                .unwrap(),
            isolated
        );
        assert!(serde_json::to_value(&config)
            .unwrap()
            .get("workflow_target")
            .is_none());
        let target: ScheduleRunConfig = serde_json::from_value(serde_json::json!({
            "auto_execute":true,
            "workflow_target":{"workflow_id":"read-once","revision":7,"args":{"file":"notes.txt"}}
        }))
        .unwrap();
        assert_eq!(
            serde_json::from_value::<ScheduleRunConfig>(serde_json::to_value(&target).unwrap())
                .unwrap(),
            target
        );
    }
}
