//! Task list types for task tracking in sessions.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

fn normalize_criterion(value: &str) -> Option<String> {
    let normalized = value
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    (!normalized.is_empty()).then_some(normalized)
}

fn parse_criterion_ref(value: &str) -> Option<usize> {
    let trimmed = value.trim().to_ascii_lowercase();
    trimmed
        .strip_prefix("criterion_")
        .or_else(|| trimmed.strip_prefix("criterion-"))
        .or_else(|| trimmed.strip_prefix('c'))?
        .parse::<usize>()
        .ok()
        .filter(|index| *index > 0)
}

/// Result of matching a task's reported completions against its criteria.
pub struct CompletionCoverage {
    /// One-based criterion IDs, in their original order.
    pub missing: Vec<usize>,
    /// Zero-based positions in the submitted values.
    pub unmatched: Vec<usize>,
}

/// Resolve explicit IDs before text. Among equivalent criteria, the last
/// occurrence owns the normalized text; earlier entries still need their IDs.
pub fn completion_coverage(required: &[String], submitted: &[String]) -> CompletionCoverage {
    let mut required_lookup = std::collections::HashMap::new();
    for (index, criterion) in required.iter().enumerate() {
        if let Some(normalized) = normalize_criterion(criterion) {
            required_lookup.insert(normalized, index + 1);
        }
    }

    let mut met = HashSet::new();
    let mut unmatched = Vec::new();
    for (position, value) in submitted.iter().enumerate() {
        let index = parse_criterion_ref(value).or_else(|| {
            normalize_criterion(value).and_then(|text| required_lookup.get(&text).copied())
        });
        if let Some(index) = index.filter(|index| *index <= required.len()) {
            met.insert(index);
        } else {
            unmatched.push(position);
        }
    }

    let missing: Vec<_> = (1..=required.len())
        .filter(|index| !met.contains(index))
        .collect();
    CompletionCoverage { missing, unmatched }
}

/// Preserve the original criterion order and trimmed wording for progress notes.
pub fn missing_completion_criteria(required: &[String], submitted: &[String]) -> Vec<String> {
    completion_coverage(required, submitted)
        .missing
        .into_iter()
        .map(|id| required[id - 1].trim().to_string())
        .collect()
}

/// Task item status.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum TaskItemStatus {
    #[serde(rename = "pending")]
    #[default]
    Pending,
    #[serde(rename = "in_progress")]
    InProgress,
    #[serde(rename = "completed")]
    Completed,
    #[serde(rename = "blocked")]
    Blocked,
}

impl TaskItemStatus {
    /// A retry or completion retires the automatic failure hold. Individual
    /// attempts and the blocked transition remain in the step's history.
    pub fn resolve_tool_failures(&self, blockers: &mut Vec<TaskBlocker>) -> bool {
        if !matches!(self, Self::InProgress | Self::Completed) {
            return false;
        }
        let before = blockers.len();
        blockers.retain(|blocker| blocker.kind != TaskBlockerKind::ToolFailure);
        blockers.len() != before
    }
}

/// High-level phase of a task item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    Planning,
    #[default]
    Execution,
    Verification,
    Handoff,
}

/// Relative importance of a task item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskPriority {
    Low,
    #[default]
    Medium,
    High,
    Critical,
}

/// Evidence kind attached to a task item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskEvidenceKind {
    #[default]
    Note,
    ToolCall,
    File,
    Command,
    Test,
    Observation,
}

/// Structured evidence supporting task status.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct TaskEvidence {
    #[serde(default)]
    pub kind: TaskEvidenceKind,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "ref")]
    pub reference: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub success: Option<bool>,
}

impl TaskEvidence {
    /// Both durable items and the running loop keep repeated observations.
    pub fn append_to(self, history: &mut Vec<Self>) {
        if !self.summary.trim().is_empty() {
            history.push(self);
        }
    }

    /// Tool references share a line with prompt text. Never truncate an ID
    /// into an alias or let it introduce a second field.
    pub fn valid_tool_call_id(id: &str) -> bool {
        (1..=128).contains(&id.len())
            && !id
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '[' | ']' | '<' | '>'))
    }

    /// Use the same source references for the live evaluator and resumed task list.
    pub fn append_for_prompt(history: &[Self], output: &mut String) {
        let Some((latest, previous)) = history.split_last() else {
            return;
        };
        let mut line = truncate_for_prompt(&latest.summary, 140);
        if let Some(reference) = latest
            .reference
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            line.push_str(&format!(" [ref: {}]", truncate_for_prompt(reference, 60)));
        }
        if let Some(id) = latest
            .tool_call_id
            .as_deref()
            .filter(|id| Self::valid_tool_call_id(id))
        {
            line.push_str(&format!(" [tool_call_id: {id}]"));
        }
        output.push_str(&format!(
            "\n    Latest evidence [{}]: {}",
            task_evidence_kind_label(&latest.kind),
            line
        ));

        // A later evaluator note is not a tool receipt. Keep the last call
        // separate and never skip a failed or unlinked call for an older one.
        if latest.kind != TaskEvidenceKind::ToolCall && latest.tool_call_id.is_none() {
            let call = previous
                .iter()
                .rev()
                .find(|e| e.kind == TaskEvidenceKind::ToolCall);
            if let Some(id) = call
                .and_then(|e| e.tool_call_id.as_deref())
                .filter(|id| Self::valid_tool_call_id(id))
            {
                output.push_str(&format!("\n    Last tool call [tool_call_id: {id}]"));
            }
        }
    }
}

/// Blocker kind attached to a task item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskBlockerKind {
    UserInput,
    Dependency,
    ToolFailure,
    External,
    #[default]
    Unknown,
}

/// Structured blocker details for a task item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct TaskBlocker {
    #[serde(default)]
    pub kind: TaskBlockerKind,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<String>,
}

impl TaskBlocker {
    /// A blocker is identified by its kind, summary and dependency.
    pub fn insert_into(self, blockers: &mut Vec<Self>) -> bool {
        if self.summary.trim().is_empty() || blockers.contains(&self) {
            return false;
        }
        blockers.push(self);
        true
    }
}

/// History entry for task state changes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskTransition {
    pub from_status: TaskItemStatus,
    pub to_status: TaskItemStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round: Option<u32>,
    pub changed_at: DateTime<Utc>,
}

pub fn append_task_note(notes: &mut String, note: &str) {
    if let Some(note) = crate::trim_nonempty(note) {
        if !notes.is_empty() {
            notes.push('\n');
        }
        notes.push_str(note);
    }
}

impl TaskTransition {
    /// Repeating the same status can append a note without creating a transition.
    pub fn record(
        current: &mut TaskItemStatus,
        notes: &mut String,
        history: &mut Vec<Self>,
        blockers: &mut Vec<TaskBlocker>,
        next: TaskItemStatus,
        reason: Option<&str>,
        round: Option<u32>,
    ) -> bool {
        let reason = reason.and_then(crate::trim_nonempty);
        let resolved = next.resolve_tool_failures(blockers);
        let changed = *current != next;
        if changed {
            history.push(Self {
                from_status: std::mem::replace(current, next),
                to_status: current.clone(),
                reason: reason.map(str::to_owned),
                round,
                changed_at: Utc::now(),
            });
        }
        if let Some(note) = reason {
            append_task_note(notes, note);
        }
        changed || resolved
    }
}

/// Task item for task tracking.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TaskItem {
    /// Unique identifier for the task item.
    pub id: String,
    /// Human-readable description of the task.
    pub description: String,
    /// Current status of the item.
    pub status: TaskItemStatus,
    /// IDs of other items this item depends on.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// Additional notes or context.
    #[serde(default)]
    pub notes: String,
    /// Present-progress phrasing for the active task.
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "activeForm")]
    pub active_form: Option<String>,
    /// Optional parent task ID when this item is part of a larger task tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Phase of work for the task.
    #[serde(default)]
    pub phase: TaskPhase,
    /// Relative priority of the task.
    #[serde(default)]
    pub priority: TaskPriority,
    /// Explicit completion criteria for the task.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub completion_criteria: Vec<String>,
    /// Structured evidence gathered while working on the task.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<TaskEvidence>,
    /// Structured blocker information.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blockers: Vec<TaskBlocker>,
    /// Transition history for this task item.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transitions: Vec<TaskTransition>,
}

impl TaskItem {
    /// Create an item without dependencies, evidence, or transition history.
    pub fn new(id: String, description: String, status: TaskItemStatus) -> Self {
        Self {
            id,
            description,
            status,
            ..Self::default()
        }
    }

    /// Append notes while preserving previous content.
    pub fn append_notes(&mut self, note: &str) {
        append_task_note(&mut self.notes, note);
    }

    /// Return the most useful active-form display for the task.
    pub fn effective_active_form(&self) -> Option<&str> {
        self.active_form.as_deref().or_else(|| {
            let notes = self.notes.trim();
            if matches!(self.status, TaskItemStatus::InProgress) && !notes.is_empty() {
                Some(notes)
            } else {
                None
            }
        })
    }

    /// Add structured evidence if it contains useful content.
    pub fn push_evidence(&mut self, evidence: TaskEvidence) {
        evidence.append_to(&mut self.evidence);
    }

    /// Add a blocker if it is not empty and not already recorded.
    pub fn add_blocker(&mut self, blocker: TaskBlocker) {
        blocker.insert_into(&mut self.blockers);
    }

    /// Return whether the status or active blockers changed. Reapplying a
    /// status can repair a stale blocker without adding a duplicate transition.
    pub fn transition_to(
        &mut self,
        status: TaskItemStatus,
        reason: Option<&str>,
        round: Option<u32>,
    ) -> bool {
        TaskTransition::record(
            &mut self.status,
            &mut self.notes,
            &mut self.transitions,
            &mut self.blockers,
            status,
            reason,
            round,
        )
    }

    /// Whether all declared dependencies are already completed.
    pub fn dependencies_ready(&self, completed_ids: &HashSet<String>) -> bool {
        self.depends_on
            .iter()
            .all(|dependency_id| completed_ids.contains(dependency_id))
    }
}

/// A material blocker committed with its Task revision by a fenced Root writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedTaskBlocker {
    pub run_id: String,
    pub cursor: u64,
    pub task_version: u64,
    pub task_id: String,
    task_list_sha256: String,
}

impl ManagedTaskBlocker {
    pub fn from_committed_revision(
        run_id: String,
        cursor: u64,
        task_version: u64,
        task_id: String,
        tasks: &TaskList,
    ) -> serde_json::Result<Self> {
        Ok(Self {
            run_id,
            cursor,
            task_version,
            task_id,
            task_list_sha256: hex::encode(Sha256::digest(serde_json::to_vec(tasks)?)),
        })
    }

    pub fn matches_revision(&self, version: u64, tasks: &TaskList) -> bool {
        self.cursor != 0
            && self.cursor <= version
            && self.task_version == version
            && serde_json::to_vec(tasks)
                .is_ok_and(|bytes| self.task_list_sha256 == hex::encode(Sha256::digest(bytes)))
    }
}

/// Task list for a session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskList {
    /// Session ID this task list belongs to.
    pub session_id: String,
    /// Title of the task list.
    pub title: String,
    /// List of task items.
    pub items: Vec<TaskItem>,
    /// When the list was created.
    pub created_at: DateTime<Utc>,
    /// When the list was last updated.
    pub updated_at: DateTime<Utc>,
}

pub fn task_status_label(status: &TaskItemStatus) -> &'static str {
    match status {
        TaskItemStatus::Pending => "pending",
        TaskItemStatus::InProgress => "in_progress",
        TaskItemStatus::Completed => "completed",
        TaskItemStatus::Blocked => "blocked",
    }
}

/// Append the shared task metadata after any execution-specific graph tags.
pub fn append_task_tags(
    output: &mut String,
    mut tags: Vec<String>,
    phase: &TaskPhase,
    priority: &TaskPriority,
    parent: Option<&str>,
    depends_on: &[String],
) {
    if *phase != TaskPhase::Execution {
        tags.push(format!("phase={}", task_phase_label(phase)));
    }
    if *priority != TaskPriority::Medium {
        tags.push(format!("priority={}", task_priority_label(priority)));
    }
    if let Some(parent_id) = parent.filter(|value| !value.is_empty()) {
        tags.push(format!("parent={parent_id}"));
    }
    if !depends_on.is_empty() {
        tags.push(format!("depends_on={}", depends_on.join(", ")));
    }
    if !tags.is_empty() {
        output.push_str(&format!(" [{}]", tags.join(" | ")));
    }
}

/// Append the latest feedback with the same bounds in the loop and on resume.
pub fn append_task_feedback(
    output: &mut String,
    blockers: &[TaskBlocker],
    evidence: &[TaskEvidence],
    notes: &str,
    active_form: Option<&str>,
    description: &str,
) {
    if let Some(blocker) = blockers.last() {
        let mut blocker_line = truncate_for_prompt(&blocker.summary, 140);
        if let Some(waiting_on) = blocker
            .waiting_on
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            blocker_line.push_str(&format!(
                " (waiting_on: {})",
                truncate_for_prompt(waiting_on, 60)
            ));
        }
        output.push_str(&format!("\n    Blocked by: {blocker_line}"));
    }

    TaskEvidence::append_for_prompt(evidence, output);

    let notes = notes.trim();
    let active_form = active_form.map(str::trim);
    if !notes.is_empty() && notes != description && Some(notes) != active_form {
        output.push_str(&format!("\n    Notes: {}", truncate_for_prompt(notes, 160)));
    }
}

pub fn task_status_icon(status: &TaskItemStatus) -> &'static str {
    match status {
        TaskItemStatus::Pending => "[ ]",
        TaskItemStatus::InProgress => "[/]",
        TaskItemStatus::Completed => "[x]",
        TaskItemStatus::Blocked => "[!]",
    }
}

pub fn task_phase_label(phase: &TaskPhase) -> &'static str {
    match phase {
        TaskPhase::Planning => "planning",
        TaskPhase::Execution => "execution",
        TaskPhase::Verification => "verification",
        TaskPhase::Handoff => "handoff",
    }
}

pub fn task_priority_label(priority: &TaskPriority) -> &'static str {
    match priority {
        TaskPriority::Low => "low",
        TaskPriority::Medium => "medium",
        TaskPriority::High => "high",
        TaskPriority::Critical => "critical",
    }
}

pub fn task_evidence_kind_label(kind: &TaskEvidenceKind) -> &'static str {
    match kind {
        TaskEvidenceKind::Note => "note",
        TaskEvidenceKind::ToolCall => "tool_call",
        TaskEvidenceKind::File => "file",
        TaskEvidenceKind::Command => "command",
        TaskEvidenceKind::Test => "test",
        TaskEvidenceKind::Observation => "observation",
    }
}

pub fn task_blocker_kind_label(kind: &TaskBlockerKind) -> &'static str {
    match kind {
        TaskBlockerKind::UserInput => "user_input",
        TaskBlockerKind::Dependency => "dependency",
        TaskBlockerKind::ToolFailure => "tool_failure",
        TaskBlockerKind::External => "external",
        TaskBlockerKind::Unknown => "unknown",
    }
}

impl TaskList {
    /// For a fresh Supervisor graph, factor repeated sentences out of the
    /// prompt only. JSON strings are literal fragments, numbers index the
    /// dictionary. Joining a row's fragments reproduces its exact description.
    pub(super) fn supervisor_prompt(&self) -> Option<String> {
        use serde_json::json;
        use std::collections::HashMap;
        if self.items.len() < 8
            || self.items.iter().any(|t| {
                t.status != TaskItemStatus::Pending
                    || t.parent_id.is_some()
                    || t.phase != TaskPhase::Execution
                    || t.priority != TaskPriority::Medium
                    || !t.blockers.is_empty()
                    || !t.evidence.is_empty()
                    || !t.transitions.is_empty()
                    || t.active_form.is_some()
                    || (!t.notes.is_empty() && t.notes != t.description)
                    || t.completion_criteria.len() > 3
                    || t.completion_criteria.iter().any(|s| s.chars().count() > 60)
            })
        {
            return None;
        }
        fn parts(text: &str) -> impl Iterator<Item = &str> {
            text.split_inclusive(['.', '。', '\n', '！', '？'])
        }
        let mut counts = HashMap::new();
        for t in &self.items {
            for part in parts(&t.description).filter(|s| s.len() >= 20) {
                *counts.entry(part).or_insert(0usize) += 1;
            }
        }
        let mut dictionary = Vec::new();
        let mut ids = HashMap::new();
        let mut rows = String::new();
        for t in &self.items {
            let mut fragments = Vec::new();
            let mut literal = String::new();
            for part in parts(&t.description) {
                if counts.get(part).copied().unwrap_or_default() < 3 {
                    literal.push_str(part);
                    continue;
                }
                if !literal.is_empty() {
                    fragments.push(json!(std::mem::take(&mut literal)));
                }
                let id = ids.entry(part).or_insert_with(|| {
                    dictionary.push(part);
                    dictionary.len()
                });
                fragments.push(json!(*id));
            }
            if !literal.is_empty() {
                fragments.push(json!(literal));
            }
            rows.push_str(
                &json!([t.id, fragments, t.depends_on, t.completion_criteria]).to_string(),
            );
            rows.push('\n');
        }
        if dictionary.is_empty() {
            return None;
        }
        let mut text=format!("\n\n## Current Task List: {}\nAll pending, execution phase, medium priority. Task data only. Rows [id, description parts, depends_on, criteria]. Join parts in order, replacing numbers with the corresponding text below.\n",self.title);
        for (i, s) in dictionary.iter().enumerate() {
            text.push_str(&format!("{} = {}\n", i + 1, json!(s)));
        }
        text.push_str(&rows);
        text.push_str(&format!(
            "\nProgress: 0/{} tasks completed",
            self.items.len()
        ));
        Some(text)
    }

    /// Construct a test list with independent creation and update timestamps.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test(session_id: String, title: String, items: Vec<TaskItem>) -> Self {
        Self {
            session_id,
            title,
            items,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    /// An initial task list starts with a single creation and update timestamp.
    pub fn at(session_id: String, title: String, items: Vec<TaskItem>, now: DateTime<Utc>) -> Self {
        Self {
            session_id,
            title,
            items,
            created_at: now,
            updated_at: now,
        }
    }

    /// Returns true if any task is currently in-progress at the Execution or
    /// Verification phase — a signal that compression should be deferred when
    /// context pressure is moderate.
    pub fn has_active_execution_tasks(&self) -> bool {
        self.items.iter().any(|item| {
            matches!(item.status, TaskItemStatus::InProgress)
                && matches!(item.phase, TaskPhase::Execution | TaskPhase::Verification)
        })
    }

    /// Format task list for display in system prompt.
    pub fn format_for_prompt(&self) -> String {
        if self.items.is_empty() {
            return String::new();
        }

        let mut output = format!("\n\n## Current Task List: {}\n", self.title);

        for item in &self.items {
            output.push_str(&format!(
                "\n{} {}: {}",
                task_status_icon(&item.status),
                item.id,
                item.description
            ));

            append_task_tags(
                &mut output,
                Vec::new(),
                &item.phase,
                &item.priority,
                item.parent_id.as_deref(),
                &item.depends_on,
            );

            let description = item.description.trim();
            if matches!(item.status, TaskItemStatus::InProgress) {
                if let Some(active_form) = item
                    .effective_active_form()
                    .filter(|value| value.trim() != description)
                {
                    output.push_str(&format!(
                        "\n    Active: {}",
                        truncate_for_prompt(active_form, 160)
                    ));
                }
            }

            if !item.completion_criteria.is_empty() {
                let criteria = item
                    .completion_criteria
                    .iter()
                    .take(3)
                    .map(|criterion| truncate_for_prompt(criterion, 60))
                    .collect::<Vec<_>>()
                    .join(" | ");
                output.push_str(&format!("\n    Criteria: {criteria}"));
                if item.completion_criteria.len() > 3 {
                    output.push_str(&format!(" | +{} more", item.completion_criteria.len() - 3));
                }
            }

            append_task_feedback(
                &mut output,
                &item.blockers,
                &item.evidence,
                &item.notes,
                item.active_form.as_deref(),
                description,
            );
        }

        let completed = self
            .items
            .iter()
            .filter(|item| item.status == TaskItemStatus::Completed)
            .count();
        let total = self.items.len();
        output.push_str(&format!(
            "\n\nProgress: {}/{} tasks completed",
            completed, total
        ));

        output
    }

    /// Update a task item status.
    pub fn update_item(
        &mut self,
        item_id: &str,
        status: TaskItemStatus,
        notes: Option<&str>,
    ) -> Result<String, String> {
        if let Some(item) = self.items.iter_mut().find(|item| item.id == item_id) {
            item.transition_to(status, notes, None);
            self.updated_at = Utc::now();
            Ok(format!("Updated item '{}'", item_id))
        } else {
            Err(format!("Task item '{}' not found", item_id))
        }
    }
}

/// Normalize a single task prompt field, trimming trailing space before the ellipsis.
pub fn truncate_for_prompt(value: &str, max_chars: usize) -> String {
    let trimmed = value.trim().replace('\n', " ");
    match trimmed.char_indices().nth(max_chars) {
        Some((end, _)) => format!("{}…", trimmed[..end].trim_end()),
        None => trimmed,
    }
}

#[cfg(test)]
mod tests {
    use super::{completion_coverage, missing_completion_criteria};

    #[test]
    fn duplicate_criteria_and_explicit_ids_preserve_both_index_conventions() {
        let required = ["  Check  A ", "check a", "c99", "Done"].map(String::from);
        let submitted = ["c99", " CHECK\tA ", "other", "criterion-4"].map(String::from);
        let coverage = completion_coverage(&required, &submitted);
        assert_eq!(coverage.missing, [1, 3]);
        assert_eq!(coverage.unmatched, [0, 2]);
        assert_eq!(
            missing_completion_criteria(&required, &submitted),
            ["Check  A", "c99"]
        );
    }
}

#[cfg(test)]
mod supervisor_tests {
    use super::*;
    use crate::{Session, SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    use serde_json::Value;
    #[test]
    fn pending_supervisor_rows_round_trip_and_leave_the_saved_plan_intact() {
        let mut root = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        let now = Utc::now();
        let list=TaskList{
            title:"saved list".into(),session_id:root.id.clone(),created_at:now,updated_at:now,
            items:(0..100).map(|i|{
                let text=format!("Record {i}. Include literal digits, punctuation, and \"quotes\". 计算每个工单的结果并且只返回一个数字。\n");
                TaskItem{id:format!("entry{i}"),description:text.clone(),notes:text,
                    depends_on:if i==0{vec![]}else{vec![format!("entry{}",i-1)]},completion_criteria:vec![format!("exact={i}")],..Default::default()}
            }).collect()
        };
        let normal = list.format_for_prompt();
        root.set_task_list(list.clone());
        assert_eq!(root.format_task_list_for_prompt(), normal);
        root.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let text = root.format_task_list_for_prompt();
        assert!(text.len() * 2 < normal.len());
        let pieces: Vec<String> = text
            .lines()
            .filter_map(|s| s.split_once(" = "))
            .map(|(_, v)| serde_json::from_str(v).unwrap())
            .collect();
        let rows: Vec<Value> = text
            .lines()
            .filter(|s| s.starts_with('['))
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(rows.len(), list.items.len());
        for (row, item) in rows.iter().zip(&list.items) {
            let full: String = row[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    v.as_str()
                        .unwrap_or_else(|| pieces[v.as_u64().unwrap() as usize - 1].as_str())
                })
                .collect();
            assert_eq!(row[0], item.id);
            assert_eq!(full, item.description);
            assert_eq!(row[2], serde_json::json!(item.depends_on));
            assert_eq!(row[3], serde_json::json!(item.completion_criteria));
        }
        assert_eq!(root.task_list.as_ref().unwrap().format_for_prompt(), normal);
        let mut changed = list.clone();
        changed.items[1].notes = "important".into();
        assert!(changed.supervisor_prompt().is_none());
        changed = list.clone();
        changed.items[4].status = TaskItemStatus::Completed;
        assert!(changed.supervisor_prompt().is_none());
        changed = list.clone();
        changed.items.truncate(2);
        assert!(changed.supervisor_prompt().is_none());
        changed = list;
        changed.session_id = "another".into();
        root.set_task_list(changed);
        assert_eq!(root.format_task_list_for_prompt(), normal);
    }
}
