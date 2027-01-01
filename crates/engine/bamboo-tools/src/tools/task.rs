use async_trait::async_trait;
use bamboo_agent_core::tools::input_guard::normalize_required_text;
use bamboo_agent_core::{Tool, ToolCtx, ToolError, ToolOutcome};
use bamboo_domain::{task_status_label, TaskEvidence, TaskItem, TaskItemStatus, TaskList};
use bamboo_domain::{trim_nonempty, trim_optional_string};
use bamboo_domain::{TaskPhase, TaskPriority};
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::collections::HashSet;

#[derive(Debug, Deserialize)]
struct TaskArgsRaw {
    replan: Option<replan::Revision>,
    tasks: Option<Vec<TaskWriteItem>>,
    updates: Option<Vec<TaskStatusUpdate>>,
}

mod replan;
enum TaskWrite {
    Revise(replan::Revision),
    Replace(Vec<TaskWriteItem>),
    Update(Vec<TaskStatusUpdate>),
}

fn invalid_task_args(reason: impl std::fmt::Display) -> ToolError {
    let details = json!({"schema": TaskTool::new().parameters_schema()});
    ToolError::InvalidArguments(format!(
        "Invalid Task args: {reason}. Use tasks for full replacement (content required) or updates for status changes (id required, no content). For a replan, set replan.expected_version to the current Task revision.\n{details}"
    ))
}

impl TaskWrite {
    fn parse(args: serde_json::Value) -> Result<Self, ToolError> {
        let args: TaskArgsRaw =
            serde_path_to_error::deserialize(args).map_err(invalid_task_args)?;
        match (args.tasks, args.updates, args.replan) {
            (None, None, Some(edit)) => Ok(Self::Revise(edit)),
            (Some(tasks), None, None) if !tasks.is_empty() => Ok(Self::Replace(tasks)),
            (None, Some(updates), None) if !updates.is_empty() => Ok(Self::Update(updates)),
            (Some(_), None, None) => {
                Err(invalid_task_args("Task requires a non-empty `tasks` array"))
            }
            (None, Some(_), None) => Err(invalid_task_args(
                "Task requires a non-empty `updates` array",
            )),
            (None, None, None) => Err(invalid_task_args(
                "no operation supplied. Send exactly one of `tasks`, `updates`, or `replan`",
            )),
            (tasks, updates, replan) => {
                let mut supplied = Vec::new();
                if let Some(items) = tasks {
                    supplied.push(if items.is_empty() {
                        "`tasks` (empty)"
                    } else {
                        "`tasks`"
                    });
                }
                if let Some(items) = updates {
                    supplied.push(if items.is_empty() {
                        "`updates` (empty)"
                    } else {
                        "`updates`"
                    });
                }
                if replan.is_some() {
                    supplied.push("`replan`");
                }
                Err(invalid_task_args(format!(
                    "received {}. Send exactly one operation and omit the other fields, including empty arrays",
                    supplied.join(", ")
                )))
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskStatusUpdate {
    id: String,
    status: TaskItemStatus,
    #[serde(default, rename = "criteriaMet", alias = "criteria_met")]
    criteria_met: Vec<String>,
    evidence: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct TaskWriteItem {
    #[serde(default)]
    id: Option<String>,
    #[serde(default, rename = "taskId")]
    task_id: Option<String>,
    content: String,
    status: String,
    #[serde(rename = "activeForm")]
    active_form: Option<String>,
    #[serde(default, alias = "dependsOn")]
    depends_on: Vec<String>,
    #[serde(default, alias = "parentId")]
    parent_id: Option<String>,
    #[serde(default)]
    phase: Option<TaskPhase>,
    #[serde(default)]
    priority: Option<TaskPriority>,
    #[serde(default, rename = "completionCriteria", alias = "completion_criteria")]
    completion_criteria: Vec<String>,
    #[serde(default, rename = "criteriaMet", alias = "criteria_met")]
    criteria_met: Vec<String>,
}

fn normalize_string_list(values: Vec<String>) -> Vec<String> {
    let mut deduped = HashSet::new();
    let mut normalized = Vec::new();
    for value in values {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            continue;
        }
        if deduped.insert(trimmed.to_string()) {
            normalized.push(trimmed.to_string());
        }
    }
    normalized
}

fn requested_task_id(
    index: usize,
    task: &TaskWriteItem,
) -> Result<Option<(&'static str, &str)>, ToolError> {
    let id = task.id.as_deref().and_then(trim_nonempty);
    let alias = task.task_id.as_deref().and_then(trim_nonempty);
    match (id, alias) {
        (Some(id), Some(alias)) if id != alias => Err(ToolError::InvalidArguments(format!(
            "Conflicting task identifiers at tasks[{index}].id and tasks[{index}].taskId ('{id}' and '{alias}')"
        ))),
        (Some(id), _) => Ok(Some(("id", id))),
        (None, Some(alias)) => Ok(Some(("taskId", alias))),
        (None, None) => Ok(None),
    }
}

fn criterion_ids(required: &[String]) -> Vec<String> {
    (1..=required.len())
        .map(|index| format!("c{index}"))
        .collect()
}

struct CompletionGap {
    expected: Vec<String>,
    missing: Vec<usize>,
    unmatched: Vec<usize>,
}

impl CompletionGap {
    fn diagnostic(&self) -> serde_json::Value {
        let missing: Vec<_> = self
            .missing
            .iter()
            .map(|index| format!("c{index}"))
            .collect();
        json!({
            "expected": self.expected,
            "criterionIds": criterion_ids(&self.expected),
            "missing": missing,
            "unmatchedIndices": self.unmatched,
        })
    }
}

fn completion_gap(required: &[String], submitted: &[String]) -> Option<CompletionGap> {
    let coverage = bamboo_domain::task::completion_coverage(required, submitted);
    (!coverage.missing.is_empty()).then(|| CompletionGap {
        expected: required.to_vec(),
        missing: coverage.missing,
        unmatched: coverage.unmatched,
    })
}

fn update_task_statuses(
    updates: Vec<TaskStatusUpdate>,
    existing: Option<&TaskList>,
) -> Result<TaskList, ToolError> {
    let mut list = existing
        .ok_or_else(|| {
            ToolError::invalid_arguments("Create a Task list before updating its steps")
        })?
        .clone();
    let mut updated_ids = HashSet::new();
    for (index, update) in updates.into_iter().enumerate() {
        let id = normalize_required_text(Some(update.id), &format!("updates[{index}].id"))?;
        let mut matching = list.items.iter_mut().filter(|item| item.id == id);
        let item = matching.next().ok_or_else(|| {
            ToolError::InvalidArguments(format!(
                "Unknown Task step ID '{id}' at updates[{index}].id"
            ))
        })?;
        if matching.next().is_some() || !updated_ids.insert(id.clone()) {
            return Err(ToolError::InvalidArguments(format!(
                "Task status update requires a unique step ID at updates[{index}].id (got '{id}')"
            )));
        }
        if item.status != update.status && update.status == TaskItemStatus::Completed {
            if let Some(gap) = completion_gap(&item.completion_criteria, &update.criteria_met) {
                let details = gap.diagnostic();
                return Err(ToolError::InvalidArguments(format!(
                    "Task step '{id}' is {}. Include missing completion criteria by ID in updates[{index}].criteriaMet. unmatchedIndices are zero-based positions in criteriaMet. Put proof in evidence.\n{details}",
                    task_status_label(&item.status),
                )));
            }
        }
        item.transition_to(update.status, None, None);
        if let Some(summary) = trim_optional_string(update.evidence) {
            let note = TaskEvidence {
                summary,
                ..Default::default()
            };
            if !item.evidence.contains(&note) {
                item.push_evidence(note);
            }
        }
    }
    list.updated_at = chrono::Utc::now();
    Ok(list)
}

fn parse_numeric_task_id(value: &str) -> Option<u64> {
    value
        .strip_prefix("task_")
        .and_then(|suffix| suffix.parse::<u64>().ok())
}

fn next_generated_task_id(next_counter: &mut u64, assigned_ids: &mut HashSet<String>) -> String {
    loop {
        *next_counter = next_counter.checked_add(1).unwrap_or(1);
        let candidate = format!("task_{}", *next_counter);
        if assigned_ids.insert(candidate.clone()) {
            return candidate;
        }
    }
}

/// Resolve identities across the whole replacement before carrying over any history.
fn replacement_task_ids(
    tasks: &[TaskWriteItem],
    existing: &[TaskItem],
) -> Result<Vec<String>, ToolError> {
    let mut reserved = HashSet::new();
    let mut ids = Vec::with_capacity(tasks.len());
    for (index, task) in tasks.iter().enumerate() {
        let Some((field, requested)) = requested_task_id(index, task)? else {
            ids.push(None);
            continue;
        };
        if !reserved.insert(requested.to_owned()) {
            return Err(ToolError::InvalidArguments(format!(
                "Duplicate task id '{requested}' at tasks[{index}].{field}"
            )));
        }
        ids.push(Some(requested.to_owned()));
    }

    // A later retained row has a stronger claim than an earlier positional rename.
    for (task, id) in tasks.iter().zip(&mut ids) {
        if id.is_some() {
            continue;
        }
        let description = task.content.trim();
        if let Some(old) = existing
            .iter()
            .find(|old| old.description == description && !reserved.contains(&old.id))
        {
            reserved.insert(old.id.clone());
            *id = Some(old.id.clone());
        }
    }

    // Position alone can identify an unstarted step, never its execution history.
    if tasks.len() == existing.len() {
        for (old, id) in existing.iter().zip(&mut ids) {
            if id.is_none()
                && old.status == TaskItemStatus::Pending
                && old.evidence.is_empty()
                && old.blockers.is_empty()
                && old.transitions.is_empty()
                && reserved.insert(old.id.clone())
            {
                *id = Some(old.id.clone());
            }
        }
    }
    if ids.iter().any(Option::is_none) && existing.iter().any(|old| !reserved.contains(&old.id)) {
        return Err(ToolError::invalid_arguments(
            "Ambiguous task ID assignment during full-list rewrite. Use the existing `id`/`taskId` for a retained or renamed step and a fresh ID for a new step.",
        ));
    }
    let mut counter = existing
        .iter()
        .filter_map(|old| parse_numeric_task_id(&old.id))
        .max()
        .unwrap_or(0);
    Ok(ids
        .into_iter()
        .map(|id| id.unwrap_or_else(|| next_generated_task_id(&mut counter, &mut reserved)))
        .collect())
}

fn check_replacement_outcomes(
    existing: &[TaskItem],
    replacement: &[TaskItem],
) -> Result<(), ToolError> {
    for (index, old) in existing.iter().enumerate() {
        if old.status == TaskItemStatus::Completed || old.completion_criteria.is_empty() {
            continue;
        }
        let step = index + 1;
        let Some((row, item)) = replacement
            .iter()
            .enumerate()
            .find(|(_, item)| item.id == old.id)
        else {
            return Err(invalid_task_args(format!(
                "restore step {step} from the current plan in tasks with its original ID, content and completionCriteria"
            )));
        };
        if item.description != old.description {
            return Err(invalid_task_args(format!(
                "tasks[{row}].content must match step {step} in the current plan. To change the method for a pending or blocked step, use replan.changes[].approach"
            )));
        }
        if let Some(missing) = old
            .completion_criteria
            .iter()
            .position(|criterion| !item.completion_criteria.contains(criterion))
        {
            return Err(invalid_task_args(format!(
                "tasks[{row}].completionCriteria must include the original text of criterion {} from step {step} in the current plan",
                missing + 1
            )));
        }
    }
    Ok(())
}

pub struct TaskTool;

/// Completion diagnostics for the current write only. Never stored on the plan.
#[derive(Default)]
pub struct TaskCompletionFeedback {
    gaps: HashMap<String, CompletionGap>,
}

impl TaskCompletionFeedback {
    /// Describe the saved plan, after step IDs and criteria have been normalized.
    pub fn receipt(&self, list: &TaskList) -> Option<serde_json::Value> {
        let steps: Vec<_> = list
            .items
            .iter()
            .filter(|item| !item.completion_criteria.is_empty())
            .map(|item| {
                let mut step = json!({
                    "id": item.id,
                    "status": task_status_label(&item.status),
                    "completionCriteria": item.completion_criteria,
                    "criterionIds": criterion_ids(&item.completion_criteria),
                });
                // A save can adopt a newer revision. Never attach a stale rejection to it.
                if let Some(gap) = self.gaps.get(&item.id).filter(|gap| {
                    item.status == TaskItemStatus::InProgress
                        && item.completion_criteria == gap.expected
                }) {
                    step["completionGap"] = gap.diagnostic();
                }
                step
            })
            .collect();
        (!steps.is_empty()).then(|| json!({"steps":steps}))
    }
}

impl TaskTool {
    pub fn new() -> Self {
        Self
    }

    pub fn task_list_from_args(
        args: &serde_json::Value,
        session_id: &str,
    ) -> Result<TaskList, ToolError> {
        Self::task_list_from_args_with_existing(args, session_id, None, None)
    }

    pub fn task_list_from_args_with_existing(
        args: &serde_json::Value,
        session_id: &str,
        existing: Option<&TaskList>,
        default_phase: Option<TaskPhase>,
    ) -> Result<TaskList, ToolError> {
        Self::task_list_with_feedback(args, session_id, existing, default_phase)
            .map(|(list, _)| list)
    }

    /// Normalize a session plan and retain any rejected completion claims for the caller.
    pub fn task_list_with_feedback(
        args: &serde_json::Value,
        session_id: &str,
        existing: Option<&TaskList>,
        default_phase: Option<TaskPhase>,
    ) -> Result<(TaskList, TaskCompletionFeedback), ToolError> {
        let mut feedback = TaskCompletionFeedback::default();
        let list = Self::parse_task_list(
            args,
            session_id,
            existing,
            default_phase,
            Some(&mut feedback),
        )?;
        Ok((list, feedback))
    }

    /// Normalize a private Work plan while preserving each Worker-reported status.
    pub fn task_list_from_work_args(
        args: &serde_json::Value,
        session_id: &str,
        existing: Option<&TaskList>,
    ) -> Result<TaskList, ToolError> {
        ToolError::invalid_if(
            args["updates"].is_array(),
            "Private Work plans require the full `tasks` list",
        )?;
        Self::parse_task_list(args, session_id, existing, None, None)
    }

    fn parse_task_list(
        args: &serde_json::Value,
        session_id: &str,
        existing: Option<&TaskList>,
        default_phase: Option<TaskPhase>,
        mut feedback: Option<&mut TaskCompletionFeedback>,
    ) -> Result<TaskList, ToolError> {
        let items_source = match TaskWrite::parse(args.clone())? {
            TaskWrite::Revise(edit) if feedback.is_some() => return edit.apply(existing),
            TaskWrite::Revise(_) => {
                return Err(invalid_task_args(
                    "Private Work plans require the full tasks list",
                ))
            }
            TaskWrite::Replace(items) => items,
            TaskWrite::Update(updates) => {
                return update_task_statuses(updates, existing);
            }
        };
        let existing_items = existing
            .map(|plan| plan.items.as_slice())
            .unwrap_or_default();
        let ids = replacement_task_ids(&items_source, existing_items)?;
        let mut items = Vec::with_capacity(items_source.len());
        for (index, (task, task_id)) in items_source.into_iter().zip(ids).enumerate() {
            let description =
                normalize_required_text(Some(task.content), &format!("tasks[{index}].content"))?;
            let status = match task.status.as_str() {
                "pending" => TaskItemStatus::Pending,
                "in_progress" => TaskItemStatus::InProgress,
                "completed" => TaskItemStatus::Completed,
                "blocked" => TaskItemStatus::Blocked,
                _ => {
                    return Err(ToolError::InvalidArguments(format!(
                        "Invalid task status '{}' at tasks[{index}].status (expected pending/in_progress/completed/blocked)",
                        task.status
                    )))
                }
            };

            let active_form = trim_optional_string(task.active_form);
            let existing_item = existing_items
                .iter()
                .find(|item| item.id == task_id)
                .cloned();
            let notes = active_form
                .clone()
                .or_else(|| {
                    existing_item
                        .as_ref()
                        .filter(|old| {
                            old.description == description
                                || (old.notes != old.description
                                    && old.active_form.as_deref() != Some(old.notes.as_str()))
                        })
                        .and_then(|item| bamboo_domain::trim_nonempty_owned(&item.notes))
                })
                .unwrap_or_else(|| description.clone());
            let mut depends_on = normalize_string_list(task.depends_on);
            if feedback.is_some()
                && (depends_on.contains(&task_id)
                    || task.parent_id.as_deref().map(str::trim) == Some(task_id.as_str()))
            {
                return Err(invalid_task_args(
                    "a Task cannot be its own parent or prerequisite",
                ));
            }
            depends_on.retain(|dependency_id| dependency_id != &task_id);
            let mut completion_criteria = normalize_string_list(task.completion_criteria);
            completion_criteria.retain(|criterion| !criterion.is_empty());
            let mut parent_id = trim_optional_string(task.parent_id);
            if parent_id.as_deref() == Some(task_id.as_str()) {
                parent_id = None;
            }

            let mut effective_status = status;
            let mut gate_note: Option<String> = None;
            if let Some(report) = feedback
                .as_deref_mut()
                .filter(|_| effective_status == TaskItemStatus::Completed)
            {
                if let Some(gap) = completion_gap(&completion_criteria, &task.criteria_met) {
                    effective_status = TaskItemStatus::InProgress;
                    let missing: Vec<_> = gap
                        .missing
                        .iter()
                        .map(|index| &completion_criteria[index - 1])
                        .collect();
                    gate_note = Some(format!(
                        "Completion criteria not fully met. Keeping task in_progress. Missing: {}",
                        json!(missing)
                    ));
                    report.gaps.insert(task_id.clone(), gap);
                }
            }

            let mut item = existing_item.unwrap_or_default();
            item.id = task_id;
            item.description = description.clone();
            item.transition_to(effective_status, gate_note.as_deref(), None);
            item.depends_on = depends_on;
            item.notes = if let Some(gate_note) = gate_note {
                if notes.trim().is_empty() {
                    gate_note
                } else {
                    format!("{notes}\n{gate_note}")
                }
            } else {
                notes
            };
            item.active_form = active_form;
            item.parent_id = parent_id;
            item.phase = task
                .phase
                .unwrap_or_else(|| default_phase.as_ref().cloned().unwrap_or_default());
            item.priority = task.priority.unwrap_or_default();
            item.completion_criteria = completion_criteria;

            items.push(item);
        }

        // A full rewrite is still supported for ordinary plans. It must
        // not erase acceptance criteria on unfinished tasks, even before
        // those tasks acquire a Host observer.
        if feedback.is_some() {
            check_replacement_outcomes(existing_items, &items)?;
        }
        Ok(TaskList {
            session_id: session_id.to_string(),
            title: "Task List".to_string(),
            items,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        })
    }
}

impl Default for TaskTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for TaskTool {
    bamboo_agent_core::static_tool_metadata!(
        "Task",
        concat!(
            "Use one of tasks, updates or replan. ",
            "Replan adds steps with content or edits pending/blocked steps. ",
            "Preserve outcomes, criteria and active/completed work. ",
            "Reusable workflows are optional. ",
            "Group via parentId. Keep dependsOn acyclic. ",
            "If requested or worth the overhead, delegate when allowed before reading assigned inputs. ",
            "Start only ready steps, one local step in_progress. ",
            "Completion needs all verified criteriaMet. ",
            "Host observations verify delivery.",
        ),
    );

    fn parameters_schema(&self) -> serde_json::Value {
        let criteria_met = json!({
            "type": "array",
            "description": "Verified criteria IDs (c1, c2, …) or exact text.",
            "items": { "type": "string" }
        });
        json!({
            "type": "object",
            "properties": {
                "replan": {
                    "type":"object","additionalProperties":false,"required":["expected_version","reason","changes"],
                    "properties":{"expected_version":{"type":"integer","minimum":0,"description":"Copy the current Task revision."},"reason":{"type":"string","maxLength":512},
                    "changes":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","additionalProperties":false,
                    "properties":{"id":{"type":"string"},"content":{"type":"string"},"phase":{"type":"string","enum":["planning","execution","verification","handoff"]},
                    "priority":{"type":"string","enum":["low","medium","high","critical"]},"completionCriteria":{"type":"array","items":{"type":"string"}},
                    "parentId":{"type":"string","description":"Group ID or empty string to detach."},
                    "approach":{"type":"string","maxLength":512,"description":"Method only. Preserve content and criteria."},
                    "activeForm":{"type":"string","maxLength":512,"description":"Legacy alias for approach. Use only one."},
                    "dependsOn":{"type":"array","maxItems":64,"items":{"type":"string"}}},"required":["id"]}}}
                },
                "tasks": {
                    "type": "array",
                    "minItems": 1,
                    "description": "Replace all. Keep unfinished steps with criteria intact. Reuse IDs for renames, fresh IDs for additions.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "id": { "type": "string" },
                            "taskId": { "type": "string" },
                            "content": { "type": "string", "minLength": 1 },
                            "status": {
                                "type": "string",
                                "enum": ["pending", "in_progress", "completed", "blocked"]
                            },
                            "activeForm": { "type": "string" },
                            "dependsOn": {
                                "type": "array",
                                "items": { "type": "string" }
                            },
                            "parentId": { "type": "string" },
                            "phase": {
                                "type": "string",
                                "enum": ["planning", "execution", "verification", "handoff"]
                            },
                            "priority": {
                                "type": "string",
                                "enum": ["low", "medium", "high", "critical"]
                            },
                            "completionCriteria": {
                                "type": "array",
                                "items": { "type": "string" }
                            },
                            "criteriaMet": criteria_met
                        },
                        "required": ["content", "status"],
                        "additionalProperties": false
                    }
                },
                "updates": {
                    "type": "array",
                    "minItems": 1,
                    "description": "Change status by stable ID. Omitted steps stay unchanged.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "id": { "type": "string", "minLength": 1 },
                            "status": {
                                "type": "string",
                                "enum": ["pending", "in_progress", "completed", "blocked"]
                            },
                            "criteriaMet": criteria_met,
                            "evidence": {"type":"string", "description":"Proof note alone cannot satisfy criteria."}
                        },
                        "required": ["id", "status"],
                        "additionalProperties": false
                    }
                }
            },
            "additionalProperties": false
        })
    }

    async fn invoke(
        &self,
        args: serde_json::Value,
        _ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        let result = match TaskWrite::parse(args)? {
            TaskWrite::Revise(_) => "Revision requires a current Task plan".into(),
            TaskWrite::Replace(items) => format!("Task list updated with {} items", items.len()),
            TaskWrite::Update(items) => format!("Validated {} Task status updates", items.len()),
        };
        Ok(ToolOutcome::text_with_display(true, result, "Default"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn task_operation_feedback_distinguishes_missing_and_conflicting_inputs() {
        let task = TaskTool::new();
        let error = |args| async {
            let Err(ToolError::InvalidArguments(message)) =
                task.invoke(args, ToolCtx::none("choose")).await
            else {
                panic!("expected invalid Task arguments");
            };
            message.lines().next().unwrap().to_owned()
        };
        let missing = error(json!({})).await;
        assert!(missing.contains("no operation supplied"), "{missing}");
        assert_eq!(missing, error(json!({"updates":null})).await);

        let tasks = json!([{"content":"Check output","status":"pending"}]);
        let updates = json!([{"id":"step1","status":"pending"}]);
        let replan = json!({"expected_version":1,"reason":"Change method",
            "changes":[{"id":"step1","approach":"Inspect output"}]});
        for (args, fields) in [
            (
                json!({"tasks":[],"updates":updates}),
                "`tasks` (empty), `updates`",
            ),
            (
                json!({"tasks":tasks,"updates":[]}),
                "`tasks`, `updates` (empty)",
            ),
            (
                json!({"replan":replan,"updates":updates}),
                "`updates`, `replan`",
            ),
            (json!({"replan":replan,"tasks":tasks}), "`tasks`, `replan`"),
            (
                json!({"tasks":tasks,"updates":updates,"replan":replan}),
                "`tasks`, `updates`, `replan`",
            ),
        ] {
            let message = error(args).await;
            assert!(
                message.contains(&format!("received {fields}.")),
                "{message}"
            );
            assert!(
                message.contains("exactly one") && message.contains("omit"),
                "{message}"
            );
        }
        for corrected in [
            json!({"updates":updates}),
            json!({"tasks":tasks, "updates":null}),
            json!({"replan":replan}),
        ] {
            task.invoke(corrected, ToolCtx::none("retry"))
                .await
                .unwrap();
        }
    }

    #[test]
    fn parallel_input_ownership_is_visible_before_the_first_plan_update() {
        let tool = TaskTool::new();
        let description = tool.description();
        assert!(description.contains("before reading"));
        assert!(description.contains("worth the overhead"));
        assert!(description.contains("when allowed"));
        assert!(description.contains("verified criteriaMet"));
    }

    #[tokio::test]
    async fn task_execute_accepts_tasks_payload() {
        let tool = TaskTool::new();
        let out = tool
            .invoke(
                json!({
                    "tasks": [
                        {
                            "content": "Summarize parser entrypoints",
                            "status": "in_progress",
                            "activeForm": "Summarizing parser entrypoints"
                        }
                    ]
                }),
                ToolCtx::none("t"),
            )
            .await
            .expect("Task should validate payload");
        let ToolOutcome::Completed(result) = out else {
            panic!("expected Completed")
        };

        assert!(result.success);
        assert!(result.result.contains("1 items"));
    }

    #[tokio::test]
    async fn task_argument_path_locates_the_misplaced_revision_and_accepts_the_correction() {
        let tool = TaskTool::new();
        let mut args = json!({"replan":{"reason":"change approach","changes":[
            {"id":"a","approach":"measure"},
            {"id":"b","expected_version":2,"approach":"verify"}
        ]}});
        let err = tool
            .invoke(args.clone(), ToolCtx::none("t"))
            .await
            .expect_err("a revision belongs on the plan");
        let message = err.to_string();
        let reason = message.lines().next().unwrap();
        assert!(
            reason.contains("replan.changes[1].expected_version"),
            "{reason}"
        );
        assert!(reason.contains("unknown field"), "{reason}");
        assert!(reason.contains("replan.expected_version"), "{reason}");
        assert_eq!(diagnostic(err)["schema"], tool.parameters_schema());

        let revision = args["replan"]["changes"][1]
            .as_object_mut()
            .unwrap()
            .remove("expected_version")
            .unwrap();
        args["replan"]["expected_version"] = revision;
        tool.invoke(args, ToolCtx::none("t")).await.unwrap();
    }

    #[test]
    fn task_argument_path_identifies_nested_elements_and_missing_field_containers() {
        for (args, path) in [
            (
                json!({"tasks":[{"content":"test","status":"pending","dependsOn":["a",2]}]}),
                "tasks[0].dependsOn[1]",
            ),
            (
                json!({"updates":[{"id":"a","status":"pending"},{"id":"b","status":42}]}),
                "updates[1].status",
            ),
            (json!({"updates":[{"status":"pending"}]}), "updates[0]"),
        ] {
            let err = TaskTool::task_list_from_args(&args, "session").unwrap_err();
            let message = err.to_string();
            let reason = message.lines().next().unwrap();
            assert!(reason.contains(path), "{reason}");
        }
    }

    #[tokio::test]
    async fn task_execute_rejects_empty_payload() {
        let tool = TaskTool::new();
        let err = tool
            .invoke(json!({}), ToolCtx::none("t"))
            .await
            .expect_err("Task should reject empty payload");

        assert!(matches!(err, ToolError::InvalidArguments(msg) if msg.contains("tasks")));
    }

    #[tokio::test]
    async fn task_execute_rejects_legacy_todos_field() {
        let tool = TaskTool::new();
        let err = tool
            .invoke(
                json!({
                    "todos": [
                        {
                            "content": "Legacy path",
                            "status": "pending"
                        }
                    ]
                }),
                ToolCtx::none("t"),
            )
            .await
            .expect_err("Task should reject legacy todos field");

        assert!(
            matches!(err, ToolError::InvalidArguments(msg) if msg.contains("Invalid Task args"))
        );
    }

    fn diagnostic(error: ToolError) -> serde_json::Value {
        let message = error.to_string();
        serde_json::from_str(message.lines().last().unwrap())
            .unwrap_or_else(|_| panic!("{message}"))
    }

    #[test]
    fn task_replacement_errors_identify_the_input_row_and_field() {
        let replace = |second| {
            TaskTool::task_list_from_args(
                &json!({"tasks":[{"id":"a","content":"First","status":"pending"}, second]}),
                "session",
            )
        };
        let valid = json!({"taskId":"b","content":"Second","status":"pending"});
        for (key, value, path) in [
            ("content", "  ", "tasks[1].content"),
            ("status", "done", "tasks[1].status"),
            ("taskId", " a ", "tasks[1].taskId"),
            ("id", "c", "tasks[1].id"),
        ] {
            let mut invalid = valid.clone();
            invalid[key] = json!(value);
            let message = replace(invalid).unwrap_err().to_string();
            assert!(message.contains(path), "{message}");
        }
        assert_eq!(replace(valid).unwrap().items[1].id, "b");
    }

    #[test]
    fn task_update_errors_distinguish_the_row_from_criterion_positions() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"a","content":"First","status":"pending"},
                {"id":"b","content":"Second","status":"pending","completionCriteria":["tests"]}
            ]}),
            "session",
        )
        .unwrap();
        let apply = |id: &str, criterion: &str| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"updates":[
                    {"id":"a","status":"in_progress"},
                    {"id":id,"status":"completed","criteriaMet":[criterion]}
                ]}),
                "session",
                Some(&plan),
                None,
            )
        };
        for id in [" ", "missing", " a "] {
            let message = apply(id, "c1").unwrap_err().to_string();
            assert!(message.contains("updates[1].id"), "{message}");
        }
        let error = apply("b", "c2").unwrap_err();
        assert!(
            error.to_string().contains("updates[1].criteriaMet"),
            "{error}"
        );
        assert_eq!(diagnostic(error)["unmatchedIndices"], json!([0]));
        assert_eq!(plan.items[0].status, TaskItemStatus::Pending);
        let updated = apply("b", "c1").unwrap();
        assert_eq!(updated.items[0].status, TaskItemStatus::InProgress);
        assert_eq!(updated.items[1].status, TaskItemStatus::Completed);
    }

    #[test]
    fn task_criteria_report_unmatched_input_positions_without_splitting_prose() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[{
                "id":"step", "content":"检查", "status":"in_progress",
                "completionCriteria":["说明 | 已完成", "issue 已创建并回填链接"]
            }]}),
            "session",
        )
        .unwrap();
        let update = |met| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"updates":[{"id":"step","status":"completed","criteriaMet":met}]}),
                "session",
                Some(&plan),
                None,
            )
        };
        let error = diagnostic(
            update(json!(["c1", "issue 已创建并回填链接：3907/3908", "c9"])).unwrap_err(),
        );
        assert_eq!(
            error["expected"],
            json!(["说明 | 已完成", "issue 已创建并回填链接"])
        );
        assert_eq!(error["unmatchedIndices"], json!([1, 2]));
        assert_eq!(error["missing"], json!(["c2"]));
        assert_eq!(error["criterionIds"], json!(["c1", "c2"]));
        assert_eq!(plan.items[0].status, TaskItemStatus::InProgress);
        let omitted = diagnostic(update(json!([])).unwrap_err());
        assert_eq!(omitted["missing"], json!(["c1", "c2"]));
        assert_eq!(omitted["unmatchedIndices"], json!([]));
        for met in [
            error["criterionIds"].clone(),
            json!(["criterion-2", "说明 | 已完成"]),
        ] {
            assert_eq!(
                update(met).unwrap().items[0].status,
                TaskItemStatus::Completed
            );
        }
    }

    #[test]
    fn task_evidence_is_idempotent_and_cannot_replace_a_criterion() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[{
                "id":"t", "content":"Verify", "status":"pending", "completionCriteria":["tests"]
            }]}),
            "session",
        )
        .unwrap();
        let apply = |list: &TaskList, met| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"updates":[{"id":"t","status":"completed","criteriaMet":met,"evidence":"  CI #42  "}]}),
                "session",
                Some(list),
                None,
            )
        };
        assert!(apply(&plan, json!([])).is_err());
        assert!(plan.items[0].evidence.is_empty());
        let done = apply(&plan, json!(["c1"])).unwrap();
        let retried = apply(&done, json!(["c1"])).unwrap();
        assert_eq!(retried.items[0].evidence.len(), 1);
        assert_eq!(retried.items[0].evidence[0].summary, "CI #42");
    }

    #[test]
    fn task_criteria_argument_errors_return_the_published_schema() {
        let schema = TaskTool::new().parameters_schema();
        for args in [
            json!({"updates":[{"id":"t1","content":"proof","status":"completed"}]}),
            json!({"updates":[{"status":"pending"}]}),
            json!({"tasks":[{"status":"pending"}]}),
            json!({"tasks":[{"content":"test","status":"pending","unknown":true}]}),
        ] {
            let err = TaskTool::task_list_from_args(&args, "session").unwrap_err();
            let details = diagnostic(err);
            assert_eq!(details["schema"], schema);
        }
        for field in ["updates", "tasks"] {
            assert!(
                schema["properties"][field]["items"]["properties"]["criteriaMet"]["description"]
                    .as_str()
                    .unwrap()
                    .contains("c1")
            );
        }
    }

    #[test]
    fn task_status_updates_require_known_unique_ids_and_completion_evidence() {
        let plan = TaskTool::task_list_from_args(
            &json!({
                "tasks": [{
                    "id": "step1", "content": "Verify output", "status": "in_progress",
                    "completionCriteria": ["Verified output"]
                }]
            }),
            "session",
        )
        .unwrap();
        for (args, expected_error) in [
            (json!({ "updates": [] }), "non-empty"),
            (
                json!({ "tasks": [], "updates": [{"id":"step1","status":"blocked"}] }),
                "exactly one",
            ),
            (
                json!({ "updates": [{"id":"unknown","status":"blocked"}] }),
                "Unknown Task step ID",
            ),
            (
                json!({ "updates": [
                    {"id":"step1","status":"blocked"}, {"id":" step1 ","status":"pending"}
                ] }),
                "unique step ID",
            ),
            (
                json!({ "updates": [{"id":"step1","status":"completed"}] }),
                "Verified output",
            ),
        ] {
            let error =
                TaskTool::task_list_from_args_with_existing(&args, "session", Some(&plan), None)
                    .unwrap_err();
            assert!(error.to_string().contains(expected_error), "{error}");
        }
        assert_eq!(plan.items[0].status, TaskItemStatus::InProgress);
        let status_update = json!({ "updates": [{"id":"step1","status":"blocked"}] });
        assert!(
            TaskTool::task_list_from_work_args(&status_update, "session", Some(&plan))
                .unwrap_err()
                .to_string()
                .contains("Private Work plans require the full")
        );
        assert!(TaskTool::task_list_from_args(&status_update, "session",)
            .unwrap_err()
            .to_string()
            .contains("Create a Task list"));
    }

    #[test]
    fn replacement_outcome_guidance_explains_which_steps_to_keep() {
        let schema = TaskTool::new().parameters_schema();
        let guidance = schema["properties"]["tasks"]["description"]
            .as_str()
            .unwrap();
        assert!(guidance.contains("unfinished steps with criteria"));
        assert!(guidance.contains("Reuse IDs"));
        assert!(guidance.contains("fresh IDs"));
    }

    #[test]
    fn replacement_outcome_errors_distinguish_current_steps_from_submitted_rows() {
        let first = json!({"id":"a","content":"Draft","status":"pending"});
        let second = json!({"id":"b","content":"Verify","status":"blocked",
            "completionCriteria":["check totals","check dates"]});
        let done = json!({"id":"c","content":"Prepare","status":"completed",
            "completionCriteria":["ready"],"criteriaMet":["ready"]});
        let plan =
            TaskTool::task_list_from_args(&json!({"tasks":[done, first, second]}), "session")
                .unwrap();
        assert_eq!(plan.items[0].status, TaskItemStatus::Completed);
        let apply = |tasks| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"tasks":tasks}),
                "session",
                Some(&plan),
                None,
            )
        };
        let mut renamed = second.clone();
        renamed["content"] = json!("Recheck");
        let mut reduced = second.clone();
        reduced["completionCriteria"] = json!(["check totals"]);
        for (tasks, field, hint) in [
            (json!([first]), "tasks", "original ID"),
            (json!([renamed, first]), "tasks[0].content", "approach"),
            (
                json!([reduced, first]),
                "tasks[0].completionCriteria",
                "criterion 2",
            ),
        ] {
            let error = apply(tasks).unwrap_err();
            let message = error.to_string();
            let reason = message.lines().next().unwrap();
            for expected in ["step 3", field, hint] {
                assert!(reason.contains(expected), "{reason}");
            }
            assert_eq!(
                diagnostic(error)["schema"],
                TaskTool::new().parameters_schema()
            );
        }
        let mut corrected = second.clone();
        corrected["completionCriteria"] = json!(["check dates", "check totals", "check sources"]);
        // The completed step and the step without criteria may still be omitted.
        let updated = apply(json!([corrected])).unwrap();
        assert_eq!(updated.items[0].id, "b");
        assert_eq!(updated.items[0].completion_criteria.len(), 3);
    }

    #[test]
    fn ordinary_replacements_preserve_outstanding_criteria_and_reject_self_links() {
        let mut item = json!({"id":"prep","content":"prepare","status":"pending","completionCriteria":["owner sign-off"]});
        let plan = TaskTool::task_list_from_args(&json!({"tasks":[item.clone()]}), "s").unwrap();
        let apply = |step: serde_json::Value| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"tasks":[step]}),
                "s",
                Some(&plan),
                None,
            )
        };
        let mut cycle = item.clone();
        cycle["parentId"] = json!("prep");
        assert!(apply(cycle).is_err());
        let mut dependency = item.clone();
        dependency["dependsOn"] = json!(["prep"]);
        assert!(apply(dependency).is_err());
        item["completionCriteria"] = json!(["owner sign-off", "check totals"]);
        assert!(apply(item.clone()).is_ok());
        item["completionCriteria"] = json!([]);
        assert!(apply(item).is_err());
    }

    #[test]
    fn task_list_from_args_supports_blocked_status() {
        let list = TaskTool::task_list_from_args(
            &json!({
                "tasks": [
                    {
                        "content": "Waiting on API token",
                        "status": "blocked",
                        "activeForm": "Blocked by missing API token"
                    }
                ]
            }),
            "session_1",
        )
        .expect("blocked status should be accepted");

        assert_eq!(list.session_id, "session_1");
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].status, TaskItemStatus::Blocked);
    }

    #[test]
    fn task_list_from_args_parses_structured_fields() {
        let list = TaskTool::task_list_from_args(
            &json!({
                "tasks": [
                    {
                        "content": "Implement migration path",
                        "status": "in_progress",
                        "activeForm": "Implementing migration path",
                        "dependsOn": ["task_99", "task_99", " "],
                        "parentId": "epic_1",
                        "phase": "verification",
                        "priority": "high",
                        "completionCriteria": [
                            "All unit tests pass",
                            "No clippy warnings",
                            "All unit tests pass"
                        ]
                    }
                ]
            }),
            "session_2",
        )
        .expect("structured fields should parse");

        let item = &list.items[0];
        assert_eq!(item.id, "task_1");
        assert_eq!(
            item.active_form.as_deref(),
            Some("Implementing migration path")
        );
        assert_eq!(item.depends_on, vec!["task_99".to_string()]);
        assert_eq!(item.parent_id.as_deref(), Some("epic_1"));
        assert_eq!(item.phase, TaskPhase::Verification);
        assert_eq!(item.priority, TaskPriority::High);
        assert_eq!(
            item.completion_criteria,
            vec![
                "All unit tests pass".to_string(),
                "No clippy warnings".to_string()
            ]
        );
    }

    #[test]
    fn task_list_from_args_with_existing_preserves_ids_on_reorder() {
        let existing = TaskList {
            session_id: "session_3".to_string(),
            title: "Task List".to_string(),
            items: vec![
                TaskItem {
                    id: "task_10".to_string(),
                    description: "First task".to_string(),
                    status: TaskItemStatus::Pending,
                    depends_on: Vec::new(),
                    notes: "original".to_string(),
                    ..TaskItem::default()
                },
                TaskItem {
                    id: "task_11".to_string(),
                    description: "Second task".to_string(),
                    status: TaskItemStatus::Pending,
                    depends_on: Vec::new(),
                    notes: "original".to_string(),
                    ..TaskItem::default()
                },
            ],
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };

        let list = TaskTool::task_list_from_args_with_existing(
            &json!({
                "tasks": [
                    { "content": "Second task", "status": "in_progress" },
                    { "content": "First task", "status": "pending" }
                ]
            }),
            "session_3",
            Some(&existing),
            None,
        )
        .expect("ids should be preserved");

        assert_eq!(list.items[0].id, "task_11");
        assert_eq!(list.items[1].id, "task_10");
    }

    #[test]
    fn task_list_from_args_with_existing_accepts_explicit_ids() {
        let list = TaskTool::task_list_from_args(
            &json!({
                "tasks": [
                    { "id": "task_42", "content": "Stable id task", "status": "pending" },
                    { "taskId": "custom-2", "content": "Custom id alias", "status": "in_progress" }
                ]
            }),
            "session_4",
        )
        .expect("explicit ids should parse");

        assert_eq!(list.items[0].id, "task_42");
        assert_eq!(list.items[1].id, "custom-2");
    }

    #[test]
    fn task_list_from_args_accepts_id_and_task_id_when_same() {
        let list = TaskTool::task_list_from_args(
            &json!({
                "tasks": [
                    {
                        "id": "task_100",
                        "taskId": "task_100",
                        "content": "Same identifier aliases",
                        "status": "pending"
                    }
                ]
            }),
            "session_same_id_alias",
        )
        .expect("matching id/taskId should be accepted");

        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].id, "task_100");
    }

    #[test]
    fn task_list_from_args_rejects_conflicting_id_and_task_id() {
        let err = TaskTool::task_list_from_args(
            &json!({
                "tasks": [
                    {
                        "id": "task_100",
                        "taskId": "task_101",
                        "content": "Conflicting identifier aliases",
                        "status": "pending"
                    }
                ]
            }),
            "session_conflicting_id_alias",
        )
        .expect_err("conflicting id/taskId should be rejected");

        assert!(matches!(
            err,
            ToolError::InvalidArguments(message)
                if message.contains("Conflicting task identifiers")
        ));
    }

    #[test]
    fn task_list_from_args_rejects_duplicate_explicit_ids() {
        let err = TaskTool::task_list_from_args(
            &json!({
                "tasks": [
                    { "id": "task_dup", "content": "One", "status": "pending" },
                    { "id": "task_dup", "content": "Two", "status": "pending" }
                ]
            }),
            "session_5",
        )
        .expect_err("duplicate explicit ids must fail");

        assert!(matches!(
            err,
            ToolError::InvalidArguments(message) if message.contains("Duplicate task id")
        ));
    }

    #[test]
    fn task_replacement_reserves_later_matches_before_positional_renames() {
        let original = TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"a","content":"First","status":"pending"},
                {"id":"b","content":"Second","status":"pending"}
            ]}),
            "s",
        )
        .unwrap();
        for tasks in [
            json!([{"content":"New","status":"pending"},{"content":" First ","status":"pending"}]),
            json!([{"content":"Second","status":"pending"},{"content":"New","status":"pending"}]),
        ] {
            let error = TaskTool::task_list_from_args_with_existing(
                &json!({"tasks":tasks}),
                "s",
                Some(&original),
                None,
            )
            .unwrap_err();
            assert!(error.to_string().contains("Ambiguous task ID assignment"));
        }
    }

    #[test]
    fn task_replacement_reserves_explicit_ids_before_matching_or_generating_ids() {
        let original = TaskTool::task_list_from_args(
            &json!({"tasks":[{"id":"a","content":"First","status":"pending"}]}),
            "s",
        )
        .unwrap();
        let list = TaskTool::task_list_from_args_with_existing(
            &json!({"tasks":[
                {"content":"First","status":"pending"},
                {"taskId":" a ","content":"Renamed","status":"pending"},
                {"id":"task_1","content":"Added","status":"pending"}
            ]}),
            "s",
            Some(&original),
            None,
        )
        .unwrap();
        assert_eq!(
            list.items.iter().map(|i| i.id.as_str()).collect::<Vec<_>>(),
            ["task_2", "a", "task_1"]
        );
    }

    #[test]
    fn task_replacement_refreshes_the_display_text_on_a_pending_rename() {
        let original = TaskTool::task_list_from_args(
            &json!({"tasks":[{"content":"First","status":"pending","activeForm":"Doing first"}]}),
            "s",
        )
        .unwrap();
        let list = TaskTool::task_list_from_args_with_existing(
            &json!({"tasks":[{"content":"Renamed","status":"in_progress"}]}),
            "s",
            Some(&original),
            None,
        )
        .unwrap();
        assert_eq!(list.items[0].id, original.items[0].id);
        assert_eq!(list.items[0].effective_active_form(), Some("Renamed"));
    }

    #[test]
    fn task_list_from_args_with_existing_reuses_positional_ids_when_descriptions_change() {
        let existing = TaskList {
            session_id: "session_6".to_string(),
            title: "Task List".to_string(),
            items: vec![
                TaskItem {
                    id: "task_20".to_string(),
                    description: "Old first".to_string(),
                    status: TaskItemStatus::Pending,
                    notes: "old".to_string(),
                    ..TaskItem::default()
                },
                TaskItem {
                    id: "task_21".to_string(),
                    description: "Old second".to_string(),
                    status: TaskItemStatus::Pending,
                    notes: "old".to_string(),
                    ..TaskItem::default()
                },
            ],
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };

        let list = TaskTool::task_list_from_args_with_existing(
            &json!({
                "tasks": [
                    { "content": "Renamed first", "status": "in_progress" },
                    { "content": "Renamed second", "status": "pending" }
                ]
            }),
            "session_6",
            Some(&existing),
            None,
        )
        .expect("positional ids should be reused when item count is unchanged");

        assert_eq!(list.items[0].id, "task_20");
        assert_eq!(list.items[1].id, "task_21");
    }

    #[test]
    fn task_list_from_args_completion_gate_keeps_task_in_progress_when_criteria_unmet() {
        let (list, feedback) = TaskTool::task_list_with_feedback(
            &json!({
                "tasks": [
                    {
                        "content": "Release package",
                        "status": "completed",
                        "completionCriteria": ["tests pass", "docs updated"],
                        "criteriaMet": ["c1", "not done"]
                    }
                ]
            }),
            "session_7",
            None,
            None,
        )
        .expect("task list should parse");

        assert_eq!(list.items[0].status, TaskItemStatus::InProgress);
        assert!(list.items[0]
            .notes
            .contains("Completion criteria not fully met"));
        assert!(list.items[0].notes.contains("docs updated"));
        let receipt = feedback.receipt(&list).unwrap();
        let step = &receipt["steps"][0];
        assert_eq!(step["status"], "in_progress");
        assert_eq!(step["completionGap"]["unmatchedIndices"], json!([1]));
        assert_eq!(step["completionGap"]["missing"], json!(["c2"]));
        assert_eq!(
            step["completionGap"]["expected"],
            json!(["tests pass", "docs updated"])
        );
    }

    #[test]
    fn task_list_from_args_completion_gate_allows_completed_when_criteria_met() {
        let list = TaskTool::task_list_from_args(
            &json!({
                "tasks": [
                    {
                        "content": "Release package",
                        "status": "completed",
                        "completionCriteria": ["tests pass", "docs updated"],
                        "criteriaMet": ["c1", "criterion_2"]
                    }
                ]
            }),
            "session_8",
        )
        .expect("task list should parse");

        assert_eq!(list.items[0].status, TaskItemStatus::Completed);
    }

    #[test]
    fn task_list_from_args_with_existing_rejects_ambiguous_rewrite_when_lengths_change() {
        let existing = TaskList {
            session_id: "session_9".to_string(),
            title: "Task List".to_string(),
            items: vec![
                TaskItem::new(
                    "task_30".to_string(),
                    "Keep me".to_string(),
                    TaskItemStatus::Pending,
                ),
                TaskItem::new(
                    "task_31".to_string(),
                    "Remove me".to_string(),
                    TaskItemStatus::Pending,
                ),
            ],
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };

        let err = TaskTool::task_list_from_args_with_existing(
            &json!({
                "tasks": [
                    { "content": "Brand new replacement", "status": "pending" }
                ]
            }),
            "session_9",
            Some(&existing),
            None,
        )
        .expect_err("ambiguous rewrite should be rejected");

        assert!(matches!(
            err,
            ToolError::InvalidArguments(message) if message.contains("Ambiguous task ID assignment")
        ));
    }

    #[test]
    fn task_list_from_args_with_existing_allows_additions_after_existing_are_matched() {
        let existing = TaskList {
            session_id: "session_10".to_string(),
            title: "Task List".to_string(),
            items: vec![
                TaskItem::new(
                    "task_40".to_string(),
                    "First".to_string(),
                    TaskItemStatus::Pending,
                ),
                TaskItem::new(
                    "task_41".to_string(),
                    "Second".to_string(),
                    TaskItemStatus::Pending,
                ),
            ],
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };

        let list = TaskTool::task_list_from_args_with_existing(
            &json!({
                "tasks": [
                    { "content": "First", "status": "pending" },
                    { "content": "Second", "status": "pending" },
                    { "content": "Third", "status": "pending" }
                ]
            }),
            "session_10",
            Some(&existing),
            None,
        )
        .expect("adding new items after matching existing ids should be allowed");

        assert_eq!(list.items[0].id, "task_40");
        assert_eq!(list.items[1].id, "task_41");
        assert_eq!(list.items[2].id, "task_42");
    }
}
