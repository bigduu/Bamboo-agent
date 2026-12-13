//! An incremental Task edit shares the versioned status-update writer.
//! Keep existing task identities, evidence and active assignments intact.
use super::*;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Revision {
    expected_version: u64,
    reason: String,
    changes: Vec<Change>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    id: String,
    content: Option<String>,
    #[serde(rename = "dependsOn")]
    dependencies: Vec<String>,
    phase: Option<TaskPhase>,
    priority: Option<TaskPriority>,
    #[serde(default, rename = "completionCriteria")]
    criteria: Vec<String>,
}

fn error(reason: &str) -> ToolError {
    ToolError::InvalidArguments(format!("Cannot revise Task plan: {reason}"))
}

impl Revision {
    pub(super) fn apply(self, existing: Option<&TaskList>) -> Result<TaskList, ToolError> {
        let mut plan = existing
            .ok_or_else(|| error("create a plan first"))?
            .clone();
        if self.reason.trim().is_empty()
            || self.reason.len() > 512
            || !(1..=32).contains(&self.changes.len())
        {
            return Err(error("provide a short reason and 1 to 32 changes"));
        }
        let mut seen = HashSet::new();
        for change in self.changes {
            let id = change.id;
            if id.trim().is_empty()
                || id.trim() != id
                || id.len() > 64
                || id.chars().any(char::is_control)
                || !seen.insert(id.clone())
                || change.dependencies.len() > 64
            {
                return Err(error(
                    "invalid or duplicate step, or too many prerequisites",
                ));
            }
            let item = if let Some(item) = plan.items.iter_mut().find(|t| t.id == id) {
                if change.content.is_some()
                    || change.priority.is_some()
                    || change.phase.is_some()
                    || !change.criteria.is_empty()
                    || !matches!(
                        item.status,
                        TaskItemStatus::Pending | TaskItemStatus::Blocked
                    )
                {
                    return Err(error(
                        "only dependencies on pending or blocked steps may change",
                    ));
                }
                let had_blockers = !item.blockers.is_empty();
                item.blockers
                    .retain(|b| b.kind != bamboo_domain::TaskBlockerKind::Dependency);
                if item.status == TaskItemStatus::Blocked
                    && item.blockers.is_empty()
                    && had_blockers
                {
                    item.transition_to(TaskItemStatus::Pending, Some(&self.reason), None);
                }
                item
            } else {
                let description = normalize_required_text(change.content, "new step content")?;
                plan.items.push(TaskItem {
                    id,
                    description,
                    phase: change.phase.unwrap_or_default(),
                    priority: change.priority.unwrap_or_default(),
                    completion_criteria: normalize_string_list(change.criteria),
                    ..Default::default()
                });
                plan.items.last_mut().expect("inserted")
            };
            item.depends_on = change.dependencies;
            item.append_notes(&format!(
                "Replanned from revision {}: {}",
                self.expected_version, self.reason
            ));
        }
        validate(&plan.items)?;
        plan.updated_at = chrono::Utc::now();
        Ok(plan)
    }
}

// Kahn's algorithm also detects unknown and duplicate identifiers without
// recursion on a model-provided dependency chain.
pub(super) fn validate(items: &[TaskItem]) -> Result<(), ToolError> {
    let mut remaining: HashMap<_, _> = items
        .iter()
        .map(|item| (item.id.as_str(), item.depends_on.len()))
        .collect();
    if remaining.len() != items.len() {
        return Err(error("ambiguous step id"));
    }
    let mut queue = Vec::new();
    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();
    for item in items {
        if item.depends_on.is_empty() {
            queue.push(item.id.as_str())
        }
        let mut seen = HashSet::new();
        for dependency in &item.depends_on {
            if !remaining.contains_key(dependency.as_str()) || !seen.insert(dependency) {
                return Err(error("missing or duplicate prerequisite"));
            }
            dependents.entry(dependency).or_default().push(&item.id);
        }
    }
    let mut visited = 0;
    while let Some(id) = queue.pop() {
        visited += 1;
        for next in dependents.remove(id).unwrap_or_default() {
            let count = remaining.get_mut(next).expect("known dependent");
            *count -= 1;
            if *count == 0 {
                queue.push(next)
            }
        }
    }
    if visited != items.len() {
        return Err(error("dependency cycle"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn inserts_a_migration_without_replacing_live_or_completed_steps() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[
            {"id":"done","content":"api","status":"completed"},
            {"id":"web","content":"ui","status":"in_progress"},
            {"id":"db","content":"backend","status":"pending"}]}),
            "s",
        )
        .unwrap();
        let apply = |changes| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":5,"reason":"schema","changes":changes}}),
                "s",
                Some(&plan),
                None,
            )
        };
        let next=apply(json!([{"id":"db","dependsOn":["migration"]},{"id":"migration","content":"migrate","dependsOn":["done"]}])).unwrap();
        assert_eq!(next.items[2].depends_on, ["migration"]);
        assert_eq!(
            serde_json::to_value(&next.items[..2]).unwrap(),
            serde_json::to_value(&plan.items[..2]).unwrap()
        );
        for id in ["done", "web", "db"] {
            assert!(apply(json!([{"id":id,"dependsOn":["db"]}])).is_err());
        }
        assert!(apply(json!([{"id":"db","dependsOn":["unknown"]}])).is_err());
    }
}
