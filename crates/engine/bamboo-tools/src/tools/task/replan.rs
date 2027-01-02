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
    dependencies: Option<Vec<String>>,
    #[serde(rename = "parentId")]
    parent: Option<String>,
    #[serde(alias = "activeForm")]
    approach: Option<String>,
    phase: Option<TaskPhase>,
    priority: Option<TaskPriority>,
    #[serde(rename = "completionCriteria")]
    criteria: Option<Vec<String>>,
}

fn error(reason: &str) -> ToolError {
    ToolError::InvalidArguments(format!("Cannot revise Task plan: {reason}"))
}

fn text_problem(text: &str) -> Option<String> {
    if text.trim().is_empty() {
        Some("must not be blank".into())
    } else if text.len() > 512 {
        Some(format!(
            "uses {} UTF-8 bytes. Shorten it to at most 512 bytes.",
            text.len()
        ))
    } else {
        None
    }
}

struct ChangeSource {
    index: usize,
    parent: bool,
    dependencies: bool,
}

fn graph_error(
    problem: bamboo_domain::TaskGraphError<'_>,
    sources: &HashMap<String, ChangeSource>,
) -> ToolError {
    use bamboo_domain::TaskGraphError::*;
    let (task, slot, hint) = match problem {
        MissingParent { task } => (
            task,
            None,
            "missing parent Task. Use an existing or newly added step ID.",
        ),
        MissingPrerequisite { task, index } => (
            task,
            Some(index),
            "missing prerequisite. Use an existing or newly added step ID.",
        ),
        DuplicatePrerequisite { task, index } => (
            task,
            Some(index),
            "duplicate prerequisite. Remove this repeated ID.",
        ),
        InvalidId | Cycle => return error(problem.reason()),
    };
    // Only point at references actually supplied in this request. A saved
    // plan can already have a missing link on a step edited for other reasons.
    let Some(source) = sources.get(task) else {
        return error(problem.reason());
    };
    let field = match slot {
        None if source.parent => "parentId".to_owned(),
        Some(index) if source.dependencies => format!("dependsOn[{index}]"),
        _ => return error(problem.reason()),
    };
    error(&format!(
        "replan.changes[{}].{field} has a {hint}",
        source.index
    ))
}

impl Revision {
    pub(super) fn apply(self, existing: Option<&TaskList>) -> Result<TaskList, ToolError> {
        let before = existing.ok_or_else(|| error("create a plan first"))?;
        let mut plan = before.clone();
        if let Some(problem) = text_problem(&self.reason) {
            return Err(error(&format!("replan.reason {problem}")));
        }
        if !(1..=32).contains(&self.changes.len()) {
            return Err(error("replan.changes must contain 1 to 32 changes"));
        }
        let by_id: HashMap<_, _> = before
            .items
            .iter()
            .map(|task| (task.id.as_str(), task))
            .collect();
        let mut sources = HashMap::new();
        for (index, change) in self.changes.into_iter().enumerate() {
            let id = change.id;
            if id.trim().is_empty()
                || id.trim() != id
                || id.len() > 64
                || id.chars().any(char::is_control)
            {
                return Err(error(&format!(
                    "replan.changes[{index}].id must be nonempty and at most 64 UTF-8 bytes, with no surrounding whitespace or control characters"
                )));
            }
            let source = ChangeSource {
                index,
                parent: change.parent.is_some(),
                dependencies: change.dependencies.is_some(),
            };
            if sources.insert(id.clone(), source).is_some() {
                return Err(error(&format!(
                    "replan.changes[{index}].id is a duplicate. Combine edits to the same step in one change."
                )));
            }
            if change
                .dependencies
                .as_ref()
                .is_some_and(|deps| deps.len() > 64)
            {
                return Err(error(&format!(
                    "replan.changes[{index}].dependsOn accepts at most 64 prerequisites"
                )));
            }
            if let Some(problem) = change.approach.as_deref().and_then(text_problem) {
                return Err(error(&format!(
                    "replan.changes[{index}].approach (legacy alias replan.changes[{index}].activeForm) {problem}"
                )));
            }
            let item = if let Some(item) = plan.items.iter_mut().find(|t| t.id == id) {
                if !matches!(
                    item.status,
                    TaskItemStatus::Pending | TaskItemStatus::Blocked
                ) {
                    return Err(error(&format!(
                        "replan.changes[{index}] targets step '{id}' ({}). Only pending or blocked steps can be edited. Please omit this change.",
                        task_status_label(&item.status)
                    )));
                }
                // A method edit may repeat the saved outcome verbatim. Never
                // copy it back or normalize criteria: their order defines IDs.
                let method_edit = change.approach.is_some();
                for (field, invalid) in [
                    (
                        "content",
                        change
                            .content
                            .as_ref()
                            .is_some_and(|text| !method_edit || text != &item.description),
                    ),
                    (
                        "completionCriteria",
                        change.criteria.as_ref().is_some_and(|criteria| {
                            !method_edit || criteria != &item.completion_criteria
                        }),
                    ),
                ] {
                    if !invalid {
                        continue;
                    }
                    return Err(error(&format!(
                        "replan.changes[{index}].{field} is fixed for existing step '{id}'. Please omit this field."
                    )));
                }
                if change.approach.is_none()
                    && change.priority.is_none()
                    && change.phase.is_none()
                    && change.parent.is_none()
                    && change.dependencies.is_none()
                {
                    return Err(error(&format!(
                        "replan.changes[{index}] must specify at least one edit, such as approach"
                    )));
                }
                item
            } else {
                let description = normalize_required_text(
                    change.content,
                    &format!("replan.changes[{index}].content for a new step"),
                )?;
                plan.items.push(TaskItem {
                    id,
                    description,
                    completion_criteria: normalize_string_list(change.criteria.unwrap_or_default()),
                    ..Default::default()
                });
                plan.items.last_mut().expect("inserted")
            };
            if let Some(mut dependencies) = change.dependencies {
                // Match full-list trimming before comparing blockers. Keep exact
                // saved IDs and all slots so graph errors retain their indices.
                for dependency in &mut dependencies {
                    let trimmed = dependency.trim();
                    if trimmed.len() != dependency.len() && !by_id.contains_key(dependency.as_str())
                    {
                        *dependency = trimmed.to_owned();
                    }
                }
                if item.depends_on != dependencies {
                    let had_blockers = !item.blockers.is_empty();
                    item.blockers
                        .retain(|b| b.kind != bamboo_domain::TaskBlockerKind::Dependency);
                    if item.status == TaskItemStatus::Blocked
                        && item.blockers.is_empty()
                        && had_blockers
                    {
                        item.transition_to(TaskItemStatus::Pending, Some(&self.reason), None);
                    }
                    item.depends_on = dependencies;
                }
            }
            if let Some(parent) = change.parent {
                item.parent_id = trim_optional_string(Some(parent));
            }
            if let Some(priority) = change.priority {
                item.priority = priority;
            }
            if let Some(phase) = change.phase {
                item.phase = phase;
            }
            if let Some(approach) = change.approach {
                item.active_form = Some(approach.trim().into());
            }
            item.append_notes(&format!(
                "Replanned from revision {}: {}",
                self.expected_version, self.reason
            ));
        }
        let graph = bamboo_domain::TaskGraph::new(&plan.items);
        graph
            .validate_detailed()
            .map_err(|problem| graph_error(problem, &sources))?;
        // A child insertion or a group edit can indirectly move a running
        // step. Protect those paths, including completed descendants.
        let mut protected = HashSet::new();
        for item in &before.items {
            if matches!(
                item.status,
                TaskItemStatus::InProgress | TaskItemStatus::Completed
            ) {
                let mut cursor = Some(item);
                while let Some(node) = cursor {
                    if !protected.insert(&node.id) {
                        break;
                    }
                    cursor = node
                        .parent_id
                        .as_deref()
                        .and_then(|id| by_id.get(id).copied());
                }
            }
        }
        for item in &plan.items {
            if sources.contains_key(&item.id) {
                let old = by_id.get(item.id.as_str());
                if protected.contains(&item.id)
                    && old.is_some_and(|prior| {
                        prior.parent_id != item.parent_id || prior.depends_on != item.depends_on
                    })
                {
                    return Err(error(
                        "cannot move the prerequisites or group of a live or completed step",
                    ));
                }
                let locked = |id: &str| {
                    by_id.get(id).is_some_and(|p| {
                        matches!(
                            p.status,
                            TaskItemStatus::InProgress | TaskItemStatus::Completed
                        )
                    })
                };
                if old.and_then(|i| i.parent_id.as_ref()) != item.parent_id.as_ref()
                    && (item.parent_id.as_deref().is_some_and(locked)
                        || old.and_then(|i| i.parent_id.as_deref()).is_some_and(locked))
                {
                    return Err(error(
                        "cannot change the children of live or completed steps",
                    ));
                }
            }
        }
        plan.updated_at = chrono::Utc::now();
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replan_names_the_protected_change_or_immutable_field_without_its_value() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"a","content":"private goal","status":"in_progress","completionCriteria":["private criterion"]},
                {"id":"b","content":"private check","status":"pending","dependsOn":["a"],"completionCriteria":["private criterion"]},
                {"id":"c","content":"private result","status":"completed"},
                {"id":"d","content":"private hold","status":"blocked"}
            ]}),
            "s",
        ).unwrap();
        let valid = json!({"id":"b","approach":"private method"});
        let active = json!({"id":"a","approach":"private method"});
        for (changes, path, hint) in [
            (json!([active, valid]), "replan.changes[0]", "in_progress"),
            (json!([valid, active]), "replan.changes[1]", "in_progress"),
            (
                json!([valid, {"id":"c","content":"private result"}]),
                "replan.changes[1]",
                "completed",
            ),
            (
                json!([{"id":"b","completionCriteria":["private criterion"]}]),
                "replan.changes[0].completionCriteria",
                "omit this field",
            ),
            (
                json!([valid, {"id":"d","content":"private edit"}]),
                "replan.changes[1].content",
                "omit this field",
            ),
        ] {
            let message = TaskTool::task_list_with_feedback(
                &json!({"replan":{"expected_version":5,"reason":"private reason","changes":changes}}),
                "s",
                Some(&plan),
                None,
            )
            .err()
            .expect("protected edit")
            .to_string();
            assert!(
                message.contains(path) && message.contains(hint),
                "{message}"
            );
            assert!(
                !message.contains("private") && !message.contains("approach"),
                "{message}"
            );
            if matches!(hint, "in_progress" | "completed") {
                assert!(
                    message.contains("pending or blocked") && message.contains("omit this change"),
                    "{message}"
                );
            }
        }
    }

    #[test]
    fn rejects_implicit_moves_and_preserves_evidence_and_external_holds() {
        use bamboo_domain::{TaskBlocker, TaskBlockerKind};
        let mut plan=TaskTool::task_list_from_args(&json!({"tasks":[
            {"id":"group","content":"group","status":"pending"},
            {"id":"live","parentId":"group","content":"active","status":"in_progress"},
            {"id":"other","content":"other","status":"blocked","completionCriteria":["reviewed"]}
        ]}),"s").unwrap();
        plan.items[2].blockers = vec![TaskBlocker {
            kind: TaskBlockerKind::UserInput,
            summary: "owner".into(),
            waiting_on: None,
        }];
        let apply = |changes| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":5,"reason":"new facts","changes":changes}}),
                "s",
                Some(&plan),
                None,
            )
        };
        for changes in [
            json!([{"id":"group","dependsOn":["other"]}]),
            json!([{"id":"other","parentId":"live"}]),
            json!([{"id":"other","completionCriteria":[]}]),
            json!([{"id":"other","parentId":"missing"}]),
            json!([{"id":"other","dependsOn":["group"]},{"id":"group","parentId":"other"}]),
            json!([{"id":"other","approach":"redesign"},{"id":"live","priority":"critical"}]),
        ] {
            assert!(apply(changes).is_err());
        }
        let next =
            apply(json!([{"id":"other","approach":"use the second route","dependsOn":["group"]}]))
                .unwrap();
        assert_eq!(next.items[2].status, TaskItemStatus::Blocked);
        assert_eq!(next.items[2].blockers, plan.items[2].blockers);
        assert_eq!(next.items[2].completion_criteria, ["reviewed"]);
        assert!(plan.items[2].active_form.is_none());
    }

    fn editable_plan() -> TaskList {
        TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"a","content":"first","status":"pending"},
                {"id":"b","content":"second","status":"pending"}
            ]}),
            "s",
        )
        .unwrap()
    }

    #[test]
    fn method_edits_can_repeat_only_the_exact_saved_outcome_and_ordered_criteria() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"check","status":"blocked","content":"Compare reports",
                 "completionCriteria":["Same rows","Same sums"]}
            ]}),
            "s",
        )
        .unwrap();
        let revise = |change| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":2,"reason":"Try another method","changes":[change]}}),
                "s",
                Some(&plan),
                None,
            )
        };
        let edit = json!({"id":"check","activeForm":"Use a pivot table","content":"Compare reports",
                          "completionCriteria":["Same rows","Same sums"]});
        let next = revise(edit.clone()).unwrap();
        let item = &next.items[0];
        assert_eq!(item.active_form.as_deref(), Some("Use a pivot table"));
        assert_eq!(item.status, TaskItemStatus::Blocked);
        assert_eq!(item.description, plan.items[0].description);
        assert_eq!(item.completion_criteria, plan.items[0].completion_criteria);

        for (field, value) in [
            ("content", json!("Compare reports ")),
            ("completionCriteria", json!(["Same sums", "Same rows"])),
            ("completionCriteria", json!(["Same rows"])),
            ("completionCriteria", json!([])),
            (
                "completionCriteria",
                json!(["Same rows", "Same sums", "Extra"]),
            ),
        ] {
            let mut changed = edit.clone();
            changed[field] = value;
            let message = revise(changed).unwrap_err().to_string();
            assert!(message.contains(&format!("replan.changes[0].{field}")));
        }
        assert!(plan.items[0].active_form.is_none());
    }

    #[test]
    fn replan_distinguishes_reason_and_change_count_errors() {
        let plan = editable_plan();
        for (reason, count, hint) in [
            (" ", 1, "replan.reason must not be blank"),
            (&"x".repeat(513), 1, "replan.reason uses 513 UTF-8 bytes"),
            ("retry", 0, "replan.changes must contain 1 to 32"),
            ("retry", 33, "replan.changes must contain 1 to 32"),
        ] {
            let changes = vec![json!({"id":"a","content":"test"}); count];
            let message = TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":5,"reason":reason,"changes":changes}}),
                "s",
                Some(&plan),
                None,
            )
            .unwrap_err()
            .to_string();
            assert!(message.contains(hint), "{message}");
        }
    }

    #[test]
    fn replan_matches_full_list_prerequisites_before_updating_blockers() {
        use bamboo_domain::{TaskBlocker, TaskBlockerKind};

        let mut plan = TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"a","content":"first","status":"pending"},
                {"id":"b","content":"second","status":"blocked","dependsOn":[" a\t"]}
            ]}),
            "s",
        )
        .unwrap();
        assert_eq!(plan.items[1].depends_on, ["a"]);
        plan.items[1].blockers.push(TaskBlocker {
            kind: TaskBlockerKind::Dependency,
            summary: "waiting".into(),
            waiting_on: Some("a".into()),
        });
        let revised = TaskTool::task_list_from_args_with_existing(
            &json!({"replan":{"expected_version":1,"reason":"review order","changes":[
                {"id":"b","dependsOn":[" a\t"],"approach":"review"},
                {"id":"next","content":"publish","dependsOn":["\u{3000}final check "]},
                {"id":"final check","content":"verify"}
            ]}}),
            "s",
            Some(&plan),
            None,
        )
        .unwrap();
        let blocked = &revised.items[1];
        assert_eq!(blocked.depends_on, ["a"]);
        assert_eq!(blocked.status, TaskItemStatus::Blocked);
        assert_eq!(blocked.blockers, plan.items[1].blockers);
        assert_eq!(blocked.active_form.as_deref(), Some("review"));
        assert_eq!(revised.items[2].depends_on, ["final check"]);
    }

    #[test]
    fn replan_preserves_exact_saved_ids_and_dependency_error_positions() {
        let mut plan = editable_plan();
        let mut legacy = plan.items[0].clone();
        legacy.id = " a ".into();
        plan.items.push(legacy);
        let apply = |ids| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":1,"reason":"order","changes":[
                    {"id":"b","dependsOn":ids}
                ]}}),
                "s",
                Some(&plan),
                None,
            )
        };
        let revised = apply(json!(["a", " a "])).unwrap();
        assert_eq!(revised.items[1].depends_on, ["a", " a "]);
        for (ids, reason) in [
            (json!(["a", "a\t"]), "duplicate prerequisite"),
            (json!(["a", " "]), "missing prerequisite"),
            (json!(["a", " absent "]), "missing prerequisite"),
        ] {
            let message = apply(ids).unwrap_err().to_string();
            assert!(
                message.contains("replan.changes[0].dependsOn[1]"),
                "{message}"
            );
            assert!(message.contains(reason), "{message}");
        }
        assert!(apply(json!([" b "]))
            .unwrap_err()
            .to_string()
            .contains("cycle"));
        assert!(plan.items[1].depends_on.is_empty());
    }

    #[test]
    fn replan_locates_bad_references_in_request_order() {
        let plan = editable_plan();
        let revise = |changes| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":5,"reason":"plan","changes":changes}}),
                "s",
                Some(&plan),
                None,
            )
        };
        let other = json!({"id":"b","approach":"review"});
        for (change, field, hint) in [
            (
                json!({"id":"a","parentId":"unknown-parent"}),
                "parentId",
                "missing parent",
            ),
            (
                json!({"id":"a","dependsOn":["b","unknown-step"]}),
                "dependsOn[1]",
                "missing prerequisite",
            ),
            (
                json!({"id":"a","dependsOn":["b","b"]}),
                "dependsOn[1]",
                "duplicate prerequisite",
            ),
            (
                json!({"id":"new","content":"check","dependsOn":["unknown-step"]}),
                "dependsOn[0]",
                "missing prerequisite",
            ),
        ] {
            for (index, changes) in [json!([change, other]), json!([other, change])]
                .into_iter()
                .enumerate()
            {
                let message = revise(changes).unwrap_err().to_string();
                assert!(
                    message.contains(&format!("replan.changes[{index}].{field}")),
                    "{message}"
                );
                assert!(message.contains(hint), "{message}");
                assert!(!message.contains("unknown-"));
            }
        }
        let next = revise(json!([
            {"id":"a","dependsOn":["later"],"parentId":"group"},
            {"id":"later","content":"review"},
            {"id":"group","content":"bundle"}
        ]))
        .unwrap();
        assert_eq!(next.items[0].depends_on, ["later"]);
        assert_eq!(next.items[0].parent_id.as_deref(), Some("group"));
        assert!(plan.items[0].depends_on.is_empty());
        assert!(plan.items[1].active_form.is_none());
    }

    #[test]
    fn replan_does_not_blame_an_unrelated_field_for_an_existing_graph_error_or_cycle() {
        let mut plan = editable_plan();
        let revise = |plan: &TaskList, changes| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":5,"reason":"plan","changes":changes}}),
                "s",
                Some(plan),
                None,
            )
            .unwrap_err()
            .to_string()
        };
        let cycle = revise(
            &plan,
            json!([{"id":"a","dependsOn":["b"]},{"id":"b","dependsOn":["a"]}]),
        );
        assert!(cycle.contains("cycle in parent or prerequisite links"));
        assert!(!cycle.contains("changes["));
        plan.items[0].depends_on = vec!["absent".into()];
        let inherited = revise(&plan, json!([{"id":"a","approach":"review"}]));
        assert!(inherited.contains("missing or duplicate prerequisite"));
        assert!(!inherited.contains("changes["));
    }

    #[test]
    fn replan_identifies_the_invalid_change_and_its_limit() {
        let plan = editable_plan();
        let revise = |change| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":5,"reason":"try again","changes":[
                    {"id":"a","approach":"check source"},change
                ]}}),
                "s",
                Some(&plan),
                None,
            )
        };
        for (change, field, hint) in [
            (
                json!({"id":"b","approach":"改".repeat(171)}),
                ".approach",
                "513 UTF-8 bytes",
            ),
            (json!({"id":"b","activeForm":" "}), ".activeForm", "blank"),
            (json!({"id":"a","approach":"retry"}), ".id", "duplicate"),
            (json!({"id":" b"}), ".id", "whitespace"),
            (
                json!({"id":"b","dependsOn":vec!["a";65]}),
                ".dependsOn",
                "64",
            ),
            (json!({"id":"b"}), "", "at least one"),
            (json!({"id":"new"}), ".content", "non-empty"),
        ] {
            let message = revise(change).unwrap_err().to_string();
            assert!(
                message.contains(&format!("replan.changes[1]{field}")),
                "{message}"
            );
            assert!(message.contains(hint), "{message}");
            assert!(!message.contains("改"));
        }
        let next = revise(json!({"id":"b","approach":"改".repeat(170)+"ab"})).unwrap();
        assert_eq!(next.items[1].active_form.as_deref().unwrap().len(), 512);
        assert_eq!(next.items[1].description, "second");
        assert!(plan.items[0].active_form.is_none());
    }

    #[test]
    fn accepts_legacy_active_form_in_replan_without_replacing_the_outcome() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[{"id":"step","content":"Deliver report","status":"pending",
                "completionCriteria":["Include findings"]}]}),
            "s",
        )
        .unwrap();
        let next = TaskTool::task_list_from_args_with_existing(
            &json!({"replan":{"expected_version":5,"reason":"new evidence","changes":[
                {"id":"step","activeForm":"Reviewing findings"}]}}),
            "s",
            Some(&plan),
            None,
        )
        .unwrap();
        assert_eq!(
            next.items[0].active_form.as_deref(),
            Some("Reviewing findings")
        );
        assert_eq!(next.items[0].description, plan.items[0].description);
        assert_eq!(
            next.items[0].completion_criteria,
            plan.items[0].completion_criteria
        );
    }

    #[test]
    fn replan_schema_identifies_the_revision_and_the_legacy_method() {
        let schema = TaskTool::new().parameters_schema();
        let revision = &schema["properties"]["replan"];
        let fields = &revision["properties"];
        assert!(revision["required"]
            .as_array()
            .unwrap()
            .contains(&json!("expected_version")));
        assert!(fields["expected_version"]["description"]
            .as_str()
            .unwrap_or_default()
            .contains("Task revision"));
        let change = &fields["changes"]["items"]["properties"];
        assert_eq!(change["activeForm"]["type"], "string");
        assert_eq!(
            change["activeForm"]["maxLength"],
            change["approach"]["maxLength"]
        );
        assert!(change["activeForm"]["description"]
            .as_str()
            .unwrap()
            .contains("approach"));
    }

    #[test]
    fn replan_input_errors_explain_the_plan_revision_and_supported_modes() {
        let missing = TaskTool::task_list_from_args(
            &json!({"replan":{"reason":"new evidence","changes":[{"id":"step","activeForm":"try again"}]}}),
            "s",
        ).unwrap_err().to_string();
        let hint = missing.lines().next().unwrap();
        assert!(hint.contains("expected_version") && hint.contains("Task revision"));
        let empty = TaskTool::task_list_from_args(&json!({}), "s")
            .unwrap_err()
            .to_string();
        let hint = empty.lines().next().unwrap();
        for mode in ["tasks", "updates", "replan"] {
            assert!(hint.contains(mode), "{hint}");
        }
    }

    #[test]
    fn legacy_method_uses_the_same_edit_rules_and_cannot_be_sent_with_approach() {
        let plan = TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"blocked","content":"report","status":"blocked","completionCriteria":["reviewed"]},
                {"id":"live","content":"build","status":"in_progress"},
                {"id":"done","content":"test","status":"completed"}
            ]}),
            "s",
        )
        .unwrap();
        let apply = |change| {
            TaskTool::task_list_from_args_with_existing(
                &json!({"replan":{"expected_version":5,"reason":"new evidence","changes":[change]}}),
                "s",
                Some(&plan),
                None,
            )
        };
        for change in [
            json!({"id":"blocked","approach":"a","activeForm":"b"}),
            json!({"id":"blocked","activeForm":" "}),
            json!({"id":"blocked","activeForm":"a".repeat(513)}),
            json!({"id":"blocked","activeForm":"a","content":"other"}),
            json!({"id":"blocked","activeForm":"a","completionCriteria":[]}),
            json!({"id":"live","activeForm":"a"}),
            json!({"id":"done","activeForm":"a"}),
        ] {
            assert!(apply(change).is_err());
        }
        let updated = apply(json!({"id":"blocked","activeForm":"  Compare results  "})).unwrap();
        assert_eq!(
            updated.items[0].active_form.as_deref(),
            Some("Compare results")
        );
        assert_eq!(updated.items[0].status, TaskItemStatus::Blocked);
        assert_eq!(updated.items[0].completion_criteria, ["reviewed"]);
    }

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
