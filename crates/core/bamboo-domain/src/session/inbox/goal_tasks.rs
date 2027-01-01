//! A selector is relative to the observed Supervisor. Only its immutable
//! projection travels with the first input. It grants no tool permissions.
use crate::{Session, TaskGraph, TaskItemStatus, TaskNode, TaskPhase, TaskPriority};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalTaskSource {
    pub task_version: u64,
    pub targets: Vec<String>,
    /// Only opt in when the saved criteria fully specify the requested review.
    /// Omit the default so existing receipts and request fingerprints are stable.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub verify_results: bool,
    /// One authorized amendment per input, after the first wave is complete.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rework: Vec<GoalRework>,
    /// Explicit allowlist for a single representation-only retry per Task.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repair_format: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalRework {
    pub id: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalTaskSnapshot {
    pub source: GoalTaskSource,
    tasks: Vec<Assignment>,
}

// An allowlist, not a serialized TaskList. Never carry notes, evidence,
// transitions, previous decisions or arbitrary tool arguments across Sessions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Assignment {
    id: String,
    content: String,
    depends_on: Vec<String>,
    completion_criteria: Vec<String>,
    priority: TaskPriority,
    phase: TaskPhase,
}

fn text(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.trim() == value && value.len() <= limit && !value.contains('\0')
}

fn unique(values: &[String], limit: usize) -> bool {
    let mut seen = HashSet::new();
    values.iter().all(|s| text(s, limit) && seen.insert(s))
}

impl GoalTaskSource {
    pub const MAX_TASKS: usize = 64;

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.task_version == 0
            || !(1..=Self::MAX_TASKS).contains(&self.targets.len())
            || !unique(&self.targets, 128)
        {
            return Err("ready_from needs a positive Task version and 1-64 distinct target IDs");
        }
        if !self.repair_format.is_empty()
            && (!self.verify_results
                || self.repair_format.len() > Self::MAX_TASKS
                || !unique(&self.repair_format, 128)
                || self
                    .rework
                    .iter()
                    .any(|r| self.repair_format.contains(&r.id)))
        {
            return Err(
                "repair_format requires verified, unique Task IDs separate from amendments",
            );
        }
        let mut ids = HashSet::new();
        if !self.rework.is_empty()
            && (!self.verify_results
                || self.rework.len() > Self::MAX_TASKS
                || self
                    .rework
                    .iter()
                    .any(|r| !text(&r.id, 128) || !ids.insert(&r.id) || !text(&r.message, 4096)))
        {
            return Err("ready_from.rework requires verify_results and one bounded instruction per unique Task");
        }
        Ok(())
    }

    fn closure<'a>(
        &'a self,
        items: impl Iterator<Item = (&'a str, &'a [String])>,
    ) -> Result<HashSet<&'a str>, &'static str> {
        self.validate()?;
        let mut index = HashMap::new();
        for (id, deps) in items {
            if index.insert(id, deps).is_some() {
                return Err("duplicate source Task ID");
            }
        }
        let mut pending: Vec<_> = self.targets.iter().map(String::as_str).collect();
        let mut selected = HashSet::new();
        while let Some(id) = pending.pop() {
            if !selected.insert(id) {
                continue;
            }
            let deps = index
                .get(id)
                .ok_or("unknown target or missing prerequisite")?;
            if selected.len() > Self::MAX_TASKS
                || deps.len() >= Self::MAX_TASKS
                || !unique(deps, 128)
            {
                return Err("invalid dependencies or more than 64 selected Tasks");
            }
            pending.extend(deps.iter().map(String::as_str));
        }
        for order in &self.rework {
            if !selected.contains(order.id.as_str())
                || !index
                    .get(order.id.as_str())
                    .is_some_and(|deps| deps.is_empty())
            {
                return Err("ready_from.rework must select an input Task without prerequisites in this graph");
            }
        }
        Ok(selected)
    }

    pub fn snapshot(&self, caller: &Session) -> Result<GoalTaskSnapshot, &'static str> {
        let list = caller
            .task_list
            .as_ref()
            .filter(|list| list.session_id == caller.id)
            .ok_or("no saved Task graph for this caller")?;
        if caller.task_list_version_meta().as_deref()
            != Some(self.task_version.to_string().as_str())
        {
            return Err("Task version changed. Reload the source plan before delegating");
        }
        let selected = self.closure(
            list.items
                .iter()
                .map(|t| (t.id.as_str(), t.depends_on.as_slice())),
        )?;
        let mut tasks = Vec::with_capacity(selected.len());
        for item in &list.items {
            if item
                .parent_id
                .as_deref()
                .is_some_and(|id| selected.contains(id))
            {
                return Err("Task groups cannot be dispatched as individual assignments");
            }
            if !selected.contains(item.id.as_str()) {
                continue;
            }
            if item.status != TaskItemStatus::Pending
                || item.parent_id.is_some()
                || !item.blockers.is_empty()
            {
                return Err("ready_from requires flat pending Tasks without blockers");
            }
            tasks.push(Assignment {
                id: item.id.clone(),
                content: item.description.clone(),
                depends_on: item.depends_on.clone(),
                completion_criteria: item.completion_criteria.clone(),
                priority: item.priority.clone(),
                phase: item.phase.clone(),
            });
        }
        let snapshot = GoalTaskSnapshot {
            source: self.clone(),
            tasks,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }
}

impl GoalTaskSnapshot {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.tasks.len() > GoalTaskSource::MAX_TASKS
            || super::validate_compact_json_size(self, 16 * 1024).is_err()
        {
            return Err("ready_from exceeds 64 Tasks or 16384 UTF-8 bytes");
        }
        let selected = self.source.closure(
            self.tasks
                .iter()
                .map(|t| (t.id.as_str(), t.depends_on.as_slice())),
        )?;
        if selected.len() != self.tasks.len()
            || self
                .tasks
                .iter()
                .any(|t| !text(&t.content, 4096) || !unique(&t.completion_criteria, 4096))
        {
            return Err("invalid or unrelated Task in ready_from");
        }
        for id in &self.source.repair_format {
            let task = self
                .tasks
                .iter()
                .find(|t| &t.id == id)
                .ok_or("unknown repair_format Task")?;
            let supported = match task.completion_criteria.as_slice() {
                [rule] if rule == "sum_i64" => !task.depends_on.is_empty(),
                [rule] => rule
                    .strip_prefix("exact=")
                    .is_some_and(|s| s.parse::<i64>().is_ok_and(|n| n.to_string() == s)),
                _ => false,
            };
            if !supported {
                return Err("repair_format needs a canonical integer criterion");
            }
        }
        TaskGraph::from_nodes(self.tasks.iter().map(|task| TaskNode {
            id: &task.id,
            parent: None,
            prerequisites: &task.depends_on,
            status: &TaskItemStatus::Pending,
            blockers: &[],
        }))
        .validate()
    }

    /// Check the immutable parts again when evaluating results. A mutable
    /// status review cannot authorize changes to the saved criteria.
    pub fn matches_plan(&self, plan: &crate::TaskList) -> bool {
        self.tasks.len() == plan.items.len()
            && self.tasks.iter().zip(&plan.items).all(|(saved, item)| {
                saved.id == item.id
                    && saved.content == item.description
                    && saved.completion_criteria == item.completion_criteria
                    && saved.depends_on == item.depends_on
                    && saved.phase == item.phase
                    && saved.priority == item.priority
                    && item.parent_id.is_none()
                    && item.blockers.is_empty()
            })
    }

    pub fn task_arguments(&self) -> serde_json::Value {
        let mut args = serde_json::json!({"tasks": self.tasks, "dispatch":{"mode":"ready"}});
        if !self.source.rework.is_empty() {
            args["dispatch"]["rework"]=serde_json::Value::Array(self.source.rework.iter().map(|order|serde_json::json!({"id":order.id,"message":order.message,"after_results":true})).collect());
        }
        for task in args["tasks"]
            .as_array_mut()
            .expect("serialized assignments")
        {
            task["status"] = "pending".into();
        }
        args
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SessionMessageBody, SessionMessageEnvelope, SessionMessageKind, SessionMessageSource,
        TaskItem, TaskList,
    };
    use serde_json::json;

    fn source() -> (Session, GoalTaskSource) {
        let mut session = Session::new("supervisor", "model");
        session.set_task_list_version_meta("4");
        let now = chrono::Utc::now();
        session.set_task_list(TaskList {
            session_id: session.id.clone(),
            title: "do not send".into(),
            created_at: now,
            updated_at: now,
            items: [
                ("join", vec!["b", "c"]),
                ("a", vec![]),
                ("b", vec!["a"]),
                ("c", vec!["a"]),
                ("unused", vec![]),
            ]
            .into_iter()
            .map(|(id, deps)| TaskItem {
                id: id.into(),
                description: format!("compute {id}"),
                depends_on: deps.into_iter().map(String::from).collect(),
                notes: "secret".into(),
                ..Default::default()
            })
            .collect(),
        });
        (
            session,
            GoalTaskSource {
                task_version: 4,
                targets: vec!["join".into()],
                verify_results: false,
                rework: vec![],
                repair_format: vec![],
            },
        )
    }

    #[test]
    fn late_rework_is_scoped_to_explicit_selected_inputs() {
        let (session, mut selector) = source();
        assert!(serde_json::to_value(&selector)
            .unwrap()
            .get("rework")
            .is_none());
        selector.rework.push(GoalRework {
            id: "a".into(),
            message: "use updated count".into(),
        });
        assert!(selector.snapshot(&session).is_err());
        selector.verify_results = true;
        let snapshot = selector.snapshot(&session).unwrap();
        assert_eq!(
            snapshot.task_arguments()["dispatch"]["rework"],
            json!([{"id":"a","message":"use updated count","after_results":true}])
        );
        for id in ["unused", "missing", "join", "b"] {
            let mut bad = snapshot.clone();
            bad.source.rework[0].id = id.into();
            assert!(bad.validate().is_err());
        }
        assert!(serde_json::from_value::<GoalRework>(
            json!({"id":"a","message":"update","target":"forged"})
        )
        .is_err());
        selector.rework.push(selector.rework[0].clone());
        assert!(selector.snapshot(&session).is_err());
    }

    #[test]
    fn format_repair_is_scoped_explicit_and_bound_to_numeric_rules() {
        let (mut caller, mut spec) = source();
        let old = serde_json::to_value(&spec).unwrap();
        assert!(old.get("repair_format").is_none());
        spec.repair_format = vec!["join".into()];
        assert!(spec.snapshot(&caller).is_err());
        spec.verify_results = true;
        assert!(spec.snapshot(&caller).is_err());
        caller.task_list.as_mut().unwrap().items[0].completion_criteria = vec!["sum_i64".into()];
        let allowed = spec.snapshot(&caller).unwrap();
        assert_eq!(allowed.source.repair_format, ["join"]);
        assert!(allowed.task_arguments()["dispatch"]
            .get("repair_format")
            .is_none());
        for ids in [vec!["unused"], vec!["join", "join"], vec![""], vec!["a"]] {
            spec.repair_format = ids.into_iter().map(String::from).collect();
            assert!(spec.snapshot(&caller).is_err());
        }
        for rule in ["exact=+4", "exact=004", "exact=done", "sum_i64"] {
            caller.task_list.as_mut().unwrap().items[1].completion_criteria = vec![rule.into()];
            assert!(spec.snapshot(&caller).is_err());
        }
        caller.task_list.as_mut().unwrap().items[1].completion_criteria = vec!["exact=-4".into()];
        assert!(spec.snapshot(&caller).is_ok());
        spec.rework.push(GoalRework {
            id: "a".into(),
            message: "correct".into(),
        });
        assert!(spec.snapshot(&caller).is_err());
    }

    #[test]
    fn snapshot_is_scoped_bounded_and_excludes_history() {
        let (session, source) = source();
        let snapshot = source.snapshot(&session).unwrap();
        let wire = serde_json::to_string(&snapshot).unwrap();
        assert!(
            !wire.contains("unused") && !wire.contains("secret") && !wire.contains("do not send")
        );
        assert_eq!(
            snapshot
                .tasks
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            ["join", "a", "b", "c"]
        );
        assert_eq!(
            snapshot.task_arguments()["tasks"][0]["dependsOn"],
            json!(["b", "c"])
        );
        let mut other = snapshot.clone();
        other.source.targets = vec!["a".into()];
        assert!(other.validate().is_err());
        let mut bad = serde_json::to_value(&snapshot).unwrap();
        bad["tasks"][0]["notes"] = "smuggled".into();
        assert!(serde_json::from_value::<GoalTaskSnapshot>(bad).is_err());
        let mut large = snapshot;
        for assignment in &mut large.tasks {
            assignment.content = "x".repeat(4096);
        }
        assert!(large.validate().is_err());
    }

    #[test]
    fn stale_missing_cyclic_ambiguous_or_ineligible_inputs_fail_closed() {
        let (base, mut source) = source();
        source.task_version += 1;
        assert!(source.snapshot(&base).is_err());
        source.task_version -= 1;
        for case in [
            "owner",
            "duplicate",
            "missing",
            "cycle",
            "repeated",
            "nested",
            "group",
            "blocked",
            "completed",
            "active",
            "oversized",
        ] {
            let mut copy = base.clone();
            let list = copy.task_list.as_mut().unwrap();
            match case {
                "owner" => list.session_id = "other".into(),
                "duplicate" => list.items[4].id = "a".into(),
                "missing" => list.items[0].depends_on.push("missing".into()),
                "cycle" => list.items[1].depends_on.push("join".into()),
                "repeated" => list.items[0].depends_on.push("b".into()),
                "nested" => list.items[2].parent_id = Some("unused".into()),
                "group" => list.items[4].parent_id = Some("a".into()),
                "blocked" => list.items[2].status = TaskItemStatus::Blocked,
                "completed" => list.items[2].status = TaskItemStatus::Completed,
                "active" => list.items[2].status = TaskItemStatus::InProgress,
                _ => list.items[2].description = "界".repeat(1366),
            }
            assert!(source.snapshot(&copy).is_err(), "{case}");
        }
    }

    #[test]
    fn user_or_threaded_content_cannot_carry_a_first_input_snapshot() {
        let (session, source) = source();
        let mut envelope = SessionMessageEnvelope::user_input("target", "review");
        let SessionMessageBody::Content(body) = &mut envelope.body else {
            panic!()
        };
        body.goal_tasks = Some(Box::new(source.snapshot(&session).unwrap()));
        assert!(envelope.validate().is_err());
        envelope.kind = SessionMessageKind::PeerMessage;
        envelope.source = SessionMessageSource::Session {
            session_id: session.id,
        };
        assert_eq!(envelope.to_provider_message().unwrap().content, "review");
        let original = envelope.idempotency_semantics();
        let SessionMessageBody::Content(body) = &mut envelope.body else {
            panic!()
        };
        body.goal_tasks.as_mut().unwrap().source.task_version += 1;
        assert_ne!(original, envelope.idempotency_semantics());
        envelope.thread_id = Some("not-first".into());
        assert!(envelope.validate().is_err());
    }
}
