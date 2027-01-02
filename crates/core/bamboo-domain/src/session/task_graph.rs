//! One dependency projection shared by durable Tasks and live execution.
//! A group's prerequisites precede every child. Its completion follows
//! every child. Separating start and finish avoids synthetic Tasks and
//! detects cycles that cross the tree and the dependency graph.
use super::{TaskBlocker, TaskBlockerKind, TaskItem, TaskItemStatus};
use std::collections::{HashMap, HashSet};

pub struct TaskNode<'a> {
    pub id: &'a str,
    pub parent: Option<&'a str>,
    pub prerequisites: &'a [String],
    pub status: &'a TaskItemStatus,
    pub blockers: &'a [TaskBlocker],
}

impl<'a> From<&'a TaskItem> for TaskNode<'a> {
    fn from(item: &'a TaskItem) -> Self {
        Self {
            id: &item.id,
            parent: item.parent_id.as_deref(),
            prerequisites: &item.depends_on,
            status: &item.status,
            blockers: &item.blockers,
        }
    }
}

#[derive(Default, Debug)]
pub struct TaskState<'a> {
    pub group: bool,
    pub ready: bool,
    pub completed: bool,
    /// Incomplete prerequisites, including those inherited from a group.
    pub waiting_on: Vec<&'a str>,
    /// First group holding this branch back, if any.
    pub held_by: Option<&'a str>,
    available: bool,
}

impl TaskState<'_> {
    pub fn executable(&self) -> bool {
        self.available && !self.group && !self.completed
    }
}

/// A failed graph check. Reference positions belong to the source Task,
/// independent of the order in which a caller edited the plan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskGraphError<'a> {
    InvalidId,
    MissingParent { task: &'a str },
    MissingPrerequisite { task: &'a str, index: usize },
    DuplicatePrerequisite { task: &'a str, index: usize },
    Cycle,
}

impl TaskGraphError<'_> {
    pub fn reason(self) -> &'static str {
        match self {
            Self::InvalidId => "empty or duplicate Task id",
            Self::MissingParent { .. } => "missing parent Task",
            Self::MissingPrerequisite { .. } | Self::DuplicatePrerequisite { .. } => {
                "missing or duplicate prerequisite"
            }
            Self::Cycle => "cycle in parent or prerequisite links",
        }
    }
}

pub struct TaskGraph<'a> {
    indices: HashMap<&'a str, usize>,
    states: Vec<TaskState<'a>>,
    error: Option<TaskGraphError<'a>>,
}

impl<'a> TaskGraph<'a> {
    pub fn new(items: &'a [TaskItem]) -> Self {
        Self::from_nodes(items.iter().map(TaskNode::from))
    }

    /// Writes require a valid graph. For legacy plans, isolate a missing
    /// reference or cycle to the affected branch. Duplicate identities
    /// make every read ambiguous.
    pub fn validate(&self) -> Result<(), &'static str> {
        self.validate_detailed().map_err(TaskGraphError::reason)
    }

    pub fn validate_detailed(&self) -> Result<(), TaskGraphError<'a>> {
        self.error.map_or(Ok(()), Err)
    }

    pub fn state(&self, id: &str) -> Option<&TaskState<'a>> {
        self.states.get(*self.indices.get(id)?)
    }

    pub fn from_nodes(nodes: impl Iterator<Item = TaskNode<'a>>) -> Self {
        let nodes: Vec<_> = nodes.collect();
        let count = nodes.len();
        let mut graph = Self {
            indices: HashMap::with_capacity(count),
            states: (0..count).map(|_| TaskState::default()).collect(),
            error: None,
        };
        for (index, node) in nodes.iter().enumerate() {
            if node.id.trim().is_empty() || graph.indices.insert(node.id, index).is_some() {
                graph.indices.clear();
                graph.error = Some(TaskGraphError::InvalidId);
                return graph;
            }
        }
        let mut edges = vec![Vec::new(); count * 2];
        let mut incoming = vec![0usize; count * 2];
        let mut add = |from: usize, to: usize| {
            edges[from].push(to);
            incoming[to] += 1;
        };
        for (i, node) in nodes.iter().enumerate() {
            add(i, i + count);
            if let Some(parent) = node.parent {
                if let Some(&p) = graph.indices.get(parent) {
                    add(p, i);
                    add(i + count, p + count);
                    graph.states[p].group = true;
                } else {
                    graph.error = Some(TaskGraphError::MissingParent { task: node.id });
                    graph.states[i].held_by = Some(parent);
                }
            }
            let mut seen = HashSet::new();
            for (index, id) in node.prerequisites.iter().enumerate() {
                match graph.indices.get(id.as_str()) {
                    None => {
                        graph.error = Some(TaskGraphError::MissingPrerequisite {
                            task: node.id,
                            index,
                        })
                    }
                    Some(_) if !seen.insert(id) => {
                        graph.error = Some(TaskGraphError::DuplicatePrerequisite {
                            task: node.id,
                            index,
                        })
                    }
                    Some(&d) => add(d + count, i),
                }
            }
        }
        let mut queue: Vec<_> = (0..count).filter(|&i| incoming[i] == 0).collect();
        let mut visited = 0;
        while let Some(vertex) = queue.pop() {
            visited += 1;
            if vertex < count {
                let node = &nodes[vertex];
                let mut waiting = Vec::new();
                let mut held = graph.states[vertex].held_by;
                if let Some(parent) = node.parent.and_then(|id| graph.state(id)) {
                    if !parent.available {
                        held = parent.held_by.or(node.parent);
                        waiting.clone_from(&parent.waiting_on);
                    }
                }
                for id in node.prerequisites {
                    if waiting.len() == 4 {
                        break;
                    }
                    if !graph.state(id).is_some_and(|s| s.completed)
                        && !waiting.contains(&id.as_str())
                    {
                        waiting.push(id.as_str());
                    }
                }
                let state = &mut graph.states[vertex];
                state.waiting_on = waiting;
                state.held_by = held;
                state.available = held.is_none()
                    && state.waiting_on.is_empty()
                    && *node.status != TaskItemStatus::Blocked
                    && (*node.status == TaskItemStatus::Completed
                        || node.blockers.iter().all(|b| {
                            b.kind == TaskBlockerKind::Dependency
                                && !node.prerequisites.is_empty()
                                && b.waiting_on
                                    .as_ref()
                                    .is_none_or(|id| node.prerequisites.contains(id))
                        }));
                state.ready = state.executable() && *node.status == TaskItemStatus::Pending;
                state.completed = state.available && *node.status == TaskItemStatus::Completed;
            }
            for &next in &edges[vertex] {
                if vertex >= count && next >= count && !graph.states[vertex - count].completed {
                    graph.states[next - count].completed = false;
                }
                incoming[next] -= 1;
                if incoming[next] == 0 {
                    queue.push(next);
                }
            }
        }
        if visited != count * 2 {
            graph.error = Some(TaskGraphError::Cycle);
            for (i, state) in graph.states.iter_mut().enumerate() {
                if incoming[i + count] > 0 {
                    state.completed = false;
                }
            }
        }
        graph
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn step(id: &str, parent: Option<&str>, deps: &[&str]) -> TaskItem {
        TaskItem {
            id: id.into(),
            parent_id: parent.map(str::to_owned),
            depends_on: deps.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn inherited_gates_and_early_reports_do_not_release_dependents() {
        let mut items = [
            step("gate", None, &[]),
            step("batch", None, &["gate"]),
            step("inner", Some("batch"), &[]),
            step("leaf", Some("inner"), &[]),
            step("after", None, &["batch"]),
            step("sibling", None, &[]),
        ];
        let graph = TaskGraph::new(&items);
        assert!(graph.validate().is_ok());
        assert_eq!(graph.state("leaf").unwrap().waiting_on, ["gate"]);
        assert_eq!(graph.state("leaf").unwrap().held_by, Some("batch"));
        assert!(graph.state("sibling").unwrap().ready);
        for item in &mut items[..3] {
            item.status = TaskItemStatus::Completed;
        }
        let graph = TaskGraph::new(&items);
        assert!(graph.state("leaf").unwrap().ready);
        assert!(!graph.state("batch").unwrap().completed);
        assert!(!graph.state("after").unwrap().ready);
        items[3].status = TaskItemStatus::Completed;
        assert!(TaskGraph::new(&items).state("after").unwrap().ready);
    }

    #[test]
    fn invalid_edges_and_cross_group_cycles_are_isolated() {
        for mut items in [
            vec![step("a", Some("a"), &[])],
            vec![step("a", Some("missing"), &[])],
            vec![step("a", None, &["b"]), step("b", Some("a"), &[])],
            vec![step("a", None, &[]), step("b", Some("a"), &["a"])],
            vec![
                step("a", None, &["b"]),
                step("b", None, &[]),
                step("c", Some("b"), &["a"]),
            ],
        ] {
            items.push(step("independent", None, &[]));
            let graph = TaskGraph::new(&items);
            assert!(graph.validate().is_err());
            assert!(!graph.state("a").unwrap().ready);
            assert!(graph.state("independent").unwrap().ready);
        }
    }

    #[test]
    fn prerequisite_diagnostics_preserve_the_shared_validation_reason() {
        for (dependencies, expected) in [
            (
                vec!["a", "x"],
                TaskGraphError::MissingPrerequisite {
                    task: "b",
                    index: 1,
                },
            ),
            (
                vec!["a", "a"],
                TaskGraphError::DuplicatePrerequisite {
                    task: "b",
                    index: 1,
                },
            ),
        ] {
            let items = [step("a", None, &[]), step("b", None, &dependencies)];
            let graph = TaskGraph::new(&items);
            assert_eq!(graph.validate_detailed(), Err(expected));
            assert_eq!(graph.validate(), Err("missing or duplicate prerequisite"));
        }
    }

    #[test]
    fn deep_nesting_is_iterative() {
        let items: Vec<_> = (0..12000)
            .map(|i: usize| TaskItem {
                id: i.to_string(),
                parent_id: i.checked_sub(1).map(|n| n.to_string()),
                ..Default::default()
            })
            .collect();
        let graph = TaskGraph::new(&items);
        graph.validate().unwrap();
        assert!(graph.state("11999").unwrap().ready);
        assert!(!graph.state("0").unwrap().ready);
    }
}
