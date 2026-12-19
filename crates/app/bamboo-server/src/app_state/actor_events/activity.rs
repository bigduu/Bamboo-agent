//! Bounded, process-local observations, independent of Actor replay and execution.
//! Readers see the latest window after a change, never a queue of tool payloads.
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;
use std::time::Instant;

use bamboo_domain::PublicActorSnapshotNode;
use bamboo_engine::external_agents::actor_event_stream::{
    ActorEventSourceOrder, ChildToolLabel, ChildToolObservation, ChildToolPhase, PublicActorEvent,
};
use serde::Serialize;
use tokio::sync::watch;

const MAX_CALLS: usize = 32;

#[derive(Clone, PartialEq, Eq, Hash, Serialize)]
pub(crate) struct Scope {
    actor_id: String,
    root_actor_id: String,
    parent_actor_id: String,
    activation_id: String,
    attempt: u64,
}

impl Scope {
    pub(crate) fn from_node(node: &PublicActorSnapshotNode) -> Option<Self> {
        let activation = node.activation.as_ref()?;
        Some(Self {
            actor_id: node.actor_id.clone(),
            root_actor_id: node.root_actor_id.clone(),
            parent_actor_id: node.parent_actor_id.clone()?,
            activation_id: activation.activation_id.clone(),
            attempt: activation.attempt,
        })
    }

    fn from_source(source: &PublicActorEvent) -> Option<Self> {
        let parent = source.parent_actor_id.as_ref()?;
        if [
            &source.actor_id,
            &source.root_actor_id,
            parent,
            &source.activation_id,
        ]
        .iter()
        .any(|id| id.is_empty() || id.len() > 256)
        {
            return None;
        }
        Some(Self {
            actor_id: source.actor_id.clone(),
            root_actor_id: source.root_actor_id.clone(),
            parent_actor_id: parent.clone(),
            activation_id: source.activation_id.clone(),
            attempt: source.attempt,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Running,
    Completed,
    Failed,
}

#[derive(Clone, Serialize)]
struct DisplayCall {
    id: String,
    label: ChildToolLabel,
    status: Status,
    duration_ms: Option<u64>,
}

struct Occurrence {
    key: String,
    start: Instant,
    display: DisplayCall,
}

#[derive(Serialize)]
pub(crate) struct Snapshot {
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(flatten)]
    scope: Scope,
    truncated: bool,
    calls: Vec<DisplayCall>,
}

struct Window {
    last: Option<ActorEventSourceOrder>,
    touched: Instant,
    calls: VecDeque<Occurrence>,
    // A late result can outlive a row. Stop admitting starts if this
    // bounded set fills; guessing a match would report a false completion.
    ambiguous: HashSet<String>,
    truncated: bool,
    changed: watch::Sender<()>,
}

impl Window {
    fn new() -> Self {
        Self {
            last: None,
            touched: Instant::now(),
            calls: VecDeque::new(),
            ambiguous: HashSet::new(),
            truncated: false,
            changed: watch::channel(()).0,
        }
    }

    fn update(&mut self, order: ActorEventSourceOrder, tool: Option<ChildToolObservation>) {
        if let Some(last) = self.last {
            if order.lease_epoch != last.lease_epoch || order <= last {
                return;
            }
            if order.execution_epoch != last.execution_epoch {
                // A restarted worker cannot finish a previous worker's calls.
                self.truncated |= !self.calls.is_empty();
                self.calls.clear();
                self.ambiguous.clear();
                self.changed.send_replace(());
            }
        }
        self.last = Some(order);
        let Some(tool) = tool else { return };
        let now = Instant::now();
        match tool.phase {
            ChildToolPhase::Started(label) => {
                if self.ambiguous.contains(&tool.key) {
                    return;
                }
                // Keep no pending row for a reused, still-live provider ID.
                if self
                    .calls
                    .iter()
                    .any(|call| call.key == tool.key && call.display.status == Status::Running)
                {
                    self.calls.retain(|call| {
                        call.key != tool.key || call.display.status != Status::Running
                    });
                    if self.ambiguous.len() < MAX_CALLS {
                        self.ambiguous.insert(tool.key);
                    }
                    self.truncated = true;
                    self.changed.send_replace(());
                    return;
                }
                if self.ambiguous.len() >= MAX_CALLS {
                    return;
                }
                if self.calls.len() == MAX_CALLS {
                    if let Some(call) = self.calls.pop_front() {
                        if call.display.status == Status::Running {
                            self.ambiguous.insert(call.key);
                        }
                    }
                    self.truncated = true;
                }
                self.calls.push_back(Occurrence {
                    key: tool.key,
                    start: now,
                    display: DisplayCall {
                        id: uuid::Uuid::new_v4().to_string(),
                        label,
                        status: Status::Running,
                        duration_ms: None,
                    },
                });
            }
            ChildToolPhase::Finished { success } => {
                let Some(call) = self
                    .calls
                    .iter_mut()
                    .rev()
                    .find(|call| call.key == tool.key)
                else {
                    return;
                };
                if call.display.status != Status::Running {
                    return;
                }
                call.display.status = if success {
                    Status::Completed
                } else {
                    Status::Failed
                };
                call.display.duration_ms = Some(now.duration_since(call.start).as_millis() as u64);
            }
        }
        self.touched = now;
        self.changed.send_replace(());
    }
}

#[derive(Default)]
pub(crate) struct ActivityHub {
    windows: Mutex<HashMap<Scope, Window>>,
}

fn window(windows: &mut HashMap<Scope, Window>, scope: Scope) -> Option<&mut Window> {
    if windows.len() >= super::MAX_CHANNELS && !windows.contains_key(&scope) {
        let oldest = windows
            .iter()
            .filter(|(_, w)| w.changed.receiver_count() == 0)
            .min_by_key(|(_, w)| w.touched)
            .map(|(key, _)| key.clone())?;
        windows.remove(&oldest);
    }
    Some(windows.entry(scope).or_insert_with(Window::new))
}

impl ActivityHub {
    pub(super) fn observe(&self, source: &PublicActorEvent, tool: Option<ChildToolObservation>) {
        let Some(scope) = Scope::from_source(source) else {
            return;
        };
        let mut windows = self.windows.lock().unwrap_or_else(|e| e.into_inner());
        // Remember a lifecycle even before the first tool. A late event
        // from an earlier worker epoch must not create the first row.
        let entry = match tool.as_ref().map(|item| &item.phase) {
            Some(ChildToolPhase::Finished { .. }) => windows.get_mut(&scope),
            _ => window(&mut windows, scope),
        };
        if let Some(entry) = entry {
            entry.update(source.source_order, tool);
        }
    }

    pub(crate) fn subscribe(&self, scope: Scope) -> Option<watch::Receiver<()>> {
        let mut windows = self.windows.lock().unwrap_or_else(|e| e.into_inner());
        Some(window(&mut windows, scope)?.changed.subscribe())
    }

    pub(crate) fn snapshot(&self, scope: &Scope) -> Option<Snapshot> {
        let windows = self.windows.lock().unwrap_or_else(|e| e.into_inner());
        let entry = windows.get(scope)?;
        Some(Snapshot {
            kind: "child_activity",
            scope: scope.clone(),
            truncated: entry.truncated,
            calls: entry
                .calls
                .iter()
                .map(|call| call.display.clone())
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::AgentEvent;
    use bamboo_engine::external_agents::actor_event_stream::PublicActorEventClass;

    fn source(sequence: u64) -> PublicActorEvent {
        PublicActorEvent {
            actor_id: "child".into(),
            root_actor_id: "root".into(),
            parent_actor_id: Some("root".into()),
            activation_id: "activation".into(),
            attempt: 1,
            event_id: "PRIVATE-EVENT".into(),
            class: PublicActorEventClass::Ephemeral,
            source_order: ActorEventSourceOrder {
                lease_epoch: 1,
                execution_epoch: 1,
                sequence,
            },
        }
    }

    fn start(id: u64) -> Option<ChildToolObservation> {
        ChildToolObservation::project(&AgentEvent::ToolStart {
            tool_call_id: format!("PRIVATE-ID-{id}"),
            tool_name: "Read".into(),
            arguments: serde_json::json!({"path":"PRIVATE-PATH"}),
        })
    }

    fn failed(id: u64) -> Option<ChildToolObservation> {
        ChildToolObservation::project(&AgentEvent::ToolError {
            tool_call_id: format!("PRIVATE-ID-{id}"),
            error: "PRIVATE-ERROR".into(),
        })
    }

    #[test]
    fn child_activity_correlates_only_current_ordered_occurrences() {
        let hub = ActivityHub::default();
        let scope = Scope::from_source(&source(1)).unwrap();
        hub.observe(&source(1), start(1));
        hub.observe(&source(2), start(2));
        let mut interest = hub.subscribe(scope.clone()).unwrap();
        let mut foreign = source(3);
        foreign.activation_id = "other".into();
        hub.observe(&foreign, failed(1));
        foreign = source(3);
        foreign.attempt += 1;
        hub.observe(&foreign, failed(1));
        foreign = source(3);
        foreign.source_order.lease_epoch += 1;
        hub.observe(&foreign, failed(1));
        hub.observe(&source(1), failed(1));
        hub.observe(&source(3), failed(9));
        assert!(!interest.has_changed().unwrap());
        hub.observe(&source(4), failed(1));
        assert!(interest.has_changed().unwrap());
        interest.borrow_and_update();
        hub.observe(&source(5), failed(1));
        assert!(!interest.has_changed().unwrap());
        let snapshot = hub.snapshot(&scope).unwrap();
        assert_eq!(snapshot.calls.len(), 2);
        assert!(snapshot.calls[0].status == Status::Failed);
        assert!(snapshot.calls[0].duration_ms.is_some());
        assert!(snapshot.calls[1].status == Status::Running);
        assert!(snapshot.calls[1].duration_ms.is_none());
        assert!(!serde_json::to_string(&snapshot)
            .unwrap()
            .contains("PRIVATE"));
        let mut restarted = source(1);
        restarted.source_order.execution_epoch += 1;
        hub.observe(&restarted, None);
        hub.observe(&source(6), start(3));
        assert!(hub.snapshot(&scope).unwrap().calls.is_empty());
    }

    #[test]
    fn child_activity_rejects_old_worker_and_ambiguous_call_ids() {
        let hub = ActivityHub::default();
        let scope = Scope::from_source(&source(1)).unwrap();
        let mut current = source(1);
        current.source_order.execution_epoch = 2;
        hub.observe(&current, None);
        hub.observe(&source(10), start(99));
        assert!(hub.snapshot(&scope).unwrap().calls.is_empty());
        for sequence in [2, 3, 4] {
            current.source_order.sequence = sequence;
            hub.observe(&current, start(1));
        }
        current.source_order.sequence = 5;
        hub.observe(&current, failed(1));
        let snapshot = hub.snapshot(&scope).unwrap();
        assert!(snapshot.calls.is_empty() && snapshot.truncated);
    }

    #[test]
    fn child_activity_late_results_cannot_complete_reused_evicted_ids() {
        let hub = ActivityHub::default();
        let scope = Scope::from_source(&source(1)).unwrap();
        for id in 1..=(MAX_CALLS as u64 + 1) {
            hub.observe(&source(id), start(id));
        }
        hub.observe(&source(100), start(1));
        hub.observe(&source(101), failed(1));
        let snapshot = hub.snapshot(&scope).unwrap();
        assert!(snapshot.truncated && snapshot.calls.iter().all(|c| c.status == Status::Running));
        for id in 102..=1000 {
            hub.observe(&source(id), start(id));
        }
        assert_eq!(
            hub.windows.lock().unwrap()[&scope].ambiguous.len(),
            MAX_CALLS
        );
    }

    #[test]
    fn child_activity_reconnects_to_bounded_state_without_pinning_idle_windows() {
        let hub = ActivityHub::default();
        let scope = Scope::from_source(&source(1)).unwrap();
        let interest = hub.subscribe(scope.clone()).unwrap();
        for id in 1..=1000 {
            hub.observe(&source(2 * id), start(id));
            if id < 1000 {
                hub.observe(&source(2 * id + 1), failed(id));
            }
        }
        assert!(interest.has_changed().unwrap());
        let snapshot = hub.snapshot(&scope).unwrap();
        assert_eq!(snapshot.calls.len(), MAX_CALLS);
        assert!(snapshot.truncated);
        let last = snapshot.calls.last().unwrap().id.clone();
        drop(interest);
        hub.observe(&source(2001), failed(1000));
        let _active = hub.subscribe(scope.clone()).unwrap();
        for index in 0..=super::super::MAX_CHANNELS {
            let mut other = source(1);
            other.actor_id = format!("child-{index}");
            hub.observe(&other, start(1));
        }
        assert_eq!(
            hub.windows.lock().unwrap().len(),
            super::super::MAX_CHANNELS
        );
        let reopened = hub.snapshot(&scope).unwrap();
        let call = reopened.calls.last().unwrap();
        assert_eq!(call.id, last);
        assert!(call.status == Status::Failed);
    }
}
