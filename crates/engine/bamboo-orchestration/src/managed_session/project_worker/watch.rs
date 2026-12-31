//! Durable selectors for commands the Manager actually issued. The Inbox
//! owns delivery and replay. Nothing in this projection grants peer access.
use super::{agenda::WorkerAction, progress};
use bamboo_domain::{ProjectId, Session, SessionCallerReference, SessionMessageId};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const WATCHES: &str = "runtime.project_worker_watches_v1";
pub const LIMIT: usize = 64;
pub const NOTICE: &str = "project_worker_progress_v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watch {
    pub worker: String,
    pub operation: String,
    pub input: String,
    pub sequence: u64,
    pub first: bool,
    pub issued: chrono::DateTime<chrono::Utc>,
    owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reported: Option<SessionMessageId>,
}

fn owner(manager: &Session) -> String {
    SessionMessageId::stable(
        "manager-watch-owner",
        &json!([
            SessionCallerReference::from(manager),
            manager.project_id_meta()
        ]),
    )
    .to_string()
}

pub fn current(manager: &Session) -> Vec<Watch> {
    let Some(raw) = manager.metadata.get(WATCHES) else {
        return vec![];
    };
    let Ok(mut watches) = serde_json::from_str::<Vec<Watch>>(raw) else {
        return vec![];
    };
    let identity = owner(manager);
    watches.truncate(LIMIT);
    watches.retain(|watch| watch.owner == identity);
    watches
}

// Called only for a successful, admitted native tool on the executing turn.
// Lookup, inspection and historical replay never request observation.
pub fn enroll(manager: &mut Session, result: &str) -> Vec<String> {
    let Ok(reply) = serde_json::from_str::<Value>(result) else {
        return vec![];
    };
    let (first, rows) = match reply["action"].as_str() {
        Some("create_session") if reply["replayed"] == false => {
            (true, std::slice::from_ref(&reply))
        }
        Some("followup_sessions") => (
            false,
            reply["results"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default(),
        ),
        _ => return vec![],
    };
    let mut overflow = Vec::new();
    let mut watches = current(manager);
    let mut changed = false;
    for row in rows.iter().take(super::MAX_FOLLOWUPS) {
        if row["admitted"] != true || row["activation"] == "delivery_not_pending" {
            continue;
        }
        let (Some(worker), Some(input), Some(sequence), Some(operation)) = (
            row[if first {
                "target_session_id"
            } else {
                "session_id"
            }]
            .as_str(),
            row[if first { "receipt_id" } else { "message_id" }].as_str(),
            row[if first {
                "generation"
            } else {
                "inbox_sequence"
            }]
            .as_u64(),
            row["operation_id"].as_str(),
        ) else {
            continue;
        };
        if worker.is_empty()
            || worker.len() > 128
            || worker == manager.id
            || operation.len() != 36
            || sequence == 0
            || SessionMessageId::parse(input.to_owned()).is_err()
            || watches
                .iter()
                .any(|w| w.worker == worker && w.sequence >= sequence)
        {
            continue;
        }
        watches.retain(|w| w.worker != worker);
        if watches.len() == LIMIT {
            // Prefer reclaiming a result the Manager already received. Never
            // evict an outstanding instruction to make room for a newer one.
            let Some(slot) = watches.iter().position(|entry| entry.finished(manager)) else {
                overflow.push(worker.to_owned());
                continue;
            };
            watches.remove(slot);
        }
        watches.push(Watch {
            worker: worker.into(),
            operation: operation.into(),
            input: input.into(),
            sequence,
            first,
            issued: chrono::Utc::now(),
            owner: owner(manager),
            reported: None,
        });
        changed = true;
    }
    if changed {
        manager
            .metadata
            .insert(WATCHES.into(), json!(watches).to_string());
    }
    overflow
}

/// Exact input address to observed notice address, captured from the
/// authorized Worker read. A changed condition alone might mean the Worker
/// needs input, has resumed, or has actually completed.
pub type Observed = std::collections::BTreeMap<String, SessionMessageId>;

/// Runs inside the same conditional checkpoint as the explicit wait result.
/// A later wait can overwrite LAST_WAIT without losing the delivery proof.
pub fn acknowledge(manager: &mut Session, observed: &Observed) {
    if !observed.is_empty() {
        checkpoint(manager, |entry| observed.get(&entry.input).cloned());
    }
}

/// A terminal Inbox admission and the corresponding observation share one
/// Session checkpoint. Do not rely on the bounded Inbox cursor for retirement.
/// A question, stale input or notice for a replacement lifetime cannot match.
pub fn acknowledge_admission(manager: &mut Session, id: &SessionMessageId) {
    if manager
        .session_inbox_admission()
        .is_some_and(|s| s.contains(id))
    {
        checkpoint(manager, |entry| {
            (entry.terminal_id() == *id).then(|| id.clone())
        });
    }
}

fn checkpoint(manager: &mut Session, observed: impl Fn(&Watch) -> Option<SessionMessageId>) {
    let mut watches = current(manager);
    let mut changed = false;
    for entry in &mut watches {
        let Some(notice) = observed(entry) else {
            continue;
        };
        if entry.reported.as_ref() != Some(&notice)
            && (notice == entry.terminal_id() || !entry.finished(manager))
        {
            entry.reported = Some(notice);
            changed = true;
        }
    }
    if changed {
        manager
            .metadata
            .insert(WATCHES.into(), json!(watches).to_string());
    }
}

impl Watch {
    fn notice_id(&self, action: WorkerAction, occurrence: Option<String>) -> SessionMessageId {
        SessionMessageId::stable(
            NOTICE,
            &json!([
                self.owner,
                self.worker,
                self.input,
                self.sequence,
                action.as_str(),
                occurrence
            ]),
        )
    }

    pub(in crate::managed_session) fn terminal_id(&self) -> SessionMessageId {
        self.notice_id(WorkerAction::ReviewResult, None)
    }

    pub fn finished(&self, manager: &Session) -> bool {
        let terminal = self.terminal_id();
        self.reported.as_ref() == Some(&terminal)
            || manager
                .session_inbox_admission()
                .is_some_and(|state| state.contains(&terminal))
    }

    pub fn notice(
        &self,
        caller: &SessionCallerReference,
        project: &ProjectId,
        worker: &Session,
        live: Option<&str>,
    ) -> Option<(SessionMessageId, WorkerAction)> {
        let action = WorkerAction::observe(worker, live);
        if !matches!(
            action,
            WorkerAction::ReviewResult | WorkerAction::RouteInput
        ) {
            return None;
        }
        let change = progress::condition(caller, project, worker, live)?;
        // One terminal notice per instruction, independent of later unrelated
        // runs. A new human-input occurrence has its own address.
        let occurrence = (action == WorkerAction::RouteInput).then_some(change.target);
        let id = self.notice_id(action, occurrence);
        (self.reported.as_ref() != Some(&id)).then_some((id, action))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn saturation_reports_the_unwatched_target_and_keeps_pending_instructions() {
        let mut manager = Session::new("pm", "local");
        for i in 0..=LIMIT {
            let worker = format!("worker-{i}");
            let reply = json!({
                "action":"create_session", "operation_id":"00000000-0000-0000-0000-000000000001",
                "target_session_id":worker, "receipt_id":format!("input-{i}"),
                "generation":1, "admitted":true, "replayed":false
            });
            let missing = enroll(&mut manager, &reply.to_string());
            if i == LIMIT {
                assert_eq!(missing, [worker]);
            } else {
                assert!(missing.is_empty());
            }
        }
        let entries = current(&manager);
        assert_eq!(entries.len(), LIMIT);
        assert_eq!(entries[0].worker, "worker-0");
        let mut observed = Observed::new();
        for entry in &entries {
            observed.insert(
                entry.input.clone(),
                entry.notice_id(WorkerAction::ReviewResult, None),
            );
        }
        let question = &entries[0];
        observed.insert(
            question.input.clone(),
            question.notice_id(WorkerAction::RouteInput, Some("prompt".into())),
        );
        acknowledge(&mut manager, &observed);
        let mut restored: Session = serde_json::from_value(json!(manager)).unwrap();
        let entries = current(&restored);
        assert!(!entries[0].finished(&restored));
        assert!(entries[1..].iter().all(|w| w.finished(&restored)));
        let reply = json!({
            "action":"create_session", "operation_id":"00000000-0000-0000-0000-000000000002",
            "target_session_id":"new", "receipt_id":"new-input",
            "generation":1, "admitted":true, "replayed":false
        });
        assert!(enroll(&mut restored, &reply.to_string()).is_empty());
        assert_eq!(current(&restored)[0].worker, "worker-0");
        assert_eq!(current(&restored).last().unwrap().worker, "new");
    }

    #[test]
    fn automatic_retirement_survives_cursor_rotation_and_restart() {
        let mut manager = Session::new("pm", "test");
        let reply = json!({"action":"create_session","operation_id":"00000000-0000-0000-0000-000000000001",
            "target_session_id":"worker","receipt_id":"first","generation":1,"admitted":true,"replayed":false});
        enroll(&mut manager, &reply.to_string());
        let watch = current(&manager).remove(0);
        let terminal = watch.terminal_id();
        acknowledge_admission(&mut manager, &terminal);
        assert!(!current(&manager)[0].finished(&manager), "not admitted");
        let question = watch.notice_id(WorkerAction::RouteInput, Some("ask".into()));
        manager
            .session_inbox_admission_mut()
            .record(question.clone(), 1);
        acknowledge_admission(&mut manager, &question);
        assert!(!current(&manager)[0].finished(&manager), "pending decision");
        manager
            .session_inbox_admission_mut()
            .record(terminal.clone(), 2);
        acknowledge_admission(&mut manager, &terminal);
        for i in 0..bamboo_domain::SESSION_INBOX_ADMITTED_CAPACITY {
            let id = SessionMessageId::parse(format!("unrelated-{i}")).unwrap();
            manager
                .session_inbox_admission_mut()
                .record(id, 3 + i as u64);
        }
        let restored: Session = serde_json::from_value(json!(manager)).unwrap();
        assert!(!restored
            .session_inbox_admission()
            .unwrap()
            .contains(&terminal));
        assert!(current(&restored)[0].finished(&restored));
    }

    #[test]
    fn enrollment_is_scoped_and_only_advances_on_admission() {
        let mut pm = Session::new("pm", "test");
        let mut create = json!({"action":"create_session","operation_id":"00000000-0000-0000-0000-000000000001",
            "target_session_id":"worker", "receipt_id":"first","generation":1,"admitted":true,"replayed":false});
        enroll(&mut pm, &create.to_string());
        let mut saved = pm.clone();
        let follow = json!({"action":"followup_sessions","results":[
            {"operation_id":create["operation_id"],"session_id":"worker","message_id":"second","admitted":true,"inbox_sequence":2},
            {"operation_id":create["operation_id"],"session_id":"other","message_id":"third","admitted":false,"inbox_sequence":1}
        ]});
        enroll(&mut pm, &follow.to_string());
        enroll(&mut pm, &create.to_string());
        assert_eq!(current(&pm).len(), 1);
        assert_eq!(current(&pm)[0].input, "second");
        assert_eq!(current(&saved)[0].input, "first");
        saved.root_tool_authority_revision += 1;
        assert!(current(&saved).is_empty());
        create["replayed"] = json!(true);
        enroll(&mut saved, &create.to_string());
        assert!(current(&saved).is_empty());
    }
}
