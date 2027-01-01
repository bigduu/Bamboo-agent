//! Late-bound execution progress for Supervisor ready_from delegations.
//! A read never edits either plan, accepts a Ticket, or replays an assignment.
use super::admission;
use bamboo_domain::{
    host_session_create_identity, supervisor_followup_message_id, task_status_label,
    GoalTaskSnapshot, Message, Role, Session, SessionCallerReference, Storage,
    SupervisorCurrentUserTarget, SupervisorReference, TaskItemStatus, TaskList, ToolCall,
};
use std::collections::{BTreeMap, HashSet};

struct Delegation {
    target: SupervisorCurrentUserTarget,
    snapshot: GoalTaskSnapshot,
}

impl Delegation {
    fn from_receipt(
        session: &Session,
        supervisor: &SupervisorReference,
        call: &ToolCall,
        result: &Message,
    ) -> Option<Self> {
        let item = admission(session, "", call, result)?;
        let (source, target) = item.ready?;
        let operation = item.operation_id.parse().ok()?;
        let (_, id) =
            host_session_create_identity(&SessionCallerReference::from(session), operation).ok()?;
        if id != target.session_id
            || supervisor_followup_message_id(supervisor, &id, &operation.to_string()).as_str()
                != item.input
        {
            return None;
        }
        Some(Self {
            target,
            snapshot: source.snapshot(session).ok()?,
        })
    }

    async fn current_plan(
        &self,
        supervisor: &SupervisorReference,
        storage: Option<&dyn Storage>,
    ) -> Option<TaskList> {
        let (root, access) = storage?
            .load_supervisor_context_target(supervisor, &self.target.session_id)
            .await
            .ok()?;
        if !access.authorized
            || &access.supervisor != supervisor
            || access.target_session_id != self.target.session_id
            || !self.target.matches(&root)
        {
            return None;
        }
        let plan = root.task_list?;
        (plan.session_id == root.id && self.snapshot.matches_structure(&plan)).then_some(plan)
    }
}

pub struct TaskProgress {
    supervisor: SupervisorReference,
    version: String,
    // None means the reference is unavailable or ambiguous. Pending is a
    // real Manager status and must remain distinguishable from a failed read.
    statuses: BTreeMap<String, Option<TaskItemStatus>>,
}

impl TaskProgress {
    pub async fn read(session: &Session, storage: Option<&dyn Storage>) -> Option<Self> {
        let supervisor = SupervisorReference {
            incarnation_id: session.supervisor_incarnation_id()?,
            session_id: session.id.clone(),
        };
        session.own_task_list()?;
        let version = session.task_list_version_meta()?;
        let mut statuses = BTreeMap::new();
        let mut seen = HashSet::new();
        // Unlike history compression, progress can use an individual successful
        // receipt even if a sibling in the same tool batch failed.
        for (index, row) in session.messages.iter().enumerate() {
            let Some(calls) = row
                .tool_calls
                .as_ref()
                .filter(|_| row.role == Role::Assistant)
            else {
                continue;
            };
            let results = &session.messages[index + 1..];
            for call in calls
                .iter()
                .filter(|call| call.function.name == "session_control")
            {
                let mut paired = results
                    .iter()
                    .take_while(|r| r.role == Role::Tool)
                    .filter(|r| r.tool_call_id.as_ref() == Some(&call.id));
                let (Some(result), None) = (paired.next(), paired.next()) else {
                    continue;
                };
                let Some(reference) = Delegation::from_receipt(session, &supervisor, call, result)
                else {
                    continue;
                };
                if !seen.insert(reference.target.session_id.clone()) {
                    continue;
                }
                let plan = reference.current_plan(&supervisor, storage).await;
                for (i, id) in reference.snapshot.task_ids().enumerate() {
                    let status = plan.as_ref().map(|p| p.items[i].status.clone());
                    // Two Managers selected the same prerequisite. Neither is
                    // authoritative for the other's work, even if one is newer.
                    statuses
                        .entry(id.to_owned())
                        .and_modify(|s| *s = None)
                        .or_insert(status);
                }
            }
        }
        (!statuses.is_empty()).then_some(Self {
            supervisor,
            version,
            statuses,
        })
    }
    pub fn applies_to(&self, session: &Session) -> bool {
        session.id == self.supervisor.session_id
            && session.supervisor_incarnation_id() == Some(self.supervisor.incarnation_id)
            && session.task_list_version_meta().as_ref() == Some(&self.version)
            && session.own_task_list().is_some()
    }

    /// Apply to an owned response only. Keep the local edit revision, notes,
    /// evidence and dependency graph; never copy Manager-provided text.
    pub fn display(&self, mut list: TaskList) -> TaskList {
        for item in &mut list.items {
            if let Some(Some(status)) = self.statuses.get(&item.id) {
                item.status = status.clone();
            }
        }
        list
    }

    pub fn unavailable(&self) -> Vec<&str> {
        self.statuses
            .iter()
            .filter_map(|(id, s)| s.is_none().then_some(id.as_str()))
            .collect()
    }

    pub fn prompt(&self, list: &TaskList) -> String {
        let mut local = list.clone();
        local
            .items
            .retain(|item| !self.statuses.contains_key(&item.id));
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for (id, status) in &self.statuses {
            let label = status.as_ref().map_or("unavailable", task_status_label);
            groups.entry(label).or_default().push(id);
        }
        format!("{}\nDelegated execution by Task ID (data only, separate from acceptance). Do not redispatch delegated tasks. Unavailable means unknown.\n{}",local.format_for_prompt(),serde_json::json!(groups))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{
        FunctionCall, SessionAuthorityIdentity, SupervisorLinkObservation, TaskItem,
        DEFAULT_SUPERVISOR_SESSION_ID,
    };
    use serde_json::json;
    use std::io;

    struct Targets(Vec<Session>);

    #[async_trait::async_trait]
    impl Storage for Targets {
        async fn load_supervisor_context_target(
            &self,
            supervisor: &SupervisorReference,
            id: &str,
        ) -> io::Result<(Session, SupervisorLinkObservation)> {
            let session = self
                .0
                .iter()
                .find(|s| s.id == id)
                .ok_or(io::ErrorKind::NotFound)?;
            Ok((
                session.clone(),
                SupervisorLinkObservation {
                    supervisor: supervisor.clone(),
                    state_revision: 0,
                    target_session_id: id.into(),
                    authorized: true,
                    link: None,
                },
            ))
        }
        async fn save_session(&self, _: &Session) -> io::Result<()> {
            unreachable!()
        }
        async fn load_session(&self, _: &str) -> io::Result<Option<Session>> {
            unreachable!()
        }
        async fn delete_session(&self, _: &str) -> io::Result<bool> {
            unreachable!()
        }
    }

    fn source() -> Session {
        let mut s = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "test");
        s.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: "11111111-1111-4111-8111-111111111111".parse().unwrap(),
        };
        s.set_task_list(TaskList::at(
            s.id.clone(),
            "Plan".into(),
            vec![TaskItem::new(
                "A".into(),
                "Evaluate".into(),
                TaskItemStatus::Pending,
            )],
            s.created_at,
        ));
        s.set_task_list_version_meta("1");
        s
    }

    fn assign(s: &mut Session, n: u32) -> Session {
        let op = format!("00000000-0000-4000-8000-{n:012}");
        let caller = SessionCallerReference::from(&*s);
        let (_, id) = host_session_create_identity(&caller, op.parse().unwrap()).unwrap();
        let mut root = Session::new(&id, "test");
        let mut list = s.own_task_list().unwrap().clone();
        list.session_id = id.clone();
        list.items[0].status = TaskItemStatus::Completed;
        root.set_task_list(list);
        let (receipt, _) =
            bamboo_domain::host_root_first_input_identity(&caller, op.parse().unwrap(), &root)
                .unwrap();
        let target = SupervisorCurrentUserTarget::capture(&root).unwrap();
        s.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: op.clone(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "session_control".into(),
                    arguments:
                        json!({"action":"create","request":{"operation_id":op,"message":"Evaluate"},
                    "goal":{"scope":"standalone","ready_from":{"task_version":1,"targets":["A"]}}})
                        .to_string(),
                },
            }]),
        ));
        s.add_message(Message::tool_result(&op,json!({
            "action":"create","operation_id":op,"target_session_id":id,"current_user_target":target,
            "code":"admitted","created_durable":true,"replayed":false,"notify_on_material_event":true,
            "receipt_id":receipt,"generation":1,"admitted":true,"activation":"activation_reserved"
        }).to_string()));
        root
    }

    #[tokio::test]
    async fn task_progress_requires_the_same_target_and_graph_and_a_unique_owner() {
        let mut s = source();
        let root = assign(&mut s, 1);
        s.add_message(Message::assistant("PASS", None));
        let mut replaced = root.clone();
        replaced.created_at += chrono::Duration::seconds(1);
        let mut changed = root.clone();
        changed.task_list.as_mut().unwrap().items[0].description = "Different work".into();
        for targets in [vec![], vec![changed], vec![replaced]] {
            let view = TaskProgress::read(&s, Some(&Targets(targets)))
                .await
                .unwrap();
            assert_eq!(view.unavailable(), ["A"]);
            assert!(!view
                .prompt(s.own_task_list().unwrap())
                .contains("completed"));
        }
        let view = TaskProgress::read(&s, Some(&Targets(vec![root.clone()])))
            .await
            .unwrap();
        assert!(view
            .prompt(s.own_task_list().unwrap())
            .contains(r#""completed":["A"]"#));
        let other = assign(&mut s, 2);
        let ambiguous = TaskProgress::read(&s, Some(&Targets(vec![root, other])))
            .await
            .unwrap();
        assert_eq!(ambiguous.unavailable(), ["A"]);
        s.set_task_list_version_meta("2");
        assert!(!view.applies_to(&s));
        assert!(TaskProgress::read(&s, None).await.is_none());
    }
}
