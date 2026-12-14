use super::*;
use bamboo_domain::{ConditionKind as Kind, ConditionWait, Observation as Obs};
use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
use bamboo_orchestration::managed_session::project_worker::progress;
use bamboo_orchestration::ticket_progress;
use bamboo_tickets::{RequestKind, RequestStatus};

#[async_trait::async_trait]
impl HostConditions for TicketApplication {
    fn subscribe_tickets(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        Some(self.ticket_changes.subscribe())
    }

    async fn observe(
        &self,
        session: &Session,
        plan: &ConditionWait,
        values: &mut [Obs],
        evidence: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
    ) {
        if plan.conditions.iter().any(|c| c.kind.forge()) {
            crate::handlers::agent::worktrees::delivery::observe(session, plan, values, evidence)
                .await;
        }
        if plan
            .conditions
            .iter()
            .any(|c| c.kind == Kind::WorkerChanged)
        {
            self.observe_project_workers(session, plan, values).await;
        }
        if !plan.conditions.iter().any(|c| {
            matches!(
                c.kind,
                Kind::TicketChanged
                    | Kind::TicketAccepted
                    | Kind::ApprovalResolved
                    | Kind::QuestionAnswered
            )
        }) {
            return;
        }
        let caller = SessionCallerReference::from(session);
        let Ok((service, _)) = self.authority(coordinator()).await else {
            return;
        };
        let Ok((_, snapshot)) = service.published() else {
            return;
        };
        let manager = if let Some(incarnation) = session.supervisor_incarnation_id() {
            if session.id != snapshot.binding.supervisor_session_id
                || snapshot.binding.scope_id != format!("supervisor/{incarnation}")
            {
                return;
            }
            None
        } else {
            let Ok(project) = self.verify_project_manager(&caller).await else {
                return;
            };
            Some(project.id)
        };
        for (c, v) in plan.conditions.iter().zip(values) {
            let scoped = |id: &str| {
                manager
                    .as_ref()
                    .is_none_or(|project| snapshot.project.links.get(id) == Some(project))
            };
            match c.kind {
                Kind::TicketChanged => {
                    let Some(id) = ticket_progress::ticket_id(&c.target).filter(|id| scoped(id))
                    else {
                        continue;
                    };
                    if let Some(ticket) = snapshot.tickets.get(id) {
                        *v = ticket_progress::observe(&caller, &snapshot, ticket, &c.target);
                    }
                }
                Kind::TicketAccepted if scoped(&c.target) => {
                    let Some(ticket) = snapshot.tickets.get(&c.target) else {
                        continue;
                    };
                    *v = match ticket.state {
                        WorkState::Accepted if ticket.accepted_submission.is_some() => {
                            Obs::Satisfied
                        }
                        WorkState::Cancelled => Obs::Failed,
                        _ => Obs::Pending,
                    }
                }
                Kind::ApprovalResolved | Kind::QuestionAnswered => {
                    let Some(request) = snapshot.requests.get(&c.target) else {
                        continue;
                    };
                    if !scoped(&request.work_id)
                        || !matches!(
                            (&c.kind, &request.kind),
                            (Kind::ApprovalResolved, RequestKind::Approval { .. })
                                | (Kind::QuestionAnswered, RequestKind::Question)
                        )
                    {
                        continue;
                    }
                    if !snapshot.tickets.get(&request.work_id).is_some_and(|t| {
                        t.generation == request.generation
                            && t.contract_revision == request.contract_revision
                    }) {
                        *v = Obs::RevisionChanged;
                        continue;
                    }
                    *v = match request.status {
                        RequestStatus::Open => Obs::Pending,
                        RequestStatus::Answered
                        | RequestStatus::Approved
                        | RequestStatus::Consumed
                        | RequestStatus::Denied => Obs::Satisfied,
                        _ => Obs::Failed,
                    }
                }
                _ => {}
            }
        }
    }
}

impl TicketApplication {
    // Links are optional, ephemeral navigation hints for the selected Manager.
    // Validate saved cursors here rather than decoding them in the client.
    pub(crate) async fn wait_routes(&self, session: &Session, view: &Value) -> Option<Value> {
        if !session.is_project_manager_session() {
            return None;
        }
        let plan: ConditionWait = serde_json::from_value(
            view.pointer("/wait/until")
                .or_else(|| view.pointer("/last_wait/request"))?
                .clone(),
        )
        .ok()?;
        bamboo_orchestration::conditions::validate(&plan).ok()?;
        let caller = SessionCallerReference::from(session);
        let project = self.verify_project_manager(&caller).await.ok()?;
        let mut worker_values = vec![Obs::Unavailable; plan.conditions.len()];
        if plan
            .conditions
            .iter()
            .any(|c| c.kind == Kind::WorkerChanged)
        {
            self.observe_project_workers(session, &plan, &mut worker_values)
                .await;
        }
        let board = if plan.conditions.iter().any(|c| {
            matches!(
                c.kind,
                Kind::TicketChanged
                    | Kind::TicketAccepted
                    | Kind::QuestionAnswered
                    | Kind::ApprovalResolved
            )
        }) {
            self.authority(coordinator())
                .await
                .ok()
                .and_then(|(service, _)| service.published().ok())
                .map(|(_, s)| s)
        } else {
            None
        };
        let routes: Vec<_> = plan
            .conditions
            .iter()
            .zip(worker_values)
            .filter_map(|(condition, observation)| {
                let target = &condition.target;
                let kind = condition.kind;
                if kind == Kind::WorkerChanged
                    && matches!(observation, Obs::Pending | Obs::Satisfied)
                {
                    return Some(json!({
                        "kind": kind, "target": target, "session_id": progress::session_id(target)?
                    }));
                }
                let snapshot = board.as_ref()?;
                let id = match kind {
                    Kind::TicketChanged => ticket_progress::ticket_id(target)?,
                    Kind::TicketAccepted => target.as_str(),
                    Kind::QuestionAnswered | Kind::ApprovalResolved => {
                        let request = snapshot.requests.get(target)?;
                        let ticket = snapshot.tickets.get(&request.work_id)?;
                        if request.status != RequestStatus::Open
                            || request.generation != ticket.generation
                            || request.contract_revision != ticket.contract_revision
                            || (kind == Kind::QuestionAnswered)
                                != matches!(request.kind, RequestKind::Question)
                        {
                            return None;
                        }
                        &request.work_id
                    }
                    _ => return None,
                };
                let ticket = snapshot.tickets.get(id)?;
                if snapshot.project.links.get(id) != Some(&project.id) || ticket.archived {
                    return None;
                }
                if kind == Kind::TicketChanged
                    && !matches!(
                        ticket_progress::observe(&caller, snapshot, ticket, target),
                        Obs::Pending | Obs::Satisfied
                    )
                {
                    return None;
                }
                Some(json!({"kind": kind, "target": target, "ticket_id": id}))
            })
            .collect();
        let current = self.verify_project_manager(&caller).await.ok()?;
        (current.id == project.id && current.revision == project.revision && !routes.is_empty())
            .then(|| json!({"project_id":project.id,"items":routes}))
    }

    // Independent Roots do not share a Child tree or require a Ticket service.
    async fn observe_project_workers(
        &self,
        session: &Session,
        plan: &ConditionWait,
        values: &mut [Obs],
    ) {
        let caller = SessionCallerReference::from(session);
        let Ok(project) = self.verify_project_manager(&caller).await else {
            return;
        };
        let Ok(host) = self.project_work_host() else {
            return;
        };
        // At most eight lanes. A slow peer read must not consume the
        // observation window of each subsequent Worker in turn.
        let reads = plan
            .conditions
            .iter()
            .zip(values.iter_mut())
            .filter(|(condition, _)| condition.kind == Kind::WorkerChanged)
            .map(|(condition, value)| {
                let (caller, project) = (&caller, &project);
                async move {
                    let Some(id) = progress::session_id(&condition.target) else {
                        return;
                    };
                    if sessions::validate_session_target(id).is_err() || id == caller.session_id {
                        return;
                    }
                    let Ok(worker) = self.storage.load_same_project_root_peer(caller, id).await
                    else {
                        return;
                    };
                    if followups::admitted_worker_reference(host, caller, project, &worker)
                        .await
                        .is_ok()
                    {
                        let live = self.project_worker_run(&worker).await;
                        *value = progress::observe(
                            caller,
                            &project.id,
                            &worker,
                            &condition.target,
                            live.as_deref(),
                        );
                    }
                }
            });
        futures::future::join_all(reads).await;
        if !matches!(self.verify_project_manager(&caller).await, Ok(latest) if latest.id == project.id && latest.revision == project.revision)
        {
            for (condition, value) in plan.conditions.iter().zip(values) {
                if condition.kind == Kind::WorkerChanged {
                    *value = Obs::Unavailable;
                }
            }
        }
    }
}

impl TicketApplication {
    /// The UI can display worker progress without decoding any condition
    /// cursor. Explicit routes and one-turn delegations share the same proof.
    pub(crate) async fn scoped_progress(&self, session: &Session, view: &Value) -> Option<Value> {
        use bamboo_orchestration::managed_session::project_worker::{agenda::WorkerAction, watch};
        use bamboo_orchestration::scoped_actions::worker;
        if !session.is_project_manager_session() {
            return None;
        }
        let caller = SessionCallerReference::from(session);
        let project = self.verify_project_manager(&caller).await.ok()?;
        let host = self.project_work_host().ok()?;
        let explicit = view.pointer("/wait_routes/items").and_then(Value::as_array);
        let mut workers = Vec::new();
        let mut seen = BTreeSet::new();
        let mut items = Vec::new();
        for route in explicit.into_iter().flatten().take(8) {
            if let Some(id) = route["session_id"].as_str() {
                if seen.insert(id.to_owned()) {
                    workers.push(id.to_owned());
                }
            } else if let Some(id) = route["ticket_id"].as_str() {
                let key = SessionMessageId::stable(
                    "ticket-navigation-v2",
                    &json!([caller, project.id, route]),
                );
                let input = matches!(
                    route["kind"].as_str(),
                    Some("question_answered" | "approval_resolved")
                );
                items.push(json!({"target_kind":"ticket","target_id":id,"display":id,
                    "action":if input {"route_input"} else {"inspect_status"},
                    "responsible":if input {"user"} else {"project_manager"},"allowed":!input,"reason":route["kind"],
                    "reference":key,"expires_at":chrono::Utc::now()+chrono::Duration::minutes(2)}));
            }
        }
        for w in watch::current(session).into_iter().rev() {
            if seen.insert(w.worker.clone()) {
                workers.push(w.worker);
            }
        }
        for group in workers.chunks(4) {
            let reads = group.iter().map(|id| {
                let (caller, project) = (&caller, &project);
                async move {
                    sessions::validate_session_target(id).ok()?;
                    let target = self
                        .storage
                        .load_same_project_root_peer(caller, id)
                        .await
                        .ok()?;
                    followups::admitted_worker_reference(host, caller, project, &target)
                        .await
                        .ok()?;
                    let live = self.project_worker_run(&target).await;
                    let condition =
                        progress::condition(caller, &project.id, &target, live.as_deref())?;
                    let action = WorkerAction::observe(&target, live.as_deref());
                    Some(json!(worker(
                        caller,
                        &project.id,
                        &target,
                        action,
                        &condition.target,
                        chrono::Utc::now()
                    )))
                }
            });
            items.extend(futures::future::join_all(reads).await.into_iter().flatten());
        }
        let current = self.verify_project_manager(&caller).await.ok()?;
        (current.id == project.id && current.revision == project.revision)
            .then(|| json!({"project_id":project.id,"items":items}))
    }
}
