use super::*;
use bamboo_domain::{ConditionKind as Kind, ConditionWait, Observation as Obs};
use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
use bamboo_orchestration::managed_session::project_worker::{progress, watch};
use bamboo_orchestration::{
    scoped_actions::{self, ScopedAction},
    ticket_progress,
};
use bamboo_tickets::{RequestKind, RequestStatus};

#[async_trait::async_trait]
impl HostConditions for TicketApplication {
    fn project_activity_hold(&self, session: &Session) -> Option<tokio::sync::watch::Receiver<()>> {
        self.project_admission.hold(session)
    }

    async fn delivery_access(&self, plan: &ConditionWait) -> bool {
        crate::handlers::agent::worktrees::delivery::configured(plan).await
    }
    fn subscribe_tickets(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        Some(self.ticket_changes.subscribe())
    }

    async fn coding_handoff(
        &self,
        session: &mut Session,
        run_id: &str,
        room: bool,
    ) -> Option<String> {
        correction::handoff(self, session, run_id, room).await
    }

    async fn objective_decision(
        &self,
        session: &mut Session,
    ) -> bamboo_orchestration::autonomy::Decision {
        use bamboo_orchestration::autonomy::{self, Decision};
        let Some(incarnation) = session.supervisor_incarnation_id() else {
            return Decision::Stop;
        };
        let Ok((service, _)) = self.authority(coordinator()).await else {
            return Decision::Stop;
        };
        let config = self.config.read().await;
        if !config.features.ticket_mutation || !config.features.ticket_dispatch {
            return Decision::Stop;
        }
        let capacity = config
            .features
            .work_execution
            .max_parallel
            .map_or(usize::MAX, |n| n.get() as usize);
        drop(config);
        let Ok(Some(current)) = self.storage.load_root_authority(&session.id).await else {
            return Decision::Stop;
        };
        if !SessionCallerReference::from(&*session).matches_session(&current)
            || !autonomy::same_objective(session, &current)
        {
            return Decision::Stop;
        }
        let Ok((_, board)) = service.published() else {
            return Decision::Stop;
        };
        if board.binding.scope_id != format!("supervisor/{incarnation}") {
            return Decision::Stop;
        }
        autonomy::reconcile(session, &board, capacity)
    }

    async fn observe(
        &self,
        session: &Session,
        plan: &ConditionWait,
        values: &mut [Obs],
        evidence: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
    ) {
        self.observe_with_receipts(session, plan, values, evidence)
            .await;
    }

    async fn observe_with_receipts(
        &self,
        session: &Session,
        plan: &ConditionWait,
        values: &mut [Obs],
        evidence: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
    ) -> watch::Observed {
        let mut workers = watch::Observed::new();
        if plan.conditions.iter().any(|c| c.kind.forge()) {
            crate::handlers::agent::worktrees::delivery::observe(session, plan, values, evidence)
                .await;
        }
        if plan
            .conditions
            .iter()
            .any(|c| c.kind == Kind::WorkerChanged)
        {
            workers = self.observe_project_workers(session, plan, values).await;
        }
        if !plan.conditions.iter().any(|c| {
            matches!(
                c.kind,
                Kind::TicketChanged
                    | Kind::TicketAccepted
                    | Kind::ArtifactVerified
                    | Kind::ReportPassed
                    | Kind::ApprovalResolved
                    | Kind::QuestionAnswered
            )
        }) {
            return workers;
        }
        let caller = SessionCallerReference::from(session);
        let Ok((service, authority)) = self.authority(coordinator()).await else {
            return workers;
        };
        let Ok((_, snapshot)) = service.published() else {
            return workers;
        };
        let manager = if let Some(incarnation) = session.supervisor_incarnation_id() {
            if session.id != snapshot.binding.supervisor_session_id
                || snapshot.binding.scope_id != format!("supervisor/{incarnation}")
            {
                return workers;
            }
            None
        } else {
            let Ok(project) = self.verify_project_manager(&caller).await else {
                return workers;
            };
            Some(project.id)
        };

        if let Some(bamboo_domain::DeliverySource::Ticket {
            submission,
            sha256,
            report,
        }) = plan.source()
        {
            let Some(id) = plan.conditions.first().map(|c| c.target.as_str()) else {
                return workers;
            };
            if manager
                .as_ref()
                .is_some_and(|p| snapshot.project.links.get(id) != Some(p))
            {
                return workers;
            }
            let Some(ticket) = snapshot.tickets.get(id) else {
                return workers;
            };
            let Some(current) = snapshot.delivery_submission(id, submission) else {
                values.fill(if ticket.state == WorkState::Cancelled {
                    Obs::Failed
                } else {
                    Obs::RevisionChanged
                });
                return workers;
            };
            let artifact = sha256
                .as_ref()
                .and_then(|sha| current.artifacts.iter().find(|a| &a.sha256 == sha))
                .cloned();
            let mut artifact_status = Obs::Unavailable;
            let mut report_status = Obs::Unavailable;
            if let Some(artifact) = artifact {
                let verified = current.artifact_verification.as_ref().is_some_and(|proof| {
                    proof.status == bamboo_tickets::ArtifactVerificationStatus::Passed
                        && proof.expected_sha256.as_ref() == sha256.as_ref()
                });
                let reader = service.clone();
                let max = if report.is_some() {
                    1024 * 1024
                } else {
                    bamboo_tickets::store::MAX_ARTIFACT_BYTES
                };
                if let Ok(Ok(bytes)) = tokio::task::spawn_blocking(move || {
                    reader.read_artifact(&authority, &artifact, max)
                })
                .await
                {
                    artifact_status = if current.artifact_verification.as_ref().is_some_and(|v| {
                        v.status != bamboo_tickets::ArtifactVerificationStatus::Passed
                    }) {
                        Obs::Pending
                    } else {
                        Obs::Satisfied
                    };
                    if let Some(spec) = report.as_ref().filter(|_| verified) {
                        report_status = bamboo_orchestration::delivery::report_status(spec, &bytes);
                    }
                }
            }
            if service.published().ok().is_none_or(|(_, live)| {
                live.delivery_submission(id, submission).is_none()
                    || live.tickets[id].record_revision != ticket.record_revision
                    || live.project.links.get(id) != snapshot.project.links.get(id)
            }) {
                values.fill(Obs::RevisionChanged);
                return workers;
            }
            // An owner-required acceptance cannot be bypassed with a
            // successful file-only requirement on the same submission.
            if ticket.contract.user_acceptance_required
                && ticket.state != WorkState::Accepted
                && !plan
                    .conditions
                    .iter()
                    .any(|c| c.kind == Kind::TicketAccepted)
            {
                values.fill(Obs::Pending);
                return workers;
            }
            for (c, v) in plan.conditions.iter().zip(values) {
                *v = match c.kind {
                    Kind::TicketAccepted
                        if ticket.state == WorkState::Accepted
                            && ticket.accepted_submission.as_ref() == Some(submission) =>
                    {
                        Obs::Satisfied
                    }
                    Kind::TicketAccepted => Obs::Pending,
                    Kind::ArtifactVerified => artifact_status,
                    Kind::ReportPassed => report_status,
                    _ => Obs::Unavailable,
                }
            }
            return workers;
        }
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
        workers
    }
}

impl TicketApplication {
    // Links are optional, ephemeral navigation hints for the selected Manager.
    // Validate saved cursors here rather than decoding them in the client.
    async fn wait_routes(
        &self,
        session: &Session,
        view: &Value,
        project: &ProjectManifest,
    ) -> Option<(Vec<Value>, Vec<ScopedAction>)> {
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
        let mut ticket_actions = vec![];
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
                if let Some(action) = scoped_actions::ticket(
                    &caller,
                    &project.id,
                    snapshot,
                    ticket,
                    condition,
                    chrono::Utc::now(),
                ) {
                    ticket_actions.push(action);
                }
                Some(json!({"kind": kind, "target": target, "ticket_id": id}))
            })
            .collect();
        Some((routes, ticket_actions))
    }

    // Independent Roots do not share a Child tree or require a Ticket service.
    async fn observe_project_workers(
        &self,
        session: &Session,
        plan: &ConditionWait,
        values: &mut [Obs],
    ) -> watch::Observed {
        let caller = SessionCallerReference::from(session);
        let Ok(project) = self.verify_project_manager(&caller).await else {
            return watch::Observed::new();
        };
        let Ok(host) = self.project_work_host() else {
            return watch::Observed::new();
        };
        let watches = watch::current(session);
        // At most eight lanes. A slow peer read must not consume the
        // observation window of each subsequent Worker in turn.
        let reads = plan
            .conditions
            .iter()
            .zip(values.iter_mut())
            .filter(|(condition, _)| condition.kind == Kind::WorkerChanged)
            .map(|(condition, value)| {
                let (caller, project, watches) = (&caller, &project, &watches);
                async move {
                    let id = progress::session_id(&condition.target)?;
                    sessions::validate_session_target(id).ok()?;
                    if id == caller.session_id {
                        return None;
                    }
                    let worker = self
                        .storage
                        .load_same_project_root_peer(caller, id)
                        .await
                        .ok()?;
                    followups::admitted_worker_reference(host, caller, project, &worker)
                        .await
                        .ok()?;
                    let live = self.project_worker_run(&worker).await;
                    *value = progress::observe(
                        caller,
                        &project.id,
                        &worker,
                        &condition.target,
                        live.as_deref(),
                    );
                    if *value != Obs::Satisfied {
                        return None;
                    }
                    let entry = watches.iter().find(|w| w.worker == id)?;
                    if !worker_events::owns(caller, &worker, entry) {
                        return None;
                    }
                    let (notice, _) =
                        entry.notice(caller, &project.id, &worker, live.as_deref())?;
                    Some((entry.input.clone(), notice))
                }
            });
        let observed = futures::future::join_all(reads).await;
        if !matches!(self.verify_project_manager(&caller).await, Ok(latest) if latest.id == project.id && latest.revision == project.revision)
        {
            for (condition, value) in plan.conditions.iter().zip(values) {
                if condition.kind == Kind::WorkerChanged {
                    *value = Obs::Unavailable;
                }
            }
            return watch::Observed::new();
        }
        observed.into_iter().flatten().collect()
    }
}

impl TicketApplication {
    /// The UI can display worker progress without decoding any condition
    /// cursor. Explicit routes and one-turn delegations share the same proof.
    pub(crate) async fn scoped_progress(&self, session: &Session, view: &mut Value) -> Option<()> {
        use bamboo_orchestration::managed_session::project_worker::agenda::WorkerAction;
        use bamboo_orchestration::scoped_actions::worker;
        if !session.is_project_manager_session() {
            return None;
        }
        let caller = SessionCallerReference::from(session);
        let project = self.verify_project_manager(&caller).await.ok()?;
        let host = self.project_work_host().ok()?;
        let (routes, mut items) = self
            .wait_routes(session, view, &project)
            .await
            .unwrap_or_default();
        // Also expose the board from completed and background Ticket requirements.
        // Navigation never changes the principal that may accept a submission.
        let targets = bamboo_orchestration::delivery_targets::read(session).unwrap_or_default();
        if targets.iter().any(|t| {
            matches!(
                t.receipt.request.source(),
                Some(bamboo_domain::DeliverySource::Ticket { .. })
            )
        }) {
            if let Ok((service, _)) = self.authority(coordinator()).await {
                if let Ok((_, board)) = service.published() {
                    for t in targets {
                        let plan = &t.receipt.request;
                        let Some(bamboo_domain::DeliverySource::Ticket { submission, .. }) =
                            plan.source()
                        else {
                            continue;
                        };
                        let c = &plan.conditions[0];
                        let Some(ticket) = board.tickets.get(&c.target) else {
                            continue;
                        };
                        if items
                            .iter()
                            .any(|a| a.target_kind == "ticket" && a.target_id == c.target)
                        {
                            continue;
                        }
                        let mut request = c.clone();
                        request.kind = Kind::TicketAccepted;
                        if let Some(mut action) = scoped_actions::ticket(
                            &caller,
                            &project.id,
                            &board,
                            ticket,
                            &request,
                            chrono::Utc::now(),
                        ) {
                            if ticket.contract.user_acceptance_required
                                && ticket.state == WorkState::Submitted
                                && ticket.current_submission.as_ref() == Some(submission)
                            {
                                action.action = "route_input".into();
                                action.responsible = "user";
                                action.allowed = false;
                            }
                            items.push(action);
                        }
                    }
                }
            }
        }
        let mut workers = Vec::new();
        let mut seen = BTreeSet::new();
        for route in &routes {
            if let Some(id) = route["session_id"].as_str() {
                if seen.insert(id.to_owned()) {
                    workers.push(id.to_owned());
                }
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
                    Some(worker(
                        caller,
                        &project.id,
                        &target,
                        action,
                        &condition.target,
                        chrono::Utc::now(),
                    ))
                }
            });
            items.extend(futures::future::join_all(reads).await.into_iter().flatten());
        }
        let current = self.verify_project_manager(&caller).await.ok()?;
        if current.id != project.id || current.revision != project.revision {
            return None;
        }
        if !routes.is_empty() {
            view["wait_routes"] = json!({"project_id":project.id,"items":routes});
        }
        items.truncate(80);
        view["scoped_actions_v2"] = json!({"project_id":project.id,"items":items});
        Some(())
    }
}
