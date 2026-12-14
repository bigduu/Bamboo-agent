//! Events only schedule a bounded read. Durable selectors live in the
//! Manager's checkpoint. The guarded Inbox write is the linearization point.
use super::*;
use crate::app_state::supervised_root_create::ProjectManagerRootProof;
use bamboo_domain::{
    ProjectManagerRootProof as _, ProjectWorkerFollowupProof, SessionActivationPort,
    SessionInboxPort, SessionMessageBody, SessionMessageContent, SessionMessageEnvelope,
    SessionMessageKind, SessionMessageSource, SessionRuntimeInstruction,
};
use bamboo_orchestration::managed_session::project_worker::{
    self,
    agenda::WorkerAction,
    progress,
    watch::{self, Watch},
};
use futures::StreamExt;
use std::{collections::BTreeMap, time::Duration};
use tokio::time::Instant;

struct Proof<'a> {
    manager: ProjectManagerRootProof<'a>,
    caller: &'a SessionCallerReference,
    watch: &'a Watch,
    expected: &'a SessionMessageId,
    live: Option<&'a str>,
}

fn available(manager: &Session) -> bool {
    manager.is_project_manager_session()
        && manager.last_run_status().as_deref() == Some("completed")
        && !manager.has_runtime_wait()
        && progress::pending_input(manager).is_none()
        && !manager
            .agent_runtime_state
            .as_ref()
            .is_some_and(|s| s.plan_mode.is_some())
}

fn owns(caller: &SessionCallerReference, worker: &Session, watch: &Watch) -> bool {
    if worker.id != watch.worker
        || worker
            .metadata
            .contains_key(ticket_runtime::TICKET_DISPATCH_KEY)
        || worker
            .agent_runtime_state
            .as_ref()
            .and_then(|s| s.last_human_input.as_ref())
            .is_some_and(|input| input.at > watch.issued)
        || worker
            .session_inbox_admission()
            .and_then(|state| state.receipt_for(&watch.input))
            .is_none_or(|r| r.generation != watch.sequence)
    {
        return false;
    }
    if watch.first {
        worker.metadata.get(project_worker::FIRST_INPUT_KEY) == Some(&watch.input)
            && uuid::Uuid::parse_str(&watch.operation)
                .ok()
                .and_then(|op| {
                    bamboo_domain::host_root_first_input_identity(caller, op, worker).ok()
                })
                .is_some_and(|(input, _)| input.as_str() == watch.input)
    } else {
        bamboo_domain::HostSessionPeerIdentity::for_running_peer(
            caller,
            &worker.id,
            worker.created_at,
            &watch.operation,
        )
        .message_id
        .as_str()
            == watch.input
    }
}

impl ProjectWorkerFollowupProof for Proof<'_> {
    fn receipt_only(&self) -> bool {
        false
    }
    fn retain(&self, manager: &Session, worker: &Session) -> io::Result<Box<dyn Send + Sync>> {
        let lease = self.manager.retain(manager, worker)?;
        if !available(manager)
            || !self.caller.matches_session(manager)
            || !watch::current(manager).contains(self.watch)
            || !owns(self.caller, worker, self.watch)
            || project_worker::followup_reference(self.caller, self.manager.project_id, worker)
                .is_err()
            || self
                .watch
                .notice(self.caller, self.manager.project_id, worker, self.live)
                .is_none_or(|(id, _)| &id != self.expected)
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Worker observation superseded",
            ));
        }
        Ok(lease)
    }
}

impl TicketApplication {
    async fn publish_worker_change(
        &self,
        manager: &Session,
        project: &ProjectManifest,
        watch: &Watch,
    ) -> Option<u64> {
        let host = self.project_work_host().ok()?;
        let caller = SessionCallerReference::from(manager);
        let worker = self
            .storage
            .load_same_project_root_peer(&caller, &watch.worker)
            .await
            .ok()?;
        if !owns(&caller, &worker, watch) {
            return None;
        }
        let live = self.project_worker_run(&worker).await;
        let (id, action) = watch.notice(&caller, &project.id, &worker, live.as_deref())?;
        if host.inbox.was_admitted(&manager.id, &id).await.ok()? {
            return None;
        }
        followups::admitted_worker_reference(host, &caller, project, &worker)
            .await
            .ok()?;
        // A matching explicit wait already returned this change to the model.
        if let Some(receipt) = manager
            .metadata
            .get(bamboo_orchestration::conditions::LAST_WAIT)
            .and_then(|raw| serde_json::from_str::<bamboo_domain::WaitReceipt>(raw).ok())
        {
            if receipt.observed_at >= watch.issued
                && receipt
                    .request
                    .conditions
                    .iter()
                    .zip(receipt.observations)
                    .any(|(c, v)| {
                        c.kind == bamboo_domain::ConditionKind::WorkerChanged
                            && progress::session_id(&c.target) == Some(worker.id.as_str())
                            && v == bamboo_domain::Observation::Satisfied
                            && worker.updated_at <= receipt.observed_at
                    })
            {
                return None;
            }
        }
        let proof = Proof {
            manager: ProjectManagerRootProof {
                projects: &host.creator.projects,
                project_id: &project.id,
                project_path: project.project_path.as_deref()?,
            },
            caller: &caller,
            watch,
            expected: &id,
            live: live.as_deref(),
        };
        let hint = if action == WorkerAction::ReviewResult {
            "Review the result"
        } else {
            "Route the pending decision to its authorized user"
        };
        let envelope = SessionMessageEnvelope {
            id:id.clone(), source:SessionMessageSource::Runtime{subsystem:"project_worker".into()},
            target_session_id:manager.id.clone(), kind:SessionMessageKind::RuntimeInstruction,
            body:SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction{
                instruction:watch::NOTICE.into(),
                content:Some(SessionMessageContent::text(format!("Project Worker {} changed. {hint}. Inspect current Worker state and continue independent work.",worker.id))),
                data:Some(json!({"session_id":worker.id,"action":action.as_str(),"input":watch.input})), provider_message:None,
            }),
            created_at:watch.issued, thread_id:None,in_reply_to:None,attempt:None,correlation_id:None,
        };
        let receipt = host
            .inbox
            .deliver_project_notice(&caller, &worker.id, &proof, &envelope)
            .await
            .map_err(|e| tracing::debug!(%e,"Deferred Worker notice"))
            .ok()?;
        receipt.pending.then_some(receipt.delivery.generation)
    }

    async fn notify_manager(&self, id: &str) -> Option<Vec<String>> {
        let host = self.project_work_host().ok()?;
        let Some(manager) = self.storage.load_runtime_control_plane(id).await.ok()? else {
            return Some(vec![]);
        };
        let mut watches = watch::current(&manager);
        watches.retain(|w| !w.finished(&manager));
        let targets = watches.iter().map(|w| w.worker.clone()).collect::<Vec<_>>();
        let runs = host.runs.get()?;
        if runs.router.has_activation_owner_or_reservation(id).await {
            return None;
        }
        if watches.is_empty() || !available(&manager) {
            return Some(targets);
        }
        let Ok(project) = self
            .verify_project_manager(&SessionCallerReference::from(&manager))
            .await
        else {
            return Some(vec![]);
        };
        // Stage all independent messages before requesting a single successor.
        let mut generation = None;
        for watch in &watches {
            generation =
                generation.max(self.publish_worker_change(&manager, &project, watch).await);
        }
        if let Some(generation) = generation {
            if let Err(error) = runs.router.request_activation(id, generation).await {
                tracing::warn!(%error,"Worker activation will be reconciled by the Inbox");
            }
        }
        Some(targets)
    }

    pub(in crate::app_state) fn spawn_worker_observations(
        self: &Arc<Self>,
        sink: &bamboo_engine::events::AccountEventSink,
        shutdown: tokio_util::sync::CancellationToken,
    ) {
        let mut changed = sink.subscribe();
        let mut admitted = self.worker_events.subscribe();
        let app = self.clone();
        tokio::spawn(async move {
            use tokio::sync::broadcast::error::RecvError;
            let mut schedule = BTreeMap::<String, ObservationSchedule>::new();
            let mut refresh = tokio::time::interval(Duration::from_secs(300));
            refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut reads = futures::stream::FuturesUnordered::new();
            loop {
                // Keep accepting events while a different Manager waits on
                // storage. At most one read per Manager and four globally.
                let next = schedule
                    .iter()
                    .filter(|(_, slot)| !slot.running)
                    .filter_map(|(id, slot)| slot.due.map(|at| (at, id)))
                    .min()
                    .map(|(at, id)| (at, id.clone()));
                let deadline = next
                    .as_ref()
                    .map(|(at, _)| *at)
                    .unwrap_or_else(Instant::now);
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = refresh.tick() => {
                        let Ok(host) = app.project_work_host() else { continue };
                        let projects = host.creator.projects.clone();
                        if let Ok(Ok(list)) = tokio::task::spawn_blocking(move || projects.list()).await {
                            for binding in list.into_iter().filter_map(|p| p.project_manager) {
                                schedule.entry(binding.session_id.to_string())
                                    .or_default().request(Instant::now());
                            }
                        }
                    }
                    result = admitted.recv() => match result {
                        Ok(id) => schedule.entry(id).or_default().request(Instant::now() + COALESCE),
                        Err(RecvError::Lagged(_)) => refresh.reset_immediately(),
                        Err(RecvError::Closed) => return,
                    },
                    result = changed.recv() => match result {
                        Ok(event) => {
                            use bamboo_agent_core::agent::AgentEvent;
                            if !matches!(&event.event, AgentEvent::Complete { .. }
                                | AgentEvent::Cancelled { .. } | AgentEvent::Error { .. }
                                | AgentEvent::NeedClarification { .. } | AgentEvent::ToolApprovalRequested { .. }
                                | AgentEvent::SessionHistoryCommitted { .. }) {
                                continue;
                            }
                            if let Some(id) = &event.session_id {
                                for (pm, slot) in &mut schedule {
                                    if id == pm || slot.targets.contains(id) {
                                        slot.request(Instant::now() + COALESCE);
                                    }
                                }
                            }
                        }
                        Err(RecvError::Lagged(_)) => refresh.reset_immediately(),
                        Err(RecvError::Closed) => return,
                    },
                    _ = tokio::time::sleep_until(deadline), if next.is_some() && reads.len() < 4 => {
                        let (_, id) = next.expect("scheduled read");
                        let slot = schedule.get_mut(&id).expect("selected Manager");
                        slot.due = None;
                        slot.running = true;
                        let app = app.clone();
                        reads.push(async move {
                            let result = app.notify_manager(&id).await;
                            (id, result)
                        });
                    }
                    Some((id, result)) = reads.next(), if !reads.is_empty() => {
                        let slot = schedule.get_mut(&id).expect("in-flight Manager");
                        slot.running = false;
                        // An event arriving during the read remains due. Never
                        // overwrite it with a longer recovery timer.
                        match result {
                            Some(ids) if ids.is_empty() && slot.due.is_none() => {
                                schedule.remove(&id);
                            }
                            Some(ids) => {
                                slot.targets = ids;
                                slot.request(Instant::now() + Duration::from_secs(25));
                            }
                            None => slot.request(Instant::now() + Duration::from_secs(1)),
                        }
                    }
                }
            }
        });
    }
}

const COALESCE: Duration = Duration::from_millis(200);

#[derive(Default)]
struct ObservationSchedule {
    due: Option<Instant>,
    targets: Vec<String>,
    running: bool,
}

impl ObservationSchedule {
    fn request(&mut self, when: Instant) {
        self.due = Some(self.due.map_or(when, |current| current.min(when)));
    }
}
