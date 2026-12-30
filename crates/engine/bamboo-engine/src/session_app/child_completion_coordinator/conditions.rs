//! Check one saved background lease. Observation happens outside the resume
//! lock. resume_saved_wait rechecks the exact saved lifetime and lease.
use super::*;
use bamboo_domain::{ConditionKind as Kind, ConditionWait, Observation as Obs, WaitReceipt};
use bamboo_orchestration::conditions::{decision, validate, DELIVERY, LAST_WAIT};

use bamboo_orchestration::managed_session::project_worker::watch;
type ProbeResult = (Vec<Obs>, Evidence, watch::Observed);
type Evidence = std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>;

#[async_trait::async_trait]
pub trait HostConditions: Send + Sync {
    /// A held Project Manager may retain a saved wait or Inbox item, but
    /// cannot start an automatic turn. A signal only asks us to read again.
    fn project_activity_hold(
        &self,
        _session: &Session,
    ) -> Option<tokio::sync::watch::Receiver<()>> {
        None
    }

    /// Local authorization checks only. No provider requests on snapshot reads.
    async fn delivery_access(&self, _plan: &ConditionWait) -> bool {
        false
    }
    /// A change is a hint only. No Ticket data or authority crosses this port.
    fn subscribe_tickets(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        None
    }
    /// One optional Host correction at a natural handoff of a managed Work Run.
    async fn coding_handoff(
        &self,
        _session: &mut Session,
        _run_id: &str,
        _room: bool,
    ) -> Option<String> {
        None
    }
    /// Only a trusted Host can supply an observation for pre-idle reconciliation.
    async fn objective_decision(
        &self,
        _session: &mut Session,
    ) -> bamboo_orchestration::autonomy::Decision {
        bamboo_orchestration::autonomy::Decision::Stop
    }
    async fn observe(
        &self,
        session: &Session,
        wait: &ConditionWait,
        observations: &mut [Obs],
        evidence: &mut Evidence,
    );

    async fn observe_with_receipts(
        &self,
        session: &Session,
        wait: &ConditionWait,
        observations: &mut [Obs],
        evidence: &mut Evidence,
    ) -> watch::Observed {
        self.observe(session, wait, observations, evidence).await;
        watch::Observed::new()
    }
}

// Always leave room for a final bounded recheck, even if the Host was
// restarted or the event feed is unavailable. Never count a late observation.
pub(super) fn recheck_after(delay: Duration, remaining: Duration) -> Duration {
    delay
        .min((remaining / 2).max(Duration::from_millis(60)))
        .min(remaining)
}

async fn session_hint(
    receiver: &mut Option<broadcast::Receiver<Arc<crate::events::ChangeEvent>>>,
    targets: &[&str],
) {
    let Some(rx) = receiver else {
        return std::future::pending().await;
    };
    loop {
        match rx.recv().await {
            Ok(change)
                if change
                    .session_id
                    .as_deref()
                    .is_some_and(|id| targets.contains(&id))
                    && matches!(
                        &change.event,
                        AgentEvent::Complete { .. }
                            | AgentEvent::Cancelled { .. }
                            | AgentEvent::Error { .. }
                            | AgentEvent::ExecutionStarted { .. }
                            | AgentEvent::NeedClarification { .. }
                            | AgentEvent::ToolApprovalRequested { .. }
                            | AgentEvent::SessionDeleted { .. }
                            | AgentEvent::SessionCleared { .. }
                            | AgentEvent::SessionProjectUpdated { .. }
                            | AgentEvent::SessionHistoryCommitted { .. }
                    ) =>
            {
                return
            }
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(_)) => return,
            Err(broadcast::error::RecvError::Closed) => return std::future::pending().await,
        }
    }
}

pub(super) async fn ticket_hint(rx: &mut Option<tokio::sync::watch::Receiver<()>>) {
    if let Some(rx) = rx {
        if rx.changed().await.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

pub(super) async fn process_hint(owner: &str, wait: &ConditionWait, last: &[Obs]) {
    let pending = wait.conditions.iter().zip(last).filter(|(c, v)| {
        matches!(c.kind, Kind::ProcessSucceeded | Kind::ProcessExited) && **v == Obs::Pending
    });
    let mut hints: futures::stream::FuturesUnordered<_> = pending
        .map(|(c, _)| bamboo_tools::tools::exec_command::process_hint(owner, &c.target))
        .collect();
    if futures::StreamExt::next(&mut hints).await.is_none() {
        std::future::pending().await
    }
}

impl ChildCompletionCoordinator {
    pub(super) fn project_activity_hold(
        &self,
        session: &Session,
    ) -> Option<tokio::sync::watch::Receiver<()>> {
        if !session.is_project_manager_session() {
            return None;
        }
        match self.conditions.as_ref().and_then(Weak::upgrade) {
            Some(host) => host.project_activity_hold(session),
            // A dropped Host cannot authorize a Manager. A closed channel
            // also lets its remaining monitors release their references.
            None => Some(tokio::sync::watch::channel(()).1),
        }
    }

    pub fn with_conditions(mut self, host: Weak<dyn HostConditions>) -> Self {
        self.conditions = Some(host);
        self
    }
    pub(super) async fn observe_conditions(
        &self,
        session: &Session,
        wait: &ConditionWait,
    ) -> ProbeResult {
        let mut evidence = Evidence::new();
        let mut observations = Vec::with_capacity(wait.conditions.len());
        for condition in &wait.conditions {
            let id = &condition.target;
            let value = match condition.kind {
                Kind::TaskReady | Kind::TaskCompleted => {
                    bamboo_orchestration::conditions::task(session, condition.kind, id)
                }
                Kind::ProcessExited | Kind::ProcessSucceeded => {
                    crate::session_app::delivery::process_observation(
                        &session.id,
                        id,
                        condition.kind == Kind::ProcessSucceeded,
                    )
                    .await
                }
                Kind::ChildCompleted => {
                    let child = self
                        .storage
                        .load_runtime_control_plane(id)
                        .await
                        .ok()
                        .flatten();
                    if let Some(child) = child.filter(|child| {
                        child.id == *id
                            && child.parent_created_at == Some(session.created_at)
                            && crate::session_app::child_session::owned_tree::edge(
                                session,
                                child,
                                &session.root_session_id,
                                session.project_id_meta().as_deref(),
                            )
                            .is_ok()
                    }) {
                        match child.last_run_status().as_deref() {
                            Some("completed") => Obs::Satisfied,
                            Some("error" | "cancelled" | "failed" | "timeout") => Obs::Failed,
                            _ => Obs::Pending,
                        }
                    } else {
                        Obs::Unavailable
                    }
                }
                _ => Obs::Unavailable,
            };
            observations.push(value);
        }
        let observed = if let Some(host) = self.conditions.as_ref().and_then(Weak::upgrade) {
            host.observe_with_receipts(session, wait, &mut observations, &mut evidence)
                .await
        } else {
            watch::Observed::new()
        };
        (observations, evidence, observed)
    }
    pub(super) async fn monitor_conditions(
        &self,
        id: String,
        birth: DateTime<Utc>,
        lease: bamboo_domain::ConditionSuspension,
    ) {
        let wait = &lease.request;
        if validate(wait).is_err() {
            return;
        }
        let deadline = lease.deadline();
        let mut delay = Duration::from_secs(1);
        let mut last = vec![Obs::Unavailable; wait.conditions.len()];
        // Subscribe before the first read to avoid a read/park race. Never
        // use event payloads as evidence. Always re-read under live authority.
        let targets: Vec<_> = wait
            .conditions
            .iter()
            .filter_map(|c| match c.kind {
                Kind::ChildCompleted => Some(c.target.as_str()),
                Kind::WorkerChanged => {
                    bamboo_orchestration::managed_session::project_worker::progress::session_id(
                        &c.target,
                    )
                }
                _ => None,
            })
            .collect();
        // Mixed forge plans retain their external probe backoff. A burst
        // of local publications must not fan out into remote API requests.
        let mut local = wait.clone();
        local.conditions.retain(|c| !c.kind.forge());
        local.repository = None;
        local.head = None;
        local.base = None;
        let mut remote = wait.clone();
        remote.conditions.retain(|c| c.kind.forge());
        // At most one remote probe is in flight. The future is owned by the
        // lease, so losing authority or satisfying a local quorum cancels it.
        let mut probe: Option<futures::future::BoxFuture<'_, ProbeResult>> = None;
        let mut remote_due = tokio::time::Instant::now();
        let mut remote_delay = Duration::from_secs(2);
        for (c, v) in wait.conditions.iter().zip(&mut last) {
            if c.kind.forge() {
                *v = Obs::Pending;
            }
        }
        let mut events = self
            .root_account_sink
            .as_ref()
            .filter(|_| !targets.is_empty())
            .map(|s| s.subscribe());
        let mut tickets = self
            .conditions
            .as_ref()
            .and_then(Weak::upgrade)
            .filter(|_| {
                wait.conditions.iter().any(|c| {
                    matches!(
                        c.kind,
                        Kind::TicketChanged
                            | Kind::TicketAccepted
                            | Kind::ArtifactVerified
                            | Kind::ReportPassed
                            | Kind::ApprovalResolved
                            | Kind::QuestionAnswered
                    )
                })
            })
            .and_then(|host| host.subscribe_tickets());
        let mut attempts = 0;
        let mut outcome = None;
        let mut proof = Evidence::new();
        let mut observed = watch::Observed::new();
        loop {
            let current = self.storage.load_runtime_control_plane(&id).await;
            let session = match current {
                Ok(Some(s)) if s.created_at == birth && lease.matches(&read_runtime_state(&s)) => s,
                Err(_) if Utc::now() < deadline + chrono::Duration::minutes(5) => {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
                _ => return,
            };
            if let Some(mut hold) = self.project_activity_hold(&session) {
                probe = None;
                if hold.changed().await.is_err() {
                    return;
                }
                continue;
            }
            let remaining = (deadline - Utc::now()).to_std().unwrap_or_default();
            if outcome.is_none() && !remaining.is_zero() {
                if !remote.conditions.is_empty()
                    && probe.is_none()
                    && tokio::time::Instant::now() >= remote_due
                {
                    let owned = session.clone();
                    let plan = remote.clone();
                    probe = Some(Box::pin(async move {
                        self.observe_conditions(&owned, &plan).await
                    }));
                }
                if !local.conditions.is_empty() {
                    if let Ok((values, _, changes)) =
                        tokio::time::timeout(remaining, self.observe_conditions(&session, &local))
                            .await
                    {
                        observed = changes;
                        let before = last.clone();
                        install_observations(
                            wait,
                            false,
                            &mut last,
                            &mut proof,
                            values,
                            Evidence::new(),
                        );
                        if last != before {
                            delay = Duration::from_secs(1);
                        }
                    }
                }
            }
            let now = Utc::now();
            if outcome.is_none() {
                outcome = decision(wait, last.clone(), now, now >= deadline).map(|mut receipt| {
                    receipt.evidence = std::mem::take(&mut proof);
                    receipt
                });
            }
            if let Some(receipt) = &outcome {
                let guard = session_resume_lock(&id);
                let _held = guard.lock().await;
                match self
                    .resume_saved_wait(
                        &id,
                        notice(receipt, &observed),
                        birth,
                        ResumeLease::Conditions(&lease),
                        attempts,
                    )
                    .await
                {
                    BashResumeResult::Finished => return,
                    BashResumeResult::RetryStorage { attempts: used }
                    | BashResumeResult::DeferredForForeground { attempts: used } => attempts = used,
                }
                if Utc::now() >= deadline + chrono::Duration::minutes(5) {
                    return;
                }
            }
            if outcome.is_some() {
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            let remaining = (deadline - Utc::now()).to_std().unwrap_or_default();
            let mut pause = recheck_after(delay, remaining);
            if !remote.conditions.is_empty() && probe.is_none() {
                pause =
                    pause.min(remote_due.saturating_duration_since(tokio::time::Instant::now()));
            }
            // Coalesce bursts. A close-to-deadline observation takes priority.
            let signalled = tokio::select! {
                result=async {probe.as_mut().expect("guarded probe").await}, if probe.is_some()=>{
                    probe=None;
                    if Utc::now()<deadline {
                        install_observations(wait,true,&mut last,&mut proof,result.0,result.1);
                    }
                    remote_due=tokio::time::Instant::now()+remote_delay;
                    remote_delay=(remote_delay*2).min(Duration::from_secs(60));
                    continue;
                }
                _=tokio::time::sleep(pause)=>false,
                _=session_hint(&mut events,&targets)=>true,
                _=ticket_hint(&mut tickets)=>true,
                _=process_hint(&id,wait,&last)=>true,
            };
            if signalled {
                // Let the runtime publish the terminal checkpoint after its event.
                tokio::time::sleep(
                    Duration::from_millis(40)
                        .min((deadline - Utc::now()).to_std().unwrap_or_default() / 2),
                )
                .await;
                delay = Duration::from_millis(200);
            } else {
                delay = (delay * 2).min(Duration::from_secs(60));
            }
        }
    }
}
// Keep the caller's original indices for both observations and evidence.
fn install_observations(
    plan: &ConditionWait,
    forge: bool,
    last: &mut [Obs],
    proof: &mut Evidence,
    values: Vec<Obs>,
    mut evidence: Evidence,
) {
    for (lane, (index, _)) in plan
        .conditions
        .iter()
        .enumerate()
        .filter(|(_, c)| c.kind.forge() == forge)
        .enumerate()
    {
        last[index] = values.get(lane).copied().unwrap_or(Obs::Unavailable);
        proof.remove(&index);
        if let Some(item) = evidence.remove(&lane) {
            proof.insert(index, item);
        }
    }
}

fn notice(receipt: &WaitReceipt, observed: &watch::Observed) -> Message {
    let mut message = bash_resume_notice(format!(
        "Host condition result {}. Verify missing outcomes before reporting completion.",
        serde_json::json!(receipt)
    ));
    let metadata = message.metadata.as_mut().expect("runtime notice");
    metadata["condition_receipt"] = serde_json::json!(receipt);
    if !observed.is_empty() {
        metadata["worker_observations"] = serde_json::json!(observed);
    }
    message
}

pub(super) fn record(session: &mut Session, plan: &ConditionWait, notice: &Message) {
    let Some(value) = notice.metadata_value("condition_receipt") else {
        return;
    };
    let Ok(receipt) = serde_json::from_value::<WaitReceipt>(value.clone()) else {
        return;
    };
    if &receipt.request != plan {
        return;
    }
    if let Some(observed) = notice
        .metadata_value("worker_observations")
        .and_then(|raw| serde_json::from_value::<watch::Observed>(raw.clone()).ok())
    {
        watch::acknowledge(session, &observed);
    }
    session.metadata.insert(LAST_WAIT.into(), value.to_string());
    if plan.delivery_task.is_some() {
        let _ = bamboo_orchestration::delivery_targets::record(session, receipt);
    } else if plan.delivery {
        session.metadata.insert(DELIVERY.into(), value.to_string());
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;
    #[test]
    fn mixed_probes_preserve_indices_and_independent_changes() {
        let plan:ConditionWait=serde_json::from_value(serde_json::json!({
            "conditions":[{"kind":"task_completed","target":"a"},{"kind":"ci_passed","target":"9"},{"kind":"process_succeeded","target":"b"}],
            "repository":"org/repo","head":"c".repeat(40),"base":"dev","deadline_ms":5000,"mode":"quorum","quorum":2
        })).unwrap();
        let mut last = vec![Obs::Pending; 3];
        let mut proof = Evidence::new();
        let item = bamboo_domain::ForgeProof {
            deployment: None,
            detail: None,
            url: "https://github.com/org/repo/pull/9".into(),
            merged_at: None,
            merge_commit: None,
            closed_at: None,
        };
        install_observations(
            &plan,
            true,
            &mut last,
            &mut proof,
            vec![Obs::Satisfied],
            Evidence::from([(0, item)]),
        );
        install_observations(
            &plan,
            false,
            &mut last,
            &mut proof,
            vec![Obs::Pending, Obs::Satisfied],
            Evidence::new(),
        );
        assert_eq!(last, [Obs::Pending, Obs::Satisfied, Obs::Satisfied]);
        assert!(proof.contains_key(&1));
        assert!(
            decision(&plan, last.clone(), Utc::now(), false)
                .unwrap()
                .satisfied
        );
        install_observations(
            &plan,
            true,
            &mut last,
            &mut proof,
            vec![Obs::RevisionChanged],
            Evidence::new(),
        );
        assert!(proof.is_empty());
        assert_eq!(last[2], Obs::Satisfied);
    }
    #[test]
    fn short_waits_leave_an_observation_window_without_spinning() {
        let ms = Duration::from_millis;
        assert_eq!(recheck_after(ms(1000), ms(1000)), ms(500));
        assert_eq!(recheck_after(ms(2000), ms(1600)), ms(800));
        assert_eq!(recheck_after(ms(60000), ms(100)), ms(60));
        assert_eq!(recheck_after(ms(60000), ms(12)), ms(12));
        assert_eq!(recheck_after(ms(1000), ms(30000)), ms(1000));
    }
}
