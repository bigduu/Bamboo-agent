//! Check one saved background lease. Observation happens outside the resume
//! lock. perform_bash_resume rechecks the exact saved lifetime and lease.
use super::*;
use bamboo_domain::{ConditionKind as Kind, ConditionWait, Observation as Obs, WaitReceipt};
use bamboo_orchestration::conditions::{decision, validate, DELIVERY, LAST_WAIT};

type Evidence = std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>;

#[async_trait::async_trait]
pub trait HostConditions: Send + Sync {
    async fn observe(
        &self,
        session: &Session,
        wait: &ConditionWait,
        observations: &mut [Obs],
        evidence: &mut Evidence,
    );
}

impl ChildCompletionCoordinator {
    pub fn with_conditions(mut self, host: Weak<dyn HostConditions>) -> Self {
        self.conditions = Some(host);
        self
    }
    async fn observe_conditions(
        &self,
        session: &Session,
        wait: &ConditionWait,
    ) -> (Vec<Obs>, Evidence) {
        let mut evidence = Evidence::new();
        let mut observations = Vec::with_capacity(wait.conditions.len());
        for condition in &wait.conditions {
            let id = &condition.target;
            let value = match condition.kind {
                Kind::TaskReady | Kind::TaskCompleted => {
                    bamboo_orchestration::conditions::task(session, condition.kind, id)
                }
                Kind::ProcessExited | Kind::ProcessSucceeded => {
                    match bamboo_tools::tools::exec_command::condition_status(&session.id, id).await
                    {
                        Some((false, _)) => Obs::Pending,
                        Some((true, code))
                            if condition.kind == Kind::ProcessExited || code == Some(0) =>
                        {
                            Obs::Satisfied
                        }
                        Some((true, _)) => Obs::Failed,
                        _ => Obs::Unavailable,
                    }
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
        if let Some(host) = self.conditions.as_ref().and_then(Weak::upgrade) {
            host.observe(session, wait, &mut observations, &mut evidence)
                .await;
        }
        (observations, evidence)
    }
    pub(super) async fn monitor_conditions(
        &self,
        id: String,
        birth: DateTime<Utc>,
        lease: WaitingForBashState,
    ) {
        let Some(wait) = lease.conditions.as_ref() else {
            return;
        };
        if !lease.bash_ids.is_empty() || validate(wait).is_err() {
            return;
        }
        let deadline =
            lease.registered_at + chrono::Duration::milliseconds(wait.deadline_ms as i64);
        let mut delay = Duration::from_secs(1);
        let mut last = vec![Obs::Unavailable; wait.conditions.len()];
        let mut attempts = 0;
        let mut proof = Evidence::new();
        loop {
            let current = self.storage.load_runtime_control_plane(&id).await;
            let session = match current {
                Ok(Some(s))
                    if s.created_at == birth
                        && read_runtime_state(&s).waiting_for_bash.as_ref() == Some(&lease) =>
                {
                    s
                }
                Err(_) if Utc::now() < deadline + chrono::Duration::minutes(5) => {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
                _ => return,
            };
            let remaining = (deadline - Utc::now()).to_std().unwrap_or_default();
            if !remaining.is_zero() {
                if let Ok((values, observed)) =
                    tokio::time::timeout(remaining, self.observe_conditions(&session, wait)).await
                {
                    if values != last {
                        delay = Duration::from_secs(1)
                    }
                    last = values;
                    proof = observed;
                }
            }
            let now = Utc::now();
            if let Some(mut receipt) = decision(wait, last.clone(), now, now >= deadline) {
                receipt.evidence = proof.clone();
                let guard = session_resume_lock(&id);
                let _held = guard.lock().await;
                match self
                    .perform_bash_resume(&id, notice(&receipt), birth, &lease, attempts)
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
            let remaining = (deadline - Utc::now())
                .to_std()
                .unwrap_or(Duration::from_secs(3));
            tokio::time::sleep(delay.min(remaining)).await;
            delay = (delay * 2).min(Duration::from_secs(60));
        }
    }
}
fn notice(receipt: &WaitReceipt) -> Message {
    let mut message = bash_resume_notice(format!(
        "Host condition result {}. Verify missing outcomes before reporting completion.",
        serde_json::json!(receipt)
    ));
    message.metadata.as_mut().expect("runtime notice")["condition_receipt"] =
        serde_json::json!(receipt);
    message
}

pub(super) fn record(session: &mut Session, wait: &WaitingForBashState, notice: &Message) {
    let Some(plan) = &wait.conditions else { return };
    let Some(value) = notice
        .metadata
        .as_ref()
        .and_then(|m| m.get("condition_receipt"))
    else {
        return;
    };
    let Ok(receipt) = serde_json::from_value::<WaitReceipt>(value.clone()) else {
        return;
    };
    if &receipt.request != plan {
        return;
    }
    session.metadata.insert(LAST_WAIT.into(), value.to_string());
    if plan.delivery {
        session.metadata.insert(DELIVERY.into(), value.to_string());
    }
}
