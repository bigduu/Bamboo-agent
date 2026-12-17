//! Failure-only observations for the two model requests after Project Manager start.
use super::*;
use native_work::ModelRequest;

pub(super) struct Dispatch<'a> {
    pub state: &'a AppState,
    pub provider: &'a LocalProvider,
    pub calls_before_start: usize,
    pub manager: &'a str,
    pub work: &'a str,
    pub section: &'a str,
}

impl Dispatch<'_> {
    pub(super) async fn next(
        &self,
        requests: &mut mpsc::UnboundedReceiver<ModelRequest>,
        waiting_for: &str,
    ) -> ModelRequest {
        let reason = match tokio::time::timeout(WAIT, requests.recv()).await {
            Ok(Some(request)) => return request,
            Ok(None) => "channel closed",
            Err(_) => "timeout",
        };
        let mut evidence = json!({
            "waiting_for": waiting_for,
            "calls_before_start": self.calls_before_start,
            "provider_calls": self.provider.calls.load(Ordering::SeqCst),
            "queued": requests.len(),
            "closed": requests.is_closed(),
        });
        // The receive already failed. Keep partial evidence if an observation stalls.
        let probe = tokio::time::timeout(Duration::from_secs(1), self.observe(&mut evidence)).await;
        evidence["probe_timed_out"] = json!(probe.is_err());
        evidence["queued_after_probe"] = json!(requests.len());
        panic!("Project dispatch model request {reason}: {evidence}");
    }

    async fn observe(&self, evidence: &mut Value) {
        let start = self.state.sessions.get(self.manager).and_then(|session| {
            session
                .read()
                .messages
                .iter()
                .rev()
                .find(|message| message.tool_call_id.as_deref() == Some("start-project-ticket"))
                .and_then(|message| message.tool_success)
        });
        evidence["manager_start_success"] = json!(start);
        let Ok(service) = self.state.tickets.service() else {
            return;
        };
        // published() takes a synchronous lock. Keep it off the test executor.
        let Ok(Ok((_, snapshot))) = tokio::task::spawn_blocking(move || service.published()).await
        else {
            return;
        };
        let mut assignments = snapshot
            .assignments
            .values()
            .filter(|a| a.work_id == self.work);
        evidence["assignments"] = json!(assignments.clone().count());
        let Some(ticket) = snapshot.tickets.get(self.work) else {
            return;
        };
        evidence["work_state"] = json!(ticket.state);
        let Some(assignment) = ticket
            .active_assignment
            .as_ref()
            .and_then(|id| snapshot.assignments.get(id))
            .or_else(|| assignments.next())
        else {
            return;
        };
        evidence["start_receipt_seq"] = json!(snapshot
            .receipts
            .values()
            .find(|r| r.ids.get("assignment") == Some(&assignment.id))
            .map(|r| r.committed_seq));
        evidence["assignment_state"] = json!(assignment.state);
        evidence["runtime_receipt"] = json!(assignment.runtime.is_some());
        let Some(intent) = snapshot.intents.get(&assignment.dispatch_key) else {
            return;
        };
        evidence["managed_admission"] = json!(intent.managed_admission.is_some());
        let Some(target) = &intent.immutable_spec.managed_root else {
            return;
        };
        evidence["section_matches"] = json!(target.section_id.as_deref() == Some(self.section));
        let Ok(worker) = target.session_id() else {
            return;
        };
        let active = self
            .state
            .session_activation_router
            .has_activation_owner_or_reservation(&worker)
            .await;
        evidence["activation_owned_or_reserved"] = json!(active);
        if let Ok(inbox) = self.state.session_inbox.inspect(&worker).await {
            evidence["inbox_pending"] = json!(inbox.pending);
            evidence["inbox_claimed"] = json!(inbox.claimed);
        }
    }
}
