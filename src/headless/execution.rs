//! Execute and resume through the regular server handlers. All requests
//! share the selected model, reasoning effort and original run deadline.
use super::{
    before_stop, body, handle_execute, prompt_pending_response, saved_interruption,
    submit_response, web, ExecuteRequest, ExecuteResponse, Execution, OutputMode, RespondRequest,
    Role, RunStage,
};
use bamboo_server::app_state::AgentRunner;
use std::future::Future;

impl Execution<'_> {
    pub(super) async fn drive(
        mut self,
        skill_mode: Option<String>,
        timeout_secs: Option<u64>,
        stop: impl Future<Output = bool>,
    ) -> Result<(), String> {
        tokio::pin!(stop);
        let runner = self.start(skill_mode, &mut stop).await?;
        loop {
            self.wait_for_segment(&mut stop).await;
            if self.completion.stopped()
                || self.output.is_machine()
                || !self.resume(&mut stop).await
            {
                break;
            }
        }
        self.finish(runner, timeout_secs, stop).await
    }

    fn rejection(&mut self, action: &str, status: actix_web::http::StatusCode) -> String {
        if let Some(artifacts) = self.terminal.artifacts.as_mut() {
            artifacts.rejected(status.as_u16());
        }
        format!("{action} rejected: HTTP {status}")
    }

    async fn start(
        &mut self,
        skill_mode: Option<String>,
        stop: impl Future<Output = bool>,
    ) -> Result<Option<AgentRunner>, String> {
        self.terminal.enter(RunStage::Execute);
        let admission = Box::pin(handle_execute(
            self.state.clone(),
            self.id.clone(),
            web::Json(ExecuteRequest {
                model: self.models.model.clone(),
                provider: self.models.provider.clone(),
                model_ref: self.models.model_ref.clone(),
                skill_mode,
                reasoning_effort: self.reasoning_effort,
                // #74: gated sub-agents inherit the off-loop reviewer. No
                // human approver or interactive bootstrap offer is available.
                no_human_approver: true,
                // Keep the configured budget and normal finite retries.
                ..Default::default()
            }),
        ));
        let response = match before_stop(stop, admission).await {
            Ok(http) if http.status().is_success() => http,
            Ok(http) => return Err(self.rejection("execute", http.status())),
            Err(expired) => {
                self.completion.interrupt(expired);
                self.completion.start_drain(&self.invocation);
                return Ok(None);
            }
        };
        if !self.output.is_machine() && self.terminal.artifacts.is_none() {
            return Ok(None);
        }
        // Keep this runner's receipt even if another activation replaces the
        // live runner before the tree becomes quiescent.
        let run_id = body::to_bytes(response.into_body())
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice::<ExecuteResponse>(&bytes).ok())
            .filter(|response| response.status == "started" && response.session_id == self.id)
            .and_then(|response| response.run_id);
        if let Some(artifacts) = self.terminal.artifacts.as_mut() {
            artifacts.started(run_id.clone());
        }
        let runners = self.state.agent_runners.read().await;
        Ok(run_id.and_then(|run_id| {
            runners
                .get(&self.id)
                .filter(|runner| runner.run_id == run_id)
                .cloned()
        }))
    }

    async fn resume(&mut self, mut stop: impl Future<Output = bool> + Unpin) -> bool {
        let pending = self
            .state
            .storage
            .load_session(&self.id)
            .await
            .ok()
            .flatten()
            .and_then(|session| session.pending_question);
        let Some(pending) = pending else { return false };
        let response = match before_stop(&mut stop, prompt_pending_response(&pending)).await {
            Ok(Some(response)) => response,
            Ok(None) => {
                // EOF or a fail-closed gate with no submittable answer. Leave
                // the question parked. The gated tool never ran.
                eprintln!("• leaving the question unanswered (headless, fail-closed)");
                return false;
            }
            Err(expired) => {
                self.completion.interrupt(expired);
                return false;
            }
        };

        // Subscribe before the answer handler can emit the next segment.
        self.events = self
            .state
            .get_session_event_sender(&self.id)
            .await
            .subscribe();
        self.terminal.enter(RunStage::Respond);
        let respond = Box::pin(submit_response(
            self.state.clone(),
            web::Path::from(self.id.clone()),
            web::Json(RespondRequest {
                response,
                expected_tool_call_id: Some(pending.tool_call_id),
                model: self.models.model.clone(),
                provider: self.models.provider.clone(),
                model_ref: self.models.model_ref.clone(),
                reasoning_effort: self.reasoning_effort,
            }),
        ));
        match before_stop(stop, respond).await {
            Ok(Ok(http)) if http.status().is_success() => {
                self.terminal.enter(RunStage::Agent);
                return true;
            }
            Ok(Ok(http)) => self.completion.error = Some(self.rejection("respond", http.status())),
            Ok(Err(error)) => self.completion.error = Some(format!("respond failed: {error}")),
            Err(expired) => self.completion.interrupt(expired),
        }
        false
    }

    async fn finish(
        self,
        runner: Option<AgentRunner>,
        timeout_secs: Option<u64>,
        stop: impl Future<Output = bool>,
    ) -> Result<(), String> {
        // Determine the persisted outcome before granting a successful handoff.
        if self.completion.stopped() {
            self.invocation.cancel();
        }
        let session = self
            .state
            .storage
            .load_session(&self.id)
            .await
            .ok()
            .flatten();
        let saved = session.as_ref().and_then(saved_interruption);
        let terminal = self.terminal;
        let (termination, exit) = self
            .completion
            .finish(&self.invocation, saved, stop, timeout_secs, terminal)
            .await;
        let reply = session.as_ref().and_then(|session| {
            session
                .messages
                .iter()
                .rev()
                .find(|message| matches!(message.role, Role::Assistant))
        });
        if self.output.is_machine() || terminal.artifacts.is_some() {
            terminal.usage = runner.and_then(|runner| runner.terminal_usage());
        }
        if self.output.is_machine() {
            terminal.reply = reply.map(|message| message.content.clone());
        } else {
            println!();
            if !self.console.streamed_tokens {
                if let Some(message) = reply {
                    println!("{}", message.content);
                }
            }
            match &exit {
                Ok(()) => eprintln!("✔ finished"),
                Err(e) => eprintln!("✘ {e}"),
            }
            eprintln!("session: {}", self.id);
            eprintln!("continue with: bamboo -p \"<next message>\" -s {}", self.id);
        }
        if terminal.artifacts.is_some()
            || terminal.recovery.is_some()
            || self.output == OutputMode::Protocol
        {
            terminal.termination = termination;
        }
        if terminal.artifacts.is_some() {
            terminal.artifact_session = session;
        }
        exit
    }
}
