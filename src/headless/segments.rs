//! A new wait begins on each accepted execution or answer. Only the timers
//! and terminal-frame marker reset. The same deadline, console, cancellation
//! and command ownership cover every segment.
use super::{AgentEvent, Execution};
use bamboo_server::app_state::AgentStatus;
use std::{
    future::Future,
    time::{Duration, Instant},
};
use tokio::sync::broadcast::error::RecvError;

impl Execution<'_> {
    pub(super) async fn wait_for_segment(&mut self, mut stop: impl Future<Output = bool> + Unpin) {
        let mut saw_terminal = false;
        let mut last_event = Instant::now();
        let mut poll = tokio::time::interval(Duration::from_millis(400));
        let started = Instant::now();

        loop {
            tokio::select! {
                expired = &mut stop, if self.completion.stopping_since.is_none() => {
                    self.completion.interrupt(expired);
                    self.completion.start_drain(&self.invocation);
                }
                item = self.events.recv() => match item {
                    Ok(event) => {
                        last_event = Instant::now();
                        // Continue forwarding late frames even after a terminal one.
                        saw_terminal |= self.observe(event);
                    }
                    Err(RecvError::Lagged(_)) => continue,
                    Err(RecvError::Closed) => {
                        if !saw_terminal {
                            self.completion.error = Some("runner event channel closed before completion".into());
                        }
                        break;
                    }
                },
                _ = poll.tick() => {
                    if self.segment_finished(saw_terminal, started, last_event).await {
                        break;
                    }
                }
            }
        }
    }

    fn observe(&mut self, event: AgentEvent) -> bool {
        if let Some(artifacts) = self.terminal.artifacts.as_mut() {
            artifacts.observe(&event);
        }
        if let Some(events) = &self.control.events {
            let _ = events.send(event.clone());
        }
        self.console.render(self.output, &event);
        match event {
            // A question parks the current segment and may allow a resume.
            AgentEvent::Complete { .. } | AgentEvent::NeedClarification { .. } => {}
            AgentEvent::Cancelled { .. } => {
                self.completion.interrupt(false);
                self.completion.start_drain(&self.invocation);
            }
            AgentEvent::Error { message } => {
                self.completion.start_drain(&self.invocation);
                self.completion.error = Some(message);
            }
            _ => return false,
        }
        true
    }

    async fn segment_finished(
        &mut self,
        saw_terminal: bool,
        started: Instant,
        last_event: Instant,
    ) -> bool {
        // A parked root may never send another event. Allow the exact runner
        // to finish persistence and usage accounting without resuming it.
        if let Some(since) = self.completion.stopping_since {
            return !self.invocation.active() || since.elapsed() >= Duration::from_secs(5);
        }
        if started.elapsed() < Duration::from_secs(2) {
            return false; // startup grace for runner registration
        }
        if saw_terminal {
            return last_event.elapsed() > Duration::from_millis(1200)
                && !self.invocation.active()
                && self.tree_quiescent().await;
        }
        // Broadcast events can lag behind a failed runner.
        if self.invocation.active() {
            return false;
        }
        let runners = self.state.agent_runners.read().await;
        match runners.get(&self.id).map(|runner| &runner.status) {
            Some(AgentStatus::Error(message)) => self.completion.error = Some(message.clone()),
            Some(AgentStatus::Cancelled) => self.completion.interrupt(false),
            _ => return false,
        }
        true
    }

    async fn tree_quiescent(&self) -> bool {
        // Check root status without holding the runners lock across storage I/O.
        if self
            .state
            .agent_runners
            .read()
            .await
            .get(&self.id)
            .is_some_and(|r| matches!(r.status, AgentStatus::Running | AgentStatus::Pending))
        {
            return false;
        }
        // A suspended root still owns work delegated to its children.
        match self.state.storage.load_session(&self.id).await {
            Ok(Some(session)) => session
                .agent_runtime_state
                .as_ref()
                .is_none_or(|s| s.waiting_for_children.is_none()),
            _ => true,
        }
    }
}
