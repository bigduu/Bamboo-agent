//! Runner state types for background agent execution.
//!
//! Provides the `AgentRunner` and `AgentStatus` types that track the lifecycle
//! of an in-progress agent execution. These are used by the execution
//! orchestration layer across all background paths (HTTP execute, spawn, schedule).

use chrono::{DateTime, Utc};
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use bamboo_agent_core::{AgentEvent, TokenUsage};

pub use super::root_execution_lifetime::RootConversationObservation;

fn subagent_lifecycle_key(event: &AgentEvent) -> Option<(&str, &str)> {
    event
        .legacy_child_lifecycle_observation()
        .map(|observation| (observation.parent_session_id, observation.child_session_id))
}

/// Status of an agent execution runner.
///
/// Represents the lifecycle state of an agent run from initialization
/// through completion or error.
#[derive(Debug, Clone)]
pub enum AgentStatus {
    /// Agent is initialized but not yet running.
    Pending,

    /// Agent is currently executing.
    Running,

    /// Agent completed successfully.
    Completed,

    /// Agent execution was cancelled by user.
    Cancelled,

    /// Agent execution failed with an error message.
    Error(String),
}

/// Runner that manages agent execution for a session.
///
/// Each active agent run has an associated `AgentRunner` that coordinates
/// event broadcasting, cancellation, and status tracking.
///
/// # Event Broadcasting
///
/// Uses a broadcast channel to support multiple subscribers watching
/// the same agent run simultaneously.
///
/// # Cancellation
///
/// Provides a cancellation token that can be used to gracefully stop
/// an in-progress agent execution.
#[derive(Debug, Clone)]
pub struct AgentRunner {
    /// Physical outer-task lineage. Visible terminal status cannot replace it.
    pub(crate) root_execution: Arc<super::root_execution_lifetime::RootExecutionLifetime>,
    root_slot: super::root_execution_lifetime::RootRunnerSlot,
    /// Generation fence and activity clock shared only by this run's producers.
    pub event_publication: Arc<super::event_publication::EventPublication>,

    /// Message-only visible-text replay and broadcast for this exact run.
    pub visible_messages: Arc<super::visible_messages::VisibleMessageStream>,
    /// Broadcast sender for agent events.
    ///
    /// Allows multiple clients to subscribe to agent events
    /// via `event_sender.subscribe()`.
    pub event_sender: broadcast::Sender<AgentEvent>,

    /// Cancellation token for graceful shutdown.
    ///
    /// When triggered, the agent should stop execution at the
    /// next safe point.
    pub cancel_token: CancellationToken,

    /// Current status of the agent run.
    pub status: AgentStatus,

    /// Timestamp when the run was started.
    pub started_at: DateTime<Utc>,

    /// Timestamp when the run completed (if finished).
    pub completed_at: Option<DateTime<Utc>>,

    // Only the exact-run finalizer sets this. Legacy HTTP Stop also sets the
    // visible status/completed_at when it signals, which is not finalization;
    // an unqualified finalizer cannot prove which run it finalized.
    pub(super) execution_finalized: CancellationToken,
    pub(super) terminal_usage: Arc<OnceLock<TokenUsage>>,
    /// Launch-time limits shared by the Child watchdog and parent wait recovery.
    pub(crate) child_watchdog_policy: Option<super::spawn::ChildWatchdogPolicy>,
    child_completion_publication: Option<(DateTime<Utc>, Weak<()>)>,
    /// Only the native Inbox reservation can carry a prior committed result.
    /// This scheduling observation never enters Session history or a new run.
    pub(crate) inbox_predecessor: Option<Arc<super::ChildCompletionSource>>,
    // A Host may retain an observation only after exact Router ownership or
    // the retained FreshSync owner has been checked. It is not an authority.
    supervisor_run_target: Option<bamboo_domain::SupervisorCurrentUserTarget>,
    supervisor_run_workspace: Option<Option<String>>,

    /// The exact start event published by this runner's forwarder.
    pub published_execution_started: Option<AgentEvent>,

    /// Last token budget event to replay for new subscribers.
    ///
    /// When a new client subscribes to an ongoing run, this
    /// allows them to receive the most recent token usage info.
    pub last_budget_event: Option<AgentEvent>,

    /// Small ring of critical state events (TaskListUpdated, SubAgent*, etc.)
    /// cached for replay to late/reconnecting subscribers.
    ///
    /// Bounded to [`CRITICAL_EVENTS_CAPACITY`] entries; oldest are evicted.
    pub last_critical_events: Vec<AgentEvent>,

    /// Name of the most recently executed tool (if any).
    /// Updated live during execution for diagnostic visibility.
    pub last_tool_name: Option<String>,

    /// Phase of the most recently executed tool: "begin", "finished", or "error".
    /// Updated live during execution for diagnostic visibility.
    pub last_tool_phase: Option<String>,

    /// Timestamp of the last event received during this run.
    /// Updated live during execution for liveness checks.
    pub last_event_at: Option<DateTime<Utc>>,

    /// Number of completed rounds (turns) so far.
    /// Updated live during execution for progress tracking.
    pub round_count: u32,

    /// Unique identifier for this execution run.
    /// Generated fresh for every `try_reserve_runner` call so that
    /// frontend SSE events can be matched to the correct run even
    /// across reconnects.
    pub run_id: String,
}

impl Default for AgentRunner {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentRunner {
    /// Observe the exact attached Root conversation without granting write authority.
    pub fn root_conversation_observation(&self) -> Option<RootConversationObservation> {
        self.root_execution.conversation_observation(&self.run_id)
    }

    /// Denial-only maintenance signal; never a claim that this run is idle.
    pub fn root_reset_admission_reserved(&self) -> bool {
        self.root_execution.reset_admission_reserved()
    }

    /// The Host adapter must borrow the installed runner under its registry
    /// read/write guard. Snapshot clones cannot reserve reset admission.
    pub(crate) fn reserve_root_reset_admission(
        &self,
        session: &bamboo_domain::Session,
        epoch: u64,
        operation_id: Uuid,
    ) -> std::io::Result<super::root_execution_lifetime::RootResetAdmission> {
        self.root_slot
            .reserve_reset_admission(session, epoch, operation_id)
    }

    /// Includes lock-free event traffic as well as legacy diagnostic updates.
    pub fn last_activity_at(&self) -> Option<DateTime<Utc>> {
        self.last_event_at
            .max(self.event_publication.last_event_at())
    }

    /// Host-only observation, set under the exact live router-owner fence.
    pub fn bind_supervisor_run_target(
        &mut self,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        workspace_path: Option<&str>,
    ) {
        self.supervisor_run_target = Some(target.clone());
        self.supervisor_run_workspace = Some(workspace_path.map(str::to_owned));
    }

    /// This bit is set only by finalization of the matching run ID.
    pub fn exact_execution_finalized(&self) -> bool {
        self.execution_finalized.is_cancelled()
    }

    /// The exact SDK coordinator owns this marker from before terminal save
    /// until publication or exit. A leftover runner entry is insufficient.
    pub(crate) fn retain_child_completion_publication(
        &mut self,
        child_created_at: DateTime<Utc>,
    ) -> Arc<()> {
        let owner = Arc::new(());
        self.child_completion_publication = Some((child_created_at, Arc::downgrade(&owner)));
        owner
    }

    pub(crate) fn child_completion_publication_is_live(
        &self,
        source: &super::child_completion::ChildCompletionSource,
    ) -> bool {
        self.run_id == source.activation_run_id
            && self
                .child_completion_publication
                .as_ref()
                .is_some_and(|(birth, owner)| {
                    *birth == source.child_created_at && owner.strong_count() != 0
                })
    }

    /// Cumulative loop usage recorded by this exact runner's finalizer.
    pub fn terminal_usage(&self) -> Option<TokenUsage> {
        self.terminal_usage.get().copied()
    }

    /// Retain start identity independently of the bounded critical event cache.
    pub fn running_execution_started(&self) -> Option<&AgentEvent> {
        self.published_execution_started.as_ref().filter(|event| {
            matches!(self.status, AgentStatus::Running)
                && matches!(event, AgentEvent::ExecutionStarted { run_id, .. } if run_id == &self.run_id)
        })
    }

    /// Subscribe to the exact run's finalizer without granting the caller a way to signal it.
    pub fn wait_for_exact_finalization(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.execution_finalized.clone().cancelled_owned()
    }

    pub async fn wait_for_managed_work_root_stop(
        &self,
        session: &bamboo_domain::Session,
    ) -> std::io::Result<()> {
        if !crate::ticket_runtime::is_managed_work_root(session) {
            return Err(std::io::Error::other("managed Work Root required"));
        }
        tokio::time::timeout(
            bamboo_orchestration::managed_session::MAX_FINALIZATION_WAIT,
            self.root_execution
                .wait_for_work_stop(session, &self.run_id),
        )
        .await
        .map_err(|_| std::io::Error::other("exact managed Work Root stop timed out"))?
    }

    /// Compare an existing Host observation without treating it as a grant.
    /// Ordinary metadata edits may advance metadata_version, while the
    /// canonical target and Workspace are separately revalidated by the Host.
    pub fn supervisor_run_observation_matches(
        &self,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        workspace_path: Option<&str>,
    ) -> Option<bool> {
        match (&self.supervisor_run_target, &self.supervisor_run_workspace) {
            (None, None) => None,
            (Some(observed), Some(workspace)) => {
                let mut observed = observed.clone();
                observed.metadata_version = target.metadata_version;
                Some(&observed == target && workspace.as_deref() == workspace_path)
            }
            _ => Some(false),
        }
    }

    /// Only the exact execution finalizer can establish this terminal fact.
    pub fn supervisor_run_is_finalized_for(
        &self,
        target: &bamboo_domain::SupervisorCurrentUserTarget,
        workspace_path: Option<&str>,
    ) -> bool {
        self.execution_finalized.is_cancelled()
            && self.supervisor_run_observation_matches(target, workspace_path) == Some(true)
    }
    /// Broadcast channel capacity for agent events.
    pub const EVENT_CHANNEL_CAPACITY: usize = 1000;

    /// Maximum number of critical events cached for late-subscriber replay.
    pub const CRITICAL_EVENTS_CAPACITY: usize = 32;

    /// Create a new agent runner with default settings.
    ///
    /// Initializes a broadcast channel, a fresh cancellation token,
    /// and `Pending` status.
    pub fn new() -> Self {
        let (event_sender, _) = broadcast::channel(Self::EVENT_CHANNEL_CAPACITY);
        let root_execution = Arc::default();
        Self {
            root_slot: super::root_execution_lifetime::RootRunnerSlot::new(Arc::clone(
                &root_execution,
            )),
            root_execution,
            event_sender,
            event_publication: Arc::default(),
            visible_messages: Arc::default(),
            cancel_token: CancellationToken::new(),
            status: AgentStatus::Pending,
            started_at: Utc::now(),
            completed_at: None,
            execution_finalized: CancellationToken::new(),
            terminal_usage: Arc::default(),
            child_watchdog_policy: None,
            child_completion_publication: None,
            inbox_predecessor: None,
            supervisor_run_target: None,
            supervisor_run_workspace: None,
            published_execution_started: None,
            last_budget_event: None,
            last_critical_events: Vec::new(),
            last_tool_name: None,
            last_tool_phase: None,
            last_event_at: None,
            round_count: 0,
            run_id: Uuid::new_v4().to_string(),
        }
    }

    /// Normal replacement transfers the unique installed-slot responsibility.
    /// Other removals (including server idle eviction) invalidate old tokens.
    pub(super) fn transfer_root_slot(&mut self, previous: Option<&mut Self>) {
        if let Some(previous) = previous {
            previous.root_slot.disarm();
        }
        self.root_slot.disarm();
        self.root_slot =
            super::root_execution_lifetime::RootRunnerSlot::new(self.root_execution.clone());
    }

    /// Push a critical state event into the bounded replay cache.
    ///
    /// Sub-agent lifecycle entries are snapshots keyed by stable child id, not
    /// an event log: a rerunnable/resident child can produce many generations,
    /// and replaying older Start/Complete pairs makes the current generation
    /// ambiguous to reconnecting clients. Keep only the newest lifecycle state
    /// for each child while live subscribers still receive every event.
    ///
    /// If the remaining cache is full, the oldest entry is evicted.
    pub fn push_critical_event(&mut self, event: AgentEvent) {
        let lifecycle_id = match &event {
            AgentEvent::WorkflowActivated { event_id, .. }
            | AgentEvent::WorkflowDeactivated { event_id, .. } => Some(event_id),
            _ => None,
        };
        if lifecycle_id.is_some_and(|event_id| {
            self.last_critical_events
                .iter()
                .any(|existing| match existing {
                    AgentEvent::WorkflowActivated {
                        event_id: existing_id,
                        ..
                    }
                    | AgentEvent::WorkflowDeactivated {
                        event_id: existing_id,
                        ..
                    } => existing_id == event_id,
                    _ => false,
                })
        }) {
            return;
        }
        if let Some(key) = subagent_lifecycle_key(&event) {
            self.last_critical_events
                .retain(|existing| subagent_lifecycle_key(existing) != Some(key));
        }
        if matches!(&event, AgentEvent::ImageRequestStatus { .. }) {
            self.last_critical_events
                .retain(|existing| !matches!(existing, AgentEvent::ImageRequestStatus { .. }));
        }
        if matches!(&event, AgentEvent::UpstreamConnectionRetry { .. }) {
            self.last_critical_events
                .retain(|existing| !matches!(existing, AgentEvent::UpstreamConnectionRetry { .. }));
        }
        if self.last_critical_events.len() >= Self::CRITICAL_EVENTS_CAPACITY {
            let oldest = self
                .last_critical_events
                .iter()
                .position(|existing| {
                    !matches!(existing, AgentEvent::UpstreamConnectionRetry { .. })
                })
                .unwrap_or(0);
            self.last_critical_events.remove(oldest);
        }
        self.last_critical_events.push(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_request_status_replaces_only_the_previous_image_observation() {
        use bamboo_agent_core::agent::events::ImageDispatch;
        let mut runner = AgentRunner::new();
        runner.push_critical_event(started("child-1", "child"));
        for chat in [ImageDispatch::Held, ImageDispatch::Attempted] {
            let event = AgentEvent::ImageRequestStatus {
                session_id: "fixture".to_owned(),
                run_id: None,
                chat,
                vision: ImageDispatch::NotAttempted,
            }
            .bind_connection_retry_run(&runner.run_id);
            assert_eq!(event.session_id(), Some("fixture"));
            runner.push_critical_event(event);
        }
        assert!(matches!(runner.last_critical_events.as_slice(), [
            AgentEvent::SubAgentStarted {..},
            AgentEvent::ImageRequestStatus {chat: ImageDispatch::Attempted,run_id: Some(id), ..}
        ] if id == &runner.run_id));
    }

    #[test]
    fn connection_retry_replays_only_the_latest_observation() {
        let mut runner = AgentRunner::new();
        let waiting = |waiting| AgentEvent::UpstreamConnectionRetry {
            run_id: Some(runner.run_id.clone()),
            waiting,
            retry_at: waiting.then(Utc::now),
        };
        let (start, clear) = (waiting(true), waiting(false));
        runner.push_critical_event(start);
        for index in 0..AgentRunner::CRITICAL_EVENTS_CAPACITY {
            runner.push_critical_event(started(&format!("child-{index}"), "child"));
        }
        assert!(runner.last_critical_events.iter().any(|event| matches!(
            event,
            AgentEvent::UpstreamConnectionRetry { waiting: true, .. }
        )));
        runner.push_critical_event(clear);
        let retries: Vec<_> = runner
            .last_critical_events
            .iter()
            .filter(|event| matches!(event, AgentEvent::UpstreamConnectionRetry { .. }))
            .collect();
        assert!(matches!(
            retries.as_slice(),
            [AgentEvent::UpstreamConnectionRetry { waiting: false, .. }]
        ));
    }

    fn started(child_session_id: &str, title: &str) -> AgentEvent {
        AgentEvent::SubAgentStarted {
            parent_session_id: "parent".to_string(),
            child_session_id: child_session_id.to_string(),
            title: Some(title.to_string()),
        }
    }

    fn completed(child_session_id: &str, status: &str) -> AgentEvent {
        AgentEvent::SubAgentCompleted {
            parent_session_id: "parent".to_string(),
            child_session_id: child_session_id.to_string(),
            status: status.to_string(),
            error: None,
        }
    }

    fn wrapped(inner: AgentEvent) -> AgentEvent {
        AgentEvent::SubAgentEvent {
            parent_session_id: "root".into(),
            child_session_id: "parent".into(),
            event: Box::new(inner),
        }
    }

    #[test]
    fn critical_replay_keeps_only_latest_generation_state_per_child() {
        let mut runner = AgentRunner::new();

        // A stable resident child may be reused repeatedly inside one parent
        // runner. Reconnect must see S3 only, never the ambiguous historical
        // sequence S1,C1,S2,C2,S3.
        for event in [
            started("resident", "generation-1"),
            completed("resident", "completed"),
            started("resident", "generation-2"),
            completed("resident", "completed"),
            started("resident", "generation-3"),
        ] {
            runner.push_critical_event(event);
        }

        assert_eq!(runner.last_critical_events.len(), 1);
        assert!(matches!(
            &runner.last_critical_events[0],
            AgentEvent::SubAgentStarted {
                child_session_id,
                title: Some(title),
                ..
            } if child_session_id == "resident" && title == "generation-3"
        ));

        runner.push_critical_event(completed("resident", "completed"));
        assert_eq!(runner.last_critical_events.len(), 1);
        assert!(matches!(
            &runner.last_critical_events[0],
            AgentEvent::SubAgentCompleted {
                child_session_id,
                status,
                ..
            } if child_session_id == "resident" && status == "completed"
        ));
    }

    #[test]
    fn subagent_coalescing_preserves_other_children_and_recency() {
        let mut runner = AgentRunner::new();
        runner.push_critical_event(started("child-a", "a1"));
        runner.push_critical_event(started("child-b", "b1"));
        runner.push_critical_event(completed("child-a", "completed"));

        assert_eq!(runner.last_critical_events.len(), 2);
        assert!(matches!(
            &runner.last_critical_events[0],
            AgentEvent::SubAgentStarted {
                child_session_id, ..
            } if child_session_id == "child-b"
        ));
        assert!(matches!(
            &runner.last_critical_events[1],
            AgentEvent::SubAgentCompleted {
                child_session_id, ..
            } if child_session_id == "child-a"
        ));
    }

    #[test]
    fn wrapped_legacy_lifecycle_replays_once_and_cannot_double_count_direct_lifecycle() {
        let mut runner = AgentRunner::new();
        let legacy_start = wrapped(started("child-a", "initial"));
        assert!(legacy_start.is_replayable_session_state());
        runner.push_critical_event(legacy_start);
        runner.push_critical_event(started("child-a", "direct"));
        assert_eq!(runner.last_critical_events.len(), 1);
        assert!(matches!(
            &runner.last_critical_events[0],
            AgentEvent::SubAgentStarted { title: Some(title), .. } if title == "direct"
        ));
        runner.push_critical_event(wrapped(completed("child-a", "completed")));
        assert_eq!(runner.last_critical_events.len(), 1);
        assert!(matches!(
            &runner.last_critical_events[0],
            AgentEvent::SubAgentEvent { .. }
        ));
        assert!(runner.last_critical_events.len() <= AgentRunner::CRITICAL_EVENTS_CAPACITY);

        let invalid = AgentEvent::SubAgentEvent {
            parent_session_id: "root".into(),
            child_session_id: "unrelated".into(),
            event: Box::new(started("child-b", "forged")),
        };
        assert!(!invalid.is_replayable_session_state());
        assert!(invalid.legacy_child_lifecycle_observation().is_none());
    }
}
