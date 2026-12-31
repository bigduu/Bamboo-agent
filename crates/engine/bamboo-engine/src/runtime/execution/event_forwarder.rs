//! Event forwarding from MPSC to broadcast channels.
//!
//! Creates an MPSC channel for agent loop events and spawns a background task
//! that relays events to the session's broadcast sender while tracking runner
//! diagnostic state (budget events, tool execution, round progress).

use bamboo_domain::poison::recover_silently;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use tokio::sync::{broadcast, mpsc, watch, RwLock};
use tokio_util::sync::CancellationToken;

use bamboo_agent_core::AgentEvent;

use crate::events::account_sink::{reserve_account_slot, PendingEvent, ReservedAccountEvent};
use crate::events::{AccountEventSink, PreparedRootActorEvent, RootActorEventPublication};

use super::runner_state::AgentRunner;

/// The reason recorded in a visible message snapshot after its terminal frame.
pub fn visible_terminal_reason(event: &AgentEvent) -> Option<&'static str> {
    match event {
        AgentEvent::Complete { .. } => Some("complete"),
        AgentEvent::Cancelled { .. } => Some("cancelled"),
        AgentEvent::Error { .. } => Some("error"),
        _ => None,
    }
}

/// Inbox to the account-wide change feed: `(session_id, event)` before the
/// writer assigns a seq. Threaded as `Option` so engine-internal callers that
/// have no feed (tests, standalone embeddings) can pass `None`. Defined here so
/// the engine stays free of any `bamboo-server` dependency.
pub type AccountFeedInbox = mpsc::Sender<PendingEvent>;

#[derive(Clone)]
pub(crate) enum SessionAccountFeed {
    Legacy(Option<AccountFeedInbox>),
    // Related Child lifecycle and history frames share the keyed completion's
    // writer queue so it cannot overtake the public inbox bridge.
    Host(Arc<AccountEventSink>),
}

impl SessionAccountFeed {
    pub(crate) fn for_host(
        inbox: Option<AccountFeedInbox>,
        sink: Option<&Arc<AccountEventSink>>,
    ) -> Self {
        match sink {
            Some(sink)
                if inbox
                    .as_ref()
                    .is_some_and(|inbox| inbox.same_channel(&sink.inbox())) =>
            {
                Self::Host(sink.clone())
            }
            _ => Self::Legacy(inbox),
        }
    }

    pub(crate) async fn reserve(
        &self,
        session_id: &str,
        event: &AgentEvent,
        completion_id: Option<String>,
    ) -> std::io::Result<Option<ReservedSessionAccountEvent>> {
        match self {
            Self::Legacy(inbox) => reserve_account_inbox_event(inbox.as_ref(), session_id, event)
                .await
                .map(|permit| permit.map(ReservedSessionAccountEvent::Inbox)),
            Self::Host(sink) => {
                let route = event.session_id().unwrap_or(session_id);
                if let Some(id) = completion_id {
                    sink.reserve_child_terminal_event(route, event, id)
                        .await
                        .map(|permit| Some(ReservedSessionAccountEvent::Host(permit)))
                } else {
                    sink.reserve_session_event(route, event)
                        .await
                        .map(|permit| permit.map(ReservedSessionAccountEvent::Host))
                }
            }
        }
    }
}

pub(crate) enum ReservedSessionAccountEvent {
    Inbox(ReservedInboxEvent),
    Host(ReservedAccountEvent),
}

impl ReservedSessionAccountEvent {
    pub(crate) fn enqueue(self, event: &AgentEvent) {
        match self {
            Self::Inbox(permit) => permit.enqueue(event),
            Self::Host(permit) => permit.enqueue(),
        }
    }
}

#[cfg(test)]
#[path = "root_actor_event_forwarder_tests.rs"]
mod root_actor_tests;

/// Completion signal for the durable history barrier emitted at the end of a
/// run. The runner must not become replaceable until the forwarder has actually
/// published `SessionHistoryCommitted`; merely enqueueing the event leaves a
/// race where a successor can retire this generation first.
#[derive(Clone, Debug)]
pub struct HistoryCommitBarrier {
    revision: watch::Receiver<u64>,
    child_source: ChildHistorySource,
}

/// Forwarder-owned half of [`HistoryCommitBarrier`].
#[derive(Clone, Debug)]
pub struct HistoryCommitAcknowledger {
    revision: watch::Sender<u64>,
    child_source: ChildHistorySource,
}

type ChildHistorySource = Arc<Mutex<Option<(String, String)>>>;

#[cfg(feature = "test-utils")]
type HistoryCommitPause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[cfg(feature = "test-utils")]
static HISTORY_COMMIT_PAUSES: std::sync::LazyLock<Mutex<HashMap<String, HistoryCommitPause>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Pause the next history publication for this Session after its Main save.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn pause_history_commit_for_test(
    session_id: &str,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached, entered) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    assert!(HISTORY_COMMIT_PAUSES
        .lock()
        .unwrap()
        .insert(session_id.to_owned(), (reached, resume))
        .is_none());
    (entered, release)
}

/// Create the acknowledgment pair shared by an event producer and forwarder.
pub fn history_commit_barrier() -> (HistoryCommitAcknowledger, HistoryCommitBarrier) {
    let (revision_tx, revision_rx) = watch::channel(0);
    let child_source = Arc::default();
    (
        HistoryCommitAcknowledger {
            revision: revision_tx,
            child_source: Arc::clone(&child_source),
        },
        HistoryCommitBarrier {
            revision: revision_rx,
            child_source,
        },
    )
}

impl HistoryCommitAcknowledger {
    fn take_child_source(&self, session_id: &str) -> Option<String> {
        let mut source = recover_silently(self.child_source.lock());
        if source
            .as_ref()
            .is_some_and(|(child, _)| child == session_id)
        {
            return source.take().map(|(_, id)| id);
        }
        None
    }

    /// Mark one history barrier as synchronously published to every configured
    /// sink. Call this only after the publication fence accepts the event.
    pub fn acknowledge(&self) {
        self.revision
            .send_modify(|revision| *revision = revision.saturating_add(1));
    }
}

impl HistoryCommitBarrier {
    /// Enqueue a history barrier and wait until the matching forwarder has
    /// published it. Returns `false` if the forwarder disappeared first.
    pub async fn send_and_wait(
        &mut self,
        event_tx: &mpsc::Sender<AgentEvent>,
        session_id: String,
    ) -> bool {
        #[cfg(feature = "test-utils")]
        {
            let pause = HISTORY_COMMIT_PAUSES.lock().unwrap().remove(&session_id);
            if let Some((reached, resume)) = pause {
                let _ = reached.send(());
                let _ = resume.await;
            }
        }
        self.send_and_wait_with_child_source(event_tx, session_id, None)
            .await
    }

    pub(crate) async fn send_and_wait_with_child_source(
        &mut self,
        event_tx: &mpsc::Sender<AgentEvent>,
        session_id: String,
        source_id: Option<String>,
    ) -> bool {
        let observed = *self.revision.borrow_and_update();
        let Ok(permit) = event_tx.reserve().await else {
            return false;
        };
        if let Some(id) = source_id {
            // Only the final SDK coordinator stages a committed Child source.
            // The public marker stays unchanged on its dedicated run stream.
            *recover_silently(self.child_source.lock()) = Some((session_id.clone(), id));
        }
        permit.send(AgentEvent::SessionHistoryCommitted { session_id });

        loop {
            if *self.revision.borrow() > observed {
                return true;
            }
            if self.revision.changed().await.is_err() {
                return false;
            }
        }
    }
}

pub(crate) struct ReservedInboxEvent {
    permit: mpsc::OwnedPermit<PendingEvent>,
    route: String,
}

impl ReservedInboxEvent {
    pub(crate) fn enqueue(self, event: &AgentEvent) {
        self.permit.send((Some(self.route), event.clone()));
    }
}

async fn reserve_account_inbox_event(
    inbox: Option<&AccountFeedInbox>,
    session_id: &str,
    event: &AgentEvent,
) -> std::io::Result<Option<ReservedInboxEvent>> {
    let Some(inbox) = inbox.filter(|_| event.is_durable_change()) else {
        return Ok(None);
    };
    Ok(Some(ReservedInboxEvent {
        permit: reserve_account_slot(inbox).await?,
        route: event.session_id().unwrap_or(session_id).to_owned(),
    }))
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    use bamboo_agent_core::ToolResult;
    use serde_json::json;

    #[tokio::test]
    async fn budget_gauge_is_lossy_only_for_busy_or_retired_runs() {
        let runner = AgentRunner::new();
        let id = runner.run_id.clone();
        let gate = runner.event_publication.clone();
        let registry = RwLock::new(HashMap::from([("root".to_string(), runner)]));
        let (tx, mut rx) = broadcast::channel(4);
        let send = |run: &str, gate: &Arc<_>, total_tokens| {
            let usage = bamboo_agent_core::agent::events::TokenBudgetUsage {
                total_tokens,
                ..Default::default()
            };
            publish_budget_gauge(&registry, "root", run, gate, &tx, usage)
        };
        assert!(send(&id, &gate, 1));
        assert!(
            matches!(rx.try_recv().unwrap(), AgentEvent::TokenBudgetUpdated { usage } if usage.total_tokens == 1)
        );
        let reader = registry.read().await;
        assert!(send(&id, &gate, 2));
        drop(reader);
        assert!(!send("wrong-run", &gate, 3));
        assert!(!send(&id, &Arc::default(), 4));
        gate.retire().await;
        assert!(!send(&id, &gate, 5));
        assert!(rx.try_recv().is_err());
        let reader = registry.read().await;
        assert!(matches!(&reader["root"].last_budget_event,
            Some(AgentEvent::TokenBudgetUpdated { usage }) if usage.total_tokens == 1));
    }

    #[tokio::test]
    async fn generic_forwarder_projects_native_download_without_changing_ordinary_results() {
        let session_id = "generic-download-display";
        let (broadcast_tx, mut broadcast_rx) = broadcast::channel(16);
        let mut runner = AgentRunner::new();
        runner.status = super::super::runner_state::AgentStatus::Running;
        runner.event_sender = broadcast_tx.clone();
        let run_id = runner.run_id.clone();
        let runners = Arc::new(RwLock::new(HashMap::from([(
            session_id.to_string(),
            runner,
        )])));
        let (input, forwarder) =
            create_event_forwarder(session_id.to_string(), run_id, broadcast_tx, runners, None);
        assert!(matches!(
            broadcast_rx.recv().await.unwrap(),
            AgentEvent::ExecutionStarted { .. }
        ));

        let private = "private-file-url-and-bytes";
        input
            .send(AgentEvent::ToolStart {
                tool_call_id: "download".into(),
                tool_name: "browser".into(),
                arguments: json!({"action":"download","selector":private,"expected_epoch":9}),
            })
            .await
            .unwrap();
        input
            .send(AgentEvent::ToolError {
                tool_call_id: "download".into(),
                error: private.into(),
            })
            .await
            .unwrap();
        input
            .send(AgentEvent::ToolComplete {
                tool_call_id: "download".into(),
                result: ToolResult::text(false, private),
            })
            .await
            .unwrap();
        input
            .send(AgentEvent::ToolStart {
                tool_call_id: "read".into(),
                tool_name: "Read".into(),
                arguments: json!({"path":"readme.md"}),
            })
            .await
            .unwrap();
        input
            .send(AgentEvent::ToolComplete {
                tool_call_id: "read".into(),
                result: ToolResult::text(true, "ordinary Read result"),
            })
            .await
            .unwrap();
        input
            .send(AgentEvent::HookLifecycle {
                hook_name: private.into(),
                point: bamboo_domain::AgentHookPoint::AfterToolExecution,
                phase: private.into(),
                duration_ms: 7,
                decision: bamboo_domain::HookResult::WithContext {
                    result: Box::new(bamboo_domain::HookResult::Deny {
                        reason: private.into(),
                    }),
                    text: private.into(),
                },
            })
            .await
            .unwrap();
        drop(input);

        let mut visible = Vec::new();
        for _ in 0..6 {
            visible.push(
                tokio::time::timeout(std::time::Duration::from_secs(5), broadcast_rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        for event in &visible[..3] {
            assert!(!serde_json::to_string(event).unwrap().contains(private));
        }
        assert!(
            matches!(&visible[2], AgentEvent::ToolComplete { result, .. }
            if result.result == "Tool result hidden" && result.images.is_empty())
        );
        assert!(
            matches!(&visible[4], AgentEvent::ToolComplete { result, .. }
            if result.result == "ordinary Read result")
        );
        assert!(!serde_json::to_string(&visible[5])
            .unwrap()
            .contains(private));
        assert!(matches!(
            &visible[5],
            AgentEvent::HookLifecycle {
                point: bamboo_domain::AgentHookPoint::AfterToolExecution,
                duration_ms: 7,
                decision: bamboo_domain::HookResult::WithContext { .. },
                ..
            }
        ));
        forwarder.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hundreds_of_child_streams_progress_while_global_registry_is_locked() {
        let runners = Arc::new(RwLock::new(HashMap::new()));
        let mut streams = Vec::new();
        for index in 0..512 {
            let id = format!("child-{index}");
            let mut runner = AgentRunner::new();
            runner.status = super::super::runner_state::AgentStatus::Running;
            let mut receiver = runner.event_sender.subscribe();
            let sender = runner.event_sender.clone();
            let run_id = runner.run_id.clone();
            runners.write().await.insert(id.clone(), runner);
            let (input, task) = create_event_forwarder(id, run_id, sender, runners.clone(), None);
            assert!(matches!(
                receiver.recv().await.unwrap(),
                AgentEvent::ExecutionStarted { .. }
            ));
            streams.push((input, receiver, task));
        }
        let held_registry = runners.write().await;
        let started = std::time::Instant::now();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            futures::future::join_all(streams.iter_mut().map(|(input, receiver, _)| async move {
                for _ in 0..64 {
                    input
                        .send(AgentEvent::Token {
                            content: "delta".into(),
                        })
                        .await
                        .unwrap();
                }
                for _ in 0..64 {
                    assert!(matches!(
                        receiver.recv().await.unwrap(),
                        AgentEvent::Token { .. }
                    ));
                }
            }))
            .await;
        })
        .await
        .expect("independent token streams must not wait for registry ownership");
        eprintln!(
            "512 child streams / 32768 tokens with held registry: {:?}",
            started.elapsed()
        );
        assert!(held_registry
            .values()
            .all(|runner| runner.last_activity_at().is_some()));
        drop(held_registry);
        for (input, _, task) in streams {
            drop(input);
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn child_approval_change_routes_to_parent_account_envelope() {
        let (tx, mut rx) = mpsc::channel(4);
        let event = AgentEvent::ChildApprovalChanged {
            parent_session_id: "parent-1".into(),
            child_session_id: "child-1".into(),
            child_attempt: 1,
            request_id: "req-1".into(),
            version: 2,
            status: "approved".into(),
            reason: None,
            tool_name: "Bash".into(),
            permission: "execute".into(),
            resource: "/tmp/x".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            resolved_at: Some("2026-01-01T00:00:01Z".into()),
        };

        reserve_account_inbox_event(Some(&tx), "child-1", &event)
            .await
            .unwrap()
            .unwrap()
            .enqueue(&event);
        let (session_id, mirrored) = rx.recv().await.unwrap();
        assert_eq!(session_id.as_deref(), Some("parent-1"));
        assert!(matches!(mirrored, AgentEvent::ChildApprovalChanged { .. }));
    }

    #[tokio::test]
    async fn child_browser_approval_is_redacted_before_broadcast_replay_and_account_feed() {
        let session_id = "child-browser-private";
        let private = "private-download-selector";
        let (broadcast_tx, mut broadcast_rx) = broadcast::channel(8);
        let mut runner = AgentRunner::new();
        runner.status = super::super::runner_state::AgentStatus::Running;
        runner.event_sender = broadcast_tx.clone();
        let run_id = runner.run_id.clone();
        let runners = Arc::new(RwLock::new(HashMap::from([(
            session_id.to_string(),
            runner,
        )])));
        let (account_tx, mut account_rx) = mpsc::channel(8);
        let (event_tx, forwarder) = create_event_forwarder(
            session_id.into(),
            run_id,
            broadcast_tx,
            runners.clone(),
            Some(account_tx),
        );
        assert!(matches!(
            broadcast_rx.recv().await.unwrap(),
            AgentEvent::ExecutionStarted { .. }
        ));
        event_tx
            .send(AgentEvent::ChildApprovalChanged {
                parent_session_id: "parent-private".into(),
                child_session_id: session_id.into(),
                child_attempt: 4,
                request_id: "request-private".into(),
                version: 7,
                status: "denied".into(),
                reason: Some(private.into()),
                tool_name: "browser".into(),
                permission: private.into(),
                resource: format!("browser:17:download:css:{private}"),
                created_at: "2026-09-24T00:00:00Z".into(),
                resolved_at: Some("2026-09-24T00:00:01Z".into()),
            })
            .await
            .unwrap();
        let live = broadcast_rx.recv().await.unwrap();
        assert!(!serde_json::to_string(&live).unwrap().contains(private));
        let _started = account_rx.recv().await.unwrap();
        let (route, feed) = account_rx.recv().await.unwrap();
        assert_eq!(route.as_deref(), Some("parent-private"));
        assert!(!serde_json::to_string(&feed).unwrap().contains(private));
        assert!(
            !serde_json::to_string(&runners.read().await[session_id].last_critical_events)
                .unwrap()
                .contains(private)
        );
        drop(event_tx);
        forwarder.await.unwrap();
    }

    #[tokio::test]
    async fn history_commit_barrier_acknowledges_actual_publication() {
        let session_id = "session-history-barrier";
        let (broadcast_tx, mut broadcast_rx) = broadcast::channel(16);
        let mut runner = AgentRunner::new();
        runner.status = super::super::runner_state::AgentStatus::Running;
        runner.event_sender = broadcast_tx.clone();
        let run_id = runner.run_id.clone();
        let runners = Arc::new(RwLock::new(HashMap::from([(
            session_id.to_string(),
            runner,
        )])));
        let (event_tx, forwarder, mut barrier) = create_event_forwarder_with_history_commit_barrier(
            session_id.to_string(),
            run_id,
            broadcast_tx,
            runners,
            None,
        );

        assert!(matches!(
            broadcast_rx.recv().await.unwrap(),
            AgentEvent::ExecutionStarted { .. }
        ));
        assert!(
            barrier
                .send_and_wait(&event_tx, session_id.to_string())
                .await,
            "producer must not continue until the forwarder publishes the barrier"
        );
        assert!(matches!(
            broadcast_rx.recv().await.unwrap(),
            AgentEvent::SessionHistoryCommitted { session_id: id } if id == session_id
        ));

        drop(event_tx);
        forwarder.await.unwrap();
    }

    #[tokio::test]
    async fn delayed_old_forwarder_cannot_publish_after_successor_reservation() {
        let session_id = "session-generation";
        let (broadcast_tx, mut broadcast_rx) = broadcast::channel(16);
        let mut successor = AgentRunner::new();
        successor.run_id = "run-new".to_string();
        successor.status = super::super::runner_state::AgentStatus::Running;
        successor.event_sender = broadcast_tx.clone();
        let runners = Arc::new(RwLock::new(HashMap::from([(
            session_id.to_string(),
            successor,
        )])));

        // The successor is already visible on the shared transport before an
        // old forwarder task finally gets CPU time.
        broadcast_tx
            .send(AgentEvent::ExecutionStarted {
                run_id: "run-new".to_string(),
                session_id: session_id.to_string(),
                started_at: Utc::now().to_rfc3339(),
            })
            .unwrap();
        let (old_tx, old_forwarder) = create_event_forwarder(
            session_id.to_string(),
            "run-old".to_string(),
            broadcast_tx.clone(),
            runners,
            None,
        );
        let _ = old_tx
            .send(AgentEvent::NeedClarification {
                question: "stale".to_string(),
                options: Some(vec!["A".to_string()]),
                tool_call_id: Some("old-tool".to_string()),
                tool_name: Some("ConclusionWithOptions".to_string()),
                allow_custom: false,
                source: Some(bamboo_agent_core::PendingQuestionSource::PauseTool),
            })
            .await;
        drop(old_tx);
        old_forwarder.await.unwrap();

        assert!(matches!(
            broadcast_rx.recv().await.unwrap(),
            AgentEvent::ExecutionStarted { ref run_id, .. } if run_id == "run-new"
        ));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), broadcast_rx.recv())
                .await
                .is_err(),
            "old Started/Need/Complete must all be suppressed"
        );
    }

    #[tokio::test]
    async fn wrapped_child_lifecycle_reaches_bounded_legacy_replay_consumer() {
        let session_id = "root";
        let (broadcast_tx, mut broadcast_rx) = broadcast::channel(8);
        let mut runner = AgentRunner::new();
        runner.status = super::super::runner_state::AgentStatus::Running;
        runner.event_sender = broadcast_tx.clone();
        let run_id = runner.run_id.clone();
        let runners = Arc::new(RwLock::new(HashMap::from([(session_id.into(), runner)])));
        let (input, forwarder) = create_event_forwarder(
            session_id.into(),
            run_id,
            broadcast_tx,
            runners.clone(),
            None,
        );
        assert!(matches!(
            broadcast_rx.recv().await.unwrap(),
            AgentEvent::ExecutionStarted { .. }
        ));
        let legacy = AgentEvent::SubAgentEvent {
            parent_session_id: "root".into(),
            child_session_id: "parent".into(),
            event: Box::new(AgentEvent::SubAgentStarted {
                parent_session_id: "parent".into(),
                child_session_id: "grandchild".into(),
                title: Some("work".into()),
            }),
        };
        input.send(legacy).await.unwrap();
        assert!(matches!(
            broadcast_rx.recv().await.unwrap(),
            AgentEvent::SubAgentEvent { .. }
        ));
        let guard = runners.read().await;
        let cached = &guard[session_id].last_critical_events;
        assert_eq!(cached.len(), 1);
        assert!(matches!(&cached[0], AgentEvent::SubAgentEvent { .. }));
        drop(guard);
        drop(input);
        forwarder.await.unwrap();
    }
}

/// Create an MPSC channel for agent events and spawn a forwarding task
/// that relays events to the broadcast sender while tracking runner
/// diagnostic fields for live visibility.
///
/// `account_feed_inbox`, when present, also mirrors durable change events onto
/// the account-wide feed for resumable multi-client sync.
///
/// Returns `(mpsc_tx, forwarder_handle)`.
pub fn create_event_forwarder(
    session_id: String,
    run_id: String,
    broadcast_tx: broadcast::Sender<AgentEvent>,
    runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    account_feed_inbox: Option<AccountFeedInbox>,
) -> (mpsc::Sender<AgentEvent>, tokio::task::JoinHandle<()>) {
    let (event_tx, forwarder, _history_commit_barrier) =
        create_event_forwarder_with_history_commit_barrier(
            session_id,
            run_id,
            broadcast_tx,
            runners,
            account_feed_inbox,
        );
    (event_tx, forwarder)
}

/// Create an event forwarder plus a producer-side durable-history barrier.
/// Runtime paths that finalize and replace runner generations must use this
/// variant so they can await actual barrier publication before finalization.
pub fn create_event_forwarder_with_history_commit_barrier(
    session_id: String,
    run_id: String,
    broadcast_tx: broadcast::Sender<AgentEvent>,
    runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    account_feed_inbox: Option<AccountFeedInbox>,
) -> (
    mpsc::Sender<AgentEvent>,
    tokio::task::JoinHandle<()>,
    HistoryCommitBarrier,
) {
    create_event_forwarder_with_root_actor(
        session_id,
        run_id,
        broadcast_tx,
        runners,
        account_feed_inbox,
        None,
    )
}

/// Only an exhausted input channel permits normal post-stop handling. A retired
/// publication must leave the forwarder immediately, even with frames queued.
pub enum EventDisposition {
    Forward,
    Consumed,
    Retired,
}

/// Handle the local controls before projecting tools or reserving feed capacity.
pub fn handle_session_control(
    event: &AgentEvent,
    publication: &super::event_publication::EventPublication,
    visible: &super::visible_messages::VisibleMessageStream,
    publish_budget: impl FnOnce(bamboo_agent_core::agent::events::TokenBudgetUsage) -> bool,
) -> EventDisposition {
    let published = match event {
        AgentEvent::TokenBudgetUpdated { usage } => publish_budget(usage.clone()),
        AgentEvent::VisibleMessageStart {
            message_id,
            created_at,
        } => publication.publish(|| visible.start(message_id.clone(), *created_at)),
        AgentEvent::VisibleMessageDiscard { message_id } => {
            publication.publish(|| visible.discard(message_id))
        }
        _ => return EventDisposition::Forward,
    };
    if published {
        EventDisposition::Consumed
    } else {
        EventDisposition::Retired
    }
}

/// Publish non-runner frames under the same fence as their visible state.
/// Subscribers see new content before delivery and terminal state afterwards.
pub fn publish_visible_event(
    publication: &super::event_publication::EventPublication,
    visible: &super::visible_messages::VisibleMessageStream,
    event: AgentEvent,
    forward: impl FnOnce(AgentEvent),
) -> bool {
    let terminal = visible_terminal_reason(&event);
    let committed = matches!(event, AgentEvent::SessionHistoryCommitted { .. });
    publication.publish(|| {
        match &event {
            AgentEvent::RunnerProgress { round_count, .. } => visible.begin_round(*round_count),
            AgentEvent::Token { content } => visible.append(content.clone()),
            _ => {}
        }
        forward(event);
        if let Some(reason) = terminal {
            visible.mark_terminal(reason);
        }
        if committed {
            visible.history_committed();
        }
    })
}

/// Local display state shares the subscriber snapshot boundary, without
/// taking the physical Session writer. A busy registry can skip a sample.
/// The publication fence and run identity still exclude delayed producers.
pub fn publish_budget_gauge(
    runners: &RwLock<HashMap<String, AgentRunner>>,
    session_id: &str,
    run_id: &str,
    publication: &Arc<super::event_publication::EventPublication>,
    tx: &broadcast::Sender<AgentEvent>,
    usage: bamboo_agent_core::agent::events::TokenBudgetUsage,
) -> bool {
    let Ok(mut registry) = runners.try_write() else {
        return true;
    };
    let Some(runner) = registry.get_mut(session_id).filter(|runner| {
        runner.run_id == run_id && Arc::ptr_eq(publication, &runner.event_publication)
    }) else {
        return false;
    };
    publication.publish(|| {
        let event = AgentEvent::TokenBudgetUpdated { usage };
        runner.last_budget_event = Some(event.clone());
        let _ = tx.send(event);
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    Server,
    Engine,
}

enum PreparedForwardedEvent {
    Root(PreparedRootActorEvent),
    Session(Option<ReservedSessionAccountEvent>, &'static str),
}

impl PreparedForwardedEvent {
    async fn publish(
        self,
        publish: impl FnOnce(Option<ReservedSessionAccountEvent>) -> bool + Send + 'static,
    ) -> std::io::Result<()> {
        match self {
            Self::Root(root) => root.publish(Box::new(move || publish(None))).await,
            Self::Session(account, retired) => publish(account)
                .then_some(())
                .ok_or_else(|| std::io::Error::other(retired)),
        }
    }

    async fn publish_to_runner(
        self,
        runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
        session_id: &str,
        run_id: &str,
        publish: impl FnOnce(&mut AgentRunner, Option<ReservedSessionAccountEvent>) -> bool
            + Send
            + 'static,
    ) -> std::io::Result<()> {
        match self {
            Self::Root(root) => {
                root.publish_to_runner(runners, session_id, run_id, move |runner| {
                    publish(runner, None)
                })
                .await
            }
            Self::Session(account, retired) => {
                let mut runners = runners.write().await;
                let runner = runners
                    .get_mut(session_id)
                    .filter(|runner| runner.run_id == run_id)
                    .ok_or_else(|| std::io::Error::other(retired))?;
                publish(runner, account)
                    .then_some(())
                    .ok_or_else(|| std::io::Error::other(retired))
            }
        }
    }
}

async fn prepare_forwarded_event(
    origin: Origin,
    root_actor: Option<&RootActorEventPublication>,
    account_feed: &SessionAccountFeed,
    session_id: &str,
    event: &AgentEvent,
    child_source_id: Option<String>,
) -> std::io::Result<PreparedForwardedEvent> {
    if let Some(owner) = root_actor {
        owner
            .prepare(event.session_id().unwrap_or(session_id), event)
            .await
            .map(PreparedForwardedEvent::Root)
    } else {
        let retired = match origin {
            Origin::Server => "per-session event publication was retired",
            Origin::Engine => "event publication was retired",
        };
        match account_feed
            .reserve(session_id, event, child_source_id)
            .await
        {
            Ok(account) => Ok(PreparedForwardedEvent::Session(account, retired)),
            Err(error) if matches!(event, AgentEvent::SessionHistoryCommitted { .. }) => Err(error),
            Err(error) => {
                tracing::warn!(%error, "session event could not enter the account change feed");
                Ok(PreparedForwardedEvent::Session(None, retired))
            }
        }
    }
}

const ROOT_AUTHORITY_LOST: &str =
    "This run was interrupted because its execution ownership was lost. Reload the conversation before retrying.";

fn record_publication_rejection(
    error: &std::io::Error,
    session_id: &str,
    run_id: &str,
    request_id: Option<&str>,
    root_actor: Option<&crate::events::RootActorEventPublication>,
    phase: &'static str,
) -> String {
    use super::workspace_diagnostics::{record_failure, WorkspaceLogContext};
    let diagnostic_id = format!("RPA-{}", uuid::Uuid::new_v4().simple());
    if let Some(owner) = root_actor {
        let (lease_epoch, attempt, fence_id) = owner.diagnostic_identity();
        tracing::warn!(target: "bamboo.execution_publication", %diagnostic_id,
            lease_epoch, attempt, %fence_id, phase,
            "Root publication rejected under captured execution fence");
    }
    record_failure(
        WorkspaceLogContext {
            session_id,
            run_id: Some(run_id),
            request_id,
            diagnostic_id: Some(&diagnostic_id),
        },
        phase,
        error,
    )
}

enum PublishFailure<'a> {
    ReserveStart,
    PublishStart,
    Runtime(Option<&'a str>),
}

struct RootInterruption<'a> {
    session_id: &'a str,
    run_id: &'a str,
    runners: &'a Arc<RwLock<HashMap<String, AgentRunner>>>,
    publication: &'a super::event_publication::EventPublication,
    visible: &'a super::visible_messages::VisibleMessageStream,
    cancel_token: &'a CancellationToken,
}

impl RootInterruption<'_> {
    async fn reject(
        self,
        error: &std::io::Error,
        origin: Origin,
        owner: Option<&RootActorEventPublication>,
        failure: PublishFailure<'_>,
    ) {
        if origin == Origin::Server {
            interrupt_root_on_authority_loss(
                error,
                self.session_id,
                self.run_id,
                self.runners,
                self.publication,
                self.visible,
                self.cancel_token,
            )
            .await;
            return;
        }
        let (phase, request_id, interrupt) = match failure {
            PublishFailure::ReserveStart => {
                ("root_started_feed_reservation", None, owner.is_some())
            }
            PublishFailure::PublishStart => ("root_started_publication", None, true),
            PublishFailure::Runtime(id) => ("root_runtime_publication", id, true),
        };
        let diagnostic_id = record_publication_rejection(
            error,
            self.session_id,
            self.run_id,
            request_id,
            owner,
            phase,
        );
        if interrupt && bamboo_domain::SessionAuthorityConflict::is_cause_of(error) {
            self.close(&diagnostic_id).await;
        }
    }

    async fn close(self, diagnostic_id: &str) {
        // Retain the original exact-owner cancellation/publication behavior.
        // A diagnostic number never permits mutation or retries a tool.
        self.cancel_token.cancel();
        self.publication.retire().await;
        self.visible.mark_terminal("error");
        let guard = self.runners.read().await;
        if let Some(runner) = guard
            .get(self.session_id)
            .filter(|runner| runner.run_id == self.run_id)
        {
            let _ = runner.event_sender.send(AgentEvent::Error {
                message: format!(
                    "{ROOT_AUTHORITY_LOST} [actor_authority_conflict; {diagnostic_id}]"
                ),
            });
        }
    }
}

/// Close only the obsolete run's live transport. This is not a runtime-state
/// publication: it never enters the account journal, replay cache, or storage.
/// The exact local runner guard keeps this fixed error ahead of any successor's
/// Started frame on the shared session channel. A successor already installed
/// in the registry must not receive the obsolete run's error or cancellation.
/// Server adapters share this boundary with the generic engine forwarder.
pub async fn interrupt_root_on_authority_loss(
    error: &std::io::Error,
    session_id: &str,
    run_id: &str,
    runners: &Arc<RwLock<HashMap<String, AgentRunner>>>,
    publication: &super::event_publication::EventPublication,
    visible: &super::visible_messages::VisibleMessageStream,
    cancel_token: &CancellationToken,
) {
    if !bamboo_domain::SessionAuthorityConflict::is_cause_of(error) {
        return;
    }
    let diagnostic_id = record_publication_rejection(
        error,
        session_id,
        run_id,
        None,
        None,
        "root_authority_interrupt",
    );
    RootInterruption {
        session_id,
        run_id,
        runners,
        publication,
        visible,
        cancel_token,
    }
    .close(&diagnostic_id)
    .await;
}

/// Capture only the already installed run's live transport. The registry guard
/// is released here, before waiting for account capacity.
pub async fn capture_root_startup_transport(
    runners: &RwLock<HashMap<String, AgentRunner>>,
    session_id: &str,
    run_id: &str,
) -> Option<(
    Arc<super::event_publication::EventPublication>,
    Arc<super::visible_messages::VisibleMessageStream>,
    CancellationToken,
)> {
    let guard = runners.read().await;
    let runner = guard
        .get(session_id)
        .filter(|runner| runner.run_id == run_id)?;
    Some((
        runner.event_publication.clone(),
        runner.visible_messages.clone(),
        runner.cancel_token.clone(),
    ))
}

/// The Root adapter passes its immutable capability before any Started frame.
/// Legacy Child/Supervisor/standalone callers keep the existing queue behavior.
pub fn create_event_forwarder_with_root_actor(
    session_id: String,
    run_id: String,
    broadcast_tx: broadcast::Sender<AgentEvent>,
    runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    account_feed_inbox: Option<AccountFeedInbox>,
    root_actor: Option<RootActorEventPublication>,
) -> (
    mpsc::Sender<AgentEvent>,
    tokio::task::JoinHandle<()>,
    HistoryCommitBarrier,
) {
    create_event_forwarder_for_account(
        session_id,
        run_id,
        broadcast_tx,
        runners,
        SessionAccountFeed::Legacy(account_feed_inbox),
        root_actor,
    )
}

pub(crate) fn create_event_forwarder_for_account(
    session_id: String,
    run_id: String,
    broadcast_tx: broadcast::Sender<AgentEvent>,
    runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    account_feed: SessionAccountFeed,
    root_actor: Option<RootActorEventPublication>,
) -> (
    mpsc::Sender<AgentEvent>,
    tokio::task::JoinHandle<()>,
    HistoryCommitBarrier,
) {
    let (mpsc_tx, mut mpsc_rx) = mpsc::channel::<AgentEvent>(100);
    let (history_commit_acknowledger, history_commit_barrier) = history_commit_barrier();
    let forward = async move {
        if root_actor
            .as_ref()
            .is_some_and(|owner| !owner.matches_execution(&session_id, &run_id))
        {
            tracing::warn!(%session_id, %run_id, "Root forwarder handoff does not match its execution");
            return;
        }
        // A bound Root never enters the legacy account queue.
        let account_feed = if root_actor.is_some() {
            SessionAccountFeed::Legacy(None)
        } else {
            account_feed
        };
        SessionEventForwarder {
            session_id: &session_id,
            run_id: &run_id,
            runners: &runners,
            tx: &broadcast_tx,
            root_actor: root_actor.as_ref(),
            history: &history_commit_acknowledger,
        }
        .drain(&mut mpsc_rx, account_feed, Origin::Engine)
        .await;
    };
    (mpsc_tx, tokio::spawn(forward), history_commit_barrier)
}

/// The immutable route captured for one runner generation. Token delivery never
/// takes the registry lock. Durable capacity is reserved before publication.
pub struct SessionEventForwarder<'a> {
    pub session_id: &'a str,
    pub run_id: &'a str,
    pub runners: &'a Arc<RwLock<HashMap<String, AgentRunner>>>,
    pub tx: &'a broadcast::Sender<AgentEvent>,
    pub root_actor: Option<&'a RootActorEventPublication>,
    pub history: &'a HistoryCommitAcknowledger,
}

fn broadcast_event(
    tx: &broadcast::Sender<AgentEvent>,
    event: AgentEvent,
    account: Option<ReservedSessionAccountEvent>,
) {
    if let Some(account) = account {
        account.enqueue(&event);
    }
    let _ = tx.send(event);
}

impl SessionEventForwarder<'_> {
    /// The server runs post-stop auto-answer only after the input stream ended
    /// normally. A superseded or rejected publication must stop that path.
    pub async fn forward_server(
        self,
        rx: &mut mpsc::Receiver<AgentEvent>,
        sink: Arc<AccountEventSink>,
    ) -> bool {
        self.drain(rx, SessionAccountFeed::Host(sink), Origin::Server)
            .await
    }

    async fn drain(
        self,
        rx: &mut mpsc::Receiver<AgentEvent>,
        feed: SessionAccountFeed,
        origin: Origin,
    ) -> bool {
        let Self {
            session_id,
            run_id,
            runners,
            tx,
            root_actor,
            history,
        } = self;
        let started = AgentEvent::ExecutionStarted {
            run_id: run_id.to_owned(),
            session_id: session_id.to_owned(),
            started_at: Utc::now().to_rfc3339(),
        };
        let Some((publication, visible, cancel_token)) =
            capture_root_startup_transport(runners, session_id, run_id).await
        else {
            return false;
        };
        let interruption = RootInterruption {
            session_id,
            run_id,
            runners,
            publication: &publication,
            visible: &visible,
            cancel_token: &cancel_token,
        };
        let reservation = match prepare_forwarded_event(
            origin, root_actor, &feed, session_id, &started, None,
        )
        .await
        {
            Ok(value) => value,
            Err(error) => {
                if origin == Origin::Server {
                    tracing::warn!(%session_id, %run_id, %error, "Root start account reservation failed");
                }
                interruption
                    .reject(&error, origin, root_actor, PublishFailure::ReserveStart)
                    .await;
                return false;
            }
        };
        let start_tx = tx.clone();
        if let Err(error) = reservation
            .publish_to_runner(
                runners.clone(),
                session_id,
                run_id,
                move |runner, account| {
                    runner.published_execution_started = Some(started.clone());
                    broadcast_event(&start_tx, started, account);
                    true
                },
            )
            .await
        {
            interruption
                .reject(&error, origin, root_actor, PublishFailure::PublishStart)
                .await;
            return false;
        }
        let mut tool_event_display = bamboo_agent_core::NativeToolEventDisplay::default();
        let mut lifecycle_ids = std::collections::HashSet::new();
        while let Some(event) = rx.recv().await {
            match handle_session_control(&event, &publication, &visible, |usage| {
                publish_budget_gauge(runners, session_id, run_id, &publication, tx, usage)
            }) {
                EventDisposition::Forward => {}
                EventDisposition::Consumed => continue,
                EventDisposition::Retired => return false,
            }
            let event = tool_event_display.project(event);
            let event = crate::external_agents::live::approval_event_for_display(event)
                .bind_connection_retry_run(run_id);

            if origin == Origin::Server {
                if let AgentEvent::WorkflowActivated { event_id, .. }
                | AgentEvent::WorkflowDeactivated { event_id, .. } = &event
                {
                    if !lifecycle_ids.insert(event_id.clone()) {
                        tracing::debug!(%session_id, "duplicate workflow lifecycle event suppressed before forwarding");
                        continue;
                    }
                }
            }
            let replayable = event.is_replayable_session_state();
            let tool = matches!(
                &event,
                AgentEvent::ToolStart { .. } | AgentEvent::ToolLifecycle { .. }
            );
            let history_commit = matches!(&event, AgentEvent::SessionHistoryCommitted { .. });
            let engine = origin == Origin::Engine;
            let update_runner = replayable
                || tool
                || (engine && matches!(&event, AgentEvent::RunnerProgress { .. }));
            let child_source_id = match &event {
                AgentEvent::SessionHistoryCommitted { session_id: child }
                    if engine && child == session_id =>
                {
                    history.take_child_source(child)
                }
                _ => None,
            };
            // The server fences history commits explicitly. The engine also
            // fences all progress written through the runner registry.
            let owner = root_actor.filter(|_| {
                (if engine {
                    update_runner
                } else {
                    replayable || history_commit
                }) || event.is_durable_change()
                    || visible_terminal_reason(&event).is_some()
            });
            let reservation =
                prepare_forwarded_event(origin, owner, &feed, session_id, &event, child_source_id)
                    .await;
            // Rejections only record a tool id. Do not copy every token or result.
            let request_id = match &event {
                AgentEvent::ToolStart { tool_call_id, .. }
                | AgentEvent::ToolComplete { tool_call_id, .. }
                | AgentEvent::ToolError { tool_call_id, .. }
                | AgentEvent::ToolLifecycle { tool_call_id, .. }
                    if engine =>
                {
                    Some(tool_call_id.clone())
                }
                _ => None,
            };
            let tx = tx.clone();
            let result = match reservation {
                Err(error) => Err(error),
                Ok(prepared) if !update_runner => {
                    let publication = publication.clone();
                    let visible = visible.clone();
                    prepared
                        .publish(move |account| {
                            publish_visible_event(&publication, &visible, event, |event| {
                                broadcast_event(&tx, event, account)
                            })
                        })
                        .await
                }
                Ok(prepared) => {
                    let publication = publication.clone();
                    prepared
                        .publish_to_runner(
                            runners.clone(),
                            session_id,
                            run_id,
                            move |runner, account| {
                                if engine {
                                    runner.last_event_at = Some(Utc::now());
                                    publication.touch();
                                }
                                if replayable {
                                    runner.push_critical_event(event.clone());
                                }
                                let deliver = |runner: &mut AgentRunner| {
                                    match &event {
                                        AgentEvent::ToolStart { tool_name, .. } => {
                                            runner.last_tool_name = Some(tool_name.clone());
                                            runner.last_tool_phase = Some("begin".into());
                                        }
                                        AgentEvent::ToolLifecycle {
                                            tool_name, phase, ..
                                        } => {
                                            runner.last_tool_name = Some(tool_name.clone());
                                            runner.last_tool_phase = Some(phase.clone());
                                        }
                                        AgentEvent::RunnerProgress { round_count, .. }
                                            if engine =>
                                        {
                                            runner.round_count = *round_count;
                                            runner.visible_messages.begin_round(*round_count);
                                        }
                                        _ => {}
                                    }
                                    broadcast_event(&tx, event, account);
                                };
                                if !engine && tool {
                                    return runner
                                        .event_publication
                                        .clone()
                                        .publish(|| deliver(runner));
                                }
                                deliver(runner);
                                true
                            },
                        )
                        .await
                }
            };
            if let Err(error) = result {
                if origin == Origin::Server {
                    tracing::warn!(%session_id,%run_id,%error,"runtime session event publication rejected");
                }
                interruption
                    .reject(
                        &error,
                        origin,
                        root_actor,
                        PublishFailure::Runtime(request_id.as_deref()),
                    )
                    .await;
                return false;
            }
            if history_commit {
                history.acknowledge();
            }
        }
        true
    }
}
