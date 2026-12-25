//! Session event sender management + the always-on notification relay.
//!
//! Re-exports the shared `get_or_create_event_sender` function from the
//! runtime crate. The `impl AppState` methods delegate to it and to the
//! free [`ensure_notification_relay`] below.

use std::collections::HashMap;
use std::sync::Arc;

use bamboo_agent_core::AgentEvent;
use bamboo_engine::auto_dream::{DreamCooldown, DreamPauseReason, DREAM_RUNTIME_SESSION_ID};
use tokio::sync::{broadcast, RwLock};

use super::watchers::SessionWatchers;

pub use bamboo_engine::execution::session_events::get_or_create_event_sender;

/// Dependencies the always-on notification relay needs, independent of a
/// full `AppState`.
///
/// Two call sites start this relay: [`super::AppState::ensure_notification_relay`]
/// (interactive/resume execution, and SSE/WS client subscribe) and the
/// schedule manager (`schedule_app::manager`, headless/scheduled runs — which
/// hold their own trimmed `ScheduleContext` rather than a full `AppState`,
/// since scheduled runs use a minimal tool/session surface). Bundling the
/// four `Arc`/cheap-clone fields the relay task actually touches lets both
/// callers share one implementation instead of two copies drifting apart.
#[derive(Clone)]
pub struct NotificationRelayDeps {
    pub notification_service: Arc<bamboo_notification::NotificationService>,
    pub session_event_senders: Arc<RwLock<HashMap<String, broadcast::Sender<AgentEvent>>>>,
    pub session_watchers: Arc<SessionWatchers>,
    pub config: Arc<tokio::sync::RwLock<bamboo_llm::Config>>,
}

fn dream_notice(
    service: &bamboo_notification::NotificationService,
    cooldown: DreamCooldown,
) -> Option<AgentEvent> {
    let reason = match cooldown.reason {
        DreamPauseReason::EmptyReply => "The model returned empty replies.",
        DreamPauseReason::NoProgress => "Extraction stopped producing new candidates.",
        DreamPauseReason::Other => "Background processing failed.",
        DreamPauseReason::Mixed => "Several different problems interrupted processing.",
    };
    let seconds = cooldown.retry_after.as_secs();
    let wait = if seconds.is_multiple_of(60) {
        format!("{} min", seconds / 60)
    } else {
        format!("{seconds} s")
    };
    service.notify_schedule_run_occurrence(
        DREAM_RUNTIME_SESSION_ID,
        Some(cooldown.streak_id),
        false,
        "AutoDream paused",
        format!(
            "{} consecutive runs could not finish. {reason} Bamboo will try again in {wait}.",
            cooldown.unsuccessful
        ),
    )
}

/// Server-owned observer setup injected into the engine's canonical child
/// scheduler. Both queued tool launches and reserved SessionInbox activations
/// therefore start the same always-on relay before child execution.
pub struct NotificationRelayLaunchHook {
    deps: NotificationRelayDeps,
}

impl NotificationRelayLaunchHook {
    pub fn new(deps: NotificationRelayDeps) -> Self {
        Self { deps }
    }
}

impl bamboo_engine::execution::ChildRunLaunchHook for NotificationRelayLaunchHook {
    fn before_child_launch(
        &self,
        job: &bamboo_engine::execution::SpawnJob,
        child_events: broadcast::Sender<AgentEvent>,
    ) {
        ensure_notification_relay(&self.deps, &job.child_session_id, child_events);
    }

    fn on_child_startup_blocked(
        &self,
        job: &bamboo_engine::execution::SpawnJob,
        parent_events: broadcast::Sender<AgentEvent>,
        reason: &'static str,
    ) {
        // A Child's startup problem must not end the parent's live stream.
        let body = format!("SubAgent {}: {reason}", job.child_session_id);
        if let Some(event) = self.deps.notification_service.mint_custom(
            &job.parent_session_id,
            "SubAgent startup blocked",
            body,
            bamboo_notification::NotificationPriority::Normal,
        ) {
            let _ = parent_events.send(event);
        }
    }
}

/// Ensure a notification relay task is running for `session_id`.
///
/// The relay subscribes to the session's event broadcast, runs the backend
/// notification policy on each event, and:
/// - re-broadcasts any resulting `AgentEvent::Notification` onto the same
///   channel so connected SSE/WS clients receive it, and
/// - fans it out to the configured delivery sinks (command/desktop/ntfy/bark — see
///   [`crate::notify_sinks::dispatch_to_sinks`]), reading the CURRENT config
///   on every notification so a hot-reloaded topic/token/toggle takes effect
///   immediately.
///
/// Idempotent for the exact session channel. Its RAII subscription releases the
/// registration on normal close, cancellation, or panic, and permits a recreated
/// channel to replace a still-draining old relay without losing notifications.
pub fn ensure_notification_relay(
    deps: &NotificationRelayDeps,
    session_id: &str,
    sender: broadcast::Sender<AgentEvent>,
) {
    let Some(mut subscription) = deps.session_watchers.begin_notification_relay(
        deps.notification_service.clone(),
        session_id,
        &sender,
    ) else {
        return;
    };
    let service = deps.notification_service.clone();
    let channel = sender.downgrade();
    let watchers = deps.session_watchers.clone();
    let config = deps.config.clone();
    let sid = session_id.to_string();
    drop(sender);
    tokio::spawn(async move {
        use tokio::sync::broadcast::error::RecvError;
        loop {
            match subscription.recv().await {
                Ok(event) => {
                    if let Some(notification) = service.notify(&sid, &event) {
                        // Build the sink payload before `notification` is moved
                        // into `tx.send` below.
                        let sink_notification =
                            crate::notify_sinks::SinkNotification::from_event(&notification);

                        // Publish back onto this generation only. Re-reading
                        // the map could inject a delayed old notification into
                        // a replacement channel after idle eviction/resume.
                        if let Some(tx) = channel.upgrade() {
                            let _ = tx.send(notification);
                        }

                        if let Some(sink_notification) = sink_notification {
                            let has_watcher = watchers.has_watcher(&sid);
                            let config_snapshot = config.read().await.clone();
                            crate::notify_sinks::dispatch_with_hook_admission(
                                &config_snapshot,
                                has_watcher,
                                &sink_notification,
                                watchers.lifecycle_hook_admission(),
                            );
                        }
                    }
                }
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => break,
            }
        }
    });
}

impl NotificationRelayDeps {
    pub(super) fn dream_notifier(&self) -> impl Fn(DreamCooldown) + Send + 'static {
        let deps = self.clone();
        move |cooldown| {
            if let Some(event) = dream_notice(&deps.notification_service, cooldown) {
                let deps = deps.clone();
                tokio::spawn(async move { deps.publish_notification(event).await });
            }
        }
    }

    /// Publish an already classified Host notification without creating a
    /// Session channel or injecting a terminal event into an active run.
    pub(crate) async fn publish_notification(&self, notification: AgentEvent) {
        let Some(payload) = crate::notify_sinks::SinkNotification::from_event(&notification) else {
            return;
        };
        let session_id = &payload.session_id;
        let tx = self
            .session_event_senders
            .read()
            .await
            .get(session_id)
            .cloned();
        if let Some(tx) = tx {
            let _ = tx.send(notification);
        }
        let has_watcher = self.session_watchers.has_watcher(session_id);
        let config_snapshot = self.config.read().await.clone();
        crate::notify_sinks::dispatch_with_hook_admission(
            &config_snapshot,
            has_watcher,
            &payload,
            self.session_watchers.lifecycle_hook_admission(),
        );
    }
}

impl super::AppState {
    /// Get (or create) a long-lived session event sender for a session id.
    ///
    /// This stream is intended for UI consumption and background activity; it should remain
    /// available even when no agent execution is running.
    pub async fn get_session_event_sender(
        &self,
        session_id: &str,
    ) -> tokio::sync::broadcast::Sender<bamboo_agent_core::AgentEvent> {
        get_or_create_event_sender(&self.session_event_senders, session_id).await
    }

    /// Bundles this `AppState`'s notification-relay dependencies (see
    /// [`NotificationRelayDeps`]).
    pub fn notification_relay_deps(&self) -> NotificationRelayDeps {
        NotificationRelayDeps {
            notification_service: self.notification_service.clone(),
            session_event_senders: self.session_event_senders.clone(),
            session_watchers: self.session_watchers.clone(),
            config: self.config.clone(),
        }
    }

    /// Ensure a notification relay task is running for `session_id`. See
    /// [`ensure_notification_relay`].
    pub fn ensure_notification_relay(
        &self,
        session_id: &str,
        sender: tokio::sync::broadcast::Sender<bamboo_agent_core::AgentEvent>,
    ) {
        ensure_notification_relay(&self.notification_relay_deps(), session_id, sender);
    }

    /// Fans a classified notification out to configured delivery sinks
    /// (command/desktop/ntfy/bark). Free of `&self` — the relay task started by
    /// [`ensure_notification_relay`] only holds cloned `Arc`s (not a full
    /// `AppState`), so this is a plain associated function over the values
    /// it needs; see [`crate::notify_sinks::dispatch_to_sinks`].
    pub fn dispatch_to_sinks(
        config: &bamboo_llm::Config,
        has_watcher: bool,
        notification: &crate::notify_sinks::SinkNotification,
    ) {
        crate::notify_sinks::dispatch_to_sinks(config, has_watcher, notification);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_engine::execution::{ChildRunLaunchHook, SpawnJob};
    use std::time::Duration;

    fn test_deps() -> (NotificationRelayDeps, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let notification_service = Arc::new(bamboo_notification::NotificationService::new(
            dir.path().join("prefs.json"),
        ));
        let deps = NotificationRelayDeps {
            notification_service,
            session_event_senders: Arc::new(RwLock::new(HashMap::new())),
            session_watchers: SessionWatchers::new(),
            config: Arc::new(tokio::sync::RwLock::new(bamboo_llm::Config::default())),
        };
        (deps, dir)
    }

    #[tokio::test]
    async fn dream_cooldown_respects_failure_preferences_and_reports_the_next_probe() {
        let (deps, _dir) = test_deps();
        {
            let mut config = deps.config.write().await;
            config.notifications.desktop.enabled = Some(false);
            assert!(
                crate::notify_sinks::attempted_channels(&config, false, "run_failed").is_empty()
            );
        }
        let (tx, mut rx) = broadcast::channel(4);
        deps.session_event_senders
            .write()
            .await
            .insert(DREAM_RUNTIME_SESSION_ID.into(), tx);
        let service = &deps.notification_service;
        let cooldown = DreamCooldown {
            streak_id: uuid::Uuid::new_v4(),
            reason: DreamPauseReason::EmptyReply,
            unsuccessful: 5,
            retry_after: Duration::from_secs(3600),
        };
        let mut prefs = service.preferences();
        prefs.on_run_failed = false;
        service.set_preferences(prefs.clone()).unwrap();
        assert!(dream_notice(service, cooldown).is_none());
        prefs.on_run_failed = true;
        service.set_preferences(prefs).unwrap();
        deps.dream_notifier()(cooldown);
        let event = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let notice = crate::notify_sinks::SinkNotification::from_event(&event).unwrap();
        assert_eq!(notice.category, "run_failed");
        assert_eq!(notice.session_id, DREAM_RUNTIME_SESSION_ID);
        assert_eq!(notice.title, "AutoDream paused");
        assert!(notice.body.contains("5 consecutive runs"));
        assert!(notice.body.contains("empty replies"));
        assert!(notice.body.contains("60 min"));
        assert!(dream_notice(service, cooldown).is_none());
        let next = DreamCooldown {
            streak_id: uuid::Uuid::new_v4(),
            ..cooldown
        };
        assert!(dream_notice(service, next).is_some());
    }

    #[test]
    fn child_startup_notice_is_nonterminal_and_deduped_per_child() {
        let (deps, _dir) = test_deps();
        let hook = NotificationRelayLaunchHook::new(deps);
        let (parent_events, mut events) = broadcast::channel(4);
        let mut job = SpawnJob {
            parent_session_id: "parent".into(),
            child_session_id: "first-child".into(),
            model: "model".into(),
            disabled_tools: None,
        };
        let reason = "Prior execution could not be confirmed stopped";

        hook.on_child_startup_blocked(&job, parent_events.clone(), reason);
        hook.on_child_startup_blocked(&job, parent_events.clone(), reason);
        job.child_session_id = "second-child".into();
        hook.on_child_startup_blocked(&job, parent_events, reason);

        for child_id in ["first-child", "second-child"] {
            assert!(matches!(
                events.try_recv(),
                Ok(AgentEvent::Notification { session_id, body, .. })
                    if session_id == "parent" && body == format!("SubAgent {child_id}: {reason}")
            ));
        }
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
    }

    #[tokio::test]
    async fn ensure_notification_relay_is_idempotent_and_classifies_events() {
        let (deps, _dir) = test_deps();
        let (tx, mut rx) = broadcast::channel(16);
        deps.session_event_senders
            .write()
            .await
            .insert("sess-1".to_string(), tx.clone());

        ensure_notification_relay(&deps, "sess-1", tx.clone());
        // A second call for the same session must be a no-op: `try_begin_relay`
        // only returns `true` once per session while a relay is active.
        assert!(!deps.notification_service.try_begin_relay("sess-1"));

        tx.send(AgentEvent::NeedClarification {
            question: "Which file?".to_string(),
            options: None,
            tool_call_id: Some("tc-1".to_string()),
            tool_name: None,
            allow_custom: true,
            source: None,
        })
        .unwrap();

        // The relay re-broadcasts the classified `Notification` onto the same
        // channel, after the raw event this subscriber also echoes back to
        // itself — loop past that echo (bounded by the outer timeout).
        let category = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let AgentEvent::Notification { category, .. } = rx.recv().await.unwrap() {
                    return category;
                }
            }
        })
        .await
        .expect("relay should classify and re-broadcast within the timeout");
        assert_eq!(category, "needs_clarification");
    }

    #[tokio::test]
    async fn ensure_notification_relay_exits_when_broadcast_channel_closes() {
        let (deps, _dir) = test_deps();
        let (tx, rx) = broadcast::channel::<AgentEvent>(16);

        ensure_notification_relay(&deps, "sess-closed", tx.clone());
        // Drop every `Sender` clone (the relay's own clone is dropped
        // internally right after subscribing) so the channel actually closes.
        drop(tx);
        drop(rx);

        // On `RecvError::Closed` the relay breaks its loop and calls
        // `end_relay`, which frees the session for `try_begin_relay` again.
        // Poll (bounded) instead of asserting immediately — the task's exit
        // is asynchronous from this test's perspective.
        let relay_ended = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if deps.notification_service.try_begin_relay("sess-closed") {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            relay_ended.is_ok(),
            "relay task did not exit after its broadcast channel closed"
        );
    }
}
