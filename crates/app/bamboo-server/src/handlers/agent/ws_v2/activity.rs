//! Subscribe to `activity.<child-id>` for a `child_activity` snapshot at most
//! four times per second. The first snapshot also covers reconnect. No cursor
//! is needed. Calls are recent observations on this Host, not durable history.
//! An empty list indicates no retained observations. Unmatched running calls
//! do not establish liveness after the Actor snapshot reports a terminal state.
//!
//! An opt-in, current-state view. The authorized snapshot selects the Child
//! and activation. A later activation requires a fresh authorized subscription.
use std::sync::Arc;
use std::time::Duration;

use bamboo_domain::PublicActorSnapshotNode;
use tokio::task::JoinHandle;

use super::envelope::{Encoding, ServerEnvelope};
use super::forwarders::OutboundTx;
use crate::app_state::actor_events::{activity::Scope, ActorEventHub};

pub(super) fn spawn(
    hub: &Arc<ActorEventHub>,
    node: &PublicActorSnapshotNode,
    channel: &str,
    encoding: Encoding,
    out: OutboundTx,
) -> Option<JoinHandle<()>> {
    let scope = Scope::from_node(node)?;
    let mut changed = hub.activity.subscribe(scope.clone())?;
    let hub = hub.clone();
    let channel = channel.to_owned();
    Some(tokio::spawn(async move {
        let mut seq = 0;
        let mut previous = None;
        loop {
            let Ok(slot) = out.reserve().await else {
                return;
            };
            changed.borrow_and_update();
            let Some(snapshot) = hub.activity.snapshot(&scope) else {
                return;
            };
            let Ok(value) = serde_json::to_value(snapshot) else {
                return;
            };
            if previous.as_ref() != Some(&value) {
                seq += 1;
                let envelope = ServerEnvelope::event(&channel, seq, value.clone());
                let Some(frame) = envelope.encode(encoding) else {
                    return;
                };
                slot.send(frame);
                previous = Some(value);
            } else {
                drop(slot);
            }
            let next = tokio::time::Instant::now() + Duration::from_millis(250);
            tokio::select! {
                _ = out.closed() => return,
                result = changed.changed() => if result.is_err() { return },
            }
            tokio::time::sleep_until(next).await;
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::super::{
        subscribe, web, AppState, Duration, Encoding, HashMap, OutFrame, StreamExt, StreamMap,
    };
    use tempfile::tempdir;
    #[actix_web::test]
    async fn child_activity_requires_owner_and_a_canonical_child_activation() {
        use bamboo_agent_core::{Session, Storage};
        use bamboo_domain::{
            ActorActivationClaim, ActorControlPlaneBinding, ActorDirectoryPort,
            ActorPlacementIntent,
        };
        let dir = tempdir().unwrap();
        let state = web::Data::new(
            AppState::new(dir.path().canonicalize().unwrap())
                .await
                .unwrap(),
        );
        let root = Session::new("activity-root", "PRIVATE-MODEL");
        let child =
            Session::new_child_of("activity-child", &root, "PRIVATE-MODEL", "PRIVATE-TITLE");
        let store = &state.session_store;
        store.save_session(&root).await.unwrap();
        store.save_session(&child).await.unwrap();
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        let ch = format!("activity.{}", child.id);
        subscribe(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &ch,
            None,
            true,
        )
        .await;
        assert!(
            queues.is_empty(),
            "an unactivated Child is not an execution"
        );
        store.ensure_actor(&child.id).await.unwrap();
        store
            .bind_control_plane(
                &child.id,
                ActorControlPlaneBinding {
                    policy_revision: None,
                    placement_intent: Some(ActorPlacementIntent::Local),
                },
            )
            .await
            .unwrap();
        let now = chrono::Utc::now();
        let activation = store
            .claim_activation(&ActorActivationClaim {
                actor_id: child.id.clone(),
                run_id: "PRIVATE-RUN".into(),
                lease_owner: "PRIVATE-HOST".into(),
                lease_expires_at: now + chrono::Duration::minutes(5),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        store
            .start_activation(&activation.fence(), chrono::Utc::now())
            .await
            .unwrap();
        for (channel, owner) in [
            (ch.clone(), false),
            (format!("activity.{}", root.id), true),
            ("activity.unknown".into(), true),
        ] {
            subscribe(
                &state,
                &mut forwarders,
                &mut queues,
                0,
                Encoding::Json,
                &channel,
                None,
                owner,
            )
            .await;
            assert!(queues.is_empty() && forwarders.is_empty());
        }
        subscribe(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &ch,
            None,
            true,
        )
        .await;
        assert!(
            queues.contains_key(&ch),
            "authorized Child needs its own activity channel"
        );
        let (_, OutFrame::Text(raw)) = tokio::time::timeout(Duration::from_secs(5), queues.next())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected activity JSON");
        };
        assert!(!raw.contains("PRIVATE"));
        let frame: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            frame["event"],
            serde_json::json!({
                "type":"child_activity", "actor_id":child.id, "parent_actor_id":root.id,
                "root_actor_id":root.id,"activation_id":activation.activation_id,"attempt":activation.attempt,
                "truncated":false, "calls":[]
            })
        );
        use bamboo_agent_core::AgentEvent;
        use bamboo_engine::external_agents::actor_event_stream::{
            ActorEventObserver, ActorEventSourceOrder, ChildToolObservation, PublicActorEvent,
            PublicActorEventClass,
        };
        let observe = |sequence, event: AgentEvent| {
            state.actor_event_hub.observe_tool(
                PublicActorEvent {
                    actor_id: child.id.clone(),
                    root_actor_id: root.id.clone(),
                    parent_actor_id: Some(root.id.clone()),
                    activation_id: activation.activation_id.clone(),
                    attempt: activation.attempt,
                    class: PublicActorEventClass::Ephemeral,
                    event_id: "PRIVATE-EVENT".into(),
                    source_order: ActorEventSourceOrder {
                        lease_epoch: activation.lease_epoch,
                        execution_epoch: 1,
                        sequence,
                    },
                },
                ChildToolObservation::project(&event).unwrap(),
            );
        };
        observe(
            1,
            AgentEvent::ToolStart {
                tool_call_id: "PRIVATE-CALL".into(),
                tool_name: "Read".into(),
                arguments: serde_json::json!({"path": "PRIVATE-PATH"}),
            },
        );
        let (_, OutFrame::Text(raw)) = tokio::time::timeout(Duration::from_secs(5), queues.next())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected running call");
        };
        assert!(!raw.contains("PRIVATE"));
        let started: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(started["seq"], 2);
        let call = &started["event"]["calls"][0];
        assert_eq!(call["label"], "Read");
        assert_eq!(call["status"], "running");
        assert!(call["duration_ms"].is_null());
        observe(
            2,
            AgentEvent::ToolComplete {
                tool_call_id: "PRIVATE-CALL".into(),
                result: bamboo_domain::ToolResult::text(true, "PRIVATE-OUTPUT"),
            },
        );
        let (_, OutFrame::Text(raw)) = tokio::time::timeout(Duration::from_secs(5), queues.next())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected completed call");
        };
        assert!(!raw.contains("PRIVATE"));
        let completed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let done = &completed["event"]["calls"][0];
        assert_eq!(done["id"], call["id"]);
        assert_eq!(done["status"], "completed");
        assert!(done["duration_ms"].is_u64());
        subscribe(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Msgpack,
            &ch,
            None,
            true,
        )
        .await;
        let (_, OutFrame::Binary(raw)) =
            tokio::time::timeout(Duration::from_secs(5), queues.next())
                .await
                .unwrap()
                .unwrap()
        else {
            panic!("expected current state on resubscription");
        };
        let reopened: serde_json::Value = rmp_serde::from_slice(&raw).unwrap();
        assert_eq!(reopened["seq"], 1);
        assert_eq!(reopened["event"], completed["event"]);
        forwarders.remove(&ch).unwrap().abort();
    }
}
