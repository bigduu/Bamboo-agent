//! Hold the second material notice until the first display copy is durable.
use super::*;
use bamboo_domain::{
    SessionActivationDisposition, SessionActivationPort, SessionMessageEnvelope,
    SessionMessageKind, SessionMessageSource,
};

async fn wait_for_release(f: &Fixture, id: &str) {
    tokio::time::timeout(WAIT, async {
        while f
            .state
            .session_activation_router
            .has_activation_owner_or_reservation(id)
            .await
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("activation not released for {id}"));
}

#[actix_web::test]
async fn split_notices_keep_both_receipts_and_publish_one_report() {
    let f = Fixture::new_with_native_source(true).await;
    let parent_id = &f.reference.session_id;
    let caller = SessionCallerReference::from(&load(&f.state, parent_id).await);
    let target = managed_target(&f.state, &f.reference, ROOT_A).await;
    let inbox = &f.state.observer_subscriptions.inbox;
    // Admit both before waking the native consumer. No timing dependency on
    // how quickly the synthetic Worker answers the first follow-up.
    let mut inputs = Vec::new();
    for operation in ["first-subscribed-input", SCOPED_DELIVERY_OPERATION] {
        let mut envelope = SessionMessageEnvelope::user_input(ROOT_A, operation);
        envelope.source = SessionMessageSource::Session {
            session_id: parent_id.clone(),
        };
        envelope.kind = SessionMessageKind::PeerMessage;
        envelope.id =
            bamboo_domain::supervisor_current_user_message_id(&f.reference, &target, operation);
        envelope.correlation_id = Some(operation.into());
        let receipt = inbox
            .deliver_supervisor_followup_with_material_notifications(
                &caller,
                &f.reference,
                &target,
                &envelope,
                true,
            )
            .await
            .unwrap();
        inputs.push((envelope, receipt));
    }
    assert_ne!(inputs[0].1.generation, inputs[1].1.generation);
    let router = &f.state.session_activation_router;
    let mut worker_events = f.state.get_session_event_sender(ROOT_A).await.subscribe();
    assert_eq!(
        router
            .request_activation(ROOT_A, inputs[1].1.generation)
            .await
            .unwrap(),
        SessionActivationDisposition::ActivationReserved
    );
    wait_for_release(&f, ROOT_A).await;
    let mut worker_runs = Vec::new();
    while let Ok(event) = worker_events.try_recv() {
        if let bamboo_agent_core::AgentEvent::ExecutionStarted { run_id, .. } = event {
            worker_runs.push(run_id);
        }
    }
    assert_eq!(worker_runs.len(), 1);
    let worker_run = &worker_runs[0];
    let worker = load(&f.state, ROOT_A).await;
    let notices = bamboo_orchestration::managed_session::notification_candidates(&worker).unwrap();
    assert_eq!(notices.len(), 2);
    for (input, receipt) in &inputs {
        let (ack, _, _) = inbox
            .admitted_receipt_for_testing(input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&ack, receipt);
        assert!(notices
            .iter()
            .any(|n| n.input_receipt_id == input.id && &n.run_id == worker_run));
    }

    let mut events = f
        .state
        .get_session_event_sender(parent_id)
        .await
        .subscribe();
    let mut activations: Vec<String> = Vec::new();
    let mut ids = Vec::new();
    for notice in &notices {
        let delivered = replay_settled_material_notice(async || {
            inbox
                .deliver_managed_root_notification(notice, Utc::now())
                .await
        })
        .await
        .unwrap()
        .unwrap();
        assert!(delivered.pending);
        assert_eq!(
            router
                .reconcile_wake(parent_id, Utc::now())
                .await
                .unwrap()
                .disposition,
            Some(SessionActivationDisposition::ActivationReserved)
        );
        wait_for_release(&f, parent_id).await;
        let parent = load(&f.state, parent_id).await;
        let id = delivered.delivery.id;
        assert!(parent.session_inbox_admission().unwrap().contains(&id));
        let source = parent
            .messages
            .iter()
            .find(|m| m.id == id.as_str())
            .unwrap();
        assert!(bamboo_domain::session::history::is_internal_handoff(source));
        let marker = &source.metadata.as_ref().unwrap()["session_message"];
        let envelope: SessionMessageEnvelope = serde_json::from_value(marker.clone()).unwrap();
        let (ack, _, _) = inbox
            .admitted_receipt_for_testing(&envelope)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ack.id, id);
        let data = &marker["body"]["data"];
        assert_eq!(data["run_id"], worker_run.as_str());
        assert_eq!(
            data["inputs"][0]["receipt_id"],
            notice.input_receipt_id.as_str()
        );
        ids.push(id);
        if ids.len() == 1 {
            assert!(parent
                .messages
                .iter()
                .any(|m| m.role == bamboo_domain::Role::Assistant
                    && !bamboo_domain::session::history::is_hidden_from_ui(m)
                    && m.content.contains(SCOPED_DELIVERY_RESULT)));
        }
    }
    let parent = load(&f.state, parent_id).await;
    assert_ne!(ids[0], ids[1]);
    assert!(ids
        .iter()
        .all(|id| parent.session_inbox_admission().unwrap().contains(id)));

    let mut output = String::new();
    let mut completions = 0;
    while let Ok(event) = events.try_recv() {
        match event {
            bamboo_agent_core::AgentEvent::ExecutionStarted { run_id, .. } => {
                activations.push(run_id)
            }
            bamboo_agent_core::AgentEvent::Token { content }
            | bamboo_agent_core::AgentEvent::ReasoningToken { content } => {
                output.push_str(&content)
            }
            bamboo_agent_core::AgentEvent::Complete { .. } => completions += 1,
            _ => {}
        }
    }
    let reports = parent
        .messages
        .iter()
        .filter(|m| {
            m.role == bamboo_domain::Role::Assistant
                && !bamboo_domain::session::history::is_hidden_from_ui(m)
        })
        .count();
    assert_eq!(f.probe.source_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        (
            activations.len(),
            f.probe.parent_calls.load(Ordering::SeqCst),
            completions,
            output.matches(SCOPED_DELIVERY_RESULT).count(),
            reports
        ),
        (2, 1, 2, 1, 1)
    );
    assert_ne!(activations[0], activations[1]);
    f.state.shutdown().await;
}
