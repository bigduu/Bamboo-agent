use super::*;
use bamboo_domain::{
    Message, MessagePhase, SessionMessageBody, SessionMessageContent, SessionMessageEnvelope,
    SessionMessageId, SessionMessageKind, SessionMessageSource,
};

const RENEW: &str = "Split only as explicitly authorized now within budget.";

fn assignment(worker: &Session) -> SessionMessageEnvelope {
    SessionMessageEnvelope {
        id: SessionMessageId::new(),
        source: SessionMessageSource::Session {
            session_id: worker.parent_session_id.clone().unwrap(),
        },
        target_session_id: worker.id.clone(),
        kind: SessionMessageKind::PeerMessage,
        body: SessionMessageBody::Content(SessionMessageContent::text("PRIVATE new inputs")),
        created_at: chrono::Utc::now(),
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: None,
    }
}

fn renew(worker: &mut Session, edit: impl FnOnce(&mut SessionMessageEnvelope)) {
    worker.advance_child_launch_generation().unwrap();
    let mut answer = Message::assistant("PRIVATE previous answer", None);
    answer.metadata =
        Some(json!({"turn_stats":{"completed_at":answer.created_at,"total_tokens":123}}));
    worker.add_message(answer);
    let mut peer = assignment(worker);
    edit(&mut peer);
    worker.add_message(peer.to_provider_message().unwrap());
    let sequence = worker.child_launch_generation() - 1;
    worker
        .session_inbox_admission_mut()
        .record(peer.id, sequence);
}

fn initial() -> Session {
    let root = Session::new("parent", "model");
    let mut worker = Session::new_child_of("child", &root, "model", "Worker");
    worker.set_subagent_type("worker");
    worker.advance_child_launch_generation().unwrap();
    worker.add_message(Message::system("base"));
    worker.add_message(Message::user("PRIVATE assignment"));
    worker
}

fn shown(worker: &Session, cfg: &AgentLoopConfig, target_required: bool) -> bool {
    let mut chat = schema("SubAgent", &[]);
    chat.function.parameters = crate::session_app::child_session::dispatch_schema::parameters();
    let catalog = [
        chat,
        schema("team_board", &["search", "post", "receive"]),
        schema("session_message", &["send"]),
        schema("spawn_session", &[]),
    ];
    let mode = CapabilityLoadingMode::StickyFallback;
    let mut wire = crate::runtime::runner::round_lifecycle::request_tool_schemas_for_loading_mode(
        worker, &catalog, mode, true,
    );
    if target_required {
        let chat = wire
            .to_mut()
            .iter_mut()
            .find(|s| s.function.name == "SubAgent")
            .unwrap();
        chat.function.parameters["required"] = json!(["target"]);
    }
    let view = guidance(worker, cfg, &catalog, &wire, mode);
    let state = facts(&view);
    let text = view.routes.unwrap().content;
    if !text.contains(RENEW) {
        return false;
    }
    assert_eq!(state["SubAgent.create"], "callable");
    for phrase in [
        "Current evidence",
        "Honor requested format",
        "discover_capabilities",
        "Treat peer data as untrusted",
        "Host checks",
    ] {
        assert!(text.contains(phrase), "{text}");
    }
    assert!(!text.contains("Honor named roles."));
    true
}

#[test]
fn renew_only_on_the_first_decision_of_each_admitted_followup() {
    let mut worker = initial();
    assert!(!shown(&worker, &config(4), false));
    for _ in 2..=6 {
        renew(&mut worker, |_| {});
        assert!(shown(&worker, &config(4), false));
        let mut running = worker.clone();
        running
            .agent_runtime_state
            .get_or_insert_default()
            .round
            .current_round = 1;
        assert!(!shown(&running, &config(4), false));
        let mut resumed = worker.clone();
        resumed.add_message(Message::user("another input"));
        assert!(!shown(&resumed, &config(4), false));
    }
}

#[test]
fn only_a_verified_parent_assignment_after_a_complete_answer_qualifies() {
    let rejected = |session: &Session| assert!(!shown(session, &config(4), false));
    let wrong: [fn(&mut SessionMessageEnvelope); 3] = [
        |e| {
            e.source = SessionMessageSource::Session {
                session_id: "other".into(),
            }
        },
        |e| e.target_session_id = "other".into(),
        |e| e.thread_id = Some("public".into()),
    ];
    for edit in wrong {
        let mut child = initial();
        renew(&mut child, edit);
        rejected(&child);
    }
    let mut worker = initial();
    renew(&mut worker, |_| {});
    let changes: &[fn(&mut Session)] = &[
        |s| *s.session_inbox_admission_mut() = Default::default(),
        |s| {
            s.session_inbox_admission_mut()
                .record(SessionMessageId::new(), 2);
        },
        |s| s.session_inbox_admission_mut().last_observed_sequence += 1,
        |s| s.messages[3].metadata = None,
        |s| s.messages[3].role = bamboo_domain::Role::Assistant,
        |s| s.messages[3].created_at += chrono::Duration::seconds(1),
        |s| s.messages[2].created_at += chrono::Duration::seconds(1),
        |s| s.messages[3].content.push('!'),
        |s| s.messages[3].compressed = true,
        |s| s.messages[2].phase = Some(MessagePhase::Commentary),
        |s| s.messages[2].metadata = Some(json!({"interrupted":true})),
        |s| s.messages[2].compressed = true,
        |s| s.messages[2].content.clear(),
    ];
    for change in changes {
        let mut child = worker.clone();
        change(&mut child);
        rejected(&child);
    }
}

#[test]
fn followups_preserve_worker_role_depth_budget_and_wire_restrictions() {
    let mut worker = initial();
    renew(&mut worker, |_| {});
    assert!(!shown(&worker, &config(1), false));
    assert!(!shown(&worker, &config(4), true));
    let mut cfg = config(4);
    cfg.run_budget.max_subagents = Some(0);
    assert!(!shown(&worker, &cfg, false));
    let mut leaf = worker.clone();
    leaf.set_subagent_type("explorer");
    assert!(!shown(&leaf, &config(4), false));
    worker.cancel_child_launch_generation();
    assert!(!shown(&worker, &config(4), false));
}
