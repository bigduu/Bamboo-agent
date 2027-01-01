use super::*;
use bamboo_domain::{PermissionMode, SessionMessageBody, SessionMessageContent, SessionMessageId};
use serde_json::json;

mod wire;

fn worker() -> Session {
    let parent = Session::new("parent", "model");
    let mut worker = Session::new_child_of("worker", &parent, "model", "Worker");
    worker.set_subagent_type("worker");
    worker.advance_child_launch_generation().unwrap();
    worker.set_raw_metadata("spawned_by", "SubAgent");
    worker.set_raw_metadata("assignment_prompt", "private task");
    worker.set_raw_metadata("responsibility", "private role");
    worker.add_message(Message::user(
        crate::session_app::child_session::format_child_assignment(
            &worker.title,
            "private role",
            "worker",
            "private task",
        ),
    ));
    worker
}

fn board_schema() -> ToolSchema {
    ToolSchema::function(
        TOOL,
        "",
        json!({
            "type":"object", "additionalProperties":false, "required":["action"],
            "properties":{
                "action":{"type":"string", "enum":["search","post"]},
                "kind":{"type":"string", "enum":["finding"]},
                "after":{"type":"integer","minimum":0}
            }
        }),
    )
}

#[test]
fn board_notice_only_with_usable_search_and_a_constant_size_revision_hint() {
    let mut tool = board_schema();
    assert!(searchable(std::slice::from_ref(&tool)));
    assert!(!searchable(&[]));
    assert!(!searchable(&[tool.clone(), tool.clone()]));
    tool.function.parameters["properties"]["action"]["enum"] = json!(["post"]);
    assert!(!searchable(&[tool]));
    assert!(hint(7).contains("kind=finding after=6"));
    assert!(hint(u64::MAX).len() < 150);
}

#[test]
fn board_notice_eligible_after_tools_but_respects_visibility_authority_and_budget() {
    let mut worker = worker();
    let mut config = AgentLoopConfig::default();
    let eligible = |s: &Session, c: &AgentLoopConfig| assignment(s, c, s.messages.last().unwrap());
    assert_eq!(eligible(&worker, &config), Some(0));
    worker.add_message(Message::tool_result("tool", "result"));
    assert_eq!(eligible(&worker, &config), Some(0));
    assert!(assignment(&worker, &config, &worker.messages[0]).is_none());
    config.permission_mode = Some(PermissionMode::Plan);
    assert!(eligible(&worker, &config).is_none());
    config.permission_mode = None;
    config.run_budget.max_tool_calls = Some(1);
    worker
        .agent_runtime_state
        .get_or_insert_default()
        .round
        .total_tool_calls = 1;
    assert!(eligible(&worker, &config).is_none());
    config.run_budget.max_tool_calls = None;
    worker.cancel_child_launch_generation();
    assert!(eligible(&worker, &config).is_none());
}

#[test]
fn board_notice_renewed_window_requires_an_admitted_direct_parent_assignment() {
    for author in ["parent", "other"] {
        let mut worker = worker();
        worker.advance_child_launch_generation().unwrap();
        worker.add_message(Message::assistant("last answer", None));
        let peer = SessionMessageEnvelope {
            id: SessionMessageId::new(),
            source: SessionMessageSource::Session {
                session_id: author.into(),
            },
            target_session_id: worker.id.clone(),
            kind: SessionMessageKind::PeerMessage,
            body: SessionMessageBody::Content(SessionMessageContent::text("private followup")),
            created_at: chrono::Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        worker.add_message(peer.to_provider_message().unwrap());
        let current =
            |s: &Session| assignment(s, &AgentLoopConfig::default(), s.messages.last().unwrap());
        assert!(current(&worker).is_none());
        worker.session_inbox_admission_mut().record(peer.id, 1);
        assert_eq!(current(&worker), (author == "parent").then_some(2));
    }
}

#[test]
fn board_notice_suppresses_only_successful_reads_of_this_revision() {
    let note = json!({"revision":7,"kind":"finding","text":"private"});
    for body in [json!({"note":note}), json!({"notes":[note]})] {
        let mut m = Message::tool_result("call", body.to_string());
        assert!(!read(&m, 7));
        m.metadata = Some(json!({"tool_name":"team_board"}));
        assert!(read(&m, 7));
        assert!(!read(&m, 8));
        m.tool_success = Some(false);
        assert!(!read(&m, 7));
    }
}
