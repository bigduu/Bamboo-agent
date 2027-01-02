//! Exercise the approved dispatch shared by Server, Connect and the SDK.
use super::*;
use crate::session_app::child_session::shared_brief::Source;
use bamboo_agent_core::tools::{
    context::{assistant_tool_call_for_dispatch, AssistantToolCallBatch},
    with_executing_session_caller, with_retained_tool_execution, ToolError, ToolExecutionContext,
};
use bamboo_domain::SessionCallerReference;
use bamboo_tools::permission::with_permission_replay_generation;
use serde_json::json;

struct Reader;

#[async_trait::async_trait]
impl ToolExecutor for Reader {
    async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
        panic!("approval needs an execution context");
    }

    async fn execute_with_context(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        assert!(assistant_tool_call_for_dispatch("owner", "other", "SubAgent").is_none());
        let mut args = serde_json::from_str(&call.function.arguments).unwrap();
        let brief = Source::take(&mut args, &ctx.to_tool_ctx())?;
        assert!(brief.is_some());
        assert_eq!(args, json!({"message":"task"}));
        Ok(ToolResult::text(true, "approved"))
    }

    fn list_tools(&self) -> Vec<bamboo_agent_core::ToolSchema> {
        Vec::new()
    }
}

async fn parked(ambiguous: bool) -> (Session, ToolCall) {
    let mut session = Session::new("owner", "model");
    let call = ToolCall::function(
        "call-1",
        "SubAgent",
        json!({"message":"task","shared_brief":{"title":"table","text":"A=3"}}).to_string(),
    );
    let mut calls = vec![call.clone(), ToolCall::function("other", "SubAgent", "{}")];
    session.add_message(Message::assistant("", Some(calls.clone())));
    let mut failed = std::collections::HashSet::new();
    if ambiguous {
        // The failed call is absent from durable history but makes this ID ambiguous.
        calls.push(ToolCall::function("call-1", "SubAgent", "{"));
        failed.insert("{".to_string());
    }
    let batch = AssistantToolCallBatch::capture_checkpointed(&session, &calls, &failed, |name| {
        Some(name.to_owned())
    })
    .unwrap();
    let mut request = tests::permission_request(
        &session.id,
        "gen",
        "chat",
        vec![PermissionDecisionKind::AllowOnce],
    );
    request.tool_name = "SubAgent".into();
    let mut result = Message::tool_result(
        &call.id,
        json!({"status":"awaiting_permission_approval","permission_request": request}).to_string(),
    );
    AssistantToolCallBatch::scope(Some(batch), async {
        PermissionReplayOrigin::new(
            Some(SessionCallerReference::from(&session)),
            None,
            &session.id,
            &call,
            "SubAgent",
            None,
            true,
        )
        .bind_waiting_message(&mut result);
    })
    .await;
    session.add_message(result);
    let restored = serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap();
    (restored, call)
}

async fn replay(
    session: &Session,
    call: &ToolCall,
    generation: &str,
    caller: bool,
    retained: bool,
) -> bool {
    let target = find_permission_replay_target(session, &call.id, Some("gen")).unwrap();
    let Ok(execution) = restore_permission_replay_execution(session, &target, "SubAgent") else {
        return false;
    };
    let mut ctx = ToolExecutionContext::none(&call.id);
    ctx.session_id = Some(&session.id);
    let result = with_permission_replay_generation(
        &session.id,
        &call.id,
        Some(generation),
        with_retained_tool_execution(
            if retained { execution } else { None },
            with_executing_session_caller(
                caller.then(|| SessionCallerReference::from(session).into()),
                crate::runner::execute_approved_tool(
                    &Reader,
                    session,
                    None,
                    std::iter::empty(),
                    call,
                    "SubAgent",
                    ctx,
                ),
            ),
        ),
    )
    .await;
    assert!(assistant_tool_call_for_dispatch(&session.id, &call.id, "SubAgent").is_none());
    result.is_ok()
}

#[tokio::test]
async fn shared_brief_approved_replay_requires_the_original_generation_and_caller() {
    let (session, call) = parked(false).await;
    assert!(replay(&session, &call, "gen", true, true).await);
    assert!(!replay(&session, &call, "old", true, true).await);
    assert!(!replay(&session, &call, "gen", false, true).await);
    assert!(!replay(&session, &call, "gen", true, false).await);
    let (ambiguous, call) = parked(true).await;
    assert!(!replay(&ambiguous, &call, "gen", true, true).await);
}

#[tokio::test]
async fn shared_brief_replay_cannot_rebind_edited_replaced_or_duplicated_history() {
    let (session, call) = parked(false).await;
    for mutation in [
        |s: &mut Session| s.messages[0].id = "replacement".into(),
        |s: &mut Session| s.messages[0].compressed = true,
        |s: &mut Session| {
            s.messages[0].tool_calls.as_mut().unwrap()[0]
                .function
                .arguments
                .push(' ')
        },
        |s: &mut Session| s.created_at -= chrono::Duration::seconds(1),
        |s: &mut Session| s.messages.push(s.messages[0].clone()),
        |s: &mut Session| {
            let mut replacement = s.messages[0].clone();
            replacement.id = "identical-call".into();
            s.messages.insert(1, replacement);
        },
    ] {
        let mut edited = session.clone();
        mutation(&mut edited);
        assert!(!replay(&edited, &call, "gen", true, true).await);
    }
}
