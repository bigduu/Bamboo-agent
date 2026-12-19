//! Frozen provider and executor responses through the native loop and SessionStoreV2.
//! Only synthetic inputs are accepted. The report contains fingerprints, never payloads.

use super::*;
use crate::runtime::counted_loop::{read_loop_state, CountedLoopConfig};
use async_trait::async_trait;
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::{
    FunctionCall, ToolCall, ToolError, ToolExecutionContext, ToolResult, ToolSchema,
};
use bamboo_agent_core::{Message, Role};
use bamboo_llm::{LLMChunk, LLMStream};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Mutex;
use std::time::Duration;

const MODEL: &str = "fixture-only";
const PROMPT: &str = "Inspect the synthetic note.";
const CONTENT: &str = "The synthetic identifier is violet.";
const ANSWER: &str = "The identifier is violet.";

fn call() -> ToolCall {
    ToolCall {
        id: "read-1".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "Read".into(),
            arguments: r#"{"file_path":"synthetic-note"}"#.into(),
        },
    }
}

fn fingerprint(value: impl Serialize) -> String {
    hex::encode(Sha256::digest(serde_json::to_vec(&value).unwrap()))
}

// Ignore generated IDs, timestamps, working paths and dynamic context prose.
// Keep message order, links, tool outcomes and the presence of each frozen payload.
fn transcript(messages: &[Message]) -> Value {
    let shape = messages
        .iter()
        .map(|m| {
            (
                &m.role,
                &m.tool_calls,
                &m.tool_call_id,
                m.tool_success,
                m.content.contains(PROMPT),
                m.content.contains(CONTENT),
                m.content.contains(ANSWER),
            )
        })
        .collect::<Vec<_>>();
    json!(fingerprint(shape))
}

#[derive(Default)]
struct FrozenRun {
    steps: Mutex<Vec<Value>>,
}

#[async_trait]
impl LLMProvider for FrozenRun {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        let mut steps = self.steps.lock().unwrap();
        let (stage, reply) = match steps.len() {
            0 => ("request", LLMChunk::ToolCalls(vec![call()])),
            2 => {
                assert!(
                    messages.iter().any(|m| m.role == Role::Tool
                        && m.tool_call_id.as_deref() == Some("read-1")
                        && m.content.contains(CONTENT)),
                    "missing frozen tool result"
                );
                ("followup", LLMChunk::Token(ANSWER.into()))
            }
            _ => panic!("unexpected provider request in frozen run"),
        };
        steps.push(json!({
            "stage": stage,
            "model": fingerprint(model),
            "output_limit": fingerprint(max_output_tokens),
            "capabilities": fingerprint(tools),
            "transcript": transcript(messages),
        }));
        Ok(Box::pin(futures::stream::iter([
            Ok(reply),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[async_trait]
impl ToolExecutor for FrozenRun {
    async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
        panic!("frozen dispatch requires the native execution context")
    }

    async fn execute_with_context(
        &self,
        actual: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let mut steps = self.steps.lock().unwrap();
        assert_eq!(steps.len(), 1, "unexpected tool dispatch in frozen run");
        assert!(actual == &call(), "unexpected tool identity or arguments");
        steps.push(json!({
            "stage": "dispatch",
            "call": fingerprint(actual),
            "permissions": fingerprint((
                ctx.bypass_permissions, ctx.auto_approve_permissions, ctx.plan_read_only,
            )),
        }));
        Ok(ToolResult {
            success: true,
            result: CONTENT.into(),
            display_preference: None,
            images: Vec::new(),
        })
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        ["Read", "Edit"].map(|name| serde_json::from_value(json!({
            "type":"function","function":{
                "name":name,"description":"Synthetic fixture only",
                "parameters":{"type":"object","properties":{"file_path":{"type":"string"}},"required":["file_path"]}
            }
        })).unwrap()).to_vec()
    }
}

enum Variant {
    Baseline,
    HideEdit,
    Auto,
}

async fn replay(variant: Variant) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let mut session = Session::new("frozen-read", MODEL);
    let storage = Arc::new(
        bamboo_storage::SessionStoreV2::new(dir.path().into())
            .await
            .unwrap(),
    );
    storage.save_session(&session).await.unwrap();
    let mut config = AgentLoopConfig {
        counted_loop: Some(CountedLoopConfig::new(1, 4)),
        model_name: Some(MODEL.into()),
        app_data_dir: Some(dir.path().into()),
        storage: Some(storage.clone()),
        persistence: Some(Arc::new(bamboo_storage::LockedSessionStore::new(
            storage.clone(),
        ))),
        prompt_memory_flags: Default::default(),
        ..Default::default()
    };
    match variant {
        Variant::Baseline => {}
        Variant::HideEdit => {
            config.disabled_tools.insert("Edit".into());
        }
        Variant::Auto => config.permission_mode = Some(bamboo_config::PermissionMode::Auto),
    }
    let frozen = Arc::new(FrozenRun::default());
    let input = fingerprint((MODEL, PROMPT, frozen.list_tools(), call(), CONTENT, ANSWER));
    let (tx, mut rx) = mpsc::channel(256);
    tokio::time::timeout(
        Duration::from_secs(30),
        run_agent_loop_with_config(
            &mut session,
            PROMPT.into(),
            tx,
            frozen.clone(),
            frozen.clone(),
            CancellationToken::new(),
            config,
        ),
    )
    .await
    .expect("frozen run timed out")
    .expect("frozen run failed");

    let mut events = Vec::new();
    while let Ok(event) = rx.try_recv() {
        match event {
            AgentEvent::ToolStart { .. } => events.push("start"),
            AgentEvent::ToolComplete { result, .. } if result.success => events.push("result"),
            AgentEvent::Complete { .. } => events.push("complete"),
            AgentEvent::ToolError { .. }
            | AgentEvent::ToolComplete { .. }
            | AgentEvent::Error { .. }
            | AgentEvent::Cancelled { .. } => panic!("frozen run failed"),
            _ => {}
        }
    }
    for required in ["start", "result", "complete"] {
        assert_eq!(events.iter().filter(|e| **e == required).count(), 1);
    }
    let durable = storage.load_session(&session.id).await.unwrap().unwrap();
    assert!(durable
        .messages
        .iter()
        .any(|m| m.role == Role::Assistant && m.content == ANSWER));
    let mut steps = frozen.steps.lock().unwrap();
    assert_eq!(steps.len(), 3, "incomplete frozen exchange");
    steps.push(json!({"stage":"events","order":fingerprint(events)}));
    steps.push(json!({"stage":"persisted","transcript":transcript(&durable.messages)}));
    let recorded = read_loop_state(&durable)
        .unwrap()
        .expect("missing loop checkpoint");
    let status = &durable
        .agent_runtime_state
        .as_ref()
        .expect("missing runtime checkpoint")
        .status;
    steps.push(json!({
        "stage":"terminal",
        "status":fingerprint((status, recorded.status, recorded.rounds_started)),
    }));
    json!({"version":1,"case":"frozen-read","input":input,"steps":*steps})
}

#[tokio::test]
async fn native_replay_report() {
    let baseline = replay(Variant::Baseline).await;
    assert_eq!(baseline, replay(Variant::Baseline).await);
    println!("\nBAMBOO_REPLAY {baseline}");
}

#[tokio::test]
async fn native_replay_detects_capability_drift_with_the_same_answer() {
    let baseline = replay(Variant::Baseline).await;
    let candidate = replay(Variant::HideEdit).await;
    assert_eq!(baseline["input"], candidate["input"]);
    assert_ne!(
        baseline["steps"][0]["capabilities"],
        candidate["steps"][0]["capabilities"]
    );
    assert_eq!(baseline["steps"][4], candidate["steps"][4]);
    assert_eq!(baseline["steps"][5], candidate["steps"][5]);

    let auto = replay(Variant::Auto).await;
    assert_eq!(baseline["input"], auto["input"]);
    assert_eq!(baseline["steps"][1]["call"], auto["steps"][1]["call"]);
    assert_ne!(
        baseline["steps"][1]["permissions"],
        auto["steps"][1]["permissions"]
    );
    assert_eq!(baseline["steps"][4], auto["steps"][4]);
    assert_eq!(baseline["steps"][5], auto["steps"][5]);
}
