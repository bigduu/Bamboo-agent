//! Shell receipts and repeated literals cannot silently replace a model response.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use async_trait::async_trait;
use bamboo_agent_core::tools::{
    FunctionCall, FunctionSchema, ToolCall, ToolExecutor, ToolResult, ToolSchema,
};
use bamboo_agent_core::{Message, Session};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use bamboo_tools::tools::exec_command::ExecCommandScope;
use futures::stream;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::runtime::config::{AgentLoopConfig, PromptMemoryFlags};

const FINAL: &str = "The last search found no matches. The export is incomplete.";

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Chat,
    Healthy,
    Nonzero,
}

struct Provider(AtomicUsize, Scenario);

#[async_trait]
impl LLMProvider for Provider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        schemas: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let round = self.0.fetch_add(1, Ordering::SeqCst);
        assert!(!schemas.is_empty());
        for prefix in [
            "Host evidence independence",
            "Host acceptance review",
            "Host acceptance check",
        ] {
            assert!(messages.iter().all(|m| !m.content.starts_with(prefix)));
        }
        let chunk = match round {
            4 if self.1 != Scenario::Nonzero => LLMChunk::Token(FINAL.into()),
            5 => LLMChunk::Token(FINAL.into()),
            0..=4 => LLMChunk::ToolCalls(vec![ToolCall {
                id: format!("command-{round}"),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "exec_command".into(),
                    arguments: json!({"cmd":match round {
                        0 => "cat > convert.py <<'PY'\nvalue = original * 1729\nPY".to_owned(),
                        1 | 2 => "python3 - <<'PY'\nassert actual == 0x6c1 * original\nPY".to_owned(),
                        _ => format!("check-{round}"),
                    }}).to_string(),
                },
            }]),
            _ => panic!("unexpected retry"),
        };
        Ok(Box::pin(stream::iter([Ok(chunk), Ok(LLMChunk::Done)])))
    }
}

#[derive(Default)]
struct Shell(AtomicUsize);

#[async_trait]
impl ToolExecutor for Shell {
    async fn execute(
        &self,
        _: &ToolCall,
    ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
        let id = self.0.fetch_add(1, Ordering::SeqCst);
        let receipt = json!({
            "status": "completed",
            "exit_code": if id == 4 { 1 } else { 0 },
            "command_id": id,
            "output": format!("evidence {id}"),
        });
        Ok(ToolResult::text(true, receipt.to_string()))
    }
    fn list_tools(&self) -> Vec<ToolSchema> {
        vec![ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: "exec_command".into(),
                description: "Check records".into(),
                parameters: json!({"type":"object"}),
            },
        }]
    }
}

async fn run(scenario: Scenario, max_rounds: Option<u32>) {
    let headless = scenario != Scenario::Chat;
    let commands = if scenario == Scenario::Nonzero { 5 } else { 4 };
    let mut session = Session::new("review", "model");
    session
        .agent_runtime_state
        .get_or_insert_default()
        .no_human_approver = headless;
    let scope = Arc::new(if headless {
        ExecCommandScope::headless(&session.id)
    } else {
        ExecCommandScope::default()
    });
    let provider = Arc::new(Provider(AtomicUsize::default(), scenario));
    let shell = Arc::new(Shell::default());
    let mut config = AgentLoopConfig {
        system_prompt: Some("Inspect the evidence.".into()),
        model_name: Some("model".into()),
        prompt_memory_flags: PromptMemoryFlags {
            project_prompt_injection: false,
            relevant_recall: false,
            relevant_recall_rerank: false,
            project_first_dream: false,
            ledger_agenda: false,
        },
        ..Default::default()
    };
    config.run_budget.max_rounds = max_rounds;
    let (tx, mut rx) = mpsc::channel(256);
    let result = scope
        .scope(super::run_agent_loop_with_config(
            &mut session,
            "Verify every record.".into(),
            tx,
            provider.clone(),
            shell.clone(),
            CancellationToken::new(),
            config,
        ))
        .await;
    result.unwrap();
    let mut events = String::new();
    while let Ok(event) = rx.try_recv() {
        if let bamboo_agent_core::AgentEvent::Token { content } = event {
            events.push_str(&content);
        }
    }
    let transcript = session
        .messages
        .iter()
        .map(|m| m.content.as_str())
        .collect::<String>();
    for visible in [&transcript, &events] {
        assert_eq!(visible.matches(FINAL).count(), 1, "{visible}");
    }
    assert_eq!(provider.0.load(Ordering::SeqCst), commands + 1);
    assert_eq!(shell.0.load(Ordering::SeqCst), commands);
}

#[tokio::test]
async fn successful_work_uses_existing_call_with_no_extra_generation() {
    run(Scenario::Healthy, None).await;
}

#[tokio::test]
async fn nonzero_exit_does_not_discard_the_answer_or_reserve_an_extra_round() {
    run(Scenario::Nonzero, None).await;
    run(Scenario::Nonzero, Some(7)).await;
}

#[tokio::test]
async fn ordinary_chat_has_no_acceptance_review() {
    run(Scenario::Chat, None).await;
}
