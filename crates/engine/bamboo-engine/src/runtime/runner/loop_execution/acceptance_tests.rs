//! Drive the ordinary loop through an inline check and an optional reporting-only review.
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

const DRAFT: &str = "Only the sample passed, declaring everything complete";
const REVIEW: &str = "Host acceptance review\n";
const FINAL: &str = "All records now checked";

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Chat,
    ForeignShell,
    Healthy,
    Disobey,
    Accept,
    Fail,
}

impl Scenario {
    fn receives_guidance(self) -> bool {
        !matches!(self, Self::Chat | Self::ForeignShell)
    }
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
        let shared = messages
            .iter()
            .filter(|m| m.content.starts_with("Host evidence independence\n"))
            .collect::<Vec<_>>();
        assert_eq!(
            shared.len(),
            usize::from(round == 2 && self.1.receives_guidance())
        );
        if let Some(warning) = shared.first() {
            assert!(!warning.content.contains("1729"));
            assert!(!warning.content.contains("convert"));
            assert!(!schemas.is_empty());
        }
        let reviews = messages
            .iter()
            .filter(|m| m.content.starts_with(REVIEW))
            .collect::<Vec<_>>();
        let guide = messages
            .iter()
            .filter(|m| m.content.starts_with("Host acceptance check\n"))
            .count();
        assert_eq!(guide, usize::from(round == 4 && self.1.receives_guidance()));
        assert_eq!(reviews.len(), usize::from(round == 6));
        if round == 6 {
            assert!(schemas.is_empty());
            assert!(reviews[0].content.contains("denominator"));
            assert!(messages.iter().all(|m| !m.content.contains(DRAFT)));
        }
        let chunk = match round {
            4 if matches!(self.1, Scenario::Chat | Scenario::ForeignShell | Scenario::Healthy) => {
                LLMChunk::Token(FINAL.into())
            }
            5 => LLMChunk::Token(DRAFT.into()),
            6 if self.1 == Scenario::Fail => return Err(LLMError::Auth("review failed".into())),
            6 if self.1 == Scenario::Accept => LLMChunk::Token(FINAL.into()),
            0..=4 | 6 => LLMChunk::ToolCalls(vec![ToolCall {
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

struct Shell(AtomicUsize, bool);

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
    fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
        matches!(name, "exec_command" | "write_stdin").then_some(self)
    }
    fn local_tool_is_native_builtin(&self, name: &str) -> bool {
        self.1 && matches!(name, "exec_command" | "write_stdin")
    }
    fn list_tools(&self) -> Vec<ToolSchema> {
        ["exec_command", "write_stdin"]
            .into_iter()
            .map(|name| ToolSchema {
                schema_type: "function".into(),
                function: FunctionSchema {
                    name: name.into(),
                    description: "Check records".into(),
                    parameters: json!({"type":"object","properties":{"cmd":{"type":"string"}}}),
                },
            })
            .collect()
    }
}

async fn run(scenario: Scenario) {
    run_with_limit(scenario, None).await;
}

async fn run_with_limit(scenario: Scenario, max_rounds: Option<u32>) {
    let headless = scenario != Scenario::Chat;
    let escalated = !matches!(
        scenario,
        Scenario::Chat | Scenario::ForeignShell | Scenario::Healthy
    );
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
    let shell = Arc::new(Shell(
        AtomicUsize::default(),
        scenario != Scenario::ForeignShell,
    ));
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
    assert_eq!(
        result.is_err(),
        matches!(scenario, Scenario::Fail | Scenario::Disobey),
        "{result:?}"
    );
    assert_eq!(
        scope.acceptance_review_after_commands(),
        escalated.then_some(4)
    );
    assert_eq!(
        scope.acceptance_guidance_after_commands(),
        scenario.receives_guidance().then_some(4)
    );
    assert_eq!(
        scope.shared_premise_warnings(),
        usize::from(scenario.receives_guidance())
    );
    let mut events = String::new();
    while let Ok(event) = rx.try_recv() {
        events.push_str(&format!("{event:?}"))
    }
    let transcript = session
        .messages
        .iter()
        .map(|m| m.content.as_str())
        .collect::<String>();
    for visible in [&transcript, &events] {
        assert!(!visible.contains(DRAFT));
        assert_eq!(
            visible.contains(FINAL),
            matches!(
                scenario,
                Scenario::Accept | Scenario::Healthy | Scenario::Chat | Scenario::ForeignShell
            )
        );
        assert!(!visible.contains(REVIEW.trim()));
        assert!(!visible.contains("Host evidence independence"));
    }
    assert_eq!(
        provider.0.load(Ordering::SeqCst),
        if escalated { 7 } else { 5 }
    );
    assert_eq!(
        shell.0.load(Ordering::SeqCst),
        if escalated { 5 } else { 4 }
    );
}

#[tokio::test]
async fn successful_work_uses_existing_call_with_no_extra_generation() {
    run(Scenario::Healthy).await;
}

#[tokio::test]
async fn review_cannot_dispatch_tools_even_if_the_provider_ignores_the_catalog() {
    run(Scenario::Disobey).await;
}

#[tokio::test]
async fn report_only_review_uses_the_final_reserved_round() {
    run_with_limit(Scenario::Accept, Some(7)).await;
}

#[tokio::test]
async fn foreign_shell_receipts_cannot_trigger_native_guidance() {
    run(Scenario::ForeignShell).await;
}

#[tokio::test]
async fn ordinary_chat_has_no_acceptance_review() {
    run(Scenario::Chat).await;
}

#[tokio::test]
async fn acceptance_review_can_finish_without_replaying_commands() {
    run(Scenario::Accept).await;
}

#[tokio::test]
async fn failed_acceptance_review_does_not_publish_a_draft_or_repeat_commands() {
    run(Scenario::Fail).await;
}
