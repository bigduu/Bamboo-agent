//! Exercise repeated tool advice through the runner and its next provider request.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use async_trait::async_trait;
use bamboo_agent_core::tools::{
    FunctionCall, FunctionSchema, ToolCall, ToolExecutor, ToolResult, ToolSchema,
};
use bamboo_agent_core::{AgentEvent, Message, Role, Session};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use futures::stream;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::runtime::config::{AgentLoopConfig, PromptMemoryFlags};

use super::policy::REPEATED_TOOL_ADVISORY_PREFIX;

const FINAL_ANSWER: &str = "I can use the evidence already collected.";

struct ModelProgressProvider {
    calls: AtomicUsize,
    advisory_rounds: Mutex<Vec<usize>>,
    delivery_rounds: Mutex<Vec<usize>>,
    commands: &'static [&'static str],
    command_replies: Mutex<Vec<String>>,
    tool_name: &'static str,
    finish_after: usize,
    mixed_batch: bool,
}

#[async_trait]
impl LLMProvider for ModelProgressProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let round = self.calls.fetch_add(1, Ordering::SeqCst);
        if !self.commands.is_empty() && round > 0 {
            let result = messages
                .iter()
                .rev()
                .find(|message| message.role == Role::Tool)
                .unwrap();
            assert_eq!(
                result.tool_call_id.as_deref(),
                Some(format!("model-progress-{}", round - 1).as_str())
            );
            self.command_replies
                .lock()
                .unwrap()
                .push(result.content.clone());
        }
        for (index, message) in messages.iter().enumerate() {
            if message.content.starts_with("[Runtime delivery checkpoint]") {
                assert_eq!(messages[index - 1].role, Role::Tool);
                assert!(message.content.contains("before more experiments"));
                self.delivery_rounds.lock().unwrap().push(round);
            }
        }
        let advisory = messages
            .iter()
            .enumerate()
            .filter(|(_, message)| message.content.starts_with(REPEATED_TOOL_ADVISORY_PREFIX))
            .collect::<Vec<_>>();
        assert!(advisory.len() <= 1);
        if let Some(&(index, advice)) = advisory.first() {
            assert!(advice.content.contains("3 times in a row"));
            assert!(advice.content.contains("trying a different approach"));
            assert_eq!(messages[index - 1].role, Role::Tool);
            let last_result = if self.mixed_batch {
                "model-progress-other".to_owned()
            } else {
                format!("model-progress-{}", round - 1)
            };
            assert_eq!(
                messages[index - 1].tool_call_id.as_deref(),
                Some(last_result.as_str())
            );
            assert!(advice.content.contains(&format!("{:?}", self.tool_name)));
            assert_eq!(messages[index - 1].content, "unchanged raw evidence");
            self.advisory_rounds.lock().unwrap().push(round);
        }
        let chunks = if round == self.finish_after {
            vec![Ok(LLMChunk::Token(FINAL_ANSWER.into())), Ok(LLMChunk::Done)]
        } else {
            let arguments = if self.tool_name == "exec_command" {
                let cmd = self
                    .commands
                    .get(round)
                    .map_or_else(|| format!("check-{round}"), |cmd| (*cmd).to_owned());
                json!({"cmd":cmd})
            } else if self.tool_name == "browser_eval" {
                json!({
                    "code":"document.title",
                    "expected_epoch":17,
                    "expected_url":"about:blank",
                })
            } else {
                json!({"path":"same-file"})
            };
            let count = if self.mixed_batch { 3 } else { 1 };
            let mut calls = (0..count)
                .map(|index| ToolCall {
                    id: format!("model-progress-{}", round + index),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: self.tool_name.into(),
                        arguments: arguments.to_string(),
                    },
                })
                .collect::<Vec<_>>();
            if self.mixed_batch {
                calls.push(ToolCall {
                    id: "model-progress-other".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Glob".into(),
                        arguments: json!({"pattern":"*.rs"}).to_string(),
                    },
                });
            }
            vec![Ok(LLMChunk::ToolCalls(calls)), Ok(LLMChunk::Done)]
        };
        Ok(Box::pin(stream::iter(chunks)))
    }
}

struct UnchangedToolExecutor {
    names: Vec<&'static str>,
    calls: AtomicUsize,
}

#[async_trait]
impl ToolExecutor for UnchangedToolExecutor {
    async fn execute(
        &self,
        call: &ToolCall,
    ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if call.function.name == "exec_command" {
            return Ok(ToolResult::text(
                true,
                if call.function.arguments.contains("gh pr view") {
                    r#"{"status":"completed","exit_code":0,"output":"OPEN"}"#
                } else {
                    r#"{"status":"completed","exit_code":0,"output":""}"#
                },
            ));
        }
        Ok(ToolResult::text(true, "unchanged raw evidence"))
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        self.names
            .iter()
            .map(|name| ToolSchema {
                schema_type: "function".into(),
                function: FunctionSchema {
                    name: (*name).into(),
                    description: "Return the same observation".into(),
                    parameters: json!({"type":"object"}),
                },
            })
            .collect()
    }
}

async fn run_model_feedback(
    tool_name: &'static str,
    finish_after: usize,
    mixed_batch: bool,
) -> (Session, Arc<ModelProgressProvider>, usize, Vec<AgentEvent>) {
    run_scripted_feedback(tool_name, finish_after, mixed_batch, &[]).await
}

async fn run_scripted_feedback(
    tool_name: &'static str,
    finish_after: usize,
    mixed_batch: bool,
    commands: &'static [&'static str],
) -> (Session, Arc<ModelProgressProvider>, usize, Vec<AgentEvent>) {
    let mut session = Session::new("model-progress-contract", "model");
    let provider = Arc::new(ModelProgressProvider {
        calls: AtomicUsize::new(0),
        commands,
        command_replies: Mutex::new(Vec::new()),
        advisory_rounds: Mutex::new(Vec::new()),
        delivery_rounds: Mutex::new(Vec::new()),
        tool_name,
        finish_after,
        mixed_batch,
    });
    let names = if mixed_batch {
        vec![tool_name, "Glob"]
    } else {
        vec![tool_name]
    };
    let executor = Arc::new(UnchangedToolExecutor {
        names,
        calls: AtomicUsize::new(0),
    });
    let config = AgentLoopConfig {
        system_prompt: Some(
            "Read only what is useful; change approach when evidence stops changing.".into(),
        ),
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
    assert!(config.run_budget.max_rounds.is_none());
    let (tx, mut rx) = mpsc::channel(256);
    crate::runtime::runner::run_agent_loop_with_config(
        &mut session,
        "Inspect useful evidence and finish.".into(),
        tx,
        provider.clone(),
        executor.clone(),
        CancellationToken::new(),
        config,
    )
    .await
    .unwrap();
    let mut events = Vec::new();
    while let Ok(event) = rx.try_recv() {
        events.push(event);
    }
    (
        session,
        provider,
        executor.calls.load(Ordering::SeqCst),
        events,
    )
}

fn assert_no_new_progress_question(session: &Session, events: &[AgentEvent]) {
    assert!(session.pending_question.is_none());
    assert!(!session.metadata.contains_key("runtime.suspend_reason"));
    assert!(!events
        .iter()
        .any(|event| matches!(event, AgentEvent::NeedClarification { .. })));
}

fn assert_tool_results(session: &Session, accepted: usize) {
    let mut total = 0;
    for call in session
        .messages
        .iter()
        .filter_map(|message| message.tool_calls.as_ref())
        .flatten()
    {
        let result = session
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(call.id.as_str()))
            .expect("every original call has its real tool response");
        if total < accepted {
            assert_eq!(result.content, "unchanged raw evidence");
            assert_eq!(result.tool_success, Some(true));
        } else {
            assert_eq!(call.function.name, "Read");
            assert!(
                result.content.starts_with("Error: stalled:"),
                "{}",
                result.content
            );
            assert_eq!(result.tool_success, Some(false));
        }
        total += 1;
    }
    assert!(total >= accepted);
}

#[tokio::test]
async fn request_after_interleaved_status_checks_includes_the_target_delta() {
    const A: &str = "gh pr view 7 --json state";
    const B: &str = "gh pr view 8 --json state";
    let commands = &[A, B, A, B, A];
    let (session, provider, tools, events) =
        run_scripted_feedback("exec_command", commands.len(), false, commands).await;
    assert_no_new_progress_question(&session, &events);
    assert_eq!(tools, commands.len());
    let replies = provider.command_replies.lock().unwrap();
    assert_eq!(replies.len(), commands.len());
    for (round, reply) in replies.iter().enumerate() {
        let result: serde_json::Value = serde_json::from_str(reply).unwrap();
        assert_eq!(result["output"], "OPEN");
        assert!(result.get("stalled").is_none());
        if round < 2 {
            assert!(result.get("unchanged").is_none());
        } else {
            assert_eq!(result["unchanged"], true);
            chrono::DateTime::parse_from_rfc3339(result["observed_at"].as_str().unwrap()).unwrap();
        }
    }
    assert_eq!(session.messages.last().unwrap().content, FINAL_ANSWER);
}

#[tokio::test]
async fn delivery_checkpoint_reaches_only_the_next_request_after_changing_commands() {
    let (session, provider, tools, events) = run_model_feedback("exec_command", 9, false).await;
    assert_no_new_progress_question(&session, &events);
    assert_eq!(tools, 9);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 10);
    assert_eq!(*provider.delivery_rounds.lock().unwrap(), [4, 8]);
    assert!(session
        .messages
        .iter()
        .all(|message| !message.content.contains("[Runtime delivery checkpoint]")));
}

#[tokio::test]
async fn browser_repetition_advice_reaches_the_next_request_with_the_real_result() {
    let (session, provider, tools, events) = run_model_feedback("browser_eval", 3, false).await;
    assert_no_new_progress_question(&session, &events);
    assert_tool_results(&session, tools);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
    assert_eq!(tools, 3);
    assert_eq!(*provider.advisory_rounds.lock().unwrap(), [3]);
    assert!(session
        .messages
        .iter()
        .all(|message| !message.content.contains(REPEATED_TOOL_ADVISORY_PREFIX)));
}

#[tokio::test]
async fn repeated_unchanged_reads_stop_dispatch_but_the_model_can_still_finish() {
    let (session, provider, tools, events) = run_model_feedback("Read", 10, false).await;
    assert_no_new_progress_question(&session, &events);
    assert_tool_results(&session, tools);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 11);
    assert!(provider.delivery_rounds.lock().unwrap().is_empty());
    assert_eq!(tools, 3);
    assert_eq!(
        session
            .messages
            .iter()
            .filter(|m| m.content.starts_with("Error: stalled:"))
            .count(),
        7
    );
    assert_eq!(*provider.advisory_rounds.lock().unwrap(), [3]);
    assert!(!session.metadata.contains_key("runtime.completion_reason"));
    assert_eq!(session.messages.last().unwrap().content, FINAL_ANSWER);
    assert_eq!(
        session.model_context_state.as_ref().unwrap().prefix_epoch,
        0,
        "request-only advice must not reset the durable transcript epoch"
    );
}

#[tokio::test]
async fn mcp_tool_repetition_reaches_the_next_request() {
    let (session, provider, tools, events) =
        run_model_feedback("mcp__inventory__list_records", 4, false).await;
    assert_no_new_progress_question(&session, &events);
    assert_tool_results(&session, tools);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 5);
    assert_eq!(tools, 4);
    assert_eq!(*provider.advisory_rounds.lock().unwrap(), [3]);
}

#[tokio::test]
async fn trailing_parallel_tool_result_does_not_erase_repeat_advice() {
    let (session, provider, tools, events) = run_model_feedback("Read", 1, true).await;
    assert_no_new_progress_question(&session, &events);
    assert_tool_results(&session, tools);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    assert_eq!(tools, 4);
    assert_eq!(*provider.advisory_rounds.lock().unwrap(), [1]);
}
