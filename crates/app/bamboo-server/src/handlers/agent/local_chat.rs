//! A Host-owned text turn. Admission and execution are one operation. No
//! Actor registration, Inbox, runner reservation or Session snapshot is used.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_agent_core::{AgentEvent, Message};
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_domain::{RootThinkingMode, SessionPermissionMode, TokenUsage};
use bamboo_engine::model_config_helper::try_resolve_primary_model;
use bamboo_llm::{LLMChunk, LLMProvider, LLMRequestOptions, PromptIR, Segment, SegmentRole};
use bamboo_storage::local_chat::{self, Input, Outcome, Transcript};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::app_state::AppState;
use crate::error::json_error;
use crate::handlers::settings::is_local_request;

use super::chat::{ChatRequest, ChatResponse};

mod journal;
use journal::{schedule_flush, Slot, MAX_PENDING_RECORDS};
pub(crate) use journal::{LocalChats, Persistence};

const TRANSPORT_HEADER: &str = "Bamboo-Chat-Mode";
const TRANSPORT: &str = "local-jsonl";
const MESSAGE_ID_HEADER: &str = "Bamboo-Chat-Message-Id";
const TURN_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_OUTPUT_BYTES: usize = 8 * 1024 * 1024;

pub(crate) struct LiveRun {
    pub id: String,
    pub started_at: DateTime<Utc>,
    pub progress: watch::Sender<Progress>,
    cancel: CancellationToken,
}

#[derive(Default)]
pub(crate) struct Progress {
    pub text: String,
    pub reasoning: String,
    pub terminal: Option<AgentEvent>,
    pub committed: bool,
}

pub(crate) async fn blocking<T: Send + 'static>(
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(io::Error::other)?
}

pub(crate) fn storage_error(error: io::Error) -> HttpResponse {
    match error.kind() {
        io::ErrorKind::NotFound => json_error(StatusCode::NOT_FOUND, "Local chat not found"),
        io::ErrorKind::WouldBlock => json_error(
            StatusCode::CONFLICT,
            "Local chat is busy running or saving a turn",
        ),
        io::ErrorKind::PermissionDenied => json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Local chat is unavailable for writes",
        ),
        _ => {
            tracing::error!(%error, "Local chat storage operation failed");
            json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Local chat storage operation failed",
            )
        }
    }
}

pub(crate) fn unsupported_mutation() -> HttpResponse {
    json_error(
        StatusCode::CONFLICT,
        "This operation is not supported for local text chats",
    )
}

fn plain_text(req: &ChatRequest) -> bool {
    !req.message.trim().is_empty()
        && !req.message.trim_start().starts_with('/')
        && !req.images.as_ref().is_some_and(|images| !images.is_empty())
        && !req
            .selected_skill_ids
            .as_ref()
            .is_some_and(|skills| !skills.is_empty())
        && req.project_id.is_none()
        && req.workspace_path.is_none()
        && req.workflow_selection.is_none()
        && req.orchestration_opt_in != Some(true)
        && req.root_orchestration_prompt != Some(true)
        && req.root_orchestration_only != Some(true)
        && req.thinking_mode != Some(RootThinkingMode::Ultra)
        && req.expected_root_mode.is_none()
        && req
            .permission_mode
            .is_none_or(|mode| mode == SessionPermissionMode::Default)
        && req.thread_id.is_none()
        && req.in_reply_to.is_none()
        && req.correlation_id.is_none()
}

pub(crate) async fn try_send(
    state: &web::Data<AppState>,
    http: &HttpRequest,
    req: &ChatRequest,
) -> Option<HttpResponse> {
    let negotiated = http
        .headers()
        .get(TRANSPORT_HEADER)
        .is_some_and(|value| value == TRANSPORT);
    let existing = match req.session_id.as_deref() {
        Some(id) => state.local_chats.contains(id).await,
        None => false,
    };
    if let Some(id) = req
        .session_id
        .as_deref()
        .filter(|id| negotiated && !existing && local_chat::is_local_chat_id(id))
    {
        if state.session_store.get_index_entry(id).await.is_none() {
            return Some(storage_error(io::ErrorKind::NotFound.into()));
        }
    }
    // Keep the original handshake for older clients and all existing Actor chats.
    if !existing
        && (!negotiated
            || req.session_id.is_some()
            || req.model_ref.is_none()
            || !plain_text(req)
            || !is_local_request(http)
            || http.headers().contains_key("Idempotency-Key"))
    {
        return None;
    }
    if !negotiated || !is_local_request(http) {
        return Some(json_error(
            StatusCode::FORBIDDEN,
            "This chat requires a local client with JSONL support",
        ));
    }
    if !plain_text(req) {
        return Some(json_error(
            StatusCode::BAD_REQUEST,
            "This chat accepts plain text. Open a new chat with the desired tools or attachments.",
        ));
    }
    let message_id = match http.headers().get(MESSAGE_ID_HEADER) {
        Some(value) => value.to_str().ok(),
        None => req.message_id.as_deref(),
    };
    let Some(message_id) =
        message_id.and_then(|raw| Uuid::parse_str(raw).ok().filter(|id| id.to_string() == raw))
    else {
        return Some(json_error(
            StatusCode::BAD_REQUEST,
            "Local chat requires a UUID message_id",
        ));
    };
    let session_id = req
        .session_id
        .clone()
        .unwrap_or_else(|| local_chat::session_id(message_id));
    let has_log = existing || state.local_chats.contains(&session_id).await;
    let config = state.config.read().await.clone();
    let initial_standard = req.thinking_mode == Some(RootThinkingMode::Standard)
        || req.root_orchestration_only == Some(false)
        || !config.features.chat_ultra_by_default;
    if !has_log && (!initial_standard || config.lifecycle_hooks.enabled) {
        return None;
    }
    if !state.local_chats.writable() {
        return has_log.then(|| storage_error(io::ErrorKind::PermissionDenied.into()));
    }

    if !has_log
        && state
            .session_store
            .get_index_entry(&session_id)
            .await
            .is_some()
    {
        return Some(json_error(
            StatusCode::CONFLICT,
            "Local chat ID already belongs to an existing session",
        ));
    }
    let digest = match serde_json::to_vec(req) {
        Ok(bytes) => bamboo_domain::sha256_hex(&bytes),
        Err(error) => return Some(storage_error(io::Error::other(error))),
    };
    let message_id = message_id.to_string();
    let slot = match state.local_chats.slot(&session_id, has_log).await {
        Ok(slot) => slot,
        Err(error) => return Some(storage_error(error)),
    };
    let (run, provider) = {
        let mut chat = slot.get().expect("initialized chat").lock();
        if chat.deleting {
            return Some(storage_error(io::ErrorKind::NotFound.into()));
        }
        if let Some(matches) = receipt(&chat.transcript, &message_id, &digest) {
            return Some(if matches {
                acknowledged(session_id, message_id)
            } else {
                json_error(
                    StatusCode::CONFLICT,
                    "This message ID was already used for a different input",
                )
            });
        }
        if !state.local_chats.writable() {
            return Some(storage_error(io::ErrorKind::PermissionDenied.into()));
        }
        if chat
            .run
            .as_ref()
            .is_some_and(|run| run.progress.borrow().terminal.is_none())
        {
            return Some(storage_error(io::ErrorKind::WouldBlock.into()));
        }
        if chat.pending.len() + 2 > MAX_PENDING_RECORDS {
            return Some(json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Local chat history is still waiting to be saved",
            ));
        }
        if config.lifecycle_hooks.enabled {
            return Some(json_error(
                StatusCode::CONFLICT,
                "Local text chat is unavailable with lifecycle hooks enabled",
            ));
        }
        let previous = chat.transcript.turns.last().map(|turn| &turn.input);
        let target = req
            .model_ref
            .clone()
            .or_else(|| previous.map(|input| input.model_ref.clone()))
            .or_else(|| bamboo_engine::resolved_defaults::default_chat_model_ref(&config));
        let Some(target) = target else {
            return Some(json_error(
                StatusCode::BAD_REQUEST,
                "Select a provider and model",
            ));
        };
        let selected = match try_resolve_primary_model(&config, &state.provider_registry, &target) {
            Ok(selected) => selected,
            Err(error) => return Some(json_error(StatusCode::BAD_REQUEST, error.to_string())),
        };
        let reasoning_effort = req
            .reasoning_effort
            .or_else(|| {
                req.model_ref
                    .as_ref()
                    .and_then(|target| target.reasoning_effort)
            })
            .or_else(|| previous.and_then(|input| input.reasoning_effort))
            .or(selected.target.reasoning_effort)
            .or_else(|| config.reasoning_effort_for_key(&selected.target.provider));
        let system_prompt = if previous.is_some() {
            String::new()
        } else {
            req.system_prompt
                .clone()
                .filter(|prompt| !prompt.trim().is_empty())
                .unwrap_or_else(|| state.local_chats.default_prompt.clone())
        };
        let mut user = Message::user(req.message.trim());
        user.id.clone_from(&message_id);
        let started_at = user.created_at;
        let input = Input {
            user,
            receipt_digest: digest,
            model_ref: selected.target,
            reasoning_effort,
            system_prompt,
            enhance_prompt: req.enhance_prompt.clone().unwrap_or_default(),
        };
        if let Some(interrupted) = chat
            .transcript
            .turns
            .last()
            .filter(|turn| turn.outcome.is_none())
        {
            let message_id = interrupted.input.user.id.clone();
            let change = chat
                .transcript
                .finish(&session_id, message_id, Outcome::Interrupted)
                .expect("the loaded input has no outcome");
            chat.pending.push_back(Arc::new(change));
        }
        let change = chat
            .transcript
            .accept(&session_id, input)
            .expect("validated new input");
        chat.pending.push_back(Arc::new(change));
        let run = LiveRun::new(message_id.clone(), started_at, Progress::default());
        chat.run = Some(run.clone());
        schedule_flush(state, &session_id, &slot, &mut chat);
        (run, selected.provider)
    };
    // Publish the identity and launch the model without awaiting the disk queue.
    state.local_chats.remember(&session_id);
    state.local_chats.runtime.spawn(run_turn(
        state.clone(),
        session_id.clone(),
        run,
        slot,
        provider,
    ));
    Some(acknowledged(session_id, message_id))
}

impl LiveRun {
    fn new(id: String, started_at: DateTime<Utc>, progress: Progress) -> Arc<Self> {
        Arc::new(Self {
            id,
            started_at,
            progress: watch::channel(progress).0,
            cancel: CancellationToken::new(),
        })
    }
}

fn receipt(log: &Transcript, message_id: &str, digest: &str) -> Option<bool> {
    log.turns
        .iter()
        .find(|turn| turn.input.user.id == message_id)
        .map(|turn| turn.input.receipt_digest == digest)
}

fn acknowledged(session_id: String, message_id: String) -> HttpResponse {
    HttpResponse::Ok().json(ChatResponse {
        stream_url: "/v2/stream".into(),
        session_id,
        message_id: Some(message_id),
        ingress_seq: None,
        status: "local_started".into(),
        goal_command: None,
    })
}

pub(crate) fn terminal_event(outcome: Option<&Outcome>) -> AgentEvent {
    match outcome {
        Some(Outcome::Completed { usage, .. }) => AgentEvent::Complete { usage: *usage },
        Some(Outcome::Cancelled) => AgentEvent::Cancelled { message: None },
        outcome => AgentEvent::Error {
            message: outcome
                .unwrap_or(&Outcome::Interrupted)
                .error()
                .unwrap_or("Local chat failed")
                .into(),
        },
    }
}

async fn run_turn(
    state: web::Data<AppState>,
    id: String,
    run: Arc<LiveRun>,
    slot: Arc<Slot>,
    provider: Arc<dyn LLMProvider>,
) {
    let chat = slot.get().expect("initialized chat");
    let (ir, model, reasoning_effort) = {
        let view = chat.lock();
        let log = &view.transcript;
        let input = &log.turns.last().expect("accepted turn").input;
        let first = log.turns.first().expect("accepted turn");
        let system_text = [
            first.input.system_prompt.trim(),
            input.enhance_prompt.trim(),
            "This text chat does not have access to external tools.",
        ]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
        let ir = PromptIR {
            system_text,
            segments: vec![Segment::new(
                SegmentRole::Conversation,
                log.messages().cloned().collect(),
            )],
            ..Default::default()
        };
        (ir, input.model_ref.model.clone(), input.reasoning_effort)
    };
    let options = LLMRequestOptions {
        session_id: Some(id.clone()),
        reasoning_effort,
        request_purpose: Some("local_chat".into()),
        ..Default::default()
    };
    let limits = state
        .agent
        .configured_chat_model_ceilings(&*state.config.read().await, &model);
    let mut usage = TokenUsage::default();
    let outcome = tokio::select! {
        biased;
        _ = run.cancel.cancelled() => Outcome::Cancelled,
        result = tokio::time::timeout(TURN_TIMEOUT, async {
            let max_output = configured_output_limit(&ir, limits)?;
            generate(&run, provider.as_ref(), &ir, &model, &options, max_output, &mut usage).await
        }) => {
            match result {
                Ok(Ok(())) => {
                    let progress = run.progress.borrow();
                    let assistant = Message::assistant_with_reasoning(
                        progress.text.clone(), None,
                        (!progress.reasoning.is_empty()).then(|| progress.reasoning.clone()),
                    );
                    Outcome::Completed { assistant: Box::new(assistant), usage }
                }
                Ok(Err(message)) => Outcome::Error { message },
                Err(_) => Outcome::Error { message: "The local chat model timed out".into() },
            }
        }
    };
    let terminal = terminal_event(Some(&outcome));
    let mut chat = chat.lock();
    let change = chat
        .transcript
        .finish(&id, run.id.clone(), outcome)
        .expect("matching accepted turn");
    chat.pending.push_back(Arc::new(change));
    run.progress
        .send_modify(|progress| progress.terminal = Some(terminal));
    schedule_flush(&state, &id, &slot, &mut chat);
}

fn configured_output_limit(
    ir: &PromptIR,
    limits: Option<(u32, u32)>,
) -> Result<Option<u32>, String> {
    let Some((context, output)) = limits else {
        return Ok(None);
    };
    let counter = TiktokenTokenCounter::default();
    let input = ir
        .segments
        .iter()
        .fold(counter.count_text(&ir.system_text), |total, segment| {
            total.saturating_add(counter.count_messages(&segment.messages))
        });
    let available = context.saturating_sub(input).min(output);
    if available == 0 {
        return Err("The chat exceeds the configured model context".into());
    }
    Ok(Some(available))
}

async fn generate(
    run: &LiveRun,
    provider: &dyn LLMProvider,
    ir: &PromptIR,
    model: &str,
    options: &LLMRequestOptions,
    max_output: Option<u32>,
    usage: &mut TokenUsage,
) -> Result<(), String> {
    let mut chunks = provider
        .chat_stream_ir(ir, &[], max_output, model, Some(options))
        .await
        .map_err(|error| error.to_string())?;
    let mut output_bytes = 0usize;
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|error| error.to_string())?;
        let (text, reasoning) = match chunk {
            LLMChunk::Token(text) => (text, false),
            LLMChunk::ReasoningToken(text) => (text, true),
            LLMChunk::Done => {
                return if run.progress.borrow().text.is_empty() {
                    Err("The model completed without a text response".into())
                } else {
                    Ok(())
                }
            }
            LLMChunk::ToolCalls(calls) if !calls.is_empty() => {
                return Err("Local text chat cannot run tools".into())
            }
            LLMChunk::ToolCallsIndexed(calls) if !calls.is_empty() => {
                return Err("Local text chat cannot run tools".into())
            }
            LLMChunk::ProviderUsage {
                input_tokens,
                output_tokens,
                total_tokens,
                ..
            } => {
                usage.prompt_tokens = input_tokens.unwrap_or(usage.prompt_tokens);
                usage.completion_tokens = output_tokens.unwrap_or(usage.completion_tokens);
                usage.total_tokens = total_tokens
                    .unwrap_or_else(|| usage.prompt_tokens.saturating_add(usage.completion_tokens));
                continue;
            }
            _ => continue,
        };
        output_bytes += text.len();
        if output_bytes > MAX_OUTPUT_BYTES {
            return Err("Local chat response exceeded its size limit".into());
        }
        if !text.is_empty() {
            run.progress.send_modify(|progress| {
                if reasoning {
                    progress.reasoning.push_str(&text);
                } else {
                    progress.text.push_str(&text);
                }
            });
        }
    }
    Err("The model stream ended before completing its response".into())
}
