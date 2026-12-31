//! ACP v1 stdio entrypoint for the same runtime as the headless CLI.

use bamboo_domain::ResultContext;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use actix_web::web;
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    CancelNotification, CancelRequestNotification, ContentBlock, ContentChunk, Error as V1Error,
    Implementation, InitializeRequest, InitializeResponse, NewSessionRequest, NewSessionResponse,
    PromptRequest, PromptResponse, RequestId, SessionConfigOption, SessionConfigOptionCategory,
    SessionConfigOptionValue, SessionConfigSelectOption, SessionId, SessionNotification,
    SessionUpdate, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse, StopReason,
    ToolCall, ToolCallId, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, Usage,
};
use agent_client_protocol::{
    on_receive_notification, on_receive_request, Agent, ByteStreams, Error,
};
use bamboo_agent_core::{AgentEvent, TokenUsage};
use bamboo_domain::ProviderModelRef;
use bamboo_server::app_state::AppState;
use futures::FutureExt;
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::mpsc;
use tokio::task::LocalSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod diagnostics;

use diagnostics::{Diagnostics, Outcome, Stage};

use super::{artifacts::RunStatus, HeadlessArgs, OutputMode, RunControl};

/// The SDK can keep its output half alive while a prompt holds a responder.
/// Detect stdin EOF independently so a disconnected client cannot leave an
/// unbounded prompt running until its next attempt to send an update.
struct ClientInput<R> {
    reader: R,
    disconnected: CancellationToken,
}

impl<R: futures::AsyncRead + Unpin> futures::AsyncRead for ClientInput<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let result = Pin::new(&mut this.reader).poll_read(cx, buf);
        if !buf.is_empty() && matches!(result, Poll::Ready(Ok(0) | Err(_))) {
            this.disconnected.cancel();
        }
        result
    }
}

#[tokio::test]
async fn eof_signals_disconnect_independently_of_the_response_stream() {
    use futures::AsyncReadExt;
    let mut input = ClientInput {
        reader: futures::io::Cursor::new(b"{}\n"),
        disconnected: CancellationToken::new(),
    };
    let mut bytes = [0; 3];
    input.read_exact(&mut bytes).await.unwrap();
    assert!(!input.disconnected.is_cancelled());
    assert_eq!(input.read(&mut bytes).await.unwrap(), 0);
    assert!(input.disconnected.is_cancelled());
}

#[derive(clap::Args)]
pub struct AcpArgs {
    /// Bamboo settings directory. Also stores sessions unless --isolated is set.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// Use fresh temporary session storage for this connection with the selected Bamboo settings.
    #[arg(long, conflicts_with = "protect_workspace_originals")]
    isolated: bool,
    /// Model ID, optionally prefixed with its Bamboo provider and a colon.
    #[arg(long)]
    model: Option<String>,
    /// Bamboo provider or provider instance ID.
    #[arg(long)]
    provider: Option<String>,
    /// Headless permission mode for this process.
    #[arg(long)]
    permission_mode: Option<String>,
    /// Reasoning effort override for each prompt.
    #[arg(long)]
    reasoning_effort: Option<String>,
    /// Skill mode override for each prompt.
    #[arg(long)]
    skill_mode: Option<String>,
    /// Cancel a prompt after this many seconds.
    #[arg(long, value_name = "SECONDS")]
    timeout: Option<u64>,
    /// Each prompt requires this exact workspace. Back up visible input files to the data directory before execution.
    #[arg(long, value_name = "ABSOLUTE_WORKSPACE")]
    protect_workspace_originals: Option<PathBuf>,

    /// Base directory for ACP lifecycle diagnostics and per-prompt run artifacts.
    #[arg(long, value_name = "DIR")]
    artifacts_dir: Option<PathBuf>,
    /// Private, existing directory for interrupted-run recovery. Keep outside observed roots.
    #[arg(long, value_name = "DIR", requires = "recovery_root")]
    recovery_dir: Option<PathBuf>,
    /// Dedicated output root for new-file recovery. Repeat to include private scratch space.
    #[arg(long, value_name = "DIR", requires = "recovery_dir")]
    recovery_root: Vec<PathBuf>,
}

#[derive(Default)]
struct Sessions {
    items: HashMap<SessionId, Session>,
    active: Option<ActivePrompt>,
}

impl Sessions {
    // Only correlate rejected requests with IDs that Bamboo actually issued.
    fn known_id(&self, id: &SessionId) -> Option<SessionId> {
        self.items.get_key_value(id).map(|(known, _)| known.clone())
    }
}

struct ActivePrompt {
    session: SessionId,
    request_id: RequestId,
    cancellation: CancellationToken,
}

struct Session {
    workspace: PathBuf,
    bamboo_session: Option<String>,
    usage: Option<TokenUsage>,
}

struct Prompt {
    session: SessionId,
    turn_id: Uuid,
    args: HeadlessArgs,
    cancellation: CancellationToken,
}

struct Endpoint {
    state: web::Data<AppState>,
    settings_root: Option<PathBuf>,
    args: AcpArgs,
    target: ProviderModelRef,
    sessions: Mutex<Sessions>,
    diagnostics: Diagnostics,
}

async fn startup(
    args: &AcpArgs,
    data_dir: PathBuf,
    bind: fn(&Path),
) -> Result<(Option<tempfile::TempDir>, web::Data<AppState>), String> {
    super::validate_timeout_secs(args.timeout)?;
    if let Some(permission_mode) = args.permission_mode.as_deref() {
        super::parse_permission_mode(permission_mode)?;
    }
    if args.isolated {
        let mut builder = tempfile::Builder::new();
        builder.prefix("bamboo-acp-");
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let runtime = builder
            .tempdir()
            .error_context("create isolated ACP storage")?;
        bind(runtime.path());
        let state = AppState::new_for_isolated_acp(data_dir, &runtime)
            .await
            .error_context("boot app state")?;
        Ok((Some(runtime), web::Data::new(state)))
    } else {
        bind(&data_dir);
        let state = AppState::new(data_dir)
            .await
            .error_context("boot app state")?;
        Ok((None, web::Data::new(state)))
    }
}

async fn resolve_target(args: &AcpArgs, state: &AppState) -> Result<ProviderModelRef, String> {
    let config = state.config.read().await;
    let selection = super::resolve_model_selection(
        &args.model,
        &args.provider,
        config.effective_default_provider(),
    )?;
    if let Some(target) =
        super::resolve_headless_target(&config, &state.provider_registry, &selection)?
    {
        return Ok(target);
    }
    let defaults = bamboo_engine::resolved_defaults::resolve_default_run_config(
        &config,
        &state.provider_registry,
    );
    match (
        defaults.model_roster.provider_name,
        defaults.model_roster.model,
    ) {
        (Some(provider), Some(model)) => Ok(ProviderModelRef::new(provider, model)),
        _ => Err(defaults
            .model_error
            .unwrap_or_else(|| "configure a Bamboo model for ACP".to_owned())),
    }
}

pub async fn serve(args: AcpArgs, data_dir: PathBuf) -> Result<(), String> {
    serve_with_data_binding(args, data_dir, |_| {}).await
}

/// The CLI binds the environment inherited by child processes before Host
/// startup. Keep the directory alive through shutdown.
pub async fn serve_with_data_binding(
    args: AcpArgs,
    data_dir: PathBuf,
    bind: fn(&Path),
) -> Result<(), String> {
    let settings_root = args.isolated.then(|| data_dir.clone());
    let diagnostics = Diagnostics::open(args.artifacts_dir.as_deref());
    let (_runtime, state) = diagnostics
        .track(Stage::Startup, startup(&args, data_dir, bind))
        .await?;
    if let Some(root) = args.protect_workspace_originals.as_deref() {
        // The host exports the entire ACP artifact root, not only the
        // per-prompt subdirectory seen by the execution path.
        state
            .app_data_dir
            .canonicalize()
            .and_then(|data| {
                super::originals::validate_layout(root, &data, args.artifacts_dir.as_deref())
            })
            .error_context("workspace input protection")?;
    }
    let target = diagnostics
        .track(Stage::ModelResolution, resolve_target(&args, &state))
        .await?;
    // One Host for the entire ACP connection, regardless of prompt count.
    bamboo_server::handlers::agent::plugin::start_official_plugins(&state).await;
    let endpoint = Arc::new(Endpoint {
        state: state.clone(),
        settings_root,
        args,
        target,
        sessions: Mutex::default(),
        diagnostics: diagnostics.clone(),
    });
    let for_init = diagnostics.clone();
    let for_new = endpoint.clone();
    let for_options = endpoint.clone();
    let for_cancel = endpoint.clone();
    let for_request_cancel = endpoint.clone();
    let on_disconnect = endpoint.clone();
    let disconnected = CancellationToken::new();
    let stdio = ByteStreams::new(
        blocking::Unblock::new(std::io::stdout()),
        ClientInput {
            reader: blocking::Unblock::new(std::io::stdin()),
            disconnected: disconnected.clone(),
        },
    );
    let prompt_task = Arc::new(Mutex::new(None));
    let active_task = prompt_task.clone();

    // The Actix execute handlers may hold local response bodies across awaits.
    // Keep the turn on this LocalSet and leave the ACP dispatch loop available
    // for cancellation and session requests.
    diagnostics.record(Stage::Connection, Outcome::Started, None, None);
    let local = LocalSet::new();
    let connection = local
        .run_until(
            Agent
                .v1()
                .name("bamboo")
                .on_receive_request(
                    async move |_: InitializeRequest, responder, _| {
                        let result = responder.respond(
                            InitializeResponse::new(ProtocolVersion::V1).agent_info(
                                Implementation::new("bamboo", env!("CARGO_PKG_VERSION")),
                            ),
                        );
                        for_init.record(
                            Stage::Initialize,
                            Outcome::from_result(&result),
                            None,
                            None,
                        );
                        result
                    },
                    on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: NewSessionRequest, responder, _| {
                        let result = for_new.new_session(request);
                        for_new.diagnostics.record(
                            Stage::SessionNew,
                            Outcome::from_result(&result),
                            result.as_ref().ok().map(|r| &r.session_id),
                            None,
                        );
                        responder.respond_with_result(result)
                    },
                    on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: SetSessionConfigOptionRequest, responder, _| {
                        let session = for_options.sessions.lock().known_id(&request.session_id);
                        let result = for_options.set_option(request);
                        for_options.diagnostics.record(
                            Stage::ModelSelection,
                            Outcome::from_result(&result),
                            session.as_ref(),
                            None,
                        );
                        responder.respond_with_result(result)
                    },
                    on_receive_request!(),
                )
                .on_receive_notification(
                    async move |request: CancelNotification, _| {
                        for_cancel.cancel_prompt(|active| active.session == request.session_id);
                        Ok(())
                    },
                    on_receive_notification!(),
                )
                .on_receive_notification(
                    async move |request: CancelRequestNotification, _| {
                        for_request_cancel
                            .cancel_prompt(|active| active.request_id == request.request_id);
                        Ok(())
                    },
                    on_receive_notification!(),
                )
                .on_receive_request(
                    async move |request: PromptRequest, responder, connection| {
                        let requested_session = request.session_id.clone();
                        let prompt = match endpoint.admit_prompt(request, responder.id().clone()) {
                            Ok(prompt) => prompt,
                            Err(error) => {
                                let known = endpoint.sessions.lock().known_id(&requested_session);
                                endpoint.diagnostics.record(
                                    Stage::PromptAdmission,
                                    Outcome::Failed,
                                    known.as_ref(),
                                    None,
                                );
                                return responder.respond_with_error(error);
                            }
                        };
                        let session = prompt.session.clone();
                        let turn = prompt.turn_id;
                        endpoint.diagnostics.record(
                            Stage::PromptAdmission,
                            Outcome::Succeeded,
                            Some(&session),
                            Some(turn),
                        );
                        let endpoint = endpoint.clone();
                        *active_task.lock() = Some(tokio::task::spawn_local(async move {
                            endpoint.diagnostics.record(
                                Stage::PromptExecution,
                                Outcome::Started,
                                Some(&session),
                                Some(turn),
                            );
                            let response = endpoint
                                .run_prompt(prompt, |update| {
                                    connection.send_notification(SessionNotification::new(
                                        session.clone(),
                                        update,
                                    ))
                                })
                                .await;
                            let outcome = match &response {
                                Ok(reply) if reply.stop_reason == StopReason::Cancelled => {
                                    Outcome::Cancelled
                                }
                                _ => Outcome::from_result(&response),
                            };
                            endpoint.diagnostics.record(
                                Stage::PromptExecution,
                                outcome,
                                Some(&session),
                                Some(turn),
                            );
                            let _ = responder.respond_with_result(response);
                        }));
                        Ok(())
                    },
                    on_receive_request!(),
                )
                .connect_to(stdio),
        )
        .boxed_local();
    let result = tokio::select! {
        result = connection => result,
        _ = disconnected.cancelled() => Ok(()),
    };
    on_disconnect.cancel_prompt(|_| true);
    let task = prompt_task.lock().take();
    if let Some(task) = task {
        // Keep polling the local prompt through cleanup and artifact export.
        if tokio::time::timeout(std::time::Duration::from_secs(25), local.run_until(task))
            .await
            .is_err()
        {
            tracing::warn!("timed out draining disconnected ACP prompt");
        }
    }
    diagnostics.record(Stage::Connection, Outcome::from_result(&result), None, None);
    state.shutdown().await;
    result.stringify_err()
}

impl Endpoint {
    fn new_session(&self, request: NewSessionRequest) -> Result<NewSessionResponse, Error> {
        if !request.cwd.is_absolute() || !request.cwd.is_dir() {
            return Err(invalid(
                "ACP session cwd must be an existing absolute directory",
            ));
        }
        if !request.mcp_servers.is_empty()
            || !request.additional_directories.is_empty()
            || request.system_prompt.is_some()
        {
            return Err(invalid(
                "Configure MCP, workspace scope and instructions in Bamboo",
            ));
        }
        let id = SessionId::new(Uuid::new_v4().to_string());
        let session = Session {
            workspace: request.cwd,
            bamboo_session: None,
            usage: None,
        };
        self.sessions.lock().items.insert(id.clone(), session);
        Ok(NewSessionResponse::new(id).config_options(self.config_options()))
    }

    fn config_options(&self) -> Vec<SessionConfigOption> {
        let model = &self.target.model;
        vec![SessionConfigOption::select(
            "model",
            "Model",
            model.clone(),
            vec![SessionConfigSelectOption::new(model.clone(), model.clone())],
        )
        .category(SessionConfigOptionCategory::Model)]
    }

    fn set_option(
        &self,
        request: SetSessionConfigOptionRequest,
    ) -> Result<SetSessionConfigOptionResponse, Error> {
        if !self.sessions.lock().items.contains_key(&request.session_id) {
            return Err(V1Error::session_not_found(request.session_id).into());
        }
        let SessionConfigOptionValue::ValueId { value } = request.value else {
            return Err(invalid("ACP model selection requires a model ID"));
        };
        let value = value.0.as_ref();
        let valid = request.config_id.0.as_ref() == "model"
            && (value == self.target.model
                || value == format!("{}/{}", self.target.provider, self.target.model));
        if !valid {
            return Err(invalid(
                "ACP can select the model configured for this Bamboo process",
            ));
        }
        Ok(SetSessionConfigOptionResponse::new(self.config_options()))
    }

    fn admit_prompt(&self, request: PromptRequest, request_id: RequestId) -> Result<Prompt, Error> {
        let mut parts = Vec::new();
        for part in request.prompt {
            parts.push(match part {
                ContentBlock::Text(text) => text.text,
                ContentBlock::ResourceLink(link) => format!("{} ({})", link.name, link.uri),
                _ => return Err(invalid("Bamboo ACP accepts text and resource links")),
            });
        }
        let text = parts.join("\n");
        if text.trim().is_empty() {
            return Err(invalid("empty ACP prompt"));
        }
        let mut sessions = self.sessions.lock();
        let session = sessions
            .items
            .get(&request.session_id)
            .ok_or_else(|| V1Error::session_not_found(request.session_id.clone()))?;
        if sessions.active.is_some() {
            return Err(invalid("a Bamboo ACP prompt is already running"));
        }
        let turn_id = Uuid::new_v4();
        let args = HeadlessArgs {
            prompt: text,
            session: session.bamboo_session.clone(),
            model: Some(format!("{}:{}", self.target.provider, self.target.model)),
            provider: None,
            workspace: Some(session.workspace.clone()),
            project_id: None,
            data_dir: self.state.app_data_dir.clone(),
            stream_json: false,
            permission_mode: self.args.permission_mode.clone(),
            reasoning_effort: self.args.reasoning_effort.clone(),
            skill_mode: self.args.skill_mode.clone(),
            timeout_secs: self.args.timeout,
            protect_workspace_originals: self.args.protect_workspace_originals.clone(),
            artifacts_dir: self.args.artifacts_dir.as_ref().map(|directory| {
                directory
                    .join(request.session_id.0.as_ref())
                    .join(turn_id.to_string())
            }),
            recovery_dir: self.args.recovery_dir.clone(),
            recovery_roots: self.args.recovery_root.clone(),
        };
        let cancellation = CancellationToken::new();
        sessions.active = Some(ActivePrompt {
            session: request.session_id.clone(),
            request_id,
            cancellation: cancellation.clone(),
        });
        Ok(Prompt {
            session: request.session_id,
            turn_id,
            args,
            cancellation,
        })
    }

    fn cancel_prompt(&self, matches: impl FnOnce(&ActivePrompt) -> bool) {
        let sessions = self.sessions.lock();
        if let Some(active) = sessions.active.as_ref().filter(|active| matches(active)) {
            active.cancellation.cancel();
        }
    }

    async fn run_prompt(
        &self,
        prompt: Prompt,
        mut notify: impl FnMut(SessionUpdate) -> Result<(), Error>,
    ) -> Result<PromptResponse, Error> {
        let (sender, mut events) = mpsc::unbounded_channel();
        let control = RunControl {
            events: Some(sender),
            artifact_root: self.args.artifacts_dir.clone(),
            settings_root: self.settings_root.clone(),
            cancellation: prompt.cancellation,
        };
        let execute = super::execute(
            prompt.args,
            Some(self.state.clone()),
            OutputMode::Protocol,
            &control,
        );
        tokio::pin!(execute);
        let mut sent_text = false;
        let mut approvals = super::ToolApprovals::default();
        let mut announced = HashSet::new();
        let mut forward = |event| {
            let pending = approvals.observe(&event);
            if let Some(update) = session_update(prompt.turn_id, event, pending) {
                sent_text |= matches!(update, SessionUpdate::AgentMessageChunk(_));
                for frame in correlate(&mut announced, update) {
                    if notify(frame).is_err() {
                        control.cancellation.cancel();
                        break;
                    }
                }
            }
        };
        let (terminal, exit) = loop {
            tokio::select! {
                result = &mut execute => break result,
                Some(event) = events.recv() => forward(event),
            }
        };
        while let Ok(event) = events.try_recv() {
            forward(event);
        }

        let session_usage = {
            let mut sessions = self.sessions.lock();
            sessions.active = None;
            let session = sessions
                .items
                .get_mut(&prompt.session)
                .expect("admitted ACP session");
            if terminal.session_id.is_some() {
                session.bamboo_session = terminal.session_id;
            }
            if let Some(usage) = terminal.usage {
                session
                    .usage
                    .get_or_insert_with(TokenUsage::default)
                    .add_assign(usage);
            }
            session.usage
        };
        if terminal.cleanup_unconfirmed {
            return Err(Error::internal_error()
                .data(json!({"detail": "runner or command cleanup unconfirmed"})));
        }
        let stop = if control.cancellation.is_cancelled()
            || matches!(
                terminal.termination,
                Some(RunStatus::Cancelled | RunStatus::TimedOut)
            ) {
            StopReason::Cancelled
        } else {
            exit.map_err(|error| Error::internal_error().data(json!({"detail": error})))?;
            if let Some(reply) = terminal.reply.filter(|_| !sent_text) {
                notify(SessionUpdate::AgentMessageChunk(ContentChunk::new(
                    reply.into(),
                )))?;
            }
            if terminal.termination.is_none()
                && terminal
                    .last_response
                    .is_some_and(|(reason, _)| bamboo_llm::provider::is_output_token_limit(reason))
            {
                StopReason::MaxTokens
            } else {
                StopReason::EndTurn
            }
        };
        Ok(prompt_response(stop, session_usage, terminal.usage))
    }
}

fn prompt_response(
    stop: StopReason,
    session_usage: Option<TokenUsage>,
    turn_usage: Option<TokenUsage>,
) -> PromptResponse {
    let counts = |u: TokenUsage| Usage::new(u.total_tokens, u.prompt_tokens, u.completion_tokens);
    // Keep the cumulative ACP field compatible. Only the current runner
    // knows this prompt's usage, including all of its tool rounds.
    let mut result = PromptResponse::new(stop).usage(session_usage.map(counts));
    if let Some(turn) = turn_usage.filter(|_| stop != StopReason::Cancelled) {
        result.meta = Some(serde_json::Map::from_iter([(
            "bamboo/turnUsage".to_owned(),
            json!(counts(turn)),
        )]));
    }
    result
}

#[test]
fn missing_or_cancelled_turn_does_not_inherit_the_session_usage() {
    let total = Some(TokenUsage::from_counts(24, 2));
    for (stop, turn) in [(StopReason::EndTurn, None), (StopReason::Cancelled, total)] {
        let reply = prompt_response(stop, total, turn);
        assert_eq!(reply.usage.unwrap().total_tokens, 26);
        assert!(reply.meta.is_none());
    }
}

fn invalid(message: &str) -> Error {
    Error::invalid_params().data(json!({"detail": message}))
}

/// Keep introductions for the whole turn. A later checkpoint rejection can
/// correct a previously completed call with another update for the same ID.
fn correlate(
    announced: &mut HashSet<ToolCallId>,
    update: SessionUpdate,
) -> impl Iterator<Item = SessionUpdate> {
    let introduction = match &update {
        SessionUpdate::ToolCall(call) => {
            announced.insert(call.tool_call_id.clone());
            None
        }
        SessionUpdate::ToolCallUpdate(change) if announced.insert(change.tool_call_id.clone()) => {
            // No ToolStart for a pre-dispatch rejection. Keep the name and
            // arguments redacted and never imply the request was executed.
            Some(SessionUpdate::ToolCall(
                ToolCall::new(change.tool_call_id.clone(), "Tool request")
                    .status(ToolCallStatus::Pending),
            ))
        }
        _ => None,
    };
    introduction.into_iter().chain([update])
}

#[test]
fn checkpoint_corrections_keep_the_original_or_synthetic_tool_call() {
    let turn = Uuid::new_v4();
    let complete = |success| AgentEvent::ToolComplete {
        tool_call_id: "archive".into(),
        result: bamboo_domain::ToolResult::text(success, "fixture"),
    };
    let start = AgentEvent::ToolStart {
        tool_call_id: "archive".into(),
        tool_name: "archive_context".into(),
        arguments: json!({}),
    };
    for first in [Some(start), None] {
        let mut announced = HashSet::new();
        let mut frames = Vec::new();
        for event in first.into_iter().chain([complete(true), complete(false)]) {
            let update = session_update(turn, event, false).unwrap();
            frames.extend(correlate(&mut announced, update));
        }
        let [SessionUpdate::ToolCall(call), SessionUpdate::ToolCallUpdate(done), SessionUpdate::ToolCallUpdate(correction)] =
            frames.as_slice()
        else {
            panic!("expected one announcement, completion and correction");
        };
        assert_eq!(call.tool_call_id, done.tool_call_id);
        assert_eq!(call.tool_call_id, correction.tool_call_id);
        assert_eq!(done.fields.status, Some(ToolCallStatus::Completed));
        assert_eq!(correction.fields.status, Some(ToolCallStatus::Failed));
    }
}

fn session_update(turn: Uuid, event: AgentEvent, awaiting_approval: bool) -> Option<SessionUpdate> {
    let call_id = |id: String| format!("{turn}:{id}");
    let tool_output = |id, status, text: String| {
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            call_id(id),
            ToolCallUpdateFields::new()
                .status(status)
                .content(vec![text.into()]),
        ))
    };
    Some(match event {
        AgentEvent::Token { content } => {
            SessionUpdate::AgentMessageChunk(ContentChunk::new(content.into()))
        }
        AgentEvent::ReasoningToken { content } => {
            SessionUpdate::AgentThoughtChunk(ContentChunk::new(content.into()))
        }
        AgentEvent::ToolStart {
            tool_call_id,
            tool_name,
            arguments,
        } => SessionUpdate::ToolCall(
            ToolCall::new(call_id(tool_call_id), tool_name)
                .status(ToolCallStatus::InProgress)
                .raw_input(arguments),
        ),
        AgentEvent::ToolComplete { tool_call_id, .. } if awaiting_approval => tool_output(
            tool_call_id,
            ToolCallStatus::Pending,
            "Waiting for approval".into(),
        ),
        AgentEvent::ToolComplete {
            tool_call_id,
            result,
        } => tool_output(
            tool_call_id,
            if result.success {
                ToolCallStatus::Completed
            } else {
                ToolCallStatus::Failed
            },
            result.result,
        ),
        AgentEvent::ToolError {
            tool_call_id,
            error,
        } => tool_output(tool_call_id, ToolCallStatus::Failed, error),
        _ => return None,
    })
}
