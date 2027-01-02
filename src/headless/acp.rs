//! ACP v1 stdio entrypoint for the same runtime as the headless CLI.

use bamboo_domain::ResultContext;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use actix_web::web;
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    AgentCapabilities, CancelNotification, CancelRequestNotification, CloseSessionRequest,
    ContentChunk, Implementation, InitializeRequest, InitializeResponse, ListSessionsRequest,
    NewSessionRequest, NewSessionResponse, PromptCapabilities, PromptRequest, PromptResponse,
    RequestId, ResumeSessionRequest, ResumeSessionResponse, SessionCapabilities,
    SessionCloseCapabilities, SessionId, SessionListCapabilities, SessionNotification,
    SessionResumeCapabilities, SessionSystemPromptCapabilities, SessionUpdate,
    SetSessionConfigOptionRequest, StopReason, ToolCall, ToolCallId, ToolCallStatus,
    ToolCallUpdate, ToolCallUpdateFields, Usage,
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
pub(super) mod input;
pub(super) mod mcp;
pub(super) mod models;
pub(super) mod permissions;
mod persistent;
mod sessions;
pub(super) mod workspace;

use sessions::Sessions;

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
    /// Bamboo settings directory. Also stores sessions unless --isolated or --session-dir is set.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// Keep sessions separate from the selected Bamboo settings. Temporary unless --session-dir is set.
    #[arg(long, conflicts_with = "protect_workspace_originals")]
    isolated: bool,
    /// Persist sessions for session/resume. Implies --isolated. Use an empty private directory on first use.
    #[arg(
        long,
        conflicts_with = "protect_workspace_originals",
        value_name = "ABSOLUTE_PRIVATE_DIR"
    )]
    session_dir: Option<PathBuf>,
    /// Pin this client to an active Project. Every requested root must belong to it.
    #[arg(long)]
    project_id: Option<bamboo_domain::ProjectId>,
    /// Restrict native Read to these approved directories. Repeat for cwd and optional extra roots.
    #[arg(long, value_name = "DIR")]
    read_root: Vec<PathBuf>,
    /// Host JSON allowlist for prompt-local stdio MCP tools. Disabled by default.
    #[arg(long, value_name = "FILE")]
    mcp_allowlist: Option<PathBuf>,
    /// Trust this stdio client to append approved system instructions for individual sessions.
    #[arg(long)]
    allow_system_prompt: bool,
    /// Trust this editor to relay one-time tool approvals over stdio.
    #[arg(long)]
    ask_client: bool,
    /// Pin all sessions to this model. Omit to allow compatible runtime_models on the selected provider.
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

struct Prompt {
    followups: bool,
    session: SessionId,
    turn_id: Uuid,
    args: HeadlessArgs,
    parts: Vec<input::Part>,
    workspace: workspace::Workspace,
    instructions: Option<Arc<str>>,
    target: ProviderModelRef,
    previous: Option<ProviderModelRef>,
    cancellation: CancellationToken,
}

struct Endpoint {
    state: web::Data<AppState>,
    persistent: Option<persistent::Directory>,
    mcp: mcp::Policy,
    settings_root: Option<PathBuf>,
    args: AcpArgs,
    target: ProviderModelRef,
    choices: Vec<ProviderModelRef>,
    read_roots: Vec<bamboo_tools::tools::read::ReadRoot>,
    images: bool,
    sessions: Mutex<Sessions>,
    diagnostics: Diagnostics,
}

async fn startup(
    args: &AcpArgs,
    data_dir: PathBuf,
    bind: fn(&Path),
    persistent: Option<&persistent::Directory>,
) -> Result<(Option<tempfile::TempDir>, web::Data<AppState>), String> {
    super::validate_timeout_secs(args.timeout)?;
    if let Some(permission_mode) = args.permission_mode.as_deref() {
        super::parse_permission_mode(permission_mode)?;
    }
    if let Some(directory) = persistent {
        let runtime = directory.runtime();
        bind(&runtime);
        let state = match args.project_id.clone() {
            Some(id) => AppState::new_for_project_acp(data_dir, &runtime, true, id).await,
            None => AppState::new_for_persistent_acp(data_dir, &runtime).await,
        }
        .error_context("boot private ACP state")?;
        Ok((None, web::Data::new(state)))
    } else if args.isolated {
        let mut builder = tempfile::Builder::new();
        builder.prefix("bamboo-acp-");
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let runtime = builder
            .tempdir()
            .error_context("create isolated ACP storage")?;
        bind(runtime.path());
        let state = match args.project_id.clone() {
            Some(id) => AppState::new_for_project_acp(data_dir, runtime.path(), false, id).await,
            None => AppState::new_for_isolated_acp(data_dir, &runtime).await,
        }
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
    mut args: AcpArgs,
    data_dir: PathBuf,
    bind: fn(&Path),
) -> Result<(), String> {
    // Both spellings must use the same directory checks and settings exclusions.
    args.isolated |= args.session_dir.is_some();
    let settings_root = args.isolated.then(|| data_dir.clone());
    let persistent = args
        .session_dir
        .as_deref()
        .map(|path| persistent::Directory::open(path, &data_dir, &args))
        .transpose()
        .error_context("open private ACP session directory")?;
    let mcp = mcp::load(args.mcp_allowlist.as_deref())?;
    let can_resume = persistent.is_some();
    let isolated = args.isolated;
    let allow_system_prompt = args.allow_system_prompt;
    let diagnostics = Diagnostics::open(args.artifacts_dir.as_deref());
    let (_runtime, state) = diagnostics
        .track(
            Stage::Startup,
            startup(&args, data_dir, bind, persistent.as_ref()),
        )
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
    let read_roots = workspace::pin(&args.read_root, &state)?;
    let allow_extra = read_roots.len() > 1;
    let target = diagnostics
        .track(Stage::ModelResolution, resolve_target(&args, &state))
        .await?;
    // One Host for the entire ACP connection, regardless of prompt count.
    bamboo_server::handlers::agent::plugin::start_official_plugins(&state).await;
    let images = input::accepts_images(&state, &target).await;
    let endpoint = Arc::new(Endpoint {
        mcp,
        read_roots,
        choices: models::choices(&state, &target, args.model.is_some(), images).await,
        images,
        state: state.clone(),
        persistent,
        settings_root,
        args,
        target,
        sessions: Mutex::default(),
        diagnostics: diagnostics.clone(),
    });
    let for_init = diagnostics.clone();
    let for_new = endpoint.clone();
    let for_resume = endpoint.clone();
    let for_options = endpoint.clone();
    let for_list = endpoint.clone();
    let for_close = endpoint.clone();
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
    let prompt_task = Arc::new(Mutex::new(tokio::task::JoinSet::new()));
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
                            InitializeResponse::new(ProtocolVersion::V1)
                                .agent_capabilities(
                                    AgentCapabilities::new()
                                        .meta(isolated.then(|| serde_json::Map::from_iter([
                                            ("dubhive".into(), json!({"nativeProject":"optional"})),
                                        ])))
                                        .prompt_capabilities(
                                            PromptCapabilities::new()
                                                .embedded_context(true)
                                                .image(images),
                                        )
                                        .session_capabilities(
                                            SessionCapabilities::new()
                                                .additional_directories(allow_extra.then(agent_client_protocol::v1::schema::SessionAdditionalDirectoriesCapabilities::new))
                                                .system_prompt(
                                                    allow_system_prompt
                                                        .then(SessionSystemPromptCapabilities::new),
                                                )
                                                .list(SessionListCapabilities::new())
                                                .resume(
                                                    can_resume.then(SessionResumeCapabilities::new),
                                                )
                                                .close(SessionCloseCapabilities::new()),
                                        ),
                                )
                                .agent_info(Implementation::new(
                                    "bamboo",
                                    env!("CARGO_PKG_VERSION"),
                                )),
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
                        let result = for_new.new_session(request).await;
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
                    async move |request: ResumeSessionRequest, responder, _| {
                        let id = request.session_id.clone();
                        let result = for_resume.resume_session(request).await;
                        for_resume.diagnostics.record(
                            Stage::SessionResume,
                            Outcome::from_result(&result),
                            result.is_ok().then_some(&id),
                            None,
                        );
                        responder.respond_with_result(result)
                    },
                    on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: ListSessionsRequest, responder, _| {
                        responder.respond_with_result(for_list.sessions.lock().list(request))
                    },
                    on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: CloseSessionRequest, responder, _| {
                        for_close
                            .sessions
                            .lock()
                            .close(&request.session_id, responder)
                    },
                    on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: SetSessionConfigOptionRequest, responder, _| {
                        let session = for_options.sessions.lock().known_id(&request.session_id);
                        let result = for_options.set_option(request).await;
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
                        for_cancel
                            .sessions
                            .lock()
                            .cancel(|id, _| *id == request.session_id);
                        Ok(())
                    },
                    on_receive_notification!(),
                )
                .on_receive_notification(
                    async move |request: CancelRequestNotification, _| {
                        for_request_cancel
                            .sessions
                            .lock()
                            .cancel(|_, id| *id == request.request_id);
                        Ok(())
                    },
                    on_receive_notification!(),
                )
                .on_receive_request(
                    async move |request: PromptRequest, responder, connection| {
                        let requested_session = request.session_id.clone();
                        let prompt =
                            match endpoint.admit_prompt(request, responder.id().clone()).await {
                                Ok(prompt) => prompt,
                                Err(error) => {
                                    let known =
                                        endpoint.sessions.lock().known_id(&requested_session);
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
                        let mut tasks = active_task.lock();
                        while tasks.try_join_next().is_some() {}
                        tasks.spawn_local(async move {
                            endpoint.diagnostics.record(
                                Stage::PromptExecution,
                                Outcome::Started,
                                Some(&session),
                                Some(turn),
                            );
                            let mut clean = false;
                            let response = std::panic::AssertUnwindSafe(endpoint.run_prompt(
                                prompt,
                                &mut clean,
                                &connection,
                            ))
                            .catch_unwind()
                            .await
                            .unwrap_or_else(|_| Err(Error::internal_error()));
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
                            endpoint.sessions.lock().finish(&session, clean);
                        });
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
    on_disconnect.sessions.lock().cancel(|_, _| true);
    let mut tasks = std::mem::take(&mut *prompt_task.lock());
    // Use one deadline for all outstanding cleanup and artifact exports.
    let drain = async move { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(std::time::Duration::from_secs(25), local.run_until(drain))
        .await
        .is_err()
    {
        tracing::warn!("timed out draining disconnected ACP prompts");
    }
    diagnostics.record(Stage::Connection, Outcome::from_result(&result), None, None);
    state.shutdown().await;
    result.stringify_err()
}

impl Endpoint {
    // Metadata is a cross-check, never authority to open another Project.
    // Only a local launcher may select the manifest for this ACP process.
    fn project_receipt(
        &self,
        meta: Option<serde_json::Map<String, serde_json::Value>>,
    ) -> Result<Option<serde_json::Map<String, serde_json::Value>>, Error> {
        let Some(binding) = meta.as_ref().and_then(|m| m.get("dubhive")) else {
            return Ok(None);
        };
        let selected = self.args.project_id.as_ref().map(|id| id.as_str());
        let requested = binding.get("projectId").and_then(|v| v.as_str());
        if !self.args.isolated || requested.is_none() || requested != selected {
            return Err(invalid("ACP Project does not match local authorization"));
        }
        Ok(Some(serde_json::Map::from_iter([(
            "dubhive".into(),
            json!({"projectId": selected}),
        )])))
    }

    async fn new_session(&self, request: NewSessionRequest) -> Result<NewSessionResponse, Error> {
        let receipt = self.project_receipt(request.meta)?;
        let workspace = self.check_setup(
            request.cwd,
            request.additional_directories,
            request.mcp_servers,
        )?;
        let instructions =
            input::instructions(request.system_prompt, self.args.allow_system_prompt)?;
        let options = self.config_options(&self.target).await?;
        let id = self.sessions.lock().create(workspace, instructions)?;
        Ok(NewSessionResponse::new(id)
            .config_options(options)
            .meta(receipt))
    }

    async fn resume_session(
        &self,
        request: ResumeSessionRequest,
    ) -> Result<ResumeSessionResponse, Error> {
        let directory = self
            .persistent
            .as_ref()
            .ok_or_else(Error::method_not_found)?;
        let receipt = self.project_receipt(request.meta)?;
        let workspace = self.check_setup(
            request.cwd,
            request.additional_directories,
            request.mcp_servers,
        )?;
        let instructions =
            input::instructions(request.system_prompt, self.args.allow_system_prompt)?;
        let checkpoint = directory
            .load(self, &request.session_id, &workspace)
            .await?;
        let options = self.config_options(checkpoint.target()).await?;
        self.sessions
            .lock()
            .resume(request.session_id, workspace, checkpoint, instructions)?;
        Ok(ResumeSessionResponse::new()
            .config_options(options)
            .meta(receipt))
    }

    fn check_setup(
        &self,
        cwd: PathBuf,
        extra: Vec<PathBuf>,
        servers: Vec<agent_client_protocol::v1::schema::McpServer>,
    ) -> Result<workspace::Workspace, Error> {
        let mut workspace = workspace::Workspace::new(cwd, extra, &self.read_roots)?;
        workspace.validate(self)?;
        workspace.mcp = mcp::select(self, &workspace, servers)?;
        Ok(workspace)
    }

    async fn admit_prompt(
        &self,
        request: PromptRequest,
        request_id: RequestId,
    ) -> Result<Prompt, Error> {
        let target = self
            .sessions
            .lock()
            .selected(&request.session_id, &self.target)?;
        let (text, parts) = input::parse(request.prompt, self.images).await?;
        if !self.model_available(&target).await {
            return Err(invalid(
                "ACP model or Vision policy changed, reconnect to ACP",
            ));
        }
        // Recovery and original protection have process-wide roots. Confinement
        // can also redirect disjoint directories to the same execution root.
        let exclusive = self.args.protect_workspace_originals.is_some()
            || self.args.recovery_dir.is_some()
            || bamboo_config::paths::workspace_confinement_enforced();
        let session = {
            let mut sessions = self.sessions.lock();
            if sessions.selected(&request.session_id, &self.target)? != target {
                return Err(invalid("ACP model changed during prompt admission"));
            }
            sessions.admit(&request.session_id, request_id, exclusive)?
        };
        let turn_id = Uuid::new_v4();
        let args = HeadlessArgs {
            prompt: text,
            session: session.bamboo_session,
            model: Some(format!("{}:{}", target.provider, target.model)),
            provider: None,
            workspace: Some(session.workspace.execution.clone()),
            project_id: self.args.project_id.as_ref().map(ToString::to_string),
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
        Ok(Prompt {
            followups: self.args.isolated
                && request
                    .meta
                    .as_ref()
                    .and_then(|m| m.get("dubhive"))
                    .is_some_and(|v| v["followups"] == true),
            target,
            previous: session.previous,
            instructions: session.instructions,
            workspace: session.workspace,
            parts,
            session: request.session_id,
            turn_id,
            args,
            cancellation: session.cancellation,
        })
    }

    async fn run_prompt(
        &self,
        prompt: Prompt,
        clean: &mut bool,
        connection: &agent_client_protocol::v1::ConnectionTo<agent_client_protocol::Client>,
    ) -> Result<PromptResponse, Error> {
        // A rejected recheck has no running task to drain. Keep an existing
        // checkpoint intact until all current authority checks pass.
        *clean = true;
        prompt.workspace.validate(self)?;
        if let Some(native) = prompt.args.session.as_deref() {
            let saved = self
                .state
                .storage
                .load_session(native)
                .await
                .ok()
                .flatten()
                .filter(|session| session.id == native)
                .ok_or_else(|| invalid("ACP session unavailable"))?;
            if !workspace::matches_saved(
                &saved,
                self.args.project_id.as_ref(),
                &prompt.workspace.execution,
            ) {
                return Err(invalid("ACP workspace or Project binding changed"));
            }
        } else {
            prompt.workspace.prepare_first_turn()?;
        }
        if let Some(directory) = &self.persistent {
            directory.begin(&prompt.session)?;
        }
        let acp_mcp = (!prompt.workspace.mcp.is_empty())
            .then(|| tokio::sync::Mutex::new(mcp::Turn::new(self, &prompt)));
        *clean = false;
        let notify = |update| {
            connection.send_notification(SessionNotification::new(prompt.session.clone(), update))
        };
        let (sender, mut events) = mpsc::unbounded_channel();
        let control = RunControl {
            followups: prompt.followups.then(Default::default),
            acp_mcp,
            acp_previous_model: prompt.previous,
            acp_instructions: prompt.instructions,
            acp_reads: prompt
                .workspace
                .read_scope(self, prompt.cancellation.clone()),
            acp_parts: prompt.parts,
            events: Some(sender),
            ask_client: self.args.ask_client,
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
                Some(frame) = events.recv() => match frame {
                    permissions::Frame::Event(event) => forward(event),
                    permissions::Frame::Review(review) => {
                        // Keep the original prompt's cancellation and deadline live
                        // while the SDK waits for this client's decision.
                        tokio::select! {
                            biased;
                            result = &mut execute => break result,
                            _ = review.present(self, &prompt.workspace, connection, &prompt.session, prompt.turn_id, &control) => {}
                        }
                    }
                },
            }
        };
        while let Ok(frame) = events.try_recv() {
            if let permissions::Frame::Event(event) = frame {
                forward(event);
            }
        }

        *clean = !terminal.cleanup_unconfirmed;
        if let Some(mcp) = &control.acp_mcp {
            *clean &= mcp.lock().await.close().await;
        }
        let session_usage = self.sessions.lock().record(
            &prompt.session,
            // Startup may fail after allocating an ID but before saving the selection.
            terminal
                .session_id
                .clone()
                .filter(|_| terminal.acp_model_bound),
            terminal.usage,
            &prompt.target,
        );
        if !*clean {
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
            if let Some(error) = terminal.acp_mcp_error {
                return Err(error);
            }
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
        if let Some(directory) = &self.persistent {
            if stop != StopReason::Cancelled {
                directory
                    .save(
                        self,
                        &prompt.session,
                        &prompt.workspace,
                        terminal
                            .session_id
                            .as_deref()
                            .ok_or_else(Error::internal_error)?,
                        session_usage,
                        &prompt.target,
                    )
                    .await?;
            }
        }
        let mut response = prompt_response(stop, session_usage, terminal.usage);
        if stop == StopReason::EndTurn {
            if let Some(rows) = &control.followups {
                response
                    .meta
                    .get_or_insert_with(Default::default)
                    .insert("dubhive".into(), json!({"followups":rows.receipt()}));
            }
        }
        Ok(response)
    }
}

fn prompt_response(
    stop: StopReason,
    session_usage: Option<TokenUsage>,
    turn_usage: Option<TokenUsage>,
) -> PromptResponse {
    let counts = |u: TokenUsage| Usage::new(u.total_tokens, u.prompt_tokens, u.completion_tokens);
    // Keep the cumulative ACP field compatible. Turn usage comes from the
    // exact runners of this prompt, including approval continuations.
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
    // Replaying an approved tool resumes the original pending call.
    let update = match update {
        SessionUpdate::ToolCall(call) if announced.contains(&call.tool_call_id) => {
            SessionUpdate::ToolCallUpdate(call.into())
        }
        update => update,
    };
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
