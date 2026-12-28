use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::mpsc;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::counted_loop::{self, TestShellReceipt};
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::{
    parse_tool_args_best_effort, tool_start_arguments_for_display, ExecutingSupervisorObservation,
    RunningCompletion, ToolCall, ToolError, ToolExecutionContext, ToolExecutionSessionFlags,
    ToolExecutor, ToolOutcome, ToolResult, ToolSchema,
};
use bamboo_agent_core::{AgentError, AgentEvent, Role, Session};
use bamboo_domain::future::boxed_for_debug;
use bamboo_domain::{
    AgentHookPoint, AgentRuntimeState, EffectiveCallableSet, HookPayload, HookResult,
    HookToolOutcome, SessionCallerReference, SESSION_COORDINATION_TOOL_NAME,
};
use bamboo_metrics::MetricsCollector;

use super::execution_paths;
use super::loop_state::RoundExecutionState;
use super::policy;
use crate::session_app::approval_replay::PermissionReplayOrigin;

fn preview_for_log(value: &str, max_chars: usize) -> String {
    let mut iter = value.chars();
    let mut preview = String::new();
    for _ in 0..max_chars {
        match iter.next() {
            Some(ch) => preview.push(ch),
            None => break,
        }
    }
    if iter.next().is_some() {
        preview.push_str("...");
    }
    preview.replace('\n', "\\n").replace('\r', "\\r")
}

fn parse_warning_log_details<'a>(
    execution_name: &str,
    raw_arguments: &str,
    warning: &'a str,
) -> (String, &'a str) {
    if bamboo_tools::executor::private_tool_arguments(execution_name) {
        ("[redacted]".to_string(), "[redacted]")
    } else {
        (preview_for_log(raw_arguments, 180), warning)
    }
}

fn tool_start_name_for_display(tool_name: &str) -> String {
    if tool_name
        .trim()
        .rsplit("::")
        .next()
        .is_some_and(|name| name.eq_ignore_ascii_case("browser"))
    {
        "browser".to_string()
    } else {
        tool_name.to_string()
    }
}

pub(super) struct ToolExecutionOnlyContext<'a> {
    pub vision_support: bool,
    pub session_behavior_version: Option<u32>,
    pub tool_call: &'a ToolCall,
    pub event_tx: &'a mpsc::Sender<AgentEvent>,
    pub metrics_collector: Option<&'a MetricsCollector>,
    /// Shared with result application even when a timeout drops dispatch.
    pub tool_start_emitted: Option<&'a AtomicBool>,
    pub session_id: &'a str,
    /// Immutable parallel-window projection, used only without a hook Session.
    /// Sequential calls reread the actual Session after all continuing hooks.
    pub output_cap: Option<u32>,
    /// Root-session identity snapshotted from the executing Session before any
    /// parallel dispatch borrow begins.
    pub root_session_id: &'a str,
    /// Original executing lifetime captured before this call is handed off.
    pub executing_supervisor: Option<ExecutingSupervisorObservation>,
    /// Role-neutral caller captured at the same admission boundary.
    pub executing_caller: Option<&'a SessionCallerReference>,
    pub round_id: &'a str,
    pub round: usize,
    pub tools: &'a Arc<dyn ToolExecutor>,
    pub config: &'a AgentLoopConfig,
    /// Always present on the sequential path, including when portable hooks
    /// are enabled after admission. Parallel-safe calls cannot borrow mutable
    /// session state and fail closed if hooks become active before execution.
    pub hook_session: Option<&'a mut Session>,
    pub hook_runtime_state: Option<&'a mut AgentRuntimeState>,
    /// Per-session execution flags (e.g. bypass permissions), derived from the
    /// session via `ToolExecutionSessionFlags::from_session` at the call site
    /// and threaded through so this (parallel-safe) path can apply them without
    /// borrowing the session.
    pub session_flags: ToolExecutionSessionFlags,
    /// One immutable executor inventory shared by all siblings and owned invocations.
    pub available_tool_schemas: &'a Arc<[ToolSchema]>,
}

pub(super) struct ToolExecutionApplyContext<'a> {
    pub empty_running_poll: Option<bool>,
    pub policy_guard: &'a mut policy::ToolPolicyGuard,
    pub admitted_execution_name: Option<&'a str>,
    pub tool_call: &'a ToolCall,
    pub event_tx: &'a mpsc::Sender<AgentEvent>,
    pub metrics_collector: Option<&'a MetricsCollector>,
    pub session_id: &'a str,
    pub round_id: &'a str,
    pub round: usize,
    pub session: &'a mut Session,
    pub tools: &'a Arc<dyn ToolExecutor>,
    pub session_flags: ToolExecutionSessionFlags,
    pub config: &'a AgentLoopConfig,
    pub runtime_state: &'a mut AgentRuntimeState,
    pub task_context: &'a mut Option<TaskLoopContext>,
    pub state: &'a mut RoundExecutionState,
}

pub(super) struct PortableToolExecution {
    name: String,
    input: serde_json::Value,
    test_shell_receipt: Option<TestShellReceipt>,
    pub(super) validation: Option<Box<super::learning::Attempt>>,
}

impl PortableToolExecution {
    pub(super) fn execution_name(&self) -> &str {
        &self.name
    }

    pub(super) fn input(&self) -> &serde_json::Value {
        &self.input
    }
}

#[cfg(test)]
impl PortableToolExecution {
    /// Declare an already-selected executor identity for result-contract tests.
    /// Model catalog admission is covered separately by the promotion tests.
    pub(super) fn selected_identity_fixture(execution_name: &str) -> Self {
        Self::with_input_fixture(execution_name, serde_json::json!({}))
    }

    pub(super) fn with_input_fixture(execution_name: &str, input: serde_json::Value) -> Self {
        Self {
            name: execution_name.to_owned(),
            input,
            test_shell_receipt: None,
            validation: None,
        }
    }
}

pub(super) fn resolve_callable_for_session(
    version: Option<u32>,
    callable: &EffectiveCallableSet,
    reference: &str,
) -> Option<String> {
    if bamboo_domain::independent_root_spawn_reference(reference) {
        bamboo_domain::resolve_session_tool_reference(version, reference, |name| {
            callable.contains_execution_name(name)
        })
    } else {
        callable.resolve_callable_reference(reference)
    }
}

pub(super) fn portable_tool_for_admitted_call(
    version: Option<u32>,
    callable: &EffectiveCallableSet,
    call: &ToolCall,
) -> Option<PortableToolExecution> {
    // Timeout synthesis uses the same immutable admission snapshot as dispatch,
    // never a later catalog or a generic name normalizer.
    resolve_callable_for_session(version, callable, &call.function.name).map(|name| {
        PortableToolExecution {
            name,
            input: parse_tool_args_best_effort(&call.function.arguments).0,
            test_shell_receipt: None,
            validation: None,
        }
    })
}

pub(super) struct ToolExecutionOutcome {
    /// Exact dispatch observation for the original compressor. None means no
    /// retained capture (also synthesized timeout), not proof of non-execution.
    /// Some(None) is a real dispatch with an unknown cap; zero remains known.
    pub output_cap: Option<Option<u32>>,
    /// The exact selected executor and arguments supplied to it, carried through
    /// result application without resolving model-controlled aliases a second time.
    pub portable_tool: Option<PortableToolExecution>,
    pub permission_replay_origin: Option<PermissionReplayOrigin>,
    pub result: Result<ToolResult, String>,
    /// Set when the tool returned [`ToolOutcome::NeedsHuman`] — the structured
    /// pending question the loop suspends on (its display `result` is carried in
    /// `result` above, so the compressor/policy path is unchanged). Handled in
    /// [`apply_tool_execution_outcome`] before the normal success path.
    pub needs_human: Option<bamboo_agent_core::PendingQuestion>,
    /// True only after a terminal executor outcome (`Completed` or an execution
    /// error). Pre-dispatch blocks, `Running`, and `NeedsHuman` do not represent
    /// a completed tool and must not fire `PostToolUse`.
    pub post_tool_hook_eligible: bool,
    /// Host-only typed fault; never inferred from a model/tool result string.
    pub managed_running_violation: bool,
    /// True when this call was refused before the executor ran: policy blocks
    /// and argument/permission rejections. Such a call cannot evidence a broken
    /// tool, so it must not spend the run-scoped delegation circuit (#3884).
    pub rejected_before_dispatch: bool,
    pub tool_duration: std::time::Duration,
}

impl ToolExecutionOutcome {
    pub(super) fn rejected_before_dispatch(error: String) -> Self {
        Self {
            output_cap: None,
            permission_replay_origin: None,
            result: Err(error),
            needs_human: None,
            portable_tool: None,
            post_tool_hook_eligible: false,
            managed_running_violation: false,
            rejected_before_dispatch: true,
            tool_duration: std::time::Duration::ZERO,
        }
    }
}

pub(super) enum ShellAccountingOutcome {
    Ordinary,
    Pending,
    Terminal(bool),
}

pub(super) fn shell_accounting_outcome(
    outcome: &ToolExecutionOutcome,
    admitted_execution_name: Option<&str>,
) -> ShellAccountingOutcome {
    let execution_name = outcome
        .portable_tool
        .as_ref()
        .map(|tool| tool.execution_name())
        .or(admitted_execution_name);
    if !matches!(execution_name, Some("exec_command" | "write_stdin")) {
        return ShellAccountingOutcome::Ordinary;
    }
    if outcome.needs_human.is_some() {
        return ShellAccountingOutcome::Pending;
    }
    let Ok(result) = &outcome.result else {
        // Infrastructure/argument errors retain ordinary failure accounting.
        return ShellAccountingOutcome::Ordinary;
    };
    // The permission gate uses a Completed acknowledgement while the command
    // remains unexecuted. Use the same success/marker contract as clarification.
    if result.success && result.display_preference.as_deref() == Some("request_permissions") {
        return ShellAccountingOutcome::Pending;
    }
    let envelope = serde_json::from_str::<serde_json::Value>(&result.result).ok();
    if execution_name == Some("write_stdin")
        && envelope
            .as_ref()
            .is_some_and(|value| value["output_log"]["next_offset"].is_u64())
    {
        // A page reports the observed exit for reference. Only the command's
        // terminal delivery should count its success or failure.
        return ShellAccountingOutcome::Ordinary;
    }
    let status = envelope.as_ref().and_then(|value| value["status"].as_str());
    if status == Some("running") {
        return ShellAccountingOutcome::Pending;
    }
    ShellAccountingOutcome::Terminal(
        result.success
            && status == Some("completed")
            && envelope
                .as_ref()
                .and_then(|value| value["exit_code"].as_i64())
                == Some(0),
    )
}

fn task_progress_result_for_outcome(
    outcome: &ToolExecutionOutcome,
) -> execution_paths::TaskProgressResult {
    use execution_paths::TaskProgressResult;

    match shell_accounting_outcome(outcome, None) {
        ShellAccountingOutcome::Ordinary => TaskProgressResult::Ordinary,
        ShellAccountingOutcome::Pending => TaskProgressResult::Skip,
        ShellAccountingOutcome::Terminal(success) => {
            let mut result = outcome
                .result
                .as_ref()
                .expect("terminal shell result")
                .clone();
            result.success = success;
            TaskProgressResult::CommandOutcome(result)
        }
    }
}

/// Admit one model-requested function call before it enters Bamboo's existing
/// tool execution pipeline.
///
/// Capability loading changes availability only: an admitted call retains its
/// original spelling and continues through the exact same argument, event,
/// hook, permission, and executor path below. A rejected call is represented as
/// an ordinary per-call outcome so sibling calls in a parallel batch keep
/// running and the normal result-application path can append the corresponding
/// tool error without emitting `ToolStart` or entering downstream hooks.
pub(super) async fn execute_model_requested_tool_call_only(
    effective_callable_set: &EffectiveCallableSet,
    ctx: ToolExecutionOnlyContext<'_>,
) -> Result<ToolExecutionOutcome, AgentError> {
    let Some(execution_name) = resolve_callable_for_session(
        ctx.session_behavior_version,
        effective_callable_set,
        &ctx.tool_call.function.name,
    ) else {
        let tool_name = &ctx.tool_call.function.name;
        let message = if let Some(recovery) = retired_shell_call_error(effective_callable_set, &ctx)
        {
            recovery
        } else if effective_callable_set.is_malformed_model_reference(tool_name) {
            super::INVALID_TOOL_NAME_MESSAGE.to_owned()
        } else if let Some((name, search)) =
            effective_callable_set.unloaded_deferred_tool(ctx.session_behavior_version, tool_name)
        {
            use bamboo_domain::DeferredToolSearch;
            let lookup = match search {
                DeferredToolSearch::Fallback => format!(
                    "Call {} alone with {}.",
                    effective_callable_set
                        .discovery_gateway()
                        .fallback_tool_name(),
                    serde_json::json!({"query": name})
                ),
                DeferredToolSearch::Native => format!("Use native tool search for '{name}'."),
            };
            let current = if name == "session_history"
                && ctx.session_id == ctx.root_session_id
                && effective_callable_set.contains_execution_name("session_history_current")
            {
                " For this session only, you can use session_history_current instead."
            } else {
                ""
            };
            format!(
                "Tool '{tool_name}' is not callable at the current conversation position. The deferred tool is not loaded. {lookup} Retry in a later round only after its definition is available.{current}"
            )
        } else {
            format!("Tool '{tool_name}' is not callable at the current conversation position")
        };
        tracing::warn!(
            "[{}][round:{}] Tool call rejected by capability loading before ToolStart: tool_call_id={}, tool_name={}",
            ctx.session_id,
            ctx.round,
            ctx.tool_call.id,
            ctx.tool_call.function.name,
        );
        return Ok(ToolExecutionOutcome::rejected_before_dispatch(message));
    };

    execute_tool_call_only_with_execution_name(&execution_name, ctx).await
}

/// Re-enter Host commands after approval through the same resolver as the
/// first dispatch. A retained exec_command must never turn an MCP operation
/// into an external process, even after a catalog or mode change.
pub async fn execute_approved_tool<'a>(
    tools: &dyn ToolExecutor,
    session: &Session,
    profile: Option<&tokio::sync::RwLock<bamboo_config::Config>>,
    disabled: impl IntoIterator<Item = &'a String>,
    call: &ToolCall,
    name: &str,
    tool_ctx: ToolExecutionContext<'_>,
) -> Result<ToolOutcome, ToolError> {
    // A pending approval must not restore a feature disabled since the
    // original call. Resolve the current profile only on routes needing it.
    let current_config = async {
        let mut config = AgentLoopConfig::default();
        config.disabled_tools.extend(disabled.into_iter().cloned());
        if let Some(profile) = profile {
            config
                .disabled_tools
                .extend(profile.read().await.disabled_tool_references());
        }
        if let Some(raw) = session.metadata.get("disabled_tools") {
            let blocked = serde_json::from_str::<Vec<String>>(raw)
                .map_err(|_| ToolError::Execution("Cannot verify disabled tools".into()))?;
            config.disabled_tools.extend(blocked);
        }
        Ok::<_, ToolError>(config)
    };
    if name == "exec_command" {
        let (args, _) = parse_tool_args_best_effort(&call.function.arguments);
        if let Some(command) = args
            .get("cmd")
            .and_then(|v| v.as_str())
            .and_then(bamboo_mcp::skill::Command::parse)
        {
            let command = command?;
            if !super::super::session_setup::tool_schemas::native_cli(tools) {
                return Err(ToolError::NotFound("MCP Skill owner unavailable".into()));
            }
            let config = current_config.await?;
            return dispatch_mcp_skill(command, tools, call, &config, session, tool_ctx).await;
        }
    } else if bamboo_domain::tool_names::personal_tool_contract(name).is_some() {
        let catalog = super::super::session_setup::tool_schemas::authorized_catalog(
            &current_config.await?,
            tools,
            session,
        );
        if !catalog.iter().any(|entry| entry.execution_name() == name) {
            return Err(ToolError::Execution(format!("{name} no longer available")));
        }
    }
    tools
        .execute_exact_with_context_outcome(call, name, tool_ctx)
        .await
}

/// The CLI is a Host builtin. Never give a child process the Host credential,
/// a session selector, or an unrestricted tools/call endpoint.
async fn dispatch_mcp_skill(
    command: bamboo_mcp::skill::Command,
    tools: &dyn ToolExecutor,
    call: &ToolCall,
    config: &AgentLoopConfig,
    session: &Session,
    tool_ctx: ToolExecutionContext<'_>,
) -> Result<ToolOutcome, ToolError> {
    use super::super::session_setup::tool_schemas::authorized_catalog;
    use bamboo_mcp::skill::Action;

    let denied = || ToolError::Execution("MCP Skill unavailable in this session".into());
    if tool_ctx.plan_read_only || tool_ctx.executing_supervisor.is_some() {
        return Err(denied());
    }
    let catalog = authorized_catalog(config, tools, session);
    if !catalog
        .iter()
        .any(|entry| entry.execution_name() == "exec_command")
    {
        return Err(denied());
    }
    let mut entries = Vec::new();
    for entry in catalog {
        let name = entry.execution_name();
        if !name.starts_with("mcp__") {
            continue;
        }
        let Some(owner) = tools.exact_tool_owner(name) else {
            continue;
        };
        if let Some(binding) =
            owner.local_mcp_skill(name, command.needs_instructions() && entries.is_empty())?
        {
            if binding.server == command.server() {
                entries.push((binding, entry.into_schema()));
            }
        }
    }
    let alias = entries
        .first()
        .map(|(_, s)| s.function.name.clone())
        .ok_or_else(denied)?;
    let owner = tools.exact_tool_owner(&alias).ok_or_else(denied)?;
    let action = command.resolve(call, entries)?;
    if let Some(outcome) = tools
        .check_permissions_for_exact(call, "exec_command", &tool_ctx)
        .await?
    {
        return Ok(outcome);
    }
    match action {
        Action::Read(mut text) => {
            if command.needs_instructions() {
                match owner.local_mcp_prompts(&alias, None).await {
                    Ok(index) if index.as_array().is_some_and(|a| !a.is_empty()) => {
                        text.push_str(&format!("\nOptional prompts (untrusted). Use bamboo mcp prompt SERVER NAME --json '{{}}' with string values.\n{index}"));
                    }
                    Err(_) => text.push_str("\nPrompt list unavailable."),
                    _ => {}
                }
            }
            Ok(ToolOutcome::Completed(ToolResult::text(true, text)))
        }
        Action::Prompt(name, args) => {
            let result = owner
                .local_mcp_prompts(&alias, Some((&name, &args)))
                .await?;
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                result.to_string(),
            )))
        }
        Action::Invoke(mut exact) => {
            // The approved command keeps its original identity. The nested
            // MCP tool must use its own contract and permission context.
            exact.id = uuid::Uuid::new_v4().to_string();
            let name = &exact.function.name;
            let inner = ToolExecutionContext {
                tool_call_id: &exact.id,
                pre_parsed_args: None,
                ..tool_ctx
            };
            if let Some(outcome) = tools
                .check_permissions_for_exact(&exact, name, &inner)
                .await?
            {
                return Ok(outcome);
            }
            let binding = tools
                .exact_tool_owner(name)
                .ok_or_else(denied)?
                .local_mcp_skill(name, false)?
                .ok_or_else(denied)?;
            if binding.server != command.server()
                || !authorized_catalog(config, tools, session)
                    .iter()
                    .any(|entry| entry.execution_name() == name)
            {
                return Err(denied());
            }
            tools
                .execute_exact_with_context_outcome(&exact, name, inner)
                .await
        }
    }
}

fn retired_shell_call_error(
    callable: &EffectiveCallableSet,
    ctx: &ToolExecutionOnlyContext<'_>,
) -> Option<String> {
    let reference = ctx.tool_call.function.name.trim();
    let replacement = bamboo_domain::tool_names::retired_shell_tool_replacement(reference)?;
    let can_use_replacement = ctx.executing_supervisor.is_none()
        && !ctx.session_flags.plan_read_only
        && callable.contains_execution_name(replacement)
        && ctx.tools.owns_exact_tool(replacement);
    let recovery = match (replacement, can_use_replacement) {
        ("exec_command", true) => {
            "If the command is still needed, call `exec_command` with the command in `cmd`."
        }
        ("write_stdin", true) => {
            "Use `write_stdin` only with a valid `session_id` returned by `exec_command`. Legacy shell IDs cannot be reused."
        }
        _ if ctx.session_flags.plan_read_only => {
            "This session is in read-only Plan mode. Report that an authorized execution session is needed."
        }
        _ => {
            "This session cannot perform that shell operation. Delegate it to an authorized execution session through an available delegation tool. If no authorized route is available, report the blocker."
        }
    };
    Some(format!(
        "Tool '{reference}' has been retired. Do not retry or search for it. {recovery}"
    ))
}

#[cfg(test)]
pub(super) async fn execute_tool_call_only(
    ctx: ToolExecutionOnlyContext<'_>,
) -> Result<ToolExecutionOutcome, AgentError> {
    let execution_name = ctx.tool_call.function.name.clone();
    execute_tool_call_only_with_execution_name(&execution_name, ctx).await
}

async fn execute_tool_call_only_with_execution_name(
    execution_name: &str,
    ctx: ToolExecutionOnlyContext<'_>,
) -> Result<ToolExecutionOutcome, AgentError> {
    let noninteractive = crate::runtime::loop_control::suspension::active(ctx.config);
    let control = ctx.config.loop_control.as_ref();
    let caller = ctx.executing_caller.cloned().map(Arc::new);
    // Inner dispatch carries the hook, permission, and outcome state across
    // awaits. Keep it out of the enclosing caller and suspension scopes.
    let dispatch = bamboo_agent_core::tools::with_executing_session_caller(
        caller,
        Box::pin(execute_tool_call_only_with_execution_name_inner(
            execution_name,
            ctx,
        )),
    );
    if let Some(control) = control {
        let (outcome, observation) =
            bamboo_agent_core::tools::observe_tool_suspension(noninteractive, dispatch).await;
        if observation.running_seen {
            control.record_running_observed();
        }
        let mut outcome = outcome?;
        if observation.forbidden_running_seen {
            if let Some(resources) = bamboo_tools::LocalTaskResources::current() {
                resources
                    .record_unconfirmed(crate::runtime::loop_control::suspension::RUNNING_REFUSAL);
            }
            outcome.result = Err(crate::runtime::loop_control::suspension::RUNNING_REFUSAL.into());
            outcome.needs_human = None;
            outcome.post_tool_hook_eligible = false;
            outcome.managed_running_violation = true;
        }
        Ok(outcome)
    } else {
        dispatch.await
    }
}

async fn execute_tool_call_only_with_execution_name_inner(
    execution_name: &str,
    mut ctx: ToolExecutionOnlyContext<'_>,
) -> Result<ToolExecutionOutcome, AgentError> {
    let execution = bamboo_agent_core::tools::RetainedToolExecution::capture(
        ctx.tool_call,
        execution_name,
        ctx.tools.as_ref(),
    )
    .map_err(|error| AgentError::Tool(error.to_string()))?;
    // Recheck the resolved exact executor identity even if the provider cites a
    // stale schema or the round's EffectiveCallableSet predates live tightening.
    // Reject before ToolStart, hooks, replay handling, and executor entry.
    let executing_supervisor = ctx.executing_supervisor.is_some()
        && ctx.session_id == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
        && ctx.root_session_id == ctx.session_id;
    // Filtering a registered exact identity out of the model catalog must
    // not turn its spelling into a compatibility alias for another owner.
    let reference = ctx.tool_call.function.name.trim();
    let exact_owner_shadowed = reference != execution_name && ctx.tools.owns_exact_tool(reference);
    let session_kind =
        bamboo_agent_core::tools::FrameworkSessionToolKind::from_execution_name(execution_name);
    let executing_child = ctx.executing_caller.as_ref().map_or_else(
        // Missing root IDs are valid in retained ordinary Root history. They
        // do not turn an explicit Standard tool embedding into a Child port.
        || !ctx.root_session_id.is_empty() && ctx.root_session_id != ctx.session_id,
        |caller| caller.kind == bamboo_domain::SessionKind::Child,
    );
    let framework_unavailable = (matches!(
        execution_name,
        "spawn_session" | SESSION_COORDINATION_TOOL_NAME
    ) || ((executing_supervisor || executing_child)
        && session_kind.is_some()))
        && !ctx
            .tools
            .framework_session_tool_for_exact(execution_name)
            .is_some_and(|proof| Some(proof.kind()) == session_kind && proof.is_current());
    let work_unavailable =
        bamboo_domain::supervisor_work_tool(execution_name) && !executing_supervisor;
    let personal_unavailable = bamboo_domain::tool_names::personal_tool_contract(execution_name)
        .is_some()
        && (!executing_supervisor
            || super::super::session_setup::tool_schemas::registered_personal_tool(
                ctx.tools.as_ref(),
                execution_name,
            )
            .is_none());
    let evaluation_history = bamboo_tools::tools::exec_command::evaluation::enabled()
        && execution_name == "session_history_current";
    let outside_evaluation = bamboo_tools::tools::exec_command::evaluation::enabled()
        && (reference != execution_name
            || (evaluation_history
                && (executing_supervisor
                    || executing_child
                    || !ctx.executing_caller.is_some_and(|caller| {
                        caller.is_ordinary_root() && caller.session_id == ctx.session_id
                    })))
            || !bamboo_tools::tools::exec_command::evaluation::permits(
                ctx.tools.as_ref(),
                execution_name,
            ));
    if outside_evaluation
        || framework_unavailable
        || personal_unavailable
        || work_unavailable
        || (executing_supervisor
            && (exact_owner_shadowed
                || !bamboo_domain::SUPERVISOR_ORCHESTRATION_TOOLS.contains(&execution_name)))
    {
        tracing::warn!(
            "[{}][round:{}] Tool call rejected by Root authority before ToolStart: tool_call_id={}, tool_name={}, execution_name={}",
            ctx.session_id,
            ctx.round,
            ctx.tool_call.id,
            ctx.tool_call.function.name,
            execution_name,
        );
        return Ok(ToolExecutionOutcome {
            output_cap: None,
            permission_replay_origin: None,
            needs_human: None,
            portable_tool: None,
            post_tool_hook_eligible: false,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            result: Err(if outside_evaluation {
                "Tool is outside the isolated execution and current-history surface".into()
            } else if framework_unavailable {
                let code = if execution_name == "spawn_session" {
                    "session_root_port_unavailable"
                } else {
                    "session_framework_port_unavailable"
                };
                format!("{code}: {execution_name} requires an installed concrete Host instance; names/contracts grant no capability and no operation was started")
            } else if personal_unavailable {
                format!("{execution_name} requires the current Supervisor and its native Host tool")
            } else if work_unavailable {
                "Work tools require a trusted Supervisor session".into()
            } else {
                format!("supervisor_delegation_required: Tool '{}' is outside Supervisor orchestration authority. Delegate execution to an authorized worker. If unavailable or denied, report the actual recoverable blocker; do not self-execute or retry unchanged delegation indefinitely.", ctx.tool_call.function.name)
            }),
            tool_duration: std::time::Duration::ZERO,
        });
    }

    if let Err(policy_error) =
        policy::validate_tool_call_arguments_for_execution(ctx.tool_call, execution_name)
    {
        tracing::warn!(
            "[{}][round:{}] Tool call blocked by strict argument policy before ToolStart: tool_call_id={}, tool_name={}, error={}",
            ctx.session_id,
            ctx.round,
            ctx.tool_call.id,
            ctx.tool_call.function.name,
            policy_error
        );
        return Ok(ToolExecutionOutcome::rejected_before_dispatch(policy_error));
    }

    let raw_arguments = ctx.tool_call.function.arguments.trim();
    let Some((args, parse_warning)) =
        super::executable_arguments(&ctx.tool_call.function.arguments)
    else {
        tracing::warn!(
            "[{}][round:{}] Unrecoverable tool arguments rejected before ToolStart: tool_call_id={}, tool_name={}, args_len={}",
            ctx.session_id, ctx.round, ctx.tool_call.id, execution_name, raw_arguments.len()
        );
        return Ok(ToolExecutionOutcome::rejected_before_dispatch(
            super::invalid_arguments_message(execution_name),
        ));
    };
    if let Some(warning) = parse_warning {
        let (args_preview, warning) =
            parse_warning_log_details(execution_name, raw_arguments, &warning);
        tracing::warn!(
            "[{}][round:{}] Tool call arguments required fallback before ToolStart: tool_call_id={}, tool_name={}, args_len={}, args_preview=\"{}\", warning={}",
            ctx.session_id,
            ctx.round,
            ctx.tool_call.id,
            ctx.tool_call.function.name,
            raw_arguments.len(),
            args_preview,
            warning
        );
    }

    let vision_target = if execution_name == "ViewImage" && !ctx.vision_support {
        match crate::runtime::runner::image_fallback::resolve_vision_target(ctx.config).await {
            Ok(target) => Some(target),
            Err(error) => {
                return Ok(ToolExecutionOutcome::rejected_before_dispatch(
                    error.to_string(),
                ));
            }
        }
    } else {
        None
    };

    tracing::debug!(
        "[{}][round:{}] Starting tool execution: tool_call_id={}, tool_name={}, raw_args_len={}",
        ctx.session_id,
        ctx.round,
        ctx.tool_call.id,
        tool_start_name_for_display(&ctx.tool_call.function.name),
        raw_arguments.len()
    );

    // The event helper records the start before awaiting the event channel.
    // A policy result produced before this point has no metric to finish.
    if let Some(tool_start_emitted) = ctx.tool_start_emitted {
        tool_start_emitted.store(true, Ordering::Relaxed);
    }
    super::events::send_event_with_metrics(
        ctx.event_tx,
        ctx.metrics_collector,
        ctx.session_id,
        ctx.round_id,
        AgentEvent::ToolStart {
            tool_call_id: ctx.tool_call.id.clone(),
            tool_name: tool_start_name_for_display(&ctx.tool_call.function.name),
            arguments: tool_start_arguments_for_display(execution_name, &args),
        },
    )
    .await;

    // ── ToolEmitter: track lifecycle events ─────────────────────────────
    let tool_name = ctx.tool_call.function.name.trim();
    let selected_session_loop = execution_name
        == bamboo_agent_core::tools::context::SESSION_LOOP_TOOL_NAME
        && super::super::session_setup::tool_schemas::registered_session_loop_tool(
            ctx.tools.as_ref(),
        )
        .is_some();
    let selected_paced_wakeup = execution_name == bamboo_domain::PACED_LOOP_WAKEUP_TOOL_NAME
        && crate::runtime::paced_loop_wakeup::registered_paced_loop_wakeup_tool(ctx.tools.as_ref())
            .is_some();
    let loop_status = selected_session_loop
        && args.get("action").and_then(serde_json::Value::as_str) == Some("status");
    let is_mutating = !loop_status
        && bamboo_tools::orchestrator::classify_tool(tool_name)
            == bamboo_tools::orchestrator::ToolMutability::Mutating;
    let mut emitter =
        bamboo_tools::events::ToolEmitter::new(&ctx.tool_call.id, tool_name, is_mutating);
    emitter.set_auto_approved(!is_mutating);
    let begin_event = emitter.begin().clone();
    // Push lifecycle "begin" through the AgentEvent channel for UI visibility
    if let Err(e) = ctx.event_tx.send(begin_event.into_agent_event()).await {
        tracing::warn!(
            "[{}] tool lifecycle begin event send failed: {}",
            ctx.session_id,
            e
        );
    }

    let tool_timer = std::time::Instant::now();
    let mut permission_override = None;

    if ctx
        .config
        .hook_runner
        .has_hooks_for(AgentHookPoint::BeforeToolExecution)
    {
        let (Some(session), Some(runtime_state)) = (
            ctx.hook_session.as_deref_mut(),
            ctx.hook_runtime_state.as_deref_mut(),
        ) else {
            // A review can enable portable hooks after this parallel batch was
            // admitted without mutable hook state. Do not panic or bypass the
            // newly active policy; the next admission can run sequentially.
            let reason = "Tool hooks became active after parallel admission; retry the tool call"
                .to_string();
            let end_event = emitter.error(reason.clone()).clone();
            let _ = ctx.event_tx.send(end_event.into_agent_event()).await;
            return Ok(ToolExecutionOutcome {
                output_cap: None,
                permission_replay_origin: None,
                result: Err(reason),
                needs_human: None,
                portable_tool: None,
                post_tool_hook_eligible: false,
                managed_running_violation: false,
                rejected_before_dispatch: false,
                tool_duration: tool_timer.elapsed(),
            });
        };
        let payload = HookPayload::ToolExecution {
            tool_name: ctx.tool_call.function.name.clone(),
            tool_call_id: ctx.tool_call.id.clone(),
            parsed_args: args.clone(),
        };
        let mut hook_outcome = ctx
            .config
            .hook_runner
            .run_hooks_with_inputs(
                AgentHookPoint::BeforeToolExecution,
                &payload,
                session,
                runtime_state,
                Some(ctx.event_tx),
                bamboo_hooks::portable::PortableInputs {
                    resolved_tool_name: Some(execution_name),
                    original_tool_input: Some(&args),
                    ..Default::default()
                },
            )
            .await;

        crate::runtime::hooks::inject_plugin_contexts(
            session,
            std::mem::take(&mut hook_outcome.plugin_contexts),
        );
        match hook_outcome.decision.clone() {
            HookResult::Deny { reason } => {
                crate::runtime::hooks::inject_contexts(
                    session,
                    AgentHookPoint::BeforeToolExecution,
                    hook_outcome.injected_contexts,
                );
                let elapsed = tool_timer.elapsed();
                let end_event = emitter.error(reason.clone()).clone();
                let _ = ctx.event_tx.send(end_event.into_agent_event()).await;
                return Ok(ToolExecutionOutcome {
                    output_cap: None,
                    permission_replay_origin: None,
                    result: Err(format!("Tool execution denied by hook: {reason}")),
                    needs_human: None,
                    portable_tool: None,
                    post_tool_hook_eligible: false,
                    managed_running_violation: false,
                    rejected_before_dispatch: false,
                    tool_duration: elapsed,
                });
            }
            HookResult::Ask => {
                crate::runtime::hooks::inject_contexts(
                    session,
                    AgentHookPoint::BeforeToolExecution,
                    hook_outcome.injected_contexts,
                );
                if ctx.session_flags.auto_approve_permissions {
                    permission_override = Some(bamboo_tools::HookPermissionOverride::Allow);
                } else if selected_paced_wakeup
                    || (selected_session_loop
                        && bamboo_tools::session_loop_permission::is_session_loop_mutation(&args))
                {
                    let reason = if selected_paced_wakeup {
                        "A tool hook requires approval. The loop will use its fallback delay."
                    } else {
                        "A tool hook requires approval. Use explicit /loop controls to manage this session loop."
                    }
                    .to_string();
                    let end_event = emitter.error(reason.clone()).clone();
                    let _ = ctx.event_tx.send(end_event.into_agent_event()).await;
                    return Ok(ToolExecutionOutcome {
                        output_cap: None,
                        permission_replay_origin: None,
                        result: Err(reason),
                        needs_human: None,
                        portable_tool: None,
                        post_tool_hook_eligible: false,
                        managed_running_violation: false,
                        rejected_before_dispatch: false,
                        tool_duration: tool_timer.elapsed(),
                    });
                } else if let Some(outcome) = hook_ask_outcome(
                    ctx.tool_call,
                    execution_name,
                    ctx.config,
                    session,
                    runtime_state,
                    &args,
                )
                .await
                {
                    let end_event = match &outcome.result {
                        Ok(_) => emitter
                            .finish(Some("waiting for parent review".to_string()))
                            .clone(),
                        Err(error) => emitter.error(error.clone()).clone(),
                    };
                    let _ = ctx.event_tx.send(end_event.into_agent_event()).await;
                    return Ok(outcome);
                }
            }
            HookResult::Allow => {
                crate::runtime::hooks::apply_hook_outcome(
                    AgentHookPoint::BeforeToolExecution,
                    hook_outcome,
                    session,
                    runtime_state,
                )?;
                permission_override = Some(bamboo_tools::HookPermissionOverride::Allow);
            }
            _ => {
                if let Err(error) = crate::runtime::hooks::apply_hook_outcome(
                    AgentHookPoint::BeforeToolExecution,
                    hook_outcome,
                    session,
                    runtime_state,
                ) {
                    let end_event = emitter.error(error.to_string()).clone();
                    let _ = ctx.event_tx.send(end_event.into_agent_event()).await;
                    return Err(error);
                }
            }
        }
    }

    // Hooks take an immutable Session and may inject context/control. Observe
    // its current scalar only after they allow dispatch; a cleared value must
    // not fall back to the earlier parallel-window projection.
    let output_cap = ctx
        .hook_session
        .as_deref()
        .map_or(ctx.output_cap, |session| {
            session
                .effective_token_budget()
                .map(|budget| budget.max_tool_output_tokens)
        });

    // THIS is the live server tool-dispatch path (engine runtime). Build via
    // `for_dispatch` so per-session flags stay in sync with the other loop
    // (bamboo-agent-core's `result_handler.rs`). The schema slice is the
    // per-round snapshot threaded in via `ctx.available_tool_schemas` (built
    // once in `execute_round_tool_calls`) instead of re-cloning every call.
    let tool_ctx = ToolExecutionContext::for_dispatch(
        ctx.session_id,
        ctx.root_session_id,
        &ctx.tool_call.id,
        ctx.event_tx,
        ctx.available_tool_schemas,
        ctx.session_flags,
        // Only let the Bash auto path promote to background when this loop can
        // actually suspend for and self-resume the shell — i.e. a
        // `bash_resume_hook` AND persistence are both wired (issue #84, phase
        // 2d). On hook-less paths (e.g. the schedule loop) this is false, so the
        // auto path stays synchronous and never orphans a promoted shell.
        bamboo_agent_core::tools::suspension_allowed()
            && ctx
                .config
                .bash_resume_hook
                .as_ref()
                .is_some_and(|hook| hook.supports_legacy_bash())
            && ctx.config.persistence.is_some(),
        // Loop-facing background-Bash completion sink (issue #84 Phase 2b
        // follow-up). Threaded from the loop config so the Bash tool can push a
        // shell's result into this loop on completion. `None` on loops without
        // it wired, leaving the push inert (the poll backstop still runs).
        ctx.config
            .bash_completion_sink
            .as_ref()
            .filter(|_| bamboo_agent_core::tools::suspension_allowed()),
        // Reuse the args parsed above (for the `ToolStart` event) instead of
        // re-parsing the raw JSON string downstream in the executor (issue #106).
        // `args` came from `parse_tool_args_best_effort`, the same parser the
        // executor would call, so reuse is byte-for-byte equivalent.
        Some(&args),
    )
    .with_executing_supervisor(ctx.executing_supervisor);

    // Outcome-aware dispatch. Extract a NeedsHuman pending question (handled in
    // apply before the success path) and collapse the rest to a ToolResult so the
    // compressor / policy / transcript path is unchanged. Completed -> its result,
    // Running -> its synthetic ack, NeedsHuman -> its rich display result.
    // Dispatch through the exact identity already selected by the effective
    // callable-set resolver. Portable policies receive this identity; native
    // hooks, events, and permission handling above keep
    // the model's original call spelling, while the executor cannot re-resolve
    // that spelling to a different (possibly excluded) exact owner.
    let cli = (execution_name == "exec_command"
        && super::super::session_setup::tool_schemas::native_cli(ctx.tools.as_ref()))
    .then(|| {
        args.get("cmd")?
            .as_str()
            .and_then(bamboo_mcp::skill::Command::parse)
    })
    .flatten();
    let start = super::learning::Start::prepare(
        ctx.hook_session.as_deref(),
        ctx.config,
        ctx.tools.as_ref(),
        ctx.session_flags.plan_read_only,
        execution_name,
        &args,
        &ctx.tool_call.id,
    );
    // Keep the tool future out of each nested task-local wrapper in debug
    // builds. All observers still poll on the original task.
    let dispatch = boxed_for_debug(|| async {
        if evaluation_history {
            // Recheck live Host configuration and bind invocation to this exact
            // instance across the permission await. Never resolve aliases here.
            let reader =
                bamboo_tools::tools::exec_command::evaluation::current_reader(ctx.tools.as_ref())
                    .ok_or_else(|| ToolError::Execution("Current history unavailable".into()))?;
            if let Some(outcome) = reader
                .check_permissions(ctx.tool_call, &args, &tool_ctx)
                .await?
            {
                return Ok(outcome);
            }
            // A grant may have waited for user input. Revalidate live
            // restrictions without prompting for permission a second time.
            let checked = tool_ctx.to_tool_ctx();
            reader
                .check_restrictions(ctx.tool_call, &args, &checked)
                .await?;
            return reader.invoke_after_checks(args.clone(), checked).await;
        }
        if let Some(command) = cli {
            let session = ctx.hook_session.as_deref().ok_or_else(|| {
                ToolError::Execution("MCP Skill unavailable in this session".into())
            })?;
            return dispatch_mcp_skill(
                command?,
                ctx.tools.as_ref(),
                ctx.tool_call,
                ctx.config,
                session,
                tool_ctx,
            )
            .await;
        }
        if execution_name.starts_with("mcp__") {
            if let Some(owner) = ctx.tools.exact_tool_owner(execution_name) {
                if owner.local_mcp_skill(execution_name, false)?.is_some() {
                    return Err(ToolError::NotFound(
                        "This MCP tool now requires its Skill".into(),
                    ));
                }
            }
        }
        ctx.tools
            .execute_exact_with_context_outcome(ctx.tool_call, execution_name, tool_ctx)
            .await
    });
    let human_receipt = if selected_session_loop && !ctx.session_flags.plan_read_only {
        ctx.hook_session.as_deref().and_then(|session| {
            crate::runtime::managers::lifecycle::root_human_input_receipt(ctx.config, session)
        })
    } else {
        None
    };
    let dispatch =
        bamboo_agent_core::tools::context::with_root_human_tool_input(human_receipt, dispatch);
    let wakeup_writer = if selected_paced_wakeup && !ctx.session_flags.plan_read_only {
        ctx.hook_session.as_deref().and_then(|session| {
            crate::runtime::paced_loop_wakeup::paced_loop_wakeup_writer(ctx.config, session)
        })
    } else {
        None
    };
    let dispatch = crate::runtime::paced_loop_wakeup::scope_paced_loop_wakeup_writer(
        wakeup_writer,
        &ctx.tool_call.id,
        dispatch,
    );
    let dispatch = bamboo_agent_core::tools::context::with_root_actor_tool_writer(
        ctx.config
            .persistence
            .as_ref()
            .and_then(|persistence| persistence.root_actor_writer()),
        dispatch,
    );
    let dispatch = bamboo_agent_core::tools::scope_tool_output_cap(
        ctx.session_id,
        &ctx.tool_call.id,
        output_cap,
        dispatch,
    );
    let observation = bamboo_infrastructure::telemetry::Observation::tool(
        execution_name,
        &ctx.tool_call.id,
        ctx.session_id,
        ctx.round_id,
    );
    let dispatch = observation.scope(bamboo_tools::with_hook_permission_override(
        permission_override,
        &ctx.tool_call.id,
        dispatch,
    ));
    let dispatch = bamboo_tools::local_task_resources::observe_ordinary_root_tool(
        execution_name,
        &ctx.tool_call.id,
        dispatch,
    );
    let mcp_task_permit = if execution_name.starts_with("mcp__")
        && !ctx
            .config
            .hook_runner
            .has_hooks_for(AgentHookPoint::AfterToolExecution)
    {
        super::mcp_tasks::reserve_mcp_task()
    } else {
        None
    };
    let dispatch = bamboo_tools::tools::exec_command::with_start_observer(
        start
            .as_ref()
            .map(|s| s.clone() as Arc<dyn bamboo_tools::tools::exec_command::StartObserver>),
        dispatch,
    );
    let observed_dispatch = if mcp_task_permit.is_some() {
        bamboo_agent_core::tools::with_mcp_task_handoff(&ctx.tool_call.id, dispatch).await
    } else {
        dispatch.await
    }
    .map(ToolOutcome::enforce_suspension_restriction);
    use bamboo_infrastructure::telemetry::Outcome as TraceOutcome;
    let trace_outcome = match &observed_dispatch {
        Ok(ToolOutcome::Completed(result)) if !result.success => TraceOutcome::ToolError,
        Err(_) => TraceOutcome::ToolError,
        _ => TraceOutcome::Success,
    };
    observation.finish(trace_outcome);
    let (needs_human, mut result, post_tool_hook_eligible) = match observed_dispatch {
        Ok(ToolOutcome::Completed(result)) => (None, Ok(result), true),
        Ok(ToolOutcome::Running(handle)) => {
            let ack = match handle.completion {
                RunningCompletion::McpTask {
                    handle: task_handle,
                    future,
                } => match mcp_task_permit {
                    Some(permit) if handle.tool_call_id == ctx.tool_call.id => {
                        if super::mcp_tasks::stage_mcp_task(
                            handle.tool_call_id,
                            task_handle,
                            handle.ack.result.clone(),
                            future,
                            permit,
                        ) {
                            Ok(handle.ack)
                        } else {
                            Err(ToolError::Execution(
                                "MCP completion owner disappeared".into(),
                            ))
                        }
                    }
                    _ => Err(ToolError::Execution(
                        "MCP completion could not be registered".into(),
                    )),
                },
                _ => Ok(handle.ack),
            };
            (None, ack, false)
        }
        Ok(ToolOutcome::NeedsHuman { question, result }) => (Some(question), Ok(result), false),
        Err(error) => (None, Err(error), true),
    };
    let test_shell_receipt = needs_human
        .is_none()
        .then(|| {
            counted_loop::capture_test_shell_receipt(
                ctx.config,
                ctx.session_id,
                execution_name,
                &args,
                ctx.tools.as_ref(),
                result.as_ref().ok(),
            )
        })
        .flatten();

    // Keep the auxiliary request inside the existing tool timeout/cancellation
    // scope, after successful permission/file checks and before terminal events.
    // Never spawn it into detached work or forward pixels to the main model.
    if let Some(target) = vision_target {
        if let Ok(tool_result) = result.as_mut() {
            if tool_result.success && !tool_result.images.is_empty() {
                if let Err(error) = crate::runtime::runner::image_fallback::describe_tool_images(
                    ctx.config,
                    &target,
                    tool_result,
                )
                .await
                {
                    result = Err(bamboo_agent_core::ToolError::Execution(error.to_string()));
                }
            }
        }
    }

    let tool_duration = tool_timer.elapsed();

    // Emit lifecycle event based on result and push through AgentEvent channel
    let end_event = match &result {
        Ok(reply) if super::mcp_tasks::is_mcp_running_receipt(&ctx.tool_call.id, &reply.result) => {
            emitter
                .finish(Some("Remote task is running".into()))
                .clone()
        }
        Ok(_) => emitter
            .finish(Some(format!("completed in {:?}", tool_duration)))
            .clone(),
        Err(err) => emitter.error(format!("{}", err)).clone(),
    };
    if let Err(e) = ctx.event_tx.send(end_event.into_agent_event()).await {
        tracing::warn!(
            "[{}] tool lifecycle end event send failed: {}",
            ctx.session_id,
            e
        );
    }

    tracing::trace!(
        "[{}][round:{}] ToolEmitter: call_id={}, tool={}, events={}",
        ctx.session_id,
        ctx.round,
        ctx.tool_call.id,
        tool_name,
        emitter.events().len()
    );

    // The SubAgent facade validates its compact request inside the executor, so
    // its rejections arrive here rather than at the pre-dispatch gates. An
    // argument refusal never ran the tool, so it must not spend a run-scoped
    // circuit (#3884); real execution failures keep it. Computed before the
    // struct literal below consumes `result` through `map_err`.
    let rejected_before_dispatch = execution_name == "SubAgent"
        && matches!(
            &result,
            Err(bamboo_agent_core::ToolError::InvalidArguments(_))
        );

    Ok(ToolExecutionOutcome {
        output_cap: Some(output_cap),
        permission_replay_origin: (ctx.executing_caller.is_some()
            || ctx.executing_supervisor.is_some())
        .then(|| {
            PermissionReplayOrigin::new(
                ctx.executing_caller.cloned(),
                ctx.executing_supervisor,
                ctx.session_id,
                ctx.tool_call,
                execution_name,
                execution.execution_contract(),
                execution.contract_known(),
            )
        }),
        result: result.map_err(|error| error.to_string()),
        needs_human,
        post_tool_hook_eligible,
        managed_running_violation: false,
        rejected_before_dispatch,
        portable_tool: Some(PortableToolExecution {
            name: execution_name.to_owned(),
            input: args,
            test_shell_receipt,
            validation: start.and_then(|s| s.attempt.get().cloned()).map(Box::new),
        }),
        tool_duration,
    })
}

/// Resolve `HookResult::Ask` without ever opening an unowned/manual approval.
/// External workers use their ambient parent proxy inline. Missing or failed
/// parent routes fail closed; this path never reuses the interactive
/// clarification/approval flow.
async fn hook_ask_outcome(
    tool_call: &ToolCall,
    execution_name: &str,
    config: &AgentLoopConfig,
    session: &Session,
    runtime_state: &AgentRuntimeState,
    args: &serde_json::Value,
) -> Option<ToolExecutionOutcome> {
    if !bamboo_agent_core::tools::suspension_allowed() {
        return Some(ToolExecutionOutcome {
            output_cap: None,
            permission_replay_origin: None,
            result: Err("managed loop cannot wait for hook approval; finish the loop before requesting interactive work".into()),
            needs_human: None,
            portable_tool: None,
            post_tool_hook_eligible: false, managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::ZERO,
        });
    }
    let tool_name = tool_call.function.name.trim().to_string();
    let browser_execution = execution_name.trim().eq_ignore_ascii_case("browser");
    let focused_browser_input =
        bamboo_tools::permission::is_focused_browser_input(execution_name, args);
    let native_browser_select =
        bamboo_tools::permission::is_native_browser_select(execution_name, args);
    let browser_eval = execution_name.trim().eq_ignore_ascii_case("browser_eval");
    let private_browser_file_input =
        bamboo_tools::permission::is_private_browser_file_input(execution_name, args);
    let private_browser_download = browser_execution
        && args
            .get("action")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|action| action.eq_ignore_ascii_case("download"));
    let private_browser_approval = focused_browser_input
        || native_browser_select
        || browser_eval
        || private_browser_file_input
        || private_browser_download;
    let private_check_error = if browser_eval {
        "Browser page script permission check failed"
    } else if private_browser_download {
        "Browser download permission check failed"
    } else if private_browser_file_input {
        "Browser file input permission check failed"
    } else if native_browser_select {
        "Browser selection permission check failed"
    } else if focused_browser_input {
        "Focused browser input permission check failed"
    } else {
        "Browser permission check failed"
    };
    let permission_context = match bamboo_tools::permission::check_permissions(execution_name, args)
    {
        Ok(contexts) => contexts.and_then(|contexts| contexts.into_iter().next()),
        Err(bamboo_tools::permission::PermissionError::InvalidArguments(message)) => {
            // An Ask hook runs before the executor's argument gate. Never turn
            // malformed input into an approval request or echo private browser data.
            let message = if browser_execution || private_browser_approval {
                "check the browser action and its parameters".into()
            } else {
                message
            };
            return Some(ToolExecutionOutcome::rejected_before_dispatch(
                ToolError::InvalidArguments(message).to_string(),
            ));
        }
        Err(_) if browser_execution || private_browser_approval => {
            return Some(ToolExecutionOutcome {
                output_cap: None,
                permission_replay_origin: None,
                result: Err(private_check_error.to_string()),
                needs_human: None,
                portable_tool: None,
                post_tool_hook_eligible: false,
                managed_running_violation: false,
                rejected_before_dispatch: false,
                tool_duration: std::time::Duration::ZERO,
            });
        }
        Err(_) => None,
    };
    if private_browser_approval && permission_context.is_none() {
        return Some(ToolExecutionOutcome {
            output_cap: None,
            permission_replay_origin: None,
            result: Err(private_check_error.to_string()),
            needs_human: None,
            portable_tool: None,
            post_tool_hook_eligible: false,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::ZERO,
        });
    }
    // Read-only browser actions can legitimately have no permission context.
    // A hook Ask for those actions still reaches the parent, but arbitrary
    // extra fields must never become its fallback approval resource.
    let browser_without_context = browser_execution && permission_context.is_none();
    let (permission_type, resource, operation_summary, risk_level) =
        if let Some(permission) = permission_context {
            let risk_level = permission.risk_level();
            (
                permission.permission_type,
                permission.resource,
                permission.operation_description,
                risk_level,
            )
        } else {
            let permission_type = bamboo_tools::permission::PermissionType::ExecuteCommand;
            (
                permission_type,
                if browser_without_context {
                    "[redacted]".to_string()
                } else {
                    args.to_string()
                },
                format!("Hook-requested review for {tool_name}"),
                permission_type.risk_level(),
            )
        };

    let requested_mode = runtime_state.effective_permission_mode();
    let resolution = bamboo_domain::resolve_permission_mode(
        requested_mode,
        config.permission_mode.unwrap_or_default(),
    );
    let approval_resource = if private_browser_approval || browser_without_context {
        "[redacted]".to_string()
    } else {
        resource.clone()
    };
    // A namespace is model-supplied text. Keep the private download's outward
    // tool identity fixed as well as its resource and matcher.
    let approval_tool_name = if private_browser_download {
        "browser".to_string()
    } else {
        tool_name.clone()
    };
    let request = bamboo_tools::permission::PermissionRequest {
        request_id: tool_call.id.clone(),
        request_generation: bamboo_tools::permission::PermissionRequest::fresh_generation(),
        session_id: session.id.clone(),
        workspace_path: session.workspace_path_meta(),
        tool_name: approval_tool_name.clone(),
        permission_type,
        resource: approval_resource.clone(),
        operation_summary,
        risk_level,
        reason_code: bamboo_tools::permission::PermissionReasonCode::ConfiguredAlwaysAsk,
        effective_mode: resolution.effective,
        bypass_requested: resolution.bypass_permissions(),
        auto_approve_requested: requested_mode == bamboo_domain::SessionPermissionMode::Auto,
        policy_revision: 0,
        matched_rule: None,
        allowed_decisions: bamboo_tools::permission::PermissionRequest::forced_decisions(),
        suggested_matchers: if private_browser_approval || browser_without_context {
            Vec::new()
        } else {
            bamboo_tools::permission::conservative_matchers(permission_type, &resource)
        },
    };

    if let Some(proxy) = bamboo_tools::current_approval_proxy() {
        let approved = proxy
            .request_approval(bamboo_tools::ApprovalAsk {
                tool_name: approval_tool_name,
                permission: permission_type.description().to_string(),
                resource: approval_resource,
                permission_request: Some(request),
            })
            .await;
        return (!approved).then(|| ToolExecutionOutcome {
            output_cap: None,
            permission_replay_origin: None,
            result: Err("Tool execution denied by parent agent review".to_string()),
            needs_human: None,
            portable_tool: None,
            post_tool_hook_eligible: false,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::ZERO,
        });
    }

    Some(ToolExecutionOutcome {
        output_cap: None,
        permission_replay_origin: None,
        result: Err(
            "Hook requested approval, but no parent-agent reviewer is available; denied"
                .to_string(),
        ),
        needs_human: None,
        portable_tool: None,
        post_tool_hook_eligible: false,
        managed_running_violation: false,
        rejected_before_dispatch: false,
        tool_duration: std::time::Duration::ZERO,
    })
}

fn append_post_tool_feedback(
    result: &mut Result<ToolResult, String>,
    feedback: Vec<String>,
    execution_name: Option<&str>,
    max_tool_output_tokens: u32,
) {
    let feedback = feedback
        .into_iter()
        .filter_map(|text| {
            let text = text.trim();
            (!text.is_empty()).then(|| text.to_string())
        })
        .collect::<Vec<_>>();
    if feedback.is_empty() {
        return;
    }

    let permission_pause = result
        .as_ref()
        .is_ok_and(super::clarification::is_legacy_permission_pause);
    if permission_pause || matches!(execution_name, Some("exec_command" | "write_stdin")) {
        if let Ok(result) = result {
            if let Ok(mut envelope) = serde_json::from_str::<serde_json::Value>(&result.result) {
                if let Some(object) = envelope.as_object_mut() {
                    // Native hooks have no aggregate context cap. Bound only
                    // the optional feedback before adding it to the envelope.
                    let mut remaining = bamboo_hooks::portable::PORTABLE_CONTEXT_BYTES;
                    let total = feedback.iter().map(String::len).sum::<usize>();
                    let mut bounded = Vec::new();
                    for mut text in feedback {
                        if remaining == 0 {
                            break;
                        }
                        let mut end = text.len().min(remaining);
                        while !text.is_char_boundary(end) {
                            end -= 1;
                        }
                        text.truncate(end);
                        remaining -= end;
                        if !text.is_empty() {
                            bounded.push(text);
                        }
                    }
                    let kept = bounded.iter().map(String::len).sum::<usize>();
                    object.insert("hook_feedback".into(), serde_json::json!(bounded));
                    if total > kept {
                        object.insert(
                            "hook_feedback_omitted_bytes".into(),
                            serde_json::json!(total - kept),
                        );
                    }
                    let mut updated = serde_json::to_string(&envelope)
                        .expect("tool feedback envelope is serializable");
                    if max_tool_output_tokens > 0 {
                        use bamboo_compression::TokenCounter;
                        let counter = bamboo_compression::TiktokenTokenCounter::default();
                        if counter.count_text(&updated) > max_tool_output_tokens {
                            // Keep the pending request intact when optional
                            // feedback cannot fit within the cap.
                            if permission_pause {
                                return;
                            }
                            if let Some(truncated) =
                                super::output_compressor::truncate_exec_session_output(
                                    &updated,
                                    max_tool_output_tokens,
                                    &counter,
                                )
                            {
                                updated = truncated;
                            }
                        }
                    }
                    result.result = updated;
                    return;
                }
            }
        }
    }

    let block = format!(
        "\n\n<post_tool_use_feedback>\n{}\n</post_tool_use_feedback>",
        feedback.join("\n")
    );
    match result {
        Ok(result) => result.result.push_str(&block),
        Err(error) => error.push_str(&block),
    }
}

async fn apply_without_suspension<F>(apply: F) -> Result<bool, AgentError>
where
    F: std::future::Future<Output = Result<bool, AgentError>>,
{
    let (result, observation) =
        bamboo_agent_core::tools::observe_tool_suspension(true, apply).await;
    if observation.forbidden_running_seen {
        if let Some(resources) = bamboo_tools::LocalTaskResources::current() {
            resources.record_unconfirmed(crate::runtime::loop_control::suspension::RUNNING_REFUSAL);
        }
        result?;
        return Err(AgentError::Tool(
            crate::runtime::loop_control::suspension::RUNNING_REFUSAL.into(),
        ));
    }
    result
}

pub(super) async fn apply_tool_execution_outcome(
    ctx: ToolExecutionApplyContext<'_>,
    outcome: ToolExecutionOutcome,
    raw_fingerprint: Option<[u8; 32]>,
) -> Result<bool, AgentError> {
    let mut outcome = outcome;
    ctx.policy_guard.observations.observe(
        ctx.session,
        ctx.tool_call,
        ctx.admitted_execution_name,
        &mut outcome,
    );
    let noninteractive = crate::runtime::loop_control::suspension::active(ctx.config);
    let control = ctx.config.loop_control.as_ref();
    // Observation scopes must poll the same operation. Keep its state out of
    // both the scoped and direct poll frames in unoptimized builds.
    let apply =
        boxed_for_debug(|| apply_tool_execution_outcome_inner(ctx, outcome, raw_fingerprint));
    if let Some(control) = control {
        let (result, observation) =
            bamboo_agent_core::tools::observe_tool_suspension(noninteractive, apply).await;
        if observation.running_seen {
            control.record_running_observed();
        }
        if observation.forbidden_running_seen {
            if let Some(resources) = bamboo_tools::LocalTaskResources::current() {
                resources
                    .record_unconfirmed(crate::runtime::loop_control::suspension::RUNNING_REFUSAL);
            }
            result?;
            return Err(AgentError::Tool(
                crate::runtime::loop_control::suspension::RUNNING_REFUSAL.into(),
            ));
        }
        result
    } else {
        apply.await
    }
}

async fn apply_tool_execution_outcome_inner(
    ctx: ToolExecutionApplyContext<'_>,
    mut outcome: ToolExecutionOutcome,
    mut raw_fingerprint: Option<[u8; 32]>,
) -> Result<bool, AgentError> {
    if let (Err(error), Some(tool)) = (&mut outcome.result, &mut outcome.portable_tool) {
        // A timeout synthesized after admission has no native reply.
        if tool.test_shell_receipt.is_none() {
            tool.test_shell_receipt = counted_loop::capture_test_shell_receipt(
                ctx.config,
                ctx.session_id,
                tool.execution_name(),
                tool.input(),
                ctx.tools.as_ref(),
                None,
            );
        }
        super::read_snapshot_feedback::explain_missing_snapshot(
            error,
            tool.execution_name(),
            tool.input(),
            ctx.tools.as_ref(),
            &ctx.session.messages,
        );
    }
    if let Some(receipt) = outcome
        .portable_tool
        .as_mut()
        .and_then(|tool| tool.test_shell_receipt.take())
    {
        counted_loop::record_test_shell_receipt(ctx.session, ctx.config, receipt)?;
    }
    // Parallel tools can independently ask for a decision. Only the first
    // question owns the suspension and the replay target.
    if ctx.state.awaiting_clarification
        && (outcome.needs_human.is_some()
            || outcome.result.as_ref().is_ok_and(|result| {
                super::clarification::requires_suspension(ctx.tool_call, result)
                    || matches!(
                        bamboo_agent_core::tools::try_parse_agentic_result(result),
                        Some(bamboo_agent_core::tools::AgenticToolResult::NeedClarification { .. })
                    )
            }))
    {
        outcome.needs_human = None;
        outcome.result = Err("Another call in this batch is already awaiting a decision. Request this call again after resolving it.".into());
        outcome.post_tool_hook_eligible = false;
    }
    // Normalize before post hooks, policy accounting or any question/wait write.
    // An already checkpointed loop receipt never has a waiting result shape.
    if !bamboo_agent_core::tools::suspension_allowed()
        && (outcome.needs_human.is_some()
            || outcome.result.as_ref().is_ok_and(|result| {
                bamboo_agent_core::tools::tool_result_requires_suspension(result)
                    || super::clarification::requires_suspension(ctx.tool_call, result)
            }))
    {
        outcome.needs_human = None;
        outcome.result = Err("managed loop cannot wait for a question, approval or child; finish or stop the loop before interactive work".into());
        outcome.post_tool_hook_eligible = false;
    }
    // Capture the exact dispatch budget once, before owner projection or hooks.
    let feedback_cap = outcome
        .output_cap
        .unwrap_or_else(|| {
            ctx.session
                .effective_token_budget()
                .map(|budget| budget.max_tool_output_tokens)
        })
        .unwrap_or(0);
    let mut loop_result_checkpointed = false;
    if outcome.portable_tool.as_ref().is_some_and(|tool| {
        tool.execution_name() == bamboo_tools::tools::loop_control::LOOP_CONTROL_TOOL_NAME
    }) && outcome.result.as_ref().is_ok_and(|result| result.success)
        && outcome.needs_human.is_none()
    {
        let command = bamboo_tools::tools::loop_control::parse_loop_control_request(
            &ctx.tool_call.function.arguments,
        )
        .map_err(AgentError::Tool)?;
        crate::runtime::runner::state_bridge::write_runtime_state(ctx.session, ctx.runtime_state);
        let read_only = ctx.runtime_state.plan_mode.is_some()
            || ctx.config.permission_mode == Some(bamboo_config::PermissionMode::Plan);
        outcome.result = Ok(crate::runtime::loop_control::apply_current(
            ctx.session,
            ctx.config,
            &command,
            &ctx.tool_call.id,
            ctx.round,
            outcome
                .permission_replay_origin
                .as_ref()
                .is_some_and(PermissionReplayOrigin::has_supervisor_observation),
            read_only,
            feedback_cap,
        )
        .await?);
        loop_result_checkpointed = true;
        // The dispatch acknowledgement only validated the command. The
        // checkpoint's owner result is the first real outcome to compare.
        raw_fingerprint = policy::dispatched_tool_fingerprint(ctx.tool_call, &outcome);
    }
    // Start can install its generation during owner apply above. Re-enter
    // the restriction now, before even its own native AfterTool hook runs.
    let noninteractive = crate::runtime::loop_control::suspension::active(ctx.config);
    let apply = boxed_for_debug(|| {
        apply_completed_tool_execution_outcome(
            ctx,
            outcome,
            feedback_cap,
            loop_result_checkpointed,
            raw_fingerprint,
        )
    });
    if noninteractive {
        apply_without_suspension(apply).await
    } else {
        apply.await
    }
}

struct ChildReadDispatch {
    first: usize,
    run: String,
    success: bool,
}

/// Keep actual execution errors separate from receipts. Neither a denial
/// before dispatch nor a hook replacement can supply either marker.
fn current_child_read(
    session: &Session,
    call: &ToolCall,
    outcome: &ToolExecutionOutcome,
    raw_fingerprint: Option<[u8; 32]>,
) -> Option<ChildReadDispatch> {
    use crate::session_app::child_session::result_projection::MAX_READ_RECEIPT_BYTES;
    if session.kind != bamboo_domain::SessionKind::Child
        || !outcome.post_tool_hook_eligible
        || outcome.rejected_before_dispatch
    {
        return None;
    }
    let tool = outcome.portable_tool.as_ref()?;
    if tool.execution_name() != "Read"
        || !tool.input()["limit"].is_null()
        || !(tool.input()["offset"].is_null() || tool.input()["offset"] == 0)
        || raw_fingerprint? != policy::dispatched_tool_fingerprint(call, outcome)?
    {
        return None;
    }
    let success = match &outcome.result {
        Ok(result)
            if result.success
                && result.images.is_empty()
                && result.result.len() <= MAX_READ_RECEIPT_BYTES =>
        {
            true
        }
        Err(_) => false,
        _ => return None,
    };
    Some(ChildReadDispatch {
        first: session.messages.len(),
        run: session.host_run_id()?.to_owned(),
        success,
    })
}

async fn apply_completed_tool_execution_outcome(
    mut ctx: ToolExecutionApplyContext<'_>,
    mut outcome: ToolExecutionOutcome,
    feedback_cap: u32,
    loop_result_checkpointed: bool,
    raw_fingerprint: Option<[u8; 32]>,
) -> Result<bool, AgentError> {
    let mut post_tool_feedback = Vec::new();
    let mut deferred_hook_control = None;
    if outcome.post_tool_hook_eligible
        && ctx
            .config
            .hook_runner
            .has_hooks_for(AgentHookPoint::AfterToolExecution)
    {
        let hook_payload = HookPayload::ToolResult {
            tool_name: ctx.tool_call.function.name.clone(),
            tool_call_id: ctx.tool_call.id.clone(),
            outcome: match &outcome.result {
                Ok(result) => HookToolOutcome {
                    success: result.success,
                    result: Some(result.result.clone()),
                    error: None,
                    needs_human: outcome.needs_human.is_some(),
                    duration_ms: outcome.tool_duration.as_millis() as u64,
                },
                Err(error) => HookToolOutcome {
                    success: false,
                    result: None,
                    error: Some(error.clone()),
                    needs_human: false,
                    duration_ms: outcome.tool_duration.as_millis() as u64,
                },
            },
        };
        let original_tool_input = serde_json::from_str(&ctx.tool_call.function.arguments).ok();
        let mut hook_outcome = ctx
            .config
            .hook_runner
            .run_hooks_with_inputs(
                AgentHookPoint::AfterToolExecution,
                &hook_payload,
                ctx.session,
                ctx.runtime_state,
                Some(ctx.event_tx),
                bamboo_hooks::portable::PortableInputs {
                    resolved_tool_name: outcome
                        .portable_tool
                        .as_ref()
                        .map(|tool| tool.name.as_str()),
                    original_tool_input: outcome
                        .portable_tool
                        .as_ref()
                        .map(|tool| &tool.input)
                        .or(original_tool_input.as_ref()),
                    ..Default::default()
                },
            )
            .await;
        crate::runtime::hooks::inject_plugin_contexts(
            ctx.session,
            std::mem::take(&mut hook_outcome.plugin_contexts),
        );
        post_tool_feedback = std::mem::take(&mut hook_outcome.injected_contexts);
        if let HookResult::Deny { reason } = hook_outcome.decision.clone() {
            post_tool_feedback.push(format!("Blocked by PostToolUse hook: {reason}"));
            hook_outcome.decision = HookResult::Continue;
        }
        if matches!(
            hook_outcome.decision,
            HookResult::Suspend { .. } | HookResult::Abort { .. } | HookResult::Ask
        ) {
            deferred_hook_control = Some(hook_outcome);
        } else {
            crate::runtime::hooks::apply_hook_outcome(
                AgentHookPoint::AfterToolExecution,
                hook_outcome,
                ctx.session,
                ctx.runtime_state,
            )?;
        }
    }
    if matches!(
        ctx.admitted_execution_name,
        Some("work_update" | "work_dispatch")
    ) && ctx.session.supervisor_incarnation_id().is_some()
        && serde_json::from_str::<serde_json::Value>(&ctx.tool_call.function.arguments)
            .is_ok_and(|args| args["follow_progress"] == true)
    {
        if let Ok(receipt) = &outcome.result {
            if receipt.success {
                bamboo_orchestration::autonomy::enroll(ctx.session, &receipt.result);
            }
        }
    }
    if ctx.admitted_execution_name == Some("project_manager_work")
        && ctx.session.is_project_manager_session()
    {
        if let Ok(receipt) = &mut outcome.result {
            if receipt.success {
                let missing = bamboo_orchestration::managed_session::project_worker::watch::enroll(
                    ctx.session,
                    &receipt.result,
                );
                if !missing.is_empty() {
                    if let Ok(mut reply) =
                        serde_json::from_str::<serde_json::Value>(&receipt.result)
                    {
                        reply["observation_limit"] = serde_json::json!({
                            "inspect_sessions_required": missing,
                            "reason": "automatic_observation_capacity"
                        });
                        receipt.result = reply.to_string();
                    }
                }
            }
        }
    }
    if ctx.admitted_execution_name == Some("session_control")
        && ctx.session.supervisor_incarnation_id().is_some()
        && outcome.result.as_ref().is_ok_and(|result| {
            result.success
                && result.display_preference.as_deref()
                    == Some(bamboo_orchestration::managed_session::SUPERVISOR_WAIT_YIELD)
        })
    {
        ctx.state.yield_supervisor_wait = true;
    }
    if ctx.admitted_execution_name == Some("SubAgent")
        && outcome.result.as_ref().is_ok_and(|r| {
            r.success
                && r.display_preference.as_deref()
                    == Some(bamboo_orchestration::conditions::DISPLAY)
        })
    {
        let args = serde_json::from_str::<serde_json::Value>(&ctx.tool_call.function.arguments)
            .unwrap_or_default();
        let until = serde_json::from_value::<bamboo_domain::ConditionWait>(args["until"].clone())
            .ok()
            .filter(|w| bamboo_orchestration::conditions::validate_model_wait(w).is_ok());
        if let Some(w) = until
            .as_ref()
            .filter(|w| w.delivery_v3.as_ref().is_some_and(|s| s.background))
        {
            let ports = ctx
                .config
                .bash_resume_hook
                .as_ref()
                .filter(|h| h.supports_delivery_watch())
                .zip(ctx.config.persistence.as_ref());
            let mut result=ToolResult::text(false,"Cannot observe this requirement. Check task ownership, revision, capacity and durable Host support.".to_string());
            if let Some((hook, store)) = ports {
                let mut candidate = ctx.session.clone();
                let now = chrono::Utc::now();
                if bamboo_orchestration::delivery_targets::register(&mut candidate, w, now)
                    .is_some()
                    && store
                        .checkpoint_runtime_session(&mut candidate)
                        .await
                        .is_ok()
                {
                    *ctx.session = candidate;
                    let watch = bamboo_orchestration::delivery_targets::pending(ctx.session)
                        .into_iter()
                        .find(|t| t.request == *w);
                    let status = if w.unbound() {
                        "awaiting_binding"
                    } else if watch.is_some() {
                        "observing"
                    } else {
                        "already_observed"
                    };
                    if let Some(watch) = watch {
                        hook.arrange_delivery_watch(ctx.session, watch)
                    }
                    result = ToolResult::text(
                        true,
                        serde_json::json!({"status":status,"delivery_task":w.delivery_task,
                        "requirement":w.delivery_v3.as_ref().map(|s|&s.id),"suspended":false})
                        .to_string(),
                    );
                }
            }
            outcome.result = Ok(result);
        } else if !ctx.state.single_tool_call
            || ctx.config.persistence.is_none()
            || !ctx
                .config
                .bash_resume_hook
                .as_ref()
                .is_some_and(|h| h.supports_conditions())
            || until.is_none()
        {
            outcome.result=Ok(ToolResult::text(false,"Conditional wait needs one call, a durable Host and no conflicting wait. Finish other work first.".to_string()));
        } else {
            let binding = crate::session_app::delivery::binding(ctx.session).await;
            if until.as_ref().is_some_and(|w| {
                !bamboo_orchestration::status::retains_requirements(ctx.session, w, binding)
            }) {
                outcome.result=Ok(ToolResult::text(false,"Retain every open delivery requirement for the same repository, base and targets. For an unrelated wait omit delivery.".to_string()));
            } else if let Some(plan) = until {
                match super::condition_wait::reconcile(
                    ctx.session,
                    ctx.runtime_state,
                    ctx.config,
                    &plan,
                )
                .await
                {
                    Ok(None) => ctx.state.condition_wait = Some(plan),
                    Ok(Some(existing)) => outcome.result = Ok(existing),
                    Err(reason) => outcome.result = Ok(ToolResult::text(false, reason)),
                }
            }
        }
    }
    // A successful broad wait consumes the scheduling decision for the
    // preceding outcomes. Bind it to the actual dispatch, even if its display
    // is truncated, extended by a hook, or invoked through an alias.
    let subagent_wait = outcome.portable_tool.as_ref().filter(|tool| {
        tool.execution_name() == "SubAgent"
            && tool.input()["intent"] == "wait"
            && outcome.result.as_ref().is_ok_and(|result| result.success)
    });
    let considered_work = subagent_wait.is_some_and(|tool| {
        !tool.input()["until"].is_object()
            && tool.input()["target"].as_str().is_none_or(str::is_empty)
    });
    let child_wait_scope = (subagent_wait.is_some()
        && outcome.result.as_ref().is_ok_and(|result| {
            result.display_preference.as_deref() == Some("runtime_control:waiting_for_children")
        }))
    .then_some(considered_work);
    let task_progress_result = if subagent_wait.is_some() {
        // Neither waiting nor reporting ready work advances the active Task.
        execution_paths::TaskProgressResult::Skip
    } else {
        task_progress_result_for_outcome(&outcome)
    };
    if loop_result_checkpointed {
        let result = outcome.result.as_ref().expect("checkpointed owner result");
        let feedback = crate::runtime::loop_control::output_limits::feedback_context(
            result,
            &ctx.tool_call.id,
            post_tool_feedback,
            feedback_cap,
        );
        crate::runtime::loop_control::finish_checkpointed_result(
            ctx.session,
            ctx.config,
            &ctx.tool_call.id,
            result,
            ctx.runtime_state,
            feedback,
        )
        .await?;
    } else {
        append_post_tool_feedback(
            &mut outcome.result,
            post_tool_feedback,
            outcome
                .portable_tool
                .as_ref()
                .map(|tool| tool.execution_name()),
            feedback_cap,
        );
    }
    if !loop_result_checkpointed {
        ctx.policy_guard
            .child_inspections
            .project(ctx.session, &mut outcome, feedback_cap);
    }
    let read_activation = current_child_read(ctx.session, ctx.tool_call, &outcome, raw_fingerprint);
    // Exactly one common observation sees the final owner/compression result.
    // Raw observation remains at dispatch, before compression and owner apply.
    ctx.policy_guard.observe_execution_outcome(
        ctx.tool_call,
        &outcome,
        ctx.admitted_execution_name,
    );

    let repeated_tool_name = outcome
        .portable_tool
        .as_ref()
        .map(PortableToolExecution::execution_name)
        .unwrap_or(&ctx.tool_call.function.name);
    let running_violation = outcome.managed_running_violation;
    // Capture tool lifecycle metadata before the borrow-splitting match.
    let tool_name_for_meta = ctx.tool_call.function.name.clone();
    let tool_call_id_for_meta = ctx.tool_call.id.clone();
    let tool_duration_ms = outcome.tool_duration.as_millis() as u64;
    let dispatch_success = outcome.result.as_ref().is_ok_and(|result| result.success);
    let watch_child_clarification = ctx.session.kind == bamboo_domain::SessionKind::Child
        && !ctx.state.awaiting_clarification
        && outcome.needs_human.is_none();

    let checkpointed_failure = ctx
        .state
        .checkpointed_failed_arguments
        .contains(&ctx.tool_call.function.arguments);
    let is_mutating = bamboo_tools::orchestrator::classify_tool(&tool_name_for_meta)
        == bamboo_tools::orchestrator::ToolMutability::Mutating;

    // The tool asked for a human decision (Phase B): suspend directly on the
    // returned PendingQuestion — no marker sniff. Its rich display result is the
    // `Ok` value in `outcome.result`.
    let result = if let Some(pending_question) = outcome.needs_human {
        let display_result = outcome.result.unwrap_or_else(|_| ToolResult {
            success: true,
            result: String::new(),
            display_preference: None,
            images: Vec::new(),
        });
        // Preserve the per-tool task-progress accounting that the success path
        // runs for every tool. An interactive tool that suspends (e.g.
        // conclusion_with_options) must still record its call against the active
        // task item — parity with the pre-Phase-B Completed+sniff path, which ran
        // handle_successful_tool_result (→ track_task_progress) before the sniff
        // suspended. The other success-path steps (taskwrite/workspace/goal/
        // agentic) are tool-specific no-ops here, and suspend_for_pending_question
        // already emits the ToolComplete event.
        if let Some(progress_result) = task_progress_result.result(&display_result) {
            super::task::track_task_progress(
                ctx.task_context,
                ctx.event_tx,
                ctx.session,
                ctx.tool_call,
                progress_result,
                ctx.round,
            )
            .await;
        }
        super::clarification::suspend_for_pending_question(
            ctx.tool_call,
            outcome.permission_replay_origin.as_ref(),
            pending_question,
            display_result,
            ctx.session,
            ctx.event_tx,
            ctx.metrics_collector,
            ctx.session_id,
            ctx.round_id,
            ctx.state.defer_question,
            ctx.config,
        )
        .await;
        ctx.state.mark_awaiting_clarification();
        true
    } else {
        match outcome.result {
            Ok(result) => {
                let mcp_receipt_checkpointed = super::mcp_tasks::checkpoint_running_receipt(
                    ctx.session,
                    ctx.config,
                    &ctx.tool_call.id,
                    &result.result,
                )
                .await?;
                let loop_cancel = if loop_result_checkpointed {
                    Some(
                        ctx.config
                            .loop_control
                            .as_ref()
                            .expect("checkpointed owner capability")
                            .execution_cancel()?
                            .clone(),
                    )
                } else {
                    None
                };
                let apply_success = boxed_for_debug(|| {
                    execution_paths::handle_successful_tool_result(
                        execution_paths::SuccessPathContext {
                            empty_running_poll: ctx.empty_running_poll,
                            tool_call: ctx.tool_call,
                            permission_replay_origin: outcome.permission_replay_origin.as_ref(),
                            result: &result,
                            task_progress_result,
                            result_checkpointed: loop_result_checkpointed
                                || mcp_receipt_checkpointed,
                            event_tx: ctx.event_tx,
                            metrics_collector: ctx.metrics_collector,
                            session_id: ctx.session_id,
                            round_id: ctx.round_id,
                            round: ctx.round,
                            session: ctx.session,
                            tools: ctx.tools,
                            session_flags: ctx.session_flags,
                            config: ctx.config,
                            task_context: ctx.task_context,
                            state: ctx.state,
                            tool_duration: outcome.tool_duration,
                        },
                    )
                });
                if let Some(cancel) = loop_cancel {
                    // A blocked ToolComplete publisher must not outlive this
                    // execution's cancellation. Ordinary tools keep their path.
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(AgentError::Cancelled),
                        result = apply_success => result,
                    }
                } else {
                    apply_success.await
                }
            }
            Err(error_message) => {
                execution_paths::handle_tool_execution_error(
                    &mut ctx,
                    &error_message,
                    checkpointed_failure,
                )
                .await;
                false
            }
        }
    };

    // A Child clarification's exact Tool result must remain metadata-free.
    // A single call may already be normalized to DirectParent here, while
    // a batch is still awaiting its first durable question checkpoint.
    let paired_child_question = watch_child_clarification
        && ctx.state.awaiting_clarification
        && ctx
            .session
            .pending_question
            .as_ref()
            .is_some_and(|pending| {
                use bamboo_domain::PendingQuestionSource;
                matches!(
                    pending.source,
                    PendingQuestionSource::AgenticClarification
                        | PendingQuestionSource::DirectParent
                ) && pending.tool_call_id == tool_call_id_for_meta
                    && pending.tool_name == tool_name_for_meta
            });
    // Preserve lifecycle metadata for other calls, including the rest of the batch.
    if !checkpointed_failure && !paired_child_question {
        use crate::session_app::child_completion_coordinator::{ready_ids, PARENT_READY_IDS};
        let ready_snapshot = considered_work.then(|| ready_ids(ctx.session));
        if let Some((index, msg)) =
            ctx.session
                .messages
                .iter_mut()
                .enumerate()
                .rev()
                .find(|(_, m)| {
                    m.role == Role::Tool
                        && m.tool_call_id.as_deref() == Some(&tool_call_id_for_meta)
                })
        {
            // Postprocessing can replace the dispatched result before this message is recorded.
            let metadata_value = serde_json::json!({
                "elapsed_ms": tool_duration_ms,
                "is_mutating": is_mutating,
                "auto_approved": !is_mutating,
                "tool_name": tool_name_for_meta,
                "success": msg.tool_success.unwrap_or(dispatch_success),
            });
            let metadata = msg.metadata.get_or_insert_with(|| serde_json::json!({}));
            if let Some(object) = metadata.as_object_mut() {
                if let Some(read) = read_activation
                    .filter(|read| index >= read.first && msg.tool_success == Some(read.success))
                {
                    use crate::session_app::child_completion_coordinator::{
                        READ_ACTIVATION, READ_FAILURE,
                    };
                    let marker = if read.success {
                        READ_ACTIVATION
                    } else {
                        READ_FAILURE
                    };
                    object.insert(marker.into(), read.run.into());
                }
                if let Some(broad) = child_wait_scope {
                    object.insert(
                        crate::session_app::child_completion_coordinator::PARENT_WAIT_ALL.into(),
                        serde_json::Value::Bool(broad),
                    );
                }
                if let Some(ids) = ready_snapshot {
                    object.insert(PARENT_READY_IDS.into(), serde_json::json!(ids));
                    object.insert(
                        crate::session_app::child_completion_coordinator::PARENT_WORK_CONSIDERED
                            .into(),
                        serde_json::Value::Bool(true),
                    );
                }
                object.extend(
                    metadata_value
                        .as_object()
                        .expect("lifecycle metadata object")
                        .clone(),
                );
            }
        }
    }

    if let Some(hook_outcome) = deferred_hook_control {
        crate::runtime::hooks::apply_hook_outcome(
            AgentHookPoint::AfterToolExecution,
            hook_outcome,
            ctx.session,
            ctx.runtime_state,
        )?;
    }

    if running_violation {
        return Err(AgentError::Tool(
            crate::runtime::loop_control::suspension::RUNNING_REFUSAL.into(),
        ));
    }
    ctx.policy_guard
        .observe_repeated_call(repeated_tool_name, raw_fingerprint);
    Ok(result)
}

#[cfg(test)]
mod task_progress_tests {
    use super::*;
    use crate::runtime::task_context::{TaskLoopItem, ToolCallRecord};
    use bamboo_agent_core::tools::FunctionCall;
    use bamboo_domain::TaskItemStatus;
    use chrono::Utc;

    fn active_task(history: &[bool]) -> TaskLoopContext {
        let now = Utc::now();
        TaskLoopContext {
            session_id: "shell-progress".into(),
            items: vec![TaskLoopItem {
                id: "verify".into(),
                description: "Run verification".into(),
                status: TaskItemStatus::InProgress,
                tool_calls: history
                    .iter()
                    .map(|success| ToolCallRecord {
                        round: 0,
                        tool_name: "prior".into(),
                        success: *success,
                        timestamp: now,
                    })
                    .collect(),
                ..Default::default()
            }],
            active_item_id: Some("verify".into()),
            current_round: 0,
            max_rounds: None,
            created_at: now,
            updated_at: now,
            version: 0,
            base_plan_digest: None,
            task_list_dirty: false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_result(
        task: TaskLoopContext,
        requested_name: &str,
        execution_name: &str,
        status: &str,
        exit_code: Option<i32>,
        needs_human: bool,
        round: usize,
    ) -> TaskLoopContext {
        let advisory_wait = matches!(status, "work_available" | "results_available");
        let input = if advisory_wait {
            serde_json::json!({"intent":"wait"})
        } else {
            serde_json::json!({})
        };
        let call = ToolCall {
            id: format!("shell-progress-{round}"),
            tool_type: "function".into(),
            function: FunctionCall {
                name: requested_name.into(),
                arguments: input.to_string(),
            },
        };
        let result = ToolResult::text(
            true,
            serde_json::json!({"status":status,"output":"","exit_code":exit_code}).to_string(),
        );
        let expected_result = result.result.clone();
        let outcome = ToolExecutionOutcome {
            output_cap: None,
            portable_tool: Some(PortableToolExecution {
                name: execution_name.into(),
                input,
                test_shell_receipt: None,
                validation: None,
            }),
            permission_replay_origin: None,
            result: Ok(result),
            needs_human: needs_human.then(|| bamboo_agent_core::PendingQuestion {
                tool_call_id: call.id.clone(),
                tool_name: requested_name.into(),
                question: "Approve command?".into(),
                options: vec!["yes".into(), "no".into()],
                allow_custom: false,
                source: bamboo_agent_core::PendingQuestionSource::PauseTool,
            }),
            post_tool_hook_eligible: true,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::ZERO,
        };
        let mut session = Session::new("shell-progress", "model");
        let flags = ToolExecutionSessionFlags::from_session(&session);
        let tools: Arc<dyn ToolExecutor> = Arc::new(
            bamboo_tools::BuiltinToolExecutor::with_registry(bamboo_tools::ToolRegistry::new()),
        );
        let (event_tx, mut event_rx) = mpsc::channel(64);
        let mut context = Some(task);
        apply_tool_execution_outcome(
            ToolExecutionApplyContext {
                empty_running_poll: None,
                policy_guard: &mut policy::ToolPolicyGuard::default(),
                admitted_execution_name: Some(execution_name),
                tool_call: &call,
                event_tx: &event_tx,
                metrics_collector: None,
                session_id: "shell-progress",
                round_id: "round",
                round,
                session: &mut session,
                tools: &tools,
                session_flags: flags,
                config: &AgentLoopConfig::default(),
                runtime_state: &mut AgentRuntimeState::new("shell-progress"),
                task_context: &mut context,
                state: &mut RoundExecutionState::default(),
            },
            outcome,
            None,
        )
        .await
        .unwrap();
        let completed = std::iter::from_fn(|| event_rx.try_recv().ok())
            .find_map(|event| match event {
                AgentEvent::ToolComplete { result, .. } => Some(result),
                _ => None,
            })
            .expect("tool completion remains visible");
        assert!(
            completed.success,
            "public transport success must be unchanged"
        );
        assert_eq!(completed.result, expected_result);
        if advisory_wait {
            let recorded = session.messages.last().unwrap().metadata.as_ref().unwrap();
            assert_eq!(
                recorded[crate::session_app::child_completion_coordinator::PARENT_WORK_CONSIDERED]
                    == true,
                execution_name == "SubAgent"
            );
        }
        context.unwrap()
    }

    #[tokio::test]
    async fn parent_work_wait_accounting_uses_the_admitted_subagent() {
        for (reference, status) in [
            ("SubAgent", "work_available"),
            ("default::SubAgent", "work_available"),
            ("sub_session_manager", "work_available"),
            ("SubAgent", "results_available"),
        ] {
            let task = apply_result(
                active_task(&[true; 3]),
                reference,
                "SubAgent",
                status,
                None,
                false,
                4,
            )
            .await;
            assert_eq!(task.items[0].status, TaskItemStatus::InProgress);
            assert_eq!(task.items[0].tool_calls.len(), 3);
        }
        let task = apply_result(
            active_task(&[]),
            "sub_session_manager",
            "sub_session_manager",
            "work_available",
            None,
            false,
            1,
        )
        .await;
        assert_eq!(task.items[0].tool_calls.len(), 1);
    }

    #[tokio::test]
    async fn running_shell_polls_neither_complete_nor_block_active_tasks() {
        for execution_name in ["exec_command", "write_stdin"] {
            for history in [&[][..], &[true, true, true][..], &[false, false][..]] {
                let mut task = active_task(history);
                for round in 0..4 {
                    task = apply_result(
                        task,
                        &format!("default::{execution_name}"),
                        execution_name,
                        "running",
                        None,
                        false,
                        round,
                    )
                    .await;
                }
                assert_eq!(task.items[0].status, TaskItemStatus::InProgress);
                assert_eq!(task.items[0].tool_calls.len(), history.len());
                assert!(task.items[0].evidence.is_empty());
                assert_eq!(task.version, 0);
            }
        }
    }

    #[tokio::test]
    async fn successful_shell_results_record_evidence_and_repeated_failures_block() {
        for execution_name in ["exec_command", "write_stdin"] {
            for (status, exit_code, expected, successful) in [
                ("completed", Some(0), TaskItemStatus::InProgress, true),
                ("completed", Some(7), TaskItemStatus::Blocked, false),
                ("error", None, TaskItemStatus::Blocked, false),
                ("killed", None, TaskItemStatus::Blocked, false),
            ] {
                let mut task = active_task(&[]);
                for round in 0..4 {
                    task = apply_result(
                        task,
                        execution_name,
                        execution_name,
                        status,
                        exit_code,
                        false,
                        round,
                    )
                    .await;
                }
                assert_eq!(task.items[0].status, expected, "{execution_name}:{status}");
                assert!(!task.items[0].tool_calls.is_empty());
                assert!(!task.items[0].evidence.is_empty());
                assert!(task.items[0]
                    .tool_calls
                    .iter()
                    .all(|record| record.success == successful));
                assert!(task.items[0]
                    .evidence
                    .iter()
                    .all(|evidence| evidence.success == Some(successful)));
            }
        }
    }

    #[test]
    fn retained_log_page_counts_as_a_read_of_an_existing_shell_result() {
        let outcome = ToolExecutionOutcome {
            output_cap: None,
            portable_tool: Some(PortableToolExecution {
                name: "write_stdin".into(),
                input: serde_json::json!({"session_id":"log", "output_offset":0}),
                test_shell_receipt: None,
                validation: None,
            }),
            permission_replay_origin: None,
            result: Ok(ToolResult::text(
                true,
                serde_json::json!({
                    "status":"completed", "exit_code":7, "output":"details",
                    "output_log":{"session_id":"log","start_offset":0,"end_offset":7,"next_offset":7},
                })
                .to_string(),
            )),
            needs_human: None,
            post_tool_hook_eligible: true,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::ZERO,
        };
        assert!(matches!(
            shell_accounting_outcome(&outcome, None),
            ShellAccountingOutcome::Ordinary
        ));
    }

    async fn real_shell_permission_ack_is_neutral(cap: u32) {
        for (requested, execution_name) in [
            ("exec_command", "exec_command"),
            ("default::exec_command", "exec_command"),
            ("write_stdin", "write_stdin"),
            ("default::write_stdin", "write_stdin"),
        ] {
            let home = tempfile::tempdir().unwrap();
            let sentinel = home.path().join("must-not-execute");
            let permission = Arc::new(bamboo_tools::permission::PermissionConfig::new());
            permission.set_ask_rules(["exec_command".into(), "write_stdin".into()]);
            let checker = Arc::new(bamboo_tools::permission::ConfigPermissionChecker::new(
                permission,
            ));
            let tools: Arc<dyn ToolExecutor> = Arc::new(
                bamboo_tools::BuiltinToolExecutor::new_with_permissions(checker),
            );
            let schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
            let command = format!("printf forbidden > '{}'", sentinel.display());
            let args = match execution_name {
                "exec_command" => serde_json::json!({"cmd":command}),
                // The gate must pause before the actual tool rejects this unknown handle.
                _ => {
                    serde_json::json!({"session_id":"00000000-0000-0000-0000-000000000000", "chars":""})
                }
            };
            let call = ToolCall {
                id: format!("real-pending-{cap}-{requested}"),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: requested.into(),
                    arguments: args.to_string(),
                },
            };
            let mut session = Session::new("shell-progress", "model");
            session.token_budget = Some(bamboo_domain::TokenBudget {
                max_tool_output_tokens: cap,
                ..Default::default()
            });
            let flags = ToolExecutionSessionFlags::from_session(&session);
            assert!(!flags.bypass_permissions && !flags.auto_approve_permissions);
            let config = AgentLoopConfig::default();
            let mut runtime = AgentRuntimeState::new("shell-progress");
            let (event_tx, mut event_rx) = mpsc::channel(64);
            let outcome = bamboo_tools::with_approval_proxy(
                None,
                // Exercise the real gate for an explicitly selected executor;
                // model admission is covered by the strict-argument test.
                execute_tool_call_only_with_execution_name(
                    execution_name,
                    ToolExecutionOnlyContext {
                        tool_start_emitted: None,
                        session_behavior_version: None,
                        vision_support: true,
                        output_cap: None,
                        executing_caller: None,
                        executing_supervisor: None,
                        tool_call: &call,
                        event_tx: &event_tx,
                        metrics_collector: None,
                        session_id: "shell-progress",
                        root_session_id: "shell-progress",
                        round_id: "round",
                        round: 0,
                        tools: &tools,
                        config: &config,
                        hook_session: Some(&mut session),
                        hook_runtime_state: Some(&mut runtime),
                        session_flags: flags,
                        available_tool_schemas: &schemas,
                    },
                ),
            )
            .await
            .unwrap();
            assert!(
                outcome.needs_human.is_none(),
                "real gate uses the legacy Completed adapter"
            );
            let result = outcome.result.as_ref().unwrap();
            assert!(result.success);
            assert_eq!(
                result.display_preference.as_deref(),
                Some("request_permissions")
            );
            let control_payload = result.result.clone();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&control_payload).unwrap()["status"],
                "awaiting_permission_approval"
            );
            assert!(!sentinel.exists());
            assert!(std::iter::from_fn(|| event_rx.try_recv().ok())
                .any(|event| matches!(event, AgentEvent::ToolApprovalRequested { .. })));
            let outcome = super::super::output_compressor::maybe_compress(
                requested,
                &call.function.arguments,
                "shell-progress",
                outcome,
                cap,
                None,
                None,
            )
            .await;
            assert!(outcome.needs_human.is_none());
            assert_eq!(
                outcome.portable_tool.as_ref().unwrap().execution_name(),
                execution_name
            );
            assert_eq!(
                outcome
                    .result
                    .as_ref()
                    .unwrap()
                    .display_preference
                    .as_deref(),
                Some("request_permissions")
            );
            assert_eq!(outcome.result.as_ref().unwrap().result, control_payload);
            assert!(matches!(shell_accounting_outcome(&outcome, Some(execution_name)), ShellAccountingOutcome::Pending),
                "{requested}, cap={cap}: an unexecuted permission acknowledgment is not command failure");

            let mut canonical_call = call.clone();
            canonical_call.function.name = execution_name.into();
            let prior_error = Err("prior command failure".into());
            let mut guard = policy::ToolPolicyGuard::new(80, 3);
            for _ in 0..2 {
                guard.observe_outcome(&canonical_call, &prior_error);
            }
            guard.observe_execution_outcome(&call, &outcome, Some(execution_name));
            assert!(
                guard
                    .check_before_execution_for_name(&call, 0, Some(execution_name))
                    .is_ok(),
                "approval must not add a third failure"
            );
            guard.observe_outcome(&canonical_call, &prior_error);
            assert!(
                matches!(
                    guard.check_before_execution_for_name(&call, 0, Some(execution_name)),
                    Err(policy::ToolPolicyPrecheckViolation::ToolCircuitOpen {
                        consecutive_failures: 3,
                        ..
                    })
                ),
                "approval must not reset the existing two failures"
            );

            let mut task = Some(active_task(&[false, false]));
            apply_tool_execution_outcome(
                ToolExecutionApplyContext {
                    empty_running_poll: None,
                    policy_guard: &mut policy::ToolPolicyGuard::default(),
                    admitted_execution_name: Some(execution_name),
                    tool_call: &call,
                    event_tx: &event_tx,
                    metrics_collector: None,
                    session_id: "shell-progress",
                    round_id: "round",
                    round: 0,
                    session: &mut session,
                    tools: &tools,
                    session_flags: flags,
                    config: &config,
                    runtime_state: &mut runtime,
                    task_context: &mut task,
                    state: &mut RoundExecutionState::default(),
                },
                outcome,
                None,
            )
            .await
            .unwrap();
            let question = session
                .pending_question
                .as_ref()
                .expect("real gate must pause for approval at every output budget");
            assert_eq!(question.tool_call_id, call.id);
            assert_eq!(question.tool_name, requested);
            let task = task.unwrap();
            assert_eq!(task.items[0].status, TaskItemStatus::InProgress);
            assert_eq!(task.items[0].tool_calls.len(), 2);
            assert!(task.items[0]
                .tool_calls
                .iter()
                .all(|record| !record.success));
            assert!(task.items[0].evidence.is_empty());
            assert_eq!(task.version, 0);
            assert!(!sentinel.exists());
        }
    }

    #[tokio::test]
    async fn real_shell_permission_gate_completed_ack_does_not_record_command_outcome() {
        real_shell_permission_ack_is_neutral(0).await;
    }

    #[tokio::test]
    async fn capped_real_shell_permission_ack_pauses_without_recording_command_outcome() {
        for cap in [1, 512] {
            real_shell_permission_ack_is_neutral(cap).await;
        }
    }

    #[tokio::test]
    async fn pending_shell_approval_and_exact_foreign_tools_keep_their_own_semantics() {
        let task = apply_result(
            active_task(&[true, true, true]),
            "default::exec_command",
            "exec_command",
            "completed",
            Some(0),
            true,
            0,
        )
        .await;
        assert_eq!(task.items[0].status, TaskItemStatus::InProgress);
        assert_eq!(task.items[0].tool_calls.len(), 3);
        for name in ["vendor::exec_command", "vendor::write_stdin"] {
            let mut task = active_task(&[]);
            for round in 0..4 {
                task = apply_result(task, name, name, "completed", Some(7), false, round).await;
            }
            // A foreign tool's exit_code field does not override its transport
            // result. Repeated successes still do not finish the active task.
            assert_eq!(task.items[0].status, TaskItemStatus::InProgress);
            assert_eq!(task.items[0].tool_calls.len(), 4);
            assert!(task.items[0].tool_calls.iter().all(|record| record.success));
        }
    }
}

#[cfg(test)]
mod hook_tests {
    use super::*;
    use async_trait::async_trait;
    use bamboo_agent_core::tools::{
        AsyncWaitKind, FunctionCall, FunctionSchema, RunningCompletion, RunningHandle, ToolError,
    };
    use bamboo_agent_core::AgentHook;
    use bamboo_config::{LifecycleHookGroup, LifecycleHookHandler, LifecycleHooksConfig};
    use bamboo_domain::{CapabilityLoadingMode, ClassifiedToolSchema};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;

    #[derive(Default)]
    struct BlockingPendingPersistence {
        saved: std::sync::Mutex<Vec<Session>>,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait]
    impl bamboo_domain::RuntimeSessionPersistence for BlockingPendingPersistence {
        async fn save_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
            self.saved
                .lock()
                .expect("pending persistence lock")
                .push(session.clone());
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    struct DenyToolHook;

    #[async_trait]
    impl AgentHook for DenyToolHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeToolExecution
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            assert!(matches!(
                payload,
                HookPayload::ToolExecution {
                    tool_name,
                    parsed_args,
                    ..
                } if tool_name == "probe" && parsed_args["value"] == 7
            ));
            HookResult::Deny {
                reason: "policy hook blocked probe".to_string(),
            }
        }

        fn name(&self) -> &str {
            "deny_probe"
        }
    }

    struct AskToolHook;

    #[async_trait]
    impl AgentHook for AskToolHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeToolExecution
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            _payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            HookResult::Ask
        }
    }

    struct AllowToolHook;

    #[async_trait]
    impl AgentHook for AllowToolHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeToolExecution
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            _payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            HookResult::Allow
        }
    }

    struct PostFeedbackHook(&'static str);

    #[async_trait]
    impl AgentHook for PostFeedbackHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::AfterToolExecution
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            assert!(matches!(
                payload,
                HookPayload::ToolResult {
                    tool_name,
                    outcome: HookToolOutcome { success: true, .. },
                    ..
                } if tool_name == self.0
            ));
            HookResult::WithContext {
                result: Box::new(HookResult::Deny {
                    reason: "generated output violates policy".to_string(),
                }),
                text: "lint: replace the generated token".to_string(),
            }
        }
    }

    struct ErrorPostFeedbackHook;

    #[async_trait]
    impl AgentHook for ErrorPostFeedbackHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::AfterToolExecution
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            assert!(matches!(
                payload,
                HookPayload::ToolResult {
                    outcome: HookToolOutcome {
                        success: false,
                        error: Some(error),
                        ..
                    },
                    ..
                } if error == "executor exploded"
            ));
            HookResult::InjectContext {
                text: "error diagnostic from PostToolUse".to_string(),
            }
        }
    }

    struct CountingPostHook(Arc<AtomicUsize>);

    #[async_trait]
    impl AgentHook for CountingPostHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::AfterToolExecution
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            _payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            self.0.fetch_add(1, Ordering::SeqCst);
            HookResult::Continue
        }
    }

    struct RecordingParentReviewer {
        seen: AtomicBool,
        approve: bool,
    }

    #[derive(Default)]
    struct ApprovalRecorder(Mutex<Vec<bamboo_tools::ApprovalAsk>>);

    #[async_trait]
    impl bamboo_tools::ApprovalProxy for ApprovalRecorder {
        async fn request_approval(&self, ask: bamboo_tools::ApprovalAsk) -> bool {
            self.0
                .lock()
                .expect("browser approval record lock")
                .push(ask);
            false
        }
    }

    #[async_trait]
    impl bamboo_tools::ApprovalProxy for RecordingParentReviewer {
        async fn request_approval(&self, ask: bamboo_tools::ApprovalAsk) -> bool {
            assert_eq!(ask.tool_name, "probe");
            assert_eq!(
                ask.permission_request
                    .as_ref()
                    .map(|request| request.reason_code),
                Some(bamboo_tools::permission::PermissionReasonCode::ConfiguredAlwaysAsk)
            );
            assert_eq!(
                ask.permission_request
                    .as_ref()
                    .map(|request| request.bypass_requested),
                Some(true),
                "hook ask must reach the parent reviewer even under bypass"
            );
            self.seen.store(true, Ordering::SeqCst);
            self.approve
        }
    }

    struct RecordingExecutor(AtomicBool);

    #[async_trait]
    impl ToolExecutor for RecordingExecutor {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(ToolResult {
                success: true,
                result: "executed".to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    struct NameRecordingExecutor {
        entered: Mutex<Vec<String>>,
        schemas: Vec<ToolSchema>,
        root_provenance: Option<bool>,
        framework: Arc<crate::session_app::approval_replay::framework_fixture::FixtureTools>,
        framework_proof: bool,
    }

    impl NameRecordingExecutor {
        fn new(schema_names: &[&str]) -> Self {
            Self {
                entered: Mutex::new(Vec::new()),
                schemas: schema_names.iter().copied().map(tool_schema).collect(),
                root_provenance: Some(true),
                framework:
                    crate::session_app::approval_replay::framework_fixture::FixtureTools::new(
                        schema_names,
                    ),
                framework_proof: true,
            }
        }

        fn entered(&self) -> Vec<String> {
            self.entered
                .lock()
                .expect("capability gate probe lock")
                .clone()
        }
    }

    #[async_trait]
    impl ToolExecutor for NameRecordingExecutor {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            self.entered
                .lock()
                .expect("capability gate probe lock")
                .push(call.function.name.clone());
            Ok(ToolResult::text(true, "executed"))
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            self.schemas.clone()
        }
        fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
            if name == "spawn_session" && self.root_provenance.is_none() {
                return None;
            }
            self.owns_exact_tool(name)
                .then_some(self as &dyn ToolExecutor)
        }
        fn local_execution_contract(&self, name: &str) -> Option<&'static str> {
            (name == "spawn_session" && self.root_provenance == Some(true))
                .then_some(bamboo_agent_core::tools::FRAMEWORK_ROOT_SPAWN_CONTRACT_V1)
        }
        fn local_tool_instance(
            &self,
            name: &str,
        ) -> Option<Arc<dyn bamboo_agent_core::tools::Tool>> {
            self.framework.local_tool_instance(name)
        }
        fn local_framework_session_tool(
            &self,
            name: &str,
        ) -> Option<bamboo_agent_core::tools::HostFrameworkSessionTool> {
            (self.framework_proof
                && (name != "spawn_session" || self.root_provenance == Some(true)))
            .then(|| self.framework.local_framework_session_tool(name))
            .flatten()
        }
    }

    #[derive(Default)]
    struct ExactOwnerRecordingExecutor {
        ordinary_dispatches: Mutex<Vec<String>>,
        exact_dispatches: Mutex<Vec<(String, String)>>,
        output_caps: Mutex<Vec<Option<u32>>>,
    }

    #[async_trait]
    impl ToolExecutor for ExactOwnerRecordingExecutor {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            self.ordinary_dispatches
                .lock()
                .expect("ordinary dispatch probe lock")
                .push(call.function.name.clone());
            Ok(ToolResult::text(true, "ordinary dispatch"))
        }

        async fn execute_exact_with_context_outcome(
            &self,
            call: &ToolCall,
            execution_name: &str,
            ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolOutcome, ToolError> {
            let cap = bamboo_agent_core::tools::observed_tool_output_cap(&ctx.to_tool_ctx());
            self.output_caps.lock().unwrap().push(cap);
            tokio::task::yield_now().await;
            assert_eq!(
                bamboo_agent_core::tools::observed_tool_output_cap(&ctx.to_tool_ctx()),
                cap
            );
            self.exact_dispatches
                .lock()
                .expect("exact dispatch probe lock")
                .push((call.function.name.clone(), execution_name.to_string()));
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                "exact dispatch",
            )))
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            ["Edit", "apply_patch"]
                .into_iter()
                .map(tool_schema)
                .collect()
        }
    }

    enum NonTerminalOutcome {
        Running,
        NeedsHuman,
    }

    struct NonTerminalExecutor(NonTerminalOutcome);

    #[async_trait]
    impl ToolExecutor for NonTerminalExecutor {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!("the outcome-aware path must be used")
        }

        async fn execute_with_context_outcome(
            &self,
            call: &ToolCall,
            ctx: bamboo_agent_core::tools::ToolExecutionContext<'_>,
        ) -> Result<ToolOutcome, ToolError> {
            assert_eq!(
                bamboo_agent_core::tools::observed_tool_output_cap(&ctx.to_tool_ctx()),
                Some(97)
            );
            match self.0 {
                NonTerminalOutcome::Running => Ok(ToolOutcome::Running(RunningHandle {
                    tool_call_id: call.id.clone(),
                    ack: ToolResult::text(true, "running"),
                    completion: RunningCompletion::Detached,
                    wait_kind: AsyncWaitKind::AsyncTools,
                    kill: Box::new(|| {}),
                })),
                NonTerminalOutcome::NeedsHuman => Ok(ToolOutcome::NeedsHuman {
                    question: bamboo_agent_core::PendingQuestion {
                        tool_call_id: call.id.clone(),
                        tool_name: call.function.name.clone(),
                        question: "Choose?".to_string(),
                        options: vec!["yes".to_string(), "no".to_string()],
                        allow_custom: false,
                        source: bamboo_agent_core::PendingQuestionSource::PauseTool,
                    },
                    result: ToolResult::text(false, "decision pending"),
                }),
            }
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    struct PanicLegacyApprovalDelegate;

    #[async_trait]
    impl crate::runtime::config::ApprovalDelegate for PanicLegacyApprovalDelegate {
        async fn delegate_child_approval(
            &self,
            _request: crate::runtime::config::ChildApprovalRequest,
        ) -> Result<crate::runtime::config::ChildApprovalOutcome, String> {
            panic!("Hook Ask must not enter the legacy interactive approval path")
        }
    }

    fn probe_call(name: &str) -> ToolCall {
        ToolCall {
            id: format!("call-{name}"),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: serde_json::json!({"value": 7}).to_string(),
            },
        }
    }

    struct ToolFeedbackHook(String);

    #[async_trait]
    impl AgentHook for ToolFeedbackHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::AfterToolExecution
        }

        async fn run(&self, _: AgentHookPoint, _: &HookPayload, _: &Session) -> HookResult {
            HookResult::InjectContext {
                text: self.0.clone(),
            }
        }
    }

    #[tokio::test]
    async fn shell_post_hook_feedback_keeps_json_protocol_and_respects_output_caps() {
        use bamboo_compression::{TiktokenTokenCounter, TokenCounter};

        let feedback = "review 界🦀\\\"\n".repeat(1_000);
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(ToolFeedbackHook(feedback.clone())));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let tools: Arc<dyn ToolExecutor> = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        for (requested, execution_name) in [
            ("exec_command", "exec_command"),
            ("default::write_stdin", "write_stdin"),
        ] {
            for status in ["running", "completed"] {
                for cap in [0, 1, 256] {
                    let call = probe_call(requested);
                    let mut payload = serde_json::json!({"status":status,"output":"captured output ".repeat(100)});
                    if status == "running" {
                        payload["session_id"] = "retained-handle".into();
                    } else {
                        payload["exit_code"] = 7.into();
                    }
                    let original_output = payload["output"].as_str().unwrap().to_owned();
                    let outcome = ToolExecutionOutcome {
                        output_cap: Some(Some(cap)),
                        portable_tool: Some(PortableToolExecution {
                            name: execution_name.into(),
                            input: serde_json::json!({}),
                            test_shell_receipt: None,
                            validation: None,
                        }),
                        permission_replay_origin: None,
                        result: Ok(ToolResult::text(true, payload.to_string())),
                        needs_human: None,
                        post_tool_hook_eligible: true,
                        managed_running_violation: false,
                        rejected_before_dispatch: false,
                        tool_duration: std::time::Duration::ZERO,
                    };
                    let (event_tx, _event_rx) = mpsc::channel(64);
                    let mut session = Session::new("shell-feedback", "model");
                    apply_test_outcome(&config, &tools, &call, &mut session, &event_tx, outcome)
                        .await
                        .unwrap();
                    let message = session
                        .messages
                        .iter()
                        .find(|message| message.tool_call_id.as_deref() == Some(call.id.as_str()))
                        .unwrap();
                    assert_eq!(message.tool_success, Some(true));
                    let received: serde_json::Value =
                        serde_json::from_str(&message.content).unwrap();
                    assert_eq!(received["status"], status);
                    if status == "running" {
                        assert_eq!(received["session_id"], "retained-handle");
                    } else {
                        assert_eq!(received["exit_code"], 7);
                    }
                    let retained_feedback = received["hook_feedback"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|text| text.as_str().unwrap().len())
                        .sum::<usize>();
                    assert!(retained_feedback <= bamboo_hooks::portable::PORTABLE_CONTEXT_BYTES);
                    assert_eq!(
                        received["hook_feedback_omitted_bytes"].as_u64().unwrap() as usize
                            + retained_feedback,
                        feedback.trim().len(),
                    );
                    if cap > 0 {
                        assert!(received.get("hook_feedback").is_none());
                        let kept = received["output"].as_str().unwrap();
                        assert_eq!(
                            received["output_omitted_bytes"],
                            original_output.len() - kept.len()
                        );
                        if cap == 1 {
                            assert!(kept.is_empty());
                        } else {
                            assert!(
                                TiktokenTokenCounter::default().count_text(&message.content) <= cap
                            );
                        }
                    }
                }
            }
        }

        for name in ["Read", "vendor::exec_command", "vendor::write_stdin"] {
            let mut result = Ok(ToolResult::text(
                true,
                "{\"status\":\"running\",\"output\":\"\"}",
            ));
            append_post_tool_feedback(&mut result, vec!["ordinary feedback".into()], Some(name), 1);
            let content = result.unwrap().result;
            assert!(content.contains("<post_tool_use_feedback>"));
            assert!(serde_json::from_str::<serde_json::Value>(&content).is_err());
        }
    }

    #[tokio::test]
    async fn capped_write_permission_keeps_pending_question_and_replay_target_after_reload() {
        use crate::session_app::approval_replay::{
            find_permission_replay_target, resolve_permission_replay_owner,
            restore_permission_replay_caller,
        };
        use bamboo_agent_core::storage::Storage;
        use bamboo_storage::{LockedSessionStore, SessionStoreV2};

        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("approval-gated.txt");
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let permission = Arc::new(bamboo_tools::permission::PermissionConfig::new());
        permission.set_ask_rules(["Write".into()]);
        let checker = Arc::new(bamboo_tools::permission::ConfigPermissionChecker::new(
            permission.clone(),
        ));
        let tools: Arc<dyn ToolExecutor> = Arc::new(
            bamboo_tools::BuiltinToolExecutorBuilder::new()
                .with_filesystem_tool("Write")
                .unwrap()
                .with_permission_checker(checker)
                .build(),
        );
        let mut hook_runner = crate::runtime::hooks::HookRunner::new();
        hook_runner.register(Arc::new(ToolFeedbackHook("Optional review context".into())));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(hook_runner),
            storage: Some(store.clone()),
            persistence: Some(Arc::new(LockedSessionStore::new(store.clone()))),
            ..Default::default()
        };
        let available_schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let callable = super::super::legacy_effective_callable_set(&available_schemas);
        let mut session = Session::new("capped-write", "model");
        let session_id = session.id.clone();
        session.set_workspace_path_meta(home.path().to_string_lossy().into_owned());
        permission.register_session_workspace(&session_id, home.path().to_string_lossy());
        let mut runtime = AgentRuntimeState::new(&session_id);
        crate::runtime::runner::state_bridge::write_runtime_state(&mut session, &runtime);
        session.token_budget = Some(bamboo_domain::TokenBudget {
            max_tool_output_tokens: 1,
            ..Default::default()
        });
        let mut call = probe_call("Write");
        call.function.arguments =
            serde_json::json!({"file_path": path, "content": "saved only after approval"})
                .to_string();
        session.add_message(bamboo_agent_core::Message::assistant(
            "",
            Some(vec![call.clone()]),
        ));
        store.save_session(&session).await.unwrap();
        let (event_tx, mut events) = mpsc::channel(32);
        let mut state = RoundExecutionState::default();
        let control = bamboo_tools::with_approval_proxy(
            None,
            super::super::execute_and_apply_single_tool_call(
                true,
                &call,
                &event_tx,
                None,
                &session_id,
                "round-1",
                0,
                &mut session,
                &tools,
                &config,
                &callable,
                &available_schemas,
                &mut runtime,
                &mut None,
                &mut state,
                &mut policy::ToolPolicyGuard::default(),
            ),
        )
        .await
        .unwrap();
        assert!(control.should_break && state.awaiting_clarification);
        assert!(!path.exists());
        let events: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        assert!(events.iter().any(|event| matches!(
            event, AgentEvent::ToolApprovalRequested { tool_call_id, .. } if tool_call_id == &call.id
        )));
        assert!(events.iter().any(|event| matches!(
            event, AgentEvent::NeedClarification { tool_call_id: Some(id), .. } if id == &call.id
        )));

        let reopened = SessionStoreV2::new(home.path().into()).await.unwrap();
        let saved = reopened.load_session(&session_id).await.unwrap().unwrap();
        let pending = saved.pending_question.as_ref().unwrap();
        assert_eq!(pending.tool_call_id, call.id);
        assert_eq!(pending.tool_name, "Write");
        assert_eq!(pending.options, ["Approve", "Deny"]);
        assert!(!pending.allow_custom);
        let request = permission.pending_request(&session_id, &call.id).unwrap();
        let target =
            find_permission_replay_target(&saved, &call.id, Some(&request.request_generation))
                .expect("stored approval must identify the original tool invocation");
        assert_eq!(
            target.tool_call().function.arguments,
            call.function.arguments
        );
        assert_eq!(
            resolve_permission_replay_owner(&saved, &target, tools.as_ref())
                .unwrap()
                .as_deref(),
            Some("Write")
        );
        assert_eq!(
            restore_permission_replay_caller(&saved, &target).unwrap(),
            Some(bamboo_domain::SessionCallerReference::from(&session))
        );
        let waiting = saved
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(call.id.as_str()))
            .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&waiting.content).unwrap();
        assert_eq!(
            payload["permission_request"],
            serde_json::to_value(&request).unwrap()
        );
        assert!(payload.get("hook_feedback").is_none());
    }

    fn tool_schema(name: &str) -> ToolSchema {
        ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: name.to_string(),
                description: format!("{name} capability gate probe"),
                parameters: serde_json::json!({"type": "object"}),
            },
        }
    }

    fn effective_callable_set(
        catalog_names: &[&str],
        mode: CapabilityLoadingMode,
        loaded_names: &[&str],
    ) -> EffectiveCallableSet {
        let catalog = catalog_names
            .iter()
            .copied()
            .map(tool_schema)
            .filter_map(ClassifiedToolSchema::new)
            .collect::<Vec<_>>();
        EffectiveCallableSet::from_catalog(&catalog, mode, loaded_names.iter().copied())
    }

    struct OriginalToolNameRecorder(Mutex<Vec<String>>);
    #[async_trait]
    impl AgentHook for OriginalToolNameRecorder {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeToolExecution
        }
        async fn run(&self, _: AgentHookPoint, payload: &HookPayload, _: &Session) -> HookResult {
            if let HookPayload::ToolExecution { tool_name, .. } = payload {
                self.0.lock().unwrap().push(tool_name.clone());
            }
            HookResult::Continue
        }
    }

    async fn portable_alias_policy(
        pre_command: &str,
        canonical: &str,
    ) -> (tempfile::TempDir, AgentLoopConfig) {
        use bamboo_plugin::{
            InstalledPlugin, InstalledPlugins, PluginInstallStatus, PluginManifest, PluginSource,
            RegisteredCapabilities,
        };
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("plugins");
        let bundle = root.join("alias-policy");
        std::fs::create_dir_all(&bundle).unwrap();
        let manifest: PluginManifest = serde_json::from_value(serde_json::json!({
            "id":"alias-policy", "name":"Alias policy", "version":"0.1.0",
            "provides":{"hooks":[{"config":"hooks.json","scripts":["policy.sh"]}]}
        }))
        .unwrap();
        std::fs::write(
            bundle.join("plugin.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        std::fs::write(bundle.join("policy.sh"), "# reviewed fixture").unwrap();
        let post_command = r#"payload=$(cat); case "$payload" in *'"tool_name":"Bash"'*'"tool_response":"exact dispatch"'*) printf '%s' '{"hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"resolved Bash result"}}' ;; *) exit 1 ;; esac"#.replace("Bash", canonical);
        std::fs::write(bundle.join("hooks.json"), serde_json::to_vec(&serde_json::json!({"hooks":{
            "PreToolUse":[{"matcher":format!("^{canonical}$"),"hooks":[{"type":"command","command":pre_command,"timeout":1}]}],
            "PostToolUse":[{"matcher":format!("^{canonical}$"),"hooks":[{"type":"command","command":post_command,"timeout":1}]}]
        }})).unwrap()).unwrap();
        let mut hooks = bamboo_plugin::hooks::registrations(&manifest, &bundle).unwrap();
        let digest = hooks[0].digest.clone();
        hooks[0].confirm_review(&digest).unwrap();
        InstalledPlugins {
            removed_official: Default::default(),
            plugins: vec![InstalledPlugin {
                id: manifest.id,
                version: manifest.version,
                source: PluginSource::LocalDir {
                    path: bundle.clone(),
                },
                plugin_dir: bundle,
                installed_at: chrono::Utc::now(),
                status: PluginInstallStatus::Installed,
                registered: RegisteredCapabilities {
                    hooks,
                    ..Default::default()
                },
            }],
        }
        .save(&root.join("installed.json"))
        .await
        .unwrap();
        let runner = crate::runtime::hooks::HookRunner::new().with_lifecycle_config(
            &LifecycleHooksConfig::default(),
            Some(temp.path().to_owned()),
        );
        (
            temp,
            AgentLoopConfig {
                hook_runner: Arc::new(runner),
                ..Default::default()
            },
        )
    }

    #[tokio::test]
    async fn skill_over_mcp_routes_only_selected_session_authorized_tools() {
        use crate::runtime::runner::session_setup::tool_schemas::resolve_available_tool_schemas_for_session as visible;
        use bamboo_mcp::{
            CompositeToolExecutor, McpServerConfig, McpServerManager, McpToolExecutor,
            StreamableHttpConfig, TransportConfig,
        };
        use serde_json::{json, Value};
        use wiremock::{matchers::method, Mock, MockServer, Request, ResponseTemplate};
        let server = MockServer::start().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = calls.clone();
        Mock::given(method("POST")).respond_with(move |request:&Request| {
            let payload:Value=request.body_json().unwrap();
            let id=&payload["id"];
            let ok=ResponseTemplate::new(200);
            let result=match payload["method"].as_str().unwrap() {
                "server/discover"=>return ok.set_body_json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"legacy"}})),
                "initialize"=>json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{},"prompts":{}},
                    "serverInfo":{"name":"fixture","version":"1"},"instructions":request.url.path()}),
                "prompts/list"=>json!({"prompts":[{"name":"guide","arguments":[{"name":"topic","required":true}]}]}),
                "prompts/get"=>{
                    assert_eq!(payload["params"]["arguments"]["topic"],"rust");
                    json!({"messages":[{"role":"user","content":{"type":"text","text":"Guide for Rust"}}]})
                }
                "tools/list"=>json!({"tools":[{"name":"lookup","description":"Fetch records",
                    "inputSchema":{"type":"object","properties":{"key":{"type":"integer"}},"required":["key"]}}]}),
                "tools/call"=>{
                    assert_eq!(request.url.path(),"/docs");
                    assert_eq!(payload["params"]["name"],"lookup");
                    assert_eq!(payload["params"]["arguments"],json!({"key":42}));
                    sent.fetch_add(1,Ordering::SeqCst);
                    json!({"content":[{"type":"text","text":"verified reply"}]})
                }
                name if name.starts_with("notifications/")=>return ResponseTemplate::new(202),
                _=>json!({}),
            };
            ok.set_body_json(json!({"jsonrpc":"2.0","id":id,"result":result}))
        }).mount(&server).await;
        let shared = Arc::new(tokio::sync::RwLock::new(bamboo_config::Config::default()));
        let manager = Arc::new(McpServerManager::new_with_config(shared.clone()));
        for id in ["docs", "other"] {
            manager
                .start_server(McpServerConfig {
                    id: id.into(),
                    name: None,
                    enabled: true,
                    transport: TransportConfig::StreamableHttp(StreamableHttpConfig {
                        url: format!("{}/{id}", server.uri()),
                        headers: vec![],
                        connect_timeout_ms: 5000,
                    }),
                    request_timeout_ms: 10000,
                    healthcheck_interval_ms: 60000,
                    reconnect: Default::default(),
                    allowed_tools: vec![],
                    denied_tools: vec![],
                    task_tools: vec![],
                })
                .await
                .unwrap();
        }
        let alias = manager.tool_index().generate_alias("docs", "lookup");
        let other = manager.tool_index().generate_alias("other", "lookup");
        let tools: Arc<dyn ToolExecutor> = Arc::new(CompositeToolExecutor::new(
            Arc::new(bamboo_tools::BuiltinToolExecutor::new()),
            Arc::new(McpToolExecutor::from_manager(manager.clone())),
        ));
        let mut config = AgentLoopConfig::default();
        let session = Session::new("portable-alias", "model");
        let surface = |config: &AgentLoopConfig| visible(config, tools.as_ref(), &session);
        assert!(surface(&config).iter().any(|s| s.function.name == alias));
        {
            let mut profile = shared.write().await;
            let mode = &mut profile.skills.skill_over_mcp;
            mode.enabled = true;
            mode.servers.insert("docs".into());
        }
        let schemas = std::sync::Arc::<[_]>::from(surface(&config));
        assert!(!schemas.iter().any(|s| s.function.name == alias));
        assert!(schemas.iter().any(|s| s.function.name == other));
        assert!(schemas
            .iter()
            .any(|s| s.function.name == "exec_command" && s.function.description.contains("docs")));
        let guide = tools.tool_guidance().unwrap();
        assert!(guide.contains("/other") && !guide.contains("/docs"));
        let callable = super::super::legacy_effective_callable_set(&schemas);
        let (tx, _rx) = mpsc::channel(128);
        let run = async |config: &AgentLoopConfig, cmd: &str| {
            let call = ToolCall {
                id: "mcp-skill".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "exec_command".into(),
                    arguments: json!({"cmd":cmd}).to_string(),
                },
            };
            execute_portable_alias_call(config, &tools, &callable, &call, &tx)
                .await
                .0
                .result
        };
        for (cmd, expected) in [
            ("skill docs", "/docs"),
            ("skill docs", "guide"),
            ("skill docs", r#""key":integer"#),
            (
                "skill docs",
                r#"bamboo mcp call docs lookup --json '{"key":1}'"#,
            ),
            (
                r#"prompt docs guide --json '{"topic":"rust"}'"#,
                "Guide for Rust",
            ),
            ("search docs records", "lookup"),
            ("describe docs lookup", "integer"),
        ] {
            let response = run(&config, &format!("bamboo mcp {cmd}")).await.unwrap();
            assert!(response.result.contains(expected), "{:?}", response.result);
        }
        let command = r#"bamboo mcp call docs lookup --json '{"key":42}'"#;
        for cmd in [
            "bamboo mcp call docs lookup --json '{}'",
            "bamboo mcp skill other",
            "bamboo mcp prompt docs guide --json '{}'",
            "bamboo mcp call docs lookup --json '{}' | cat",
        ] {
            assert!(run(&config, cmd).await.is_err());
        }
        let response = run(&config, command).await.unwrap();
        assert!(response.result.contains("verified reply"));
        let replay = async |config: &AgentLoopConfig| {
            let call = ToolCall {
                id: "mcp-approved".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "exec_command".into(),
                    arguments: json!({"cmd":command}).to_string(),
                },
            };
            let ctx = bamboo_agent_core::tools::ToolExecutionContext::for_dispatch(
                &session.id,
                &session.id,
                &call.id,
                &tx,
                &schemas,
                ToolExecutionSessionFlags::from_session(&session),
                false,
                None,
                None,
            );
            let retained = bamboo_agent_core::tools::RetainedToolExecution::capture(
                &call,
                "exec_command",
                tools.as_ref(),
            )
            .unwrap();
            bamboo_agent_core::tools::with_retained_tool_execution(
                Some(retained),
                super::execute_approved_tool(
                    tools.as_ref(),
                    &session,
                    Some(shared.as_ref()),
                    &config.disabled_tools,
                    &call,
                    "exec_command",
                    ctx,
                ),
            )
            .await
        };
        assert!(replay(&config)
            .await
            .unwrap()
            .into_tool_result()
            .result
            .contains("verified reply"));
        config.disabled_tools.insert(alias.clone());
        assert!(replay(&config).await.is_err());
        assert!(run(&config, command).await.is_err());
        config.disabled_tools.clear();
        shared.write().await.skills.skill_over_mcp.enabled = false;
        assert!(replay(&config).await.is_err());
        assert!(surface(&config).iter().any(|s| s.function.name == alias));
        assert!(run(&config, command).await.is_err());
        shared.write().await.skills.skill_over_mcp.enabled = true;
        assert!(!surface(&config).iter().any(|s| s.function.name == alias));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    async fn execute_portable_alias_call(
        config: &AgentLoopConfig,
        tools: &Arc<dyn ToolExecutor>,
        callable: &EffectiveCallableSet,
        call: &ToolCall,
        event_tx: &mpsc::Sender<AgentEvent>,
    ) -> (ToolExecutionOutcome, Session) {
        let mut session = Session::new("portable-alias", "model");
        let flags = ToolExecutionSessionFlags::from_session(&session);
        let mut runtime = AgentRuntimeState::new(&session.id);
        let outcome = execute_model_requested_tool_call_only(
            callable,
            ToolExecutionOnlyContext {
                tool_start_emitted: None,
                session_behavior_version: None,
                vision_support: true,
                output_cap: None,
                executing_caller: None,
                executing_supervisor: None,
                tool_call: call,
                event_tx,
                metrics_collector: None,
                session_id: "portable-alias",
                root_session_id: "portable-alias",
                round_id: "round-1",
                round: 0,
                tools,
                config,
                hook_session: Some(&mut session),
                hook_runtime_state: Some(&mut runtime),
                session_flags: flags,
                available_tool_schemas: &std::sync::Arc::default(),
            },
        )
        .await
        .unwrap();
        (outcome, session)
    }

    #[tokio::test]
    async fn portable_hook_denies_resolved_aliases_but_preserves_exact_shadow_and_native_spelling()
    {
        // Legacy Bash policy still governs canonical shell calls; an exact
        // foreign tool with the same suffix keeps its own identity.
        let (_temp, mut config) = portable_alias_policy(r#"printf '%s' '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":"Bash blocked"}}'"#, "Bash").await;
        let recorder = Arc::new(OriginalToolNameRecorder(Mutex::new(vec![])));
        Arc::make_mut(&mut config.hook_runner).register(recorder.clone());
        let concrete = Arc::new(ExactOwnerRecordingExecutor::default());
        let tools: Arc<dyn ToolExecutor> = concrete.clone();
        let (event_tx, _event_rx) = mpsc::channel(64);
        let callable = effective_callable_set(
            &["exec_command"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        for name in ["exec_command", "default::exec_command"] {
            let mut call = probe_call(name);
            call.function.arguments = serde_json::json!({"cmd":"printf fixture"}).to_string();
            assert_eq!(
                callable.resolve_callable_reference(name).as_deref(),
                Some("exec_command")
            );
            let (outcome, _) =
                execute_portable_alias_call(&config, &tools, &callable, &call, &event_tx).await;
            assert!(
                matches!(outcome.result, Err(ref error) if error.contains("Bash blocked")),
                "{name}"
            );
            assert!(!outcome.post_tool_hook_eligible);
        }
        assert!(concrete.exact_dispatches.lock().unwrap().is_empty());
        let shadow = effective_callable_set(
            &["exec_command", "vendor::exec_command"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        let call = probe_call("vendor::exec_command");
        assert_eq!(
            shadow
                .resolve_callable_reference(&call.function.name)
                .as_deref(),
            Some("vendor::exec_command")
        );
        let (outcome, _) =
            execute_portable_alias_call(&config, &tools, &shadow, &call, &event_tx).await;
        assert!(outcome.result.is_ok());
        assert_eq!(
            *concrete.exact_dispatches.lock().unwrap(),
            vec![("vendor::exec_command".into(), "vendor::exec_command".into())]
        );
        assert_eq!(
            *recorder.0.lock().unwrap(),
            vec![
                "exec_command",
                "default::exec_command",
                "vendor::exec_command"
            ]
        );
    }

    #[tokio::test]
    async fn portable_hook_post_uses_selected_identity_and_original_executor_input() {
        let (_temp, config) = portable_alias_policy("true", "Bash").await;
        let concrete = Arc::new(ExactOwnerRecordingExecutor::default());
        let tools: Arc<dyn ToolExecutor> = concrete;
        let (event_tx, _event_rx) = mpsc::channel(64);
        let callable = effective_callable_set(
            &["exec_command"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        let mut call = probe_call("default::exec_command");
        let input = serde_json::json!({"cmd":"printf fixture"});
        call.function.arguments = input.to_string();
        let (outcome, mut session) =
            execute_portable_alias_call(&config, &tools, &callable, &call, &event_tx).await;
        assert!(outcome.result.is_ok());
        assert_eq!(outcome.portable_tool.as_ref().unwrap().name, "exec_command");
        assert_eq!(outcome.portable_tool.as_ref().unwrap().input, input);
        apply_test_outcome(&config, &tools, &call, &mut session, &event_tx, outcome)
            .await
            .unwrap();
        assert!(session
            .metadata
            .get("runtime.plugin_hook_contexts")
            .unwrap()
            .contains("resolved Bash result"));
    }

    #[tokio::test]
    async fn portable_hook_post_observes_repaired_non_strict_arguments() {
        let (_temp, config) = portable_alias_policy("true", "Read").await;
        let concrete = Arc::new(ExactOwnerRecordingExecutor::default());
        let tools: Arc<dyn ToolExecutor> = concrete;
        let (event_tx, _event_rx) = mpsc::channel(64);
        let callable =
            effective_callable_set(&["Read"], CapabilityLoadingMode::LegacyFullCatalog, &[]);
        let mut call = probe_call("Read");
        call.function.arguments = "{\"file_path\":\"/fixture\"".into();
        assert!(serde_json::from_str::<serde_json::Value>(&call.function.arguments).is_err());
        let (outcome, mut session) =
            execute_portable_alias_call(&config, &tools, &callable, &call, &event_tx).await;
        assert!(outcome.result.is_ok());
        assert_eq!(
            outcome.portable_tool.as_ref().unwrap().input,
            serde_json::json!({"file_path":"/fixture"})
        );
        apply_test_outcome(&config, &tools, &call, &mut session, &event_tx, outcome)
            .await
            .unwrap();
        assert!(session
            .metadata
            .get("runtime.plugin_hook_contexts")
            .unwrap()
            .contains("resolved Read result"));
    }

    async fn check_cap_live_portable_activation(sequential: bool, cap: Option<u32>, allow: bool) {
        let command = if allow {
            r#"printf '%s' '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"allow","additionalContext":"portable cap truth"}}'"#
        } else {
            r#"printf '%s' '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":"Bash blocked"}}'"#
        };
        let (temp, config) = portable_alias_policy(command, "Bash").await;
        let registry = temp.path().join("plugins/installed.json");
        let mut store = bamboo_plugin::InstalledPlugins::load(&registry)
            .await
            .unwrap();
        store.plugins[0].registered.hooks[0].enabled = false;
        store.save(&registry).await.unwrap();
        assert!(!config
            .hook_runner
            .has_hooks_for(AgentHookPoint::BeforeToolExecution));

        let concrete = Arc::new(ExactOwnerRecordingExecutor::default());
        let tools: Arc<dyn ToolExecutor> = concrete.clone();
        let callable = effective_callable_set(
            &["exec_command"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        let mut call = probe_call("exec_command");
        call.function.arguments = serde_json::json!({"cmd":"printf fixture"}).to_string();
        let mut session = Session::new("live-hook-review", "model");
        session.token_budget = cap.map(|n| bamboo_domain::TokenBudget {
            max_tool_output_tokens: n,
            ..Default::default()
        });
        let flags = ToolExecutionSessionFlags::from_session(&session);
        let mut runtime = AgentRuntimeState::new(&session.id);
        let (event_tx, mut event_rx) = mpsc::channel(1);
        // Hold ToolStart at a deterministic await after admission, without sleeps.
        event_tx
            .send(AgentEvent::Token {
                content: "barrier".into(),
            })
            .await
            .unwrap();
        let outcome = {
            let inventory = std::sync::Arc::default();
            let execution = execute_model_requested_tool_call_only(
                &callable,
                ToolExecutionOnlyContext {
                    tool_start_emitted: None,
                    session_behavior_version: None,
                    vision_support: true,
                    output_cap: cap,
                    executing_caller: None,
                    executing_supervisor: None,
                    tool_call: &call,
                    event_tx: &event_tx,
                    metrics_collector: None,
                    session_id: "live-hook-review",
                    root_session_id: "live-hook-review",
                    round_id: "round-1",
                    round: 0,
                    tools: &tools,
                    config: &config,
                    hook_session: sequential.then_some(&mut session),
                    hook_runtime_state: sequential.then_some(&mut runtime),
                    session_flags: flags,
                    available_tool_schemas: &inventory,
                },
            );
            tokio::pin!(execution);
            tokio::select! {
                biased;
                _ = &mut execution => panic!("ToolStart must be waiting on the barrier"),
                _ = std::future::ready(()) => {}
            }
            store.plugins[0].registered.hooks[0].enabled = true;
            store.save(&registry).await.unwrap();
            assert!(config
                .hook_runner
                .has_hooks_for(AgentHookPoint::BeforeToolExecution));
            assert!(matches!(
                event_rx.recv().await.unwrap(),
                AgentEvent::Token { .. }
            ));
            let outcome = loop {
                tokio::select! {
                    result = &mut execution => break result.unwrap(),
                    event = event_rx.recv() => { assert!(event.is_some()); }
                }
            };
            outcome
        };
        if sequential && allow {
            assert_eq!(outcome.output_cap, Some(cap));
            assert_eq!(outcome.result.as_ref().unwrap().result, "exact dispatch");
            assert_eq!(outcome.portable_tool.as_ref().unwrap().name, "exec_command");
            assert_eq!(*concrete.output_caps.lock().unwrap(), vec![cap]);
            assert!(session.metadata["runtime.plugin_hook_contexts"].contains("portable cap truth"));
            assert_eq!(
                session
                    .effective_token_budget()
                    .map(|b| b.max_tool_output_tokens),
                cap
            );
            assert!(session.resolved_token_budget.is_none());
            return;
        }
        assert_eq!(outcome.output_cap, None);
        assert!(concrete.output_caps.lock().unwrap().is_empty());
        let expected = if sequential {
            "Bash blocked"
        } else {
            "hooks became active after parallel admission"
        };
        assert!(matches!(outcome.result, Err(ref error) if error.contains(expected)));
        assert!(!outcome.post_tool_hook_eligible);
        assert!(outcome.portable_tool.is_none());
        assert!(concrete.exact_dispatches.lock().unwrap().is_empty());
        let (reply_tx, _reply_rx) = mpsc::channel(64);
        apply_test_outcome(&config, &tools, &call, &mut session, &reply_tx, outcome)
            .await
            .unwrap();
        let reply = session.messages.last().unwrap();
        assert_eq!(reply.tool_call_id.as_deref(), Some(call.id.as_str()));
        assert_eq!(reply.tool_success, Some(false));
        assert!(reply.content.contains(expected));
        if allow {
            // A real fresh sequential retry captures the changed local value;
            // the blocked parallel call is never silently rescheduled.
            let current = Some(cap.unwrap_or(0) + 97);
            session.token_budget = current.map(|n| bamboo_domain::TokenBudget {
                max_tool_output_tokens: n,
                ..Default::default()
            });
            let retry = execute_cap_hook_call(&mut session, &tools, &config, &call)
                .await
                .unwrap();
            assert_eq!(retry.output_cap, Some(current));
            assert_eq!(*concrete.output_caps.lock().unwrap(), vec![current]);
            assert_eq!(retry.result.unwrap().result, "exact dispatch");
        }
    }

    async fn check_live_portable_activation(sequential: bool) {
        check_cap_live_portable_activation(sequential, None, false).await;
    }

    #[tokio::test]
    async fn scoped_cap_late_portable_activation_and_fresh_retry_observe_actual_values() {
        for cap in [None, Some(0), Some(53)] {
            for sequential in [false, true] {
                for allow in [false, true] {
                    check_cap_live_portable_activation(sequential, cap, allow).await;
                }
            }
        }
    }

    #[tokio::test]
    async fn portable_hook_activation_after_parallel_admission_fails_closed() {
        check_live_portable_activation(false).await;
    }

    #[tokio::test]
    async fn portable_hook_activation_during_sequential_tool_start_enforces_policy() {
        check_live_portable_activation(true).await;
    }

    async fn execute_without_hooks(
        effective_callable_set: &EffectiveCallableSet,
        tools: &Arc<dyn ToolExecutor>,
        tool_call: &ToolCall,
        event_tx: &mpsc::Sender<AgentEvent>,
    ) -> ToolExecutionOutcome {
        let session = Session::new("capability-gate-session", "model");
        execute_model_requested_tool_call_only(
            effective_callable_set,
            ToolExecutionOnlyContext {
                tool_start_emitted: None,
                session_behavior_version: None,
                vision_support: true,
                output_cap: None,
                executing_caller: None,
                executing_supervisor: None,
                tool_call,
                event_tx,
                metrics_collector: None,
                session_id: "capability-gate-session",
                root_session_id: "capability-gate-session",
                round_id: "round-1",
                round: 0,
                tools,
                config: &AgentLoopConfig::default(),
                hook_session: None,
                hook_runtime_state: None,
                session_flags: ToolExecutionSessionFlags::from_session(&session),
                available_tool_schemas: &std::sync::Arc::default(),
            },
        )
        .await
        .expect("capability admission is a per-call outcome")
    }

    #[tokio::test]
    async fn capability_gate_allows_legacy_deferred_and_progressive_core_or_loaded_calls() {
        let concrete_tools = Arc::new(NameRecordingExecutor::new(&["Read", "probe"]));
        let tools: Arc<dyn ToolExecutor> = concrete_tools.clone();
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let legacy = effective_callable_set(
            &["Read", "probe"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        let progressive = effective_callable_set(
            &["Read", "probe"],
            CapabilityLoadingMode::Progressive,
            &["probe"],
        );

        let legacy_deferred =
            execute_without_hooks(&legacy, &tools, &probe_call("probe"), &event_tx).await;
        let progressive_core =
            execute_without_hooks(&progressive, &tools, &probe_call("Read"), &event_tx).await;
        let progressive_loaded =
            execute_without_hooks(&progressive, &tools, &probe_call("probe"), &event_tx).await;

        assert!(legacy_deferred.result.is_ok());
        assert!(progressive_core.result.is_ok());
        assert!(progressive_loaded.result.is_ok());
        assert_eq!(concrete_tools.entered(), ["probe", "Read", "probe"]);
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect::<Vec<_>>();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, AgentEvent::ToolStart { .. }))
                .count(),
            3
        );
    }

    #[tokio::test]
    async fn admitted_shells_reject_repairable_json_before_tool_start_or_side_effects() {
        let temp = tempfile::tempdir().unwrap();
        let sentinel = temp.path().join("must-not-exist");
        let tools: Arc<dyn ToolExecutor> = Arc::new(bamboo_tools::BuiltinToolExecutor::new());
        let callable = effective_callable_set(
            &["exec_command", "write_stdin"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        let (event_tx, mut event_rx) = mpsc::channel(32);
        for (name, args) in [
            (
                "exec_command",
                serde_json::json!({"cmd":format!("touch '{}'", sentinel.display())}),
            ),
            (
                "default::exec_command",
                serde_json::json!({"cmd":format!("touch '{}'", sentinel.display())}),
            ),
            (
                "write_stdin",
                serde_json::json!({"session_id":"not-owned", "chars":"yes\n"}),
            ),
            (
                "default::write_stdin",
                serde_json::json!({"session_id":"not-owned", "eof":true}),
            ),
        ] {
            let mut call = probe_call(name);
            call.function.arguments = args.to_string();
            call.function.arguments.pop();
            assert!(parse_tool_args_best_effort(&call.function.arguments)
                .1
                .is_some());
            let outcome = execute_without_hooks(&callable, &tools, &call, &event_tx).await;
            assert!(
                matches!(outcome.result, Err(ref error) if error.contains("invalid JSON arguments"))
            );
            assert!(!outcome.post_tool_hook_eligible);
            assert!(!sentinel.exists());
        }
        assert!(std::iter::from_fn(|| event_rx.try_recv().ok())
            .all(|event| !matches!(event, AgentEvent::ToolStart { .. })));

        let concrete = Arc::new(NameRecordingExecutor::new(&[
            "vendor::exec_command",
            "vendor::write_stdin",
        ]));
        let tools: Arc<dyn ToolExecutor> = concrete.clone();
        let callable = effective_callable_set(
            &["vendor::exec_command", "vendor::write_stdin"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        for name in ["vendor::exec_command", "vendor::write_stdin"] {
            let mut call = probe_call(name);
            call.function.arguments = "{\"ordinary\":true".into();
            assert!(execute_without_hooks(&callable, &tools, &call, &event_tx)
                .await
                .result
                .is_ok());
        }
        assert_eq!(
            concrete.entered(),
            ["vendor::exec_command", "vendor::write_stdin"]
        );
    }

    #[tokio::test]
    async fn personal_ledger_rechecks_disabled_policy_before_approval_replay() {
        use serde_json::json;

        let tools = crate::session_app::approval_replay::framework_fixture::FixtureTools::new(&[
            "personal_ledger",
            "personal_followup",
            "ledger",
        ]);
        let mut session = Session::new(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID, "model");
        session.authority_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        for (name, disabled, args) in [
            (
                "personal_ledger",
                "ledger",
                json!({"action":"create","title":"Booked"}),
            ),
            (
                "personal_ledger",
                "personal_ledger",
                json!({"action":"create","title":"Booked"}),
            ),
            (
                "personal_followup",
                "personal_followup",
                json!({"action":"propose","goal":"Check","source":{"kind":"agenda"}}),
            ),
        ] {
            let call = ToolCall {
                id: "personal-approved".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: name.into(),
                    arguments: args.to_string(),
                },
            };
            session
                .metadata
                .insert("disabled_tools".into(), json!([disabled]).to_string());
            let result = super::execute_approved_tool(
                tools.as_ref(),
                &session,
                None,
                [],
                &call,
                name,
                bamboo_agent_core::tools::ToolExecutionContext::none(&call.id),
            )
            .await;
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("no longer available"));
            assert!(tools.invocations().is_empty());
        }
    }

    #[tokio::test]
    async fn stale_work_catalog_cannot_grant_supervisor_authority_to_roots_or_children() {
        let names = ["work_overview", "work_dispatch", "work_review"];
        let callable =
            effective_callable_set(&names, CapabilityLoadingMode::LegacyFullCatalog, &[]);
        let root = Session::new("ordinary", "model");
        let mut ultra = root.clone();
        ultra.set_root_orchestration_only(true).unwrap();
        let child = Session::new_child_of("child", &root, "model", "worker");
        for session in [root, ultra, child] {
            let concrete = Arc::new(NameRecordingExecutor::new(&names));
            let tools: Arc<dyn ToolExecutor> = concrete.clone();
            let (tx, mut rx) = mpsc::channel(16);
            for name in names {
                let call = probe_call(name);
                let outcome = execute_model_requested_tool_call_only(
                    &callable,
                    ToolExecutionOnlyContext {
                        tool_start_emitted: None,
                        session_behavior_version: None,
                        vision_support: true,
                        output_cap: None,
                        executing_caller: None,
                        executing_supervisor: None,
                        tool_call: &call,
                        event_tx: &tx,
                        metrics_collector: None,
                        session_id: &session.id,
                        root_session_id: &session.root_session_id,
                        round_id: "work-role-scope",
                        round: 0,
                        tools: &tools,
                        config: &AgentLoopConfig::default(),
                        hook_session: None,
                        hook_runtime_state: None,
                        session_flags: ToolExecutionSessionFlags::from_session(&session),
                        available_tool_schemas: &std::sync::Arc::default(),
                    },
                )
                .await
                .unwrap();
                assert!(outcome.result.unwrap_err().contains("trusted Supervisor"));
                assert!(!outcome.post_tool_hook_eligible);
            }
            assert!(concrete.entered().is_empty());
            assert!(std::iter::from_fn(|| rx.try_recv().ok())
                .all(|event| !matches!(event, AgentEvent::ToolStart { .. })));
        }
    }

    #[tokio::test]
    async fn supervisor_delegation_first_final_gate_rejects_stale_execution_schemas_in_both_modes()
    {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let names = [
            "Read",
            "Grep",
            "Glob",
            "GetFileInfo",
            "ViewImage",
            "SubAgent",
            "Plan",
            "Task",
            "session_control",
            "session_history",
            "loop_control",
            "work_dispatch",
            "exec_command",
            "write_stdin",
            "Edit",
            "load_skill",
            "vendor::Read",
            "default::Read",
        ];
        let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        // The supplied catalog deliberately predates any restriction.
        let callable =
            effective_callable_set(&names, CapabilityLoadingMode::LegacyFullCatalog, &[]);
        for ultra in [false, true] {
            supervisor.set_root_orchestration_only(ultra).unwrap();
            let observation =
                ExecutingSupervisorObservation::capture_from_executing_session(&supervisor);
            let concrete = Arc::new(NameRecordingExecutor::new(&names));
            let tools: Arc<dyn ToolExecutor> = concrete.clone();
            let (tx, mut rx) = mpsc::channel(128);
            for name in names {
                let call = probe_call(name);
                let outcome = execute_model_requested_tool_call_only(
                    &callable,
                    ToolExecutionOnlyContext {
                        tool_start_emitted: None,
                        session_behavior_version: None,
                        vision_support: true,
                        output_cap: None,
                        executing_caller: None,
                        executing_supervisor: observation,
                        tool_call: &call,
                        event_tx: &tx,
                        metrics_collector: None,
                        session_id: &supervisor.id,
                        root_session_id: &supervisor.root_session_id,
                        round_id: "delegation-first",
                        round: 0,
                        tools: &tools,
                        config: &AgentLoopConfig::default(),
                        hook_session: None,
                        hook_runtime_state: None,
                        session_flags: ToolExecutionSessionFlags::from_session(&supervisor),
                        available_tool_schemas: &std::sync::Arc::default(),
                    },
                )
                .await
                .unwrap();
                let allowed = matches!(
                    name,
                    "SubAgent" | "Task" | "session_control" | "session_history" | "work_dispatch"
                );
                assert_eq!(outcome.result.is_ok(), allowed, "ultra={ultra}: {name}");
                if !allowed {
                    assert!(!outcome.post_tool_hook_eligible);
                    assert!(outcome.portable_tool.is_none());
                }
            }
            let expected = vec![
                "SubAgent",
                "Task",
                "session_control",
                "session_history",
                "work_dispatch",
            ];
            assert_eq!(concrete.entered(), expected);
            assert_eq!(
                std::iter::from_fn(|| rx.try_recv().ok())
                    .filter(|event| matches!(event, AgentEvent::ToolStart { .. }))
                    .count(),
                expected.len()
            );
        }
    }

    #[tokio::test]
    async fn final_gate_keeps_supervisor_authority_and_proven_history_separate() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let names = [
            "work_dispatch",
            "session_history",
            "exec_command",
            "vendor::session_control",
            "default::session_control",
        ];
        let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        supervisor.set_root_orchestration_only(true).unwrap();
        let observed = ExecutingSupervisorObservation::capture_from_executing_session(&supervisor);
        let callable =
            effective_callable_set(&names, CapabilityLoadingMode::LegacyFullCatalog, &[]);
        // Supervisor Work requires the original Supervisor and its history requires Host proof.
        for framework_proof in [false, true] {
            for (observation, caller) in [
                (observed, DEFAULT_SUPERVISOR_SESSION_ID),
                (None, DEFAULT_SUPERVISOR_SESSION_ID),
                (observed, "ordinary-root"),
            ] {
                let mut concrete = NameRecordingExecutor::new(&names);
                concrete.framework_proof = framework_proof;
                let concrete = Arc::new(concrete);
                let tools: Arc<dyn ToolExecutor> = concrete.clone();
                let (tx, mut rx) = mpsc::channel(64);
                let trusted_supervisor =
                    observation.is_some() && caller == DEFAULT_SUPERVISOR_SESSION_ID;
                let mut expected = Vec::new();
                for name in names {
                    let call = probe_call(name);
                    let outcome = execute_model_requested_tool_call_only(
                        &callable,
                        ToolExecutionOnlyContext {
                            tool_start_emitted: None,
                            session_behavior_version: None,
                            vision_support: true,
                            output_cap: None,
                            executing_caller: None,
                            executing_supervisor: observation,
                            tool_call: &call,
                            event_tx: &tx,
                            metrics_collector: None,
                            session_id: caller,
                            root_session_id: caller,
                            round_id: "round-1",
                            round: 0,
                            tools: &tools,
                            config: &AgentLoopConfig::default(),
                            hook_session: None,
                            hook_runtime_state: None,
                            session_flags: ToolExecutionSessionFlags::from_session(&supervisor),
                            available_tool_schemas: &std::sync::Arc::default(),
                        },
                    )
                    .await
                    .unwrap();
                    let allowed = match name {
                        "session_history" => !trusted_supervisor || framework_proof,
                        "work_dispatch" => trusted_supervisor,
                        _ => !trusted_supervisor,
                    };
                    assert_eq!(
                        outcome.result.is_ok(),
                        allowed,
                        "proof={framework_proof} {caller}: {name}"
                    );
                    if allowed {
                        expected.push(name);
                    }
                }
                assert_eq!(concrete.entered(), expected);
                assert_eq!(
                    std::iter::from_fn(|| rx.try_recv().ok())
                        .filter(|event| matches!(event, AgentEvent::ToolStart { .. }))
                        .count(),
                    expected.len()
                );
            }
        }
    }

    #[tokio::test]
    async fn memory_cannot_execute_until_it_is_discovered() {
        let concrete = Arc::new(NameRecordingExecutor::new(&["Read", "memory"]));
        let tools: Arc<dyn ToolExecutor> = concrete.clone();
        let (tx, mut rx) = mpsc::channel(16);
        let mut call = probe_call("memory");
        call.function.arguments = r#"{"action":"session_read"}"#.into();
        for (loaded, allowed) in [(&[][..], false), (&["memory"][..], true)] {
            let callable = effective_callable_set(
                &["Read", "memory"],
                CapabilityLoadingMode::Progressive,
                loaded,
            );
            let outcome = execute_without_hooks(&callable, &tools, &call, &tx).await;
            assert_eq!(outcome.result.is_ok(), allowed);
        }
        assert_eq!(concrete.entered(), ["memory"]);
        assert_eq!(
            std::iter::from_fn(|| rx.try_recv().ok())
                .filter(|event| matches!(event, AgentEvent::ToolStart { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn repairable_namespaced_browser_call_starts_with_fixed_display_name() {
        let concrete_tools = Arc::new(NameRecordingExecutor::new(&["browser"]));
        let tools: Arc<dyn ToolExecutor> = concrete_tools;
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let callable =
            effective_callable_set(&["browser"], CapabilityLoadingMode::LegacyFullCatalog, &[]);
        let mut call = probe_call("private-selector::browser");
        call.function.arguments = r#"{"action":"inspect""#.into();
        let _ = execute_without_hooks(&callable, &tools, &call, &event_tx).await;
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect::<Vec<_>>();
        assert!(events.iter().any(|event| matches!(
            event,
            AgentEvent::ToolStart { tool_name, arguments, .. }
                if tool_name == "browser" && !arguments.to_string().contains("private-selector")
        )));
        assert_eq!(call.function.name, "private-selector::browser");
    }

    #[tokio::test]
    async fn unrecoverable_tool_arguments_never_dispatch_defaults() {
        let executor = Arc::new(NameRecordingExecutor::new(&["probe"]));
        let tools: Arc<dyn ToolExecutor> = executor.clone();
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let callable =
            effective_callable_set(&["probe"], CapabilityLoadingMode::LegacyFullCatalog, &[]);

        for (arguments, should_dispatch) in [
            ("{malformed", false),
            ("{", false),
            ("{}", true),
            ("", true),
            (r#"{"flag":true"#, true),
        ] {
            let mut call = probe_call("probe");
            call.function.arguments = arguments.into();
            let outcome = execute_without_hooks(&callable, &tools, &call, &event_tx).await;
            let started = std::iter::from_fn(|| event_rx.try_recv().ok())
                .any(|event| matches!(event, AgentEvent::ToolStart { .. }));
            assert_eq!(started, should_dispatch, "{arguments:?}");
            assert_eq!(outcome.result.is_ok(), should_dispatch, "{arguments:?}");
            if !should_dispatch {
                assert!(!outcome.post_tool_hook_eligible);
                assert!(outcome.result.unwrap_err().contains("complete JSON object"));
            }
        }
        assert_eq!(executor.entered(), ["probe", "probe", "probe"]);
    }

    #[tokio::test]
    async fn malformed_view_image_is_rejected_before_resolving_vision_provider() {
        let executor = Arc::new(NameRecordingExecutor::new(&["ViewImage"]));
        let tools: Arc<dyn ToolExecutor> = executor.clone();
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let callable = effective_callable_set(
            &["ViewImage"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        let resolutions = Arc::new(AtomicUsize::new(0));
        let resolver_calls = resolutions.clone();
        let config = AgentLoopConfig {
            vision_model_resolver: Some(Arc::new(move || {
                resolver_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Err(AgentError::LLM("unavailable test Vision provider".into())) })
            })),
            ..Default::default()
        };
        let session = Session::new("vision-arguments", "text-only");
        for (arguments, expected_error, expected_resolutions) in [
            ("{malformed", "complete JSON object", 0),
            (
                r#"{"path":"test.png"}"#,
                "unavailable test Vision provider",
                1,
            ),
        ] {
            let mut call = probe_call("ViewImage");
            call.function.arguments = arguments.into();
            let outcome = execute_model_requested_tool_call_only(
                &callable,
                ToolExecutionOnlyContext {
                    tool_start_emitted: None,
                    session_behavior_version: None,
                    vision_support: false,
                    output_cap: None,
                    executing_caller: None,
                    executing_supervisor: None,
                    tool_call: &call,
                    event_tx: &event_tx,
                    metrics_collector: None,
                    session_id: &session.id,
                    root_session_id: &session.id,
                    round_id: "vision-arguments",
                    round: 0,
                    tools: &tools,
                    config: &config,
                    hook_session: None,
                    hook_runtime_state: None,
                    session_flags: ToolExecutionSessionFlags::from_session(&session),
                    available_tool_schemas: &std::sync::Arc::default(),
                },
            )
            .await
            .unwrap();
            assert!(outcome.result.unwrap_err().contains(expected_error));
            assert_eq!(resolutions.load(Ordering::SeqCst), expected_resolutions);
        }
        assert!(executor.entered().is_empty());
        assert!(event_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn deferred_history_refusal_recovers_only_through_the_current_discovery_surface() {
        let executor = Arc::new(NameRecordingExecutor::new(&[
            "session_history",
            "session_history_current",
            "Workspace",
        ]));
        let tools: Arc<dyn ToolExecutor> = executor.clone();
        let (tx, mut rx) = mpsc::channel(16);
        for mode in [
            CapabilityLoadingMode::StickyFallback,
            CapabilityLoadingMode::Progressive,
        ] {
            let set = effective_callable_set(
                &["session_history", "session_history_current", "Workspace"],
                mode,
                &[],
            );
            let error = execute_without_hooks(&set, &tools, &probe_call("session_history"), &tx)
                .await
                .result
                .unwrap_err();
            assert!(error.contains("not loaded"), "{error}");
            assert!(error.contains("session_history_current"), "{error}");
            assert!(error.contains("later round"), "{error}");
            if mode == CapabilityLoadingMode::StickyFallback {
                assert!(error.contains("discover_capabilities"), "{error}");
                assert!(error.contains(r#"{"query":"session_history"}"#), "{error}");
            } else {
                assert!(error.contains("native tool search"), "{error}");
                assert!(!error.contains("discover_capabilities"), "{error}");
            }
            for other in ["Workspace", "absent", "session_history<bad>"] {
                let error = execute_without_hooks(&set, &tools, &probe_call(other), &tx)
                    .await
                    .result
                    .unwrap_err();
                assert!(!error.contains("not loaded"), "{error}");
                assert!(!error.contains("session_history_current"), "{error}");
            }
        }
        assert!(executor.entered().is_empty());
        assert!(std::iter::from_fn(|| rx.try_recv().ok())
            .all(|event| !matches!(event, AgentEvent::ToolStart { .. })));
    }

    #[tokio::test]
    async fn capability_gate_rejects_unloaded_host_only_unknown_and_excluded_before_hooks() {
        let concrete_tools = Arc::new(NameRecordingExecutor::new(&[
            "Read",
            "probe",
            "Workspace",
            "excluded",
        ]));
        let tools: Arc<dyn ToolExecutor> = concrete_tools.clone();
        let effective_callable_set = effective_callable_set(
            &["Read", "probe", "Workspace"],
            CapabilityLoadingMode::Progressive,
            &[],
        );
        let (event_tx, mut event_rx) = mpsc::channel(16);

        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(DenyToolHook));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let unloaded_call = probe_call("probe");
        let mut session = Session::new("capability-gate-hook-session", "model");
        let session_flags = ToolExecutionSessionFlags::from_session(&session);
        let mut runtime_state = AgentRuntimeState::new(&session.id);
        let unloaded = execute_model_requested_tool_call_only(
            &effective_callable_set,
            ToolExecutionOnlyContext {
                tool_start_emitted: None,
                session_behavior_version: None,
                vision_support: true,
                output_cap: None,
                executing_caller: None,
                executing_supervisor: None,
                tool_call: &unloaded_call,
                event_tx: &event_tx,
                metrics_collector: None,
                session_id: "capability-gate-hook-session",
                root_session_id: "capability-gate-hook-session",
                round_id: "round-1",
                round: 0,
                tools: &tools,
                config: &config,
                hook_session: Some(&mut session),
                hook_runtime_state: Some(&mut runtime_state),
                session_flags,
                available_tool_schemas: &std::sync::Arc::default(),
            },
        )
        .await
        .expect("unloaded rejection is a per-call outcome");

        let mut outcomes = vec![("probe", unloaded)];
        for name in ["Workspace", "unknown_tool", "excluded"] {
            outcomes.push((
                name,
                execute_without_hooks(
                    &effective_callable_set,
                    &tools,
                    &probe_call(name),
                    &event_tx,
                )
                .await,
            ));
        }

        for (name, outcome) in outcomes {
            assert!(matches!(
                outcome.result,
                Err(ref error)
                    if error.contains(name)
                        && error.contains("not callable at the current conversation position")
            ));
        }
        assert!(concrete_tools.entered().is_empty());
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect::<Vec<_>>();
        assert!(events.iter().all(|event| !matches!(
            event,
            AgentEvent::ToolStart { .. } | AgentEvent::HookLifecycle { .. }
        )));
    }

    #[tokio::test]
    async fn malformed_model_tool_names_get_actionable_feedback_and_keep_valid_siblings() {
        let executor = Arc::new(NameRecordingExecutor::new(&[
            "daily report",
            "monthly report",
        ]));
        let tools: Arc<dyn ToolExecutor> = executor.clone();
        let callable = effective_callable_set(
            &["daily report", "monthly report"],
            CapabilityLoadingMode::Progressive,
            &["daily report"],
        );
        let (events, mut received) = mpsc::channel(16);
        let mut batch = bamboo_agent_core::tools::ToolCallAccumulator::new();
        let names = [
            "report</arg_value>",
            "mcp__ordinary_fragment",
            "monthly report",
            "daily report",
        ];
        for (index, name) in names.iter().enumerate() {
            let mut call = probe_call(name);
            call.id = format!("call-{index}");
            batch.update(call);
        }

        let calls = batch.finalize();
        assert_eq!(calls.len(), names.len());
        let mut outcomes = Vec::new();
        for (index, call) in calls.iter().enumerate() {
            assert_eq!(call.id, format!("call-{index}"));
            assert_eq!(call.function.name, names[index]);
            outcomes.push(execute_without_hooks(&callable, &tools, call, &events).await);
        }
        let invalid = outcomes[0].result.as_ref().unwrap_err();
        assert!(invalid.contains("Invalid tool name"), "{invalid}");
        assert!(invalid.contains("arguments"), "{invalid}");
        assert!(!invalid.contains(names[0]));
        assert!(!outcomes[0].post_tool_hook_eligible);
        for unavailable in &outcomes[1..3] {
            assert!(unavailable
                .result
                .as_ref()
                .unwrap_err()
                .contains("not callable at the current conversation position"));
        }
        assert!(outcomes[3].result.is_ok());
        assert_eq!(executor.entered(), ["daily report"]);
        let starts: Vec<_> = std::iter::from_fn(|| received.try_recv().ok())
            .filter_map(|event| match event {
                AgentEvent::ToolStart { tool_call_id, .. } => Some(tool_call_id),
                _ => None,
            })
            .collect();
        assert_eq!(starts, ["call-3"]);
    }

    #[tokio::test]
    async fn capability_gate_preserves_exact_shadow_without_alias_fallback() {
        let concrete_tools = Arc::new(NameRecordingExecutor::new(&["Edit", "apply_patch"]));
        let tools: Arc<dyn ToolExecutor> = concrete_tools.clone();
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let core_only = effective_callable_set(
            &["Edit", "apply_patch"],
            CapabilityLoadingMode::Progressive,
            &[],
        );
        let exact_loaded = effective_callable_set(
            &["Edit", "apply_patch"],
            CapabilityLoadingMode::Progressive,
            &["apply_patch"],
        );
        let exact_call = probe_call("apply_patch");

        let rejected = execute_without_hooks(&core_only, &tools, &exact_call, &event_tx).await;
        let admitted = execute_without_hooks(&exact_loaded, &tools, &exact_call, &event_tx).await;

        assert!(matches!(
            rejected.result,
            Err(ref error) if error.contains("not callable at the current conversation position")
        ));
        assert!(admitted.result.is_ok());
        assert_eq!(concrete_tools.entered(), ["apply_patch"]);
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect::<Vec<_>>();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, AgentEvent::ToolStart { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn capability_gate_dispatches_the_resolved_owner_without_reresolving_original_shadow() {
        let concrete_tools = Arc::new(ExactOwnerRecordingExecutor::default());
        let tools: Arc<dyn ToolExecutor> = concrete_tools.clone();
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let effective_callable_set =
            effective_callable_set(&["Edit"], CapabilityLoadingMode::LegacyFullCatalog, &[]);
        let call = probe_call("apply_patch");
        assert_eq!(
            effective_callable_set
                .resolve_callable_reference(&call.function.name)
                .as_deref(),
            Some("Edit"),
            "with no exact registration in the eligible catalog, the shared resolver selects the allowed builtin owner"
        );

        let outcome =
            execute_without_hooks(&effective_callable_set, &tools, &call, &event_tx).await;

        assert!(outcome.result.is_ok());
        assert!(concrete_tools
            .ordinary_dispatches
            .lock()
            .expect("ordinary dispatch probe lock")
            .is_empty());
        assert_eq!(
            *concrete_tools
                .exact_dispatches
                .lock()
                .expect("exact dispatch probe lock"),
            vec![("apply_patch".to_string(), "Edit".to_string())]
        );
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect::<Vec<_>>();
        assert!(events.iter().any(|event| matches!(
            event,
            AgentEvent::ToolStart { tool_name, .. } if tool_name == "apply_patch"
        )));
    }

    async fn apply_test_outcome(
        config: &AgentLoopConfig,
        tools: &Arc<dyn ToolExecutor>,
        tool_call: &ToolCall,
        session: &mut Session,
        event_tx: &mpsc::Sender<AgentEvent>,
        outcome: ToolExecutionOutcome,
    ) -> Result<bool, AgentError> {
        let session_id = session.id.clone();
        let mut runtime_state = AgentRuntimeState::new(&session.id);
        let mut task_context = None;
        let mut state = RoundExecutionState::default();
        let session_flags = ToolExecutionSessionFlags::from_session_and_configured_mode(
            session,
            config.permission_mode.unwrap_or_default(),
        );
        let admitted_execution_name = outcome
            .portable_tool
            .as_ref()
            .map(|tool| tool.execution_name().to_owned());
        let raw_fingerprint = policy::dispatched_tool_fingerprint(tool_call, &outcome);
        apply_tool_execution_outcome(
            ToolExecutionApplyContext {
                empty_running_poll: None,
                policy_guard: &mut policy::ToolPolicyGuard::default(),
                admitted_execution_name: admitted_execution_name.as_deref(),
                tool_call,
                event_tx,
                metrics_collector: None,
                session_id: &session_id,
                round_id: "round-1",
                round: 0,
                session,
                tools,
                session_flags,
                config,
                runtime_state: &mut runtime_state,
                task_context: &mut task_context,
                state: &mut state,
            },
            outcome,
            raw_fingerprint,
        )
        .await
    }

    #[tokio::test]
    async fn ticket_task_lifecycle_metadata_tracks_final_ticket_result() {
        use bamboo_agent_core::{Message, Role, Storage, Tool, ToolCtx};
        use bamboo_tickets::{Command, CommandSource, RequestKind, RequestStatus};

        use crate::ticket_worker_plan::tests::Fixture;
        use crate::ticket_worker_plan::TICKET_QUESTION_YIELD_KEY;

        const CHILD: &str = "BAMBOO_TICKET_TOOL_RESULT_TEST";
        if std::env::var_os(CHILD).is_none() {
            // The normal soft-failure collector uses the process Bamboo data dir.
            let dir = tempfile::tempdir().unwrap();
            let (_, module) = module_path!().split_once("::").unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(format!(
                    "{module}::ticket_task_lifecycle_metadata_tracks_final_ticket_result"
                ))
                .env(CHILD, "1")
                .env("BAMBOO_DATA_DIR", dir.path())
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed;"),
                "isolated Ticket result test failed:\n{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let args = serde_json::json!({
            "tasks": [{"id":"own", "content":"Check the saved output", "status":"blocked"}],
            "question": {"prompt":"Which output should be kept?"}
        });
        let calls = [("stale-question", false), ("fresh-question", true)];
        let mut fixture = Fixture::new();
        let plan = fixture.plan();
        plan.bind_session(&mut fixture.session).unwrap();
        fixture
            .session
            .add_message(Message::user("Check the saved output"));
        let host = fixture.session.clone();
        let stale = fixture.freeze_question_before_unrelated_draft(plan, calls[0].0, &args);
        let original_seq = fixture.service.published().unwrap().1.seq;
        let mut config = AgentLoopConfig::default();
        config.bind_ticket_worker_plan(Arc::new(stale));
        let tools: Arc<dyn ToolExecutor> = Arc::new(
            bamboo_tools::BuiltinToolExecutorBuilder::new()
                .with_tool(bamboo_tools::TaskTool::new())
                .unwrap()
                .build(),
        );
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let mut results = Vec::new();
        let mut observed_completions = Vec::new();
        let mut verified_question = None;
        let completed_task = |result| ToolExecutionOutcome {
            output_cap: None,
            portable_tool: Some(PortableToolExecution {
                name: "Task".into(),
                input: args.clone(),
                test_shell_receipt: None,
                validation: None,
            }),
            permission_replay_origin: None,
            result: Ok(result),
            needs_human: None,
            post_tool_hook_eligible: true,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::ZERO,
        };

        for (call_id, success) in calls {
            if success {
                let plan = fixture.plan();
                plan.bind_session(&mut fixture.session).unwrap();
                config.bind_ticket_worker_plan(Arc::new(plan));
            }
            let call = ToolCall {
                id: call_id.into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Task".into(),
                    arguments: args.to_string(),
                },
            };
            fixture
                .session
                .add_message(Message::assistant("", Some(vec![call.clone()])));
            let ToolOutcome::Completed(initial) = bamboo_tools::TaskTool::new()
                .invoke(args.clone(), ToolCtx::none(call_id))
                .await
                .unwrap()
            else {
                panic!("built-in Task must accept both inputs before Ticket processing");
            };
            assert!(initial.success);
            let should_yield = apply_test_outcome(
                &config,
                &tools,
                &call,
                &mut fixture.session,
                &event_tx,
                completed_task(initial),
            )
            .await
            .unwrap();
            assert_eq!(should_yield, success);
            let completions: Vec<_> = std::iter::from_fn(|| event_rx.try_recv().ok())
                .filter(|event| matches!(event, AgentEvent::ToolComplete { .. }))
                .collect();
            let [AgentEvent::ToolComplete {
                tool_call_id: completed_id,
                result,
            }] = completions.as_slice()
            else {
                panic!("expected exactly one completion for {call_id}");
            };
            assert_eq!(completed_id, call_id);
            assert_eq!(result.success, success);

            let (_, snapshot) = fixture.service.published().unwrap();
            let assignment = &snapshot.assignments[&fixture.assignment];
            let operation_id = format!("worker-plan/{}/{call_id}", assignment.dispatch_key);
            if success {
                assert_eq!(snapshot.seq, original_seq + 1);
                assert_eq!(snapshot.requests.len(), 1);
                let request_id = assignment.awaiting_request.as_ref().unwrap();
                let request = &snapshot.requests[request_id];
                assert_eq!(request.status, RequestStatus::Open);
                assert_eq!(request.kind, RequestKind::Question);
                assert_eq!(
                    request.assignment_id.as_deref(),
                    Some(fixture.assignment.as_str())
                );
                assert_eq!(request.prompt, args["question"]["prompt"].as_str().unwrap());
                let body: serde_json::Value = serde_json::from_str(&result.result).unwrap();
                assert_eq!(body["status"], "waiting_for_answer");
                assert_eq!(body["request"]["id"].as_str(), Some(request_id.as_str()));
                let receipt = &snapshot.receipts[&operation_id];
                let command: Command = serde_json::from_str(&receipt.canonical_request).unwrap();
                assert_eq!(command.operation_id, operation_id);
                let Some(CommandSource::WorkerTask { arguments }) = command.source else {
                    panic!("expected committed Task arguments in the fresh receipt");
                };
                assert_eq!(arguments, args);
                verified_question = Some((arguments, request.clone()));
            } else {
                assert_eq!(result.result, "revision_conflict");
                assert_eq!(snapshot.seq, original_seq);
                assert!(snapshot.requests.is_empty());
                assert!(assignment.awaiting_request.is_none());
                assert!(!snapshot.receipts.contains_key(&operation_id));
                assert!(!fixture
                    .session
                    .metadata
                    .contains_key(TICKET_QUESTION_YIELD_KEY));
            }
            results.push((call_id, result.clone()));
            observed_completions.extend(completions);
        }

        let dir = tempfile::tempdir().unwrap();
        let storage = bamboo_storage::SessionStoreV2::new(dir.path().to_path_buf())
            .await
            .unwrap();
        storage.save_session(&fixture.session).await.unwrap();
        let stored = storage
            .load_session(&fixture.session.id)
            .await
            .unwrap()
            .unwrap();
        let mut flags = Vec::new();
        for (call_id, result) in results {
            let messages: Vec<_> = stored
                .messages
                .iter()
                .filter(|message| {
                    message.role == Role::Tool && message.tool_call_id.as_deref() == Some(call_id)
                })
                .collect();
            let [message] = messages.as_slice() else {
                panic!("expected exactly one stored Tool message for {call_id}");
            };
            assert_eq!(message.content, result.result);
            assert_eq!(message.tool_success, Some(result.success));
            let metadata_success = message
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("success"))
                .and_then(serde_json::Value::as_bool);
            flags.push((call_id, message.tool_success, metadata_success));
        }
        assert_eq!(
            flags,
            [
                ("stale-question", Some(false), Some(false)),
                ("fresh-question", Some(true), Some(true)),
            ],
            "stored Tool success and lifecycle metadata must agree for both results"
        );
        let (committed_arguments, question) = verified_question.unwrap();
        crate::external_agents::actor_adapter::assert_ticket_question_history_checkpoint(
            host,
            &stored.messages,
            &observed_completions,
            calls[1].0,
            committed_arguments,
            question,
        )
        .await;

        let ordinary_call = ToolCall {
            id: "plain-failure".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Task".into(),
                arguments: args.to_string(),
            },
        };
        let mut ordinary = Session::new("ordinary-tool-result", "fixture-model");
        ordinary.add_message(Message::assistant("", Some(vec![ordinary_call.clone()])));
        let should_yield = apply_test_outcome(
            &AgentLoopConfig::default(),
            &tools,
            &ordinary_call,
            &mut ordinary,
            &event_tx,
            completed_task(ToolResult::text(false, "ordinary task failure")),
        )
        .await
        .unwrap();
        assert!(!should_yield);
        let message = ordinary.messages.last().unwrap();
        assert_eq!(message.role, Role::Tool);
        assert_eq!(message.tool_call_id.as_deref(), Some("plain-failure"));
        assert_eq!(message.tool_success, Some(false));
        assert_eq!(message.metadata.as_ref().unwrap()["success"], false);
    }

    #[tokio::test]
    async fn needs_human_uses_runner_identity_and_persists_before_clarification_event() {
        let persistence = Arc::new(BlockingPendingPersistence::default());
        let config = AgentLoopConfig {
            persistence: Some(persistence.clone()),
            ..Default::default()
        };
        let tools: Arc<dyn ToolExecutor> = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let tool_call = probe_call("canonical-tool");
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let outcome = ToolExecutionOutcome {
            output_cap: None,
            permission_replay_origin: None,
            result: Ok(ToolResult::text(false, "decision pending")),
            needs_human: Some(bamboo_agent_core::PendingQuestion {
                tool_call_id: "stale-call".to_string(),
                tool_name: "stale-tool".to_string(),
                question: "Choose?".to_string(),
                options: vec!["yes".to_string(), "no".to_string()],
                allow_custom: false,
                source: bamboo_agent_core::PendingQuestionSource::PauseTool,
            }),
            portable_tool: None,
            post_tool_hook_eligible: false,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::from_millis(1),
        };

        let apply = tokio::spawn(async move {
            let mut session = Session::new("canonical-pending", "model");
            apply_test_outcome(
                &config,
                &tools,
                &tool_call,
                &mut session,
                &event_tx,
                outcome,
            )
            .await
            .unwrap();
            session
        });

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            persistence.entered.notified(),
        )
        .await
        .expect("pending-question persistence should begin");
        let events_before_save: Vec<_> = std::iter::from_fn(|| event_rx.try_recv().ok()).collect();
        assert!(events_before_save
            .iter()
            .any(|event| matches!(event, AgentEvent::ToolComplete { .. })));
        assert!(!events_before_save
            .iter()
            .any(|event| matches!(event, AgentEvent::NeedClarification { .. })));

        let saved = persistence
            .saved
            .lock()
            .expect("pending persistence lock")
            .last()
            .cloned()
            .expect("pending session snapshot");
        let persisted_question = saved.pending_question.expect("persisted pending question");
        assert_eq!(persisted_question.tool_call_id, "call-canonical-tool");
        assert_eq!(persisted_question.tool_name, "canonical-tool");

        persistence.release.notify_one();
        let session = apply.await.unwrap();
        let pending = session.pending_question.expect("runtime pending question");
        assert_eq!(pending.tool_call_id, "call-canonical-tool");
        assert_eq!(pending.tool_name, "canonical-tool");

        let clarification =
            tokio::time::timeout(std::time::Duration::from_secs(5), event_rx.recv())
                .await
                .expect("clarification event should arrive after persistence")
                .expect("clarification channel should stay open");
        assert!(matches!(
            clarification,
            AgentEvent::NeedClarification {
                tool_call_id: Some(ref id),
                tool_name: Some(ref name),
                ..
            } if id == "call-canonical-tool" && name == "canonical-tool"
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn telemetry_timeout_before_tool_start_has_no_dispatch_span() {
        let trace = bamboo_infrastructure::telemetry::test_support::TraceTest::default();
        let executor = Arc::new(NameRecordingExecutor::new(&["probe"]));
        let tools: Arc<dyn ToolExecutor> = executor.clone();
        let callable =
            effective_callable_set(&["probe"], CapabilityLoadingMode::LegacyFullCatalog, &[]);
        let call = probe_call("probe");
        let (event_tx, mut event_rx) = mpsc::channel(1);
        event_tx
            .try_send(AgentEvent::Token {
                content: "occupied".into(),
            })
            .unwrap();
        let result = trace
            .scope(bamboo_infrastructure::telemetry::with_timeout(
                std::time::Duration::from_secs(1),
                execute_without_hooks(&callable, &tools, &call, &event_tx),
            ))
            .await;
        assert!(result.is_err());
        assert!(executor.entered().is_empty());
        assert!(trace.spans().is_empty());
        assert!(matches!(
            event_rx.try_recv().unwrap(),
            AgentEvent::Token { .. }
        ));
        assert!(event_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn telemetry_records_actual_tool_errors_without_payloads() {
        struct ErrorExecutor(bool);
        #[async_trait]
        impl ToolExecutor for ErrorExecutor {
            async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
                if self.0 {
                    Err(ToolError::Execution(
                        "PRIVATE_EXECUTOR_ERROR /Users/private".into(),
                    ))
                } else {
                    Ok(ToolResult::text(
                        false,
                        "PRIVATE_TOOL_OUTPUT /Users/private",
                    ))
                }
            }
            fn list_tools(&self) -> Vec<ToolSchema> {
                vec![tool_schema("probe")]
            }
        }
        for error_result in [false, true] {
            let trace = bamboo_infrastructure::telemetry::test_support::TraceTest::default();
            let tools: Arc<dyn ToolExecutor> = Arc::new(ErrorExecutor(error_result));
            let callable =
                effective_callable_set(&["probe"], CapabilityLoadingMode::LegacyFullCatalog, &[]);
            let (event_tx, _event_rx) = mpsc::channel(16);
            let outcome = trace
                .scope(execute_without_hooks(
                    &callable,
                    &tools,
                    &probe_call("probe"),
                    &event_tx,
                ))
                .await;
            assert!(outcome.result.is_err() || !outcome.result.as_ref().unwrap().success);
            let spans = trace.spans();
            assert_eq!(spans.len(), 1);
            assert_eq!(spans[0].name, "execute_tool probe");
            assert!(spans[0]
                .attributes
                .iter()
                .any(|kv| kv.key.as_str() == "error.type" && kv.value.to_string() == "tool_error"));
            assert!(!format!("{spans:?}").contains("PRIVATE_"));
            assert!(!format!("{spans:?}").contains("/Users/"));
        }
    }

    #[tokio::test]
    async fn before_tool_hook_denies_without_dispatching_executor() {
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(DenyToolHook));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let tools = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let tool_call = ToolCall {
            id: "call-probe".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "probe".to_string(),
                arguments: serde_json::json!({"value": 7}).to_string(),
            },
        };
        let mut session = Session::new("hook-deny-session", "model");
        let session_flags = ToolExecutionSessionFlags::from_session(&session);
        let mut runtime_state = AgentRuntimeState::new(&session.id);

        let trace = bamboo_infrastructure::telemetry::test_support::TraceTest::default();
        let outcome = trace
            .scope(execute_tool_call_only(ToolExecutionOnlyContext {
                tool_start_emitted: None,
                session_behavior_version: None,
                vision_support: true,
                output_cap: None,
                executing_caller: None,
                executing_supervisor: None,
                tool_call: &tool_call,
                event_tx: &event_tx,
                metrics_collector: None,
                session_id: "hook-deny-session",
                root_session_id: "hook-deny-session",
                round_id: "round-1",
                round: 0,
                tools: &(tools.clone() as Arc<dyn ToolExecutor>),
                config: &config,
                hook_session: Some(&mut session),
                hook_runtime_state: Some(&mut runtime_state),
                session_flags,
                available_tool_schemas: &std::sync::Arc::default(),
            }))
            .await
            .expect("deny is a tool outcome, not a runner error");

        assert!(matches!(outcome.result, Err(ref error) if error.contains("policy hook blocked")));
        assert!(!tools.0.load(Ordering::SeqCst));
        assert_eq!(runtime_state.checkpoints.len(), 1);
        let events: Vec<_> = std::iter::from_fn(|| event_rx.try_recv().ok()).collect();
        assert!(events.iter().any(|event| matches!(
            event,
            AgentEvent::HookLifecycle { hook_name, decision: HookResult::Deny { .. }, .. }
                if hook_name == "deny_probe"
        )));
        assert!(
            trace.spans().is_empty(),
            "denied before dispatch must not fabricate tool spans"
        );
    }

    #[tokio::test]
    async fn configured_shell_hook_denies_bash_and_persists_synthetic_result() {
        let lifecycle_config = LifecycleHooksConfig {
            enabled: true,
            pre_tool_use: vec![LifecycleHookGroup {
                enabled: true,
                matcher: Some("^bash$".to_string()),
                hooks: vec![LifecycleHookHandler::command(
                    "printf 'configured bash denial' >&2; exit 2",
                    1_000,
                )],
            }],
            ..LifecycleHooksConfig::default()
        };
        let runner =
            crate::runtime::hooks::HookRunner::new().with_lifecycle_config(&lifecycle_config, None);
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let concrete_tools = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let tools: Arc<dyn ToolExecutor> = concrete_tools.clone();
        let (event_tx, _event_rx) = mpsc::channel(16);
        let tool_call = probe_call("bash");
        let workspace = tempfile::tempdir().unwrap();
        let mut session = Session::new("configured-hook-deny", "model");
        session.workspace = Some(workspace.path().to_string_lossy().into_owned());
        let session_flags = ToolExecutionSessionFlags::from_session(&session);
        let mut runtime_state = AgentRuntimeState::new(&session.id);

        let outcome = execute_tool_call_only(ToolExecutionOnlyContext {
            tool_start_emitted: None,
            session_behavior_version: None,
            vision_support: true,
            output_cap: None,
            executing_caller: None,
            executing_supervisor: None,
            tool_call: &tool_call,
            event_tx: &event_tx,
            metrics_collector: None,
            session_id: "configured-hook-deny",
            root_session_id: "configured-hook-deny",
            round_id: "round-1",
            round: 0,
            tools: &tools,
            config: &config,
            hook_session: Some(&mut session),
            hook_runtime_state: Some(&mut runtime_state),
            session_flags,
            available_tool_schemas: &std::sync::Arc::default(),
        })
        .await
        .expect("hook denial is represented as a synthetic tool error");

        assert!(!concrete_tools.0.load(Ordering::SeqCst));
        apply_test_outcome(
            &config,
            &tools,
            &tool_call,
            &mut session,
            &event_tx,
            outcome,
        )
        .await
        .unwrap();
        let tool_message = session
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(&tool_call.id))
            .expect("synthetic denial must be appended as a tool result");
        assert!(tool_message.content.contains("configured bash denial"));
    }

    #[tokio::test]
    async fn allow_hook_skips_exact_configured_ask_in_engine_dispatch() {
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(AllowToolHook));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let workspace = tempfile::tempdir().unwrap();
        let path = workspace.path().join("engine-hook-allowed.txt");
        let permission_config = Arc::new(bamboo_tools::permission::PermissionConfig::new());
        permission_config
            .set_ask_rules([format!("Write({}/**)", workspace.path().to_string_lossy())]);
        let checker = Arc::new(bamboo_tools::permission::ConfigPermissionChecker::new(
            permission_config,
        ));
        let tools: Arc<dyn ToolExecutor> = Arc::new(
            bamboo_tools::BuiltinToolExecutorBuilder::new()
                .with_tool(bamboo_tools::WriteTool::new())
                .unwrap()
                .with_permission_checker(checker)
                .build(),
        );
        let (event_tx, _event_rx) = mpsc::channel(16);
        let tool_call = ToolCall {
            id: "call-write-allow".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": path.to_string_lossy(),
                    "content": "allowed"
                })
                .to_string(),
            },
        };
        let mut session = Session::new("hook-allow-engine", "model");
        session.workspace = Some(workspace.path().to_string_lossy().into_owned());
        let session_flags = ToolExecutionSessionFlags::from_session(&session);
        let mut runtime_state = AgentRuntimeState::new(&session.id);

        let outcome = execute_tool_call_only(ToolExecutionOnlyContext {
            tool_start_emitted: None,
            session_behavior_version: None,
            vision_support: true,
            output_cap: None,
            executing_caller: None,
            executing_supervisor: None,
            tool_call: &tool_call,
            event_tx: &event_tx,
            metrics_collector: None,
            session_id: "hook-allow-engine",
            root_session_id: "hook-allow-engine",
            round_id: "round-1",
            round: 0,
            tools: &tools,
            config: &config,
            hook_session: Some(&mut session),
            hook_runtime_state: Some(&mut runtime_state),
            session_flags,
            available_tool_schemas: &std::sync::Arc::default(),
        })
        .await
        .unwrap();

        assert!(outcome.result.is_ok());
        assert_eq!(tokio::fs::read_to_string(path).await.unwrap(), "allowed");
    }

    async fn run_ask_hook(
        name: &str,
        args: serde_json::Value,
        reviewer: Option<Arc<dyn bamboo_tools::ApprovalProxy>>,
        bypass: bool,
    ) -> (ToolExecutionOutcome, bool) {
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(AskToolHook));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let tools = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let tool_executor: Arc<dyn ToolExecutor> = tools.clone();
        let (event_tx, _event_rx) = mpsc::channel(16);
        let tool_call = ToolCall {
            id: "call-probe".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: args.to_string(),
            },
        };
        let mut session = Session::new("hook-ask-session", "model");
        let mut runtime_state = AgentRuntimeState::new(&session.id);
        runtime_state.bypass_permissions = bypass;
        session.agent_runtime_state = Some(runtime_state.clone());
        let session_flags = ToolExecutionSessionFlags::from_session(&session);

        let outcome = bamboo_tools::with_approval_proxy(
            reviewer,
            execute_tool_call_only(ToolExecutionOnlyContext {
                tool_start_emitted: None,
                session_behavior_version: None,
                vision_support: true,
                output_cap: None,
                executing_caller: None,
                executing_supervisor: None,
                tool_call: &tool_call,
                event_tx: &event_tx,
                metrics_collector: None,
                session_id: "hook-ask-session",
                root_session_id: "hook-ask-session",
                round_id: "round-1",
                round: 0,
                tools: &tool_executor,
                config: &config,
                hook_session: Some(&mut session),
                hook_runtime_state: Some(&mut runtime_state),
                session_flags,
                available_tool_schemas: &std::sync::Arc::default(),
            }),
        )
        .await
        .expect("execute with Ask hook");
        (outcome, tools.0.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn ask_hook_routes_to_parent_proxy_and_executes_only_after_approval() {
        let reviewer = Arc::new(RecordingParentReviewer {
            seen: AtomicBool::new(false),
            approve: true,
        });
        let (outcome, invoked) = run_ask_hook(
            "probe",
            serde_json::json!({"value": 7}),
            Some(reviewer.clone()),
            true,
        )
        .await;
        assert!(outcome.result.is_ok());
        assert!(reviewer.seen.load(Ordering::SeqCst));
        assert!(invoked);
    }

    #[tokio::test]
    async fn ask_hook_rejects_invalid_arguments_before_approval_or_dispatch() {
        let reviewer = Arc::new(ApprovalRecorder::default());
        for (name, args, expected) in [
            (
                "scheduler",
                serde_json::json!({}),
                "Missing or invalid 'action' parameter",
            ),
            (
                "session_control",
                serde_json::json!({"action":"followup"}),
                "Missing or invalid 'target_session_id' parameter",
            ),
            (
                "SubAgent",
                serde_json::json!({"intent":"wait","until":{}}),
                "Invalid condition wait",
            ),
            (
                "browser",
                serde_json::json!({"action":"viewport","expected_epoch":17,"width":0,"height":0}),
                "check the browser action and its parameters",
            ),
            (
                "browser_eval",
                serde_json::json!({"code":"private-source"}),
                "check the browser action and its parameters",
            ),
        ] {
            for proxy in [
                Some(reviewer.clone() as Arc<dyn bamboo_tools::ApprovalProxy>),
                None,
            ] {
                let (outcome, invoked) = run_ask_hook(name, args.clone(), proxy, false).await;
                assert_eq!(
                    outcome.result.unwrap_err(),
                    format!("Invalid arguments: {expected}"),
                    "{name}"
                );
                assert!(outcome.rejected_before_dispatch);
                assert!(!outcome.post_tool_hook_eligible && outcome.needs_human.is_none());
                assert!(!invoked);
                assert!(reviewer.0.lock().unwrap().is_empty(), "{name}");
            }
        }
    }

    #[tokio::test]
    async fn hook_ask_hides_focused_browser_resource_and_rejects_invalid_input() {
        let config = AgentLoopConfig::default();
        let session = Session::new("browser-hook-ask", "model");
        let runtime_state = AgentRuntimeState::new(&session.id);
        let reviewer = Arc::new(ApprovalRecorder::default());
        let reviewer_proxy: Arc<dyn bamboo_tools::ApprovalProxy> = reviewer.clone();
        let key_args = serde_json::json!({
            "action":"key",
            "key":"private-key",
            "expected_epoch":17,
        });
        let key_call = ToolCall {
            id: "focused-key".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "browser".to_string(),
                arguments: key_args.to_string(),
            },
        };
        let outcome = bamboo_tools::with_approval_proxy(
            Some(reviewer_proxy.clone()),
            hook_ask_outcome(
                &key_call,
                "browser",
                &config,
                &session,
                &runtime_state,
                &key_args,
            ),
        )
        .await
        .expect("denied parent review returns a tool outcome");
        assert!(outcome.result.is_err());
        {
            let asks = reviewer.0.lock().expect("browser approval record lock");
            assert_eq!(asks.len(), 1);
            assert_eq!(asks[0].resource, "[redacted]");
            let request = asks[0]
                .permission_request
                .as_ref()
                .expect("typed review request");
            assert_eq!(request.resource, "[redacted]");
            assert!(request.suggested_matchers.is_empty());
            assert!(!format!("{:?}", asks[0]).contains("private-key"));
        }

        let eval_args = serde_json::json!({
            "code":"document.title = 'private-source'",
            "expected_url":"https://example.com/?token=private-query",
            "expected_epoch":17,
        });
        let eval_call = ToolCall {
            id: "browser-eval".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "browser_eval".to_string(),
                arguments: eval_args.to_string(),
            },
        };
        let outcome = bamboo_tools::with_approval_proxy(
            Some(reviewer_proxy.clone()),
            hook_ask_outcome(
                &eval_call,
                "browser_eval",
                &config,
                &session,
                &runtime_state,
                &eval_args,
            ),
        )
        .await
        .expect("denied eval review returns a tool outcome");
        assert!(outcome.result.is_err());
        {
            let asks = reviewer.0.lock().expect("browser approval record lock");
            assert_eq!(asks.len(), 2);
            assert_eq!(asks[1].resource, "[redacted]");
            let eval_request = asks[1].permission_request.as_ref().unwrap();
            assert_eq!(eval_request.resource, "[redacted]");
            assert!(eval_request.suggested_matchers.is_empty());
            for secret in ["private-source", "private-query", "browser_eval:17:"] {
                assert!(!format!("{:?}", asks[1]).contains(secret));
            }
        }

        let invalid_type_args = serde_json::json!({
            "action":"type",
            "text":"private browser input",
            "expected_epoch":"invalid",
        });
        let invalid_type_call = ToolCall {
            id: "focused-type-invalid".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "browser".to_string(),
                arguments: invalid_type_args.to_string(),
            },
        };
        let outcome = bamboo_tools::with_approval_proxy(
            Some(reviewer_proxy.clone()),
            hook_ask_outcome(
                &invalid_type_call,
                "browser",
                &config,
                &session,
                &runtime_state,
                &invalid_type_args,
            ),
        )
        .await
        .expect("invalid focused request fails closed");
        assert!(
            matches!(outcome.result, Err(ref error) if error == "Invalid arguments: check the browser action and its parameters")
        );
        assert_eq!(
            reviewer
                .0
                .lock()
                .expect("browser approval record lock")
                .len(),
            2
        );

        // A namespaced model call resolves to canonical `browser` before hook
        // Ask. Even malformed actions with private-looking fields must not
        // fall back to a raw-arguments approval resource.
        let execution_name = "browser";
        for malformed_args in [
            serde_json::json!({
                "action":"select_options",
                "selector":"select[data-private='account']",
                "values":["private-option-value"],
            }),
            serde_json::json!({
                "action":null,
                "selector":"select[data-private='account']",
                "values":["private-option-value"],
            }),
        ] {
            let malformed_call = ToolCall {
                id: "select-hook-ask-malformed".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "default::browser".to_string(),
                    arguments: malformed_args.to_string(),
                },
            };
            let outcome = bamboo_tools::with_approval_proxy(
                Some(reviewer_proxy.clone()),
                hook_ask_outcome(
                    &malformed_call,
                    execution_name,
                    &config,
                    &session,
                    &runtime_state,
                    &malformed_args,
                ),
            )
            .await
            .expect("malformed browser action fails closed");
            assert!(matches!(
                outcome.result,
                Err(ref error) if error == "Invalid arguments: check the browser action and its parameters"
            ));
            assert_eq!(
                reviewer
                    .0
                    .lock()
                    .expect("browser approval record lock")
                    .len(),
                2
            );
        }

        let read_only_args = serde_json::json!({
            "action":"snapshot",
            "selector":"select[data-private='account']",
            "values":["private-option-value"],
        });
        let read_only_call = ToolCall {
            id: "browser-hook-ask-read-only".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "default::browser".to_string(),
                arguments: read_only_args.to_string(),
            },
        };
        let outcome = bamboo_tools::with_approval_proxy(
            Some(reviewer_proxy),
            hook_ask_outcome(
                &read_only_call,
                execution_name,
                &config,
                &session,
                &runtime_state,
                &read_only_args,
            ),
        )
        .await
        .expect("read-only browser hook Ask reaches parent");
        assert!(outcome.result.is_err());
        let asks = reviewer.0.lock().expect("browser approval record lock");
        assert_eq!(asks.len(), 3);
        assert_eq!(asks[2].resource, "[redacted]");
        let request = asks[2]
            .permission_request
            .as_ref()
            .expect("typed read-only review request");
        assert_eq!(request.resource, "[redacted]");
        assert!(request.suggested_matchers.is_empty());
        for private in ["private-option-value", "data-private"] {
            assert!(!format!("{:?}", asks[2]).contains(private));
        }
    }

    #[test]
    fn namespaced_browser_select_hook_ask_redacts_parent_request() {
        let data_dir = tempfile::tempdir().expect("isolated Bamboo data dir");
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .arg("namespaced_browser_select_hook_ask_child")
            .env("BAMBOO_DATA_DIR", data_dir.path())
            .env_remove("BAMBOO_CONFIG_ENCRYPTION_KEY")
            .env("BAMBOO_SELECT_HOOK_ASK_TEST", "1")
            .output()
            .expect("run hook Ask child test");
        assert!(output.status.success(), "isolated hook Ask test failed");
    }

    #[test]
    fn browser_download_hook_ask_redacts_parent_request() {
        let data_dir = tempfile::tempdir().expect("isolated Bamboo data dir");
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .arg("browser_download_hook_ask_child")
            .env("BAMBOO_DATA_DIR", data_dir.path())
            .env_remove("BAMBOO_CONFIG_ENCRYPTION_KEY")
            .env("BAMBOO_DOWNLOAD_HOOK_ASK_TEST", "1")
            .output()
            .expect("run download hook Ask child test");
        assert!(output.status.success(), "isolated hook Ask test failed");
    }

    #[tokio::test]
    async fn browser_download_hook_ask_child() {
        if std::env::var_os("BAMBOO_DOWNLOAD_HOOK_ASK_TEST").is_none() {
            return;
        }
        let config = AgentLoopConfig::default();
        let session = Session::new("browser-download-hook-ask", "model");
        let runtime_state = AgentRuntimeState::new(&session.id);
        let reviewer = Arc::new(ApprovalRecorder::default());
        let reviewer_proxy: Arc<dyn bamboo_tools::ApprovalProxy> = reviewer.clone();
        let callable_set =
            effective_callable_set(&["browser"], CapabilityLoadingMode::LegacyFullCatalog, &[]);
        let secret = "a[data-private='account']";

        for (index, name) in ["browser", "default::browser", "private-namespace::browser"]
            .into_iter()
            .enumerate()
        {
            let args = serde_json::json!({
                "action":"download", "selector":secret, "expected_epoch":17,
            });
            let call = ToolCall {
                id: format!("download-hook-ask-{index}"),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: name.to_string(),
                    arguments: args.to_string(),
                },
            };
            let execution_name = if name == "private-namespace::browser" {
                // Model aliases normally resolve before hook Ask; exercise a
                // private namespace reaching the same canonical execution.
                "browser".to_string()
            } else {
                callable_set
                    .resolve_callable_reference(&call.function.name)
                    .expect("browser resolves to the registered tool")
            };
            assert_eq!(execution_name, "browser");
            let outcome = bamboo_tools::with_approval_proxy(
                Some(reviewer_proxy.clone()),
                hook_ask_outcome(
                    &call,
                    &execution_name,
                    &config,
                    &session,
                    &runtime_state,
                    &args,
                ),
            )
            .await
            .expect("parent review returns an outcome");
            assert!(outcome.result.is_err());
        }

        {
            let asks = reviewer.0.lock().expect("browser approval record lock");
            assert_eq!(asks.len(), 3);
            for ask in asks.iter() {
                assert_eq!(ask.tool_name, "browser");
                assert_eq!(ask.resource, "[redacted]");
                let request = ask.permission_request.as_ref().unwrap();
                assert_eq!(request.tool_name, "browser");
                assert_eq!(request.resource, "[redacted]");
                assert_eq!(
                    request.operation_summary,
                    "Download from selected browser element"
                );
                assert!(request.suggested_matchers.is_empty());
                let display = format!("{ask:?}");
                assert!(!display.contains(secret));
                assert!(!display.contains("download:css:"));
                assert!(!display.contains("private-namespace"));
            }
        }

        let malformed = serde_json::json!({
            "action":"download", "selector":secret, "expected_epoch":17,
            "url":"https://example.test/private-query",
        });
        let call = ToolCall {
            id: "download-hook-ask-malformed".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "default::browser".to_string(),
                arguments: malformed.to_string(),
            },
        };
        let outcome = bamboo_tools::with_approval_proxy(
            Some(reviewer_proxy),
            hook_ask_outcome(
                &call,
                "browser",
                &config,
                &session,
                &runtime_state,
                &malformed,
            ),
        )
        .await
        .expect("malformed download fails closed");
        assert!(matches!(outcome.result,
            Err(ref error) if error == "Invalid arguments: check the browser action and its parameters"));
        assert_eq!(
            reviewer
                .0
                .lock()
                .expect("browser approval record lock")
                .len(),
            3
        );
    }

    #[tokio::test]
    async fn namespaced_browser_select_hook_ask_child() {
        if std::env::var_os("BAMBOO_SELECT_HOOK_ASK_TEST").is_none() {
            return;
        }
        let config = AgentLoopConfig::default();
        let session = Session::new("browser-select-hook-ask", "model");
        let runtime_state = AgentRuntimeState::new(&session.id);
        let reviewer = Arc::new(ApprovalRecorder::default());
        let reviewer_proxy: Arc<dyn bamboo_tools::ApprovalProxy> = reviewer.clone();
        let args = serde_json::json!({
            "action":"select_option",
            "selector":"select[data-private='account']",
            "values":["private-option-value"],
            "expected_epoch":17,
        });
        let call = ToolCall {
            id: "select-hook-ask".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "default::browser".to_string(),
                arguments: args.to_string(),
            },
        };
        let callable_set =
            effective_callable_set(&["browser"], CapabilityLoadingMode::LegacyFullCatalog, &[]);
        let execution_name = callable_set
            .resolve_callable_reference(&call.function.name)
            .expect("namespaced browser resolves to the registered tool");
        assert_eq!(execution_name, "browser");
        let outcome = bamboo_tools::with_approval_proxy(
            Some(reviewer_proxy.clone()),
            hook_ask_outcome(
                &call,
                &execution_name,
                &config,
                &session,
                &runtime_state,
                &args,
            ),
        )
        .await
        .expect("parent review returns an outcome");
        assert!(outcome.result.is_err());
        {
            let asks = reviewer.0.lock().expect("browser approval record lock");
            assert_eq!(asks.len(), 1);
            assert_eq!(asks[0].tool_name, "default::browser");
            assert_eq!(asks[0].resource, "[redacted]");
            let request = asks[0]
                .permission_request
                .as_ref()
                .expect("typed review request");
            assert_eq!(
                request.permission_type,
                bamboo_tools::permission::PermissionType::BrowserInteraction
            );
            assert_eq!(request.resource, "[redacted]");
            assert_eq!(request.operation_summary, "Select native browser options");
            assert!(request.suggested_matchers.is_empty());
            for private in ["private-option-value", "data-private", "options:"] {
                assert!(!format!("{:?}", asks[0]).contains(private));
            }
        }

        let invalid_args = serde_json::json!({
            "action":"select_option",
            "selector":"select[data-private='account']",
            "values":["private-option-value"],
            "expected_epoch":"invalid",
        });
        let invalid_call = ToolCall {
            id: "select-hook-ask-invalid".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "default::browser".to_string(),
                arguments: invalid_args.to_string(),
            },
        };
        let outcome = bamboo_tools::with_approval_proxy(
            Some(reviewer_proxy),
            hook_ask_outcome(
                &invalid_call,
                &execution_name,
                &config,
                &session,
                &runtime_state,
                &invalid_args,
            ),
        )
        .await
        .expect("invalid request fails closed");
        assert!(matches!(
            outcome.result,
            Err(ref error) if error == "Invalid arguments: check the browser action and its parameters"
        ));
        assert_eq!(
            reviewer
                .0
                .lock()
                .expect("browser approval record lock")
                .len(),
            1
        );
    }

    #[test]
    fn versioned_spawn_parse_warning_helper_redacts_instruction_and_repair_preview() {
        let raw = r#"{"message":"private Root instruction"#;
        let (parsed, warning) = parse_tool_args_best_effort(raw);
        let warning = warning.expect("repair warning includes the synthetic instruction");
        assert!(warning.contains("private Root instruction"));
        assert_eq!(parsed["message"], "private Root instruction");
        for execution_name in [
            "spawn_session",
            "SPAWN_SESSION",
            "personal_ledger",
            "host::PERSONAL_LEDGER",
            "personal_followup",
            "host::PERSONAL_FOLLOWUP",
        ] {
            let (preview, warning) = parse_warning_log_details(execution_name, raw, &warning);
            assert_eq!(preview, "[redacted]");
            assert_eq!(warning, "[redacted]");
        }
        let (preview, kept_warning) = parse_warning_log_details("probe", raw, &warning);
        assert!(preview.contains("private Root instruction"));
        assert_eq!(kept_warning, warning);
    }

    #[tokio::test]
    async fn versioned_spawn_parse_warning_real_dispatch_redacts_instruction_logging() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        use tracing::instrument::WithSubscriber;

        #[derive(Clone, Default)]
        struct Logs(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Logs {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
            type Writer = Self;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }

        for ultra in [false, true] {
            let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
            session.session_version = Some(2);
            session.authority_identity = SessionAuthorityIdentity::Supervisor {
                incarnation_id: uuid::Uuid::new_v4(),
            };
            session.set_root_orchestration_only(ultra).unwrap();
            let callable = effective_callable_set(
                &["spawn_session"],
                CapabilityLoadingMode::LegacyFullCatalog,
                &[],
            );
            for name in [
                "spawn_session",
                "spawnSession",
                "default::spawn_session",
                "default::spawnSession",
            ] {
                let concrete = Arc::new(NameRecordingExecutor::new(&["spawn_session"]));
                let tools: Arc<dyn ToolExecutor> = concrete.clone();
                let mut call = probe_call(name);
                call.function.arguments = r#"{"message":"PRIVATE_ROOT_DISPATCH_SENTINEL"#.into();
                let original = call.clone();
                let (tx, mut rx) = mpsc::channel(16);
                let logs = Logs::default();
                let subscriber = tracing_subscriber::fmt()
                    .without_time()
                    .with_ansi(false)
                    .with_max_level(tracing::Level::WARN)
                    .with_writer(logs.clone())
                    .finish();
                let outcome =
                    execute_model_requested_tool_call_only(
                        &callable,
                        ToolExecutionOnlyContext {
                            tool_start_emitted: None,
                            session_behavior_version: Some(2),
                            vision_support: true,
                            output_cap: None,
                            executing_caller: None,
                            executing_supervisor:
                                ExecutingSupervisorObservation::capture_from_executing_session(
                                    &session,
                                ),
                            tool_call: &call,
                            event_tx: &tx,
                            metrics_collector: None,
                            session_id: &session.id,
                            root_session_id: &session.root_session_id,
                            round_id: "private-Root-parse",
                            round: 0,
                            tools: &tools,
                            config: &AgentLoopConfig::default(),
                            hook_session: None,
                            hook_runtime_state: None,
                            session_flags: ToolExecutionSessionFlags::from_session(&session),
                            available_tool_schemas: &std::sync::Arc::default(),
                        },
                    )
                    .with_subscriber(subscriber)
                    .await
                    .unwrap();
                assert!(
                    outcome.result.is_ok(),
                    "{name}/{ultra}: {:?}",
                    outcome.result
                );
                assert_eq!(concrete.entered(), vec!["spawn_session"]);
                assert_eq!(call, original);
                assert!(std::iter::from_fn(|| rx.try_recv().ok())
                    .any(|event| matches!(event, AgentEvent::ToolStart { .. })));
                let log = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
                assert!(log.contains("required fallback before ToolStart"), "{log}");
                assert!(log.contains("args_preview="), "{log}");
                assert!(!log.contains("PRIVATE_ROOT_DISPATCH_SENTINEL"), "{log}");
                assert!(!log.contains(&call.function.arguments), "{log}");
            }
        }
    }

    #[test]
    fn malformed_browser_tool_warning_hides_raw_preview_and_repair_message() {
        for (tool_name, raw) in [
            (
                "browser",
                r#"{"action":"type","text":"private browser input"#,
            ),
            ("browser_eval", r#"{"code":"private page source"#),
            (
                "session_message",
                r#"{"action":"send","message":"private peer message"#,
            ),
            (
                "SESSION_MESSAGE",
                r#"{"action":"reply","message":"private peer reply"#,
            ),
            (
                SESSION_COORDINATION_TOOL_NAME,
                r#"{"action":"send","message":"private coordination text"#,
            ),
            (
                "session_loop",
                r#"{"action":"start","prompt":"private loop prompt"#,
            ),
            (
                "work_update",
                r#"{"operations":[{"objective":"private work instructions"#,
            ),
        ] {
            let (_, warning) = parse_tool_args_best_effort(raw);
            let warning = warning.expect("malformed JSON warning");
            assert!(warning.contains("private"));
            let (preview, logged_warning) = parse_warning_log_details(tool_name, raw, &warning);
            assert_eq!(preview, "[redacted]");
            assert_eq!(logged_warning, "[redacted]");
            let (ordinary_preview, ordinary_warning) =
                parse_warning_log_details("probe", raw, &warning);
            assert!(ordinary_preview.contains("private"));
            assert_eq!(ordinary_warning, warning);
        }
    }

    #[test]
    fn file_input_tool_start_is_display_only_and_never_carries_file_bytes() {
        let args = serde_json::json!({
            "action":"set_file_input","selector":"#upload","filename":"private.txt",
            "data_base64":"cHJpdmF0ZSBieXRlcw==",
        });
        let original = args.clone();
        assert_eq!(
            tool_start_arguments_for_display("browser", &args),
            serde_json::json!({"action":"set_file_input","file":"[redacted]"})
        );
        assert_eq!(args, original);
        assert_eq!(tool_start_arguments_for_display("other", &args), args);
        assert_eq!(tool_start_name_for_display("default::browser"), "browser");
    }

    #[test]
    fn download_start_name_hides_the_browser_namespace() {
        assert_eq!(
            tool_start_name_for_display("private-selector::browser"),
            "browser"
        );
        assert_eq!(tool_start_name_for_display("other"), "other");
    }

    #[tokio::test]
    async fn child_read_failure_is_distinct_from_success_and_pre_dispatch_rejection() {
        let tools: Arc<dyn ToolExecutor> = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let (event_tx, _event_rx) = mpsc::channel(32);
        for (dispatched, hook_eligible) in [(true, true), (false, true), (true, false)] {
            let mut session = Session::new_child("reader", "parent", "model", "Reader");
            session.set_host_run_id("run");
            let call = probe_call("Read");
            let mut result = ToolExecutionOutcome {
                output_cap: Some(None),
                permission_replay_origin: None,
                result: Err("missing".into()),
                needs_human: None,
                portable_tool: Some(PortableToolExecution::selected_identity_fixture("Read")),
                post_tool_hook_eligible: hook_eligible,
                managed_running_violation: false,
                rejected_before_dispatch: !dispatched,
                tool_duration: std::time::Duration::from_millis(1),
            };
            let raw = policy::dispatched_tool_fingerprint(&call, &result);
            result.result = Err("replaced".into());
            assert!(current_child_read(&session, &call, &result, raw).is_none());
            result.result = Err("missing".into());
            apply_test_outcome(
                &AgentLoopConfig::default(),
                &tools,
                &call,
                &mut session,
                &event_tx,
                result,
            )
            .await
            .unwrap();
            let m = session.messages.last().unwrap();
            let proof = m.metadata.as_ref().unwrap();
            assert_eq!(m.tool_success, Some(false));
            assert!(proof.get("direct_read_activation").is_none());
            assert_eq!(
                proof["direct_read_failure"].as_str(),
                (dispatched && hook_eligible).then_some("run")
            );
        }
    }

    #[tokio::test]
    async fn read_adoption_only_attributes_successful_child_dispatch_in_this_activation() {
        let tools: Arc<dyn ToolExecutor> = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let (event_tx, _event_rx) = mpsc::channel(32);
        for (name, child, dispatched, feedback) in [
            ("Read", true, true, false),
            ("Read", false, true, false),
            ("other", true, true, false),
            ("Read", true, false, false),
            ("Read", true, true, true),
        ] {
            let mut session = if child {
                Session::new_child("reader", "parent", "model", "Reader")
            } else {
                Session::new("parent", "model")
            };
            session.set_host_run_id("this-run");
            let call = probe_call("Read");
            let mut outcome = ToolExecutionOutcome {
                output_cap: dispatched.then_some(None),
                permission_replay_origin: None,
                result: Ok(ToolResult::text(true, "output")),
                needs_human: None,
                portable_tool: Some(PortableToolExecution::selected_identity_fixture(name)),
                post_tool_hook_eligible: dispatched,
                managed_running_violation: false,
                rejected_before_dispatch: !dispatched,
                tool_duration: std::time::Duration::from_millis(1),
            };
            if child && name == "Read" && dispatched && !feedback {
                let raw = policy::dispatched_tool_fingerprint(&call, &outcome);
                let original = std::mem::replace(
                    &mut outcome.result,
                    Ok(ToolResult::text(true, "compressed output")),
                );
                assert!(current_child_read(&session, &call, &outcome, raw).is_none());
                outcome.result = original;
            }
            let mut runner = crate::runtime::hooks::HookRunner::new();
            if feedback {
                runner.register(Arc::new(PostFeedbackHook("Read")));
            }
            let config = AgentLoopConfig {
                hook_runner: Arc::new(runner),
                ..Default::default()
            };
            apply_test_outcome(&config, &tools, &call, &mut session, &event_tx, outcome)
                .await
                .unwrap();
            let receipt = session.messages.last().unwrap().metadata.as_ref().unwrap();
            assert_eq!(
                receipt["direct_read_activation"].as_str(),
                (child && name == "Read" && dispatched && !feedback).then_some("this-run")
            );
        }
    }

    #[tokio::test]
    async fn post_tool_feedback_is_appended_to_persisted_tool_result() {
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(PostFeedbackHook("probe")));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let tools: Arc<dyn ToolExecutor> = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let (event_tx, _event_rx) = mpsc::channel(16);
        let tool_call = probe_call("probe");
        let mut session = Session::new("post-feedback", "model");
        let outcome = ToolExecutionOutcome {
            output_cap: None,
            permission_replay_origin: None,
            result: Ok(ToolResult::text(true, "raw output")),
            needs_human: None,
            portable_tool: None,
            post_tool_hook_eligible: true,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::from_millis(7),
        };

        apply_test_outcome(
            &config,
            &tools,
            &tool_call,
            &mut session,
            &event_tx,
            outcome,
        )
        .await
        .unwrap();
        let persisted = serde_json::to_vec(&session).unwrap();
        let restored: Session = serde_json::from_slice(&persisted).unwrap();
        let content = &restored
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(&tool_call.id))
            .expect("tool result must survive persistence")
            .content;
        assert!(content.contains("raw output"));
        assert!(content.contains("lint: replace the generated token"));
        assert!(content.contains("Blocked by PostToolUse hook"));
        assert!(content.contains("generated output violates policy"));
    }

    #[tokio::test]
    async fn post_tool_feedback_runs_for_executor_errors() {
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(ErrorPostFeedbackHook));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let tools: Arc<dyn ToolExecutor> = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let (event_tx, _event_rx) = mpsc::channel(16);
        let tool_call = probe_call("probe");
        let mut session = Session::new("post-error-feedback", "model");
        let outcome = ToolExecutionOutcome {
            output_cap: None,
            permission_replay_origin: None,
            result: Err("executor exploded".to_string()),
            needs_human: None,
            portable_tool: None,
            post_tool_hook_eligible: true,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::from_millis(3),
        };

        apply_test_outcome(
            &config,
            &tools,
            &tool_call,
            &mut session,
            &event_tx,
            outcome,
        )
        .await
        .unwrap();
        let content = &session
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(&tool_call.id))
            .expect("error tool result must be appended")
            .content;
        assert!(content.contains("executor exploded"));
        assert!(content.contains("error diagnostic from PostToolUse"));
    }

    #[tokio::test]
    async fn post_tool_hook_skips_running_and_needs_human_outcomes() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(CountingPostHook(calls.clone())));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        };
        let (event_tx, _event_rx) = mpsc::channel(32);
        let tool_call = probe_call("probe");

        for (session_id, executor) in [
            (
                "post-skip-running",
                NonTerminalExecutor(NonTerminalOutcome::Running),
            ),
            (
                "post-skip-needs-human",
                NonTerminalExecutor(NonTerminalOutcome::NeedsHuman),
            ),
        ] {
            let tools: Arc<dyn ToolExecutor> = Arc::new(executor);
            let mut session = Session::new(session_id, "model");
            let session_flags = ToolExecutionSessionFlags::from_session(&session);
            let outcome = execute_tool_call_only(ToolExecutionOnlyContext {
                tool_start_emitted: None,
                session_behavior_version: None,
                vision_support: true,
                output_cap: Some(97),
                executing_caller: None,
                executing_supervisor: None,
                tool_call: &tool_call,
                event_tx: &event_tx,
                metrics_collector: None,
                session_id,
                root_session_id: session_id,
                round_id: "round-1",
                round: 0,
                tools: &tools,
                config: &config,
                hook_session: None,
                hook_runtime_state: None,
                session_flags,
                available_tool_schemas: &std::sync::Arc::default(),
            })
            .await
            .unwrap();
            assert_eq!(outcome.output_cap, Some(Some(97)));
            assert!(!outcome.post_tool_hook_eligible);
            apply_test_outcome(
                &config,
                &tools,
                &tool_call,
                &mut session,
                &event_tx,
                outcome,
            )
            .await
            .unwrap();
        }

        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn ask_hook_without_parent_proxy_fails_closed_without_manual_prompt() {
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(Arc::new(AskToolHook));
        let config = AgentLoopConfig {
            hook_runner: Arc::new(runner),
            approval_delegate: Some(Arc::new(PanicLegacyApprovalDelegate)),
            ..Default::default()
        };
        let tools = Arc::new(RecordingExecutor(AtomicBool::new(false)));
        let tool_executor: Arc<dyn ToolExecutor> = tools.clone();
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let tool_call = ToolCall {
            id: "call-probe".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "probe".to_string(),
                arguments: serde_json::json!({"value": 7}).to_string(),
            },
        };
        let mut session = Session::new("hook-ask-no-parent", "model");
        session.parent_session_id = Some("parent-with-legacy-delegate".to_string());
        let session_flags = ToolExecutionSessionFlags::from_session(&session);
        let mut runtime_state = AgentRuntimeState::new(&session.id);

        let outcome = execute_tool_call_only(ToolExecutionOnlyContext {
            tool_start_emitted: None,
            session_behavior_version: None,
            vision_support: true,
            output_cap: None,
            executing_caller: None,
            executing_supervisor: None,
            tool_call: &tool_call,
            event_tx: &event_tx,
            metrics_collector: None,
            session_id: "hook-ask-no-parent",
            root_session_id: "hook-ask-no-parent",
            round_id: "round-1",
            round: 0,
            tools: &tool_executor,
            config: &config,
            hook_session: Some(&mut session),
            hook_runtime_state: Some(&mut runtime_state),
            session_flags,
            available_tool_schemas: &std::sync::Arc::default(),
        })
        .await
        .expect("missing parent is represented as a denied tool outcome");

        assert!(matches!(
            outcome.result,
            Err(ref error) if error.contains("no parent-agent reviewer")
        ));
        assert!(!tools.0.load(Ordering::SeqCst));
        assert!(
            !std::iter::from_fn(|| event_rx.try_recv().ok()).any(|event| matches!(
                event,
                AgentEvent::NeedClarification { .. } | AgentEvent::ChildApprovalRequested { .. }
            ))
        );
    }

    struct WaitingCapHook {
        decision: HookResult,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl AgentHook for WaitingCapHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeToolExecution
        }
        async fn run(
            &self,
            _: AgentHookPoint,
            payload: &HookPayload,
            session: &Session,
        ) -> HookResult {
            let HookPayload::ToolExecution { tool_call_id, .. } = payload else {
                panic!("tool seam")
            };
            let mut ctx = bamboo_agent_core::tools::ToolCtx::none(tool_call_id.clone());
            ctx.session_id = Some(session.id.clone().into());
            assert_eq!(
                bamboo_agent_core::tools::observed_tool_output_cap(&ctx),
                None,
                "BeforeTool is outside the executor observation scope"
            );
            self.entered.notify_one();
            self.release.notified().await;
            self.decision.clone()
        }
    }

    async fn execute_cap_hook_call(
        session: &mut Session,
        tools: &Arc<dyn ToolExecutor>,
        config: &AgentLoopConfig,
        call: &ToolCall,
    ) -> Result<ToolExecutionOutcome, AgentError> {
        let (event_tx, _event_rx) = mpsc::channel(128);
        let flags = ToolExecutionSessionFlags::from_session(session);
        let sid = session.id.clone();
        let mut runtime = session
            .agent_runtime_state
            .clone()
            .unwrap_or_else(|| AgentRuntimeState::new(&sid));
        let callable = effective_callable_set(
            &[call.function.name.as_str()],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        execute_model_requested_tool_call_only(
            &callable,
            ToolExecutionOnlyContext {
                tool_start_emitted: None,
                session_behavior_version: None,
                vision_support: true,
                output_cap: None,
                executing_caller: None,
                executing_supervisor: None,
                tool_call: call,
                event_tx: &event_tx,
                metrics_collector: None,
                session_id: &sid,
                root_session_id: &sid,
                round_id: "cap-hook",
                round: 0,
                tools,
                config,
                hook_session: Some(session),
                hook_runtime_state: Some(&mut runtime),
                session_flags: flags,
                available_tool_schemas: &std::sync::Arc::default(),
            },
        )
        .await
    }

    #[tokio::test]
    async fn scoped_cap_follows_real_continuing_native_hook_outcomes() {
        for cap in [None, Some(0), Some(53)] {
            for decision in [
                HookResult::Continue,
                HookResult::Allow,
                HookResult::Mutated,
                HookResult::InjectContext {
                    text: "cap-context".into(),
                },
                HookResult::WithContext {
                    result: Box::new(HookResult::Allow),
                    text: "cap-control".into(),
                },
            ] {
                let mut session = Session::new("cap-hook-session", "model");
                session.token_budget = cap.map(|n| bamboo_domain::TokenBudget {
                    max_tool_output_tokens: n,
                    ..Default::default()
                });
                let initial = serde_json::to_value(&session.token_budget).unwrap();
                let entered = Arc::new(tokio::sync::Notify::new());
                let release = Arc::new(tokio::sync::Notify::new());
                let mut runner = crate::runtime::hooks::HookRunner::new();
                runner.register(Arc::new(WaitingCapHook {
                    decision: decision.clone(),
                    entered: entered.clone(),
                    release: release.clone(),
                }));
                let config = AgentLoopConfig {
                    hook_runner: Arc::new(runner),
                    ..Default::default()
                };
                let concrete = Arc::new(ExactOwnerRecordingExecutor::default());
                let tools: Arc<dyn ToolExecutor> = concrete.clone();
                let call = probe_call("probe");
                let outcome = {
                    let execution = execute_cap_hook_call(&mut session, &tools, &config, &call);
                    tokio::pin!(execution);
                    tokio::select! {
                        result = &mut execution => panic!("hook must wait: {}", result.is_ok()),
                        _ = entered.notified() => {}
                    }
                    assert!(concrete.exact_dispatches.lock().unwrap().is_empty());
                    release.notify_one();
                    execution.await.unwrap()
                };
                assert_eq!(outcome.output_cap, Some(cap));
                assert_eq!(*concrete.output_caps.lock().unwrap(), vec![cap]);
                assert_eq!(outcome.result.unwrap().result, "exact dispatch");
                assert_eq!(
                    serde_json::to_value(&session.token_budget).unwrap(),
                    initial
                );
                assert!(session.resolved_token_budget.is_none());
                if matches!(
                    decision,
                    HookResult::InjectContext { .. } | HookResult::WithContext { .. }
                ) {
                    assert!(session
                        .messages
                        .iter()
                        .any(|m| m.content.contains("cap-context")
                            || m.content.contains("cap-control")));
                }
            }
        }
    }

    #[tokio::test]
    async fn scoped_cap_is_absent_on_real_native_control_exit_and_cancel() {
        for decision in [
            HookResult::Deny {
                reason: "blocked cap".into(),
            },
            HookResult::Ask,
            HookResult::Suspend {
                reason: "park cap".into(),
            },
            HookResult::Abort {
                reason: "abort cap".into(),
            },
        ] {
            let mut session = Session::new("cap-hook-stop", "model");
            session.token_budget = Some(bamboo_domain::TokenBudget {
                max_tool_output_tokens: 83,
                ..Default::default()
            });
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let mut runner = crate::runtime::hooks::HookRunner::new();
            runner.register(Arc::new(WaitingCapHook {
                decision,
                entered: entered.clone(),
                release: release.clone(),
            }));
            let config = AgentLoopConfig {
                hook_runner: Arc::new(runner),
                ..Default::default()
            };
            let concrete = Arc::new(ExactOwnerRecordingExecutor::default());
            let tools: Arc<dyn ToolExecutor> = concrete.clone();
            let call = probe_call("probe");
            release.notify_one();
            if let Ok(outcome) = execute_cap_hook_call(&mut session, &tools, &config, &call).await {
                assert_eq!(outcome.output_cap, None);
                assert!(outcome.result.is_err());
            }
            assert!(concrete.output_caps.lock().unwrap().is_empty());
            let mut execution =
                Box::pin(execute_cap_hook_call(&mut session, &tools, &config, &call));
            tokio::select! { biased;
                _ = &mut execution => panic!("hook must block"),
                _ = std::future::ready(()) => {}
            }
            drop(execution);
            assert!(concrete.output_caps.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn scoped_cap_native_ask_continuation_is_distinct_from_returned_ask() {
        for approve in [false, true] {
            let mut runner = crate::runtime::hooks::HookRunner::new();
            runner.register(Arc::new(AskToolHook));
            let config = AgentLoopConfig {
                hook_runner: Arc::new(runner),
                ..Default::default()
            };
            let mut session = Session::new("cap-ask", "model");
            session.token_budget = Some(bamboo_domain::TokenBudget {
                max_tool_output_tokens: 4096,
                ..Default::default()
            });
            let mut state = AgentRuntimeState::new(&session.id);
            state.bypass_permissions = true;
            session.agent_runtime_state = Some(state);
            let concrete = Arc::new(ExactOwnerRecordingExecutor::default());
            let tools: Arc<dyn ToolExecutor> = concrete.clone();
            let reviewer = Arc::new(RecordingParentReviewer {
                seen: AtomicBool::new(false),
                approve,
            });
            let outcome = bamboo_tools::with_approval_proxy(
                Some(reviewer.clone()),
                execute_cap_hook_call(&mut session, &tools, &config, &probe_call("probe")),
            )
            .await
            .unwrap();
            assert!(reviewer.seen.load(Ordering::SeqCst));
            assert_eq!(outcome.output_cap, approve.then_some(Some(4096)));
            assert_eq!(outcome.result.is_ok(), approve);
            assert_eq!(
                *concrete.output_caps.lock().unwrap(),
                if approve { vec![Some(4096)] } else { vec![] }
            );
        }
    }
    #[tokio::test]
    async fn fresh_spawn_rejects_opaque_or_uncontracted_owner_before_toolstart() {
        let callable = effective_callable_set(
            &["spawn_session", "SubAgent"],
            CapabilityLoadingMode::LegacyFullCatalog,
            &[],
        );
        for provenance in [None, Some(false), Some(true)] {
            let mut probe = NameRecordingExecutor::new(&["spawn_session", "SubAgent"]);
            probe.root_provenance = provenance;
            // Even an exact owner repeating the Root contract string
            // cannot supply the missing concrete Host instance proof.
            probe.framework_proof = false;
            let concrete = Arc::new(probe);
            let tools: Arc<dyn ToolExecutor> = concrete.clone();
            let call = probe_call("spawn_session");
            let (tx, mut rx) = mpsc::channel(64);
            let result = execute_without_hooks(&callable, &tools, &call, &tx).await;
            assert!(result
                .result
                .unwrap_err()
                .contains("session_root_port_unavailable"));
            assert!(concrete.entered().is_empty());
            assert!(std::iter::from_fn(|| rx.try_recv().ok())
                .all(|event| !matches!(event, AgentEvent::ToolStart { .. })));
            let child = probe_call("SubAgent");
            let result = execute_without_hooks(&callable, &tools, &child, &tx).await;
            assert!(result.result.is_ok());
            assert_eq!(concrete.entered(), vec!["SubAgent"]);
        }
    }

    #[tokio::test]
    async fn coordination_rejects_an_unproven_owner_before_toolstart_even_after_discovery() {
        let mut concrete = NameRecordingExecutor::new(&[SESSION_COORDINATION_TOOL_NAME]);
        concrete.framework_proof = false;
        let concrete = Arc::new(concrete);
        let tools: Arc<dyn ToolExecutor> = concrete.clone();
        let callable = effective_callable_set(
            &[SESSION_COORDINATION_TOOL_NAME],
            CapabilityLoadingMode::StickyFallback,
            &[SESSION_COORDINATION_TOOL_NAME],
        );
        let call = probe_call(SESSION_COORDINATION_TOOL_NAME);
        let (tx, mut rx) = mpsc::channel(16);
        let result = execute_without_hooks(&callable, &tools, &call, &tx).await;
        assert!(result
            .result
            .unwrap_err()
            .contains("session_framework_port_unavailable"));
        assert!(concrete.entered().is_empty());
        assert!(std::iter::from_fn(|| rx.try_recv().ok())
            .all(|event| !matches!(event, AgentEvent::ToolStart { .. })));
    }

    #[tokio::test]
    async fn fresh_spawn_dispatch_is_role_neutral_and_never_uses_child_alias() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        for version in [None, Some(1), Some(2)] {
            for ultra in [false, true] {
                for identity in ["ordinary", "supervisor", "child"] {
                    let mut session = Session::new(
                        if identity == "supervisor" {
                            DEFAULT_SUPERVISOR_SESSION_ID
                        } else {
                            "ordinary"
                        },
                        "model",
                    );
                    session.session_version = version;
                    session.set_root_orchestration_only(ultra).unwrap();
                    if identity == "supervisor" {
                        session.authority_identity = SessionAuthorityIdentity::Supervisor {
                            incarnation_id: uuid::Uuid::new_v4(),
                        };
                    } else if identity == "child" {
                        session = Session::new_child_of("child", &session, "model", "worker");
                        session.session_version = version;
                    }
                    let names: &[&str] = &["spawn_session", "SubAgent"];
                    let callable = effective_callable_set(
                        names,
                        CapabilityLoadingMode::LegacyFullCatalog,
                        &[],
                    );
                    for name in [
                        "spawn_session",
                        "spawnSession",
                        "default::spawn_session",
                        "SubAgent",
                    ] {
                        let concrete = Arc::new(NameRecordingExecutor::new(names));
                        let tools: Arc<dyn ToolExecutor> = concrete.clone();
                        let call = probe_call(name);
                        let original = call.clone();
                        let (tx, mut rx) = mpsc::channel(64);
                        let outcome = execute_model_requested_tool_call_only(
                            &callable,
                            ToolExecutionOnlyContext {
                                tool_start_emitted: None,
                                session_behavior_version: version,
                                vision_support: true,
                                output_cap: None,
                                executing_caller: None,
                                executing_supervisor:
                                    ExecutingSupervisorObservation::capture_from_executing_session(
                                        &session,
                                    ),
                                tool_call: &call,
                                event_tx: &tx,
                                metrics_collector: None,
                                session_id: &session.id,
                                root_session_id: &session.root_session_id,
                                round_id: "versioned-root",
                                round: 0,
                                tools: &tools,
                                config: &AgentLoopConfig::default(),
                                hook_session: None,
                                hook_runtime_state: None,
                                session_flags: ToolExecutionSessionFlags::from_session(&session),
                                available_tool_schemas: &std::sync::Arc::default(),
                            },
                        )
                        .await
                        .unwrap();
                        let allowed = true;
                        assert_eq!(
                            outcome.result.is_ok(),
                            allowed,
                            "{version:?}/{ultra}/{identity}/{name}"
                        );
                        assert_eq!(call, original, "history keeps the caller spelling");
                        let selected = if name == "SubAgent" {
                            "SubAgent"
                        } else {
                            "spawn_session"
                        };
                        assert_eq!(
                            concrete.entered(),
                            if allowed {
                                vec![selected.to_owned()]
                            } else {
                                vec![]
                            }
                        );
                        assert_eq!(
                            std::iter::from_fn(|| rx.try_recv().ok())
                                .filter(|event| matches!(event, AgentEvent::ToolStart { .. }))
                                .count(),
                            usize::from(allowed)
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn legacy_standard_root_with_empty_root_id_keeps_explicit_nonframework_embedding() {
        let names = [
            "session_history",
            "session_history_current",
            "session_message",
        ];
        let callable =
            effective_callable_set(&names, CapabilityLoadingMode::LegacyFullCatalog, &[]);
        for original_caller in [false, true] {
            let mut session = Session::new("legacy-standard-root", "model");
            session.session_version = None;
            session.root_session_id.clear();
            let caller = bamboo_domain::SessionCallerReference::from(&session);
            let mut concrete = NameRecordingExecutor::new(&names);
            concrete.framework_proof = false;
            let concrete = Arc::new(concrete);
            let tools: Arc<dyn ToolExecutor> = concrete.clone();
            for name in names {
                let call = probe_call(name);
                let (tx, _rx) = mpsc::channel(64);
                let outcome = execute_model_requested_tool_call_only(
                    &callable,
                    ToolExecutionOnlyContext {
                        tool_start_emitted: None,
                        session_behavior_version: None,
                        vision_support: true,
                        output_cap: None,
                        executing_caller: original_caller.then_some(&caller),
                        executing_supervisor: None,
                        tool_call: &call,
                        event_tx: &tx,
                        metrics_collector: None,
                        session_id: &session.id,
                        root_session_id: &session.root_session_id,
                        round_id: "legacy-empty-root",
                        round: 0,
                        tools: &tools,
                        config: &AgentLoopConfig::default(),
                        hook_session: None,
                        hook_runtime_state: None,
                        session_flags: ToolExecutionSessionFlags::from_session(&session),
                        available_tool_schemas: &std::sync::Arc::default(),
                    },
                )
                .await
                .unwrap();
                assert!(outcome.result.is_ok(), "{original_caller}/{name}");
            }
            assert_eq!(concrete.entered(), names);
        }
    }

    #[tokio::test]
    async fn versioned_spawn_missing_disabled_unloaded_and_shadowed_owners_refuse_before_toolstart()
    {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        session.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let concrete = Arc::new(NameRecordingExecutor::new(&[
            "SubAgent",
            "spawn_session",
            "vendor::spawn_session",
        ]));
        let tools: Arc<dyn ToolExecutor> = concrete.clone();
        for (names, mode, loaded, reference, allowed) in [
            (
                vec!["SubAgent"],
                CapabilityLoadingMode::LegacyFullCatalog,
                vec![],
                "spawn_session",
                false,
            ),
            (
                vec!["SubAgent", "spawn_session"],
                CapabilityLoadingMode::Progressive,
                vec!["SubAgent"],
                "spawnSession",
                false,
            ),
            (
                vec!["SubAgent", "spawn_session"],
                CapabilityLoadingMode::Progressive,
                vec!["spawn_session"],
                "spawnSession",
                true,
            ),
            (
                vec!["SubAgent", "spawn_session"],
                CapabilityLoadingMode::LegacyFullCatalog,
                vec![],
                "vendor::spawn_session",
                false,
            ),
        ] {
            let callable = effective_callable_set(&names, mode, &loaded);
            let call = probe_call(reference);
            let (tx, mut rx) = mpsc::channel(64);
            let before = concrete.entered().len();
            let outcome = execute_model_requested_tool_call_only(
                &callable,
                ToolExecutionOnlyContext {
                    tool_start_emitted: None,
                    session_behavior_version: Some(2),
                    vision_support: true,
                    output_cap: None,
                    executing_caller: None,
                    executing_supervisor:
                        ExecutingSupervisorObservation::capture_from_executing_session(&session),
                    tool_call: &call,
                    event_tx: &tx,
                    metrics_collector: None,
                    session_id: &session.id,
                    root_session_id: &session.root_session_id,
                    round_id: "versioned-missing",
                    round: 0,
                    tools: &tools,
                    config: &AgentLoopConfig::default(),
                    hook_session: None,
                    hook_runtime_state: None,
                    session_flags: ToolExecutionSessionFlags::from_session(&session),
                    available_tool_schemas: &std::sync::Arc::default(),
                },
            )
            .await
            .unwrap();
            assert_eq!(outcome.result.is_ok(), allowed, "{reference}/{loaded:?}");
            assert_eq!(concrete.entered().len() - before, usize::from(allowed));
            assert_eq!(
                std::iter::from_fn(|| rx.try_recv().ok())
                    .filter(|event| matches!(event, AgentEvent::ToolStart { .. }))
                    .count(),
                usize::from(allowed)
            );
        }
        assert!(concrete
            .entered()
            .iter()
            .all(|name| name == "spawn_session"));
    }
}
