//! Tool execution helpers for the agent loop runner.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bamboo_tools::parallel::{Access, Reservations};
use futures::stream::FuturesOrdered;
use tokio::sync::mpsc;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::{
    ExecutingSupervisorObservation, ToolCall, ToolExecutor, ToolSchema,
};
use bamboo_agent_core::{AgentError, AgentEvent, Role, Session};
use bamboo_domain::future::boxed_for_debug;
use bamboo_domain::{
    AgentHookPoint, AgentRuntimeState, CapabilityLoadingMode, EffectiveCallableSet,
};
use bamboo_llm::LLMProvider;
use bamboo_metrics::types::ToolDecision;
use bamboo_metrics::{MetricsCollector, RoundStatus as MetricsRoundStatus};

pub(super) use learning::relevance::LessonQuery;
#[cfg(test)]
pub(super) use learning::tests::{seed as seed_lesson, Fixture as LearningFixture};
pub(super) use learning::with_repair_writer;
pub(crate) use no_progress::quiet_poll_guard_active;
pub(crate) use policy::{discovery_tool_fingerprint, ToolPolicyGuard};

const INVALID_TOOL_NAME_MESSAGE: &str = "Invalid tool name. Use the exact function name from the tool definitions and put its parameters in arguments.";

/// The per-call runner treats a repair that yields an empty object as
/// irrecoverable. An explicitly empty input or object remains valid.
pub(super) fn executable_arguments(arguments: &str) -> Option<(serde_json::Value, Option<String>)> {
    let (value, warning) = bamboo_agent_core::tools::parse_tool_args_best_effort(arguments);
    parsed_arguments_are_executable(&value, warning.is_some()).then_some((value, warning))
}

/// Check provider arguments before persisting the callable tool batch.
pub(super) fn streamed_arguments_are_executable(arguments: &str) -> bool {
    let (value, warning) =
        bamboo_agent_core::tools::parse_streamed_tool_args_best_effort(arguments);
    parsed_arguments_are_executable(&value, warning.is_some())
}

fn parsed_arguments_are_executable(value: &serde_json::Value, repair_needed: bool) -> bool {
    !repair_needed || !value.as_object().is_some_and(serde_json::Map::is_empty)
}

pub(super) fn invalid_arguments_message(tool_name: &str) -> String {
    format!("Invalid JSON arguments for tool '{tool_name}'. Rewrite the call with a complete JSON object.")
}

fn build_context_pressure(session: &Session) -> Option<output_compressor::ContextPressure> {
    let usage = session.token_usage.as_ref()?;
    let budget = session.effective_token_budget()?;
    let trigger = budget.compression_trigger_context_tokens();
    if trigger == 0 {
        return None;
    }
    let remaining = trigger.saturating_sub(usage.total_tokens);
    let percent = ((usage.total_tokens as f64 / trigger as f64) * 100.0).min(100.0) as u8;
    Some(output_compressor::ContextPressure {
        usage_percent: percent,
        remaining_tokens: remaining,
    })
}

/// Build the task-aware compression hint from the ACTIVE task item's completion
/// criteria (+ description), so a truncated tool output preferentially preserves
/// lines relevant to what the task is verifying (Phase 4). `None` when there is
/// no active task or it yields no significant terms.
fn build_task_compression_hint(
    task_context: &Option<TaskLoopContext>,
) -> Option<output_compressor::TaskCompressionHint> {
    let ctx = task_context.as_ref()?;
    let item = ctx
        .items
        .iter()
        .find(|item| Some(&item.id) == ctx.active_item_id.as_ref())?;
    let mut phrases = item.completion_criteria.clone();
    phrases.push(item.description.clone());
    let hint = output_compressor::TaskCompressionHint::from_phrases(phrases);
    (!hint.is_empty()).then_some(hint)
}

mod admitted;
mod child_inspection;
mod clarification;
mod condition_wait;
mod events;
mod execution_paths;
mod learning;
mod loop_state;
pub(crate) mod mcp_projection;
pub(super) mod mcp_tasks;
#[cfg(test)]
mod model_progress_feedback_tests;
mod no_progress;
mod observation_guard;
mod output_compressor;
mod per_call;
pub use per_call::execute_approved_tool;
mod policy;
mod progress_feedback;
#[cfg(test)]
mod progress_hint_tests;
mod quiet_poll;
mod read_snapshot_feedback;
#[cfg(test)]
mod supervisor_dispatch_tests;
mod task;
pub(super) use task::apply_status_updates;
#[cfg(test)]
pub(super) use task::maybe_handle_taskwrite;
pub(crate) mod tool_error_collector;

use loop_state::RoundExecutionState;

// Bound live processes only. Reads and queued dependencies use no slots.
const MAX_RUNNING_COMMANDS: usize = 4;

fn noninteractive_admission(flags: bamboo_agent_core::tools::ToolExecutionSessionFlags) -> bool {
    !flags.plan_read_only && (flags.auto_approve_permissions || flags.bypass_permissions)
}

// Only a start from this dispatch can own a completion, even if a provider
// reuses a call ID. A proposal that never reached a decision has no outcome.
fn completion_metrics<'a>(
    collector: Option<&'a MetricsCollector>,
    round_id: &str,
    call_id: &str,
    started: bool,
    outcome: &per_call::ToolExecutionOutcome,
) -> Option<&'a MetricsCollector> {
    if started {
        return collector;
    }
    if outcome.rejected_before_dispatch {
        if let Some(metrics) = collector {
            metrics.record_tool_decision(round_id, call_id, ToolDecision::RefusedBeforeDispatch);
        }
    }
    None
}

fn canonical_cli_request(call: &ToolCall) -> bool {
    call.function.name == "exec_command"
        && executable_arguments(&call.function.arguments).is_some_and(|(args, _)| {
            args.get("cmd")
                .and_then(serde_json::Value::as_str)
                .and_then(bamboo_mcp::skill::Command::parse)
                .is_some()
        })
}

fn is_shared_read(tool_call: &ToolCall, tools: &Arc<dyn ToolExecutor>) -> bool {
    let normalized = bamboo_tools::normalize_tool_ref(&tool_call.function.name)
        .unwrap_or_else(|| tool_call.function.name.trim().to_string());

    let canonical = bamboo_tools::resolve_alias(&normalized)
        .map(|s: &str| s.to_string())
        .unwrap_or(normalized);

    let mut effective_call = tool_call.clone();
    effective_call.function.name = canonical;

    // MCP CLI dispatch must re-read the current session's authorized catalog.
    !canonical_cli_request(&effective_call)
        && bamboo_tools::parallel::ToolCallRuntime::supports_parallel(tools, &effective_call)
}

/// Return only operations whose resources can be determined without taking
/// ownership of the mutable session. Unresolved writes fail closed.
async fn concurrent_access(
    call: &ToolCall,
    tools: &Arc<dyn ToolExecutor>,
    admitted: Option<&str>,
    flags: bamboo_agent_core::tools::ToolExecutionSessionFlags,
    may_write: bool,
) -> Option<Access> {
    let name = call.function.name.as_str();
    let exact = admitted == Some(name);
    if exact && matches!(name, "Write" | "Edit" | "exec_command") {
        if !noninteractive_admission(flags) {
            return None;
        }
        if name == "exec_command" {
            if !super::session_setup::tool_schemas::native_cli(tools.as_ref())
                || canonical_cli_request(call)
            {
                return None;
            }
            return bamboo_tools::tools::exec_command::observation_access(&call.function.arguments);
        }
        return Access::native_file(tools.as_ref(), call).await;
    }
    if !is_shared_read(call, tools) {
        return None;
    }
    if may_write && exact && name == "Read" {
        return Some(
            Access::native_file(tools.as_ref(), call)
                .await
                .unwrap_or(Access::WorkspaceRead),
        );
    }
    Some(Access::WorkspaceRead)
}

/// Preserve the current full-catalog behavior at execution boundaries that do
/// not yet have a progressive provider adapter. The input is already filtered
/// for this session/round, so the rebuilt classified view contains only those
/// eligible schemas; HostOnly entries remain non-callable by domain policy.
pub(crate) fn legacy_effective_callable_set(
    eligible_tool_schemas: &[ToolSchema],
) -> EffectiveCallableSet {
    let catalog = eligible_tool_schemas
        .iter()
        .filter_map(|schema| {
            bamboo_domain::ClassifiedToolIdentity::from_schema_name(&schema.function.name)
        })
        .collect::<Vec<_>>();
    EffectiveCallableSet::from_identities(
        &catalog,
        CapabilityLoadingMode::LegacyFullCatalog,
        std::iter::empty::<&str>(),
    )
}

pub(crate) struct RoundToolExecutionResult {
    pub condition_wait: Option<bamboo_domain::ConditionWait>,
    pub awaiting_clarification: bool,
    pub waiting_for_children: bool,
    pub yield_supervisor_wait: bool,
    pub round_status: MetricsRoundStatus,
    pub round_error: Option<String>,
}

struct SingleToolExecutionControl {
    should_break: bool,
    stop_round: bool,
}

fn checkpointed_argument_failure(
    failed_arguments: &HashSet<String>,
    tool_call: &ToolCall,
) -> Option<per_call::ToolExecutionOutcome> {
    failed_arguments
        .contains(&tool_call.function.arguments)
        .then(|| {
            per_call::ToolExecutionOutcome::rejected_before_dispatch(invalid_arguments_message(
                &tool_call.function.name,
            ))
        })
}

#[allow(clippy::too_many_arguments)]
async fn execute_and_apply_single_tool_call(
    vision_support: bool,
    tool_call: &ToolCall,
    event_tx: &mpsc::Sender<AgentEvent>,
    metrics_collector: Option<&MetricsCollector>,
    session_id: &str,
    round_id: &str,
    round: usize,
    session: &mut Session,
    tools: &Arc<dyn ToolExecutor>,
    config: &AgentLoopConfig,
    effective_callable_set: &EffectiveCallableSet,
    // Pre-built per-round snapshot of the executor's full tool-schema list —
    // avoids re-cloning every schema on each tool call.
    available_tool_schemas: &Arc<[ToolSchema]>,
    runtime_state: &mut AgentRuntimeState,
    task_context: &mut Option<TaskLoopContext>,
    state: &mut RoundExecutionState,
    policy_guard: &mut policy::ToolPolicyGuard,
) -> Result<SingleToolExecutionControl, AgentError> {
    let session_flags =
        bamboo_agent_core::tools::ToolExecutionSessionFlags::from_session_and_configured_mode(
            session,
            config.permission_mode.unwrap_or_default(),
        );
    let executing_caller = bamboo_domain::SessionCallerReference::from(&*session);
    let root_session_id = session.root_session_id.clone();
    let executing_supervisor =
        ExecutingSupervisorObservation::capture_from_executing_session(session);
    let session_behavior_version = session.session_version;
    let admitted_execution_name = per_call::resolve_callable_for_session(
        session_behavior_version,
        effective_callable_set,
        &tool_call.function.name,
    );
    // Plan mode gate: block mutating tools (except pause/clarification tools)
    if session_flags.plan_read_only {
        let tool_name = tool_call.function.name.trim();
        // An unavailable legacy shell call will be rejected by admission with
        // recovery guidance that respects the same read-only flag.
        let retired_shell = admitted_execution_name.is_none()
            && bamboo_domain::tool_names::retired_shell_tool_replacement(tool_name).is_some();
        // No global Plan exemption for a same-named registry or MCP tool.
        use crate::session_app::child_session::shared_brief::{Binding, CONTRACT, READER};
        let brief = tool_call.function.name == READER
            && admitted_execution_name.as_deref() == Some(READER)
            && tools.execution_contract_for_exact(READER) == Some(CONTRACT)
            && Binding::current(session).is_some();
        if !retired_shell && !brief && !bamboo_tools::orchestrator::plan_mode_allows_tool(tool_name)
        {
            tracing::warn!(
                "[{}][round:{}] Plan mode blocked mutating tool: tool_call_id={}, tool_name={}",
                session_id,
                round,
                tool_call.id,
                tool_name
            );
            let error = if admitted_execution_name.is_none()
                && effective_callable_set.is_malformed_model_reference(tool_name)
            {
                INVALID_TOOL_NAME_MESSAGE.to_owned()
            } else {
                format!("Plan mode: {tool_name} operation blocked")
            };
            let outcome = per_call::ToolExecutionOutcome::rejected_before_dispatch(error);
            let task_hint = build_task_compression_hint(task_context);
            let outcome = output_compressor::maybe_compress(
                &tool_call.function.name,
                &tool_call.function.arguments,
                session_id,
                outcome,
                session
                    .effective_token_budget()
                    .map(|b| b.max_tool_output_tokens)
                    .unwrap_or(0),
                build_context_pressure(session),
                task_hint.as_ref(),
            )
            .await;
            let should_break = per_call::apply_tool_execution_outcome(
                per_call::ToolExecutionApplyContext {
                    policy_guard,
                    admitted_execution_name: admitted_execution_name.as_deref(),
                    empty_running_poll: None,
                    tool_call,
                    event_tx,
                    metrics_collector: completion_metrics(
                        metrics_collector,
                        round_id,
                        &tool_call.id,
                        false,
                        &outcome,
                    ),
                    session_id,
                    round_id,
                    round,
                    session,
                    tools,
                    session_flags,
                    config,
                    runtime_state,
                    task_context,
                    state,
                },
                outcome,
                None,
            )
            .await?;
            return Ok(SingleToolExecutionControl {
                should_break,
                stop_round: false,
            });
        }
    }

    let quiet_tracking_active =
        no_progress::quiet_poll_guard_active(session, runtime_state, config);
    if quiet_tracking_active && policy_guard.quiet_polls.pending() {
        policy_guard.quiet_polls.retain_owned_handles(
            &bamboo_tools::tools::bash_runtime::uncollected_polled_shells_for_session(session_id),
        );
    }
    let checkpointed_failure =
        checkpointed_argument_failure(&state.checkpointed_failed_arguments, tool_call).or_else(
            || {
                crate::session_app::child_session::team_review::rejection(
                    session,
                    admitted_execution_name.as_deref(),
                    &tool_call.function.arguments,
                )
                .map(per_call::ToolExecutionOutcome::rejected_before_dispatch)
            },
        );
    let suppressed = (checkpointed_failure.is_none() && quiet_tracking_active)
        .then(|| {
            policy_guard
                .quiet_polls
                .suppress(tool_call, admitted_execution_name.as_deref())
        })
        .flatten();
    let mut stop_round = false;
    let tool_start_emitted = AtomicBool::new(false);
    let mut repair_attempt = None;
    let outcome = match policy_guard.check_before_execution_for_name(
        tool_call,
        0,
        admitted_execution_name.as_deref(),
    ) {
        Ok(()) if checkpointed_failure.is_some() => {
            checkpointed_failure.expect("checked argument failure")
        }
        Ok(()) if suppressed.is_some() => {
            if let Some(metrics) = metrics_collector {
                metrics.record_tool_decision(round_id, &tool_call.id, ToolDecision::Skipped);
            }
            per_call::ToolExecutionOutcome {
                output_cap: None,
                permission_replay_origin: None,
                needs_human: None,
                portable_tool: per_call::portable_tool_for_admitted_call(
                    session_behavior_version,
                    effective_callable_set,
                    tool_call,
                ),
                post_tool_hook_eligible: false,
                managed_running_violation: false,
                rejected_before_dispatch: false,
                result: Ok(suppressed.expect("checked suppression")),
                tool_duration: std::time::Duration::ZERO,
            }
        }
        Ok(()) => {
            if admitted_execution_name.as_deref() == Some("exec_command")
                && !session_flags.plan_read_only
            {
                repair_attempt = boxed_for_debug(|| {
                    learning::Learning::begin_repair(session, config, tools.as_ref(), tool_call)
                })
                .await;
            }
            let managed_parallel_call = crate::runtime::loop_control::suspension::active(config)
                && is_shared_read(tool_call, tools);
            let dispatch = per_call::execute_model_requested_tool_call_only(
                effective_callable_set,
                per_call::ToolExecutionOnlyContext {
                    session_behavior_version,
                    vision_support,
                    output_cap: None,
                    tool_call,
                    event_tx,
                    metrics_collector,
                    tool_start_emitted: Some(&tool_start_emitted),
                    session_id,
                    root_session_id: &root_session_id,
                    executing_supervisor,
                    executing_caller: Some(&executing_caller),
                    round_id,
                    round,
                    tools,
                    config,
                    // Portable hooks can be enabled while ToolStart is awaiting
                    // delivery. Sequential calls always carry the state needed
                    // by the execution-time hook check.
                    hook_session: Some(&mut *session),
                    hook_runtime_state: Some(&mut *runtime_state),
                    session_flags,
                    available_tool_schemas,
                },
            );
            let dispatch = bamboo_tools::tools::exec_command::with_start_observer(
                repair_attempt.as_ref().map(|attempt| {
                    attempt.clone()
                        as std::sync::Arc<dyn bamboo_tools::tools::exec_command::StartObserver>
                }),
                dispatch,
            );
            if managed_parallel_call {
                // Routing an active managed call through the sequential apply
                // boundary must retain the old parallel path's finite limits.
                let timeout = std::time::Duration::from_secs(
                    config
                        .per_tool_timeout_secs
                        .min(config.parallel_batch_timeout_secs),
                );
                match bamboo_infrastructure::telemetry::with_timeout(timeout, dispatch).await {
                    Ok(result) => result?,
                    Err(_) => {
                        let violation = bamboo_agent_core::tools::suspension_running_violated();
                        if violation {
                            if let Some(resources) = bamboo_tools::LocalTaskResources::current() {
                                resources.record_unconfirmed(
                                    crate::runtime::loop_control::suspension::RUNNING_REFUSAL,
                                );
                            }
                        }
                        per_call::ToolExecutionOutcome {
                            output_cap: None,
                            permission_replay_origin: None,
                            needs_human: None,
                            portable_tool: per_call::portable_tool_for_admitted_call(
                                session_behavior_version,
                                effective_callable_set,
                                tool_call,
                            ),
                            post_tool_hook_eligible: !violation,
                            managed_running_violation: violation,
                            rejected_before_dispatch: false,
                            result: Err(if violation {
                                crate::runtime::loop_control::suspension::RUNNING_REFUSAL.into()
                            } else {
                                format!(
                                    "Tool '{}' timed out after {:?}",
                                    tool_call.function.name, timeout
                                )
                            }),
                            tool_duration: timeout,
                        }
                    }
                }
            } else {
                dispatch.await?
            }
        }
        Err(violation) => {
            stop_round = violation.should_stop_round();
            let message = violation.into_message();
            tracing::warn!(
                "[{}][round:{}] Tool call blocked by policy before execution: tool_call_id={}, tool_name={}, error={}",
                session_id,
                round,
                tool_call.id,
                tool_call.function.name,
                message
            );
            per_call::ToolExecutionOutcome::rejected_before_dispatch(message)
        }
    };

    // Compare raw output: changing evidence hidden by compression is still progress.
    let raw_fingerprint = policy::dispatched_tool_fingerprint(tool_call, &outcome);
    if let Some(attempt) = repair_attempt {
        boxed_for_debug(|| {
            policy_guard
                .learning
                .finish_repair(session, config, tools.as_ref(), attempt, &outcome)
        })
        .await;
    }
    boxed_for_debug(|| {
        policy_guard.learning.observe(
            session,
            config,
            tools.as_ref(),
            session_flags.plan_read_only,
            &outcome,
        )
    })
    .await;
    policy_guard.observe_raw_observation(tool_call, &outcome.result);
    policy_guard.child_inspections.observe(
        tool_call,
        &outcome.result,
        outcome
            .portable_tool
            .as_ref()
            .map(|tool| tool.execution_name())
            .or(admitted_execution_name.as_deref()),
    );
    if quiet_tracking_active {
        policy_guard
            .quiet_polls
            .observe(tool_call, &outcome, admitted_execution_name.as_deref());
        // Foreign implementations under the reserved spelling cannot retain
        // evidence for an absent handle or another owner's command. Expired
        // handles must not permanently occupy the bounded policy capacity.
        policy_guard.quiet_polls.retain_owned_handles(
            &bamboo_tools::tools::bash_runtime::uncollected_polled_shells_for_session(session_id),
        );
    }
    // Use exactly the scalar observed by this dispatch, including unknown/zero.
    // Pre-dispatch failures retain the original local projection.
    let max_tool_tokens = outcome
        .output_cap
        .unwrap_or_else(|| {
            session
                .effective_token_budget()
                .map(|budget| budget.max_tool_output_tokens)
        })
        .unwrap_or(0);
    let empty_running_poll = metrics_collector.and_then(|_| {
        quiet_poll::measure_poll(tool_call, &outcome, admitted_execution_name.as_deref())
    });
    // Compress tool output before applying
    let task_hint = build_task_compression_hint(task_context);
    let outcome = if outcome
        .result
        .as_ref()
        .is_ok_and(|result| mcp_tasks::is_mcp_running_receipt(&tool_call.id, &result.result))
    {
        outcome
    } else {
        output_compressor::maybe_compress(
            &tool_call.function.name,
            &tool_call.function.arguments,
            session_id,
            outcome,
            max_tool_tokens,
            build_context_pressure(session),
            task_hint.as_ref(),
        )
        .await
    };
    let should_break = per_call::apply_tool_execution_outcome(
        per_call::ToolExecutionApplyContext {
            policy_guard,
            admitted_execution_name: admitted_execution_name.as_deref(),
            empty_running_poll,
            tool_call,
            event_tx,
            metrics_collector: completion_metrics(
                metrics_collector,
                round_id,
                &tool_call.id,
                tool_start_emitted.load(Ordering::Relaxed),
                &outcome,
            ),
            session_id,
            round_id,
            round,
            session,
            tools,
            session_flags,
            config,
            runtime_state,
            task_context,
            state,
        },
        outcome,
        raw_fingerprint,
    )
    .await?;

    Ok(SingleToolExecutionControl {
        should_break,
        stop_round,
    })
}

/// Request compression when the just-completed call in the current batch
/// produced a successful compact_context result.
fn detect_manual_compression_request(session: &mut Session, completed_call_id: &str) {
    if session.force_manual_compression.is_some() {
        return;
    }

    let Some((index, assistant)) = session
        .messages
        .iter()
        .enumerate()
        .rev()
        .find(|(_, message)| matches!(message.role, Role::Assistant | Role::User))
        .filter(|(_, message)| message.role == Role::Assistant && !message.compressed)
    else {
        return;
    };
    let results = &session.messages[index + 1..];
    let Some(call) = assistant.tool_calls.iter().flatten().find(|call| {
        call.id == completed_call_id
            && call.function.name == "compact_context"
            && results.iter().any(|result| {
                result.role == Role::Tool
                    && !result.compressed
                    && result.tool_success == Some(true)
                    && result.tool_call_id.as_deref() == Some(call.id.as_str())
            })
    }) else {
        return;
    };
    let instructions = serde_json::from_str::<serde_json::Value>(&call.function.arguments)
        .ok()
        .and_then(|args| args["instructions"].as_str().map(str::to_owned));
    tracing::info!("detected compact_context tool call, flagging for manual compression");
    session.force_manual_compression = Some(instructions.unwrap_or_default());
}

/// Best-effort mid-turn context compression, run after a single tool result.
///
/// Mid-turn compression is an OPTIMIZATION, never a correctness requirement. By
/// the time it runs the assistant turn is already mid-execution: the assistant
/// message (carrying this round's `tool_calls`) has been appended and one or
/// more tools have run and committed their side effects. If the host
/// summarization LLM call fails transiently (HTTP 500 / 429 / timeout), that
/// error MUST NOT propagate out of `execute_round_tool_calls`. Propagating it
/// surfaces the failure to the per-turn retry loop, which would either
///   (a) classify it as retryable and re-run the WHOLE turn — appending a
///       SECOND assistant message, re-billing the LLM, and orphaning the
///       not-yet-executed tool calls; or
///   (b) fail the turn terminally and abort the remaining tools.
/// Both corrupt session state over a discardable optimization.
///
/// So this function is INFALLIBLE by construction: a compression failure is
/// logged and swallowed, and the turn keeps executing its remaining tools with
/// the uncompressed context. Compression is retried on the next natural
/// trigger. (issue #238)
#[allow(clippy::too_many_arguments)]
async fn maybe_apply_mid_turn_context_compression_after_tool(
    session: &mut Session,
    config: &AgentLoopConfig,
    llm: &Arc<dyn LLMProvider>,
    event_tx: &mpsc::Sender<AgentEvent>,
    session_id: &str,
    model_name: Option<&str>,
    completed_call_id: &str,
    tool_schemas: &[ToolSchema],
) {
    let Some(model_name) = model_name else {
        return;
    };

    detect_manual_compression_request(session, completed_call_id);

    match super::round_lifecycle::maybe_apply_mid_turn_context_compression(
        session,
        config,
        llm,
        event_tx,
        session_id,
        model_name,
        tool_schemas,
    )
    .await
    {
        Ok(true) => {
            tracing::debug!(
                "[{}] Applied mid-turn host context compression after single tool result",
                session_id
            );
        }
        Ok(false) => {}
        // Degrade gracefully: a transient summarization failure must never abort
        // or retry the whole turn — keep running the remaining tools uncompressed.
        Err(error) => {
            tracing::warn!(
                "[{}] Mid-turn context compression failed; continuing the turn with uncompressed context (best-effort, will retry on next trigger): {}",
                session_id,
                error
            );
        }
    }
}

pub(crate) struct RoundToolExecution<'a, 'frame> {
    pub(crate) tool_calls: &'a [ToolCall],
    pub(crate) frame: &'a crate::runtime::runner::round_frame::RoundFrame<'frame>,
    pub(crate) session: &'a mut Session,
    pub(crate) runtime_state: &'a mut AgentRuntimeState,
    pub(crate) policy_guard: &'a mut ToolPolicyGuard,
    pub(crate) task_context: &'a mut Option<TaskLoopContext>,
    pub(crate) compression_model_name: Option<&'a str>,
    pub(crate) tool_schemas: &'a [ToolSchema],
    /// Provider/session-resolved function membership at this conversation position.
    pub(crate) effective_callable_set: &'a EffectiveCallableSet,
}

pub(crate) async fn execute_round_tool_calls(
    execution: RoundToolExecution<'_, '_>,
) -> Result<RoundToolExecutionResult, AgentError> {
    execute_checkpointed_tool_calls(execution, HashSet::new()).await
}

async fn execute_checkpointed_tool_calls(
    execution: RoundToolExecution<'_, '_>,
    failed_arguments: HashSet<String>,
) -> Result<RoundToolExecutionResult, AgentError> {
    let boundary =
        ToolBoundary::load(execution.frame, execution.session, execution.runtime_state).await?;
    execute_admitted_tool_calls(boundary, execution, failed_arguments).await
}

/// A single-use snapshot for the first dispatch window. The executor catalog
/// is metadata, distinct from the live, model-authorized subset. Never carry
/// this snapshot through an intent write or into the next model response.
pub(super) struct ToolBoundary(Arc<[ToolSchema]>);

impl ToolBoundary {
    pub(super) async fn before_dispatch(
        frame: &super::round_frame::RoundFrame<'_>,
        session: &mut Session,
        runtime_state: &mut AgentRuntimeState,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<Self, AgentError> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(AgentError::Cancelled),
            result = Self::load(frame, session, runtime_state) => result,
        }
    }

    async fn load(
        frame: &super::round_frame::RoundFrame<'_>,
        session: &mut Session,
        runtime_state: &mut AgentRuntimeState,
    ) -> Result<Self, AgentError> {
        // Start the authoritative read before materializing executor metadata.
        // Neither future can invoke a tool or escape this round.
        let (authority, schemas) = tokio::join!(
            biased;
            Self::refresh(frame.config, session, runtime_state),
            async { frame.tools.list_tools().into() },
        );
        authority?;
        Ok(Self(schemas))
    }

    async fn refresh(
        config: &crate::runtime::config::AgentLoopConfig,
        session: &mut Session,
        runtime_state: &mut AgentRuntimeState,
    ) -> Result<(), AgentError> {
        let started = std::time::Instant::now();
        let owner = config
            .persistence
            .as_ref()
            .and_then(|p| p.root_actor_writer());
        super::state_bridge::refresh_tool_boundary_authorities(
            session,
            runtime_state,
            config.storage.as_ref(),
            owner,
        )
        .await?;
        tracing::debug!(target:"bamboo.session_persistence",phase="tool_authority_refreshed",
            elapsed_us=started.elapsed().as_micros() as u64, "Checked current tool permissions");
        Ok(())
    }
}

pub(super) async fn execute_admitted_tool_calls(
    boundary: ToolBoundary,
    execution: RoundToolExecution<'_, '_>,
    failed_arguments: HashSet<String>,
) -> Result<RoundToolExecutionResult, AgentError> {
    // Retain observation outside the pre-Start parallel timeouts. Per-call
    // observers share this token, even if their futures are dropped.
    let control = execution.frame.config.loop_control.as_ref();
    let resolve = |reference: &str| {
        per_call::resolve_callable_for_session(
            execution.session.session_version,
            execution.effective_callable_set,
            reference,
        )
    };
    let ordinary_root = execution.session.kind == bamboo_domain::SessionKind::Root
        && execution.session.authority_identity.is_ordinary();
    let call_batch = if execution.frame.config.persistence.is_some()
        && (ordinary_root
            || execution.tool_calls.iter().any(|call| {
                resolve(&call.function.name).as_deref().is_some_and(|name| {
                    name == "SubAgent"
                        || bamboo_domain::tool_names::personal_tool_contract(name).is_some()
                })
            })) {
        bamboo_agent_core::tools::context::AssistantToolCallBatch::capture_checkpointed(
            execution.session,
            execution.tool_calls,
            &failed_arguments,
            resolve,
        )
    } else {
        None
    };
    let session_id = execution.session.id.clone();
    let shell_workspace =
        bamboo_tools::tools::exec_command::ShellWorkspace::capture(execution.session);
    let reader = super::image_fallback::round_needs_image_references(
        execution.tool_calls,
        execution.effective_callable_set,
        execution
            .frame
            .config
            .hook_runner
            .has_hooks_for(AgentHookPoint::BeforeToolExecution),
    )
    .then(|| {
        super::image_fallback::image_reference_reader(
            &*execution.session,
            execution.frame.config.attachment_reader.clone(),
        )
    });
    // Keep the round future on the heap while its task-local scope passes
    // through the runner's fixed stack.
    let dispatch = bamboo_agent_core::tools::context::AssistantToolCallBatch::scope(
        call_batch,
        Box::pin(async move {
            let round = boxed_for_debug(|| {
                execute_round_tool_calls_inner(boundary, execution, failed_arguments)
            });
            if let Some(reader) = reader {
                bamboo_tools::tools::view_image::with_image_reference_reader(
                    &session_id,
                    reader,
                    round,
                )
                .await
            } else {
                round.await
            }
        }),
    );
    let dispatch =
        bamboo_tools::tools::exec_command::ShellWorkspace::scope(shell_workspace, dispatch);
    if let Some(control) = control {
        let (result, observation) =
            bamboo_agent_core::tools::observe_tool_suspension(false, dispatch).await;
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
        dispatch.await
    }
}

// Resolve the same exact registration or legacy alias as dispatch. A text-only
// batch has no dependency on the provider's vision capability service.
async fn batch_vision_support(
    calls: &[ToolCall],
    version: Option<u32>,
    callable: &EffectiveCallableSet,
    llm: &dyn LLMProvider,
    model: &str,
) -> bool {
    calls.iter().any(|call| {
        per_call::resolve_callable_for_session(version, callable, &call.function.name).as_deref()
            == Some("ViewImage")
    }) && llm.supports_vision(model).await
}

async fn execute_round_tool_calls_inner(
    boundary: ToolBoundary,
    execution: RoundToolExecution<'_, '_>,
    failed_arguments: HashSet<String>,
) -> Result<RoundToolExecutionResult, AgentError> {
    let RoundToolExecution {
        tool_calls,
        frame,
        session,
        runtime_state,
        policy_guard,
        task_context,
        compression_model_name,
        tool_schemas,
        effective_callable_set,
    } = execution;

    // Bind frame fields as locals so the rest of the function body stays unchanged.
    let event_tx = frame.event_tx;
    let metrics_collector = frame.metrics_collector;
    let session_id = frame.session_id;
    let round_id = frame.round_id;
    let round = frame.turn;
    let tools = frame.tools;
    let config = frame.config;
    let llm = frame.llm;
    let vision_support = batch_vision_support(
        tool_calls,
        session.session_version,
        effective_callable_set,
        llm.as_ref(),
        frame.model_name,
    )
    .await;

    let available_tool_schemas = &boundary.0;

    let mut state = RoundExecutionState {
        single_tool_call: tool_calls.len() == 1,
        defer_question: tool_calls.len() > 1,
        checkpointed_failed_arguments: failed_arguments,
        ..RoundExecutionState::default()
    };
    // Live admission may narrow placement further. Keep any restriction
    // captured from the request that produced these model calls.
    policy_guard.standalone_supervisor_spawn |=
        super::session_setup::tool_schemas::offers_standalone_supervisor_spawn(
            session,
            tool_schemas,
        );
    policy_guard.begin_round(
        config.max_tool_calls_per_round,
        config.max_consecutive_failures_per_tool,
    );
    policy_guard.begin_observation_round(round);

    let before_hook = config
        .hook_runner
        .has_hooks_for(AgentHookPoint::BeforeToolExecution);
    let commands = &tokio::sync::Semaphore::new(MAX_RUNNING_COMMANDS);
    let may_write = tool_calls
        .iter()
        .any(|call| matches!(call.function.name.as_str(), "Write" | "Edit"));
    let mut next_index = 0;
    while next_index < tool_calls.len() {
        // A session mutation can change permissions, suspend the run or narrow
        // the callable set. Never admit work across that boundary.
        if next_index != 0 {
            ToolBoundary::refresh(config, session, runtime_state).await?;
        }
        let tool_call = &tool_calls[next_index];
        if !before_hook
            && !crate::runtime::loop_control::suspension::active(config)
            && next_index + 1 < tool_calls.len()
        {
            let session_flags = bamboo_agent_core::tools::ToolExecutionSessionFlags::from_session_and_configured_mode(
                session, config.permission_mode.unwrap_or_default());
            let per_tool_timeout = std::time::Duration::from_secs(config.per_tool_timeout_secs);
            let parallel_timeout =
                std::time::Duration::from_secs(config.parallel_batch_timeout_secs);
            let timeout = per_tool_timeout.min(parallel_timeout);
            let executing_caller = &bamboo_domain::SessionCallerReference::from(&*session);
            let root_session_id = session.root_session_id.clone();
            let executing_supervisor =
                ExecutingSupervisorObservation::capture_from_executing_session(session);
            let session_behavior_version = session.session_version;
            let output_cap = session
                .effective_token_budget()
                .map(|budget| budget.max_tool_output_tokens);
            let pressure = build_context_pressure(session);
            let mut resources = Reservations::default();
            let mut pending = FuturesOrdered::new();
            let mut shared_reads_only = true;
            for call in &tool_calls[next_index..] {
                let admitted = per_call::resolve_callable_for_session(
                    session_behavior_version,
                    effective_callable_set,
                    &call.function.name,
                );
                if policy_guard
                    .check_before_execution_for_name(call, pending.len(), admitted.as_deref())
                    .is_err()
                    // Persist each dispatch receipt before validating the next
                    // label. The actual background workers still run in parallel.
                    || (admitted.as_deref() == Some("SubAgent")
                        && crate::session_app::child_session::team_review::Review::current(session).is_some())
                    || (admitted.as_deref() == Some("write_stdin")
                        && no_progress::quiet_poll_guard_active(session, runtime_state, config))
                    || (session_flags.plan_read_only
                        && !bamboo_tools::orchestrator::plan_mode_allows_tool(
                            call.function.name.trim(),
                        ))
                {
                    break;
                }
                let Some(access) =
                    concurrent_access(call, tools, admitted.as_deref(), session_flags, may_write)
                        .await
                else {
                    break;
                };
                let command = call.function.name == "exec_command";
                // A pending after-tool hook may still abort. Never advance
                // writes or commands while applying a preceding outcome.
                shared_reads_only &=
                    !command && matches!(access, Access::Read(_) | Access::WorkspaceRead);
                // A read-only request has no resource dependencies.
                let reservation = may_write.then(|| resources.reserve(access));
                let root_session_id = root_session_id.as_str();
                let tool_call = call;
                let failure =
                    checkpointed_argument_failure(&state.checkpointed_failed_arguments, call);
                pending.push_back(async move {
                    let started = AtomicBool::new(false);
                    let guard = match reservation {
                        Some(reservation) => Some(reservation.await),
                        None => None,
                    };
                    let slot = if command {
                        Some(
                            commands
                                .acquire()
                                .await
                                .expect("round semaphore remains open"),
                        )
                    } else {
                        None
                    };
                    let outcome = if let Some(failure) = failure {
                        failure
                    } else {
                        bamboo_infrastructure::telemetry::with_timeout(
                            timeout,
                            per_call::execute_model_requested_tool_call_only(
                                effective_callable_set,
                                per_call::ToolExecutionOnlyContext {
                                    session_behavior_version,
                                    vision_support,
                                    output_cap,
                                    tool_call,
                                    event_tx,
                                    metrics_collector,
                                    tool_start_emitted: Some(&started),
                                    session_id,
                                    root_session_id,
                                    executing_supervisor,
                                    executing_caller: Some(executing_caller),
                                    round_id,
                                    round,
                                    tools,
                                    config,
                                    hook_session: None,
                                    hook_runtime_state: None,
                                    session_flags,
                                    available_tool_schemas,
                                },
                            ),
                        )
                        .await
                        .unwrap_or_else(|_| {
                            Ok(per_call::ToolExecutionOutcome {
                                output_cap: None,
                                permission_replay_origin: None,
                                needs_human: None,
                                portable_tool: per_call::portable_tool_for_admitted_call(
                                    session_behavior_version,
                                    effective_callable_set,
                                    tool_call,
                                ),
                                post_tool_hook_eligible: true,
                                managed_running_violation: false,
                                rejected_before_dispatch: false,
                                result: Err(if parallel_timeout < per_tool_timeout {
                                    format!(
                                        "Parallel batch timed out after {timeout:?} (call {})",
                                        tool_call.id
                                    )
                                } else {
                                    format!(
                                        "Tool '{}' timed out after {:?}",
                                        tool_call.function.name, timeout
                                    )
                                }),
                                tool_duration: timeout,
                            })
                        })?
                    };
                    drop(slot);
                    drop(guard);
                    let prepared = output_compressor::prepare_parallel(
                        &tool_call.function.name,
                        &tool_call.function.arguments,
                        &outcome,
                        pressure,
                    );
                    Ok::<_, AgentError>((
                        tool_call,
                        outcome,
                        prepared,
                        started.load(Ordering::Relaxed),
                        admitted,
                    ))
                });
            }

            if !pending.is_empty() {
                // Only this consumer mutates Session. Completion releases the
                // resource independently of transcript order and compression.
                let task_hint = build_task_compression_hint(task_context);
                let mut stop = false;
                let mut window = admitted::Admitted::new(pending, shared_reads_only);
                while let Some(completion) = window.next().await {
                    let (completed_call, outcome, prepared, started, admitted_execution_name) =
                        completion?;
                    next_index += 1;
                    let apply = admitted::application(|| async {
                        boxed_for_debug(|| {
                            policy_guard.learning.observe(
                                session,
                                config,
                                tools.as_ref(),
                                session_flags.plan_read_only,
                                &outcome,
                            )
                        })
                        .await;
                        policy_guard.observe_raw_observation(completed_call, &outcome.result);
                        policy_guard.child_inspections.observe(
                            completed_call,
                            &outcome.result,
                            outcome
                                .portable_tool
                                .as_ref()
                                .map(|tool| tool.execution_name()),
                        );
                        let empty_running_poll = metrics_collector.and_then(|_| {
                            quiet_poll::measure_poll(
                                completed_call,
                                &outcome,
                                admitted_execution_name.as_deref(),
                            )
                        });
                        let fingerprint =
                            policy::dispatched_tool_fingerprint(completed_call, &outcome);
                        let max_tool_tokens = outcome.output_cap.unwrap_or(output_cap).unwrap_or(0);
                        let outcome = output_compressor::finish_compression(
                            &completed_call.function.name,
                            &completed_call.function.arguments,
                            session_id,
                            outcome,
                            max_tool_tokens,
                            pressure,
                            task_hint.as_ref(),
                            prepared,
                        )
                        .await;
                        let should_break = boxed_for_debug(|| {
                            per_call::apply_tool_execution_outcome(
                                per_call::ToolExecutionApplyContext {
                                    policy_guard,
                                    admitted_execution_name: admitted_execution_name.as_deref(),
                                    empty_running_poll,
                                    tool_call: completed_call,
                                    event_tx,
                                    metrics_collector: completion_metrics(
                                        metrics_collector,
                                        round_id,
                                        &completed_call.id,
                                        started,
                                        &outcome,
                                    ),
                                    session_id,
                                    round_id,
                                    round,
                                    session,
                                    tools,
                                    session_flags,
                                    config,
                                    runtime_state,
                                    task_context,
                                    state: &mut state,
                                },
                                outcome,
                                fingerprint,
                            )
                        })
                        .await?;

                        boxed_for_debug(|| {
                            maybe_apply_mid_turn_context_compression_after_tool(
                                session,
                                config,
                                llm,
                                event_tx,
                                session_id,
                                compression_model_name,
                                &completed_call.id,
                                tool_schemas,
                            )
                        })
                        .await;
                        Ok::<_, AgentError>(should_break)
                    });
                    stop |= window.while_applying(apply).await?;
                }
                if stop {
                    break;
                }
                continue;
            }
        }
        let control = boxed_for_debug(|| {
            execute_and_apply_single_tool_call(
                vision_support,
                tool_call,
                event_tx,
                metrics_collector,
                session_id,
                round_id,
                round,
                session,
                tools,
                config,
                effective_callable_set,
                available_tool_schemas,
                runtime_state,
                task_context,
                &mut state,
                policy_guard,
            )
        })
        .await?;

        next_index += 1;

        boxed_for_debug(|| {
            maybe_apply_mid_turn_context_compression_after_tool(
                session,
                config,
                llm,
                event_tx,
                session_id,
                compression_model_name,
                &tool_call.id,
                tool_schemas,
            )
        })
        .await;

        if control.should_break || control.stop_round {
            break;
        }
    }

    // The assistant's entire batch is already durable. Pair only the tail
    // we never dispatched. Invalid arguments already have a checkpointed result.
    for call in &tool_calls[next_index..] {
        if state
            .checkpointed_failed_arguments
            .contains(&call.function.arguments)
        {
            continue;
        }
        let reason = if state.awaiting_clarification {
            "the batch paused for a decision"
        } else {
            "the round stopped before dispatch"
        };
        let error = format!(
            "Tool '{}' was not executed because {reason}. Request it again if still needed.",
            call.function.name
        );
        session.add_message(bamboo_agent_core::Message::tool_result_with_status(
            &call.id, &error, false,
        ));
        if let Some(metrics) = metrics_collector {
            metrics.record_tool_decision(round_id, &call.id, ToolDecision::Skipped);
        }
        let _ = event_tx
            .send(AgentEvent::ToolError {
                tool_call_id: call.id.clone(),
                error,
            })
            .await;
    }
    if state.awaiting_clarification && state.defer_question {
        clarification::publish_question(config, session, event_tx, session_id).await;
    }
    Ok(state.into_result())
}

#[cfg(test)]
mod tests {
    mod child_question;
    mod parallel_progress;

    use super::{
        execute_round_tool_calls, is_shared_read, legacy_effective_callable_set,
        noninteractive_admission, RoundToolExecution, RoundToolExecutionResult,
    };
    use bamboo_agent_core::storage::Storage;
    use bamboo_agent_core::tools::{
        ToolCall, ToolExecutionContext, ToolExecutor, ToolOutcome, ToolResult, ToolSchema,
    };
    use bamboo_agent_core::{AgentError, AgentEvent, Message, Session};
    use bamboo_domain::{
        AgentRuntimeState, CapabilityLoadingMode, ClassifiedToolSchema, EffectiveCallableSet,
        PermissionAuditSnapshot, SessionPermissionMode,
    };
    use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
    use bamboo_tools::BuiltinToolExecutor;
    use futures::stream;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc;

    fn tool_call(name: &str) -> ToolCall {
        tool_call_with_args(name, json!({}))
    }

    fn tool_call_with_args(name: &str, args: serde_json::Value) -> ToolCall {
        ToolCall::function("call_1", name.to_string(), args.to_string())
    }

    fn builtin_tools() -> Arc<dyn ToolExecutor> {
        Arc::new(BuiltinToolExecutor::new())
    }

    #[tokio::test]
    async fn edit_and_write_explain_a_recorded_read_after_the_live_snapshot_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("notes.txt");
        std::fs::write(&path, "alpha\n").unwrap();
        let session_id = format!("read-history-{}", uuid::Uuid::new_v4());
        let mut session = Session::new(&session_id, "fixture");
        let mut original_read = tool_call_with_args("Read", json!({"file_path": path}));
        original_read.id = "previous-read".into();
        let mut request = Message::assistant("", Some(vec![original_read.clone()]));
        let mut result = Message::tool_result(&original_read.id, "1\talpha");
        request.compressed = true;
        result.compressed = true;
        session.add_message(request);
        session.add_message(result);
        session.add_message(Message::user("Continue editing"));
        let mut edit = tool_call_with_args(
            "Edit",
            json!({"file_path":path,"old_string":"alpha","new_string":"beta"}),
        );
        edit.id = "edit-after-restart".into();
        let mut write = tool_call_with_args("Write", json!({"file_path":path,"content":"gamma"}));
        write.id = "write-after-restart".into();
        let calls = [edit, write];
        session.add_message(Message::assistant("", Some(calls.to_vec())));

        let tools = builtin_tools();
        let schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let callable = legacy_effective_callable_set(&schemas);
        let (event_tx, mut event_rx) = mpsc::channel(64);
        let llm: Arc<dyn LLMProvider> = Arc::new(BoundaryNoopProvider);
        let config = crate::runtime::config::AgentLoopConfig {
            app_data_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let frame = crate::runtime::runner::round_frame::RoundFrame {
            model_name: "test-model",
            session_id: &session_id,
            round_id: "read-history",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        execute_round_tool_calls(RoundToolExecution {
            tool_calls: &calls,
            frame: &frame,
            session: &mut session,
            runtime_state: &mut AgentRuntimeState::new(&session_id),
            policy_guard: &mut super::ToolPolicyGuard::default(),
            task_context: &mut None,
            compression_model_name: None,
            tool_schemas: &schemas,
            effective_callable_set: &callable,
        })
        .await
        .unwrap();

        let errors: HashMap<_, _> = std::iter::from_fn(|| event_rx.try_recv().ok())
            .filter_map(|event| match event {
                AgentEvent::ToolError {
                    tool_call_id,
                    error,
                } => Some((tool_call_id, error)),
                _ => None,
            })
            .collect();
        for call in &calls {
            let row = session
                .messages
                .iter()
                .find(|m| m.tool_call_id.as_deref() == Some(&call.id))
                .unwrap();
            assert_eq!(row.tool_success, Some(false));
            assert!(
                row.content
                    .contains("Session history records a successful Read for this path")
                    && row.content.contains("Without a live snapshot")
                    && row
                        .content
                        .contains("cannot verify the file's current contents")
                    && row.content.contains("Call Read again in this session")
                    && row
                        .content
                        .contains(&format!("before retrying {}", call.function.name)),
                "{}",
                row.content
            );
            assert_eq!(row.content, format!("Error: {}", errors[&call.id]));
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), "alpha\n");
    }

    #[derive(Default)]
    struct ShellPolicyExecutor(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl ToolExecutor for ShellPolicyExecutor {
        async fn execute(
            &self,
            call: &ToolCall,
        ) -> Result<ToolResult, bamboo_agent_core::ToolError> {
            self.0.lock().unwrap().push(call.function.name.clone());
            let args: serde_json::Value = serde_json::from_str(&call.function.arguments).unwrap();
            let case = args["test_case"].as_str().unwrap();
            if case == "transport_error" {
                return Err(bamboo_agent_core::ToolError::Execution(
                    "test failure".into(),
                ));
            }
            let (status, exit_code) = match case {
                "ok" => ("completed", Some(0)),
                "failed" => ("completed", Some(7)),
                "running" => ("running", None),
                "error" => ("error", None),
                "killed" => ("killed", None),
                _ => unreachable!(),
            };
            Ok(ToolResult::text(
                true,
                json!({"status":status, "exit_code":exit_code, "output":""}).to_string(),
            ))
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            [
                "exec_command",
                "write_stdin",
                "vendor::exec_command",
                "vendor::write_stdin",
            ]
            .into_iter()
            .map(|name| ToolSchema::function(name, "shell policy test", json!({"type":"object"})))
            .collect()
        }
    }

    async fn run_shell_policy_cases(cases: &[(&str, &str)]) -> (Session, Vec<String>) {
        run_shell_cases_with_metrics(cases, None).await
    }

    async fn run_shell_cases_with_metrics(
        cases: &[(&str, &str)],
        metrics: Option<&bamboo_metrics::MetricsCollector>,
    ) -> (Session, Vec<String>) {
        let mut session = Session::new("shell-policy", "model");
        let executor = Arc::new(ShellPolicyExecutor::default());
        let tools: Arc<dyn ToolExecutor> = executor.clone();
        let schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let callable = legacy_effective_callable_set(&schemas);
        let config = crate::runtime::config::AgentLoopConfig::default();
        let (event_tx, _event_rx) = mpsc::channel(256);
        let mut runtime = AgentRuntimeState::new("shell-policy");
        let mut state = super::loop_state::RoundExecutionState::default();
        let mut policy = super::ToolPolicyGuard::new(80, 3);
        for (index, (name, case)) in cases.iter().enumerate() {
            let mut call = tool_call_with_args(name, json!({"test_case":case}));
            call.id = format!("shell-policy-{index}");
            super::execute_and_apply_single_tool_call(
                true,
                &call,
                &event_tx,
                metrics,
                "shell-policy",
                "round",
                0,
                &mut session,
                &tools,
                &config,
                &callable,
                &schemas,
                &mut runtime,
                &mut None,
                &mut state,
                &mut policy,
            )
            .await
            .unwrap();
        }
        let entered = executor.0.lock().unwrap().clone();
        (session, entered)
    }

    #[tokio::test]
    async fn metrics_count_only_explicit_circuit_refusals_outside_started_calls() {
        let directory = tempfile::tempdir().unwrap();
        let service = bamboo_metrics::MetricsService::new(directory.path().join("test.db"))
            .await
            .unwrap();
        let collector = service.collector();
        let now = chrono::Utc::now();
        collector.session_started("shell-policy", "model", now);
        collector.round_started("round", "shell-policy", "model", now);
        let (session, entered) = run_shell_cases_with_metrics(
            &[
                ("exec_command", "ok"),
                ("exec_command", "failed"),
                ("exec_command", "failed"),
                ("exec_command", "failed"),
                ("exec_command", "ok"),
            ],
            Some(&collector),
        )
        .await;
        assert_eq!(entered.len(), 4);
        assert!(session
            .messages
            .last()
            .unwrap()
            .content
            .contains("circuit limit (3)"));
        service.shutdown().await.unwrap();
        let summary = service.summary(None, None).await.unwrap();
        let detail = service
            .session_detail("shell-policy")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary.total_tool_calls, 4);
        assert_eq!(detail.rounds[0].tool_calls.len(), 4);
        assert!(detail.rounds[0]
            .tool_calls
            .iter()
            .all(|call| call.completed_at.is_some()));
        assert_eq!(
            serde_json::to_value(summary).unwrap()["tool_decisions"]["refused_before_dispatch"],
            1
        );
    }

    #[tokio::test]
    async fn shell_terminal_failures_open_the_existing_round_circuit_across_aliases() {
        for name in ["exec_command", "write_stdin"] {
            let alias = format!("default::{name}");
            for failed in ["failed", "error", "killed"] {
                let (session, entered) = run_shell_policy_cases(&[
                    (name, failed),
                    (&alias, failed),
                    (name, failed),
                    (&alias, "ok"),
                ])
                .await;
                assert_eq!(entered, [name, name, name]);
                let results: Vec<_> = session
                    .messages
                    .iter()
                    .filter(|message| message.tool_call_id.is_some())
                    .collect();
                assert!(results[..3]
                    .iter()
                    .all(|result| result.tool_success == Some(true)));
                assert_eq!(results[3].tool_success, Some(false));
                assert!(results[3].content.contains("circuit limit (3)"));
            }
        }
    }

    #[tokio::test]
    async fn running_shell_results_preserve_failures_and_exit_zero_resets_them() {
        for name in ["exec_command", "write_stdin"] {
            let (session, entered) = run_shell_policy_cases(&[
                (name, "failed"),
                (name, "running"),
                (name, "failed"),
                (name, "running"),
                (name, "failed"),
                (name, "ok"),
            ])
            .await;
            assert_eq!(entered.len(), 5);
            assert!(session
                .messages
                .last()
                .unwrap()
                .content
                .contains("circuit limit (3)"));
            let (session, entered) = run_shell_policy_cases(&[
                (name, "failed"),
                (name, "failed"),
                (name, "ok"),
                (name, "failed"),
                (name, "failed"),
                (name, "ok"),
            ])
            .await;
            assert_eq!(entered.len(), 6);
            assert_eq!(session.messages.last().unwrap().tool_success, Some(true));
        }
    }

    #[tokio::test]
    async fn exact_foreign_shell_names_keep_boolean_outcomes_and_separate_circuits() {
        for name in ["exec_command", "write_stdin"] {
            let foreign = format!("vendor::{name}");
            let (session, entered) = run_shell_policy_cases(&[
                (name, "failed"),
                (name, "failed"),
                (&foreign, "failed"),
                (name, "failed"),
                (name, "ok"),
            ])
            .await;
            assert_eq!(entered, [name, name, &foreign, name]);
            assert!(session
                .messages
                .last()
                .unwrap()
                .content
                .contains("circuit limit (3)"));
            let (session, entered) = run_shell_policy_cases(&[
                (&foreign, "transport_error"),
                (&foreign, "transport_error"),
                (&foreign, "failed"),
                (&foreign, "transport_error"),
                (&foreign, "transport_error"),
                (&foreign, "failed"),
            ])
            .await;
            assert_eq!(entered.len(), 6);
            assert_eq!(session.messages.last().unwrap().tool_success, Some(true));
        }
    }

    #[derive(Clone, Copy)]
    enum BoundaryTransition {
        Mode(SessionPermissionMode, u64),
        RootOrchestrationOnly,
        FailNextLoad,
        RemoveSession,
    }

    struct BoundaryStorage {
        session: Mutex<Option<Session>>,
        loads: AtomicUsize,
        fail_on_load: AtomicUsize,
    }

    impl BoundaryStorage {
        fn new(session: Session) -> Self {
            Self {
                session: Mutex::new(Some(session)),
                loads: AtomicUsize::new(0),
                fail_on_load: AtomicUsize::new(0),
            }
        }

        fn apply(&self, transition: BoundaryTransition) {
            match transition {
                BoundaryTransition::Mode(mode, audit_revision) => {
                    let mut guard = self.session.lock().expect("boundary storage lock");
                    let mut session = guard.clone().expect("transition requires session");
                    session
                        .agent_runtime_state
                        .get_or_insert_with(AgentRuntimeState::default)
                        .set_permission_mode(mode);
                    permission_audit(mode, audit_revision).write_to(&mut session.metadata);
                    *guard = Some(session);
                }
                BoundaryTransition::RootOrchestrationOnly => {
                    let mut guard = self.session.lock().expect("boundary storage lock");
                    let mut session = guard.clone().expect("transition requires session");
                    session.set_root_orchestration_only(true).unwrap();
                    *guard = Some(session);
                }
                BoundaryTransition::FailNextLoad => {
                    self.fail_on_load
                        .store(self.loads.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
                }
                BoundaryTransition::RemoveSession => {
                    *self.session.lock().expect("boundary storage lock") = None;
                }
            }
        }

        fn load_count(&self) -> usize {
            self.loads.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl Storage for BoundaryStorage {
        async fn save_session(&self, session: &Session) -> std::io::Result<()> {
            *self.session.lock().expect("boundary storage lock") = Some(session.clone());
            Ok(())
        }

        async fn load_session(&self, _session_id: &str) -> std::io::Result<Option<Session>> {
            Ok(self.session.lock().expect("boundary storage lock").clone())
        }

        async fn load_runtime_control_plane(
            &self,
            _session_id: &str,
        ) -> std::io::Result<Option<Session>> {
            let load = self.loads.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_on_load.load(Ordering::SeqCst) == load {
                return Err(std::io::Error::other("injected control-plane read failure"));
            }
            Ok(self.session.lock().expect("boundary storage lock").clone())
        }

        async fn delete_session(&self, _session_id: &str) -> std::io::Result<bool> {
            Ok(self
                .session
                .lock()
                .expect("boundary storage lock")
                .take()
                .is_some())
        }
    }

    struct PermissionBoundaryExecutor {
        storage: Arc<BoundaryStorage>,
        transition_on: &'static str,
        transition: BoundaryTransition,
        flags: Mutex<HashMap<String, bamboo_agent_core::tools::ToolExecutionSessionFlags>>,
        approval_requests: AtomicUsize,
        mutations: AtomicUsize,
    }

    impl PermissionBoundaryExecutor {
        fn new(
            storage: Arc<BoundaryStorage>,
            transition_on: &'static str,
            transition: BoundaryTransition,
        ) -> Self {
            Self {
                storage,
                transition_on,
                transition,
                flags: Mutex::new(HashMap::new()),
                approval_requests: AtomicUsize::new(0),
                mutations: AtomicUsize::new(0),
            }
        }

        fn flags_for(&self, tool: &str) -> bamboo_agent_core::tools::ToolExecutionSessionFlags {
            *self
                .flags
                .lock()
                .expect("permission probe flags lock")
                .get(tool)
                .expect("tool must have entered executor")
        }

        fn entered(&self, tool: &str) -> bool {
            self.flags
                .lock()
                .expect("permission probe flags lock")
                .contains_key(tool)
        }
    }

    #[async_trait::async_trait]
    impl ToolExecutor for PermissionBoundaryExecutor {
        async fn execute(
            &self,
            call: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
            Ok(ToolResult::text(
                true,
                format!("{} complete", call.function.name),
            ))
        }

        async fn execute_with_context_outcome(
            &self,
            call: &ToolCall,
            ctx: ToolExecutionContext<'_>,
        ) -> bamboo_agent_core::tools::executor::Result<ToolOutcome> {
            self.flags
                .lock()
                .expect("permission probe flags lock")
                .insert(
                    call.function.name.clone(),
                    bamboo_agent_core::tools::ToolExecutionSessionFlags {
                        bypass_permissions: ctx.bypass_permissions,
                        auto_approve_permissions: ctx.auto_approve_permissions,
                        plan_read_only: ctx.plan_read_only,
                    },
                );
            if call.function.name == self.transition_on {
                self.storage.apply(self.transition);
            }
            if call.function.name == "agentic_question" {
                let question = bamboo_agent_core::tools::AgenticToolResult::NeedClarification {
                    question: "Which input?".into(),
                    options: Some(vec!["A".into(), "B".into()]),
                };
                return Ok(ToolOutcome::Completed(ToolResult::text(
                    true,
                    serde_json::to_string(&question).unwrap(),
                )));
            }
            if call.function.name == "legacy_question" {
                let mut result =
                    ToolResult::text(true, r#"{"question":"Approve?","options":["Yes","No"]}"#);
                result.display_preference = Some("request_permissions".into());
                return Ok(ToolOutcome::Completed(result));
            }
            if matches!(
                call.function.name.as_str(),
                "mutation" | "after_batch" | "parallel_question" | "parallel_second_question"
            ) {
                if ctx.auto_approve_permissions {
                    self.mutations.fetch_add(1, Ordering::SeqCst);
                } else {
                    self.approval_requests.fetch_add(1, Ordering::SeqCst);
                    return Ok(ToolOutcome::NeedsHuman {
                        question: bamboo_agent_core::PendingQuestion {
                            tool_call_id: call.id.clone(),
                            tool_name: call.function.name.clone(),
                            question: "Approve mutation?".to_string(),
                            options: vec!["approve".to_string(), "deny".to_string()],
                            allow_custom: false,
                            source: bamboo_agent_core::PendingQuestionSource::PauseTool,
                        },
                        result: ToolResult::text(false, "approval required"),
                    });
                }
            }
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                format!("{} complete", call.function.name),
            )))
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            [
                "Read",
                "exec_command",
                "prepare",
                "mutation",
                "parallel_a",
                "parallel_b",
                "legacy_question",
                "agentic_question",
                "parallel_question",
                "parallel_second_question",
                "after_batch",
            ]
            .into_iter()
            .map(|name| {
                ToolSchema::function(
                    name.to_string(),
                    "permission boundary probe",
                    json!({"type": "object", "properties": {}}),
                )
            })
            .collect()
        }

        fn call_parallel_classification(
            &self,
            call: &ToolCall,
        ) -> (bamboo_agent_core::tools::ToolMutability, bool) {
            if call.function.name.starts_with("parallel_") {
                (bamboo_agent_core::tools::ToolMutability::ReadOnly, true)
            } else {
                (bamboo_agent_core::tools::ToolMutability::Mutating, false)
            }
        }
    }

    #[tokio::test]
    async fn vision_capability_is_queried_once_only_for_admitted_images() {
        struct Probe(AtomicUsize);
        #[async_trait::async_trait]
        impl LLMProvider for Probe {
            async fn chat_stream(
                &self,
                _: &[Message],
                _: &[ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> Result<LLMStream, LLMError> {
                unreachable!()
            }
            async fn supports_vision(&self, model: &str) -> bool {
                assert_eq!(model, "active");
                self.0.fetch_add(1, Ordering::SeqCst);
                true
            }
        }
        let probe = Probe(AtomicUsize::new(0));
        let all = legacy_effective_callable_set(&builtin_tools().list_tools());
        let disabled = legacy_effective_callable_set(&[]);
        let images = [tool_call("view_image"), tool_call("ViewImage")];
        assert!(
            !super::batch_vision_support(&[tool_call("Read")], None, &all, &probe, "active").await
        );
        assert!(!super::batch_vision_support(&images, None, &disabled, &probe, "active").await);
        assert_eq!(probe.0.load(Ordering::SeqCst), 0);
        assert!(super::batch_vision_support(&images, None, &all, &probe, "active").await);
        assert_eq!(probe.0.load(Ordering::SeqCst), 1);
        assert!(super::batch_vision_support(&images[..1], None, &all, &probe, "active").await);
    }

    struct BoundaryNoopProvider;

    #[async_trait::async_trait]
    impl LLMProvider for BoundaryNoopProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }
    }

    fn permission_audit(mode: SessionPermissionMode, revision: u64) -> PermissionAuditSnapshot {
        let resolution =
            bamboo_domain::resolve_permission_mode(mode, bamboo_domain::PermissionMode::Default);
        PermissionAuditSnapshot {
            audit_revision: revision,
            policy_revision: revision,
            resolution,
            executor_mapping: format!("bamboo_runtime:{}", resolution.effective.as_str()),
            transitioned_at: format!("2026-07-31T12:00:{:02}Z", revision.min(59)),
        }
    }

    fn permission_session(id: &str, mode: SessionPermissionMode, revision: u64) -> Session {
        let mut session = Session::new(id, "model");
        let mut runtime_state = AgentRuntimeState::new("permission-boundary-run");
        runtime_state.set_permission_mode(mode);
        session.agent_runtime_state = Some(runtime_state);
        permission_audit(mode, revision).write_to(&mut session.metadata);
        session
    }

    fn named_call(id: &str, name: &str) -> ToolCall {
        ToolCall::function(id.to_string(), name.to_string(), "{}")
    }

    async fn run_permission_boundary_calls(
        storage: Arc<dyn Storage>,
        executor: Arc<PermissionBoundaryExecutor>,
        session: Session,
        calls: &[ToolCall],
    ) -> (
        Result<RoundToolExecutionResult, AgentError>,
        Session,
        AgentRuntimeState,
        Vec<AgentEvent>,
    ) {
        let tool_schemas = executor.list_tools();
        let effective_callable_set = legacy_effective_callable_set(&tool_schemas);
        run_permission_boundary_calls_with_set(
            storage,
            executor,
            session,
            calls,
            tool_schemas,
            effective_callable_set,
            None,
        )
        .await
    }

    async fn run_permission_boundary_calls_with_set(
        storage: Arc<dyn Storage>,
        executor: Arc<PermissionBoundaryExecutor>,
        mut session: Session,
        calls: &[ToolCall],
        tool_schemas: Vec<ToolSchema>,
        effective_callable_set: EffectiveCallableSet,
        metrics_collector: Option<&bamboo_metrics::MetricsCollector>,
    ) -> (
        Result<RoundToolExecutionResult, AgentError>,
        Session,
        AgentRuntimeState,
        Vec<AgentEvent>,
    ) {
        let tools: Arc<dyn ToolExecutor> = executor;
        let config = crate::runtime::config::AgentLoopConfig {
            persistence: Some(Arc::new(bamboo_storage::LockedSessionStore::new(
                storage.clone(),
            ))),
            storage: Some(storage),
            ..Default::default()
        };
        let (event_tx, mut event_rx) = mpsc::channel(64);
        let llm: Arc<dyn LLMProvider> = Arc::new(BoundaryNoopProvider);
        let session_id = session.id.clone();
        let frame = crate::runtime::runner::round_frame::RoundFrame {
            model_name: "test-model",
            session_id: &session_id,
            round_id: "permission-boundary-round",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        let mut runtime_state = session
            .agent_runtime_state
            .clone()
            .expect("permission fixture runtime state");
        let mut task_context = None;
        let result = execute_round_tool_calls(RoundToolExecution {
            tool_calls: calls,
            frame: &frame,
            session: &mut session,
            runtime_state: &mut runtime_state,
            policy_guard: &mut super::ToolPolicyGuard::default(),
            task_context: &mut task_context,
            compression_model_name: None,
            tool_schemas: &tool_schemas,
            effective_callable_set: &effective_callable_set,
        })
        .await;
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect();
        (result, session, runtime_state, events)
    }

    async fn suspended_batch(
        calls: &[ToolCall],
    ) -> (Session, Vec<AgentEvent>, Arc<PermissionBoundaryExecutor>) {
        let mut session = permission_session("suspended-batch", SessionPermissionMode::Default, 1);
        session.add_message(Message::assistant("", Some(calls.to_vec())));
        let home = tempfile::tempdir().unwrap();
        let storage = bamboo_storage::SessionStoreV2::shared_for_test(home.path()).await;
        storage.save_session(&session).await.unwrap();
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            Arc::new(BoundaryStorage::new(session.clone())),
            "unused",
            BoundaryTransition::Mode(SessionPermissionMode::Auto, 2),
        ));
        let service = bamboo_metrics::MetricsService::new(home.path().join("test-metrics.db"))
            .await
            .unwrap();
        let collector = service.collector();
        let now = chrono::Utc::now();
        collector.session_started(&session.id, "test-model", now);
        collector.round_started("permission-boundary-round", &session.id, "test-model", now);
        let schemas = executor.list_tools();
        let callable = legacy_effective_callable_set(&schemas);
        let (result, session, _, events) = run_permission_boundary_calls_with_set(
            storage,
            executor.clone(),
            session,
            calls,
            schemas,
            callable,
            Some(&collector),
        )
        .await;
        assert!(result.unwrap().awaiting_clarification);
        service.shutdown().await.unwrap();
        let summary = service.summary(None, None).await.unwrap();
        let counts = summary.tool_decisions.unwrap().counts;
        assert_eq!(counts.refused_before_dispatch, 0);
        assert_eq!(
            counts.skipped,
            calls.len() as u64 - summary.total_tool_calls
        );
        assert_eq!(
            session.pending_question.as_ref().unwrap().tool_call_id,
            "ask"
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, AgentEvent::NeedClarification { .. }))
                .count(),
            1
        );
        let reopened = bamboo_storage::SessionStoreV2::for_test(home.path()).await;
        let saved = reopened.expect_session(&session.id).await;
        assert_eq!(saved.messages.len(), session.messages.len());
        assert_eq!(saved.pending_question.as_ref().unwrap().tool_call_id, "ask");
        assert!(
            crate::session_app::truncation::unresolved_tool_call_ids(&saved.messages).is_empty()
        );
        assert!(matches!(
            events.last(),
            Some(AgentEvent::NeedClarification { .. })
        ));
        let unresolved =
            crate::session_app::truncation::unresolved_tool_call_ids(&session.messages);
        assert!(unresolved.is_empty(), "unpaired calls: {unresolved:?}");
        for call in calls {
            assert_eq!(
                session
                    .messages
                    .iter()
                    .filter(|m| m.tool_call_id.as_deref() == Some(&call.id))
                    .count(),
                1
            );
        }
        (session, events, executor)
    }

    #[tokio::test]
    async fn suspended_batch_checkpoints_legacy_and_agentic_questions_with_their_tail() {
        for name in ["legacy_question", "agentic_question"] {
            let (_, _, executor) =
                suspended_batch(&[named_call("ask", name), named_call("later", "after_batch")])
                    .await;
            assert!(!executor.entered("after_batch"));
        }
    }

    #[tokio::test]
    async fn suspended_batch_pairs_the_unstarted_tail_without_dispatching_it() {
        let (session, _, executor) = suspended_batch(&[
            named_call("ask", "mutation"),
            named_call("read", "parallel_a"),
            named_call("write", "after_batch"),
        ])
        .await;
        assert!(!executor.entered("parallel_a"));
        assert!(!executor.entered("after_batch"));
        for id in ["read", "write"] {
            let skipped = session
                .messages
                .iter()
                .find(|m| m.tool_call_id.as_deref() == Some(id))
                .unwrap();
            assert_eq!(skipped.tool_success, Some(false));
            assert!(
                skipped.content.contains("not executed"),
                "{}",
                skipped.content
            );
        }
    }

    #[tokio::test]
    async fn suspended_batch_retains_completed_parallel_results_and_the_first_question() {
        let (session, events, executor) = suspended_batch(&[
            named_call("ask", "parallel_question"),
            named_call("read", "parallel_a"),
            named_call("other", "parallel_second_question"),
            named_call("later", "after_batch"),
        ])
        .await;
        assert!(executor.entered("parallel_a"));
        assert!(executor.entered("parallel_second_question"));
        assert!(!executor.entered("after_batch"));
        let result = |id: &str| {
            session
                .messages
                .iter()
                .find(|m| m.tool_call_id.as_deref() == Some(id))
                .unwrap()
        };
        assert!(result("read").content.contains("parallel_a complete"));
        assert_eq!(result("other").tool_success, Some(false));
        assert_eq!(result("later").tool_success, Some(false));
        assert!(events.iter().any(|event| matches!(event, AgentEvent::ToolComplete { tool_call_id, .. } if tool_call_id == "read")));
    }

    #[tokio::test]
    async fn sequential_tool_boundary_adopts_default_to_auto_before_call_b() {
        let session =
            permission_session("boundary-default-auto", SessionPermissionMode::Default, 1);
        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "prepare",
            BoundaryTransition::Mode(SessionPermissionMode::Auto, 2),
        ));
        let calls = [
            named_call("call-a", "prepare"),
            named_call("call-b", "mutation"),
        ];

        let (result, session, runtime_state, _) =
            run_permission_boundary_calls(storage.clone(), executor.clone(), session, &calls).await;

        assert!(!result.unwrap().awaiting_clarification);
        assert_eq!(executor.approval_requests.load(Ordering::SeqCst), 0);
        assert_eq!(executor.mutations.load(Ordering::SeqCst), 1);
        assert!(executor.flags_for("mutation").auto_approve_permissions);
        assert_eq!(
            runtime_state.effective_permission_mode(),
            SessionPermissionMode::Auto
        );
        assert_eq!(
            session
                .agent_runtime_state
                .as_ref()
                .unwrap()
                .effective_permission_mode(),
            SessionPermissionMode::Auto
        );
        let audit = PermissionAuditSnapshot::from_metadata(&session.metadata).unwrap();
        assert_eq!(audit.audit_revision, 2);
        assert_eq!(audit.resolution.requested, SessionPermissionMode::Auto);
        assert_eq!(storage.load_count(), 2, "one load per sequential call");
    }

    #[tokio::test]
    async fn sequential_tool_boundary_adopts_auto_to_default_before_call_b() {
        let session = permission_session("boundary-auto-default", SessionPermissionMode::Auto, 1);
        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "prepare",
            BoundaryTransition::Mode(SessionPermissionMode::Default, 2),
        ));
        let calls = [
            named_call("call-a", "prepare"),
            named_call("call-b", "mutation"),
        ];

        let (result, session, runtime_state, _) =
            run_permission_boundary_calls(storage.clone(), executor.clone(), session, &calls).await;

        assert!(result.unwrap().awaiting_clarification);
        assert_eq!(executor.approval_requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            executor.mutations.load(Ordering::SeqCst),
            0,
            "Default call B must stop at approval rather than reuse stale Auto"
        );
        assert!(!executor.flags_for("mutation").auto_approve_permissions);
        assert_eq!(
            runtime_state.effective_permission_mode(),
            SessionPermissionMode::Default
        );
        assert_eq!(
            session
                .agent_runtime_state
                .as_ref()
                .unwrap()
                .effective_permission_mode(),
            SessionPermissionMode::Default
        );
        let audit = PermissionAuditSnapshot::from_metadata(&session.metadata).unwrap();
        assert_eq!(audit.audit_revision, 2);
        assert_eq!(audit.resolution.requested, SessionPermissionMode::Default);
        assert_eq!(storage.load_count(), 2, "one load per sequential call");
    }

    #[tokio::test]
    async fn sequential_tool_boundary_fails_closed_before_call_b_on_storage_loss() {
        for transition in [
            BoundaryTransition::FailNextLoad,
            BoundaryTransition::RemoveSession,
        ] {
            let session =
                permission_session("boundary-storage-loss", SessionPermissionMode::Auto, 1);
            let storage = Arc::new(BoundaryStorage::new(session.clone()));
            let executor = Arc::new(PermissionBoundaryExecutor::new(
                storage.clone(),
                "prepare",
                transition,
            ));
            let calls = [
                named_call("call-a", "prepare"),
                named_call("call-b", "mutation"),
            ];

            let (result, _, _, events) =
                run_permission_boundary_calls(storage.clone(), executor.clone(), session, &calls)
                    .await;

            let error = match result {
                Err(error) => error.to_string(),
                Ok(_) => panic!("unreadable authoritative posture must fail closed"),
            };
            assert!(error.contains("permission posture refresh failed closed"));
            assert!(executor.entered("prepare"));
            assert!(
                !executor.entered("mutation"),
                "call B must never enter the executor after an unreadable authoritative posture"
            );
            assert_eq!(executor.mutations.load(Ordering::SeqCst), 0);
            assert!(events.iter().all(|event| {
                !matches!(event, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == "call-b")
            }));
            assert_eq!(storage.load_count(), 2);
        }
    }

    #[tokio::test]
    async fn same_round_thinking_mode_change_preserves_sequential_tool_eligibility() {
        let session =
            permission_session("root-sequential-tightening", SessionPermissionMode::Auto, 1);
        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "Read",
            BoundaryTransition::RootOrchestrationOnly,
        ));
        let calls = [
            named_call("read-first", "Read"),
            named_call("stale-prepare", "prepare"),
        ];

        let (result, running, _, events) =
            run_permission_boundary_calls(storage.clone(), executor.clone(), session, &calls).await;

        assert!(!result.unwrap().awaiting_clarification);
        assert!(running.root_orchestration_only_enabled());
        assert_eq!(running.root_tool_authority_revision, 1);
        assert!(executor.entered("Read"));
        assert!(executor.entered("prepare"));
        assert!(events.iter().any(|event| {
            matches!(event, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == "stale-prepare")
        }));
        assert!(running.messages.iter().any(|message| {
            message.tool_call_id.as_deref() == Some("stale-prepare")
                && message.tool_success == Some(true)
        }));
        assert_eq!(storage.load_count(), 2);
    }

    #[tokio::test]
    async fn same_round_thinking_mode_change_preserves_parallel_tool_eligibility() {
        let session =
            permission_session("root-parallel-tightening", SessionPermissionMode::Auto, 1);
        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "Read",
            BoundaryTransition::RootOrchestrationOnly,
        ));
        let calls = [
            named_call("read-first", "Read"),
            named_call("parallel-a-stale", "parallel_a"),
            named_call("parallel-b-stale", "parallel_b"),
        ];

        let (result, running, _, events) =
            run_permission_boundary_calls(storage.clone(), executor.clone(), session, &calls).await;

        assert!(!result.unwrap().awaiting_clarification);
        assert!(running.root_orchestration_only_enabled());
        assert!(executor.entered("Read"));
        assert!(executor.entered("parallel_a"));
        assert!(executor.entered("parallel_b"));
        for id in ["parallel-a-stale", "parallel-b-stale"] {
            assert!(events.iter().any(|event| {
                matches!(event, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == id)
            }));
        }
        assert_eq!(
            storage.load_count(),
            2,
            "one refresh before the parallel batch"
        );
    }

    #[tokio::test]
    async fn final_call_thinking_mode_change_preserves_next_round_tools() {
        let session = permission_session("root-next-round", SessionPermissionMode::Auto, 1);
        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "Read",
            BoundaryTransition::RootOrchestrationOnly,
        ));
        let calls = [named_call("final-read", "Read")];
        let (result, mut running, mut runtime_state, _) =
            run_permission_boundary_calls(storage.clone(), executor.clone(), session, &calls).await;
        assert!(!result.unwrap().awaiting_clarification);
        assert!(!running.root_orchestration_only_enabled());

        let storage_port: Arc<dyn Storage> = storage.clone();
        let config = crate::runtime::config::AgentLoopConfig {
            storage: Some(storage_port),
            ..Default::default()
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        crate::runtime::runner::round_prelude::refresh_round_boundary_and_prompt_context(
            &mut running,
            &mut runtime_state,
            &config,
            None,
            &cancel,
            None,
        )
        .await
        .unwrap();

        assert!(running.root_orchestration_only_enabled());
        let tools: Arc<dyn ToolExecutor> = executor;
        let names = crate::runtime::runner::session_setup::tool_schemas::resolve_available_tool_schemas_for_session(
            &config,
            tools.as_ref(),
            &running,
        )
        .into_iter()
        .map(|schema| schema.function.name)
        .collect::<std::collections::BTreeSet<_>>();
        assert!(names.contains("Read"));
        assert!(!names.contains("Bash"));
        assert!(names.contains("parallel_a"));
        assert_eq!(
            storage.load_count(),
            2,
            "tool plus bounded next-round proof read"
        );
    }

    #[tokio::test]
    async fn concurrent_calls_share_authority_until_the_next_session_boundary() {
        let session = permission_session("boundary-parallel", SessionPermissionMode::Default, 1);
        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "parallel_a",
            BoundaryTransition::Mode(SessionPermissionMode::Auto, 2),
        ));
        let calls = [
            named_call("parallel-a", "parallel_a"),
            named_call("parallel-b", "parallel_b"),
            named_call("after-batch", "after_batch"),
        ];

        let (result, _, _, _) =
            run_permission_boundary_calls(storage.clone(), executor.clone(), session, &calls).await;

        assert!(!result.unwrap().awaiting_clarification);
        assert!(
            !executor.flags_for("parallel_a").auto_approve_permissions
                && !executor.flags_for("parallel_b").auto_approve_permissions,
            "every already-started call in the batch must share its pre-batch Default snapshot"
        );
        assert!(
            executor.flags_for("after_batch").auto_approve_permissions,
            "the next safe boundary must adopt the mid-batch Default-to-Auto transition"
        );
        assert_eq!(
            storage.load_count(),
            2,
            "one load for the two-call parallel batch plus one for the following sequential call"
        );
    }

    #[tokio::test]
    async fn progressive_gate_rejects_one_parallel_call_without_aborting_allowed_sibling() {
        use bamboo_metrics::storage::{MetricsStorage, ToolCallCompletion};
        use bamboo_metrics::{MetricsCollector, RoundStatus, SqliteMetricsStorage};
        use chrono::Utc;
        use std::time::Duration;

        let session =
            permission_session("progressive-mixed-parallel", SessionPermissionMode::Auto, 1);
        let metrics_dir = tempfile::tempdir().unwrap();
        let metrics = Arc::new(SqliteMetricsStorage::new(
            metrics_dir.path().join("metrics.db"),
        ));
        metrics.init().await.unwrap();
        let timestamp = Utc::now();
        let session_id = session.id.clone();
        metrics
            .upsert_session_start(&session_id, "model", timestamp)
            .await
            .unwrap();
        for round in ["prior-round", "permission-boundary-round"] {
            metrics
                .insert_round_start(round, &session_id, "model", timestamp)
                .await
                .unwrap();
        }
        // A repeated provider call id with no new ToolStart must not overwrite
        // the completion of a real call in a prior round.
        metrics
            .insert_tool_start(
                "parallel-b",
                "prior-round",
                &session_id,
                "parallel_b",
                timestamp,
            )
            .await
            .unwrap();
        metrics
            .complete_tool_call(
                "parallel-b",
                ToolCallCompletion {
                    completed_at: timestamp,
                    success: true,
                    error: None,
                },
            )
            .await
            .unwrap();
        let collector = MetricsCollector::spawn(metrics.clone(), 7);

        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "never",
            BoundaryTransition::Mode(SessionPermissionMode::Auto, 1),
        ));
        let calls = [
            named_call("parallel-a", "parallel_a"),
            named_call("parallel-b", "parallel_b"),
        ];
        let tool_schemas = executor.list_tools();
        let catalog = tool_schemas
            .iter()
            .cloned()
            .filter_map(ClassifiedToolSchema::new)
            .collect::<Vec<_>>();
        let effective_callable_set = EffectiveCallableSet::from_catalog(
            &catalog,
            CapabilityLoadingMode::Progressive,
            ["parallel_a"],
        );

        let (result, session, _, events) = run_permission_boundary_calls_with_set(
            storage,
            executor.clone(),
            session,
            &calls,
            tool_schemas,
            effective_callable_set,
            Some(&collector),
        )
        .await;

        assert!(!result.unwrap().awaiting_clarification);
        assert!(executor.entered("parallel_a"));
        assert!(!executor.entered("parallel_b"));
        assert!(events.iter().any(
            |event| matches!(event, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == "parallel-a")
        ));
        assert!(events.iter().all(
            |event| !matches!(event, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == "parallel-b")
        ));
        assert!(events.iter().any(
            |event| matches!(event, AgentEvent::ToolError { tool_call_id, error }
                if tool_call_id == "parallel-b" && error.contains("not callable"))
        ));
        assert!(session.messages.iter().any(|message| {
            message.tool_call_id.as_deref() == Some("parallel-a")
                && message.content.contains("parallel_a complete")
        }));
        assert!(session.messages.iter().any(|message| {
            message.tool_call_id.as_deref() == Some("parallel-b")
                && message
                    .content
                    .contains("not callable at the current conversation position")
        }));

        collector.round_completed(
            "permission-boundary-round",
            Utc::now(),
            RoundStatus::Success,
            Default::default(),
            0,
            0,
            None,
        );
        let detail = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let detail = metrics.session_detail(&session_id).await.unwrap().unwrap();
                if detail.rounds.iter().any(|round| {
                    round.round_id == "permission-boundary-round"
                        && round.status == RoundStatus::Success
                }) {
                    break detail;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("collector persisted the round after its tool outcomes");
        let prior = detail
            .rounds
            .iter()
            .find(|round| round.round_id == "prior-round")
            .unwrap();
        let current = detail
            .rounds
            .iter()
            .find(|round| round.round_id == "permission-boundary-round")
            .unwrap();
        assert_eq!(
            prior.tool_calls[0].success,
            Some(true),
            "rejected tool rewrote an earlier completion"
        );
        assert_eq!(current.tool_calls.len(), 1);
        assert_eq!(current.tool_calls[0].tool_call_id, "parallel-a");
        assert_eq!(
            serde_json::to_value(current).unwrap()["tool_decisions"]["refused_before_dispatch"],
            1
        );
        assert_eq!(current.tool_calls[0].success, Some(true));
    }

    #[tokio::test]
    async fn unrecoverable_tool_arguments_return_an_error_without_aborting_sibling() {
        let session = permission_session("malformed-parallel", SessionPermissionMode::Auto, 1);
        let storage = Arc::new(BoundaryStorage::new(session.clone()));
        let executor = Arc::new(PermissionBoundaryExecutor::new(
            storage.clone(),
            "never",
            BoundaryTransition::Mode(SessionPermissionMode::Auto, 1),
        ));
        let mut malformed = named_call("parallel-b", "parallel_b");
        malformed.function.arguments = "{malformed".into();
        let calls = [named_call("parallel-a", "parallel_a"), malformed];
        let (result, session, _, events) =
            run_permission_boundary_calls(storage, executor.clone(), session, &calls).await;

        assert!(!result.unwrap().awaiting_clarification);
        assert!(executor.entered("parallel_a"));
        assert!(!executor.entered("parallel_b"));
        assert!(events.iter().all(
            |event| !matches!(event, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == "parallel-b")
        ));
        assert!(session.messages.iter().any(|message| {
            message.tool_call_id.as_deref() == Some("parallel-a")
                && message.content.contains("parallel_a complete")
        }));
        assert!(session.messages.iter().any(|message| {
            message.tool_call_id.as_deref() == Some("parallel-b")
                && message.content.contains("complete JSON object")
        }));
    }

    #[tokio::test]
    async fn file_admission_requires_native_identity_and_a_stable_path() {
        use super::Access;
        let tools = builtin_tools();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("new.txt");
        let file = |name: &str| tool_call_with_args(name, json!({"file_path": path}));
        let Some(Access::Write(key)) = Access::native_file(tools.as_ref(), &file("Write")).await
        else {
            panic!("native Write did not reserve its file");
        };
        std::fs::write(&path, "first").unwrap();
        assert_eq!(
            Access::native_file(tools.as_ref(), &file("Edit")).await,
            Some(Access::Write(key.clone()))
        );
        assert_eq!(
            Access::native_file(tools.as_ref(), &file("Read")).await,
            Some(Access::Read(key))
        );
        for name in ["Write", "Edit", "Read"] {
            assert!(
                Access::native_file(cap_executor(true, false).as_ref(), &file(name))
                    .await
                    .is_none()
            );
            for path in ["relative", "/tmp/../other"] {
                let bad = tool_call_with_args(name, json!({"file_path": path}));
                assert!(Access::native_file(tools.as_ref(), &bad).await.is_none());
            }
        }
    }

    #[test]
    fn independent_commands_require_noninteractive_admission() {
        for (bypass_permissions, auto_approve_permissions, plan_read_only, expected) in [
            (false, false, false, false),
            (true, false, true, false),
            (false, true, true, false),
            (true, false, false, true),
            (false, true, false, true),
        ] {
            assert_eq!(
                noninteractive_admission(bamboo_agent_core::tools::ToolExecutionSessionFlags {
                    bypass_permissions,
                    auto_approve_permissions,
                    plan_read_only,
                }),
                expected
            );
        }
    }

    #[test]
    fn read_tools_are_parallel_safe() {
        let tools = builtin_tools();
        assert!(is_shared_read(&tool_call("Read"), &tools));
        assert!(is_shared_read(&tool_call("read_file"), &tools));
    }

    #[test]
    fn all_parallel_safe_tools_are_classified_correctly() {
        let tools = builtin_tools();
        let parallel_tools = [
            "GetFileInfo",
            "Glob",
            "Grep",
            "Read",
            "WebFetch",
            "WebSearch",
            "Workspace",
            "BashOutput",
            "session_history",
            "session_history_current",
            "Sleep",
        ];
        for name in &parallel_tools {
            assert!(
                is_shared_read(&tool_call(name), &tools),
                "{name} should be parallel-safe"
            );
        }

        assert!(
            is_shared_read(
                &tool_call_with_args("memory", json!({"action": "session_read"})),
                &tools
            ),
            "memory session_read action should be parallel-safe"
        );
        assert!(
            is_shared_read(
                &tool_call_with_args("memory", json!({"action": "session_list_topics"})),
                &tools
            ),
            "memory session_list_topics action should be parallel-safe"
        );
        assert!(
            !is_shared_read(
                &tool_call_with_args(
                    "memory",
                    json!({"action": "session_append", "content": "x"})
                ),
                &tools
            ),
            "memory session_append action should be sequential"
        );
    }

    #[test]
    fn aliases_resolve_to_parallel_safe() {
        let tools = builtin_tools();
        let aliases = [
            "read_file",
            "list_directory",
            "get_file_info",
            "getFileInfo",
        ];
        for alias in &aliases {
            assert!(
                is_shared_read(&tool_call(alias), &tools),
                "alias {alias} should resolve to a parallel-safe tool"
            );
        }

        for retired in [
            "FileExists",
            "file_exists",
            "get_current_dir",
            "getCurrentDir",
            "SetWorkspace",
            "memory_note",
            "recall",
            "session_inspector",
            "schedule_tasks",
        ] {
            assert!(
                !is_shared_read(&tool_call(retired), &tools),
                "retired alias {retired} has no registered parallel-safe owner"
            );
        }
    }

    #[test]
    fn side_effect_tools_never_qualify_as_shared_reads() {
        let tools = builtin_tools();
        let sequential_tools = [
            "Write",
            "Edit",
            "Bash",
            "Task",
            "NotebookEdit",
            "KillShell",
            "scheduler",
            "SubSession",
        ];
        for name in &sequential_tools {
            assert!(
                !is_shared_read(&tool_call(name), &tools),
                "{name} must not bypass explicit resource admission"
            );
        }
    }

    #[test]
    fn mcp_tools_are_sequential() {
        let tools = builtin_tools();
        assert!(!is_shared_read(
            &tool_call("mcp__playwright__browser_snapshot"),
            &tools
        ),);
        assert!(!is_shared_read(
            &tool_call("mcp__some_server__some_tool"),
            &tools
        ),);
    }

    #[test]
    fn unknown_tools_are_sequential() {
        let tools = builtin_tools();
        assert!(!is_shared_read(&tool_call("totally_unknown_tool"), &tools),);
        assert!(!is_shared_read(&tool_call(""), &tools),);
    }

    #[test]
    fn plan_mode_exempt_tools_are_correct() {
        for name in [
            "EnterPlanMode",
            "ExitPlanMode",
            "request_permissions",
            "compact_context",
        ] {
            assert!(
                bamboo_tools::orchestrator::plan_mode_allows_tool(name),
                "{name} should be admitted by the shared Plan gate"
            );
        }
    }

    #[test]
    fn plan_mode_blocks_mutating_tools_via_classify() {
        let mutating_tools = [
            "Write",
            "Edit",
            "Bash",
            "NotebookEdit",
            "KillShell",
            "totally_unknown_tool",
        ];
        for name in mutating_tools {
            assert!(
                !bamboo_tools::orchestrator::plan_mode_allows_tool(name),
                "{name} should be blocked in plan mode"
            );
        }
    }

    #[test]
    fn plan_mode_allows_read_only_tools_via_classify() {
        // Read-only tools should pass through plan mode
        let read_only_tools = [
            "Read",
            "GetFileInfo",
            "Glob",
            "Grep",
            "WebFetch",
            "WebSearch",
            "BashOutput",
            "session_history",
            "session_history_current",
            "Sleep",
        ];
        for name in read_only_tools {
            assert!(
                bamboo_tools::orchestrator::plan_mode_allows_tool(name),
                "{name} should be read-only (allowed in plan mode)"
            );
        }
    }

    #[tokio::test]
    async fn malformed_model_tool_names_keep_plan_and_retired_guidance_on_the_original_calls() {
        let mut session = Session::new("model-name-plan", "model");
        let mut runtime = AgentRuntimeState::new("model-name-plan");
        let (events, mut received) = mpsc::channel(32);
        let tools = builtin_tools();
        let config = crate::runtime::config::AgentLoopConfig {
            permission_mode: Some(bamboo_config::PermissionMode::Plan),
            ..Default::default()
        };
        let callable = legacy_effective_callable_set(&[]);
        let mut state = super::loop_state::RoundExecutionState::default();
        let mut policy = super::policy::ToolPolicyGuard::default();
        for call in [
            named_call("markup", "report</arg_value>"),
            named_call("legacy", " Default:: Bash "),
            named_call("unknown", "mcp__ordinary_fragment"),
        ] {
            let control = super::execute_and_apply_single_tool_call(
                true,
                &call,
                &events,
                None,
                "model-name-plan",
                "round",
                0,
                &mut session,
                &tools,
                &config,
                &callable,
                &Arc::default(),
                &mut runtime,
                &mut None,
                &mut state,
                &mut policy,
            )
            .await
            .unwrap();
            assert!(!control.should_break && !control.stop_round);
        }
        assert!(std::iter::from_fn(|| received.try_recv().ok())
            .all(|event| !matches!(event, AgentEvent::ToolStart { .. })));
        let response = |id: &str| {
            session
                .messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some(id))
                .expect("each original call has a result")
                .content
                .as_str()
        };
        let (markup, legacy, unknown) =
            (response("markup"), response("legacy"), response("unknown"));
        assert!(
            markup.contains("Invalid tool name")
                && legacy.contains("has been retired")
                && legacy.contains("read-only Plan mode"),
            "markup={markup}; legacy={legacy}"
        );
        assert!(
            unknown.contains("Plan mode: mcp__ordinary_fragment operation blocked"),
            "{unknown}"
        );
    }

    #[tokio::test]
    async fn plan_mode_gate_remains_authoritative_under_auto() {
        use super::{execute_and_apply_single_tool_call, loop_state::RoundExecutionState, policy};
        use bamboo_agent_core::Session;
        use bamboo_config::PermissionMode;
        use tokio::sync::mpsc;

        let (event_tx, _event_rx) = mpsc::channel(100);
        let mut session = Session::new("test-session", "test-model");
        let tools = builtin_tools();
        let config = crate::runtime::config::AgentLoopConfig {
            permission_mode: Some(PermissionMode::Plan),
            ..Default::default()
        };
        let available_tool_schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let effective_callable_set = legacy_effective_callable_set(&available_tool_schemas);

        let mut state = RoundExecutionState::default();
        let mut runtime_state = AgentRuntimeState::new("test-session");
        runtime_state.set_permission_mode(bamboo_domain::SessionPermissionMode::Auto);
        let mut policy_guard = policy::ToolPolicyGuard::new(80, 3);

        let tool_call = tool_call_with_args(
            "Write",
            json!({"file_path": "/tmp/plan_mode_test.txt", "content": "test"}),
        );

        let control = execute_and_apply_single_tool_call(
            true,
            &tool_call,
            &event_tx,
            None,
            "test-session",
            "test-round-1",
            0,
            &mut session,
            &tools,
            &config,
            &effective_callable_set,
            &available_tool_schemas,
            &mut runtime_state,
            &mut None,
            &mut state,
            &mut policy_guard,
        )
        .await
        .unwrap();

        // Should not break the round, just block the tool
        assert!(!control.should_break);
        assert!(!control.stop_round);

        // The session should have a tool result message with the plan mode error
        let last_msg = session.messages.last().expect("should have a tool result");
        assert!(
            last_msg.content.contains("Plan mode"),
            "Tool result should contain 'Plan mode' error, got: {}",
            last_msg.content
        );
    }

    #[tokio::test]
    async fn plan_mode_gate_allows_read_in_pipeline() {
        use super::{execute_and_apply_single_tool_call, loop_state::RoundExecutionState, policy};
        use bamboo_agent_core::Session;
        use bamboo_config::PermissionMode;
        use tokio::sync::mpsc;

        let (event_tx, _event_rx) = mpsc::channel(100);
        let mut session = Session::new("test-session", "test-model");
        let tools = builtin_tools();
        let config = crate::runtime::config::AgentLoopConfig {
            permission_mode: Some(PermissionMode::Plan),
            ..Default::default()
        };
        let available_tool_schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let effective_callable_set = legacy_effective_callable_set(&available_tool_schemas);

        let mut state = RoundExecutionState::default();
        let mut runtime_state = AgentRuntimeState::new("test-session");
        let mut policy_guard = policy::ToolPolicyGuard::new(80, 3);

        let temp_dir = std::env::temp_dir().join("bamboo_plan_mode_read_test");
        std::fs::create_dir_all(&temp_dir).ok();
        let file_path = temp_dir.join("test.txt");
        std::fs::write(&file_path, "hello").ok();

        let tool_call =
            tool_call_with_args("Read", json!({"file_path": file_path.to_str().unwrap()}));

        let control = execute_and_apply_single_tool_call(
            true,
            &tool_call,
            &event_tx,
            None,
            "test-session",
            "test-round-1",
            0,
            &mut session,
            &tools,
            &config,
            &effective_callable_set,
            &available_tool_schemas,
            &mut runtime_state,
            &mut None,
            &mut state,
            &mut policy_guard,
        )
        .await
        .unwrap();

        assert!(!control.should_break);
        assert!(!control.stop_round);

        let last_msg = session.messages.last().expect("should have a tool result");
        assert!(
            !last_msg.content.contains("Plan mode"),
            "Read should not be blocked in plan mode, got: {}",
            last_msg.content
        );

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn host_only_request_permissions_is_rejected_before_tool_start_under_auto() {
        use super::{execute_and_apply_single_tool_call, loop_state::RoundExecutionState, policy};
        use bamboo_agent_core::Session;
        use bamboo_config::PermissionMode;
        use tokio::sync::mpsc;

        let (event_tx, mut event_rx) = mpsc::channel(100);
        let mut session = Session::new("auto-no-prompt", "test-model");
        let tools = builtin_tools();
        let config = crate::runtime::config::AgentLoopConfig {
            permission_mode: Some(PermissionMode::Auto),
            ..Default::default()
        };
        let available_tool_schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let effective_callable_set = legacy_effective_callable_set(&available_tool_schemas);
        let mut state = RoundExecutionState::default();
        let mut runtime_state = AgentRuntimeState::new("auto-no-prompt");
        runtime_state.set_permission_mode(bamboo_domain::SessionPermissionMode::Auto);
        let mut policy_guard = policy::ToolPolicyGuard::new(80, 3);
        let tool_call = tool_call_with_args("request_permissions", json!({}));

        let control = execute_and_apply_single_tool_call(
            true,
            &tool_call,
            &event_tx,
            None,
            "auto-no-prompt",
            "auto-round-1",
            0,
            &mut session,
            &tools,
            &config,
            &effective_callable_set,
            &available_tool_schemas,
            &mut runtime_state,
            &mut None,
            &mut state,
            &mut policy_guard,
        )
        .await
        .unwrap();

        assert!(!control.should_break);
        assert!(!control.stop_round);
        assert!(!session.has_pending_question());
        assert!(session.messages.last().is_some_and(|message| message
            .content
            .contains("not callable at the current conversation position")));
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect::<Vec<_>>();
        assert!(events.iter().all(|event| !matches!(
            event,
            AgentEvent::NeedClarification { .. } | AgentEvent::ToolStart { .. }
        )));
    }

    #[tokio::test]
    async fn host_only_request_permissions_is_rejected_before_tool_start_by_default() {
        use super::{execute_and_apply_single_tool_call, loop_state::RoundExecutionState, policy};
        use bamboo_agent_core::Session;
        use tokio::sync::mpsc;

        let (event_tx, mut event_rx) = mpsc::channel(100);
        let mut session = Session::new("typed-no-legacy-pause", "test-model");
        let tools = builtin_tools();
        let config = crate::runtime::config::AgentLoopConfig::default();
        let available_tool_schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let effective_callable_set = legacy_effective_callable_set(&available_tool_schemas);
        let mut state = RoundExecutionState::default();
        let mut runtime_state = AgentRuntimeState::new("typed-no-legacy-pause");
        let mut policy_guard = policy::ToolPolicyGuard::new(80, 3);
        let tool_call = tool_call_with_args(
            "request_permissions",
            json!({
                "reason": "Need to write a protected file",
                "permissions": [{
                    "type": "write_file",
                    "resource": "/protected/config.toml"
                }]
            }),
        );

        let control = execute_and_apply_single_tool_call(
            true,
            &tool_call,
            &event_tx,
            None,
            "typed-no-legacy-pause",
            "typed-round-1",
            0,
            &mut session,
            &tools,
            &config,
            &effective_callable_set,
            &available_tool_schemas,
            &mut runtime_state,
            &mut None,
            &mut state,
            &mut policy_guard,
        )
        .await
        .unwrap();

        assert!(!control.should_break);
        assert!(!control.stop_round);
        assert!(!session.has_pending_question());
        assert!(session.messages.last().is_some_and(|message| message
            .content
            .contains("not callable at the current conversation position")));
        let events = std::iter::from_fn(|| event_rx.try_recv().ok()).collect::<Vec<_>>();
        assert!(events.iter().all(|event| !matches!(
            event,
            AgentEvent::NeedClarification { .. } | AgentEvent::ToolStart { .. }
        )));
    }

    #[tokio::test]
    async fn plan_mode_gate_allows_exit_plan_mode_tool() {
        use super::{execute_and_apply_single_tool_call, loop_state::RoundExecutionState, policy};
        use bamboo_agent_core::Session;
        use bamboo_config::PermissionMode;
        use tokio::sync::mpsc;

        let (event_tx, _event_rx) = mpsc::channel(100);
        let mut session = Session::new("test-session", "test-model");
        let tools = builtin_tools();
        let config = crate::runtime::config::AgentLoopConfig {
            permission_mode: Some(PermissionMode::Plan),
            ..Default::default()
        };
        let available_tool_schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let effective_callable_set = legacy_effective_callable_set(&available_tool_schemas);

        let mut state = RoundExecutionState::default();
        let mut runtime_state = AgentRuntimeState::new("test-session");
        let mut policy_guard = policy::ToolPolicyGuard::new(80, 3);

        let tool_call = tool_call_with_args("ExitPlanMode", json!({"plan": "test plan"}));

        let control = execute_and_apply_single_tool_call(
            true,
            &tool_call,
            &event_tx,
            None,
            "test-session",
            "test-round-1",
            0,
            &mut session,
            &tools,
            &config,
            &effective_callable_set,
            &available_tool_schemas,
            &mut runtime_state,
            &mut None,
            &mut state,
            &mut policy_guard,
        )
        .await
        .unwrap();

        assert!(!control.stop_round);
        let last_msg = session.messages.last().expect("should have a tool result");
        assert!(
            !last_msg
                .content
                .contains("Plan mode: ExitPlanMode operation blocked"),
            "ExitPlanMode should be exempt from plan mode gate, got: {}",
            last_msg.content
        );
    }

    #[tokio::test]
    async fn default_mode_does_not_block_write() {
        use super::{execute_and_apply_single_tool_call, loop_state::RoundExecutionState, policy};
        use bamboo_agent_core::Session;
        use tokio::sync::mpsc;

        let (event_tx, _event_rx) = mpsc::channel(100);
        let mut session = Session::new("test-session", "test-model");
        let tools = builtin_tools();
        let config = crate::runtime::config::AgentLoopConfig::default();
        let available_tool_schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let effective_callable_set = legacy_effective_callable_set(&available_tool_schemas);

        let mut state = RoundExecutionState::default();
        let mut runtime_state = AgentRuntimeState::new("test-session");
        let mut policy_guard = policy::ToolPolicyGuard::new(80, 3);

        let temp_dir = std::env::temp_dir().join("bamboo_default_mode_test");
        std::fs::create_dir_all(&temp_dir).ok();
        let file_path = temp_dir.join("test.txt");

        let tool_call = tool_call_with_args(
            "Write",
            json!({"file_path": file_path.to_str().unwrap(), "content": "test"}),
        );

        let control = execute_and_apply_single_tool_call(
            true,
            &tool_call,
            &event_tx,
            None,
            "test-session",
            "test-round-1",
            0,
            &mut session,
            &tools,
            &config,
            &effective_callable_set,
            &available_tool_schemas,
            &mut runtime_state,
            &mut None,
            &mut state,
            &mut policy_guard,
        )
        .await
        .unwrap();

        assert!(!control.stop_round);
        let last_msg = session.messages.last().expect("should have a tool result");
        assert!(
            !last_msg.content.contains("Plan mode"),
            "Write should work in default mode, got: {}",
            last_msg.content
        );

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn detect_manual_compression_request_sets_flag_when_tool_result_exists() {
        use super::detect_manual_compression_request;

        use bamboo_agent_core::tools::ToolCall;
        use bamboo_agent_core::{Message, Session};

        let mut session = Session::new("s1", "m1");

        // Assistant message with compact_context tool call
        let mut assistant = Message::assistant("", None);
        assistant.id = "msg-1".to_string();
        assistant.tool_calls = Some(vec![ToolCall::function(
            "call-1",
            "compact_context",
            r#"{"instructions":"keep API signatures"}"#,
        )]);
        session.messages.push(assistant);

        // Tool result message
        let mut tool_result = Message::tool_result("call-1", "Context compression requested");
        tool_result.id = "msg-2".to_string();
        session.messages.push(tool_result);

        assert!(session.force_manual_compression.is_none());
        detect_manual_compression_request(&mut session, "call-1");
        assert_eq!(
            session.force_manual_compression.as_deref(),
            Some("keep API signatures")
        );
    }

    #[test]
    fn detect_manual_compression_request_extracts_empty_when_no_instructions() {
        use super::detect_manual_compression_request;

        use bamboo_agent_core::tools::ToolCall;
        use bamboo_agent_core::{Message, Session};

        let mut session = Session::new("s2", "m2");

        let mut assistant = Message::assistant("", None);
        assistant.id = "msg-1".to_string();
        assistant.tool_calls = Some(vec![ToolCall::function("call-2", "compact_context", "{}")]);
        session.messages.push(assistant);

        let mut tool_result = Message::tool_result("call-2", "ok");
        tool_result.id = "msg-2".to_string();
        session.messages.push(tool_result);

        detect_manual_compression_request(&mut session, "call-2");
        assert!(session.force_manual_compression.is_some());
        assert_eq!(session.force_manual_compression.as_deref(), Some(""));
    }

    #[test]
    fn detect_manual_compression_request_skips_if_flag_already_set() {
        use super::detect_manual_compression_request;

        use bamboo_agent_core::tools::ToolCall;
        use bamboo_agent_core::{Message, Session};

        let mut session = Session::new("s3", "m3");
        session.force_manual_compression = Some("already set".to_string());

        let mut assistant = Message::assistant("", None);
        assistant.id = "msg-1".to_string();
        assistant.tool_calls = Some(vec![ToolCall::function(
            "call-3",
            "compact_context",
            r#"{"instructions":"new instructions"}"#,
        )]);
        session.messages.push(assistant);

        let mut tool_result = Message::tool_result("call-3", "ok");
        tool_result.id = "msg-2".to_string();
        session.messages.push(tool_result);

        detect_manual_compression_request(&mut session, "call-3");
        assert_eq!(
            session.force_manual_compression.as_deref(),
            Some("already set")
        );
    }

    #[test]
    fn detect_manual_compression_request_does_nothing_without_tool_result() {
        use super::detect_manual_compression_request;

        use bamboo_agent_core::tools::ToolCall;
        use bamboo_agent_core::{Message, Session};

        let mut session = Session::new("s4", "m4");

        // Only the assistant tool call — no tool result yet (tool is in-flight)
        let mut assistant = Message::assistant("", None);
        assistant.id = "msg-1".to_string();
        assistant.tool_calls = Some(vec![ToolCall::function("call-4", "compact_context", "{}")]);
        session.messages.push(assistant);

        detect_manual_compression_request(&mut session, "call-4");
        assert!(session.force_manual_compression.is_none());
    }

    #[test]
    fn detect_manual_compression_request_does_nothing_for_other_tools() {
        use super::detect_manual_compression_request;

        use bamboo_agent_core::tools::ToolCall;
        use bamboo_agent_core::{Message, Session};

        let mut session = Session::new("s5", "m5");

        let mut assistant = Message::assistant("", None);
        assistant.id = "msg-1".to_string();
        assistant.tool_calls = Some(vec![ToolCall::function(
            "call-5",
            "Read",
            r#"{"file_path":"/tmp/test"}"#,
        )]);
        session.messages.push(assistant);

        let mut tool_result = Message::tool_result("call-5", "file contents");
        tool_result.id = "msg-2".to_string();
        session.messages.push(tool_result);

        detect_manual_compression_request(&mut session, "call-5");
        assert!(session.force_manual_compression.is_none());
    }

    #[test]
    fn detect_manual_compression_request_ignores_rejected_and_historical_calls() {
        use super::detect_manual_compression_request;
        use bamboo_agent_core::Message;

        let mut session = Session::new("compact-history", "model");
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall::function("compact", "compact_context", "{}")]),
        ));
        session.add_message(Message::tool_result_with_status(
            "compact",
            "Tool was not loaded",
            false,
        ));
        detect_manual_compression_request(&mut session, "compact");
        assert!(session.force_manual_compression.is_none());

        session.messages[1] = Message::tool_result("compact", "Compression was requested");
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall::function("read", "Read", "{}")]),
        ));
        session.add_message(Message::tool_result("read", "File contents"));
        detect_manual_compression_request(&mut session, "read");
        assert!(session.force_manual_compression.is_none());
    }

    #[test]
    fn detect_manual_compression_request_finds_call_among_parallel_tool_calls() {
        use super::detect_manual_compression_request;

        use bamboo_agent_core::tools::ToolCall;
        use bamboo_agent_core::{Message, Session};

        let mut session = Session::new("s6", "m6");

        // Multiple tool calls in one assistant turn, including compact_context
        let mut assistant = Message::assistant("", None);
        assistant.id = "msg-1".to_string();
        assistant.tool_calls = Some(vec![
            ToolCall::function("call-read", "Read", r#"{"file_path":"/tmp/a"}"#),
            ToolCall::function(
                "call-compact",
                "compact_context",
                r#"{"instructions":"preserve error traces"}"#,
            ),
        ]);
        session.messages.push(assistant);

        let mut compact_result = Message::tool_result("call-compact", "ok");
        compact_result.id = "msg-3".to_string();
        session.messages.push(compact_result);

        detect_manual_compression_request(&mut session, "call-compact");
        assert_eq!(
            session.force_manual_compression.as_deref(),
            Some("preserve error traces")
        );

        // Legacy compression can consume the request before later siblings
        // finish, while the original successful result stays visible.
        session.force_manual_compression = None;
        session
            .messages
            .push(Message::tool_result("call-read", "file a"));
        detect_manual_compression_request(&mut session, "call-read");
        assert!(session.force_manual_compression.is_none());
    }
    struct CapRecordingExecutor {
        parallel: bool,
        rendezvous: tokio::sync::Barrier,
        seen: Mutex<Vec<(String, Option<u32>)>>,
        pending: bool,
    }

    #[async_trait::async_trait]
    impl ToolExecutor for CapRecordingExecutor {
        async fn execute(
            &self,
            _: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
            panic!("cap fixture requires actual context forwarding")
        }
        async fn execute_with_context_outcome(
            &self,
            call: &ToolCall,
            ctx: ToolExecutionContext<'_>,
        ) -> bamboo_agent_core::tools::executor::Result<ToolOutcome> {
            let owned = ctx.to_tool_ctx();
            let cap = bamboo_agent_core::tools::observed_tool_output_cap(&owned);
            self.seen.lock().unwrap().push((call.id.clone(), cap));
            if self.parallel {
                self.rendezvous.wait().await;
            }
            if self.pending && call.id != "fast" {
                std::future::pending::<()>().await;
            }
            tokio::task::yield_now().await;
            assert_eq!(
                bamboo_agent_core::tools::observed_tool_output_cap(&owned),
                cap
            );
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                cap_fixture_text(),
            )))
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![ToolSchema::function(
                "cap_probe",
                "output parity fixture",
                json!({"type":"object"}),
            )]
        }
        fn call_parallel_classification(
            &self,
            _: &ToolCall,
        ) -> (bamboo_agent_core::tools::ToolMutability, bool) {
            (
                bamboo_agent_core::tools::ToolMutability::ReadOnly,
                self.parallel,
            )
        }
    }

    fn cap_fixture_text() -> String {
        (0..600)
            .map(|n| format!("value-{n}: 界🦀 escaped \\\"\n"))
            .collect()
    }

    fn cap_budget(cap: u32) -> bamboo_domain::TokenBudget {
        bamboo_domain::TokenBudget {
            max_tool_output_tokens: cap,
            ..Default::default()
        }
    }

    async fn cap_fixture_round(
        session: &mut Session,
        concrete: Arc<CapRecordingExecutor>,
        config: crate::runtime::config::AgentLoopConfig,
    ) -> Vec<AgentEvent> {
        let calls = [
            named_call("cap-a", "cap_probe"),
            named_call("cap-b", "cap_probe"),
        ];
        cap_fixture_round_with_calls(session, concrete, config, &calls, Default::default()).await
    }

    async fn cap_fixture_round_with_calls(
        session: &mut Session,
        concrete: Arc<CapRecordingExecutor>,
        config: crate::runtime::config::AgentLoopConfig,
        calls: &[ToolCall],
        failed_arguments: std::collections::HashSet<String>,
    ) -> Vec<AgentEvent> {
        let tools: Arc<dyn ToolExecutor> = concrete;
        let schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let callable = legacy_effective_callable_set(&schemas);
        let llm: Arc<dyn LLMProvider> = Arc::new(BoundaryNoopProvider);
        let (event_tx, mut event_rx) = mpsc::channel(128);
        let sid = session.id.clone();
        let frame = crate::runtime::runner::round_frame::RoundFrame {
            model_name: "test-model",
            session_id: &sid,
            round_id: "cap-round",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        let result = super::execute_checkpointed_tool_calls(
            RoundToolExecution {
                tool_calls: calls,
                frame: &frame,
                session,
                runtime_state: &mut AgentRuntimeState::new(&sid),
                policy_guard: &mut super::ToolPolicyGuard::default(),
                task_context: &mut None,
                compression_model_name: None,
                tool_schemas: &schemas,
                effective_callable_set: &callable,
            },
            failed_arguments,
        )
        .await
        .unwrap();
        assert!(!result.awaiting_clarification);
        std::iter::from_fn(|| event_rx.try_recv().ok()).collect()
    }

    #[tokio::test]
    async fn standalone_supervisor_spawn_rejects_project_arguments_before_toolstart() {
        for project_route_disabled_during_request in [false, true] {
            assert_standalone_spawn_rejects_project_arguments(
                project_route_disabled_during_request,
            )
            .await;
        }
    }

    async fn assert_standalone_spawn_rejects_project_arguments(
        project_route_disabled_during_request: bool,
    ) {
        use crate::runtime::runner::session_setup::tool_schemas::{
            offers_standalone_supervisor_spawn, resolve_available_tool_schemas_for_session,
        };
        use crate::session_app::approval_replay::framework_fixture::FixtureTools;
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};

        let fixture = FixtureTools::new(&["spawn_session", "session_control"]);
        let tools: Arc<dyn ToolExecutor> = fixture.clone();
        let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        session.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let mut config = crate::runtime::config::AgentLoopConfig::default();
        let mut policy_guard = super::ToolPolicyGuard::default();
        if project_route_disabled_during_request {
            let advertised =
                resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &session);
            policy_guard.set_supervisor_spawn_route(offers_standalone_supervisor_spawn(
                &session,
                &advertised,
            ));
            config.disabled_tools.insert("session_control".into());
        }
        let tool_schemas =
            resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &session);
        assert_eq!(
            offers_standalone_supervisor_spawn(&session, &tool_schemas),
            !project_route_disabled_during_request
        );
        let callable = legacy_effective_callable_set(&tool_schemas);
        let mut stale = tool_call_with_args(
            "spawn_session",
            json!({
                "operation_id": uuid::Uuid::new_v4(),
                "expected_state_revision": 0,
                "message": "Independent task",
                "project_id": "old-project",
                "workspace_path": "/old-project"
            }),
        );
        stale.id = "stale-placement".into();
        let mut retry = stale.clone();
        retry.id = "standalone-retry".into();
        let mut arguments: serde_json::Value =
            serde_json::from_str(&retry.function.arguments).unwrap();
        let fields = arguments.as_object_mut().unwrap();
        fields.remove("project_id");
        fields.remove("workspace_path");
        retry.function.arguments = arguments.to_string();
        let calls = [stale, retry];

        let llm: Arc<dyn LLMProvider> = Arc::new(BoundaryNoopProvider);
        let (event_tx, mut event_rx) = mpsc::channel(64);
        let session_id = session.id.clone();
        let frame = crate::runtime::runner::round_frame::RoundFrame {
            model_name: "test-model",
            session_id: &session_id,
            round_id: "standalone-spawn",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        execute_round_tool_calls(RoundToolExecution {
            tool_calls: &calls,
            frame: &frame,
            session: &mut session,
            runtime_state: &mut AgentRuntimeState::new(&session_id),
            policy_guard: &mut policy_guard,
            task_context: &mut None,
            compression_model_name: None,
            tool_schemas: &tool_schemas,
            effective_callable_set: &callable,
        })
        .await
        .unwrap();

        let started: Vec<_> = std::iter::from_fn(|| event_rx.try_recv().ok())
            .filter_map(|event| match event {
                AgentEvent::ToolStart { tool_call_id, .. } => Some(tool_call_id),
                _ => None,
            })
            .collect();
        assert_eq!(started, ["standalone-retry"]);
        assert_eq!(fixture.invocations(), ["spawn_session"]);
        assert!(session.messages.iter().any(|message| message
            .content
            .contains("standalone_spawn_requires_unassigned")));
    }

    fn cap_executor(parallel: bool, pending: bool) -> Arc<CapRecordingExecutor> {
        Arc::new(CapRecordingExecutor {
            parallel,
            pending,
            rendezvous: tokio::sync::Barrier::new(2),
            seen: Mutex::new(Vec::new()),
        })
    }

    // Run unchanged before and after adding the Engine producer. Both execution
    // schedules feed the real generic compressor and same-ID result application.
    #[tokio::test]
    async fn original_engine_sequential_parallel_output_cap_parity() {
        for parallel in [false, true] {
            for cap in [None, Some(0), Some(64), Some(512)] {
                let mut session = Session::new("cap-parity", "model");
                session.token_budget = cap.map(cap_budget);
                let executor = cap_executor(parallel, false);
                let events =
                    cap_fixture_round(&mut session, executor.clone(), Default::default()).await;
                assert_eq!(executor.seen.lock().unwrap().len(), 2);
                for id in ["cap-a", "cap-b"] {
                    let replies: Vec<_> = session
                        .messages
                        .iter()
                        .filter(|m| m.tool_call_id.as_deref() == Some(id))
                        .collect();
                    assert_eq!(replies.len(), 1);
                    assert_eq!(replies[0].tool_success, Some(true));
                    if cap.unwrap_or(0) == 0 {
                        assert_eq!(replies[0].content, cap_fixture_text());
                    } else {
                        assert!(replies[0].content.contains("tool output truncated"));
                        assert_ne!(replies[0].content, cap_fixture_text());
                    }
                    println!(
                        "parity parallel={parallel} cap={cap:?} id={id} bytes={} content={:?}",
                        replies[0].content.len(),
                        replies[0].content
                    );
                    assert!(events.iter().any(|e| matches!(e, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == id)));
                }
            }
        }
    }

    #[tokio::test]
    async fn scoped_cap_tracks_host_replacement_fallback_and_actual_unknown_single_dispatch() {
        let mut session = Session::new("cap-single", "model");
        let sid = session.id.clone();
        let executor = cap_executor(false, false);
        let tools: Arc<dyn ToolExecutor> = executor.clone();
        let schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
        let callable = legacy_effective_callable_set(&schemas);
        let config = crate::runtime::config::AgentLoopConfig::default();
        let (event_tx, _event_rx) = mpsc::channel(128);
        let mut runtime = AgentRuntimeState::new(&sid);
        let mut state = super::loop_state::RoundExecutionState::default();
        let mut policy = super::policy::ToolPolicyGuard::default();
        let cases = [
            (Some(64), Some(512), Some(64)),
            (Some(128), Some(512), Some(128)),
            (None, Some(512), Some(512)),
            (None, None, None),
            (Some(0), Some(512), Some(0)),
        ];
        for (index, (override_cap, resolved, expected)) in cases.into_iter().enumerate() {
            session.token_budget = override_cap.map(cap_budget);
            session.resolved_token_budget = resolved.map(|n| ("model".into(), cap_budget(n)));
            let call = named_call(&format!("host-call-{index}"), "cap_probe");
            let control = super::execute_and_apply_single_tool_call(
                true,
                &call,
                &event_tx,
                None,
                &sid,
                "host-round",
                index,
                &mut session,
                &tools,
                &config,
                &callable,
                &schemas,
                &mut runtime,
                &mut None,
                &mut state,
                &mut policy,
            )
            .await
            .unwrap();
            assert!(!control.should_break && !control.stop_round);
            assert_eq!(
                executor.seen.lock().unwrap().last(),
                Some(&(call.id.clone(), expected))
            );
            let result = session.messages.last().unwrap();
            assert_eq!(result.tool_call_id.as_deref(), Some(call.id.as_str()));
            assert_eq!(result.tool_success, Some(true));
            assert_eq!(
                result.content.contains("tool output truncated"),
                expected.unwrap_or(0) > 0
            );
            if expected.unwrap_or(0) == 0 {
                assert_eq!(result.content, cap_fixture_text());
            }
            assert_eq!(
                session
                    .effective_token_budget()
                    .map(|b| b.max_tool_output_tokens),
                expected
            );
            let mut ctx = bamboo_agent_core::tools::ToolCtx::none(call.id);
            ctx.session_id = Some(sid.clone().into());
            assert_eq!(
                bamboo_agent_core::tools::observed_tool_output_cap(&ctx),
                None
            );
        }
    }

    #[tokio::test]
    async fn scoped_cap_parallel_dispatches_keep_exact_ids_and_scalar_through_pending_polls() {
        for cap in [None, Some(0), Some(64)] {
            let mut session = Session::new("cap-parallel", "model");
            session.token_budget = cap.map(cap_budget);
            let executor = cap_executor(true, false);
            cap_fixture_round(&mut session, executor.clone(), Default::default()).await;
            let mut seen = executor.seen.lock().unwrap().clone();
            seen.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(seen, vec![("cap-a".into(), cap), ("cap-b".into(), cap)]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_of_first_call_preserves_already_completed_sibling_and_request_order() {
        let mut session = Session::new("isolated-timeout", "model");
        let calls = [
            named_call("slow", "cap_probe"),
            named_call("fast", "cap_probe"),
        ];
        let config = crate::runtime::config::AgentLoopConfig {
            per_tool_timeout_secs: 10,
            parallel_batch_timeout_secs: 1,
            ..Default::default()
        };
        cap_fixture_round_with_calls(
            &mut session,
            cap_executor(true, true),
            config,
            &calls,
            Default::default(),
        )
        .await;
        let replies: Vec<_> = session
            .messages
            .iter()
            .filter_map(|m| Some((m.tool_call_id.as_deref()?, m.tool_success)))
            .collect();
        assert_eq!(replies, [("slow", Some(false)), ("fast", Some(true))]);
    }

    #[tokio::test(start_paused = true)]
    async fn parallel_batch_timeout_keeps_checkpointed_argument_failure() {
        let mut session = Session::new("checkpointed-failure-timeout", "model");
        let executor = cap_executor(true, true);
        let config = crate::runtime::config::AgentLoopConfig {
            per_tool_timeout_secs: 10,
            parallel_batch_timeout_secs: 1,
            ..Default::default()
        };
        let mut invalid_call = named_call("cap-a", "cap_probe");
        invalid_call.function.arguments = r#"{"text":"truncated value"#.into();
        let failed_arguments =
            std::collections::HashSet::from([invalid_call.function.arguments.clone()]);
        let calls = [invalid_call, named_call("cap-b", "cap_probe")];
        let events = cap_fixture_round_with_calls(
            &mut session,
            executor.clone(),
            config,
            &calls,
            failed_arguments,
        )
        .await;

        assert_eq!(*executor.seen.lock().unwrap(), [("cap-b".into(), None)]);
        assert!(!events.iter().any(
            |event| matches!(event, AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == "cap-a")
        ));
        let errors: HashMap<_, _> = events
            .iter()
            .filter_map(|event| match event {
                AgentEvent::ToolError {
                    tool_call_id,
                    error,
                } => Some((tool_call_id.as_str(), error)),
                _ => None,
            })
            .collect();
        assert_eq!(
            errors["cap-a"],
            &super::invalid_arguments_message("cap_probe")
        );
        assert!(errors["cap-b"].contains("Parallel batch timed out"));
        assert!(!session
            .messages
            .iter()
            .any(|message| message.tool_call_id.as_deref() == Some("cap-a")));
    }

    #[tokio::test(start_paused = true)]
    async fn scoped_cap_actual_per_tool_and_batch_timeout_leave_only_same_id_errors() {
        for batch_timeout in [false, true] {
            let mut session = Session::new("cap-timeout", "model");
            session.token_budget = Some(cap_budget(43));
            let executor = cap_executor(true, true);
            let config = crate::runtime::config::AgentLoopConfig {
                per_tool_timeout_secs: if batch_timeout { 10 } else { 1 },
                parallel_batch_timeout_secs: if batch_timeout { 1 } else { 10 },
                ..Default::default()
            };
            let trace = bamboo_infrastructure::telemetry::test_support::TraceTest::default();
            trace
                .scope(cap_fixture_round(&mut session, executor.clone(), config))
                .await;
            let spans = trace.spans();
            assert_eq!(spans.len(), 2);
            assert_eq!(
                executor.seen.lock().unwrap().len(),
                2,
                "both actual dispatch scopes started"
            );
            for id in ["cap-a", "cap-b"] {
                let matching = spans
                    .iter()
                    .filter(|span| {
                        span.attributes.iter().any(|kv| {
                            kv.key.as_str() == "gen_ai.tool.call.id" && kv.value.to_string() == id
                        })
                    })
                    .collect::<Vec<_>>();
                assert_eq!(matching.len(), 1);
                assert_eq!(matching[0].name, "execute_tool cap_probe");
                for (key, value) in [("error.type", "timeout"), ("bamboo.outcome", "error")] {
                    assert!(matching[0]
                        .attributes
                        .iter()
                        .any(|kv| kv.key.as_str() == key && kv.value.to_string() == value));
                }
                let replies: Vec<_> = session
                    .messages
                    .iter()
                    .filter(|m| m.tool_call_id.as_deref() == Some(id))
                    .collect();
                assert_eq!(replies.len(), 1);
                assert_eq!(replies[0].tool_success, Some(false));
                assert!(replies[0].content.contains(if batch_timeout {
                    "Parallel batch timed out"
                } else {
                    "Tool 'cap_probe' timed out"
                }));
                let mut ctx = bamboo_agent_core::tools::ToolCtx::none(id);
                ctx.session_id = Some(session.id.clone().into());
                assert_eq!(
                    bamboo_agent_core::tools::observed_tool_output_cap(&ctx),
                    None
                );
            }
            let healthy = cap_executor(true, false);
            session.messages.clear();
            session.token_budget = Some(cap_budget(0));
            cap_fixture_round(&mut session, healthy.clone(), Default::default()).await;
            assert!(healthy
                .seen
                .lock()
                .unwrap()
                .iter()
                .all(|(_, cap)| *cap == Some(0)));
        }
    }
    #[tokio::test(start_paused = true)]
    async fn telemetry_cancelled_tool_dispatches_are_not_timeouts() {
        for parallel in [false, true] {
            let trace = bamboo_infrastructure::telemetry::test_support::TraceTest::default();
            let mut session = Session::new("cap-cancelled", "model");
            let executor = cap_executor(parallel, true);
            let mut run = Box::pin(trace.scope(cap_fixture_round(
                &mut session,
                executor.clone(),
                Default::default(),
            )));
            assert!(futures::poll!(run.as_mut()).is_pending());
            let expected = if parallel { 2 } else { 1 };
            assert_eq!(executor.seen.lock().unwrap().len(), expected);
            drop(run);
            let spans = trace.spans();
            assert_eq!(spans.len(), expected);
            for span in spans {
                for key in ["error.type", "bamboo.outcome"] {
                    assert!(span
                        .attributes
                        .iter()
                        .any(|kv| kv.key.as_str() == key && kv.value.to_string() == "cancelled"));
                }
            }
        }
    }
}
