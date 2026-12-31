use bamboo_agent_core::tools::result_handler::{
    handle_tool_result_with_clarification, ClarificationDelivery,
};
use bamboo_agent_core::tools::ToolHandlingOutcome;
use bamboo_agent_core::AgentEvent;

use super::super::{clarification, events, task, tool_error_collector};
use super::{goal, workspace, SuccessPathContext};

async fn refresh_workflow_tool_side_effects(ctx: &mut SuccessPathContext<'_>) {
    if !ctx.result.success {
        return;
    }
    if ctx.tool_call.function.name == "load_skill" {
        crate::runtime::runner::session_setup::legacy_instruction::refresh_load_side_effects(
            ctx.session,
            ctx.config,
            ctx.session_id,
            &ctx.tool_call.function.name,
            ctx.result.success,
        )
        .await;
        return;
    }
    let keys: &[&str] = match ctx.tool_call.function.name.as_str() {
        "workflow_run" => &[bamboo_skills::WORKFLOW_RUN_IDS_METADATA_KEY],
        _ => return,
    };
    let Some(persistence) = ctx.config.persistence.as_ref() else {
        return;
    };
    match persistence.load_runtime_session(ctx.session_id).await {
        Ok(Some(latest)) => {
            for key in keys {
                if let Some(value) = latest.metadata.get(*key) {
                    ctx.session
                        .metadata
                        .insert((*key).to_string(), value.clone());
                } else {
                    ctx.session.metadata.remove(*key);
                }
            }
        }
        Ok(None) => tracing::warn!(
            "[{}] load_skill completed but no repository session was available for activation refresh",
            ctx.session_id
        ),
        Err(error) => tracing::warn!(
            "[{}] load_skill activation refresh failed: {}",
            ctx.session_id,
            error
        ),
    }
}

pub(in crate::runtime::runner::tool_execution) async fn handle_successful_tool_result(
    mut ctx: SuccessPathContext<'_>,
) -> bool {
    let ticket_result =
        task::maybe_apply_ticket_task(ctx.tool_call, ctx.result, ctx.session, ctx.config).await;
    let result = ticket_result.as_ref().unwrap_or(ctx.result);

    // Server tools mutate a repository-owned Session clone. Pull only the
    // workflow activation namespace into the runner's live Session before the
    // next round and before any later runtime save can overwrite those changes.
    refresh_workflow_tool_side_effects(&mut ctx).await;
    if let Some(progress_result) = ctx.task_progress_result.result(result) {
        task::track_task_progress(
            ctx.task_context,
            ctx.event_tx,
            ctx.session,
            ctx.tool_call,
            progress_result,
            ctx.round,
        )
        .await;
    }

    let task_result = task::maybe_handle_taskwrite(
        ctx.tool_call,
        result,
        ctx.session,
        ctx.session_id,
        ctx.event_tx,
        ctx.config,
        ctx.task_context,
    )
    .await;
    let result = task_result.as_ref().unwrap_or(result);

    workspace::maybe_apply_workspace_update(ctx.session, ctx.tool_call, result, ctx.session_id);

    let delivery_rejection = (ctx.tool_call.function.name==bamboo_tools::tools::goal::UPDATE_GOAL_TOOL_NAME
        && result.success && ctx.config.active_goal().is_some()
        && bamboo_tools::tools::goal::parse_update_goal_status(&ctx.tool_call.function.arguments).is_ok_and(|v|v=="complete")
        && crate::session_app::delivery::delivery_open(ctx.session,ctx.config.bash_resume_hook.as_ref().and_then(|h|h.condition_host()).as_deref()).await).then(||bamboo_agent_core::ToolResult::text(
            false,"Delivery evidence is incomplete. Recheck the outstanding conditions or report the blocker.".to_string()));
    let result = delivery_rejection.as_ref().unwrap_or(result);
    goal::maybe_apply_goal_update(ctx.session, ctx.tool_call, result, ctx.config, ctx.round);

    if clarification::maybe_handle_user_question_tool(clarification::UserQuestionToolContext {
        defer_question: ctx.state.defer_question,
        tool_call: ctx.tool_call,
        permission_replay_origin: ctx.permission_replay_origin,
        result,
        session: ctx.session,
        event_tx: ctx.event_tx,
        metrics_collector: ctx.metrics_collector,
        session_id: ctx.session_id,
        round_id: ctx.round_id,
        config: ctx.config,
    })
    .await
    {
        ctx.state.mark_awaiting_clarification();
        return true;
    }

    events::send_event_with_poll_metrics(
        ctx.event_tx,
        ctx.metrics_collector,
        ctx.session_id,
        ctx.round_id,
        AgentEvent::ToolComplete {
            tool_call_id: ctx.tool_call.id.clone(),
            result: result.clone(),
        },
        ctx.empty_running_poll,
    )
    .await;

    if !result.success {
        ctx.state
            .mark_unsuccessful_tool(&ctx.tool_call.function.name);

        // Fire-and-forget: persist soft failure for offline analysis.
        tool_error_collector::append_tool_error(tool_error_collector::soft_failure_record(
            ctx.session_id,
            ctx.round,
            &ctx.tool_call.function.name,
            &ctx.tool_call.id,
            &ctx.tool_call.function.arguments,
            &result.result,
        ))
        .await;
    }

    tracing::debug!(
        "[{}] tool_complete: {}",
        ctx.session_id,
        serde_json::json!({
            "tool_name": ctx.tool_call.function.name,
            "tool_call_id": ctx.tool_call.id,
            "duration_ms": ctx.tool_duration.as_millis(),
            "success": result.success,
        })
    );

    if ctx.result_checkpointed {
        // The owner checkpointed this immutable pair before ToolComplete.
        return false;
    }

    let delivery = if ctx.state.awaiting_clarification {
        ClarificationDelivery::QuestionPending
    } else if ctx.state.defer_question {
        ClarificationDelivery::AfterBatch
    } else {
        ClarificationDelivery::Immediate(ctx.config.persistence.as_ref())
    };
    let outcome = handle_tool_result_with_clarification(
        result,
        ctx.tool_call,
        ctx.event_tx,
        ctx.session,
        ctx.tools.as_ref(),
        ctx.session_flags,
        // Legacy ad-hoc CompositionExecutor dispatch is intentionally disabled
        // in the agent runtime. Catalog-pinned workflow_run is the single
        // production orchestration authority (#578).
        None,
        delivery,
    )
    .await;

    match outcome {
        ToolHandlingOutcome::AwaitingClarification => {
            ctx.state.mark_awaiting_clarification();
            true
        }
        ToolHandlingOutcome::WaitingForChildren => {
            ctx.state.mark_waiting_for_children();
            // Do NOT break — remaining tool calls in this round may spawn
            // additional children. The pipeline will suspend the root agent
            // after ALL tool calls finish, once `waiting_for_children` is set.
            false
        }
        ToolHandlingOutcome::Continue => {
            ctx.config.ticket_worker_plan.is_some()
                && ctx
                    .session
                    .metadata
                    .contains_key(crate::ticket_worker_plan::TICKET_QUESTION_YIELD_KEY)
        }
    }
}
