use tokio::sync::mpsc;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::{ToolCall, ToolResult};
use bamboo_agent_core::{AgentEvent, Session};
use bamboo_domain::TaskList;
use bamboo_tools::TaskTool;

pub(in crate::runtime::runner) async fn maybe_handle_taskwrite(
    tool_call: &ToolCall,
    result: &ToolResult,
    session: &mut Session,
    session_id: &str,
    event_tx: &mpsc::Sender<AgentEvent>,
    config: &AgentLoopConfig,
    task_context: &mut Option<TaskLoopContext>,
) -> Option<ToolResult> {
    if tool_call.function.name != "Task" || !result.success {
        return None;
    }

    if session
        .metadata
        .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
    {
        // TicketService already committed the exact private LocalPlan. Publish
        // that snapshot without starting ordinary tool-count status tracking.
        *task_context = None;
        if let Some(task_list) = session.task_list.clone() {
            let _ = event_tx
                .send(AgentEvent::TaskListUpdated {
                    task_list,
                    version: session
                        .task_list_version_meta()
                        .and_then(|v| v.parse().ok()),
                })
                .await;
        }
        return None;
    }

    let args = serde_json::from_str::<serde_json::Value>(&tool_call.function.arguments).ok()?;
    let revision = args["replan"].is_object();
    if revision {
        let current = session
            .task_list_version_meta()
            .as_deref()
            .unwrap_or("0")
            .parse::<u64>();
        if !current.is_ok_and(|v| Some(v) == args["replan"]["expected_version"].as_u64()) {
            return Some(ToolResult::text(
                false,
                "Stale Task revision. Reload the current plan and expected_version.".to_string(),
            ));
        }
    }
    let status_update = args["updates"].is_array() || revision;
    let existing_task_list = session.task_list.as_ref();
    // Use the same plan projection that normal finalization persists. Its
    // local tracker may be ahead of the durable plan the write compares.
    let tracked_plan = existing_task_list
        .filter(|_| status_update)
        .and_then(|plan| {
            task_context
                .as_ref()
                .filter(|context| {
                    context.matches_task_plan(session)
                        && context.session_id == plan.session_id
                        && context.created_at == plan.created_at
                        && context.items.len() == plan.items.len()
                        && context
                            .items
                            .iter()
                            .zip(&plan.items)
                            .all(|(a, b)| a.id == b.id)
                })
                .map(|context| context.to_task_list_with_title(&plan.title))
        });
    let is_plan_mode = session
        .agent_runtime_state
        .as_ref()
        .and_then(|s| s.plan_mode.as_ref())
        .is_some();
    let default_phase = is_plan_mode.then_some(bamboo_domain::TaskPhase::Planning);

    let candidate = TaskTool::task_list_with_feedback(
        &args,
        &session.id,
        tracked_plan.as_ref().or(existing_task_list),
        default_phase,
    )
    .map(|(mut list, feedback)| {
        // A persisted Child may still carry a copy of its former shared plan.
        // Keep its items and publish the next revision under the Child's ID.
        list.session_id.clone_from(&session.id);
        (list, feedback)
    });
    let (mut task_list, feedback) = match candidate {
        Ok(pair) => pair,
        Err(error) => return Some(ToolResult::text(false, error.to_string())),
    };
    use crate::runtime::runner::goal_dispatch;
    use bamboo_orchestration::managed_session::goal;
    if !goal_dispatch::validate(session, &args, &task_list, tool_call) {
        return Some(ToolResult::text(false, goal_dispatch::INVALID_PLAN));
    }
    let reopened = match (
        args["updates"].as_array(),
        tracked_plan.as_ref().or(existing_task_list),
    ) {
        (Some(updates), Some(before)) if !revision && goal::active(session) => {
            goal::invalidate(before, &mut task_list, updates)
        }
        _ => Vec::new(),
    };
    if let Err(error) = crate::runtime::runner::task_lifecycle::validate_task_progress(&task_list) {
        return Some(ToolResult::text(false, error));
    }
    if status_update {
        if !revision {
            if let Err(error) =
                goal_dispatch::validate_review(session, config, tool_call, &task_list).await
            {
                return Some(ToolResult::text(false, error));
            }
        }
        let outcome = apply_status_updates(
            config,
            session,
            task_list,
            event_tx,
            task_context,
            tracked_plan.is_some(),
        )
        .await;
        let mut resolved = result.clone();
        resolved.success = outcome.is_ok();
        resolved.result = match outcome {
            Ok(total) if revision => format!(
                "Replanned {total} steps. Current version {}.",
                session.task_list_version_meta().unwrap_or_default()
            ),
            Ok(_) if !reopened.is_empty() => format!(
                "Task updates saved. Recheck invalidated dependents before accepting them. {}",
                serde_json::json!(reopened)
            ),
            Ok(total) => goal_dispatch::status_receipt(session, tool_call, total),
            Err(message) => message,
        };
        return Some(resolved);
    }
    if session
        .metadata
        .contains_key(bamboo_orchestration::delivery_targets::KEY)
    {
        return Some(ToolResult::text(false,"This plan owns delivery requirements. Use updates or a versioned replan to preserve them."));
    }

    // A rejected replacement must never become the plan checkpointed at
    // finalization. Keep only the fields staged by this write.
    let previous_plan = session.task_list.take();
    let previous_version = session.task_list_version_meta();
    let previous_updated_at = session.updated_at;
    session.set_task_list(task_list.clone());
    let next_version = task_context
        .as_ref()
        .map(|ctx| ctx.version.saturating_add(1))
        .or_else(|| {
            previous_version
                .as_ref()?
                .parse::<u64>()
                .ok()
                .map(|v| v.saturating_add(1))
        })
        .unwrap_or(1);
    session.set_task_list_version_meta(next_version.to_string());
    tracing::info!(
        "[{}] Task updated its list '{}' with {} items",
        session_id,
        task_list.title,
        task_list.items.len()
    );

    if let Some(persistence) = &config.persistence {
        if let Err(error) = persistence.save_task_plan(session).await {
            tracing::warn!(%session_id, %error, "failed to save Task control plane");
            session.replace_task_control_plane(previous_plan, previous_version);
            session.updated_at = previous_updated_at;
            return Some(ToolResult::text(
                false,
                "Task replacement could not be saved. Reload the plan and retry.",
            ));
        }
    }
    if let Some(mut task_list) = session.task_list.clone() {
        task_list.session_id.clone_from(&session.id);
        // A local save may adopt a newer evaluation. Publish its revision.
        let version = session
            .task_list_version_meta()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(next_version);
        let _ = event_tx
            .send(AgentEvent::TaskListUpdated {
                task_list,
                version: Some(version),
            })
            .await;
        reinitialize_task_context(task_context, session, session_id, true);
    } else {
        reinitialize_task_context(task_context, session, session_id, false);
    }
    // A saved list may have generated or reused IDs. Return its actual references.
    let plan = session.task_list.as_ref()?;
    let receipt = goal_dispatch::creation_receipt(
        tool_call,
        plan,
        feedback.receipt(plan),
        args.get("dispatch").is_some() && config.persistence.is_some(),
    )?;
    let mut resolved = result.clone();
    resolved.result = format!("{}\n{receipt}", resolved.result);
    Some(resolved)
}

pub(in crate::runtime::runner) async fn apply_status_updates(
    config: &AgentLoopConfig,
    session: &mut Session,
    task_list: TaskList,
    event_tx: &mpsc::Sender<AgentEvent>,
    task_context: &mut Option<TaskLoopContext>,
    had_live_plan: bool,
) -> Result<usize, String> {
    let current_version = session
        .task_list_version_meta()
        .as_deref()
        .unwrap_or("0")
        .parse::<u64>()
        .map_err(|_| "The Task list revision is invalid")?;
    // Live item progress shares this version space with full Task snapshots.
    let minimum_version = current_version
        .max(task_context.as_ref().map_or(0, |context| context.version))
        .checked_add(1)
        .ok_or("The Task list revision cannot advance")?;
    let version = if let Some(persistence) = &config.persistence {
        let committed = persistence
            .commit_task_status_updates(session, &task_list, minimum_version)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(session_id = %session.id, %error, "Task status update could not commit");
                None
            });
        let Some(version) = committed else {
            // Only read back after a rejected write. Keep the executing snapshot
            // unchanged so a retry has to re-evaluate the current plan.
            let latest = persistence
                .load_runtime_control_plane(&session.id)
                .await
                .ok()
                .flatten();
            return Err(task_status_conflict(session, latest.as_ref()));
        };
        version
    } else {
        minimum_version
    };

    let total = task_list.items.len();
    session.set_task_list(task_list.clone());
    session.set_task_list_version_meta(version.to_string());
    let mut rebuilt = TaskLoopContext::from_session(session);
    if let (Some(current), Some(live)) = (
        rebuilt.as_mut(),
        task_context.take().filter(|_| had_live_plan),
    ) {
        current.current_round = live.current_round;
        current.max_rounds = live.max_rounds;
        current.task_list_dirty = live.task_list_dirty;
        for (item, old) in current.items.iter_mut().zip(live.items) {
            if item.id == old.id && item.status == old.status {
                item.tool_calls = old.tool_calls;
            }
        }
        if let Some(active) = live.active_item_id.filter(|id| {
            current.items.iter().any(|item| {
                item.id == *id && item.status == bamboo_domain::TaskItemStatus::InProgress
            })
        }) {
            current.active_item_id = Some(active);
        }
    }
    *task_context = rebuilt;
    let _ = event_tx
        .send(AgentEvent::TaskListUpdated {
            task_list,
            version: Some(version),
        })
        .await;
    Ok(total)
}

fn reinitialize_task_context(
    task_context: &mut Option<TaskLoopContext>,
    session: &Session,
    session_id: &str,
    mark_dirty: bool,
) {
    // IMPORTANT: Re-initialize TaskLoopContext from session.
    *task_context = TaskLoopContext::from_session(session);
    if mark_dirty {
        if let Some(ctx) = task_context.as_mut() {
            // Mark the list dirty so the end-of-turn gate spawns exactly one
            // evaluation for this Task-tool write. This is the only place the flag is
            // set; it is cleared when the evaluation is spawned.
            ctx.task_list_dirty = true;
            tracing::debug!("[{}] TaskLoopContext re-initialized after Task", session_id);
        }
    }
}

fn task_status_conflict(attempt: &Session, latest: Option<&Session>) -> String {
    let version = latest
        .filter(|current| current.id == attempt.id && current.task_list.is_some())
        .and_then(Session::task_list_version_meta)
        .and_then(|value| value.parse::<u64>().ok());
    match version {
        Some(version) => format!(
            "Task list changed or is unavailable. Current task_list_version={version}. \
             Reload the current plan and retry once only if the update still applies."
        ),
        None => {
            "Task list changed or is unavailable. Reload the current plan before retrying.".into()
        }
    }
}
