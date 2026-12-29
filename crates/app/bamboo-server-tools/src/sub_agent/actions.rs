use super::*;
use bamboo_domain::Session;

impl SubAgentTool {
    pub(super) async fn inspect(
        &self,
        request: &InspectRequest,
        ctx: &ToolCtx,
        compact: bool,
        parent_session_id: &str,
        report_args: Option<serde_json::Value>,
        has_result_selectors: bool,
    ) -> Result<ToolOutcome, ToolError> {
        let InspectRequest {
            child_session_id,
            view,
            cursor,
            message_id,
            limit,
            max_bytes,
            expected_child_created_at,
            expected_assignment_sha256,
        } = request;
        let reject_read = |error| match error {
            ChildSessionError::NotFound(_)
            | ChildSessionError::NotRootSession(_)
            | ChildSessionError::NotChildSession(_)
            | ChildSessionError::NotChildOfParent { .. }
                if compact =>
            {
                ToolError::Execution(facade::INSPECTION_ACCESS_ERROR.into())
            }
            other => tool_error_from_child_session(other),
        };
        if let Some(arguments) = report_args.as_ref() {
            let view = view.as_deref().expect("report view");
            let value = child_session::inspect_child_report_action(
                self.sessions.as_ref(),
                parent_session_id,
                child_session_id,
                view,
                arguments,
            )
            .await
            .map_err(reject_read)?;
            return bounded_child_result(view, value).map(ToolOutcome::Completed);
        }
        if has_result_selectors
            || expected_child_created_at.is_some()
            || expected_assignment_sha256.is_some()
        {
            return Err(ToolError::InvalidArguments(
                "result selectors require view=typed_result".into(),
            ));
        }
        let result = match view.as_deref().unwrap_or("overview") {
            "overview" => {
                if cursor.is_some()
                    || message_id.is_some()
                    || limit.is_some()
                    || max_bytes.is_some()
                {
                    return Err(ToolError::InvalidArguments(
                        "overview does not accept cursor, message_id, limit, or max_bytes"
                            .to_string(),
                    ));
                }
                child_session::get_child_action(
                    self.sessions.as_ref(),
                    parent_session_id,
                    child_session_id.clone(),
                )
                .await
            }
            "messages"
                if compact && message_id.is_none() && max_bytes.is_none() && limit.is_none() =>
            {
                let cap =
                    bamboo_agent_core::tools::observed_tool_output_cap(ctx).filter(|cap| *cap > 0);
                let counter = bamboo_compression::TiktokenTokenCounter::default();
                child_session::inspect_child_message_page(
                    self.sessions.as_ref(),
                    parent_session_id,
                    child_session_id,
                    cursor.as_deref(),
                    |page| facade::message_page_fits(page, cap, &counter),
                )
                .await
            }
            view => {
                child_session::inspect_child_action(
                    self.sessions.as_ref(),
                    parent_session_id,
                    child_session_id,
                    view,
                    cursor.as_deref(),
                    message_id.as_deref(),
                    *limit,
                    *max_bytes,
                )
                .await
            }
        }
        .map_err(reject_read)?;
        tool_result(result).map(ToolOutcome::Completed)
    }

    pub(super) async fn wait(
        &self,
        parent: &Session,
        parent_session_id: &str,
        ctx: &ToolCtx,
        compact: bool,
        child_session_ids: Option<Vec<String>>,
        wait_for: Option<ChildWaitPolicy>,
    ) -> Result<ToolResult, ToolError> {
        for id in child_session_ids.iter().flatten() {
            // Legacy waits keep unknown children until their index catches
            // up. An owned command must never enter that watchdog.
            if bamboo_tools::tools::exec_command::exec_wait_target(&parent.id, id)
                .await
                .is_some()
            {
                return Err(ToolError::InvalidArguments(facade::WAIT_TARGET_HINT.into()));
            }
            if compact {
                self.sessions
                    .load_child_for_parent(&parent.id, id)
                    .await
                    .map_err(facade::wait_target_rejection)?;
            }
        }
        let policy = wait_for.unwrap_or(ChildWaitPolicy::All);
        let broad_wait = compact && child_session_ids.is_none() && policy == ChildWaitPolicy::All;
        let named_target = child_session_ids
            .as_ref()
            .and_then(|ids| ids.first())
            .cloned();
        // Default to every currently-active child; honor an explicit
        // subset when provided. Explicit ids the index POSITIVELY
        // reports terminal are dropped (issue #546): a terminal child
        // fires no further completion, so a wait registered over it
        // previously suspended the parent forever. Unknown ids are
        // KEPT (an index-less backend or a not-yet-indexed child must
        // not be mistaken for finished); if such an id turns out to be
        // bogus, the child-wait watchdog rescues the parent at runtime.
        let (targets, dropped): (Vec<String>, Vec<(String, String)>) = match child_session_ids {
            Some(ids) if !ids.is_empty() => {
                let terminal = self.sessions.terminal_child_ids(&parent.id, &ids).await;
                partition_wait_targets(ids, &terminal)
            }
            _ => (self.sessions.active_child_ids(&parent.id).await, Vec::new()),
        };
        let dropped_ids: Vec<String> = dropped.iter().map(|(id, _)| id.clone()).collect();

        // Policy short-circuit (issue #546): if the already-terminal
        // ids satisfy the policy on their own (`any` — any terminal;
        // `first_error` — any error-like terminal), suspending on the
        // remainder would sleep past an answer the model already has.
        if wait_already_satisfied_by_dropped(policy, &dropped) {
            return tool_result(json!({
                "status": "already_satisfied",
                "parent_session_id": parent_session_id,
                "satisfied_by": dropped
                    .iter()
                    .map(|(id, status)| json!({ "child_session_id": id, "status": status }))
                    .collect::<Vec<_>>(),
                "still_active_child_ids": targets,
                "wait_for": policy.as_str(),
                "note": "The wait policy is already satisfied by finished child \
                         session(s) — the parent was NOT suspended. Use SubAgent.get \
                         with view=result to read their answers; call wait again (without those ids) \
                         if you still need the remaining children.",
            }));
        }

        if targets.is_empty() {
            // Nothing left to wait on — never register an empty wait
            // (that would suspend the parent with no child able to
            // resume it). Any explicitly named children are already
            // terminal: tell the model to read their results instead
            // of suspending.
            let note = if dropped_ids.is_empty() {
                "No active child sessions to wait for; the parent continues running.".to_string()
            } else {
                format!(
                    "The requested child session(s) [{}] are already finished; nothing \
             to wait for. Use SubAgent.get with view=result to read their answers.",
                    dropped_ids.join(", ")
                )
            };
            let mut payload = json!({
                "status": "no_active_children",
                "parent_session_id": parent_session_id,
                "already_terminal_child_ids": dropped_ids,
                "note": note,
            });
            if compact {
                facade::observe_terminal_wait(
                    self.sessions.as_ref(),
                    parent,
                    ctx,
                    named_target.as_deref(),
                    &mut payload,
                )
                .await;
            }
            return tool_result(payload);
        }

        if broad_wait {
            if let Some(work) =
                bamboo_engine::session_app::child_completion_coordinator::parent_work_before_wait(
                    self.sessions.as_ref(),
                    parent,
                    &targets,
                )
                .await
            {
                if bamboo_agent_core::tools::context::claim_parent_work_offer(&parent.id) {
                    return tool_result(work);
                }
            }
        }

        let count = self
            .sessions
            .register_parent_wait_for_children_tagged(
                &parent.id,
                &targets,
                policy,
                ctx.tool_call_id.as_ref(),
            )
            .await
            .map_err(tool_error_from_child_session)?;

        if count == 0 {
            let mut payload = json!({
                "status": "already_satisfied",
                "parent_session_id": parent_session_id,
                "wait_for": policy.as_str(),
                "note": "The requested wait is already satisfied by finished child sessions. Use SubAgent.get with view=result to read their answers.",
            });
            if compact {
                facade::observe_terminal_wait(
                    self.sessions.as_ref(),
                    parent,
                    ctx,
                    named_target.as_deref(),
                    &mut payload,
                )
                .await;
            }
            return tool_result(payload);
        }

        waiting_for_children_tool_result(json!({
            "status": "waiting",
            "parent_session_id": parent_session_id,
            "child_session_ids": targets,
            "already_terminal_child_ids": dropped_ids,
            "wait_for": policy.as_str(),
            "waiting_on": count,
            "note": "Each completed child wakes the parent to process its result. Unfinished children remain tracked until the wait release policy is satisfied.",
        }))
    }

    pub(super) async fn run(
        &self,
        parent: &Session,
        child_session_id: String,
        reset_to_last_user: Option<bool>,
        ctx: &ToolCtx,
        launch_gate: Option<&LaunchGate>,
    ) -> Result<ToolResult, ToolError> {
        let result = child_session::run_child_action(
            self.sessions.as_ref(),
            parent,
            child_session_id.clone(),
            reset_to_last_user,
        )
        .await
        .map_err(tool_error_from_child_session)?;
        if result.get("status").and_then(|status| status.as_str()) == Some("queued") {
            enqueue_child(
                self.sessions.as_ref(),
                parent,
                &child_session_id,
                Some(ctx.tool_call_id.as_ref()),
                launch_gate,
            )
            .await?;
        } else {
            // No launch is being performed, but preserve the existing
            // synchronous behavior for an already-running child. The
            // runner can finish between the running check and this
            // registration, so recheck durable terminality afterwards.
            let parent_before = self
                .sessions
                .load_parent_session(&parent.id)
                .await
                .map_err(tool_error_from_child_session)?;

            let had_wait = tracks_child(&parent_before, &child_session_id);
            if launch_gate.as_ref().is_some_and(|gate| gate.is_cancelled()) {
                return Err(tool_error_from_child_session(cancelled_launch_error()));
            }
            if !had_wait {
                self.sessions
                    .register_parent_wait_for_child(
                        &parent.id,
                        &child_session_id,
                        Some(ctx.tool_call_id.as_ref()),
                    )
                    .await
                    .map_err(tool_error_from_child_session)?;
            }
            if launch_gate.as_ref().is_some_and(|gate| gate.is_cancelled()) {
                if !had_wait {
                    self.sessions
                        .rollback_parent_wait_for_child(&parent.id, &child_session_id)
                        .await
                        .map_err(tool_error_from_child_session)?;
                }
                return Err(tool_error_from_child_session(cancelled_launch_error()));
            }
            let terminal = self
                .sessions
                .terminal_child_ids(&parent.id, std::slice::from_ref(&child_session_id))
                .await;
            let terminal_status = terminal
                .into_iter()
                .find(|(id, _)| id == &child_session_id)
                .map(|(_, status)| status);
            let terminal_status = match terminal_status {
                Some(status) => Some(status),
                None => self
                    .sessions
                    .load_child_for_parent(&parent.id, &child_session_id)
                    .await
                    .ok()
                    .and_then(|child| child.last_run_status())
                    .filter(|status| {
                        matches!(
                            status.as_str(),
                            "completed" | "error" | "timeout" | "cancelled" | "skipped"
                        )
                    }),
            };
            if let Some(status) = terminal_status {
                // Reuse an earlier call's durable wait without taking
                // ownership of it. Only undo a wait this call added.
                if !had_wait {
                    self.sessions
                        .rollback_parent_wait_for_child(&parent.id, &child_session_id)
                        .await
                        .map_err(tool_error_from_child_session)?;
                }
                return tool_result(json!({
                    "child_session_id": child_session_id,
                    "status": "already_terminal",
                    "last_run_status": status,
                    "note": "The child finished while its existing run was being inspected; read its result instead of waiting for another completion.",
                }));
            }
        }
        waiting_for_children_tool_result(result)
    }
}
