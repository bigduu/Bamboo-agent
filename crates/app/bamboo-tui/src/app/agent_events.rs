//! Project a decoded event into the active session's run, tree and transcript.
use super::*;

enum RunEnd {
    Complete(TokenUsage),
    Cancelled(String),
    Error(String),
}

impl RunStatusState {
    fn budget_terminal_message(&self) -> Option<String> {
        (self.phase == RunPhase::BudgetExceeded).then(|| {
            let reason = self
                .terminal_reason
                .as_deref()
                .unwrap_or("configured limit reached");
            format!("budget exceeded: {reason}")
        })
    }
}

impl App {
    pub(super) fn active_session_tree(&mut self) -> Option<(&str, &mut SubagentTreeState)> {
        let id = self.chat.session_id.as_deref()?;
        self.subagent_tree
            .as_mut()
            .filter(|tree| tree.contains_session(id))
            .map(|tree| (id, tree))
    }

    fn report_plan_update(&mut self, message: String) {
        self.record_activity(ActivityKind::Plan, NoticeLevel::Info, &message);
        self.status_message = message;
    }

    pub(super) fn handle_sse_event(&mut self, event: AgentEvent) -> Result<()> {
        // The first stream event, including a non-task event, starts tracking
        // the session. Subsequent tokens need no task dispatch or id clone.
        if self.chat.task_progress.requested_session_id.is_none() {
            if let Some(id) = self.chat.session_id.as_deref() {
                self.chat.task_progress.begin_refresh(id);
            }
        }
        match event {
            AgentEvent::Token { content } => self.on_model_token(&content, false),
            AgentEvent::ExecutionStarted {
                run_id,
                session_id,
                started_at,
            } => self.on_execution_started(run_id, session_id, started_at),
            AgentEvent::RunnerProgress {
                session_id,
                round_count,
            } => self.on_runner_progress(&session_id, round_count),
            AgentEvent::ReasoningToken { content } => self.on_model_token(&content, true),
            AgentEvent::ToolStart {
                tool_call_id,
                tool_name,
                arguments,
            } => self.on_tool_start(tool_call_id, tool_name, arguments),
            AgentEvent::ToolComplete {
                tool_call_id,
                result,
            } => self.on_tool_end(tool_call_id, Ok(result)),
            AgentEvent::ToolError {
                tool_call_id,
                error,
            } => self.on_tool_end(tool_call_id, Err(error)),
            AgentEvent::ToolLifecycle {
                tool_call_id,
                tool_name,
                phase,
                elapsed_ms,
                is_mutating,
                auto_approved,
                summary,
                error,
            } => self.on_tool_lifecycle(
                RunToolStatus {
                    id: tool_call_id,
                    name: tool_name,
                    phase: ToolRunPhase::from_lifecycle(&phase, error.is_some()),
                    elapsed_ms,
                    is_mutating,
                    auto_approved,
                    summary,
                    error,
                },
                phase,
            ),
            AgentEvent::ToolApprovalRequested { tool_name, .. } => {
                self.on_tool_approval_requested(&tool_name)
            }
            AgentEvent::ChildApprovalRequested {
                child_session_id,
                request_id,
                tool_name,
                permission,
                resource,
            } => self.on_child_approval_requested(
                child_session_id,
                request_id,
                tool_name,
                permission,
                resource,
            ),
            AgentEvent::ChildApprovalChanged {
                parent_session_id,
                child_session_id,
                child_attempt,
                request_id,
                version,
                status,
                reason,
                tool_name,
                permission,
                resource,
                created_at,
                resolved_at: _,
            } => {
                if self.chat.session_id.as_deref() != Some(parent_session_id.as_str()) {
                    return Ok(());
                }
                self.invalidate_child_approval_snapshot();
                // Early `ChildApprovalChanged` producers emitted 0/0 because
                // the event did not yet carry the durable attempt/version
                // identity. Treat that shape exactly like the legacy
                // `ChildApprovalRequested` signal: it may make the request
                // visible, but it must never make an approval actionable or
                // retire a concrete generation. The snapshot below supplies
                // the authoritative identity.
                // Attempt zero is the first real child run. Version zero is
                // the compatibility sentinel: every durable registry record
                // starts at a positive version.
                let authoritative_identity = version > 0;
                if status == "pending" || authoritative_identity {
                    if let Some(tree) = self
                        .subagent_tree
                        .as_mut()
                        .filter(|tree| tree.contains_session(&parent_session_id))
                    {
                        tree.apply_child_approval_changed(
                            &parent_session_id,
                            &child_session_id,
                            &status,
                            authoritative_identity,
                        );
                    }
                }
                if status == "pending" {
                    self.chat
                        .run_status
                        .wait_for(RunPhase::WaitingForPermission);
                    self.record_activity(
                        ActivityKind::Permission,
                        NoticeLevel::Warn,
                        format!("Child {child_session_id} approval pending"),
                    );
                    self.upsert_child_approval(QueuedChildApproval {
                        record: ChildApprovalRecord {
                            parent_session_id: parent_session_id.clone(),
                            child_session_id,
                            child_attempt,
                            request_id,
                            tool_name,
                            permission,
                            resource,
                            created_at: created_at.clone(),
                            updated_at: created_at,
                            version,
                            state: ChildApprovalState::Pending,
                            approved: None,
                            reason,
                        },
                        authoritative: authoritative_identity,
                    });
                } else if authoritative_identity {
                    self.resolve_child_approval(
                        child_approvals::ChildApprovalKey {
                            parent: &parent_session_id,
                            child: &child_session_id,
                            request: &request_id,
                            attempt: child_attempt,
                        },
                        version,
                        &status,
                        reason,
                    );
                }
                self.chat.note_update();
                self.refresh_child_approvals(parent_session_id);
            }
            AgentEvent::NeedClarification {
                question,
                options,
                tool_call_id,
                tool_name,
                allow_custom,
                source,
            } => self.on_need_clarification(
                question,
                options,
                tool_call_id,
                tool_name,
                allow_custom,
                source,
            ),
            AgentEvent::Complete { usage } => self.on_run_end(RunEnd::Complete(usage)),
            AgentEvent::Cancelled { message } => self.on_run_end(RunEnd::Cancelled(
                message.unwrap_or_else(|| "Cancelled".to_string()),
            )),
            AgentEvent::Error { message } => self.on_run_end(RunEnd::Error(message)),
            AgentEvent::BudgetExceeded {
                kind,
                limit,
                actual,
            } => self.on_budget_exceeded(kind, limit, actual),
            AgentEvent::ToolToken {
                tool_call_id,
                content,
            } => self.on_tool_token(tool_call_id, content),
            AgentEvent::ContextCompressionStatus { phase, status } => {
                self.on_compression_status(phase, status)
            }
            AgentEvent::PlanModeEntered {
                reason,
                pre_permission_mode,
                entered_at,
                status,
                plan_file_path,
                ..
            } => {
                let message = match &reason {
                    Some(reason) => format!("Plan mode active: {reason}"),
                    None => "Plan mode active".to_string(),
                };
                self.chat.run_status.enter_plan(
                    reason,
                    plan_file_path,
                    status,
                    entered_at,
                    pre_permission_mode,
                );
                self.record_activity(ActivityKind::Plan, NoticeLevel::Info, "Plan mode entered");
                self.chat.plan_mode = true;
                self.status_message = message;
            }
            AgentEvent::PlanModeExited { approved, plan, .. } => {
                self.chat.run_status.exit_plan(approved, plan);
                self.chat.plan_mode = false;
                self.report_plan_update(if approved {
                    "Plan mode exited (approved)".to_string()
                } else {
                    "Plan mode exited".to_string()
                });
            }
            AgentEvent::PlanFileUpdated {
                file_path,
                content_summary,
                status,
                ..
            } => {
                let message = format!("Plan updated: {file_path}");
                self.chat
                    .run_status
                    .update_plan_file(file_path, content_summary, status);
                self.report_plan_update(message);
            }
            AgentEvent::SubAgentEvent {
                child_session_id,
                event,
            } => {
                let identity_matches = match event.as_ref() {
                    AgentEvent::ExecutionStarted { session_id, .. }
                    | AgentEvent::RunnerProgress { session_id, .. } => {
                        session_id == &child_session_id
                    }
                    _ => true,
                };
                if !identity_matches {
                    return Ok(());
                }
                if let Some((parent, tree)) = self.active_session_tree() {
                    tree.apply_started(parent, &child_session_id, None, false);
                    tree.apply_forwarded_event(&child_session_id, &event);
                }
                self.apply_task_event(*event, Some(&child_session_id));
            }
            task @ (AgentEvent::TaskListUpdated { .. }
            | AgentEvent::TaskListItemProgress { .. }
            | AgentEvent::TaskListCompleted { .. }
            | AgentEvent::TaskEvaluationStarted { .. }
            | AgentEvent::TaskEvaluationCompleted { .. }
            | AgentEvent::TaskEvaluationCancelled { .. }) => self.apply_task_event(task, None),
            AgentEvent::SubAgentStarted {
                child_session_id,
                title,
            } => self.on_subagent_started(child_session_id, title),
            AgentEvent::SubAgentHeartbeat { child_session_id } => {
                if let Some((_, tree)) = self.active_session_tree() {
                    tree.apply_heartbeat(&child_session_id);
                }
                self.chat.run_status.subagent_heartbeat(child_session_id);
            }
            AgentEvent::SubAgentCompleted {
                child_session_id,
                status,
                error,
            } => self.on_subagent_completed(child_session_id, status, error),
        }
        Ok(())
    }

    /// A forwarded delta can refer to a shared task list only when its
    /// session id matches the child named by the envelope. Full lists carry
    /// their own owner and use the stricter list replacement rules.
    fn apply_task_event(&mut self, event: AgentEvent, envelope: Option<&str>) {
        let Some(active) = self.chat.session_id.as_deref() else {
            return;
        };
        let shared = envelope.is_some();
        let from_source = |id: &str| envelope.is_none_or(|source| source == id);
        let progress = &mut self.chat.task_progress;
        let result = match event {
            AgentEvent::TaskListUpdated { task_list, version } => {
                progress.apply_list(envelope.unwrap_or(active), task_list, version)
            }
            AgentEvent::TaskListItemProgress {
                session_id,
                item_id,
                status,
                version,
                item,
                ..
            } if from_source(&session_id) => {
                progress.apply_item(&session_id, item_id, status, version, item, shared)
            }
            AgentEvent::TaskListCompleted {
                session_id,
                total_rounds,
                total_tool_calls,
                version,
                ..
            } if from_source(&session_id) => progress.apply_completed(
                &session_id,
                version,
                total_rounds,
                total_tool_calls,
                shared,
            ),
            AgentEvent::TaskEvaluationStarted {
                session_id,
                items_count,
                generation,
            } if from_source(&session_id) => {
                progress.evaluation_started(&session_id, items_count, generation, shared)
            }
            AgentEvent::TaskEvaluationCompleted {
                session_id,
                updates_count,
                reasoning,
                generation,
            } if from_source(&session_id) => progress.evaluation_finished(
                &session_id,
                format!("evaluation applied {updates_count} updates · {reasoning}"),
                generation,
                shared,
            ),
            AgentEvent::TaskEvaluationCancelled {
                session_id,
                reason,
                generation,
            } if from_source(&session_id) => progress.evaluation_finished(
                &session_id,
                format!("evaluation cancelled · {reason}"),
                generation,
                shared,
            ),
            _ => return,
        };
        if matches!(result, crate::task_plan::ApplyResult::Applied) {
            self.chat.note_update();
        }
    }

    fn on_runner_progress(&mut self, session_id: &str, round_count: u32) {
        if self.chat.session_id.as_deref() != Some(session_id) {
            return;
        }
        if self.chat.last_runner_round_count != Some(round_count) {
            self.chat.live_tool_names.clear();
            self.chat.unclassified_tool_tokens.clear();
            self.chat.replay_tool_ids.clear();
        }
        self.chat.last_runner_round_count = Some(round_count);
        if let Some((_, tree)) = self.active_session_tree() {
            tree.apply_runner_progress(session_id, round_count);
        }
    }

    fn on_tool_approval_requested(&mut self, tool_name: &str) {
        if self.chat.run_status.phase.is_terminal() {
            return;
        }
        let display_tool_name = tool_name_for_display(tool_name);
        self.chat
            .run_status
            .wait_for(RunPhase::WaitingForPermission);
        self.record_activity(
            ActivityKind::Permission,
            NoticeLevel::Warn,
            format!("Permission required for {display_tool_name}"),
        );
        if let Some(session_id) = self.chat.session_id.clone() {
            if let Some(tree) = self
                .subagent_tree
                .as_mut()
                .filter(|tree| tree.contains_session(&session_id))
            {
                tree.mark_waiting_permission(
                    &session_id,
                    format!("permission for {display_tool_name}"),
                );
            }
            self.status_message = "Synchronizing typed permission request...".to_string();
            self.reconcile_pending_question_after_stream_connect(session_id);
        }
    }

    fn on_budget_exceeded(&mut self, kind: String, limit: u64, actual: u64) {
        if !self
            .chat
            .run_status
            .exceed_budget(kind.clone(), limit, actual)
        {
            return;
        }
        self.record_activity(
            ActivityKind::Budget,
            NoticeLevel::Warn,
            format!("Budget exceeded: {kind} {actual}/{limit}"),
        );
        // Precedes the run's normal `Complete`/`Cancelled` terminal
        // event (see bamboo_agent_core::AgentEvent::BudgetExceeded) —
        // just surface why the run is about to stop; the terminal
        // event still finalizes streaming.
        self.notify(
            NoticeLevel::Warn,
            format!("Run budget exceeded ({kind}: {actual}/{limit}) — stopping."),
        );
    }

    fn on_compression_status(&mut self, phase: String, status: String) {
        let normalized = status.to_ascii_lowercase();
        let level = if normalized.contains("fail") || normalized.contains("error") {
            NoticeLevel::Error
        } else {
            NoticeLevel::Info
        };
        let detail = format!("{status} ({phase})");
        self.chat.run_status.set_compression(phase, status);
        self.record_activity(
            ActivityKind::Compression,
            level,
            format!("Compression {detail}"),
        );
        self.status_message = format!("Compression: {detail}");
    }

    /// Complete can be a pause on older servers. Preserve that check after
    /// updating the tree and before making the parent run terminal.
    fn on_run_end(&mut self, end: RunEnd) {
        if self.chat.run_status.phase.is_terminal() && !self.chat.streaming {
            return;
        }
        if let Some((id, tree)) = self.active_session_tree() {
            match &end {
                RunEnd::Complete(_) => tree.apply_completed(id, "completed", None),
                RunEnd::Cancelled(message) => {
                    tree.apply_completed(id, "cancelled", Some(message.clone()))
                }
                RunEnd::Error(message) => tree.apply_completed(id, "error", Some(message.clone())),
            }
        }
        let (phase, message) = match end {
            RunEnd::Complete(usage) => return self.handle_complete(usage),
            RunEnd::Cancelled(message) => (RunPhase::Cancelled, message),
            RunEnd::Error(message) => (RunPhase::Failed, message),
        };
        self.chat.run_status.finish(phase, message.clone());
        let budget = self.chat.run_status.budget_terminal_message();
        let failed = phase == RunPhase::Failed;
        let level = if failed {
            NoticeLevel::Error
        } else if budget.is_some() {
            NoticeLevel::Warn
        } else {
            NoticeLevel::Info
        };
        let notification = failed.then(|| format!("Error: {message}"));
        let terminal = budget.unwrap_or_else(|| {
            if failed {
                format!("error: {message}")
            } else {
                message
            }
        });
        self.record_activity(
            ActivityKind::Run,
            level,
            format!("Run terminal: {terminal}"),
        );
        if let Some(error) = notification {
            self.notify(NoticeLevel::Error, error);
        } else {
            self.status_message.clone_from(&terminal);
        }
        self.finish_parent_terminal(terminal);
    }

    pub(super) fn handle_complete(&mut self, usage: TokenUsage) {
        let answer_in_flight = self
            .pending_question
            .as_ref()
            .is_some_and(|question| question.submitting);
        if (self.pending_question.is_some() || self.dismissed_question.is_some())
            && !self.pending_answer_run_started
            && !answer_in_flight
        {
            // Legacy servers may still expose the Complete emitted by the
            // activation that suspended at NeedClarification. That boundary is
            // not terminal user work: preserve the exact modal/draft and keep
            // the session input-blocked.
            self.chat.current_terminal_status = Some("paused — waiting for answer".to_string());
            self.chat.note_update();
            self.flush_streaming_output();
            self.chat.token_usage = Some(usage);
            self.chat.streaming = true;
            self.chat.run_status.wait_for(RunPhase::WaitingForInput);
            self.record_activity(
                ActivityKind::Input,
                NoticeLevel::Warn,
                "Run paused while waiting for input",
            );
            self.status_message = "Paused — waiting for your answer".to_string();
            if let Some(session_id) = self.chat.session_id.clone() {
                self.attach_stream(session_id);
            }
            return;
        }
        self.chat.token_usage = Some(usage);
        self.chat
            .run_status
            .finish(RunPhase::Completed, "completed");
        if let Some(status) = self.chat.run_status.budget_terminal_message() {
            self.record_activity(
                ActivityKind::Run,
                NoticeLevel::Warn,
                "Run stopped at its budget limit",
            );
            self.finish_parent_terminal(status);
        } else {
            self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run completed");
            self.finish_parent_terminal("completed".to_string());
        }
    }
}
