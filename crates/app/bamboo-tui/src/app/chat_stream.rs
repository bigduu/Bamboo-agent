use super::*;

impl App {
    pub(super) fn on_model_token(&mut self, content: &str, reasoning: bool) {
        if self.chat.run_status.phase.is_terminal() {
            return;
        }
        self.chat.run_status.mark_running();
        self.begin_next_model_round_after_tools();
        let turn_id = self.chat.ensure_current_turn_id();
        if reasoning {
            let id = format!("{turn_id}:reasoning");
            self.chat.register_block(id);
            self.chat.current_reasoning.push_str(content);
        } else {
            self.chat.current_response.push_str(content);
        }
        self.chat.note_update();
    }

    pub(super) fn on_execution_started(
        &mut self,
        run_id: String,
        session_id: String,
        started_at: String,
    ) {
        let prior_generation = self.chat.run_status.generation;
        if !self
            .chat
            .run_status
            .begin_server(run_id.clone(), started_at)
        {
            return;
        }
        if self.chat.run_status.generation != prior_generation {
            self.chat.live_tool_names.clear();
            self.chat.unclassified_tool_tokens.clear();
            self.chat.last_runner_round_count = None;
        }
        self.record_activity(
            ActivityKind::Run,
            NoticeLevel::Info,
            format!("Run {run_id} started"),
        );
        // ExecutionStarted is not part of the critical replay cache.
        // Seeing it therefore begins a successor parent generation and
        // retires any child-generation expectation reconstructed for
        // the previous suspended/reconnected run.
        self.chat.replay_expected_child_ids.clear();
        self.chat.current_execution_started = true;
        self.chat.late_chat_input = None;
        if self.chat.parent_terminal_pending
            && self.chat.loop_watch.is_some()
            && self.chat.session_id.as_deref() == Some(session_id.as_str())
        {
            self.chat.streaming = true;
            self.chat.parent_terminal_pending = false;
        }
        if self.chat.current_turn_id.is_none() {
            self.chat.current_turn_id = Some(format!("run:{run_id}"));
        }
        if self
            .pending_question
            .as_ref()
            .is_some_and(|question| question.submitting)
        {
            self.pending_answer_run_started = true;
        }
        self.stream_disconnected = false;
        if let Some(tree) = self
            .subagent_tree
            .as_mut()
            .filter(|tree| tree.contains_session(&session_id))
        {
            tree.mark_running(&session_id, "execution started", true);
        }
    }

    pub(super) fn on_need_clarification(
        &mut self,
        question: String,
        options: Option<Vec<String>>,
        tool_call_id: Option<String>,
        tool_name: Option<String>,
        allow_custom: bool,
        source: Option<String>,
    ) {
        if self.chat.run_status.phase.is_terminal() {
            return;
        }
        self.chat.run_status.wait_for(RunPhase::WaitingForInput);
        let display_question = if tool_name.as_deref().is_some_and(is_browser_eval_tool_name) {
            "Allow browser page JavaScript?"
        } else {
            &question
        };
        self.record_activity(
            ActivityKind::Input,
            NoticeLevel::Warn,
            format!("Input required: {display_question}"),
        );
        let Some(session_id) = self.chat.session_id.clone() else {
            self.notify(
                NoticeLevel::Warn,
                "Ignored clarification without an active session",
            );
            return;
        };
        if let Some(tree) = self
            .subagent_tree
            .as_mut()
            .filter(|tree| tree.contains_session(&session_id))
        {
            tree.mark_waiting_input(&session_id);
        }
        let pending = PendingQuestion {
            has_pending_question: true,
            question,
            options,
            allow_custom,
            tool_call_id,
            tool_name,
            source,
            // `NeedClarification` is a typed event variant, but it is
            // still non-actionable until the authoritative pending
            // endpoint supplies the exact request identity.
            interaction_kind: Some(PendingInteractionKind::Clarification),
            permission_request: None,
            tool_arguments: None,
            proposed_file_change: None,
            tool_arguments_truncated: false,
        };
        let mut incoming = self.question_from_pending(session_id, &pending);
        // SSE intentionally carries the display question but not the
        // typed PermissionRequest. Block all submission until the
        // authoritative pending snapshot distinguishes clarification
        // from permission and supplies the exact policy contract.
        incoming.identity_syncing = true;
        let needs_identity_sync = true;
        if let Some(existing) = self.pending_question.as_mut() {
            if existing.identity() == incoming.identity() {
                // Critical-event replay/reconnect may deliver the same
                // question again. Refresh its contract without resetting
                // selection, draft, inspector, error, or in-flight state.
                existing.refresh_contract(incoming);
                if needs_identity_sync {
                    self.status_message = "Synchronizing question identity...".to_string();
                    if let Some(session_id) = self.chat.session_id.clone() {
                        self.reconcile_pending_question_after_stream_connect(session_id);
                    }
                }
                return;
            }
        }
        if self.pending_question.is_none() {
            let reopen = self.action_key_phrase(
                ActionContext::Global,
                ActionId::ReopenPendingQuestion,
                "reopens",
            );
            if let Some(dismissed) = self.dismissed_question.as_mut() {
                if dismissed.identity() == incoming.identity() {
                    // Replayed critical events must not undo an explicit
                    // Esc dismissal. Refresh the typed contract/draft in
                    // place and keep the question cached for Ctrl+Q.
                    dismissed.refresh_contract(incoming);
                    self.status_message = format!("Question remains dismissed ({reopen})");
                    if needs_identity_sync {
                        if let Some(session_id) = self.chat.session_id.clone() {
                            self.reconcile_pending_question_after_stream_connect(session_id);
                        }
                    }
                    return;
                }
            }
        }
        // A new question supersedes any answer still in flight for a
        // previous one — a late response must not clear this modal.
        self.stash_question_drafts();
        self.supersede_pending_answer();
        self.pending_answer_run_started = false;
        self.dismissed_question = None;
        self.status_message = format!("Question: {} (answer in the dialog)", incoming.question);
        self.pending_question = Some(incoming);
        self.chat.note_update();
        if needs_identity_sync {
            self.status_message = "Synchronizing question contract...".to_string();
            if let Some(session_id) = self.chat.session_id.clone() {
                self.reconcile_pending_question_after_stream_connect(session_id);
            }
        }
    }
}

impl App {
    /// A tool-bearing assistant message is one persisted LLM round. The next
    /// Token/ReasoningToken belongs to the following round, so seal the tool
    /// round before appending it; otherwise live ordering differs from the
    /// authoritative history after resume.
    pub(super) fn begin_next_round_after_tools(&mut self) {
        if !self.chat.current_tool_calls.is_empty()
            && self
                .chat
                .current_tool_calls
                .iter()
                .all(|tool| matches!(tool.phase.as_str(), "complete" | "error"))
        {
            self.flush_streaming_output();
        }
    }

    fn begin_next_model_round_after_tools(&mut self) {
        // RunnerProgress is emitted before every model round on the ordered
        // SSE stream. A model token can also be interleaved with live tool
        // events, so it is not by itself proof that their round ended. A
        // changed RunnerProgress retires those identities. After reconnect,
        // prepare_replay_reconciliation sets the count to None: without an
        // observed round marker, remain fail-closed even if an old ToolStart
        // and a later token share a provider call ID.
        if self.chat.last_runner_round_count.is_none() {
            self.chat.live_tool_names.clear();
            self.chat.unclassified_tool_tokens.clear();
            self.chat.replay_tool_ids.clear();
        }
        self.begin_next_round_after_tools();
    }
}
