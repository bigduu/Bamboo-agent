//! Composer input, attachments and the handoff to an active turn.
use super::*;

impl App {
    fn start_clipboard_paste(&mut self) {
        if !self.chat_composer_focused() || self.chat.reading_clipboard {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let context_id = self.chat.context_id;
        self.chat.reading_clipboard = true;
        self.status_message = "Reading clipboard…".to_string();
        #[cfg(all(test, target_os = "macos"))]
        if let Some(contents) = self.next_clipboard_contents.take() {
            let _ = tx.send(AppEvent::ClipboardRead {
                context_id,
                result: Ok(contents),
            });
            return;
        }
        tokio::spawn(async move {
            let result = tokio::task::spawn_blocking(clipboard::read)
                .await
                .map_err(|error| format!("Clipboard read ended unexpectedly: {error}"))
                .and_then(|result| result.map_err(|error| error.to_string()));
            let _ = tx.send(AppEvent::ClipboardRead { context_id, result });
        });
    }

    pub(super) fn finish_clipboard_paste(&mut self, result: Result<ClipboardContents, String>) {
        self.chat.reading_clipboard = false;
        match result {
            Ok(ClipboardContents {
                image: Some(image), ..
            }) => {
                let total_bytes = self
                    .chat
                    .composer_attachments
                    .iter()
                    .filter_map(ComposerAttachment::image)
                    .map(|image| image.size())
                    .sum::<usize>();
                if total_bytes + image.size() > clipboard::MAX_IMAGE_BYTES {
                    self.status_message =
                        "Draft screenshots exceed the 18 MiB image limit".to_string();
                } else {
                    self.chat
                        .composer_attachments
                        .push(ComposerAttachment::Image(image));
                    self.status_message = "Screenshot attached".to_string();
                }
            }
            Ok(ClipboardContents {
                text: Some(text), ..
            }) => {
                self.status_message.clear();
                self.insert_composer_text(&text);
            }
            Ok(_) => self.status_message = "The clipboard has no screenshot or text".to_string(),
            Err(error) => self.status_message = error,
        }
    }

    pub(super) fn insert_composer_text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        if let Some(files) = pasted_files(&text) {
            self.chat
                .composer_attachments
                .extend(files.into_iter().map(ComposerAttachment::File));
            self.status_message = "Backspace at the start removes the last file".to_string();
        } else {
            let text: String = text
                .chars()
                .filter(|character| !character.is_control() || matches!(character, '\n' | '\t'))
                .collect();
            if !text.is_empty() {
                self.chat.textarea.insert_str(text);
            }
        }
    }

    pub(super) fn handle_chat_key(&mut self, key: KeyEvent) {
        self.normalize_conversation_focus();
        let contexts: &[ActionContext] = if self.chat.focused_block.is_some() {
            &[
                ActionContext::ConversationBlock,
                ActionContext::Chat,
                ActionContext::Global,
            ]
        } else {
            &[ActionContext::Chat, ActionContext::Global]
        };
        let resolved = self.resolve_action_in(contexts, key);
        if let Some((ActionContext::ConversationBlock, action)) = resolved {
            self.handle_conversation_block_action(action);
            return;
        }

        match resolved.map(|(_, action)| action) {
            Some(ActionId::QuitOrStop) if self.chat.streaming => self.stop_streaming(),
            Some(ActionId::QuitOrStop) => self.running = false,
            Some(ActionId::StopRun) if self.chat.streaming => self.stop_streaming(),
            Some(ActionId::StopRun) => {
                self.status_message = "No active run to stop".to_string();
            }
            Some(ActionId::ScrollTranscriptBottom) => self.chat_scroll_bottom(),
            Some(ActionId::ScrollTranscriptTop) => self.chat_scroll_top(),
            Some(ActionId::FocusConversationBlocks) => self.focus_last_conversation_block(),
            Some(ActionId::ToggleDetails) => self.toggle_conversation_details(),
            Some(ActionId::OpenSlashPalette)
                if !self.chat.streaming && self.chat.textarea.cursor() == (0, 0) =>
            {
                self.open_command_palette(CommandPaletteTrigger::Slash);
            }
            Some(ActionId::OpenSlashPalette) => {
                if text_widget_input_allowed(key) {
                    self.chat.textarea.input(key);
                }
            }
            Some(ActionId::ScrollTranscriptDown) => self.chat_scroll_down(10),
            Some(ActionId::ScrollTranscriptUp) => self.chat_scroll_up(10),
            Some(ActionId::InsertNewline) => self.chat.textarea.insert_newline(),
            Some(ActionId::PasteClipboard) => self.start_clipboard_paste(),
            Some(ActionId::SendMessage) => self.submit_chat_draft(),
            None if key.code == KeyCode::Backspace
                && key.modifiers.is_empty()
                && self.chat.textarea.cursor() == (0, 0)
                && self.chat.textarea.selection_range().is_none()
                && !self.chat.composer_attachments.is_empty() =>
            {
                let attachment = self.chat.composer_attachments.pop().unwrap();
                self.status_message = match attachment {
                    ComposerAttachment::File(_) => "File removed",
                    ComposerAttachment::Image(_) => "Screenshot removed",
                }
                .to_string();
            }
            None => {
                if text_widget_input_allowed(key) {
                    self.chat.textarea.input(key);
                }
            }
            Some(_) => {}
        }
    }

    pub(super) fn submit_chat_draft(&mut self) {
        if self.chat.reading_clipboard {
            self.status_message =
                "Reading the clipboard — send when the attachment appears".to_string();
            return;
        }
        let text = self.chat.textarea.lines().join("\n");
        let draft = std::iter::once(text.trim())
            .filter(|text| !text.is_empty())
            .chain(self.chat.composer_attachments.iter().filter_map(
                |attachment| match attachment {
                    ComposerAttachment::File(file) => Some(file.path.as_str()),
                    ComposerAttachment::Image(_) => None,
                },
            ))
            .collect::<Vec<_>>()
            .join("\n");
        let loop_command = Self::is_loop_chat_command(&draft);
        if self.chat.streaming && !loop_command {
            self.status_message = format!(
                "Run active — draft preserved; {}",
                self.action_key_phrase(
                    ActionContext::Chat,
                    ActionId::SendMessage,
                    "sends after completion"
                )
            );
            return;
        }
        // Never submit against the old session while a resume is in flight.
        if self.opening_session_id.is_some() {
            self.status_message = "Session is still resuming — message kept as draft".to_string();
            return;
        }
        if self.chat.session_id.as_ref().is_some_and(|session_id| {
            self.deleting_session_id.as_deref() == Some(session_id.as_str())
        }) {
            self.status_message = "Session is being deleted — message kept as draft".to_string();
            return;
        }
        let images = self
            .chat
            .composer_attachments
            .iter()
            .filter_map(ComposerAttachment::image)
            .cloned()
            .collect::<Vec<_>>();
        if draft.is_empty() && images.is_empty() {
            return;
        }
        if loop_command && !images.is_empty() {
            self.status_message = "Remove screenshots before sending a /loop command".to_string();
            return;
        }
        self.send_message(draft, images);
    }

    fn handle_conversation_block_action(&mut self, action: ActionId) {
        match action {
            ActionId::ExitConversationBlocks => {
                self.chat.focused_block = None;
                self.status_message = "Composer focused".to_string();
            }
            ActionId::PreviousConversationBlock => self.move_conversation_block_focus(-1),
            ActionId::NextConversationBlock => self.move_conversation_block_focus(1),
            ActionId::JumpFirst => self.focus_conversation_block_at(0),
            ActionId::JumpLast => {
                let len = self.conversation_blocks().len();
                self.focus_conversation_block_at(len.saturating_sub(1));
            }
            ActionId::ScrollBlockUp => self.scroll_focused_block(-1),
            ActionId::ScrollBlockDown => self.scroll_focused_block(1),
            ActionId::ScrollBlockPageUp => {
                self.scroll_focused_block(-(CONVERSATION_DETAIL_VIEWPORT as i32))
            }
            ActionId::ScrollBlockPageDown => {
                self.scroll_focused_block(CONVERSATION_DETAIL_VIEWPORT as i32)
            }
            ActionId::PreviousDiffHunk => self.jump_focused_diff_hunk(false),
            ActionId::NextDiffHunk => self.jump_focused_diff_hunk(true),
            ActionId::ToggleDiffWrap => self.toggle_focused_diff_wrap(),
            ActionId::ToggleDetails => self.toggle_conversation_details(),
            ActionId::Activate => self.activate_focused_conversation_block(),
            ActionId::CopyValue => self.copy_focused_conversation_block(),
            _ => {}
        }
    }

    pub(super) fn clear_chat_composer(&mut self) {
        let mut textarea = TextArea::default();
        textarea.set_placeholder_text(self.chat_placeholder());
        apply_textarea_palette(&mut textarea, self.theme);
        self.chat.textarea = textarea;
        self.chat.composer_attachments.clear();
    }

    pub(super) fn finish_chat_submission(&mut self, turn_id: &str, accepted: bool) {
        if self
            .chat
            .pending_chat_composer
            .as_ref()
            .is_none_or(|(id, _)| id != turn_id)
        {
            return;
        }
        let (_, submitted) = self.chat.pending_chat_composer.take().unwrap();
        if !accepted {
            return;
        }
        if submitted.lines == self.chat.textarea.lines()
            && submitted.attachments == self.chat.composer_attachments
        {
            self.clear_chat_composer();
        } else {
            self.chat.composer_attachments.retain(|attachment| {
                attachment.image().is_none_or(|image| {
                    !submitted
                        .attachments
                        .iter()
                        .filter_map(ComposerAttachment::image)
                        .any(|sent| Arc::ptr_eq(sent, image))
                })
            });
        }
    }

    /// Send a chat message WITHOUT blocking the event loop: the user turn is
    /// shown immediately (optimistic), and the `chat` POST runs on a task that
    /// posts the run receipt back. Subscription is read-only.
    fn send_message(&mut self, message: String, images: Vec<Arc<ClipboardImage>>) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let model = if self.chat.model.is_empty() {
            "default".to_string()
        } else {
            self.chat.model.clone()
        };
        let client = self.client.clone();
        let context_id = self.chat.context_id;
        let mut req = ChatRequest {
            message_id: None,
            thread_id: None,
            in_reply_to: None,
            correlation_id: None,
            message: message.clone(),
            images: Vec::new(),
            session_id: self.chat.session_id.clone(),
            project_id: self.chat.project_id.clone(),
            workspace_path: if self.chat.session_id.is_none() && self.chat.project_id.is_none() {
                self.launch_workspace.clone()
            } else {
                None
            },
            execution: Some(TurnOptions {
                model: (!self.chat.model.is_empty()).then(|| self.chat.model.clone()),
                provider: self.chat.provider.clone(),
                reasoning_effort: self.chat.reasoning_effort,
            }),
            model: Some(model),
            provider: self.chat.provider.clone(),
            reasoning_effort: self.chat.reasoning_effort,
        };
        if Self::is_loop_chat_command(&message) {
            if self.chat.pending_loop_composer.is_some() {
                self.status_message = "Loop command is still pending — draft preserved".to_string();
                return;
            }
            self.chat.pending_loop_composer = Some(ComposerSnapshot::capture(&self.chat));
            let session_id = req.session_id.clone();
            tokio::spawn(async move {
                let result = match tokio::time::timeout(
                    LOOP_CHAT_TIMEOUT,
                    client.submit_loop_chat(req),
                )
                .await
                {
                    Ok(result) => result.map_err(|error| error.to_string()),
                    Err(_) => Err(
                        "Loop command confirmation timed out. Check /loop status before retrying."
                            .to_string(),
                    ),
                };
                let _ = tx.send(AppEvent::LoopChatFinished {
                    context_id,
                    session_id,
                    message,
                    result,
                });
            });
            return;
        }
        let turn_id = self.begin_chat_turn(message, images.len());
        self.chat.awaiting_chat = true;
        // A launch directory can require explicit Project selection. Keep
        // the editable message and attachments until the Host accepts it.
        self.chat.pending_chat_composer = if images.is_empty() && req.workspace_path.is_none() {
            self.clear_chat_composer();
            None
        } else {
            Some((turn_id.clone(), ComposerSnapshot::capture(&self.chat)))
        };
        tokio::spawn(async move {
            let encoded = if images.is_empty() {
                Ok(Vec::new())
            } else {
                tokio::task::spawn_blocking(move || {
                    images.iter().map(|image| image.to_chat_image()).collect()
                })
                .await
            };
            let result = match encoded {
                Ok(images) => {
                    req.images = images;
                    client.chat(req).await.map_err(|error| error.to_string())
                }
                Err(error) => Err(format!("Screenshot encoding ended unexpectedly: {error}")),
            };
            let _ = tx.send(AppEvent::ChatStarted {
                context_id,
                turn_id,
                result,
            });
        });
    }

    fn is_loop_chat_command(message: &str) -> bool {
        message
            .split_whitespace()
            .next()
            .is_some_and(|name| name.eq_ignore_ascii_case("/loop"))
    }

    pub(super) fn begin_chat_turn(&mut self, message: String, image_count: usize) -> String {
        // A completed parent may leave its transport attached solely to watch
        // background child lifecycle. Supersede that generation before the
        // next optimistic turn so a replayed old Complete can never finalize
        // the new run; the fresh subscription replays durable child events.
        if self.chat.parent_terminal_pending {
            self.detach_stream();
            self.chat.parent_terminal_pending = false;
        }
        // Tool-call IDs are provider scoped, not globally unique across turns.
        // A fresh user turn must never reconcile against a pending row from an
        // older generation. Child history identities remain available for late
        // lifecycle replay, but only children started in this turn may hold its
        // parent terminal open.
        self.chat.replay_tool_ids.clear();
        self.chat.live_tool_names.clear();
        self.chat.unclassified_tool_tokens.clear();
        self.chat.last_runner_round_count = None;
        self.chat.child_start_intents.clear();
        self.chat.replay_expected_child_ids.clear();
        self.chat.active_child_ids.clear();
        self.chat.current_turn_child_ids.clear();
        self.chat.current_execution_started = false;
        self.chat.stop_requested_turn_id = None;
        self.chat.awaiting_chat = false;
        self.chat.late_chat_input = None;
        self.chat.queued_chat_input = None;
        // Optimistic UI: show the user's turn and switch to streaming right away.
        let user_message_id = self.chat.allocate_ui_id("user");
        let assistant_turn_id = self.chat.allocate_ui_id("assistant");
        self.chat.messages.push(ChatMessage {
            id: user_message_id,
            role: MessageRole::User,
            content: message,
            image_count,
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            terminal_status: None,
        });
        self.chat.auto_scroll = true;
        self.chat.unseen_updates = 0;
        self.chat.run_status.begin_local();
        self.chat.streaming = true;
        self.chat.current_response.clear();
        self.chat.current_tool_calls.clear();
        self.chat.current_reasoning.clear();
        self.chat.sub_agents.clear();
        self.chat.current_turn_id = Some(assistant_turn_id.clone());
        self.chat.current_terminal_status = None;
        self.status_message = "Sending...".to_string();
        self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run starting");
        assistant_turn_id
    }

    pub(super) fn accept_chat_start(&mut self, response: ChatResponse) {
        let session_id = response.session_id;
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            self.clear_child_approval_context();
        }
        self.chat.session_id = Some(session_id.clone());
        self.chat.history_loaded = true;
        self.chat.observed_activity = None;
        self.rebind_command_palette_to_active_session();
        self.status_message = "Streaming...".to_string();
        if response.status == "start_failed" {
            let message = response
                .start_error
                .map(|e| e.message)
                .unwrap_or_else(|| "The server could not start this turn".into());
            self.chat.current_terminal_status = Some(format!("failed to start: {message}"));
            self.chat
                .run_status
                .finish(RunPhase::Failed, message.clone());
            self.finalize_streaming();
            self.notify(
                NoticeLevel::Error,
                format!("Message accepted; run failed to start: {message}"),
            );
            return;
        }
        if self.chat.stop_requested_turn_id.is_some()
            && !matches!(
                response.status.as_str(),
                "completed" | "accepted" | "queued"
            )
        {
            if let Some(run_id) = response.run_id.as_deref().or_else(|| {
                (response.status == "local_started")
                    .then_some(response.message_id.as_deref())
                    .flatten()
            }) {
                self.spawn_stop(session_id, Some(run_id.to_owned()));
                return;
            }
            self.notify(
                NoticeLevel::Warn,
                "The server has not identified this turn's run for cancellation",
            );
        }
        let observed_input = response.message_id.is_some();
        self.chat.late_chat_input = self
            .chat
            .messages
            .iter()
            .rfind(|m| matches!(m.role, MessageRole::User))
            .map(|m| (m.id.clone(), response.message_id));
        if response.status == "queued" || (observed_input && response.status == "accepted") {
            let waiting_to_stop = self.chat.stop_requested_turn_id.is_some();
            if !waiting_to_stop && observed_input {
                self.status_message = "Message queued — waiting for its reply".into();
                self.queued_chat_history();
            } else {
                self.end_queued_watch();
                if !observed_input {
                    self.notify(
                        NoticeLevel::Warn,
                        "Queued message has no input ID to follow",
                    );
                }
            }
            return;
        }
        if response.status == "completed" {
            self.finish_parent_terminal("completed".into());
            return;
        }
        if response.status == "accepted" {
            self.chat.late_chat_input = None;
            self.chat.run_status.phase = RunPhase::Idle;
            self.chat.streaming = false;
            self.chat.current_turn_id = None;
            self.chat.stop_requested_turn_id = None;
            self.chat.note_update();
            self.status_message = "Message accepted".into();
            return;
        }
        if !self.attach_stream(session_id) {
            self.active_needs_history_refresh = true;
            self.chat.run_status.connection = ConnectionStatus::Offline;
        }
    }
}
