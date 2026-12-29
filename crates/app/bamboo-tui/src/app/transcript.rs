//! Viewport, focus and activation for conversation blocks.
use super::*;

pub(crate) struct FenceCopyEntry {
    pub(crate) language: Option<String>,
    pub(crate) source: String,
}

pub(crate) struct FenceSourcePreview {
    pub(crate) line_count: usize,
    widest_line: usize,
    first_line: Cell<usize>,
    first_column: Cell<usize>,
    rows_per_page: Cell<usize>,
    columns_per_page: Cell<usize>,
}

impl FenceSourcePreview {
    pub(crate) fn new(source: &str) -> Self {
        let mut line_count = 0;
        let mut widest_line = 0;
        for line in source.lines() {
            line_count += 1;
            let line = crate::text::code_source_line(line);
            widest_line = widest_line.max(crate::text::grapheme_cell_width(&line));
        }
        Self {
            line_count,
            widest_line,
            first_line: Cell::new(0),
            first_column: Cell::new(0),
            rows_per_page: Cell::new(1),
            columns_per_page: Cell::new(1),
        }
    }

    pub(crate) fn set_viewport(&self, rows: usize, cols: usize) {
        self.rows_per_page.set(rows.max(1));
        self.columns_per_page.set(cols.max(1));
        self.move_by(0, 0);
    }

    pub(crate) fn first_line(&self) -> usize {
        self.first_line.get()
    }

    pub(crate) fn first_column(&self) -> usize {
        self.first_column.get()
    }

    pub(crate) fn move_by(&self, lines: isize, columns: isize) {
        self.first_line.set(
            self.first_line()
                .saturating_add_signed(lines)
                .min(self.line_count.saturating_sub(self.rows_per_page.get())),
        );
        self.first_column.set(
            self.first_column()
                .saturating_add_signed(columns)
                .min(self.widest_line.saturating_sub(self.columns_per_page.get())),
        );
    }
}

pub(crate) struct FenceCopyPicker {
    pub(super) context_id: u64,
    block_id: String,
    original_len: usize,
    seen_source: String,
    pub(crate) entries: Vec<FenceCopyEntry>,
    pub(crate) selected: usize,
    pub(crate) rows_per_page: Cell<usize>,
    pub(crate) preview: Option<FenceSourcePreview>,
}

impl FenceCopyPicker {
    pub(crate) fn new(
        context_id: u64,
        block_id: String,
        original_len: usize,
        seen_source: String,
        entries: Vec<FenceCopyEntry>,
    ) -> Self {
        Self {
            context_id,
            block_id,
            original_len,
            seen_source,
            entries,
            selected: 0,
            rows_per_page: Cell::new(1),
            preview: None,
        }
    }

    pub(super) fn move_vertical(&mut self, distance: isize) {
        if let Some(preview) = &self.preview {
            preview.move_by(distance, 0);
        } else {
            self.selected = self
                .selected
                .saturating_add_signed(distance)
                .min(self.entries.len().saturating_sub(1));
        }
    }
}

impl App {
    /// Scroll the chat transcript down by `delta` lines, clamped to
    /// `chat.max_scroll` (see its doc comment) so repeated presses past the
    /// bottom don't leave the opposite key needing an equal number of presses
    /// before the view visibly moves.
    pub(super) fn chat_scroll_down(&mut self, delta: u16) {
        let max_scroll = self.chat.max_scroll.get();
        let current = if self.chat.auto_scroll {
            max_scroll
        } else {
            self.chat.scroll_offset.min(max_scroll)
        };
        self.chat.scroll_offset = current.saturating_add(delta).min(max_scroll);
        self.chat.auto_scroll = self.chat.scroll_offset >= max_scroll;
        if self.chat.auto_scroll {
            self.chat.unseen_updates = 0;
        }
    }

    /// Scroll the chat transcript up by `delta` lines; naturally bounded at 0.
    pub(super) fn chat_scroll_up(&mut self, delta: u16) {
        let current = if self.chat.auto_scroll {
            self.chat.max_scroll.get()
        } else {
            self.chat.scroll_offset.min(self.chat.max_scroll.get())
        };
        self.chat.auto_scroll = false;
        self.chat.scroll_offset = current.saturating_sub(delta);
    }

    /// `g`: jump to the top of the transcript.
    pub(super) fn chat_scroll_top(&mut self) {
        self.chat.auto_scroll = false;
        self.chat.scroll_offset = 0;
    }

    /// `G`: jump to the bottom and resume auto-scroll.
    pub(super) fn chat_scroll_bottom(&mut self) {
        self.chat.auto_scroll = true;
        self.chat.scroll_offset = self.chat.max_scroll.get();
        self.chat.unseen_updates = 0;
    }

    pub(super) fn focus_last_conversation_block(&mut self) {
        let len = self.conversation_blocks().len();
        if len == 0 {
            self.status_message = "No conversation block to focus".to_string();
            return;
        }
        self.focus_conversation_block_at(len - 1);
    }

    pub(super) fn focus_conversation_block_at(&mut self, index: usize) {
        let id = self
            .conversation_blocks()
            .get(index)
            .map(|block| block.id.clone());
        let Some(id) = id else {
            return;
        };
        self.chat.focused_block = Some(id.clone());
        self.scroll_to_conversation_block(&id);
        self.status_message = format!(
            "Block focused — {}/{} move · {} use · {} copy · {} composer",
            self.primary_key_hint(
                ActionContext::ConversationBlock,
                ActionId::PreviousConversationBlock,
            ),
            self.primary_key_hint(
                ActionContext::ConversationBlock,
                ActionId::NextConversationBlock,
            ),
            self.primary_key_hint(ActionContext::ConversationBlock, ActionId::Activate),
            self.primary_key_hint(ActionContext::ConversationBlock, ActionId::CopyValue),
            self.primary_key_hint(
                ActionContext::ConversationBlock,
                ActionId::ExitConversationBlocks,
            ),
        );
    }

    pub(super) fn move_conversation_block_focus(&mut self, delta: i32) {
        let ids = self
            .conversation_blocks()
            .into_iter()
            .map(|block| block.id)
            .collect::<Vec<_>>();
        if ids.is_empty() {
            self.chat.focused_block = None;
            return;
        }
        let current = self
            .chat
            .focused_block
            .as_ref()
            .and_then(|focused| ids.iter().position(|id| id == focused))
            .unwrap_or(ids.len() - 1);
        let next = (current as i64 + delta as i64).clamp(0, (ids.len() - 1) as i64) as usize;
        self.chat.focused_block = Some(ids[next].clone());
        self.scroll_to_conversation_block(&ids[next]);
    }

    fn scroll_to_conversation_block(&mut self, id: &str) {
        let range = self
            .chat
            .block_line_ranges
            .borrow()
            .iter()
            .find(|range| range.id == id)
            .cloned();
        let Some(range) = range else {
            return;
        };
        let height = self.chat.content_height.get().max(1);
        let max_scroll = self.chat.max_scroll.get();
        let current = if self.chat.auto_scroll {
            max_scroll
        } else {
            self.chat.scroll_offset.min(max_scroll)
        };
        self.chat.auto_scroll = false;
        self.chat.scroll_offset = if range.start < current {
            range.start
        } else if range.end >= current.saturating_add(height) {
            range.end.saturating_add(1).saturating_sub(height)
        } else {
            current
        }
        .min(max_scroll);
    }

    pub(super) fn toggle_conversation_details(&mut self) {
        let focused = self.chat.focused_block.clone();
        if let Some(id) = focused {
            let expandable = self
                .conversation_blocks()
                .into_iter()
                .find(|block| block.id == id)
                .is_some_and(|block| block.expandable());
            if expandable {
                let state = self.chat.block_ui.entry(id).or_default();
                state.expanded = !state.expanded;
                state.scroll = 0;
                self.status_message = if state.expanded {
                    "Focused block expanded".to_string()
                } else {
                    "Focused block collapsed".to_string()
                };
                return;
            }
            self.status_message = "Focused block has no expandable details".to_string();
            return;
        }

        self.toggle_default_tool_details();
    }

    pub(super) fn toggle_default_tool_details(&mut self) {
        // This default is captured only when future detail blocks are
        // inserted. Existing block state is intentionally untouched.
        self.chat.expand_tools = !self.chat.expand_tools;
        self.status_message = if self.chat.expand_tools {
            "New detail blocks will start expanded".to_string()
        } else {
            "New detail blocks will start collapsed".to_string()
        };
    }

    pub(super) fn scroll_focused_block(&mut self, delta: i32) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let diff_wrap = self
            .chat
            .block_ui
            .get(&id)
            .map(|state| state.diff_wrap)
            .unwrap_or(true);
        let total = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .map(|block| block.detail_line_count(self.chat.content_width.get(), diff_wrap))
            .unwrap_or(0);
        let state = self.chat.block_ui.entry(id).or_default();
        if !state.expanded || total <= CONVERSATION_DETAIL_VIEWPORT {
            return;
        }
        let max_scroll = total.saturating_sub(CONVERSATION_DETAIL_VIEWPORT);
        state.scroll = (state.scroll as i64 + delta as i64).clamp(0, max_scroll as i64) as usize;
    }

    pub(super) fn jump_focused_diff_hunk(&mut self, forward: bool) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let width = self.chat.content_width.get().saturating_sub(3) as usize;
        let state = self.chat.block_ui.get(&id).cloned().unwrap_or_default();
        let hunk_offsets = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .and_then(|block| match block.kind {
                ConversationBlockKind::ToolCall { tool, .. } => tool.parse_file_change(),
                _ => None,
            })
            .map(|change| change.hunk_offsets(width, state.diff_wrap));
        let Some(offsets) = hunk_offsets.filter(|offsets| !offsets.is_empty()) else {
            self.status_message = "Focused block has no navigable diff hunks".to_string();
            return;
        };
        let (target_index, target) = if forward {
            offsets
                .iter()
                .enumerate()
                .find(|(_, offset)| **offset > state.scroll)
                .or_else(|| offsets.last().map(|offset| (offsets.len() - 1, offset)))
                .expect("non-empty hunk offsets")
        } else {
            offsets
                .iter()
                .enumerate()
                .rev()
                .find(|(_, offset)| **offset < state.scroll)
                .or_else(|| offsets.first().map(|offset| (0, offset)))
                .expect("non-empty hunk offsets")
        };
        let ui_state = self.chat.block_ui.entry(id).or_default();
        ui_state.expanded = true;
        // Keep the exact hunk offset even when the renderer clamps the last
        // viewport. This preserves deterministic previous/next navigation.
        ui_state.scroll = *target;
        self.status_message = format!("Diff hunk {}/{}", target_index + 1, offsets.len());
    }

    pub(super) fn toggle_focused_diff_wrap(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let is_diff = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .is_some_and(|block| match block.kind {
                ConversationBlockKind::ToolCall { tool, .. } => tool.parse_file_change().is_some(),
                _ => false,
            });
        if !is_diff {
            self.status_message = "Focused block has no unified diff".to_string();
            return;
        }
        let state = self.chat.block_ui.entry(id).or_default();
        state.diff_wrap = !state.diff_wrap;
        state.scroll = 0;
        self.status_message = if state.diff_wrap {
            "Diff lines wrap; copied content remains exact".to_string()
        } else {
            "Diff lines clipped; press wrap again or copy for exact content".to_string()
        };
    }

    pub(super) fn activate_focused_conversation_block(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let block = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id);
        match block.map(|block| block.kind) {
            Some(ConversationBlockKind::SubAgent { child, .. }) => {
                let child_id = child.child_session_id.clone();
                self.resume_session(child_id);
            }
            Some(ConversationBlockKind::AssistantMarkdown {
                content,
                streaming: false,
            }) => {
                let (seen_source, fences) = copyable_fences(content);
                if !fences.is_empty() {
                    let entries = fences
                        .into_iter()
                        .map(|fence| FenceCopyEntry {
                            language: fence.language.map(str::to_owned),
                            source: fence.source.to_owned(),
                        })
                        .collect();
                    self.fence_copy_picker = Some(FenceCopyPicker::new(
                        self.chat.context_id,
                        id,
                        content.len(),
                        seen_source.to_owned(),
                        entries,
                    ));
                }
            }
            _ => self.toggle_conversation_details(),
        }
    }

    pub(super) fn fence_copy_picker_matches_reply(&self) -> bool {
        let Some(picker) = self.fence_copy_picker.as_ref() else {
            return false;
        };
        if self.tab != Tab::Chat
            || self.chat.context_id != picker.context_id
            || self.chat.focused_block.as_ref() != Some(&picker.block_id)
        {
            return false;
        }
        self.conversation_blocks().into_iter().any(|block| {
            block.id == picker.block_id
                && matches!(
                    block.kind,
                    ConversationBlockKind::AssistantMarkdown { content, streaming: false }
                        if content.len() == picker.original_len
                            && content.starts_with(&picker.seen_source)
                )
        })
    }

    pub(super) fn handle_fence_copy_picker_key(
        &mut self,
        key: KeyEvent,
        copy: impl FnOnce(&str) -> std::io::Result<()>,
    ) {
        let action = self.resolve_context_action(ActionContext::FenceCopyPicker, key);
        if !self.fence_copy_picker_matches_reply() {
            self.fence_copy_picker = None;
            return;
        }
        let Some(picker) = self.fence_copy_picker.as_mut() else {
            return;
        };
        let page = picker.preview.as_ref().map_or_else(
            || picker.rows_per_page.get(),
            |preview| preview.rows_per_page.get(),
        ) as isize;
        if let Some(distance) = navigation_delta(action, page) {
            picker.move_vertical(distance);
            return;
        }
        match action {
            Some(ActionId::Cancel) => {
                if picker.preview.take().is_none() {
                    self.fence_copy_picker = None;
                }
            }
            Some(ActionId::Activate) if picker.preview.is_none() => {
                if let Some(entry) = picker.entries.get(picker.selected) {
                    picker.preview = Some(FenceSourcePreview::new(&entry.source));
                }
            }
            Some(ActionId::PanLeft | ActionId::PanRight) => {
                if let Some(preview) = &picker.preview {
                    let columns = if action == Some(ActionId::PanLeft) {
                        -4
                    } else {
                        4
                    };
                    preview.move_by(0, columns);
                }
            }
            Some(ActionId::CopyValue) => {
                if let Some(entry) = picker.entries.get(picker.selected) {
                    match copy(&entry.source) {
                        Ok(()) => self.status_message = "Copied code fence".to_string(),
                        Err(error) => self.notify(
                            NoticeLevel::Error,
                            format!("Failed to copy code fence: {error}"),
                        ),
                    }
                }
            }
            _ => {}
        }
    }

    pub(super) fn copy_focused_conversation_block(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let value = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .map(|block| block.copy_text());
        let Some(value) = value else {
            return;
        };
        match copy_via_osc52(&value) {
            Ok(()) => self.status_message = "Copied focused block".to_string(),
            Err(error) => self.notify(
                NoticeLevel::Error,
                format!("Failed to copy focused block: {error}"),
            ),
        }
    }

    /// Drop focus when its transient block no longer exists (for example, a
    /// question block after a successful answer). Without this guard the
    /// invisible focus owner consumes every composer keystroke until Esc.
    pub(super) fn normalize_conversation_focus(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let exists = self
            .conversation_blocks()
            .into_iter()
            .any(|block| block.id == id);
        if !exists {
            self.chat.focused_block = None;
        }
    }

    /// Produce the one structured rendering shape used by both history and
    /// live state. No block-level UI state is embedded here: expansion,
    /// inspector scroll, and focus are looked up independently by `id`.
    pub(crate) fn conversation_blocks(&self) -> Vec<ConversationBlock<'_>> {
        let mut blocks = Vec::new();
        for (index, message) in self.chat.messages.iter().enumerate() {
            let message_id = if message.id.is_empty() {
                format!("history:{index}")
            } else {
                message.id.clone()
            };
            match message.role {
                MessageRole::User => {
                    if !message.content.is_empty() || message.image_count > 0 {
                        blocks.push(ConversationBlock {
                            id: format!("{message_id}:user"),
                            kind: ConversationBlockKind::UserMessage {
                                content: &message.content,
                                image_count: message.image_count,
                            },
                        });
                    }
                }
                MessageRole::Assistant => {
                    if !message.content.is_empty() {
                        blocks.push(ConversationBlock {
                            id: format!("{message_id}:assistant"),
                            kind: ConversationBlockKind::AssistantMarkdown {
                                content: &message.content,
                                streaming: false,
                            },
                        });
                    }
                    if let Some(reasoning) = message.reasoning.as_deref() {
                        if !reasoning.is_empty() {
                            blocks.push(ConversationBlock {
                                id: format!("{message_id}:reasoning"),
                                kind: ConversationBlockKind::Reasoning {
                                    content: reasoning,
                                    streaming: false,
                                },
                            });
                        }
                    }
                    for tool in &message.tool_calls {
                        blocks.push(ConversationBlock {
                            id: tool_block_id(&message_id, &tool.id),
                            kind: ConversationBlockKind::ToolCall {
                                tool,
                                streaming: false,
                            },
                        });
                    }
                    for child in &message.sub_agents {
                        blocks.push(ConversationBlock {
                            id: subagent_block_id(&message_id, &child.child_session_id),
                            kind: ConversationBlockKind::SubAgent { child },
                        });
                    }
                    if let Some(status) = message.terminal_status.as_deref() {
                        blocks.push(ConversationBlock {
                            id: format!("{message_id}:terminal"),
                            kind: ConversationBlockKind::TerminalStatus(status),
                        });
                    }
                }
            }
        }

        let live_id = self
            .chat
            .current_turn_id
            .as_deref()
            .or(self.chat.session_id.as_deref())
            .unwrap_or("live");
        if !self.chat.current_response.is_empty() {
            blocks.push(ConversationBlock {
                id: format!("{live_id}:assistant"),
                kind: ConversationBlockKind::AssistantMarkdown {
                    content: &self.chat.current_response,
                    streaming: self.chat.streaming,
                },
            });
        }
        if !self.chat.current_reasoning.is_empty() {
            blocks.push(ConversationBlock {
                id: format!("{live_id}:reasoning"),
                kind: ConversationBlockKind::Reasoning {
                    content: &self.chat.current_reasoning,
                    streaming: self.chat.streaming,
                },
            });
        }
        for tool in &self.chat.current_tool_calls {
            blocks.push(ConversationBlock {
                id: tool_block_id(live_id, &tool.id),
                kind: ConversationBlockKind::ToolCall {
                    tool,
                    streaming: self.chat.streaming,
                },
            });
        }
        for child in &self.chat.sub_agents {
            blocks.push(ConversationBlock {
                id: subagent_block_id(live_id, &child.child_session_id),
                kind: ConversationBlockKind::SubAgent { child },
            });
        }
        let waiting_for_answer = self
            .pending_question
            .as_ref()
            .is_some_and(|question| !question.submitting)
            || self.dismissed_question.is_some();
        if self.chat.streaming && !waiting_for_answer {
            blocks.push(ConversationBlock {
                id: format!("{live_id}:terminal"),
                kind: ConversationBlockKind::TerminalStatus(if self.stream_disconnected {
                    "stream disconnected — draft preserved"
                } else {
                    "running — draft sends after completion"
                }),
            });
        }
        if let Some(question) = self.pending_question.as_ref() {
            blocks.push(ConversationBlock {
                id: question.ui_id.clone(),
                kind: ConversationBlockKind::Question {
                    question: &question.question,
                    source: question.source.as_deref(),
                    submitting: question.submitting,
                    dismissed: false,
                },
            });
        } else if let Some(question) = self.dismissed_question.as_ref() {
            blocks.push(ConversationBlock {
                id: question.ui_id.clone(),
                kind: ConversationBlockKind::Question {
                    question: &question.question,
                    source: question.source.as_deref(),
                    submitting: false,
                    dismissed: true,
                },
            });
        }
        blocks
    }

    pub(super) fn sync_conversation_block_ui(&mut self) {
        let mut ids = Vec::new();
        for (index, message) in self.chat.messages.iter().enumerate() {
            let message_id = if message.id.is_empty() {
                format!("history:{index}")
            } else {
                message.id.clone()
            };
            if message
                .reasoning
                .as_ref()
                .is_some_and(|value| !value.is_empty())
            {
                ids.push(format!("{message_id}:reasoning"));
            }
            ids.extend(
                message
                    .tool_calls
                    .iter()
                    .map(|tool| tool_block_id(&message_id, &tool.id)),
            );
            ids.extend(
                message
                    .sub_agents
                    .iter()
                    .map(|child| subagent_block_id(&message_id, &child.child_session_id)),
            );
        }
        let valid = ids.iter().cloned().collect::<HashSet<_>>();
        self.chat.block_ui.retain(|id, _| valid.contains(id));
        if self
            .chat
            .focused_block
            .as_ref()
            .is_some_and(|id| !valid.contains(id))
        {
            self.chat.focused_block = None;
        }
        for id in ids {
            self.chat.register_block(id);
        }
    }
}
