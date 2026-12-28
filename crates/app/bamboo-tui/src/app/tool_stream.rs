use super::*;
use bamboo_client_core::ToolResult;

impl App {
    pub(super) fn on_tool_start(
        &mut self,
        tool_call_id: String,
        tool_name: String,
        arguments: serde_json::Value,
    ) {
        if self.chat.run_status.phase.is_terminal() {
            return;
        }
        let display_tool_name = tool_name_for_display(&tool_name);
        self.chat
            .run_status
            .tool_started(tool_call_id.clone(), display_tool_name.clone());
        self.chat
            .live_tool_names
            .insert(tool_call_id.clone(), display_tool_name.clone());
        let buffered_tokens = self
            .chat
            .unclassified_tool_tokens
            .remove(&tool_call_id)
            .unwrap_or_default();
        let private_browser_output = is_browser_eval_tool_name(&tool_name)
            || is_browser_download_args(&tool_name, &arguments);
        self.record_activity(
            ActivityKind::Tool,
            NoticeLevel::Info,
            format!("Tool {display_tool_name} [{tool_call_id}] started"),
        );
        if let Some(intent) = child_start_intent(&tool_name, &arguments) {
            self.chat
                .child_start_intents
                .insert(tool_call_id.clone(), intent);
        }
        let arguments = tool_arguments_for_display(&tool_name, &arguments.to_string());
        if let Some(tool) = self.find_tool_mut(&tool_call_id, false) {
            // A ToolToken can race ahead of ToolStart. Hydrate that
            // placeholder in place so its stable block id/output and
            // independent UI state survive the reordering.
            tool.tool_name = display_tool_name;
            tool.arguments = arguments;
            tool.apply_buffered_output(private_browser_output, &buffered_tokens);
            if !tool.is_terminal() {
                tool.phase = "running".to_string();
            }
        } else {
            self.begin_next_round_after_tools();
            self.chat.push_tool(ToolCallDisplay {
                id: tool_call_id,
                tool_name: display_tool_name,
                arguments,
                result: None,
                stream_output: if private_browser_output {
                    String::new()
                } else {
                    buffered_tokens
                },
                error: None,
                phase: "running".to_string(),
            });
        }
        self.chat.note_update();
    }
}

impl ChatState {
    fn push_tool(&mut self, tool: ToolCallDisplay) {
        let block_id = tool_block_id(self.ensure_current_turn_id(), &tool.id);
        self.register_block(block_id);
        self.current_tool_calls.push(tool);
    }
}

struct TerminalToolDisplay {
    activity_name: String,
    private_download: bool,
    unresolved_browser: bool,
}

impl App {
    fn terminal_tool_display(&mut self, id: &str) -> Option<TerminalToolDisplay> {
        if self.chat.run_status.phase.is_terminal()
            && !self.chat.run_status.tools.iter().any(|tool| tool.id == id)
        {
            return None;
        }
        let activity_name = self.terminal_tool_name(id).unwrap_or(id).to_owned();
        // A download needs the recorded browser name. An unclassified
        // browser action also stays hidden when only the event name is known.
        let tool = self.find_tool_mut(id, false);
        let action = tool.as_deref().and_then(ToolCallDisplay::download_action);
        Some(TerminalToolDisplay {
            private_download: action == Some(true)
                && tool.is_some_and(|t| is_browser_display_tool_name(&t.tool_name)),
            unresolved_browser: action.is_none() && is_browser_display_tool_name(&activity_name),
            activity_name,
        })
    }
}

impl TerminalToolDisplay {
    fn result_text(&self, id: &str, result: ToolResult) -> String {
        let name = self.activity_name.as_str();
        if self.private_download {
            browser_download_result_for_display(&result.result, result.success)
        } else if self.unresolved_browser {
            if result.success {
                "Browser result unavailable".into()
            } else {
                "Browser action failed".into()
            }
        } else if !result.success && is_browser_eval_tool_name(name) {
            "Browser page JavaScript failed".into()
        } else if !result.success && name == id {
            match tool_complete_result_for_display(name, &result.result, true).as_str() {
                "Browser options selected" | "Browser result unavailable" => {
                    "Browser result unavailable".into()
                }
                "Tool awaiting permission approval" => "Tool awaiting permission approval".into(),
                _ => "Tool failed".into(),
            }
        } else {
            tool_complete_result_for_display(name, &result.result, name == id)
        }
    }
    fn error_text(&self, id: &str, error: String) -> String {
        if self.private_download {
            "Browser download failed".into()
        } else if self.unresolved_browser {
            "Browser action failed".into()
        } else if is_browser_eval_tool_name(&self.activity_name) {
            "Browser page JavaScript failed".into()
        } else if self.activity_name == id {
            "Tool failed".into()
        } else {
            error
        }
    }
}

impl App {
    /// A failed ToolComplete replaces any provisional summary. ToolError
    /// supplies a diagnostic alongside the summary the UI already has.
    pub(super) fn on_tool_end(&mut self, id: String, outcome: Result<ToolResult, String>) {
        self.chat.unclassified_tool_tokens.remove(&id);
        let Some(display) = self.terminal_tool_display(&id) else {
            return;
        };
        let succeeded = outcome.as_ref().is_ok_and(|r| r.success);
        let completed = outcome.is_ok();
        let text = match outcome {
            Ok(result) => display.result_text(&id, result),
            Err(error) => display.error_text(&id, error),
        };
        if self
            .chat
            .run_status
            .tool_finished(id.clone(), succeeded, Some(text.clone()))
        {
            let name = display.activity_name;
            let (level, message) = if succeeded {
                (NoticeLevel::Info, format!("Tool {name} [{id}] completed"))
            } else {
                (
                    NoticeLevel::Error,
                    format!("Tool {name} [{id}] failed: {text}"),
                )
            };
            self.record_activity(ActivityKind::Tool, level, message);
        }
        let phase = if succeeded { "complete" } else { "error" };
        if let Some(tool) = self.find_tool_mut(&id, true) {
            // A lifecycle diagnostic or a reused provider id can arrive after
            // a terminal card. Never attach the next payload to that card.
            if !tool.is_terminal() {
                if succeeded {
                    tool.result = Some(text);
                    tool.error = None;
                } else {
                    if completed {
                        tool.result = None;
                    }
                    tool.error = Some(text);
                }
                tool.phase = phase.to_owned();
            }
        } else {
            // Out-of-order completion without a corresponding ToolStart.
            let (result, error) = if succeeded {
                (Some(text), None)
            } else {
                (None, Some(text))
            };
            self.chat.push_tool(ToolCallDisplay {
                id: id.clone(),
                tool_name: "unknown".into(),
                arguments: String::new(),
                result,
                error,
                stream_output: String::new(),
                phase: phase.into(),
            });
        }
        self.retire_terminal_tool(&id);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LiveOutput {
    Text,
    Evaluation,
    Download,
    BrowserWithoutAction,
}

impl LiveOutput {
    fn classify(name: &str, tool: Option<&ToolCallDisplay>) -> Self {
        if is_browser_eval_tool_name(name) {
            return Self::Evaluation;
        }
        if !is_browser_display_tool_name(name) {
            return Self::Text;
        }
        match tool.and_then(ToolCallDisplay::download_action) {
            Some(true) => Self::Download,
            Some(false) => Self::Text,
            None => Self::BrowserWithoutAction,
        }
    }

    fn labels(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::Evaluation => Some((
                "Browser page JavaScript activity",
                "Browser page JavaScript failed",
            )),
            Self::Download => Some(("Browser download activity", "Browser download failed")),
            Self::BrowserWithoutAction => Some(("Browser activity", "Browser action failed")),
            Self::Text => None,
        }
    }
}

impl ToolCallDisplay {
    /// Missing or malformed action information must stay distinct from an
    /// ordinary browser action. Tokens may arrive before ToolStart.
    fn download_action(&self) -> Option<bool> {
        let args = serde_json::from_str::<serde_json::Value>(&self.arguments).ok()?;
        Some(args.get("action")?.as_str()? == "download")
    }

    fn apply_buffered_output(&mut self, private: bool, buffered: &str) {
        if private {
            self.stream_output.clear();
        } else {
            self.stream_output.push_str(buffered);
        }
    }
}

impl App {
    pub(super) fn on_tool_token(&mut self, id: String, content: String) {
        if self.chat.run_status.phase.is_terminal() {
            return;
        }
        self.chat.run_status.tool_token(id.clone());
        let name = self.terminal_tool_name(&id).map(str::to_owned);
        let current = self.find_tool_mut(&id, false);
        let missing = current.is_none();
        let output = name
            .as_deref()
            .map(|name| LiveOutput::classify(name, current.as_deref()));
        match output {
            Some(LiveOutput::Evaluation | LiveOutput::Download) => {
                if let Some(tool) = current {
                    tool.stream_output.clear();
                }
                self.chat.unclassified_tool_tokens.remove(&id);
            }
            Some(LiveOutput::Text) => {
                if let Some(tool) = current {
                    tool.stream_output.push_str(&content);
                }
            }
            None | Some(LiveOutput::BrowserWithoutAction) => {
                // Keep unclassified bytes out of rendered cards until the
                // name and any required browser action have arrived.
                self.chat
                    .unclassified_tool_tokens
                    .entry(id.clone())
                    .or_default()
                    .push_str(&content);
            }
        }
        if missing {
            self.begin_next_round_after_tools();
            self.chat.push_tool(ToolCallDisplay {
                id,
                tool_name: name.unwrap_or_else(|| "unknown".to_string()),
                arguments: String::new(),
                result: None,
                stream_output: if output == Some(LiveOutput::Text) {
                    content
                } else {
                    String::new()
                },
                error: None,
                phase: "streaming".to_string(),
            });
        }
        self.chat.note_update();
    }

    pub(super) fn on_tool_lifecycle(&mut self, mut progress: RunToolStatus, phase: String) {
        let output = LiveOutput::classify(
            &progress.name,
            self.find_tool_mut(&progress.id, false).as_deref(),
        );
        progress.name = tool_name_for_display(&progress.name);
        if let Some((summary, error)) = output.labels() {
            progress.summary = progress.summary.map(|_| summary.into());
            progress.error = progress.error.map(|_| error.into());
        }
        if !self.chat.run_status.tool_lifecycle(&progress) {
            return;
        }
        let RunToolStatus {
            id,
            name,
            elapsed_ms,
            summary,
            error,
            ..
        } = progress;
        // Only an eval identity can narrow the output policy. An ordinary
        // lifecycle frame cannot authorize printing a later raw payload.
        if output == LiveOutput::Evaluation {
            self.chat.live_tool_names.insert(id.clone(), name.clone());
        } else if self
            .chat
            .live_tool_names
            .get(&id)
            .is_some_and(|known| known != &name)
        {
            self.chat.live_tool_names.remove(&id);
        }
        let buffered = self
            .chat
            .unclassified_tool_tokens
            .remove(&id)
            .unwrap_or_default();
        let detail = elapsed_ms
            .map(|ms| format!(" ({ms}ms)"))
            .unwrap_or_default();
        let failure = error
            .as_deref()
            .map(|e| format!(": {e}"))
            .unwrap_or_default();
        self.record_activity(
            ActivityKind::Tool,
            if error.is_some() {
                NoticeLevel::Error
            } else {
                NoticeLevel::Info
            },
            format!("Tool {name} [{id}]: {phase}{detail}{failure}"),
        );
        if let Some(tool) = self.find_tool_mut(&id, true) {
            // Supplementary phases must not change a terminal card's icon.
            if !tool.is_terminal() {
                if tool.tool_name == "unknown" {
                    tool.tool_name = name;
                }
                tool.apply_buffered_output(output != LiveOutput::Text, &buffered);
                tool.phase = phase;
                if summary.is_some() {
                    tool.result = summary;
                }
                if error.is_some() {
                    tool.error = error;
                }
            }
        } else if output == LiveOutput::Text && !buffered.is_empty() {
            self.chat.unclassified_tool_tokens.insert(id, buffered);
        }
        self.chat.note_update();
    }
}

impl App {
    /// Find the in-progress tool call matching `tool_call_id`. Tool events are
    /// paired by this server-assigned id rather than list position/name so
    /// that parallel tool calls (multiple in-flight at once) each get their
    /// own Complete/Error/Lifecycle update instead of clobbering whichever
    /// entry happens to be last in the list.
    fn terminal_tool_name(&self, tool_call_id: &str) -> Option<&str> {
        self.chat
            .live_tool_names
            .get(tool_call_id)
            .map(String::as_str)
            .filter(|name| *name != "unknown")
    }

    fn retire_terminal_tool(&mut self, tool_call_id: &str) {
        // Replay identity applies only to the unfinished call. A provider may reuse the ID.
        self.chat.replay_tool_ids.remove(tool_call_id);
        self.chat.live_tool_names.remove(tool_call_id);
        self.chat.child_start_intents.remove(tool_call_id);
        self.chat.note_update();
    }

    fn find_tool_mut(
        &mut self,
        tool_call_id: &str,
        include_terminal_current: bool,
    ) -> Option<&mut ToolCallDisplay> {
        if let Some(index) = self.chat.current_tool_calls.iter().position(|tool| {
            tool.id == tool_call_id && (include_terminal_current || !tool.is_terminal())
        }) {
            return self.chat.current_tool_calls.get_mut(index);
        }
        if !self.chat.replay_tool_ids.contains(tool_call_id) {
            return None;
        }
        self.chat.messages.iter_mut().rev().find_map(|message| {
            message
                .tool_calls
                .iter_mut()
                .find(|tool| tool.id == tool_call_id && !tool.is_terminal())
        })
    }
}
