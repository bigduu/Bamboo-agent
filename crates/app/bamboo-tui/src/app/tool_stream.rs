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
            if private_browser_output {
                tool.stream_output.clear();
            } else {
                tool.stream_output.push_str(&buffered_tokens);
            }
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

    pub(super) fn on_tool_token(&mut self, tool_call_id: String, content: String) {
        if self.chat.run_status.phase.is_terminal() {
            return;
        }
        self.chat.run_status.tool_token(tool_call_id.clone());
        let known_name = self.terminal_tool_name(&tool_call_id).map(str::to_string);
        let browser_action = self
            .find_tool_mut(&tool_call_id, false)
            .and_then(|tool| serde_json::from_str::<serde_json::Value>(&tool.arguments).ok())
            .and_then(|args| {
                args.get("action")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            });
        let known_browser = known_name
            .as_deref()
            .is_some_and(is_browser_display_tool_name);
        let private_download = known_browser && browser_action.as_deref() == Some("download");
        let unresolved_browser = known_browser && browser_action.is_none();
        let known_ordinary = known_name
            .as_deref()
            .is_some_and(|name| !is_browser_eval_tool_name(name))
            && !private_download
            && !unresolved_browser;
        if known_name.as_deref().is_some_and(is_browser_eval_tool_name) || private_download {
            self.chat.unclassified_tool_tokens.remove(&tool_call_id);
            if let Some(tool) = self.find_tool_mut(&tool_call_id, false) {
                tool.stream_output.clear();
            }
        } else if known_name.is_some() && !unresolved_browser {
            if let Some(tool) = self.find_tool_mut(&tool_call_id, false) {
                tool.stream_output.push_str(&content);
            }
        } else {
            // A token with no current-round name may belong to a
            // browser_eval whose ToolStart was delayed or lost. Keep
            // it outside all rendered cards until a name arrives.
            self.chat
                .unclassified_tool_tokens
                .entry(tool_call_id.clone())
                .or_default()
                .push_str(&content);
        }
        if self.find_tool_mut(&tool_call_id, false).is_none() {
            self.begin_next_round_after_tools();
            self.chat.push_tool(ToolCallDisplay {
                id: tool_call_id,
                tool_name: known_name.unwrap_or_else(|| "unknown".to_string()),
                arguments: String::new(),
                result: None,
                stream_output: if known_ordinary {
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
}

impl ChatState {
    fn push_tool(&mut self, tool: ToolCallDisplay) {
        let block_id = tool_block_id(self.ensure_current_turn_id(), &tool.id);
        self.register_block(block_id);
        self.current_tool_calls.push(tool);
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
