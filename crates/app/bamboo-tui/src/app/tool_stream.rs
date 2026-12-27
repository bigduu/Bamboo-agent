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
            if tool.phase != "complete" && tool.phase != "error" {
                tool.phase = "running".to_string();
            }
        } else {
            self.begin_next_round_after_tools();
            let turn_id = self.chat.ensure_current_turn_id();
            self.chat
                .register_block(tool_block_id(&turn_id, &tool_call_id));
            self.chat.current_tool_calls.push(ToolCallDisplay {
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

    pub(super) fn on_tool_complete(&mut self, tool_call_id: String, result: ToolResult) {
        self.chat.unclassified_tool_tokens.remove(&tool_call_id);
        let success = result.success;
        let TerminalToolDisplay {
            activity_name,
            private_download,
            unresolved_browser,
            typed_known,
        } = self.terminal_tool_display(&tool_call_id);
        let result = if private_download {
            browser_download_result_for_display(&result.result, success)
        } else if unresolved_browser {
            if success {
                "Browser result unavailable".to_string()
            } else {
                "Browser action failed".to_string()
            }
        } else if !success && is_browser_eval_tool_name(&activity_name) {
            "Browser page JavaScript failed".to_string()
        } else if !success && activity_name == tool_call_id {
            match tool_complete_result_for_display(&activity_name, &result.result, true).as_str() {
                "Browser options selected" | "Browser result unavailable" => {
                    "Browser result unavailable".to_string()
                }
                "Tool awaiting permission approval" => {
                    "Tool awaiting permission approval".to_string()
                }
                _ => "Tool failed".to_string(),
            }
        } else {
            tool_complete_result_for_display(
                &activity_name,
                &result.result,
                activity_name == tool_call_id,
            )
        };
        if self.chat.run_status.phase.is_terminal() && !typed_known {
            return;
        }
        if self
            .chat
            .run_status
            .tool_finished(tool_call_id.clone(), success, Some(result.clone()))
        {
            self.record_activity(
                ActivityKind::Tool,
                if success {
                    NoticeLevel::Info
                } else {
                    NoticeLevel::Error
                },
                if success {
                    format!("Tool {activity_name} [{tool_call_id}] completed")
                } else {
                    format!("Tool {activity_name} [{tool_call_id}] failed: {result}")
                },
            );
        }
        match self.find_tool_mut(&tool_call_id, true) {
            Some(tc) => {
                if matches!(tc.phase.as_str(), "complete" | "error") {
                    // A lifecycle error has already projected its
                    // diagnostic. The next terminal event may also
                    // reuse an old provider ID, so never copy its
                    // new payload into a terminal card.
                } else if success {
                    tc.result = Some(result);
                    tc.error = None;
                    tc.phase = "complete".to_string();
                } else {
                    tc.result = None;
                    tc.error = Some(result);
                    tc.phase = "error".to_string();
                }
            }
            None => {
                // No matching ToolStart (dropped/out-of-order) — surface it
                // defensively instead of silently losing the result.
                let (stored_result, stored_error, phase) = if success {
                    (Some(result), None, "complete")
                } else {
                    (None, Some(result), "error")
                };
                let turn_id = self.chat.ensure_current_turn_id();
                self.chat.current_tool_calls.push(ToolCallDisplay {
                    id: tool_call_id.clone(),
                    tool_name: "unknown".to_string(),
                    arguments: String::new(),
                    result: stored_result,
                    stream_output: String::new(),
                    error: stored_error,
                    phase: phase.to_string(),
                });
                self.chat
                    .register_block(tool_block_id(&turn_id, &tool_call_id));
            }
        }
        self.retire_terminal_tool(&tool_call_id);
    }

    pub(super) fn on_tool_error(&mut self, tool_call_id: String, error: String) {
        self.chat.unclassified_tool_tokens.remove(&tool_call_id);
        let TerminalToolDisplay {
            activity_name,
            private_download,
            unresolved_browser,
            typed_known,
        } = self.terminal_tool_display(&tool_call_id);
        if self.chat.run_status.phase.is_terminal() && !typed_known {
            return;
        }
        let error = if private_download {
            "Browser download failed".to_string()
        } else if unresolved_browser {
            "Browser action failed".to_string()
        } else if is_browser_eval_tool_name(&activity_name) {
            "Browser page JavaScript failed".to_string()
        } else if activity_name == tool_call_id {
            "Tool failed".to_string()
        } else {
            error
        };
        if self
            .chat
            .run_status
            .tool_finished(tool_call_id.clone(), false, Some(error.clone()))
        {
            self.record_activity(
                ActivityKind::Tool,
                NoticeLevel::Error,
                format!("Tool {activity_name} [{tool_call_id}] failed: {error}"),
            );
        }
        match self.find_tool_mut(&tool_call_id, true) {
            Some(tc) => {
                if !matches!(tc.phase.as_str(), "complete" | "error") {
                    tc.error = Some(error);
                    tc.phase = "error".to_string();
                }
            }
            None => {
                let turn_id = self.chat.ensure_current_turn_id();
                self.chat.current_tool_calls.push(ToolCallDisplay {
                    id: tool_call_id.clone(),
                    tool_name: "unknown".to_string(),
                    arguments: String::new(),
                    result: None,
                    stream_output: String::new(),
                    error: Some(error),
                    phase: "error".to_string(),
                });
                self.chat
                    .register_block(tool_block_id(&turn_id, &tool_call_id));
            }
        }
        self.retire_terminal_tool(&tool_call_id);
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
            let turn_id = self.chat.ensure_current_turn_id();
            self.chat.current_tool_calls.push(ToolCallDisplay {
                id: tool_call_id.clone(),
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
            self.chat
                .register_block(tool_block_id(&turn_id, &tool_call_id));
        }
        self.chat.note_update();
    }
}
