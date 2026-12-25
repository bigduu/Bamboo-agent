use async_trait::async_trait;
use bamboo_agent_core::{Tool, ToolCtx, ToolError, ToolOutcome};
use serde::Deserialize;
use serde_json::json;

use super::exec_command::{
    owned_exec, owner_session, poll_result, read_retained_output, yield_duration,
};

const MAX_INPUT_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteStdinArgs {
    session_id: String,
    command_id: Option<u64>,
    #[serde(default)]
    chars: String,
    yield_time_ms: Option<u64>,
    max_output_tokens: Option<usize>,
    output_offset: Option<u64>,
    #[serde(default)]
    eof: bool,
}

/// Send input to an owned exec session or read from its output cursor.
/// Empty input waits once for the requested bounded interval.
#[derive(Default)]
pub struct WriteStdinTool;

impl WriteStdinTool {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl Tool for WriteStdinTool {
    fn name(&self) -> &str {
        "write_stdin"
    }

    fn description(&self) -> &str {
        "Continue a process started by this session's exec_command using its returned session_id. Omit chars or pass an empty string to wait up to yield_time_ms and read new output and status. Silence and exit_observed are advisory. Use terminal status and exit code to verify completion. If still running, decide whether to wait again, investigate, or stop it. When stdin_writable=true, nonempty chars sends exact bytes and eof=true closes the input pipe. Polling remains available after EOF. A lone Ctrl-C (\\u0003) stops the process. When exec_command returns output_log, use output_offset with its session_id to read the retained log without advancing the regular output cursor."
    }

    fn parameters_schema(&self) -> serde_json::Value {
        json!({"type":"object","properties":{
            "session_id":{"type":"string","description":"Handle returned by exec_command in this same session"},
            "chars":{"type":"string","description":"Exact stdin bytes; empty or omitted waits/polls. A lone Ctrl-C stops the process"},
            "yield_time_ms":{"type":"integer","description":"Wait before yielding again, default 10000, clamped to 250..30000 ms"},
            "max_output_tokens":{"type":"integer","description":"Output string budget, default 2000, capped at 8192; four JSON-encoded bytes per token including quotes and escapes. Status/session/exit metadata is additional"},
            "eof":{"type":"boolean","description":"Close the stdin pipe after sending chars"},
            "output_offset":{"type":"integer","minimum":0,"description":"Immediately read a retained log page at this normalized UTF-8 byte offset, starting at output_log.start_offset. Use output_log.next_offset for the next page while it is below output_log.end_offset. If a page cannot advance, increase the page or session output budget. Omit stdin, EOF and yield arguments for log reads."}
        },"required":["session_id"],"additionalProperties":false})
    }

    async fn invoke(
        &self,
        args: serde_json::Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        let parsed: WriteStdinArgs = serde_json::from_value(args).map_err(|error| {
            ToolError::InvalidArguments(format!("Invalid write_stdin args: {error}"))
        })?;
        let owner = owner_session(&ctx)?;
        if let Some(offset) = parsed.output_offset {
            if !parsed.chars.is_empty() || parsed.eof || parsed.yield_time_ms.is_some() {
                return Err(ToolError::InvalidArguments(
                    "output_offset cannot be combined with chars, eof, or yield_time_ms".into(),
                ));
            }
            return read_retained_output(
                owner,
                &parsed.session_id,
                parsed.command_id,
                offset,
                parsed.max_output_tokens,
            )
            .await;
        }
        let shell = owned_exec(owner, &parsed.session_id)
            .ok_or_else(|| {
                ToolError::Execution("Exec session not found or not owned by this session (unread completed results expire after five minutes; handles do not survive Host restart)".into())
            })?;
        if parsed.chars.len() > MAX_INPUT_BYTES {
            return Err(ToolError::InvalidArguments(
                "chars exceeds 65536 bytes".into(),
            ));
        }
        let state = shell.polled.as_ref().expect("validated exec session");
        // Serialize writes and the implicit output cursor, including callers
        // that already obtained an Arc while another poll was completing.
        let _interaction = state.interaction.lock().await;
        state.check_command(owner, parsed.command_id, false)?;
        let empty_poll = parsed.chars.is_empty() && !parsed.eof;
        if !empty_poll {
            state.reset_poll_advisory().await;
        }
        let mut wait_ms = yield_duration(parsed.yield_time_ms);
        if parsed.chars == "\u{3}" {
            if state.is_headless() {
                if !shell.request_owned_exec_stop() {
                    return Err(ToolError::Execution(
                        "Could not confirm stop of this command group. Poll its exact handle to check the terminal result.".into(),
                    ));
                }
            } else {
                shell.kill().await.map_err(ToolError::Execution)?;
            }
        } else if !parsed.chars.is_empty() {
            if let Err(error) = shell.write_stdin(&parsed.chars, false).await {
                // A failed write may race process exit or output-pump drain.
                // Wait once without consuming output, then keep polling an
                // observed exit even if its captured result is not final yet.
                shell.wait_for_polled_output(wait_ms).await;
                if !state.is_complete().await && !state.process_exited() {
                    return Err(ToolError::Execution(error));
                }
                wait_ms = 0;
            } else {
                state.reset_empty_readouts().await;
            }
        }
        if parsed.eof {
            shell.close_stdin().await;
            state.reset_empty_readouts().await;
        }
        Ok(poll_result(&shell, wait_ms, parsed.max_output_tokens, empty_poll).await)
    }
}
