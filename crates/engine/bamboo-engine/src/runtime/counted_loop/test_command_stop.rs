use std::{path::Path, sync::Mutex};

use bamboo_agent_core::{tools::ToolExecutor, ToolResult};
use bamboo_tools::tools::exec_command::ShellWorkspace;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

const MAX_TEST_COMMAND_BYTES: usize = 4 * 1024;
const MAX_SHELL_HANDLE_BYTES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestCommandStop {
    pub command_sha256: String,
    pub last_observation: Option<TestCommandStopObservation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestCommandStopObservation {
    pub iteration: u32,
    pub outcome: TestCommandStopOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum TestCommandStopOutcome {
    NotObserved,
    Pending,
    Exited { exit_code: i32 },
    Unavailable,
}

impl TestCommandStopOutcome {
    pub(super) fn passed(self) -> bool {
        matches!(self, Self::Exited { exit_code: 0 })
    }
}

pub(super) fn command_sha256(command: &str) -> Option<String> {
    (!command.trim().is_empty()
        && command.len() <= MAX_TEST_COMMAND_BYTES
        && !command.contains('\0'))
    .then(|| hex::encode(Sha256::digest(command.as_bytes())))
}

pub(super) fn valid_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

pub(super) fn workspace(path: &str) -> bool {
    path.len() <= 4 * 1024 && Path::new(path).is_absolute()
}

pub(crate) enum Invocation {
    Start { directory: Option<String> },
    Poll(String),
}

/// Internal observation of the native tool response before output compression.
pub(crate) struct TestShellReceipt {
    pub(crate) invocation: Invocation,
    pub(crate) outcome: TestCommandStopOutcome,
    pub(crate) pending_handle: Option<String>,
}

#[derive(Deserialize)]
struct ShellReply {
    status: String,
    exit_code: Option<i32>,
    session_id: Option<String>,
    error: Option<String>,
}

fn shell_handle(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_SHELL_HANDLE_BYTES
}

pub(crate) fn capture(
    digest: &str,
    session_id: &str,
    name: &str,
    arguments: &Value,
    tools: &dyn ToolExecutor,
    result: Option<&ToolResult>,
) -> Option<TestShellReceipt> {
    // Counted loops retain their original default-directory contract.
    if name == "exec_command"
        && ((!arguments["workdir"].is_null() && arguments["workdir"] != ".")
            || arguments["cmd"]
                .as_str()
                .and_then(command_sha256)
                .as_deref()
                != Some(digest))
    {
        return None;
    }
    capture_native(session_id, name, arguments, tools, result)
}

/// Inspect the original native response before compression and projection.
pub(crate) fn capture_native(
    session_id: &str,
    name: &str,
    arguments: &Value,
    tools: &dyn ToolExecutor,
    result: Option<&ToolResult>,
) -> Option<TestShellReceipt> {
    if !tools
        .exact_tool_owner(name)
        .is_some_and(|owner| owner.local_tool_is_native_builtin(name))
    {
        return None;
    }
    if result
        .is_some_and(|result| result.display_preference.as_deref() == Some("request_permissions"))
    {
        return None;
    }
    let invocation = match name {
        "exec_command" => {
            let bound = ShellWorkspace::bound_default_directory(session_id);
            let directory = match &arguments["workdir"] {
                Value::Null => bound,
                Value::String(path) if path == "." => bound,
                Value::String(path) => {
                    Some(ShellWorkspace::resolve_directory(bound.as_deref()?, path)?)
                }
                _ => return None,
            };
            Invocation::Start {
                directory: directory
                    .as_deref()
                    .map(bamboo_config::paths::path_to_display_string),
            }
        }
        "write_stdin" if arguments["output_offset"].is_null() => {
            let handle = arguments["session_id"]
                .as_str()
                .filter(|handle| shell_handle(handle))?;
            Invocation::Poll(handle.to_owned())
        }
        _ => return None,
    };
    let reply: Option<ShellReply> = result
        .filter(|result| result.success)
        .and_then(|result| serde_json::from_str(&result.result).ok());
    let (outcome, pending_handle) = match reply {
        Some(ShellReply {
            status,
            session_id: Some(handle),
            error: None,
            ..
        }) if status == "running" && shell_handle(&handle) => {
            (TestCommandStopOutcome::Pending, Some(handle))
        }
        Some(ShellReply {
            status,
            exit_code: Some(exit_code),
            error: None,
            ..
        }) if status == "completed" => (TestCommandStopOutcome::Exited { exit_code }, None),
        _ => (TestCommandStopOutcome::Unavailable, None),
    };
    Some(TestShellReceipt {
        invocation,
        outcome,
        pending_handle,
    })
}

struct Attempt {
    iteration: u32,
    workspace: Option<String>,
    outcome: TestCommandStopOutcome,
    pending_handle: Option<String>,
}

/// Bound to one registered live owner. Only evaluated observations enter LoopState.
#[derive(Default)]
pub(super) struct TestCommandTracker(Mutex<Option<Attempt>>);

impl TestCommandTracker {
    pub(super) fn record(
        &self,
        iteration: u32,
        workspace: Option<&str>,
        receipt: TestShellReceipt,
    ) {
        let mut current = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let (outcome, pending_handle) = match receipt.invocation {
            Invocation::Start { directory } => {
                if workspace.is_some() && directory.as_deref() == workspace {
                    (receipt.outcome, receipt.pending_handle)
                } else {
                    (TestCommandStopOutcome::Unavailable, None)
                }
            }
            Invocation::Poll(handle) => {
                if !current.as_ref().is_some_and(|attempt| {
                    attempt.iteration == iteration
                        && attempt.workspace.as_deref() == workspace
                        && attempt.pending_handle.as_deref() == Some(handle.as_str())
                }) {
                    return;
                }
                // A failed poll may leave the process available for another
                // attempt. Only its terminal receipt consumes this binding.
                let terminal = matches!(receipt.outcome, TestCommandStopOutcome::Exited { .. });
                (receipt.outcome, (!terminal).then_some(handle))
            }
        };
        *current = Some(Attempt {
            iteration,
            workspace: workspace.map(str::to_owned),
            outcome,
            pending_handle,
        });
    }

    pub(super) fn observe(
        &self,
        iteration: u32,
        workspace: Option<&str>,
    ) -> TestCommandStopOutcome {
        let mut current = self.0.lock().unwrap_or_else(|error| error.into_inner());
        match current
            .take()
            .filter(|attempt| attempt.iteration == iteration)
        {
            Some(attempt) if attempt.workspace.as_deref() == workspace => attempt.outcome,
            Some(_) => TestCommandStopOutcome::Unavailable,
            None => TestCommandStopOutcome::NotObserved,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_success_in_another_directory_is_unavailable() {
        let tracker = TestCommandTracker::default();
        let pass = || TestShellReceipt {
            invocation: Invocation::Start {
                directory: Some("/workspace/original".into()),
            },
            outcome: TestCommandStopOutcome::Exited { exit_code: 0 },
            pending_handle: None,
        };
        tracker.record(1, Some("/workspace/current"), pass());
        assert_eq!(
            tracker.observe(1, Some("/workspace/current")),
            TestCommandStopOutcome::Unavailable
        );

        tracker.record(2, Some("/workspace/original"), pass());
        assert_eq!(
            tracker.observe(2, Some("/workspace/current")),
            TestCommandStopOutcome::Unavailable
        );
    }

    #[test]
    fn a_pending_attempt_ignores_other_handles_and_ends_at_the_iteration_boundary() {
        let tracker = TestCommandTracker::default();
        let workspace = Some("/workspace");
        tracker.record(
            1,
            workspace,
            TestShellReceipt {
                invocation: Invocation::Start {
                    directory: workspace.map(str::to_owned),
                },
                outcome: TestCommandStopOutcome::Pending,
                pending_handle: Some("pending".into()),
            },
        );
        let poll = |handle: &str| TestShellReceipt {
            invocation: Invocation::Poll(handle.into()),
            outcome: TestCommandStopOutcome::Exited { exit_code: 0 },
            pending_handle: None,
        };
        tracker.record(1, workspace, poll("unrelated"));
        assert_eq!(
            tracker.observe(1, workspace),
            TestCommandStopOutcome::Pending
        );
        tracker.record(2, workspace, poll("pending"));
        assert_eq!(
            tracker.observe(2, workspace),
            TestCommandStopOutcome::NotObserved
        );
    }
}
