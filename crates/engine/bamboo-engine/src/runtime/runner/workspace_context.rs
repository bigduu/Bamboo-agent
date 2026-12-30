//! Workspace context helpers used by the agent loop runner.

mod prompt;
mod workspace_update;

pub(super) use prompt::apply_workspace_path_to_session;

pub(super) use workspace_update::extract_workspace_path_from_tool_result;

#[cfg(test)]
mod tests;
