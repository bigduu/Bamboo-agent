use bamboo_agent_core::tools::ToolResult;

mod error_path;
mod goal;
mod success_path;
mod workspace;

pub(super) enum TaskProgressResult {
    Ordinary,
    Skip,
    CommandOutcome(ToolResult),
}

impl TaskProgressResult {
    pub(super) fn result<'a>(&'a self, ordinary: &'a ToolResult) -> Option<&'a ToolResult> {
        match self {
            Self::Ordinary => Some(ordinary),
            Self::Skip => None,
            Self::CommandOutcome(result) => Some(result),
        }
    }
}

pub(super) use success_path::handle_successful_tool_result;

pub(super) use error_path::handle_tool_execution_error;
