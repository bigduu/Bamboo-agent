use std::cmp::Reverse;

use bamboo_agent_core::{Message, Session};

use super::super::task_context::{TaskLoopContext, ToolCallRecord};

/// 构建用于 TaskList 评估的 messages
pub fn build_task_evaluation_messages(ctx: &TaskLoopContext, _session: &Session) -> Vec<Message> {
    evaluation_messages(ctx)
}

pub(super) fn evaluation_messages(ctx: &TaskLoopContext) -> Vec<Message> {
    let system_prompt = r#"You are a task progress evaluator. Review only in_progress ([/]) items using task evidence and recent tool results. Do not execute tasks.
For each supported status change, call update_task_item with item_id, status and brief notes explaining why.
- completed when the goal and all completion criteria are met. If criteria exist, list all criterion IDs (e.g. c1, c2) in criteria_met.
- blocked only when an issue the agent cannot resolve prevents progress. Identify the blocker.
Leave all other items unchanged. If no status changes, make no tool calls and reply only NO_CHANGE without explanation.
"#;

    // Nonempty lists already include the round header.
    let tasks = if ctx.items.is_empty() {
        let round = ctx.current_round + 1;
        match ctx.max_rounds {
            Some(max) => format!("## Current Task List (Round {round}/{max})"),
            None => format!("## Current Task List (Round {round})"),
        }
    } else {
        ctx.format_for_prompt()
    };
    let task_context = format!(
        "{}\n\n## Recent Tool Executions\n{}",
        tasks.trim_start(),
        format_recent_tools(ctx, 5),
    );
    vec![Message::system(system_prompt), Message::user(task_context)]
}

/// 格式化最近的 tool 调用（用于 context）
pub(super) fn format_recent_tools(ctx: &TaskLoopContext, limit: usize) -> String {
    let mut all_calls: Vec<(&str, &ToolCallRecord)> = Vec::new();

    for item in &ctx.items {
        for call in &item.tool_calls {
            all_calls.push((&item.description, call));
        }
    }

    all_calls.sort_by_key(|(_, call)| Reverse(call.timestamp));

    all_calls.truncate(limit);

    if all_calls.is_empty() {
        return "No tool executions yet.".to_string();
    }

    let mut output = String::new();
    for (index, (task_desc, call)) in all_calls.iter().enumerate() {
        output.push_str(&format!(
            "{}. [{}] Tool: {} ({})\n   Task: {}\n",
            index + 1,
            if call.success { "✓" } else { "✗" },
            call.tool_name,
            call.round + 1,
            task_desc
        ));
    }

    output
}
