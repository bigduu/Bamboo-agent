//! Shared SubAgent definition, excluding the Host-specific Project wait.
//! Provider projections apply only to the unchanged built-in.

use bamboo_agent_core::tools::ToolSchema;
use serde_json::{json, Value};

pub fn parameters() -> Value {
    json!({
        "type": "object", "additionalProperties": false,
        "properties": {
            "max_total_secs":{"type":"integer","minimum":1,"maximum":u32::MAX,"description":"Shorten new local chat Worker runtime only. Idle timeout unchanged."},
            "write_paths":{"type":"array","minItems":1,"maxItems":16,"items":{"type":"string","maxLength":512},"description":"Omit for read-only tasks. New Worker write paths only, relative to workspace. Overlap defers launch. No permission grant."},
            "intent": {"type":"string", "enum":["chat","inspect","control","ask_parent","wait"], "description":"Default chat. Child waits use only intent=wait and optional target. ask_parent pauses for a direct parent reply to the question in message."},
            "target": {"type":"string", "description":"Child ActorId. For related chat copy prior/... and omit role. Omit to create or wait for all. Control needs ID. Use write_stdin for exec_command session_id."},
            "role": {
                "type": "string",
                "description": concat!(
                    "New chat. Omit for worker (no builtin role is implicitly selected). ",
                    "Exact Project/Global/builtin name. Invalid or duplicate profiles fail closed. ",
                    "Unmatched labels lack profile limits. Profiles set model, prompt and tools. ",
                    "Named local roles are leaves by default. explorer reads only, implementer edits. Use reviewer for independent review. ",
                    "Roles can use shell tools when permitted by the runtime. ",
                    "Use what the runtime exposes to the child.",
                )
            },
            "model": {"type":"string", "maxLength":256, "description":"New built-in Worker only. Omit target, role, reply_to. Copy provider:model from inspect message=models. Unavailable or profile-managed routes fail before launch. Keep choice on rejection."},
            "reasoning_effort": {"type":"string", "enum":["none","low","medium","high","xhigh","max"], "description":"Only with explicit model."},
            "message": {"type":"string", "description":"First task or follow-up. Give paths, evidence, exact reply fields for that part only. Preserve order and delimiters. Control cancel/retry. Inspect child: overview, diagnostics, messages, message, result, error. Untargeted: models, tree (Root or Host-routed Child subtree), forced_permission_audit (Root only). Stored model_ref/reasoning_effort do not prove inference. If clipped repeat inspect once unchanged (full_result 32 KiB). Page {view,cursor}: same view, unchanged next_cursor. Never decode. Tree change invalidates cursors. message_id only for view=message: required first, optional match later."},
            "reply_to": {"type":"string", "description":"Parent chat with exact pending ParentRequest ID. Omit target and role. Use approve_once/deny for forced permission, short text for clarification. Host checks kind, lineage, Project and deadline."}
        }
    })
}

pub fn description() -> &'static str {
    concat!(
        "Delegate bounded parallel or context-heavy work to durable children. ",
        "Prefer matching reusable_targets for follow-ups. ",
        "For new children use default workers (omit role) for subprojects needing a team or handoffs (fresh team_board key when authorized). Use role=explorer for independent read-only investigation. Pass assigned paths directly without directory probes or board setup. ",
        "Ordinary Sessions handle simple work. Trusted Supervisors delegate all execution, keeping orchestration and necessary reads. ",
        "Supervisors lacking authorized workers report blockers without self-execution or unchanged retries. ",
        "Each child uses only tools and permissions exposed to it by the runtime. Explicitly authorize nested delegation within scope. ",
        "Shared worktree. Missing or policy-redirected workspaces block creation. ",
        "Other checkouts/Roots need separate Host authorization. Never pass host, physical worker or mailbox IDs. ",
        "Check each assignment receipt and match follow-up actor_id to the intended Child. ",
        "Work first. Wait only for unfinished work. Completion resumes parent. ",
        "Untargeted waits may signal work_available/results_available once per ready Task/new result even without a plan. ",
        "Inspect failed_targets. Use assignments for distinct matches and another eligible Worker for null targets. ",
        "Finished targets return now. Never poll already_delivered. Verify delivery separately. ",
        "For missing or clipped replies from a finished Child use intent=inspect with its target and message=result. Never guess.",
    )
}

const READ_DESCRIPTION: &str = concat!(
    "Delegate independent Reads in parallel. Send message alone to start a member unless a profile is requested. ",
    "Use exact paths, no probes, writes or nested delegation. Check receipts. Reuse actor_id as target for follow-ups. ",
    "Only authorized tools and workspaces. Completions resume you. Wait only for unfinished work. ",
    "For missing replies inspect target with message=result unless Host handles redelivery. Never guess."
);

/// Verify the entire schema after capability filtering. Keep every
/// parameter, bound, enum and required field, including recovery operations.
/// Unknown extensions and custom instructions stay byte-for-byte intact.
pub(crate) fn compact_read(schema: &mut ToolSchema) -> bool {
    let function = &mut schema.function;
    if schema.schema_type != "function"
        || function.name != "SubAgent"
        || function.description != description()
        || function.parameters != parameters()
    {
        return false;
    }
    function.description = READ_DESCRIPTION.into();
    let fields = &mut function.parameters["properties"];
    for (key, text) in [
        ("intent", "Default chat. For wait send only intent and optional target."),
        ("target", "Child ActorId. Omit to start a new child. Never use Host or mailbox IDs."),
        ("role", "Omit for worker. Use reviewer for independent review. Unmatched names have no profile limits."),
        ("model", "New worker only. Copy provider:model from inspect models, omit target, role and reply_to."),
        ("message", "Complete assignment or correction, inspect view, or control cancel/retry."),
        ("reply_to", "Exact pending ParentRequest ID. Omit role and target. Host checks authority."),
        ("write_paths", "Omit for read-only tasks. No permission grant."),
    ] {
        fields[key]["description"] = json!(text);
    }
    true
}

const UPDATE_DESCRIPTION: &str = "Send the authorized read-only follow-up to the verified owner. The host checks the target and waits.";
const OPENING_DESCRIPTION: &str = "Start two separate read-only chats in parallel. One message per call. Host checks permissions, supplies the report format and waits.";

/// A blank root with exactly two explicit delegations has no existing
/// targets to inspect, reply to or steer. Present only new-chat arguments
/// on that first request. A verified update has its own projection below.
/// The actual executor and its authorization checks are unchanged.
pub(crate) fn project_dispatch(session: &bamboo_domain::Session, schema: &mut ToolSchema) -> bool {
    if !compact_read(schema) {
        return false;
    }
    if let Some(files) = opening_pair(session) {
        schema.function.description = OPENING_DESCRIPTION.into();
        let params = &mut schema.function.parameters;
        params["properties"]
            .as_object_mut()
            .expect("checked built-in schema")
            .retain(|key, _| matches!(key.as_str(), "message" | "role" | "max_total_secs"));
        params["properties"]["message"]["description"] =
            json!("Exact filename and short extraction rule. Keep any required prefix.");
        if let Some(messages) = super::team_review::opening_messages(session, &files) {
            params["properties"]["message"]["enum"] = json!(messages);
            params["properties"]["message"]["description"] =
                json!("One complete assignment. Use each value exactly once without adding text.");
        }
        params["required"] = json!(["message"]);
    } else if let Some(Ok(review)) = super::team_review::Review::current(session) {
        if let Some((actor, message)) = review.pending_update(session) {
            schema.function.description = UPDATE_DESCRIPTION.into();
            let params = &mut schema.function.parameters;
            params["properties"]
                .as_object_mut()
                .expect("checked built-in schema")
                .retain(|key, _| matches!(key.as_str(), "target" | "message"));
            params["properties"]["target"]["enum"] = json!([actor]);
            params["properties"]["message"]["enum"] = json!([message]);
            params["properties"]["target"]["description"] = json!("Original owner actor_id.");
            params["properties"]["message"]["description"] =
                json!("Follow-up tag, filename and requested operation.");
            params["required"] = json!(["target", "message"]);
        }
    }
    true
}

fn opening_pair(session: &bamboo_domain::Session) -> Option<Vec<&str>> {
    use bamboo_domain::{Role, SessionCallerReference};
    let (input, history) = session.messages.split_last()?;
    if !SessionCallerReference::from(session).is_ordinary_root()
        || session.has_runtime_wait()
        || session.is_project_manager_session()
        || input.role != Role::User
        || input.compressed
        || input.compression_level != 0
        || input.compressed_by_event_id.is_some()
        || input.content_parts.as_ref().is_some_and(|p| !p.is_empty())
        || history.iter().any(|m| m.role != Role::System)
        || input.content.len() > 8192
    {
        return None;
    }
    let text = input.content.to_ascii_lowercase();
    if !(text.contains("派出两名独立成员") || text.contains("start two new"))
        || [
            "model",
            "provider",
            "inspect",
            "control",
            "reply_to",
            "target",
            "max_total",
            "reasoning",
            "effort",
            "reuse",
            "existing",
            "模型",
            "供应商",
            "推理",
            "已有",
            "复用",
            "重用",
            "现有",
            "已创建",
            "查询",
            "重试",
            "取消",
            "配置",
            "列出成员",
        ]
        .iter()
        .any(|s| text.contains(s))
    {
        return None;
    }
    super::delivery::dispatch_files(session, false)
}

/// Only for the built-in, closed two-message launch projection. A JSON
/// enum constrains one invocation but cannot ensure coverage across calls.
/// Do not reinterpret open-ended messages, control or follow-up actions.
pub(crate) fn opening_coverage(
    wire: &[ToolSchema],
    calls: &[bamboo_domain::ToolCall],
) -> Option<bool> {
    let [schema] = wire else { return None };
    let tool = &schema.function;
    if tool.name != "SubAgent" || tool.description != OPENING_DESCRIPTION {
        return None;
    }
    let [left, right] = tool.parameters["properties"]["message"]["enum"]
        .as_array()?
        .as_slice()
    else {
        return None;
    };
    if left == right || !left.is_string() || !right.is_string() || calls.len() != 2 {
        return None;
    }
    let mut covered = [false; 2];
    for call in calls {
        if call.function.name != tool.name || call.tool_type != "function" {
            return None;
        }
        let args = super::result_projection::unique_json(&call.function.arguments).ok()?;
        if !args
            .as_object()?
            .keys()
            .all(|k| matches!(k.as_str(), "message" | "role" | "max_total_secs"))
        {
            return None;
        }
        let message = args.get("message")?;
        let slot = [left, right].iter().position(|&choice| choice == message)?;
        covered[slot] = true;
    }
    Some(covered == [true, true])
}

pub(crate) fn is_read_projection(wire: &[ToolSchema]) -> bool {
    matches!(wire, [tool] if tool.function.name == "SubAgent" && matches!(tool.function.description.as_str(), READ_DESCRIPTION | OPENING_DESCRIPTION | UPDATE_DESCRIPTION))
}

/// Legacy sessions can have a metadata-only catalog chosen before the
/// round filter. Never hide a pin, activated workflow or explicit selection.
pub(crate) fn omits_suggestions(session: &bamboo_domain::Session, wire: &[ToolSchema]) -> bool {
    use bamboo_skills::runtime_metadata::{
        LOADED_SKILL_IDS_METADATA_KEY, SKILL_RUNTIME_PINNED_SNAPSHOT_KEY,
        SKILL_RUNTIME_SELECTION_SOURCE_KEY,
    };
    is_read_projection(wire)
        && session
            .metadata
            .get(SKILL_RUNTIME_SELECTION_SOURCE_KEY)
            .is_some_and(|v| v == "auto")
        && ![
            LOADED_SKILL_IDS_METADATA_KEY,
            SKILL_RUNTIME_PINNED_SNAPSHOT_KEY,
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY,
            "selected_skill_ids",
        ]
        .iter()
        .any(|k| session.metadata.contains_key(*k))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn original() -> ToolSchema {
        ToolSchema::function("SubAgent", description(), parameters())
    }

    fn rules(mut params: Value) -> Value {
        for field in params["properties"].as_object_mut().unwrap().values_mut() {
            field.as_object_mut().unwrap().remove("description");
        }
        params
    }

    #[test]
    fn role_guidance_distinguishes_profiles_from_labels_within_budget() {
        let mut agent = original();
        for (compact, budget) in [(false, 429), (true, 96)] {
            if compact {
                assert!(compact_read(&mut agent));
            }
            let role = agent.function.parameters["properties"]["role"]["description"]
                .as_str()
                .unwrap();
            assert!(role.len() <= budget);
            assert!(role.contains("Omit for worker"));
            assert!(role.contains("Use reviewer for independent review"));
            assert!(role.contains("Unmatched") && role.contains("profile limits"));
            assert!(!role.contains("independent-reviewer"));
        }
    }

    #[test]
    fn branch_reply_format_is_guidance_only_on_full_chat() {
        let mut agent = original();
        let marker = "exact reply fields for that part only. Preserve order and delimiters.";
        let message = &agent.function.parameters["properties"]["message"];
        assert_eq!(message["type"], "string");
        assert!(message["description"].as_str().unwrap().contains(marker));
        assert!(message.get("enum").is_none());
        assert!(message.get("maxLength").is_none());

        // The Host handles the special read-only report format. Do not ask
        // the dispatcher to invent a conflicting format on that route.
        assert!(compact_read(&mut agent));
        assert!(!agent.function.parameters.to_string().contains(marker));
    }

    #[test]
    fn only_automatic_catalog_suggestions_can_leave_the_projection() {
        use bamboo_skills::runtime_metadata::*;
        let mut session = bamboo_domain::Session::new("parent", "model");
        let mut wire = [original()];
        assert!(compact_read(&mut wire[0]));
        assert!(!omits_suggestions(&session, &wire));
        for source in ["explicit", "other", "auto"] {
            session
                .metadata
                .insert(SKILL_RUNTIME_SELECTION_SOURCE_KEY.into(), source.into());
            assert_eq!(omits_suggestions(&session, &wire), source == "auto");
        }
        assert!(!omits_suggestions(&session, &[]));
        assert!(!omits_suggestions(&session, &[original()]));
        assert!(!omits_suggestions(&session, &[wire[0].clone(), original()]));
        for key in [
            LOADED_SKILL_IDS_METADATA_KEY,
            SKILL_RUNTIME_PINNED_SNAPSHOT_KEY,
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY,
            "selected_skill_ids",
        ] {
            session.metadata.insert(key.into(), "active".into());
            assert!(!omits_suggestions(&session, &wire));
            session.metadata.remove(key);
        }
    }

    #[test]
    fn only_a_new_pair_can_project_launch_arguments() {
        let request = "用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 查自己负责的工作区文件。你自己不要读文件。禁止联网、执行命令或修改文件。一人只读 a.txt 取值，另一人只读 b.txt 审核。只回复一行 DATA=文件名.txt:结果，整数。";
        let mut session = bamboo_domain::Session::new("root", "model");
        session.add_message(bamboo_domain::Message::user(request));
        let mut chat = original();
        assert!(project_dispatch(&session, &mut chat));
        assert!(is_read_projection(&[chat.clone()]));
        let fields = &chat.function.parameters["properties"];
        assert_eq!(chat.function.parameters["required"], json!(["message"]));
        assert!(fields.get("target").is_none() && fields.get("role").is_some());
        let mut custom = original();
        custom.function.parameters["properties"]["extra"] = json!({});
        assert!(!project_dispatch(&session, &mut custom));
        for prefix in [
            "请先查看模型。",
            "Inspect existing agents. ",
            "复用现有成员。",
            "只读前两行。",
        ] {
            session.messages[0].content = format!("{prefix}{request}");
            let mut fallback = original();
            assert!(project_dispatch(&session, &mut fallback));
            assert_eq!(rules(fallback.function.parameters), rules(parameters()));
        }
        session.add_message(bamboo_domain::Message::user(request));
        assert!(opening_pair(&session).is_none());
    }

    #[test]
    fn closed_launch_requires_each_message_once_in_either_order() {
        let mut session = bamboo_domain::Session::new("root", "model");
        session.add_message(bamboo_domain::Message::user("用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 查自己负责的工作区文件。你自己不要读文件。禁止联网、执行命令或修改文件。一人只读 items.csv 提取 id 和价格，另一人只读 sales.csv 求销量之和。只回复一行 DATA=文件名:结果，整数。"));
        let mut wire = [original()];
        assert!(project_dispatch(&session, &mut wire[0]));
        let call = |id: &str, message: &str| {
            bamboo_domain::ToolCall::function(
                id,
                "SubAgent",
                json!({"message":message}).to_string(),
            )
        };
        let a = "items.csv 提取 id 和价格";
        let b = "sales.csv 求销量之和";
        for (first, second, result) in [(a, b, true), (b, a, true), (a, a, false), (b, b, false)] {
            let mut calls = [call("one", first), call("two", second)];
            assert_eq!(opening_coverage(&wire, &calls), Some(result));
            assert_eq!(opening_coverage(&[original()], &calls), None);
            assert_eq!(opening_coverage(&wire, &calls[..1]), None);
            calls[1].function.arguments = json!({"target":"prior","message":second}).to_string();
            assert_eq!(opening_coverage(&wire, &calls), None);
            calls[1].function.arguments =
                format!(r#"{{"message":"{first}","message":"{second}"}}"#);
            assert_eq!(opening_coverage(&wire, &calls), None);
        }
        assert_eq!(
            opening_coverage(&wire, &[call("one", a), call("two", "different task")]),
            None
        );
    }

    #[test]
    fn message_choices_require_two_complete_bounded_clauses() {
        let mut session = bamboo_domain::Session::new("root", "model");
        session.add_message(bamboo_domain::Message::user(""));
        for (task, choices) in [
            (
                "一人只读 items.csv 提取 id 和价格，另一人只读 sales.csv 求销量之和",
                json!(["items.csv 提取 id 和价格", "sales.csv 求销量之和"]),
            ),
            (
                "a.log 和 b.log 是两份日志。每人只读一份，分别统计 tag=ok 的记录数",
                json!(["a.log 统计 tag=ok 的记录数", "b.log 统计 tag=ok 的记录数"]),
            ),
            ("一人只读 x.txt 提取金额，另一人只读 y.txt", Value::Null),
            (
                "一人只读 x.txt 提取金额，等待审核，另一人只读 y.txt 提取条目",
                Value::Null,
            ),
            (
                "一人只读 x.txt 提取金额，另一人只读 y.txt 前两行",
                Value::Null,
            ),
            (
                "一人只读 x.txt 提取金额，另一人只读 y.txt 计算总额，另一个条件稍后提供",
                Value::Null,
            ),
        ] {
            session.messages[0].content=format!("用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 查自己负责的工作区文件。你自己不要读文件。禁止联网、执行命令或修改文件。{task}。只回复一行 DATA=文件名:结果，整数。");
            let mut tool = original();
            assert!(project_dispatch(&session, &mut tool));
            assert_eq!(
                &tool.function.parameters["properties"]["message"]["enum"], &choices,
                "{task}"
            );
        }
    }

    #[test]
    fn compact_dispatch_preserves_rules_and_custom_surfaces() {
        let mut projected = original();
        let original_len = serde_json::to_vec(&projected).unwrap().len();
        assert!(compact_read(&mut projected));
        assert!(projected
            .function
            .description
            .contains("no probes, writes or nested delegation"));
        assert!(!projected
            .function
            .description
            .contains("subprojects needing a team"));
        assert!(serde_json::to_vec(&projected).unwrap().len() * 3 < original_len * 2);
        assert_eq!(rules(projected.function.parameters), rules(parameters()));
        let mut variants = [original(), original(), original(), original()];
        variants[0]
            .function
            .description
            .push_str(" Required policy.");
        variants[1].function.parameters["properties"]["role"]["description"] =
            json!("Custom roles");
        variants[2].function.parameters["properties"]["until"] = json!({"type":"object"});
        variants[3].function.parameters["required"] = json!(["target"]);
        for mut custom in variants {
            let prior = serde_json::to_vec(&custom).unwrap();
            assert!(!compact_read(&mut custom));
            assert_eq!(prior, serde_json::to_vec(&custom).unwrap());
        }
    }
}
