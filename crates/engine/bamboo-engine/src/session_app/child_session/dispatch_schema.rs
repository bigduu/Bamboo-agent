//! Shared SubAgent definition, excluding the Host-specific Project wait.
//! A scoped projection can replace prose only for the unchanged built-in.

use bamboo_agent_core::tools::ToolSchema;
use serde_json::{json, Value};

pub fn parameters() -> Value {
    json!({
        "type": "object", "additionalProperties": false,
        "properties": {
            "max_total_secs":{"type":"integer","minimum":1,"maximum":u32::MAX,"description":"Shorten new local chat Worker runtime only. Idle timeout unchanged."},
            "write_paths":{"type":"array","minItems":1,"maxItems":16,"items":{"type":"string","maxLength":512},"description":"Omit for read-only tasks. New Worker write paths only, relative to workspace. Overlap defers launch. No permission grant."},
            "intent": {"type":"string", "enum":["chat","inspect","control","ask_parent","wait"], "description":"Default chat. For ordinary child waits send only intent=wait and optionally target. Child ask_parent pauses for the direct parent to answer a bounded question in message."},
            "target": {"type":"string", "description":"Child ActorId. For related chat copy prior/... and omit role. Omit to create or wait for all. Control needs ID. Use write_stdin for exec_command session_id."},
            "role": {
                "type": "string",
                "description": concat!(
                    "New untargeted chat only. Omit for worker (no builtin role is implicitly selected). ",
                    "Match exact name in Project, Global, builtin in order. Invalid or duplicate names fail closed. ",
                    "explorer reads without editing or delegating, implementer edits, reviewer reviews independently. ",
                    "Roles can use shell tools when permitted by the runtime. ",
                    "Profiles fix model, prompt and tool/read-only limits. Respect what the runtime exposes to the child.",
                )
            },
            "model": {"type":"string", "maxLength":256, "description":"New built-in Worker only. Omit target, role, reply_to. Copy provider:model from inspect message=models. Unavailable or profile-managed routes fail before launch. Keep choice on rejection."},
            "reasoning_effort": {"type":"string", "enum":["none","low","medium","high","xhigh","max"], "description":"Only with explicit model."},
            "message": {"type":"string", "description":"Chat task, files and evidence or correction. Control cancel/retry. Inspect target for overview, diagnostics, messages, message, result or error. Without target inspect models, tree (Root or Host-routed Child subtree) or forced_permission_audit (Root only). Verify inference separately from stored model_ref and reasoning_effort. For truncation reuse inspect unchanged once for full_result (32 KiB). Page via {view,cursor} with same view and unchanged next_cursor. Never decode. Tree changes invalidate cursors. Only view=message accepts message_id (required first, optional matching ID on later pages)."},
            "reply_to": {"type":"string", "description":"Parent chat with exact pending ParentRequest ID. Omit target and role. Use approve_once/deny for forced permission, short text for clarification. Host checks kind, lineage, Project and deadline."}
        }
    })
}

pub fn description() -> &'static str {
    concat!(
        "Delegate bounded parallel or context-heavy work to durable children. ",
        "Prefer matching reusable_targets for follow-ups. ",
        "For new children use role=explorer for independent read-only investigation. Handoffs use default workers (omit role) and a fresh team_board key when authorized. Pass assigned paths directly without directory probes or board setup. ",
        "Ordinary Sessions do simple work directly. Trusted Supervisors delegate even simple execution, retaining orchestration and necessary read-only acquisition. ",
        "Supervisors lacking authorized workers report blockers without self-execution or unchanged retries. ",
        "Each child uses only tools and permissions exposed to it by the runtime. Explicitly authorize nested delegation within scope. ",
        "Shared worktree. Missing or policy-redirected workspaces block creation. ",
        "Other checkouts/Roots need separate Host authorization. Never pass host, physical worker or mailbox IDs. ",
        "Check each requested assignment has a receipt. For follow-ups verify actor_id matches the intended Child. ",
        "Advance other work before intent=wait. Completions resume parent. ",
        "Finished targets return immediately. Untargeted wait may signal work_available or results_available once per ready Task or new outcome, even without a plan. ",
        "Inspect failed_targets. Use assignments for distinct matches and another eligible Worker for null targets. ",
        "Wait only for unfinished work. Use already_delivered without polling. Completion alone never proves delivery. ",
        "If a finished Child reply is missing or cut off, go directly to intent=inspect with its target and message=result. Never guess missing values.",
    )
}

const READ_DESCRIPTION: &str = concat!(
    "Delegate independent Reads in one parallel batch. New chat: send just message unless a profile is requested. ",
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
        ("role", "Omit by default. Only on a new chat if an exact named profile was requested. Never invent roles."),
        ("model", "New worker only. Copy provider:model from inspect models, omit target, role and reply_to."),
        ("message", "Chat assignment or correction, inspect view, or control cancel/retry."),
        ("reply_to", "Exact pending ParentRequest ID. Omit role and target. Host checks authority."),
        ("write_paths", "Omit for read-only tasks. No permission grant."),
    ] {
        fields[key]["description"] = json!(text);
    }
    true
}

pub(crate) fn is_read_projection(wire: &[ToolSchema]) -> bool {
    matches!(wire, [tool] if tool.function.name == "SubAgent" && tool.function.description == READ_DESCRIPTION)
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
    use bamboo_agent_core::tools::FunctionSchema;

    fn original() -> ToolSchema {
        ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: "SubAgent".into(),
                description: description().into(),
                parameters: parameters(),
            },
        }
    }

    fn rules(mut params: Value) -> Value {
        for field in params["properties"].as_object_mut().unwrap().values_mut() {
            field.as_object_mut().unwrap().remove("description");
        }
        params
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
    fn compact_dispatch_preserves_rules_and_custom_surfaces() {
        let mut projected = original();
        let original_len = serde_json::to_vec(&projected).unwrap().len();
        assert!(compact_read(&mut projected));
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
