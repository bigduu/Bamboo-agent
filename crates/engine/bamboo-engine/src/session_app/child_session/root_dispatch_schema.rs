//! The Host and request projection must agree on the complete Root definition.
//! Never abbreviate an extension or a restricted version of this tool.

use super::dispatch_schema;
use bamboo_domain::ToolSchema;
use serde_json::{json, Value};
use std::sync::LazyLock;

static PARAMETERS: LazyLock<Value> = LazyLock::new(root_parameters);

/// Canonical parameters for execution, discovery and full-catalog providers.
pub fn parameters_schema() -> Value {
    PARAMETERS.clone()
}

fn delivery_schema() -> Value {
    let source = json!({
        "type":"object","additionalProperties":false,"required":["provider"],
        "properties":{
            "provider":{"type":"string","enum":["github","gitlab","ticket"]},
            "instance":{"type":"string","description":"GitLab host[:port][/prefix] only. No tokens."},
            "project_id":{"type":"integer","minimum":1,"description":"GitLab project. Target local IID."},
            "artifact_sha256":{"type":"string","description":"Deployment digest. Job or SHA alone is insufficient."},
            "environment_id":{"type":"integer","minimum":1,"description":"Deployment ID only for deployment_succeeded."},
            "fork":{"type":"object","additionalProperties":false,"required":["project_id","repository"],"properties":{
                "project_id":{"type":"integer","minimum":1},"repository":{"type":"string"}}},
            "submission":{"type":"string","description":"Authorized Ticket submission ID."},
            "sha256":{"type":"string","description":"Managed artifact_verified/report_passed digest."},
            "report":{"type":"object","additionalProperties":false,"required":["head","tests"],"properties":{
                "head":{"type":"string"},"tests":{"type":"array","minItems":1,"maxItems":64,"items":{"type":"string"}}}}
        }
    });
    json!({"type":"object","additionalProperties":false,"required":["id","revision","source"],
    "description":"One per requirement. Set delivery_task and stable per-task id. Start revision at 1, +1 per recheck/change. Keep conditions.",
    "properties":{
        "id":{"type":"string"},
        "revision":{"type":"integer","minimum":1},
        "background":{"type":"boolean","description":"Return now. Watch to deadline. For unnumbered changes use target unbound, no head."},
        "source":source
    }})
}
fn root_parameters() -> Value {
    let condition_kinds = [
        "task_ready",
        "task_completed",
        "child_completed",
        "worker_changed",
        "ticket_accepted",
        "ticket_changed",
        "approval_resolved",
        "question_answered",
        "pr_created",
        "ci_passed",
        "review_passed",
        "pr_merged",
        "issue_closed",
        "change_created",
        "checks_passed",
        "change_merged",
        "deployment_succeeded",
        "artifact_verified",
        "report_passed",
    ];
    let mut schema = dispatch_schema::parameters();
    let properties = schema["properties"]
        .as_object_mut()
        .expect("SubAgent parameters");
    let fields = std::mem::take(properties);
    properties.insert("until".into(), json!({"type":"object","additionalProperties":false,"required":["conditions","deadline_ms"],
                "description":"Writable Root wait, no target. Host tracks delegated Project Workers. Copy Manager list wait_condition or inspect ticket_changed/worker_changed. Mode any wakes on change/revocation. Check all decisions before rewaiting. Ticket/approval needs board authority. Only authorized Supervisors/Project Managers observe ticket_accepted and Ticket-only approval_resolved/question_answered. Ticket delivery needs acceptance. Delivery claims need delivery=true and mode=all. PR/MR needs authorized checkout, exact head SHA, base, CI, reviews and approval for current revision.",
                "properties":{"delivery_v3":delivery_schema(),"mode":{"type":"string","enum":["any","all","quorum"]},"quorum":{"type":"integer","minimum":1,"maximum":8},"delivery":{"type":"boolean"},"delivery_task":{"type":"string","description":"Existing task for delivery=true. Keep commitments until verified."},"checkout":{"type":"string","description":"Workspace-relative path."},"repository":{"type":"string","description":"Include GitLab subgroups."},"head":{"type":"string"},"base":{"type":"string"},
                    "deadline_ms":{"type":"integer","minimum":1000,"maximum":21600000},
                    "conditions":{"type":"array","description":"Use intent=wait alone, no polling. For ci_passed use target=PR number, repository=owner/repo, head=40 lowercase hex, base=branch.","minItems":1,"maxItems":8,"items":{"type":"object","additionalProperties":false,"required":["kind","target"],
                        "properties":{"target":{"type":"string","maxLength":256},"kind":{"type":"string","enum":condition_kinds}}}}}}));
    properties.insert(
        "shared_brief".into(),
        dispatch_schema::shared_brief_schema(),
    );
    properties.extend(fields);
    schema
}

/// Only called for a provider-facing copy with a working discovery gateway.
/// Intent=wait, target and the other ordinary operations remain unchanged.
pub(crate) fn defer_condition_wait(schema: &mut ToolSchema) {
    let tool = &mut schema.function;
    if schema.schema_type == "function"
        && tool.name == "SubAgent"
        && tool.description == dispatch_schema::description()
        && tool.parameters == *PARAMETERS
    {
        tool.parameters["properties"]
            .as_object_mut()
            .expect("built-in SubAgent has named properties")
            .remove("until");
        tool.description.push_str(
            " For writable Root condition or delivery waits (until), first call discover_capabilities alone with query=SubAgent and limit=1.",
        );
    }
}
