use serde_json::{json, Value};

pub(super) fn object(properties: Value, required: &[&str]) -> Value {
    json!({"type":"object", "additionalProperties":false, "properties":properties, "required":required})
}
pub(super) fn operation(name: &str, mut properties: Value, required: &[&str]) -> Value {
    properties["op"] = json!({"type":"string", "const":name});
    let mut fields = vec!["op"];
    fields.extend_from_slice(required);
    object(properties, &fields)
}
pub fn parameters(name: &str) -> Value {
    let id = json!({"type":"string", "minLength":1});
    let ids = json!({"type":"array", "items":id, "maxItems":32});
    let nullable_id = json!({"type":["string", "null"]});
    let cursor = json!({"anyOf":[{"type":"null"},object(json!({"commit":id,"query_hash":id,"offset":{"type":"integer","minimum":0}}), &["commit","query_hash","offset"])]});
    let limit = json!({"type":"integer", "minimum":1, "maximum":100});
    match name {
        "work_overview" => object(
            json!({"world":object(json!({
                "view":{"type":"string","enum":["global","objective","focus"]},
                "id":{"type":"string","minLength":1,"description":"Required for objective or focus. Omit for global."},
                "limit":{"type":"integer","minimum":1,"maximum":32},
                "cursor":cursor,"fixed_commit":nullable_id}), &["view"]),
                "message_id":{"type":"string","minLength":1,"maxLength":128,
                "description":"Select an exact earlier canonical Human input. Omit to inspect the latest admitted Human turn."}}),
            &[],
        ),
        "work_search" => object(
            json!({"filter":object(json!({
            "query":{"type":"string","maxLength":512}, "kind":{"type":["string","null"],"enum":["goal","work","step",null]},
            "state":{"type":["string","null"],"enum":["draft","ready","active","submitted","accepted","blocked","cancelled",null]},
            "updated_after":{"type":["integer","null"],"minimum":0}, "updated_before":{"type":["integer","null"],"minimum":0},
            "include_archived":{"type":"boolean"}}), &["query","kind","state","updated_after","updated_before","include_archived"]),
            "limit":limit,"cursor":cursor,"fixed_commit":nullable_id}),
            &["filter", "limit", "cursor", "fixed_commit"],
        ),
        "work_inspect" => object(
            json!({"ids":ids,"depth":{"type":"integer","minimum":0,"maximum":4},
            "sections":{"type":"array","uniqueItems":true,"maxItems":3,"items":{"type":"string","enum":["assignments","requests","submissions"]}},
            "budget_bytes":{"type":"integer","minimum":128,"maximum":65536},"fixed_commit":nullable_id,
            "submission_id":{"type":["string","null"],"description":"Exact handoff. Use one Ticket ID, depth 0, and empty sections."},
            "source_path":{"type":["string","null"],"maxLength":1024,"description":"One recorded Ticket file path for the selected submission."}}),
            &["ids", "sections", "depth", "budget_bytes", "fixed_commit"],
        ),
        "work_review" => object(
            json!({"project_id":id, "work_id":id, "assignment_id":id,
                "mode":{"type":"string","enum":["manual","auto"],"description":"Manual by default. Auto defers until submission and stop, then reviews gaps once per submission."},
                "operation_id":{"type":"string","format":"uuid","description":"Stable for manual retries. Auto derives the billing key from the current submission."}}),
            &["project_id", "work_id", "assignment_id", "operation_id"],
        ),
        "work_changes" => object(
            json!({"since_seq":{"type":"integer","minimum":0},"limit":limit,"cursor":cursor}),
            &["since_seq", "limit", "cursor"],
        ),
        _ => {
            let contract = object(
                json!({"title":id,"objective":id,
                "constraints":{"type":"array","items":{"type":"string"}}, "acceptance":{"type":"array","items":id,"minItems":1},
                "user_acceptance_required":{"type":"boolean","const":true},"allowed_tools":{"type":"array","uniqueItems":true,"items":{"type":"string","enum":["Task","Read","Write"]},"minItems":1,"maxItems":3}}),
                &[
                    "title",
                    "objective",
                    "constraints",
                    "acceptance",
                    "user_acceptance_required",
                    "allowed_tools",
                ],
            );
            let evidence = json!({"type":"array","items":id,"minItems":1});
            let update = operation(
                "update_contract",
                json!({"work_id":id,"contract":contract}),
                &["work_id", "contract"],
            );
            let reopen = operation("reopen", json!({"work_id":id}), &["work_id"]);
            let operations = if name == "work_dispatch" {
                vec![
                    operation(
                        "start",
                        json!({"work_id":id,"temp_id":id,"workspace":{"anyOf":[{"type":"null"},object(json!({"repo":id,"base_commit":id,"branch":id,"worktree":id,"write_roots":{"type":"array","items":id,"minItems":1,"maxItems":8},"claims":{"type":"array","items":id,"minItems":1,"maxItems":16}}), &["repo","base_commit","branch","worktree","write_roots","claims"])],"description":"Task-only may use null. Coding requires an explicitly prepared isolated Git worktree matching repo/base/branch and a canonical worktree:<path> claim. Only bounded Read/Write file tools are supported."}}),
                        &["work_id", "temp_id", "workspace"],
                    ),
                    update,
                    operation("cancel", json!({"work_id":id}), &["work_id"]),
                    operation(
                        "pause",
                        json!({"work_id":id,"reason":id}),
                        &["work_id", "reason"],
                    ),
                    operation("ready", json!({"work_id":id}), &["work_id"]),
                    reopen,
                ]
            } else {
                vec![
                    operation(
                        "create",
                        json!({"temp_id":id,"kind":{"type":"string","enum":["goal","work","step"]},"parent":nullable_id,"contract":contract,
                    "depends_on":{"type":"array","items":id}}),
                        &["temp_id", "kind", "parent", "contract", "depends_on"],
                    ),
                    operation("ready", json!({"work_id":id}), &["work_id"]),
                    operation(
                        "set_dependencies",
                        json!({"work_id":id,"depends_on":{"type":"array","items":id}}),
                        &["work_id", "depends_on"],
                    ),
                    update,
                    operation(
                        "ask",
                        json!({"work_id":id,"temp_id":id,"prompt":id,"action":{"type":"null"}}),
                        &["work_id", "temp_id", "prompt", "action"],
                    ),
                    operation(
                        "accept",
                        json!({"work_id":id,"submission_id":id,"evidence":evidence}),
                        &["work_id", "submission_id", "evidence"],
                    ),
                    operation(
                        "accept_goal",
                        json!({"goal_id":id,"evidence":evidence}),
                        &["goal_id", "evidence"],
                    ),
                    operation(
                        "reject",
                        json!({"work_id":id,"submission_id":id,"reason":id}),
                        &["work_id", "submission_id", "reason"],
                    ),
                    reopen,
                    operation(
                        "archive",
                        json!({"ticket_id":id,"archived":{"type":"boolean"}}),
                        &["ticket_id", "archived"],
                    ),
                ]
            };
            let mut result = object(
                json!({"operation_id":{"type":"string","minLength":1,"maxLength":256,"description":"Stable ID for exact input retry, never reuse for changed operations."},
                "expected_seq":{"type":"integer","minimum":0},"expected_epoch":{"type":"integer","minimum":1},
                "operations":{"type":"array","minItems":1,"maxItems":64,"items":{"oneOf":operations}}}),
                &[
                    "operation_id",
                    "expected_seq",
                    "expected_epoch",
                    "operations",
                ],
            );
            if name == "work_dispatch" {
                result["properties"]["preflight"] = object(
                    json!({
                        "execute":{"type":"array","uniqueItems":true,"minItems":1,"maxItems":5,"items":{"type":"string","enum":["task","read_files","create_files","edit_existing","run_command"]}},
                        "verify":{"type":"array","uniqueItems":true,"minItems":1,"maxItems":4,"items":{"type":"string","enum":["handoff","read_sources","artifact","run_tests"]}},
                        "minimum_tokens":{"type":"integer","minimum":1,"maximum":u32::MAX,"description":"Estimated lower bound for this Work. No reservation."}
                    }),
                    &["execute", "verify", "minimum_tokens"],
                );
            }
            result["properties"]["follow_progress"] = json!({"type":"boolean","description":"Set true on Ready or Start to continue toward an authorized end result and observe progress. Omit for dispatch-only, draft or no-wait requests."});
            if name == "work_update" {
                result["properties"]["message_id"] =
                    json!({"type":"string","minLength":1,"maxLength":128});
                result["properties"]["proposal"] = super::semantic_schema::proposal();
                result["required"] = json!([]);
                result["oneOf"] = json!([
                    {"required":["message_id","proposal"],"not":{"anyOf":[{"required":["operations"]},{"required":["operation_id"]},{"required":["expected_seq"]},{"required":["expected_epoch"]}]}},
                    {"required":["operation_id","expected_seq","expected_epoch","operations"],"not":{"anyOf":[{"required":["message_id"]},{"required":["proposal"]}]}}
                ]);
            }
            result
        }
    }
}
