use super::*;

#[test]
fn compact_wait_explains_how_to_wait_for_ci_on_one_revision() {
    let schema = parameters_schema();
    let until = &schema["properties"]["until"];
    let guide = until["properties"]["conditions"]["description"]
        .as_str()
        .expect("the model needs the CI wait shape before its first call");
    for term in [
        "intent=wait",
        "poll",
        "ci_passed",
        "target=PR number",
        "repository=owner/repo",
        "head=40 lowercase hex",
        "base=branch",
    ] {
        assert!(guide.contains(term), "missing CI wait detail: {term}");
    }
    let example = json!({
        "deadline_ms": 900000,
        "repository": "team/app",
        "head": "a".repeat(40),
        "base": "dev",
        "conditions": [{"kind": "ci_passed", "target": "42"}]
    });
    let wait = normalize(json!({"intent":"wait","until":example})).unwrap();
    let wait = wait.command().expect("wait command");
    assert_eq!(wait["action"], "wait");
    assert!(wait.get("child_session_ids").is_none());
    for (field, value) in example.as_object().unwrap() {
        assert_eq!(wait["until"][field], *value);
    }
    assert!(normalize(json!({"intent":"wait","target":"42","until":example})).is_err());
    let mut missing_head = example;
    missing_head.as_object_mut().unwrap().remove("head");
    assert!(normalize(json!({"intent":"wait","until":missing_head})).is_err());
}

#[test]
fn compact_wait_routes_to_the_existing_native_wait_without_launching() {
    for (input, expected) in [
        (
            json!({"intent":"wait", "target":"logical-child"}),
            json!({"action":"wait", "child_session_ids":["logical-child"], "wait_for":"all"}),
        ),
        (
            json!({"intent":"wait"}),
            json!({"action":"wait", "wait_for":"all"}),
        ),
    ] {
        let normalized = normalize(input).expect("the compact caller must expose native wait");
        assert_eq!(normalized.command(), Some(&expected));
        assert_eq!(normalized.projection(), Some(Projection::Wait));
    }
}

#[test]
fn compact_wait_excludes_processes_without_disabling_child_or_delivery_conditions() {
    let schema = parameters_schema();
    let until = &schema["properties"]["until"]["properties"];
    let kinds = &until["conditions"]["items"]["properties"]["kind"]["enum"];
    assert!(kinds
        .as_array()
        .unwrap()
        .contains(&json!("child_completed")));
    assert_eq!(
        until["delivery_v3"]["properties"]["source"]["properties"]["provider"]["enum"],
        json!(["github", "gitlab", "ticket"])
    );
    for kind in ["process_exited", "process_succeeded"] {
        assert!(!schema.to_string().contains(kind));
        let process = json!({"kind":kind,"target":"owned-process"});
        for wait in [
            json!({"deadline_ms":5000, "conditions":[process]}),
            json!({"deadline_ms":5000, "mode":"any", "conditions":[
                {"kind":"child_completed","target":"child"}, process
            ]}),
            json!({"deadline_ms":5000, "delivery":true, "delivery_task":"build",
                "delivery_v3":{"id":"check","revision":1,"source":{"provider":"host"}},
                "conditions":[process]}),
        ] {
            assert!(matches!(
                normalize(json!({"intent":"wait","until":wait})),
                Err(ToolError::InvalidArguments(reason)) if reason.contains("write_stdin")
            ));
        }
    }
}

#[test]
fn compact_wait_rejects_non_child_targets_with_bounded_command_guidance() {
    use child_session::ChildSessionError;
    for error in [
        ChildSessionError::NotFound("private-command".into()),
        ChildSessionError::NotChildSession("private-root".into()),
        ChildSessionError::NotChildOfParent {
            child_id: "private-child".into(),
            parent_id: "private-parent".into(),
        },
    ] {
        assert!(matches!(
            finish(Some(Projection::Wait), Err(wait_target_rejection(error))),
            Err(ToolError::InvalidArguments(reason))
                if reason.contains("direct Child") && reason.contains("write_stdin")
                    && !reason.contains("private")
        ));
    }
}

#[test]
fn compact_wait_invalid_shape_shows_valid_syntax_without_retrying() {
    for args in [
        json!({"intent":"wait","target":["private","also-private"]}),
        json!({"intent":"wait","message":"private"}),
        json!({"intent":"wait","wait_for":"any"}),
        json!({"intent":"wait","role":"private"}),
    ] {
        assert!(matches!(normalize(args),
            Err(ToolError::InvalidArguments(reason))
            if reason.contains(r#"{"intent":"wait","target":"#) && !reason.contains("private")));
    }
    for args in [
        json!({"intent":"wait","target":"a","until":{}}),
        json!({"intent":"wait","action":"wait"}),
        json!({"intent":"chat","target":["a","b"]}),
    ] {
        assert!(matches!(normalize(args),
            Err(ToolError::InvalidArguments(reason)) if !reason.contains(r#"{"intent":"wait""#)));
    }
}

#[test]
fn compact_wait_rejects_launch_reply_and_policy_arguments() {
    for extra in [
        json!({"message":"retry"}),
        json!({"message":" "}),
        json!({"role":"worker"}),
        json!({"model":"provider:model"}),
        json!({"reasoning_effort":"max"}),
        json!({"reply_to":"request"}),
        json!({"action":"wait"}),
        json!({"wait_for":"any"}),
        json!({"child_session_ids":["other"]}),
        json!({"target":" child"}),
    ] {
        let mut args = json!({"intent":"wait"});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(normalize(args.clone()).is_err(), "{args}");
    }
    for sentinel in [Value::Null, json!("")] {
        let args = json!({"intent":"wait", "target":sentinel, "role":sentinel,
            "model":sentinel, "reasoning_effort":sentinel, "reply_to":sentinel,
            "message":sentinel});
        assert_eq!(
            normalize(args).unwrap().command().unwrap(),
            &json!({"action":"wait", "wait_for":"all"})
        );
    }
}

#[test]
fn compact_wait_preserves_native_suspension_and_bounds_many_child_observations() {
    let native = json!({"status":"waiting", "waiting_on":4096,
        "child_session_ids":vec!["private-runtime-identity";4096],
        "already_terminal_child_ids":[], "runtime_control":"waiting_for_children",
        "wait_for":"all", "endpoint":"private-endpoint"});
    let ToolOutcome::Completed(result) = finish(
        Some(Projection::Wait),
        Ok(ToolOutcome::Completed(ToolResult {
            success: true,
            result: native.to_string(),
            images: vec![],
            display_preference: Some("runtime_control:waiting_for_children".into()),
        })),
    )
    .unwrap() else {
        panic!("wait observation must complete")
    };
    assert_eq!(
        serde_json::from_str::<Value>(&result.result).unwrap(),
        json!({
        "status":"waiting", "waiting_on":4096, "already_terminal_count":0,
        "runtime_control":"waiting_for_children", "wait_for":"all"})
    );
    assert_eq!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children")
    );
    assert!(serde_json::to_vec(&result).unwrap().len() < 512);
    let legacy =
        normalize(json!({"action":"wait", "child_session_ids":["legacy"], "wait_for":"any"}))
            .unwrap();
    assert_eq!(legacy.projection(), None);
    assert_eq!(legacy.command().unwrap()["wait_for"], "any");
}

#[test]
fn compact_wait_offers_only_scheduling_fields_without_suspension() {
    let native = json!({"status":"work_available", "ready_task_ids":["next"], "ready_count":1,
        "blocked_task_ids":["later"], "blocked_count":1, "active_count":1, "reusable_targets":["fast"],
        "child_result":"private child transcript", "parent_session_id":"private parent"});
    let ToolOutcome::Completed(result) = finish(
        Some(Projection::Wait),
        Ok(ToolOutcome::Completed(ToolResult::text(
            true,
            native.to_string(),
        ))),
    )
    .unwrap() else {
        panic!("work observation must complete")
    };
    assert_eq!(
        serde_json::from_str::<Value>(&result.result).unwrap(),
        json!({
            "status":"work_available", "ready_task_ids":["next"], "ready_count":1,
            "blocked_task_ids":["later"], "blocked_count":1, "active_count":1, "reusable_targets":["fast"],
            "waiting_on":0, "already_terminal_count":0
        })
    );
    assert!(result.display_preference.is_none());
}

#[test]
fn compact_wait_projects_fresh_results_separately_from_reusable_children() {
    let native = json!({"status":"results_available","active_count":1,
        "completed_targets":["a","b"], "reusable_targets":[], "note":"Review the results.",
        "ready_task_ids":["untrusted"], "child_result":"private answer"});
    let ToolOutcome::Completed(result) = finish(
        Some(Projection::Wait),
        Ok(ToolOutcome::Completed(ToolResult::text(
            true,
            native.to_string(),
        ))),
    )
    .unwrap() else {
        panic!("review should not suspend")
    };
    assert_eq!(
        serde_json::from_str::<Value>(&result.result).unwrap(),
        json!({
            "status":"results_available", "active_count":1, "waiting_on":0, "already_terminal_count":0,
            "completed_targets":["a","b"], "reusable_targets":[], "note":"Review the results."
        })
    );
    assert!(result.display_preference.is_none());
}

#[test]
fn compact_wait_preserves_only_confirmed_targets_from_an_older_host() {
    let legacy = json!({"status":"work_available", "active_count":1, "waiting_on":0,
        "already_terminal_count":0, "reusable_targets":["fast"], "note":"Advance a ready Task."});
    for local in [
        json!({"status":"results_available","note":"Review the results."}),
        json!({"status":"work_available","ready_task_ids":["next"]}),
    ] {
        let ToolOutcome::Completed(result) =
            finish_forwarded_wait(ToolResult::text(true, legacy.to_string()), local.clone())
                .unwrap()
        else {
            panic!("expected a wait receipt")
        };
        let value: Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(value["status"], local["status"]);
        assert_eq!(value["completed_targets"], json!(["fast"]));
        assert_eq!(value["reusable_targets"], json!(["fast"]));
    }
}

#[test]
fn compact_wait_only_reports_local_review_after_host_confirmation() {
    let local =
        json!({"status":"results_available","note":"Review the results.","private":"secret"});
    for (success, status) in [
        (true, "work_available"),
        (false, "work_available"),
        (true, "waiting"),
    ] {
        let host =
            json!({"status":status,"completed_targets":["a"],"reusable_targets":[], "note":"Host"});
        let ToolOutcome::Completed(result) =
            finish_forwarded_wait(ToolResult::text(success, host.to_string()), local.clone())
                .unwrap()
        else {
            panic!("expected a wait receipt")
        };
        let value: Value = serde_json::from_str(&result.result).unwrap();
        if success && status == "work_available" {
            assert_eq!(
                value,
                json!({"status":"results_available", "completed_targets":["a"],
                "reusable_targets":[], "note":"Review the results."})
            );
        } else {
            assert_eq!(value, host);
        }
    }
}

#[tokio::test]
async fn compact_wait_forwards_one_scheduling_claim_per_original_worker_batch() {
    use bamboo_agent_core::tools::{context::AssistantToolCallBatch, ToolCall};
    let mut child = Session::new_child("worker", "root", "model", "review");
    let calls = ["specific", "first", "second"].map(|id| {
        ToolCall::function(
            id,
            "SubAgent",
            if id == "specific" {
                json!({"intent":"wait","target":"grandchild"})
            } else {
                json!({"intent":"wait"})
            }
            .to_string(),
        )
    });
    let message = Message::assistant("", Some(calls.to_vec()));
    let anchor = message.id.clone();
    child.add_message(message);
    let batch = AssistantToolCallBatch::capture(&child, &calls, |name| Some(name.to_owned()));
    AssistantToolCallBatch::scope(batch, async {
        assert!(forwarded_wait_checkpoint("worker", "specific").is_none());
        assert!(forwarded_wait_checkpoint("unrelated", "first").is_none());
        assert_eq!(
            forwarded_wait_checkpoint("worker", "first")
                .unwrap()
                .as_str(),
            anchor
        );
        assert!(forwarded_wait_checkpoint("worker", "second").is_none());
    })
    .await;
}

#[test]
fn compact_wait_joins_worker_tasks_only_to_a_confirmed_host_offer() {
    let local = json!({"ready_task_ids":["next"],"ready_count":1,"blocked_task_ids":[],"blocked_count":0, "private":"worker transcript"});
    for status in ["work_available", "waiting"] {
        let host = json!({"status":status,"reusable_targets":["fast"]});
        let ToolOutcome::Completed(result) =
            finish_forwarded_wait(ToolResult::text(true, host.to_string()), local.clone()).unwrap()
        else {
            panic!("expected a completed wait receipt")
        };
        let value: Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(
            value.get("ready_task_ids").is_some(),
            status == "work_available"
        );
        assert_eq!(value["reusable_targets"], json!(["fast"]));
        assert!(value.get("private").is_none());
        if status == "waiting" {
            assert_eq!(value, host);
        }
    }
}
