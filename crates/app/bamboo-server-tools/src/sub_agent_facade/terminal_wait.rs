use super::{child_session, project, ChildSessionPort, Projection, Session, MAX_RESULT_BYTES};
use bamboo_agent_core::tools::ToolCtx;
use bamboo_compression::TokenCounter;
use serde_json::{json, Value};

pub(crate) async fn observe_terminal_wait(
    port: &dyn ChildSessionPort,
    parent: &Session,
    ctx: &ToolCtx,
    target: Option<&str>,
    payload: &mut Value,
) {
    if ctx.plan_read_only
        || !ctx
            .executing_caller_for(&parent.id)
            .is_some_and(|caller| caller.is_ordinary_root() && caller.matches_session(parent))
        || bamboo_agent_core::tools::context::forwarded_parent_outcomes(&parent.id).is_some()
    {
        return;
    }
    // This is an optional observation while holding the launch guard. A
    // blocked store must never turn an already-satisfied wait into a stall.
    let Ok(rows) = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        child_session::terminal_wait_observations(port, parent, target),
    )
    .await
    else {
        return;
    };
    if rows.is_empty() {
        return;
    }
    let cap = bamboo_agent_core::tools::observed_tool_output_cap(ctx).filter(|cap| *cap > 0);
    let counter = bamboo_compression::TiktokenTokenCounter::default();
    add_observations(payload, rows, |value| {
        super::super::sub_agent::tool_result(project(Projection::Wait, value)).is_ok_and(|result| {
            serde_json::to_vec(&result).is_ok_and(|bytes| bytes.len() <= MAX_RESULT_BYTES)
                && cap.is_none_or(|limit| counter.count_text(&result.result) <= limit)
        })
    });
}

fn add_observations(payload: &mut Value, rows: Vec<Value>, fits: impl Fn(&Value) -> bool) {
    let mut candidate = payload.clone();
    let delivered = rows
        .iter()
        .filter(|row| row["already_delivered"] == true)
        .count();
    if delivered > 0 {
        candidate["already_delivered"] = json!(delivered);
    }
    if rows.iter().any(|row| row["partial"] == true) {
        candidate["partial"] = json!(true);
    }
    let results: Vec<_> = rows
        .into_iter()
        .filter(|row| row["target"].is_string())
        .collect();
    if !results.is_empty() {
        candidate["results"] = Value::Array(results);
    }
    if fits(&candidate) {
        *payload = candidate;
        return;
    }
    // Keep explicit errors and retrieval targets over a truncated answer.
    if let Some(rows) = candidate.get_mut("results").and_then(Value::as_array_mut) {
        for row in rows {
            if row["untrusted_text"].is_string() {
                *row = json!({"target":row["target"],"status":"completed","inspect":"result"});
            }
        }
    }
    if fits(&candidate) {
        *payload = candidate;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_terminal_wait_exposes_bounded_results_and_preserves_errors() {
        let mut payload = json!({"status":"no_active_children","child_result":"private"});
        let rows = vec![
            json!({"already_delivered":true}),
            json!({"partial":true}),
            json!({"target":"east","status":"timeout","inspect":"diagnostics"}),
            json!({"target":"west","status":"completed","message_id":"answer","untrusted_text":"\u{0000}".repeat(512)}),
        ];
        let fits = |value: &Value| {
            let result =
                super::super::super::sub_agent::tool_result(project(Projection::Wait, value))
                    .unwrap();
            serde_json::to_vec(&result).unwrap().len() < 1024
        };
        add_observations(&mut payload, rows, fits);
        assert!(fits(&payload));
        let output = project(Projection::Wait, &payload);
        assert_eq!(output["partial"], true);
        assert_eq!(output["already_delivered"], 1);
        assert_eq!(
            output["results"][0],
            json!({"target":"east","status":"timeout","inspect":"diagnostics"})
        );
        assert_eq!(
            output["results"][1],
            json!({"target":"west","status":"completed","inspect":"result"})
        );
        assert!(output.get("child_result").is_none());
        payload["status"] = json!("waiting");
        assert!(project(Projection::Wait, &payload).get("results").is_none());
    }

    #[test]
    fn already_delivered_payload_is_tiny_and_too_small_caps_restore_original() {
        let mut payload = json!({"status":"already_satisfied","wait_for":"all"});
        let base = payload.clone();
        let rows = vec![json!({"already_delivered":true}); 4];
        add_observations(&mut payload, rows.clone(), |_| false);
        assert_eq!(payload, base);
        add_observations(&mut payload, rows, |_| true);
        let projected = project(Projection::Wait, &payload);
        assert_eq!(projected["already_delivered"], 4);
        assert!(projected.get("results").is_none());
        assert!(projected.to_string().len() < 140);
    }
}
