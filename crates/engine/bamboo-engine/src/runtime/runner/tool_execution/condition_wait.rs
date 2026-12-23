//! A Child launch arms its wait on the Host. The interrupted runner and its
//! Session snapshot may each still carry the *previous* set of children.
use crate::runtime::config::AgentLoopConfig;
use crate::runtime::runner::state_bridge;
use bamboo_agent_core::tools::ToolResult;
use bamboo_domain::{
    AgentRuntimeState, AgentStatusState, ChildWaitPolicy, ConditionKind, ConditionWait, Session,
    WaitingForChildrenState,
};

const CONFLICT: &str = "Another wait is active. Finish it before requesting a condition wait.";
const UNVERIFIED: &str =
    "Cannot verify the current wait. Inspect the active children before retrying.";

fn unrelated(state: &AgentRuntimeState) -> bool {
    matches!(
        state.status,
        AgentStatusState::Cancelled | AgentStatusState::Failed
    ) || state.has_background_wait()
        || state
            .suspension
            .as_ref()
            .is_some_and(|s| s.reason != "waiting_for_children")
        || (state.status == AgentStatusState::Suspended && state.waiting_for_children.is_none())
        || state
            .plan_mode
            .as_ref()
            .is_some_and(|p| p.status == bamboo_domain::PlanModeStatus::AwaitingApproval)
}

fn conflict(session: &Session, state: Option<&AgentRuntimeState>) -> bool {
    session.has_pending_question()
        || session
            .metadata
            .get("runtime.suspend_reason")
            .is_some_and(|reason| !reason.trim().is_empty() && reason != "waiting_for_children")
        || state.is_some_and(unrelated)
}

fn same_child(wait: &WaitingForChildrenState, plan: &ConditionWait) -> bool {
    !plan.delivery
        && plan.delivery_task.is_none()
        && plan.delivery_v3.is_none()
        && wait.wait_for == ChildWaitPolicy::All
        && wait.provisional_deliveries.is_empty()
        && matches!((&wait.child_session_ids[..], &plan.conditions[..]), ([id], [condition])
            if condition.kind == ConditionKind::ChildCompleted && &condition.target == id)
}

/// An existing lease remains authoritative. Route a matching observation
/// through the ordinary suspend path, which checks again for fast completion.
/// A mismatch is recoverable tool feedback, before publishing tool success.
pub(super) async fn reconcile(
    session: &mut Session,
    runtime: &mut AgentRuntimeState,
    config: &AgentLoopConfig,
    plan: &ConditionWait,
) -> Result<Option<ToolResult>, &'static str> {
    let local = state_bridge::read_runtime_state(session);
    if unrelated(runtime) || conflict(session, local.as_ref()) {
        return Err(CONFLICT);
    }
    let Some(storage) = config.storage.as_ref() else {
        return if session.has_runtime_wait() || runtime.waiting_for_children.is_some() {
            Err(UNVERIFIED)
        } else {
            Ok(None)
        };
    };
    let lock = crate::session_app::child_completion_coordinator::session_resume_lock(&session.id);
    let _guard = lock.lock().await;
    let durable = storage
        .load_session(&session.id)
        .await
        .ok()
        .flatten()
        .filter(|s| s.id == session.id && s.created_at == session.created_at)
        .ok_or(UNVERIFIED)?;
    let current = state_bridge::read_runtime_state(&durable);
    if conflict(&durable, current.as_ref()) {
        return Err(CONFLICT);
    }
    if let Some(wait) = current
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
    {
        if !same_child(wait, plan) {
            return Err(
                "An existing child wait is active. Use SubAgent wait without until to resume it.",
            );
        }
        let requested = i64::try_from(plan.deadline_ms)
            .ok()
            .and_then(chrono::TimeDelta::try_milliseconds)
            .and_then(|duration| chrono::Utc::now().checked_add_signed(duration))
            .ok_or(UNVERIFIED)?;
        if wait.timeout_at.is_none_or(|deadline| deadline > requested) {
            return Err("The active child wait cannot guarantee this earlier deadline. No timer was added. Inspect the child or use SubAgent wait with target and without until to keep its original timeout.");
        }
        return Ok(Some(ToolResult {
            success: true,
            result: serde_json::json!({
                "status":"waiting","runtime_control":"waiting_for_children",
                "child_session_ids":wait.child_session_ids,"timeout_at":wait.timeout_at,
                "note":"Reused the active child wait with its original timeout. No separate condition timer was started."
            }).to_string(),
            display_preference: Some("runtime_control:waiting_for_children".into()),
            images: vec![],
        }));
    }
    if durable.has_runtime_wait() {
        return Err(CONFLICT);
    }
    // Only the current Session lifetime's durable release permits dropping
    // the runner's inherited child wait. Leave the inbox completely untouched.
    if runtime.waiting_for_children.is_some() || session.has_runtime_wait() {
        runtime.waiting_for_children = None;
        runtime.suspension = None;
        if runtime.status == AgentStatusState::Suspended {
            runtime.status = AgentStatusState::Running;
        }
        session.metadata.remove("runtime.suspend_reason");
        state_bridge::write_runtime_state(session, runtime);
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::super::{loop_state::RoundExecutionState, per_call::*, policy::ToolPolicyGuard};
    use super::*;
    use bamboo_agent_core::{
        storage::Storage,
        tools::{FunctionCall, ToolCall, ToolExecutionSessionFlags, ToolExecutor},
        AgentEvent,
    };
    use chrono::{TimeDelta, Utc};
    use std::sync::Arc;

    struct Monitor;
    impl crate::runtime::config::BashResumeHook for Monitor {
        fn supports_conditions(&self) -> bool {
            true
        }
        fn arrange_bash_self_resume(&self, _: String, _: Vec<String>) {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn unrelated_suspensions_and_replaced_roots_keep_the_runner_wait() {
        let home = tempfile::tempdir().unwrap();
        let store: Arc<dyn Storage> = Arc::new(
            bamboo_storage::SessionStoreV2::new(home.path().into())
                .await
                .unwrap(),
        );
        let config = AgentLoopConfig {
            storage: Some(store.clone()),
            ..Default::default()
        };
        let mut session = Session::new("root", "model");
        let mut runtime = AgentRuntimeState::new("turn");
        runtime.waiting_for_children = Some(WaitingForChildrenState::for_children(
            vec!["first".into()],
            ChildWaitPolicy::All,
            Utc::now(),
        ));
        let expected = runtime.clone();
        let plan: ConditionWait = serde_json::from_value(serde_json::json!({
            "conditions":[{"kind":"child_completed","target":"first"}],"deadline_ms":40000
        }))
        .unwrap();
        let mut durable = session.clone();
        durable.metadata.insert(
            "runtime.suspend_reason".into(),
            "awaiting_clarification".into(),
        );
        store.save_session(&durable).await.unwrap();
        assert_eq!(
            reconcile(&mut session, &mut runtime, &config, &plan)
                .await
                .unwrap_err(),
            CONFLICT
        );
        assert_eq!(runtime, expected);
        session.created_at -= TimeDelta::seconds(1);
        assert_eq!(
            reconcile(&mut session, &mut runtime, &config, &plan)
                .await
                .unwrap_err(),
            UNVERIFIED
        );
        assert_eq!(runtime, expected);
    }

    #[tokio::test]
    async fn condition_after_followup_reconciles_the_host_wait_before_tool_success() {
        for (target, timeout, success, ordinary) in [
            (None, None, true, false),
            (Some("first"), Some(20), true, true),
            (Some("first"), Some(90), false, false),
            (Some("first"), None, false, false),
            (Some("unrelated"), Some(20), false, false),
        ] {
            let home = tempfile::tempdir().unwrap();
            let store: Arc<dyn Storage> = Arc::new(
                bamboo_storage::SessionStoreV2::new(home.path().into())
                    .await
                    .unwrap(),
            );
            let config = AgentLoopConfig {
                storage: Some(store.clone()),
                persistence: Some(Arc::new(bamboo_storage::LockedSessionStore::new(
                    store.clone(),
                ))),
                bash_resume_hook: Some(Arc::new(Monitor)),
                ..Default::default()
            };
            let mut session = Session::new("root", "model");
            let mut durable = session.clone();
            let now = Utc::now();
            let mut state = AgentRuntimeState::new("turn");
            state.waiting_for_children = target.map(|id: &str| {
                WaitingForChildrenState::with_deadline(
                    vec![id.into()],
                    ChildWaitPolicy::All,
                    now,
                    timeout.map(|s| now + TimeDelta::seconds(s)),
                )
            });
            state_bridge::write_runtime_state(&mut durable, &state);
            store.save_session(&durable).await.unwrap();
            // The runner inherited the previous broad wait. This round's
            // Session snapshot has no wait, the original conflict shape.
            state.waiting_for_children = Some(WaitingForChildrenState::for_children(
                vec!["first".into(), "second".into()],
                ChildWaitPolicy::All,
                now,
            ));
            let input = serde_json::json!({"intent":"wait","until":{
                "conditions":[{"kind":"child_completed","target":"first"}],"deadline_ms":40000
            }});
            let call = ToolCall {
                id: "wait".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "SubAgent".into(),
                    arguments: input.to_string(),
                },
            };
            let mut result = ToolResult::text(true, r#"{"status":"waiting"}"#);
            result.display_preference = Some(bamboo_orchestration::conditions::DISPLAY.into());
            let outcome = ToolExecutionOutcome {
                output_cap: None,
                portable_tool: Some(PortableToolExecution::with_input_fixture("SubAgent", input)),
                permission_replay_origin: None,
                result: Ok(result),
                needs_human: None,
                post_tool_hook_eligible: true,
                managed_running_violation: false,
                rejected_before_dispatch: false,
                tool_duration: std::time::Duration::ZERO,
            };
            let mut round = RoundExecutionState {
                single_tool_call: true,
                ..Default::default()
            };
            let tools: Arc<dyn ToolExecutor> = Arc::new(
                bamboo_tools::BuiltinToolExecutor::with_registry(bamboo_tools::ToolRegistry::new()),
            );
            let (tx, mut rx) = tokio::sync::mpsc::channel(64);
            apply_tool_execution_outcome(
                ToolExecutionApplyContext {
                    empty_running_poll: None,
                    policy_guard: &mut ToolPolicyGuard::default(),
                    admitted_execution_name: Some("SubAgent"),
                    tool_call: &call,
                    event_tx: &tx,
                    metrics_collector: None,
                    session_id: "root",
                    round_id: "round",
                    round: 1,
                    session_flags: ToolExecutionSessionFlags::from_session(&session),
                    session: &mut session,
                    tools: &tools,
                    config: &config,
                    runtime_state: &mut state,
                    task_context: &mut None,
                    state: &mut round,
                },
                outcome,
                None,
            )
            .await
            .unwrap();
            let result = std::iter::from_fn(|| rx.try_recv().ok())
                .find_map(|event| match event {
                    AgentEvent::ToolComplete { result, .. } => Some(result),
                    _ => None,
                })
                .unwrap();
            assert_eq!(result.success, success, "{}", result.result);
            assert_eq!(round.waiting_for_children, ordinary);
            assert_eq!(round.condition_wait.is_some(), target.is_none());
            if target.is_none() {
                assert!(state.waiting_for_children.is_none());
            }
            let saved = store.load_session("root").await.unwrap().unwrap();
            assert_eq!(saved.agent_runtime_state, durable.agent_runtime_state);
        }
    }
}
