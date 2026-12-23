//! Explicit fixture for checkpoints saved before command waits were retired.
//! Use a live process so Stop, preview and terminal delivery exercise real I/O.
use bamboo_domain::{AgentStatusState, Message, Session, SuspensionState, WaitingForBashState};
use bamboo_tools::tools::exec_command::{reserve_background_job, BackgroundExecJob};
use serde_json::json;

pub(crate) async fn seed_wait(
    session: &mut Session,
    run_id: &str,
    handle: &str,
) -> BackgroundExecJob {
    let job = reserve_background_job(&session.id, handle).unwrap();
    job.bind_observation(session.created_at, run_id).await;
    let now = chrono::Utc::now();
    let runtime = session.agent_runtime_state.as_mut().unwrap();
    runtime.status = AgentStatusState::Suspended;
    runtime.suspension = Some(SuspensionState {
        reason: "waiting_for_bash".into(),
        suspended_at: now,
        resumable: true,
        hook_point: Some("AfterToolExecution".into()),
    });
    runtime.waiting_for_conditions = None;
    runtime.waiting_for_bash = Some(WaitingForBashState::for_bash(vec![handle.to_owned()], now));
    session.set_last_run_status("suspended");
    session.root_final_message_candidate = None;
    session
        .metadata
        .insert("runtime.suspend_reason".into(), "waiting_for_bash".into());
    session
        .metadata
        .insert("runtime.background_exec_id".into(), handle.to_owned());
    let mut notice = Message::assistant("Legacy command wait", None);
    let mut metadata = json!({
        "source":"runtime", "runtime_kind":"background_exec_wait",
        "exec_session_id":handle, "run_id":run_id,
    });
    if let Some(invocation) = job.invocation() {
        metadata["background_exec_summary"] = json!(invocation.summary);
        metadata["background_exec_invocation"] = json!(invocation);
    }
    notice.metadata = Some(metadata);
    session.add_message(notice);
    job
}
