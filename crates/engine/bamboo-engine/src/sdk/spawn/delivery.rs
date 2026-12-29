//! A broker receipt gates final publication. Persist the private checkpoint
//! first, then verify its canonical source after the broker commits.
use super::*;
use crate::execution::ChildCompletionSource;
use bamboo_agent_core::Session;

pub(super) async fn save(
    agent: &crate::Agent,
    session: &mut Session,
    session_id: &str,
    run_id: &str,
    prepared: Result<bool, String>,
) -> (bool, std::io::Result<()>) {
    match prepared {
        Err(error) => {
            tracing::error!(
                session_id = %session_id,
                %error,
                "Host broker receipt was not prepared; final Child save is blocked"
            );

            return (false, Err(std::io::Error::other(error)));
        }
        Ok(false) => {
            return (
                false,
                agent.persistence().save_runtime_session(session).await,
            )
        }
        Ok(true) => {}
    }
    let deferred = match ChildCompletionSource::defer_for_durable_delivery(session, run_id) {
        Ok(deferred) => deferred,
        Err(error) => return (false, Err(std::io::Error::other(error))),
    };
    if !deferred {
        return (
            false,
            agent
                .persistence()
                .checkpoint_runtime_session(session)
                .await,
        );
    }
    // Restore the intended completion on both checkpoint success and failure.
    let intended_status = session.last_run_status();
    let intended_error = session.last_run_error();
    let intended_runtime = session.agent_runtime_state.clone();
    let intended_mirror = session.metadata.get("agent.runtime.state").cloned();
    let retained_wait = session.has_runtime_wait();
    // Status-only wait/read paths must also remain
    // non-terminal across a crash before proof commit.
    session.set_last_run_status("running");
    session.clear_last_run_error();
    if let Some(state) = session
        .agent_runtime_state
        .as_mut()
        .filter(|_| !retained_wait)
    {
        state.status = AgentStatusState::Running;
        if let Ok(raw) = serde_json::to_string(state) {
            session.metadata.insert("agent.runtime.state".into(), raw);
        }
    }
    let saved = agent
        .persistence()
        .checkpoint_runtime_session(session)
        .await;
    session.agent_runtime_state = intended_runtime;
    if let Some(raw) = intended_mirror {
        session.metadata.insert("agent.runtime.state".into(), raw);
    } else {
        session.metadata.remove("agent.runtime.state");
    }
    if let Some(status) = intended_status {
        session.set_last_run_status(status);
    }
    if let Some(error) = intended_error {
        session.set_last_run_error(error);
    } else {
        session.clear_last_run_error();
    }

    (true, saved)
}

pub(super) async fn publish(
    agent: &crate::Agent,
    session: &mut Session,
    session_id: &str,
    run_id: &str,
) -> Result<(), String> {
    if !ChildCompletionSource::publish_after_durable_delivery(session, run_id)? {
        return Err("Pending Child delivery source disappeared".into());
    }
    let expected = ChildCompletionSource::from_committed_session(session);
    match tokio::time::timeout(
        Duration::from_secs(5),
        agent.storage().load_session(session_id),
    )
    .await
    {
        Ok(Ok(Some(durable)))
            if expected.is_some()
                && ChildCompletionSource::from_committed_session(&durable) == expected =>
        {
            *session = durable;
            Ok(())
        }
        Ok(Ok(_)) => Err("Canonical Child completion source readback did not match".into()),
        Ok(Err(error)) => Err(format!(
            "Canonical Child completion source readback failed: {error}"
        )),
        Err(_) => Err("Canonical Child completion source readback timed out".into()),
    }
}
