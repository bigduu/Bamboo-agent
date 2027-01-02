use actix_web::web;

use crate::app_state::{AgentStatus, AppState};

pub(super) async fn is_session_running(state: &web::Data<AppState>, session_id: &str) -> bool {
    let runners = state.agent_runners.read().await;
    runners
        .get(session_id)
        .is_some_and(|runner| matches!(runner.status, AgentStatus::Running))
}
