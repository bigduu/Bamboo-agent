//! Finite, exact-run visible output with Host-local reconnect checkpoints.
mod retention;

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::app_state::{AgentStatus, AppState};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse, ResponseError};
use bamboo_engine::runtime::execution::visible_messages::{
    SelectedRunFinalStatus, SelectedRunOutputSnapshot, VisibleMessageStream,
};
use chrono::{DateTime, Utc};
use retention::RetainedOutput;

tokio::task_local! {
    /// Carries only the output buffer from this request's Native Ready handoff.
    pub(crate) static SELECTED_OUTPUT_ON_ADMISSION: Arc<OnceLock<Arc<VisibleMessageStream>>>;
}

#[derive(serde::Deserialize)]
struct OutputQuery {
    min_version: Option<u64>,
}

/// Verify the durable Root while the caller holds its persistence lock.
pub(crate) async fn selected_root_generation(
    state: &AppState,
    session_id: &str,
    expected: DateTime<Utc>,
) -> Result<Option<String>, (StatusCode, &'static str)> {
    let session = state
        .storage
        .load_session(session_id)
        .await
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Root lifetime could not be verified",
            )
        })?
        .ok_or((
            StatusCode::GONE,
            "Selected run output is no longer available",
        ))?;
    if session.created_at != expected || !crate::skill_runtime::registered_main(&session) {
        return Err((
            StatusCode::CONFLICT,
            "Selected output Root lifetime or kind differs",
        ));
    }
    session.conversation_reset_sha256().map_err(|_| {
        (
            StatusCode::CONFLICT,
            "Selected output Root conversation generation could not be verified",
        )
    })
}

pub(crate) async fn read_checkpoint(
    state: &AppState,
    session_id: &str,
    run_id: &str,
    birth: DateTime<Utc>,
) -> std::io::Result<Option<SelectedRunOutputSnapshot>> {
    RetainedOutput::new(&state.app_data_dir)
        .read(session_id, run_id, birth)
        .await
}

pub(crate) async fn retain_checkpoint(
    state: &AppState,
    snapshot: SelectedRunOutputSnapshot,
) -> std::io::Result<SelectedRunOutputSnapshot> {
    RetainedOutput::new(&state.app_data_dir)
        .retain(snapshot)
        .await
}

/// Checkpoint output even when there is no connected reader. The captured
/// stream and finalization signal belong to this reservation for their lifetime.
pub(super) fn start_retention(
    state: &AppState,
    session_id: &str,
    run_id: &str,
    stream: Arc<VisibleMessageStream>,
) {
    let _ = SELECTED_OUTPUT_ON_ADMISSION.try_with(|capture| capture.set(Arc::clone(&stream)));
    let store = RetainedOutput::new(&state.app_data_dir);
    let runners = Arc::downgrade(&state.agent_runners);
    let session_id = session_id.to_owned();
    let run_id = run_id.to_owned();
    tokio::spawn(async move {
        let finalized = async {
            if let Some(runners) = runners.upgrade() {
                let signal = runners
                    .read()
                    .await
                    .get(&session_id)
                    .filter(|runner| runner.run_id == run_id)
                    .map(|runner| runner.wait_for_exact_finalization());
                if let Some(signal) = signal {
                    signal.await;
                }
            }
        };
        tokio::pin!(finalized);
        let mut ticks = tokio::time::interval(Duration::from_millis(500));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_retained = (0, None);
        loop {
            let finished = tokio::select! {
                _ = &mut finalized => true,
                _ = ticks.tick() => false,
            };
            let current = if let Some(runners) = runners.upgrade() {
                runners
                    .read()
                    .await
                    .get(&session_id)
                    .is_some_and(|runner| Arc::ptr_eq(&runner.visible_messages, &stream))
            } else {
                false
            };
            let Some(snapshot) = stream.selected_output_snapshot() else {
                return;
            };
            let position = (snapshot.output.version, snapshot.final_status);
            let stopped = finished || !current || position.1.is_some();
            if position != last_retained {
                let mut result = store.retain(snapshot.clone()).await;
                if stopped {
                    for delay in [100, 500] {
                        if result.is_ok() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        result = store.retain(snapshot.clone()).await;
                    }
                }
                match result {
                    Ok(_) => last_retained = position,
                    Err(error) => {
                        tracing::warn!(%session_id, %run_id, %error, "Selected output checkpoint failed");
                    }
                }
            }
            if stopped {
                return;
            }
        }
    });
}

fn error(status: StatusCode, message: &str) -> HttpResponse {
    let mut response = crate::error::json_error(status, message);
    response.headers_mut().insert(
        actix_web::http::header::CACHE_CONTROL,
        actix_web::http::header::HeaderValue::from_static("no-store"),
    );
    response
}

/// Read a replacement snapshot for the requested run and original Root generation.
pub async fn handler(
    state: web::Data<AppState>,
    http: HttpRequest,
    path: web::Path<(String, String)>,
) -> HttpResponse {
    let (id, run_id) = path.into_inner();
    // Match delete/create lock ordering so authority, birth and retained-run
    // bytes form one read boundary across concurrent Root replacement.
    let _session_guard = state.persistence.acquire_lock(&id).await;
    if let Err(reason) =
        crate::handlers::agent::tickets::require_supervisor_owner(&state, &http, &id).await
    {
        let reason = crate::handlers::agent::tickets::TicketHttpError::from(reason);
        return error(reason.status_code(), &reason.to_string());
    }
    let expected = if http.headers().get_all("Bamboo-Session-Created-At").count() == 1 {
        http.headers()
            .get("Bamboo-Session-Created-At")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&chrono::Utc))
    } else {
        None
    };
    let Some(expected) = expected else {
        return error(
            StatusCode::BAD_REQUEST,
            "Exact output requires one Bamboo-Session-Created-At header",
        );
    };
    if run_id.is_empty() || run_id.len() > 128 || !run_id.bytes().all(|b| b.is_ascii_graphic()) {
        return error(StatusCode::BAD_REQUEST, "Invalid run identity");
    }
    let Ok(query) = web::Query::<OutputQuery>::from_query(http.query_string()) else {
        return error(StatusCode::BAD_REQUEST, "Invalid selected output version");
    };
    let conversation_ledger = match selected_root_generation(&state, &id, expected).await {
        Ok(observed) => observed,
        Err((status, message)) => return error(status, message),
    };
    let live = {
        let runners = state.agent_runners.read().await;
        runners
            .get(&id)
            .filter(|r| r.run_id == run_id)
            .and_then(|r| {
                let status = match r.status {
                    AgentStatus::Pending => "pending",
                    AgentStatus::Running => "running",
                    AgentStatus::Completed => "completed",
                    AgentStatus::Cancelled => "cancelled",
                    AgentStatus::Error(_) => "error",
                };
                r.visible_messages
                    .selected_output_snapshot()
                    .map(|output| (status, output))
            })
    };
    let matches_run = |output: &SelectedRunOutputSnapshot| {
        output.identity.session_id == id
            && output.identity.run_id == run_id
            && output.identity.session_created_at == expected
    };
    let (status, retained) = match live.filter(|(_, snapshot)| matches_run(snapshot)) {
        Some((status, snapshot)) => {
            if snapshot.identity.conversation_ledger_sha256 != conversation_ledger {
                return error(
                    StatusCode::CONFLICT,
                    "Selected output conversation generation changed",
                );
            }
            // Publish only versions that survived a durable checkpoint. A
            // detached reader can then request its last received version.
            (status, retain_checkpoint(&state, snapshot).await.map(Some))
        }
        None => (
            "unknown",
            read_checkpoint(&state, &id, &run_id, expected).await,
        ),
    };
    let Ok(retained) = retained else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Selected run output checkpoint is unavailable",
        );
    };
    let Some(output) = retained.filter(matches_run) else {
        return error(
            StatusCode::GONE,
            "Selected run output is no longer retained",
        );
    };
    if output.identity.conversation_ledger_sha256 != conversation_ledger {
        return error(
            StatusCode::CONFLICT,
            "Selected output conversation generation changed",
        );
    }
    if query
        .min_version
        .is_some_and(|min| min > output.output.version)
    {
        return error(
            StatusCode::CONFLICT,
            "Requested selected output version is not available",
        );
    }
    let runner_status = match output.final_status {
        Some(SelectedRunFinalStatus::Completed) => "completed",
        Some(SelectedRunFinalStatus::Cancelled) => "cancelled",
        Some(SelectedRunFinalStatus::Error) => "error",
        None => status,
    };
    HttpResponse::Ok().insert_header((actix_web::http::header::CACHE_CONTROL, "no-store"))
        .json(serde_json::json!({
            "session_id": id, "run_id": run_id, "session_created_at": expected,
            "input": {"message_id": output.identity.message_id.as_str(), "ingress_seq": output.identity.ingress_seq},
            "output_scope": "visible_messages", "runner_status": runner_status, "output": output.output,
            "output_truncated": output.truncated,
        }))
}
