//! Explicit background reviews. Polling reveals only liveness; the history
//! read revalidates the snapshot before resolving any quotation.
use super::{conflict, digest, not_found, revision, verified, AppState, Session, SessionKind};
use actix_web::{web, HttpResponse, Result};
use bamboo_engine::{
    model_config_helper::try_resolve_task_summary_model,
    runtime::runner::summary_model_review::{Anchor, Failure, Sample},
};
use bamboo_llm::ResolvedModel;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

const DEADLINE: Duration = Duration::from_secs(90);
const RETENTION: Duration = Duration::from_secs(600);
const MAX_ENTRIES: usize = 32;

enum Outcome {
    Running(CancellationToken),
    Cancelled,
    Failed(Failure),
    Complete(Vec<Anchor>),
}

struct Job {
    attempt: String,
    ticket: String,
    started: Instant,
    outcome: Outcome,
}

impl Job {
    fn running(&self) -> bool {
        matches!(self.outcome, Outcome::Running(_))
    }
    fn cancel(&mut self) {
        if let Outcome::Running(token) = &self.outcome {
            token.cancel();
            self.outcome = Outcome::Cancelled;
        }
    }
}

#[derive(Default)]
pub(crate) struct Reviews(Mutex<HashMap<String, Job>>);

impl Reviews {
    fn prune(jobs: &mut HashMap<String, Job>) {
        jobs.retain(|_, job| {
            if job.running() && job.started.elapsed() > DEADLINE {
                job.cancel();
                job.outcome = Outcome::Failed(Failure::TimedOut);
            }
            job.started.elapsed() < RETENTION
        });
    }

    fn begin(
        &self,
        id: &str,
        ticket: &str,
        previous: Option<&str>,
    ) -> Option<(String, CancellationToken)> {
        let mut jobs = self.0.lock();
        Self::prune(&mut jobs);
        if let Some(job) = jobs.get_mut(id) {
            if job.ticket == ticket {
                if job.running() || previous != Some(&job.attempt) {
                    return None;
                }
            } else {
                job.cancel();
            }
        }
        if jobs.values().filter(|j| j.running()).count() >= 2 {
            return None;
        }
        if jobs.len() >= MAX_ENTRIES && !jobs.contains_key(id) {
            let old = jobs
                .iter()
                .filter(|(_, j)| !j.running())
                .min_by_key(|(_, j)| j.started)?
                .0
                .clone();
            jobs.remove(&old);
        }
        let attempt = uuid::Uuid::new_v4().to_string();
        let cancel = CancellationToken::new();
        jobs.insert(
            id.into(),
            Job {
                attempt: attempt.clone(),
                ticket: ticket.into(),
                started: Instant::now(),
                outcome: Outcome::Running(cancel.clone()),
            },
        );
        Some((attempt, cancel))
    }

    fn finish(&self, id: &str, attempt: &str, result: std::result::Result<Vec<Anchor>, Failure>) {
        let mut jobs = self.0.lock();
        if let Some(job) = jobs
            .get_mut(id)
            .filter(|j| j.attempt == attempt && j.running())
        {
            job.outcome = match result {
                Ok(items) => Outcome::Complete(items),
                Err(reason) => Outcome::Failed(reason),
            };
        }
    }
}

struct Target {
    provider: String,
    route: ResolvedModel,
    ticket: String,
    sample: Sample,
}

async fn target(state: &AppState, session: &Session) -> Option<Target> {
    // A new chat turn changes the write revision but may leave the reviewed
    // archive and summary untouched. Bind the result to its own inputs.
    let scope = super::SummarySegmentScope::for_session(session)?;
    if session.conversation_summary.as_ref()?.content.len() > super::MAX_BODY {
        return None;
    }
    let sample = Sample::from_session(session)?;
    let snapshot = digest((
        &session.id,
        scope.generation(),
        &session.conversation_summary,
        &session.compression_events,
        &sample,
    ))
    .ok()?;
    let config = state.config.read().await;
    let route = try_resolve_task_summary_model(&config, &config.provider, &state.provider_registry)
        .ok()??;
    let selected = config.defaults.as_ref().map(|d| {
        d.task_summary
            .as_ref()
            .or(d.fast.as_ref())
            .unwrap_or(&d.chat)
    });
    let provider = selected.map_or_else(|| config.provider.clone(), |d| d.provider.clone());
    let instance = config.provider_instances.get(&provider);
    let ticket = digest((
        snapshot,
        &provider,
        &route.model_name,
        selected,
        instance.map(|x| {
            (
                &x.provider_type,
                &x.base_url,
                &x.credential_ref,
                &x.request_overrides,
                &x.responses_only_models,
                &x.extra,
                x.reasoning_effort,
            )
        }),
    ))
    .ok()?;
    Some(Target {
        provider,
        route,
        ticket,
        sample,
    })
}

pub(super) async fn describe(state: &AppState, session: &Session) -> Option<Value> {
    let target = target(state, session).await?;
    let mut jobs = state.summary_reviews.0.lock();
    Reviews::prune(&mut jobs);
    let existing = jobs.get(&session.id).filter(|j| j.ticket == target.ticket);
    let mut view = json!({"provider":target.provider,"model":target.route.model_name,"ticket":target.ticket,
        "sources":target.sample.count(),"partial":target.sample.partial,"attempt":existing.map(|j|&j.attempt)});
    let status = match existing.map(|j| &j.outcome) {
        None => "idle",
        Some(Outcome::Running(_)) => "running",
        Some(Outcome::Cancelled) => "cancelled",
        Some(Outcome::Failed(reason)) => {
            view["reason"] = json!(reason);
            "failed"
        }
        Some(Outcome::Complete(items)) => {
            view["findings"] = json!(target.sample.render(items)?);
            "complete"
        }
    };
    view["status"] = json!(status);
    Some(view)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {
    revision: String,
    ticket: String,
    previous: Option<String>,
}

/// Read-only snapshot admission. Never reserve the session writer or submit a turn.
pub async fn start_summary_review(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<Start>,
) -> Result<HttpResponse> {
    let id = path.into_inner();
    let Some(session) = state
        .storage
        .load_session(&id)
        .await
        .map_err(|_| crate::error::json_internal_server_error("Unable to read the summary"))?
    else {
        return Ok(not_found());
    };
    if session.kind != SessionKind::Root
        || !session.authority_identity.is_ordinary()
        || !verified(&session)
        || revision(&session)? != body.revision
    {
        return Ok(conflict("Reload the current summary"));
    }
    let Some(target) = target(&state, &session)
        .await
        .filter(|t| t.ticket == body.ticket)
    else {
        return Ok(conflict("Review route or summary changed"));
    };
    let jobs = state.summary_reviews.clone();
    let Some((attempt, cancel)) = jobs.begin(&id, &target.ticket, body.previous.as_deref()) else {
        return Ok(conflict("Review already requested or capacity reached"));
    };
    let receipt = json!({"session_id":id,"attempt":attempt,"revision":body.revision});
    tokio::spawn(async move {
        let result = tokio::select! {
            biased;
            _=cancel.cancelled()=>return,
            result=tokio::time::timeout(DEADLINE,target.sample.review(&target.route))=>result.unwrap_or(Err(Failure::TimedOut)),
        };
        jobs.finish(&id, &attempt, result);
    });
    Ok(HttpResponse::Accepted()
        .insert_header(("Cache-Control", "no-store"))
        .json(receipt))
}

pub async fn summary_review_status(
    state: web::Data<AppState>,
    path: web::Path<(String, String)>,
) -> HttpResponse {
    let (id, attempt) = path.into_inner();
    let mut jobs = state.summary_reviews.0.lock();
    Reviews::prune(&mut jobs);
    let running = jobs
        .get(&id)
        .is_some_and(|job| job.attempt == attempt && job.running());
    HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(json!({"session_id":id,"attempt":attempt,"running":running}))
}

pub async fn cancel_summary_review(
    state: web::Data<AppState>,
    path: web::Path<(String, String)>,
) -> HttpResponse {
    let (id, attempt) = path.into_inner();
    let mut jobs = state.summary_reviews.0.lock();
    let Some(job) = jobs
        .get_mut(&id)
        .filter(|job| job.attempt == attempt && job.running())
    else {
        return conflict("Review no longer running");
    };
    job.cancel();
    HttpResponse::Ok().json(json!({"session_id":id,"attempt":attempt,"status":"cancelled"}))
}
