//! OpenAI response projection of an already authorized, selected Bamboo run.

use std::sync::Arc;
use std::time::Duration;

use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_domain::TokenUsage;
use bamboo_engine::runtime::execution::visible_messages::{
    SelectedRunFinalStatus, SelectedRunOutputIdentity, SelectedRunOutputSnapshot,
    VisibleMessageStream,
};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt};
use serde_json::{json, Value};
use tokio::time::{Instant, MissedTickBehavior};

use crate::{
    app_state::AppState,
    handlers::{
        agent::run_output::{read_checkpoint, retain_checkpoint, selected_root_generation},
        llm_compat::activation::{self, ActivatedRun},
    },
};

use super::stream::sse::{done_marker_bytes, wrap_sse_data};

const MODEL: &str = "bamboo-agent";

#[derive(Clone, Copy)]
struct OutputError {
    status: StatusCode,
    code: &'static str,
    message: &'static str,
}

const UNAVAILABLE: OutputError = OutputError {
    status: StatusCode::GONE,
    code: "selected_output_unavailable",
    message: "Complete output for this selected run is no longer available",
};

const CHANGED: OutputError = OutputError {
    status: StatusCode::CONFLICT,
    code: "selected_output_generation_changed",
    message: "Selected output identity or conversation generation changed",
};

impl OutputError {
    fn body(self) -> Value {
        json!({"error": {
            "message": self.message,
            "type": if self.status.is_client_error() { "invalid_request_error" } else { "server_error" },
            "param": null,
            "code": self.code,
        }})
    }
}

struct Target {
    session_id: String,
    run_id: String,
    birth: DateTime<Utc>,
    input_id: String,
    ingress_seq: u64,
    generation: Option<String>,
}

impl Target {
    fn matches(&self, identity: &SelectedRunOutputIdentity) -> bool {
        identity.session_id == self.session_id
            && identity.run_id == self.run_id
            && identity.session_created_at == self.birth
            && identity.message_id.as_str() == self.input_id
            && identity.ingress_seq == self.ingress_seq
            && identity.conversation_ledger_sha256 == self.generation
    }

    async fn verify(
        &self,
        state: &AppState,
        final_stream: Option<&VisibleMessageStream>,
    ) -> Result<(), OutputError> {
        let _guard = state.persistence.acquire_lock(&self.session_id).await;
        if generation(state, &self.session_id, self.birth).await? != self.generation {
            return Err(CHANGED);
        }
        if let Some(stream) = final_stream {
            let bounded = stream.selected_output_snapshot().ok_or(UNAVAILABLE)?;
            if !self.matches(&bounded.identity) || bounded.final_status.is_none() {
                return Err(CHANGED);
            }
            // Confirm the final evidence before completing the response. A
            // successor can reclaim the runner as soon as it finalizes.
            retain_checkpoint(state, bounded)
                .await
                .map_err(|_| OutputError {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    message: "Selected run output checkpoint is unavailable",
                    ..UNAVAILABLE
                })?;
        }
        Ok(())
    }
}

async fn generation(
    state: &AppState,
    session_id: &str,
    birth: DateTime<Utc>,
) -> Result<Option<String>, OutputError> {
    selected_root_generation(state, session_id, birth)
        .await
        .map_err(|(status, message)| OutputError {
            status,
            message,
            code: if status == StatusCode::CONFLICT {
                CHANGED.code
            } else {
                UNAVAILABLE.code
            },
        })
}

struct Observation {
    state: web::Data<AppState>,
    target: Target,
    stream: Option<Arc<VisibleMessageStream>>,
    initial: SelectedRunOutputSnapshot,
}

impl Observation {
    async fn open(state: web::Data<AppState>, run: &ActivatedRun) -> Result<Self, OutputError> {
        let birth = DateTime::parse_from_rfc3339(&run.birth)
            .map_err(|_| CHANGED)?
            .with_timezone(&Utc);
        let guard = state.persistence.acquire_lock(&run.session_id).await;
        let target = Target {
            session_id: run.session_id.clone(),
            run_id: run.run_id.clone(),
            birth,
            input_id: run.input_id.clone(),
            ingress_seq: run.ingress_seq,
            generation: generation(&state, &run.session_id, birth).await?,
        };
        let stream = if let Some(stream) = &run.live_output {
            Some(Arc::clone(stream))
        } else {
            state
                .agent_runners
                .read()
                .await
                .get(&run.session_id)
                .filter(|runner| runner.run_id == run.run_id)
                .map(|runner| Arc::clone(&runner.visible_messages))
        };
        let initial = if let Some(stream) = &stream {
            stream.selected_live_output()
        } else {
            read_checkpoint(&state, &run.session_id, &run.run_id, birth)
                .await
                .map_err(|_| OutputError {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    message: "Selected run output checkpoint is unavailable",
                    ..UNAVAILABLE
                })?
        }
        .ok_or(UNAVAILABLE)?;
        if !target.matches(&initial.identity) {
            return Err(CHANGED);
        }
        if stream.is_none()
            && (initial.final_status.is_none()
                || (initial.truncated
                    && !initial.suspended
                    && initial.final_status == Some(SelectedRunFinalStatus::Completed)))
        {
            return Err(UNAVAILABLE);
        }
        drop(guard);
        Ok(Self {
            state,
            target,
            stream,
            initial,
        })
    }

    fn updates(
        self,
        send_progress: bool,
    ) -> impl Stream<Item = Result<SelectedRunOutputSnapshot, OutputError>> {
        async_stream::try_stream! {
            let Self { state, target, stream, initial } = self;
            let mut position = (initial.output.version, initial.final_status);
            let finalized = initial.final_status.is_some();
            if let (true, Some(stream)) = (finalized, stream.as_deref()) {
                target.verify(&state, Some(stream)).await?;
            }
            if send_progress || finalized {
                yield initial;
            }
            if finalized {
                return;
            }
            let stream = stream.ok_or(UNAVAILABLE)?;
            let mut poll = tokio::time::interval(Duration::from_millis(50));
            poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut verified = Instant::now();
            loop {
                poll.tick().await;
                let current = stream.selected_output_position();
                if verified.elapsed() >= Duration::from_secs(1) {
                    target.verify(&state, None).await?;
                    let still_current = state.agent_runners.read().await
                        .get(&target.session_id)
                        .is_some_and(|runner| Arc::ptr_eq(&runner.visible_messages, &stream));
                    if !still_current && stream.selected_output_position().1.is_none() {
                        Err(UNAVAILABLE)?;
                    }
                    verified = Instant::now();
                }
                if current == position || (!send_progress && current.1.is_none()) {
                    continue;
                }
                let snapshot = stream.selected_live_output().ok_or(UNAVAILABLE)?;
                position = (snapshot.output.version, snapshot.final_status);
                let finalized = snapshot.final_status.is_some();
                if finalized {
                    target.verify(&state, Some(&stream)).await?;
                }
                yield snapshot;
                if finalized {
                    return;
                }
            }
        }
    }
}

struct Envelope {
    id: String,
    created: u64,
}

impl Envelope {
    fn chunk(&self, choices: Value, include_usage: bool, usage: Option<TokenUsage>) -> Bytes {
        let mut chunk = json!({
            "id": self.id, "object": "chat.completion.chunk",
            "created": self.created, "model": MODEL, "choices": choices,
        });
        if include_usage {
            chunk["usage"] = json!(usage);
        }
        frame(chunk)
    }

    fn result(&self, snapshot: SelectedRunOutputSnapshot) -> Result<Value, OutputError> {
        check_finish(&snapshot)?;
        Ok(json!({
            "id": self.id, "object": "chat.completion", "created": self.created, "model": MODEL,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": visible_text(&snapshot)},
                         "finish_reason": "stop"}],
            "usage": snapshot.provider_usage,
        }))
    }
}

fn check_finish(snapshot: &SelectedRunOutputSnapshot) -> Result<(), OutputError> {
    if snapshot.suspended {
        return Err(OutputError {
            status: StatusCode::CONFLICT,
            code: "selected_run_suspended",
            message: "The selected run is waiting for a continuation",
        });
    }
    match snapshot.final_status {
        Some(SelectedRunFinalStatus::Completed)
            if snapshot.output.terminal.as_deref() == Some("complete") =>
        {
            Ok(())
        }
        Some(SelectedRunFinalStatus::Cancelled) => Err(OutputError {
            status: StatusCode::CONFLICT,
            code: "selected_run_cancelled",
            message: "The selected run was cancelled",
        }),
        Some(SelectedRunFinalStatus::Error) => Err(OutputError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "selected_run_failed",
            message: "The selected run failed",
        }),
        _ => Err(UNAVAILABLE),
    }
}

fn visible_text(snapshot: &SelectedRunOutputSnapshot) -> String {
    snapshot
        .output
        .messages
        .iter()
        .map(|message| message.content.as_str())
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn frame(value: Value) -> Bytes {
    wrap_sse_data(Bytes::from(value.to_string()))
}

fn sse(
    observation: Observation,
    envelope: Envelope,
    include_usage: bool,
) -> impl Stream<Item = Result<Bytes, actix_web::Error>> {
    async_stream::stream! {
        yield Ok(envelope.chunk(
            json!([{"index": 0, "delta": {"role": "assistant"}, "finish_reason": null}]),
            include_usage, None,
        ));
        let mut updates = Box::pin(observation.updates(true));
        let mut sent = String::new();
        let mut heartbeat = tokio::time::interval_at(
            Instant::now() + Duration::from_secs(15),
            Duration::from_secs(15),
        );
        loop {
            let update = tokio::select! {
                update = updates.next() => update,
                _ = heartbeat.tick() => {
                    yield Ok(Bytes::from_static(b": keep-alive\n\n"));
                    continue;
                }
            };
            let snapshot = match update.unwrap_or(Err(UNAVAILABLE)) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    yield Ok(frame(error.body()));
                    return;
                }
            };
            let finish = snapshot.final_status.map(|_| check_finish(&snapshot));
            let text = visible_text(&snapshot);
            let Some(delta) = text.strip_prefix(sent.as_str()) else {
                let error = finish.and_then(Result::err).unwrap_or(OutputError {
                    status: StatusCode::CONFLICT,
                    code: "selected_output_revised",
                    message: "The selected run revised text already sent to this stream",
                });
                yield Ok(frame(error.body()));
                return;
            };
            if !delta.is_empty() {
                yield Ok(envelope.chunk(
                    json!([{"index": 0, "delta": {"content": delta}, "finish_reason": null}]),
                    include_usage, None,
                ));
                sent = text;
            }
            if let Some(finish) = finish {
                if let Err(error) = finish {
                    yield Ok(frame(error.body()));
                    return;
                }
                yield Ok(envelope.chunk(
                    json!([{"index": 0, "delta": {}, "finish_reason": "stop"}]),
                    include_usage, None,
                ));
                if let Some(usage) = snapshot.provider_usage.filter(|_| include_usage) {
                    yield Ok(envelope.chunk(json!([]), true, Some(usage)));
                }
                yield Ok(wrap_sse_data(done_marker_bytes()));
                return;
            }
        }
    }
}

fn response(run: &ActivatedRun, status: StatusCode) -> actix_web::HttpResponseBuilder {
    let mut builder = run.response(status);
    builder
        .insert_header(("Bamboo-Run-Id", run.run_id.as_str()))
        .insert_header(("Bamboo-Output-Scope", "visible_messages"));
    builder
}

pub(super) async fn complete(
    state: web::Data<AppState>,
    http: HttpRequest,
    stream: bool,
    include_usage: bool,
) -> HttpResponse {
    let run = match activation::activate_completion(state.clone(), http).await {
        Ok(run) => run,
        Err(response) => return *response,
    };
    let observation = match Observation::open(state, &run).await {
        Ok(observation) => observation,
        Err(error) => return response(&run, error.status).json(error.body()),
    };
    let created_at = observation
        .initial
        .run_created_at
        .or_else(|| {
            observation
                .initial
                .output
                .messages
                .first()
                .map(|message| message.created_at)
        })
        .unwrap_or(observation.target.birth);
    let envelope = Envelope {
        id: format!("chatcmpl-{}", run.run_id),
        created: u64::try_from(created_at.timestamp()).unwrap_or(0),
    };
    if stream {
        return response(&run, StatusCode::OK)
            .content_type("text/event-stream")
            .streaming(sse(observation, envelope, include_usage));
    }
    let mut updates = Box::pin(observation.updates(false));
    match updates
        .next()
        .await
        .unwrap_or(Err(UNAVAILABLE))
        .and_then(|snapshot| envelope.result(snapshot))
    {
        Ok(body) => response(&run, StatusCode::OK).json(body),
        Err(error) => response(&run, error.status).json(error.body()),
    }
}
