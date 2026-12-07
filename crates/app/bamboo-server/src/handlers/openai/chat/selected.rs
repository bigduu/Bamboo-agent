//! OpenAI response projection of an already authorized, selected Bamboo run.

use std::time::Duration;

use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_domain::TokenUsage;
use bamboo_engine::runtime::execution::visible_messages::SelectedRunOutputSnapshot;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::{
    app_state::AppState,
    handlers::llm_compat::{
        activation,
        selected_output::{
            check_finish, response, visible_text, Observation, OutputError, MODEL, REVISED,
            UNAVAILABLE,
        },
    },
};

use super::stream::sse::{done_marker_bytes, wrap_sse_data};

fn error_body(error: OutputError) -> Value {
    json!({"error": {
        "message": error.message,
        "type": if error.status.is_client_error() { "invalid_request_error" } else { "server_error" },
        "param": null,
        "code": error.code,
    }})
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
                    yield Ok(frame(error_body(error)));
                    return;
                }
            };
            let finish = snapshot.final_status.map(|_| check_finish(&snapshot));
            let text = visible_text(&snapshot);
            let Some(delta) = text.strip_prefix(sent.as_str()) else {
                let error = finish.and_then(Result::err).unwrap_or(REVISED);
                yield Ok(frame(error_body(error)));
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
                    yield Ok(frame(error_body(error)));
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
        Err(error) => return response(&run, error.status).json(error_body(error)),
    };
    let created_at = observation.created_at();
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
        Err(error) => response(&run, error.status).json(error_body(error)),
    }
}
