//! Project the visible output of one Native run into the Responses protocol.

use std::{collections::BTreeMap, time::Duration};

use actix_web::{
    body::{EitherBody, MessageBody},
    dev::{ServiceRequest, ServiceResponse},
    http::{header, Method, StatusCode},
    middleware::Next,
    web, Error, HttpRequest, HttpResponse,
};
use bamboo_engine::runtime::execution::visible_messages::SelectedRunOutputSnapshot;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::time::{Instant, MissedTickBehavior};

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

use super::super::types::{
    ResponsesCreateResponse, ResponsesInputTokensDetails, ResponsesOutputItem,
    ResponsesOutputTokensDetails, ResponsesStreamEvent, ResponsesUsage,
};
use super::{output::build_output_items, stream::events};

fn error_body(status: StatusCode, code: Option<&str>, message: &str) -> Value {
    let kind = match status {
        StatusCode::UNAUTHORIZED => "authentication_error",
        StatusCode::FORBIDDEN => "permission_error",
        status if status.is_client_error() => "invalid_request_error",
        _ => "server_error",
    };
    json!({"error": {"type": kind, "code": code, "message": message, "param": null}})
}

pub(super) fn invalid_body() -> HttpResponse {
    HttpResponse::BadRequest()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(error_body(
            StatusCode::BAD_REQUEST,
            Some("unsupported_bamboo_activation_body"),
            "Selected Responses completion requires model=bamboo-agent, empty input and optional empty tools and stream",
        ))
}

pub(crate) async fn selected_responses_access_errors<B: MessageBody + 'static>(
    request: ServiceRequest,
    next: Next<B>,
) -> Result<ServiceResponse<EitherBody<B>>, Error> {
    let selected = request.method() == Method::POST
        && request.path() == "/openai/v1/responses"
        && activation::completion_requested(request.request());
    activation::format_selected_access_errors(request, next, selected, error_body).await
}

#[derive(Serialize)]
struct SelectedResponse {
    #[serde(flatten)]
    response: ResponsesCreateResponse,
    parallel_tool_calls: bool,
    tool_choice: &'static str,
    tools: [(); 0],
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<BTreeMap<&'static str, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<ResponseFailure>,
}

#[derive(Serialize)]
struct ResponseFailure {
    code: &'static str,
    message: &'static str,
}

struct Projection {
    response_id: String,
    message_id: String,
    created_at: u64,
}

impl Projection {
    fn body(&self, status: &str, output: Vec<ResponsesOutputItem>) -> SelectedResponse {
        SelectedResponse {
            response: ResponsesCreateResponse {
                id: self.response_id.clone(),
                object: "response".into(),
                created_at: self.created_at,
                model: MODEL.into(),
                status: status.into(),
                output,
                usage: None,
            },
            parallel_tool_calls: false,
            tool_choice: "none",
            tools: [],
            metadata: None,
            error: None,
        }
    }

    fn output(&self, text: String) -> Vec<ResponsesOutputItem> {
        if text.is_empty() {
            return Vec::new();
        }
        build_output_items(&self.message_id, text, Vec::new())
    }

    fn failure(&self, error: OutputError, sent: String, sequence: &mut u64) -> Bytes {
        if error.code == "selected_run_failed" {
            let mut output = self.output(sent);
            if let [ResponsesOutputItem::Message(message)] = output.as_mut_slice() {
                message.status = Some("incomplete".into());
            }
            let mut body = self.body("failed", output);
            body.error = Some(ResponseFailure {
                code: "server_error",
                message: error.message,
            });
            return frame(lifecycle("response.failed", body), sequence);
        }
        // Report cancellation and observation errors as typed Responses error events.
        events::raw_event_to_sse_bytes(
            "error",
            &json!({"code": error.code, "message": error.message, "param": null}),
            sequence,
        )
    }

    fn completed(
        &self,
        output: Vec<ResponsesOutputItem>,
        snapshot: &SelectedRunOutputSnapshot,
    ) -> SelectedResponse {
        let mut body = self.body("completed", output);
        let Some(totals) = snapshot.provider_usage else {
            return body;
        };
        let details = snapshot.provider_usage_details.unwrap_or_default();
        if let (Some(cached), Some(cache_write), Some(reasoning)) = (
            details.cache_read_input_tokens,
            details.cache_write_input_tokens,
            details.reasoning_tokens,
        ) {
            body.response.usage = Some(ResponsesUsage {
                input_tokens: Some(totals.prompt_tokens),
                input_tokens_details: Some(ResponsesInputTokensDetails {
                    cached_tokens: Some(cached),
                    cache_write_tokens: Some(cache_write),
                }),
                output_tokens: Some(totals.completion_tokens),
                output_tokens_details: Some(ResponsesOutputTokensDetails {
                    reasoning_tokens: Some(reasoning),
                }),
                total_tokens: Some(totals.total_tokens),
            });
        } else {
            // Standard usage requires all three breakdown counters. Preserve the
            // known measurements as string-valued response metadata.
            body.metadata = Some(
                [
                    ("bamboo_input_tokens", Some(totals.prompt_tokens)),
                    ("bamboo_output_tokens", Some(totals.completion_tokens)),
                    ("bamboo_total_tokens", Some(totals.total_tokens)),
                    ("bamboo_cached_tokens", details.cache_read_input_tokens),
                    (
                        "bamboo_cache_write_tokens",
                        details.cache_write_input_tokens,
                    ),
                    ("bamboo_reasoning_tokens", details.reasoning_tokens),
                ]
                .into_iter()
                .filter_map(|(field, count)| count.map(|count| (field, count.to_string())))
                .collect(),
            );
        }
        body
    }
}

fn lifecycle(event_type: &str, body: SelectedResponse) -> ResponsesStreamEvent<SelectedResponse> {
    ResponsesStreamEvent {
        event_type: event_type.into(),
        response: Some(body),
        ..Default::default()
    }
}

fn frame<T: Serialize>(mut event: ResponsesStreamEvent<T>, sequence: &mut u64) -> Bytes {
    if matches!(
        event.event_type.as_str(),
        "response.output_text.delta" | "response.output_text.done"
    ) {
        event.logprobs = Some(Vec::new());
    }
    events::event_to_sse_bytes(&events::sequence_event(event, sequence))
}

fn stream(
    observation: Observation,
    projection: Projection,
) -> impl Stream<Item = Result<Bytes, Error>> {
    async_stream::stream! {
        let mut sequence = 0;
        for kind in ["response.created", "response.in_progress"] {
            let started = projection.body("in_progress", Vec::new());
            yield Ok(frame(lifecycle(kind, started), &mut sequence));
        }
        let mut updates = Box::pin(observation.updates(true));
        let mut sent = String::new();
        let interval = Duration::from_secs(15);
        let mut heartbeat = tokio::time::interval_at(Instant::now() + interval, interval);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let update = tokio::select! {
                update = updates.next() => update.unwrap_or(Err(UNAVAILABLE)),
                _ = heartbeat.tick() => {
                    yield Ok(Bytes::from_static(b": keep-alive\n\n"));
                    continue;
                }
            };
            let snapshot = match update {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    yield Ok(projection.failure(error, sent, &mut sequence));
                    return;
                }
            };
            let finish = snapshot.final_status.map(|_| check_finish(&snapshot));
            let text = visible_text(&snapshot);
            let Some(delta) = text.strip_prefix(sent.as_str()) else {
                let error = finish.and_then(Result::err).unwrap_or(REVISED);
                yield Ok(projection.failure(error, sent, &mut sequence));
                return;
            };
            if !delta.is_empty() {
                let (response_id, message_id) = (&projection.response_id, &projection.message_id);
                if sent.is_empty() {
                    yield Ok(frame(events::message_item_added_event(response_id, message_id), &mut sequence));
                    yield Ok(frame(events::message_content_part_added_event(response_id, message_id), &mut sequence));
                }
                yield Ok(frame(events::output_text_delta_event(response_id, message_id, delta.into()), &mut sequence));
                sent = text;
            }
            if let Some(finish) = finish {
                if let Err(error) = finish {
                    yield Ok(projection.failure(error, sent, &mut sequence));
                    return;
                }
                let output = projection.output(sent);
                if let [ResponsesOutputItem::Message(message)] = output.as_slice() {
                    for event in events::message_item_done_events(&projection.response_id, message) {
                        yield Ok(frame(event, &mut sequence));
                    }
                }
                let completed = projection.completed(output, &snapshot);
                yield Ok(frame(lifecycle("response.completed", completed), &mut sequence));
                yield Ok(events::done_sse_bytes());
                return;
            }
        }
    }
}

pub(super) async fn complete(
    state: web::Data<AppState>,
    http: HttpRequest,
    streaming: bool,
) -> HttpResponse {
    let run = match activation::activate_completion(state.clone(), http).await {
        Ok(run) => run,
        Err(native) => return activation::format_admission_error(*native, error_body).await,
    };
    let observation = match Observation::open(state, &run).await {
        Ok(observation) => observation,
        Err(error) => {
            return response(&run, error.status).json(error_body(
                error.status,
                Some(error.code),
                error.message,
            ));
        }
    };
    let projection = Projection {
        response_id: format!("resp_{}", run.run_id),
        message_id: format!("msg_{}", run.run_id),
        created_at: observation.created_at().timestamp().try_into().unwrap_or(0),
    };
    if streaming {
        return response(&run, StatusCode::OK)
            .content_type("text/event-stream")
            .streaming(stream(observation, projection));
    }
    let mut updates = Box::pin(observation.updates(false));
    let result = updates
        .next()
        .await
        .unwrap_or(Err(UNAVAILABLE))
        .and_then(|snapshot| {
            check_finish(&snapshot)?;
            Ok(projection.completed(projection.output(visible_text(&snapshot)), &snapshot))
        });
    match result {
        Ok(body) => response(&run, StatusCode::OK).json(body),
        Err(error) => response(&run, error.status).json(error_body(
            error.status,
            Some(error.code),
            error.message,
        )),
    }
}
