use actix_web::{web, HttpResponse};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{app_state::AppState, error::AppError};

use crate::handlers::openai::forward::ForwardedRequest;
use sse::wrap_sse_data;
use worker::{spawn_stream_worker, StreamWorkerArgs};

pub(super) mod sse;
#[cfg(test)]
mod tests;
mod worker;

pub(super) fn respond(app_state: web::Data<AppState>, forwarded: ForwardedRequest) -> HttpResponse {
    let (tx, rx) = mpsc::channel(10);

    spawn_stream_worker(StreamWorkerArgs {
        stream_result: forwarded.chunks,
        tx,
        model: forwarded.display_model,
        metrics: app_state.metrics_service.collector(),
        forward_id: forwarded.forward_id,
        estimated_prompt_tokens: forwarded.estimated_prompt_tokens,
    });

    let stream = ReceiverStream::new(rx)
        .map(|result| result.map(wrap_sse_data).map_err(AppError::InternalError));

    HttpResponse::Ok()
        .content_type("text/event-stream")
        .streaming(stream)
}
