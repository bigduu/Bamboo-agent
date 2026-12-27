use actix_web::{web, HttpResponse};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::handlers::openai::forward::ForwardedRequest;
use crate::{app_state::AppState, error::AppError};

use super::super::helpers::now_unix_ts;
use worker::{spawn_stream_worker, StreamWorkerArgs};

#[cfg(test)]
mod errors;
pub(super) mod events;
#[cfg(test)]
mod tests;
mod worker;

pub(super) fn respond(app_state: web::Data<AppState>, forwarded: ForwardedRequest) -> HttpResponse {
    let (tx, rx) = mpsc::channel::<Result<bytes::Bytes, anyhow::Error>>(10);

    let message_id = format!("msg_{}", uuid::Uuid::new_v4());
    let created_at = now_unix_ts();

    spawn_stream_worker(StreamWorkerArgs {
        stream_result: forwarded.chunks,
        tx,
        metrics: app_state.metrics_service.collector(),
        forward_id: forwarded.forward_id,
        fallback_response_id: format!("resp_{}", uuid::Uuid::new_v4()),
        message_id,
        created_at,
        resolved_model: forwarded.display_model,
        estimated_prompt_tokens: forwarded.estimated_prompt_tokens,
    });

    let stream = ReceiverStream::new(rx).map(|result| result.map_err(AppError::InternalError));

    HttpResponse::Ok()
        .content_type("text/event-stream")
        .streaming(stream)
}
