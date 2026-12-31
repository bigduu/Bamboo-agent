use super::super::stream::{format_sse_data, map_completion_stream_chunk};
use super::Forward;
use crate::error::AppError;
use crate::handlers::llm_compat::usage::{build_estimated_usage, estimate_completion_tokens};
use crate::handlers::openai::helpers::stream_utils::convert_chunk_to_openai;
use actix_web::HttpResponse;
use async_stream::stream;
use bamboo_llm::LLMStream;
use bamboo_metrics::types::ForwardStatus;
use bytes::Bytes;
use serde_json::json;

pub(super) fn stream(forward: Forward, mut stream: LLMStream) -> HttpResponse {
    let Forward {
        metrics,
        forward_id,
        response_model,
        estimated_prompt_tokens,
    } = forward;
    let stream = stream! {
        use futures::StreamExt;
        let mut had_error = false;
        let mut completion_text = String::new();

        while let Some(chunk_result) = stream.next().await {
            match chunk_result {
                Ok(chunk) => {
                    if let bamboo_llm::types::LLMChunk::Token(text) = &chunk {
                        completion_text.push_str(text);
                    }
                    if let Some(openai_chunk) = convert_chunk_to_openai(chunk, &response_model) {
                        let payload = map_completion_stream_chunk(&openai_chunk, &response_model);
                        if !payload.is_empty() {
                            yield Ok::<Bytes, AppError>(Bytes::from(payload));
                        }
                    }
                }
                Err(error) => {
                    had_error = true;
                    metrics.forward_completed(
                        forward_id.clone(),
                        chrono::Utc::now(),
                        None,
                        ForwardStatus::Error,
                        None,
                        Some(format!("Stream error: {error}")),
                    );
                    let payload = format_sse_data(json!({
                        "type": "error",
                        "error": {
                            "type": "api_error",
                            "message": format!("Stream error: {}", error)
                        }
                    }));
                    yield Ok::<Bytes, AppError>(Bytes::from(payload));
                    yield Ok::<Bytes, AppError>(Bytes::from("data: [DONE]\n\n"));
                    break;
                }
            }
        }
        yield Ok::<Bytes, AppError>(Bytes::from("data: [DONE]\n\n"));

        if !had_error {
            let completion_tokens = estimate_completion_tokens(&completion_text);
            metrics.forward_completed(
                forward_id,
                chrono::Utc::now(),
                Some(200),
                ForwardStatus::Success,
                Some(build_estimated_usage(
                    estimated_prompt_tokens,
                    completion_tokens,
                )),
                None,
            );
        }
    };

    HttpResponse::Ok()
        .content_type("text/event-stream")
        .streaming(stream)
}
