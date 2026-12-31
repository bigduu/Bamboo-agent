use bytes::Bytes;
use futures::StreamExt;
use tokio::sync::mpsc;

use bamboo_llm::provider::LLMStream;
use bamboo_metrics::{ForwardStatus, MetricsCollector};

use super::super::super::types::{ResponsesOutputItem, ResponsesStreamEvent};
use super::super::output::{build_completed_response, ResponseOutput, Update};
use super::events::{
    completed_event, created_event, done_sse_bytes, event_to_sse_bytes, failed_sse_bytes,
    function_call_item_events, message_content_part_added_event, message_item_added_event,
    message_item_done_events, output_text_delta_event, raw_event_to_sse_bytes, sequence_event,
};

pub(super) struct StreamWorkerArgs {
    pub(super) stream_result: LLMStream,
    pub(super) tx: mpsc::Sender<Result<Bytes, anyhow::Error>>,
    pub(super) metrics: MetricsCollector,
    pub(super) forward_id: String,
    pub(super) fallback_response_id: String,
    pub(super) message_id: String,
    pub(super) created_at: u64,
    pub(super) resolved_model: String,
    pub(super) estimated_prompt_tokens: u64,
}

pub(super) fn spawn_stream_worker(args: StreamWorkerArgs) {
    tokio::spawn(run_stream_worker(args));
}

struct ResponseEvents {
    tx: mpsc::Sender<Result<Bytes, anyhow::Error>>,
    next: u64,
}

impl ResponseEvents {
    async fn send<T: serde::Serialize>(&mut self, event: ResponsesStreamEvent<T>) -> bool {
        let event = sequence_event(event, &mut self.next);
        self.tx.send(Ok(event_to_sse_bytes(&event))).await.is_ok()
    }

    async fn fail(&self, message: &str) {
        // A truncated response must not look like a clean [DONE] (#355).
        let _ = self.tx.send(Ok(failed_sse_bytes(message, self.next))).await;
        self.done().await;
    }

    async fn done(&self) {
        let _ = self.tx.send(Ok(done_sse_bytes())).await;
    }
}

pub(super) async fn run_stream_worker(mut args: StreamWorkerArgs) {
    let mut events = ResponseEvents {
        tx: args.tx,
        next: 0,
    };
    let mut parts = ResponseOutput::default();
    let mut response_id = args.fallback_response_id;
    let mut saw_done = false;
    let mut raw_responses_mode = false;

    // A tool call only needs response.created. The first text delta also
    // opens the message item and its content part, in that order.
    let mut created = false;
    let mut message_started = false;
    let mut start = async |events: &mut ResponseEvents, id: &str, message_id: Option<&str>| {
        if !created {
            if !events
                .send(created_event(
                    id.to_owned(),
                    args.resolved_model.clone(),
                    args.created_at,
                ))
                .await
            {
                return false;
            }
            created = true;
        }
        if let Some(mid) = message_id.filter(|_| !message_started) {
            if !events.send(message_item_added_event(id, mid)).await
                || !events.send(message_content_part_added_event(id, mid)).await
            {
                return false;
            }
            message_started = true;
        }
        true
    };

    while let Some(chunk_result) = args.stream_result.next().await {
        match chunk_result.map(|chunk| parts.push(chunk)) {
            Ok(Update::Native { event_type, data }) => {
                raw_responses_mode = true;
                let bytes =
                    raw_event_to_sse_bytes(event_type.as_str(), data.as_ref(), &mut events.next);
                if events.tx.send(Ok(bytes)).await.is_err() {
                    break;
                }
            }
            Ok(Update::Id(id)) => {
                response_id = id;
                if !raw_responses_mode && !start(&mut events, &response_id, None).await {
                    break;
                }
            }
            Ok(Update::Text(text)) => {
                if raw_responses_mode {
                    continue;
                }
                let delta = output_text_delta_event(&response_id, &args.message_id, text);
                if !start(&mut events, &response_id, Some(&args.message_id)).await
                    || !events.send(delta).await
                {
                    break;
                }
            }
            Ok(Update::ToolCall) => {
                if !raw_responses_mode && !start(&mut events, &response_id, None).await {
                    break;
                }
            }
            Ok(Update::Done) => {
                saw_done = true;
                break;
            }
            Ok(Update::None) => {}
            Err(error) => {
                let message = error.to_string();
                tracing::error!("Stream error: {message}");
                args.metrics
                    .forward_failed(args.forward_id, message.clone());
                return events.fail(&message).await;
            }
        }
    }

    if !saw_done {
        let message = "Stream ended before a protocol completion event";
        args.metrics.forward_completed(
            args.forward_id,
            chrono::Utc::now(),
            None,
            ForwardStatus::Error,
            None,
            Some(message.to_owned()),
        );
        return events.fail(message).await;
    }

    let completion_tokens = parts.completion_tokens();
    let provider_usage = parts.usage;
    let (metrics_usage, metrics_details) =
        provider_usage.metrics_usage(args.estimated_prompt_tokens, completion_tokens);
    'finish: {
        if raw_responses_mode {
            events.done().await;
            break 'finish;
        }
        if !start(&mut events, &response_id, None).await {
            return;
        }
        let output = parts.into_items(&args.message_id);

        // Emit the standard per-item event sequence before response.completed:
        // output_item.done for the message item, then per function call
        // output_item.added → function_call_arguments.delta/.done →
        // output_item.done — Responses clients (Codex) collect items from
        // output_item.done, not from the completed payload alone (#525).
        // build_output_items puts the message item at output_index 0 and function
        // calls after it, so enumerate() indices are already the output indices.
        // If the client disconnects mid-burst, stop sending but fall through to
        // the metrics accounting below.
        for (output_index, item) in output.iter().enumerate() {
            let item_events = match item {
                ResponsesOutputItem::Message(message) => {
                    if !start(&mut events, &response_id, Some(&args.message_id)).await {
                        break 'finish;
                    }
                    message_item_done_events(&response_id, message)
                }
                ResponsesOutputItem::FunctionCall(fc) => {
                    function_call_item_events(&response_id, fc, output_index as u32)
                }
            };
            for event in item_events {
                if !events.send(event).await {
                    break 'finish;
                }
            }
        }

        let response = build_completed_response(
            response_id,
            args.created_at,
            args.resolved_model,
            output,
            provider_usage.response_usage(),
        );
        events.send(completed_event(response)).await;
        events.done().await;
    }
    args.metrics.forward_completed_with_details(
        args.forward_id,
        chrono::Utc::now(),
        Some(200),
        ForwardStatus::Success,
        Some(metrics_usage),
        metrics_details,
        None,
    );
}
