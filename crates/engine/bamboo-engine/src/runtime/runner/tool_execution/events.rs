use tokio::sync::mpsc;

use bamboo_agent_core::AgentEvent;
use bamboo_metrics::MetricsCollector;

pub(super) async fn send_event_with_metrics(
    event_tx: &mpsc::Sender<AgentEvent>,
    metrics_collector: Option<&MetricsCollector>,
    session_id: &str,
    round_id: &str,
    event: AgentEvent,
) {
    send_event_with_poll_metrics(
        event_tx,
        metrics_collector,
        session_id,
        round_id,
        event,
        None,
    )
    .await;
}

pub(super) async fn send_event_with_poll_metrics(
    event_tx: &mpsc::Sender<AgentEvent>,
    metrics_collector: Option<&MetricsCollector>,
    session_id: &str,
    round_id: &str,
    event: AgentEvent,
    empty_running_poll: Option<bool>,
) {
    if let Some(metrics) = metrics_collector {
        // This synchronous call is on the tool event path before delivery.
        // Measure it separately from the collector's SQLite blocking tasks.
        let tool_call_id = match &event {
            AgentEvent::ToolStart { tool_call_id, .. }
            | AgentEvent::ToolComplete { tool_call_id, .. }
            | AgentEvent::ToolError { tool_call_id, .. } => Some(tool_call_id),
            _ => None,
        };
        let started = (tool_call_id.is_some()
            && bamboo_metrics::storage::metrics_timing_enabled())
        .then(std::time::Instant::now);
        metrics.record_agent_event_with_poll(session_id, round_id, &event, empty_running_poll);
        if let (Some(started), Some(tool_call_id)) = (started, tool_call_id) {
            tracing::debug!(
                target: "bamboo.metrics_sqlite",
                phase = "foreground_tool_metrics", origin = "runner",
                items = 1, elapsed_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                ok = true, tool_call_id = %tool_call_id,
                "metrics timing"
            );
        }
    }

    let _ = event_tx.send(event).await;
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use super::send_event_with_metrics;
    use bamboo_agent_core::AgentEvent;

    #[tokio::test]
    async fn send_event_with_metrics_forwards_event_without_collector() {
        let (tx, mut rx) = mpsc::channel(4);
        send_event_with_metrics(
            &tx,
            None,
            "session-1",
            "round-1",
            AgentEvent::Token {
                content: "hello".to_string(),
            },
        )
        .await;

        let event = rx.recv().await.expect("event should be sent");
        match event {
            AgentEvent::Token { content } => assert_eq!(content, "hello"),
            other => panic!("unexpected event: {other:?}"),
        }
    }
}
