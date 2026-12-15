use bamboo_compression::PreparedContext;

pub(super) fn log_context_truncation(session_id: &str, prepared_context: &PreparedContext) {
    if prepared_context.truncation_occurred {
        tracing::info!(
            "[{}] Context hard-limit fit applied: removed {} segments, using {} tokens of {} ({:.1}%)",
            session_id,
            prepared_context.segments_removed,
            prepared_context.token_usage.total_tokens,
            prepared_context.token_usage.budget_limit,
            prepared_context.token_usage.usage_percentage()
        );
    }
}

/// Track the last dispatched stage even without an observer or a writable
/// event channel. Stage names come from the bounded summarizer.
#[derive(Clone)]
pub(super) struct SummaryTiming {
    id: String,
    started: tokio::time::Instant,
    stage: std::sync::Arc<parking_lot::Mutex<String>>,
}

impl SummaryTiming {
    pub(super) fn start(id: &str) -> Self {
        Self {
            id: id.into(),
            started: tokio::time::Instant::now(),
            stage: std::sync::Arc::new(parking_lot::Mutex::new("preparing".into())),
        }
    }

    pub(super) fn stage(&self, name: &str) {
        *self.stage.lock() = name.to_owned();
    }

    pub(super) fn elapsed_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    pub(super) fn current_stage(&self) -> String {
        self.stage.lock().clone()
    }

    pub(super) fn interrupted(&self, phase: &str, outcome: &str) {
        tracing::warn!(
            logical_pass_id = %self.id,
            logical_phase = phase,
            stage = %self.stage.lock(),
            elapsed_ms = self.elapsed_ms(),
            outcome,
            "Context summary interrupted before checkpoint"
        );
    }
}
