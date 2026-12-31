//! A summary identity covers the actual request budget; a projection
//! additionally binds the live context. A timeout can donate its maps once.
use super::*;

impl Pass<'_> {
    pub(super) fn attempt(
        &self,
        session: &Session,
        candidate: &CompressionCandidatePlan,
        route: &SummaryModelRoute,
        compression_instructions: &Option<String>,
        summary_request_budget: &SummaryRequestBudget,
    ) -> Option<AutomaticMessageSummaryAttempt> {
        if !self.request.message_summary || !self.request.automatic_summary {
            return None;
        }
        let model_name = self.request.model_name;
        let summary_model = route.model.as_str();
        let summary_provider = &route.provider;
        candidate
            .message_summary_fingerprint()
            .and_then(|candidate| {
                let QueuedRouteIdentity::Stable(provider) = queued_identity_for(summary_provider)
                else {
                    return None;
                };
                // Compression dispatches through the live handle. Suppression
                // needs a route whose identity stays valid through that dispatch.
                if !matches!(summary_provider.queued_provider_snapshot(), Ok(None)) {
                    return None;
                }
                let mut hasher = DefaultHasher::new();
                (
                    candidate,
                    &session.id,
                    session.created_at,
                    session.conversation_revision(),
                    model_name,
                    summary_model,
                    summary_provider.default_compression_reasoning_effort(summary_model),
                    compression_instructions,
                )
                    .hash(&mut hasher);
                (
                    summary_request_budget.context_window_tokens,
                    summary_request_budget.context_window_is_estimate,
                    summary_request_budget.max_input_tokens,
                    summary_request_budget.max_output_tokens,
                    summary_request_budget.safety_margin_tokens,
                    summary_request_budget.safe_window_percent,
                    summary_request_budget.target_summary_tokens,
                    summary_request_budget.target_ratio.to_bits(),
                )
                    .hash(&mut hasher);
                Some(AutomaticMessageSummaryAttempt::new(
                    hasher.finish(),
                    &provider,
                ))
            })
    }

    pub(super) fn retry(
        &self,
        attempt: Option<&AutomaticMessageSummaryAttempt>,
        projection: Option<&ProjectionAttempt>,
    ) -> (Option<Reason>, HashSet<[u8; 32]>) {
        let config = self.request.config;
        let mut resume_maps = HashSet::new();
        let repeated = attempt.and_then(|attempt| {
            let mut previous = config.automatic_message_summary_no_progress.lock();
            match previous.as_mut() {
                Some(AutomaticMessageSummaryNoProgress::AboveTarget(previous))
                    if previous.matches(attempt) =>
                {
                    Some(Reason::AboveTarget)
                }
                Some(AutomaticMessageSummaryNoProgress::ProviderRequestAboveTarget {
                    summary,
                    projection: previous,
                }) if summary.matches(attempt)
                    && projection.is_some_and(|(current, _)| previous.matches(current)) =>
                {
                    Some(Reason::AboveTarget)
                }
                Some(AutomaticMessageSummaryNoProgress::TimedOut {
                    summary,
                    resume_maps: saved,
                }) if summary.matches(attempt) => {
                    // Claim at most one continuation. The existing round deadline
                    // prevents a timeout from starting another pass in this round.
                    resume_maps = std::mem::take(saved);
                    resume_maps.is_empty().then_some(Reason::Deadline)
                }
                _ => None,
            }
        });

        (repeated, resume_maps)
    }

    pub(super) fn repeated(&self, reason: Reason) -> Outcome {
        let Request {
            cancel_token,
            round_deadline,
            ..
        } = self.request;
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Err(AgentError::Cancelled);
        }
        if reason == Reason::Deadline {
            // A timed-out attempt has a terminal receipt already.
            round_deadline.protect_after_timeout();
            return Ok(false);
        }
        round_deadline.protect();

        self.request.defer_no_progress();
        Ok(false)
    }

    pub(super) fn timeout(
        &self,
        attempt: AutomaticMessageSummaryAttempt,
        summarizer: &LlmSummarizer,
        cached_maps: &HashSet<[u8; 32]>,
    ) {
        let config = self.request.config;
        let completed = summarizer.completed_retry_maps();
        // A completed map is useful progress even if reduction timed
        // out. Another stalled reduction alone never earns a retry.
        *config.automatic_message_summary_no_progress.lock() =
            Some(AutomaticMessageSummaryNoProgress::TimedOut {
                summary: attempt,
                resume_maps: if completed.len() > cached_maps.len()
                    && completed.is_superset(cached_maps)
                {
                    completed
                } else {
                    HashSet::new()
                },
            });
    }
}
