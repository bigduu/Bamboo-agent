//! Adoption happens before checking the trigger. Cheap estimates are only
//! permitted for ordinary auto-compaction without provider-native replay.
use super::*;

use std::ops::ControlFlow::{self, Break, Continue};

/// A forced trigger wins even over a pending manual request. Only an
/// unforced threshold crossing is eligible for pre-summary pruning.
#[derive(Debug, PartialEq)]
pub(super) struct Trigger {
    pub(super) kind: CompressionTriggerType,
    pub(super) allow_pruning: bool,
}

impl Trigger {
    pub(super) fn resolve(
        forced: Option<&CompressionTriggerType>,
        manual: bool,
        usage: f64,
        threshold: f64,
    ) -> Option<Self> {
        let kind = if let Some(forced) = forced {
            forced.clone()
        } else if manual {
            CompressionTriggerType::Manual
        } else if usage >= FORCE_CONTEXT_COMPRESSION_PERCENT {
            CompressionTriggerType::CriticalOverflow
        } else if usage >= threshold {
            CompressionTriggerType::Auto
        } else {
            return None;
        };
        Some(Self {
            kind,
            allow_pruning: forced.is_none() && !manual && usage >= threshold,
        })
    }

    pub(super) fn allow_shortcuts(&self) -> bool {
        self.allow_pruning && self.kind == CompressionTriggerType::Auto
    }
}

impl Request<'_> {
    pub(super) async fn poll(
        self,
        session: &mut Session,
        jobs: &BackgroundMessageSummaries,
        can_schedule_background: bool,
        before: u32,
        prepared_output: Option<&mut Option<PreparedContext>>,
    ) -> Result<ControlFlow<bool>, AgentError> {
        let Request {
            config,
            model_name,
            tool_schemas,
            llm,
            budget,
            counter,
            session_id,
            message_summary,
            user_command,
            phase_label,
            event_tx,
            cancel_token,
            ..
        } = self;
        if !message_summary || user_command {
            jobs.discard(session_id);
        } else if !bamboo_domain::message_summary_tool_work_pending(session) {
            match jobs.poll(session) {
                BackgroundSummaryPoll::Ready(output) => {
                    let adopted = Box::pin(background_summary::adopt(
                        session,
                        config,
                        model_name,
                        tool_schemas,
                        llm,
                        budget,
                        counter,
                        before,
                        phase_label,
                        event_tx,
                        cancel_token,
                        *output,
                    ))
                    .await?;
                    if let Some(prepared) = adopted {
                        jobs.discard(session_id);
                        if let Some(output) = prepared_output {
                            *output = Some(prepared);
                        }
                        return Ok(Break(true));
                    }
                    if can_schedule_background {
                        session.force_manual_compression = None;
                        return Ok(Break(false));
                    }
                }
                BackgroundSummaryPoll::PendingOrSettled if can_schedule_background => {
                    // An advisory compact_context call can share work already
                    // queued for this session.
                    session.force_manual_compression = None;
                    return Ok(Break(false));
                }
                _ => {}
            }
            if !can_schedule_background {
                // No headroom (or the provider reported an overflow). The
                // synchronous fallback owns the current, complete request.
                jobs.discard(session_id);
            }
        }

        Ok(Continue(()))
    }

    pub(super) async fn shortcuts(
        self,
        session: &mut Session,
        ledger_tokens: u32,
        active_tokens: u32,
    ) -> Result<ControlFlow<bool>, AgentError> {
        let Request {
            config,
            model_name,
            tool_schemas,
            llm,
            budget,
            counter,
            session_id,
            phase_label,
            event_tx,
            ..
        } = self;

        let range = self.range;
        let compression_window = budget.compression_window_tokens();
        let fixed_tokens = |session| {
            summary_boundary_fixed_tokens(
                session,
                config,
                model_name,
                tool_schemas,
                llm,
                budget,
                counter,
                None,
            )
        };
        // The two shortcuts inspect the same retained fields. Only materialize
        // the active rows if either shortcut actually has savings to check.
        let mut cached_delta = None;
        let mut native_delta = |session: &Session| {
            *cached_delta.get_or_insert_with(|| {
                active_messages_for_budget(session)
                    .iter()
                    .fold(0u32, |total, message| {
                        total.saturating_add(provider_message_extra_tokens(message, counter, true))
                    })
            })
        };
        // For auto-triggered (non-critical, non-manual) compression, try lightweight
        // prompt section degradation first. If a section can be stripped, skip the
        // expensive LLM summarization pass entirely.
        if let Some(degraded) = degrade_prompt_context_sections_for_overflow(session) {
            let after = estimate_context_compression_exposure_with_fixed_tokens(
                session,
                model_name,
                Some(budget),
                ledger_tokens,
            );
            tracing::info!(
                session_id,
                phase_label,
                degraded,
                active_tokens = after.active_tokens,
                target_tokens = range.target_tokens,
                "Pre-summarization degradation checked against shared target"
            );

            let fixed = fixed_tokens(session).await?;
            if after
                .active_tokens
                .saturating_add(native_delta(session))
                .saturating_add(fixed)
                <= range.target_tokens
            {
                emit_context_compression_status(event_tx, phase_label, "degraded_sections").await;
                return Ok(Break(true));
            }
        }

        // Microcompact-first: estimate how many tokens prompt cache compaction would save.
        // Only skip the model when prompt-side compaction reaches the shared target.
        // Merely falling below the trigger would leave the context near capacity.
        let summary_tokens = session
            .summary_for_prompt()
            .map(|s| counter.count_message(&bamboo_agent_core::Message::system(&s.content)))
            .unwrap_or(0);
        let savings = estimate_prompt_cache_savings_with_fixed_tokens(
            session,
            budget,
            counter,
            summary_tokens,
            ledger_tokens,
        );
        if savings > 0 {
            let fixed = fixed_tokens(session).await?;
            let projected = active_tokens
                .saturating_sub(savings)
                .saturating_add(native_delta(session))
                .saturating_add(fixed);
            let projected_pct =
                bamboo_compression::context_window_usage_percent(projected, compression_window);
            if projected <= range.target_tokens {
                tracing::info!(
                    "[{}] {} microcompact-first: skipping LLM summarization, prompt cache saves {} tokens (projected {:.1}%, target_tokens={})",
                    session_id, phase_label, savings, projected_pct, range.target_tokens
                );
                return Ok(Break(false));
            }
        }

        Ok(Continue(()))
    }
}

#[cfg(test)]
mod tests {
    use super::{CompressionTriggerType::*, Trigger};

    #[test]
    fn trigger_precedence_and_shortcuts_preserve_the_threshold_boundaries() {
        for (forced, manual, usage, threshold, expected, prune, shortcuts) in [
            (None, false, 74.99, 75.0, None, false, false),
            (None, false, 75.0, 75.0, Some(Auto), true, true),
            (None, false, 97.99, 75.0, Some(Auto), true, true),
            (None, false, 98.0, 75.0, Some(CriticalOverflow), true, false),
            (
                None,
                false,
                98.0,
                99.0,
                Some(CriticalOverflow),
                false,
                false,
            ),
            (None, true, 98.0, 75.0, Some(Manual), false, false),
            (Some(Manual), true, 0.0, 75.0, Some(Manual), false, false),
            (Some(Auto), true, 99.0, 75.0, Some(Auto), false, false),
            (Some(Auto), false, 0.0, 75.0, Some(Auto), false, false),
            (
                Some(CriticalOverflow),
                true,
                1.0,
                75.0,
                Some(CriticalOverflow),
                false,
                false,
            ),
        ] {
            let trigger = Trigger::resolve(forced.as_ref(), manual, usage, threshold);
            assert_eq!(trigger.as_ref().map(|t| &t.kind), expected.as_ref());
            assert_eq!(trigger.as_ref().is_some_and(|t| t.allow_pruning), prune);
            assert_eq!(
                trigger.as_ref().is_some_and(Trigger::allow_shortcuts),
                shortcuts
            );
        }
    }
}
