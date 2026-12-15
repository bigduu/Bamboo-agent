//! Decide whether to spend one idle model request on a speculative parent.
//! Only durable receipts are used. This never gates required reductions,
//! map preparation, or reuse of an already validated result.
use bamboo_domain::{CompressionEvent, CompressionEventKind};
use std::collections::HashSet;

type Prompt = [u8; 32];
const WINDOW: usize = 4;

struct Sample {
    reused: HashSet<Prompt>,
    ms_per_call: u64,
    output_percent: u64,
}

#[derive(Default)]
pub(crate) struct IdlePolicy {
    samples: Vec<Sample>,
    #[cfg(test)]
    measure_unconditionally: bool,
}

impl IdlePolicy {
    pub(crate) fn recent(
        events: &[CompressionEvent],
        model: &str,
        prose: bool,
        ratio: f64,
    ) -> Self {
        let kind = if prose {
            CompressionEventKind::MessageSummary
        } else {
            CompressionEventKind::Summary
        };
        let mut policy = Self::default();
        // Stop at a change in strategy, model or budget. Old-format events
        // without evidence cannot grant permission to predict more reuse.
        for event in events.iter().rev().take(WINDOW) {
            let calls = u64::from(event.summarization_map_calls)
                + u64::from(event.summarization_reduce_calls);
            if event.kind != kind
                || event.model_used.as_deref() != Some(model)
                || event.summary_target_ratio.to_bits() != ratio.to_bits()
                || event.summarization_fallback_used
                || event.summary_parts.is_empty()
                || calls == 0
                || event.latency_ms == 0
                || event.target_summary_tokens == 0
                || event.actual_summary_tokens == 0
            {
                break;
            }
            let reused = event
                .summary_parts
                .iter()
                .take(128)
                .filter(|part| part.reused)
                .filter_map(|part| <[u8; 32] as hex::FromHex>::from_hex(&part.key).ok())
                .collect();
            policy.samples.push(Sample {
                reused,
                // Compaction latency includes local work and parallel maps.
                // This is a workload estimate, not provider decode speed.
                ms_per_call: event.latency_ms.div_ceil(calls),
                output_percent: (100 * u64::from(event.actual_summary_tokens))
                    .div_ceil(u64::from(event.target_summary_tokens))
                    .max(100),
            });
        }
        policy
    }

    #[cfg(test)]
    pub(super) fn measure() -> Self {
        Self {
            measure_unconditionally: true,
            ..Self::default()
        }
    }

    pub(super) fn allows(&self, leaves: &[Prompt], source: u32, target: u32, input: u32) -> bool {
        #[cfg(test)]
        if self.measure_unconditionally {
            return true;
        }
        if leaves.is_empty() {
            return false;
        }
        // Count consecutive complete reuses of these exact source prompts.
        // A fresh edit, a different group, or a gap resets its forecast.
        let mut hits = 0u64;
        let mut slowest_ms = 0;
        let mut output_percent = 100;
        for sample in &self.samples {
            if !leaves.iter().all(|key| sample.reused.contains(key)) {
                break;
            }
            hits += 1;
            slowest_ms = slowest_ms.max(sample.ms_per_call);
            output_percent = output_percent.max(sample.output_percent);
        }
        // Reserve one projected use per 30s of observed request latency.
        // Ignore heading savings, charge both input and estimated output,
        // and never assume that underfilled summaries will stay short.
        let projected = hits.saturating_sub(slowest_ms / 30_000);
        let output = u64::from(target)
            .saturating_mul(output_percent)
            .div_ceil(100);
        let savings = u64::from(source).saturating_sub(output) * projected;
        let cost = u64::from(input) + output;
        let approved = projected >= 2 && savings > cost;
        tracing::debug!(
            hits,
            slowest_ms,
            projected,
            savings,
            cost,
            approved,
            "Evaluated idle summary merge"
        );
        approved
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::SummaryMapReceipt;

    fn event() -> CompressionEvent {
        let mut e = CompressionEvent::new(
            16,
            0,
            80.0,
            20.0,
            100,
            Default::default(),
            0.2,
            Some("model".into()),
            10000,
        );
        e.target_summary_tokens = 100;
        e.actual_summary_tokens = 100;
        e.summarization_reduce_calls = 1;
        e.summary_target_ratio = 0.2;
        e.summary_parts = (1..=8)
            .map(|i| SummaryMapReceipt {
                key: hex::encode([i; 32]),
                first: i.to_string(),
                last: i.to_string(),
                tokens: 100,
                reused: true,
            })
            .collect();
        e
    }

    fn policy(events: &[CompressionEvent]) -> IdlePolicy {
        IdlePolicy::recent(events, "model", false, 0.2)
    }

    #[test]
    fn only_recent_consecutive_exact_groups_get_credit() {
        let leaves = [[1; 32], [2; 32]];
        let mut events = vec![event(); 6];
        let ok = |e: &[CompressionEvent]| policy(e).allows(&leaves, 3000, 200, 3500);
        assert!(!ok(&events[..0]) && !ok(&events[..1]));
        assert!(ok(&events[..2]));
        assert!(!policy(&events).allows(&[[1; 32], [9; 32]], 3000, 200, 3500));
        events[4].summary_parts[0].reused = false;
        assert!(!ok(&events));
        assert!(policy(&events).allows(&[[2; 32], [3; 32]], 3000, 200, 3500));
        events[4] = event();
        events[4].summary_parts[0].key = "obsolete".into();
        assert!(!ok(&events));
        assert!(!policy(&events).allows(&[], 3000, 200, 3500));
    }

    #[test]
    fn unrelated_modes_missing_measurements_and_fallback_break_continuity() {
        for invalidate in [
            (|e: &mut CompressionEvent| e.model_used = None) as fn(&mut CompressionEvent),
            |e| e.kind = CompressionEventKind::MessageSummary,
            |e| e.kind = CompressionEventKind::RetrievalWindow,
            |e| e.summary_target_ratio = 0.25,
            |e| e.latency_ms = 0,
            |e| e.summarization_fallback_used = true,
            |e| e.summarization_reduce_calls = 0,
            |e| e.summary_parts.clear(),
            |e| e.actual_summary_tokens = 0,
            |e| e.target_summary_tokens = 0,
        ] {
            let mut events = vec![event(); 4];
            invalidate(&mut events[2]);
            assert!(!policy(&events).allows(&[[1; 32]], 3000, 200, 3500));
        }
    }

    #[test]
    fn slow_calls_and_output_overruns_must_earn_back_the_cost() {
        let keys = [[1; 32]];
        let mut events = vec![event(); 8];
        // Four uses saving 1000 each cannot repay 3500 + 500.
        assert!(!policy(&events).allows(&keys, 1500, 500, 3500));
        assert!(policy(&events).allows(&keys, 1501, 500, 3500));
        events[7].actual_summary_tokens = 200;
        assert!(!policy(&events).allows(&keys, 1501, 500, 3500));
        events[7].actual_summary_tokens = u32::MAX;
        events[7].target_summary_tokens = 1;
        assert!(!policy(&events).allows(&keys, u32::MAX, u32::MAX, u32::MAX));
        events[7] = event();
        events[7].latency_ms = 30_000;
        assert!(!policy(&events[6..]).allows(&keys, 3000, 200, 3500));
        assert!(policy(&events[5..]).allows(&keys, 3000, 200, 3500));
        events[7].latency_ms = 90_000;
        assert!(!policy(&events).allows(&keys, 3000, 200, 3500));
    }
}
