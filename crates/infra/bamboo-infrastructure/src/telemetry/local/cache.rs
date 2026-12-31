//! Recent primary calls in completion order. Fingerprints never become span
//! attributes, exported trace fields, session metadata or client identifiers.
use super::{session_reference, LocalTraceStore, Record, SCOPE_HASHERS};
use crate::telemetry::{Observation, Outcome};
use bamboo_domain::prompt_frame::{FrameChange, FrameSample, PromptFrame};
use bamboo_domain::ModelContextResetReason;
use chrono::{DateTime, Utc};
use opentelemetry::trace::{SpanContext, TraceContextExt};
use opentelemetry::Context;
use serde::Serialize;
use std::{hash::BuildHasher, sync::atomic::Ordering, sync::Arc};

const LIMIT: usize = 40;

#[derive(Clone, Debug)]
pub(super) struct LocalFrame {
    span: SpanContext,
    frame: Arc<PromptFrame>,
    epoch: u64,
    reset: Option<ModelContextResetReason>,
    route: u64,
}

impl Observation {
    /// Pass local evidence only during the synchronous on_end callback. No
    /// ambient context guard survives an await and no global join table is used.
    pub fn finish_with_frame(
        self,
        outcome: Outcome,
        frame: Arc<PromptFrame>,
        epoch: u64,
        reset: Option<ModelContextResetReason>,
        route: (Option<&str>, Option<&str>, &str),
    ) {
        let span = self.context.span().span_context().clone();
        let hasher = SCOPE_HASHERS.get_or_init(Default::default);
        let _guard = Context::current()
            .with_value(LocalFrame {
                span,
                frame,
                epoch,
                reset,
                route: hasher.0.hash_one(route),
            })
            .attach();
        self.finish(outcome);
    }
}

pub(super) fn current_frame(span: &SpanContext) -> Option<LocalFrame> {
    Context::map_current(|cx| cx.get::<LocalFrame>().filter(|f| &f.span == span).cloned())
}

#[derive(Debug, Serialize)]
pub struct CacheDiagnostics {
    pub schema_version: u8,
    pub session_id: String,
    pub enabled: bool,
    pub partial: bool,
    pub calls: Vec<CacheCall>,
}

#[derive(Debug, Serialize)]
pub struct CacheCall {
    pub ended_at: DateTime<Utc>,
    pub status: &'static str,
    pub input: Option<u64>,
    pub read: Option<u64>,
    pub creation: Option<u64>,
    pub write: Option<u64>,
    #[serde(flatten)]
    pub change: FrameChange,
}

fn sample(record: &Record) -> FrameSample<'_> {
    let evidence = record
        .frame
        .as_ref()
        .filter(|_| record.span.status == "success");
    let usage = record.span.usage.as_ref();
    FrameSample {
        frame: evidence.map(|f| f.frame.as_ref()),
        epoch: evidence.map(|f| f.epoch),
        reset: evidence.and_then(|f| f.reset),
        read: usage.and_then(|u| {
            let count = u.cache_read_input_tokens?;
            (count <= u.input_tokens?).then_some(count)
        }),
    }
}

impl LocalTraceStore {
    /// Match the trace API's exact host authority and session lifetime.
    pub fn cache_scoped(
        &self,
        scope: Option<&str>,
        session_id: &str,
        birth: DateTime<Utc>,
    ) -> CacheDiagnostics {
        let reference = session_reference(session_id).unwrap_or_default();
        let inner = bamboo_domain::poison::recover_silently(self.inner.lock());
        let mut records = inner
            .records
            .iter()
            .rev()
            .filter(|record| {
                record.scope.as_deref() == scope
                    && record.session_id == reference
                    && record.birth == birth
                    && record.span.kind == "llm"
                    && record.span.call_id.is_some()
            })
            .take(LIMIT + 1)
            .collect::<Vec<_>>();
        let partial = records.len() > LIMIT
            || self.dropped.load(Ordering::Acquire)
            || inner.retired_eviction_scopes
            || inner
                .evictions
                .contains_key(&(scope.map(str::to_owned), reference, birth));
        records.truncate(LIMIT);
        records.reverse();
        let mut prior: Option<&Record> = None;
        let calls = records
            .into_iter()
            .map(|record| {
                let current = sample(record);
                let same_scope = prior.is_some_and(|old| {
                    old.frame.as_ref().map(|f| f.route) == record.frame.as_ref().map(|f| f.route)
                });
                let change = current.compare(prior.map(sample), same_scope);
                prior = Some(record);
                let usage = record.span.usage.as_ref();
                CacheCall {
                    ended_at: record.span.ended_at,
                    status: record.span.status,
                    input: usage.and_then(|u| u.input_tokens),
                    read: current.read,
                    creation: usage.and_then(|u| u.cache_creation_input_tokens),
                    write: usage.and_then(|u| u.cache_write_input_tokens),
                    change,
                }
            })
            .collect();
        CacheDiagnostics {
            schema_version: 1,
            session_id: session_id.to_owned(),
            enabled: self.enabled(),
            partial,
            calls,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::{local::scope_for_path, test_support::LocalTraceTest};
    use bamboo_domain::prompt_frame::{
        FrameFingerprint, FramePolicy, FrameSection, Transition, PROMPT_FRAME_VERSION,
    };
    use bamboo_domain::ModelTokenUsage;

    #[tokio::test]
    async fn bounded_cache_inspection_correlates_the_actual_span_without_exposing_keys() {
        let trace = LocalTraceTest::isolated();
        let birth = Utc::now();
        let id = "cache-session";
        let path = std::path::Path::new("/private-host");
        let scope = scope_for_path(path);
        trace
            .scope(async {
                let root = Observation::agent(id, id)
                    .bind_session_lifetime(id, birth)
                    .bind_local_scope(path);
                root.scope(async {
                    for i in 0..=LIMIT {
                        let llm = Observation::llm(Some("openai"), "model", id);
                        llm.model_call_id(&format!("call-{i}"));
                        llm.model_usage(&ModelTokenUsage {
                            input_tokens: Some(100),
                            cache_read_input_tokens: Some(if i == LIMIT { 0 } else { 80 }),
                            ..Default::default()
                        });
                        let frame = PromptFrame {
                            schema_version: PROMPT_FRAME_VERSION,
                            session_birth_us: birth.timestamp_micros(),
                            sections: vec![FrameFingerprint {
                                section: FrameSection::Tools,
                                bytes: 1,
                                sha256: format!("private-digest-{}", i == LIMIT),
                            }],
                            policy: FramePolicy {
                                reasoning_effort: None,
                                continuation: false,
                                parallel_tool_calls: None,
                                required_tool_sha256: None,
                                cache_tools: true,
                                cache_system: true,
                                extended_ttl: true,
                                stable_breakpoints: 1,
                            },
                        };
                        llm.finish_with_frame(
                            Outcome::Success,
                            Arc::new(frame),
                            1,
                            None,
                            (
                                Some(if i == 2 {
                                    "private-alternate"
                                } else {
                                    "private-provider"
                                }),
                                Some("openai"),
                                "model",
                            ),
                        );
                    }
                })
                .await;
                root.finish(Outcome::Success);
            })
            .await;
        let page = trace.store.cache_scoped(Some(&scope), id, birth);
        assert!(page.enabled && page.partial);
        assert_eq!(page.calls.len(), LIMIT);
        assert_eq!(
            page.calls[0].change.transition,
            Transition::FirstObservation
        );
        assert_eq!(page.calls[1].change.transition, Transition::ScopeChanged);
        let last = &page.calls.last().unwrap().change;
        assert_eq!(last.transition, Transition::PrefixChanged);
        assert_eq!(last.first_changed_section, Some(FrameSection::Tools));
        assert_eq!(last.read_drop, Some(80));
        let json = serde_json::to_string(&page).unwrap();
        assert!(!json.contains("private-") && !json.contains("sha256"));
        assert!(trace.store.cache_scoped(None, id, birth).calls.is_empty());
        assert!(trace
            .store
            .cache_scoped(Some(&scope), id, birth + chrono::Duration::seconds(1))
            .calls
            .is_empty());
        trace.store.set_enabled(false);
        let disabled = trace.store.cache_scoped(Some(&scope), id, birth);
        assert!(!disabled.enabled && disabled.calls.is_empty());
    }
}
