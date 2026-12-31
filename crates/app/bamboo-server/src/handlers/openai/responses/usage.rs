use bamboo_llm::types::{LLMChunk, ProviderUsageSnapshot};
use bamboo_metrics::types::{ForwardTokenDetails, TokenUsage as MetricsTokenUsage};

use super::super::types::{
    ResponsesInputTokensDetails, ResponsesOutputTokensDetails, ResponsesUsage,
};
use crate::handlers::llm_compat::usage::forward_usage;

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ResponsesUsageAccumulator(Option<ProviderUsageSnapshot>);

impl ResponsesUsageAccumulator {
    pub(super) fn record(&mut self, chunk: &LLMChunk) {
        let Some(mut snapshot) = chunk.provider_usage_snapshot() else {
            return;
        };
        // Cache creation is an Anthropic field. OpenAI reports writes separately.
        snapshot.cache_creation_input_tokens = None;
        if matches!(chunk, LLMChunk::ProviderUsageReplace(_)) {
            self.0 = (snapshot != ProviderUsageSnapshot::default()).then_some(snapshot);
        } else {
            self.0.get_or_insert_default().merge_reported(snapshot);
        }
    }

    pub(super) fn response_usage(self) -> Option<ResponsesUsage> {
        let usage = self.0?;
        let input_tokens_details = (usage.cache_read_input_tokens.is_some()
            || usage.cache_write_input_tokens.is_some())
        .then_some(ResponsesInputTokensDetails {
            cached_tokens: usage.cache_read_input_tokens,
            cache_write_tokens: usage.cache_write_input_tokens,
        });
        let output_tokens_details =
            usage
                .reasoning_tokens
                .is_some()
                .then_some(ResponsesOutputTokensDetails {
                    reasoning_tokens: usage.reasoning_tokens,
                });
        Some(ResponsesUsage {
            input_tokens: usage.input_tokens,
            input_tokens_details,
            output_tokens: usage.output_tokens,
            output_tokens_details,
            total_tokens: usage.total_tokens,
        })
    }

    /// Metrics use exact provider fields independently, falling back only for
    /// the field the provider omitted.
    pub(super) fn metrics_usage(
        self,
        estimated_prompt_tokens: u64,
        estimated_completion_tokens: u64,
    ) -> (MetricsTokenUsage, Option<ForwardTokenDetails>) {
        forward_usage(self.0.unwrap_or_default(), estimated_prompt_tokens, || {
            estimated_completion_tokens
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::llm_compat::usage::build_estimated_usage;
    use bamboo_llm::types::ProviderUsageReplacement;

    impl ResponsesUsageAccumulator {
        fn replace(&mut self, usage: ProviderUsageReplacement) {
            self.record(&LLMChunk::ProviderUsageReplace(usage));
        }

        fn report(
            &mut self,
            input_tokens: Option<u64>,
            output_tokens: Option<u64>,
            total_tokens: Option<u64>,
            reasoning_tokens: Option<u64>,
            cache_read_input_tokens: Option<u64>,
            cache_write_input_tokens: Option<u64>,
        ) {
            self.record(&LLMChunk::ProviderUsage {
                input_tokens,
                output_tokens,
                total_tokens,
                reasoning_tokens,
                cache_read_input_tokens,
                cache_write_input_tokens,
                cache_creation_input_tokens: None,
            });
        }
    }

    #[test]
    fn replacement_clears_invalid_fields_without_inventing_zero() {
        let mut usage = ResponsesUsageAccumulator::default();
        usage.report(Some(100), Some(23), Some(123), Some(3), Some(25), None);
        usage.replace(ProviderUsageReplacement {
            input_tokens: Some(100),
            output_tokens: None,
            total_tokens: None,
            reasoning_tokens: None,
            cache_read_input_tokens: None,
            invalid_fields: bamboo_llm::types::ProviderUsageInvalidFields {
                output_tokens: true,
                reasoning_tokens: true,
                cache_read_input_tokens: true,
                total_tokens: true,
                ..Default::default()
            },
            ..Default::default()
        });
        let response = usage.response_usage().unwrap();
        assert_eq!(response.input_tokens, Some(100));
        assert_eq!(response.output_tokens, None);
        assert_eq!(response.total_tokens, None);
        assert!(response.input_tokens_details.is_none());
        assert!(response.output_tokens_details.is_none());
    }

    #[test]
    fn replacement_without_known_fields_omits_usage_but_zero_is_known() {
        let mut usage = ResponsesUsageAccumulator::default();
        usage.replace(Default::default());
        assert!(usage.response_usage().is_none());
        usage.report(Some(9), None, None, None, None, None);
        usage.replace(Default::default());
        assert!(usage.response_usage().is_none());
        usage.replace(ProviderUsageReplacement {
            cache_read_input_tokens: Some(0),
            ..Default::default()
        });
        let response = usage.response_usage().unwrap();
        assert_eq!(
            response.input_tokens_details.unwrap().cached_tokens,
            Some(0)
        );
    }

    #[test]
    fn partial_usage_updates_preserve_omissions_and_replace_explicit_zeroes() {
        let mut usage = ResponsesUsageAccumulator::default();
        usage.report(Some(8), Some(3), None, Some(2), Some(4), Some(1));
        usage.report(None, Some(0), None, None, Some(0), None);
        assert_eq!(
            serde_json::to_value(usage.response_usage()).unwrap(),
            serde_json::json!({
                "input_tokens": 8,
                "output_tokens": 0,
                "input_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 1},
                "output_tokens_details": {"reasoning_tokens": 2}
            })
        );

        usage.replace(ProviderUsageReplacement {
            cache_creation_input_tokens: Some(7),
            ..Default::default()
        });
        assert!(usage.response_usage().is_none());
        assert_eq!(
            usage.metrics_usage(1, 2),
            (build_estimated_usage(1, 2), None)
        );
    }

    #[test]
    fn preserves_openai_details_and_explicit_zeroes() {
        let mut usage = ResponsesUsageAccumulator::default();
        usage.report(Some(80), Some(20), Some(100), Some(5), Some(0), Some(64));

        let response = usage.response_usage().expect("provider usage");
        assert_eq!(response.input_tokens, Some(80));
        assert_eq!(response.output_tokens, Some(20));
        assert_eq!(response.total_tokens, Some(100));
        let input_details = response.input_tokens_details.expect("input details");
        assert_eq!(input_details.cached_tokens, Some(0));
        assert_eq!(input_details.cache_write_tokens, Some(64));
        assert_eq!(
            response
                .output_tokens_details
                .expect("output details")
                .reasoning_tokens,
            Some(5)
        );
    }

    #[test]
    fn metrics_prefer_provider_values_field_by_field() {
        let mut usage = ResponsesUsageAccumulator::default();
        usage.report(Some(8), None, Some(13), None, None, None);

        let (metrics, details) = usage.metrics_usage(99, 5);
        assert_eq!(metrics.prompt_tokens, 8);
        assert_eq!(metrics.completion_tokens, 5);
        assert_eq!(metrics.total_tokens, 13);
        assert!(details.is_none());
    }

    #[test]
    fn metrics_keep_cache_write_distinct_from_cache_creation() {
        let mut usage = ResponsesUsageAccumulator::default();
        usage.report(Some(80), Some(20), Some(100), Some(5), Some(32), Some(48));
        usage.record(&LLMChunk::ProviderUsage {
            input_tokens: None,
            output_tokens: None,
            total_tokens: None,
            reasoning_tokens: None,
            cache_creation_input_tokens: Some(17),
            cache_read_input_tokens: None,
            cache_write_input_tokens: None,
        });

        let (_, details) = usage.metrics_usage(999, 999);
        let details = details.expect("provider token details");
        assert_eq!(details.cache_creation_input_tokens, None);
        assert_eq!(details.cache_read_input_tokens, Some(32));
        assert_eq!(details.cache_write_input_tokens, Some(48));
        assert_eq!(details.reasoning_output_tokens, Some(5));
    }

    #[test]
    fn outward_usage_does_not_invent_an_omitted_total() {
        let mut usage = ResponsesUsageAccumulator::default();
        usage.report(Some(8), Some(5), None, None, None, None);

        let response = usage.response_usage().expect("provider usage");
        assert_eq!(response.input_tokens, Some(8));
        assert_eq!(response.output_tokens, Some(5));
        assert_eq!(response.total_tokens, None);
    }
}
