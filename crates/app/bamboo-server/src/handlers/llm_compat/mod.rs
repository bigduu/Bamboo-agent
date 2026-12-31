//! Shared helpers for the LLM-compatibility surfaces (anthropic / openai /
//! gemini). These three HTTP front-ends all translate through the OpenAI
//! `ChatCompletionRequest` canonical form, so the token-usage estimators and
//! reasoning-effort parser are factored here instead of being copied per
//! surface. The heavy schema translation itself lives one crate down in
//! `bamboo-llm`; this module is only the thin per-request glue.

pub(crate) mod reasoning;
pub(crate) mod usage;

pub(crate) use reasoning::parse_reasoning_effort;

pub(crate) mod activation;
pub(super) mod completion;
pub(crate) mod forward_headers;
pub(crate) mod models;
pub(crate) mod selected_output;

// Preserve the compatibility endpoints' conversion of numeric JSON extras.
pub(crate) fn output_limit(
    parameters: &std::collections::HashMap<String, serde_json::Value>,
    key: &str,
) -> Option<u32> {
    use bamboo_domain::JsonFields;
    parameters.u64_field(key).map(|value| value as u32)
}

#[cfg(test)]
pub(super) fn test_metrics() -> (bamboo_metrics::MetricsCollector, tempfile::TempDir) {
    use bamboo_metrics::storage::SqliteMetricsStorage;
    use std::sync::Arc;

    let dir = tempfile::tempdir().expect("temp metrics directory");
    let storage = Arc::new(SqliteMetricsStorage::new(dir.path().join("metrics.db")));
    (bamboo_metrics::MetricsCollector::spawn(storage, 7), dir)
}
