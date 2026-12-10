//! Shared helper for fetching model lists from provider APIs.

use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::{header::HeaderMap, Client};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::provider::{LLMError, ModelDiscoveryError, ProviderModelInfo, Result};

const MAX_MODEL_CATALOG_BYTES: usize = 4 * 1024 * 1024;

tokio::task_local! {
    pub(crate) static RETRY_CACHED_NETWORK_FAILURE: ();
}

#[derive(Clone, Copy)]
pub(crate) enum ModelListFormat {
    Compatible,
    Messages,
    Gemini,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ModelInfoCache(Arc<Mutex<Option<CachedModels>>>);

#[derive(Debug)]
struct CachedModels {
    route: [u8; 32],
    completed_at: Instant,
    expires_at: Instant,
    result: std::result::Result<Vec<ProviderModelInfo>, ModelDiscoveryError>,
}

impl ModelInfoCache {
    pub(crate) async fn get(
        &self,
        client: &Client,
        url: &str,
        headers: HeaderMap,
        provider_name: &str,
        format: ModelListFormat,
    ) -> Result<Vec<ProviderModelInfo>> {
        let mut hash = Sha256::new();
        hash.update(url.len().to_le_bytes());
        hash.update(url.as_bytes());
        let mut ordered_headers: Vec<_> = headers.iter().collect();
        ordered_headers.sort_by(|(left, _), (right, _)| left.as_str().cmp(right.as_str()));
        for (name, value) in ordered_headers {
            for bytes in [name.as_str().as_bytes(), value.as_bytes()] {
                hash.update(bytes.len().to_le_bytes());
                hash.update(bytes);
            }
        }
        let route = hash.finalize().into();
        let requested_at = Instant::now();
        let mut cached = self.0.lock().await;
        if let Some(entry) = cached.as_ref() {
            // Callers already waiting on this fetch share its result. Later
            // named discovery can retry a cached network failure.
            let retry_failure = match &entry.result {
                Err(ModelDiscoveryError::InvalidResponse) => true,
                Err(ModelDiscoveryError::Network) => {
                    RETRY_CACHED_NETWORK_FAILURE.try_with(|_| ()).is_ok()
                }
                _ => false,
            };
            let reuse = !retry_failure || requested_at <= entry.completed_at;
            if reuse && entry.route == route && entry.expires_at > Instant::now() {
                return entry.result.clone().map_err(Into::into);
            }
        }
        let result = match tokio::time::timeout(
            Duration::from_secs(2),
            fetch_models(client, url, headers, provider_name, format),
        )
        .await
        {
            Ok(result) => result.map_err(|error| ModelDiscoveryError::from_provider_error(&error)),
            Err(_) => Err(ModelDiscoveryError::Network),
        };
        let ttl = Duration::from_secs(if result.is_ok() { 300 } else { 30 });
        let completed_at = Instant::now();
        *cached = Some(CachedModels {
            route,
            completed_at,
            expires_at: completed_at + ttl,
            result: result.clone(),
        });
        result.map_err(Into::into)
    }
}

/// Fetch a model list from a JSON endpoint.
///
/// Supports common response formats:
/// - `{ data: [{ id: "..." }, ...] }` — OpenAI, Anthropic
/// - `{ models: [{ name: "..." }, ...] }` — Gemini (strips `models/` prefix)
/// - `{ models: [{ id: "..." }, ...] }` — Generic fallback
/// - `["id1", "id2"]` — Plain string array
pub async fn fetch_model_list(
    client: &Client,
    url: &str,
    headers: HeaderMap,
    provider_name: &str,
) -> Result<Vec<String>> {
    Ok(fetch_models(
        client,
        url,
        headers,
        provider_name,
        ModelListFormat::Compatible,
    )
    .await?
    .into_iter()
    .map(|model| model.id)
    .collect())
}

async fn fetch_models(
    client: &Client,
    url: &str,
    headers: HeaderMap,
    provider_name: &str,
    format: ModelListFormat,
) -> Result<Vec<ProviderModelInfo>> {
    let mut response = client
        .get(url)
        .headers(headers)
        .send()
        .await
        .map_err(LLMError::Http)?;
    crate::http_client::observe_provider_response(&response);

    let status = response.status();
    if !status.is_success() {
        return Err(ModelDiscoveryError::from_status(status).into());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(LLMError::Http)? {
        if bytes.len().saturating_add(chunk.len()) > MAX_MODEL_CATALOG_BYTES {
            return Err(LLMError::Api(format!(
                "{provider_name} model catalog exceeds the response limit"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    let json: Value =
        serde_json::from_slice(&bytes).map_err(|_| ModelDiscoveryError::InvalidResponse)?;
    parse_models(&json, format).map_err(Into::into)
}

fn parse_models(
    json: &Value,
    format: ModelListFormat,
) -> std::result::Result<Vec<ProviderModelInfo>, ModelDiscoveryError> {
    let (items, models) = if let Some(data) = json.get("data").and_then(Value::as_array) {
        (data, extract_models(data, "id", format))
    } else if let Some(items) = json.get("models").and_then(Value::as_array) {
        let named = extract_models(items, "name", format);
        let models = if named.is_empty() {
            extract_models(items, "id", format)
        } else {
            named
        };
        (items, models)
    } else if let Some(items) = json.as_array() {
        let models = items
            .iter()
            .filter_map(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(ProviderModelInfo::from_id)
            .collect();
        (items, models)
    } else {
        return Err(ModelDiscoveryError::InvalidResponse);
    };
    if !items.is_empty() && models.is_empty() {
        return Err(ModelDiscoveryError::InvalidResponse);
    }
    Ok(models)
}

fn extract_models(items: &[Value], key: &str, format: ModelListFormat) -> Vec<ProviderModelInfo> {
    fn limit(item: &Value, name: &str) -> Option<u32> {
        item.get(name)?
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .filter(|value| *value > 0)
    }
    items
        .iter()
        .filter_map(|item| {
            let id = item.get(key)?.as_str()?;
            let id = if key == "name" {
                id.strip_prefix("models/").unwrap_or(id)
            } else {
                id
            };
            if id.trim().is_empty() {
                return None;
            }
            let (native_input, native_output) = match format {
                ModelListFormat::Messages => (None, limit(item, "max_tokens")),
                ModelListFormat::Gemini => (
                    limit(item, "inputTokenLimit"),
                    limit(item, "outputTokenLimit"),
                ),
                ModelListFormat::Compatible => (None, None),
            };
            Some(ProviderModelInfo {
                id: id.into(),
                max_context_tokens: limit(item, "max_context_tokens"),
                max_input_tokens: limit(item, "max_input_tokens").or(native_input),
                max_output_tokens: limit(item, "max_output_tokens").or(native_output),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    #[test]
    fn model_catalog_keeps_independent_limits_and_unknown_values() {
        let messages = parse_models(
            &json!({"data":[{"id":"messages","max_input_tokens":120_000,"max_tokens":64_000}]}),
            ModelListFormat::Messages,
        )
        .unwrap();
        assert_eq!(messages[0].max_input_tokens, Some(120_000));
        assert_eq!(messages[0].max_output_tokens, Some(64_000));
        assert_eq!(messages[0].max_context_tokens, None);

        let gemini = parse_models(
            &json!({"models":[{"name":"models/gemini","inputTokenLimit":1_000_000,
                "outputTokenLimit":65_536}]}),
            ModelListFormat::Gemini,
        )
        .unwrap();
        assert_eq!(gemini[0].id, "gemini");
        assert_eq!(gemini[0].max_input_tokens, Some(1_000_000));
        assert_eq!(gemini[0].max_output_tokens, Some(65_536));
        assert_eq!(gemini[0].max_context_tokens, None);

        let compatible = parse_models(
            &json!({"data":[{"id":"alias","max_input_tokens":null,"max_output_tokens":4294967296_u64,
                "max_context_tokens":0}]}),
            ModelListFormat::Compatible,
        )
        .unwrap();
        assert_eq!(compatible, vec![ProviderModelInfo::from_id("alias")]);
    }

    #[test]
    fn model_catalog_distinguishes_empty_lists_from_invalid_envelopes_and_ids() {
        for value in [json!({"data":[]}), json!({"models":[]}), json!([])] {
            assert!(parse_models(&value, ModelListFormat::Compatible)
                .unwrap()
                .is_empty());
        }
        for value in [
            json!({"unexpected":[{"id":"model"}]}),
            json!({"data":{"id":"model"}}),
            json!({"data":[{"id":42},{"id":""},{"id":" "}]}),
            json!({"models":[{"name":"models/"}]}),
            json!([" ", null]),
        ] {
            assert_eq!(
                parse_models(&value, ModelListFormat::Compatible),
                Err(ModelDiscoveryError::InvalidResponse),
                "{value}"
            );
        }
        for value in [
            json!({"data":[{"id":"alias"},{"id":" "}]}),
            json!({"models":[{"name":"models/alias"}]}),
            json!({"models":[{"id":"alias"}]}),
            json!(["alias", null]),
        ] {
            assert_eq!(
                parse_models(&value, ModelListFormat::Compatible).unwrap(),
                vec![ProviderModelInfo::from_id("alias")],
                "{value}"
            );
        }
    }

    #[tokio::test]
    async fn model_catalog_coalesces_invalid_responses_but_refreshes_the_next_lookup() {
        let server = MockServer::start().await;
        let requests = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&requests);
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(move |_: &Request| {
                if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"unknown":[]}))
                        .set_delay(Duration::from_millis(20))
                } else {
                    ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"recovered"}]}))
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let url = format!("{}/models", server.uri());
        let client = Client::builder().no_proxy().build().unwrap();
        let cache = ModelInfoCache::default();
        let fetch = || {
            cache.get(
                &client,
                &url,
                HeaderMap::new(),
                "fixture",
                ModelListFormat::Compatible,
            )
        };
        let (first, second) = tokio::join!(fetch(), fetch());
        for result in [first, second] {
            assert!(matches!(
                result,
                Err(LLMError::ModelDiscovery(
                    ModelDiscoveryError::InvalidResponse
                ))
            ));
        }
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        assert_eq!(
            fetch().await.unwrap(),
            vec![ProviderModelInfo::from_id("recovered")]
        );
        assert_eq!(requests.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn named_model_discovery_coalesces_network_retries_and_reuses_success() {
        let server = MockServer::start().await;
        let requests = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&requests);
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(move |_: &Request| {
                if calls.fetch_add(1, Ordering::Relaxed) < 2 {
                    ResponseTemplate::new(504).set_delay(Duration::from_millis(20))
                } else {
                    ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"recovered"}]}))
                }
            })
            .expect(3)
            .mount(&server)
            .await;
        let url = format!("{}/models", server.uri());
        let client = Client::builder().no_proxy().build().unwrap();
        let cache = ModelInfoCache::default();
        let fetch = || {
            cache.get(
                &client,
                &url,
                HeaderMap::new(),
                "fixture",
                ModelListFormat::Compatible,
            )
        };
        let assert_network_failure = |result| {
            assert!(matches!(
                result,
                Err(LLMError::ModelDiscovery(ModelDiscoveryError::Network))
            ));
        };
        assert_network_failure(fetch().await);
        assert_network_failure(fetch().await);
        assert_eq!(requests.load(Ordering::Relaxed), 1);

        let (first, second) = RETRY_CACHED_NETWORK_FAILURE
            .scope((), async { tokio::join!(fetch(), fetch()) })
            .await;
        assert_network_failure(first);
        assert_network_failure(second);
        assert_eq!(requests.load(Ordering::Relaxed), 2);
        assert_network_failure(fetch().await);
        assert_eq!(requests.load(Ordering::Relaxed), 2);

        let expected = vec![ProviderModelInfo::from_id("recovered")];
        assert_eq!(
            RETRY_CACHED_NETWORK_FAILURE
                .scope((), fetch())
                .await
                .unwrap(),
            expected
        );
        assert_eq!(
            RETRY_CACHED_NETWORK_FAILURE
                .scope((), fetch())
                .await
                .unwrap(),
            expected
        );
        assert_eq!(requests.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn model_catalog_cache_coalesces_reads_and_keeps_route_headers_distinct() {
        let server = MockServer::start().await;
        for (route, limit) in [("one", 4000), ("two", 8000)] {
            Mock::given(method("GET"))
                .and(path("/models"))
                .and(header("x-route", route))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data":[{"id":"same-alias","max_context_tokens":limit}]
                })))
                .expect(1)
                .mount(&server)
                .await;
        }
        let url = format!("{}/models", server.uri());
        let client = Client::builder().no_proxy().build().unwrap();
        let cache = ModelInfoCache::default();
        let fetch = |route: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert("x-route", reqwest::header::HeaderValue::from_static(route));
            cache.get(
                &client,
                &url,
                headers,
                "fixture",
                ModelListFormat::Compatible,
            )
        };
        let (first, second) = tokio::join!(fetch("one"), fetch("one"));
        assert_eq!(first.unwrap()[0].max_context_tokens, Some(4000));
        assert_eq!(second.unwrap()[0].max_context_tokens, Some(4000));
        assert_eq!(
            fetch("two").await.unwrap()[0].max_context_tokens,
            Some(8000)
        );
    }
}
