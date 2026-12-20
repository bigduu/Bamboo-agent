//! Session attribution belongs to the selected local gateway, not to the model
//! catalog, prompt cache, persisted request overrides, or provider credentials.
use crate::{http_client::build_direct_gateway_client, provider::LLMError, LLMRequestOptions};
use bamboo_config::ProviderInstanceConfig;
use reqwest::{header::HeaderValue, Client, Method, Request, Url};
use serde::Deserialize;
use std::{future::Future, sync::Arc, time::Duration};

#[cfg(test)]
mod tests;

#[derive(Clone)]
pub(crate) struct Gateway {
    base: Url,
    client: Client,
    managed: bool,
}

impl Gateway {
    pub(crate) fn for_instance(
        instance: &ProviderInstanceConfig,
        managed: bool,
    ) -> Result<Option<Self>, LLMError> {
        let Some(base) = instance
            .base_url
            .as_deref()
            .and_then(|s| Url::parse(s).ok())
        else {
            return Ok(None);
        };
        // The factory already validated the transport of a managed instance.
        // An older manually configured connection has no ownership marker.
        // Neither a label nor a port alone establishes its identity.
        if !managed && !manual_candidate(instance, &base) {
            return Ok(None);
        }
        Ok(Some(Self {
            base,
            client: build_direct_gateway_client(false)?,
            managed,
        }))
    }

    pub(crate) fn managed_client(&self) -> Option<Client> {
        self.managed.then(|| self.client.clone())
    }
}

fn manual_candidate(instance: &ProviderInstanceConfig, base: &Url) -> bool {
    let named = instance
        .label
        .as_deref()
        .is_some_and(|label| label.trim().eq_ignore_ascii_case("magpie"));
    (named || base.port() == Some(3425))
        && matches!(
            instance.provider_type.as_str(),
            "openai" | "anthropic" | "gemini"
        )
        && local_endpoint(base)
        && matches!(base.host_str(), Some("127.0.0.1" | "[::1]"))
        && matches!(base.path().trim_end_matches('/'), "" | "/v1" | "/v1beta")
}

pub(crate) fn local_endpoint(base: &Url) -> bool {
    matches!(base.scheme(), "http" | "https")
        && base.host_str().is_some_and(|host| {
            host.trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        })
        && base.port().is_some_and(|p| p != 0)
        && base.username().is_empty()
        && base.password().is_none()
        && base.query().is_none()
        && base.fragment().is_none()
}

struct Inference {
    gateway: Gateway,
    session: Option<(&'static str, HeaderValue)>,
}

const SESSION_HEADERS: &[&str] = &[
    "x-magpie-session",
    "x-session-id",
    "session-id",
    "session_id",
    "x-session-affinity",
];

tokio::task_local! {
    static INFERENCE: Option<Arc<Inference>>;
}

/// Anthropic can reject a request in the opening SSE event, after the
/// original call has returned. Restore the same transport only on replay.
pub(crate) struct Snapshot(Option<Arc<Inference>>);

impl Snapshot {
    pub(crate) fn capture() -> Self {
        Self(INFERENCE.try_with(Clone::clone).ok().flatten())
    }

    pub(crate) async fn resume<T>(&self, operation: impl Future<Output = T>) -> T {
        INFERENCE.scope(self.0.clone(), operation).await
    }
}

fn session_header(options: &LLMRequestOptions) -> Option<HeaderValue> {
    // These are fixed job IDs shared across maintenance runs, not chats.
    if matches!(
        options.request_purpose.as_deref(),
        Some("memory_gardener" | "auto_dream")
    ) {
        return None;
    }
    let id = options
        .session_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())?;
    let key = crate::providers::common::request_overrides::session_affinity(id);
    HeaderValue::from_str(&key).ok()
}

/// Scope the selected transport to one logical inference, including retries.
/// An unrelated provider must never inherit an outer call's session.
pub(crate) async fn scope<T>(
    gateway: Option<&Gateway>,
    options: Option<&LLMRequestOptions>,
    operation: impl Future<Output = T>,
) -> T {
    let mut active = None;
    if let Some(gateway) = gateway {
        let session = crate::forward_headers::first_request_header(SESSION_HEADERS).or_else(|| {
            options
                .and_then(session_header)
                .map(|key| ("x-magpie-session", key))
        });
        if gateway.managed || (session.is_some() && hello(&gateway.client, &gateway.base).await) {
            active = Some(Arc::new(Inference {
                gateway: gateway.clone(),
                session,
            }));
        }
    }
    INFERENCE.scope(active, operation).await
}

/// Apply after provider overrides and compatibility forwarding. A request
/// carrying automatic identity always uses a no-proxy, no-redirect client.
pub(crate) fn prepare(request: &mut Request) -> Option<Client> {
    INFERENCE
        .try_with(|active| {
            let active = active.as_ref()?;
            if request.method() != Method::POST
                || request.url().origin() != active.gateway.base.origin()
            {
                return None;
            }
            if let Some((name, session)) = &active.session {
                let headers = request.headers_mut();
                if !SESSION_HEADERS.iter().any(|key| headers.contains_key(*key)) {
                    headers.insert(*name, session.clone());
                }
            }
            Some(active.gateway.client.clone())
        })
        .ok()
        .flatten()
}

/// Check the same bounded local identity response used by the settings handoff.
pub async fn gateway_is_magpie(origin: &str) -> bool {
    let Ok(base) = Url::parse(origin) else {
        return false;
    };
    if !local_endpoint(&base) || base.path() != "/" {
        return false;
    }
    let Ok(client) = build_direct_gateway_client(false) else {
        return false;
    };
    hello(&client, &base).await
}

async fn hello(client: &Client, base: &Url) -> bool {
    async fn probe(client: &Client, base: &Url) -> Option<bool> {
        let mut response = client
            .get(base.join("/api/hello").ok()?)
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .ok()?;
        if response.status() != reqwest::StatusCode::OK {
            return Some(false);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if bytes.len().saturating_add(chunk.len()) > 4096 {
                return Some(false);
            }
            bytes.extend_from_slice(&chunk);
        }
        #[derive(Deserialize)]
        struct Hello {
            name: String,
            version: String,
        }
        let hello: Hello = serde_json::from_slice(&bytes).ok()?;
        Some(hello.name == "magpie" && !hello.version.trim().is_empty())
    }
    probe(client, base).await.unwrap_or(false)
}
