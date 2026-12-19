//! Scoped, local setup for a Magpie gateway. This deliberately does not use the
//! round-trip provider-settings DTO, which has separate legacy migration rules.
use actix_web::{http::header, web, HttpRequest, HttpResponse};
use bamboo_config::{
    patch::is_masked_api_key, Config, OpenAiWireProtocol, ProviderInstanceConfig,
    OPENAI_WIRE_PROTOCOL_CONFIG_KEY,
};
use bamboo_domain::ProviderModelRef;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use url::{Host, Url};

mod handoff;
pub use handoff::{apply_magpie_handoff, disconnect_magpie_handoff, get_magpie_handoff};
pub(crate) use handoff::{magpie_handoff_available, spawn_magpie_follow};

use super::sections::map_mutation_error;
use crate::{
    app_state::{AppState, ConfigSectionMutationError},
    error::AppError,
};

pub(crate) use bamboo_config::MAGPIE_MANAGEMENT_KEY;
const PREFIX: &str = "integration-magpie-";
const HOST_INCARNATION_HEADER: &str = "bamboo-magpie-host-incarnation";
const BOUND_DEVICE_REQUIRED: &str =
    "A verified paired Bamboo device is required for bound Magpie setup";
type MutationError = ConfigSectionMutationError;
type Intents = (BTreeSet<String>, BTreeSet<String>);

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Protocol {
    Chat,
    Responses,
    Anthropic,
    Gemini,
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Routing {
    ReportedNative,
    AllowGatewayTranslation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectMagpieRequest {
    expected_revision: u64,
    gateway_origin: String,
    model: String,
    protocol: Protocol,
    routing: Routing,
    #[serde(default)]
    max_output_tokens: Option<u32>,
    // A Magpie gateway key is a secret for inference only. It is not the
    // authorization for this HTTP settings operation.
    #[serde(default)]
    gateway_key: Option<String>,
    #[serde(default)]
    use_for_chat: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisconnectMagpieRequest {
    expected_revision: u64,
    provider_instance_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ownership {
    protocol: Protocol,
    routing: Routing,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    chat: Option<ChatLease>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reviewed_handoff: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatLease {
    previous: Option<ProviderModelRef>,
    applied: ProviderModelRef,
    #[serde(default)]
    enabled_model_refs: bool,
    #[serde(default)]
    owns_runtime_default: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_runtime_default: Option<String>,
    // Only the local handoff review can grant ongoing access to this default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    follow: Option<handoff::FollowPolicy>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum ChatStatus {
    NotRequested,
    Bound,
    Restored,
    PreservedOperatorChange,
    NotOwned,
}

fn invalid(message: &str) -> MutationError {
    MutationError::Invalid(message.to_owned())
}

fn validate_gateway(input: &str) -> Result<String, MutationError> {
    let parsed =
        Url::parse(input).map_err(|_| invalid("expected a literal loopback Magpie origin"))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || !matches!(parsed.host(),
            Some(Host::Ipv4(ip)) if ip.is_loopback())
            && !matches!(parsed.host(), Some(Host::Ipv6(ip)) if ip.is_loopback())
        || parsed.port() == Some(0)
        || parsed.port().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || input.trim_end_matches('/') != parsed.origin().ascii_serialization()
    {
        return Err(invalid(
            "expected a literal loopback Magpie origin with an explicit nonzero port",
        ));
    }
    Ok(parsed.origin().ascii_serialization())
}

fn require_local(req: &HttpRequest, config: &Config) -> Result<(), AppError> {
    let conn = req.connection_info();
    let local_host = conn
        .host()
        .parse::<actix_web::http::uri::Authority>()
        .ok()
        .is_some_and(|authority| {
            let name = authority
                .host()
                .trim_start_matches('[')
                .trim_end_matches(']');
            name.eq_ignore_ascii_case("localhost")
                || name
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
    // No proxy-derived identity or browser cross-origin setup. Loopback never
    // substitutes for a credential on a protected Host.
    let local_origin = req.headers().get(header::ORIGIN).is_none_or(|origin| {
        origin
            .to_str()
            .is_ok_and(|origin| origin == format!("{}://{}", conn.scheme(), conn.host()))
    });
    if !local_host
        || !local_origin
        || !req.peer_addr().is_some_and(|peer| peer.ip().is_loopback())
        || crate::server::tailscale::is_ingress(req)
        || req.headers().contains_key("forwarded")
        || req.headers().contains_key("x-forwarded-for")
        || req.headers().contains_key("x-forwarded-host")
        || req.headers().contains_key("x-forwarded-proto")
        || req.headers().contains_key("x-forwarded-port")
        || !super::super::access_control::authorize_manual_local_integration(req, config)
    {
        return Err(AppError::Forbidden(
            "Magpie setup requires an authorized direct request to the selected local Bamboo Host"
                .to_string(),
        ));
    }
    Ok(())
}

// Keep the bearer private and owned only long enough to recheck it at the mutation
// boundary. Actix's HttpRequest is intentionally not captured by the detached task.
struct BoundDevice {
    id: String,
    bearer: String,
}

impl BoundDevice {
    fn verify(&self, config: &Config) -> Result<(), MutationError> {
        if super::super::access_control::verify_device_token(config, &self.id, &self.bearer) {
            Ok(())
        } else {
            Err(MutationError::Forbidden(BOUND_DEVICE_REQUIRED.into()))
        }
    }
}

fn require_bound_transport(http: &HttpRequest) -> Result<(), AppError> {
    let conn = http.connection_info();
    let selected = conn
        .host()
        .parse::<actix_web::http::uri::Authority>()
        .ok()
        .is_some_and(|authority| {
            authority.port_u16().is_some_and(|port| port != 0)
                && authority
                    .host()
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
    let browsers_or_proxy = http.headers().keys().any(|name| {
        matches!(
            name.as_str(),
            "origin" | "sec-fetch-site" | "forwarded" | "x-real-ip"
        ) || name.as_str().starts_with("x-forwarded-")
    });
    if !selected
        || browsers_or_proxy
        || crate::server::tailscale::is_ingress(http)
        || !http.peer_addr().is_some_and(|peer| peer.ip().is_loopback())
    {
        return Err(AppError::Forbidden("Bound Magpie setup requires a direct literal loopback request without browser or forwarded headers".into()));
    }
    Ok(())
}

fn require_bound_device(http: &HttpRequest, config: &Config) -> Result<BoundDevice, AppError> {
    if !super::super::request_is_authorized(http, config) {
        return Err(AppError::Forbidden(BOUND_DEVICE_REQUIRED.into()));
    }
    let (id, bearer) = super::super::access_control::presented_device_token(http)
        .ok_or_else(|| AppError::Forbidden(BOUND_DEVICE_REQUIRED.into()))?;
    let device = BoundDevice { id, bearer };
    device.verify(config).map_err(map_mutation_error)?;
    Ok(device)
}

fn require_incarnation(http: &HttpRequest, current: uuid::Uuid) -> Result<(), AppError> {
    let mut values = http.headers().get_all(HOST_INCARNATION_HEADER);
    let supplied = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| uuid::Uuid::parse_str(value).ok());
    if values.next().is_some() {
        return Err(AppError::BadRequest(
            "Expected exactly one Bamboo Host incarnation".into(),
        ));
    }
    match supplied {
        Some(value) if value == current => Ok(()),
        Some(_) => Err(AppError::MagpieHostChanged),
        None => Err(AppError::BadRequest(
            "A valid Bamboo Host incarnation is required".into(),
        )),
    }
}

pub async fn get_bound_magpie_capability(
    http: HttpRequest,
    state: web::Data<AppState>,
) -> Result<HttpResponse, AppError> {
    require_bound_transport(&http)?;
    let _io = state.config_io_lock.lock().await;
    require_bound_device(&http, &*state.config.read().await)?;
    let providers = &state
        .config_facade
        .as_ref()
        .ok_or_else(|| AppError::BadRequest("Provider settings are unavailable".into()))?
        .registry()
        .providers;
    let revision = providers.snapshot().revision;
    Ok(HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(json!({
            "version": 1,
            "host_incarnation": state.magpie_host_incarnation,
            "provider_revision": revision,
        })))
}

async fn authorize_bound_mutation(
    http: &HttpRequest,
    state: &AppState,
) -> Result<BoundDevice, AppError> {
    require_bound_transport(http)?;
    let device = require_bound_device(http, &*state.config.read().await)?;
    require_incarnation(http, state.magpie_host_incarnation)?;
    Ok(device)
}

fn ownership(instance: &ProviderInstanceConfig) -> Result<Option<Ownership>, MutationError> {
    instance
        .extra
        .get(MAGPIE_MANAGEMENT_KEY)
        .map(|stored| {
            serde_json::from_value(stored.clone())
                .map_err(|_| invalid("Magpie provider ownership metadata is invalid"))
        })
        .transpose()
}

fn save_ownership(
    instance: &mut ProviderInstanceConfig,
    record: Ownership,
) -> Result<(), MutationError> {
    let data = serde_json::to_value(record)
        .map_err(|_| invalid("could not serialize Magpie provider ownership"))?;
    instance
        .extra
        .insert(MAGPIE_MANAGEMENT_KEY.to_owned(), data);
    Ok(())
}

// A manual default change ends an ongoing grant in the very same write.
// Merely comparing the live default on each poll would resurrect it if
// someone manually selected the original provider again later.
pub(in crate::handlers::settings) fn release_displaced_follow(
    candidate: &mut Config,
) -> Result<(), MutationError> {
    let current = candidate.defaults.as_ref().map(|d| d.chat.clone());
    let enabled = candidate.features.provider_model_ref;
    let runtime_default = candidate.default_provider_instance.clone();
    for (id, instance) in &mut candidate.provider_instances {
        if !id.starts_with(PREFIX) {
            continue;
        }
        let Some(mut record) = ownership(instance).ok().flatten() else {
            continue;
        };
        let Some(lease) = record.chat.as_ref().filter(|lease| lease.follow.is_some()) else {
            continue;
        };
        if !enabled
            || current.as_ref() != Some(&lease.applied)
            || (lease.owns_runtime_default && runtime_default.as_ref() != Some(id))
        {
            record.chat = None;
            save_ownership(instance, record)?;
        }
    }
    Ok(())
}

fn valid_model(model: &str) -> bool {
    !model.is_empty()
        && model.len() <= 512
        && model.split('/').all(|segment| {
            !segment.is_empty()
                && !matches!(segment, "." | "..")
                && segment.bytes().all(|ch| {
                    ch.is_ascii_alphanumeric()
                        || matches!(ch, b'-' | b'_' | b'.' | b':' | b'+' | b'@')
                })
        })
}

fn plan(req: &ConnectMagpieRequest) -> Result<(String, ProviderInstanceConfig), MutationError> {
    let origin = validate_gateway(&req.gateway_origin)?;
    if !valid_model(&req.model) {
        return Err(invalid("expected an exact safe Magpie model identifier"));
    }
    let mut extra = BTreeMap::new();
    let (provider_type, suffix, openai_wire_protocol) = match req.protocol {
        Protocol::Chat => ("openai", "/v1", Some(OpenAiWireProtocol::ChatCompletions)),
        Protocol::Responses => ("openai", "/v1", Some(OpenAiWireProtocol::Responses)),
        Protocol::Anthropic => {
            let cap = req.max_output_tokens.filter(|n| *n > 0).ok_or_else(|| {
                invalid("Anthropic Messages requires a known or explicitly configured positive max_output_tokens")
            })?;
            extra.insert("max_tokens".to_owned(), json!(cap));
            ("anthropic", "/v1", None)
        }
        Protocol::Gemini => ("gemini", "/v1beta", None),
    };
    if let Some(protocol) = openai_wire_protocol {
        extra.insert(OPENAI_WIRE_PROTOCOL_CONFIG_KEY.to_owned(), json!(protocol));
    }
    if req.protocol != Protocol::Anthropic && req.max_output_tokens.is_some() {
        return Err(invalid(
            "max_output_tokens is currently accepted only for Anthropic Messages",
        ));
    }
    let signature = serde_json::to_vec(&(
        req.protocol,
        req.routing,
        &origin,
        &req.model,
        req.max_output_tokens,
    ))
    .map_err(|_| invalid("could not serialize Magpie provider selection"))?;
    let id = format!("{PREFIX}{}", hex::encode(&Sha256::digest(signature)[..16]));
    let mut instance = ProviderInstanceConfig {
        provider_type: provider_type.to_owned(),
        label: Some("Magpie".to_owned()),
        api_key: String::new(),
        api_key_encrypted: None,
        credential_ref: None,
        base_url: Some(format!("{origin}{suffix}")),
        model: Some(req.model.clone()),
        fast_model: None,
        vision_model: None,
        reasoning_effort: None,
        responses_only_models: Vec::new(),
        request_overrides: None,
        enabled: true,
        extra,
    };
    save_ownership(
        &mut instance,
        Ownership {
            protocol: req.protocol,
            routing: req.routing,
            chat: None,
            reviewed_handoff: None,
        },
    )?;
    Ok((id, instance))
}

fn same_plan(instance: &ProviderInstanceConfig, planned: &ProviderInstanceConfig) -> bool {
    // Preserve operator edits, credential identity, and overrides. They cannot
    // be silently overwritten by another pull of Magpie's selection.
    let mut actual = instance.clone();
    actual.api_key.clear();
    actual.api_key_encrypted = None;
    actual.credential_ref = None;
    actual.extra.remove(MAGPIE_MANAGEMENT_KEY);
    let mut expected = planned.clone();
    expected.extra.remove(MAGPIE_MANAGEMENT_KEY);
    actual == expected
}

fn connect(
    candidate: &mut Config,
    request: &ConnectMagpieRequest,
    id: &str,
    mut new_instance: ProviderInstanceConfig,
    allow_first_chat: bool,
) -> Result<(ChatStatus, Intents), MutationError> {
    let mut touched = BTreeSet::new();
    let credential = request.gateway_key.as_deref();
    if let Some(existing) = candidate.provider_instances.get(id) {
        if ownership(existing)?.is_none() || !same_plan(existing, &new_instance) {
            return Err(invalid("the Magpie provider already exists with different settings; preserve or remove it manually"));
        }
        if credential.is_some_and(|key| key != existing.api_key.as_str()) {
            return Err(invalid(
                "an existing Magpie credential cannot be replaced by setup; use Bamboo settings",
            ));
        }
        if existing.api_key.is_empty() && existing.credential_ref.is_none() {
            return Err(invalid(
                "the Magpie provider has no usable credential; configure it in Bamboo settings",
            ));
        }
    } else {
        if candidate.is_retired_provider_alias(id) {
            return Err(invalid(
                "the selected Magpie provider identifier is reserved",
            ));
        }
        let key = credential
            .filter(|key| {
                !key.is_empty()
                    && key.len() <= 4096
                    && !key.contains(char::is_whitespace)
                    && !is_masked_api_key(key)
            })
            .ok_or_else(|| invalid("initial setup requires a real Magpie gateway key"))?;
        new_instance.api_key = key.to_owned();
        // Provider admission is prepared before the credential transaction.
        // Use the same server-generated reference that will be committed so
        // an explicit model_ref works on the very first turn after a switch.
        new_instance.credential_ref = Some(
            bamboo_config::credential_ref("provider_instance", id, "api_key")
                .map_err(MutationError::Store)?,
        );
        candidate
            .provider_instances
            .insert(id.to_owned(), new_instance);
        touched.insert(id.to_owned());
    }

    if !request.use_for_chat {
        return Ok((ChatStatus::NotRequested, (BTreeSet::new(), touched)));
    }
    let current_chat = candidate
        .defaults
        .as_ref()
        .map(|defaults| defaults.chat.clone());
    let mut enabled_model_refs = false;
    let mut owns_runtime_default = false;
    let mut previous_runtime_default = None;
    if allow_first_chat
        && current_chat.is_none()
        && candidate.default_provider_instance.is_none()
        && candidate.get_model().is_none()
    {
        // An explicitly confirmed selection may be the first chat model.
        // Do not silently take over an existing legacy-selected default.
        enabled_model_refs = !candidate.features.provider_model_ref;
        candidate.features.provider_model_ref = true;
        owns_runtime_default = true;
    } else if !candidate.features.provider_model_ref || current_chat.is_none() {
        return Err(invalid(
            "configure an explicit Bamboo chat binding before taking it over",
        ));
    }
    let mut previous = current_chat.clone();
    let mut old_lease = None;
    for (old_id, instance) in &candidate.provider_instances {
        if !old_id.starts_with(PREFIX) {
            continue;
        }
        let Some(record) = ownership(instance)? else {
            continue;
        };
        let Some(lease) = record.chat else { continue };
        if old_lease.is_some()
            || lease.applied.provider != *old_id
            || Some(&lease.applied) != current_chat.as_ref()
        {
            return Err(invalid("Magpie no longer owns the current chat binding; disconnect the old selection first"));
        }
        previous = lease.previous;
        enabled_model_refs = lease.enabled_model_refs;
        owns_runtime_default = lease.owns_runtime_default
            && candidate.default_provider_instance.as_deref() == Some(old_id.as_str());
        if owns_runtime_default {
            previous_runtime_default = lease.previous_runtime_default;
        }
        old_lease = Some(old_id.clone());
    }
    if previous
        .as_ref()
        .is_some_and(|reference| !previous_provider_is_available(candidate, &reference.provider))
    {
        return Err(invalid("the previous Bamboo chat provider cannot be restored; choose a working explicit chat binding before setup"));
    }
    if let Some(old_id) = old_lease.filter(|old_id| old_id != id) {
        let old = candidate
            .provider_instances
            .get_mut(&old_id)
            .expect("lease owner exists");
        let mut record = ownership(old)?.expect("lease owner has management record");
        record.chat = None;
        save_ownership(old, record)?;
    }
    let applied = ProviderModelRef::new(id, &request.model);
    let instance = candidate
        .provider_instances
        .get_mut(id)
        .expect("selected provider exists");
    let mut record = ownership(instance)?.expect("selected provider is integration-owned");
    record.chat = Some(ChatLease {
        previous,
        applied: applied.clone(),
        enabled_model_refs,
        owns_runtime_default,
        previous_runtime_default,
        follow: None,
    });
    save_ownership(instance, record)?;
    if let Some(defaults) = &mut candidate.defaults {
        defaults.chat = applied;
    } else {
        candidate.defaults = Some(chat_only_defaults(applied));
    }
    if owns_runtime_default {
        candidate.default_provider_instance = Some(id.to_owned());
    }
    Ok((ChatStatus::Bound, (BTreeSet::new(), touched)))
}

fn chat_only_defaults(chat: ProviderModelRef) -> bamboo_config::DefaultsConfig {
    bamboo_config::DefaultsConfig {
        chat,
        fast: None,
        task_summary: None,
        vision: None,
        memory_background: None,
        planning: None,
        search: None,
        code_review: None,
        work_review: None,
        sub_agent: None,
        subagent_models: Default::default(),
    }
}

fn previous_provider_is_available(config: &Config, provider: &str) -> bool {
    if let Some(instance) = config.provider_instances.get(provider) {
        return instance.enabled;
    }
    if config.is_retired_provider_alias(provider) {
        return false;
    }
    let legacy = config.providers();
    match provider {
        "openai" => legacy.openai.is_some(),
        "anthropic" => legacy.anthropic.is_some(),
        "gemini" => legacy.gemini.is_some(),
        "bodhi" => legacy.bodhi.is_some(),
        _ => false,
    }
}

fn disconnect(candidate: &mut Config, id: &str) -> Result<(ChatStatus, Intents), MutationError> {
    let Some(instance) = candidate.provider_instances.get_mut(id) else {
        return Ok((ChatStatus::NotOwned, Intents::default()));
    };
    let Some(mut record) = ownership(instance)? else {
        return Ok((ChatStatus::NotOwned, Intents::default()));
    };
    let Some(lease) = record.chat.take() else {
        return Ok((ChatStatus::NotOwned, Intents::default()));
    };
    if lease.applied.provider != id {
        return Err(invalid(
            "Magpie chat binding ownership no longer matches its provider",
        ));
    }
    let status = if candidate
        .defaults
        .as_ref()
        .is_some_and(|defaults| defaults.chat == lease.applied)
    {
        // Restore only the exact still-owned binding. All other defaults,
        // credentials, and provider entries stay unchanged.
        if let Some(previous) = lease.previous {
            if !previous_provider_is_available(candidate, &previous.provider) {
                return Err(invalid("the previous chat provider is no longer enabled; choose a replacement in Bamboo settings first"));
            }
            candidate
                .defaults
                .as_mut()
                .expect("chat binding exists")
                .chat = previous;
        } else {
            if candidate.defaults.as_ref() != Some(&chat_only_defaults(lease.applied)) {
                return Err(invalid("other model defaults are configured; choose a replacement chat model before disconnecting"));
            }
            candidate.defaults = None;
            if lease.enabled_model_refs {
                candidate.features.provider_model_ref = false;
            }
        }
        ChatStatus::Restored
    } else {
        ChatStatus::PreservedOperatorChange
    };
    // Restore the compatibility route only while both defaults are owned.
    // This also clears the first-chat route on an initially empty Host.
    if matches!(status, ChatStatus::Restored)
        && lease.owns_runtime_default
        && candidate.default_provider_instance.as_deref() == Some(id)
    {
        candidate.default_provider_instance = lease.previous_runtime_default;
    }
    // The review receipt must not suppress a later selection of the same
    // model. Multiple protocol instances can share this proposal digest.
    let retired_digest = record.reviewed_handoff.take();
    let instance = candidate
        .provider_instances
        .get_mut(id)
        .expect("lease owner exists");
    save_ownership(instance, record)?;
    if let Some(digest) = retired_digest {
        for (other_id, other) in &mut candidate.provider_instances {
            if other_id == id || !other_id.starts_with(PREFIX) {
                continue;
            }
            if let Some(mut other_record) = ownership(other).ok().flatten() {
                if other_record.reviewed_handoff.as_deref() == Some(digest.as_str()) {
                    other_record.reviewed_handoff = None;
                    save_ownership(other, other_record)?;
                }
            }
        }
    }
    // A durable Session/Project can still use this instance. This operation
    // intentionally does not remove the provider or its credential.
    Ok((status, Intents::default()))
}

pub async fn connect_magpie_provider(
    http: HttpRequest,
    app_state: web::Data<AppState>,
    request: web::Json<ConnectMagpieRequest>,
) -> Result<HttpResponse, AppError> {
    require_local(&http, &*app_state.config.read().await)?;
    connect_magpie_impl(app_state, request.into_inner(), None).await
}

pub async fn connect_bound_magpie_provider(
    http: HttpRequest,
    app_state: web::Data<AppState>,
    request: web::Json<ConnectMagpieRequest>,
) -> Result<HttpResponse, AppError> {
    let device = authorize_bound_mutation(&http, &app_state).await?;
    connect_magpie_impl(app_state, request.into_inner(), Some(device)).await
}

async fn connect_magpie_impl(
    app_state: web::Data<AppState>,
    request: ConnectMagpieRequest,
    device: Option<BoundDevice>,
) -> Result<HttpResponse, AppError> {
    connect_magpie_guarded(app_state, request, None, move |current| {
        device.map_or(Ok(()), |device| device.verify(current))
    })
    .await
    .map(|receipt| HttpResponse::Ok().json(receipt))
}

struct ReviewedHandoff {
    digest: String,
    follow: Option<handoff::FollowPolicy>,
}

async fn connect_magpie_guarded(
    app_state: web::Data<AppState>,
    mut request: ConnectMagpieRequest,
    reviewed_handoff: Option<ReviewedHandoff>,
    guard: impl FnOnce(&Config) -> Result<(), MutationError> + Send + 'static,
) -> Result<serde_json::Value, AppError> {
    let (id, provider) = plan(&request).map_err(map_mutation_error)?;
    let response_id = id.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let revision = app_state
        .put_provider_settings_with_unbound(
            request.expected_revision,
            reviewed_handoff.is_some(),
            move |current, candidate| {
                guard(current)?;
                if reviewed_handoff.is_some()
                    && request.gateway_key.is_none()
                    && !candidate.provider_instances.contains_key(&id)
                {
                    request.gateway_key = Some("magpie-bamboo".into());
                }
                let (chat, intents) = connect(
                    candidate,
                    &request,
                    &id,
                    provider,
                    reviewed_handoff.is_some(),
                )?;
                if let Some(review) = reviewed_handoff {
                    let mut record = ownership(&candidate.provider_instances[&id])?
                        .expect("selected provider is integration-owned");
                    record.reviewed_handoff = Some(review.digest);
                    if request.use_for_chat {
                        let lease = record.chat.as_mut().expect("chat was bound");
                        // Match the defaults editor: a following chat default
                        // also owns the compatibility route. Remember the
                        // original route exactly once, across model changes.
                        if review.follow.is_some() && !lease.owns_runtime_default {
                            lease.previous_runtime_default =
                                candidate.default_provider_instance.replace(id.clone());
                            lease.owns_runtime_default = true;
                        }
                        lease.follow = review.follow;
                    }
                    let instance = candidate
                        .provider_instances
                        .get_mut(&id)
                        .expect("selected provider exists");
                    save_ownership(instance, record)?;
                }
                let _ = tx.send(chat);
                Ok(intents)
            },
        )
        .await
        .map_err(map_mutation_error)?;
    let chat = rx.await.map_err(|_| {
        AppError::InternalError(anyhow::anyhow!("Magpie setup receipt unavailable"))
    })?;
    Ok(json!({
        "revision": revision,
        "provider_instance_id": response_id,
        "chat_binding": chat,
    }))
}

pub async fn disconnect_magpie_provider(
    http: HttpRequest,
    app_state: web::Data<AppState>,
    request: web::Json<DisconnectMagpieRequest>,
) -> Result<HttpResponse, AppError> {
    require_local(&http, &*app_state.config.read().await)?;
    disconnect_magpie_impl(app_state, request.into_inner(), None).await
}

pub async fn disconnect_bound_magpie_provider(
    http: HttpRequest,
    app_state: web::Data<AppState>,
    request: web::Json<DisconnectMagpieRequest>,
) -> Result<HttpResponse, AppError> {
    let device = authorize_bound_mutation(&http, &app_state).await?;
    disconnect_magpie_impl(app_state, request.into_inner(), Some(device)).await
}

async fn disconnect_magpie_impl(
    app_state: web::Data<AppState>,
    request: DisconnectMagpieRequest,
    device: Option<BoundDevice>,
) -> Result<HttpResponse, AppError> {
    disconnect_magpie_guarded(app_state, request, false, move |current| {
        device.map_or(Ok(()), |device| device.verify(current))
    })
    .await
}

async fn disconnect_magpie_guarded(
    app_state: web::Data<AppState>,
    request: DisconnectMagpieRequest,
    allow_unbound: bool,
    guard: impl FnOnce(&Config) -> Result<(), MutationError> + Send + 'static,
) -> Result<HttpResponse, AppError> {
    if !request
        .provider_instance_id
        .strip_prefix(PREFIX)
        .is_some_and(|suffix| {
            suffix.len() == 32
                && suffix
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        })
    {
        return Err(AppError::BadRequest(
            "expected the exact Magpie provider instance identifier".to_owned(),
        ));
    }
    let id = request.provider_instance_id;
    let response_id = id.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let revision = app_state
        .put_provider_settings_with_unbound(
            request.expected_revision,
            allow_unbound,
            move |current, candidate| {
                guard(current)?;
                let (chat, intents) = disconnect(candidate, &id)?;
                let retained = candidate.provider_instances.get(&id);
                let _ = tx.send((
                    chat,
                    retained.is_some(),
                    retained.is_some_and(|instance| instance.enabled),
                ));
                Ok(intents)
            },
        )
        .await
        .map_err(map_mutation_error)?;
    let (chat, retained, may_still_route) = rx.await.map_err(|_| {
        AppError::InternalError(anyhow::anyhow!("Magpie disconnect receipt unavailable"))
    })?;
    Ok(HttpResponse::Ok().json(json!({
        "revision": revision,
        "provider_instance_id": response_id,
        "chat_binding": chat,
        "provider_retained": retained,
        "credential_action": "unchanged",
        "may_still_route": may_still_route,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{http::StatusCode, test, App};
    use serde_json::Value;

    fn request(protocol: Protocol) -> ConnectMagpieRequest {
        ConnectMagpieRequest {
            expected_revision: 0,
            gateway_origin: "http://127.0.0.1:3425".to_owned(),
            model: "gateway/shared".to_owned(),
            protocol,
            routing: Routing::ReportedNative,
            max_output_tokens: None,
            gateway_key: Some("fixture-gateway-secret".to_owned()),
            use_for_chat: true,
        }
    }

    pub(super) fn fixture() -> Config {
        serde_json::from_value(json!({
            "provider": "openai",
            "providers": {"openai": {"model":"legacy-fallback"}},
            "provider_instances": {
                "user-provider": {
                    "provider_type": "openai",
                    "base_url": "http://127.0.0.1:39255/v1",
                    "model": "current-chat",
                    "unrelated_feature": {"allow": true}
                }
            },
            "default_provider_instance": "user-provider",
            "features": { "provider_model_ref": true },
            "defaults": {
                "chat": {"provider":"user-provider","model":"current-chat"},
                "fast": {"provider":"user-provider","model":"fast-manual"},
                "vision": {"provider":"user-provider","model":"vision-manual"}
            }
        }))
        .expect("test configuration")
    }

    fn put(candidate: &mut Config, req: &ConnectMagpieRequest) -> (String, ChatStatus, Intents) {
        let (id, provider) = plan(req).unwrap();
        let (status, intents) = connect(candidate, req, &id, provider, false).unwrap();
        (id, status, intents)
    }

    #[actix_web::test]
    async fn first_chat_can_be_bound_in_the_review_flow_without_overwriting_other_defaults() {
        let mut config: Config = serde_json::from_value(json!({})).unwrap();
        let mut req = request(Protocol::Responses);
        req.use_for_chat = true;
        let (id, provider) = plan(&req).unwrap();
        let (status, _) = connect(&mut config, &req, &id, provider, true).unwrap();
        assert!(matches!(status, ChatStatus::Bound));
        assert_eq!(config.defaults.as_ref().unwrap().chat.provider, id);
        assert_eq!(
            config.default_provider_instance.as_deref(),
            Some(id.as_str())
        );
        config.defaults.as_mut().unwrap().fast = Some(ProviderModelRef::new(&id, "keep-fast"));
        assert!(disconnect(&mut config, &id).is_err());
        assert_eq!(
            config
                .defaults
                .as_ref()
                .unwrap()
                .fast
                .as_ref()
                .unwrap()
                .model,
            "keep-fast"
        );
        config.defaults.as_mut().unwrap().fast = None;
        assert!(matches!(
            disconnect(&mut config, &id).unwrap().0,
            ChatStatus::Restored
        ));
        assert!(config.defaults.is_none());
        assert!(config.default_provider_instance.is_none());
        assert!(!config.features.provider_model_ref);
        assert!(config.provider_instances.contains_key(&id));
    }

    #[actix_web::test]
    async fn first_chat_disconnect_preserves_an_operator_edit_and_valid_runtime_default() {
        let mut config: Config = serde_json::from_value(json!({})).unwrap();
        let req = request(Protocol::Chat);
        let (id, provider) = plan(&req).unwrap();
        assert!(matches!(
            connect(&mut config, &req, &id, provider, true).unwrap().0,
            ChatStatus::Bound
        ));

        let operator = ProviderModelRef::new(&id, "operator-selected");
        config.defaults.as_mut().unwrap().chat = operator.clone();

        assert!(matches!(
            disconnect(&mut config, &id).unwrap().0,
            ChatStatus::PreservedOperatorChange
        ));
        assert_eq!(config.defaults.as_ref().unwrap().chat, operator);
        assert_eq!(
            config.default_provider_instance.as_deref(),
            Some(id.as_str())
        );
        assert!(config.features.provider_model_ref);
        assert!(ownership(&config.provider_instances[&id])
            .unwrap()
            .unwrap()
            .chat
            .is_none());
    }

    #[actix_web::test]
    async fn explicit_wire_routes_and_security_rejections() {
        let mut req = request(Protocol::Responses);
        let (responses_id, responses) = plan(&req).unwrap();
        assert_eq!(responses.provider_type, "openai");
        assert_eq!(
            responses.base_url.as_deref(),
            Some("http://127.0.0.1:3425/v1")
        );
        assert!(responses.responses_only_models.is_empty());
        assert_eq!(
            responses.openai_wire_protocol(),
            Ok(Some(OpenAiWireProtocol::Responses))
        );
        req.protocol = Protocol::Chat;
        let (chat_id, chat) = plan(&req).unwrap();
        assert_ne!(chat_id, responses_id);
        assert_eq!(chat.model, responses.model);
        assert_eq!(chat.base_url, responses.base_url);
        assert!(chat.responses_only_models.is_empty());
        assert_eq!(
            chat.openai_wire_protocol(),
            Ok(Some(OpenAiWireProtocol::ChatCompletions))
        );
        req.protocol = Protocol::Anthropic;
        assert!(plan(&req).is_err());
        req.max_output_tokens = Some(4096);
        let (_, messages) = plan(&req).unwrap();
        assert_eq!(messages.provider_type, "anthropic");
        assert_eq!(messages.extra["max_tokens"], json!(4096));
        req.protocol = Protocol::Gemini;
        req.max_output_tokens = None;
        let (_, gemini) = plan(&req).unwrap();
        assert_eq!(gemini.provider_type, "gemini");
        assert_eq!(
            gemini.base_url.as_deref(),
            Some("http://127.0.0.1:3425/v1beta")
        );
        for bad in [
            "https://example.org:3425",
            "http://127.0.0.1:3425@outside:3425",
            "http://127.0.0.1:3425/v1",
            "http://127.0.0.1:3425/?key=no",
            "http://127.0.0.1:0",
            "http://localhost:3425",
            "http://127.1:3425",
        ] {
            assert!(validate_gateway(bad).is_err(), "{bad}");
        }
        assert_eq!(
            validate_gateway("http://[::1]:3425").unwrap(),
            "http://[::1]:3425"
        );
        for bad in [
            "vendor/../different",
            "vendor/shared?mode=no",
            "vendor/%2fother",
            "model#fragment",
            "vendor//name",
        ] {
            assert!(!valid_model(bad), "{bad}");
        }
    }

    #[actix_web::test]
    async fn connect_repeats_without_overwriting_and_restores_original_chat_after_route_switch() {
        let mut candidate = fixture();
        let before = candidate.clone();
        let responses = request(Protocol::Responses);
        let (first, status, intents) = put(&mut candidate, &responses);
        assert!(matches!(status, ChatStatus::Bound));
        assert_eq!(intents.1, BTreeSet::from([first.clone()]));
        let (again, _, intents) = put(&mut candidate, &responses);
        assert_eq!(first, again);
        assert!(intents.1.is_empty());

        let mut gemini = request(Protocol::Gemini);
        gemini.routing = Routing::AllowGatewayTranslation;
        let (second, _, _) = put(&mut candidate, &gemini);
        assert_ne!(first, second);
        assert_eq!(candidate.defaults.as_ref().unwrap().chat.provider, second);
        assert!(ownership(&candidate.provider_instances[&first])
            .unwrap()
            .unwrap()
            .chat
            .is_none());
        assert!(matches!(
            disconnect(&mut candidate, &second).unwrap().0,
            ChatStatus::Restored
        ));
        assert!(matches!(
            disconnect(&mut candidate, &second).unwrap().0,
            ChatStatus::NotOwned
        ));
        assert_eq!(candidate.defaults, before.defaults);
        assert_eq!(
            candidate.default_provider_instance,
            before.default_provider_instance
        );
        assert_eq!(
            candidate.provider_instances["user-provider"],
            before.provider_instances["user-provider"]
        );
        assert!(candidate.providers().openai.is_some());
        assert_eq!(
            candidate.provider_instances[&first].api_key,
            "fixture-gateway-secret"
        );
        assert!(candidate.provider_instances.contains_key(&second));
    }

    #[actix_web::test]
    async fn retains_manual_chat_and_credentials_and_rejects_changed_provider() {
        let mut candidate = fixture();
        let mut req = request(Protocol::Responses);
        let (id, _, _) = put(&mut candidate, &req);
        let manual = ProviderModelRef::new("user-provider", "user-changed-this");
        candidate.defaults.as_mut().unwrap().chat = manual.clone();
        assert!(matches!(
            disconnect(&mut candidate, &id).unwrap().0,
            ChatStatus::PreservedOperatorChange
        ));
        assert_eq!(candidate.defaults.as_ref().unwrap().chat, manual);
        assert_eq!(
            candidate.provider_instances[&id].api_key,
            "fixture-gateway-secret"
        );

        req.gateway_key = Some("replacement-must-not-win".into());
        let (same_id, planned) = plan(&req).unwrap();
        assert_eq!(same_id, id);
        assert!(connect(&mut candidate, &req, &id, planned, false).is_err());
        req.gateway_key = None;
        candidate.provider_instances.get_mut(&id).unwrap().label = Some("manual label".to_owned());
        let (_, planned) = plan(&req).unwrap();
        assert!(connect(&mut candidate, &req, &id, planned, false).is_err());
        assert_eq!(
            candidate.provider_instances[&id].label.as_deref(),
            Some("manual label")
        );
    }

    #[actix_web::test]
    async fn matching_user_owned_provider_cannot_be_claimed() {
        let mut config = fixture();
        let req = request(Protocol::Gemini);
        let (id, mut a) = plan(&req).unwrap();
        a.extra.remove(MAGPIE_MANAGEMENT_KEY);
        a.api_key = "user-owned-secret".to_owned();
        config.provider_instances.insert(id.clone(), a.clone());
        let (_, proposed) = plan(&req).unwrap();
        assert!(connect(&mut config, &req, &id, proposed, false).is_err());
        assert_eq!(config.provider_instances[&id], a);
        assert!(matches!(
            disconnect(&mut config, &id).unwrap().0,
            ChatStatus::NotOwned
        ));
        assert_eq!(config.provider_instances[&id], a);
    }

    #[actix_web::test]
    async fn legacy_provider_patch_cannot_supply_ownership() {
        let mut config = fixture();
        let (id, _, _) = put(&mut config, &request(Protocol::Responses));
        let mut inbound = serde_json::Map::new();
        inbound.insert(
            "provider_instances".to_owned(),
            json!({id.clone(): {MAGPIE_MANAGEMENT_KEY: null}}),
        );
        assert!(crate::config_manager::build_merged_config(&config, inbound).is_err());
        let mut inbound = serde_json::Map::new();
        inbound.insert(
            "provider_instances".to_owned(),
            json!({id.clone(): {"label":"manual label"}}),
        );
        let merged = crate::config_manager::build_merged_config(&config, inbound).unwrap();
        assert_eq!(
            merged.provider_instances[&id].label.as_deref(),
            Some("manual label")
        );
        assert_eq!(
            merged.provider_instances[&id].extra[MAGPIE_MANAGEMENT_KEY],
            config.provider_instances[&id].extra[MAGPIE_MANAGEMENT_KEY]
        );
    }

    #[actix_web::test]
    async fn local_settings_scope_rejects_proxy_and_cross_origin() {
        let req = || {
            test::TestRequest::default()
                .peer_addr("127.0.0.1:39933".parse().unwrap())
                .insert_header((header::HOST, "127.0.0.1:9562"))
        };
        assert!(require_local(&req().to_http_request(), &fixture()).is_ok());
        assert!(require_local(
            &req()
                .insert_header((header::ORIGIN, "https://outside.invalid"))
                .to_http_request(),
            &fixture()
        )
        .is_err());
        assert!(require_local(
            &req()
                .insert_header(("x-forwarded-for", "127.0.0.1"))
                .to_http_request(),
            &fixture()
        )
        .is_err());
        assert!(require_local(
            &req()
                .peer_addr("192.0.2.10:22934".parse().unwrap())
                .to_http_request(),
            &fixture()
        )
        .is_err());
    }

    #[actix_web::test]
    async fn bound_magpie_rejects_same_port_and_revision_after_host_replacement() {
        fn access_revision(state: &AppState) -> u64 {
            state
                .config_facade
                .as_ref()
                .unwrap()
                .registry()
                .access_control
                .snapshot()
                .revision
        }

        async fn fixture_state(
            path: &std::path::Path,
            device: bamboo_config::DeviceCredential,
        ) -> web::Data<AppState> {
            let mut saved = serde_json::to_value(fixture()).unwrap();
            saved["provider_instances"]["user-provider"]["api_key"] =
                json!("synthetic-existing-key");
            std::fs::write(
                path.join("config.json"),
                serde_json::to_vec(&saved).unwrap(),
            )
            .unwrap();
            let mut state = AppState::new(path.to_path_buf()).await.unwrap();
            state.stop_config_watcher_for_test();
            // Use the same durable credential transaction as actual pairing.
            // Using only an in-memory verifier diverges from the on-disk
            // authority that the provider writer materializes.
            state
                .update_access_control_credentials(
                    access_revision(&state),
                    false,
                    BTreeSet::from([device.device_id.clone()]),
                    move |config| {
                        config
                            .access_control
                            .get_or_insert_with(Default::default)
                            .devices
                            .push(device);
                        Ok(())
                    },
                )
                .await
                .unwrap();
            // The real HTTP server and exact credential transaction use
            // different threads. A thread-local encryption override during
            // migration would strand the fixture's provider key.
            let credential = state.config.read().await.provider_instances["user-provider"]
                .credential_ref
                .clone()
                .expect("the fixture migrated its existing provider key");
            let dir = path.to_path_buf();
            let readable = tokio::task::spawn_blocking(move || {
                bamboo_config::CredentialStore::open(dir)
                    .status_with_crypto_validation(&credential)
                    .unwrap()
                    .configured
            })
            .await
            .unwrap();
            assert!(
                readable,
                "the provider key must be usable on a real worker thread"
            );
            web::Data::new(state)
        }
        fn serve(
            listener: std::net::TcpListener,
            state: web::Data<AppState>,
        ) -> actix_web::dev::Server {
            actix_web::HttpServer::new(move || {
                App::new()
                    .app_data(state.clone())
                    .route("/bound", web::get().to(get_bound_magpie_capability))
                    .route(
                        "/bound/connect",
                        web::post().to(connect_bound_magpie_provider),
                    )
                    .route(
                        "/bound/disconnect",
                        web::post().to(disconnect_bound_magpie_provider),
                    )
            })
            .workers(1)
            .disable_signals()
            .shutdown_timeout(1)
            .listen(listener)
            .unwrap()
            .run()
        }
        fn bind_loopback(port: u16) -> std::net::TcpListener {
            let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
            let socket =
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
            socket.set_reuse_address(true).unwrap();
            socket.bind(&address.into()).unwrap();
            socket.listen(16).unwrap();
            socket.into()
        }
        fn durable(path: &std::path::Path) -> (Vec<u8>, Vec<u8>) {
            (
                std::fs::read(path.join("providers.json")).unwrap(),
                std::fs::read(path.join("credentials.json")).unwrap(),
            )
        }
        let (device, token) = super::super::super::issue_device_token("Synthetic paired client");
        let first_home = tempfile::tempdir().unwrap();
        let second_home = tempfile::tempdir().unwrap();
        let first_state = fixture_state(first_home.path(), device.clone()).await;
        let second_state = fixture_state(second_home.path(), device.clone()).await;
        let listener = bind_loopback(0);
        let address = listener.local_addr().unwrap();
        let base = format!("http://{address}");
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let request = |method, path| client.request(method, format!("{base}{path}"));
        let pair = |builder: reqwest::RequestBuilder| {
            builder
                .bearer_auth(&token)
                .header("x-device-id", &device.device_id)
        };
        let first = serve(listener, first_state);
        let first_handle = first.handle();
        let first_task = actix_web::rt::spawn(first);
        let first_cap = pair(request(reqwest::Method::GET, "/bound"))
            .send()
            .await
            .unwrap();
        assert_eq!(first_cap.status(), StatusCode::OK.as_u16());
        assert_eq!(
            first_cap.headers()[reqwest::header::CACHE_CONTROL],
            "no-store"
        );
        let first_cap: Value = first_cap.json().await.unwrap();
        let first_disk = durable(first_home.path());
        first_handle.stop(true).await;
        first_task.await.unwrap().unwrap();

        let second = serve(bind_loopback(address.port()), second_state.clone());
        let second_handle = second.handle();
        let second_task = actix_web::rt::spawn(second);
        let second_disk = durable(second_home.path());
        let get = || request(reqwest::Method::GET, "/bound");
        assert_eq!(
            get().send().await.unwrap().status(),
            StatusCode::FORBIDDEN.as_u16()
        );
        for (header_name, value) in [
            ("origin", base.as_str()),
            ("sec-fetch-site", "same-origin"),
            ("x-forwarded-for", "127.0.0.1"),
        ] {
            assert_eq!(
                pair(get())
                    .header(header_name, value)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::FORBIDDEN.as_u16()
            );
        }
        let second_cap: Value = pair(get()).send().await.unwrap().json().await.unwrap();
        let second_nonce = second_cap["host_incarnation"].as_str().unwrap();
        let first_nonce = first_cap["host_incarnation"].as_str().unwrap();
        assert_ne!(first_nonce, second_nonce);
        assert_eq!(
            first_cap["provider_revision"],
            second_cap["provider_revision"]
        );
        let body = json!({
            "expected_revision": second_cap["provider_revision"],
            "gateway_origin":"http://127.0.0.1:3425","model":"synthetic/shared",
            "protocol":"chat","routing":"reported_native","gateway_key":"synthetic-inference-only",
            "use_for_chat":true
        });
        let connect_req = || pair(request(reqwest::Method::POST, "/bound/connect")).json(&body);
        let replaced = connect_req()
            .header(HOST_INCARNATION_HEADER, first_nonce)
            .send()
            .await
            .unwrap();
        assert_eq!(replaced.status(), StatusCode::CONFLICT.as_u16());
        assert_eq!(
            replaced.json::<Value>().await.unwrap()["error"]["code"],
            "magpie_host_changed"
        );
        let stale_disconnect = pair(request(reqwest::Method::POST, "/bound/disconnect"))
            .header(HOST_INCARNATION_HEADER, first_nonce)
            .json(&json!({
                "expected_revision": second_cap["provider_revision"],
                "provider_instance_id":"integration-magpie-00000000000000000000000000000000"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(stale_disconnect.status(), StatusCode::CONFLICT.as_u16());
        assert_eq!(
            connect_req().send().await.unwrap().status(),
            StatusCode::BAD_REQUEST.as_u16()
        );
        assert_eq!(durable(first_home.path()), first_disk);
        assert_eq!(durable(second_home.path()), second_disk);

        // Two valid bound requests for the same revision cannot both commit.
        let (a, b) = tokio::join!(
            connect_req()
                .header(HOST_INCARNATION_HEADER, second_nonce)
                .send(),
            connect_req()
                .header(HOST_INCARNATION_HEADER, second_nonce)
                .send(),
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        let (confirmed, stale) = if a.status().is_success() {
            (a, b)
        } else {
            (b, a)
        };
        let (confirmed_status, stale_status) = (confirmed.status(), stale.status());
        let (receipt, stale): (Value, Value) =
            (confirmed.json().await.unwrap(), stale.json().await.unwrap());
        assert_eq!(
            confirmed_status,
            StatusCode::OK.as_u16(),
            "expected one same-revision winner; responses: {receipt} / {stale}",
        );
        assert_eq!(stale_status, StatusCode::CONFLICT.as_u16(), "{stale}");
        assert_eq!(stale["error"]["code"], "config_revision_conflict");
        assert_eq!(receipt["chat_binding"], "bound");
        let release = json!({
            "expected_revision":receipt["revision"],
            "provider_instance_id":receipt["provider_instance_id"],
        });
        let committed = durable(second_home.path());
        assert_ne!(committed.0, second_disk.0);
        assert_ne!(committed.1, second_disk.1);
        let confirmed_revision = receipt["revision"].as_u64().unwrap();
        assert_eq!(
            confirmed_revision,
            second_cap["provider_revision"].as_u64().unwrap() + 1
        );
        let retry_original = connect_req()
            .header(HOST_INCARNATION_HEADER, second_nonce)
            .send()
            .await
            .unwrap();
        assert_eq!(retry_original.status(), StatusCode::CONFLICT.as_u16());
        assert_eq!(durable(second_home.path()), committed);
        second_state
            .update_access_control_credentials(
                access_revision(&second_state),
                false,
                BTreeSet::new(),
                |config| {
                    config.access_control.as_mut().unwrap().devices[0].revoked = true;
                    Ok(())
                },
            )
            .await
            .unwrap();
        let after_revoke = durable(second_home.path());
        assert_eq!(after_revoke.0, committed.0);

        let rejected = pair(request(reqwest::Method::POST, "/bound/disconnect"))
            .header(HOST_INCARNATION_HEADER, second_nonce)
            .json(&release)
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::FORBIDDEN.as_u16());
        assert_eq!(durable(second_home.path()), after_revoke);
        let snapshot = second_state.config.read().await;
        assert_eq!(
            snapshot.provider_instances["user-provider"]
                .model
                .as_deref(),
            Some("current-chat")
        );
        assert_eq!(
            snapshot.defaults.as_ref().unwrap().chat.provider,
            receipt["provider_instance_id"].as_str().unwrap()
        );
        drop(snapshot);
        let (mut rotated, rotated_token) =
            super::super::super::issue_device_token("Rotated synthetic client");
        rotated.device_id = device.device_id.clone();
        second_state
            .update_access_control_credentials(
                access_revision(&second_state),
                false,
                BTreeSet::from([rotated.device_id.clone()]),
                move |config| {
                    config.access_control.as_mut().unwrap().devices[0] = rotated;
                    Ok(())
                },
            )
            .await
            .unwrap();
        let after_rotation = durable(second_home.path());
        assert_eq!(after_rotation.0, committed.0);

        let rejected = pair(request(reqwest::Method::POST, "/bound/disconnect"))
            .header(HOST_INCARNATION_HEADER, second_nonce)
            .json(&release)
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::FORBIDDEN.as_u16());
        assert_eq!(durable(second_home.path()), after_rotation);
        let released = request(reqwest::Method::POST, "/bound/disconnect")
            .bearer_auth(&rotated_token)
            .header("x-device-id", &device.device_id)
            .header(HOST_INCARNATION_HEADER, second_nonce)
            .json(&release)
            .send()
            .await
            .unwrap();
        assert_eq!(released.status(), StatusCode::OK.as_u16());
        let released: Value = released.json().await.unwrap();
        assert_eq!(released["chat_binding"], "restored");
        assert_eq!(released["credential_action"], "unchanged");

        // The existing provider transaction must check the credential again
        // after acquiring config_io_lock, not only at the initial HTTP check.
        let credential = BoundDevice {
            id: device.device_id,
            bearer: rotated_token,
        };
        let before_race = durable(second_home.path());
        let gate = second_state.config_io_lock.lock().await;
        credential
            .verify(&*second_state.config.read().await)
            .unwrap();
        let mut binding = self::request(Protocol::Chat);
        binding.expected_revision = released["revision"].as_u64().unwrap();
        binding.use_for_chat = false;
        let (revoked_while_queued, _) = tokio::join!(
            connect_magpie_impl(second_state.clone(), binding, Some(credential)),
            async {
                second_state
                    .config
                    .write()
                    .await
                    .access_control
                    .as_mut()
                    .unwrap()
                    .devices[0]
                    .revoked = true;
                drop(gate);
            },
        );
        assert!(matches!(revoked_while_queued, Err(AppError::Forbidden(_))));
        assert_eq!(durable(second_home.path()), before_race);
        second_handle.stop(true).await;
        second_task.await.unwrap().unwrap();
    }

    #[actix_web::test]
    async fn real_settings_handlers_use_atomic_provider_revision_and_hide_gateway_key() {
        let home = tempfile::tempdir().unwrap();
        let mut serialized = serde_json::to_value(fixture()).unwrap();
        // The fake main credential is input only to this disposable Host.
        serialized["provider_instances"]["user-provider"]["api_key"] =
            json!("fixture-existing-key");
        std::fs::write(
            home.path().join("config.json"),
            serde_json::to_vec(&serialized).unwrap(),
        )
        .unwrap();
        let mut state = AppState::new(home.path().to_path_buf()).await.unwrap();
        state.stop_config_watcher_for_test();
        let state = web::Data::new(state);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .route(
                    "/settings",
                    web::get().to(super::super::sections::get_provider_settings_section),
                )
                .route(
                    "/settings",
                    web::put().to(super::super::sections::put_provider_settings_section),
                )
                .route("/connect", web::post().to(connect_magpie_provider))
                .route("/disconnect", web::post().to(disconnect_magpie_provider)),
        )
        .await;
        let local = |uri: &str| {
            test::TestRequest::post()
                .uri(uri)
                .peer_addr("127.0.0.1:39933".parse().unwrap())
                .insert_header((header::HOST, "127.0.0.1:9562"))
        };
        let get = || test::TestRequest::get().uri("/settings").to_request();
        let before: Value = test::call_and_read_body_json(&app, get()).await;
        let revision = before["revision"].as_u64().unwrap();
        let body = json!({
            "expected_revision":revision, "gateway_origin":"http://127.0.0.1:3425",
            "model":"gateway/shared", "protocol":"responses", "routing":"reported_native",
            "gateway_key":"fixture-gateway-secret", "use_for_chat":true
        });
        let response =
            test::call_service(&app, local("/connect").set_json(&body).to_request()).await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{:?}",
            test::read_body(response).await
        );
        let after: Value = test::call_and_read_body_json(&app, get()).await;
        assert_ne!(after["revision"], before["revision"]);
        assert!(!after.to_string().contains("fixture-gateway-secret"));
        assert_eq!(
            after["data"]["default_provider_instance_id"],
            before["data"]["default_provider_instance_id"]
        );
        assert_eq!(after["data"]["providers"], before["data"]["providers"]);
        assert_eq!(
            after["data"]["defaults"]["fast"],
            before["data"]["defaults"]["fast"]
        );
        let id = after["data"]["defaults"]["chat"]["provider"]
            .as_str()
            .unwrap();
        assert!(id.starts_with(PREFIX));
        assert!(after["data"]["provider_instances"][id]
            .get(MAGPIE_MANAGEMENT_KEY)
            .is_none());
        for attempted in [
            json!(null),
            json!({"protocol":"responses","routing":"reported_native"}),
        ] {
            let mut body = json!({"expected_revision": after["revision"], "data": after["data"]});
            body["data"]["provider_instances"][id][MAGPIE_MANAGEMENT_KEY] = attempted;
            let result = test::call_service(
                &app,
                test::TestRequest::put()
                    .uri("/settings")
                    .set_json(body)
                    .to_request(),
            )
            .await;
            assert_eq!(result.status(), StatusCode::BAD_REQUEST);
        }
        let mut unrelated = json!({"expected_revision": after["revision"], "data": after["data"]});
        unrelated["data"]["provider_instances"]["user-provider"]["label"] =
            json!("User's renamed provider");
        let changed: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::put()
                .uri("/settings")
                .set_json(unrelated)
                .to_request(),
        )
        .await;
        assert_eq!(
            changed["data"]["provider_instances"]["user-provider"]["label"],
            "User's renamed provider"
        );
        let snapshot = state.config.read().await;
        assert_eq!(
            snapshot.provider_instances["user-provider"].extra["unrelated_feature"],
            json!({"allow":true})
        );
        assert!(ownership(&snapshot.provider_instances[id])
            .unwrap()
            .unwrap()
            .chat
            .is_some());
        drop(snapshot);

        let stale = json!({"expected_revision":revision,"provider_instance_id":id});
        let result =
            test::call_service(&app, local("/disconnect").set_json(&stale).to_request()).await;
        assert_eq!(result.status(), StatusCode::CONFLICT);
        let ok = json!({"expected_revision":changed["revision"],"provider_instance_id":id});
        let receipt: Value =
            test::call_and_read_body_json(&app, local("/disconnect").set_json(&ok).to_request())
                .await;
        assert_eq!(receipt["chat_binding"], "restored");
        assert_eq!(receipt["provider_retained"], true);
        assert_eq!(receipt["credential_action"], "unchanged");
        assert_eq!(receipt["may_still_route"], true);
        let end: Value = test::call_and_read_body_json(&app, get()).await;
        assert_eq!(end["data"]["defaults"], before["data"]["defaults"]);
        let connect_again =
            |model| {
                local("/connect").set_json(json!({
            "expected_revision":end["revision"], "gateway_origin":"http://127.0.0.1:3425",
            "model":model, "protocol":"responses", "routing":"reported_native",
            "gateway_key":"fixture-gateway-secret", "use_for_chat":true
        })).to_request()
            };
        let (a, b) = tokio::join!(
            test::call_service(&app, connect_again("gateway/concurrent-a")),
            test::call_service(&app, connect_again("gateway/concurrent-b")),
        );
        let mut codes = [a.status(), b.status()];
        codes.sort_by_key(|status| status.as_u16());
        assert_eq!(codes, [StatusCode::OK, StatusCode::CONFLICT]);
    }
}
