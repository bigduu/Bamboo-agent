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

use super::sections::map_mutation_error;
use crate::{
    app_state::{AppState, ConfigSectionMutationError},
    error::AppError,
};

pub(crate) const MAGPIE_MANAGEMENT_KEY: &str = "bamboo_magpie_management_v1";
const PREFIX: &str = "integration-magpie-";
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
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatLease {
    previous: ProviderModelRef,
    applied: ProviderModelRef,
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
        candidate
            .provider_instances
            .insert(id.to_owned(), new_instance);
        touched.insert(id.to_owned());
    }

    if !request.use_for_chat {
        return Ok((ChatStatus::NotRequested, (BTreeSet::new(), touched)));
    }
    if !candidate.features.provider_model_ref {
        return Err(invalid(
            "explicit provider/model routing must already be enabled before Magpie can bind chat",
        ));
    }
    let current_chat = candidate
        .defaults
        .as_ref()
        .map(|defaults| defaults.chat.clone())
        .ok_or_else(|| {
            invalid("configure an explicit Bamboo chat binding before taking it over")
        })?;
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
        if old_lease.is_some() || lease.applied.provider != *old_id || lease.applied != current_chat
        {
            return Err(invalid("Magpie no longer owns the current chat binding; disconnect the old selection first"));
        }
        previous = lease.previous;
        old_lease = Some(old_id.clone());
    }
    if !previous_provider_is_available(candidate, &previous.provider) {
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
    });
    save_ownership(instance, record)?;
    candidate
        .defaults
        .as_mut()
        .expect("chat binding exists")
        .chat = applied;
    Ok((ChatStatus::Bound, (BTreeSet::new(), touched)))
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
        if !previous_provider_is_available(candidate, &lease.previous.provider) {
            return Err(invalid("the previous chat provider is no longer enabled; choose a replacement in Bamboo settings first"));
        }
        candidate
            .defaults
            .as_mut()
            .expect("chat binding exists")
            .chat = lease.previous;
        ChatStatus::Restored
    } else {
        ChatStatus::PreservedOperatorChange
    };
    let instance = candidate
        .provider_instances
        .get_mut(id)
        .expect("lease owner exists");
    save_ownership(instance, record)?;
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
    let request = request.into_inner();
    let (id, provider) = plan(&request).map_err(map_mutation_error)?;
    let response_id = id.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let revision = app_state
        .put_provider_settings(request.expected_revision, move |_current, candidate| {
            let (chat, intents) = connect(candidate, &request, &id, provider)?;
            let _ = tx.send(chat);
            Ok(intents)
        })
        .await
        .map_err(map_mutation_error)?;
    let chat = rx.await.map_err(|_| {
        AppError::InternalError(anyhow::anyhow!("Magpie setup receipt unavailable"))
    })?;
    Ok(HttpResponse::Ok().json(json!({
        "revision": revision,
        "provider_instance_id": response_id,
        "chat_binding": chat,
    })))
}

pub async fn disconnect_magpie_provider(
    http: HttpRequest,
    app_state: web::Data<AppState>,
    request: web::Json<DisconnectMagpieRequest>,
) -> Result<HttpResponse, AppError> {
    require_local(&http, &*app_state.config.read().await)?;
    let request = request.into_inner();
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
        .put_provider_settings(request.expected_revision, move |_current, candidate| {
            let (chat, intents) = disconnect(candidate, &id)?;
            let retained = candidate.provider_instances.get(&id);
            let _ = tx.send((
                chat,
                retained.is_some(),
                retained.is_some_and(|instance| instance.enabled),
            ));
            Ok(intents)
        })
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

    fn fixture() -> Config {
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
        let (status, intents) = connect(candidate, req, &id, provider).unwrap();
        (id, status, intents)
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
        assert!(connect(&mut candidate, &req, &id, planned).is_err());
        req.gateway_key = None;
        candidate.provider_instances.get_mut(&id).unwrap().label = Some("manual label".to_owned());
        let (_, planned) = plan(&req).unwrap();
        assert!(connect(&mut candidate, &req, &id, planned).is_err());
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
        assert!(connect(&mut config, &req, &id, proposed).is_err());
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
