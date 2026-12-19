//! Provider instance CRUD APIs.
//!
//! Endpoints:
//! - `GET    /bamboo/settings/provider-instances`         — list all instances
//! - `POST   /bamboo/settings/provider-instances`         — create a new instance
//! - `PUT    /bamboo/settings/provider-instances/{id}`    — update an instance
//! - `DELETE /bamboo/settings/provider-instances/{id}`    — delete an instance
//! - `POST   /bamboo/settings/provider-instances/default` — set default instance

use actix_web::{web, HttpRequest, HttpResponse};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use bamboo_config::config_crypto::LegacyCredentialError;
use bamboo_config::{
    ConfigStoreError, FeatureFlags, ProviderInstanceConfig, ProviderInstanceCreateReceipt,
};
use bamboo_llm::{provider_factory::effective_litellm_wire_types, AVAILABLE_PROVIDERS};

use super::credential_action::CredentialAction;
use crate::app_state::session_create_operations::{key_digest, payload_fingerprint};
use crate::app_state::{AppState, ConfigUpdateEffects};
use crate::config_manager;
use crate::error::AppError;

// ─── Types ──────────────────────────────────────────────────────────

/// Frontend-facing response body for `GET /provider-instances`.
#[derive(Serialize)]
pub struct ListInstancesResponse {
    pub instances: Vec<ProviderInstanceResponse>,
    #[serde(skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub retired_provider_aliases: std::collections::BTreeSet<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_provider_instance_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub defaults: Option<bamboo_config::DefaultsConfig>,
    pub features: FeatureFlags,
    pub provider_create_operation_v1: bool,
    pub provider_credential_actions_v1: bool,
}

/// Frontend-facing provider instance shape.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ProviderInstanceResponse {
    pub id: String,
    #[serde(rename = "type")]
    pub r#type: String,
    pub label: String,
    pub enabled: bool,
    pub config: Map<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub experiments: Option<ProviderInstanceExperiments>,
}

/// Effective settings for experiments supported by this instance and server build.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ProviderInstanceExperiments {
    pub litellm_wire_types: bool,
}

/// Request body for `POST /provider-instances` (create).
#[derive(Clone, Deserialize, Serialize)]
pub struct CreateInstanceRequest {
    #[serde(rename = "type")]
    pub provider_type: String,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    pub config: Value,
    #[serde(default)]
    pub operation_id: Option<Uuid>,
}

/// Request body for `PUT /provider-instances/{id}` (update).
#[derive(Clone, Deserialize)]
pub struct UpdateInstanceRequest {
    /// Original public values for just the submitted fields. Older clients omit this.
    #[serde(default)]
    pub base: Option<Value>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub config: Option<Value>,
}

/// Request body for `POST /provider-instances/default` (set default).
#[derive(Debug, Clone, Deserialize)]
pub struct SetDefaultInstanceRequest {
    #[serde(alias = "instance_id")]
    pub default_provider_instance_id: String,
}

// ─── Helpers ────────────────────────────────────────────────────────

fn default_label_for_provider_type(provider_type: &str) -> String {
    match provider_type {
        "openai" => "OpenAI".to_string(),
        "anthropic" => "Anthropic".to_string(),
        "gemini" => "Gemini".to_string(),
        "bodhi" => "Bodhi".to_string(),
        other => other.to_string(),
    }
}

fn instance_config_to_api(
    instance: &ProviderInstanceConfig,
    credential_configured: bool,
) -> Map<String, Value> {
    let mut config = Map::new();

    if let Some(base_url) = &instance.base_url {
        config.insert("base_url".to_string(), Value::String(base_url.clone()));
    }
    if let Some(model) = &instance.model {
        config.insert("model".to_string(), Value::String(model.clone()));
    }
    if let Some(fast_model) = &instance.fast_model {
        config.insert("fast_model".to_string(), Value::String(fast_model.clone()));
    }
    if let Some(vision_model) = &instance.vision_model {
        config.insert(
            "vision_model".to_string(),
            Value::String(vision_model.clone()),
        );
    }
    if let Some(reasoning_effort) = instance.reasoning_effort {
        config.insert(
            "reasoning_effort".to_string(),
            serde_json::to_value(reasoning_effort).expect("reasoning_effort should serialize"),
        );
    }
    if !instance.responses_only_models.is_empty() {
        config.insert(
            "responses_only_models".to_string(),
            serde_json::to_value(&instance.responses_only_models)
                .expect("responses_only_models should serialize"),
        );
    }
    if let Some(request_overrides) = &instance.request_overrides {
        let mut value =
            serde_json::to_value(request_overrides).expect("request_overrides should serialize");
        crate::handlers::settings::bamboo_config::scrub_unsafe_request_override_literals(
            &mut value,
        );
        config.insert("request_overrides".to_string(), value);
    }

    let mut public_extra = Value::Object(
        instance
            .extra
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    );
    bamboo_config::scrub_provider_metadata_credentials(&mut public_extra);
    if let Value::Object(public_extra) = public_extra {
        config.extend(public_extra);
        config.remove(super::MAGPIE_MANAGEMENT_KEY);
    }

    config.remove("credential_change");
    config.insert(
        "api_key_configured".into(),
        Value::Bool(credential_configured),
    );
    config
}

fn instance_to_api(
    id: &str,
    instance: &ProviderInstanceConfig,
    credential_configured: bool,
) -> ProviderInstanceResponse {
    ProviderInstanceResponse {
        id: id.to_string(),
        r#type: instance.provider_type.clone(),
        label: instance
            .label
            .clone()
            .unwrap_or_else(|| default_label_for_provider_type(&instance.provider_type)),
        enabled: instance.enabled,
        config: instance_config_to_api(instance, credential_configured),
        experiments: effective_litellm_wire_types(instance)
            .map(|litellm_wire_types| ProviderInstanceExperiments { litellm_wire_types }),
    }
}

fn instance_credential_configured(
    app_state: &AppState,
    instance: &ProviderInstanceConfig,
) -> Result<bool, AppError> {
    if bamboo_config::provider_instance_environment_override_active(instance) {
        return Ok(true);
    }
    if let Some(reference) = instance.credential_ref.as_ref() {
        return match app_state
            .credential_store
            .status_with_crypto_validation(reference)
        {
            Ok(status) => Ok(status.configured),
            Err(ConfigStoreError::LegacyCredential(
                error @ LegacyCredentialError::MasterKey(_),
            )) => Err(error.into()),
            Err(_) => Ok(false),
        };
    }
    Ok(!instance.api_key.trim().is_empty())
}

fn validate_instance_id(id: &str) -> Result<(), AppError> {
    if id.trim().is_empty() {
        return Err(AppError::BadRequest(
            "instance_id must not be empty".to_string(),
        ));
    }
    if id.len() > 128 {
        return Err(AppError::BadRequest(
            "instance_id must be at most 128 characters".to_string(),
        ));
    }
    Ok(())
}

fn validate_provider_type(provider_type: &str) -> Result<(), AppError> {
    if !AVAILABLE_PROVIDERS.contains(&provider_type) {
        return Err(AppError::BadRequest(format!(
            "Unknown provider_type '{}'. Available: {}",
            provider_type,
            AVAILABLE_PROVIDERS.join(", ")
        )));
    }
    Ok(())
}

fn validate_instance_config(instance: &ProviderInstanceConfig) -> Result<(), AppError> {
    if !bamboo_llm::is_configured_provider_type(&instance.provider_type) {
        return validate_provider_type(&instance.provider_type);
    }
    let mut config = bamboo_config::Config::default();
    config
        .provider_instances
        .insert("instance".into(), instance.clone());
    bamboo_config::validate_runtime_model_admission(&config).map_err(AppError::BadRequest)?;

    if let Some(request_overrides) = &instance.request_overrides {
        let original = serde_json::to_value(request_overrides).map_err(|error| {
            AppError::BadRequest(format!("Invalid provider request_overrides: {error}"))
        })?;
        let mut sanitized = original.clone();
        crate::handlers::settings::bamboo_config::scrub_unsafe_request_override_literals(
            &mut sanitized,
        );
        if sanitized != original {
            return Err(AppError::BadRequest(
                "provider request_overrides contain literal credential material".to_string(),
            ));
        }
    }

    if let Some(value) = instance
        .extra
        .get(bamboo_config::OPENAI_EXPLICIT_PROMPT_CACHE_CONFIG_KEY)
    {
        if instance.provider_type != "openai" {
            return Err(AppError::BadRequest(format!(
                "{} is only accepted for OpenAI provider instances",
                bamboo_config::OPENAI_EXPLICIT_PROMPT_CACHE_CONFIG_KEY
            )));
        }
        if !value.is_boolean() {
            return Err(AppError::BadRequest(format!(
                "{} must be a boolean",
                bamboo_config::OPENAI_EXPLICIT_PROMPT_CACHE_CONFIG_KEY
            )));
        }
    }

    if instance.enabled
        && instance.api_key.trim().is_empty()
        && instance.api_key_encrypted.is_none()
        && instance.credential_ref.is_none()
        && !bamboo_config::provider_instance_api_key_from_env(instance)
    {
        return Err(AppError::BadRequest(
            "api_key is required for enabled providers".to_string(),
        ));
    }

    let extra = Value::Object(
        instance
            .extra
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    );
    if !bamboo_config::provider_metadata_is_secret_free(&extra) {
        return Err(AppError::BadRequest(
            "provider instance config contains credential material outside api_key".to_string(),
        ));
    }

    Ok(())
}

fn config_value_as_object(value: Value) -> Result<Map<String, Value>, AppError> {
    config_manager::assert_json_object(value)
}

fn reject_magpie_management_override(config: &Map<String, Value>) -> Result<(), AppError> {
    if config.contains_key(super::MAGPIE_MANAGEMENT_KEY) {
        return Err(AppError::BadRequest(
            "Magpie management is server-owned; use the local Magpie settings contract".to_owned(),
        ));
    }
    Ok(())
}

// Translate legacy writes only at the HTTP boundary. Nothing downstream
// needs to recognize a placeholder, and read-only status cannot change a key.
fn take_key_action(obj: &mut Map<String, Value>, creating: bool) -> Result<bool, AppError> {
    obj.remove("api_key_configured");
    obj.remove("api_key_encrypted");
    obj.remove("credential_ref");
    let change = match (obj.remove("credential_change"), obj.remove("api_key")) {
        (Some(change), None) => serde_json::from_value::<CredentialAction>(change)
            .map_err(|_| AppError::BadRequest("Invalid provider credential_change".into()))?,
        (None, None) => return Ok(false),
        (None, Some(Value::Null)) => CredentialAction::Clear,
        (None, Some(Value::String(value))) if value.is_empty() => CredentialAction::Clear,
        (None, Some(Value::String(value)))
            if !creating && config_manager::is_masked_api_key(&value) =>
        {
            CredentialAction::Keep
        }
        (None, Some(Value::String(value))) => CredentialAction::Replace { value },
        _ => {
            return Err(AppError::BadRequest(
                "Use only credential_change for the API key".into(),
            ))
        }
    };
    change.validate("API key")?;
    let key = match change {
        CredentialAction::Keep if creating => {
            return Err(AppError::BadRequest("No API key to keep".into()))
        }
        CredentialAction::Keep => return Ok(false),
        CredentialAction::Replace { value } => value,
        CredentialAction::Clear => String::new(),
    };
    obj.insert("api_key".into(), Value::String(key));
    Ok(true)
}

fn build_instance_from_create(
    payload: &CreateInstanceRequest,
) -> Result<ProviderInstanceConfig, AppError> {
    validate_provider_type(&payload.provider_type)?;

    let mut obj = config_value_as_object(payload.config.clone())?;
    reject_magpie_management_override(&obj)?;
    take_key_action(&mut obj, true)?;
    obj.remove(bamboo_config::PROVIDER_INSTANCE_API_KEY_FROM_ENV_CONFIG_KEY);
    obj.insert(
        "provider_type".to_string(),
        Value::String(payload.provider_type.clone()),
    );
    if let Some(label) = payload.label.clone() {
        obj.insert("label".to_string(), Value::String(label));
    }
    if let Some(enabled) = payload.enabled {
        obj.insert("enabled".to_string(), Value::Bool(enabled));
    }

    let instance: ProviderInstanceConfig = serde_json::from_value(Value::Object(obj))
        .map_err(|e| AppError::BadRequest(format!("Invalid provider instance config: {e}")))?;
    validate_instance_config(&instance)?;
    Ok(instance)
}

fn instance_to_patchable_value(instance: &ProviderInstanceConfig) -> Result<Value, AppError> {
    let mut value = serde_json::to_value(instance).map_err(|e| {
        AppError::InternalError(anyhow::anyhow!(
            "Failed to serialize provider instance for patching: {e}"
        ))
    })?;

    let Some(obj) = value.as_object_mut() else {
        return Err(AppError::InternalError(anyhow::anyhow!(
            "Serialized provider instance was not a JSON object"
        )));
    };

    if !instance.api_key.trim().is_empty() {
        obj.insert(
            "api_key".to_string(),
            Value::String(instance.api_key.clone()),
        );
    }

    Ok(value)
}

impl UpdateInstanceRequest {
    fn normalize_key(&mut self) -> Result<bool, AppError> {
        match self.config.as_mut().and_then(Value::as_object_mut) {
            Some(config) => take_key_action(config, false),
            None => Ok(false),
        }
    }
}

#[cfg(test)]
fn apply_instance_update(
    existing: &ProviderInstanceConfig,
    payload: &UpdateInstanceRequest,
) -> Result<ProviderInstanceConfig, AppError> {
    let mut payload = payload.clone();
    payload.normalize_key()?;
    merge_instance_update(existing, &payload)
}

fn merge_instance_update(
    existing: &ProviderInstanceConfig,
    payload: &UpdateInstanceRequest,
) -> Result<ProviderInstanceConfig, AppError> {
    if let Some(base) = &payload.base {
        let current = instance_to_api("", existing, false);
        let conflict = |old: &Value, now: &Value, next: &Value| now != old && now != next;
        if base["type"] != current.r#type
            || payload.label.as_ref().is_some_and(|label| {
                conflict(
                    &base["label"],
                    &Value::from(current.label.clone()),
                    &Value::from(label.clone()),
                )
            })
            || payload.enabled.is_some_and(|enabled| {
                conflict(
                    &base["enabled"],
                    &Value::from(current.enabled),
                    &Value::from(enabled),
                )
            })
            || payload
                .config
                .as_ref()
                .and_then(Value::as_object)
                .is_some_and(|patch| {
                    patch.iter().any(|(key, next)| {
                        key != "api_key"
                            && conflict(
                                &base["config"][key],
                                current.config.get(key).unwrap_or(&Value::Null),
                                next,
                            )
                    })
                })
        {
            return Err(AppError::ConfigFieldConflict);
        }
    }
    // Never preserve a credential-shaped field from a recovered legacy/LKG
    // `extra` map. It is not part of the credential authority and old clients
    // cannot safely round-trip it.
    let mut sanitized_existing = existing.clone();
    let mut public_extra = Value::Object(
        sanitized_existing
            .extra
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    );
    bamboo_config::scrub_provider_metadata_credentials(&mut public_extra);
    sanitized_existing.extra = match public_extra {
        Value::Object(extra) => extra.into_iter().collect(),
        _ => Default::default(),
    };
    let mut merged = instance_to_patchable_value(&sanitized_existing)?;
    let Some(obj) = merged.as_object_mut() else {
        return Err(AppError::InternalError(anyhow::anyhow!(
            "Serialized provider instance was not a JSON object"
        )));
    };

    if let Some(label) = payload.label.clone() {
        obj.insert("label".to_string(), Value::String(label));
    }
    if let Some(enabled) = payload.enabled {
        obj.insert("enabled".to_string(), Value::Bool(enabled));
    }

    if let Some(config_patch) = payload.config.clone() {
        let mut patch_obj = config_value_as_object(config_patch)?;
        reject_magpie_management_override(&patch_obj)?;

        let clear_runtime_env_marker = patch_obj.contains_key("api_key");
        patch_obj.remove("provider_type");
        patch_obj.remove("label");
        patch_obj.remove("enabled");
        patch_obj.remove(bamboo_config::PROVIDER_INSTANCE_API_KEY_FROM_ENV_CONFIG_KEY);

        if clear_runtime_env_marker {
            obj.remove(bamboo_config::PROVIDER_INSTANCE_API_KEY_FROM_ENV_CONFIG_KEY);
        }

        for (key, mut value) in patch_obj {
            if key == "model_capabilities" {
                if let (Some(current), Some(patch)) =
                    (obj.get(&key).and_then(Value::as_object), value.as_object())
                {
                    let mut merged = current.clone();
                    for (model, capability) in patch {
                        let capability = match (
                            merged.get(model).and_then(Value::as_object),
                            capability.as_object(),
                        ) {
                            (Some(old), Some(new)) => {
                                let mut fields = old.clone();
                                fields.extend(new.clone());
                                Value::Object(fields)
                            }
                            _ => capability.clone(),
                        };
                        merged.insert(model.clone(), capability);
                    }
                    value = Value::Object(merged);
                }
            }
            obj.insert(key, value);
        }
    }

    obj.insert(
        "provider_type".to_string(),
        Value::String(existing.provider_type.clone()),
    );

    let updated: ProviderInstanceConfig = serde_json::from_value(merged)
        .map_err(|e| AppError::BadRequest(format!("Invalid provider instance config: {e}")))?;
    if !payload
        .config
        .as_ref()
        .is_some_and(|patch| patch.get("api_key").is_some())
        && (existing.credential_ref.is_some()
            || !existing.api_key.is_empty()
            || bamboo_config::provider_instance_api_key_from_env(existing))
        && !bamboo_config::same_provider_origin(
            existing.base_url.as_deref(),
            updated.base_url.as_deref(),
        )
    {
        return Err(AppError::BadRequest(
            "Changing provider origin requires a new API key".into(),
        ));
    }
    validate_instance_config(&updated)?;
    Ok(updated)
}

fn legacy_provider_alias_exists(config: &bamboo_config::Config, target_id: &str) -> bool {
    match target_id {
        "openai" => config.providers().openai.is_some(),
        "anthropic" => config.providers().anthropic.is_some(),
        "gemini" => config.providers().gemini.is_some(),
        "bodhi" => config.providers().bodhi.is_some(),
        _ => false,
    }
}

fn validate_default_target(
    config: &bamboo_config::Config,
    target_id: &str,
) -> Result<(), AppError> {
    if let Some(instance) = config.provider_instances.get(target_id) {
        if !instance.enabled {
            return Err(AppError::BadRequest(format!(
                "Cannot set '{target_id}' as default: provider instance is disabled"
            )));
        }
        return Ok(());
    }
    if !config.is_retired_provider_alias(target_id)
        && legacy_provider_alias_exists(config, target_id)
    {
        return Ok(());
    }
    Err(AppError::BadRequest(format!(
        "Cannot set '{target_id}' as default: no provider instance or legacy provider configuration exists"
    )))
}

fn next_enabled_instance_id(config: &bamboo_config::Config) -> Option<String> {
    config
        .provider_instances
        .iter()
        .filter(|(_, instance)| instance.enabled)
        .map(|(id, _)| id)
        .min()
        .cloned()
}

// ─── Handlers ───────────────────────────────────────────────────────

/// GET /bamboo/settings/provider-instances
pub async fn list_provider_instances(
    app_state: web::Data<AppState>,
) -> Result<HttpResponse, AppError> {
    let mut config = app_state.config.read().await.clone();
    config.restore_saved_provider_metadata();
    let instances = config
        .provider_instances
        .iter()
        .map(|(id, instance)| {
            Ok(instance_to_api(
                id,
                instance,
                instance_credential_configured(&app_state, instance)?,
            ))
        })
        .collect::<Result<Vec<_>, AppError>>()?;

    Ok(HttpResponse::Ok().json(ListInstancesResponse {
        instances,
        retired_provider_aliases: config.providers().retired_provider_aliases.clone(),
        default_provider_instance_id: config.default_provider_instance.clone(),
        defaults: config.defaults.clone(),
        features: config.features.clone(),
        provider_create_operation_v1: true,
        provider_credential_actions_v1: true,
    }))
}

/// POST /bamboo/settings/provider-instances
pub async fn create_provider_instance_route(
    app_state: web::Data<AppState>,
    request: HttpRequest,
    payload: web::Json<CreateInstanceRequest>,
) -> Result<HttpResponse, AppError> {
    if payload.operation_id.is_some() {
        require_provider_create_owner(&app_state, &request).await?;
    }
    create_provider_instance(app_state, payload).await
}

async fn require_provider_create_owner(
    state: &web::Data<AppState>,
    request: &HttpRequest,
) -> Result<(), AppError> {
    if !crate::handlers::agent::actor_snapshot::host_owner_authorized(state, request).await {
        return Err(AppError::Unauthorized(
            "Owner access is required for provider create operations".into(),
        ));
    }
    Ok(())
}

fn provider_create_operation_digest(operation_id: Uuid) -> String {
    key_digest(&format!("provider-create:v1:{operation_id}"))
}

/// Read the committed result without issuing another provider mutation.
pub async fn get_provider_create_operation(
    app_state: web::Data<AppState>,
    request: HttpRequest,
    operation_id: web::Path<Uuid>,
) -> Result<HttpResponse, AppError> {
    require_provider_create_owner(&app_state, &request).await?;
    let digest = provider_create_operation_digest(operation_id.into_inner());
    let config = app_state.config.read().await;
    let receipt = config.providers().instance_create_receipts.get(&digest);
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(receipt.map(|receipt| {
            serde_json::json!({
                "instance_id": receipt.instance_id,
                "present": config.provider_instances.contains_key(&receipt.instance_id),
            })
        })))
}

pub async fn create_provider_instance(
    app_state: web::Data<AppState>,
    payload: web::Json<CreateInstanceRequest>,
) -> Result<HttpResponse, AppError> {
    let payload = payload.into_inner();
    let operation = payload
        .operation_id
        .map(|operation_id| {
            // The opaque UUID is included in the fingerprint but is never stored
            // beside it. The persisted receipt contains no request or credential.
            let digest = provider_create_operation_digest(operation_id);
            let fingerprint = payload_fingerprint(&payload).map_err(|_| {
                AppError::InternalError(anyhow::anyhow!(
                    "Could not fingerprint provider create request"
                ))
            })?;
            Ok::<_, AppError>((digest, fingerprint))
        })
        .transpose()?;
    let operation_digest = operation.as_ref().map(|(digest, _)| digest.clone());
    let idempotent = operation_digest.is_some();
    let new_id = Uuid::new_v4().to_string();
    let instance_id = new_id.clone();

    let new_config = app_state
        .create_provider_instance_with_credentials(new_id.clone(), idempotent, move |config| {
            if let Some((digest, fingerprint)) = &operation {
                if let Some(receipt) = config.providers().instance_create_receipts.get(digest) {
                    if receipt.request_fingerprint != *fingerprint {
                        return Err(AppError::ProviderCreateOperationConflict);
                    }
                    return Ok(false);
                }
            }
            let instance_config = build_instance_from_create(&payload)?;
            if config.provider_instances.contains_key(&instance_id) {
                return Err(AppError::BadRequest(format!(
                    "Provider instance '{}' already exists",
                    instance_id
                )));
            }
            let should_set_default =
                config.default_provider_instance.is_none() && instance_config.enabled;
            config
                .provider_instances
                .insert(instance_id.clone(), instance_config);
            if should_set_default {
                config.default_provider_instance = Some(instance_id.clone());
            }
            if let Some((digest, request_fingerprint)) = operation {
                config.providers_mut().instance_create_receipts.insert(
                    digest,
                    ProviderInstanceCreateReceipt {
                        instance_id,
                        request_fingerprint,
                    },
                );
            }
            Ok(true)
        })
        .await?;

    let resolved_id = match operation_digest {
        Some(digest) => new_config
            .providers()
            .instance_create_receipts
            .get(&digest)
            .map(|receipt| receipt.instance_id.as_str())
            .ok_or_else(|| {
                AppError::InternalError(anyhow::anyhow!("Missing provider create receipt"))
            })?,
        None => &new_id,
    };
    let replay = resolved_id != new_id;
    let created = new_config
        .provider_instances
        .get(resolved_id)
        .ok_or_else(|| {
            if replay {
                AppError::ProviderCreateOperationGone
            } else {
                AppError::InternalError(anyhow::anyhow!("Missing newly created provider instance"))
            }
        })?;

    let mut response = if replay {
        HttpResponse::Ok()
    } else {
        HttpResponse::Created()
    };
    Ok(response.json(instance_to_api(
        resolved_id,
        created,
        instance_credential_configured(&app_state, created)?,
    )))
}

#[derive(Deserialize)]
pub struct ProbeModelRequest {
    model: String,
}

/// Verify the exact saved provider/model with a bounded, tool-free inference.
pub async fn probe_provider_model(
    app_state: web::Data<AppState>,
    request: HttpRequest,
    path: web::Path<String>,
    payload: web::Json<ProbeModelRequest>,
) -> Result<HttpResponse, AppError> {
    if !crate::handlers::agent::actor_snapshot::host_owner_authorized(&app_state, &request).await {
        return Err(AppError::Unauthorized(
            "Owner access is required to verify a model".into(),
        ));
    }
    let instance_id = path.into_inner();
    validate_instance_id(&instance_id)?;
    let target = bamboo_domain::ProviderModelRef::new(instance_id, payload.model.as_str());
    let config = app_state.config.read().await.clone();
    let selected = bamboo_engine::model_config_helper::try_resolve_primary_model(
        &config,
        &app_state.provider_registry,
        &target,
    )
    .map_err(|_| {
        AppError::BadRequest("Choose an enabled provider and a saved runtime model".into())
    })?;
    let status = bamboo_engine::resolved_defaults::probe_model(
        selected.provider.as_ref(),
        &selected.target.model,
    )
    .await;
    Ok(HttpResponse::Ok().json(serde_json::json!({ "status": status })))
}

/// PUT /bamboo/settings/provider-instances/{instance_id}
pub async fn update_provider_instance(
    app_state: web::Data<AppState>,
    path: web::Path<String>,
    payload: web::Json<UpdateInstanceRequest>,
) -> Result<HttpResponse, AppError> {
    let instance_id = path.into_inner();
    validate_instance_id(&instance_id)?;
    let mut payload_inner = payload.into_inner();
    let instance_id_for_response = instance_id.clone();
    let guarded_edit = payload_inner.base.is_some();
    let has_api_key_intent = payload_inner.normalize_key()?;
    let update = move |config: &mut bamboo_config::Config| {
        config.restore_saved_provider_metadata();
        let existing = config
            .provider_instances
            .get(&instance_id)
            .cloned()
            .ok_or_else(|| {
                AppError::BadRequest(format!("Provider instance '{}' not found", instance_id))
            })?;

        let updated = merge_instance_update(&existing, &payload_inner)?;
        // This closure runs under config_io_lock, before either the metadata
        // or credential transaction can commit. Keep the explicit default
        // valid instead of failing its reload after publishing a disabled
        // instance (#1097).
        if !updated.enabled && config.default_provider_instance.as_deref() == Some(&instance_id) {
            return Err(AppError::BadRequest(format!(
                "Cannot disable default provider instance '{instance_id}'; set another enabled provider instance as default first"
            )));
        }
        config
            .provider_instances
            .insert(instance_id.clone(), updated);
        config.apply_runtime_provider_metadata_overrides();
        Ok(())
    };

    let mut new_config = if guarded_edit {
        let key_intents = has_api_key_intent
            .then(|| instance_id_for_response.clone())
            .into_iter()
            .collect();
        app_state
            .edit_provider_instance(
                update,
                key_intents,
                ConfigUpdateEffects {
                    reload_provider: bamboo_config::patch::ReloadMode::Strict,
                    reconcile_mcp: bamboo_config::patch::ReloadMode::None,
                },
            )
            .await?
    } else if has_api_key_intent {
        app_state
            .update_config_with_provider_credentials(
                update,
                std::collections::BTreeSet::new(),
                std::collections::BTreeSet::from([instance_id_for_response.clone()]),
                ConfigUpdateEffects {
                    reload_provider: bamboo_config::patch::ReloadMode::Strict,
                    reconcile_mcp: bamboo_config::patch::ReloadMode::None,
                },
            )
            .await?
    } else {
        app_state
            .update_provider_metadata(
                update,
                ConfigUpdateEffects {
                    reload_provider: bamboo_config::patch::ReloadMode::Strict,
                    reconcile_mcp: bamboo_config::patch::ReloadMode::None,
                },
            )
            .await?
    };

    new_config.restore_saved_provider_metadata();
    let updated = new_config
        .provider_instances
        .get(&instance_id_for_response)
        .ok_or_else(|| {
            AppError::InternalError(anyhow::anyhow!(
                "Updated provider instance '{}' missing from config snapshot",
                instance_id_for_response
            ))
        })?;

    Ok(HttpResponse::Ok().json(instance_to_api(
        &instance_id_for_response,
        updated,
        instance_credential_configured(&app_state, updated)?,
    )))
}

/// DELETE /bamboo/settings/provider-instances/{instance_id}
pub async fn delete_provider_instance(
    app_state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse, AppError> {
    let instance_id = path.into_inner();
    validate_instance_id(&instance_id)?;
    let new_config = app_state
        .delete_provider_instance_with_credentials(instance_id.clone(), |config, target| {
            if !config.provider_instances.contains_key(target) {
                return Err(AppError::BadRequest(format!(
                    "Provider instance '{target}' not found"
                )));
            }
            if let Some(defaults) = config.defaults.as_ref() {
                let reference_paths =
                    bamboo_config::model_default_reference_paths(defaults, target);
                if !reference_paths.is_empty() {
                    return Err(AppError::ProviderInstanceInUse { reference_paths });
                }
            }
            config.provider_instances.remove(target);
            if config.default_provider_instance.as_deref() == Some(target) {
                config.default_provider_instance = next_enabled_instance_id(config);
            }
            Ok(())
        })
        .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "deleted": instance_id,
        "default_provider_instance_id": new_config.default_provider_instance,
    })))
}

/// POST /bamboo/settings/provider-instances/default
pub async fn set_default_provider_instance(
    app_state: web::Data<AppState>,
    payload: web::Json<SetDefaultInstanceRequest>,
) -> Result<HttpResponse, AppError> {
    let target_id = payload.default_provider_instance_id.clone();

    let new_config = app_state
        .update_provider_metadata(
            move |config| {
                validate_default_target(config, &target_id)?;
                config.default_provider_instance = Some(target_id.clone());
                super::bamboo_config::release_displaced_follow(config)
                    .map_err(super::bamboo_config::map_mutation_error)?;
                Ok(())
            },
            ConfigUpdateEffects {
                reload_provider: bamboo_config::patch::ReloadMode::Strict,
                reconcile_mcp: bamboo_config::patch::ReloadMode::None,
            },
        )
        .await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "default_provider_instance_id": new_config.default_provider_instance,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{http::StatusCode, test as http_test, App};

    const INSTANCES_URL: &str = "/api/v1/bamboo/settings/provider-instances";
    const CONFIG_URL: &str = "/api/v1/bamboo/config";

    fn create_request(api_key: &str) -> CreateInstanceRequest {
        CreateInstanceRequest {
            provider_type: "openai".to_string(),
            label: None,
            enabled: None,
            config: serde_json::json!({ "api_key": api_key }),
            operation_id: None,
        }
    }

    #[actix_web::test]
    async fn instance_crud_cannot_expose_forge_or_strip_magpie_ownership() {
        let field = super::super::MAGPIE_MANAGEMENT_KEY;
        let mut create = create_request("fixture-key");
        create.config[field] = serde_json::json!({"protocol":"responses"});
        assert!(build_instance_from_create(&create).is_err());
        let mut instance = build_instance_from_create(&create_request("fixture-key")).unwrap();
        let management = serde_json::json!({"protocol":"responses","routing":"reported_native"});
        instance.extra.insert(field.to_owned(), management.clone());
        instance.extra.insert(
            "unrelated_field".to_owned(),
            serde_json::json!({"keep":true}),
        );

        for value in [
            serde_json::Value::Null,
            serde_json::json!({"protocol":"gemini"}),
        ] {
            let patch = UpdateInstanceRequest {
                base: None,
                label: None,
                enabled: None,
                config: Some(serde_json::json!({field:value})),
            };
            assert!(apply_instance_update(&instance, &patch).is_err());
        }
        let patch = UpdateInstanceRequest {
            base: None,
            label: Some("New label".to_owned()),
            enabled: None,
            config: Some(serde_json::json!({"different_ordinary_field": true})),
        };
        let updated = apply_instance_update(&instance, &patch).unwrap();
        assert_eq!(updated.extra[field], management);
        assert_eq!(
            updated.extra["unrelated_field"],
            serde_json::json!({"keep":true})
        );
        assert_eq!(
            updated.extra["different_ordinary_field"],
            serde_json::json!(true)
        );
        let readback = instance_config_to_api(&updated, true);
        assert!(!readback.contains_key(field));
        assert_eq!(
            readback["unrelated_field"],
            serde_json::json!({"keep":true})
        );
    }

    async fn provider_delete_state(home: &std::path::Path) -> web::Data<AppState> {
        let mut state = AppState::new(home.to_path_buf()).await.unwrap();
        state.stop_config_watcher_for_test();
        web::Data::new(state)
    }

    async fn create_delete_fixture(state: &web::Data<AppState>, key: &str) -> String {
        let mut request = create_request(key);
        request.config["base_url"] = serde_json::json!("http://127.0.0.1:1/v1");
        let response = create_provider_instance(state.clone(), web::Json(request))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        serde_json::from_slice::<Value>(&body).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn provider_and_credential_bytes(home: &std::path::Path) -> [Vec<u8>; 2] {
        ["providers.json", "credentials.json"].map(|name| std::fs::read(home.join(name)).unwrap())
    }

    #[actix_web::test]
    async fn provider_create_operation_recovers_the_exact_committed_instance_after_restart() {
        let home = tempfile::tempdir().unwrap();
        let operation_id = Uuid::new_v4();
        let mut request = create_request("synthetic-provider-create-key");
        request.label = Some("Same label".into());
        request.operation_id = Some(operation_id);

        {
            let state = provider_delete_state(home.path()).await;
            let response = create_provider_instance(state, web::Json(request.clone()))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            // The client never receives the response.
            drop(response);
        }

        let state = provider_delete_state(home.path()).await;
        let before_replay = provider_and_credential_bytes(home.path());
        let response = create_provider_instance(state.clone(), web::Json(request.clone()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(before_replay, provider_and_credential_bytes(home.path()));
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let replayed: Value = serde_json::from_slice(&body).unwrap();
        let recovered_id = replayed["id"].as_str().unwrap();
        assert_eq!(replayed["config"]["api_key_configured"], true);
        assert!(!String::from_utf8_lossy(&body).contains("synthetic-provider-create-key"));
        assert_eq!(state.config.read().await.provider_instances.len(), 1);

        let mut changed = request.clone();
        changed.config["api_key"] = serde_json::json!("synthetic-replacement-key");
        let conflict = create_provider_instance(state.clone(), web::Json(changed.clone()))
            .await
            .unwrap_err();
        assert!(matches!(
            conflict,
            AppError::ProviderCreateOperationConflict
        ));
        assert_eq!(before_replay, provider_and_credential_bytes(home.path()));

        let app = http_test::init_service(App::new().app_data(state.clone()).route(
            "/operations/{operation_id}",
            web::get().to(get_provider_create_operation),
        ))
        .await;
        let response = http_test::call_service(
            &app,
            http_test::TestRequest::get()
                .uri(&format!("/operations/{operation_id}"))
                .peer_addr("192.0.2.1:50555".parse().unwrap())
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let lookup = || {
            http_test::TestRequest::get()
                .uri(&format!("/operations/{operation_id}"))
                .peer_addr("127.0.0.1:50555".parse().unwrap())
                .to_request()
        };
        let response = http_test::call_service(&app, lookup()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let recovered = http_test::read_body_json::<Value, _>(response).await;
        assert_eq!(
            recovered,
            serde_json::json!({ "instance_id": recovered_id, "present": true })
        );

        changed.operation_id = Some(Uuid::new_v4());
        let new = create_provider_instance(state.clone(), web::Json(changed))
            .await
            .unwrap();
        assert_eq!(new.status(), StatusCode::CREATED);
        assert_eq!(state.config.read().await.provider_instances.len(), 2);

        delete_provider_instance(state.clone(), web::Path::from(recovered_id.to_owned()))
            .await
            .unwrap();
        let gone = create_provider_instance(state.clone(), web::Json(request))
            .await
            .unwrap_err();
        assert!(matches!(gone, AppError::ProviderCreateOperationGone));
        assert_eq!(state.config.read().await.provider_instances.len(), 1);
        let response = http_test::call_service(&app, lookup()).await;
        let recovered = http_test::read_body_json::<Value, _>(response).await;
        assert_eq!(
            recovered,
            serde_json::json!({ "instance_id": recovered_id, "present": false })
        );
    }

    #[actix_web::test]
    async fn provider_create_operation_keeps_rejections_retryable_and_serializes_duplicates() {
        let home = tempfile::tempdir().unwrap();
        let state = provider_delete_state(home.path()).await;
        let operation_id = Uuid::new_v4();
        let mut request = create_request("****...****");
        request.operation_id = Some(operation_id);
        assert!(matches!(
            create_provider_instance(state.clone(), web::Json(request)).await,
            Err(AppError::BadRequest(_))
        ));
        assert!(state
            .config
            .read()
            .await
            .providers()
            .instance_create_receipts
            .is_empty());

        let mut request = create_request("synthetic-provider-create-key");
        request.operation_id = Some(operation_id);
        let (first, second) = tokio::join!(
            create_provider_instance(state.clone(), web::Json(request.clone())),
            create_provider_instance(state.clone(), web::Json(request)),
        );
        let first = first.unwrap();
        let second = second.unwrap();
        assert!(
            (first.status() == StatusCode::CREATED && second.status() == StatusCode::OK)
                || (first.status() == StatusCode::OK && second.status() == StatusCode::CREATED)
        );
        assert_eq!(
            actix_web::body::to_bytes(first.into_body()).await.unwrap(),
            actix_web::body::to_bytes(second.into_body()).await.unwrap()
        );
        assert_eq!(state.config.read().await.provider_instances.len(), 1);
    }

    #[actix_web::test]
    async fn provider_instance_list_reports_a_locked_credential_key() {
        let home = tempfile::tempdir().unwrap();
        let state = provider_delete_state(home.path()).await;
        let token = "synthetic-provider-token";
        let id = create_delete_fixture(&state, token).await;
        let persisted = provider_and_credential_bytes(home.path());
        let app = http_test::init_service(
            App::new()
                .app_data(state)
                .configure(crate::routes::configure_routes),
        )
        .await;
        let list_request = || {
            http_test::TestRequest::get()
                .uri(INSTANCES_URL)
                .to_request()
        };

        {
            let _locked = bamboo_config::encryption::set_test_encryption_key_error(
                bamboo_config::master_key::MasterKeyError::KeyLocked,
            );
            let response = http_test::call_service(&app, list_request()).await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let body: Value = http_test::read_body_json(response).await;
            assert_eq!(body["error"]["code"], "key_source_locked");
            assert!(!body.to_string().contains(token));
            assert!(provider_and_credential_bytes(home.path()) == persisted);
        }

        let available: Value = http_test::call_and_read_body_json(&app, list_request()).await;
        assert!(available["instances"]
            .as_array()
            .unwrap()
            .iter()
            .any(
                |instance| instance["id"] == id && instance["config"]["api_key_configured"] == true
            ));
    }

    #[actix_web::test]
    async fn litellm_experiment_reports_default_off_and_persists_per_instance_opt_in() {
        let home = tempfile::tempdir().unwrap();
        let state = provider_delete_state(home.path()).await;
        let app = http_test::init_service(
            App::new()
                .app_data(state)
                .configure(crate::routes::configure_routes),
        )
        .await;
        let create_request = |kind: &str, key: &str| {
            http_test::TestRequest::post()
                .uri(INSTANCES_URL)
                .set_json(serde_json::json!({
                    "type": kind,
                    "config": { "api_key": key, "base_url": "http://127.0.0.1:1/v1" }
                }))
                .to_request()
        };
        let created: Value =
            http_test::call_and_read_body_json(&app, create_request("anthropic", "fixture-key"))
                .await;
        let other: Value =
            http_test::call_and_read_body_json(&app, create_request("openai", "other-fixture-key"))
                .await;
        let gemini: Value = http_test::call_and_read_body_json(
            &app,
            create_request("gemini", "gemini-fixture-key"),
        )
        .await;
        let id = created["id"].as_str().unwrap().to_owned();
        let other_id = other["id"].as_str().unwrap().to_owned();
        let gemini_id = gemini["id"].as_str().unwrap().to_owned();

        let list_request = || {
            http_test::TestRequest::get()
                .uri(INSTANCES_URL)
                .to_request()
        };
        let before: Value = http_test::call_and_read_body_json(&app, list_request()).await;
        let instances = before["instances"].as_array().unwrap();
        let instance = instances.iter().find(|entry| entry["id"] == id).unwrap();
        assert_eq!(instance["experiments"]["litellm_wire_types"], false);
        assert!(instance["config"].get("litellm_wire_types").is_none());

        let updated: Value = http_test::call_and_read_body_json(
            &app,
            http_test::TestRequest::put()
                .uri(&format!("{INSTANCES_URL}/{id}"))
                .set_json(serde_json::json!({ "config": { "litellm_wire_types": true } }))
                .to_request(),
        )
        .await;
        assert_eq!(updated["experiments"]["litellm_wire_types"], true);

        let after: Value = http_test::call_and_read_body_json(&app, list_request()).await;
        let instances = after["instances"].as_array().unwrap();
        for (expected_id, enabled) in [(&id, true), (&other_id, false), (&gemini_id, false)] {
            let instance = instances
                .iter()
                .find(|entry| entry["id"].as_str() == Some(expected_id))
                .unwrap();
            assert_eq!(instance["experiments"]["litellm_wire_types"], enabled);
        }

        let stored: Value =
            serde_json::from_slice(&std::fs::read(home.path().join("providers.json")).unwrap())
                .unwrap();
        let instances = &stored["provider_instances"];
        assert_eq!(instances[&id]["litellm_wire_types"], true);
        assert!(instances[&other_id].get("litellm_wire_types").is_none());
    }

    #[actix_web::test]
    async fn retired_copilot_routes_and_provider_creation_are_unavailable() {
        let home = tempfile::tempdir().unwrap();
        let state = provider_delete_state(home.path()).await;
        let app = http_test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let before = provider_and_credential_bytes(home.path());
        for provider_type in ["copilot", "bodhi"] {
            let response = http_test::call_service(
                &app,
                http_test::TestRequest::post()
                    .uri(INSTANCES_URL)
                    .set_json(serde_json::json!({
                        "type": provider_type, "config": {"api_key": "fixture-key"}
                    }))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        let response = http_test::call_service(
            &app,
            http_test::TestRequest::post()
                .uri("/api/v1/bamboo/copilot/auth/start")
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(provider_and_credential_bytes(home.path()), before);
    }

    #[actix_web::test]
    async fn retired_copilot_default_allows_repairing_a_surviving_provider() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({
                "default_provider_instance": "openai",
                "provider_instances": {
                    "openai": {"provider_type": "copilot", "model": "shared-model"},
                    "relay": {"provider_type": "openai", "enabled": false, "model": "shared-model"}
                }
            })
            .to_string(),
        )
        .unwrap();
        let state = provider_delete_state(home.path()).await;
        let app = http_test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;

        let edited = http_test::call_service(
            &app,
            http_test::TestRequest::put()
                .uri(&format!("{INSTANCES_URL}/relay"))
                .set_json(serde_json::json!({
                    "enabled": true,
                    "config": {"api_key": "replacement-fixture-key", "base_url": "http://127.0.0.1:1/v1"}
                }))
                .to_request(),
        )
        .await;
        assert_eq!(edited.status(), StatusCode::OK);
        let relabeled = http_test::call_service(
            &app,
            http_test::TestRequest::put()
                .uri(&format!("{INSTANCES_URL}/relay"))
                .set_json(serde_json::json!({"label": "Repaired relay"}))
                .to_request(),
        )
        .await;
        assert_eq!(relabeled.status(), StatusCode::OK);
        assert!(state.provider_registry.get("relay").is_some());
        assert!(state.provider_registry.get_default().is_none());

        let list: Value = http_test::call_and_read_body_json(
            &app,
            http_test::TestRequest::get()
                .uri(INSTANCES_URL)
                .to_request(),
        )
        .await;
        assert_eq!(
            list["retired_provider_aliases"],
            serde_json::json!(["openai"])
        );
        assert_eq!(list["instances"][0]["label"], "Repaired relay");
        assert!(list.get("default_provider_instance_id").is_none());
        let reloaded = state.reload_config_and_runtime().await.unwrap();
        assert!(reloaded.has_retired_provider_default());
        assert!(state.provider_registry.get("relay").is_some());
        assert!(state.provider_registry.get_default().is_none());
        let selected = http_test::call_service(
            &app,
            http_test::TestRequest::post()
                .uri(&format!("{INSTANCES_URL}/default"))
                .set_json(serde_json::json!({"default_provider_instance_id": "relay"}))
                .to_request(),
        )
        .await;
        assert_eq!(selected.status(), StatusCode::OK);
        assert_eq!(state.provider_registry.default_provider_name(), "relay");
    }

    #[actix_web::test]
    async fn delete_provider_instance_rejects_default_model_references() {
        let home = tempfile::tempdir().unwrap();
        let state = provider_delete_state(home.path()).await;
        let app = http_test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let target_id = create_delete_fixture(&state, "synthetic-delete-target-key").await;
        let survivor_id = create_delete_fixture(&state, "synthetic-delete-survivor-key").await;
        let defaults = serde_json::json!({
            "chat": {"provider": target_id, "model": "chat-fixture"},
            "fast": {"provider": target_id, "model": "fast-fixture"},
            "task_summary": {"provider": target_id, "model": "summary-fixture"},
            "vision": {"provider": target_id, "model": "vision-fixture"},
            "memory_background": {"provider": target_id, "model": "memory-fixture"},
            "planning": {"provider": target_id, "model": "planning-fixture"},
            "search": {"provider": target_id, "model": "search-fixture"},
            "code_review": {"provider": target_id, "model": "code-review-fixture"},
            "work_review": {"provider": target_id, "model": "review-fixture"},
            "sub_agent": {"provider": target_id, "model": "sub-agent-fixture"},
            "subagent_models": {
                "ops/~review": {"provider": target_id, "model": "worker-fixture"},
                "other": {"provider": survivor_id, "model": "other-fixture"},
            }
        });
        let saved = http_test::call_service(
            &app,
            http_test::TestRequest::post()
                .uri(CONFIG_URL)
                .set_json(serde_json::json!({"defaults": defaults}))
                .to_request(),
        )
        .await;
        assert_eq!(saved.status(), StatusCode::OK);

        let before = provider_and_credential_bytes(home.path());
        let provider = state.provider.read().await.clone();
        let event_sequence = state.account_sink.latest_seq();
        let response = http_test::call_service(
            &app,
            http_test::TestRequest::delete()
                .uri(&format!("{INSTANCES_URL}/{target_id}"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = http_test::read_body_json(response).await;
        assert_eq!(
            body,
            serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "provider_instance_in_use",
                    "message": "Provider instance is still referenced by model defaults"
                },
                "reference_paths": [
                    "/defaults/chat",
                    "/defaults/code_review",
                    "/defaults/fast",
                    "/defaults/memory_background",
                    "/defaults/planning",
                    "/defaults/search",
                    "/defaults/sub_agent",
                    "/defaults/subagent_models/ops~1~0review",
                    "/defaults/task_summary",
                    "/defaults/vision",
                    "/defaults/work_review"
                ]
            })
        );
        assert!(provider_and_credential_bytes(home.path()) == before);
        assert_eq!(state.provider_registry.default_provider_name(), target_id);
        assert!(std::sync::Arc::ptr_eq(
            &provider,
            &*state.provider.read().await
        ));
        assert_eq!(state.account_sink.latest_seq(), event_sequence);
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn delete_provider_instance_observes_an_external_defaults_commit() {
        let home = tempfile::tempdir().unwrap();
        let state = provider_delete_state(home.path()).await;
        let target_id = create_delete_fixture(&state, "synthetic-stale-target-key").await;
        let survivor_id = create_delete_fixture(&state, "synthetic-stale-survivor-key").await;
        assert!(state.config.read().await.defaults.is_none());

        let external = bamboo_config::ConfigFacade::open(home.path()).unwrap();
        let revision = external.registry().providers.snapshot().revision;
        let mut candidate = external.effective_config();
        candidate.defaults = Some(
            serde_json::from_value(serde_json::json!({
                "chat": {"provider": survivor_id, "model": "chat-fixture"},
                "fast": {"provider": target_id, "model": "fast-fixture"},
            }))
            .unwrap(),
        );
        let revision_after = bamboo_config::persist_provider_credential_transaction_at_revision(
            home.path(),
            &mut candidate,
            &Default::default(),
            &Default::default(),
            revision,
        )
        .unwrap();
        assert_eq!(revision_after, revision + 1);
        assert!(state.config.read().await.defaults.is_none());

        let app = http_test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let before = provider_and_credential_bytes(home.path());
        let response = http_test::call_service(
            &app,
            http_test::TestRequest::delete()
                .uri(&format!("{INSTANCES_URL}/{target_id}"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = http_test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "provider_instance_in_use");
        assert_eq!(
            body["reference_paths"],
            serde_json::json!(["/defaults/fast"])
        );
        assert!(provider_and_credential_bytes(home.path()) == before);
        assert_eq!(state.provider_registry.default_provider_name(), target_id);

        let mut interleaving = bamboo_config::ConfigFacade::open(home.path())
            .unwrap()
            .effective_config();
        interleaving.defaults.as_mut().unwrap().fast = None;
        let mut unreferenced_revision =
            bamboo_config::persist_provider_credential_transaction_at_revision(
                home.path(),
                &mut interleaving,
                &Default::default(),
                &Default::default(),
                revision_after,
            )
            .unwrap();
        let unreferenced_bytes = provider_and_credential_bytes(home.path());
        let provider_path = home.path().join("providers.json");
        for via_api in [false, true] {
            let mut winner_bytes = None;
            let error = state
                .delete_provider_instance_with_credentials(target_id.clone(), |config, id| {
                    assert!(config.defaults.as_ref().unwrap().fast.is_none());
                    let assignment = bamboo_domain::ProviderModelRef::new(id, "fast-fixture");
                    if via_api {
                        interleaving.defaults.as_mut().unwrap().fast = Some(assignment);
                        assert_eq!(
                            bamboo_config::persist_provider_credential_transaction_at_revision(
                                home.path(),
                                &mut interleaving,
                                &Default::default(),
                                &Default::default(),
                                unreferenced_revision,
                            )
                            .unwrap(),
                            unreferenced_revision + 1
                        );
                    } else {
                        let mut edit: Value =
                            serde_json::from_slice(&unreferenced_bytes[0]).unwrap();
                        edit["defaults"]["fast"] = serde_json::to_value(assignment).unwrap();
                        std::fs::write(&provider_path, serde_json::to_vec(&edit).unwrap()).unwrap();
                    }
                    winner_bytes = Some(provider_and_credential_bytes(home.path()));
                    config.provider_instances.remove(id);
                    config.default_provider_instance = Some(survivor_id.clone());
                    Ok(())
                })
                .await
                .expect_err("a winner after the deletion check must conflict");
            assert!(matches!(
                error,
                AppError::ConfigConflict { expected, actual }
                    if expected == unreferenced_revision
                        && actual == unreferenced_revision + 1
            ));
            assert!(provider_and_credential_bytes(home.path()) == winner_bytes.unwrap());
            if !via_api {
                std::fs::write(&provider_path, &unreferenced_bytes[0]).unwrap();
                // Restoring the original bytes is another observed edit.
                let restored = bamboo_config::read_provider_edit_base(home.path())
                    .unwrap()
                    .0;
                assert_eq!(restored, unreferenced_revision + 2);
                unreferenced_revision = restored;
            }
        }
        assert_eq!(state.provider_registry.default_provider_name(), target_id);
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn delete_provider_instance_reassigns_or_clears_the_default() {
        let home = tempfile::tempdir().unwrap();
        let state = provider_delete_state(home.path()).await;
        let first = create_delete_fixture(&state, "synthetic-delete-first-key").await;
        let second = create_delete_fixture(&state, "synthetic-delete-second-key").await;
        let spare = create_delete_fixture(&state, "synthetic-delete-spare-key").await;
        let refs = {
            let config = state.config.read().await;
            [&spare, &first, &second].map(|id| {
                config.provider_instances[id]
                    .credential_ref
                    .clone()
                    .unwrap()
            })
        };
        let app = http_test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        for (id, next_default, credential_ref) in [
            (&spare, Some(&first), &refs[0]),
            (&first, Some(&second), &refs[1]),
            (&second, None, &refs[2]),
        ] {
            let response = http_test::call_service(
                &app,
                http_test::TestRequest::delete()
                    .uri(&format!("{INSTANCES_URL}/{id}"))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body: Value = http_test::read_body_json(response).await;
            assert_eq!(
                body,
                serde_json::json!({"success": true, "deleted": id, "default_provider_instance_id": next_default})
            );
            let listed: Value = http_test::call_and_read_body_json(
                &app,
                http_test::TestRequest::get()
                    .uri(INSTANCES_URL)
                    .to_request(),
            )
            .await;
            assert_eq!(
                listed["default_provider_instance_id"].as_str(),
                next_default.map(String::as_str)
            );
            assert!(listed["instances"]
                .as_array()
                .unwrap()
                .iter()
                .all(|entry| entry["id"].as_str() != Some(id.as_str())));
            assert!(state.provider_registry.get(id).is_none());
            assert!(
                !state
                    .credential_store
                    .status(credential_ref)
                    .unwrap()
                    .configured
            );
            let durable = bamboo_config::ConfigFacade::open(home.path())
                .unwrap()
                .effective_config();
            assert!(!durable.provider_instances.contains_key(id));
            assert_eq!(durable.default_provider_instance.as_ref(), next_default);
        }
        state.shutdown().await;
    }

    #[test]
    fn admission_rejects_malformed_lists_and_removal_of_assigned_models() {
        for value in [
            serde_json::json!(null),
            serde_json::json!("all"),
            serde_json::json!([42]),
            serde_json::json!([""]),
        ] {
            let mut request = create_request("sk-real");
            request.config["runtime_models"] = value;
            assert!(build_instance_from_create(&request).is_err());
        }
        let mut request = create_request("sk-real");
        request.config["model"] = serde_json::json!("chat");
        request.config["runtime_models"] = serde_json::json!(["chat", "custom/id"]);
        let instance = build_instance_from_create(&request).unwrap();
        let update = UpdateInstanceRequest {
            base: None,
            label: None,
            enabled: None,
            config: Some(serde_json::json!({"runtime_models":["custom/id"]})),
        };
        assert!(apply_instance_update(&instance, &update).is_err());
        let update = UpdateInstanceRequest {
            base: None,
            config: Some(serde_json::json!({"model":null,"runtime_models":[]})),
            ..update
        };
        let empty = apply_instance_update(&instance, &update).unwrap();
        assert_eq!(
            instance_config_to_api(&empty, true)["runtime_models"],
            serde_json::json!([])
        );
    }

    #[test]
    fn credential_changes_are_write_only_and_bound_to_the_origin() {
        let mut request = create_request("");
        request.config = serde_json::json!({
            "base_url": "https://example.test/v1",
            "credential_change": {"action":"replace", "value":"mock-key"},
        });
        let current = build_instance_from_create(&request).unwrap();
        let view = instance_config_to_api(&current, true);
        assert_eq!(view["api_key_configured"], true);
        assert!(!view.contains_key("api_key") && !view.contains_key("credential_change"));
        let update = |patch| {
            apply_instance_update(
                &current,
                &UpdateInstanceRequest {
                    base: None,
                    label: None,
                    enabled: Some(false),
                    config: Some(patch),
                },
            )
        };
        let keep = update(serde_json::json!({"base_url":"https://example.test/v2","credential_change":{"action":"keep"}})).unwrap();
        assert_eq!(keep.api_key, "mock-key");
        assert!(update(serde_json::json!({"base_url":"https://other.test/v2"})).is_err());
        assert!(
            update(serde_json::json!({"credential_change":{"action":"keep","value":null}}))
                .is_err()
        );
        assert!(update(
            serde_json::json!({"api_key":"mixed","credential_change":{"action":"clear"}})
        )
        .is_err());
        assert!(
            update(serde_json::json!({"credential_change":{"action":"clear"}}))
                .unwrap()
                .api_key
                .is_empty()
        );
        let replacement = update(serde_json::json!({"base_url":"https://other.test/v2","credential_change":{"action":"replace","value":"new-key"}})).unwrap();
        assert_eq!(replacement.api_key, "new-key");
    }

    #[test]
    fn create_rejects_masked_placeholder_api_key() {
        let err = build_instance_from_create(&create_request("****...****"))
            .expect_err("placeholder api_key must be rejected on create");
        assert!(matches!(err, AppError::BadRequest(_)));
    }

    #[test]
    fn create_accepts_real_api_key_even_with_placeholder_residue() {
        // A paste that didn't fully clear the prefilled placeholder is a real
        // (if garbled) key — it must be stored as given, not silently dropped.
        let instance = build_instance_from_create(&create_request("****...****sk-new"))
            .expect("mixed value is not a placeholder");
        assert_eq!(instance.api_key, "****...****sk-new");
    }

    #[test]
    fn openai_instance_accepts_explicit_prompt_cache_switch() {
        let mut request = create_request("sk-real");
        request.config["explicit_prompt_cache"] = Value::Bool(false);

        let instance = build_instance_from_create(&request).expect("valid OpenAI switch");
        assert_eq!(
            instance
                .extra
                .get(bamboo_config::OPENAI_EXPLICIT_PROMPT_CACHE_CONFIG_KEY),
            Some(&Value::Bool(false))
        );
        assert_eq!(
            instance_config_to_api(&instance, true)
                .get(bamboo_config::OPENAI_EXPLICIT_PROMPT_CACHE_CONFIG_KEY),
            Some(&Value::Bool(false))
        );
    }

    #[test]
    fn explicit_prompt_cache_switch_rejects_wrong_type_or_provider() {
        let mut wrong_type = create_request("sk-real");
        wrong_type.config["explicit_prompt_cache"] = Value::String("false".to_string());
        assert!(matches!(
            build_instance_from_create(&wrong_type),
            Err(AppError::BadRequest(_))
        ));

        let mut wrong_provider = create_request("sk-real");
        wrong_provider.provider_type = "anthropic".to_string();
        wrong_provider.config["explicit_prompt_cache"] = Value::Bool(false);
        assert!(matches!(
            build_instance_from_create(&wrong_provider),
            Err(AppError::BadRequest(_))
        ));
    }

    #[test]
    fn create_and_update_ignore_client_owned_credential_metadata() {
        let mut request = create_request("sk-real");
        request.config["api_key_encrypted"] = Value::String("client-cipher".to_string());
        request.config["credential_ref"] = Value::String("attacker.chosen.ref".to_string());
        let instance = build_instance_from_create(&request).unwrap();
        assert!(instance.api_key_encrypted.is_none());
        assert!(instance.credential_ref.is_none());

        let updated = apply_instance_update(
            &instance,
            &UpdateInstanceRequest {
                base: None,
                label: None,
                enabled: None,
                config: Some(serde_json::json!({
                    "api_key_encrypted": "replacement-cipher",
                    "credential_ref": "attacker.replacement.ref",
                    "model": "gpt-safe"
                })),
            },
        )
        .unwrap();
        assert!(updated.api_key_encrypted.is_none());
        assert!(updated.credential_ref.is_none());
        assert_eq!(updated.model.as_deref(), Some("gpt-safe"));
    }

    #[test]
    fn arbitrary_extra_cannot_write_or_echo_credential_material() {
        let mut request = create_request("sk-real");
        request.config["private_key"] = Value::String("private-extra-literal".to_string());
        request.config["nested"] = serde_json::json!({
            "client_secret": "client-extra-literal"
        });
        let error = build_instance_from_create(&request)
            .expect_err("credential-shaped extra must be rejected");
        assert!(matches!(error, AppError::BadRequest(_)));

        for field in [
            "secrets",
            "tokens",
            "client_tokens",
            "service_tokens",
            "provider_tokens",
            "passwords",
            "api_keys",
        ] {
            let mut plural = create_request("sk-real");
            plural.config[field] = serde_json::json!({
                "primary": format!("plural-{field}-literal")
            });
            let error = build_instance_from_create(&plural)
                .expect_err("plural credential container must be rejected");
            assert!(matches!(error, AppError::BadRequest(_)), "field: {field}");
        }

        let mut recovered = build_instance_from_create(&create_request("sk-real")).unwrap();
        recovered.extra.insert(
            "private_key".to_string(),
            Value::String("recovered-private-literal".to_string()),
        );
        recovered.extra.insert(
            "oauth".to_string(),
            serde_json::json!({
                "client_id": "public-client-id",
                "value": "recovered-oauth-literal"
            }),
        );
        recovered.extra.insert(
            "secrets".to_string(),
            serde_json::json!({"primary": "recovered-plural-literal"}),
        );
        recovered.extra.insert(
            "api_keys".to_string(),
            serde_json::json!({"primary": "recovered-api-keys-literal"}),
        );
        recovered.extra.insert(
            "client_tokens".to_string(),
            serde_json::json!(["recovered-client-token-literal"]),
        );
        let response = Value::Object(instance_config_to_api(&recovered, true));
        let serialized = serde_json::to_string(&response).unwrap();
        assert!(!serialized.contains("recovered-private-literal"));
        assert!(!serialized.contains("recovered-oauth-literal"));
        assert!(!serialized.contains("recovered-plural-literal"));
        assert!(!serialized.contains("recovered-api-keys-literal"));
        assert!(!serialized.contains("recovered-client-token-literal"));
        assert_eq!(response["oauth"]["client_id"], "public-client-id");
    }

    #[test]
    fn api_reports_ref_backed_instance_only_after_credential_validation() {
        let mut instance = build_instance_from_create(&create_request("sk-real")).unwrap();
        instance.api_key.clear();
        instance.credential_ref =
            Some(bamboo_config::credential_ref("provider_instance", "work", "api_key").unwrap());
        let api = instance_config_to_api(&instance, true);
        assert_eq!(api["api_key_configured"], true);
        assert!(!api.contains_key("api_key"));
        assert!(!api.contains_key("credential_ref"));
        assert!(!api.contains_key("api_key_encrypted"));

        let unavailable = instance_config_to_api(&instance, false);
        assert!(!unavailable.contains_key("api_key"));
        assert!(!unavailable.contains_key("credential_ref"));
    }

    #[test]
    fn api_reports_environment_binding_as_configured_only_when_runtime_key_is_available() {
        let mut instance: ProviderInstanceConfig = serde_json::from_value(serde_json::json!({
            "provider_type": "openai",
            "enabled": true,
            "api_key_from_env": true
        }))
        .unwrap();
        instance.api_key.clear();

        let api = instance_config_to_api(&instance, false);
        assert!(!api.contains_key("api_key"));
        assert_eq!(api["api_key_from_env"], true);
        validate_instance_config(&instance).expect("env marker satisfies runtime credential shape");

        instance.api_key = "sk-runtime-env".to_string();
        let api = instance_config_to_api(&instance, true);
        assert_eq!(api["api_key_configured"], true);
        assert!(!api.contains_key("api_key"));
    }

    #[test]
    fn api_scrubs_sensitive_request_override_literals() {
        let instance: ProviderInstanceConfig = serde_json::from_value(serde_json::json!({
            "provider_type": "openai",
            "enabled": true,
            "request_overrides": {
                "common": {
                    "headers": {
                        "Authorization": "Bearer response-secret",
                        "X-Access-Key": "access-key-response-secret",
                        "X-Private-Key": "private-key-response-secret",
                        "X-Device-Key": "device-key-response-secret",
                        "X-Client-Tokens": "client-tokens-response-secret",
                        "X-Api-Key": {"type": "env_ref", "name": "SAFE_API_KEY"}
                    },
                    "body_patch": [
                        {"path": "/api_key", "value": "body-response-secret"},
                        {"path": "/credential", "value": "credential-response-secret"},
                        {"path": "/secrets/primary", "value": "plural-response-secret"},
                        {"path": "/client_tokens/0", "value": "client-token-body-secret"},
                        {"path": "/api_key", "value": {"type": "env_ref", "name": "SAFE_API_KEY"}}
                    ]
                }
            }
        }))
        .unwrap();

        let api = Value::Object(instance_config_to_api(&instance, false));
        let serialized = serde_json::to_string(&api).unwrap();
        assert!(!serialized.contains("response-secret"));
        assert!(!serialized.contains("access-key-response-secret"));
        assert!(!serialized.contains("private-key-response-secret"));
        assert!(!serialized.contains("device-key-response-secret"));
        assert!(!serialized.contains("client-tokens-response-secret"));
        assert!(!serialized.contains("body-response-secret"));
        assert!(!serialized.contains("credential-response-secret"));
        assert!(!serialized.contains("plural-response-secret"));
        assert!(!serialized.contains("client-token-body-secret"));
        assert_eq!(
            api["request_overrides"]["common"]["headers"]["X-Api-Key"]["type"],
            "env_ref"
        );
        assert_eq!(
            api["request_overrides"]["common"]["body_patch"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn create_rejects_literal_request_override_credentials() {
        let mut literal = create_request("sk-real");
        literal.config["request_overrides"] = serde_json::json!({
            "common": {
                "headers": {
                    "X-Private-Key": "literal-private-key",
                    "X-Client-Tokens": "literal-client-tokens"
                },
                "body_patch": [
                    {"path": "/secrets/primary", "value": "literal-body-key"},
                    {"path": "/client_tokens/0", "value": "literal-client-token-body"}
                ]
            }
        });
        assert!(matches!(
            build_instance_from_create(&literal),
            Err(AppError::BadRequest(_))
        ));

        let mut runtime = create_request("sk-real");
        runtime.config["request_overrides"] = serde_json::json!({
            "common": {
                "headers": {
                    "X-Access-Key": {"type": "env_ref", "name": "UPSTREAM_ACCESS_KEY"}
                }
            }
        });
        build_instance_from_create(&runtime).expect("runtime credential reference is secret-free");
    }

    #[actix_web::test]
    async fn credential_shaped_writes_stay_rejected_after_real_restart_and_read() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("initial app state"),
        );
        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(state.clone())
                .route("/instances", web::post().to(create_provider_instance))
                .route("/instances", web::get().to(list_provider_instances)),
        )
        .await;

        let attempts = [
            serde_json::json!({
                "type": "openai",
                "config": {
                    "api_key": "valid-provider-key",
                    "secrets": {"value": "restart-extra-secret"}
                }
            }),
            serde_json::json!({
                "type": "openai",
                "config": {
                    "api_key": "valid-provider-key",
                    "client_tokens": ["restart-client-token-secret"]
                }
            }),
            serde_json::json!({
                "type": "openai",
                "config": {
                    "api_key": "valid-provider-key",
                    "request_overrides": {"common": {
                        "headers": {"X-Private-Key": "restart-header-secret"}
                    }}
                }
            }),
            serde_json::json!({
                "type": "openai",
                "config": {
                    "api_key": "valid-provider-key",
                    "request_overrides": {"common": {
                        "headers": {"X-Client-Tokens": "restart-client-header-secret"}
                    }}
                }
            }),
            serde_json::json!({
                "type": "openai",
                "config": {
                    "api_key": "valid-provider-key",
                    "request_overrides": {"common": {
                        "body_patch": [{
                            "path": "/secrets/primary",
                            "value": "restart-body-secret"
                        }]
                    }}
                }
            }),
            serde_json::json!({
                "type": "openai",
                "config": {
                    "api_key": "valid-provider-key",
                    "request_overrides": {"common": {
                        "body_patch": [{
                            "path": "/client_tokens/0",
                            "value": "restart-client-body-secret"
                        }]
                    }}
                }
            }),
        ];
        for payload in attempts {
            let response = actix_web::test::call_service(
                &app,
                actix_web::test::TestRequest::post()
                    .uri("/instances")
                    .set_json(payload)
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), actix_web::http::StatusCode::BAD_REQUEST);
        }
        drop(app);
        drop(state);

        for name in ["config.json", "providers.json", "credentials.json"] {
            let path = temp_dir.path().join(name);
            if let Ok(contents) = std::fs::read_to_string(path) {
                for forbidden in [
                    "restart-extra-secret",
                    "restart-client-token-secret",
                    "restart-header-secret",
                    "restart-client-header-secret",
                    "restart-body-secret",
                    "restart-client-body-secret",
                    "valid-provider-key",
                ] {
                    assert!(
                        !contents.contains(forbidden),
                        "{name} retained rejected credential material"
                    );
                }
            }
        }

        let restarted = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("restarted app state"),
        );
        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(restarted)
                .route("/instances", web::get().to(list_provider_instances)),
        )
        .await;
        let response = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::get()
                .uri("/instances")
                .to_request(),
        )
        .await;
        assert!(response.status().is_success());
        let body = String::from_utf8(actix_web::test::read_body(response).await.to_vec())
            .expect("UTF-8 response");
        for forbidden in [
            "restart-extra-secret",
            "restart-client-token-secret",
            "restart-header-secret",
            "restart-client-header-secret",
            "restart-body-secret",
            "restart-client-body-secret",
            "valid-provider-key",
        ] {
            assert!(
                !body.contains(forbidden),
                "restart response leaked {forbidden}"
            );
        }
        let body: Value = serde_json::from_str(&body).expect("valid response JSON");
        assert_eq!(body["instances"], serde_json::json!([]));
    }

    #[actix_web::test]
    async fn credential_recovery_failures_are_unconfigured_across_canonical_provider_apis() {
        let _openai_env =
            bamboo_config::test_support::override_runtime_env_var("BAMBOO_OPENAI_API_KEY", None);
        let encryption_key = bamboo_config::encryption::set_test_encryption_key([0x7c; 32]);
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let configured_ref =
            bamboo_config::credential_ref("provider_instance", "corrupt", "api_key").unwrap();
        let missing_ref =
            bamboo_config::credential_ref("provider_instance", "missing", "api_key").unwrap();
        bamboo_config::CredentialStore::open(temp_dir.path())
            .replace(
                configured_ref.clone(),
                "sk-encrypted-with-old-machine-key",
                bamboo_config::CredentialSource::Migrated,
                0,
            )
            .unwrap();

        let facade = bamboo_config::ConfigFacade::open_or_migrate(temp_dir.path()).unwrap();
        let snapshot = facade.registry().providers.snapshot();
        let mut providers = snapshot.data.as_ref().clone();
        for (id, reference) in [
            ("corrupt", configured_ref.clone()),
            ("missing", missing_ref.clone()),
        ] {
            providers.provider_instances.insert(
                id.to_string(),
                serde_json::from_value(serde_json::json!({
                    "provider_type": "openai",
                    "enabled": true,
                    "model": format!("gpt-{id}"),
                    "credential_ref": reference.as_str()
                }))
                .unwrap(),
            );
        }
        providers.default_provider_instance = Some("corrupt".to_string());
        facade
            .registry()
            .providers
            .commit(snapshot.revision, providers)
            .unwrap();
        drop(facade);
        drop(encryption_key);

        let _wrong_key = bamboo_config::encryption::set_test_encryption_key([0x7d; 32]);
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("credential recovery failure must leave settings available"),
        );
        for instance in state.config.read().await.provider_instances.values() {
            assert!(instance.api_key.is_empty());
        }

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(state)
                .route(
                    "/provider-settings",
                    web::get().to(
                        crate::handlers::settings::bamboo_config::get_provider_settings_section,
                    ),
                )
                .route("/instances", web::get().to(list_provider_instances)),
        )
        .await;

        let canonical = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::get()
                .uri("/provider-settings")
                .to_request(),
        )
        .await;
        assert!(canonical.status().is_success());
        let canonical: Value = actix_web::test::read_body_json(canonical).await;
        for id in ["corrupt", "missing"] {
            assert_eq!(
                canonical["data"]["credential_status"]["provider_instances"][id]["configured"],
                false
            );
            assert!(
                canonical["data"]["credential_status"]["provider_instances"][id]["source"]
                    .is_null()
            );
        }

        let instances = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::get()
                .uri("/instances")
                .to_request(),
        )
        .await;
        assert!(instances.status().is_success());
        let instances: Value = actix_web::test::read_body_json(instances).await;
        for instance in instances["instances"].as_array().unwrap() {
            assert!(instance["config"].get("api_key").is_none());
            assert!(instance["config"].get("credential_ref").is_none());
        }
    }

    #[test]
    fn api_key_intent_clears_environment_ownership_but_mask_retains_it() {
        let mut instance: ProviderInstanceConfig = serde_json::from_value(serde_json::json!({
            "provider_type": "openai",
            "enabled": true,
            "api_key_from_env": true
        }))
        .unwrap();
        instance.api_key = "sk-from-runtime-env".to_string();

        let masked = apply_instance_update(
            &instance,
            &UpdateInstanceRequest {
                base: None,
                label: Some("Renamed".to_string()),
                enabled: None,
                config: Some(serde_json::json!({"api_key": "****...****"})),
            },
        )
        .unwrap();
        assert!(bamboo_config::provider_instance_api_key_from_env(&masked));
        assert_eq!(masked.api_key, "sk-from-runtime-env");

        let replaced = apply_instance_update(
            &instance,
            &UpdateInstanceRequest {
                base: None,
                label: None,
                enabled: None,
                config: Some(serde_json::json!({"api_key": "sk-user-owned"})),
            },
        )
        .unwrap();
        assert!(!bamboo_config::provider_instance_api_key_from_env(
            &replaced
        ));
        assert_eq!(replaced.api_key, "sk-user-owned");

        let cleared = apply_instance_update(
            &instance,
            &UpdateInstanceRequest {
                base: None,
                label: None,
                enabled: Some(false),
                config: Some(serde_json::json!({"api_key": null})),
            },
        )
        .unwrap();
        assert!(!bamboo_config::provider_instance_api_key_from_env(&cleared));
        assert!(cleared.api_key.is_empty());
    }

    #[test]
    fn create_does_not_accept_client_owned_environment_marker() {
        let request = CreateInstanceRequest {
            provider_type: "openai".to_string(),
            label: None,
            enabled: None,
            config: serde_json::json!({
                "api_key": "sk-user-owned",
                "api_key_from_env": true
            }),
            operation_id: None,
        };
        let instance = build_instance_from_create(&request).unwrap();
        assert!(!bamboo_config::provider_instance_api_key_from_env(
            &instance
        ));
    }

    #[test]
    fn default_target_requires_real_enabled_instance_or_real_legacy_alias() {
        let mut config = bamboo_config::Config::default();
        *config.providers_mut() = bamboo_config::ProviderConfigs::default();
        assert!(matches!(
            validate_default_target(&config, "openai"),
            Err(AppError::BadRequest(_))
        ));

        config.providers_mut().openai = Some(Default::default());
        validate_default_target(&config, "openai").expect("real hybrid alias remains compatible");

        let mut disabled: ProviderInstanceConfig = serde_json::from_value(serde_json::json!({
            "provider_type": "openai",
            "enabled": false
        }))
        .unwrap();
        disabled.api_key = "sk-disabled".to_string();
        config
            .provider_instances
            .insert("disabled".to_string(), disabled);
        assert!(matches!(
            validate_default_target(&config, "disabled"),
            Err(AppError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn set_default_ignores_live_core_drift_and_commits_only_providers() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let mut state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        state.stop_config_watcher_for_test();
        let app_state = web::Data::new(state);

        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-default-primary-secret")),
        )
        .await
        .expect("primary provider should be created");
        let primary_id = app_state
            .config
            .read()
            .await
            .provider_instances
            .keys()
            .next()
            .cloned()
            .expect("primary provider exists");
        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-default-secondary-secret")),
        )
        .await
        .expect("secondary provider should be created");
        let secondary_id = app_state
            .config
            .read()
            .await
            .provider_instances
            .keys()
            .find(|id| **id != primary_id)
            .cloned()
            .expect("secondary provider exists");
        let credential_refs = {
            let config = app_state.config.read().await;
            [primary_id.clone(), secondary_id.clone()]
                .into_iter()
                .map(|id| {
                    (
                        id.clone(),
                        config.provider_instances[&id]
                            .credential_ref
                            .clone()
                            .expect("provider credential reference"),
                    )
                })
                .collect::<std::collections::BTreeMap<_, _>>()
        };

        let facade = app_state
            .config_facade
            .as_ref()
            .expect("modular config facade");
        let provider_revision = facade.registry().providers.snapshot().revision;
        let core_revision = facade.registry().core.snapshot().revision;
        let core_path = temp_dir.path().join("core.json");
        let core_before = std::fs::read(&core_path).expect("core section exists");

        // Deterministically reproduce Docker's BAMBOO_BIND overlay without
        // mutating process-global environment shared by parallel tests.
        app_state.config.write().await.server.bind = "0.0.0.0".to_string();
        let event_baseline = app_state.account_sink.latest_seq();

        let response = set_default_provider_instance(
            app_state.clone(),
            web::Json(SetDefaultInstanceRequest {
                default_provider_instance_id: secondary_id.clone(),
            }),
        )
        .await
        .expect("set-default should ignore unrelated live Core drift");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let response_body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("response body");
        let response_json: Value =
            serde_json::from_slice(&response_body).expect("valid response JSON");
        assert_eq!(response_json["success"], true);
        assert_eq!(response_json["default_provider_instance_id"], secondary_id);
        assert!(!String::from_utf8_lossy(&response_body).contains("sk-default"));

        assert_eq!(
            std::fs::read(&core_path).expect("core section remains readable"),
            core_before,
            "set-default must not persist the live Core overlay"
        );
        assert_eq!(
            facade.registry().core.snapshot().revision,
            core_revision,
            "set-default must not advance Core"
        );
        assert_eq!(
            facade.registry().providers.snapshot().revision,
            provider_revision + 1,
            "set-default must advance only Providers exactly once"
        );
        {
            let config = app_state.config.read().await;
            assert_eq!(
                config.default_provider_instance.as_deref(),
                Some(secondary_id.as_str())
            );
            assert_eq!(config.server.bind, "0.0.0.0");
            for (id, reference) in &credential_refs {
                assert_eq!(
                    config.provider_instances[id].credential_ref.as_ref(),
                    Some(reference)
                );
            }
        }
        assert_eq!(
            app_state
                .credential_store
                .resolve(&credential_refs[&primary_id])
                .expect("primary credential lookup")
                .expect("primary credential remains configured")
                .expose(),
            "sk-default-primary-secret"
        );
        assert_eq!(
            app_state
                .credential_store
                .resolve(&credential_refs[&secondary_id])
                .expect("secondary credential lookup")
                .expect("secondary credential remains configured")
                .expose(),
            "sk-default-secondary-secret"
        );

        let events = bamboo_engine::events::journal::read_since(
            app_state.account_sink.events_dir(),
            event_baseline,
        )
        .expect("config events should be journaled");
        let provider_events = events
            .iter()
            .filter_map(|event| match &event.event {
                bamboo_agent_core::AgentEvent::ConfigChanged { section, revision }
                | bamboo_agent_core::AgentEvent::ConfigRecovered { section, revision }
                    if section == "providers" =>
                {
                    Some(*revision)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(provider_events, vec![provider_revision + 1]);
        assert!(events.iter().all(|event| {
            !matches!(
                &event.event,
                bamboo_agent_core::AgentEvent::ConfigChanged { section, .. }
                    | bamboo_agent_core::AgentEvent::ConfigRecovered { section, .. }
                    | bamboo_agent_core::AgentEvent::ConfigInvalid { section, .. }
                    if section == "core"
            )
        }));
    }

    #[test]
    fn deleting_default_selects_next_enabled_instance_deterministically() {
        let mut config = bamboo_config::Config::default();
        for (id, enabled) in [("z-last", true), ("a-first", true), ("disabled", false)] {
            let mut instance: ProviderInstanceConfig = serde_json::from_value(serde_json::json!({
                "provider_type": "gemini",
                "enabled": enabled
            }))
            .unwrap();
            instance.enabled = enabled;
            config.provider_instances.insert(id.to_string(), instance);
        }
        assert_eq!(
            next_enabled_instance_id(&config).as_deref(),
            Some("a-first")
        );
        config.provider_instances.remove("a-first");
        assert_eq!(next_enabled_instance_id(&config).as_deref(), Some("z-last"));
        config.provider_instances.remove("z-last");
        assert!(next_enabled_instance_id(&config).is_none());
    }

    // A provider-instance secret is committed to credentials.json before its
    // ref-backed metadata is published. Later generic saves must retain the ref
    // without reintroducing ciphertext into config.json.
    #[tokio::test]
    async fn settings_save_preserves_instance_credential_ref_same_session() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        let app_state = web::Data::new(state);

        let create_resp = create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-instance-secret")),
        )
        .await
        .expect("create should succeed");
        assert_eq!(create_resp.status(), actix_web::http::StatusCode::CREATED);

        // A settings save that does not mention `provider_instances` at all.
        let save_payload: Value = serde_json::json!({ "headless_auth": true });
        crate::handlers::settings::set_bamboo_config(app_state.clone(), web::Json(save_payload))
            .await
            .expect("unrelated settings save should succeed");

        let config_path = temp_dir.path().join("providers.json");
        let raw = std::fs::read_to_string(&config_path).expect("providers.json should exist");
        let on_disk: Value =
            serde_json::from_str(&raw).expect("providers.json should be valid JSON");
        let instances = on_disk
            .get("provider_instances")
            .and_then(|v| v.as_object())
            .expect("provider_instances should be present on disk");
        assert_eq!(instances.len(), 1, "exactly one instance was created");
        let (_id, instance) = instances.iter().next().expect("instance present");
        assert!(instance.get("api_key_encrypted").is_none());
        let reference = bamboo_config::CredentialRef::parse(
            instance["credential_ref"].as_str().expect("credential ref"),
        )
        .unwrap();
        assert_eq!(
            bamboo_config::CredentialStore::open(temp_dir.path())
                .resolve(&reference)
                .unwrap()
                .unwrap()
                .expose(),
            "sk-instance-secret"
        );
    }

    // Same as above but through the update path: an update that never touches
    // `config` (so `api_key` isn't in the patch at all) must also keep the
    // live in-memory ciphertext in sync, so a later unrelated settings save
    // doesn't wipe it either.
    #[tokio::test]
    async fn settings_save_preserves_instance_credential_ref_after_update_same_session() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        let app_state = web::Data::new(state);

        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-instance-secret")),
        )
        .await
        .expect("create should succeed");

        let instance_id = {
            let config = app_state.config.read().await;
            config
                .provider_instances
                .keys()
                .next()
                .cloned()
                .expect("instance exists")
        };

        let update_payload = UpdateInstanceRequest {
            base: None,
            label: Some("Renamed".to_string()),
            enabled: None,
            config: None,
        };
        update_provider_instance(
            app_state.clone(),
            web::Path::from(instance_id.clone()),
            web::Json(update_payload),
        )
        .await
        .expect("update should succeed");

        let save_payload: Value = serde_json::json!({ "headless_auth": true });
        crate::handlers::settings::set_bamboo_config(app_state.clone(), web::Json(save_payload))
            .await
            .expect("unrelated settings save should succeed");

        let config_path = temp_dir.path().join("providers.json");
        let raw = std::fs::read_to_string(&config_path).expect("providers.json should exist");
        let on_disk: Value =
            serde_json::from_str(&raw).expect("providers.json should be valid JSON");
        let instance = &on_disk["provider_instances"][&instance_id];
        assert!(instance.get("api_key_encrypted").is_none());
        let reference = bamboo_config::CredentialRef::parse(
            instance["credential_ref"].as_str().expect("credential ref"),
        )
        .unwrap();
        assert_eq!(
            bamboo_config::CredentialStore::open(temp_dir.path())
                .resolve(&reference)
                .unwrap()
                .unwrap()
                .expose(),
            "sk-instance-secret"
        );
        assert_eq!(
            instance.get("label").and_then(|v| v.as_str()),
            Some("Renamed"),
            "the update itself should still apply"
        );
    }

    #[tokio::test]
    async fn metadata_updates_ignore_live_core_drift_and_preserve_credentials_after_restart() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let mut state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        state.stop_config_watcher_for_test();
        let app_state = web::Data::new(state);

        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-provider-metadata-secret")),
        )
        .await
        .expect("create should succeed");

        let (instance_id, credential_ref) = {
            let config = app_state.config.read().await;
            let (instance_id, instance) = config
                .provider_instances
                .iter()
                .next()
                .expect("instance exists");
            (
                instance_id.clone(),
                instance
                    .credential_ref
                    .clone()
                    .expect("created credential reference"),
            )
        };
        let facade = app_state
            .config_facade
            .as_ref()
            .expect("modular config facade");
        let provider_revision = facade.registry().providers.snapshot().revision;
        let core_revision = facade.registry().core.snapshot().revision;
        let core_path = temp_dir.path().join("core.json");
        let core_before = std::fs::read(&core_path).expect("core section exists");

        // Reproduce an environment-materialized Core value that is present in
        // the process snapshot but does not belong to this Providers request.
        app_state.config.write().await.server.bind = "0.0.0.0".to_string();
        let event_baseline = app_state.account_sink.latest_seq();

        update_provider_instance(
            app_state.clone(),
            web::Path::from(instance_id.clone()),
            web::Json(UpdateInstanceRequest {
                base: None,
                label: Some("Renamed after create".to_string()),
                enabled: None,
                config: None,
            }),
        )
        .await
        .expect("label-only update should ignore Core drift");
        update_provider_instance(
            app_state.clone(),
            web::Path::from(instance_id.clone()),
            web::Json(UpdateInstanceRequest {
                base: None,
                label: None,
                enabled: None,
                config: Some(serde_json::json!({"model": "custom-model-after-create"})),
            }),
        )
        .await
        .expect("model-only update should ignore Core drift");

        assert_eq!(
            std::fs::read(&core_path).expect("core section remains readable"),
            core_before,
            "provider metadata updates must not rewrite Core"
        );
        assert_eq!(
            facade.registry().core.snapshot().revision,
            core_revision,
            "provider metadata updates must not advance Core"
        );
        assert_eq!(
            facade.registry().providers.snapshot().revision,
            provider_revision + 2,
            "each metadata update advances only Providers"
        );
        {
            let config = app_state.config.read().await;
            let instance = &config.provider_instances[&instance_id];
            assert_eq!(instance.label.as_deref(), Some("Renamed after create"));
            assert_eq!(instance.model.as_deref(), Some("custom-model-after-create"));
            assert_eq!(instance.credential_ref.as_ref(), Some(&credential_ref));
            assert_eq!(config.server.bind, "0.0.0.0");
        }

        let events = bamboo_engine::events::journal::read_since(
            app_state.account_sink.events_dir(),
            event_baseline,
        )
        .expect("config events should be journaled");
        let provider_revisions = events
            .iter()
            .filter_map(|event| match &event.event {
                bamboo_agent_core::AgentEvent::ConfigChanged { section, revision }
                | bamboo_agent_core::AgentEvent::ConfigRecovered { section, revision }
                    if section == "providers" =>
                {
                    Some(*revision)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            provider_revisions,
            vec![provider_revision + 1, provider_revision + 2]
        );
        assert!(events.iter().all(|event| {
            !matches!(
                &event.event,
                bamboo_agent_core::AgentEvent::ConfigChanged { section, .. }
                    | bamboo_agent_core::AgentEvent::ConfigRecovered { section, .. }
                    | bamboo_agent_core::AgentEvent::ConfigInvalid { section, .. }
                    if section == "core"
            )
        }));

        drop(app_state);
        let restarted = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should restart");
        let config = restarted.config.read().await;
        let instance = &config.provider_instances[&instance_id];
        assert_eq!(instance.label.as_deref(), Some("Renamed after create"));
        assert_eq!(instance.model.as_deref(), Some("custom-model-after-create"));
        assert_eq!(instance.credential_ref.as_ref(), Some(&credential_ref));
        drop(config);
        assert_eq!(
            restarted
                .credential_store
                .resolve(&credential_ref)
                .expect("credential lookup")
                .expect("credential remains configured")
                .expose(),
            "sk-provider-metadata-secret"
        );
    }

    #[tokio::test]
    async fn concurrent_metadata_updates_serialize_without_lost_fields() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let mut state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        state.stop_config_watcher_for_test();
        let app_state = web::Data::new(state);
        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-concurrent-provider-secret")),
        )
        .await
        .expect("create should succeed");
        let instance_id = app_state
            .config
            .read()
            .await
            .provider_instances
            .keys()
            .next()
            .cloned()
            .expect("instance exists");
        let provider_revision = app_state
            .config_facade
            .as_ref()
            .expect("modular config facade")
            .registry()
            .providers
            .snapshot()
            .revision;

        let (label_result, model_result) = tokio::join!(
            update_provider_instance(
                app_state.clone(),
                web::Path::from(instance_id.clone()),
                web::Json(UpdateInstanceRequest {
                    base: None,
                    label: Some("Concurrent label".to_string()),
                    enabled: None,
                    config: None,
                }),
            ),
            update_provider_instance(
                app_state.clone(),
                web::Path::from(instance_id.clone()),
                web::Json(UpdateInstanceRequest {
                    base: None,
                    label: None,
                    enabled: None,
                    config: Some(serde_json::json!({"model": "concurrent-model"})),
                }),
            )
        );
        label_result.expect("concurrent label update");
        model_result.expect("concurrent model update");

        let config = app_state.config.read().await;
        let instance = &config.provider_instances[&instance_id];
        assert_eq!(instance.label.as_deref(), Some("Concurrent label"));
        assert_eq!(instance.model.as_deref(), Some("concurrent-model"));
        drop(config);
        assert_eq!(
            app_state
                .config_facade
                .as_ref()
                .expect("modular config facade")
                .registry()
                .providers
                .snapshot()
                .revision,
            provider_revision + 2
        );
    }

    #[actix_web::test]
    async fn instance_edit_uses_disk_before_debounce_and_never_echoes_a_key() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x61; 32]);
        let home = tempfile::tempdir().unwrap();
        let mut state = AppState::new(home.path().to_path_buf()).await.unwrap();
        state.stop_config_watcher_for_test();
        let state = web::Data::new(state);
        create_provider_instance(
            state.clone(),
            web::Json(create_request("fixture-key-plain-edit")),
        )
        .await
        .unwrap();
        let path = home.path().join("providers.json");
        let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let id = doc["provider_instances"]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .unwrap()
            .clone();
        let row = &mut doc["provider_instances"][&id];
        let original = row["model"].clone();
        row["label"] = serde_json::json!("external label");
        std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
        let request = |model: &str| {
            web::Json(UpdateInstanceRequest {
                base: Some(serde_json::json!({"type":"openai","config":{"model":original}})),
                label: None,
                enabled: None,
                config: Some(serde_json::json!({"model":model})),
            })
        };
        update_provider_instance(
            state.clone(),
            web::Path::from(id.clone()),
            request("model-2"),
        )
        .await
        .unwrap();
        let saved = std::fs::read_to_string(&path).unwrap();
        let disk: Value = serde_json::from_str(&saved).unwrap();
        assert!(!saved.contains("fixture-key-plain-edit"));
        assert_eq!(disk["provider_instances"][&id]["label"], "external label");
        assert_eq!(disk["provider_instances"][&id]["model"], "model-2");
        assert_eq!(
            disk["provider_instances"][&id]["credential_ref"],
            doc["provider_instances"][&id]["credential_ref"]
        );
        let conflict =
            update_provider_instance(state.clone(), web::Path::from(id), request("model-3"))
                .await
                .unwrap_err();
        assert!(matches!(conflict, AppError::ConfigFieldConflict));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), saved);
        state.shutdown().await;
    }

    #[tokio::test]
    async fn metadata_update_rejects_an_unobserved_external_provider_winner() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let mut state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        state.stop_config_watcher_for_test();
        let app_state = web::Data::new(state);
        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-provider-cas-secret")),
        )
        .await
        .expect("create should succeed");
        let instance_id = app_state
            .config
            .read()
            .await
            .provider_instances
            .keys()
            .next()
            .cloned()
            .expect("instance exists");
        let provider_revision = app_state
            .config_facade
            .as_ref()
            .expect("modular config facade")
            .registry()
            .providers
            .snapshot()
            .revision;

        let external = bamboo_config::ConfigFacade::open(temp_dir.path())
            .expect("external facade should open");
        let mut external_candidate = external.effective_config();
        external_candidate
            .provider_instances
            .get_mut(&instance_id)
            .expect("external instance")
            .label = Some("External winner".to_string());
        let external_revision = bamboo_config::persist_provider_credential_transaction_at_revision(
            temp_dir.path(),
            &mut external_candidate,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            provider_revision,
        )
        .expect("external provider update should win");
        assert_eq!(external_revision, provider_revision + 1);
        let providers_path = temp_dir.path().join("providers.json");
        let external_bytes = std::fs::read(&providers_path).expect("external provider document");

        let error = update_provider_instance(
            app_state.clone(),
            web::Path::from(instance_id.clone()),
            web::Json(UpdateInstanceRequest {
                base: None,
                label: Some("Stale local loser".to_string()),
                enabled: None,
                config: None,
            }),
        )
        .await
        .expect_err("stale provider metadata update must conflict");
        assert!(matches!(
            error,
            AppError::ConfigConflict { expected, actual }
                if expected == provider_revision && actual == external_revision
        ));
        assert_eq!(
            std::fs::read(&providers_path).expect("provider document after conflict"),
            external_bytes,
            "the stale local writer must not overwrite the external winner"
        );
        assert_ne!(
            app_state.config.read().await.provider_instances[&instance_id]
                .label
                .as_deref(),
            Some("Stale local loser")
        );
    }

    #[tokio::test]
    async fn explicit_provider_key_replace_and_clear_keep_existing_transaction_semantics() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let mut state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        state.stop_config_watcher_for_test();
        let app_state = web::Data::new(state);

        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-original-provider-secret")),
        )
        .await
        .expect("first create should succeed");
        let first_id = app_state
            .config
            .read()
            .await
            .provider_instances
            .keys()
            .next()
            .cloned()
            .expect("first instance exists");
        create_provider_instance(
            app_state.clone(),
            web::Json(create_request("sk-secondary-provider-secret")),
        )
        .await
        .expect("second create should succeed");
        let second_id = app_state
            .config
            .read()
            .await
            .provider_instances
            .keys()
            .find(|id| **id != first_id)
            .cloned()
            .expect("second instance exists");
        set_default_provider_instance(
            app_state.clone(),
            web::Json(SetDefaultInstanceRequest {
                default_provider_instance_id: second_id,
            }),
        )
        .await
        .expect("secondary instance should become default");

        update_provider_instance(
            app_state.clone(),
            web::Path::from(first_id.clone()),
            web::Json(UpdateInstanceRequest {
                base: None,
                label: None,
                enabled: None,
                config: Some(serde_json::json!({"api_key": "sk-replaced-provider-secret"})),
            }),
        )
        .await
        .expect("explicit key replacement should succeed");
        let credential_ref = app_state.config.read().await.provider_instances[&first_id]
            .credential_ref
            .clone()
            .expect("replacement credential reference");
        assert_eq!(
            app_state
                .credential_store
                .resolve(&credential_ref)
                .expect("replacement credential lookup")
                .expect("replacement remains configured")
                .expose(),
            "sk-replaced-provider-secret"
        );

        update_provider_instance(
            app_state.clone(),
            web::Path::from(first_id.clone()),
            web::Json(UpdateInstanceRequest {
                base: None,
                label: None,
                enabled: Some(false),
                config: Some(serde_json::json!({"api_key": null})),
            }),
        )
        .await
        .expect("explicit key clear should succeed");
        let config = app_state.config.read().await;
        let cleared = &config.provider_instances[&first_id];
        assert!(!cleared.enabled);
        assert!(cleared.credential_ref.is_none());
        assert!(cleared.api_key.is_empty());
        drop(config);
        assert!(app_state
            .credential_store
            .resolve(&credential_ref)
            .expect("cleared credential lookup")
            .is_none());
    }
    #[test]
    fn vision_crud_round_trips_per_model_and_can_restore_default_support() {
        let mut request = create_request("fixture-key");
        request.config["model_capabilities"] =
            serde_json::json!({"image":{"supports_vision":true},"text":{"supports_vision":false}});
        let instance = build_instance_from_create(&request).unwrap();
        let response = instance_config_to_api(&instance, true);
        assert_eq!(
            response["model_capabilities"]["image"]["supports_vision"],
            true
        );
        assert_eq!(
            response["model_capabilities"]["text"]["supports_vision"],
            false
        );
        let update = UpdateInstanceRequest {
            base: None,
            label: None,
            enabled: None,
            config: Some(
                serde_json::json!({"model_capabilities":{"image":{"supports_vision":null}}}),
            ),
        };
        let inherited = apply_instance_update(&instance, &update).unwrap();
        let overrides = bamboo_config::model_vision_overrides(&inherited).unwrap();
        assert!(!overrides.contains_key("image"));
        assert!(!overrides["text"]);
        let invalid = UpdateInstanceRequest {
            base: None,
            config: Some(
                serde_json::json!({"model_capabilities":{"image":{"supports_vision":"false"}}}),
            ),
            ..update
        };
        assert!(apply_instance_update(&instance, &invalid).is_err());
    }
}
