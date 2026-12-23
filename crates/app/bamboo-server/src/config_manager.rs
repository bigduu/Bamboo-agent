//! Configuration patching helpers.
//!
//! The server has multiple endpoints that update different "sections" of the unified `config.json`
//! (provider, proxy, setup, mcp, etc). These helpers keep patch application consistent and safe:
//! - sanitize incoming patches (never accept encrypted secret material from clients)
//! - preserve masked API keys (UI sends placeholders)
//! - compute which runtime side-effects should run (reload provider / reconcile MCP)
//!
//! Pure domain logic (domain types, sanitization, merge) lives in
//! `bamboo_infrastructure::patch`. This module keeps the infrastructure-coupled
//! orchestration functions.
//!
//! Important design note:
//! - `/v1/bamboo/config` is a *permissive* config management endpoint used by setup/UX flows.
//!   It should allow persisting partial config even when the currently-selected provider is
//!   not fully configured yet.
//! - Strict provider validation belongs in the revisioned
//!   `/v1/bamboo/config/provider-settings` and provider-instance APIs (plus
//!   explicit reload/apply actions).

use serde_json::{Map, Value};

use crate::error::AppError;
use bamboo_config::config_crypto::LegacyCredentialError;
use bamboo_config::master_key::MasterKeyError;
use bamboo_config::patch::ProviderApiKeyIntents;
use bamboo_config::ConfigStoreError;
use bamboo_llm::Config;

// Re-export pure domain logic from the config crate so server consumers
// can import through `config_manager`.
pub use bamboo_config::patch::{
    clear_connect_ciphertext_for_explicit_clears,
    clear_notification_ciphertext_for_explicit_clears,
    clear_provider_ciphertext_for_explicit_clears, connect_secret_intents, deep_merge_json,
    domains_for_root_patch, effects_for_root_patch, is_masked_api_key, notification_secret_intents,
    preserve_masked_connect_secrets, preserve_masked_notification_secrets,
    preserve_unpatched_notification_secrets, preserve_unpatched_provider_secrets,
    provider_api_key_intents, sanitize_root_patch, ConnectSecretIntents, DomainChanges,
    NotificationSecretIntents, PatchEffects, ReloadMode,
};

pub(crate) fn map_config_write_error(error: anyhow::Error) -> AppError {
    let credential_error = error.chain().find_map(|cause| {
        if let Some(error) = cause.downcast_ref::<LegacyCredentialError>() {
            return Some(*error);
        }
        if let Some(error) = cause.downcast_ref::<MasterKeyError>() {
            return Some((*error).into());
        }
        if let Some(ConfigStoreError::LegacyCredential(error)) = cause.downcast_ref() {
            return Some(*error);
        }
        None
    });
    credential_error.map_or_else(|| AppError::InternalError(error), AppError::from)
}

fn encrypt_provider_api_key(key: &str, context: &str) -> Result<Option<String>, AppError> {
    let key = key.trim();
    if key.is_empty() {
        return Ok(None);
    }
    bamboo_config::encryption::encrypt(key)
        .map(Some)
        .map_err(|error| map_config_write_error(error.context(context.to_owned())))
}

pub fn sync_provider_api_keys_encrypted_for_patch(
    config: &mut Config,
    intents: &ProviderApiKeyIntents,
) -> Result<(), AppError> {
    for name in intents.providers.iter() {
        match name.as_str() {
            "openai" => {
                if let Some(openai) = config.providers_mut().openai.as_mut() {
                    // Never encrypt/persist an env-sourced key — mirrors
                    // refresh_provider_api_keys_encrypted's guard (#253). Without
                    // it, an explicit `api_key: ""` clear of an env-sourced provider
                    // (which preserve_env_sourced_provider_keys refills with the env
                    // secret + api_key_from_env=true) would bake that plaintext
                    // secret into config.json here. An explicit NEW key resets
                    // api_key_from_env=false, so a real override still persists. #373.
                    if !openai.api_key_from_env {
                        openai.api_key_encrypted = encrypt_provider_api_key(
                            &openai.api_key,
                            "Failed to encrypt OpenAI api_key",
                        )?;
                    }
                }
            }
            "anthropic" => {
                if let Some(anthropic) = config.providers_mut().anthropic.as_mut() {
                    // Skip env-sourced keys (see openai above). #373.
                    if !anthropic.api_key_from_env {
                        anthropic.api_key_encrypted = encrypt_provider_api_key(
                            &anthropic.api_key,
                            "Failed to encrypt Anthropic api_key",
                        )?;
                    }
                }
            }
            "gemini" => {
                if let Some(gemini) = config.providers_mut().gemini.as_mut() {
                    // Skip env-sourced keys (see openai above). #373.
                    if !gemini.api_key_from_env {
                        gemini.api_key_encrypted = encrypt_provider_api_key(
                            &gemini.api_key,
                            "Failed to encrypt Gemini api_key",
                        )?;
                    }
                }
            }
            "bodhi" => {
                if let Some(bodhi) = config.providers_mut().bodhi.as_mut() {
                    bodhi.api_key_encrypted = encrypt_provider_api_key(
                        &bodhi.api_key,
                        "Failed to encrypt Bodhi api_key",
                    )?;
                }
            }
            _ => {}
        }
    }

    for instance_id in intents.provider_instances.iter() {
        if let Some(instance) = config.provider_instances.get_mut(instance_id) {
            instance.api_key_encrypted = encrypt_provider_api_key(
                &instance.api_key,
                "Failed to encrypt provider instance api_key",
            )?;
        }
    }

    Ok(())
}

pub fn assert_json_object(value: Value) -> Result<Map<String, Value>, AppError> {
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(AppError::BadRequest(
            "config.json must be a JSON object".to_string(),
        )),
    }
}

/// Reject fields owned by dedicated endpoints before either validation or write.
/// Never merge private masking terms into a general configuration request.
pub fn root_config_patch(value: Value) -> Result<Map<String, Value>, AppError> {
    let patch_obj = assert_json_object(value)?;
    if patch_obj.contains_key("keyword_masking") {
        return Err(AppError::BadRequest(
            "Use the owner-only masking or model-policy endpoint".into(),
        ));
    }
    if patch_obj.contains_key("env_vars") {
        return Err(AppError::BadRequest(
            "env_vars must be changed through the dedicated revisioned env-vars API".to_string(),
        ));
    }
    Ok(patch_obj)
}

/// Legacy full-config clients may echo the secret-free Core proxy projection,
/// but they may not mutate it without the owned Core section revision.
///
/// Dropping only an exact lock-time echo preserves bounded compatibility while
/// ensuring proxy URLs and the server-managed credential reference cannot
/// bypass the typed Core/proxy-auth APIs.
pub fn remove_unchanged_core_proxy_echo(
    current: &Config,
    patch_obj: &mut Map<String, Value>,
) -> Result<(), AppError> {
    if ["proxy_auth", "proxy_auth_encrypted"]
        .iter()
        .any(|field| patch_obj.contains_key(*field))
    {
        return Err(core_proxy_patch_error());
    }
    let current_value = current.to_compatibility_value()?;
    for field in ["http_proxy", "https_proxy", "proxy_auth_credential_ref"] {
        let Some(incoming) = patch_obj.get(field) else {
            continue;
        };
        if current_value.get(field) != Some(incoming) {
            return Err(core_proxy_patch_error());
        }
        patch_obj.remove(field);
    }
    Ok(())
}

fn core_proxy_patch_error() -> AppError {
    AppError::BadRequest(
        "proxy configuration must be changed through the dedicated revisioned Core and proxy-auth APIs"
            .to_string(),
    )
}

pub fn build_merged_config(
    current: &Config,
    mut patch_obj: Map<String, Value>,
) -> Result<Config, AppError> {
    bamboo_config::patch::remove_masked_provider_api_keys(&mut patch_obj);
    // Merge editable provider fields against their saved values. This keeps an
    // explicit value identical to the environment override meaningful.
    let mut saved = current.clone();
    saved.restore_saved_provider_metadata();
    let current = &saved;
    if let Some(policy) = patch_obj.get_mut("plugin_trust") {
        current
            .plugin_trust
            .prepare_update(policy)
            .map_err(|error| AppError::BadRequest(format!("Invalid publisher policy: {error}")))?;
    }
    if patch_obj
        .get("provider_instances")
        .and_then(Value::as_object)
        .is_some_and(|entries| {
            entries.values().any(|entry| {
                entry
                    .get(crate::handlers::settings::MAGPIE_MANAGEMENT_KEY)
                    .is_some()
            })
        })
    {
        return Err(AppError::BadRequest(
            "Magpie management is server-owned; use the local Magpie settings contract".to_owned(),
        ));
    }
    let publisher_policy = patch_obj.get("plugin_trust").cloned();
    // Captured before the merge consumes the patch: which providers/instances
    // this patch explicitly sets or clears — those must NOT get their dropped
    // key carried forward below (#516).
    let api_key_intents = provider_api_key_intents(&patch_obj);
    // Same capture for the other secret domains that flow through this merge
    // (#521 — ntfy `token` / Bark `device_key` / connect `token` and Feishu
    // `app_secret`): must be read before the patch is consumed below.
    let notification_intents = notification_secret_intents(&patch_obj);
    let connect_intents = connect_secret_intents(&patch_obj);

    let mut merged = current
        .to_compatibility_value()
        .map_err(|e| AppError::InternalError(anyhow::anyhow!("Failed to serialize config: {e}")))?;

    deep_merge_json(&mut merged, Value::Object(patch_obj));
    if let Some(policy) = publisher_policy {
        merged["plugin_trust"] = policy;
    }

    let mut new_config: Config = serde_json::from_value(merged)
        .map_err(|e| AppError::BadRequest(format!("Invalid configuration JSON: {e}")))?;
    if new_config.providers().extra.contains_key("copilot")
        && !current.providers().extra.contains_key("copilot")
    {
        return Err(AppError::BadRequest(
            "GitHub Copilot provider is no longer supported".to_string(),
        ));
    }
    for (id, instance) in &new_config.provider_instances {
        if current.is_retired_provider_alias(id) {
            return Err(AppError::BadRequest(format!(
                "Provider instance id '{id}' is reserved for a retired provider; use a new id"
            )));
        }
        if !bamboo_llm::AVAILABLE_PROVIDERS.contains(&instance.provider_type.as_str())
            && !current
                .provider_instances
                .get(id)
                .is_some_and(|existing| existing.provider_type == instance.provider_type)
        {
            return Err(AppError::BadRequest(format!(
                "Unsupported provider type '{}' for new provider instance '{id}'",
                instance.provider_type
            )));
        }
    }
    new_config.preserve_provider_retirement(current);
    new_config
        .providers_mut()
        .instance_create_receipts
        .clone_from(&current.providers().instance_create_receipts);
    let saved_default = new_config
        .default_provider_instance
        .as_deref()
        .unwrap_or(&new_config.provider);
    if new_config.is_retired_provider_alias(saved_default) {
        return Err(AppError::BadRequest(
            "The default provider instance was retired; select a configured provider".to_string(),
        ));
    }
    // An explicit `api_key: ""` clear must drop the round-tripped ciphertext
    // BEFORE hydration — otherwise hydration refills the plaintext from it and
    // the subsequent sync/save re-encrypts, silently undoing the clear (#516).
    clear_provider_ciphertext_for_explicit_clears(&mut new_config, &api_key_intents);
    // Same treatment for notification/connect secrets (#521) — same rationale,
    // same ordering requirement (before hydration below).
    clear_notification_ciphertext_for_explicit_clears(&mut new_config, &notification_intents);
    clear_connect_ciphertext_for_explicit_clears(&mut new_config, &connect_intents);
    // Proxy auth is credential-store backed and intentionally omitted from the
    // compatibility JSON round-trip. Root PATCH sanitization forbids changing
    // both the secret and its reference, so preserve the already-hydrated live
    // value just like the CLI dot-path setter does.
    if new_config.proxy_auth_credential_ref == current.proxy_auth_credential_ref {
        new_config.proxy_auth = current.proxy_auth.clone();
    }
    // Restore env overrides ahead of legacy decryption so metadata updates
    // keep their runtime-only precedence even when durable ciphertext is present.
    new_config.preserve_env_sourced_provider_keys(current);
    new_config.hydrate_legacy_provider_and_proxy_credentials();
    new_config.hydrate_mcp_secrets_from_encrypted();
    new_config.hydrate_env_vars_from_encrypted();
    new_config.hydrate_notifications_from_encrypted();
    preserve_unpatched_notification_secrets(&mut new_config, current, &notification_intents);
    new_config.hydrate_connect_platform_tokens_from_encrypted();
    // Same round-trip hazard for any OTHER plaintext-only key (ciphertext still
    // `None` in the live config — e.g. a provider instance freshly created via
    // the instance CRUD endpoints): hydration has nothing to decrypt and the
    // key would vanish from config.json on the next persist. Carry unpatched
    // keys forward from the live config. #515/#516.
    preserve_unpatched_provider_secrets(&mut new_config, current, &api_key_intents);
    // Explicit instance preserve path for #633: carry untouched instance
    // plaintext keys (including instances created before first persist) from
    // current to merged when the merge consumed the merge-time plaintext.
    new_config.preserve_provider_instance_plaintext_keys(current, &api_key_intents);
    new_config.normalize_tool_settings();
    new_config.normalize_skill_settings();
    new_config.normalize_plugin_trust_settings();
    new_config.apply_runtime_provider_metadata_overrides();

    Ok(new_config)
}

pub(crate) fn validate_provider_settings(config: &Config) -> Result<(), bamboo_llm::LLMError> {
    if config.has_retired_provider_default() {
        return Ok(());
    }
    bamboo_llm::validate_provider_config(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_config::{credential_ref, OpenAIConfig, ProxyAuth};

    #[test]
    fn explicit_provider_model_persists_when_it_matches_the_environment() {
        let _model = bamboo_config::test_support::override_runtime_env_var(
            "BAMBOO_OPENAI_MODEL",
            Some("runtime-model"),
        );
        let mut current: Config = serde_json::from_value(serde_json::json!({
            "default_provider_instance": "openai",
            "provider_instances": {"openai": {
                "provider_type": "openai", "api_key_from_env": true, "model": "saved-model",
            }},
        }))
        .unwrap();
        current.apply_runtime_provider_metadata_overrides();
        assert_eq!(
            current.provider_instances["openai"].model.as_deref(),
            Some("runtime-model")
        );
        let patch = serde_json::json!({
            "provider_instances": {"openai": {"model": "runtime-model"}}
        });
        let mut next = build_merged_config(&current, patch.as_object().unwrap().clone()).unwrap();
        next.restore_saved_provider_metadata();
        assert_eq!(
            next.provider_instances["openai"].model.as_deref(),
            Some("runtime-model")
        );
    }

    #[test]
    fn compatibility_patch_preserves_retirement_and_rejects_reusing_an_alias() {
        let mut current = Config::default();
        current.provider = "copilot".into();
        current.providers_mut().copilot_default_retired = true;
        current
            .providers_mut()
            .retired_provider_aliases
            .insert("openai".into());
        let patch = serde_json::json!({
            "providers": {"retired_provider_aliases": [], "copilot_default_retired": false}
        });
        let updated = build_merged_config(&current, patch.as_object().unwrap().clone()).unwrap();
        assert!(updated.has_retired_provider_default());
        assert!(updated.is_retired_provider_alias("openai"));
        let patch = serde_json::json!({
            "provider_instances": {"openai": {"provider_type": "openai"}}
        });
        let error = build_merged_config(&current, patch.as_object().unwrap().clone()).unwrap_err();
        assert!(error
            .to_string()
            .contains("reserved for a retired provider"));
    }

    #[test]
    fn publisher_compatibility_patches_keep_revocations_and_explicit_empty_lists() {
        let mut current = Config::default();
        current.plugin_trust.revoke_official_publisher("jiandu");
        for patch in [
            serde_json::json!({"plugin_trust":{"trusted_keys":[]}}),
            serde_json::json!({"plugin_trust":{"enforcement":"strict"}}),
            serde_json::json!({"server":{"port":9563}}),
        ] {
            let result = build_merged_config(&current, patch.as_object().unwrap().clone()).unwrap();
            assert_eq!(
                result.plugin_trust.revoked_publishers,
                current.plugin_trust.revoked_publishers
            );
            assert!(!result
                .plugin_trust
                .effective_trusted_keys()
                .iter()
                .any(|key| key.public_key == bamboo_config::JIANDU_PLUGIN_PUBLIC_KEY));
            if patch["plugin_trust"].get("trusted_keys").is_some() {
                assert_eq!(
                    result.plugin_trust.publisher_mode,
                    bamboo_config::PublisherMode::Explicit
                );
                assert!(result.plugin_trust.effective_trusted_keys().is_empty());
            }
        }
    }

    #[test]
    fn unrelated_root_patch_preserves_store_hydrated_proxy_auth() {
        let mut current = Config::default();
        current.proxy_auth_credential_ref =
            Some(credential_ref("proxy", "default", "auth").unwrap());
        current.proxy_auth = Some(ProxyAuth {
            username: "proxy-user".to_string(),
            password: "proxy-password".to_string(),
        });
        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"http_proxy":"http://proxy.example:8080"}"#).unwrap();

        let merged = build_merged_config(&current, patch).expect("merge");

        assert_eq!(
            merged.proxy_auth_credential_ref,
            current.proxy_auth_credential_ref
        );
        let auth = merged
            .proxy_auth
            .as_ref()
            .expect("live proxy auth must survive");
        assert_eq!(auth.username, "proxy-user");
        assert_eq!(auth.password, "proxy-password");
    }

    fn env_sourced_openai_config() -> Config {
        let mut config = Config::default();
        config.providers_mut().openai = Some(OpenAIConfig {
            api_key: "sk-env-secret".to_string(),
            api_key_from_env: true,
            ..Default::default()
        });
        config
    }

    // #373: an explicit `api_key: ""` clear of an env-sourced provider must NOT
    // bake the env secret into config.json. build_merged_config restores the live
    // env key (api_key_from_env=true), and the from_env guard in
    // sync_provider_api_keys_encrypted_for_patch must then skip encrypting it.
    #[test]
    fn clearing_env_sourced_key_does_not_persist_the_secret() {
        let current = env_sourced_openai_config();
        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"providers":{"openai":{"api_key":""}}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(
            intents.providers.contains("openai"),
            "empty string is a clear intent"
        );

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let openai = merged.providers().openai.as_ref().unwrap();
        assert!(
            openai.api_key_encrypted.is_none(),
            "env secret must NOT be encrypted to disk on a clear"
        );
        assert!(openai.api_key_from_env, "still flagged env-sourced");
        assert_eq!(openai.api_key, "sk-env-secret", "live env key preserved");
    }

    // A genuine NEW key for an env-sourced provider resets api_key_from_env=false
    // and IS persisted (the explicit override wins).
    #[test]
    fn explicit_new_key_overrides_env_and_persists() {
        let current = env_sourced_openai_config();
        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"providers":{"openai":{"api_key":"sk-brand-new"}}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let openai = merged.providers().openai.as_ref().unwrap();
        assert_eq!(openai.api_key, "sk-brand-new", "explicit override wins");
        assert!(!openai.api_key_from_env, "override clears the env flag");
        assert!(
            openai.api_key_encrypted.is_some(),
            "a real override is encrypted/persisted"
        );
    }

    // A PATCH that doesn't touch api_key must not drop the env-sourced key.
    #[test]
    fn unrelated_patch_preserves_env_key() {
        let current = env_sourced_openai_config();
        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"providers":{"openai":{"model":"gpt-x"}}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(
            !intents.providers.contains("openai"),
            "no api_key in patch → no intent"
        );

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let openai = merged.providers().openai.as_ref().unwrap();
        assert_eq!(
            openai.api_key, "sk-env-secret",
            "env key preserved across unrelated patch"
        );
        assert!(openai.api_key_from_env);
        assert!(openai.api_key_encrypted.is_none(), "still not persisted");
    }

    #[test]
    fn masked_legacy_provider_echo_preserves_the_env_binding_and_saved_ciphertext() {
        use bamboo_config::encryption::{
            encrypt, set_test_encryption_key, set_test_encryption_key_error,
        };

        let _key = set_test_encryption_key([0x46; 32]);
        let ciphertext = encrypt("synthetic-saved-key").unwrap();
        let mut current = env_sourced_openai_config();
        current
            .providers_mut()
            .openai
            .as_mut()
            .unwrap()
            .api_key_encrypted = Some(ciphertext.clone());
        let _failure = set_test_encryption_key_error(MasterKeyError::KeyLocked);
        let patch = serde_json::json!({"providers": {"openai": {
            "api_key": "****...****", "model": "edited-model"
        }}});

        let mut merged = build_merged_config(&current, assert_json_object(patch).unwrap()).unwrap();
        merged.refresh_encrypted_secrets().unwrap();
        let openai = merged.providers().openai.as_ref().unwrap();
        assert!(openai.api_key_from_env);
        assert_eq!(openai.api_key, "sk-env-secret");
        assert_eq!(openai.model.as_deref(), Some("edited-model"));
        assert!(openai.api_key_encrypted.as_deref() == Some(ciphertext.as_str()));
    }

    #[actix_web::test]
    async fn locked_legacy_provider_preserves_ciphertext_and_reports_a_category_only_error() {
        use actix_web::{body::to_bytes, http::StatusCode, ResponseError};
        use bamboo_config::encryption::{
            encrypt, set_test_encryption_key, set_test_encryption_key_error,
        };

        let dir = tempfile::tempdir().unwrap();
        let _key = set_test_encryption_key([0x46; 32]);
        let ciphertext = encrypt("synthetic-provider-key").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut current: Config = serde_json::from_value(serde_json::json!({
            "provider": "openai",
            "providers": {"openai": {
                "api_key_encrypted": ciphertext,
                "base_url": format!("http://{}", listener.local_addr().unwrap())
            }}
        }))
        .unwrap();
        let failure = set_test_encryption_key_error(MasterKeyError::KeyLocked);
        assert_eq!(
            current.hydrate_provider_api_keys_from_encrypted(),
            Err(MasterKeyError::KeyLocked.into())
        );
        let metadata_patch = serde_json::json!({"providers": {"openai": {
            "api_key": "****...****", "model": "edited-model"
        }}});
        let mut merged =
            build_merged_config(&current, assert_json_object(metadata_patch).unwrap()).unwrap();
        merged.refresh_encrypted_secrets().unwrap();
        let openai = merged.providers().openai.as_ref().unwrap();
        assert_eq!(openai.model.as_deref(), Some("edited-model"));
        assert!(openai.api_key.is_empty());
        assert!(openai.api_key_encrypted.as_deref() == Some(ciphertext.as_str()));
        let redacted = crate::handlers::settings::redact_config_for_api(
            merged.to_compatibility_value().unwrap(),
            &merged,
        );
        assert!(redacted["providers"]["openai"].get("api_key").is_none());
        assert!(redacted["providers"]["openai"]
            .get("api_key_encrypted")
            .is_none());
        assert!(matches!(
            bamboo_llm::create_provider_with_dir(&merged, dir.path().to_owned()).await,
            Err(bamboo_llm::LLMError::Auth(_))
        ));
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );

        let replacement: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "providers": {"openai": {"api_key": "sample-replacement"}}
        }))
        .unwrap();
        let intents = provider_api_key_intents(&replacement);
        let mut candidate = build_merged_config(&merged, replacement).unwrap();
        let error =
            sync_provider_api_keys_encrypted_for_patch(&mut candidate, &intents).unwrap_err();
        let response = error.error_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body()).await.unwrap()).unwrap();
        assert_eq!(
            body,
            serde_json::json!({"error": {
                "type": "api_error", "code": "key_source_locked", "message": "configuration key is locked"
            }})
        );
        assert!(
            candidate
                .providers()
                .openai
                .as_ref()
                .unwrap()
                .api_key_encrypted
                .as_deref()
                == Some(ciphertext.as_str())
        );

        drop(failure);
        sync_provider_api_keys_encrypted_for_patch(&mut candidate, &intents).unwrap();
        let mut reloaded: Config =
            serde_json::from_value(candidate.to_compatibility_value().unwrap()).unwrap();
        reloaded.hydrate_provider_api_keys_from_encrypted().unwrap();
        assert_eq!(
            reloaded.providers().openai.as_ref().unwrap().api_key,
            "sample-replacement"
        );
        let clear: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "providers": {"openai": {"api_key": ""}}
        }))
        .unwrap();
        let intents = provider_api_key_intents(&clear);
        let mut candidate = build_merged_config(&reloaded, clear).unwrap();
        sync_provider_api_keys_encrypted_for_patch(&mut candidate, &intents).unwrap();
        let openai = candidate.providers().openai.as_ref().unwrap();
        assert!(openai.api_key.is_empty());
        assert!(openai.api_key_encrypted.is_none());
    }

    /// The live in-memory state right after `POST /provider-instances`:
    /// plaintext key, ciphertext still `None` (ciphertext is only ever computed
    /// on `save_to_dir`'s save-time clone).
    fn config_with_plaintext_only_instance(api_key: &str) -> Config {
        let mut config = Config::default();
        let instance: bamboo_config::ProviderInstanceConfig =
            serde_json::from_value(serde_json::json!({
                "provider_type": "openai",
                "api_key": api_key,
            }))
            .expect("valid instance");
        config
            .provider_instances
            .insert("uuid-1".to_string(), instance);
        config
    }

    // #516 regression: the lotus instance-mode 保存配置 sends a defaults/features
    // patch that never mentions the instance. The merge round-trip drops the
    // `skip_serializing` plaintext, hydration has no ciphertext to restore, and
    // the freshly-created instance's key was silently wiped from config.json
    // (config.json.bak kept the previous good copy).
    #[test]
    fn unrelated_patch_preserves_plaintext_only_instance_key() {
        let current = config_with_plaintext_only_instance("sk-instance-live");

        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"features":{"provider_model_ref":true}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(intents.provider_instances.is_empty());

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let instance = merged.provider_instances.get("uuid-1").expect("instance");
        assert_eq!(
            instance.api_key, "sk-instance-live",
            "an unrelated settings PATCH must not lose the instance key (#516)"
        );
    }

    #[test]
    fn unrelated_patch_preserves_fresh_instance_plaintext_key() {
        let current = config_with_plaintext_only_instance("sk-instance-fresh");

        let patch: Map<String, Value> = serde_json::from_str(
            r#"{"defaults":{"chat":{"provider":"openai","model":"gpt-4o-mini","temperature":1}}}"#,
        )
        .unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(intents.provider_instances.is_empty());

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let instance = merged.provider_instances.get("uuid-1").expect("instance");
        assert_eq!(instance.api_key, "sk-instance-fresh");
    }

    #[test]
    fn explicit_instance_key_in_patch_wins_over_preserved_key() {
        let current = config_with_plaintext_only_instance("sk-instance-live");
        let patch: Map<String, Value> = serde_json::from_str(
            r#"{"provider_instances":{"uuid-1":{"api_key":"sk-instance-updated"}}}"#,
        )
        .unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(intents.provider_instances.contains("uuid-1"));

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let instance = merged.provider_instances.get("uuid-1").expect("instance");
        assert_eq!(instance.api_key, "sk-instance-updated");
        assert!(
            instance
                .api_key_encrypted
                .as_deref()
                .is_some_and(|cipher| !cipher.is_empty()),
            "explicit instance key must be encrypted after sync"
        );
    }

    // The carry-forward must not resurrect a key the patch explicitly cleared.
    #[test]
    fn explicit_instance_key_clear_still_clears() {
        let current = config_with_plaintext_only_instance("sk-old");

        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"provider_instances":{"uuid-1":{"api_key":""}}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(
            intents.provider_instances.contains("uuid-1"),
            "empty string is a clear intent"
        );

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let instance = merged.provider_instances.get("uuid-1").expect("instance");
        assert!(instance.api_key.is_empty(), "explicit clear must win");
        assert!(instance.api_key_encrypted.is_none());
    }

    // An explicit clear must also win when the live config holds ciphertext in
    // memory — the normal state now that update_config keeps ciphertext in sync
    // (#516). Without the pre-hydration ciphertext drop, hydration would refill
    // the plaintext from the round-tripped ciphertext and sync would re-encrypt
    // it, silently undoing the clear.
    #[test]
    fn explicit_instance_key_clear_wins_over_in_memory_ciphertext() {
        let mut current = config_with_plaintext_only_instance("sk-old");
        current.refresh_encrypted_secrets().expect("refresh");
        assert!(
            current.provider_instances["uuid-1"]
                .api_key_encrypted
                .is_some(),
            "precondition: live config holds ciphertext"
        );

        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"provider_instances":{"uuid-1":{"api_key":""}}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let instance = merged.provider_instances.get("uuid-1").expect("instance");
        assert!(instance.api_key.is_empty(), "explicit clear must win");
        assert!(
            instance.api_key_encrypted.is_none(),
            "ciphertext must be cleared too"
        );
    }

    // #515: an unrelated settings-save PATCH must also preserve an instance
    // whose live config already holds ciphertext in memory (the normal state
    // now that update_config keeps ciphertext in sync) — both the plaintext
    // AND the exact stored ciphertext must survive the round trip.
    #[test]
    fn unrelated_patch_preserves_provider_instance_ciphertext() {
        let mut current = config_with_plaintext_only_instance("sk-instance-secret");
        current.refresh_encrypted_secrets().expect("refresh");
        let prev_ciphertext = current.provider_instances["uuid-1"]
            .api_key_encrypted
            .clone()
            .expect("current should have ciphertext");

        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"http_proxy":"http://example.invalid:8080"}"#).unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(intents.provider_instances.is_empty());

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let instance = &merged.provider_instances["uuid-1"];
        assert_eq!(
            instance.api_key, "sk-instance-secret",
            "plaintext must survive an unrelated save"
        );
        assert_eq!(
            instance.api_key_encrypted.as_deref(),
            Some(prev_ciphertext.as_str()),
            "ciphertext must survive an unrelated save"
        );
    }

    // ── #521: full-pipeline coverage for notification secrets ──────────
    //
    // Mirrors set_bamboo_config's actual call order: preserve_masked_* first
    // (mutating the patch against `current`), THEN build_merged_config, THEN
    // the post-merge re-encrypt (`refresh_notifications_encrypted`, run in
    // production by `Config::refresh_encrypted_secrets` inside
    // `AppState::update_config`).

    fn config_with_notification_secrets(ntfy_token: &str, bark_key: &str) -> Config {
        let mut config = Config::default();
        config.notifications.ntfy.token = Some(ntfy_token.to_string());
        config.notifications.bark.device_key = Some(bark_key.to_string());
        config.refresh_encrypted_secrets().expect("refresh");
        config
    }

    fn merge_notifications_patch(current: &Config, patch_json: &str) -> Config {
        let mut patch_obj: Map<String, Value> = serde_json::from_str(patch_json).unwrap();
        preserve_masked_notification_secrets(&mut patch_obj, current);
        let mut merged = build_merged_config(current, patch_obj).expect("merge");
        merged.refresh_encrypted_secrets().expect("refresh");
        merged
    }

    #[test]
    fn explicit_notification_secret_clear_wins_over_in_memory_ciphertext() {
        let current = config_with_notification_secrets("ntfy-secret", "bark-secret");
        assert!(current.notifications.ntfy.token_encrypted.is_some());
        assert!(current.notifications.bark.device_key_encrypted.is_some());

        let merged = merge_notifications_patch(
            &current,
            r#"{"notifications":{"ntfy":{"token":""},"bark":{"device_key":""}}}"#,
        );

        assert!(
            merged
                .notifications
                .ntfy
                .token
                .as_deref()
                .unwrap_or("")
                .is_empty(),
            "explicit clear must win"
        );
        assert!(
            merged.notifications.ntfy.token_encrypted.is_none(),
            "ciphertext must be cleared too (#521)"
        );
        assert!(merged
            .notifications
            .bark
            .device_key
            .as_deref()
            .unwrap_or("")
            .is_empty());
        assert!(merged.notifications.bark.device_key_encrypted.is_none());
    }

    #[test]
    fn unrelated_patch_preserves_notification_secrets() {
        // Compatibility merging must carry store-hydrated plaintext forward
        // even though it is intentionally absent from serialized JSON.
        let current = config_with_notification_secrets("ntfy-secret", "bark-secret");

        let merged =
            merge_notifications_patch(&current, r#"{"http_proxy":"http://example.invalid:8080"}"#);

        assert_eq!(
            merged.notifications.ntfy.token.as_deref(),
            Some("ntfy-secret"),
            "an unrelated settings PATCH must not lose the ntfy token"
        );
        assert!(merged.notifications.ntfy.token_encrypted.is_some());
        assert_eq!(
            merged.notifications.bark.device_key.as_deref(),
            Some("bark-secret"),
            "an unrelated settings PATCH must not lose the Bark device key"
        );
        assert!(merged.notifications.bark.device_key_encrypted.is_some());
    }

    #[test]
    fn masked_notification_secret_placeholder_preserves_value() {
        let current = config_with_notification_secrets("ntfy-secret", "bark-secret");

        let merged = merge_notifications_patch(
            &current,
            r#"{"notifications":{"ntfy":{"token":"****...****"},"bark":{"device_key":"****...****"}}}"#,
        );

        assert_eq!(
            merged.notifications.ntfy.token.as_deref(),
            Some("ntfy-secret")
        );
        assert!(merged.notifications.ntfy.token_encrypted.is_some());
        assert_eq!(
            merged.notifications.bark.device_key.as_deref(),
            Some("bark-secret")
        );
        assert!(merged.notifications.bark.device_key_encrypted.is_some());
    }

    #[test]
    fn new_notification_secret_value_replaces_and_encrypts() {
        let current = config_with_notification_secrets("ntfy-old", "bark-old");

        let merged = merge_notifications_patch(
            &current,
            r#"{"notifications":{"ntfy":{"token":"ntfy-new"},"bark":{"device_key":"bark-new"}}}"#,
        );

        assert_eq!(merged.notifications.ntfy.token.as_deref(), Some("ntfy-new"));
        assert!(merged.notifications.ntfy.token_encrypted.is_some());
        assert_eq!(
            merged.notifications.bark.device_key.as_deref(),
            Some("bark-new")
        );
        assert!(merged.notifications.bark.device_key_encrypted.is_some());
    }

    // ── #521: full-pipeline coverage for connect platform secrets ──────

    fn config_with_connect_platform(platform_type: &str, token: &str) -> Config {
        let mut config = Config::default();
        let platform: bamboo_config::ConnectPlatformConfig =
            serde_json::from_value(serde_json::json!({
                "type": platform_type,
                "token": token,
            }))
            .expect("valid platform");
        config.connect.platforms = vec![platform];
        config.refresh_encrypted_secrets().expect("refresh");
        config
    }

    fn merge_connect_patch(current: &Config, patch_json: &str) -> Config {
        let mut patch_obj: Map<String, Value> = serde_json::from_str(patch_json).unwrap();
        preserve_masked_connect_secrets(&mut patch_obj, current);
        let mut merged = build_merged_config(current, patch_obj).expect("merge");
        merged.refresh_encrypted_secrets().expect("refresh");
        merged
    }

    #[test]
    fn explicit_connect_token_clear_wins_over_in_memory_ciphertext() {
        let current = config_with_connect_platform("telegram", "tg-secret-token");
        assert!(current.connect.platforms[0].token_encrypted.is_some());

        let merged = merge_connect_patch(
            &current,
            r#"{"connect":{"platforms":[{"type":"telegram","token":""}]}}"#,
        );

        assert!(
            merged.connect.platforms[0]
                .token
                .as_deref()
                .unwrap_or("")
                .is_empty(),
            "explicit clear must win"
        );
        assert!(
            merged.connect.platforms[0].token_encrypted.is_none(),
            "ciphertext must be cleared too (#521)"
        );
    }

    #[test]
    fn explicit_connect_app_secret_clear_wins_over_in_memory_ciphertext() {
        let mut current = Config::default();
        let platform: bamboo_config::ConnectPlatformConfig =
            serde_json::from_value(serde_json::json!({
                "type": "feishu",
                "app_id": "cli_x",
                "app_secret": "feishu-secret",
            }))
            .expect("valid platform");
        current.connect.platforms = vec![platform];
        current.refresh_encrypted_secrets().expect("refresh");
        assert!(current.connect.platforms[0].app_secret_encrypted.is_some());

        let merged = merge_connect_patch(
            &current,
            r#"{"connect":{"platforms":[{"type":"feishu","app_id":"cli_x","app_secret":""}]}}"#,
        );

        assert!(
            merged.connect.platforms[0]
                .app_secret
                .as_deref()
                .unwrap_or("")
                .is_empty(),
            "explicit clear must win"
        );
        assert!(
            merged.connect.platforms[0].app_secret_encrypted.is_none(),
            "ciphertext must be cleared too (#521)"
        );
    }

    #[test]
    fn unrelated_patch_preserves_connect_token() {
        // Same NOTE as `unrelated_patch_preserves_notification_secrets`: connect
        // ciphertext is unconditionally recomputed by `refresh_encrypted_secrets`
        // on every write, so only plaintext survival + ciphertext presence are
        // asserted.
        let current = config_with_connect_platform("telegram", "tg-secret-token");

        let merged =
            merge_connect_patch(&current, r#"{"http_proxy":"http://example.invalid:8080"}"#);

        assert_eq!(
            merged.connect.platforms[0].token.as_deref(),
            Some("tg-secret-token"),
            "an unrelated settings PATCH must not lose the connect platform token"
        );
        assert!(merged.connect.platforms[0].token_encrypted.is_some());
    }

    #[test]
    fn masked_connect_token_placeholder_preserves_value() {
        let current = config_with_connect_platform("telegram", "tg-secret-token");

        let merged = merge_connect_patch(
            &current,
            r#"{"connect":{"platforms":[{"type":"telegram","token":"****...****"}]}}"#,
        );

        assert_eq!(
            merged.connect.platforms[0].token.as_deref(),
            Some("tg-secret-token")
        );
        assert!(merged.connect.platforms[0].token_encrypted.is_some());
    }

    #[test]
    fn new_connect_token_value_replaces_and_encrypts() {
        let current = config_with_connect_platform("telegram", "tg-old-token");

        let merged = merge_connect_patch(
            &current,
            r#"{"connect":{"platforms":[{"type":"telegram","token":"tg-new-token"}]}}"#,
        );

        assert_eq!(
            merged.connect.platforms[0].token.as_deref(),
            Some("tg-new-token")
        );
        assert!(merged.connect.platforms[0].token_encrypted.is_some());
    }

    // ── #505: RFC7386-style null-delete through the FULL production pipeline ──
    //
    // These mirror the existing `""`-clear tests above (same helpers, same
    // call order: preserve_masked_* → build_merged_config →
    // sync_provider_api_keys_encrypted_for_patch / refresh_encrypted_secrets)
    // but exercise a `null` clear instead, proving the new delete semantics
    // compose correctly with the #516/#521 secret machinery end-to-end, not
    // just at the `bamboo-config`-crate unit level.

    #[test]
    fn null_instance_api_key_clear_wins_over_in_memory_ciphertext() {
        // Same scenario as `explicit_instance_key_clear_wins_over_in_memory_ciphertext`
        // above, but the client sends `null` instead of `""`.
        let mut current = config_with_plaintext_only_instance("sk-old");
        current.refresh_encrypted_secrets().expect("refresh");
        assert!(
            current.provider_instances["uuid-1"]
                .api_key_encrypted
                .is_some(),
            "precondition: live config holds ciphertext"
        );

        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"provider_instances":{"uuid-1":{"api_key":null}}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);
        assert!(
            intents.provider_instances.contains("uuid-1"),
            "null must register as a clear intent, same as \"\""
        );

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        let instance = merged.provider_instances.get("uuid-1").expect("instance");
        assert!(instance.api_key.is_empty(), "null clear must win");
        assert!(
            instance.api_key_encrypted.is_none(),
            "ciphertext must be cleared too, not resurrected via hydration"
        );
    }

    #[test]
    fn null_deletes_a_whole_provider_instance_entry() {
        // The other half of #505: deleting an entire map entry (not just
        // clearing one field within it). Two instances exist; the patch
        // null-deletes one by id and must leave the other untouched.
        let mut current = config_with_plaintext_only_instance("sk-keep-me");
        let second: bamboo_config::ProviderInstanceConfig =
            serde_json::from_value(serde_json::json!({
                "provider_type": "anthropic",
                "label": "Delete Me",
            }))
            .expect("valid instance");
        current
            .provider_instances
            .insert("uuid-2".to_string(), second);

        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"provider_instances":{"uuid-2":null}}"#).unwrap();
        let intents = provider_api_key_intents(&patch);

        let mut merged = build_merged_config(&current, patch).expect("merge");
        sync_provider_api_keys_encrypted_for_patch(&mut merged, &intents).expect("sync");

        assert!(
            !merged.provider_instances.contains_key("uuid-2"),
            "the null-targeted instance must be gone"
        );
        assert_eq!(
            merged
                .provider_instances
                .get("uuid-1")
                .map(|i| &i.provider_type),
            Some(&"openai".to_string()),
            "the untouched sibling instance must survive"
        );
    }

    #[test]
    fn null_ntfy_token_clear_wins_over_in_memory_ciphertext() {
        // Same scenario as `explicit_notification_secret_clear_wins_over_in_memory_ciphertext`
        // above, but only ntfy is cleared, and via `null` rather than `""`.
        let current = config_with_notification_secrets("ntfy-secret", "bark-secret");

        let merged =
            merge_notifications_patch(&current, r#"{"notifications":{"ntfy":{"token":null}}}"#);

        assert!(
            merged
                .notifications
                .ntfy
                .token
                .as_deref()
                .unwrap_or("")
                .is_empty(),
            "null clear must win"
        );
        assert!(
            merged.notifications.ntfy.token_encrypted.is_none(),
            "ciphertext must be cleared too, not resurrected via hydration"
        );
        // Sibling secret domain (bark), untouched by the patch, must survive.
        assert_eq!(
            merged.notifications.bark.device_key.as_deref(),
            Some("bark-secret")
        );
        assert!(merged.notifications.bark.device_key_encrypted.is_some());
    }

    #[test]
    fn null_connect_token_clear_wins_over_in_memory_ciphertext() {
        let current = config_with_connect_platform("telegram", "tg-old-token");

        let merged = merge_connect_patch(
            &current,
            r#"{"connect":{"platforms":[{"type":"telegram","token":null}]}}"#,
        );

        assert!(
            merged.connect.platforms[0]
                .token
                .as_deref()
                .unwrap_or("")
                .is_empty(),
            "null clear must win"
        );
        assert!(
            merged.connect.platforms[0].token_encrypted.is_none(),
            "ciphertext must be cleared too, not resurrected via hydration"
        );
    }

    #[test]
    fn null_subagents_claude_code_binary_is_unset_and_does_not_crash_the_patch() {
        // The exact motivating case from issue #505, exercised through the
        // full `build_merged_config` pipeline (not just `deep_merge_json` in
        // isolation): an `Option<String>` field written once must become
        // un-settable via a later PATCH.
        let mut current = Config::default();
        current.subagents_mut().claude_code_binary = Some("/usr/local/bin/claude".to_string());
        current.subagents_mut().executor = Some("claude_code".to_string());

        let patch: Map<String, Value> =
            serde_json::from_str(r#"{"subagents":{"claude_code_binary":null}}"#).unwrap();
        let merged = build_merged_config(&current, patch).expect("merge must not error");

        assert_eq!(merged.subagents().claude_code_binary, None);
        // Sibling field untouched by the patch survives — proves this was a
        // surgical field-level delete, not a whole-subtree reset.
        assert_eq!(merged.subagents().executor, Some("claude_code".to_string()));
    }
}
