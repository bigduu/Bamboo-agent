//! Encryption, decryption, and hydration methods for [`Config`].
//!
//! These methods handle the in-memory hydration of encrypted credentials
//! (API keys, proxy auth, MCP secrets, env vars) and their re-encryption
//! before persisting to disk.

use crate::config_store::{invalid_config, invalid_if, RequiredConfig};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use super::{Config, ProxyAuth};
use crate::master_key::MasterKeyError;
use crate::patch::ProviderApiKeyIntents;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LegacyCredentialError {
    #[error(transparent)]
    MasterKey(#[from] MasterKeyError),
    #[error("legacy credential could not be decrypted")]
    DecryptionFailed,
    #[error("legacy proxy authentication is invalid")]
    InvalidProxyAuth,
}

impl LegacyCredentialError {
    pub fn code(self) -> &'static str {
        match self {
            Self::MasterKey(error) => error.code(),
            Self::DecryptionFailed => "legacy_decryption_failed",
            Self::InvalidProxyAuth => "invalid_legacy_proxy_auth",
        }
    }
}

pub(crate) fn legacy_crypto_store_error(
    error: anyhow::Error,
    invalid_message: impl FnOnce() -> String,
) -> crate::ConfigStoreError {
    match error.downcast_ref::<MasterKeyError>() {
        Some(error) => LegacyCredentialError::from(*error).into(),
        None => crate::ConfigStoreError::Validation(invalid_message()),
    }
}

pub(crate) fn decrypt_legacy_credential(ciphertext: &str) -> Result<String, LegacyCredentialError> {
    crate::encryption::decrypt(ciphertext).map_err(|error| {
        error
            .downcast_ref::<MasterKeyError>()
            .map_or(LegacyCredentialError::DecryptionFailed, |error| {
                (*error).into()
            })
    })
}

fn decrypt_legacy_proxy_auth(ciphertext: &str) -> Result<ProxyAuth, LegacyCredentialError> {
    let decrypted = decrypt_legacy_credential(ciphertext)?;
    serde_json::from_str(&decrypted).map_err(|_| LegacyCredentialError::InvalidProxyAuth)
}

pub(crate) fn hydrate_legacy_credential(
    plaintext: &mut String,
    ciphertext: Option<&str>,
) -> Result<(), LegacyCredentialError> {
    if plaintext.trim().is_empty() {
        if let Some(ciphertext) = ciphertext {
            *plaintext = decrypt_legacy_credential(ciphertext)?;
        }
    }
    Ok(())
}

trait CredentialResolver {
    fn resolve(
        &self,
        credential_ref: &crate::CredentialRef,
    ) -> crate::ConfigStoreResult<Option<crate::SecretValue>>;
}

impl CredentialResolver for crate::CredentialStore {
    fn resolve(
        &self,
        credential_ref: &crate::CredentialRef,
    ) -> crate::ConfigStoreResult<Option<crate::SecretValue>> {
        crate::CredentialStore::resolve(self, credential_ref)
    }
}

impl CredentialResolver for crate::credential_store::CredentialDocumentLkg {
    fn resolve(
        &self,
        credential_ref: &crate::CredentialRef,
    ) -> crate::ConfigStoreResult<Option<crate::SecretValue>> {
        self.resolve(credential_ref)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AccessVerifierRecord {
    pub hash: String,
    pub salt: String,
}

pub fn access_password_credential_ref() -> crate::ConfigStoreResult<crate::CredentialRef> {
    crate::credential_ref("access", "root", "password_verifier")
}

pub fn access_device_credential_ref(
    device_id: &str,
) -> crate::ConfigStoreResult<crate::CredentialRef> {
    crate::credential_ref("access", device_id, "device_token_verifier")
}

pub(crate) fn encode_access_verifier(hash: &str, salt: &str) -> crate::ConfigStoreResult<String> {
    validate_access_verifier(hash, salt)?;
    serde_json::to_string(&AccessVerifierRecord {
        hash: hash.to_string(),
        salt: salt.to_string(),
    })
    .map_err(Into::into)
}

fn validate_access_verifier(hash: &str, salt: &str) -> crate::ConfigStoreResult<()> {
    invalid_if(
        hash.len() != 64
            || !hash.bytes().all(|byte| byte.is_ascii_hexdigit())
            || salt.is_empty()
            || !salt.len().is_multiple_of(2)
            || !salt.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "access-control verifier is invalid",
    )
}

pub(crate) fn decode_access_verifier(
    secret: &str,
) -> crate::ConfigStoreResult<AccessVerifierRecord> {
    let record: AccessVerifierRecord = serde_json::from_str(secret)
        .map_err(|_| invalid_config("access-control verifier credential is invalid"))?;
    validate_access_verifier(&record.hash, &record.salt)?;
    Ok(record)
}

fn hydrate_header_credentials(
    resolver: &impl CredentialResolver,
    headers: &mut [bamboo_domain::mcp_config::HeaderConfig],
) -> crate::ConfigStoreResult<()> {
    for header in headers {
        if !header.value.is_empty() {
            continue;
        }
        let Some(raw_reference) = header.credential_ref.as_ref() else {
            continue;
        };
        let reference = crate::CredentialRef::parse(raw_reference.clone())?;
        header.value = resolver
            .resolve(&reference)?
            .required("referenced MCP credential is unavailable")?
            .expose()
            .to_string();
    }
    Ok(())
}

impl crate::BrokerClientConfig {
    /// Resolve an external broker bearer-token reference into runtime-only
    /// plaintext. A configured reference that is missing or unreadable fails
    /// closed so startup never silently dials the broker unauthenticated.
    pub fn hydrate_credential_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> crate::ConfigStoreResult<()> {
        self.token_encrypted = None;
        let Some(reference) = self.credential_ref.as_ref() else {
            invalid_if(
                self.configured,
                "configured broker credential reference is missing",
            )?;
            self.token.clear();
            return Ok(());
        };
        match crate::CredentialStore::open(data_dir).resolve(reference)? {
            Some(secret) => {
                self.token = secret.expose().to_string();
                self.configured = true;
                Ok(())
            }
            None => Err(invalid_config(
                "referenced broker credential is unavailable",
            )),
        }
    }
}

/// Borrow a secret in place. Its durable reference and configured flag must
/// travel with the two transient values, including during legacy migration.
pub(crate) struct CredentialField<'a> {
    pub(crate) key: &'static str,
    plaintext: &'a mut Option<String>,
    pub(crate) ciphertext: &'a mut Option<String>,
    pub(crate) reference: &'a mut Option<crate::CredentialRef>,
    pub(crate) configured: &'a mut bool,
}

impl CredentialField<'_> {
    pub(crate) fn value(&self) -> Option<&str> {
        self.plaintext
            .as_deref()
            .and_then(bamboo_domain::trim_nonempty)
    }

    pub(crate) fn clear_if_requested(self, intent: bool) {
        if intent && self.value().is_none() {
            *self.ciphertext = None;
        }
    }

    fn decrypt_legacy(self, label: impl std::fmt::Display) {
        if self.value().is_some() {
            return;
        }
        if let Some(encrypted) = self.ciphertext.as_deref() {
            match crate::encryption::decrypt(encrypted) {
                Ok(value) => *self.plaintext = Some(value),
                Err(e) => tracing::warn!("Failed to decrypt {label}: {e}"),
            }
        }
    }

    fn refresh_legacy(self, label: impl std::fmt::Display) -> Result<()> {
        if self.reference.is_some() {
            *self.ciphertext = None;
        } else if let Some(value) = self.value() {
            *self.ciphertext = Some(
                crate::encryption::encrypt(value)
                    .with_context(|| format!("Failed to encrypt {label}"))?,
            );
        }
        Ok(())
    }

    pub(crate) fn clear_values(self) {
        *self.plaintext = None;
        *self.ciphertext = None;
    }
}

fn notification_secret_label(channel: &str) -> &'static str {
    if channel == "ntfy" {
        "ntfy token"
    } else {
        "Bark device key"
    }
}

impl crate::NotificationsConfig {
    pub(crate) fn credentials_mut(&mut self) -> [(&'static str, CredentialField<'_>); 2] {
        [
            (
                "ntfy",
                CredentialField {
                    key: "token",
                    plaintext: &mut self.ntfy.token,
                    ciphertext: &mut self.ntfy.token_encrypted,
                    reference: &mut self.ntfy.credential_ref,
                    configured: &mut self.ntfy.configured,
                },
            ),
            (
                "bark",
                CredentialField {
                    key: "device_key",
                    plaintext: &mut self.bark.device_key,
                    ciphertext: &mut self.bark.device_key_encrypted,
                    reference: &mut self.bark.credential_ref,
                    configured: &mut self.bark.configured,
                },
            ),
        ]
    }
}

impl crate::ConnectPlatformConfig {
    pub(crate) fn credentials_mut(&mut self) -> (&str, [CredentialField<'_>; 2]) {
        (
            &self.platform_type,
            [
                CredentialField {
                    key: "token",
                    plaintext: &mut self.token,
                    ciphertext: &mut self.token_encrypted,
                    reference: &mut self.token_credential_ref,
                    configured: &mut self.token_configured,
                },
                CredentialField {
                    key: "app_secret",
                    plaintext: &mut self.app_secret,
                    ciphertext: &mut self.app_secret_encrypted,
                    reference: &mut self.app_secret_credential_ref,
                    configured: &mut self.app_secret_configured,
                },
            ],
        )
    }
}

impl Config {
    /// Resolve one section against the caller's immutable credential generation.
    /// Snapshot reads never accept legacy in-memory Connect values.
    pub(crate) fn hydrate_section_from_snapshot(
        &mut self,
        section: crate::SectionId,
        snapshot: &crate::credential_store::CredentialDocumentLkg,
    ) -> crate::ConfigStoreResult<()> {
        use crate::SectionId;
        match section {
            SectionId::Core => self.hydrate_proxy_auth_from_resolver(snapshot),
            SectionId::Providers => self.hydrate_provider_credentials_from_resolver(snapshot),
            SectionId::Mcp => self.hydrate_mcp_credentials_from_resolver(snapshot),
            SectionId::Env => self.hydrate_env_var_credentials_from_resolver(snapshot),
            SectionId::Notifications => {
                self.hydrate_notification_credentials_from_resolver(snapshot)
            }
            SectionId::Connect => self.hydrate_connect_credentials_from_resolver(snapshot, false),
            SectionId::AccessControl => {
                self.hydrate_access_control_credentials_from_resolver(snapshot)
            }
            SectionId::ClusterFabric => self.hydrate_cluster_credentials_from_snapshot(snapshot),
            _ => Err(invalid_config(
                "section does not consume runtime credentials",
            )),
        }
    }

    // ── Proxy auth ─────────────────────────────────────────────────────

    fn legacy_proxy_auth_ciphertext(&self) -> Option<&str> {
        self.proxy_auth_encrypted
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                ["https_proxy_auth_encrypted", "http_proxy_auth_encrypted"]
                    .into_iter()
                    .filter_map(|field| self.extra.get(field)?.as_str())
                    .map(str::trim)
                    .find(|value| !value.is_empty())
            })
    }

    /// Hydrate legacy proxy authentication, preserving the original fields on failure.
    pub fn hydrate_proxy_auth_from_encrypted(&mut self) -> Result<(), LegacyCredentialError> {
        if self.proxy_auth_credential_ref.is_some() || self.proxy_auth.is_some() {
            return Ok(());
        }
        let Some(ciphertext) = self.legacy_proxy_auth_ciphertext() else {
            return Ok(());
        };
        let auth = decrypt_legacy_proxy_auth(ciphertext)?;
        if self.proxy_auth_encrypted.as_deref() != Some(ciphertext) {
            self.proxy_auth_encrypted = Some(ciphertext.to_owned());
        }
        self.proxy_auth = Some(auth);
        self.extra.remove("http_proxy_auth_encrypted");
        self.extra.remove("https_proxy_auth_encrypted");
        Ok(())
    }

    pub(crate) fn ensure_proxy_auth_isolated(&self) -> Result<()> {
        if self.proxy_auth_credential_ref.is_some() {
            return Ok(());
        }
        let legacy = self.legacy_proxy_auth_ciphertext();
        if self.proxy_auth.is_none() {
            if let Some(ciphertext) = legacy {
                decrypt_legacy_proxy_auth(ciphertext)?;
            }
        }
        if self.proxy_auth.is_some() || self.proxy_auth_encrypted.is_some() || legacy.is_some() {
            anyhow::bail!(
                "proxy auth requires the isolated credential transaction before persistence"
            );
        }
        Ok(())
    }

    /// Refresh `proxy_auth_encrypted` from the current in-memory `proxy_auth`.
    ///
    /// This is used both when persisting the config to disk and when generating
    /// API responses that should never include plaintext proxy credentials.
    pub fn refresh_proxy_auth_encrypted(&mut self) -> Result<()> {
        if self.proxy_auth_credential_ref.is_some() {
            self.proxy_auth_encrypted = None;
            return Ok(());
        }
        // An unhydrated legacy proxy secret remains present until the explicit
        // credential transaction replaces or clears it.
        let Some(auth) = self.proxy_auth.as_ref() else {
            return Ok(());
        };

        let auth_str = serde_json::to_string(auth).context("Failed to serialize proxy auth")?;
        let encrypted =
            crate::encryption::encrypt(&auth_str).context("Failed to encrypt proxy auth")?;
        self.proxy_auth_encrypted = Some(encrypted);
        Ok(())
    }

    /// Hydrate proxy authentication from its isolated credential-store entry.
    /// The stored secret is the JSON representation of [`crate::ProxyAuth`].
    pub fn hydrate_proxy_auth_from_store(&mut self, data_dir: &std::path::Path) -> Result<()> {
        let store = crate::CredentialStore::open(data_dir);
        self.hydrate_proxy_auth_from_resolver(&store)
            .map_err(anyhow::Error::from)
    }

    fn hydrate_proxy_auth_from_resolver(
        &mut self,
        resolver: &impl CredentialResolver,
    ) -> crate::ConfigStoreResult<()> {
        let Some(reference) = self.proxy_auth_credential_ref.as_ref() else {
            return Ok(());
        };
        let value = resolver.resolve(reference)?;
        let Some(value) = value else {
            self.proxy_auth = None;
            return Ok(());
        };
        self.proxy_auth = Some(
            serde_json::from_str(value.expose())
                .map_err(|_| invalid_config("proxy auth credential is invalid"))?,
        );
        self.proxy_auth_encrypted = None;
        Ok(())
    }

    // ── Provider API keys ──────────────────────────────────────────────

    /// Hydrate independent built-in keys and return the first legacy read failure.
    pub fn hydrate_provider_api_keys_from_encrypted(
        &mut self,
    ) -> Result<(), LegacyCredentialError> {
        let mut result = Ok(());
        for key in self.providers.builtin_keys_mut() {
            if key.reference.is_none() {
                result = result.and(hydrate_legacy_credential(
                    key.plaintext,
                    key.ciphertext.as_deref(),
                ));
            }
        }
        result
    }

    /// Load usable legacy secrets while keeping metadata available for repair.
    pub fn hydrate_legacy_provider_and_proxy_credentials(&mut self) {
        for (domain, result) in [
            ("proxy", self.hydrate_proxy_auth_from_encrypted()),
            ("provider", self.hydrate_provider_api_keys_from_encrypted()),
            (
                "provider_instance",
                self.hydrate_provider_instance_api_keys_from_encrypted(),
            ),
        ] {
            if let Err(error) = result {
                tracing::warn!(
                    domain,
                    category = error.code(),
                    "legacy credential unavailable"
                );
            }
        }
    }

    /// Resolve built-in provider and provider-instance credential references
    /// after legacy ciphertext hydration. Existing in-memory values (notably
    /// environment overrides) retain precedence.
    pub fn hydrate_provider_credentials_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> crate::ConfigStoreResult<()> {
        let store = crate::CredentialStore::open(data_dir);
        self.hydrate_provider_credentials_from_resolver(&store)
    }

    fn hydrate_provider_credentials_from_resolver(
        &mut self,
        resolver: &impl CredentialResolver,
    ) -> crate::ConfigStoreResult<()> {
        let hydrate = |key: &mut String,
                       reference: Option<&crate::CredentialRef>|
         -> crate::ConfigStoreResult<()> {
            if key.trim().is_empty() {
                if let Some(reference) = reference {
                    *key = resolver
                        .resolve(reference)?
                        .required("referenced provider credential is unavailable")?
                        .expose()
                        .to_string();
                }
            }
            Ok(())
        };
        for key in self.providers.builtin_keys_mut() {
            hydrate(key.plaintext, key.reference.as_ref())?;
        }
        for instance in self.provider_instances.values_mut() {
            hydrate(&mut instance.api_key, instance.credential_ref.as_ref())?;
        }
        Ok(())
    }

    /// Refresh only keys explicitly named in the patch, in intent order.
    /// A blank key clears old ciphertext here. An ordinary save must instead
    /// preserve it when legacy decryption failed (#268).
    pub fn sync_provider_api_keys_encrypted_for_patch(
        &mut self,
        intents: &ProviderApiKeyIntents,
    ) -> Result<()> {
        fn encrypted(key: &str, context: &str) -> Result<Option<String>> {
            bamboo_domain::trim_nonempty(key)
                .map(crate::encryption::encrypt)
                .transpose()
                .with_context(|| context.to_owned())
        }

        for name in &intents.providers {
            let Some((_, Some(key))) = self
                .providers
                .builtin_key_slots()
                .into_iter()
                .find(|(alias, _)| *alias == name)
            else {
                continue;
            };
            // An explicit clear can restore an environment override in memory.
            // Never persist that runtime-only value (#253, #373).
            if !key.from_env {
                *key.ciphertext = encrypted(key.plaintext, key.encryption_error)?;
            }
        }
        for id in &intents.provider_instances {
            if let Some(instance) = self.provider_instances.get_mut(id) {
                instance.api_key_encrypted = encrypted(
                    &instance.api_key,
                    "Failed to encrypt provider instance api_key",
                )?;
            }
        }
        Ok(())
    }

    pub fn refresh_provider_api_keys_encrypted(&mut self) -> Result<()> {
        // Env-injected keys (`api_key_from_env`) are runtime-only: leave
        // `api_key_encrypted` untouched so they're never baked into config.json
        // on save (which would otherwise persist the secret even after the env
        // var is removed). (#253)
        for key in self.providers.builtin_keys_mut() {
            if key.reference.is_some() {
                *key.ciphertext = None;
            } else if !key.from_env {
                // A missing plaintext may reflect a failed legacy decryption.
                // Preserve the original ciphertext on unrelated saves (#268).
                if let Some(value) = bamboo_domain::trim_nonempty(key.plaintext) {
                    *key.ciphertext =
                        Some(crate::encryption::encrypt(value).context(key.encryption_error)?);
                }
            }
        }
        Ok(())
    }

    // ── Provider instance API keys ─────────────────────────────────────

    /// Hydrate independent instance keys and return the first legacy read failure.
    pub fn hydrate_provider_instance_api_keys_from_encrypted(
        &mut self,
    ) -> Result<(), LegacyCredentialError> {
        let mut result = Ok(());
        for instance in self.provider_instances.values_mut() {
            if instance.credential_ref.is_none() {
                result = result.and(hydrate_legacy_credential(
                    &mut instance.api_key,
                    instance.api_key_encrypted.as_deref(),
                ));
            }
        }
        result
    }

    /// Re-encrypt all provider instance API keys and write back to
    /// `api_key_encrypted`. Used before persisting to disk.
    pub fn refresh_provider_instance_api_keys_encrypted(&mut self) -> Result<()> {
        for (id, instance) in self.provider_instances.iter_mut() {
            if instance.credential_ref.is_some()
                || crate::provider_instance_api_key_from_env(instance)
            {
                // Runtime environment keys are never converted into durable
                // ciphertext. The metadata marker is enough to re-inject the
                // standard provider env var after the next restart.
                instance.api_key_encrypted = None;
                continue;
            }
            let api_key = instance.api_key.trim();
            // Empty plaintext → preserve existing ciphertext (see
            // refresh_provider_api_keys_encrypted). #268.
            if !api_key.is_empty() {
                instance.api_key_encrypted = Some(crate::encryption::encrypt(api_key).context(
                    format!("Failed to encrypt api_key for provider instance '{}'", id),
                )?);
            }
        }
        Ok(())
    }

    /// Ref-backed provider instances are the only representation permitted in
    /// ordinary config documents. Callers that introduce or clear an instance
    /// key must use the recoverable credential transaction first.
    pub fn ensure_provider_instance_credentials_isolated(&mut self) -> Result<()> {
        for (id, instance) in &mut self.provider_instances {
            if instance.credential_ref.is_some()
                || crate::provider_instance_api_key_from_env(instance)
            {
                instance.api_key_encrypted = None;
                continue;
            }
            if !instance.api_key.trim().is_empty() || instance.api_key_encrypted.is_some() {
                anyhow::bail!(
                    "provider instance '{id}' secret requires credential transaction before persistence"
                );
            }
        }
        Ok(())
    }

    // ── MCP secrets ────────────────────────────────────────────────────

    pub fn hydrate_mcp_secrets_from_encrypted(&mut self) {
        for server in self.mcp.servers.iter_mut() {
            match &mut server.transport {
                bamboo_domain::mcp_config::TransportConfig::Stdio(stdio) => {
                    if stdio.env_encrypted.is_empty() {
                        continue;
                    }

                    // Avoid borrow-checker gymnastics by iterating a cloned map.
                    for (key, encrypted) in stdio.env_encrypted.clone() {
                        let should_hydrate =
                            stdio.env.get(&key).is_none_or(|v| v.trim().is_empty());
                        if !should_hydrate {
                            continue;
                        }

                        match crate::encryption::decrypt(&encrypted) {
                            Ok(value) => {
                                stdio.env.insert(key, value);
                            }
                            Err(e) => tracing::warn!("Failed to decrypt MCP stdio env var: {}", e),
                        }
                    }
                }
                bamboo_domain::mcp_config::TransportConfig::StreamableHttp(sh) => {
                    for header in sh.headers.iter_mut() {
                        if !header.value.trim().is_empty() {
                            continue;
                        }
                        let Some(encrypted) = header.value_encrypted.as_deref() else {
                            continue;
                        };
                        match crate::encryption::decrypt(encrypted) {
                            Ok(value) => header.value = value,
                            Err(e) => {
                                tracing::warn!(
                                    "Failed to decrypt MCP StreamableHTTP header value: {}",
                                    e
                                )
                            }
                        }
                    }
                }
            }
        }
    }

    /// Resolve MCP env/header references without exposing credential values to
    /// serialization or debug output.
    pub fn hydrate_mcp_credentials_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> crate::ConfigStoreResult<()> {
        let store = crate::CredentialStore::open(data_dir);
        self.hydrate_mcp_credentials_from_resolver(&store)
    }

    fn hydrate_mcp_credentials_from_resolver(
        &mut self,
        resolver: &impl CredentialResolver,
    ) -> crate::ConfigStoreResult<()> {
        for server in &mut self.mcp.servers {
            match &mut server.transport {
                bamboo_domain::mcp_config::TransportConfig::Stdio(stdio) => {
                    for (name, raw_reference) in &stdio.env_credential_refs {
                        if stdio.env.get(name).is_some_and(|value| !value.is_empty()) {
                            continue;
                        }
                        let reference = crate::CredentialRef::parse(raw_reference.clone())?;
                        let secret = resolver
                            .resolve(&reference)?
                            .required("referenced MCP credential is unavailable")?;
                        stdio.env.insert(name.clone(), secret.expose().to_string());
                    }
                }
                bamboo_domain::mcp_config::TransportConfig::StreamableHttp(config) => {
                    hydrate_header_credentials(resolver, &mut config.headers)?;
                }
            }
        }
        Ok(())
    }

    pub fn refresh_mcp_secrets_encrypted(&mut self) -> Result<()> {
        for server in self.mcp.servers.iter_mut() {
            match &mut server.transport {
                bamboo_domain::mcp_config::TransportConfig::Stdio(stdio) => {
                    stdio.env_encrypted.clear();
                    for (key, value) in &stdio.env {
                        let encrypted = crate::encryption::encrypt(value).with_context(|| {
                            format!("Failed to encrypt MCP stdio env var '{key}'")
                        })?;
                        stdio.env_encrypted.insert(key.clone(), encrypted);
                    }
                }
                bamboo_domain::mcp_config::TransportConfig::StreamableHttp(sh) => {
                    for header in sh.headers.iter_mut() {
                        let configured = !header.value.trim().is_empty();
                        header.value_encrypted = if !configured {
                            None
                        } else {
                            Some(crate::encryption::encrypt(&header.value).with_context(|| {
                                format!(
                                    "Failed to encrypt MCP StreamableHTTP header '{}'",
                                    header.name
                                )
                            })?)
                        };
                    }
                }
            }
        }

        Ok(())
    }

    /// Project credential-ref-backed MCP runtime values to the root disk DTO.
    /// Public serialization remains compatibility-oriented, but config.json
    /// must never duplicate either hydrated plaintext or legacy ciphertext
    /// once the isolated credential store is authoritative.
    pub fn sanitize_mcp_credential_refs_for_disk(&mut self) {
        for server in &mut self.mcp.servers {
            match &mut server.transport {
                bamboo_domain::mcp_config::TransportConfig::Stdio(stdio) => {
                    for name in stdio.env_credential_refs.keys() {
                        stdio.env.remove(name);
                        stdio.env_encrypted.remove(name);
                    }
                }
                bamboo_domain::mcp_config::TransportConfig::StreamableHttp(config) => {
                    for header in &mut config.headers {
                        if header.credential_ref.is_some() {
                            header.value.clear();
                            header.value_encrypted = None;
                        }
                    }
                }
            }
        }
    }

    // ── Env vars encryption ────────────────────────────────────────────

    /// Decrypt secret env vars into in-memory plaintext after loading config.
    pub fn hydrate_env_vars_from_encrypted(&mut self) {
        for entry in &mut self.env_vars {
            if !entry.secret {
                continue;
            }
            if !entry.value.trim().is_empty() {
                // Already has plaintext (e.g. in-memory update).
                continue;
            }
            let Some(encrypted) = &entry.value_encrypted else {
                continue;
            };
            match crate::encryption::decrypt(encrypted) {
                Ok(value) => entry.value = value,
                Err(e) => tracing::warn!("Failed to decrypt env var '{}': {}", entry.name, e),
            }
        }
    }

    /// Resolve secret env values from the isolated credential store. A
    /// configured reference must resolve; silently publishing an empty value
    /// would make Bash/session behavior diverge from durable metadata.
    pub fn hydrate_env_var_credentials_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> crate::ConfigStoreResult<()> {
        let store = crate::CredentialStore::open(data_dir);
        self.hydrate_env_var_credentials_from_resolver(&store)
    }

    fn hydrate_env_var_credentials_from_resolver(
        &mut self,
        resolver: &impl CredentialResolver,
    ) -> crate::ConfigStoreResult<()> {
        for entry in &mut self.env_vars {
            if !entry.secret {
                entry.credential_ref = None;
                entry.configured = !entry.value.is_empty();
                continue;
            }
            let Some(reference) = entry.credential_ref.as_ref() else {
                entry.configured = false;
                continue;
            };
            match resolver.resolve(reference)? {
                Some(secret) => {
                    entry.value = secret.expose().to_string();
                    entry.configured = true;
                }
                None if entry.configured => {
                    return Err(invalid_config("referenced env credential is unavailable"));
                }
                None => {
                    entry.value.clear();
                }
            }
        }
        Ok(())
    }

    /// Re-encrypt secret env vars before persisting to disk.
    pub fn refresh_env_vars_encrypted(&mut self) -> Result<()> {
        for entry in &mut self.env_vars {
            if entry.secret && entry.credential_ref.is_some() {
                entry.value_encrypted = None;
            } else if entry.secret && !entry.value.trim().is_empty() {
                entry.value_encrypted = Some(
                    crate::encryption::encrypt(&entry.value)
                        .with_context(|| format!("Failed to encrypt env var '{}'", entry.name))?,
                );
            } else if !entry.secret {
                entry.value_encrypted = None;
            }
        }
        Ok(())
    }

    /// Clear plaintext values for secrets before serialization to disk.
    pub fn sanitize_env_vars_for_disk(&mut self) {
        for entry in &mut self.env_vars {
            if entry.secret {
                entry.value = String::new();
                entry.value_encrypted = None;
            } else {
                entry.credential_ref = None;
                entry.configured = !entry.value.is_empty();
            }
        }
    }

    // ── Broker client token encryption ─────────────────────────────────

    /// Decrypt the broker token into in-memory plaintext after loading config.
    pub fn hydrate_broker_token_from_encrypted(&mut self) {
        let Some(broker) = self.subagents.broker.as_mut() else {
            return;
        };
        if !broker.token.trim().is_empty() {
            return; // already has plaintext
        }
        if let Some(encrypted) = &broker.token_encrypted {
            match crate::encryption::decrypt(encrypted) {
                Ok(value) => broker.token = value,
                Err(e) => tracing::warn!("Failed to decrypt broker token: {}", e),
            }
        }
    }

    /// Re-encrypt the broker token before persisting to disk.
    pub fn refresh_broker_token_encrypted(&mut self) -> Result<()> {
        let Some(broker) = self.subagents.broker.as_mut() else {
            return Ok(());
        };
        if broker.token.trim().is_empty() {
            // Keep any existing ciphertext (a redacted round-trip never re-sends it).
            return Ok(());
        }
        broker.token_encrypted = Some(
            crate::encryption::encrypt(&broker.token).context("Failed to encrypt broker token")?,
        );
        Ok(())
    }

    /// Clear the plaintext broker token before serialization to disk.
    pub fn sanitize_broker_token_for_disk(&mut self) {
        if let Some(broker) = self.subagents.broker.as_mut() {
            broker.token = String::new();
        }
    }

    // ── Notification channel secrets (ntfy token, Bark device key) ─────

    /// Decrypt legacy notification-channel ciphertext into memory so the
    /// credential migration can move it into the isolated store. New writes
    /// never serialize these ciphertext fields.
    pub fn hydrate_notifications_from_encrypted(&mut self) {
        for (channel, field) in self.notifications.credentials_mut() {
            field.decrypt_legacy(notification_secret_label(channel));
        }
    }

    /// Resolve notification channel credentials after legacy migration. A
    /// configured reference must resolve; callers treat any failure as a
    /// fail-closed notification configuration instead of silently disabling
    /// authentication for a protected endpoint.
    pub fn hydrate_notification_credentials_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> crate::ConfigStoreResult<()> {
        let store = crate::CredentialStore::open(data_dir);
        self.hydrate_notification_credentials_from_resolver(&store)
    }

    fn hydrate_notification_credentials_from_resolver(
        &mut self,
        resolver: &impl CredentialResolver,
    ) -> crate::ConfigStoreResult<()> {
        let reference_counts = crate::credential_store::config_credential_ref_counts(self)?;
        let channels = self.notifications.credentials_mut();
        // Validate both channels before publishing either value.
        for reference in channels
            .iter()
            .filter_map(|(_, field)| field.reference.as_ref())
        {
            invalid_if(
                reference_counts.get(reference).copied() != Some(1),
                "notification credential reference is shared by another config consumer",
            )?;
        }
        for (channel, field) in channels {
            let name = if channel == "bark" { "Bark" } else { channel };
            if let Some(reference) = field.reference.as_ref() {
                match resolver.resolve(reference)? {
                    Some(secret) => {
                        *field.plaintext = Some(secret.expose().to_string());
                        *field.configured = true;
                    }
                    None if *field.configured => {
                        return Err(invalid_config(format!(
                            "referenced {name} credential is unavailable"
                        )))
                    }
                    None => *field.plaintext = None,
                }
            } else if *field.configured {
                return Err(invalid_config(format!(
                    "configured {name} credential reference is missing"
                )));
            }
        }
        Ok(())
    }

    /// Maintain legacy in-memory ciphertext compatibility until credential
    /// migration runs. New writes sanitize these fields and persist only a
    /// credential reference plus configured metadata.
    pub fn refresh_notifications_encrypted(&mut self) -> Result<()> {
        for (channel, field) in self.notifications.credentials_mut() {
            if field.reference.is_some() {
                *field.configured |= field.value().is_some();
            }
            field.refresh_legacy(notification_secret_label(channel))?;
        }
        Ok(())
    }

    /// Clear notification plaintext and legacy ciphertext before ordinary
    /// root serialization. Only credential references and configured metadata
    /// may leave the process.
    pub fn sanitize_notifications_for_disk(&mut self) {
        for (_, field) in self.notifications.credentials_mut() {
            field.clear_values();
        }
    }

    // ── bamboo-connect platform tokens (Telegram bot token, etc.) ───────

    /// Decrypt every configured platform's token (and Feishu `app_secret`)
    /// into in-memory plaintext after loading config. Mirrors
    /// [`Config::hydrate_notifications_from_encrypted`]: both fields are
    /// `#[serde(skip_serializing)]` (never on disk), so this is the only way
    /// they get populated after a fresh load.
    pub fn hydrate_connect_platform_tokens_from_encrypted(&mut self) {
        for platform in &mut self.connect.platforms {
            let (platform_type, fields) = platform.credentials_mut();
            for field in fields {
                let key = field.key;
                field.decrypt_legacy(format_args!("connect platform '{platform_type}' {key}"));
            }
        }
    }

    /// Resolve bamboo-connect token/app-secret references from the isolated
    /// credential store. A configured reference is fail-closed: publishing an
    /// empty credential would make the bridge appear live while authentication
    /// is guaranteed to fail.
    pub fn hydrate_connect_credentials_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> crate::ConfigStoreResult<()> {
        let store = crate::CredentialStore::open(data_dir);
        let allow_legacy_runtime_value = !crate::modular_authority_boundary_present(data_dir)?;
        self.hydrate_connect_credentials_from_resolver(&store, allow_legacy_runtime_value)
    }

    fn hydrate_connect_credentials_from_resolver(
        &mut self,
        resolver: &impl CredentialResolver,
        allow_legacy_runtime_value: bool,
    ) -> crate::ConfigStoreResult<()> {
        for platform in &mut self.connect.platforms {
            let (_, fields) = platform.credentials_mut();
            for field in fields {
                hydrate_optional_connect_secret(
                    resolver,
                    field.reference.as_ref(),
                    *field.configured,
                    field.plaintext,
                    allow_legacy_runtime_value,
                )?;
            }
            platform.token_encrypted = None;
            platform.app_secret_encrypted = None;
        }
        Ok(())
    }

    /// Resolve password/device verifier records from the isolated credential
    /// store. Any configured-but-unavailable record fails closed for the whole
    /// access domain so middleware never silently weakens authentication.
    pub fn hydrate_access_control_credentials_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> crate::ConfigStoreResult<()> {
        let store = crate::CredentialStore::open(data_dir);
        self.hydrate_access_control_credentials_from_resolver(&store)
    }

    fn hydrate_access_control_credentials_from_resolver(
        &mut self,
        resolver: &impl CredentialResolver,
    ) -> crate::ConfigStoreResult<()> {
        let Some(access) = self.access_control.as_mut() else {
            return Ok(());
        };
        match access.password_credential_ref.as_ref() {
            Some(reference) => {
                invalid_if(
                    reference != &access_password_credential_ref()? || !access.password_configured,
                    "access-control password credential metadata is invalid",
                )?;
                let secret = resolver
                    .resolve(reference)?
                    .required("access-control password verifier is unavailable")?;
                let record = decode_access_verifier(secret.expose())?;
                access.password_hash = Some(record.hash);
                access.password_salt = Some(record.salt);
            }
            None if access.password_configured || access.password_enabled => {
                return Err(invalid_config(
                    "access-control password verifier metadata is incomplete",
                ));
            }
            None => {
                access.password_hash = None;
                access.password_salt = None;
            }
        }
        for device in &mut access.devices {
            let reference = device
                .token_credential_ref
                .as_ref()
                .required("access-control device verifier metadata is incomplete")?;
            invalid_if(
                reference != &access_device_credential_ref(&device.device_id)?
                    || !device.token_configured,
                "access-control device credential metadata is invalid",
            )?;
            let secret = resolver
                .resolve(reference)?
                .required("access-control device verifier is unavailable")?;
            let record = decode_access_verifier(secret.expose())?;
            device.token_hash = record.hash;
            device.token_salt = record.salt;
        }
        Ok(())
    }

    pub fn clear_access_control_runtime_verifiers(&mut self) {
        if let Some(access) = self.access_control.as_mut() {
            access.password_hash = None;
            access.password_salt = None;
            for device in &mut access.devices {
                device.token_hash.clear();
                device.token_salt.clear();
            }
        }
    }

    /// Remove runtime verifier material from the durable access projection.
    pub fn sanitize_access_control_for_disk(&mut self) {
        self.clear_access_control_runtime_verifiers();
    }

    /// Re-encrypt every configured platform's token (and Feishu `app_secret`)
    /// from current in-memory plaintext before persisting to disk. Mirrors
    /// [`Config::refresh_notifications_encrypted`]: an empty/absent plaintext
    /// leaves any existing ciphertext intact (a redacted round-trip where the
    /// client never re-sent the secret keeps it).
    pub fn refresh_connect_platform_tokens_encrypted(&mut self) -> Result<()> {
        for platform in &mut self.connect.platforms {
            let (platform_type, fields) = platform.credentials_mut();
            for field in fields {
                let key = field.key;
                field.refresh_legacy(format_args!("connect platform '{platform_type}' {key}"))?;
            }
        }
        Ok(())
    }

    /// Remove runtime plaintext and legacy ciphertext from the durable connect
    /// projection. Only stable refs and configured metadata remain.
    pub fn sanitize_connect_credentials_for_disk(&mut self) {
        for platform in &mut self.connect.platforms {
            let (_, fields) = platform.credentials_mut();
            for field in fields {
                field.clear_values();
            }
        }
    }

    /// Restore env-sourced provider `api_key`s that a serde round-trip dropped.
    ///
    /// `api_key` is `#[serde(skip_serializing)]`, so serializing `previous` and
    /// deserializing it back — as the settings-PATCH merge in
    /// `config_manager::build_merged_config` does — loses every provider's
    /// plaintext key. `hydrate_provider_api_keys_from_encrypted` then restores
    /// only keys that have a persisted ciphertext, which an env-injected key
    /// never has (that's the #253 design). Without this, a PATCH to ANY provider
    /// setting silently blanks the live env-sourced key of every OTHER provider
    /// until the process restarts.
    ///
    /// Copies the key back from `previous` for each provider still flagged
    /// env-sourced there whose key wasn't explicitly re-set by the patch (i.e. is
    /// empty after the round-trip), so an explicit `api_key` in the patch still
    /// wins. #373.
    pub fn preserve_env_sourced_provider_keys(&mut self, previous: &Config) {
        macro_rules! restore_env_key {
            ($field:ident) => {
                if let (Some(current), Some(prev)) = (
                    self.providers.$field.as_mut(),
                    previous.providers.$field.as_ref(),
                ) {
                    if prev.api_key_from_env && current.api_key.trim().is_empty() {
                        current.api_key = prev.api_key.clone();
                        current.api_key_from_env = true;
                    }
                }
            };
        }
        restore_env_key!(openai);
        restore_env_key!(anthropic);
        restore_env_key!(gemini);
    }

    /// Preserve freshly-created provider-instance plaintext keys that are lost
    /// during the compatibility JSON round-trip.
    ///
    /// Provider instance `api_key` fields are `#[serde(skip_serializing)]`, so a
    /// round-trip through `to_compatibility_value()` / `from_value()` in
    /// `config_manager::build_merged_config` drops them. If no ciphertext was
    /// persisted yet (newly created instance), copy key material from the live
    /// `previous` config for instances not explicitly touched by the patch so
    /// the key is not silently cleared before the next save.
    pub fn preserve_provider_instance_plaintext_keys(
        &mut self,
        previous: &Config,
        intents: &ProviderApiKeyIntents,
    ) {
        for (id, instance) in self.provider_instances.iter_mut() {
            if intents.provider_instances.contains(id) {
                continue;
            }
            if !instance.api_key.trim().is_empty() || instance.api_key_encrypted.is_some() {
                continue;
            }
            if let Some(previous) = previous.provider_instances.get(id) {
                if !previous.api_key.trim().is_empty() || previous.api_key_encrypted.is_some() {
                    instance.api_key = previous.api_key.clone();
                    instance.api_key_encrypted = previous.api_key_encrypted.clone();
                }
            }
        }
    }

    /// Re-encrypt every secret domain's `*_encrypted` field from current
    /// in-memory plaintext, without the disk-only sanitization steps.
    ///
    /// `Config::save_to_dir` runs these refreshes on a save-time clone, so the
    /// live in-memory config never sees the resulting ciphertext: a provider
    /// instance created over HTTP keeps `api_key_encrypted: None` in memory for
    /// the rest of the session. Any code that then serializes the live config
    /// and deserializes it back — the settings-PATCH merge in
    /// `config_manager::build_merged_config` — drops the
    /// `#[serde(skip_serializing)]` plaintext and is left with neither field,
    /// permanently losing the key on the next persist (#516). Call this after
    /// mutating the live config so ciphertext stays in sync with plaintext.
    pub fn refresh_encrypted_secrets(&mut self) -> Result<()> {
        self.refresh_proxy_auth_encrypted()?;
        self.refresh_provider_api_keys_encrypted()?;
        self.refresh_provider_instance_api_keys_encrypted()?;
        self.refresh_env_vars_encrypted()?;
        self.refresh_cluster_fabric_encrypted()?;
        self.refresh_notifications_encrypted()?;
        self.refresh_connect_platform_tokens_encrypted()?;
        Ok(())
    }
}

fn hydrate_optional_connect_secret(
    resolver: &impl CredentialResolver,
    reference: Option<&crate::CredentialRef>,
    configured: bool,
    target: &mut Option<String>,
    allow_legacy_runtime_value: bool,
) -> crate::ConfigStoreResult<()> {
    match reference {
        Some(reference) => match resolver.resolve(reference)? {
            Some(secret) => *target = Some(secret.expose().to_string()),
            None if configured => {
                return Err(invalid_config(
                    "referenced connect credential is unavailable",
                ));
            }
            None => *target = None,
        },
        None if configured => {
            return Err(invalid_config(
                "connect credential metadata is inconsistent",
            ));
        }
        None if allow_legacy_runtime_value && target.is_some() => {}
        None => *target = None,
    }
    Ok(())
}
