//! Independently persisted legacy provider configuration (`providers.json`).

use crate::provider_instance::PROVIDER_ALIASES;
use crate::{
    config_module::{save_sidecar_locked, with_legacy_module_write},
    AtomicJsonStore, Config, ProviderConfigs,
};
use anyhow::Result;
use bamboo_domain::io_error::optional_io;
use std::path::Path;

pub const FILE_NAME: &str = "providers.json";

#[derive(Debug, Clone, Default)]
pub struct ProviderConfigsModule(pub ProviderConfigs);

crate::config_module::impl_config_module!(ProviderConfigsModule(ProviderConfigs), "providers");

// Borrow only the fields that participate in credential storage. The four
// provider wire types, including Bodhi's lack of an env flag, stay independent.
pub(crate) struct BuiltinKeyMut<'a> {
    pub encryption_error: &'static str,
    pub plaintext: &'a mut String,
    pub ciphertext: &'a mut Option<String>,
    pub reference: &'a mut Option<crate::CredentialRef>,
    pub from_env: bool,
}

/// Shared fields of a configured legacy slot. This is a raw, borrowed view,
/// with no instance resolution, retirement check or credential fallback.
/// It contains secrets and must never implement Debug or Serialize.
pub struct BuiltinProviderRef<'a> {
    pub api_key: &'a str,
    pub api_key_encrypted: Option<&'a str>,
    pub credential_ref: Option<&'a crate::CredentialRef>,
    pub api_key_from_env: bool,
    pub base_url: Option<&'a str>,
    pub model: Option<&'a str>,
    pub fast_model: Option<&'a str>,
    pub vision_model: Option<&'a str>,
    pub reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
    pub(crate) extra: &'a std::collections::BTreeMap<String, serde_json::Value>,
}

/// Settings shared by the three direct providers supported by CLI and SDK setup.
pub struct KeyedProviderMut<'a> {
    pub api_key: &'a mut String,
    pub model: &'a mut Option<String>,
    pub base_url: &'a mut Option<String>,
}

impl ProviderConfigs {
    /// Initialize only the selected stanza. Gateway credentials have no model here.
    pub fn keyed_or_insert_default(&mut self, name: &str) -> Option<KeyedProviderMut<'_>> {
        macro_rules! fields {
            ($field:ident) => {{
                let p = self.$field.get_or_insert_default();
                KeyedProviderMut {
                    api_key: &mut p.api_key,
                    model: &mut p.model,
                    base_url: &mut p.base_url,
                }
            }};
        }
        Some(match name {
            "openai" => fields!(openai),
            "anthropic" => fields!(anthropic),
            "gemini" => fields!(gemini),
            _ => return None,
        })
    }
    pub fn builtin(&self, name: &str) -> Option<BuiltinProviderRef<'_>> {
        macro_rules! standard {
            ($field:ident) => {{
                let p = self.$field.as_ref()?;
                BuiltinProviderRef {
                    api_key: &p.api_key,
                    api_key_encrypted: p.api_key_encrypted.as_deref(),
                    credential_ref: p.credential_ref.as_ref(),
                    api_key_from_env: p.api_key_from_env,
                    base_url: p.base_url.as_deref(),
                    model: p.model.as_deref(),
                    fast_model: p.fast_model.as_deref(),
                    vision_model: p.vision_model.as_deref(),
                    reasoning_effort: p.reasoning_effort,
                    extra: &p.extra,
                }
            }};
        }
        Some(match name {
            "openai" => standard!(openai),
            "anthropic" => standard!(anthropic),
            "gemini" => standard!(gemini),
            "bodhi" => {
                let p = self.bodhi.as_ref()?;
                BuiltinProviderRef {
                    api_key: &p.api_key,
                    api_key_encrypted: p.api_key_encrypted.as_deref(),
                    credential_ref: p.credential_ref.as_ref(),
                    api_key_from_env: false,
                    base_url: p.base_url.as_deref(),
                    model: None,
                    fast_model: None,
                    vision_model: None,
                    reasoning_effort: p.reasoning_effort,
                    extra: &p.extra,
                }
            }
            _ => return None,
        })
    }

    /// Only present slots, in legacy provider order.
    pub fn builtins(&self) -> impl Iterator<Item = (&'static str, BuiltinProviderRef<'_>)> {
        PROVIDER_ALIASES
            .into_iter()
            .filter_map(|name| self.builtin(name).map(|provider| (name, provider)))
    }

    // Keep missing providers in the intent plan: clearing an absent provider
    // can still retire the credential owned by its previous disk entry.
    pub(crate) fn builtin_key_slots(&mut self) -> [(&'static str, Option<BuiltinKeyMut<'_>>); 4] {
        macro_rules! slot {
            ($field:ident, $label:literal, |$p:ident| $env:expr) => {
                (
                    stringify!($field),
                    self.$field.as_mut().map(|$p| BuiltinKeyMut {
                        encryption_error: concat!("Failed to encrypt ", $label, " api_key"),
                        plaintext: &mut $p.api_key,
                        ciphertext: &mut $p.api_key_encrypted,
                        reference: &mut $p.credential_ref,
                        from_env: $env,
                    }),
                )
            };
        }
        [
            slot!(openai, "OpenAI", |p| p.api_key_from_env),
            slot!(anthropic, "Anthropic", |p| p.api_key_from_env),
            slot!(gemini, "Gemini", |p| p.api_key_from_env),
            slot!(bodhi, "Bodhi", |p| false),
        ]
    }

    pub(crate) fn builtin_keys_mut(&mut self) -> impl Iterator<Item = BuiltinKeyMut<'_>> {
        self.builtin_key_slots()
            .into_iter()
            .filter_map(|(_, key)| key)
    }

    /// Strip inline API keys from a metadata projection, keeping credential
    /// references, environment provenance and all non-secret settings intact.
    pub fn clear_inline_api_keys(&mut self) {
        for key in self.builtin_keys_mut() {
            key.plaintext.clear();
            *key.ciphertext = None;
        }
    }

    pub(crate) fn prepare_credential_refs(&mut self, error: &'static str) -> Result<bool> {
        let mut has_legacy_ciphertext = false;
        for key in self.builtin_keys_mut() {
            if !key.plaintext.trim().is_empty() && !key.from_env && key.reference.is_none() {
                anyhow::bail!(error);
            }
            has_legacy_ciphertext |= key
                .ciphertext
                .take()
                .is_some_and(|value| !value.trim().is_empty());
        }
        Ok(has_legacy_ciphertext)
    }
}

impl ProviderConfigsModule {
    pub(crate) fn load_sync(&mut self, data_dir: &Path) -> Result<bool> {
        crate::migrate_provider_mcp_credentials(data_dir)?;
        crate::ensure_provider_mcp_migration_ready(data_dir)?;
        let store = AtomicJsonStore::new(data_dir.join(FILE_NAME), 1);
        if let Some(stored) = store.load_validated_allowing_unversioned(|_| Ok(()))? {
            // A provider module loaded through ConfigRegistry must be just as
            // usable as one loaded through Config::from_data_dir. Hydrate its
            // at-rest ciphertext here; the later Config-wide hydration pass is
            // intentionally idempotent for the compatibility path.
            let mut config = Config::default();
            config.providers.0 = stored.data;
            config.hydrate_provider_api_keys_from_encrypted()?;
            config.hydrate_provider_credentials_from_store(data_dir)?;
            *self = config.providers;
            return Ok(true);
        }
        Ok(false)
    }
    pub(crate) fn save_sync(&self, data_dir: &Path) -> Result<()> {
        crate::config_module::ensure_legacy_module_layout(data_dir)?;
        let sidecar = self.prepare_save()?;
        with_legacy_module_write(data_dir, || sidecar.save_locked(data_dir))
    }
    pub(crate) fn prepare_save(&self) -> Result<PreparedProviderSidecar> {
        // The sidecar is metadata-only after credential-ref migration. Runtime
        // plaintext is skipped by serde and legacy ciphertext is explicitly
        // cleared. A new non-environment secret must be written through the
        // credential API so the credential + section transaction is explicit.
        let mut providers = self.0.clone();
        let has_legacy_ciphertext = providers.prepare_credential_refs(
            "provider secret requires credential API before section persistence",
        )?;
        Ok(PreparedProviderSidecar {
            providers,
            has_legacy_ciphertext,
        })
    }
}

pub(crate) struct PreparedProviderSidecar {
    providers: ProviderConfigs,
    has_legacy_ciphertext: bool,
}

impl PreparedProviderSidecar {
    pub(crate) fn save_locked(self, data_dir: &Path) -> Result<()> {
        let Self {
            providers,
            has_legacy_ciphertext,
        } = self;
        let path = data_dir.join(FILE_NAME);

        // A legacy secret must remain on disk until the credential migration
        // has durably committed it. Metadata-only candidates have no such
        // dependency, so publish them first: if an unrelated root migration
        // then fails, the independently owned sidecar remains durable.
        let migration_first =
            has_legacy_ciphertext || existing_sidecar_has_legacy_provider_secret(&path)?;
        if migration_first {
            crate::credential_migration::migrate_legacy_provider_mcp_credentials_locked(data_dir)?;
            crate::ensure_provider_mcp_migration_ready(data_dir)?;
            persist_provider_sidecar_locked(&path, providers)?;
        } else {
            persist_provider_sidecar_locked(&path, providers)?;
            crate::credential_migration::migrate_legacy_provider_mcp_credentials_locked(data_dir)?;
            crate::ensure_provider_mcp_migration_ready(data_dir)?;
        }
        Ok(())
    }
}

fn persist_provider_sidecar_locked(path: &Path, mut providers: ProviderConfigs) -> Result<()> {
    let existing = std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let is_complete_envelope = existing
        .as_ref()
        .and_then(serde_json::Value::as_object)
        .is_some_and(is_complete_envelope_object);
    if is_complete_envelope {
        let store = AtomicJsonStore::new(path, 1);
        let revision = store
            .load_validated_allowing_unversioned(|_| Ok(()))?
            .map_or(0, |stored| stored.revision);
        store.commit_allowing_unversioned(revision, providers, |_| Ok(()))?;
    } else {
        // Partial envelope markers are ordinary forward-compatible provider
        // keys. Preserve them instead of treating the object as an envelope
        // or silently deleting fields this runtime does not own.
        if let Some(existing) =
            existing.and_then(|value| serde_json::from_value::<ProviderConfigs>(value).ok())
        {
            for (key, value) in existing.extra {
                providers.extra.entry(key).or_insert(value);
            }
        }
        save_sidecar_locked(path, &providers)?;
    }
    Ok(())
}

fn existing_sidecar_has_legacy_provider_secret(path: &Path) -> Result<bool> {
    let Some(bytes) = optional_io(std::fs::read(path))? else {
        return Ok(false);
    };
    let value: serde_json::Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        // Preserve malformed/unsupported documents by letting migration fail
        // closed before the save path can replace them.
        Err(_) => return Ok(true),
    };
    let Some(mut data) = value.as_object() else {
        return Ok(true);
    };
    if is_complete_envelope_object(data) {
        let Some(enveloped) = data.get("data").and_then(serde_json::Value::as_object) else {
            return Ok(true);
        };
        data = enveloped;
    }
    if serde_json::from_value::<ProviderConfigs>(serde_json::Value::Object(data.clone())).is_err() {
        return Ok(true);
    }
    Ok(PROVIDER_ALIASES
        .into_iter()
        .filter_map(|provider| data.get(provider).and_then(serde_json::Value::as_object))
        .any(|provider| {
            ["api_key", "api_key_encrypted"]
                .into_iter()
                .any(|field| match provider.get(field) {
                    None | Some(serde_json::Value::Null) => false,
                    Some(serde_json::Value::String(value)) => !value.trim().is_empty(),
                    Some(_) => true,
                })
        }))
}

fn is_complete_envelope_object(object: &serde_json::Map<String, serde_json::Value>) -> bool {
    object.contains_key("schema_version")
        && object.contains_key("revision")
        && object.contains_key("data")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyed_setup_keeps_unrelated_provider_settings() {
        for name in ["openai", "anthropic", "gemini"] {
            let original = serde_json::json!({(name):{
                "base_url":"https://provider.invalid", "model":"old", "fast_model":"fast",
                "api_key_encrypted":"existing", "other": 42
            }});
            let mut providers: ProviderConfigs = serde_json::from_value(original).unwrap();
            *providers.keyed_or_insert_default(name).unwrap().api_key = "test".into();
            *providers.keyed_or_insert_default(name).unwrap().model = Some("new".into());
            let settings = providers.builtin(name).unwrap();
            assert_eq!(settings.api_key, "test");
            assert_eq!(settings.api_key_encrypted, Some("existing"));
            assert_eq!(settings.fast_model, Some("fast"));
            assert_eq!(settings.model, Some("new"));
            assert_eq!(settings.base_url, Some("https://provider.invalid"));
            assert_eq!(settings.extra["other"], 42);
            assert_eq!(providers.builtins().count(), 1);
        }
        let mut providers = ProviderConfigs::default();
        for name in ["bodhi", "copilot", "other"] {
            assert!(providers.keyed_or_insert_default(name).is_none());
        }
        assert_eq!(providers.builtins().count(), 0);
    }

    #[test]
    fn validation_runs_before_migration_or_sidecar_writes() {
        let dir = tempfile::tempdir().unwrap();
        let module = ProviderConfigsModule(ProviderConfigs {
            openai: Some(crate::OpenAIConfig {
                api_key: "must-use-credential-api".to_string(),
                ..crate::OpenAIConfig::default()
            }),
            ..ProviderConfigs::default()
        });

        assert!(module.save_sync(dir.path()).is_err());
        assert!(!dir.path().join(FILE_NAME).exists());
        assert!(!dir
            .path()
            .join(".config-credential-migration.lock")
            .exists());
    }

    #[test]
    fn migration_failure_preserves_existing_legacy_ciphertext_sidecar() {
        let _key = crate::encryption::set_test_encryption_key([0x51; 32]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(FILE_NAME);
        let original = serde_json::to_vec_pretty(&serde_json::json!({
            "openai": {
                "api_key_encrypted": crate::encryption::encrypt("legacy-secret").unwrap(),
                "model": "legacy-model"
            }
        }))
        .unwrap();
        std::fs::write(&path, &original).unwrap();
        // Force migration's root source read to fail before it can commit the
        // provider credential transaction.
        std::fs::create_dir(dir.path().join("config.json")).unwrap();
        let module = ProviderConfigsModule(ProviderConfigs {
            openai: Some(crate::OpenAIConfig {
                model: Some("new-metadata".to_string()),
                ..crate::OpenAIConfig::default()
            }),
            ..ProviderConfigs::default()
        });

        assert!(module.save_sync(dir.path()).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert!(!dir.path().join("providers.json.bak").exists());
    }

    #[test]
    fn save_never_overwrites_future_revision_envelopes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(FILE_NAME);
        let module = ProviderConfigsModule::default();
        let original = br#"{"schema_version":99,"revision":7,"data":{}}"#;
        std::fs::write(&path, original).unwrap();
        assert!(module.save_sync(dir.path()).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[test]
    fn partial_envelope_markers_remain_ordinary_preserved_provider_data() {
        for original in [
            serde_json::json!({"schema_version": 7, "future": "schema-only"}),
            serde_json::json!({"revision": 7, "future": "revision-only"}),
            serde_json::json!({"data": {"nested": true}, "future": "data-only"}),
            serde_json::json!({"schema_version": 1, "revision": 7, "future": "no-data"}),
            serde_json::json!({"schema_version": 1, "data": {}, "future": "no-revision"}),
            serde_json::json!({"revision": 7, "data": {}, "future": "no-schema"}),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(FILE_NAME);
            std::fs::write(&path, serde_json::to_vec_pretty(&original).unwrap()).unwrap();

            // The metadata-only save is durable before migration readiness;
            // regardless of whether a compatibility migration is needed, it
            // must preserve every ordinary unknown key.
            let _ = ProviderConfigsModule::default().save_sync(dir.path());
            let persisted: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(persisted, original);
        }
    }
}
