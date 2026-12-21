//! Publisher policy. Persist decisions, and resolve shipped defaults only at use time.
use crate::config::default_trusted_hosts;
use crate::{is_host_trusted, PluginTrustEnforcement, TrustedKey, JIANDU_PLUGIN_PUBLIC_KEY};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PublisherMode {
    #[default]
    FollowDefaults,
    Explicit,
}

/// Stable publisher IDs outlive individual keys. Only reviewed application code
/// supplies this catalog; a label or a network response never grants authority.
pub fn official_plugin_publishers() -> Vec<(&'static str, TrustedKey)> {
    [
        ("jiandu", JIANDU_PLUGIN_PUBLIC_KEY),
        (
            "nova",
            "e3c429e1be50098b12c6f45737abf457189b668535875b5b3e2b4349be86ea59",
        ),
        (
            "magpie",
            "47e971c39cd93adb18cff50e097cb387df49e9c4d33b0ed62f693eabbe7fc66e",
        ),
    ]
    .into_iter()
    .map(|(id, public_key)| {
        (
            id,
            TrustedKey {
                label: format!("{id} (bigduu official)"),
                algorithm: "ed25519".into(),
                public_key: public_key.into(),
            },
        )
    })
    .collect()
}

pub fn publisher_key_id(key: &TrustedKey) -> String {
    format!(
        "{}:{}",
        key.algorithm.to_ascii_lowercase(),
        key.public_key.to_ascii_lowercase()
    )
}

/// Nova started shipping signed Bamboo content in its CLI package here.
pub const NOVA_UNIFIED_MINIMUM: &str = "0.3.8";
pub const NOVA_PACKAGE: &str = "@bigduu/nova";
pub const LEGACY_NOVA_PACKAGE: &str = "@bigduu/nova-plugin";
pub const JIANDU_PACKAGE: &str = "@bigduu/jiandu-plugin";

pub fn stable_plugin_version(version: &str) -> Option<[u64; 3]> {
    let mut parts = version.split('.');
    let mut values = [0; 3];
    for value in &mut values {
        let part = parts.next()?;
        *value = part.parse().ok()?;
        if part != value.to_string() {
            return None;
        }
    }
    parts.next().is_none().then_some(values)
}

/// A persisted receipt always belongs to the package that shipped that version.
/// Discovery enforces the higher floor separately for all *new* Nova installs.
pub fn official_package(id: &str, version: &str) -> String {
    match id {
        "nova" if stable_plugin_version(version) >= stable_plugin_version(NOVA_UNIFIED_MINIMUM) => {
            NOVA_PACKAGE.into()
        }
        "nova" => LEGACY_NOVA_PACKAGE.into(),
        "jiandu" => JIANDU_PACKAGE.into(),
        _ => format!("@bigduu/{id}-plugin"),
    }
}

fn package_path(id: &str, version: &str) -> String {
    let package = official_package(id, version);
    let name = package.trim_start_matches("@bigduu/");
    format!("/{package}/-/{name}-{version}.tgz")
}

/// Transport preference for the two reviewed packages only.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum NpmSource {
    #[default]
    Auto,
    Npm,
    Tencent,
    // Alibaba Cloud serves npm through npmmirror. Keep one route and wire name.
    #[serde(alias = "aliyun")]
    Npmmirror,
    Custom {
        #[serde(deserialize_with = "registry_base")]
        registry: String,
    },
}

fn registry_base<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let raw = String::deserialize(d)?;
    let invalid = || {
        serde::de::Error::custom(
            "expected an HTTPS registry without credentials, query or fragment",
        )
    };
    if raw.len() > 2048
        || !raw.starts_with("https://")
        || raw.contains(['\\', '@', '?', '#'])
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(invalid());
    }
    let url = url::Url::parse(&raw).map_err(|_| invalid())?;
    if url.host_str().is_none() || raw.starts_with("https:///") {
        return Err(invalid());
    }
    Ok(url.as_str().trim_end_matches('/').into())
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct PluginTrustConfig {
    pub npm_source: NpmSource,
    pub trusted_hosts: Vec<String>,
    /// In follow mode these are additional custom keys, never a materialized
    /// copy of defaults. In explicit mode this is the complete selected list.
    pub trusted_keys: Vec<TrustedKey>,
    pub enforcement: PluginTrustEnforcement,
    pub publisher_mode: PublisherMode,
    /// Stable publisher ID -> captured denied key identities. The ID denies
    /// future catalog keys; captured identities also deny retired keys even if
    /// copied into the custom list under a different label.
    pub revoked_publishers: BTreeMap<String, BTreeSet<String>>,
}

impl Default for PluginTrustConfig {
    fn default() -> Self {
        Self {
            npm_source: NpmSource::default(),
            trusted_hosts: default_trusted_hosts(),
            trusted_keys: Vec::new(),
            enforcement: PluginTrustEnforcement::default(),
            publisher_mode: PublisherMode::FollowDefaults,
            revoked_publishers: BTreeMap::new(),
        }
    }
}

// Presence matters: an old saved list (including []) is explicit. Null is an
// invalid value, never an absent list that could enable default publishers.
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl<'de> Deserialize<'de> for PluginTrustConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(default)]
            npm_source: NpmSource,
            #[serde(default = "default_trusted_hosts")]
            trusted_hosts: Vec<String>,
            #[serde(default, deserialize_with = "present")]
            trusted_keys: Option<Vec<TrustedKey>>,
            #[serde(default)]
            enforcement: PluginTrustEnforcement,
            #[serde(default, deserialize_with = "present")]
            publisher_mode: Option<PublisherMode>,
            #[serde(default)]
            revoked_publishers: BTreeMap<String, BTreeSet<String>>,
        }
        let raw = Raw::deserialize(deserializer)?;
        let mode = raw.publisher_mode.unwrap_or(if raw.trusted_keys.is_some() {
            PublisherMode::Explicit
        } else {
            PublisherMode::FollowDefaults
        });
        Ok(Self {
            npm_source: raw.npm_source,
            trusted_hosts: raw.trusted_hosts,
            trusted_keys: raw.trusted_keys.unwrap_or_default(),
            enforcement: raw.enforcement,
            publisher_mode: mode,
            revoked_publishers: raw.revoked_publishers,
        })
    }
}

impl PluginTrustConfig {
    pub fn is_host_trusted(&self, url: &str) -> bool {
        is_host_trusted(url, &self.trusted_hosts)
    }

    // Only exact shipped defaults follow the rename. Explicit host lists
    // retain their own grants, including an explicit legacy-only policy.
    fn uses_npm_defaults(&self) -> bool {
        self.trusted_hosts == default_trusted_hosts()
            || self.trusted_hosts == ["github.com/bigduu/"]
            || self.trusted_hosts
                == [
                    "github.com/bigduu/",
                    "registry.npmjs.org/@bigduu/jiandu-plugin/-/",
                    "registry.npmjs.org/@bigduu/nova-plugin/-/",
                ]
    }

    pub fn trusts_official_npm(&self, id: &str, version: &str) -> bool {
        matches!(id, "nova" | "jiandu")
            && (self.is_host_trusted(&Self::official_npm_url(id, version))
                || self.uses_npm_defaults())
    }

    pub fn npm_routes(&self, id: &str, version: &str) -> Vec<(&'static str, String)> {
        if !self.trusts_official_npm(id, version) {
            return vec![];
        }
        let defaults = self.uses_npm_defaults();
        let path = package_path(id, version);
        let npm = ("npm", Self::official_npm_url(id, version));
        let tencent = (
            "tencent",
            format!("https://mirrors.cloud.tencent.com/npm{path}"),
        );
        let mirror = ("npmmirror", format!("https://registry.npmmirror.com{path}"));
        let mut routes = match &self.npm_source {
            NpmSource::Auto => vec![npm, tencent, mirror],
            NpmSource::Npm => vec![npm],
            NpmSource::Tencent => vec![tencent],
            NpmSource::Npmmirror => vec![mirror],
            NpmSource::Custom { registry } => vec![("custom", format!("{registry}{path}"))],
        };
        routes.retain(|(_, url)| {
            // The general host list normalizes entries to lowercase. A
            // temporary exact grant must preserve case in the registry path.
            defaults
                || self.is_host_trusted(url)
                || Self::npm_host_entry(url)
                    .is_some_and(|exact| self.trusted_hosts.contains(&exact))
        });
        routes
    }

    pub fn npm_host_entry(raw: &str) -> Option<String> {
        let url = url::Url::parse(raw).ok()?;
        if url.scheme() != "https" {
            return None;
        }
        Some(format!("{}{}", url.host_str()?, url.path()))
    }

    pub fn official_npm_url(id: &str, version: &str) -> String {
        format!("https://registry.npmjs.org{}", package_path(id, version))
    }

    pub fn enforcement_is_off(&self) -> bool {
        matches!(self.enforcement, PluginTrustEnforcement::Off)
    }

    pub fn effective_trusted_keys(&self) -> Vec<TrustedKey> {
        self.resolve_with_catalog(&official_plugin_publishers())
    }

    fn resolve_with_catalog(&self, catalog: &[(&str, TrustedKey)]) -> Vec<TrustedKey> {
        let mut denied: BTreeSet<_> = self
            .revoked_publishers
            .values()
            .flatten()
            .map(|id| id.to_ascii_lowercase())
            .collect();
        for (id, key) in catalog {
            if self.revoked_publishers.contains_key(*id) {
                denied.insert(publisher_key_id(key));
            }
        }
        let defaults = catalog
            .iter()
            .filter(|_| self.publisher_mode == PublisherMode::FollowDefaults)
            .map(|(_, key)| key);
        let mut seen = BTreeSet::new();
        defaults
            .chain(self.trusted_keys.iter())
            .filter(|key| {
                let id = publisher_key_id(key);
                !denied.contains(&id) && seen.insert(id)
            })
            .cloned()
            .collect()
    }

    pub fn set_publisher_mode(&mut self, mode: PublisherMode) {
        if self.publisher_mode == mode {
            return;
        }
        self.trusted_keys = match mode {
            PublisherMode::Explicit => self.effective_trusted_keys(),
            PublisherMode::FollowDefaults => {
                let official: BTreeSet<_> = official_plugin_publishers()
                    .iter()
                    .map(|(_, key)| publisher_key_id(key))
                    .collect();
                self.trusted_keys
                    .iter()
                    .filter(|key| !official.contains(&publisher_key_id(key)))
                    .cloned()
                    .collect()
            }
        };
        self.publisher_mode = mode;
    }

    pub fn revoke_official_publisher(&mut self, id: &str) -> bool {
        let Some((_, key)) = official_plugin_publishers()
            .into_iter()
            .find(|(name, _)| *name == id)
        else {
            return false;
        };
        let key_id = publisher_key_id(&key);
        self.revoked_publishers
            .entry(id.into())
            .or_default()
            .insert(key_id.clone());
        self.trusted_keys
            .retain(|key| publisher_key_id(key) != key_id);
        true
    }

    /// Explicit restoration clears this publisher's deny decision only. It
    /// cannot clear a different publisher's revocation of a shared key.
    pub fn trust_official_publisher(&mut self, id: &str) -> bool {
        let Some((_, key)) = official_plugin_publishers()
            .into_iter()
            .find(|(name, _)| *name == id)
        else {
            return false;
        };
        if let Some(denied) = self.revoked_publishers.remove(id) {
            let denied: BTreeSet<_> = denied
                .into_iter()
                .map(|key| key.to_ascii_lowercase())
                .collect();
            // Restore only the reviewed current key. A retired captured key
            // may have been copied into the custom list while it was denied;
            // clearing the record must not silently revive those bytes too.
            self.trusted_keys
                .retain(|key| !denied.contains(&publisher_key_id(key)));
        }
        if self.publisher_mode == PublisherMode::Explicit
            && !self
                .trusted_keys
                .iter()
                .any(|existing| publisher_key_id(existing) == publisher_key_id(&key))
        {
            self.trusted_keys.push(key);
        }
        true
    }

    /// Prepare either a partial compatibility patch or a typed policy
    /// replacement. Old writers cannot accidentally clear new deny records or
    /// keep inheritance enabled when explicitly clearing their key list.
    pub fn prepare_update(&self, incoming: &mut Value) -> serde_json::Result<()> {
        let mut candidate = serde_json::to_value(self)?;
        let object = incoming.as_object().ok_or_else(|| {
            <serde_json::Error as serde::de::Error>::custom("plugin_trust must be an object")
        })?;
        let mut policy = self.clone();
        if let Some(mode) = object.get("publisher_mode") {
            policy.set_publisher_mode(serde_json::from_value(mode.clone())?);
        } else if object.contains_key("trusted_keys") {
            policy.publisher_mode = PublisherMode::Explicit;
        }
        candidate["publisher_mode"] = serde_json::to_value(policy.publisher_mode)?;
        candidate["trusted_keys"] = serde_json::to_value(policy.trusted_keys)?;
        for (key, value) in object {
            candidate[key] = value.clone();
        }
        // Parse before returning: null keys/mode and unknown modes fail closed.
        // Keep the original wire representation after validation. In
        // particular, the CLI's round-trip guard must still see misspelled or
        // unknown nested fields rather than accepting them after serde drops
        // them. The owning typed writer performs canonical serialization.
        let _: Self = serde_json::from_value(candidate.clone())?;
        *incoming = candidate;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
