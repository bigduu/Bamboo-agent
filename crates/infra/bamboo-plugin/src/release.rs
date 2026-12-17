//! Signed issuer statement carried by npm metadata and the installation receipt.
//! Authenticate the original bytes again on read. Neither registry metadata nor
//! the writable installed.json can authorize a new executable.
use crate::{InstalledPlugin, PluginSource};
use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedRelease {
    pub payload: String,
    pub signature: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    schema: String,
    pub id: String,
    pub version: String,
    pub sha256: String,
    pub manifest_sha256: String,
    pub executable_sha256: BTreeMap<String, String>,
    pub app_sha256: Option<String>,
}

pub fn stable(version: &str) -> Option<[u64; 3]> {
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

impl SignedRelease {
    pub fn verify(&self, id: &str, version: &str) -> Option<Release> {
        let (_, key) = bamboo_config::official_plugin_publishers()
            .into_iter()
            .find(|(name, _)| *name == id)?;
        self.verify_with(id, version, &key.public_key)
    }

    fn verify_with(&self, id: &str, version: &str, key: &str) -> Option<Release> {
        if !matches!(id, "nova" | "jiandu")
            || self.payload.len() > 8192
            || self.signature.len() != 128
        {
            return None;
        }
        stable(version)?;
        let key = VerifyingKey::from_bytes(&hex::decode(key).ok()?.try_into().ok()?).ok()?;
        let signature = Signature::from_bytes(&hex::decode(&self.signature).ok()?.try_into().ok()?);
        key.verify_strict(self.payload.as_bytes(), &signature)
            .ok()?;
        let release: Release = serde_json::from_str(&self.payload).ok()?;
        if release.schema != "bamboo-plugin-release/v1"
            || release.id != id
            || release.version != version
            || release.executable_sha256.is_empty()
            || (id == "jiandu" && release.app_sha256.is_some())
            || ![&release.sha256, &release.manifest_sha256]
                .into_iter()
                .chain(release.executable_sha256.values())
                .chain(release.app_sha256.iter())
                .all(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return None;
        }
        Some(release)
    }
}

pub fn installed(entry: &InstalledPlugin) -> Option<Release> {
    let PluginSource::Npm {
        package,
        version,
        bundle: Some(bundle),
    } = &entry.source
    else {
        return None;
    };
    if package != &format!("@bigduu/{}-plugin", entry.id) || version != &entry.version {
        return None;
    }
    let release = bundle.release.as_ref()?.verify(&entry.id, version)?;
    (release.sha256 == bundle.sha256).then_some(release)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    #[test]
    fn accepts_future_stable_versions_only_with_exact_publisher_and_content() {
        let key = SigningKey::from_bytes(&[47; 32]);
        let public = hex::encode(key.verifying_key().to_bytes());
        let hash = "f".repeat(64);
        let payload=serde_json::json!({"schema":"bamboo-plugin-release/v1","id":"jiandu","version":"4.20.3","sha256":hash,"manifest_sha256":hash,"executable_sha256":{"macos":hash}}).to_string();
        let mut signed = SignedRelease {
            signature: hex::encode(key.sign(payload.as_bytes()).to_bytes()),
            payload,
        };
        assert!(signed.verify_with("jiandu", "4.20.3", &public).is_some());
        assert!(signed.verify_with("nova", "4.20.3", &public).is_none());
        assert!(signed.verify_with("jiandu", "4.20.4", &public).is_none());
        assert!(signed.verify("jiandu", "4.20.3").is_none());
        signed.payload.push(' ');
        assert!(signed.verify_with("jiandu", "4.20.3", &public).is_none());
        assert!(stable("0.10.0") > stable("0.9.9"));
        for bad in ["latest", "1.2.3-rc.1", "1.2.03", "1.2.3/", "1.2", "+1.2.3"] {
            assert!(stable(bad).is_none());
        }
    }
}
