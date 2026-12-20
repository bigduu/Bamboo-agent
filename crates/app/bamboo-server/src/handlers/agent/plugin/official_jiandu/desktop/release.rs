//! The standalone app has its own signed release statement. Its version need
//! not equal that of the installed npm integration.
use super::*;
use bamboo_plugin::release::SignedRelease;
use ed25519_dalek::{Signature, VerifyingKey};

const LATEST: &str =
    "https://github.com/bigduu/Jiandu/releases/latest/download/bamboo-desktop.json";
const BASELINE: &str = "0.10.2";

pub(in super::super) fn artifact() -> AppArtifact {
    // The first desktop release predates separate signed desktop metadata.
    package(
        BASELINE,
        "28328876377059bc652c7aededd2562e2a80607f21a4348be3cadaf9471967f6",
    )
}

fn package(version: &str, digest: &str) -> AppArtifact {
    let name = format!("jiandu-v{version}-universal-apple-darwin-development-app");
    AppArtifact {
        url: format!("https://github.com/bigduu/Jiandu/releases/download/v{version}/{name}.zip"),
        artifact_id: format!("{name}-{digest}"),
        version: version.into(),
        sha256: digest.into(),
        signing: "ad_hoc".into(),
        install_mode: "local_ad_hoc".into(),
        development: true,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Statement {
    schema: String,
    id: String,
    version: String,
    app_sha256: String,
}

fn verified(bytes: &[u8], public_key: &str) -> Option<AppArtifact> {
    let envelope: SignedRelease = serde_json::from_slice(bytes).ok()?;
    let key = VerifyingKey::from_bytes(&hex::decode(public_key).ok()?.try_into().ok()?).ok()?;
    let signature = Signature::from_bytes(&hex::decode(&envelope.signature).ok()?.try_into().ok()?);
    key.verify_strict(envelope.payload.as_bytes(), &signature)
        .ok()?;
    let statement: Statement = serde_json::from_str(&envelope.payload).ok()?;
    if statement.schema != "bamboo-desktop-release/v1"
        || statement.id != "jiandu"
        || stable(&statement.version)? <= stable(BASELINE)?
        || statement.app_sha256.len() != 64
        || !statement.app_sha256.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    Some(package(&statement.version, &statement.app_sha256))
}

async fn fetch() -> Option<AppArtifact> {
    let client = reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::limited(5))
        .timeout(std::time::Duration::from_secs(3))
        .build()
        .ok()?;
    let mut response = client.get(LATEST).send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if data.len() + chunk.len() > 8192 {
            return None;
        }
        data.extend_from_slice(&chunk);
    }
    verified(&data, JIANDU_PLUGIN_PUBLIC_KEY)
}

// Settings polls every ten seconds. Coalesce concurrent refreshes and cache
// only public metadata, never local app status or publisher/host policy.
async fn latest() -> Option<AppArtifact> {
    use std::time::{Duration, Instant};
    use tokio::sync::Mutex;
    static CACHE: Mutex<Option<(Instant, Option<AppArtifact>)>> = Mutex::const_new(None);
    let mut cache = CACHE.lock().await;
    if let Some((at, cached)) = cache.as_ref() {
        if at.elapsed() < Duration::from_secs(300) {
            return cached.clone();
        }
    }
    let found = fetch().await;
    *cache = Some((Instant::now(), found.clone()));
    found
}

pub(in super::super) async fn resolve(state: &AppState, host: &Host) -> AppArtifact {
    let baseline = artifact();
    let trust = state.config.read().await.plugin_trust.clone();
    if host.supported
        && host.os == "macos"
        && trust.is_host_trusted(LATEST)
        && trust_reason(&trust, None, false).is_none()
    {
        if let Some(candidate) = latest().await.filter(|a| policy(host, &trust, a).is_ok()) {
            return candidate;
        }
    }
    baseline
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    #[test]
    fn only_newer_publisher_signed_jiandu_zips_can_supersede_the_reviewed_release() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let public = hex::encode(key.verifying_key().to_bytes());
        let sign = |version: &str, id: &str, sha: &str| {
            let payload = serde_json::json!({"schema":"bamboo-desktop-release/v1","id":id,
                "version":version,"app_sha256":sha})
            .to_string();
            SignedRelease {
                signature: hex::encode(key.sign(payload.as_bytes()).to_bytes()),
                payload,
            }
        };
        let check =
            |statement: &SignedRelease| verified(&serde_json::to_vec(statement).unwrap(), &public);
        let hash = "a".repeat(64);
        let mut proof = sign("0.10.3", "jiandu", &hash);
        let next = check(&proof).unwrap();
        assert_eq!(next.version, "0.10.3");
        assert_eq!(next.sha256, hash);
        assert_eq!(next.url,"https://github.com/bigduu/Jiandu/releases/download/v0.10.3/jiandu-v0.10.3-universal-apple-darwin-development-app.zip");
        assert_ne!(
            next.artifact_id,
            check(&sign("0.10.3", "jiandu", &"b".repeat(64)))
                .unwrap()
                .artifact_id
        );
        assert!(verified(
            &serde_json::to_vec(&proof).unwrap(),
            JIANDU_PLUGIN_PUBLIC_KEY
        )
        .is_none());
        proof.payload.push(' ');
        assert!(check(&proof).is_none());
        assert!(check(&sign("0.10.3", "nova", &hash)).is_none());
        assert!(check(&sign("0.10.3", "jiandu", "abc")).is_none());
        for bad in ["0.10.2", "0.9.9", "0.10.3-rc.1", "latest", "1.2.3/../"] {
            assert!(check(&sign(bad, "jiandu", &hash)).is_none());
        }
    }
}
