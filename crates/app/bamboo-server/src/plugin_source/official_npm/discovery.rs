//! Registry tags are hints. A new stable release needs an independent
//! publisher signature over the manifest, bundle and executable digests.
use super::*;
use bamboo_plugin::release::{stable, SignedRelease};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::time::Duration;

#[derive(serde::Deserialize)]
struct Metadata {
    name: String,
    version: String,
    #[serde(rename = "bambooRelease")]
    statement: Option<SignedRelease>,
    dist: Dist,
}

#[derive(serde::Deserialize)]
struct Dist {
    integrity: String,
}

fn candidate(base: &OfficialRelease, data: &[u8]) -> Option<OfficialRelease> {
    let meta: Metadata = serde_json::from_slice(data).ok()?;
    if meta.name != format!("@bigduu/{}-plugin", base.id)
        || stable(&meta.version)? < stable(&base.version)?
    {
        return None;
    }
    if meta.version == base.version {
        // Immutable pre-protocol packages have their original reviewed hashes.
        return Some(base.clone());
    }
    let statement = meta.statement?;
    let signed = statement.verify(base.id, &meta.version)?;
    if STANDARD
        .decode(meta.dist.integrity.strip_prefix("sha512-")?)
        .ok()?
        .len()
        != 64
    {
        return None;
    }
    Some(OfficialRelease {
        id: base.id,
        version: meta.version,
        sha256: signed.sha256,
        manifest_sha256: signed.manifest_sha256,
        executable_sha256: signed.executable_sha256.get(std::env::consts::OS)?.clone(),
        distribution: Some((statement, meta.dist.integrity)),
    })
}

async fn fetch(
    client: &reqwest::Client,
    url: &str,
    base: &OfficialRelease,
) -> Option<OfficialRelease> {
    let mut response = client.get(url).send().await.ok()?;
    if response.status() != reqwest::StatusCode::OK {
        return None;
    }
    let mut data = Vec::new();
    while let Some(bytes) = response.chunk().await.ok()? {
        if data.len() + bytes.len() > 256 * 1024 {
            return None;
        }
        data.extend_from_slice(&bytes);
    }
    candidate(base, &data)
}

pub(crate) async fn latest(
    base: OfficialRelease,
    trust: &PluginTrustConfig,
) -> PluginResult<OfficialRelease> {
    let id = base.id;
    let unavailable =
        || PluginError::Npm(format!("no verified stable npm release available for {id}"));
    if base.strict_policy(trust).is_none() {
        return Err(unavailable());
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(4))
        .build()
        .map_err(|_| unavailable())?;
    let mut pending = futures::stream::FuturesUnordered::new();
    use futures::StreamExt;
    for (source, url) in trust.npm_routes(id, &base.version) {
        let Some((root, _)) = url.rsplit_once("/@bigduu/") else {
            continue;
        };
        let metadata = format!("{root}/@bigduu%2f{id}-plugin/latest");
        let (client, base) = (&client, &base);
        pending.push(async move { (source, fetch(client, &metadata, base).await) });
    }
    let mut best = None;
    while let Some((source, found)) = pending.next().await {
        let Some(found) = found.filter(|r| r.strict_policy(trust).is_some()) else {
            continue;
        };
        if source == "npm" {
            return Ok(found);
        }
        if best
            .as_ref()
            .is_none_or(|old: &OfficialRelease| stable(&old.version) < stable(&found.version))
        {
            best = Some(found);
        }
    }
    best.ok_or_else(unavailable)
}

pub(crate) async fn exact(
    package: &str,
    version: &str,
    trust: &PluginTrustConfig,
) -> PluginResult<OfficialRelease> {
    if let Ok(frozen) = resolve(package, version) {
        return Ok(frozen);
    }
    let base = match package {
        NOVA => nova_release(),
        JIANDU => jiandu_release(),
        _ => None,
    }
    .ok_or_else(|| invalid("unsupported host"))?;
    if stable(version) <= stable(&base.version) {
        return Err(invalid("invalid or outdated version"));
    }
    let result = latest(base, trust).await?;
    if result.version != version {
        return Err(invalid("release changed; refresh before installing"));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tag_cannot_authorize_an_unsigned_upgrade_or_rollback() {
        let Some(base) = jiandu_release() else { return };
        let mut metadata = serde_json::json!({"name":JIANDU,"version":base.version,"dist":{"integrity":"not-used-for-legacy"}});
        let accepted = |value: &serde_json::Value| {
            candidate(&base, &serde_json::to_vec(value).unwrap()).is_some()
        };
        assert!(accepted(&metadata));
        metadata["name"] = serde_json::json!(NOVA);
        assert!(!accepted(&metadata));
        metadata["name"] = serde_json::json!(JIANDU);
        for version in ["0.0.1", "999.0.0", "999.0.1-rc.1", "latest", "../escape"] {
            metadata["version"] = serde_json::json!(version);
            assert!(!accepted(&metadata));
        }
    }
}
