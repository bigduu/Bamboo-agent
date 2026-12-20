//! Registry tags are hints. A new stable release needs an independent
//! publisher signature over the manifest, bundle and executable digests.
use super::*;
use bamboo_plugin::release::{stable, SignedRelease};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::time::Duration;

/// All unified Nova releases require signed metadata and npm integrity,
/// including the first supported version. Historical pins are for receipts only.
pub(crate) enum Discovery {
    Reviewed(OfficialRelease),
    Nova,
}

impl From<OfficialRelease> for Discovery {
    fn from(release: OfficialRelease) -> Self {
        if release.id == "nova" {
            Self::Nova
        } else {
            Self::Reviewed(release)
        }
    }
}

impl Discovery {
    pub(crate) fn for_id(id: &str) -> Option<Self> {
        match id {
            "nova" if cfg!(all(target_os = "linux", target_env = "gnu")) => {
                let graphical = ["DISPLAY", "WAYLAND_DISPLAY", "WAYLAND_SOCKET"]
                    .iter()
                    .any(|key| std::env::var_os(key).is_some_and(|v| !v.is_empty()));
                linux_desktop(std::env::consts::ARCH, graphical, |path| {
                    std::fs::canonicalize(path).is_ok_and(|file| {
                        file.is_file()
                            && file
                                .file_name()
                                .and_then(|n| n.to_str())
                                .is_some_and(supported_gtk)
                    })
                })
                .then_some(Self::Nova)
            }
            "nova" => nova_release().map(|_| Self::Nova),
            "jiandu" => jiandu_release().map(Self::Reviewed),
            _ => None,
        }
    }
    pub(crate) fn id(&self) -> &'static str {
        match self {
            Self::Reviewed(r) => r.id,
            Self::Nova => "nova",
        }
    }
    pub(crate) fn minimum(&self) -> &str {
        match self {
            Self::Reviewed(r) => &r.version,
            Self::Nova => NOVA_UNIFIED_MINIMUM,
        }
    }
}

// Distribution packages link the unversioned ABI name to a file such as
// libgtk-4.so.1.1400.2 (GTK 4.14.2). Reject older or unknown runtimes.
fn supported_gtk(file: &str) -> bool {
    let Some((minor, patch)) = file
        .strip_prefix("libgtk-4.so.1.")
        .and_then(|s| s.split_once('.'))
    else {
        return false;
    };
    minor.parse::<u32>().is_ok_and(|v| v >= 1400) && patch.parse::<u32>().is_ok()
}

// Avoid enrolling server-only Bamboo instances. Probe files only, never
// load desktop libraries or start a display client inside the server.
fn linux_desktop(arch: &str, graphical: bool, available: impl Fn(&str) -> bool) -> bool {
    if !graphical || binary_platform("nova", "linux", arch).is_none() {
        return false;
    }
    [
        format!("/usr/lib/{arch}-linux-gnu"),
        "/usr/lib64".into(),
        "/usr/lib".into(),
    ]
    .into_iter()
    .any(|dir| available(&format!("{dir}/libgtk-4.so.1")))
}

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

fn candidate(base: &Discovery, data: &[u8]) -> Option<OfficialRelease> {
    let meta: Metadata = serde_json::from_slice(data).ok()?;
    if meta.name != official_package(base.id(), base.minimum())
        || stable(&meta.version)? < stable(base.minimum())?
    {
        return None;
    }
    if let Discovery::Reviewed(frozen) = base {
        if meta.version == frozen.version {
            return Some(frozen.clone());
        }
    }
    let statement = meta.statement?;
    let signed = statement.verify(base.id(), &meta.version)?;
    let platform = binary_platform(base.id(), std::env::consts::OS, std::env::consts::ARCH)?;
    if STANDARD
        .decode(meta.dist.integrity.strip_prefix("sha512-")?)
        .ok()?
        .len()
        != 64
    {
        return None;
    }
    Some(OfficialRelease {
        id: base.id(),
        version: meta.version,
        sha256: signed.sha256,
        manifest_sha256: signed.manifest_sha256,
        executable_sha256: signed.executable_sha256.get(platform)?.clone(),
        distribution: Some((statement, meta.dist.integrity)),
    })
}

async fn fetch(client: &reqwest::Client, url: &str, base: &Discovery) -> Option<OfficialRelease> {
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
    base: impl Into<Discovery>,
    trust: &PluginTrustConfig,
) -> PluginResult<OfficialRelease> {
    let base = base.into();
    let id = base.id();
    let unavailable =
        || PluginError::Npm(format!("no verified stable npm release available for {id}"));
    if OfficialRelease::publisher_policy(id, base.minimum(), trust).is_none() {
        return Err(unavailable());
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(4))
        .build()
        .map_err(|_| unavailable())?;
    let mut pending = futures::stream::FuturesUnordered::new();
    use futures::StreamExt;
    for (source, url) in trust.npm_routes(id, base.minimum()) {
        let Some((root, _)) = url.rsplit_once("/@bigduu/") else {
            continue;
        };
        let package = official_package(id, base.minimum()).replace('/', "%2f");
        let metadata = format!("{root}/{package}/latest");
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
    let package = canonical_request(package);
    if package == NOVA && stable(version) < stable(NOVA_UNIFIED_MINIMUM) {
        return Err(PluginError::Npm(format!(
            "Nova requires {NOVA} {NOVA_UNIFIED_MINIMUM} or newer; refresh before installing"
        )));
    }
    let base = match package {
        NOVA => Discovery::for_id("nova"),
        JIANDU => Discovery::for_id("jiandu"),
        _ => None,
    }
    .ok_or_else(|| invalid("unsupported host"))?;
    if stable(version) < stable(base.minimum()) {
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
    fn nova_linux_requires_a_desktop_and_the_matching_gtk_runtime() {
        for name in ["libgtk-4.so.1.1400.2", "libgtk-4.so.1.1800.6"] {
            assert!(supported_gtk(name), "{name}");
        }
        for name in [
            "libgtk-4.so.1",
            "libgtk-4.so.1.600.9",
            "libgtk-4.so.1.1200.4",
            "libgtk-4.so.1.1400.bad",
        ] {
            assert!(!supported_gtk(name), "{name}");
        }
        for arch in ["x86_64", "aarch64"] {
            let library = format!("/usr/lib/{arch}-linux-gnu/libgtk-4.so.1");
            assert!(linux_desktop(arch, true, |path| path == library));
            assert!(!linux_desktop(arch, false, |_| true));
            assert!(!linux_desktop(arch, true, |_| false));
        }
        assert!(!linux_desktop("riscv64", true, |_| true));
    }

    #[test]
    fn nova_never_trusts_unsigned_registry_tags_including_the_floor() {
        let base = Discovery::Nova;
        for version in ["0.3.5", base.minimum(), "0.3.7", "latest"] {
            let metadata = serde_json::json!({"name":NOVA,"version":version,
                "dist":{"integrity": format!("sha512-{}",STANDARD.encode([1;64]))}});
            assert!(candidate(&base, &serde_json::to_vec(&metadata).unwrap()).is_none());
        }
    }

    #[test]
    fn tag_cannot_authorize_an_unsigned_upgrade_or_rollback() {
        let Some(base) = jiandu_release() else { return };
        let mut metadata = serde_json::json!({"name":JIANDU,"version":base.version,"dist":{"integrity":"not-used-for-legacy"}});
        let base = Discovery::from(base);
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
