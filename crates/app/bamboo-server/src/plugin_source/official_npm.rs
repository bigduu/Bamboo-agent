//! Official packages mirror a signed release, including binaries for all
//! supported hosts. The outer npm tarball is only a transport. Never execute
//! npm, extract its paths or trust its copy of the manifest, skills or hooks.

use std::{io::Read, path::Path, time::Duration};

use bamboo_config::PluginTrustConfig;
use bamboo_plugin::{PluginError, PluginManifest, PluginResult, PluginSource};
use tokio::io::AsyncWriteExt;

use super::{
    download_bytes, extract_archive, flatten_if_single_subdir, http_client_no_redirects,
    sha256_hex, verify_signature, ArchiveKind, MAX_DOWNLOAD_BYTES, MAX_SIGNATURE_DOWNLOAD_BYTES,
};
use crate::handlers::agent::plugin::{jiandu_release, nova_release, OfficialRelease};

const NOVA: &str = "@bigduu/nova-plugin";
const JIANDU: &str = "@bigduu/jiandu-plugin";

pub(super) fn is_official(package: &str) -> bool {
    matches!(package, NOVA | JIANDU)
}

pub(super) fn resolve(package: &str, version: &str) -> PluginResult<OfficialRelease> {
    let release = match package {
        NOVA => nova_release(),
        JIANDU => jiandu_release(),
        _ => None,
    };
    release.filter(|r| r.version == version).ok_or_else(|| {
        PluginError::Npm(format!(
            "no reviewed release of {package}@{version} for this host"
        ))
    })
}

fn registry_url(release: &OfficialRelease) -> String {
    let name = format!("{}-plugin", release.id);
    format!(
        "https://registry.npmjs.org/@bigduu/{name}/-/{name}-{}.tgz",
        release.version
    )
}

pub(super) async fn download(
    release: &OfficialRelease,
    policy: &PluginTrustConfig,
) -> Option<Vec<u8>> {
    // The release and registry path are compiled-in. Neither a local .npmrc
    // nor a registry redirect can send the downloader to another location.
    let client = http_client_no_redirects();
    let url = registry_url(release);
    if !policy.is_host_trusted(&url) {
        return None;
    }
    match tokio::time::timeout(
        Duration::from_secs(60),
        download_bytes(&client, &url, MAX_DOWNLOAD_BYTES),
    )
    .await
    {
        Ok(Ok(bytes)) => Some(bytes),
        _ => {
            tracing::warn!(
                plugin = release.id,
                "Official npm mirror unavailable, trying the signed release source"
            );
            None
        }
    }
}

fn invalid(reason: &str) -> PluginError {
    PluginError::BundleVerificationFailed(format!("invalid official npm mirror: {reason}"))
}

#[derive(serde::Deserialize)]
struct Package {
    name: String,
    version: String,
}

struct Mirror {
    package: Package,
    bundle: Vec<u8>,
    signature: Vec<u8>,
    binary: Vec<u8>,
}

fn read_mirror(bytes: &[u8], binary: &str, max_bytes: u64) -> PluginResult<Mirror> {
    let decoder = flate2::read::GzDecoder::new(bytes).take(max_bytes.min(512 * 1024 * 1024));
    let mut archive = tar::Archive::new(decoder);
    let (mut package, mut bundle, mut signature, mut executable) = (None, None, None, None);
    for (index, item) in archive.entries()?.enumerate() {
        let mut entry = item?;
        if index >= 512 || !entry.header().entry_type().is_file() {
            return Err(invalid("unexpected archive entry"));
        }
        let (slot, limit) = match entry.path_bytes().as_ref() {
            b"package/package.json" => (&mut package, 64 * 1024),
            b"package/bundle.tar.gz" => (&mut bundle, 8 * 1024 * 1024),
            b"package/bundle.tar.gz.sig" => (&mut signature, MAX_SIGNATURE_DOWNLOAD_BYTES),
            path if path == binary.as_bytes() => (&mut executable, 128 * 1024 * 1024),
            _ => continue,
        };
        if slot.is_some() || entry.size() == 0 || entry.size() > limit {
            return Err(invalid("duplicate, empty or oversized payload"));
        }
        let mut payload = Vec::new();
        entry.read_to_end(&mut payload)?;
        *slot = Some(payload);
    }
    let package = package.ok_or_else(|| invalid("missing package.json"))?;
    Ok(Mirror {
        package: serde_json::from_slice(&package).map_err(|_| invalid("invalid package.json"))?,
        bundle: bundle.ok_or_else(|| invalid("missing signed bundle"))?,
        signature: signature.ok_or_else(|| invalid("missing signature"))?,
        binary: executable.ok_or_else(|| invalid("missing platform executable"))?,
    })
}

pub(super) async fn stage(
    release: OfficialRelease,
    policy: &PluginTrustConfig,
    bytes: Vec<u8>,
    staging: &Path,
    max_bytes: u64,
) -> PluginResult<(PluginManifest, PluginSource)> {
    let os = std::env::consts::OS;
    let executable = format!("{}{}", release.id, std::env::consts::EXE_SUFFIX);
    let member = format!("package/bin/{os}/{executable}");
    let keys = policy.effective_trusted_keys();
    let (release, mirror, signer) = tokio::task::spawn_blocking(move || {
        let mirror = read_mirror(&bytes, &member, max_bytes)?;
        if mirror.package.name != format!("@bigduu/{}-plugin", release.id)
            || mirror.package.version != release.version
        {
            return Err(invalid("npm package identity mismatch"));
        }
        if !sha256_hex(&mirror.bundle).eq_ignore_ascii_case(&release.sha256)
            || !sha256_hex(&mirror.binary).eq_ignore_ascii_case(&release.executable_sha256)
        {
            return Err(invalid("bundle or platform binary checksum mismatch"));
        }
        let signer = verify_signature(&mirror.signature, &mirror.bundle, &keys)
            .ok_or_else(|| invalid("publisher signature mismatch"))?;
        Ok((release, mirror, signer))
    })
    .await
    .map_err(|e| PluginError::Npm(e.to_string()))??;

    // Only the authenticated inner archive supplies capabilities and files.
    extract_archive(
        mirror.bundle,
        ArchiveKind::TarGz,
        staging.to_path_buf(),
        max_bytes,
    )
    .await?;
    flatten_if_single_subdir(staging).await?;
    let raw = tokio::fs::read_to_string(staging.join("plugin.json")).await?;
    if !sha256_hex(raw.as_bytes()).eq_ignore_ascii_case(&release.manifest_sha256) {
        return Err(invalid("manifest checksum mismatch"));
    }
    let manifest = PluginManifest::parse_str(&raw)?;
    if manifest.id != release.id
        || manifest.version != release.version
        || !manifest.artifacts.contains_key(os)
    {
        return Err(invalid("manifest identity or platform mismatch"));
    }
    manifest.validate()?;
    let directory = staging.join("bin").join(os);
    tokio::fs::create_dir_all(&directory).await?;
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(directory.join(executable))
        .await?;
    file.write_all(&mirror.binary).await?;
    file.flush().await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o755))
            .await?;
    }

    // Provenance identifies the signed bundle, independently of which mirror
    // transported it. This is also the identity checked by setup and runtime.
    tracing::info!(source = %registry_url(&release), "Verified official npm mirror");
    Ok((
        manifest,
        PluginSource::Url {
            url: release.url,
            sha256: Some(release.sha256),
            signed_by: Some(signer),
            insecure: false,
            allow_unsigned: false,
            allow_unverified: false,
            allow_untrusted_host: false,
        },
    ))
}

#[cfg(test)]
mod tests;
