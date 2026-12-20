//! Passive, verified package-owned Nova.app setup. No PATH lookup or desktop launch.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use actix_web::{web, HttpResponse};
use bamboo_config::PluginTrustConfig;
use bamboo_domain::mcp_config::{McpServerConfig, TransportConfig};
use bamboo_plugin::{
    InstalledPlugin, InstalledPlugins, McpTransportManifest, Platform, PluginInstallStatus,
    PluginManifest, PluginSource,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

use super::errors::plugin_error_response;
use crate::app_state::AppState;
use crate::plugin_installer::ServerPluginInstaller;

mod lifecycle;
mod update;
pub use lifecycle::start_nova_app;
pub use update::update_nova_app;

const NOVA_PUBLIC_KEY: &str = "e3c429e1be50098b12c6f45737abf457189b668535875b5b3e2b4349be86ea59";
const MAX_ARCHIVE: u64 = 128 * 1024 * 1024;
const MAX_OUTPUT: u64 = 64 * 1024;
const STATUS_TIMEOUT: Duration = Duration::from_secs(10);
const INSTALL_TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Clone, Deserialize)]
struct ConnectorRelease {
    version: String,
    bundle_url: String,
    bundle_sha256: String,
    manifest_sha256: String,
    executable_sha256: BTreeMap<String, String>,
    #[serde(default)]
    legacy_cli: bool,
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
struct AppArtifact {
    artifact_id: String,
    version: String,
    url: String,
    sha256: String,
    signing: String,
    install_mode: String,
    development: bool,
}

#[derive(Clone, Deserialize)]
struct Catalog {
    connectors: Vec<ConnectorRelease>,
    app: Option<AppArtifact>,
}

fn accepted_catalog() -> Catalog {
    // Only published, signature-verified connector and app receipts belong here.
    serde_json::from_str(include_str!("official-nova.json"))
        .expect("reviewed Nova catalog is valid JSON")
}

/// Legacy reviewed packages only. Linux requires signed metadata from its first release.
pub(crate) fn bootstrap_release() -> Option<super::bootstrap::Release> {
    if !matches!(
        (std::env::consts::OS, std::env::consts::ARCH),
        ("macos", "aarch64" | "x86_64") | ("windows", "x86_64")
    ) {
        return None;
    }
    let release = accepted_catalog().connectors.into_iter().next()?;
    Some(super::bootstrap::Release {
        distribution: None,
        version: release.version,
        manifest_sha256: release.manifest_sha256,
        executable_sha256: release.executable_sha256.get(std::env::consts::OS)?.clone(),
        id: "nova",
        sha256: release.bundle_sha256,
    })
}

fn installed_catalog(catalog: &Catalog, entry: &InstalledPlugin) -> Option<Catalog> {
    let signed = bamboo_plugin::release::installed(entry)?;
    let version = signed.version;
    let artifact_id = format!("nova-v{version}-universal-apple-darwin-development-app");
    let app = signed.app_sha256.map(|sha256| AppArtifact {
        url: format!(
            "https://github.com/bigduu/Nova/releases/download/v{version}/{artifact_id}.zip"
        ),
        artifact_id,
        version: version.clone(),
        sha256,
        signing: "ad_hoc".into(),
        install_mode: "local_ad_hoc".into(),
        development: true,
    });
    let mut connectors = catalog.connectors.clone();
    connectors.insert(
        0,
        ConnectorRelease {
            bundle_url: PluginTrustConfig::official_npm_url("nova", &version),
            version,
            bundle_sha256: signed.sha256,
            manifest_sha256: signed.manifest_sha256,
            executable_sha256: signed.executable_sha256,
            legacy_cli: false,
        },
    );
    Some(Catalog { connectors, app })
}

fn valid_artifact(artifact: &AppArtifact) -> bool {
    let parts: Vec<_> = artifact.version.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
        && !artifact.artifact_id.is_empty()
        && artifact.artifact_id.len() <= 128
        && artifact.sha256.len() == 64
        && artifact.sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
        && artifact.signing == "ad_hoc"
        && artifact.install_mode == "local_ad_hoc"
        && artifact.development
        && artifact.url == format!("https://github.com/bigduu/Nova/releases/download/v{0}/nova-v{0}-universal-apple-darwin-development-app.zip", artifact.version)
}

#[derive(Clone, Serialize)]
struct Host {
    os: String,
    arch: String,
    supported: bool,
    reason: Option<&'static str>,
}

impl Host {
    fn detect() -> Self {
        Self::for_platform(std::env::consts::OS, std::env::consts::ARCH)
    }

    fn for_platform(os: &str, arch: &str) -> Self {
        let reason = match (os, arch) {
            ("macos", "aarch64" | "x86_64") => None,
            ("windows", _) | ("linux", "x86_64" | "aarch64") => Some("app_not_required"),
            _ => Some("unsupported_host"),
        };
        Self {
            os: os.into(),
            arch: arch.into(),
            supported: reason.is_none(),
            reason,
        }
    }
}

#[derive(Serialize)]
struct Connector {
    state: &'static str,
    version: Option<String>,
    reason: Option<&'static str>,
}

#[derive(Serialize)]
struct Availability {
    available: bool,
    reason: Option<&'static str>,
}

#[derive(Serialize)]
struct Capability {
    supported: bool,
    reason: Option<&'static str>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum AppStateKind {
    Missing,
    Installed,
    AlreadyInstalled,
    Unsupported,
    Error,
}

/// Nova's finite setup report, not an MCP connection or a permission probe.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AppReport {
    success: bool,
    state: AppStateKind,
    message: String,
    next_action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    signing: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    development: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connector_compatible: Option<bool>,
}

#[derive(Serialize)]
struct Setup {
    npm_version: Option<String>,
    plugin_id: &'static str,
    host: Host,
    connector: Connector,
    capability: Capability,
    app: Option<AppReport>,
    install: Availability,
    update: Availability,
    artifact: Option<AppArtifact>,
    manual_guidance: String,
    desktop_server_id: Option<String>,
    desktop_readiness: &'static str,
    observation: lifecycle::Observation,
    start: Availability,
}

struct Inspection {
    report: Setup,
    command: Option<VerifiedCli>,
}

/// Keep the exact verified bytes private and alive until the owned child is reaped.
struct VerifiedCli {
    _temporary: tempfile::TempDir,
    executable: PathBuf,
}

impl VerifiedCli {
    async fn snapshot(bytes: &[u8], temporary: tempfile::TempDir) -> Result<Self, ()> {
        let executable = temporary
            .path()
            .join(if cfg!(windows) { "nova.exe" } else { "nova" });
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o500);
        let mut file = options.open(&executable).await.map_err(|_| ())?;
        file.write_all(bytes).await.map_err(|_| ())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o500))
                .await
                .map_err(|_| ())?;
        }
        file.sync_all().await.map_err(|_| ())?;
        // Close this process's writer before exposing the private snapshot.
        // A concurrent fork can briefly retain a duplicate; Linux spawn handles
        // that exact transient within the original operation budget.
        drop(file.into_std().await);
        Ok(Self {
            _temporary: temporary,
            executable,
        })
    }
}

fn trust_reason(trust: &PluginTrustConfig, source_trusted: bool) -> Option<&'static str> {
    if !trust.effective_trusted_keys().iter().any(|key| {
        key.algorithm.eq_ignore_ascii_case("ed25519")
            && key.public_key.eq_ignore_ascii_case(NOVA_PUBLIC_KEY)
    }) {
        Some("publisher_not_trusted")
    } else if !source_trusted {
        Some("source_not_trusted")
    } else {
        None
    }
}

fn plain(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    !metadata.file_type().is_symlink()
}

async fn verified_bytes(
    path: &Path,
    expected: &str,
    max: u64,
    executable: bool,
) -> Result<Vec<u8>, ()> {
    if !plain(&tokio::fs::symlink_metadata(path).await.map_err(|_| ())?) {
        return Err(());
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = options.open(path).await.map_err(|_| ())?;
    let metadata = file.metadata().await.map_err(|_| ())?;
    if !plain(&metadata) || !metadata.is_file() || metadata.len() == 0 || metadata.len() > max {
        return Err(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if executable && metadata.permissions().mode() & 0o111 == 0 {
            return Err(());
        }
    }
    #[cfg(not(unix))]
    let _ = executable;
    let mut bytes = Vec::new();
    file.take(max + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| ())?;
    if bytes.len() as u64 != metadata.len()
        || bytes.len() as u64 > max
        || !hex::encode(Sha256::digest(&bytes)).eq_ignore_ascii_case(expected)
    {
        return Err(());
    }
    Ok(bytes)
}

/// Select the accepted receipt that describes the bytes actually installed.
///
/// `connectors` is a list of accepted *receipts*, not one row per version: a
/// release can be re-cut under the same version (Nova v0.3.1 was republished on
/// 2026-10-25), and an existing install keeps the digests of the bytes it
/// originally fetched. Matching on version alone therefore breaks installs
/// whenever an additional receipt is accepted, and picking the newest receipt
/// for an old install would verify the wrong manifest/executable.
///
/// The install record's own pinned digest is authoritative, so prefer the
/// receipt whose `bundle_sha256` it records. When no receipt matches, fall back
/// to a lone same-version receipt so the existing validation can still report
/// the mismatch itself (it re-checks the installed digest).
fn receipt_for<'a>(catalog: &'a Catalog, entry: &InstalledPlugin) -> Option<&'a ConnectorRelease> {
    let installed = match &entry.source {
        PluginSource::Url {
            sha256: Some(hash), ..
        } => hash,
        PluginSource::Npm {
            bundle: Some(bundle),
            ..
        } => &bundle.sha256,
        _ => return None,
    };
    catalog
        .connectors
        .iter()
        .find(|release| {
            release.version == entry.version
                && release.bundle_sha256.eq_ignore_ascii_case(installed)
        })
        .or_else(|| {
            let mut same_version = catalog
                .connectors
                .iter()
                .filter(|release| release.version == entry.version);
            let only = same_version.next()?;
            same_version.next().is_none().then_some(only)
        })
}

pub(super) struct LegacyRegistration {
    pub servers: Vec<McpServerConfig>,
    pub prompts: Vec<bamboo_plugin::PluginPromptPreset>,
}

pub(super) async fn legacy_registration(
    state: &AppState,
    entry: &InstalledPlugin,
    target: &str,
) -> Option<LegacyRegistration> {
    let mut catalog = accepted_catalog();
    if let Some(installed) = installed_catalog(&catalog, entry) {
        catalog = installed;
    }
    legacy_registration_for(state, entry, &catalog, std::env::consts::OS, target).await
}

async fn legacy_registration_for(
    state: &AppState,
    entry: &InstalledPlugin,
    catalog: &Catalog,
    os: &str,
    target: &str,
) -> Option<LegacyRegistration> {
    // Multiple receipts can describe a single version. Never replace a
    // same-version install, even if the first receipt has a different digest.
    if bamboo_plugin::release::stable(target)? <= bamboo_plugin::release::stable(&entry.version)? {
        return None;
    }
    let release = receipt_for(catalog, entry)?;
    let (_, manifest) = verified_connector(state, entry, release, os).await.ok()?;
    let provides = manifest.provides;
    let registered = bamboo_plugin::RegisteredCapabilities {
        mcp_server_ids: provides.mcp_servers.iter().map(|m| m.id.clone()).collect(),
        skill_dirs: provides.skills,
        preset_ids: provides.prompts.iter().map(|p| p.id.clone()).collect(),
        ..Default::default()
    };
    if entry.registered != registered {
        return None;
    }
    let platform = Platform::parse(os)?;
    let servers = provides
        .mcp_servers
        .iter()
        .map(|m| m.resolve(&entry.plugin_dir, "nova", platform).ok())
        .collect::<Option<_>>()?;
    Some(LegacyRegistration {
        servers,
        prompts: provides.prompts,
    })
}

async fn verified_connector(
    state: &AppState,
    entry: &InstalledPlugin,
    release: &ConnectorRelease,
    os: &str,
) -> Result<(Vec<u8>, PluginManifest), ()> {
    if entry.status != PluginInstallStatus::Installed
        || entry.id != "nova"
        || entry.version != release.version
        || !entry
            .source
            .official_digest("nova", &release.version, &release.bundle_url)
            .is_some_and(|hash| hash.eq_ignore_ascii_case(&release.bundle_sha256))
    {
        return Err(());
    }
    let root = tokio::fs::canonicalize(&state.app_data_dir)
        .await
        .map_err(|_| ())?;
    let mut directory = root.clone();
    for component in ["plugins", "nova", "bin", os] {
        directory.push(component);
        let metadata = tokio::fs::symlink_metadata(&directory)
            .await
            .map_err(|_| ())?;
        if !plain(&metadata) || !metadata.is_dir() {
            return Err(());
        }
    }
    if entry.plugin_dir != state.app_data_dir.join("plugins/nova")
        || tokio::fs::canonicalize(&entry.plugin_dir)
            .await
            .map_err(|_| ())?
            != root.join("plugins/nova")
    {
        return Err(());
    }
    let manifest_path = root.join("plugins/nova/plugin.json");
    let manifest_bytes =
        verified_bytes(&manifest_path, &release.manifest_sha256, 64 * 1024, false).await?;
    let manifest: PluginManifest = serde_json::from_slice(&manifest_bytes).map_err(|_| ())?;
    manifest.validate().map_err(|_| ())?;
    if manifest.id != "nova"
        || manifest.version != entry.version
        || desktop_entry(&manifest).is_none()
    {
        return Err(());
    }
    let command = directory.join(if os == "windows" { "nova.exe" } else { "nova" });
    let platform =
        crate::plugin_source::official_npm::binary_platform("nova", os, std::env::consts::ARCH)
            .ok_or(())?;
    let bytes = verified_bytes(
        &command,
        release.executable_sha256.get(platform).ok_or(())?,
        MAX_ARCHIVE,
        true,
    )
    .await?;
    Ok((bytes, manifest))
}

async fn validated_cli(
    state: &AppState,
    entry: &InstalledPlugin,
    release: &ConnectorRelease,
    os: &str,
) -> Result<(VerifiedCli, PluginManifest), ()> {
    let (bytes, manifest) = verified_connector(state, entry, release, os).await?;
    let mut private = tempfile::Builder::new();
    private.prefix("bamboo-nova-cli-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        private.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let command = VerifiedCli::snapshot(&bytes, private.tempdir().map_err(|_| ())?).await?;
    Ok((command, manifest))
}

fn desktop_entry(manifest: &PluginManifest) -> Option<&bamboo_plugin::McpServerManifestEntry> {
    let mut entries = manifest
        .provides
        .mcp_servers
        .iter()
        .filter(|entry| entry.id == "nova");
    let entry = entries.next()?;
    if entries.next().is_some() || !entry.enabled {
        return None;
    }
    matches!(&entry.transport, McpTransportManifest::Stdio { command, args, cwd: None, env }
        if command == "${platform_bin}" && args == &["mcp"] && env.is_empty())
    .then_some(entry)
}

fn desktop_server_id(
    entry: &InstalledPlugin,
    manifest: &PluginManifest,
    os: &str,
    servers: &[McpServerConfig],
) -> Option<String> {
    // Match the installer's literal token resolution, not canonical aliases
    // (Windows extended paths and macOS /var vs /private/var differ).
    let expected = desktop_entry(manifest)?
        .resolve(&entry.plugin_dir, &manifest.id, Platform::parse(os)?)
        .ok()?;
    let TransportConfig::Stdio(expected) = expected.transport else {
        return None;
    };
    if !entry
        .registered
        .mcp_server_ids
        .iter()
        .any(|id| id == "nova")
    {
        return None;
    }
    let mut matches = servers.iter().filter(|server| server.id == "nova");
    let server = matches.next()?;
    if matches.next().is_some() || !server.enabled {
        return None;
    }
    match &server.transport {
        TransportConfig::Stdio(config)
            if config.command == expected.command
                && config.args == expected.args
                && config.cwd == expected.cwd
                && config.env == expected.env
                && config.env_encrypted.is_empty()
                && config.env_credential_refs.is_empty() =>
        {
            Some(server.id.clone())
        }
        _ => None,
    }
}

async fn read_bounded(reader: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(MAX_OUTPUT + 1).read_to_end(&mut bytes).await?;
    if bytes.len() as u64 > MAX_OUTPUT {
        return Err(std::io::Error::other("Nova CLI output exceeded the limit"));
    }
    Ok(bytes)
}

/// Own the unreaped leader until group cleanup can no longer signal its PGID.
#[cfg(unix)]
struct ProcessGroup {
    child: tokio::process::Child,
    armed: bool,
}
#[cfg(unix)]
impl ProcessGroup {
    async fn wait_without_reaping(&mut self) -> std::io::Result<()> {
        let pid = self
            .child
            .id()
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::ECHILD))?;
        loop {
            match observe_exit(pid) {
                Ok(true) => return Ok(()),
                Ok(false) => tokio::time::sleep(Duration::from_millis(25)).await,
                Err(error) => {
                    self.armed = false;
                    return Err(error);
                }
            }
        }
    }

    fn stop(&mut self) -> std::io::Result<()> {
        if !std::mem::replace(&mut self.armed, false) {
            return Err(std::io::Error::from_raw_os_error(libc::ECHILD));
        }
        let pid = self
            .child
            .id()
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::ECHILD))?;
        let exited = observe_exit(pid)?;
        let group = i32::try_from(pid).map_err(std::io::Error::other)?;
        // SAFETY: WNOWAIT proved this unreaped Child still pins our dedicated group.
        if unsafe { libc::killpg(group, libc::SIGKILL) } == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) && exited {
            return Ok(());
        }
        #[cfg(target_os = "macos")]
        if error.raw_os_error() == Some(libc::EPERM) {
            return confirm_zombie_group(pid);
        }
        Err(error)
    }
}
#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

#[cfg(unix)]
fn observe_exit(pid: u32) -> std::io::Result<bool> {
    loop {
        // This synchronous scope keeps platform siginfo pointers out of async state.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: waitid initializes info without reaping our owned child.
        if unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
            )
        } != 0
        {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        // SAFETY: successful waitid initializes the SIGCHLD fields; zero means running.
        return Ok(unsafe { info.si_pid() != 0 });
    }
}

/// Darwin excludes zombies from killpg's permission scan. Never infer stop from EPERM.
#[cfg(target_os = "macos")]
fn confirm_zombie_group(group: u32) -> std::io::Result<()> {
    use std::io;
    let snapshot = || -> io::Result<Vec<(u32, u64, u64)>> {
        // XNU's bounded list must not fill: a full window can hide truncation.
        let mut pids = [0 as libc::pid_t; 20];
        // SAFETY: the typed buffer matches the writable byte count; capture errno now.
        let (count, error) = unsafe {
            *libc::__error() = 0;
            let count = libc::proc_listpgrppids(
                group as libc::pid_t,
                pids.as_mut_ptr().cast(),
                std::mem::size_of_val(&pids) as libc::c_int,
            );
            (count, *libc::__error())
        };
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error));
        }
        if count <= 0 || count as usize >= pids.len() {
            return Err(io::Error::other("incomplete owned group PID list"));
        }
        let mut pids = pids[..count as usize].to_vec();
        pids.sort_unstable();
        if !pids.contains(&(group as libc::pid_t))
            || pids.iter().any(|pid| *pid <= 0)
            || pids.windows(2).any(|pair| pair[0] == pair[1])
        {
            return Err(io::Error::other("invalid owned group PID list"));
        }
        let mut identities = Vec::with_capacity(pids.len());
        for pid in pids {
            // SAFETY: libc's typed ABI; arg=1 includes the unreaped zombie leader.
            let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let (count, error) = unsafe {
                *libc::__error() = 0;
                let count = libc::proc_pidinfo(
                    pid,
                    libc::PROC_PIDTBSDINFO,
                    1,
                    (&mut info as *mut libc::proc_bsdinfo).cast(),
                    std::mem::size_of_val(&info) as libc::c_int,
                );
                (count, *libc::__error())
            };
            if error != 0 {
                return Err(io::Error::from_raw_os_error(error));
            }
            if count != std::mem::size_of_val(&info) as libc::c_int
                || info.pbi_pid != pid as u32
                || info.pbi_pgid != group
                || info.pbi_status != libc::SZOMB
                || info.pbi_start_tvsec == 0
            {
                return Err(io::Error::other("owned group is not verified zombie-only"));
            }
            identities.push((info.pbi_pid, info.pbi_start_tvsec, info.pbi_start_tvusec));
        }
        Ok(identities)
    };
    // All observed members are zombies and cannot fork. Recheck exact membership/birth.
    if snapshot()? != snapshot()? {
        return Err(io::Error::other("owned group changed during observation"));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
async fn spawn_verified_cli(
    process: &mut tokio::process::Command,
    budget: Duration,
) -> Result<(tokio::process::Child, Duration), &'static str> {
    spawn_verified_cli_with(budget, || process.spawn()).await
}

#[cfg(target_os = "linux")]
async fn spawn_verified_cli_with(
    budget: Duration,
    mut spawn: impl FnMut() -> std::io::Result<tokio::process::Child>,
) -> Result<(tokio::process::Child, Duration), &'static str> {
    let started = tokio::time::Instant::now();
    let mut retry_delay = Duration::from_millis(1);
    let error = loop {
        match spawn() {
            Ok(child) => return Ok((child, budget.saturating_sub(started.elapsed()))),
            Err(error) => {
                // ETXTBSY refuses exec before the CLI can run. Retry only this
                // condition, using the same verified private path and args.
                let remaining = budget.saturating_sub(started.elapsed());
                if error.raw_os_error() != Some(libc::ETXTBSY) || remaining.is_zero() {
                    break error;
                }
                // Failed exec can still create a process. Back off a persistent
                // busy writer instead of forking every millisecond for minutes.
                tokio::time::sleep(remaining.min(retry_delay)).await;
                retry_delay = retry_delay.saturating_mul(2).min(Duration::from_secs(1));
                if started.elapsed() >= budget {
                    break error;
                }
            }
        }
    };
    #[cfg(test)]
    eprintln!(
        "Nova verified CLI spawn failed: kind={:?} raw_os_error={:?}",
        error.kind(),
        error.raw_os_error()
    );
    #[cfg(not(test))]
    let _ = error;
    Err("status_failed")
}

async fn run_cli(
    command: &VerifiedCli,
    args: &[OsString],
    timeout: Duration,
    legacy: bool,
) -> Result<AppReport, &'static str> {
    let mut process = tokio::process::Command::new(&command.executable);
    process
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(cfg!(not(unix)));
    #[cfg(unix)]
    process.process_group(0);
    #[cfg(target_os = "linux")]
    let (child, read_timeout) = spawn_verified_cli(&mut process, timeout).await?;
    #[cfg(not(target_os = "linux"))]
    let (child, read_timeout) = (process.spawn().map_err(|_| "status_failed")?, timeout);
    #[cfg(unix)]
    let mut child = ProcessGroup { child, armed: true };
    #[cfg(not(unix))]
    let mut child = child;
    #[cfg(unix)]
    let pipes = &mut child.child;
    #[cfg(not(unix))]
    let pipes = &mut child;
    let stdout = pipes.stdout.take().expect("piped Nova stdout");
    let stderr = pipes.stderr.take().expect("piped Nova stderr");
    let result = tokio::time::timeout(read_timeout, async {
        #[cfg(unix)]
        let wait = child.wait_without_reaping();
        #[cfg(not(unix))]
        let wait = child.wait();
        tokio::try_join!(read_bounded(stdout), read_bounded(stderr), wait)
    })
    .await;
    // Disarm group signaling before the only reaping wait, including cancellation.
    #[cfg(unix)]
    let status = {
        child.stop().map_err(|_| "invalid_report")?;
        child.child.wait().await.map_err(|_| "invalid_report")?
    };
    #[cfg(not(unix))]
    {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
    #[cfg(unix)]
    let result = result.map(|joined| joined.map(|(stdout, stderr, ())| (stdout, stderr, status)));
    let (stdout, stderr, status) = result
        .map_err(|_| "status_timeout")?
        .map_err(|_| "invalid_report")?;
    let report: AppReport = serde_json::from_slice(&stdout).map_err(|_| {
        if legacy
            && !status.success()
            && String::from_utf8_lossy(&stderr).contains("unrecognized subcommand 'app'")
        {
            "legacy_cli_unavailable"
        } else {
            "invalid_report"
        }
    })?;
    if status.success() != report.success
        || report.message.is_empty()
        || report.next_action.is_empty()
        || report.message.len() > 8192
        || report.next_action.len() > 8192
        || report
            .signing
            .as_deref()
            .is_some_and(|signing| !matches!(signing, "ad_hoc" | "developer_id" | "other"))
        || (report.success
            && !matches!(
                report.state,
                AppStateKind::Missing | AppStateKind::Installed
            ))
        || (!report.success
            && matches!(
                report.state,
                AppStateKind::Missing | AppStateKind::Installed
            ))
        || (report.state == AppStateKind::Installed
            && (report.version.is_none()
                || report.path.is_none()
                || report.signing.is_none()
                || report.development.is_none()
                || report.connector_compatible.is_none()))
    {
        return Err("invalid_report");
    }
    Ok(report)
}

fn manual_guidance(reason: Option<&str>) -> String {
    match reason {
        Some("app_not_required") => "Windows and Linux use the packaged Nova MCP server directly. No separate Nova.app is required.",
        Some("legacy_cli_unavailable") => "This verified connector does not support Nova.app setup. Upgrade the official Nova plugin to a reviewed release with structured app setup, or follow its release guide manually.",
        Some("unsupported_host") => "Nova.app setup supports macOS Apple Silicon and Intel only.",
        Some("artifact_unavailable") => "No matching published app archive has been accepted yet. Follow the official Nova release guide; do not substitute a moving latest URL.",
        _ => "Install a verified official Nova plugin first. Setup never launches Nova.app or grants privacy permissions. After explicit local ad-hoc installation, open Nova.app and grant permissions yourself, then reconnect only its owned desktop MCP server. No keychain or certificate is created; permission continuity across upgrades is not guaranteed. If an install response is lost, refresh status before retrying.",
    }.into()
}

async fn inspect_locked(
    state: &web::Data<AppState>,
    host: Host,
    catalog: &Catalog,
) -> Result<Inspection, bamboo_plugin::PluginError> {
    let registry =
        InstalledPlugins::load(&state.app_data_dir.join("plugins/installed.json")).await?;
    let entry = registry.get_unique("nova")?;
    let installed = entry.and_then(|entry| installed_catalog(catalog, entry));
    let catalog = installed.as_ref().unwrap_or(catalog);
    let mut connector = Connector {
        state: "missing",
        version: entry.map(|entry| entry.version.clone()),
        reason: Some("connector_missing"),
    };
    let mut capability = Capability {
        supported: false,
        reason: host.reason.or(Some("connector_missing")),
    };
    let mut app = None;
    let mut command = None;
    let mut desktop_manifest = None;
    let config = state.config.read().await;
    if let Some(entry) = entry {
        connector.state = if entry.status == PluginInstallStatus::Installing {
            "installing"
        } else {
            "unverified"
        };
        connector.reason = Some(if entry.status == PluginInstallStatus::Installing {
            "incomplete_install"
        } else {
            "unverified_install"
        });
        if let Some(release) = receipt_for(catalog, entry) {
            let trust = &config.plugin_trust;
            let trusted = match &entry.source {
                PluginSource::Npm { .. } => trust.trusts_official_npm("nova", &release.version),
                _ => trust.is_host_trusted(&release.bundle_url),
            };
            let reason = trust_reason(trust, trusted);
            connector.reason = reason.or(connector.reason);
            let eligible_abi = matches!(
                (host.os.as_str(), host.arch.as_str()),
                ("macos" | "linux", "x86_64" | "aarch64") | ("windows", "x86_64")
            );
            if eligible_abi && reason.is_none() {
                if let Ok((binary, manifest)) = validated_cli(state, entry, release, &host.os).await
                {
                    connector.state = "verified";
                    connector.reason = None;
                    command = Some(binary);
                    desktop_manifest = Some(manifest);
                }
            }
        }
    }
    let trust = config.plugin_trust.clone();
    drop(config);
    if host.supported {
        capability.reason = connector.reason;
        if let (Some(binary), Some(entry)) = (&command, entry) {
            let legacy = receipt_for(catalog, entry).is_some_and(|r| r.legacy_cli);
            match run_cli(
                binary,
                &["app".into(), "status".into()],
                STATUS_TIMEOUT,
                legacy,
            )
            .await
            {
                Ok(report) => {
                    capability.supported = true;
                    capability.reason = None;
                    app = Some(report);
                }
                Err(reason) => capability.reason = Some(reason),
            }
        }
    }
    let artifact = catalog.app.clone();
    let artifact_reason = host
        .reason
        .or(connector.reason)
        .or(capability.reason)
        .or_else(|| {
            artifact
                .as_ref()
                .map_or(Some("artifact_unavailable"), |artifact| {
                    if !valid_artifact(artifact) {
                        Some("invalid_artifact_metadata")
                    } else if entry.is_none_or(|entry| entry.version != artifact.version) {
                        Some("connector_version_mismatch")
                    } else {
                        trust_reason(&trust, trust.is_host_trusted(&artifact.url))
                    }
                })
        });
    let update = update::availability(artifact_reason, app.as_ref(), artifact.as_ref());
    let unavailable = artifact_reason.or_else(|| {
        (!app
            .as_ref()
            .is_some_and(|report| report.success && report.state == AppStateKind::Missing))
        .then_some("app_not_missing")
    });
    let guidance = app
        .as_ref()
        .map(|report| report.next_action.clone())
        .unwrap_or_else(|| manual_guidance(unavailable));
    // CLI status can take time. Recheck the exact owned transport against the
    // current configuration before associating an MCP snapshot with this App.
    let desktop_id = match (entry, desktop_manifest.as_ref()) {
        (Some(entry), Some(manifest)) => desktop_server_id(
            entry,
            manifest,
            &host.os,
            &state.config.read().await.mcp.servers,
        ),
        _ => None,
    };
    let start = lifecycle::start_availability(&host, &connector, &capability, app.as_ref());
    let observation = lifecycle::observe(state, desktop_id.as_deref());
    Ok(Inspection {
        command,
        report: Setup {
            plugin_id: "nova",
            npm_version: catalog
                .connectors
                .first()
                .filter(|r| {
                    bamboo_plugin::release::stable(&r.version)
                        >= bamboo_plugin::release::stable(
                            bamboo_config::plugin_trust::NOVA_UNIFIED_MINIMUM,
                        )
                })
                .filter(|r| {
                    host.os != "linux"
                        || crate::plugin_source::official_npm::binary_platform(
                            "nova", &host.os, &host.arch,
                        )
                        .is_some_and(|platform| r.executable_sha256.contains_key(platform))
                })
                .map(|release| release.version.clone()),
            host,
            connector,
            capability,
            app,
            update,
            install: Availability {
                available: unavailable.is_none(),
                reason: unavailable,
            },
            artifact,
            manual_guidance: guidance,
            desktop_server_id: desktop_id,
            desktop_readiness: "not_tested",
            observation,
            start,
        },
    })
}

async fn download_archive(
    artifact: &AppArtifact,
) -> Result<(tempfile::TempDir, PathBuf), &'static str> {
    let client = reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::limited(5))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|_| "download_failed")?;
    let response = client
        .get(&artifact.url)
        .send()
        .await
        .map_err(|_| "download_failed")?;
    save_archive(response, &artifact.sha256, MAX_ARCHIVE).await
}

async fn save_archive(
    response: reqwest::Response,
    expected_sha256: &str,
    max: u64,
) -> Result<(tempfile::TempDir, PathBuf), &'static str> {
    if !response.status().is_success() {
        return Err("download_failed");
    }
    if response.content_length().is_some_and(|size| size > max) {
        return Err("download_too_large");
    }
    let mut directory = tempfile::Builder::new();
    directory.prefix("bamboo-nova-app-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        directory.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let temporary = directory.tempdir().map_err(|_| "download_failed")?;
    let archive = temporary.path().join("nova-app.zip");
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options
        .open(&archive)
        .await
        .map_err(|_| "download_failed")?;
    let mut stream = response.bytes_stream();
    let mut total = 0u64;
    let mut hasher = Sha256::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "download_failed")?;
        total += chunk.len() as u64;
        if total > max {
            return Err("download_too_large");
        }
        hasher.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|_| "download_failed")?;
    }
    file.sync_all().await.map_err(|_| "download_failed")?;
    if total == 0 || !hex::encode(hasher.finalize()).eq_ignore_ascii_case(expected_sha256) {
        return Err("archive_checksum_mismatch");
    }
    Ok((temporary, archive))
}

async fn run_owned_operation<T: 'static>(
    state: web::Data<AppState>,
    operation: impl Future<Output = T> + 'static,
) -> Result<T, tokio::task::JoinError> {
    // Cancelled waiters must disappear before any work is detached. Once started,
    // retain the snapshot/lock until the operation's bounded cleanup completes.
    let installer = ServerPluginInstaller::new(state);
    let guard = installer.begin_operation().await;
    actix_web::rt::spawn(async move {
        let _guard = guard;
        operation.await
    })
    .await
}

pub async fn nova_app(state: web::Data<AppState>) -> HttpResponse {
    let operation_state = state.clone();
    match run_owned_operation(state, async move {
        inspect_locked(&operation_state, Host::detect(), &accepted_catalog())
            .await
            .map(|inspection| inspection.report)
    })
    .await
    {
        Ok(Ok(report)) => HttpResponse::Ok().json(report),
        Ok(Err(error)) => plugin_error_response(&error),
        Err(_) => plugin_error_response(&bamboo_plugin::PluginError::Io(std::io::Error::other(
            "Nova status task failed",
        ))),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppInstallRequest {
    artifact_id: Option<String>,
}

async fn install_locked(
    state: web::Data<AppState>,
    request: AppInstallRequest,
) -> Result<Setup, &'static str> {
    let catalog = accepted_catalog();
    let inspection = inspect_locked(&state, Host::detect(), &catalog)
        .await
        .map_err(|_| "invalid_registry")?;
    if !inspection.report.install.available {
        return Err(inspection
            .report
            .install
            .reason
            .unwrap_or("setup_unavailable"));
    }
    let artifact = inspection
        .report
        .artifact
        .as_ref()
        .ok_or("artifact_unavailable")?;
    if request
        .artifact_id
        .as_ref()
        .is_some_and(|id| id != &artifact.artifact_id)
    {
        return Err("artifact_changed");
    }
    inspection.command.ok_or("unverified_install")?;
    let (_temporary, archive) = download_archive(artifact).await?;
    install_downloaded(&state, Host::detect(), &catalog, artifact, &archive).await
}

fn install_arguments(artifact: &AppArtifact, archive: &Path) -> [OsString; 7] {
    [
        "app".into(),
        "install".into(),
        "--archive".into(),
        archive.as_os_str().to_owned(),
        "--sha256".into(),
        artifact.sha256.clone().into(),
        "--local-sign".into(),
    ]
}

async fn install_downloaded(
    state: &web::Data<AppState>,
    host: Host,
    catalog: &Catalog,
    artifact: &AppArtifact,
    archive: &Path,
) -> Result<Setup, &'static str> {
    // Policy, managed bytes and app existence may have changed during download.
    let fresh = inspect_locked(state, host.clone(), catalog)
        .await
        .map_err(|_| "invalid_registry")?;
    if !fresh.report.install.available {
        return Err(fresh.report.install.reason.unwrap_or("setup_unavailable"));
    }
    let command = fresh.command.ok_or("unverified_install")?;
    let report = run_cli(
        &command,
        &install_arguments(artifact, archive),
        INSTALL_TIMEOUT,
        false,
    )
    .await?;
    if !report.success || report.state != AppStateKind::Installed {
        return Err(if report.state == AppStateKind::AlreadyInstalled {
            "already_installed"
        } else {
            "install_failed"
        });
    }
    let fresh = inspect_locked(state, host, catalog)
        .await
        .map_err(|_| "invalid_registry")?
        .report;
    if !confirmed(&fresh, artifact) {
        return Err("install_unconfirmed");
    }
    Ok(fresh)
}

fn confirmed(setup: &Setup, artifact: &AppArtifact) -> bool {
    setup.app.as_ref().is_some_and(|report| {
        report.success
            && report.state == AppStateKind::Installed
            && report.version.as_deref() == Some(artifact.version.as_str())
            && report.connector_compatible == Some(true)
            && report.signing.as_deref() == Some("ad_hoc")
            && report.development == Some(true)
    })
}

/// Explicit user action; cancellation removes queued work, while started work owns cleanup.
pub async fn install_nova_app(
    state: web::Data<AppState>,
    body: web::Json<AppInstallRequest>,
) -> HttpResponse {
    let request = body.into_inner();
    match run_owned_operation(state.clone(), install_locked(state, request)).await {
        Ok(Ok(report)) => HttpResponse::Created().json(report),
        result => {
            let reason = match result {
                Ok(Err(reason)) => reason,
                _ => "install_failed",
            };
            if reason == "artifact_changed" {
                HttpResponse::BadRequest().json(serde_json::json!({"error":{"type":"official_nova_unavailable","reason":reason}}))
            } else {
                HttpResponse::Conflict().json(serde_json::json!({"error":{"type":"official_nova_unavailable","reason":reason}}))
            }
        }
    }
}

#[cfg(test)]
mod tests;
