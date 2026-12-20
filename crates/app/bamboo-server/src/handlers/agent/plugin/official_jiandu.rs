//! Reviewed first-party metadata over the existing plugin install authority.
//! No memory server is registered: external clients share the active store.

use std::collections::BTreeMap;
#[cfg(test)]
use std::path::{Path, PathBuf};

use actix_web::{web, HttpResponse};
use bamboo_config::{PluginTrustConfig, JIANDU_PLUGIN_PUBLIC_KEY};
use bamboo_plugin::PluginSource;
use bamboo_plugin::{InstallDisposition, InstalledPlugin, InstalledPlugins, PluginInstallStatus};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use sha2::{Digest, Sha256};

use super::{api_types::to_view, errors::plugin_error_response};
use crate::app_state::AppState;
use crate::plugin_installer::ServerPluginInstaller;
use crate::plugin_source::install_server_plugin_from_source_with_event_sink_grants;

mod desktop;
pub use desktop::{install_jiandu_app, update_jiandu_app};
mod publisher_trust;
pub use publisher_trust::{change_publisher_policy, publisher_policy, trust_official_jiandu};
use publisher_trust::{observe_trust, PublisherTrustAction};

use bamboo_memory::memory_store::receipt::{valid_provenance, validated_executable, Release};

#[derive(Deserialize)]
struct Catalog {
    release: Option<Release>,
    #[serde(default)]
    legacy_releases: Vec<Release>,
}

fn accepted_catalog() -> Catalog {
    // Populated only from published, signature-verified release receipts.
    serde_json::from_str(bamboo_memory::memory_store::OFFICIAL_JIANDU_JSON)
        .expect("reviewed Jiandu catalog is valid JSON")
}

#[derive(Clone, Serialize)]
struct Host {
    os: String,
    arch: String,
    libc: Option<String>,
    supported: bool,
    reason: Option<&'static str>,
}

impl Host {
    fn detect() -> Self {
        Self::for_platform(
            std::env::consts::OS,
            std::env::consts::ARCH,
            runtime_glibc(),
        )
    }

    fn for_platform(os: &str, arch: &str, libc: Option<String>) -> Self {
        let reason = match (os, arch) {
            ("macos", "x86_64" | "aarch64") | ("windows", "x86_64") => None,
            ("linux", "x86_64") if libc.as_deref().is_some_and(glibc_supported) => None,
            ("linux", "x86_64") => Some("glibc_2_35_required"),
            _ => Some("unsupported_host"),
        };
        Self {
            os: os.into(),
            arch: arch.into(),
            libc,
            supported: reason.is_none(),
            reason,
        }
    }
}

fn glibc_supported(version: &str) -> bool {
    let mut parts = version.split('.');
    match (
        parts.next().and_then(|v| v.parse::<u32>().ok()),
        parts.next().and_then(|v| v.parse::<u32>().ok()),
    ) {
        (Some(major), Some(minor)) => (major, minor) >= (2, 35),
        _ => false,
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn runtime_glibc() -> Option<String> {
    // glibc returns a process-lifetime NUL-terminated string. No subprocess or PATH.
    Some(
        unsafe { std::ffi::CStr::from_ptr(libc::gnu_get_libc_version()) }
            .to_string_lossy()
            .into_owned(),
    )
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn runtime_glibc() -> Option<String> {
    None
}

#[derive(Serialize)]
struct Availability {
    available: bool,
    reason: Option<&'static str>,
}
#[derive(Serialize)]
struct Trust {
    trusted: bool,
    reason: Option<&'static str>,
}
#[derive(Serialize)]
struct Installed {
    state: &'static str,
    version: Option<String>,
    reason: Option<&'static str>,
}
#[derive(Serialize)]
struct ExternalClient {
    command: String,
    args: Vec<String>,
}
#[derive(Serialize)]
struct Setup {
    npm_version: Option<String>,
    plugin_id: &'static str,
    host: Host,
    release: Option<Release>,
    trust: Trust,
    trust_action: Option<PublisherTrustAction>,
    install: Availability,
    installed: Installed,
    external_client: Option<ExternalClient>,
    #[serde(skip_serializing_if = "Option::is_none")]
    desktop: Option<desktop::Desktop>,
}

fn trust_reason(
    trust: &PluginTrustConfig,
    release: Option<&Release>,
    legacy_url: bool,
) -> Option<&'static str> {
    if !trust.effective_trusted_keys().iter().any(|key| {
        key.algorithm.eq_ignore_ascii_case("ed25519")
            && key
                .public_key
                .eq_ignore_ascii_case(JIANDU_PLUGIN_PUBLIC_KEY)
    }) {
        return Some("publisher_not_trusted");
    }
    if let Some(release) = release {
        if !release.source_trusted(trust, legacy_url) {
            return Some("source_not_trusted");
        }
    }
    None
}

async fn setup(
    state: &web::Data<AppState>,
    host: Host,
    catalog: &Catalog,
) -> Result<Setup, bamboo_plugin::PluginError> {
    let installer = ServerPluginInstaller::new(state.clone());
    // Same lock as install/update/remove: no replacement while reading provenance/files.
    let _guard = installer.begin_operation().await;
    setup_locked(state, host, catalog, None).await
}

async fn setup_locked(
    state: &web::Data<AppState>,
    host: Host,
    catalog: &Catalog,
    target: Option<super::desktop_app::AppArtifact>,
) -> Result<Setup, bamboo_plugin::PluginError> {
    let installer = ServerPluginInstaller::new(state.clone());
    let registry =
        InstalledPlugins::load(&state.app_data_dir.join("plugins/installed.json")).await?;
    let entry = registry.get_unique("jiandu")?;
    // Setup reports the accepted release for the installed connector so its
    // external MCP configuration remains available until an explicit update.
    let legacy_release = catalog.legacy_releases.iter().find(|release| {
        entry.is_some_and(|entry| {
            entry.status == PluginInstallStatus::Installed && valid_provenance(entry, release)
        })
    });
    let signed = entry.and_then(Release::signed);
    let release = signed
        .as_ref()
        .or(legacy_release)
        .or(catalog.release.as_ref());
    let memory_reason = installer
        .jiandu_memory_path_reason(&state.app_data_dir.join("plugins/jiandu"))
        .await;
    let legacy_url = entry.is_some_and(|entry| matches!(entry.source, PluginSource::Url { .. }));
    let (trust, trust_action) = observe_trust(
        state,
        &host,
        release,
        legacy_url,
        memory_reason,
        entry.is_some_and(|entry| entry.status == PluginInstallStatus::Installing),
    )
    .await;
    let trust_reason = trust_reason(&trust, release, legacy_url);
    let mut installed = Installed {
        state: "missing",
        version: None,
        reason: None,
    };
    let mut external_client = None;
    if let Some(entry) = entry {
        installed.version = Some(entry.version.clone());
        if entry.status == PluginInstallStatus::Installing {
            installed.state = "installing";
            installed.reason = Some("incomplete_install");
        } else {
            installed.state = "unverified";
            installed.reason = Some("unverified_install");
            if host.supported && trust_reason.is_none() && memory_reason.is_none() {
                if let Some(release) = release {
                    if let Ok(command) =
                        validated_executable(&state.app_data_dir, entry, release, &host.os).await
                    {
                        let root = state.memory_store.data_dir();
                        // Preserve the active resolver's root, including a custom root.
                        // An unrepresentable/relative root is not exported to another process.
                        if let (Some(command), Some(root)) = (
                            command.to_str(),
                            root.to_str().filter(|_| root.is_absolute()),
                        ) {
                            installed.state = "ready";
                            installed.reason = None;
                            external_client = Some(ExternalClient {
                                command: command.into(),
                                args: vec!["--data-dir".into(), root.into()],
                            });
                        } else {
                            installed.reason = Some("memory_root_unavailable");
                        }
                    } else {
                        installed.reason = Some("invalid_managed_files");
                    }
                }
            }
        }
    }
    if let Some(reason) = memory_reason {
        installed.reason = Some(reason);
    }
    let unavailable = host
        .reason
        .or(memory_reason)
        .or(trust_reason)
        .or_else(|| release.is_none().then_some("artifact_unavailable"))
        .or_else(|| {
            entry.map(|_| {
                if installed.state == "installing" {
                    "incomplete_install"
                } else {
                    "already_installed"
                }
            })
        });
    Ok(Setup {
        desktop: match target {
            Some(target) => Some(desktop::observe(&host, &trust, target).await),
            None => None,
        },
        plugin_id: "jiandu",
        npm_version: signed.as_ref().map(|r| r.version.clone()).or_else(|| {
            catalog
                .release
                .as_ref()
                .map(|release| release.version.clone())
        }),
        host,
        release: release.cloned().map(|mut report| {
            // Keep the original catalog for validating older installations.
            if !legacy_url {
                report.manifest_url =
                    PluginTrustConfig::official_npm_url("jiandu", &report.version);
            }
            report
        }),
        trust: Trust {
            trusted: trust_reason.is_none(),
            reason: trust_reason,
        },
        trust_action,
        install: Availability {
            available: unavailable.is_none(),
            reason: unavailable,
        },
        installed,
        external_client,
    })
}

pub(crate) fn bootstrap_release() -> Option<super::bootstrap::Release> {
    if !Host::detect().supported {
        return None;
    }
    let release = accepted_catalog().release?;
    Some(super::bootstrap::Release {
        distribution: None,
        version: release.version,
        manifest_sha256: release.manifest_sha256,
        executable_sha256: release.executable_sha256.get(std::env::consts::OS)?.clone(),
        id: "jiandu",
        sha256: release.sha256,
    })
}

/// Only intact, officially managed older connectors qualify for upgrades.
/// Never replace an operator-provided plugin, a partial install or modified files.
pub(super) async fn verified_legacy(state: &AppState, entry: &InstalledPlugin) -> bool {
    let mut catalog = accepted_catalog();
    // The caller has established a strictly newer target.
    catalog.legacy_releases.extend(catalog.release.take());
    catalog.legacy_releases.extend(Release::signed(entry));
    verified_legacy_for(state, entry, &catalog, std::env::consts::OS).await
}

async fn verified_legacy_for(
    state: &AppState,
    entry: &InstalledPlugin,
    catalog: &Catalog,
    os: &str,
) -> bool {
    if entry.status != PluginInstallStatus::Installed {
        return false;
    }
    let Some(release) = catalog
        .legacy_releases
        .iter()
        .find(|r| valid_provenance(entry, r))
    else {
        return false;
    };
    validated_executable(&state.app_data_dir, entry, release, os)
        .await
        .is_ok()
}

/// Passive metadata and native signature checks. Never launches Jiandu or creates a store.
pub async fn jiandu_setup(state: web::Data<AppState>) -> HttpResponse {
    let host = Host::detect();
    // Resolve public release metadata outside the installation lock.
    let target = desktop::release::resolve(&state, &host).await;
    let installer = ServerPluginInstaller::new(state.clone());
    let _guard = installer.begin_operation().await;
    match setup_locked(&state, host, &accepted_catalog(), Some(target)).await {
        Ok(report) => HttpResponse::Ok().json(report),
        Err(error) => plugin_error_response(&error),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OfficialInstallRequest {
    version: Option<String>,
}

/// Fixed-source strict installation; callers cannot provide paths, URLs or bypass flags.
pub async fn install_official_jiandu(
    state: web::Data<AppState>,
    body: web::Json<OfficialInstallRequest>,
) -> HttpResponse {
    let catalog = accepted_catalog();
    let report = match setup(&state, Host::detect(), &catalog).await {
        Ok(report) => report,
        Err(error) => return plugin_error_response(&error),
    };
    if !report.install.available {
        return HttpResponse::Conflict().json(serde_json::json!({"error": {"type":"official_plugin_unavailable", "reason": report.install.reason}}));
    }
    let release = catalog
        .release
        .expect("availability requires an accepted release");
    let trust = state.config.read().await.plugin_trust.clone();
    // Recheck live policy after setup; no user-edited key list is augmented.
    if let Some(reason) = trust_reason(&trust, Some(&release), false) {
        return HttpResponse::Forbidden().json(
            serde_json::json!({"error":{"type":"official_plugin_unavailable","reason":reason}}),
        );
    }
    // Official npm preparation narrows the live policy to this publisher
    // and its reviewed sources, exactly as on startup.
    let base = bootstrap_release().expect("supported host and release");
    let latest = match crate::plugin_source::official_npm::latest(base, &trust).await {
        Ok(latest) => latest,
        Err(error) => return plugin_error_response(&error),
    };
    if body.version.as_ref().is_some_and(|v| v != &latest.version) {
        return HttpResponse::Conflict().json(serde_json::json!({"error":{"type":"official_plugin_unavailable","reason":"release_changed"}}));
    }
    let input = latest.input();
    let installer = ServerPluginInstaller::new(state.clone());
    match install_server_plugin_from_source_with_event_sink_grants(
        &installer,
        input,
        &state.app_data_dir.join("plugins"),
        &trust,
        InstallDisposition::FailIfInstalled,
        Some("jiandu"),
        None,
    )
    .await
    {
        Ok(entry) => HttpResponse::Created()
            .json(to_view(entry, &state.service_manager, &state.tool_event_router).await),
        Err(error) => plugin_error_response(&error),
    }
}

#[cfg(test)]
mod tests;
