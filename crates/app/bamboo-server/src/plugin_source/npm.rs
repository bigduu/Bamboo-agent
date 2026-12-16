//! npm package plugin sources (`PluginSourceInput::Npm`).
//!
//! The npm project lives at the plugins root (`<app_data_dir>/plugins`):
//! `package.json` pins exact versions, `package-lock.json` pins integrity,
//! and an installed plugin's bundle is its package directory under
//! `node_modules/`. `npm install` runs with `--save-exact --ignore-scripts`
//! so npm lifecycle scripts never execute during installation.
//!
//! A failed install restores the previous `package.json` /
//! `package-lock.json` snapshot and reconciles `node_modules` with
//! `npm ci --offline` when a lockfile existed. When the rollback itself
//! cannot be confirmed the returned error says so, so an operator knows the
//! tree needs manual attention.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use bamboo_plugin::manifest::is_plausible_semver;
use bamboo_plugin::{
    InstallDisposition, InstalledPlugin, InstalledPlugins, PluginError, PluginManifest,
    PluginResult, PluginSource,
};
use tokio::process::Command;

use crate::plugin_installer::ServerPluginInstaller;
use crate::tool_event_policy::{resolve_event_sink_grants, EventSinkGrantRequest};

use super::{stopped_upgrade_failure, HOST_VERSION};

/// The npm executable used outside tests. Tests pass a fake script path.
pub(super) const DEFAULT_NPM_PROGRAM: &str = "npm";

/// Written when the plugins root has no npm project yet.
const NPM_PROJECT_TEMPLATE: &str =
    "{\n  \"name\": \"bamboo-plugins\",\n  \"private\": true,\n  \"dependencies\": {}\n}\n";

/// `name` or `@scope/name`, lowercase alphanumerics plus `-._`.
fn valid_package_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment.len() <= 64
        && !segment.starts_with('.')
        && !segment.starts_with('-')
        && segment.chars().all(|ch| {
            ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '-' | '_' | '.')
        })
}

/// Reject anything that is not a plain `name` / `@scope/name` so the value can
/// be passed to `npm install` as one positional argument without becoming a
/// flag or a path escape.
pub(super) fn validate_package_name(package: &str) -> PluginResult<()> {
    let valid = match package.strip_prefix('@') {
        Some(scoped) => match scoped.split_once('/') {
            Some((scope, name)) => valid_package_segment(scope) && valid_package_segment(name),
            None => false,
        },
        None => valid_package_segment(package),
    };
    if valid {
        Ok(())
    } else {
        Err(PluginError::Npm(format!(
            "invalid npm package name '{package}': expected `name` or `@scope/name`"
        )))
    }
}

/// Where `npm install <package>@<version>` puts the package directory.
pub(super) fn package_dir(plugins_root: &Path, package: &str) -> PathBuf {
    let mut dir = plugins_root.join("node_modules");
    for segment in package.split('/') {
        dir.push(segment);
    }
    dir
}

/// Read the installed package's `package.json` and its plugin manifest.
///
/// The manifest is `plugin.json` at the package root unless
/// `package.json#bamboo.plugin` names another package-relative file. The
/// manifest version must equal the registry-verified package version.
async fn read_installed_package(
    plugin_dir: &Path,
    package: &str,
    version: &str,
) -> PluginResult<PluginManifest> {
    let package_json_path = plugin_dir.join("package.json");
    let raw = tokio::fs::read_to_string(&package_json_path)
        .await
        .map_err(|error| {
            PluginError::Npm(format!(
                "npm did not install `{package}` into {}: {error}",
                plugin_dir.display()
            ))
        })?;
    let package_json: serde_json::Value = serde_json::from_str(&raw).map_err(|error| {
        PluginError::Npm(format!(
            "`{package}` package.json is not valid JSON: {error}"
        ))
    })?;
    let name = package_json
        .get("name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if name != package {
        return Err(PluginError::Npm(format!(
            "installed package name '{name}' does not match requested '{package}'"
        )));
    }
    let installed_version = package_json
        .get("version")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if installed_version != version {
        return Err(PluginError::Npm(format!(
            "installed package version '{installed_version}' does not match requested '{version}'"
        )));
    }
    // The manifest must be the package-root `plugin.json`: every runtime
    // reader (boot reconcile, portable hooks, skill/workflow discovery)
    // resolves that fixed path, so a manifest elsewhere would never load.
    let manifest_path = plugin_dir.join("plugin.json");
    let raw = tokio::fs::read_to_string(&manifest_path)
        .await
        .map_err(|error| {
            PluginError::Npm(format!(
                "`{package}` has no readable plugin.json at its package root: {error}"
            ))
        })?;
    let manifest = PluginManifest::parse_str(&raw)?;
    manifest.validate()?;
    manifest.check_host_version(HOST_VERSION)?;
    if manifest.version != installed_version {
        return Err(PluginError::InvalidManifest(format!(
            "plugin.json version '{}' does not match package.json version '{installed_version}'",
            manifest.version
        )));
    }
    Ok(manifest)
}

#[derive(serde::Deserialize, PartialEq)]
struct NpmProject {
    #[serde(default)]
    dependencies: BTreeMap<String, String>,
}

async fn read_npm_json<T: serde::de::DeserializeOwned>(path: &Path) -> PluginResult<T> {
    let bytes = tokio::fs::read(path).await?;
    serde_json::from_slice(&bytes)
        .map_err(|error| PluginError::Npm(format!("invalid {}: {error}", path.display())))
}

/// npm owns the shared dependency tree. Removing a bundle directory alone
/// leaves the dependency pinned for the next install.
pub(crate) struct NpmRemoval {
    plugins_root: PathBuf,
    package: String,
    remaining: NpmProject,
}

impl NpmRemoval {
    /// Check ownership before revoking any capabilities. An incomplete
    /// manifest could cause npm to prune an unrelated installed plugin.
    pub(crate) async fn prepare(
        plugins_root: PathBuf,
        entry: &InstalledPlugin,
        store: &InstalledPlugins,
    ) -> PluginResult<Option<Self>> {
        let PluginSource::Npm {
            package,
            bundle: None,
            ..
        } = &entry.source
        else {
            return Ok(None);
        };
        validate_package_name(package)?;
        if entry.plugin_dir != package_dir(&plugins_root, package) {
            return Err(PluginError::Npm(format!(
                "wrong package directory for {package}"
            )));
        }
        let mut remaining: NpmProject = read_npm_json(&plugins_root.join("package.json")).await?;
        // The previous attempt may have completed npm cleanup but failed
        // to save installed.json. Removing an absent key is idempotent.
        remaining.dependencies.remove(package);
        for other in store.list().iter().filter(|other| other.id != entry.id) {
            if other.plugin_dir == entry.plugin_dir {
                return Err(PluginError::Npm(format!("multiple plugins own {package}")));
            }
            if let PluginSource::Npm {
                package: retained,
                bundle: None,
                ..
            } = &other.source
            {
                if !remaining.dependencies.contains_key(retained) {
                    return Err(PluginError::Npm(format!(
                        "missing dependency for retained plugin {retained}"
                    )));
                }
            }
        }
        let removal = Self {
            plugins_root,
            package: package.clone(),
            remaining,
        };
        // npm can drop a direct dependency while keeping the same package
        // installed for a dependent. Ask npm to resolve the remaining graph
        // before changing the live project, hooks or services. A sibling
        // scratch directory preserves relative file: tarball references.
        let parent = removal
            .plugins_root
            .parent()
            .ok_or_else(|| PluginError::Npm("missing npm project parent".into()))?;
        let scratch = tempfile::tempdir_in(parent)?;
        for file in ["package.json", "package-lock.json"] {
            tokio::fs::copy(removal.plugins_root.join(file), scratch.path().join(file)).await?;
        }
        removal.run(scratch.path(), true).await?;
        Ok(Some(removal))
    }

    pub(crate) async fn apply(
        self,
        _guard: &crate::plugin_installer::PluginOperationGuard,
    ) -> PluginResult<()> {
        self.run(&self.plugins_root, false).await
    }

    async fn run(&self, plugins_root: &Path, lock_only: bool) -> PluginResult<()> {
        let package = &self.package;
        let mut npm = Command::new(DEFAULT_NPM_PROGRAM);
        if lock_only {
            npm.arg("--package-lock-only");
        }
        let output = npm
            .arg("uninstall")
            .arg("--prefix")
            .arg(plugins_root)
            .args([
                "--offline",
                "--ignore-scripts",
                "--no-audit",
                "--no-fund",
                "--loglevel=error",
                "--save",
                "--package-lock=true",
            ])
            .arg(package)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output()
            .await
            .map_err(|error| {
                PluginError::Npm(format!("could not run npm uninstall {package}: {error}"))
            })?;
        if !output.status.success() {
            return Err(PluginError::Npm(format!(
                "npm uninstall {package} failed with {}",
                output.status
            )));
        }

        let project: NpmProject = read_npm_json(&plugins_root.join("package.json")).await?;
        let lock: serde_json::Value =
            read_npm_json(&plugins_root.join("package-lock.json")).await?;
        let locked: NpmProject = serde_json::from_value(lock["packages"][""].clone())
            .map_err(|error| PluginError::Npm(format!("invalid npm lockfile root: {error}")))?;
        // npm may legitimately keep a package needed by another dependency.
        // Never delete that directory by hand or report successful removal.
        if project != self.remaining
            || locked != self.remaining
            || lock["packages"]
                .get(format!("node_modules/{package}"))
                .is_some()
            || tokio::fs::try_exists(package_dir(plugins_root, package)).await?
        {
            return Err(PluginError::Npm(format!(
                "npm uninstall {package} did not reconcile the plugin project or the package is still required"
            )));
        }
        Ok(())
    }
}

async fn run_npm_install(
    plugins_root: &Path,
    package: &str,
    version: &str,
    npm_program: &str,
) -> PluginResult<()> {
    let spec = format!("{package}@{version}");
    let output = Command::new(npm_program)
        .arg("install")
        .arg("--prefix")
        .arg(plugins_root)
        .args([
            "--save-exact",
            "--ignore-scripts",
            "--no-audit",
            "--no-fund",
            "--loglevel=error",
        ])
        .arg(&spec)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|error| {
            PluginError::Npm(format!(
                "could not run `{npm_program}` to install {spec}: {error}"
            ))
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail: String = stderr.trim().chars().take(400).collect();
        return Err(PluginError::Npm(format!(
            "`{npm_program} install {spec}` failed with {}: {detail}",
            output.status
        )));
    }
    Ok(())
}

/// Put the npm project back to its pre-install snapshot. Returns `true` when
/// the restore (including the `npm ci --offline` reconciliation, when a
/// lockfile existed) completed without a detected failure.
async fn restore_npm_project(
    plugins_root: &Path,
    plugin_dir: &Path,
    project_path: &Path,
    lock_path: &Path,
    prior_project: &Option<Vec<u8>>,
    prior_lock: &Option<Vec<u8>>,
    npm_program: &str,
) -> bool {
    let mut restored = true;
    match prior_project {
        Some(bytes) => restored &= tokio::fs::write(project_path, bytes).await.is_ok(),
        None => {
            if let Err(error) = tokio::fs::remove_file(project_path).await {
                restored &= error.kind() == std::io::ErrorKind::NotFound;
            }
        }
    }
    match prior_lock {
        Some(bytes) => restored &= tokio::fs::write(lock_path, bytes).await.is_ok(),
        None => {
            if let Err(error) = tokio::fs::remove_file(lock_path).await {
                restored &= error.kind() == std::io::ErrorKind::NotFound;
            }
            // No prior lockfile means no prior dependency tree to reconcile:
            // drop the package directory this install added.
            if let Err(error) = tokio::fs::remove_dir_all(plugin_dir).await {
                restored &= error.kind() == std::io::ErrorKind::NotFound;
            }
        }
    }
    if prior_lock.is_some() {
        let ci = Command::new(npm_program)
            .arg("ci")
            .arg("--prefix")
            .arg(plugins_root)
            .args([
                "--offline",
                "--ignore-scripts",
                "--no-audit",
                "--no-fund",
                "--loglevel=error",
            ])
            .stdin(Stdio::null())
            .output()
            .await;
        restored &= matches!(ci, Ok(output) if output.status.success());
    }
    restored
}

fn with_rollback_note(error: PluginError, restored: bool, plugins_root: &Path) -> PluginError {
    if restored {
        return error;
    }
    PluginError::Registration(format!(
        "{error}; the npm project rollback at '{}' could not be confirmed — inspect package.json and node_modules there",
        plugins_root.display()
    ))
}

/// Install or upgrade a plugin from an exact npm package version.
///
/// Runs while holding the same installer operation guard as every other
/// source install. The npm project files are snapshotted first; any failure
/// after `npm install` restores them (plus `npm ci --offline` when a prior
/// lockfile existed).
#[allow(clippy::too_many_arguments)]
pub(super) async fn install_server_npm_plugin(
    installer: &ServerPluginInstaller,
    package: &str,
    version: &str,
    plugins_root: &Path,
    disposition: InstallDisposition,
    expected_plugin_id: Option<&str>,
    requested_grants: Option<&[EventSinkGrantRequest]>,
    npm_program: &str,
) -> PluginResult<InstalledPlugin> {
    validate_package_name(package)?;
    if !is_plausible_semver(version) {
        return Err(PluginError::Npm(format!(
            "invalid npm plugin version '{version}': an exact major.minor.patch version is required"
        )));
    }

    let project_path = plugins_root.join("package.json");
    let lock_path = plugins_root.join("package-lock.json");

    // The guard covers the snapshot too: two overlapping npm installs must
    // not snapshot (or later restore) a project the other one is committing.
    let guard = installer.begin_mutation().await?;
    let prior_project = tokio::fs::read(&project_path).await.ok();
    let prior_lock = tokio::fs::read(&lock_path).await.ok();

    tokio::fs::create_dir_all(plugins_root).await?;
    if prior_project.is_none() {
        tokio::fs::write(&project_path, NPM_PROJECT_TEMPLATE).await?;
    }

    if let Err(error) = run_npm_install(plugins_root, package, version, npm_program).await {
        let restored = restore_npm_project(
            plugins_root,
            &package_dir(plugins_root, package),
            &project_path,
            &lock_path,
            &prior_project,
            &prior_lock,
            npm_program,
        )
        .await;
        return Err(with_rollback_note(error, restored, plugins_root));
    }

    let plugin_dir = package_dir(plugins_root, package);
    let outcome = finish_npm_install(
        installer,
        package,
        version,
        &plugin_dir,
        disposition,
        expected_plugin_id,
        requested_grants,
        &guard,
    )
    .await;
    match outcome {
        Ok(entry) => Ok(entry),
        Err((error, stopped_services)) => {
            let restored = restore_npm_project(
                plugins_root,
                &plugin_dir,
                &project_path,
                &lock_path,
                &prior_project,
                &prior_lock,
                npm_program,
            )
            .await;
            Err(stopped_upgrade_failure(
                with_rollback_note(error, restored, plugins_root),
                &stopped_services,
            ))
        }
    }
}

/// Everything after `npm install` succeeded: validate the package, preflight,
/// and run the shared installer transaction. Errors carry the services that
/// were stopped for an upgrade so the caller can report them as stopped.
#[allow(clippy::too_many_arguments)]
async fn finish_npm_install(
    installer: &ServerPluginInstaller,
    package: &str,
    version: &str,
    plugin_dir: &Path,
    disposition: InstallDisposition,
    expected_plugin_id: Option<&str>,
    requested_grants: Option<&[EventSinkGrantRequest]>,
    guard: &crate::plugin_installer::PluginOperationGuard,
) -> Result<InstalledPlugin, (PluginError, Vec<String>)> {
    let manifest = read_installed_package(plugin_dir, package, version)
        .await
        .map_err(|error| (error, Vec::new()))?;

    if let Some(expected_plugin_id) = expected_plugin_id {
        if manifest.id != expected_plugin_id {
            return Err((
                PluginError::InvalidManifest(format!(
                    "path id '{expected_plugin_id}' does not match the source's manifest id '{}'",
                    manifest.id
                )),
                Vec::new(),
            ));
        }
    }

    let previous = match installer
        .preflight_prepared_candidate(&manifest, plugin_dir, disposition, guard)
        .await
    {
        Ok(previous) => previous,
        Err(error) => return Err((error, Vec::new())),
    };
    let event_sink_grants = match resolve_event_sink_grants(
        &manifest,
        previous.as_ref().map(|entry| &entry.registered),
        requested_grants,
    ) {
        Ok(grants) => grants,
        Err(error) => return Err((error, Vec::new())),
    };
    let plugin_id = manifest.id.clone();
    if disposition == InstallDisposition::Upgrade {
        let Some(previous) = previous.as_ref() else {
            return Err((
                PluginError::Registration(format!(
                    "upgrade for '{plugin_id}' has no unique previous provenance row"
                )),
                Vec::new(),
            ));
        };
        if previous.plugin_dir != plugin_dir {
            let fixed = plugin_dir.display().to_string();
            let recorded = previous.plugin_dir.display().to_string();
            return Err((
                PluginError::Registration(format!(
                    "upgrade for '{plugin_id}' requires previous provenance at fixed bundle path '{fixed}', but installed.json records '{recorded}'"
                )),
                Vec::new(),
            ));
        }
    }

    let stopped_services = if disposition == InstallDisposition::Upgrade {
        installer.stop_services_for_upgrade(&plugin_id).await
    } else {
        Vec::new()
    };

    let source = PluginSource::Npm {
        package: package.to_string(),
        version: version.to_string(),
        bundle: None,
    };
    match installer
        .install_with_operation_and_event_sink_grants(
            &manifest,
            plugin_dir,
            source,
            disposition,
            chrono::Utc::now(),
            &event_sink_grants,
            guard,
        )
        .await
    {
        Ok(entry) => Ok(entry),
        Err(error) => Err((error, stopped_services)),
    }
}

/// Parse `npm:<package>@<version>` CLI specs into `(package, version)`.
pub fn parse_npm_spec(spec: &str) -> Result<(String, String), String> {
    let body = spec.strip_prefix("npm:").unwrap_or(spec);
    let Some((package, version)) = body.rsplit_once('@') else {
        return Err(format!(
            "npm source '{spec}' needs an exact version: use npm:<package>@<version>"
        ));
    };
    if package.is_empty() || version.is_empty() {
        return Err(format!(
            "npm source '{spec}' needs an exact version: use npm:<package>@<version>"
        ));
    }
    validate_package_name(package).map_err(|error| error.to_string())?;
    if !is_plausible_semver(version) {
        return Err(format!(
            "npm source '{spec}' needs an exact major.minor.patch version"
        ));
    }
    Ok((package.to_string(), version.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_package_names() {
        assert!(validate_package_name("nova-plugin").is_ok());
        assert!(validate_package_name("@scope/nova-plugin").is_ok());
        assert!(validate_package_name("@scope/name.with.dots").is_ok());
        assert!(validate_package_name("").is_err());
        assert!(validate_package_name("Nova").is_err());
        assert!(validate_package_name("--flag").is_err());
        assert!(validate_package_name("@scope").is_err());
        assert!(validate_package_name("@scope/name/extra").is_err());
        assert!(validate_package_name("../evil").is_err());
        assert!(validate_package_name("@scope/..").is_err());
    }

    #[test]
    fn parses_npm_specs() {
        assert_eq!(
            parse_npm_spec("npm:nova-plugin@1.2.3").unwrap(),
            ("nova-plugin".to_string(), "1.2.3".to_string())
        );
        assert_eq!(
            parse_npm_spec("npm:@scope/nova-plugin@1.2.3").unwrap(),
            ("@scope/nova-plugin".to_string(), "1.2.3".to_string())
        );
        assert!(parse_npm_spec("npm:nova-plugin").is_err());
        assert!(parse_npm_spec("npm:nova-plugin@latest").is_err());
        assert!(parse_npm_spec("npm:nova-plugin@^1.2.3").is_err());
    }

    #[test]
    fn maps_scoped_packages_under_node_modules() {
        let root = Path::new("/data/plugins");
        assert_eq!(
            package_dir(root, "nova-plugin"),
            root.join("node_modules").join("nova-plugin")
        );
        assert_eq!(
            package_dir(root, "@scope/nova-plugin"),
            root.join("node_modules").join("@scope").join("nova-plugin")
        );
    }
}
