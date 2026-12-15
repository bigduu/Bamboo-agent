//! Shared Codex CLI discovery and capability preflight.
//!
//! Both the worker executor and the settings HTTP endpoint call this module so
//! both check the same CLI binary. ACP identity is checked during initialization.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::executor_util::retry_on_etxtbsy;

/// The oldest Codex CLI schema Bamboo intentionally supports.
pub const MIN_CODEX_VERSION: (u64, u64, u64) = (0, 144, 0);

/// A discovery request must not leave a settings request or worker spawn
/// waiting forever on a broken wrapper executable.
const PREFLIGHT_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

/// A resolved Codex executable that passed version and capability checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodexCliDiscovery {
    pub path: String,
    pub version: String,
}

/// Resolve `binary` (or `codex` from `PATH`) and verify the exact CLI surface
/// required by the executor.
pub async fn discover_codex_cli(binary: Option<&str>) -> Result<CodexCliDiscovery, String> {
    let requested = binary
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("codex");
    let resolved = resolve_binary(requested).ok_or_else(|| missing_binary_error(requested))?;
    ensure_executable(&resolved)?;

    let version_output = command_output(&resolved, &["--version"]).await?;
    if !version_output.status.success() {
        return Err(format!(
            "'{} --version' failed with status {}; reinstall or upgrade Codex CLI",
            resolved.display(),
            version_output.status
        ));
    }
    let version = String::from_utf8_lossy(&version_output.stdout)
        .trim()
        .to_string();
    let parsed_version = parse_codex_version(&version).ok_or_else(|| {
        format!("could not parse Codex CLI version from {version:?}; expected `codex-cli X.Y.Z`")
    })?;
    if parsed_version < MIN_CODEX_VERSION {
        return Err(format!(
            "Codex CLI {version} is too old; Bamboo requires >= {}.{}.{} with `app-server --listen stdio://`",
            MIN_CODEX_VERSION.0, MIN_CODEX_VERSION.1, MIN_CODEX_VERSION.2
        ));
    }

    verify_help_surface(&resolved, &["app-server", "--help"], &["stdio", "--listen"]).await?;

    Ok(CodexCliDiscovery {
        path: resolved.to_string_lossy().into_owned(),
        version,
    })
}

/// Both ACP profiles now require the same Codex CLI surface.
pub use discover_codex_cli as discover_codex_app_server;

/// Parse `codex-cli X.Y.Z` while tolerating vendor prefixes and a missing
/// patch component.
pub fn parse_codex_version(text: &str) -> Option<(u64, u64, u64)> {
    let token = text
        .split_whitespace()
        .map(|token| token.trim_start_matches('v'))
        .find(|token| token.chars().next().is_some_and(|ch| ch.is_ascii_digit()))?;
    let clean = token.split(['-', '+']).next()?;
    let mut parts = clean.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next().unwrap_or("0").parse().ok()?;
    Some((major, minor, patch))
}

fn missing_binary_error(requested: &str) -> String {
    if requested == "codex" {
        return "Codex CLI is not installed yet. Bamboo prepares the default ACP runtime on first use. To prepare it now, run bamboo acp-adapters install codex.".into();
    }
    format!(
        "Codex CLI binary {requested:?} was not found or is not executable; install it with `npm i -g @openai/codex`, `brew install codex`, or an official GitHub release, or set codex_binary"
    )
}

fn resolve_binary(requested: &str) -> Option<PathBuf> {
    let requested_path = Path::new(requested);
    if requested_path.components().count() > 1 || requested_path.is_absolute() {
        return requested_path
            .exists()
            .then(|| std::path::absolute(requested_path).ok())
            .flatten();
    }
    let path = std::env::var_os("PATH")?;
    for directory in std::env::split_paths(&path).filter(|p| p.is_absolute()) {
        let candidate = directory.join(requested);
        if candidate.is_file() {
            return Some(candidate);
        }
        #[cfg(windows)]
        for extension in ["exe", "cmd", "bat"] {
            let candidate = directory.join(format!("{requested}.{extension}"));
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn ensure_executable(path: &Path) -> Result<(), String> {
    let metadata = std::fs::metadata(path)
        .map_err(|error| format!("inspect Codex binary '{}': {error}", path.display()))?;
    if !metadata.is_file() {
        return Err(missing_binary_error(&path.display().to_string()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Err(missing_binary_error(&path.display().to_string()));
        }
    }
    Ok(())
}

async fn verify_help_surface(
    binary: &Path,
    args: &[&str],
    required: &[&str],
) -> Result<(), String> {
    let output = command_output(binary, args).await?;
    if !output.status.success() {
        return Err(format!(
            "'{} {}' failed with status {}; upgrade Codex CLI",
            binary.display(),
            args.join(" "),
            output.status
        ));
    }
    let help = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let missing: Vec<_> = required
        .iter()
        .copied()
        .filter(|flag| !help.contains(flag))
        .collect();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Codex CLI '{}' lacks required `{}` capability flag(s): {}; upgrade to >= {}.{}.{}",
            binary.display(),
            args.join(" "),
            missing.join(", "),
            MIN_CODEX_VERSION.0,
            MIN_CODEX_VERSION.1,
            MIN_CODEX_VERSION.2
        ))
    }
}

async fn command_output(binary: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    let home = tempfile::tempdir().map_err(|_| "cannot isolate Codex version check")?;
    let command_label = format!("'{} {}'", binary.display(), args.join(" "));
    // Keep the timeout outside the complete retry future. Five transient spawn
    // attempts therefore share one 10-second budget instead of multiplying it.
    tokio::time::timeout(
        PREFLIGHT_COMMAND_TIMEOUT,
        retry_on_etxtbsy(|| {
            let mut command = Command::new(binary);
            command
                .env_clear()
                .env("HOME", home.path())
                .env("USERPROFILE", home.path())
                .current_dir(home.path())
                .args(args)
                .kill_on_drop(true);
            let path = std::env::var_os("PATH").unwrap_or_default();
            let absolute = std::env::split_paths(&path).filter(|dir| dir.is_absolute());
            if let Ok(filtered) = std::env::join_paths(absolute) {
                if !filtered.is_empty() {
                    command.env("PATH", filtered);
                }
            }
            #[cfg(windows)]
            if let Some(root) = std::env::var_os("SystemRoot") {
                command.env("SystemRoot", root);
            }
            async move { command.output().await }
        }),
    )
        .await
        .map_err(|_| {
            format!(
                "{command_label} timed out after {} seconds; verify the Codex CLI installation or wrapper",
                PREFLIGHT_COMMAND_TIMEOUT.as_secs()
            )
        })?
        .map_err(|error| format!("run {command_label}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::{discover_codex_app_server, parse_codex_version};

    #[test]
    fn version_parser_accepts_current_and_rejects_noise() {
        assert_eq!(parse_codex_version("codex-cli 0.144.5"), Some((0, 144, 5)));
        assert_eq!(parse_codex_version("vendor v0.144.5"), Some((0, 144, 5)));
        assert_eq!(parse_codex_version("codex 1.2"), Some((1, 2, 0)));
        assert_eq!(parse_codex_version("not-a-version"), None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn app_server_preflight_never_silently_downgrades_to_exec() {
        use std::os::unix::fs::PermissionsExt as _;
        let directory = tempfile::tempdir().unwrap();
        let binary = directory.path().join("codex-no-app-server.sh");
        std::fs::write(
            &binary,
            r#"#!/bin/sh
if [ "$1" = "--version" ]; then echo 'codex-cli 0.144.5'; exit 0; fi
if [ "$1" = "exec" ]; then echo '--json --output-last-message --config --sandbox --dangerously-bypass-approvals-and-sandbox stdin'; exit 0; fi
exit 2
"#,
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&binary).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&binary, permissions).unwrap();

        let error = discover_codex_app_server(binary.to_str())
            .await
            .expect_err("app-server capability must be required");
        assert!(error.contains("app-server --help"));
    }
}
