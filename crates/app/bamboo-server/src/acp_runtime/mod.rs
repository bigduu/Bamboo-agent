//! Runtime selection for the two provisioned ACP Worker profiles.
//! Generic ACP peers never participate in package discovery.
mod archive;
mod managed;
use serde::Serialize;
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Adapter {
    Claude,
    Codex,
}

impl Adapter {
    pub const ALL: [Self; 2] = [Self::Claude, Self::Codex];
    pub fn package(self) -> &'static str {
        match self {
            Self::Claude => "@agentclientprotocol/claude-agent-acp",
            Self::Codex => "@agentclientprotocol/codex-acp",
        }
    }
    pub fn version(self) -> &'static str {
        match self {
            Self::Claude => "0.117.1",
            Self::Codex => "2.14.1",
        }
    }
    fn executable(self) -> &'static str {
        match self {
            Self::Claude => "claude-agent-acp",
            Self::Codex => "codex-acp",
        }
    }

    /// Probe only the first executable a trusted, absolute PATH would select.
    /// A mismatched peer must never receive launch credentials.
    async fn external(self) -> Status {
        let path = trusted_path();
        let name = format!("{}{}", self.executable(), std::env::consts::EXE_SUFFIX);
        let candidate = path_candidate(&path, &name);
        self.inspect(candidate, &path).await
    }
    async fn inspect(self, candidate: Option<PathBuf>, path: &std::ffi::OsStr) -> Status {
        let detected = match candidate.as_deref() {
            Some(program) => probe(self, program, path).await,
            None => None,
        };
        Status {
            source: if candidate.is_some() {
                Source::Path
            } else {
                Source::Missing
            },
            managed_dir: None,
            cli: None,
            adapter: self,
            package: self.package(),
            required: self.version(),
            ready: detected.as_deref() == Some(self.version()),
            detected,
            path: candidate,
        }
    }
    pub async fn command(self) -> Result<Command, String> {
        self.status_in(&bamboo_config::paths::bamboo_dir())
            .await
            .command()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
    Managed,
    Path,
    Missing,
}

#[derive(Debug, Serialize)]
pub struct Status {
    pub source: Source,
    pub managed_dir: Option<PathBuf>,
    pub cli: Option<PathBuf>,
    pub adapter: Adapter,
    pub package: &'static str,
    pub required: &'static str,
    pub detected: Option<String>,
    pub path: Option<PathBuf>,
    pub ready: bool,
}

fn trusted_path() -> std::ffi::OsString {
    absolute_path(&std::env::var_os("PATH").unwrap_or_default())
}
fn absolute_path(path: &std::ffi::OsStr) -> std::ffi::OsString {
    std::env::join_paths(std::env::split_paths(path).filter(|dir| dir.is_absolute()))
        .unwrap_or_default()
}
fn path_candidate(path: &std::ffi::OsStr, name: &str) -> Option<PathBuf> {
    std::env::split_paths(path)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(name))
        .find(|p| executable(p))
}

/// Apply the same interpreter search policy after the profile forwards its environment.
pub fn set_adapter_path(command: &mut Command) {
    let path = trusted_path();
    command.env_remove("PATH");
    if !path.is_empty() {
        command.env("PATH", path);
    }
}

fn executable(path: &Path) -> bool {
    let Ok(meta) = path.metadata() else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o111 == 0 {
            return false;
        }
    }
    meta.is_file()
}

async fn probe(adapter: Adapter, program: &Path, path: &std::ffi::OsStr) -> Option<String> {
    let mut command = Command::new(program);
    command.arg("--version");
    let text = version_output(command, path, Duration::from_secs(5)).await?;
    parse_version(adapter, &text)
}
fn parse_version(adapter: Adapter, text: &str) -> Option<String> {
    let raw = match adapter {
        Adapter::Claude => text,
        Adapter::Codex => text.strip_prefix(adapter.package())?.strip_prefix(' ')?,
    };
    // Never print arbitrary child stdout in status or diagnostics.
    let parts: Vec<_> = raw.split('.').collect();
    (parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.len() <= 9 && p.bytes().all(|b| b.is_ascii_digit())))
    .then(|| raw.to_owned())
}

async fn version_output(
    mut command: Command,
    path: &std::ffi::OsStr,
    budget: Duration,
) -> Option<String> {
    let home = tempfile::tempdir().ok()?;
    command
        .env_clear()
        .env("PATH", path)
        .env("HOME", home.path())
        .env("USERPROFILE", home.path())
        .env("TMPDIR", home.path())
        .env("TEMP", home.path())
        .env("TMP", home.path())
        .current_dir(home.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    tokio::time::timeout(budget, async {
        let mut child = command.spawn().ok()?;
        let mut bytes = Vec::new();
        child
            .stdout
            .take()?
            .take(257)
            .read_to_end(&mut bytes)
            .await
            .ok()?;
        if bytes.len() > 256 || !child.wait().await.ok()?.success() {
            return None;
        }
        Some(String::from_utf8(bytes).ok()?.trim().to_string())
    })
    .await
    .ok()
    .flatten()
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn search_drops_relative_and_empty_entries_even_when_none_remain() {
        use std::ffi::OsStr;
        for input in ["", ".", "relative", ":..:bin"] {
            let path = absolute_path(OsStr::new(input));
            assert!(path.is_empty());
            assert!(path_candidate(&path, "Cargo.toml").is_none());
        }
        let path = absolute_path(OsStr::new(":/usr/bin:.:relative:/bin:"));
        assert_eq!(path, OsStr::new("/usr/bin:/bin"));
        assert!(path_candidate(&path, "sh").unwrap().is_absolute());
    }
    async fn check(adapter: Adapter, body: &str) -> Status {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("adapter");
        std::fs::write(
            &bin,
            format!("#!/bin/sh\n[ \"$1\" = --version ] || exit 3\n{body}\n"),
        )
        .unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700)).unwrap();
        adapter.inspect(Some(bin), &trusted_path()).await
    }

    #[tokio::test]
    async fn qualified_versions_only() {
        assert!(check(Adapter::Claude, "echo 0.117.1").await.ready);
        assert!(
            check(
                Adapter::Codex,
                "echo '@agentclientprotocol/codex-acp 2.14.1'"
            )
            .await
            .ready
        );
        let stale = check(Adapter::Claude, "echo 0.116.0").await;
        assert_eq!(stale.detected.as_deref(), Some("0.116.0"));
        assert!(!stale.ready);
        for script in [
            "echo 2.14.1",
            "echo 'wrong 2.14.1'",
            "echo '@agentclientprotocol/codex-acp 2.14.1'; exit 1",
            "echo secret",
            "printf '%300s' x",
        ] {
            assert!(check(Adapter::Codex, script).await.detected.is_none());
        }
        assert!(!Adapter::Claude.inspect(None, &trusted_path()).await.ready);
    }

    #[tokio::test]
    async fn probe_discards_inherited_credentials_and_uses_temporary_home() {
        let mut cmd = Command::new("/bin/sh");
        cmd.env("FIXTURE_SECRET", "credential").args([
            "-c",
            r#"test -z "$FIXTURE_SECRET" && test "$HOME" -ef . && echo ok"#,
        ]);
        assert_eq!(
            version_output(cmd, &trusted_path(), Duration::from_secs(5))
                .await
                .as_deref(),
            Some("ok")
        );
    }
}
