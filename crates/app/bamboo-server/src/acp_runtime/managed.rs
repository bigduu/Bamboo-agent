//! Side-by-side immutable runtime sets. The compiled catalog pins both
//! upstream archives and each extracted file. No local receipt grants trust.
use super::{archive, trusted_path, version_output, Adapter, Source, Status};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::process::Command;

#[derive(Clone, Deserialize)]
pub(super) struct Artifact {
    pub url: String,
    pub digest: String,
    /// Destination relative to the runtime root -> (archive member, SHA-256).
    pub files: BTreeMap<String, (String, String)>,
}

#[derive(Clone)]
struct Release {
    adapter: Adapter,
    root: PathBuf,
    id: String,
    artifacts: Vec<Artifact>,
}

fn platform() -> Result<String, String> {
    let system = match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        "linux" => "linux",
        other => return Err(format!("unsupported ACP operating system {other}")),
    };
    let arch = match std::env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "arm64",
        other => return Err(format!("unsupported ACP architecture {other}")),
    };
    let suffix = if cfg!(target_env = "musl") {
        "-musl"
    } else {
        ""
    };
    Ok(format!("{system}-{arch}{suffix}"))
}
fn directory(p: &Path) -> bool {
    p.symlink_metadata().is_ok_and(|m| m.is_dir())
}
fn ensure_directory(p: &Path) -> Result<(), String> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(p) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && directory(p) => Ok(()),
        _ => Err(format!(
            "cannot create private ACP runtime directory {}",
            p.display()
        )),
    }
}

impl Release {
    fn new(adapter: Adapter, data: &Path) -> Result<Self, String> {
        Self::for_platform(adapter, data, &platform()?)
    }
    fn for_platform(adapter: Adapter, data: &Path, platform: &str) -> Result<Self, String> {
        let catalog: BTreeMap<String, Artifact> =
            serde_json::from_str(include_str!("catalog.json"))
                .map_err(|_| "invalid embedded ACP catalog")?;
        let keys = match adapter {
            Adapter::Claude => vec![format!("claude-{platform}")],
            Adapter::Codex => vec![
                "adapter".to_string(),
                format!("node-{platform}"),
                format!("cli-{platform}"),
            ],
        };
        let mut hash = Sha256::new();
        let mut artifacts = Vec::new();
        for key in keys {
            let entry = catalog.get(&key).ok_or_else(|| {
                format!("no managed {} release for {platform}", adapter.package())
            })?;
            hash.update(&entry.digest);
            for (name, (_, digest)) in &entry.files {
                hash.update(name);
                hash.update(digest);
            }
            artifacts.push(entry.clone());
        }
        let id = format!(
            "{}-{}-{}",
            adapter.version(),
            platform,
            &hex::encode(hash.finalize())[..16]
        );
        let root = std::path::absolute(data)
            .map_err(|_| "invalid Bamboo data directory")?
            .join("acp-adapters")
            .join(adapter.executable());
        Ok(Self {
            adapter,
            root,
            id,
            artifacts,
        })
    }
    fn location(&self) -> PathBuf {
        self.root.join(&self.id)
    }
    fn status_at(&self, dir: &Path) -> Status {
        let exe = |name: &str| dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
        let (program, cli) = match self.adapter {
            Adapter::Claude => (exe("claude-agent-acp"), exe("claude")),
            Adapter::Codex => (exe("node"), exe("bin/codex")),
        };
        Status {
            adapter: self.adapter,
            package: self.adapter.package(),
            required: self.adapter.version(),
            detected: Some(self.adapter.version().to_owned()),
            path: Some(program),
            ready: true,
            source: Source::Managed,
            managed_dir: Some(dir.to_path_buf()),
            cli: Some(cli),
        }
    }
    fn matches(&self, dir: &Path) -> bool {
        if !directory(dir) {
            return false;
        }
        for asset in &self.artifacts {
            for (name, (_, expected)) in &asset.files {
                let path = dir.join(name);
                if !path
                    .ancestors()
                    .skip(1)
                    .take_while(|p| *p != dir)
                    .all(directory)
                    || !path
                        .symlink_metadata()
                        .is_ok_and(|m| m.is_file() && m.len() <= 1024 * 1024 * 1024)
                    || !super::executable(&path)
                    || File::open(&path)
                        .and_then(|mut f| archive::file_digest(&mut f))
                        .ok()
                        .as_ref()
                        != Some(expected)
                {
                    return false;
                }
            }
        }
        true
    }
    async fn cached(&self) -> Result<Option<Status>, String> {
        if !self.root.parent().is_some_and(directory) || !directory(&self.root) {
            return Ok(None);
        }
        let release = self.clone();
        tokio::task::spawn_blocking(move || {
            let location = release.location();
            release
                .matches(&location)
                .then(|| release.status_at(&location))
        })
        .await
        .map_err(|_| "ACP verification interrupted".to_owned())
    }

    async fn lock(&self) -> Result<File, String> {
        let base = self.root.parent().ok_or("invalid ACP directory")?;
        fs::create_dir_all(base.parent().ok_or("invalid ACP parent")?)
            .map_err(|_| "cannot create Bamboo data directory")?;
        ensure_directory(base)?;
        ensure_directory(&self.root)?;
        let path = self.root.join(".install.lock");
        if path.symlink_metadata().is_ok_and(|m| !m.is_file()) {
            return Err("invalid ACP lock file".into());
        }
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|_| "cannot open ACP lock")?;
        loop {
            match fs2::FileExt::try_lock_exclusive(&lock) {
                Ok(()) => return Ok(lock),
                Err(e) if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
                    tokio::time::sleep(Duration::from_millis(125)).await
                }
                Err(_) => return Err("cannot lock ACP runtime".into()),
            }
        }
    }

    async fn install(&self) -> Result<Status, String> {
        if let Some(status) = self.cached().await? {
            return Ok(status);
        }
        if offline() {
            return Err(format!(
                "{} {} is missing or damaged and BAMBOO_ACP_OFFLINE is enabled",
                self.adapter.package(),
                self.adapter.version()
            ));
        }
        let _lock = self.lock().await?;
        if let Some(status) = self.cached().await? {
            return Ok(status);
        }
        let mut stage = tempfile::Builder::new()
            .prefix(".stage-")
            .tempdir_in(&self.root)
            .map_err(|_| "cannot stage ACP runtime")?;
        let client = reqwest::Client::builder()
            .https_only(true)
            .connect_timeout(Duration::from_secs(20))
            // A large archive can be healthy but slow. Bound idle reads
            // separately from the overall transfer.
            .read_timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| "cannot initialize ACP download client")?;
        for asset in &self.artifacts {
            let file = archive::download(&client, asset, stage.path()).await?;
            let asset = asset.clone();
            // A cancelled extraction may finish writing only in its private
            // temporary directory. Publication stays in the calling task.
            stage = tokio::task::spawn_blocking(move || {
                archive::extract(file, &asset, stage.path()).map(|()| stage)
            })
            .await
            .map_err(|_| "ACP extraction interrupted")?
            .map_err(|e| format!("cannot unpack ACP release: {e}"))?;
        }
        let release = self.clone();
        let stage =
            tokio::task::spawn_blocking(move || release.matches(stage.path()).then_some(stage))
                .await
                .map_err(|_| "ACP verification interrupted")?
                .ok_or("invalid ACP runtime checksum")?;
        let status = self.status_at(stage.path());
        let mut cmd = status.command()?;
        cmd.arg("--version");
        let output = version_output(cmd, &trusted_path(), Duration::from_secs(60))
            .await
            .ok_or("installed ACP adapter cannot start")?;
        if super::parse_version(self.adapter, &output).as_deref() != Some(self.adapter.version()) {
            return Err("installed ACP version does not match release".into());
        }
        self.publish(stage)
    }

    fn publish(&self, stage: tempfile::TempDir) -> Result<Status, String> {
        let destination = self.location();
        let backup = stage.path().with_extension("damaged");
        let displaced = destination.symlink_metadata().is_ok();
        if displaced {
            if !directory(&destination) {
                return Err("invalid ACP installation directory".into());
            }
            fs::rename(&destination, &backup)
                .map_err(|_| "cannot quarantine damaged ACP version")?;
        }
        if let Err(error) = fs::rename(stage.path(), &destination) {
            if displaced {
                let _ = fs::rename(&backup, &destination);
            }
            return Err(format!("cannot publish ACP runtime: {error}"));
        }
        let _ = stage.keep();
        Ok(self.status_at(&destination))
    }
}

fn offline() -> bool {
    std::env::var("BAMBOO_ACP_OFFLINE")
        .is_ok_and(|s| matches!(s.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

impl Adapter {
    pub async fn install(self, data: &Path) -> Result<Status, String> {
        // Lock contention, all dependencies, retries and staging share the
        // same deadline. A second archive never resets the install budget.
        let release = Release::new(self, data)?;
        tokio::time::timeout(Duration::from_secs(3600), release.install())
            .await
            .map_err(|_| "timed out preparing ACP runtime")?
    }

    /// Cached artifacts only. Settings detection must never initiate a download.
    pub async fn managed_in(self, data: &Path) -> Option<Status> {
        Release::new(self, data).ok()?.cached().await.ok().flatten()
    }

    pub async fn status_in(self, data: &Path) -> Status {
        if let Some(ready) = self.managed_in(data).await {
            return ready;
        }
        self.external().await
    }
}

impl Status {
    pub fn command(&self) -> Result<Command, String> {
        let path = self
            .path
            .as_ref()
            .filter(|p| self.ready && p.is_absolute())
            .ok_or_else(|| {
                format!(
                    "{} {} unavailable. Check bamboo acp-adapters status",
                    self.package, self.required
                )
            })?;
        let mut cmd = Command::new(path);
        if let Some(dir) = &self.managed_dir {
            if self.adapter == Adapter::Codex {
                cmd.arg(dir.join("codex-acp.mjs"));
            }
        }
        Ok(cmd)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn catalog_covers_every_bamboo_desktop_target() {
        for system in ["linux", "darwin", "win32"] {
            for arch in ["arm64", "x64"] {
                let platform = format!("{system}-{arch}");
                for adapter in Adapter::ALL {
                    let release =
                        Release::for_platform(adapter, Path::new("."), &platform).unwrap();
                    assert!(release.artifacts[0].url.contains(adapter.version()));
                    let mut destinations = std::collections::HashSet::new();
                    for artifact in release.artifacts {
                        assert!(artifact.url.starts_with("https://"));
                        assert!(matches!(artifact.digest.len(), 64 | 128));
                        for (path, (_, hash)) in artifact.files {
                            assert!(destinations.insert(path));
                            assert_eq!(hex::decode(hash).unwrap().len(), 32);
                        }
                    }
                    let suffix = if system == "win32" { ".exe" } else { "" };
                    for name in match adapter {
                        Adapter::Claude => ["claude-agent-acp", "claude"],
                        Adapter::Codex => ["node", "bin/codex"],
                    } {
                        assert!(destinations.contains(&format!("{name}{suffix}")));
                    }
                }
            }
        }
    }

    #[cfg(unix)]
    fn fixture(dir: &Path) -> Release {
        let mut r = Release::for_platform(Adapter::Claude, dir, "darwin-arm64").unwrap();
        r.artifacts[0].files = BTreeMap::from([(
            "claude-agent-acp".into(),
            ("fixture".into(), hex::encode(Sha256::digest(b"fixture"))),
        )]);
        r
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn verified_cache_reuses_repairs_and_preserves_other_versions() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let release = fixture(dir.path());
        assert!(release.cached().await.unwrap().is_none());
        assert!(!release.root.exists());
        let guard = release.lock().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), release.lock())
                .await
                .is_err()
        );
        drop(guard);
        let _guard = release.lock().await.unwrap();
        let old = release.root.join("old-version");
        fs::create_dir(&old).unwrap();
        let make_stage = || {
            let stage = tempfile::tempdir_in(&release.root).unwrap();
            let exe = stage.path().join("claude-agent-acp");
            fs::write(&exe, b"fixture").unwrap();
            fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
            stage
        };
        drop(make_stage());
        assert!(!release.location().exists());
        let path = release.publish(make_stage()).unwrap().path.unwrap();
        assert!(release.cached().await.unwrap().is_some());
        assert!(release.install().await.unwrap().ready);
        fs::write(&path, b"damaged").unwrap();
        assert!(release.cached().await.unwrap().is_none());
        release.publish(make_stage()).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"fixture");
        assert!(old.exists());
        let alternate = dir.path().join("alternate");
        fs::rename(&path, &alternate).unwrap();
        symlink(&alternate, &path).unwrap();
        assert!(release.cached().await.unwrap().is_none());
    }
}
