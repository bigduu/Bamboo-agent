//! One private pipe per store, shared by all its Project and Section views.
//! A cancelled or interrupted exchange drops its pipe: never replay a write or
//! consume a late response as the reply to a subsequent request.
use std::{io, path::PathBuf, process::Stdio, sync::Arc, time::Duration};

use bamboo_config::{
    Config, ConfigFacade, PluginTrustConfig, SectionStatus, JIANDU_PLUGIN_PUBLIC_KEY,
};
use bamboo_plugin::{InstalledPlugin, InstalledPlugins, PluginInstallStatus};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdout, Command},
    sync::{Mutex, RwLock},
};

use super::{receipt, SectionId, OFFICIAL_JIANDU_JSON};

const LIMIT: u64 = 32 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct Client {
    pub root: PathBuf,
    pub home: PathBuf,
    pub config: Option<Arc<RwLock<Config>>>,
    pub facade: Option<Arc<ConfigFacade>>,
    project: Option<String>,
    section: Option<SectionId>,
    pipe: Arc<Mutex<Option<Pipe>>>,
}

#[derive(Debug)]
struct Pipe {
    child: Child,
    output: BufReader<ChildStdout>,
    installation: Installation,
}

#[derive(Debug, PartialEq)]
enum Installation {
    Registry(Box<InstalledPlugin>),
    #[cfg(debug_assertions)]
    Fixture(PathBuf),
}

#[derive(Deserialize)]
struct Catalog {
    release: receipt::Release,
}

fn refused() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Jiandu plugin is not trusted or its installation is invalid",
    )
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JianduClient")
            .field("root", &self.root)
            .field("project", &self.project)
            .field("section", &self.section)
            .finish_non_exhaustive()
    }
}

fn observed_policy(facade: &ConfigFacade) -> io::Result<PluginTrustConfig> {
    let snapshot = facade.registry().tools_skills.snapshot();
    if snapshot.status != SectionStatus::Healthy {
        return Err(refused());
    }
    Ok(snapshot.data.plugin_trust.clone())
}

// Worker processes have no AppState. Once migration starts, a missing or
// damaged authority must never silently revive the legacy publisher defaults.
fn worker_policy(home: &std::path::Path) -> io::Result<PluginTrustConfig> {
    if bamboo_config::modular_authority_boundary_present(home).map_err(io::Error::other)? {
        let facade = ConfigFacade::open(home).map_err(io::Error::other)?;
        return observed_policy(&facade);
    }
    #[derive(Deserialize, Default)]
    struct Policy {
        #[serde(default)]
        plugin_trust: PluginTrustConfig,
    }
    match std::fs::read(home.join("config.json")) {
        Ok(bytes) => Ok(serde_json::from_slice::<Policy>(&bytes)?.plugin_trust),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(PluginTrustConfig::default()),
        Err(e) => Err(e),
    }
}

impl Client {
    pub fn new(root: PathBuf, home: PathBuf) -> Self {
        Self {
            root,
            home,
            config: None,
            facade: None,
            project: None,
            section: None,
            pipe: Arc::default(),
        }
    }

    pub fn rebind(&mut self, home: PathBuf, config: Arc<RwLock<Config>>) {
        self.home = home;
        self.config = Some(config);
        self.facade = None;
        self.pipe = Arc::default();
    }

    pub fn bind(&self, project: &bamboo_domain::ProjectId, section: Option<&SectionId>) -> Self {
        Self {
            project: Some(project.as_str().to_owned()),
            section: section.cloned(),
            ..self.clone()
        }
    }

    async fn installation(&self, release: &receipt::Release) -> io::Result<Installation> {
        // CI supplies the same pinned executable without modifying a real
        // user's plugin registry. It must pass the release hash at spawn.
        #[cfg(debug_assertions)]
        if let Some(path) = std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN") {
            return Ok(Installation::Fixture(path.into()));
        }
        let policy = if let Some(config) = &self.config {
            let policy = config.read().await.plugin_trust.clone();
            if let Some(facade) = &self.facade {
                if observed_policy(facade)? != policy {
                    return Err(refused());
                }
            }
            policy
        } else {
            let home = self.home.clone();
            tokio::task::spawn_blocking(move || worker_policy(&home))
                .await
                .map_err(io::Error::other)??
        };
        if !policy.is_host_trusted(&release.manifest_url)
            || !policy.effective_trusted_keys().iter().any(|k| {
                k.algorithm.eq_ignore_ascii_case("ed25519")
                    && k.public_key.eq_ignore_ascii_case(JIANDU_PLUGIN_PUBLIC_KEY)
            })
        {
            return Err(refused());
        }
        let registry = InstalledPlugins::load(&self.home.join("plugins/installed.json"))
            .await
            .map_err(io::Error::other)?;
        let entry = registry
            .get_unique("jiandu")
            .map_err(io::Error::other)?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "Jiandu plugin is not installed or installation is pending",
                )
            })?;
        if entry.status != PluginInstallStatus::Installed
            || !receipt::valid_provenance(entry, release)
        {
            return Err(refused());
        }
        if let Some(reason) = receipt::memory_path_reason(&self.root, &entry.plugin_dir).await {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, reason));
        }
        Ok(Installation::Registry(Box::new(entry.clone())))
    }

    async fn connect(
        &self,
        installation: Installation,
        release: &receipt::Release,
    ) -> io::Result<Pipe> {
        let os = std::env::consts::OS;
        let executable = match &installation {
            Installation::Registry(entry) => {
                receipt::validated_executable(&self.home, entry, release, os)
                    .await
                    .map_err(|_| refused())?
            }
            #[cfg(debug_assertions)]
            Installation::Fixture(path) => {
                if !path.is_absolute() {
                    return Err(refused());
                }
                let expected = release.executable_sha256.get(os).ok_or_else(refused)?;
                receipt::regular_hash(path, expected, 128 * 1024 * 1024)
                    .await
                    .map_err(|_| refused())?;
                path.clone()
            }
        };
        let mut child = Command::new(executable)
            .args(["host-v1", "--data-dir"])
            .arg(std::path::absolute(&self.root)?)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let output = BufReader::new(child.stdout.take().expect("piped stdout"));
        Ok(Pipe {
            child,
            output,
            installation,
        })
    }

    pub async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        args: impl Serialize,
    ) -> io::Result<T> {
        let mut frame = serde_json::to_vec(&serde_json::json!({
            "method":method, "args":args, "project":self.project, "section":self.section
        }))?;
        frame.push(b'\n');
        if frame.len() as u64 > LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Jiandu request exceeds 32 MiB",
            ));
        }
        let Catalog { release } = serde_json::from_str(OFFICIAL_JIANDU_JSON)?;
        let reply = tokio::time::timeout(Duration::from_secs(60), async {
            let mut slot = self.pipe.lock().await;
            let mut existing = slot.take();
            let installation = self.installation(&release).await?;
            let reusable = match &mut existing {
                Some(pipe) => pipe.installation == installation && pipe.child.try_wait()?.is_none(),
                None => false,
            };
            let mut pipe = if reusable {
                existing.take().expect("live Jiandu pipe")
            } else {
                drop(existing);
                let _guard = bamboo_plugin::registry::PLUGIN_OPERATION_LOCK.lock().await;
                let installation = self.installation(&release).await?;
                self.connect(installation, &release).await?
            };
            pipe.child
                .stdin
                .as_mut()
                .expect("piped stdin")
                .write_all(&frame)
                .await?;
            let mut response = Vec::new();
            (&mut pipe.output)
                .take(LIMIT)
                .read_until(b'\n', &mut response)
                .await?;
            if response.last() != Some(&b'\n') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "truncated or oversized Jiandu response",
                ));
            }
            let value: Value = serde_json::from_slice(&response)?;
            *slot = Some(pipe);
            Ok(value)
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Jiandu plugin timed out"))??;
        if let Value::Object(mut fields) = reply {
            if let Some(result) = fields.remove("ok") {
                return Ok(serde_json::from_value(result)?);
            }
            if let Some(message) = fields.get("error").and_then(Value::as_str) {
                use io::ErrorKind::*;
                let kind = match fields.get("kind").and_then(Value::as_str) {
                    Some("InvalidInput") => InvalidInput,
                    Some("InvalidData") => InvalidData,
                    Some("NotFound") => NotFound,
                    Some("AlreadyExists") => AlreadyExists,
                    Some("PermissionDenied") => PermissionDenied,
                    Some("WouldBlock") => WouldBlock,
                    Some("TimedOut") => TimedOut,
                    _ => Other,
                };
                return Err(io::Error::new(kind, message.to_owned()));
            }
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Jiandu reply",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_observes_modular_revocation_even_if_legacy_defaults_allow() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let facade = ConfigFacade::open_or_migrate(home).unwrap();
        let section = &facade.registry().tools_skills;
        let snapshot = section.snapshot();
        let mut candidate = (*snapshot.data).clone();
        assert!(candidate.plugin_trust.revoke_official_publisher("jiandu"));
        section.commit(snapshot.revision, candidate).unwrap();
        std::fs::write(home.join("config.json"), "{}").unwrap();
        let policy = worker_policy(home).unwrap();
        assert!(policy.revoked_publishers.contains_key("jiandu"));
        std::fs::write(home.join("tools-skills.json"), b"{").unwrap();
        assert!(worker_policy(home).is_err());
    }
}
