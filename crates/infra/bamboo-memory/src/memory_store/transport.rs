//! One private pipe per store, shared by all its Project and Section views.
//! A partial exchange always drops its pipe. Optional prompt reads can
//! finish one frame after their caller leaves. Writes remain caller-owned.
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

use super::{receipt, InteractiveActivation, SectionId, OFFICIAL_JIANDU_JSON};

const CLIENT_TIMEOUT: Duration = Duration::from_secs(60);
const PROMPT_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(3);
const LIMIT: u64 = 32 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct Client {
    pub root: PathBuf,
    pub home: PathBuf,
    pub config: Option<Arc<RwLock<Config>>>,
    pub facade: Option<Arc<ConfigFacade>>,
    pub(super) activation: Option<Arc<dyn InteractiveActivation>>,
    #[cfg(debug_assertions)]
    fixture: Option<PathBuf>,
    pub(super) project: Option<String>,
    pub(super) section: Option<SectionId>,
    pipe: Arc<Mutex<Option<Pipe>>>,
}

#[derive(Debug)]
struct Pipe {
    child: Child,
    output: BufReader<ChildStdout>,
    installation: Installation,
    learning: Option<LearningCapabilities>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum LearningCapabilities {
    Legacy,
    Guarded,
    Applicability,
    Validation,
    Rollout,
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
            root: std::path::absolute(&root).unwrap_or(root),
            home: std::path::absolute(&home).unwrap_or(home),
            config: None,
            facade: None,
            activation: None,
            #[cfg(debug_assertions)]
            fixture: std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").map(PathBuf::from),
            project: None,
            section: None,
            pipe: Arc::default(),
        }
    }

    pub fn rebind(&mut self, home: PathBuf, config: Arc<RwLock<Config>>) {
        self.home = std::path::absolute(&home).unwrap_or(home);
        self.config = Some(config);
        self.facade = None;
        self.activation = None;
        self.pipe = Arc::default();
    }

    pub fn bind(&self, project: &bamboo_domain::ProjectId, section: Option<&SectionId>) -> Self {
        Self {
            project: Some(project.as_str().to_owned()),
            section: section.cloned(),
            ..self.clone()
        }
    }

    async fn authorize(&self, release: &receipt::Release, legacy_url: bool) -> io::Result<()> {
        let permits = |policy: &PluginTrustConfig| {
            release.source_trusted(policy, legacy_url)
                && policy.effective_trusted_keys().iter().any(|key| {
                    key.algorithm.eq_ignore_ascii_case("ed25519")
                        && key
                            .public_key
                            .eq_ignore_ascii_case(JIANDU_PLUGIN_PUBLIC_KEY)
                })
        };
        // An SDK caller may further restrict a host's policy. Its cached
        // configuration never supersedes a revocation from the managing host.
        if let Some(config) = &self.config {
            if !permits(&config.read().await.plugin_trust) {
                return Err(refused());
            }
        }
        let policy = if let Some(facade) = &self.facade {
            observed_policy(facade)?
        } else {
            let home = self.home.clone();
            tokio::task::spawn_blocking(move || worker_policy(&home))
                .await
                .map_err(io::Error::other)??
        };
        permits(&policy).then_some(()).ok_or_else(refused)
    }

    async fn registry(&self) -> io::Result<InstalledPlugins> {
        InstalledPlugins::load(&self.home.join("plugins/installed.json"))
            .await
            .map_err(io::Error::other)
    }

    async fn activate_if_missing(&self) -> io::Result<()> {
        let Some(activation) = &self.activation else {
            return Ok(());
        };
        #[cfg(debug_assertions)]
        if self.fixture.is_some() {
            return Ok(());
        }
        let registry = self.registry().await?;
        // A concurrent first request may already have written the journal.
        // The host joins its installation and rechecks the resulting row.
        if !registry.removed_official.contains_key("jiandu")
            && registry
                .get_unique("jiandu")
                .map_err(io::Error::other)?
                .is_none_or(|entry| entry.status == PluginInstallStatus::Installing)
        {
            activation.ensure_jiandu().await?;
        }
        Ok(())
    }

    async fn installation(&self, release: &receipt::Release) -> io::Result<Installation> {
        // CI supplies the same pinned executable without modifying a real
        // user's plugin registry. It must pass the release hash at spawn.
        #[cfg(debug_assertions)]
        if let Some(path) = &self.fixture {
            return Ok(Installation::Fixture(path.clone()));
        }
        let registry = self.registry().await?;
        let entry = registry
            .get_unique("jiandu")
            .map_err(io::Error::other)?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "Jiandu plugin is not installed or installation is pending",
                )
            })?;
        let dynamic = receipt::Release::signed(entry);
        let release = dynamic.as_ref().unwrap_or(release);
        if entry.status != PluginInstallStatus::Installed
            || !receipt::valid_provenance(entry, release)
        {
            return Err(refused());
        }
        self.authorize(
            release,
            matches!(entry.source, bamboo_plugin::PluginSource::Url { .. }),
        )
        .await?;
        if let Some(reason) = receipt::memory_path_reason(&self.root, &entry.plugin_dir).await {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, reason));
        }
        Ok(Installation::Registry(Box::new(entry.clone())))
    }

    pub(super) async fn registered(&self) -> bool {
        let Ok(Catalog { release }) = serde_json::from_str(OFFICIAL_JIANDU_JSON) else {
            return false;
        };
        self.installation(&release).await.is_ok()
    }

    async fn connect(
        &self,
        installation: Installation,
        release: &receipt::Release,
    ) -> io::Result<Pipe> {
        let os = std::env::consts::OS;
        let executable = match &installation {
            Installation::Registry(entry) => {
                let dynamic = receipt::Release::signed(entry);
                receipt::validated_executable(
                    &self.home,
                    entry,
                    dynamic.as_ref().unwrap_or(release),
                    os,
                )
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
            learning: None,
        })
    }

    fn frame(&self, method: &str, args: impl Serialize) -> io::Result<Vec<u8>> {
        #[derive(Serialize)]
        struct Frame<'a, T> {
            method: &'a str,
            args: T,
            project: Option<&'a str>,
            section: Option<&'a SectionId>,
        }
        let mut frame = serde_json::to_vec(&Frame {
            method,
            args,
            project: self.project.as_deref(),
            section: self.section.as_ref(),
        })?;
        frame.push(b'\n');
        if frame.len() as u64 > LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Jiandu request exceeds 32 MiB",
            ));
        }
        Ok(frame)
    }

    async fn prepare(&self, slot: &mut Option<Pipe>, release: &receipt::Release) -> io::Result<()> {
        let started = std::time::Instant::now();
        let mut existing = slot.take();
        let installation = self.installation(release).await?;
        let reusable = match &mut existing {
            Some(pipe) => pipe.installation == installation && pipe.child.try_wait()?.is_none(),
            None => false,
        };
        let pipe = if reusable {
            existing.take().expect("live Jiandu pipe")
        } else {
            drop(existing);
            match installation {
                Installation::Registry(_) => {
                    let _guard = bamboo_plugin::registry::PLUGIN_OPERATION_LOCK.lock().await;
                    let current = self.installation(release).await?;
                    self.connect(current, release).await?
                }
                // Test fixtures are external to the managed plugin registry.
                // Do not block unrelated installer tests while hashing them.
                #[cfg(debug_assertions)]
                Installation::Fixture(_) => self.connect(installation, release).await?,
            }
        };
        // Policy may have changed during cold file validation. Never
        // send even a read-only frame through a superseded installation.
        if !reusable && pipe.installation != self.installation(release).await? {
            return Err(refused());
        }
        *slot = Some(pipe);
        if !reusable {
            tracing::debug!(target: "bamboo.memory", phase="jiandu_connect",
                elapsed_us=started.elapsed().as_micros() as u64, "Jiandu connection prepared");
        }
        Ok(())
    }

    // Take ownership only for the exchange. A partial write, truncated
    // reply, timeout or cancellation must never return a dirty pipe.
    async fn exchange(slot: &mut Option<Pipe>, frame: &[u8]) -> io::Result<Value> {
        let mut pipe = slot.take().expect("prepared Jiandu pipe");
        pipe.child
            .stdin
            .as_mut()
            .expect("piped stdin")
            .write_all(frame)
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
    }

    // Cache only for the lifetime of one verified pipe. A replacement
    // installation must negotiate again, including after a downgrade.
    async fn learning_capabilities(
        &self,
        slot: &mut Option<Pipe>,
    ) -> io::Result<LearningCapabilities> {
        if let Some(supported) = slot.as_ref().and_then(|p| p.learning) {
            return Ok(supported);
        }
        let frame = self.frame("learning_capabilities", [] as [u8; 0])?;
        let reply = Self::exchange(slot, &frame).await?;
        let supported = match Self::decode::<Value>(reply) {
            Ok(caps) if caps["feedback_generation"] == 1 => {
                if caps["lesson_applicability"] != 1 {
                    LearningCapabilities::Guarded
                } else if caps["lesson_validation"] != 1 {
                    LearningCapabilities::Applicability
                } else if caps["skill_rollout"] == 1 {
                    LearningCapabilities::Rollout
                } else {
                    LearningCapabilities::Validation
                }
            }
            Err(e)
                if e.kind() == io::ErrorKind::InvalidInput
                    && e.to_string() == "unsupported host-v1 operation" =>
            {
                LearningCapabilities::Legacy
            }
            Err(e) => return Err(e),
            _ => return Err(io::ErrorKind::Unsupported.into()),
        };
        slot.as_mut().expect("complete reply").learning = Some(supported);
        Ok(supported)
    }

    async fn guarded(&self, slot: &mut Option<Pipe>) -> io::Result<bool> {
        Ok(self.learning_capabilities(slot).await? != LearningCapabilities::Legacy)
    }

    #[cfg(test)]
    pub(super) async fn block_exchanges(&self) -> impl Drop + '_ {
        self.pipe.lock().await
    }

    pub(super) async fn supports_feedback(&self) -> io::Result<bool> {
        let Catalog { release } = serde_json::from_str(OFFICIAL_JIANDU_JSON)?;
        tokio::time::timeout(CLIENT_TIMEOUT, async {
            let mut slot = self.pipe.lock().await;
            self.prepare(&mut slot, &release).await?;
            self.guarded(&mut slot).await
        })
        .await
        .map_err(|_| io::ErrorKind::TimedOut)?
    }

    async fn learning_frame(
        &self,
        slot: &mut Option<Pipe>,
        method: &str,
        args: impl Serialize,
    ) -> io::Result<Vec<u8>> {
        let method = match method {
            "skill_rollout" | "set_skill_rollout"
                if self.learning_capabilities(slot).await? < LearningCapabilities::Rollout =>
            {
                return Err(io::ErrorKind::Unsupported.into())
            }
            "propose_correction" | "lesson_validation" | "record_lesson_check"
                if self.learning_capabilities(slot).await? < LearningCapabilities::Validation =>
            {
                return Err(io::ErrorKind::Unsupported.into())
            }
            "propose_correction" => "reflect_guarded",
            "set_lesson_examples" | "preview_lesson"
                if self.learning_capabilities(slot).await?
                    < LearningCapabilities::Applicability =>
            {
                return Err(io::ErrorKind::Unsupported.into())
            }
            "recall_lessons" if self.guarded(slot).await? => "recall_lessons_guarded",
            "reflect" if self.guarded(slot).await? => "reflect_guarded",
            "reflect_guarded" | "record_feedback_guarded" | "read_lesson"
                if !self.guarded(slot).await? =>
            {
                return Err(io::ErrorKind::Unsupported.into())
            }
            _ => method,
        };
        self.frame(method, args)
    }

    pub async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        args: impl Serialize,
    ) -> io::Result<T> {
        let args = serde_json::to_value(args)?;
        let Catalog { release } = serde_json::from_str(OFFICIAL_JIANDU_JSON)?;
        // Wait outside the shared pipe, plugin operation lock and RPC budget.
        // prepare() still verifies the live registration before sending a frame.
        self.activate_if_missing().await?;
        let reply = tokio::time::timeout(CLIENT_TIMEOUT, async {
            let mut slot = self.pipe.lock().await;
            self.prepare(&mut slot, &release).await?;
            let frame = self.learning_frame(&mut slot, method, args).await?;
            Self::exchange(&mut slot, &frame).await
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Jiandu plugin timed out"))??;
        Self::decode(reply)
    }

    /// The read-only prompt RPC may outlive its waiter. The same pipe
    /// lock is the capacity limit across all Project and Section views.
    pub(super) async fn prompt_lessons(
        &self,
        scope: super::MemoryScope,
        query: &str,
    ) -> io::Result<Vec<super::Lesson>> {
        let mut slot = self
            .pipe
            .clone()
            .try_lock_owned()
            .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "Jiandu is busy"))?;
        let query = query.to_owned();
        let Catalog { release } = serde_json::from_str(OFFICIAL_JIANDU_JSON)?;
        let client = self.clone();
        let (send, receive) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            // Authentication has the normal client budget. Bound a slow
            // wire exchange separately so it cannot occupy the shared pipe
            // for a full client timeout after the prompt stops waiting.
            let result = tokio::time::timeout(CLIENT_TIMEOUT, async {
                client.prepare(&mut slot, &release).await?;
                if send.is_closed() {
                    // Only the authenticated connection survives a cold miss.
                    return Err(io::ErrorKind::Interrupted.into());
                }
                let reply = tokio::time::timeout(PROMPT_EXCHANGE_TIMEOUT, async {
                    let frame = client
                        .learning_frame(&mut slot, "recall_lessons", (scope, query))
                        .await?;
                    if send.is_closed() {
                        return Err(io::ErrorKind::Interrupted.into());
                    }
                    Self::exchange(&mut slot, &frame).await
                })
                .await
                .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
                if !send.is_closed()
                    && slot.as_ref().expect("complete reply").installation
                        != client.installation(&release).await?
                {
                    return Err(refused());
                }
                Self::decode(reply)
            })
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
            drop(slot);
            let _ = send.send(result);
        });
        receive.await.map_err(io::Error::other)?
    }

    fn decode<T: DeserializeOwned>(reply: Value) -> io::Result<T> {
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
    use super::super::{MemoryScope, MemoryStore};
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct ActivationProbe(AtomicUsize);

    #[async_trait::async_trait]
    impl InteractiveActivation for ActivationProbe {
        async fn ensure_jiandu(&self) -> io::Result<()> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            // A successful callback alone must not authorize a connection.
            Ok(())
        }
    }

    fn isolated_store(home: &std::path::Path) -> MemoryStore {
        let mut store = MemoryStore::new(home.join("memory"));
        store.store.rebind(home.to_owned(), Arc::default());
        // Cover the production registry without changing the process-wide
        // fixture used by other tests running concurrently.
        #[cfg(debug_assertions)]
        {
            store.store.fixture = None;
        }
        store
    }

    #[tokio::test]
    async fn interactive_activation_is_scoped_and_retries_after_failure() {
        let temp = tempfile::tempdir().unwrap();
        let passive = isolated_store(temp.path());
        let probe = Arc::new(ActivationProbe::default());
        let interactive = passive.clone().with_interactive_activation(probe.clone());
        assert!(!interactive.plugin_registered().await);
        assert!(interactive.supports_guarded_feedback().await.is_err());
        assert!(interactive
            .prompt_lessons(MemoryScope::Global, "query")
            .await
            .is_err());
        assert!(passive.list_session_topics("s").await.is_err());
        let rebound = interactive
            .clone()
            .with_plugin_home(temp.path().join("other"), Arc::default());
        assert!(rebound.list_session_topics("s").await.is_err());
        assert_eq!(probe.0.load(Ordering::SeqCst), 0);

        let project = bamboo_domain::ProjectId::parse("amber").unwrap();
        let section = interactive.for_section(&project, &SectionId::parse("team").unwrap());
        let error = section.list_session_topics("s").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        let error = interactive
            .for_project(&project)
            .list_session_topics("s")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(probe.0.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn interactive_activation_respects_removals_and_invalid_entries() {
        let temp = tempfile::tempdir().unwrap();
        let probe = Arc::new(ActivationProbe::default());
        let store = isolated_store(temp.path()).with_interactive_activation(probe.clone());
        let path = temp.path().join("plugins/installed.json");
        let mut registry = InstalledPlugins::default();
        registry
            .removed_official
            .insert("jiandu".into(), "1.0.0".into());
        registry.save(&path).await.unwrap();
        assert!(store.list_session_topics("s").await.is_err());

        registry.add(InstalledPlugin {
            id: "jiandu".into(),
            version: "1.0.0".into(),
            source: bamboo_plugin::PluginSource::LocalDir {
                path: temp.path().to_owned(),
            },
            plugin_dir: temp.path().join("plugins/jiandu"),
            installed_at: chrono::Utc::now(),
            status: PluginInstallStatus::Installed,
            registered: Default::default(),
        });
        registry.save(&path).await.unwrap();
        let error = store.list_session_topics("s").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        std::fs::write(&path, b"{").unwrap();
        assert!(store.list_session_topics("s").await.is_err());
        assert_eq!(probe.0.load(Ordering::SeqCst), 0);

        registry.plugins[0].status = PluginInstallStatus::Installing;
        registry.save(&path).await.unwrap();
        let error = store.list_session_topics("s").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        assert_eq!(probe.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn relative_home_and_data_root_are_resolved_before_connecting() {
        let mut client = Client::new("memory".into(), "server".into());
        assert_eq!(client.root, std::env::current_dir().unwrap().join("memory"));
        assert!(client.home.is_absolute());
        client.rebind("sdk".into(), Arc::new(RwLock::new(Config::default())));
        assert_eq!(client.home, std::env::current_dir().unwrap().join("sdk"));
    }

    #[tokio::test]
    async fn worker_and_sdk_observe_revocation_even_if_legacy_defaults_allow() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let facade = ConfigFacade::open_or_migrate(home).unwrap();
        let mut sdk = Client::new(home.join("memory"), home.to_owned());
        sdk.config = Some(Arc::new(RwLock::new(Config::default())));
        let Catalog { release } = serde_json::from_str(OFFICIAL_JIANDU_JSON).unwrap();
        sdk.authorize(&release, false).await.unwrap();
        let section = &facade.registry().tools_skills;
        let snapshot = section.snapshot();
        let mut candidate = (*snapshot.data).clone();
        assert!(candidate.plugin_trust.revoke_official_publisher("jiandu"));
        section.commit(snapshot.revision, candidate).unwrap();
        let policy = worker_policy(home).unwrap();
        assert!(policy.revoked_publishers.contains_key("jiandu"));
        assert_eq!(
            sdk.authorize(&release, false).await.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        std::fs::write(home.join("config.json"), "{}").unwrap();
        assert!(worker_policy(home).is_err());
        std::fs::remove_file(home.join("config.json")).unwrap();
        std::fs::write(home.join("tools-skills.json"), b"{").unwrap();
        assert!(worker_policy(home).is_err());
    }

    // Exercise the ordinary signed registry when the offline integration
    // harness supplies one. The memory data and protocol peer stay private
    // to each test. Keep the existing pinned debug fixture path for CI.
    fn transport_client(tmp: &tempfile::TempDir) -> Client {
        let home = std::env::var_os("BAMBOO_B3_SIGNED_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| tmp.path().join("home"));
        Client::new(tmp.path().join("memory"), home)
    }

    #[tokio::test]
    async fn abandoned_prompt_prepares_one_connection_without_queueing_other_scopes() {
        let tmp = tempfile::tempdir().unwrap();
        let client = transport_client(&tmp);
        let project = bamboo_domain::ProjectId::parse("other").unwrap();
        let other = client.bind(&project, None);

        // Poll once on the current-thread runtime, then drop the waiter
        // before the transport runs. The shared guard is already reserved.
        tokio::select! {
            biased;
            _ = client.prompt_lessons(MemoryScope::Global, "old") => panic!("no inline exchange"),
            _ = std::future::ready(()) => {}
        }
        let busy = other
            .prompt_lessons(MemoryScope::Project, "new")
            .await
            .unwrap_err();
        assert_eq!(busy.kind(), io::ErrorKind::WouldBlock);
        let pid = client.pipe.lock().await.as_ref().unwrap().child.id();
        assert!(pid.is_some());
        assert!(other
            .prompt_lessons(MemoryScope::Project, "new")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(client.pipe.lock().await.as_ref().unwrap().child.id(), pid);
        let fresh: Vec<super::super::Lesson> = client
            .call("recall_lessons", (MemoryScope::Global, "next"))
            .await
            .unwrap();
        assert!(fresh.is_empty());
    }

    #[cfg(all(unix, debug_assertions))]
    #[tokio::test]
    async fn cancelled_prompt_drains_only_its_frame_before_explicit_call() {
        let tmp = tempfile::tempdir().unwrap();
        let client = transport_client(&tmp);
        let Catalog { release } = serde_json::from_str(OFFICIAL_JIANDU_JSON).unwrap();
        let installation = client.installation(&release).await.unwrap();
        // Private protocol peer. Signal once the request is on the wire,
        // and return a deliberately different response for the next RPC.
        let mut child = Command::new("/bin/sh")
            .args([
                "-c",
                r#"read -r first
echo sent >&2
while [ ! -f release ]; do sleep 0.01; done
echo '{"ok":[]}'
read -r second
echo '{"ok":42}'"#,
            ])
            .current_dir(tmp.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut signal = BufReader::new(child.stderr.take().unwrap());
        let output = BufReader::new(child.stdout.take().unwrap());
        *client.pipe.lock().await = Some(Pipe {
            child,
            output,
            installation,
            learning: Some(LearningCapabilities::Legacy),
        });
        let mut line = String::new();
        tokio::select! {
            _ = client.prompt_lessons(MemoryScope::Global, "first") => panic!("reply still blocked"),
            _ = signal.read_line(&mut line) => assert_eq!(line.trim(), "sent"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("request missing"),
        }
        assert!(client.pipe.try_lock().is_err());
        std::fs::write(tmp.path().join("release"), b"ok").unwrap();
        let answer: u32 = client.call("second", ()).await.unwrap();
        assert_eq!(answer, 42);
    }
}
