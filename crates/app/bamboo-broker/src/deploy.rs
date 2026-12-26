//! Deployers: bring up a `bamboo broker-agent serve` somewhere — as a local
//! subprocess, in a Docker container, or on a remote host over SSH — pointed at
//! a central broker. This is the orchestrator-side "push" model (the master
//! deploys execution environments; workers dial home to the broker), as opposed
//! to mutual discovery.
//!
//! All three produce the same `bamboo broker-agent serve …` invocation and pass
//! the Bearer token via the `BAMBOO_BROKER_TOKEN` environment variable (never on
//! argv, which is visible in `ps`). Local and Docker set that variable directly
//! on the child process; SSH cannot, so it stages the token (and any
//! `ProvisionSpec`) into a `0700` remote directory as `0600` files, has the
//! remote shell read the token from that file into `BAMBOO_BROKER_TOKEN`, and
//! unlinks both files before the worker starts — so the secret never reaches
//! this host's `ps` and never persists on the remote host (#1276). The returned
//! [`DeployedAgent`] kills the launched process on drop / `shutdown`.

use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::process::Command;

use crate::error::{BrokerError, BrokerResult};

/// Default grace window between SIGTERM and the hard `SIGKILL`/`TerminateProcess`
/// fallback when stopping a locally-deployed worker: long enough for
/// `serve_loop`'s drain (finish whatever Ask is in flight, deliver + ack its
/// reply) to complete under normal load, bounded so a wedged/unresponsive
/// worker can't hang `action=stop` forever. `shutdown()` uses this; tests use
/// [`DeployedAgent::shutdown_with_timeout`] with a short one instead of a
/// real-time wait. #49.
pub const DEFAULT_GRACEFUL_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// What to deploy: one broker-agent's identity + how it reaches the broker.
#[derive(Debug, Clone)]
pub struct AgentDeployment {
    /// Mailbox key / session id the orchestrator will address.
    pub id: String,
    pub role: Option<String>,
    /// Broker endpoint AS THE AGENT WILL REACH IT (e.g. inside Docker this may be
    /// `ws://host.docker.internal:9600`, not `127.0.0.1`).
    pub broker_endpoint: String,
    pub token: String,
    /// `provider:model` for the real executor; ignored when `echo`.
    pub model: Option<String>,
    pub workspace: Option<String>,
    /// Run the dependency-free echo executor (no LLM).
    pub echo: bool,
    /// Proxy MCP to this orchestrator id over the broker (host-bound servers).
    pub mcp_proxy: Option<String>,
    /// When set, redirect the worker's stdout+stderr to this file (a LOCAL path
    /// for local deploys, a REMOTE path for ssh/russh) so `tail_log` can read it.
    pub log_path: Option<String>,
    /// A parent-resolved `ProvisionSpec` (serialized JSON) the orchestrator ships
    /// to the worker — model/creds/MCP/bus all decided here, so the worker stops
    /// self-resolving from its host config (a remote node needs no bamboo config
    /// of its own, and a Docker worker needs no mount of the orchestrator's home
    /// — #46). Delivery is per-deployer: Local and Docker pipe it to stdin
    /// (`--spec-stdin`); Ssh stages it in a private remote directory and feeds
    /// it on an inherited fd (`--spec-stdin`), unlinking it before launch;
    /// Russh uploads it to a remote file (`--spec-file`).
    /// `None` keeps the legacy argv+env self-resolve bootstrap (Docker then
    /// falls back to `DockerDeployer::mount_home` if set, or a homeless
    /// container otherwise).
    pub spec_json: Option<String>,
    /// Path (AS THE AGENT WILL REACH IT — same convention as `broker_endpoint`)
    /// to a PEM CA cert the worker should trust for a `wss://` broker with a
    /// self-signed cert, instead of the OS native root store (#48). Getting the
    /// file onto the target host is the caller's/deployer-config's job — same
    /// as `broker_endpoint` already assumes the address resolves from there.
    /// `None` (the common case: CA-signed cert, or no TLS) uses the OS trust
    /// store, i.e. `broker-agent serve` with no `--tls-ca-cert`.
    pub tls_ca_cert: Option<String>,
}

/// Brings up a broker-agent in some environment and returns a handle to it.
#[async_trait]
pub trait Deployer: Send + Sync {
    async fn deploy(&self, agent: &AgentDeployment) -> BrokerResult<DeployedAgent>;

    /// Connectivity preflight WITHOUT deploying: prove the target is reachable
    /// and (for SSH) the credentials authenticate, returning a short status
    /// string (e.g. remote `uname`). Default: trivially Ok (local/docker).
    async fn preflight(&self) -> BrokerResult<String> {
        Ok("ok".to_string())
    }

    /// Read the last `lines` lines of the worker's log at `log_path` (a local
    /// path for local deploys, a remote path for ssh/russh). Default: unsupported.
    async fn tail_log(&self, _log_path: &str, _lines: usize) -> BrokerResult<String> {
        Err(BrokerError::Transport(
            "log tail is not supported for this deployer".to_string(),
        ))
    }
}

/// A handle to a deployment that is NOT a local child process (e.g. a remote
/// worker reached over an in-process `russh` session). Owning this keeps the
/// remote alive; `shutdown`/`shutdown_with_timeout` tear it down (kill the
/// remote process + close the connection/tunnel).
#[async_trait]
pub trait RemoteDeployment: Send + Sync {
    /// Remote OS pid of the launched worker, if the deployer captured one.
    fn remote_pid(&self) -> Option<u32> {
        None
    }

    /// Tear down the remote worker and release the connection/tunnel, using
    /// [`DEFAULT_GRACEFUL_STOP_TIMEOUT`] as the grace window. See
    /// [`Self::shutdown_with_timeout`].
    async fn shutdown(&self) {
        self.shutdown_with_timeout(DEFAULT_GRACEFUL_STOP_TIMEOUT)
            .await;
    }

    /// Tear down the remote worker with an explicit grace window: signal the
    /// worker to stop and poll for it to exit on its own — keeping the SSH
    /// session (and therefore the reverse tunnel the worker drains its
    /// in-flight Ask/Task/Run through) alive the whole time — before falling
    /// back to a hard kill and only THEN closing the connection/tunnel. #489
    /// (follow-up to #49/#488: the local-process path already does this via
    /// [`DeployedAgent::shutdown_with_timeout`]; this is the remote-path
    /// parity fix).
    async fn shutdown_with_timeout(&self, timeout: Duration);
}

/// A running deployment. Killed on drop (`kill_on_drop`); `shutdown` also runs
/// any cleanup (e.g. `docker rm -f`). Holds either a local child process
/// (local/docker/system-ssh) or an in-process remote handle (russh).
pub struct DeployedAgent {
    pub id: String,
    inner: DeployedInner,
}

enum DeployedInner {
    Process {
        child: tokio::process::Child,
        cleanup: Option<Vec<String>>,
    },
    Remote(Box<dyn RemoteDeployment>),
}

impl DeployedAgent {
    /// Build from an already-spawned child process and an optional cleanup
    /// command. Used by the deployers below; also lets integration tests
    /// exercise the registry/shutdown lifecycle with a trivial child instead of
    /// a real docker/ssh deployment.
    pub fn from_parts(
        id: impl Into<String>,
        child: tokio::process::Child,
        cleanup: Option<Vec<String>>,
    ) -> Self {
        Self {
            id: id.into(),
            inner: DeployedInner::Process { child, cleanup },
        }
    }

    /// Build from an in-process remote handle (e.g. a `russh` session that keeps
    /// the reverse tunnel + remote worker alive).
    pub fn from_remote(id: impl Into<String>, handle: Box<dyn RemoteDeployment>) -> Self {
        Self {
            id: id.into(),
            inner: DeployedInner::Remote(handle),
        }
    }

    pub fn pid(&self) -> Option<u32> {
        match &self.inner {
            DeployedInner::Process { child, .. } => child.id(),
            DeployedInner::Remote(h) => h.remote_pid(),
        }
    }

    /// Observe whether a process-backed worker has exited without waiting for
    /// it. In-process remote handles have no process status through this API.
    pub fn process_exited(&mut self) -> std::io::Result<Option<bool>> {
        match &mut self.inner {
            DeployedInner::Process { child, .. } => Ok(Some(child.try_wait()?.is_some())),
            DeployedInner::Remote(_) => Ok(None),
        }
    }

    /// Stop the deployment: SIGTERM the launched process / remote worker, then
    /// run cleanup if any. Uses [`DEFAULT_GRACEFUL_STOP_TIMEOUT`] as the grace
    /// window before falling back to a hard kill; see
    /// [`Self::shutdown_with_timeout`] for the full behavior.
    pub async fn shutdown(self) {
        self.shutdown_with_timeout(DEFAULT_GRACEFUL_STOP_TIMEOUT)
            .await
    }

    /// Stop the deployment with an explicit grace window: for a local process,
    /// send SIGTERM and poll for up to `timeout` for it to exit on its own —
    /// giving a worker built on [`crate::serve::serve_executor_with_shutdown`]
    /// a chance to drain its in-flight Ask/Task/Run and reply cleanly — before
    /// falling back to a hard `SIGKILL` (`Child::start_kill`). A worker with no
    /// signal handler (e.g. an old binary) or one that's genuinely wedged still
    /// gets killed once `timeout` elapses, so `action=stop` is always bounded.
    /// Remote deployments delegate to
    /// [`RemoteDeployment::shutdown_with_timeout`] with the same `timeout`,
    /// so a remotely-deployed worker gets the identical bounded-grace
    /// treatment — SSH session and reverse tunnel stay up until the worker
    /// exits or the window elapses (#489, closing the gap #49 left open).
    pub async fn shutdown_with_timeout(self, timeout: Duration) {
        match self.inner {
            DeployedInner::Process { mut child, cleanup } => {
                if let Some(pid) = child.id() {
                    send_sigterm(pid).await;
                    let deadline = tokio::time::Instant::now() + timeout;
                    loop {
                        match child.try_wait() {
                            // Exited on its own within the grace window — done,
                            // no need for the SIGKILL fallback below.
                            Ok(Some(_)) => break,
                            Ok(None) => {
                                if tokio::time::Instant::now() >= deadline {
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                            // wait() error (e.g. already reaped elsewhere): stop
                            // polling and let the fallback below settle it.
                            Err(_) => break,
                        }
                    }
                }
                // Still alive after the grace window (or no pid captured, or the
                // process never had a chance to install a handler) — escalate.
                // A no-op if it already exited above (start_kill/wait on an
                // exited child just observe the cached status).
                let _ = child.start_kill();
                let _ = child.wait().await;
                if let Some(args) = cleanup {
                    if let Some((bin, rest)) = args.split_first() {
                        let _ = Command::new(bin).args(rest).status().await;
                    }
                }
            }
            DeployedInner::Remote(h) => h.shutdown_with_timeout(timeout).await,
        }
    }
}

async fn feed_spec_to_process(handle: &mut DeployedAgent, spec_json: &str) -> BrokerResult<()> {
    use tokio::io::AsyncWriteExt;

    let DeployedInner::Process { child, .. } = &mut handle.inner else {
        return Err(BrokerError::Transport(
            "deployed worker has no process stdin".into(),
        ));
    };
    let mut stdin = child.stdin.take().ok_or_else(|| {
        BrokerError::Transport("deployed worker spec stdin is unavailable".into())
    })?;
    stdin
        .write_all(spec_json.as_bytes())
        .await
        .map_err(|error| BrokerError::Transport(format!("write spec to stdin: {error}")))?;
    stdin
        .shutdown()
        .await
        .map_err(|error| BrokerError::Transport(format!("close worker stdin: {error}")))
}

/// Send SIGTERM to `pid` by shelling out to `kill -TERM` — deliberately NOT
/// `libc::kill`/`nix` (mirrors the precedent in
/// `bamboo_server::service_manager::lifecycle::send_graceful_signal`, which
/// notes this avoids adding a new dependency for one best-effort signal). A
/// failure (e.g. the process already exited) just means the polling loop
/// above falls straight through to the hard-kill fallback.
#[cfg(not(target_os = "windows"))]
async fn send_sigterm(pid: u32) {
    let _ = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .await;
}

/// No SIGTERM equivalent on Windows worth shelling out for here; the grace
/// window in `shutdown_with_timeout` still elapses before the hard-kill
/// fallback (`Child::start_kill` → `TerminateProcess`). Mirrors
/// `lifecycle::send_graceful_signal`'s Windows arm.
#[cfg(target_os = "windows")]
async fn send_sigterm(_pid: u32) {}

/// The `broker-agent serve …` argv (token is NOT here — it rides the env).
pub(crate) fn agent_argv(d: &AgentDeployment) -> Vec<String> {
    let mut a = vec![
        "broker-agent".to_string(),
        "serve".to_string(),
        "--broker".to_string(),
        d.broker_endpoint.clone(),
        "--id".to_string(),
        d.id.clone(),
    ];
    if let Some(r) = &d.role {
        a.push("--role".into());
        a.push(r.clone());
    }
    if let Some(m) = &d.model {
        a.push("--model".into());
        a.push(m.clone());
    }
    if let Some(w) = &d.workspace {
        a.push("--workspace".into());
        a.push(w.clone());
    }
    if d.echo {
        a.push("--echo".into());
    }
    if let Some(orchestrator) = &d.mcp_proxy {
        a.push("--mcp-proxy".into());
        a.push(orchestrator.clone());
    }
    if let Some(ca_cert) = &d.tls_ca_cert {
        a.push("--tls-ca-cert".into());
        a.push(ca_cert.clone());
    }
    a
}

fn spawn_err(e: std::io::Error) -> BrokerError {
    BrokerError::Transport(format!("spawn: {e}"))
}

/// Deploy as a local OS subprocess of the given `bamboo` binary.
pub struct LocalProcessDeployer {
    pub bamboo_bin: PathBuf,
}

impl LocalProcessDeployer {
    pub fn new(bamboo_bin: impl Into<PathBuf>) -> Self {
        Self {
            bamboo_bin: bamboo_bin.into(),
        }
    }
}

#[async_trait]
impl Deployer for LocalProcessDeployer {
    async fn deploy(&self, d: &AgentDeployment) -> BrokerResult<DeployedAgent> {
        let mut cmd = Command::new(&self.bamboo_bin);
        let mut argv = agent_argv(d);
        // Ship a parent-resolved spec over stdin when present (worker stops
        // self-resolving); otherwise the legacy argv+env bootstrap.
        if d.spec_json.is_some() {
            argv.push("--spec-stdin".to_string());
            cmd.stdin(std::process::Stdio::piped());
        }
        cmd.args(argv)
            .env("BAMBOO_BROKER_TOKEN", &d.token)
            .kill_on_drop(true);
        // Redirect stdout+stderr to the log file so `tail_log` can read it.
        if let Some(log_path) = d.log_path.clone() {
            let handles = tokio::task::spawn_blocking(move || {
                if let Some(dir) = std::path::Path::new(&log_path).parent() {
                    let _ = std::fs::create_dir_all(dir);
                }
                let stdout = std::fs::File::create(log_path).ok()?;
                let stderr = stdout.try_clone().ok()?;
                Some((stdout, stderr))
            })
            .await;
            if let Ok(Some((stdout, stderr))) = handles {
                cmd.stdout(std::process::Stdio::from(stdout))
                    .stderr(std::process::Stdio::from(stderr));
            }
        }
        let child = cmd.spawn().map_err(spawn_err)?;
        let mut handle = DeployedAgent::from_parts(d.id.clone(), child, None);
        // Feed the spec, then close stdin so the worker reads to EOF.
        if let Some(spec_json) = &d.spec_json {
            if let Err(error) = feed_spec_to_process(&mut handle, spec_json).await {
                handle.shutdown_with_timeout(Duration::ZERO).await;
                return Err(error);
            }
        }
        Ok(handle)
    }

    async fn tail_log(&self, log_path: &str, lines: usize) -> BrokerResult<String> {
        tail_local_file(log_path, lines).await
    }
}

/// Read the last `lines` lines of a local file (best-effort).
async fn tail_local_file(path: &str, lines: usize) -> BrokerResult<String> {
    let content = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| BrokerError::Transport(format!("read log '{path}': {e}")))?;
    let tail: Vec<&str> = content.lines().rev().take(lines).collect();
    Ok(tail.into_iter().rev().collect::<Vec<_>>().join("\n"))
}

/// Deploy in a Docker container (`docker run --rm …`). The image must contain a
/// `bamboo` binary (path given by `bamboo_in_image`, default `bamboo`).
pub struct DockerDeployer {
    pub image: String,
    pub docker_bin: String,
    pub bamboo_in_image: String,
    /// e.g. `Some("host")` so the container can reach a `127.0.0.1` broker.
    pub network: Option<String>,
    /// LEGACY fallback: host bamboo home dir to seed the worker from — mounted
    /// read-only at `/seed`, then config + encryption key + skills copied into
    /// the container's writable data dir at startup. This exposes **every**
    /// provider credential in the orchestrator's config to the container (#46)
    /// and is only still consulted when `AgentDeployment::spec_json` is unset
    /// (e.g. a caller with no configured credentials). The normal path —
    /// `deploy_agent`'s `env=docker` — ships a parent-resolved `ProvisionSpec`
    /// (just the assigned model's credential, no encryption key, no full
    /// config) over stdin instead; see `spec_json` below, which takes
    /// precedence over this field whenever both are set.
    pub mount_home: Option<PathBuf>,
}

impl DockerDeployer {
    pub fn new(image: impl Into<String>) -> Self {
        Self {
            image: image.into(),
            docker_bin: "docker".into(),
            bamboo_in_image: "bamboo".into(),
            network: None,
            mount_home: None,
        }
    }
    pub fn network(mut self, net: impl Into<String>) -> Self {
        self.network = Some(net.into());
        self
    }
    pub fn mount_home(mut self, host_bamboo_dir: impl Into<PathBuf>) -> Self {
        self.mount_home = Some(host_bamboo_dir.into());
        self
    }

    fn argv(&self, d: &AgentDeployment, container: &str) -> Vec<String> {
        let mut a = vec![
            "run".to_string(),
            "--rm".to_string(),
            "--name".to_string(),
            container.to_string(),
            "-e".to_string(),
            format!("BAMBOO_BROKER_TOKEN={}", d.token),
            // Reach a broker on the host via `host.docker.internal` without
            // `--network host`: Docker Desktop / orbstack provide this name
            // automatically, and the `--add-host` (host-gateway = the host's
            // bridge IP) makes it resolve on native Linux Docker too. The
            // worker's broker endpoint should therefore use host.docker.internal,
            // not the host's loopback, while staying on an isolated bridge net.
            "--add-host".to_string(),
            "host.docker.internal:host-gateway".to_string(),
        ];
        if let Some(net) = &self.network {
            a.push("--network".into());
            a.push(net.clone());
        }
        if d.spec_json.is_some() {
            // Parent-resolved spec rides the container's stdin — no home mount,
            // no on-disk config/encryption-key copy (#46). `-i` keeps stdin
            // open for the pipe; `deploy()` writes the spec and closes it right
            // after spawn, mirroring `LocalProcessDeployer`. Takes precedence
            // over `mount_home` (same "spec is authoritative" rule as the CLI's
            // `--spec-stdin`/`--spec-file`).
            a.push("-i".into());
            a.push("--entrypoint".into());
            a.push(self.bamboo_in_image.clone());
            a.push(self.image.clone());
            let mut argv = agent_argv(d);
            argv.push("--spec-stdin".to_string());
            a.extend(argv);
        } else if let Some(home) = &self.mount_home {
            // Seed the worker from the orchestrator's home, but DON'T run on a
            // read-only mount of it: the worker writes the moment it starts
            // (skill-store builtin sync, session/event persistence), so a
            // `:ro` data dir fails with EROFS. Instead mount the home read-only
            // at /seed and copy just the credentials + skills into the image's
            // writable BAMBOO_DATA_DIR at startup. The worker gets an isolated,
            // fully writable data dir and the orchestrator's home stays pristine
            // (no shared session store, no concurrent-write corruption).
            a.push("-v".into());
            a.push(format!("{}:/seed:ro", home.display()));
            // Override the entrypoint to a shell that seeds /data then execs the
            // in-image bamboo. (Default ENTRYPOINT is `bamboo`; we need the copy
            // step first.) BAMBOO_DATA_DIR comes from the image ENV (/data).
            a.push("--entrypoint".into());
            a.push("/bin/sh".into());
            a.push(self.image.clone());
            let mut script = String::from(
                "BAMBOO_DATA_DIR=\"${BAMBOO_DATA_DIR:-/data}\"; export BAMBOO_DATA_DIR; \
                 mkdir -p \"$BAMBOO_DATA_DIR\"; \
                 for f in config.json .bamboo_encryption_key; do \
                   [ -e \"/seed/$f\" ] && cp -f \"/seed/$f\" \"$BAMBOO_DATA_DIR/\"; \
                 done; \
                 [ -d /seed/skills ] && cp -rf /seed/skills \"$BAMBOO_DATA_DIR/\"; \
                 exec ",
            );
            script.push_str(&sh_quote(&self.bamboo_in_image));
            for arg in agent_argv(d) {
                script.push(' ');
                script.push_str(&sh_quote(&arg));
            }
            a.push("-c".into());
            a.push(script);
        } else {
            // No seed: run the in-image bamboo directly. Override the entrypoint
            // to the bamboo binary, then pass the broker-agent args. The image's
            // default ENTRYPOINT is already `bamboo`, so pushing `bamboo` as the
            // first command arg would double up (`bamboo bamboo broker-agent
            // serve` → unrecognized subcommand).
            a.push("--entrypoint".to_string());
            a.push(self.bamboo_in_image.clone());
            a.push(self.image.clone());
            a.extend(agent_argv(d));
        }
        a
    }
}

#[async_trait]
impl Deployer for DockerDeployer {
    async fn deploy(&self, d: &AgentDeployment) -> BrokerResult<DeployedAgent> {
        let container = format!("bamboo-agent-{}", d.id);
        let mut cmd = Command::new(&self.docker_bin);
        cmd.args(self.argv(d, &container)).kill_on_drop(true);
        if d.spec_json.is_some() {
            cmd.stdin(std::process::Stdio::piped());
        }
        let child = cmd.spawn().map_err(spawn_err)?;
        let mut handle = DeployedAgent::from_parts(
            d.id.clone(),
            child,
            Some(vec![
                self.docker_bin.clone(),
                "rm".into(),
                "-f".into(),
                container,
            ]),
        );
        // Feed the spec, then close stdin so the worker reads to EOF (same
        // handshake as `LocalProcessDeployer`).
        if let Some(spec_json) = &d.spec_json {
            if let Err(error) = feed_spec_to_process(&mut handle, spec_json).await {
                handle.shutdown_with_timeout(Duration::ZERO).await;
                return Err(error);
            }
        }
        Ok(handle)
    }
}

/// A binary to upload (SFTP/scp) to the remote before launch.
#[derive(Debug, Clone)]
pub struct UploadSpec {
    /// Local-on-orchestrator path to the (correct-arch) bamboo binary.
    pub local_path: String,
    /// Absolute remote path to write it to (e.g. `~/.bamboo-deploy/bamboo-<sha8>`).
    pub remote_path: String,
}

/// Deploy on a remote host over SSH. `bamboo_on_remote` is the binary path on
/// that host. The token rides as an env prefix in the remote command.
pub struct SshDeployer {
    pub host: String,
    pub ssh_bin: String,
    pub scp_bin: String,
    pub bamboo_on_remote: String,
    /// SSH port (`-p`); `None` ⇒ the ssh default (22 / ssh-config).
    pub port: Option<u16>,
    /// Identity file (`-i`) for key-based auth via system ssh.
    pub identity_file: Option<String>,
    /// When set, upload this binary (hash-skip) before launch and run it as the
    /// remote bamboo (overrides `bamboo_on_remote`).
    pub upload: Option<UploadSpec>,
}

impl SshDeployer {
    /// Same-host system SSH shares the broker loopback address.
    pub fn uses_reverse_tunnel(host: &str) -> bool {
        !matches!(
            host.rsplit('@').next().unwrap_or(host),
            "localhost" | "127.0.0.1" | "::1"
        )
    }

    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            ssh_bin: "ssh".into(),
            scp_bin: "scp".into(),
            bamboo_on_remote: "bamboo".into(),
            port: None,
            identity_file: None,
            upload: None,
        }
    }

    pub fn with_port(mut self, port: Option<u16>) -> Self {
        // 22 is the ssh default; don't bother passing `-p 22`.
        self.port = port.filter(|p| *p != 22);
        self
    }

    pub fn with_identity(mut self, identity: Option<String>) -> Self {
        self.identity_file = identity.filter(|s| !s.trim().is_empty());
        self
    }

    pub fn with_upload(mut self, upload: Option<UploadSpec>) -> Self {
        if let Some(u) = &upload {
            self.bamboo_on_remote = u.remote_path.clone();
        }
        self.upload = upload;
        self
    }

    /// Common ssh connection flags (host-key TOFU, optional port/identity) shared
    /// by the control commands (hash check, chmod) and the launch.
    fn ssh_conn_flags(&self) -> Vec<String> {
        let mut a = vec![
            "-o".to_string(),
            "StrictHostKeyChecking=accept-new".to_string(),
        ];
        if let Some(p) = self.port {
            a.push("-p".into());
            a.push(p.to_string());
        }
        if let Some(id) = &self.identity_file {
            a.push("-i".into());
            a.push(id.clone());
        }
        a
    }

    /// Common scp connection flags — same host-key TOFU, port (`-P`) and
    /// identity as [`SshDeployer::ssh_conn_flags`].
    fn scp_conn_flags(&self) -> Vec<String> {
        let mut a = vec![
            "-o".to_string(),
            "StrictHostKeyChecking=accept-new".to_string(),
        ];
        if let Some(p) = self.port {
            a.push("-P".into());
            a.push(p.to_string());
        }
        if let Some(id) = &self.identity_file {
            a.push("-i".into());
            a.push(id.clone());
        }
        a
    }

    /// Run a one-shot remote command over ssh and return its full output
    /// (stdout + exit status) so callers can fail closed on it.
    async fn ssh_output(&self, remote_cmd: &str) -> BrokerResult<std::process::Output> {
        let mut args = self.ssh_conn_flags();
        args.push(self.host.clone());
        args.push(ssh_script(remote_cmd));
        Command::new(&self.ssh_bin)
            .args(args)
            .output()
            .await
            .map_err(spawn_err)
    }

    /// Run a one-shot remote command over ssh, returning its stdout (trimmed).
    async fn ssh_capture(&self, remote_cmd: &str) -> BrokerResult<String> {
        let out = self.ssh_output(remote_cmd).await?;
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    /// Run a one-shot remote command and require a zero exit status — used for
    /// the secret-staging steps, which must fail closed (#1276). Only the
    /// step label and exit status are surfaced; the command (which names secret
    /// paths, never secret bytes) is not echoed into the error.
    async fn ssh_expect_ok(&self, remote_cmd: &str, step: &str) -> BrokerResult<()> {
        let out = self.ssh_output(remote_cmd).await?;
        if !out.status.success() {
            return Err(BrokerError::Transport(format!(
                "{step} on {} failed (status {}); refusing to launch with unverified \
                 secret permissions",
                self.host, out.status
            )));
        }
        Ok(())
    }

    /// Upload the binary if the remote copy is absent or its hash differs
    /// (idempotent redeploy), then `chmod +x`. No-op when `upload` is unset.
    async fn upload_if_needed(&self) -> BrokerResult<()> {
        let Some(spec) = &self.upload else {
            return Ok(());
        };

        // Local hash (shell out; portable across mac/linux orchestrators).
        let local_hash = file_sha256(&spec.local_path).await;
        // Remote hash (sha256sum on Linux nodes, shasum on macOS). Empty if absent.
        let remote_hash = self
            .ssh_capture(&format!(
                "sha256sum {p} 2>/dev/null || shasum -a 256 {p} 2>/dev/null || true",
                p = sh_quote(&spec.remote_path)
            ))
            .await
            .unwrap_or_default();
        let remote_hash = remote_hash.split_whitespace().next().unwrap_or("");

        if let Some(local) = &local_hash {
            if remote_hash == local && !remote_hash.is_empty() {
                return Ok(()); // already present & identical — skip the upload.
            }
        }

        // Ensure the remote dir exists.
        if let Some(dir) = spec.remote_path.rsplit_once('/').map(|(d, _)| d) {
            if !dir.is_empty() {
                let _ = self
                    .ssh_capture(&format!("mkdir -p {}", sh_quote(dir)))
                    .await;
            }
        }

        // scp upload to a temp path, then atomic rename + chmod +x.
        let tmp = format!("{}.upload", spec.remote_path);
        let mut scp_args = vec![
            "-o".to_string(),
            "StrictHostKeyChecking=accept-new".to_string(),
        ];
        if let Some(p) = self.port {
            // scp uses uppercase -P for the port.
            scp_args.push("-P".into());
            scp_args.push(p.to_string());
        }
        if let Some(id) = &self.identity_file {
            scp_args.push("-i".into());
            scp_args.push(id.clone());
        }
        scp_args.push(spec.local_path.clone());
        scp_args.push(format!("{}:{}", self.host, tmp));
        let status = Command::new(&self.scp_bin)
            .args(scp_args)
            .status()
            .await
            .map_err(spawn_err)?;
        if !status.success() {
            return Err(BrokerError::Transport(format!(
                "scp upload to {} failed (status {status})",
                self.host
            )));
        }
        self.ssh_capture(&format!(
            "chmod +x {tmp} && mv -f {tmp} {dst}",
            tmp = sh_quote(&tmp),
            dst = sh_quote(&spec.remote_path)
        ))
        .await?;
        Ok(())
    }

    /// Establish the private remote staging directory and pre-create every
    /// secret target 0600, then upload the token (and spec) and verify each
    /// landed owner-only. Any deviation fails the deploy closed; leftovers are
    /// purged (#1276).
    async fn stage_remote_secrets(&self, d: &AgentDeployment) -> BrokerResult<RemoteSecrets> {
        let dir = remote_secrets_dir(&d.id);
        let token_path = format!("{dir}/token");
        let spec_path = d.spec_json.as_ref().map(|_| format!("{dir}/spec.json"));

        // Stage locally first, owner-only, so the remote is not touched at all
        // when the local side cannot establish safe permissions.
        let staged_token = StagedSecret::write_owner_only(
            std::env::temp_dir().join(format!("{}-token-{}.txt", BIN_NAME, safe_id(&d.id))),
            &d.token,
        )?;
        let staged_spec = match &d.spec_json {
            Some(spec_json) => Some(StagedSecret::write_owner_only(
                std::env::temp_dir().join(format!("{}-spec-{}.json", BIN_NAME, safe_id(&d.id))),
                spec_json,
            )?),
            None => None,
        };

        // Private dir (0700, owned by us, not a symlink) + 0600 targets, all
        // created before any secret byte is written.
        let mut targets = vec![token_path.clone()];
        if let Some(path) = &spec_path {
            targets.push(path.clone());
        }
        let create = targets
            .iter()
            .map(|path| format!(": > {} || exit 21", sh_quote(path)))
            .collect::<Vec<_>>()
            .join("; ");
        let modes = targets
            .iter()
            .map(|path| sh_quote(path))
            .collect::<Vec<_>>()
            .join(" ");
        let establish = format!(
            "umask 077 || exit 11; \
             [ -L {dir} ] && exit 12; \
             mkdir -p {dir} || exit 13; \
             chmod 700 {dir} || exit 14; \
             [ -O {dir} ] || exit 15; \
             {create}; \
             chmod 600 {modes} || exit 22",
            dir = sh_quote(&dir),
        );
        self.ssh_expect_ok(&establish, "create private remote secret staging")
            .await?;

        let uploaded = async {
            self.upload_secret(&staged_token.path, &token_path).await?;
            if let (Some(staged), Some(remote_path)) = (&staged_spec, &spec_path) {
                self.upload_secret(&staged.path, remote_path).await?;
            }
            Ok::<(), BrokerError>(())
        }
        .await;
        if let Err(error) = uploaded {
            // Nothing will read these now: do not leave credentials behind on
            // the remote host.
            self.purge_remote_secrets(&dir).await;
            return Err(error);
        }

        Ok(RemoteSecrets {
            dir,
            token_path,
            spec_path,
        })
    }

    /// scp one local secret into an already-created remote file, then verify the
    /// remote mode is still owner-only. `scp` only applies a mode when it
    /// creates the file, so a 0600 target stays 0600 — but verify rather than
    /// assume, and fail closed (#1276).
    async fn upload_secret(&self, local: &Path, remote_path: &str) -> BrokerResult<()> {
        let mut scp_args = self.scp_conn_flags();
        scp_args.push(local.to_string_lossy().into_owned());
        scp_args.push(format!("{}:{}", self.host, remote_path));
        let status = Command::new(&self.scp_bin)
            .args(scp_args)
            .status()
            .await
            .map_err(spawn_err)?;
        if !status.success() {
            return Err(BrokerError::Transport(format!(
                "scp secret upload to {} failed (status {status})",
                self.host
            )));
        }
        let verify = format!(
            "m=$(stat -c %a {p} 2>/dev/null || stat -f %Lp {p} 2>/dev/null); [ \"$m\" = 600 ]",
            p = sh_quote(remote_path)
        );
        self.ssh_expect_ok(&verify, "verify remote secret permissions")
            .await
    }

    /// Best-effort removal of a deployment's staged secret directory.
    async fn purge_remote_secrets(&self, dir: &str) {
        let _ = self.ssh_capture(&format!("rm -rf {}", sh_quote(dir))).await;
    }

    /// The same purge as a ready-to-run command line, so a spawned deployment can
    /// carry it as its cleanup step and remove the staged secrets whenever the
    /// deployment ends (#1276).
    fn purge_argv(&self, dir: &str) -> Vec<String> {
        let mut args = vec![self.ssh_bin.clone()];
        args.extend(self.ssh_conn_flags());
        args.push(self.host.clone());
        args.push(ssh_script(&format!("rm -rf {}", sh_quote(dir))));
        args
    }

    /// `ssh` argv: the host, then a single remote command string (secret
    /// bootstrap + bamboo + args, each shell-quoted). `-tt` so a local kill
    /// propagates.
    fn argv(&self, d: &AgentDeployment, secrets: &RemoteSecrets) -> Vec<String> {
        // Reverse-tunnel the broker port to the remote's loopback (`-R`), so the
        // worker reaches the host broker via 127.0.0.1 over THIS ssh connection —
        // no host-reachable IP and no inbound access to the remote needed (the
        // broker can stay bound to 127.0.0.1). The worker is then pointed at the
        // tunnel mouth on the remote loopback.
        // Same-host ssh (localhost): the worker shares the host's loopback and
        // reaches the broker directly — skip the reverse tunnel, which would only
        // collide with the broker on the same port. Remote hosts get the -R tunnel.
        let tunnel = if Self::uses_reverse_tunnel(&self.host) {
            broker_tunnel(&d.broker_endpoint)
        } else {
            None
        };
        let mut a = vec!["-tt".to_string()];
        a.extend(self.ssh_conn_flags());
        if let Some((p, _)) = &tunnel {
            // A worker must never launch against an unrelated listener if
            // the SSH server refuses to bind the requested loopback port.
            a.extend(["-o".into(), "ExitOnForwardFailure=yes".into()]);
            a.push("-R".into());
            a.push(format!("{p}:127.0.0.1:{p}"));
        }
        a.push(self.host.clone());

        let mut tunneled = d.clone();
        if let Some((_, address)) = tunnel {
            tunneled.broker_endpoint = address;
        }
        // No secret value is interpolated here (#1276): the remote shell reads
        // the broker token from its staged 0600 file into BAMBOO_BROKER_TOKEN,
        // exports it, then unlinks the file — so the worker inherits the value
        // through the environment exactly like a local child, while this host's
        // `ps` never shows it.
        let token = sh_quote(&secrets.token_path);
        let mut remote = format!(
            "BAMBOO_BROKER_TOKEN=$(cat {token}); export BAMBOO_BROKER_TOKEN; rm -f {token};"
        );
        // A staged spec is opened on fd 9 and unlinked *before* the worker
        // starts, so it exists only between the upload and this launch.
        if let Some(spec_path) = &secrets.spec_path {
            let spec = sh_quote(spec_path);
            remote.push_str(&format!(" exec 9<{spec}; rm -f {spec};"));
        }
        remote.push_str(" exec ");
        remote.push_str(&sh_quote(&self.bamboo_on_remote));
        for arg in agent_argv(&tunneled) {
            remote.push(' ');
            remote.push_str(&sh_quote(&arg));
        }
        // Parent-resolved spec staged on the remote: feed it on the inherited
        // fd instead of self-resolving from the remote's (possibly absent) config.
        let staged_spec = secrets.spec_path.is_some();
        if staged_spec {
            remote.push_str(" --spec-stdin <&9");
        }
        // Redirect the worker's output to its log file on the remote.
        if let Some(log_path) = &d.log_path {
            remote.push_str(&format!(" > {} 2>&1", sh_quote(log_path)));
        }
        // Drop the staging fd from the worker; it lives on fd 0 by then.
        if staged_spec {
            remote.push_str(" 9<&-");
        }
        a.push(ssh_script(&remote));
        a
    }
}

/// Binary name used to name staged secret files.
const BIN_NAME: &str = "bamboo";

/// Secrets staged on the remote host for one launch. Both files live in a
/// `0700` directory, are created `0600`, and are unlinked by the remote command
/// before the worker starts (#1276).
struct RemoteSecrets {
    /// The staging directory, kept so failure paths can purge it.
    dir: String,
    /// `0600` file holding the broker token.
    token_path: String,
    /// `0600` file holding the ProvisionSpec, when one was supplied.
    spec_path: Option<String>,
}

/// Remote staging directory for one deployment's secrets.
fn remote_secrets_dir(id: &str) -> String {
    format!("/tmp/{BIN_NAME}-deploy-{}", safe_id(id))
}

/// Restrict an id to characters that are safe in a remote path.
fn safe_id(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// A locally staged secret that deletes itself on drop, so a failed, cancelled
/// or panicking deploy never leaves provider credentials in the orchestrator's
/// temp directory (#1276).
struct StagedSecret {
    path: PathBuf,
}

impl StagedSecret {
    /// Create `path` owner-only *before* the secret bytes are written, and fail
    /// closed if that cannot be established.
    fn write_owner_only(path: PathBuf, contents: &str) -> BrokerResult<Self> {
        use std::io::Write;

        Self::write_owner_only_with(path, |file| file.write_all(contents.as_bytes()))
    }

    /// [`Self::write_owner_only`], with the payload write injected so a failed
    /// write can be exercised directly.
    ///
    /// The cleanup guard is built the moment the file exists and before the
    /// first fallible write: a partial `write_all` (full disk, quota, file-size
    /// limit) then leaves no secret bytes behind, because the early return drops
    /// the guard and the guard removes the file (#1276).
    fn write_owner_only_with<F>(path: PathBuf, write: F) -> BrokerResult<Self>
    where
        F: FnOnce(&mut std::fs::File) -> std::io::Result<()>,
    {
        // A leftover from a crashed run may have loose permissions; remove it
        // so the mode below is the one the secret is actually written under.
        let _ = std::fs::remove_file(&path);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&path).map_err(|error| {
            BrokerError::Transport(format!(
                "create owner-only local secret {}: {error}",
                path.display()
            ))
        })?;
        // The file exists now: own it before any fallible step, so every early
        // return below (including a short write) removes it.
        let staged = Self { path };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = file
                .metadata()
                .map_err(|error| {
                    BrokerError::Transport(format!(
                        "stat local secret {}: {error}",
                        staged.path.display()
                    ))
                })?
                .permissions()
                .mode()
                & 0o777;
            if mode != 0o600 {
                return Err(BrokerError::Transport(format!(
                    "local secret {} is {mode:o}, refusing to write credentials",
                    staged.path.display()
                )));
            }
        }
        write(&mut file).map_err(|error| {
            BrokerError::Transport(format!(
                "write local secret {}: {error}",
                staged.path.display()
            ))
        })?;
        let _ = file.sync_all();
        Ok(staged)
    }
}

impl Drop for StagedSecret {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[async_trait]
impl Deployer for SshDeployer {
    async fn deploy(&self, d: &AgentDeployment) -> BrokerResult<DeployedAgent> {
        // Upload the binary first (hash-skip) so the remote bamboo exists.
        self.upload_if_needed().await?;
        // Stage the token (and parent-built spec) in a private remote directory.
        // The launch command consumes and unlinks both, so nothing secret
        // survives the moment the worker starts.
        let secrets = self.stage_remote_secrets(d).await?;
        let mut cmd = Command::new(&self.ssh_bin);
        cmd.args(self.argv(d, &secrets)).kill_on_drop(true);
        let child = match cmd.spawn() {
            Ok(child) => child,
            Err(error) => {
                // The launch never happened, so nothing will consume the staged
                // secrets: purge them instead of leaving them on the remote.
                self.purge_remote_secrets(&secrets.dir).await;
                return Err(spawn_err(error));
            }
        };
        // The remote command unlinks the secrets only once its bootstrap runs.
        // A launch that dies first (auth, missing shell, a killed worker before
        // the bootstrap line) would otherwise strand the broker token and spec
        // until the next deploy of the same id, so keep the purge attached to
        // the deployment's own shutdown lifecycle rather than to this call
        // frame. `rm -rf` on an already-consumed directory is a no-op.
        Ok(DeployedAgent::from_parts(
            d.id.clone(),
            child,
            Some(self.purge_argv(&secrets.dir)),
        ))
    }

    /// `uname -s -m` over ssh (proves reachability + the key/agent authenticate).
    async fn preflight(&self) -> BrokerResult<String> {
        let out = self.ssh_capture("uname -s -m").await?;
        if out.trim().is_empty() {
            return Err(BrokerError::Transport(format!(
                "ssh preflight to {} produced no output (unreachable or auth failed)",
                self.host
            )));
        }
        Ok(out)
    }

    async fn tail_log(&self, log_path: &str, lines: usize) -> BrokerResult<String> {
        self.ssh_capture(&format!(
            "tail -n {lines} {} 2>/dev/null || true",
            sh_quote(log_path)
        ))
        .await
    }
}

/// Compute the SHA-256 of a local file by shelling out (portable across the
/// mac/linux orchestrator host). Returns `None` if neither tool is available.
async fn file_sha256(path: &str) -> Option<String> {
    let out = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "sha256sum {p} 2>/dev/null || shasum -a 256 {p} 2>/dev/null",
            p = sh_quote(path)
        ))
        .output()
        .await
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .next()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// sshd passes a single command string through the account's login shell.
/// Keep the POSIX script in one argument to sh. Fish interprets both escaped
/// quotes and doubled backslashes inside single quotes, so carry each of those
/// characters as an escaped literal *outside* the quoted spans. Leave stdin
/// free for the staged worker spec.
fn ssh_script(script: &str) -> String {
    let mut command = String::from("exec /bin/sh -c '");
    for ch in script.chars() {
        match ch {
            '\'' => command.push_str(r"'\''"),
            '\\' => command.push_str(r"'\\'"),
            _ => command.push(ch),
        }
    }
    command.push('\'');
    command
}

/// Minimal POSIX single-quote escaping for an SSH remote command argument.
pub(crate) fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Address reached by workers through either SSH reverse tunnel.
pub fn broker_tunnel(endpoint: &str) -> Option<(u16, String)> {
    let port = broker_port(endpoint)?;
    Some((
        port,
        format!("{}://127.0.0.1:{port}", broker_scheme(endpoint)),
    ))
}

/// Parse the port out of a `ws://host:port[/path]` broker endpoint, for the
/// reverse tunnel (`ssh -R port:127.0.0.1:port`).
pub(crate) fn broker_port(endpoint: &str) -> Option<u16> {
    let after_host = endpoint.rsplit_once(':')?.1;
    after_host.split(['/', '?']).next()?.parse().ok()
}

/// The scheme (`"ws"` or `"wss"`) of a broker endpoint, for rewriting it to
/// the tunnel mouth on `127.0.0.1` (SSH/russh deploy) WITHOUT silently
/// downgrading a `wss://` broker to `ws://` (#48 — the reverse tunnel forwards
/// raw bytes end-to-end, so the worker on the far side must still open a TLS
/// handshake if the real broker terminates TLS; hardcoding `ws://` here would
/// make the worker attempt a plaintext WS upgrade over what the broker treats
/// as a TLS stream, and the connection fails). Defaults to `"ws"` for anything
/// not literally prefixed `wss://` — i.e. unchanged behavior for every
/// existing plaintext deployment.
pub(crate) fn broker_scheme(endpoint: &str) -> &'static str {
    if endpoint.starts_with("wss://") {
        "wss"
    } else {
        "ws"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn docker_spec_write_failure_removes_spawned_container() {
        use std::os::unix::fs::PermissionsExt;

        let home = tempfile::tempdir().unwrap();
        let docker = home.path().join("fake-docker");
        let marker = home.path().join("container-running");
        let cleaned = home.path().join("cleanup-called");
        std::fs::write(
            &docker,
            format!(
                "#!/bin/sh\nif [ \"$1\" = rm ]; then\n  rm -f {marker}\n  touch {cleaned}\n  exit 0\nfi\ntouch {marker}\nexec 0<&-\nexec sleep 60\n",
                marker = sh_quote(&marker.to_string_lossy()),
                cleaned = sh_quote(&cleaned.to_string_lossy()),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut deployment = dep();
        deployment.spec_json = Some("x".repeat(8 * 1024 * 1024));
        let mut deployer = DockerDeployer::new("fake-image");
        deployer.docker_bin = docker.to_string_lossy().into_owned();

        let result = deployer.deploy(&deployment).await;
        assert!(result.is_err(), "closed stdin must fail spec publication");
        assert!(cleaned.exists(), "spawned Docker worker must run cleanup");
        assert!(
            !marker.exists(),
            "failed deployment must leave no container"
        );
    }

    fn dep() -> AgentDeployment {
        AgentDeployment {
            id: "w1".into(),
            role: Some("researcher".into()),
            broker_endpoint: "ws://broker:9600".into(),
            token: "tok".into(),
            model: None,
            workspace: None,
            echo: true,
            mcp_proxy: None,
            log_path: None,
            spec_json: None,
            tls_ca_cert: None,
        }
    }

    /// Staged secrets for `dep()` — no spec.
    fn secrets() -> RemoteSecrets {
        RemoteSecrets {
            dir: remote_secrets_dir("w1"),
            token_path: format!("{}/token", remote_secrets_dir("w1")),
            spec_path: None,
        }
    }

    /// Staged secrets for `dep()` including a provision spec.
    fn secrets_with_spec() -> RemoteSecrets {
        RemoteSecrets {
            spec_path: Some(format!("{}/spec.json", remote_secrets_dir("w1"))),
            ..secrets()
        }
    }

    #[test]
    fn broker_ca_path_is_one_worker_argument() {
        let mut deployment = dep();
        assert!(!agent_argv(&deployment).iter().any(|a| a == "--tls-ca-cert"));
        deployment.broker_endpoint = "wss://broker:9600".into();
        deployment.tls_ca_cert = Some("/node/broker root.pem".into());
        assert!(agent_argv(&deployment)
            .windows(2)
            .any(|pair| pair == ["--tls-ca-cert", "/node/broker root.pem"]));
    }

    #[test]
    fn agent_argv_includes_flags_but_not_token() {
        let a = agent_argv(&dep());
        assert_eq!(&a[0..2], &["broker-agent", "serve"]);
        assert!(a.contains(&"--broker".to_string()));
        assert!(a.contains(&"ws://broker:9600".to_string()));
        assert!(a.contains(&"--id".to_string()) && a.contains(&"w1".to_string()));
        assert!(a.contains(&"--role".to_string()) && a.contains(&"researcher".to_string()));
        assert!(a.contains(&"--echo".to_string()));
        // token must never appear on argv.
        assert!(!a.iter().any(|x| x.contains("tok")));
    }

    #[test]
    fn docker_argv_wraps_with_run_rm_name_env_and_network() {
        let d = DockerDeployer::new("bamboo:latest").network("host");
        let a = d.argv(&dep(), "bamboo-agent-w1");
        assert_eq!(&a[0..4], &["run", "--rm", "--name", "bamboo-agent-w1"]);
        assert!(a.contains(&"-e".to_string()));
        assert!(a.contains(&"BAMBOO_BROKER_TOKEN=tok".to_string()));
        assert!(a.contains(&"--network".to_string()) && a.contains(&"host".to_string()));
        assert!(a.contains(&"bamboo:latest".to_string()));
        // --entrypoint bamboo precedes the image; the command after the image is
        // the broker-agent invocation directly (no doubled `bamboo`).
        assert!(a
            .windows(2)
            .any(|w| w == ["--entrypoint".to_string(), "bamboo".to_string()]));
        let img = a.iter().position(|x| x == "bamboo:latest").unwrap();
        assert_eq!(a[img + 1], "broker-agent");
    }

    #[test]
    fn ssh_argv_reverse_tunnels_broker_and_quotes_remote() {
        let s = SshDeployer::new("gpu-host");
        let a = s.argv(&dep(), &secrets()); // dep() broker_endpoint = ws://broker:9600
        assert_eq!(a[0], "-tt");
        // Host-key checking: trust-on-first-use (accept new host keys, reject a
        // changed key on a known host) — must always be in the constructed argv.
        assert!(a.windows(2).any(|w| w
            == [
                "-o".to_string(),
                "StrictHostKeyChecking=accept-new".to_string()
            ]));
        // reverse tunnel: remote loopback :9600 -> host-side broker :9600
        assert!(a
            .windows(2)
            .any(|w| w == ["-R".to_string(), "9600:127.0.0.1:9600".to_string()]));
        assert!(a
            .windows(2)
            .any(|w| w == ["-o", "ExitOnForwardFailure=yes"]));
        assert!(a.contains(&"gpu-host".to_string()));
        // the single remote-command argument is always last.
        let remote = a.last().unwrap();
        // The token is read from its staged 0600 file, never interpolated (#1276).
        assert!(
            !remote.contains("BAMBOO_BROKER_TOKEN='"),
            "the token must never be a literal argv value: {remote}"
        );
        assert!(
            remote.starts_with("exec /bin/sh -c 'BAMBOO_BROKER_TOKEN=$(cat ")
                && remote.contains("/tmp/bamboo-deploy-w1/token"),
            "got: {remote}"
        );

        assert!(remote.contains("broker-agent"));
        // the worker connects to the tunnel mouth on the remote loopback,
        // not the host-side endpoint.
        assert!(remote.contains("ws://127.0.0.1:9600"));
        assert!(!remote.contains("ws://broker:9600"));
    }

    #[test]
    fn ssh_argv_skips_reverse_tunnel_for_same_host() {
        // Same-host (localhost) deploy: no -R (it would collide with the broker
        // on the same port); the worker uses the broker endpoint directly.
        let s = SshDeployer::new("localhost");
        let a = s.argv(&dep(), &secrets());
        assert_eq!(a[0], "-tt");
        // Host-key checking still enforced on same-host deploys.
        assert!(a.windows(2).any(|w| w
            == [
                "-o".to_string(),
                "StrictHostKeyChecking=accept-new".to_string()
            ]));
        assert!(a.contains(&"localhost".to_string()));
        assert!(!a
            .iter()
            .any(|x| x == "-R" || x == "ExitOnForwardFailure=yes"));
        let remote = a.last().unwrap();
        assert!(remote.contains("ws://broker:9600"));
    }

    #[test]
    fn sh_quote_escapes_single_quotes() {
        assert_eq!(sh_quote("a'b"), "'a'\\''b'");
    }

    #[test]
    fn ssh_argv_includes_port_and_identity_when_set() {
        let s = SshDeployer::new("user@gpu-host")
            .with_port(Some(2222))
            .with_identity(Some("/keys/id_ed25519".into()));
        let a = s.argv(&dep(), &secrets());
        assert!(a
            .windows(2)
            .any(|w| w == ["-p".to_string(), "2222".to_string()]));
        assert!(a
            .windows(2)
            .any(|w| w == ["-i".to_string(), "/keys/id_ed25519".to_string()]));
    }

    #[test]
    fn with_port_omits_default_22() {
        let s = SshDeployer::new("h").with_port(Some(22));
        assert_eq!(s.port, None, "port 22 is the ssh default; not passed");
        let a = s.argv(&dep(), &secrets());
        assert!(!a.iter().any(|x| x == "-p"));
    }

    #[test]
    fn with_upload_points_remote_binary_at_uploaded_path() {
        let s = SshDeployer::new("user@box").with_upload(Some(UploadSpec {
            local_path: "/local/bamboo".into(),
            remote_path: ".bamboo-deploy/bamboo".into(),
        }));
        assert_eq!(s.bamboo_on_remote, ".bamboo-deploy/bamboo");
        // The launch command runs the uploaded binary, not a PATH `bamboo`.
        let remote = s.argv(&dep(), &secrets()).last().unwrap().clone();
        assert!(remote.contains("'.bamboo-deploy/bamboo'"));
    }

    #[test]
    fn with_identity_ignores_blank() {
        let s = SshDeployer::new("h").with_identity(Some("   ".into()));
        assert_eq!(s.identity_file, None);
    }

    #[cfg(unix)]
    #[test]
    fn ssh_launch_unlinks_both_files_and_preserves_spec_stdin() {
        use std::os::unix::fs::PermissionsExt;

        let home = tempfile::tempdir().unwrap();
        let worker = home.path().join("check worker");
        std::fs::write(
            &worker,
            r#"#!/bin/sh
set -eu
test "$BAMBOO_BROKER_TOKEN" = fixture-token
test ! -e token
test ! -e spec
exec cat
"#,
        )
        .unwrap();
        std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o700)).unwrap();
        let spec = br#"{"prompt":"quotes ' and \\ and $HOME"}"#;
        std::fs::write(home.path().join("token"), "fixture-token").unwrap();
        std::fs::write(home.path().join("spec"), spec).unwrap();
        let secrets = RemoteSecrets {
            dir: ".".into(),
            token_path: "token".into(),
            spec_path: Some("spec".into()),
        };
        let deployer = SshDeployer {
            bamboo_on_remote: "./check worker".into(),
            ..SshDeployer::new("localhost")
        };
        let command = deployer.argv(&dep(), &secrets);
        let output = std::process::Command::new("/bin/sh")
            .current_dir(home.path())
            .arg("-c")
            .arg(command.last().unwrap())
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, spec);
    }

    #[test]
    fn ssh_argv_appends_log_redirect_when_set() {
        let s = SshDeployer::new("user@box");
        let mut d = dep();
        d.log_path = Some(".bamboo-deploy/node-x.log".into());
        let remote = s.argv(&d, &secrets_with_spec()).last().unwrap().clone();
        assert!(
            remote.contains("--spec-stdin <&9"),
            "a staged spec must ride the inherited fd, not a lingering path: {remote}"
        );
        assert!(
            !remote.contains("--spec-file"),
            "staged spec must not be left on the remote filesystem: {remote}"
        );
        let staged = secrets_with_spec().spec_path.unwrap();
        assert!(
            remote.contains(&format!(
                r"exec 9<'\''{staged}'\''; rm -f '\''{staged}'\'';"
            )),
            "the spec must be unlinked before the worker starts: {remote}"
        );
        let remote = s.argv(&d, &secrets()).last().unwrap().clone();
        assert!(
            remote.contains(".bamboo-deploy/node-x.log") && remote.ends_with(" 2>&1'"),
            "got: {remote}"
        );
    }

    /// Graceful stop (#49): a worker that handles SIGTERM gets to exit on its
    /// own terms — shutdown sends TERM first and waits, rather than opening
    /// with SIGKILL. The child traps TERM and touches a marker before exiting;
    /// the marker existing after shutdown proves the graceful path ran.
    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_sends_sigterm_before_hard_kill() {
        let marker = std::env::temp_dir().join(format!(
            "bamboo_deploy_sigterm_{}_{:?}.marker",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ready = marker.with_extension("ready");
        let _ = std::fs::remove_file(&marker);
        let _ = std::fs::remove_file(&ready);

        // The child touches a READY file only after its TERM trap is installed;
        // the test waits for that before shutting down, so the SIGTERM can never
        // race the trap installation (which would take the default kill path
        // and fail the assertion spuriously).
        let child = Command::new("sh")
            .arg("-c")
            .arg(format!(
                "trap 'touch {m}; exit 0' TERM; touch {r}; while :; do sleep 0.05; done",
                m = marker.display(),
                r = ready.display()
            ))
            .kill_on_drop(true)
            .spawn()
            .expect("spawn TERM-trapping child");
        let agent = DeployedAgent::from_parts("graceful", child, None);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !ready.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "child never signalled readiness"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        agent.shutdown_with_timeout(Duration::from_secs(5)).await;

        assert!(
            marker.exists(),
            "child must have received SIGTERM and exited gracefully (marker written by its TERM trap)"
        );
        let _ = std::fs::remove_file(&marker);
        let _ = std::fs::remove_file(&ready);
    }

    /// Graceful stop is BOUNDED (#49): a worker that ignores SIGTERM is still
    /// hard-killed once the grace window elapses — `action=stop` can never hang
    /// on a wedged worker.
    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_hard_kills_after_grace_window_when_sigterm_ignored() {
        let child = Command::new("sh")
            .arg("-c")
            .arg("trap '' TERM; while :; do sleep 0.05; done")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn TERM-ignoring child");
        let pid = child.id().expect("child has a pid");
        let agent = DeployedAgent::from_parts("wedged", child, None);

        // Short grace so the test stays fast; the child ignores TERM, so this
        // must fall through to the SIGKILL path and still return.
        tokio::time::timeout(
            Duration::from_secs(10),
            agent.shutdown_with_timeout(Duration::from_millis(300)),
        )
        .await
        .expect("shutdown must be bounded even when SIGTERM is ignored");

        let alive = std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(!alive, "TERM-ignoring worker must be hard-killed");
    }

    #[tokio::test]
    async fn tail_local_file_returns_last_lines() {
        let path = std::env::temp_dir().join("bamboo-tail-test.log");
        tokio::fs::write(&path, "l1\nl2\nl3\nl4\nl5\n")
            .await
            .unwrap();
        let out = tail_local_file(path.to_str().unwrap(), 2).await.unwrap();
        assert_eq!(out, "l4\nl5");
        let _ = tokio::fs::remove_file(&path).await;
    }

    #[test]
    fn docker_argv_mounts_home_when_set() {
        let d = DockerDeployer::new("img").mount_home("/home/u/.bamboo");
        let a = d.argv(&dep(), "c");
        // Home is mounted read-only at /seed (not the data dir itself).
        assert!(a.contains(&"-v".to_string()));
        assert!(a.iter().any(|x| x == "/home/u/.bamboo:/seed:ro"));
        // Entrypoint is a shell that seeds /data then execs bamboo broker-agent.
        assert!(a
            .windows(2)
            .any(|w| w == ["--entrypoint".to_string(), "/bin/sh".to_string()]));
        let script = a.last().unwrap();
        assert!(script.contains("/seed/config.json") || script.contains("config.json"));
        assert!(script.contains("cp -rf /seed/skills"));
        assert!(script.contains("exec 'bamboo' 'broker-agent' 'serve'"));
        // The broker token must never appear on argv (it rides as -e env).
        assert!(!a
            .iter()
            .any(|x| x.contains("tok") && !x.starts_with("BAMBOO_BROKER_TOKEN=")));
    }

    /// #46 — a `spec_json` deploy must NOT mount the orchestrator's home (no
    /// `/seed` volume, no config/encryption-key copy script): the worker gets
    /// only the parent-resolved spec, piped over stdin.
    #[test]
    fn docker_argv_uses_spec_stdin_and_never_mounts_home() {
        let mut d = dep();
        d.spec_json = Some(r#"{"version":1}"#.to_string());
        let deployer = DockerDeployer::new("img");
        let a = deployer.argv(&d, "c");

        // No home mount at all — no `-v`, no `/seed`.
        assert!(!a.contains(&"-v".to_string()));
        assert!(!a.iter().any(|x| x.contains("/seed")));
        // No shell-wrapped copy script — direct entrypoint on the bamboo binary.
        assert!(a
            .windows(2)
            .any(|w| w == ["--entrypoint".to_string(), "bamboo".to_string()]));
        assert!(!a.iter().any(|x| x == "/bin/sh"));
        assert!(!a.iter().any(|x| x.contains("config.json")));
        assert!(!a.iter().any(|x| x.contains(".bamboo_encryption_key")));
        // stdin stays open for the piped spec, and the worker is told to read it.
        assert!(a.contains(&"-i".to_string()));
        assert!(a.contains(&"--spec-stdin".to_string()));
        // The broker token must never appear on argv (it rides as -e env).
        assert!(!a
            .iter()
            .any(|x| x.contains("tok") && !x.starts_with("BAMBOO_BROKER_TOKEN=")));
    }

    /// `spec_json` is authoritative even when a caller also set `mount_home` —
    /// mirrors the CLI's "spec is authoritative" rule for `--spec-stdin`.
    #[test]
    fn docker_argv_spec_json_takes_precedence_over_mount_home() {
        let mut d = dep();
        d.spec_json = Some(r#"{"version":1}"#.to_string());
        let deployer = DockerDeployer::new("img").mount_home("/home/u/.bamboo");
        let a = deployer.argv(&d, "c");
        assert!(!a.iter().any(|x| x.contains("/seed")));
        assert!(a.contains(&"--spec-stdin".to_string()));
    }

    /// The docker e2e networking path (`host.docker.internal` + host-gateway
    /// alias) must survive spec_json delivery unchanged (#46 must not regress
    /// the existing docker deploy path).
    #[test]
    fn docker_argv_spec_json_still_wires_host_docker_internal() {
        let mut d = dep();
        d.spec_json = Some(r#"{"version":1}"#.to_string());
        let deployer = DockerDeployer::new("img");
        let a = deployer.argv(&d, "c");
        assert!(a.windows(2).any(|w| w
            == [
                "--add-host".to_string(),
                "host.docker.internal:host-gateway".to_string()
            ]));
    }

    /// End-to-end (no real `docker` binary): `deploy()` must actually pipe the
    /// spec JSON to the child's stdin and close it, exactly like
    /// `LocalProcessDeployer`. Stand in `cat` for `docker` so the "container"
    /// just echoes stdin back to a marker file we can assert on.
    #[tokio::test]
    async fn docker_deploy_pipes_spec_json_to_stdin() {
        let marker = std::env::temp_dir().join(format!(
            "bamboo_docker_spec_stdin_{}_{:?}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&marker);
        let cleanup_marker = marker.with_extension("cleanup");
        let _ = std::fs::remove_file(&cleanup_marker);

        // Fake "docker run" copies stdin without touching an image.
        // Fake "docker rm" records cleanup separately from the spec.
        let fake_docker = std::env::temp_dir().join(format!(
            "bamboo_fake_docker_{}_{:?}.sh",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(
            &fake_docker,
            format!(
                "#!/bin/sh\nif [ \"$1\" = rm ]; then\n  printf '%s\\n' \"$@\" >> {}\n  exit 0\nfi\ncat > {}\n",
                sh_quote(&cleanup_marker.to_string_lossy()),
                sh_quote(&marker.to_string_lossy()),
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake_docker, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let mut d = dep();
        d.spec_json = Some(r#"{"version":1,"secret":"do-not-mount-whole-home"}"#.to_string());
        let mut deployer = DockerDeployer::new("img");
        deployer.docker_bin = fake_docker.to_string_lossy().into_owned();

        let mut agent = deployer.deploy(&d).await.expect("fake docker deploy");
        // `cat` publishes the exact spec and exits only after stdin reaches EOF.
        // Wait on the owned child so a delayed poll still observes completion.
        // The fake rm records cleanup separately, preserving the published spec.
        let expected = r#"{"version":1,"secret":"do-not-mount-whole-home"}"#;
        let DeployedInner::Process { child, .. } = &mut agent.inner else {
            panic!("fake docker deployment must own a child process");
        };
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("fake docker did not finish within five seconds")
            .expect("wait for fake docker process");
        assert!(status.success(), "fake docker failed: {status}");
        agent.shutdown_with_timeout(Duration::ZERO).await;
        let written = std::fs::read_to_string(&marker).expect("read completed fake docker spec");
        assert_eq!(written, expected, "fake docker never wrote the piped spec");
        assert_eq!(
            std::fs::read_to_string(&cleanup_marker).expect("read fake docker cleanup receipt"),
            format!("rm\n-f\nbamboo-agent-{}\n", d.id),
            "cleanup must run once without overwriting the spec"
        );

        let _ = std::fs::remove_file(&marker);
        let _ = std::fs::remove_file(&cleanup_marker);
        let _ = std::fs::remove_file(&fake_docker);
    }

    /// A fake `ssh`/`scp` pair that records every argument it is handed, so a
    /// deploy can be inspected without a real remote host (#1276).
    #[cfg(unix)]
    fn fake_transport(dir: &Path, record: &Path) -> (String, String) {
        use std::os::unix::fs::PermissionsExt;

        let log = record.display().to_string();
        let write = |name: &str| {
            let path = dir.join(name);
            std::fs::write(
                &path,
                format!(
                    "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\" >> '{log}'; done\nexit 0\n"
                ),
            )
            .expect("write fake transport");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake transport");
            path.display().to_string()
        };
        (write("fake-ssh"), write("fake-scp"))
    }

    /// #1276: a SystemSshConfig deploy must never hand the broker token to a
    /// local process argv, must stage secrets 0600 in a private remote
    /// directory, and must leave no local secret behind once `deploy` returns.
    #[cfg(unix)]
    #[tokio::test]
    async fn ssh_deploy_keeps_secrets_out_of_argv_and_cleans_up() {
        let dir = tempfile::tempdir().expect("tempdir");
        let record = dir.path().join("argv.log");
        let (ssh_bin, scp_bin) = fake_transport(dir.path(), &record);

        let mut d = dep();
        d.token = "super-secret-token".into();
        d.spec_json = Some(r#"{"secrets":{"provider_credentials":["sk-live"]}}"#.into());

        let deployer = SshDeployer {
            ssh_bin,
            scp_bin,
            ..SshDeployer::new("gpu-host")
        };
        let mut deployed = deployer.deploy(&d).await.expect("fake ssh deploy");
        // The launch is spawned, not awaited: let the fake ssh record its argv
        // before asserting on it.
        let DeployedInner::Process { child, .. } = &mut deployed.inner else {
            panic!("fake ssh deployment must own a child process");
        };
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("fake ssh did not finish within five seconds")
            .expect("wait for fake ssh process");
        deployed.shutdown_with_timeout(Duration::ZERO).await;

        let recorded = std::fs::read_to_string(&record).expect("read recorded argv");
        assert!(
            !recorded.contains("super-secret-token"),
            "broker token reached a local process argv: {recorded}"
        );
        assert!(
            !recorded.contains("sk-live"),
            "provider credential reached a local process argv: {recorded}"
        );
        assert!(
            recorded.contains("/tmp/bamboo-deploy-w1/token"),
            "{recorded}"
        );
        assert!(
            recorded.contains(r"chmod 700 '\''/tmp/bamboo-deploy-w1'\''"),
            "{recorded}"
        );
        assert!(
            recorded.contains(r"rm -f '\''/tmp/bamboo-deploy-w1/token'\''"),
            "the token file must be unlinked by the remote command: {recorded}"
        );
        // The spawned deployment owns the remote purge, so ending it removes the
        // staging directory even when the bootstrap never consumed the secrets.
        assert!(
            recorded.contains(&ssh_script("rm -rf '/tmp/bamboo-deploy-w1'")),
            "the deployment must purge its staged secret directory on shutdown: {recorded}"
        );

        // No locally staged secret survives the deploy.
        for (name, ext) in [("token", "txt"), ("spec", "json")] {
            let leftover = std::env::temp_dir().join(format!("bamboo-{name}-{}.{ext}", d.id));
            assert!(
                !leftover.exists(),
                "local secret {} must be removed",
                leftover.display()
            );
        }
    }

    /// #1276: the locally staged secret is owner-only from creation, a loose
    /// leftover does not keep its mode, and the file removes itself on drop.
    #[cfg(unix)]
    #[test]
    fn staged_secret_is_owner_only_and_removed_on_drop() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("secret.json");
        // A stale copy from a crashed run must not survive with loose perms.
        std::fs::write(&path, "stale").expect("write loose leftover");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("chmod");
        {
            let staged = StagedSecret::write_owner_only(path.clone(), "{}").expect("stage");
            let mode = std::fs::metadata(&staged.path)
                .expect("stat staged secret")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "staged secret must be owner-only");
            assert_eq!(
                std::fs::read_to_string(&staged.path).expect("read staged secret"),
                "{}"
            );
        }
        assert!(!path.exists(), "staged secret must delete itself on drop");
    }

    /// #1276: a write that fails *after* it has already put bytes on disk (full
    /// disk, quota, file-size limit) must not leave a partial secret behind.
    /// The guard exists before the payload write, so the early return removes
    /// the file together with whatever was written.
    #[cfg(unix)]
    #[test]
    fn failed_partial_write_leaves_no_secret_bytes() {
        use std::io::Write;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("partial-secret.txt");

        // ENOSPC (28) after a real partial write: the file holds secret bytes
        // when the write fails, which is exactly the case the guard must cover.
        let staged = StagedSecret::write_owner_only_with(path.clone(), |file| {
            file.write_all(b"half-a-broker-token")?;
            Err(std::io::Error::from_raw_os_error(28))
        });
        let Err(error) = staged else {
            panic!("a failed payload write must not return a staged secret");
        };
        assert!(
            error.to_string().contains("write local secret"),
            "unexpected error: {error}"
        );
        assert!(
            !path.exists(),
            "a partially written secret must be removed: {}",
            path.display()
        );
    }
}
