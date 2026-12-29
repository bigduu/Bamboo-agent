//! Only the local owner supplies a workspace and selects a permission mode.
//! The remote endpoint cannot choose a provider, command, checkout or TLS host.
use super::{error, host::POOL, offer::WINDOW, transport, valid_cluster, Grant, Hello, Task};
use crate::{app_state::AppState, AppError};
use bamboo_domain::PermissionMode;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{net::Ipv4Addr, path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::watch,
    time::timeout,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Join {
    link: String,
    fingerprint: Option<String>,
    label: String,
    workspace: PathBuf,
    mode: PermissionMode,
    #[serde(default)]
    allow_bypass: bool,
}

pub(super) struct Worker {
    progress: watch::Receiver<Value>,
    _job: Task,
}

impl Worker {
    pub fn status(&self) -> Value {
        self.progress.borrow().clone()
    }

    pub async fn start(app: &AppState, join: Join) -> Result<Self, AppError> {
        let hello = Hello {
            label: join.label.trim().to_owned(),
            mode: join.mode,
        };
        if !hello.valid() || (hello.mode == PermissionMode::BypassPermissions && !join.allow_bypass)
        {
            return Err(error("Confirm the worker label and permission mode"));
        }
        let address =
            transport::target(&join.link).map_err(|_| error("Invalid private invitation"))?;
        if !join.workspace.is_absolute() || !join.workspace.is_dir() {
            return Err(error("Provide a dedicated local workspace directory"));
        }
        let workspace = join
            .workspace
            .canonicalize()
            .map_err(|_| error("Invalid worker directory"))?;
        if workspace.parent().is_none() || workspace.starts_with(&app.app_data_dir) {
            return Err(error("Choose a dedicated directory outside Bamboo data"));
        }
        let local_path = workspace
            .to_str()
            .ok_or_else(|| error("Unsupported worker path"))?;
        timeout(
            Duration::from_secs(12),
            bamboo_subagent::environment::validate_checkout(local_path),
        )
        .await
        .map_err(|_| error("Worker checkout inspection timed out"))?
        .map_err(|_| error("Select a clean Git checkout matching the Host"))?;
        let model = app
            .config
            .read()
            .await
            .defaults
            .as_ref()
            .map(|d| d.sub_agent.as_ref().unwrap_or(&d.chat))
            .filter(|r| !r.provider.trim().is_empty() && !r.model.trim().is_empty())
            .map(|r| format!("{}:{}", r.provider, r.model))
            .ok_or_else(|| error("Configure the local worker model first"))?;
        let local = Local {
            workspace,
            address,
            model,
            data_dir: app.app_data_dir.clone(),
            hello,
        };
        let mode = local.hello.mode;
        let (tx, progress) =
            watch::channel(json!({"phase":"joining","mode":mode,"model":local.model}));
        let job = Task(tokio::spawn(async move {
            let reason = local
                .run(&join.link, join.fingerprint.as_deref(), &tx)
                .await
                .unwrap_err();
            tx.send_replace(
                json!({"phase":"error","error":reason,"mode":mode,"model":local.model}),
            );
        }));
        Ok(Self {
            progress,
            _job: job,
        })
    }
}

struct Local {
    workspace: PathBuf,
    data_dir: PathBuf,
    address: Ipv4Addr,
    model: String,
    hello: Hello,
}

pub(super) fn accepts(grant: &Grant, mode: PermissionMode) -> bool {
    grant.mode == mode
        && valid_cluster(&grant.cluster)
        && grant.port >= 1024
        && grant.mailbox.starts_with("paired-")
        && grant.mailbox.len() <= 64
        && grant
            .mailbox
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && grant.token.len() == 64
        && grant.token.bytes().all(|b| b.is_ascii_hexdigit())
        && grant.certificate.starts_with("-----BEGIN CERTIFICATE-----")
        && grant
            .certificate
            .trim_end()
            .ends_with("-----END CERTIFICATE-----")
        && grant.certificate.matches("-----BEGIN").count() == 1
}

const FAILED: &str = "worker_failed";
impl Local {
    async fn run(
        &self,
        link: &str,
        pin: Option<&str>,
        tx: &watch::Sender<Value>,
    ) -> Result<std::convert::Infallible, &'static str> {
        let mut channel = transport::connect(link, pin)
            .await
            .map_err(|_| "connection_failed")?;
        channel
            .send(&self.hello)
            .await
            .map_err(|_| "connection_failed")?;
        tx.send_replace(json!({"phase":"confirm","mode":self.hello.mode,"model":self.model,"code":channel.code()}));
        let grant = timeout(WINDOW, channel.receive::<Grant>())
            .await
            .map_err(|_| "expired")?
            .map_err(|_| "not_approved")?;
        if !accepts(&grant, self.hello.mode) {
            return Err("invalid_invite");
        }
        channel.send(&true).await.map_err(|_| "connection_failed")?;
        drop(channel);
        tx.send_replace(json!({"phase":"connecting","mode":self.hello.mode,"model":self.model,"cluster":grant.cluster}));
        let directory = tempfile::tempdir().map_err(|_| FAILED)?;
        let cert = directory.path().join("broker.pem");
        tokio::fs::write(&cert, grant.certificate)
            .await
            .map_err(|_| FAILED)?;
        let mut command = Command::new(std::env::current_exe().map_err(|_| FAILED)?);
        command.env_clear();
        for key in [
            "PATH",
            "HOME",
            "USER",
            "LANG",
            "LC_ALL",
            "TMPDIR",
            "SYSTEMROOT",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
            "NO_PROXY",
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
        ] {
            if let Some(val) = std::env::var_os(key) {
                command.env(key, val);
            }
        }
        let mut child = command
            .args([
                "broker-agent",
                "serve",
                "--broker",
                &format!("wss://{}:{}", self.address, grant.port),
                "--role",
                POOL,
                "--id",
                &grant.mailbox,
                "--model",
                &self.model,
                "--scoped-worker",
                "--paired-mode",
                self.hello.mode.as_str(),
            ])
            .arg("--workspace")
            .arg(&self.workspace)
            .arg("--tls-ca-cert")
            .arg(&cert)
            .current_dir(&self.workspace)
            .env("BAMBOO_PAIRED_ROOT", directory.path())
            .env("BAMBOO_JIANDU_DATA_DIR", directory.path().join("jiandu"))
            .env("BAMBOO_PLUGIN_OFFLINE", "1")
            .env("BAMBOO_DATA_DIR", &self.data_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| FAILED)?;
        // This pipe stays open as a lifetime fence. Discarding the job also
        // terminates the isolated executor, including when the server exits.
        let mut input = child.stdin.take().ok_or(FAILED)?;
        input
            .write_all(format!("{}\n", grant.token).as_bytes())
            .await
            .map_err(|_| FAILED)?;
        let mut lines = BufReader::new(child.stdout.take().ok_or(FAILED)?).lines();
        timeout(Duration::from_secs(45), async {
            while let Some(line) = lines.next_line().await.map_err(|_| FAILED)? {
                if line == "BAMBOO_PAIRED_SUBSCRIBED" {
                    return Ok(());
                }
            }
            Err(FAILED)
        })
        .await
        .map_err(|_| FAILED)??;
        tx.send_replace(json!({"phase":"connected","mode":self.hello.mode,"model":self.model,"cluster":grant.cluster}));
        while let Ok(Some(_)) = lines.next_line().await {}
        Err("disconnected")
    }
}
