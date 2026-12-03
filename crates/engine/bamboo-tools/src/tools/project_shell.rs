//! Host-selected confinement for the framework exec tool. Policy compilation and
//! a fixed preflight run before model-provided command text reaches a process.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use bamboo_agent_core::ToolError;
use serde::Deserialize;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

const CODEX_COMMIT: &str = "a956835d020762cb2b570053af06f643a11c0ecc";
pub(super) const SHELL_PATH: &str = "/usr/bin:/bin";
const START_TIMEOUT: Duration = Duration::from_secs(5);

tokio::task_local! {
    static EXECUTING_SHELL_WORKSPACE: ShellWorkspace;
}

/// The workspace on the Host's executing Session, captured before dispatch.
/// Its path still has to match the operator's separate project grant.
pub struct ShellWorkspace {
    session_id: String,
    root: Option<String>,
}

impl ShellWorkspace {
    pub fn capture(session: &bamboo_agent_core::Session) -> Option<Self> {
        if std::env::var_os("BAMBOO_SHELL_SANDBOX").as_deref()
            != Some(std::ffi::OsStr::new("project"))
        {
            return None;
        }
        let root = match session.kind {
            bamboo_domain::SessionKind::Root => session
                .workspace_path_meta()
                .or_else(|| session.workspace.clone()),
            bamboo_domain::SessionKind::Child => session
                .workspace
                .clone()
                .or_else(|| session.workspace_path_meta()),
        };
        Some(Self {
            session_id: session.id.clone(),
            root,
        })
    }

    /// Read the native shell's bound default directory without resolving a
    /// process cwd fallback. The round's captured binding takes precedence.
    pub fn bound_default_directory(session_id: &str) -> Option<PathBuf> {
        EXECUTING_SHELL_WORKSPACE
            .try_with(|binding| binding.root_for(Some(session_id)).map(PathBuf::from))
            .unwrap_or_else(|_| bamboo_agent_core::workspace_state::peek_workspace(session_id))
    }

    pub(crate) fn for_dispatch(
        session_id: Option<&str>,
        registered: impl FnOnce() -> Option<String>,
    ) -> Option<Self> {
        if std::env::var_os("BAMBOO_SHELL_SANDBOX").as_deref()
            != Some(std::ffi::OsStr::new("project"))
        {
            return None;
        }
        let session_id = session_id?;
        // An executing snapshot, including an unbound or different Session,
        // masks any older SDK permission-registry entry.
        let root = EXECUTING_SHELL_WORKSPACE
            .try_with(|binding| binding.root_for(Some(session_id)))
            .unwrap_or_else(|_| registered());
        Some(Self {
            session_id: session_id.to_owned(),
            root,
        })
    }

    fn root_for(&self, session_id: Option<&str>) -> Option<String> {
        self.root
            .as_ref()
            .filter(|_| Some(self.session_id.as_str()) == session_id)
            .cloned()
    }

    pub async fn scope<F: std::future::Future>(binding: Option<Self>, dispatch: F) -> F::Output {
        match binding {
            Some(binding) => EXECUTING_SHELL_WORKSPACE.scope(binding, dispatch).await,
            None => dispatch.await,
        }
    }
}

pub(crate) struct ProjectShell {
    pub(super) root: PathBuf,
    helper: PathBuf,
}

impl ProjectShell {
    pub(crate) fn from_host(session_id: Option<&str>) -> Result<Option<Self>, ToolError> {
        match std::env::var_os("BAMBOO_SHELL_SANDBOX").as_deref() {
            None => return Ok(None),
            Some(value) if value == "off" => return Ok(None),
            Some(value)
                if value == "project" && cfg!(any(target_os = "macos", target_os = "linux")) => {}
            Some(value) if value == "project" => {
                return Err(ToolError::Execution(
                    "Project shell sandbox requires macOS or Linux".into(),
                ));
            }
            Some(_) => {
                return Err(ToolError::Execution(
                    "Invalid BAMBOO_SHELL_SANDBOX setting".into(),
                ))
            }
        }
        let bound = EXECUTING_SHELL_WORKSPACE
            .try_with(|binding| binding.root_for(session_id))
            .ok()
            .flatten();
        let root = bound.map(PathBuf::from).ok_or_else(|| {
            ToolError::Execution("Project shell requires a Host-bound session workspace".into())
        })?;
        let canonical = root.canonicalize().map_err(|e| {
            ToolError::Execution(format!("Invalid Host-bound shell workspace: {e}"))
        })?;
        // Accept the two standard macOS system aliases, never a project-supplied
        // symlink or a relative path that could change the Host grant.
        let system_alias = cfg!(target_os = "macos")
            && ["/tmp", "/var"].iter().any(|alias| {
                root.strip_prefix(alias).is_ok_and(|tail| {
                    Path::new("/private")
                        .join(alias.trim_start_matches('/'))
                        .join(tail)
                        == canonical
                })
            });
        if !canonical.is_dir()
            || canonical.parent().is_none()
            || (canonical != root && !system_alias)
        {
            return Err(ToolError::Execution(
                "Project shell requires a canonical, non-root project directory".into(),
            ));
        }
        // The Workspace tool can persist a new session directory between turns.
        // Only an operator can change this separate, exact grant for this Host.
        let grant = std::env::var_os("BAMBOO_SHELL_PROJECT_ROOT").map(PathBuf::from);
        if grant.as_deref() != Some(canonical.as_path()) {
            return Err(ToolError::Execution(
                "Session workspace is outside the canonical BAMBOO_SHELL_PROJECT_ROOT grant".into(),
            ));
        }
        let helper = match std::env::var_os("BAMBOO_SHELL_POLICY_HELPER") {
            Some(path) => PathBuf::from(path),
            None => std::env::current_exe()
                .map_err(|e| {
                    ToolError::Execution(format!("Cannot locate shell policy helper: {e}"))
                })?
                .with_file_name("bamboo-shell-policy"),
        };
        if !helper.is_absolute() || helper.starts_with(&root) {
            return Err(ToolError::Execution(
                "Shell policy helper must be an absolute Host path outside the project".into(),
            ));
        }
        let helper = helper
            .canonicalize()
            .map_err(|e| ToolError::Execution(format!("Shell policy helper unavailable: {e}")))?;
        if helper.starts_with(&canonical) || !helper.is_file() {
            return Err(ToolError::Execution(
                "Shell policy helper must be a Host file outside the project".into(),
            ));
        }
        Ok(Some(Self {
            root: canonical,
            helper,
        }))
    }

    pub(super) async fn prepare(
        &self,
        cwd: &Path,
        text: &str,
    ) -> Result<(Command, TempDir), String> {
        let platform_tmp = if cfg!(target_os = "macos") {
            "/private/tmp"
        } else {
            "/var/tmp"
        };
        let temp_base = [std::env::temp_dir(), PathBuf::from(platform_tmp)]
            .into_iter()
            .filter_map(|p| p.canonicalize().ok())
            .find(|p| p.is_dir() && !p.starts_with(&self.root))
            .ok_or("Cannot allocate a task directory outside the shell project")?;
        let mut builder = tempfile::Builder::new();
        builder.prefix("bamboo-project-shell-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let task = builder
            .tempdir_in(temp_base)
            .map_err(|e| format!("Cannot allocate private shell directory: {e}"))?;
        let scratch = task.path().join("work");
        // Bubblewrap can create sandbox-local ancestors for the scratch mount.
        // Put the denied canary inside its own unmapped sibling directory.
        let private = task.path().join("private");
        let readable = scratch.join("sandbox-check");
        let denied = private.join("sandbox-check");
        std::fs::create_dir(&scratch)
            .and_then(|_| std::fs::create_dir(&private))
            .and_then(|_| std::fs::write(&readable, b"check"))
            .and_then(|_| std::fs::write(&denied, b"check"))
            .map_err(|e| format!("Cannot prepare shell sandbox preflight: {e}"))?;

        let policy = self.compile_policy(&scratch).await?;
        let mut probe = policy.command(self, cwd, &scratch);
        probe
            .arg("-c")
            .arg(r#"/bin/cat "$1" >/dev/null && printf ok > "$1" && ! /bin/cat "$2" >/dev/null 2>&1 && ! (printf x > "$2") 2>/dev/null"#)
            .arg("bamboo-sandbox-check")
            .arg(&readable)
            .arg(&denied)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let status = tokio::time::timeout(START_TIMEOUT, probe.status())
            .await
            .map_err(|_| "Shell sandbox preflight timed out".to_string())?
            .map_err(|e| format!("Cannot start project shell sandbox: {e}"))?;
        if !status.success() {
            return Err("Project shell sandbox failed its isolation preflight".into());
        }
        std::fs::remove_file(readable)
            .map_err(|e| format!("Cannot finalize private shell directory: {e}"))?;
        let mut command = policy.command(self, cwd, &scratch);
        command.arg("-c").arg(text);
        Ok((command, task))
    }
    async fn compile_policy(&self, scratch: &Path) -> Result<Policy, String> {
        const MAX_BYTES: u64 = 512 * 1024;
        let mut compiler = Command::new(&self.helper);
        #[cfg(target_os = "linux")]
        compiler.arg("compile");
        let mut child = compiler
            .arg(&self.root)
            .arg(scratch)
            .current_dir("/")
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("Shell policy compiler failed: {e}"))?;
        let mut pipe = child
            .stdout
            .take()
            .expect("piped compiler output")
            .take(MAX_BYTES + 1);
        let mut bytes = Vec::new();
        tokio::time::timeout(START_TIMEOUT, async {
            pipe.read_to_end(&mut bytes).await?;
            if bytes.len() as u64 > MAX_BYTES || !child.wait().await?.success() {
                return Err(std::io::Error::other("unusable policy output"));
            }
            Ok(())
        })
        .await
        .map_err(|_| "Shell policy compiler timed out".to_string())?
        .map_err(|e| format!("Shell policy compiler failed: {e}"))?;
        let policy: Policy = serde_json::from_slice(&bytes)
            .map_err(|e| format!("Invalid shell policy compiler response: {e}"))?;
        if policy.codex_commit != CODEX_COMMIT || !policy.valid_launch() {
            return Err("Incompatible shell policy compiler response".into());
        }
        Ok(policy)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    codex_commit: String,
    #[cfg(target_os = "linux")]
    permission_profile: String,
    #[cfg(not(target_os = "linux"))]
    profile: String,
    #[cfg(not(target_os = "linux"))]
    definitions: Vec<String>,
}

impl Policy {
    #[cfg(not(target_os = "linux"))]
    fn valid_launch(&self) -> bool {
        !self.profile.is_empty() && self.definitions.iter().all(|d| d.starts_with("-D"))
    }

    #[cfg(target_os = "linux")]
    fn valid_launch(&self) -> bool {
        !self.permission_profile.is_empty()
    }

    #[cfg(not(target_os = "linux"))]
    fn launcher(&self, _project: &ProjectShell, _cwd: &Path) -> Command {
        let mut cmd = Command::new("/usr/bin/sandbox-exec");
        cmd.arg("-p").arg(&self.profile).args(&self.definitions);
        cmd
    }

    #[cfg(target_os = "linux")]
    fn launcher(&self, project: &ProjectShell, cwd: &Path) -> Command {
        let mut cmd = Command::new(&project.helper);
        cmd.arg("--sandbox-policy-cwd")
            .arg(&project.root)
            .arg("--command-cwd")
            .arg(cwd)
            .arg("--permission-profile")
            .arg(&self.permission_profile);
        cmd
    }

    fn command(&self, project: &ProjectShell, cwd: &Path, scratch: &Path) -> Command {
        let mut cmd = self.launcher(project, cwd);
        cmd.args(["--", "/bin/sh"])
            .current_dir(cwd)
            .env_clear()
            .env("HOME", scratch)
            .env("TMPDIR", scratch)
            .env("PATH", SHELL_PATH)
            .env("LANG", "C")
            .kill_on_drop(true);
        cmd
    }
}
