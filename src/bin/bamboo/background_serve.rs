use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use bamboo_agent::server::ServeReadyNotifier;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::process::Child;
use tokio::time;

use super::ServeArgs;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_BOOTSTRAP_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Listening {
    pid: u32,
    scheme: String,
    addresses: Vec<SocketAddr>,
}

pub(super) async fn launch(home: &Path, args: ServeArgs) -> Result<(), String> {
    let log_dir = home.join("logs");
    let (startup, log_dir, stderr_path, stderr) = tokio::task::spawn_blocking(move || {
        let startup = tempfile::tempdir().map_err(|error| error.to_string())?;
        fs::create_dir_all(&log_dir).map_err(|error| {
            format!("Cannot create log directory {}: {error}", log_dir.display())
        })?;
        let stderr_path = log_dir.join("background-stderr.log");
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let stderr = options.open(&stderr_path).map_err(|error| {
            format!("Cannot open startup log {}: {error}", stderr_path.display())
        })?;
        Ok::<_, String>((startup, log_dir, stderr_path, stderr))
    })
    .await
    .map_err(|error| error.to_string())??;
    let ready_file = startup.path().join("listening.json");

    let mut command = Command::new(std::env::current_exe().map_err(|error| error.to_string())?);
    command
        .args(["serve", "--data-dir"])
        .arg(home)
        .arg("--background-ready-file")
        .arg(&ready_file)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(stderr);
    if let Some(bind) = args.bind {
        command.arg("--bind").arg(bind);
    }
    if let Some(port) = args.port {
        command.arg("--port").arg(port.to_string());
    }
    if let Some(workers) = args.workers {
        command.arg("--workers").arg(workers.to_string());
    }
    if let Some(directory) = args.static_dir {
        command.arg("--static-dir").arg(directory);
    }
    if args.require_password {
        command.arg("--require-password");
    }
    if let Some(path) = args.password_file {
        command.arg("--password-file").arg(path);
    }
    detach(&mut command);

    // The explicit password only travels on the child's private input pipe.
    // Its command line and process environment never carry that value.
    let bootstrap = serde_json::to_vec(&args.password).map_err(|error| error.to_string())?;
    if bootstrap.len() as u64 > MAX_BOOTSTRAP_BYTES {
        return Err("Background startup parameters exceed the size limit.".into());
    }
    let cancelled = listen_for_cancellation()
        .map_err(|error| format!("Cannot watch for a startup interruption: {error}"))?;
    let mut child = tokio::process::Command::from(command)
        .spawn()
        .map_err(|error| format!("Cannot launch Bamboo: {error}"))?;
    let started = tokio::select! {
        biased;
        () = cancelled => Err("Startup cancelled".to_string()),
        result = time::timeout(STARTUP_TIMEOUT, async {
            let mut input = child.stdin.take().expect("piped child stdin");
            input.write_all(&bootstrap).await?;
            drop(input);
            wait_until_listening(&mut child, &ready_file).await
        }) => result
            .map_err(|_| format!(
                "Startup timed out after {} seconds",
                STARTUP_TIMEOUT.as_secs()
            ))
            .and_then(|result| result.map_err(|error| error.to_string())),
    };
    let ready = match started {
        Ok(ready) => ready,
        Err(error) => {
            // Only the child owned by this launcher is eligible for cleanup.
            let _ = child.kill().await;
            return Err(format!("{error}. See {}", stderr_path.display()));
        }
    };
    println!("Bamboo is running in the background (PID {}).", ready.pid);
    for address in ready.addresses {
        println!("Listening on {}://{}", ready.scheme, address);
    }
    println!("Server logs: {}", log_dir.display());
    println!("Process stderr: {}", stderr_path.display());
    Ok(())
}

async fn wait_until_listening(child: &mut Child, path: &Path) -> io::Result<Listening> {
    loop {
        if let Some(status) = child.try_wait()? {
            return Err(io::Error::other(format!("Bamboo exited with {status}")));
        }
        match tokio::fs::read(path).await {
            Ok(contents) => {
                let ready: Listening = serde_json::from_slice(&contents)?;
                if child.id() == Some(ready.pid) && !ready.addresses.is_empty() {
                    return Ok(ready);
                }
                return Err(io::Error::other("Invalid Bamboo startup receipt"));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

pub(super) fn read_password() -> io::Result<Option<String>> {
    let mut bootstrap = Vec::new();
    io::stdin()
        .take(MAX_BOOTSTRAP_BYTES + 1)
        .read_to_end(&mut bootstrap)?;
    if bootstrap.len() as u64 > MAX_BOOTSTRAP_BYTES {
        return Err(io::Error::other(
            "Background startup parameters exceed the size limit",
        ));
    }
    Ok(serde_json::from_slice(&bootstrap)?)
}

pub(super) fn notify_listening(path: PathBuf) -> ServeReadyNotifier {
    Box::new(move |scheme, addresses| {
        let directory = path
            .parent()
            .ok_or_else(|| io::Error::other("Missing startup receipt directory"))?;
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        serde_json::to_writer(
            &mut file,
            &Listening {
                pid: std::process::id(),
                scheme: scheme.into(),
                addresses: addresses.to_vec(),
            },
        )?;
        file.persist_noclobber(path)?;
        Ok(())
    })
}

// Install the handlers before spawning so a signal cannot leave a just-started
// child running unreported while the launcher is still waiting for readiness.
#[cfg(unix)]
fn listen_for_cancellation() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

#[cfg(windows)]
fn listen_for_cancellation() -> io::Result<impl Future<Output = ()>> {
    let mut interrupt = tokio::signal::windows::ctrl_c()?;
    Ok(async move {
        interrupt.recv().await;
    })
}

#[cfg(unix)]
fn detach(command: &mut Command) {
    use std::os::unix::process::CommandExt;

    // SAFETY: setsid is async-signal-safe. Report errno through the standard
    // pre_exec error channel if the child cannot create its own session.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(windows)]
fn detach(command: &mut Command) {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::System::Threading::{CREATE_NEW_PROCESS_GROUP, DETACHED_PROCESS};

    command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
}
