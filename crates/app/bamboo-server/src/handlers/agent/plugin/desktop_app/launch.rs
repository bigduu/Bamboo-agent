//! Confirm only that LaunchServices left the requested app process alive.
//! Do not connect to MCP, exercise desktop APIs, or start a bundle by name.
use super::Product;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::time::{sleep, timeout, Instant};

const UNCERTAIN: &str = "launch_unconfirmed";
const FAILED: &str = "launch_failed";
const STABLE: Duration = Duration::from_millis(1500);
const QUIET: Duration = Duration::from_millis(750);
type Result<T> = std::result::Result<T, &'static str>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Process {
    pid: i32,
    birth: (u64, u64),
}

fn process(pid: i32) -> Result<Option<Process>> {
    // SAFETY: libc's typed BSD info buffer is writable for exactly this size.
    // Include zombies to avoid counting an exited but unreaped process.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as i32;
    let count = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            1,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if count <= 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
        return Ok(None);
    }
    if count != size || info.pbi_pid != pid as u32 || info.pbi_start_tvsec == 0 {
        return Err(UNCERTAIN);
    }
    if info.pbi_status == libc::SZOMB {
        return Ok(None);
    }
    if !matches!(info.pbi_status, libc::SRUN | libc::SSLEEP) {
        return Err(UNCERTAIN);
    }
    Ok(Some(Process {
        pid,
        birth: (info.pbi_start_tvsec, info.pbi_start_tvusec),
    }))
}

// A second copy may have been renamed, moved into a backup or translocated.
// Neither its process nor a helper under Contents/Helpers confirms this launch.
fn matches_app(path: &Path, expected: &Path) -> Result<bool> {
    if path.file_name() != expected.file_name() {
        return Ok(false);
    }
    if path == expected {
        return Ok(true);
    }
    let suffix = expected
        .ancestors()
        .nth(3)
        .and_then(|app| expected.strip_prefix(app).ok())
        .ok_or(UNCERTAIN)?;
    if path.ends_with(suffix)
        && path.ancestors().nth(3).and_then(Path::extension) == Some(OsStr::new("app"))
    {
        return Err(UNCERTAIN);
    }
    Ok(false)
}

fn snapshot(expected: &Path) -> Result<Option<Process>> {
    const PROC_UID_ONLY: u32 = 4;
    let mut pids = vec![0_i32; 4096];
    let size = std::mem::size_of_val(&pids[..]) as i32;
    // SAFETY: proc_listpids returns bytes and receives a buffer of that size.
    let used = unsafe {
        libc::proc_listpids(
            PROC_UID_ONLY,
            libc::geteuid(),
            pids.as_mut_ptr().cast(),
            size,
        )
    };
    if used <= 0 || used >= size || used % 4 != 0 {
        return Err(UNCERTAIN);
    }
    let mut found = None;
    let mut buf = [0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    for &pid in &pids[..used as usize / 4] {
        // SAFETY: the kernel receives the exact writable buffer size.
        let len = unsafe { libc::proc_pidpath(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
        if len <= 0 {
            // Protected unrelated processes may withhold their path. A short
            // kernel name may exclude them, but cannot confirm a match.
            // SAFETY: same writable byte buffer as the path lookup.
            let n = unsafe { libc::proc_name(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
            if n > 0 {
                let bytes = buf.get(..n as usize).ok_or(UNCERTAIN)?;
                let name = OsStr::from_bytes(bytes.strip_suffix(&[0]).unwrap_or(bytes));
                if Some(name) != expected.file_name() {
                    continue;
                }
            }
            if process(pid)?.is_some() {
                return Err(UNCERTAIN);
            }
            continue;
        }
        let raw = buf.get(..len as usize).ok_or(UNCERTAIN)?;
        let path = Path::new(OsStr::from_bytes(raw.strip_suffix(&[0]).unwrap_or(raw)));
        if matches_app(path, expected)? {
            if found.is_some() {
                return Err(UNCERTAIN);
            }
            found = Some(process(pid)?.ok_or(UNCERTAIN)?);
        }
    }
    Ok(found)
}

#[derive(Clone, Copy, PartialEq)]
enum Open {
    Accepted,
    Rejected,
}

struct Observation {
    initial: Option<Process>,
    open: Open,
    seen: Option<(Process, Duration)>,
    gone: Option<Duration>,
}

impl Observation {
    fn new(initial: Option<Process>, open: Open) -> Self {
        Self {
            initial,
            open,
            seen: None,
            gone: None,
        }
    }

    // Ready means only that the process survived a short observation window.
    // Missing evidence after a successful open is never authority to replace.
    fn sample(&mut self, current: Option<Process>, elapsed: Duration) -> Result<bool> {
        if self.initial.is_some() && self.initial != current {
            return Err(UNCERTAIN);
        }
        if let Some(live) = current {
            if self.open == Open::Rejected || self.gone.is_some() {
                return Err(UNCERTAIN);
            }
            let (first, at) = *self.seen.get_or_insert((live, elapsed));
            if live != first {
                return Err(UNCERTAIN);
            }
            return Ok(elapsed.saturating_sub(at) >= STABLE);
        }
        if self.seen.is_some() || self.open == Open::Rejected {
            let since = *self.gone.get_or_insert(elapsed);
            if elapsed.saturating_sub(since) >= QUIET {
                return Err(FAILED);
            }
        }
        Ok(false)
    }
}

fn identity(path: &Path) -> Result<(u64, u64)> {
    let meta = path.symlink_metadata().map_err(|_| UNCERTAIN)?;
    if !meta.is_file() || path.canonicalize().as_deref().ok() != Some(path) {
        return Err(UNCERTAIN);
    }
    Ok((meta.dev(), meta.ino()))
}

fn main_executable(product: Product, bundle: &Path) -> Result<std::path::PathBuf> {
    if !bundle.is_absolute() || bundle.file_name() != Some(OsStr::new(product.bundle())) {
        return Err(UNCERTAIN);
    }
    Ok(bundle.join(match product {
        Product::Nova => "Contents/MacOS/nova",
        Product::Jiandu => "Contents/MacOS/Jiandu",
    }))
}

pub(super) fn before_swap(product: Product, bundle: &Path) -> Result<()> {
    if snapshot(&main_executable(product, bundle)?)?.is_some() {
        return Err("app_running");
    }
    Ok(())
}

pub(super) async fn probe(product: Product, bundle: &Path) -> Result<()> {
    let executable = main_executable(product, bundle)?;
    let original = identity(&executable)?;
    let initial = snapshot(&executable)?;
    let mut command = tokio::process::Command::new("/usr/bin/open");
    if product == Product::Nova {
        command.arg("-g");
    }
    command
        .arg(bundle)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let status = timeout(Duration::from_secs(6), command.status())
        .await
        .map_err(|_| UNCERTAIN)?
        .map_err(|_| UNCERTAIN)?;
    let open = match status.code() {
        Some(0) => Open::Accepted,
        Some(1) => Open::Rejected,
        _ => return Err(UNCERTAIN),
    };
    let mut observation = Observation::new(initial, open);
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(6) {
        let current = snapshot(&executable)?;
        if identity(&executable)? != original {
            return Err(UNCERTAIN);
        }
        if let (None, Some((prior, _))) = (current, observation.seen) {
            if process(prior.pid)?.is_some() {
                return Err(UNCERTAIN);
            }
        }
        if observation.sample(current, started.elapsed())? {
            return Ok(());
        }
        sleep(Duration::from_millis(150)).await;
    }
    Err(UNCERTAIN)
}

#[cfg(test)]
mod tests {
    use super::*;
    const APP: Process = Process {
        pid: 42,
        birth: (10, 9),
    };

    #[test]
    fn reads_live_kernel_identity_without_opening_an_application() {
        let pid = std::process::id() as i32;
        let current = process(pid).unwrap().unwrap();
        assert_eq!(current.pid, pid);
        assert_eq!(process(pid).unwrap(), Some(current));
    }

    #[test]
    fn excludes_helpers_and_rejects_other_bundle_locations() {
        let expected = Path::new("/Users/test/Applications/Jiandu.app/Contents/MacOS/Jiandu");
        assert_eq!(matches_app(expected, expected), Ok(true));
        for path in [
            "/tmp/Jiandu.app/Contents/Helpers/jiandu",
            "/usr/bin/Jiandu",
            "/tmp/Contents/MacOS/Jiandu",
        ] {
            assert_eq!(matches_app(Path::new(path), expected), Ok(false));
        }
        let backup = Path::new("/tmp/.backup/Jiandu Old.app/Contents/MacOS/Jiandu");
        assert_eq!(matches_app(backup, expected), Err(UNCERTAIN));
    }

    #[test]
    fn requires_continuous_identity_and_never_repairs_an_ambiguous_launch() {
        let mut probe = Observation::new(None, Open::Accepted);
        assert_eq!(probe.sample(None, STABLE), Ok(false));
        assert_eq!(probe.sample(Some(APP), STABLE), Ok(false));
        assert_eq!(probe.sample(Some(APP), STABLE * 2), Ok(true));
        let reused = Process {
            birth: (11, 0),
            ..APP
        };
        assert_eq!(probe.sample(Some(reused), STABLE * 3), Err(UNCERTAIN));
        let mut existing = Observation::new(Some(APP), Open::Accepted);
        assert_eq!(existing.sample(None, STABLE), Err(UNCERTAIN));
        let mut rejection = Observation::new(None, Open::Rejected);
        assert_eq!(rejection.sample(Some(APP), STABLE), Err(UNCERTAIN));
    }

    #[test]
    fn only_clear_rejection_or_observed_exit_allows_repair() {
        for open in [Open::Accepted, Open::Rejected] {
            let mut probe = Observation::new(None, open);
            if open == Open::Accepted {
                assert_eq!(probe.sample(Some(APP), Duration::ZERO), Ok(false));
            }
            assert_eq!(probe.sample(None, QUIET), Ok(false));
            assert_eq!(probe.sample(None, QUIET * 2), Err(FAILED));
        }
    }
}
