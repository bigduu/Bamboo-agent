//! Exchange two verified bundles on the same filesystem. Never remove the
//! installed bundle to make the initial installer believe the app is missing.
use super::AppReport;
use std::ffi::{CStr, CString, OsStr};
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

const APP: &str = "Nova.app";
const UNMANAGED: &str = "app_not_managed";
const CHANGED: &str = "app_changed";
const FAILED: &str = "update_failed";
type Result<T> = std::result::Result<T, &'static str>;

fn uid() -> u32 {
    // SAFETY: geteuid has no preconditions.
    unsafe { libc::geteuid() }
}

// Match Nova's account lookup. HOME is not an installation authority.
fn home() -> Result<PathBuf> {
    let mut record = std::mem::MaybeUninit::<libc::passwd>::uninit();
    let mut buffer = vec![0u8; 65536];
    let mut result = std::ptr::null_mut();
    // SAFETY: all output pointers and the scratch buffer remain live through the copy.
    unsafe {
        if libc::getpwuid_r(
            uid(),
            record.as_mut_ptr(),
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        ) != 0
            || result.is_null()
            || (*result).pw_dir.is_null()
        {
            return Err(UNMANAGED);
        }
        let path = Path::new(OsStr::from_bytes(
            CStr::from_ptr((*result).pw_dir).to_bytes(),
        ));
        if !path.is_absolute() {
            return Err(UNMANAGED);
        }
        path.canonicalize().map_err(|_| UNMANAGED)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Identity(u64, u64);

fn identity(meta: fs::Metadata) -> Result<Identity> {
    if !meta.is_dir() || meta.uid() != uid() || meta.mode() & 0o022 != 0 {
        return Err(UNMANAGED);
    }
    Ok(Identity(meta.dev(), meta.ino()))
}

fn directory(path: &Path) -> Result<Identity> {
    identity(path.symlink_metadata().map_err(|_| CHANGED)?)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Destination {
    applications: PathBuf,
    parent: Identity,
    bundle: Identity,
}

pub(super) fn destination(app: &AppReport) -> Result<Destination> {
    let home = home()?;
    directory(&home)?;
    Destination::inspect(
        home.join("Applications"),
        app.path.as_deref().ok_or(UNMANAGED)?,
    )
}

// Also catch an app starting up or using a custom service socket.
fn check_quit(app: &Path) -> Result<()> {
    unsafe extern "C" {
        fn proc_listpidspath(
            kind: u32,
            info: u32,
            path: *const libc::c_char,
            flags: u32,
            pids: *mut libc::c_void,
            size: i32,
        ) -> i32;
    }
    const PROC_UID_ONLY: u32 = 4;
    let path = CString::new(app.join("Contents/MacOS/nova").as_os_str().as_bytes())
        .map_err(|_| CHANGED)?;
    let mut pids = [0_i32; 64];
    // SAFETY: path is NUL terminated and the PID buffer is writable for size bytes.
    match unsafe {
        proc_listpidspath(
            PROC_UID_ONLY,
            uid(),
            path.as_ptr(),
            0,
            pids.as_mut_ptr().cast(),
            std::mem::size_of_val(&pids) as i32,
        )
    } {
        0 => Ok(()),
        n if n > 0 => Err("app_running"),
        _ => Err(FAILED),
    }
}

pub(super) fn lock_service() -> Result<File> {
    service_lock(&PathBuf::from(format!("/tmp/nova-app-{}", uid())))
}

// The same nonblocking advisory lock used by Nova's resident service.
// Only the explicit POST may create a lock. Do not start or stop a service.
fn service_lock(dir: &Path) -> Result<File> {
    if let Err(e) = fs::DirBuilder::new().mode(0o700).create(dir) {
        if e.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(FAILED);
        }
    }
    let meta = dir.symlink_metadata().map_err(|_| FAILED)?;
    if meta.mode() & 0o077 != 0 {
        return Err(FAILED);
    }
    identity(meta)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dir.join("service.lock"))
        .map_err(|_| FAILED)?;
    let meta = file.metadata().map_err(|_| FAILED)?;
    if !meta.is_file() || meta.nlink() != 1 || meta.uid() != uid() || meta.mode() & 0o077 != 0 {
        return Err(FAILED);
    }
    file.try_lock().map_err(|e| match e {
        std::fs::TryLockError::WouldBlock => "app_running",
        _ => FAILED,
    })?;
    Ok(file)
}

fn open_directory(path: &Path, expected: &Identity) -> Result<File> {
    let handle = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|_| CHANGED)?;
    if identity(handle.metadata().map_err(|_| CHANGED)?)? != *expected {
        return Err(CHANGED);
    }
    Ok(handle)
}

fn exchange(left: &File, right: &File) -> Result<()> {
    let app = c"Nova.app".as_ptr();
    // SAFETY: both descriptors are live directory handles and app is a constant
    // NUL-terminated basename. Unsupported filesystems fail without a fallback.
    if unsafe {
        libc::renameatx_np(
            left.as_raw_fd(),
            app,
            right.as_raw_fd(),
            app,
            libc::RENAME_SWAP,
        )
    } != 0
    {
        return Err(FAILED);
    }
    Ok(())
}

impl Destination {
    fn inspect(applications: PathBuf, app: &Path) -> Result<Self> {
        if app != applications.join(APP) {
            return Err(UNMANAGED);
        }
        Ok(Self {
            parent: directory(&applications)?,
            bundle: directory(app)?,
            applications,
        })
    }

    pub(super) fn check_quit(&self) -> Result<()> {
        check_quit(&self.applications.join(APP))
    }

    pub(super) fn applications(&self) -> &Path {
        &self.applications
    }

    pub(super) async fn replace<T>(
        &self,
        mut stage: tempfile::TempDir,
        confirm: impl Future<Output = Option<T>>,
    ) -> Result<T> {
        let live = self.applications.join(APP);
        let staged = stage.path().join(APP);
        let new = directory(&staged)?;
        let private = directory(stage.path())?;
        let left = open_directory(&self.applications, &self.parent)?;
        let right = open_directory(stage.path(), &private)?;
        let matches = |stage: &Path, a: &Identity, b: &Identity| -> Result<()> {
            if directory(&self.applications)? != self.parent
                || directory(stage)? != private
                || directory(&live)? != *a
                || directory(&staged)? != *b
            {
                return Err(CHANGED);
            }
            Ok(())
        };
        check_quit(&live)?;
        matches(stage.path(), &self.bundle, &new)?;
        // During confirmation the staging directory holds the original. A panic,
        // cancellation or ambiguous filesystem change must never delete it.
        stage.disable_cleanup(true);
        if let Err(error) = exchange(&left, &right) {
            stage.disable_cleanup(false);
            return Err(error);
        }
        matches(stage.path(), &new, &self.bundle)?;
        let result = confirm.await;
        matches(stage.path(), &new, &self.bundle)?;
        if let Some(status) = result {
            stage.disable_cleanup(false);
            return Ok(status);
        }
        exchange(&left, &right)?;
        matches(stage.path(), &self.bundle, &new)?;
        stage.disable_cleanup(false);
        Err("update_unconfirmed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bundle(parent: &Path, bytes: &[u8]) {
        let dir = parent.join("Nova.app/Contents/MacOS");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("nova"), bytes).unwrap();
    }

    #[tokio::test]
    async fn exchange_confirms_or_restores_the_same_original() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        bundle(root, b"old");
        let live = root.join(APP);
        let dest = Destination::inspect(root.into(), &live).unwrap();
        let main = live.join("Contents/MacOS/nova");
        for success in [false, true] {
            let stage = tempfile::tempdir_in(root).unwrap();
            bundle(stage.path(), b"new");
            let status = dest
                .replace(stage, async {
                    assert_eq!(fs::read(&main).unwrap(), b"new");
                    success.then_some(())
                })
                .await;
            if success {
                status.unwrap();
                assert_eq!(fs::read(&main).unwrap(), b"new");
            } else {
                assert_eq!(status, Err("update_unconfirmed"));
                assert_eq!(directory(&live).unwrap(), dest.bundle);
                assert_eq!(fs::read(&main).unwrap(), b"old");
            }
            assert_eq!(fs::read_dir(root).unwrap().count(), 1);
        }
    }

    #[tokio::test]
    async fn symlinks_system_paths_and_changed_bundles_cannot_be_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let live = root.join(APP);
        assert!(Destination::inspect(root.into(), Path::new("/Applications/Nova.app")).is_err());
        std::os::unix::fs::symlink(root, &live).unwrap();
        assert!(Destination::inspect(root.into(), &live).is_err());
        fs::remove_file(&live).unwrap();
        bundle(root, b"old");
        let dest = Destination::inspect(root.into(), &live).unwrap();
        fs::rename(&live, root.join("moved")).unwrap();
        bundle(root, b"other");
        let stage = tempfile::tempdir_in(root).unwrap();
        bundle(stage.path(), b"new");
        assert_eq!(dest.replace(stage, async { Some(()) }).await, Err(CHANGED));
        assert_eq!(
            fs::read(live.join("Contents/MacOS/nova")).unwrap(),
            b"other"
        );
    }

    #[test]
    fn refuses_an_open_nova_executable() {
        let dir = tempfile::tempdir().unwrap();
        bundle(dir.path(), b"fixture");
        let live = dir.path().join(APP);
        let file = File::open(live.join("Contents/MacOS/nova")).unwrap();
        assert_eq!(check_quit(&live), Err("app_running"));
        drop(file);
        assert_eq!(check_quit(&live), Ok(()));
    }

    #[test]
    fn holds_the_service_lock_and_denies_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = dir.path().join("nova");
        let lock = service_lock(&runtime).unwrap();
        assert_eq!(service_lock(&runtime).unwrap_err(), "app_running");
        drop(lock);
        drop(service_lock(&runtime).unwrap());
        let path = runtime.join("service.lock");
        fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(dir.path().join("unexpected"), path).unwrap();
        assert!(service_lock(&runtime).is_err());
        assert!(!dir.path().join("unexpected").exists());
    }
}
