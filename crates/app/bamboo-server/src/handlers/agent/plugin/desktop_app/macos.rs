//! Exchange two verified bundles on the same filesystem. Never remove the
//! installed bundle to make the initial installer believe the app is missing.
use super::Product;
use std::ffi::{CStr, OsStr};
use std::fs::{self, File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

#[cfg(test)]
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
pub(in super::super) struct Destination {
    product: Product,
    applications: PathBuf,
    parent: Identity,
    bundle: Identity,
}

pub(in super::super) fn destination(product: Product, app: Option<&Path>) -> Result<Destination> {
    let home = home()?;
    directory(&home)?;
    Destination::inspect(product, home.join("Applications"), app.ok_or(UNMANAGED)?)
}

pub(in super::super) struct Locations {
    home: PathBuf,
    system: PathBuf,
}

impl Locations {
    pub(in super::super) fn current() -> Result<Self> {
        Ok(Self {
            home: home()?,
            system: "/Applications".into(),
        })
    }

    #[cfg(test)]
    pub(in super::super) fn isolated(root: &Path) -> Self {
        Self {
            home: root.into(),
            system: root.join("System"),
        }
    }

    // Passive checks never create directories. A system copy cannot be shadowed.
    pub(in super::super) fn locate(
        &self,
        product: Product,
        create: bool,
    ) -> Result<(PathBuf, Option<Destination>)> {
        directory(&self.home)?;
        let parent = self.home.join("Applications");
        let path = parent.join(product.bundle());
        if exists(&self.system.join(product.bundle()))? {
            return Err(UNMANAGED);
        }
        if !exists(&parent)? {
            if !create {
                return Ok((path, None));
            }
            fs::DirBuilder::new()
                .mode(0o755)
                .create(&parent)
                .map_err(|_| "install_failed")?;
        }
        directory(&parent)?;
        let installed = exists(&path)?
            .then(|| Destination::inspect(product, parent, &path))
            .transpose()?;
        Ok((path, installed))
    }
}

fn exists(path: &Path) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(UNMANAGED),
    }
}

// A running Mach-O binary need not keep a descriptor open. Match the kernel's
// executable paths against the whole canonical bundle, including helpers.
fn check_quit(app: &Path) -> Result<()> {
    const PROC_UID_ONLY: u32 = 4;
    let app = app.canonicalize().map_err(|_| CHANGED)?;
    let mut pids = vec![0_i32; 4096];
    let size = std::mem::size_of_val(&pids[..]) as i32;
    // SAFETY: the PID array remains writable for exactly size bytes.
    let used = unsafe { libc::proc_listpids(PROC_UID_ONLY, uid(), pids.as_mut_ptr().cast(), size) };
    if used <= 0 || used >= size || used % 4 != 0 {
        return Err(FAILED);
    }
    let mut buffer = [0_u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    for &pid in &pids[..used as usize / std::mem::size_of::<i32>()] {
        // SAFETY: the path buffer is writable for the supplied byte count.
        let len =
            unsafe { libc::proc_pidpath(pid, buffer.as_mut_ptr().cast(), buffer.len() as u32) };
        // Processes may exit between listing and looking up their executable.
        if len > 0 {
            let bytes = buffer.get(..len as usize).ok_or(FAILED)?;
            let path = Path::new(OsStr::from_bytes(bytes.strip_suffix(&[0]).unwrap_or(bytes)));
            if path.starts_with(&app) {
                return Err("app_running");
            }
        }
    }
    Ok(())
}

pub(in super::super) fn lock_service() -> Result<File> {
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

fn rename(product: Product, left: &File, right: &File, flags: u32) -> Result<()> {
    let app = match product {
        Product::Nova => c"Nova.app",
        Product::Jiandu => c"Jiandu.app",
    }
    .as_ptr();
    // SAFETY: both descriptors are live directory handles and app is a constant
    // NUL-terminated basename. Unsupported filesystems fail without a fallback.
    if unsafe { libc::renameatx_np(left.as_raw_fd(), app, right.as_raw_fd(), app, flags) } != 0 {
        return Err(FAILED);
    }
    Ok(())
}

/// First install is published exclusively, even if another installer raced us.
pub(in super::super) fn install(
    product: Product,
    applications: &Path,
    stage: tempfile::TempDir,
) -> Result<Destination> {
    let live = applications.join(product.bundle());
    let source = stage.path().join(product.bundle());
    let new = directory(&source)?;
    let parent = directory(applications)?;
    let private = directory(stage.path())?;
    let left = open_directory(stage.path(), &private)?;
    let right = open_directory(applications, &parent)?;
    rename(product, &left, &right, libc::RENAME_EXCL).map_err(|_| "install_failed")?;
    let published = Destination::inspect(product, applications.to_owned(), &live)?;
    if published.parent != parent || published.bundle != new {
        return Err(CHANGED);
    }
    Ok(published)
}

impl Destination {
    pub(super) fn inspect(product: Product, applications: PathBuf, app: &Path) -> Result<Self> {
        if app != applications.join(product.bundle()) {
            return Err(UNMANAGED);
        }
        Ok(Self {
            product,
            parent: directory(&applications)?,
            bundle: directory(app)?,
            applications,
        })
    }

    pub(in super::super) fn check_quit(&self) -> Result<()> {
        check_quit(&self.applications.join(self.product.bundle()))
    }

    pub(in super::super) fn applications(&self) -> &Path {
        &self.applications
    }

    pub(super) fn product(&self) -> Product {
        self.product
    }

    pub(super) fn path(&self) -> PathBuf {
        self.applications.join(self.product.bundle())
    }

    pub(super) fn unchanged(&self) -> Result<()> {
        if directory(&self.applications)? != self.parent || directory(&self.path())? != self.bundle
        {
            return Err(CHANGED);
        }
        Ok(())
    }

    pub(in super::super) async fn replace<T>(
        &self,
        mut stage: tempfile::TempDir,
        confirm: impl AsyncFnOnce(&Destination) -> Result<T>,
    ) -> Result<T> {
        let live = self.applications.join(self.product.bundle());
        let staged = stage.path().join(self.product.bundle());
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
        self.check_quit()?;
        matches(stage.path(), &self.bundle, &new)?;
        // During confirmation the staging directory holds the original. A panic,
        // cancellation or ambiguous filesystem change must never delete it.
        stage.disable_cleanup(true);
        if let Err(error) = rename(self.product, &left, &right, libc::RENAME_SWAP) {
            stage.disable_cleanup(false);
            return Err(error);
        }
        matches(stage.path(), &new, &self.bundle)?;
        let candidate = Self::inspect(self.product, self.applications.clone(), &live)?;
        matches(stage.path(), &candidate.bundle, &self.bundle)?;
        if candidate.bundle != new {
            return Err(CHANGED);
        }
        let result = confirm(&candidate).await;
        matches(stage.path(), &new, &self.bundle)?;
        let error = match result {
            Ok(status) => {
                stage.disable_cleanup(false);
                return Ok(status);
            }
            // A pending launch may still open the live bundle. Retain the
            // original privately and never move code out from under a process.
            Err("launch_unconfirmed") => return Err("launch_unconfirmed"),
            Err(reason) => reason,
        };
        self.check_quit().map_err(|_| "launch_unconfirmed")?;
        matches(stage.path(), &new, &self.bundle)?;
        rename(self.product, &left, &right, libc::RENAME_SWAP)?;
        matches(stage.path(), &self.bundle, &new)?;
        stage.disable_cleanup(false);
        Err(error)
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
        let dest = Destination::inspect(Product::Nova, root.into(), &live).unwrap();
        let main = live.join("Contents/MacOS/nova");
        for success in [false, true] {
            let stage = tempfile::tempdir_in(root).unwrap();
            bundle(stage.path(), b"new");
            let status = dest
                .replace(stage, async |_| {
                    assert_eq!(fs::read(&main).unwrap(), b"new");
                    success.then_some(()).ok_or("update_unconfirmed")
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
        assert!(Destination::inspect(
            Product::Nova,
            root.into(),
            Path::new("/Applications/Nova.app")
        )
        .is_err());
        std::os::unix::fs::symlink(root, &live).unwrap();
        assert!(Destination::inspect(Product::Nova, root.into(), &live).is_err());
        fs::remove_file(&live).unwrap();
        bundle(root, b"old");
        let dest = Destination::inspect(Product::Nova, root.into(), &live).unwrap();
        fs::rename(&live, root.join("moved")).unwrap();
        bundle(root, b"other");
        let stage = tempfile::tempdir_in(root).unwrap();
        bundle(stage.path(), b"new");
        assert_eq!(
            dest.replace(stage, async |_| { Ok(()) }).await,
            Err(CHANGED)
        );
        assert_eq!(
            fs::read(live.join("Contents/MacOS/nova")).unwrap(),
            b"other"
        );
    }

    #[test]
    fn refuses_running_apps_and_helpers_even_without_open_file_descriptors() {
        use std::io::Read;
        use std::process::{Command, Stdio};

        // Relocating /bin/sleep violates macOS launch constraints and can show
        // a "damaged app" alert. Build an inert local process and keep the
        // executable hierarchy without registering fake .app bundles.
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("wait.c");
        let fixture = dir.path().join("wait");
        fs::write(
            &source,
            r#"#include <unistd.h>
int main(void) {
    char byte;
    alarm(30);
    if (write(1, "R", 1) != 1) return 1;
    return read(0, &byte, 1) == 0 ? 0 : 1;
}
"#,
        )
        .unwrap();
        assert!(Command::new("/usr/bin/cc")
            .arg(source)
            .arg("-o")
            .arg(&fixture)
            .status()
            .unwrap()
            .success());
        for (app, binary) in [
            ("Nova", "Contents/MacOS/nova"),
            ("Jiandu", "Contents/MacOS/Jiandu"),
            ("Jiandu", "Contents/Helpers/jiandu"),
        ] {
            let live = dir.path().join(app);
            let exe = live.join(binary);
            fs::create_dir_all(exe.parent().unwrap()).unwrap();
            fs::copy(&fixture, &exe).unwrap();
            let mut child = Command::new(exe)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut ready = [0];
            child.stdout.take().unwrap().read_exact(&mut ready).unwrap();
            assert_eq!(ready, *b"R");
            let result = check_quit(&live);
            // wait closes the parent end of stdin, allowing a clean exit.
            assert!(child.wait().unwrap().success());
            assert_eq!(result, Err("app_running"));
            assert_eq!(check_quit(&live), Ok(()));
        }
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
