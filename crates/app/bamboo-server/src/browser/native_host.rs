//! Private, launch-time capability for the packaged macOS browser.
//!
//! Configuration never comes from HTTP, a workspace, or a provider. Only the
//! executable beside Bamboo gets the AppKit transport capability. The ambient
//! process environment is consumed before threads, tools, and plugins start.

use super::BrowserError;
use std::{
    ffi::OsString,
    fs::{File, OpenOptions},
    io::Read,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::OnceLock,
};
use tokio::process::Command;

const HOST: &str = "BAMBOO_NATIVE_BROWSER_HOST";
const SOCKET: &str = "BAMBOO_NATIVE_BROWSER_SOCKET";
const TOKEN: &str = "BAMBOO_NATIVE_BROWSER_TOKEN";
const EXTENSIONS: &str = "BAMBOO_NATIVE_EXTENSIONS";
const CHROMIUM: &str = "BAMBOO_BROWSER_EXECUTABLE";
const INVALID: &str = "invalid native browser configuration";

static CONFIG: OnceLock<NativeHost> = OnceLock::new();

/// Call once in the single-threaded CLI entry point. A partial native launch
/// must fail before entering the runtime, never fall through to another host.
pub fn init_native_browser_host() -> Result<(), &'static str> {
    let config = read_configuration(
        |name| {
            let value = std::env::var_os(name);
            std::env::remove_var(name);
            value
        },
        std::env::current_exe,
    )?;
    if let Some(config) = config {
        if std::env::var_os("BODHI_CEF_TOKEN").is_some()
            || std::env::var_os("BODHI_CEF_SOCKET").is_some()
        {
            return Err(INVALID);
        }
        CONFIG.set(config).map_err(|_| INVALID)?;
    }
    Ok(())
}

pub(super) fn configured() -> bool {
    CONFIG.get().is_some()
}

impl super::BrowserManager {
    /// The desktop interprets a zero exit as permission to replace the app.
    /// A settled but quarantined owner is not a clean shutdown.
    pub(crate) fn ensure_native_shutdown(&self) -> Result<(), String> {
        if configured() {
            self.verify_native_writers()
                .map_err(|_| "Native browser shutdown was not confirmed".to_owned())?;
        }
        Ok(())
    }

    fn verify_native_writers(&self) -> Result<(), BrowserError> {
        use std::sync::atomic::Ordering;
        let lifecycle = &self.lifecycle;
        if !lifecycle.stopping.load(Ordering::Acquire)
            || lifecycle
                .owners
                .lock()
                .unwrap()
                .iter()
                .any(|owner| !*owner.done.borrow() || owner.is_quarantined())
        {
            return Err(unavailable());
        }
        lifecycle.ensure_writer_admission()?;
        let root = self.profile_root.as_deref().ok_or_else(unavailable)?;
        super::profile::verify_writer_shutdown(root)
    }
}

pub(super) fn command() -> Result<Command, BrowserError> {
    let config = CONFIG.get().ok_or_else(unavailable)?;
    config.verify()?;
    Ok(config.command())
}

pub(super) fn verify_before_spawn() -> Result<(), BrowserError> {
    if let Some(config) = CONFIG.get() {
        config.verify()?;
    }
    Ok(())
}

fn unavailable() -> BrowserError {
    BrowserError::Unavailable("native browser host unavailable".into())
}

// Never derive Debug: the token must not appear in diagnostics or child argv.
struct NativeHost {
    host: PinnedPath,
    chromium: PinnedPath,
    socket: PathBuf,
    extensions: PinnedPath,
    token: OsString,
}

fn read_configuration(
    mut take: impl FnMut(&str) -> Option<OsString>,
    executable: impl FnOnce() -> std::io::Result<PathBuf>,
) -> Result<Option<NativeHost>, &'static str> {
    let host = take(HOST);
    let socket = take(SOCKET);
    let token = take(TOKEN);
    let extensions = take(EXTENSIONS);
    if host.is_none() && socket.is_none() && token.is_none() && extensions.is_none() {
        // Existing standalone/Bodhi launches retain their own Chromium option.
        return Ok(None);
    }
    let chromium = take(CHROMIUM);
    let executable = executable()
        .and_then(|p| p.canonicalize())
        .map_err(|_| INVALID)?;
    let sibling = executable.parent().ok_or(INVALID)?.join("browser-host");
    let socket = PathBuf::from(socket.ok_or(INVALID)?);
    let token = token.ok_or(INVALID)?;
    if host.as_deref() != Some(sibling.as_os_str())
        || !valid_socket(&socket)
        || token.len() != 64
        || !token
            .as_encoded_bytes()
            .iter()
            .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(INVALID);
    }
    let extensions = PathBuf::from(extensions.ok_or(INVALID)?);
    if extensions
        .file_name()
        .is_none_or(|name| name != "BrowserExtensions")
    {
        return Err(INVALID);
    }
    Ok(Some(NativeHost {
        host: PinnedPath::open(sibling, false)?,
        chromium: PinnedPath::open(PathBuf::from(chromium.ok_or(INVALID)?), false)?,
        socket,
        token,
        extensions: PinnedPath::open(extensions, true)?,
    }))
}

fn valid_socket(path: &Path) -> bool {
    if !path.is_absolute()
        || path.to_str().is_none()
        || path.as_os_str().len() >= 104
        || path.file_name().is_none()
        || path
            .components()
            .any(|c| c == std::path::Component::ParentDir)
    {
        return false;
    }
    match path.symlink_metadata() {
        Ok(metadata) => {
            metadata.file_type().is_socket() && metadata.uid() == unsafe { libc::geteuid() }
        }
        // The desktop may bind the private socket after starting the engine.
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
    }
}

/// Keep an open descriptor across storage preparation and check the packaged
/// location again before spawn. Never follow a link or open a blocking FIFO.
struct PinnedPath {
    path: PathBuf,
    file: File,
    revision: (u64, i64, i64),
}

impl PinnedPath {
    fn open(path: PathBuf, directory: bool) -> Result<Self, &'static str> {
        if !path.is_absolute()
            || path.to_str().is_none()
            || path.canonicalize().map_err(|_| INVALID)?.as_os_str() != path.as_os_str()
        {
            return Err(INVALID);
        }
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(
                libc::O_NOFOLLOW | libc::O_NONBLOCK | if directory { libc::O_DIRECTORY } else { 0 },
            )
            .open(&path)
            .map_err(|_| INVALID)?;
        let stat = file.metadata().map_err(|_| INVALID)?;
        if stat.mode() & 0o022 != 0
            || (stat.uid() != unsafe { libc::geteuid() } && (directory || stat.uid() != 0))
        {
            return Err(INVALID);
        }
        if !directory {
            if !stat.is_file()
                || stat.nlink() != 1
                || stat.mode() & 0o111 == 0
                || stat.mode() & 0o6000 != 0
            {
                return Err(INVALID);
            }
            // Thin 64-bit Mach-O and universal binaries. In particular, a
            // renamed executable script must not receive the capability.
            let mut magic = [0; 4];
            file.read_exact(&mut magic).map_err(|_| INVALID)?;
            if !matches!(
                u32::from_be_bytes(magic),
                0xcffaedfe | 0xfeedfacf | 0xcafebabe | 0xcafebabf | 0xbebafeca | 0xbfbafeca
            ) {
                return Err(INVALID);
            }
        }
        Ok(Self {
            path,
            file,
            revision: (stat.len(), stat.ctime(), stat.ctime_nsec()),
        })
    }

    fn verify(&self) -> Result<(), BrowserError> {
        let pinned = self.file.metadata().map_err(|_| unavailable())?;
        let current = self.path.symlink_metadata().map_err(|_| unavailable())?;
        if (current.dev(), current.ino()) != (pinned.dev(), pinned.ino())
            || current.mode() & 0o022 != 0
            || self.path.canonicalize().ok().as_deref() != Some(self.path.as_path())
            || (current.is_file()
                && self.revision != (current.len(), current.ctime(), current.ctime_nsec()))
        {
            return Err(unavailable());
        }
        Ok(())
    }
}

impl NativeHost {
    fn verify(&self) -> Result<(), BrowserError> {
        self.host.verify()?;
        self.chromium.verify()?;
        if !valid_socket(&self.socket) {
            return Err(unavailable());
        }
        self.extensions.verify()
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.host.path);
        self.configure(&mut command);
        command
    }

    fn configure(&self, command: &mut Command) {
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .env("BAMBOO_BROWSER_HOST_PROTOCOL", "2")
            .env(SOCKET, &self.socket)
            .env(TOKEN, &self.token)
            .env(CHROMIUM, &self.chromium.path)
            .env(EXTENSIONS, &self.extensions.path);
    }
}

#[cfg(test)]
mod tests;
