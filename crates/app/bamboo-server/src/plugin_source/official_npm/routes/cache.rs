//! A bounded, best-effort transport cache. One replaceable archive per
//! official package and built-in registry preserves the source in receipts.
//! Never cache discovery, installation state, extracted files or custom URLs.
use super::{transfer, Archive, PluginError, PluginResult, Route};
use std::{
    fs::{File, TryLockError},
    io::{self, Write},
    path::PathBuf,
    time::Duration,
};
use tokio::{fs, io::AsyncReadExt, time::sleep};

struct Slot {
    id: &'static str,
    dir: PathBuf,
}

fn open_options() -> fs::OpenOptions {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    #[cfg(windows)]
    options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    options
}

impl Slot {
    async fn open(root: PathBuf, id: &'static str) -> io::Result<Self> {
        let dir = root.join(id);
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        builder.mode(0o700);
        builder.create(&dir).await?;
        if !fs::symlink_metadata(&dir).await?.is_dir() {
            return Err(io::Error::other("invalid plugin cache directory"));
        }
        Ok(Self { id, dir })
    }

    async fn acquire(&self) -> io::Result<File> {
        let file = open_options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join("download.lock"))
            .await?
            .into_std()
            .await;
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("invalid plugin cache lock"));
        }
        // Keep the descriptor through publication. Cancellation and process
        // exit release the lock; the file itself must never be unlinked.
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(file),
                Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(75)).await,
                Err(TryLockError::Error(error)) => return Err(error),
            }
        }
    }

    fn path(&self, source: &str) -> PathBuf {
        self.dir.join(format!("{source}.tgz"))
    }

    async fn read(&self, source: &str, pin: &Archive<'_>) -> Option<Vec<u8>> {
        let file = open_options().open(self.path(source)).await.ok()?;
        let meta = file.metadata().await.ok()?;
        if !meta.is_file() || !pin.valid_length(meta.len()) {
            return None;
        }
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        file.take(pin.limit() + 1)
            .read_to_end(&mut bytes)
            .await
            .ok()?;
        pin.verify(bytes).await.ok()
    }

    async fn lookup(&self, routes: &[Route], pin: &Archive<'_>) -> Option<(Vec<u8>, &'static str)> {
        for route in routes {
            if let Some(bytes) = self.read(route.source, pin).await {
                tracing::info!(
                    plugin = self.id,
                    source = route.source,
                    "Official npm archive cache hit"
                );
                return Some((bytes, route.source));
            }
        }
        None
    }

    fn publish(&self, source: &str, bytes: &[u8]) -> io::Result<()> {
        let mut tmp = tempfile::NamedTempFile::new_in(&self.dir)?;
        tmp.write_all(bytes)?;
        tmp.persist(self.path(source))?;
        Ok(())
    }
}

pub(super) async fn download(
    mut routes: Vec<Route>,
    pin: &Archive<'_>,
    id: &'static str,
    root: Option<PathBuf>,
    preferred: Option<&str>,
) -> PluginResult<(Vec<u8>, &'static str)> {
    // A preference can only reorder the existing auto set. On failure try
    // the other authorized mirror before npm. Fixed sources stay fixed.
    if matches!(preferred, Some("tencent" | "npmmirror"))
        && routes.iter().any(|r| Some(r.source) == preferred)
    {
        routes.sort_by_key(|r| (r.source == "npm", Some(r.source) != preferred));
    }
    let Some(root) = root.filter(|_| {
        matches!(id, "jiandu" | "nova")
            && !routes.is_empty()
            && routes
                .iter()
                .all(|r| matches!(r.source, "npm" | "tencent" | "npmmirror"))
    }) else {
        return transfer(routes, pin).await;
    };
    let Ok(slot) = Slot::open(root, id).await else {
        return transfer(routes, pin).await;
    };
    // A published file is immutable. Warm readers can hash in parallel,
    // including while a different version is being fetched.
    if let Some(hit) = slot.lookup(&routes, pin).await {
        return Ok(hit);
    }
    // Bound contention by one full transfer budget, then degrade to a
    // normal verified install. A peer may have published while we waited.
    let Ok(Ok(lock)) = tokio::time::timeout(Duration::from_secs(115), slot.acquire()).await else {
        return transfer(routes, pin).await;
    };
    if let Some(hit) = slot.lookup(&routes, pin).await {
        return Ok(hit);
    }
    let (bytes, source) = transfer(routes, pin).await?;
    tokio::task::spawn_blocking(move || {
        let _lock = lock;
        if slot.publish(source, &bytes).is_err() {
            tracing::warn!(plugin = id, source, "Cannot cache official npm archive");
        }
        (bytes, source)
    })
    .await
    .map_err(|_| PluginError::Npm("npm cache worker failed".into()))
}
