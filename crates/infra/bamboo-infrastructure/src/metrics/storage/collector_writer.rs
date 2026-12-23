//! One idle SQLite handle shared by clones of a collector's storage. Never
//! hold the slot lock over SQLite, filesystem operations or a connection drop.
//! A concurrent checkout gets a fresh connection and keeps SQLite's ordinary
//! busy handling. Backends without SQLite's moved-file check stay one-shot.

use super::{Connection, Path};

#[derive(Clone, Debug, Default)]
pub(super) struct WriterSlot {
    #[cfg(unix)]
    idle: std::sync::Arc<std::sync::Mutex<Option<IdleWriter>>>,
}

#[cfg(unix)]
#[derive(Debug)]
struct IdleWriter {
    connection: Connection,
    identity: [(u64, u64); 3],
}

#[cfg(unix)]
fn identity(path: &Path, connection: &Connection) -> Option<[(u64, u64); 3]> {
    use std::os::unix::fs::MetadataExt;
    let mut moved = -1;
    connection
        .file_control(
            rusqlite::DEFAULT_NAME,
            rusqlite::FileControl::HasMoved(&mut moved),
        )
        .ok()?;
    if moved != 0 || !connection.is_autocommit() {
        return None;
    }

    // Also verify the caller's path and both WAL companions. In particular,
    // SQLite's original resolved name can survive a parent symlink retarget.
    let resolved = std::fs::canonicalize(path).ok()?;
    if Path::new(connection.path()?) != resolved {
        return None;
    }
    let id = |suffix: &str| {
        let mut name = resolved.as_os_str().to_owned();
        name.push(suffix);
        let meta = std::fs::symlink_metadata(name).ok()?;
        meta.is_file().then(|| (meta.dev(), meta.ino()))
    };
    Some([id("")?, id("-wal")?, id("-shm")?])
}

#[cfg(unix)]
impl WriterSlot {
    pub(super) fn take(&self, path: &Path) -> Option<Connection> {
        let writer = self.idle.lock().ok()?.take()?;
        if identity(path, &writer.connection) != Some(writer.identity) {
            return None;
        }
        Some(writer.connection)
    }

    pub(super) fn put(&self, path: &Path, connection: Connection) -> bool {
        let Some(identity) = identity(path, &connection) else {
            return false;
        };
        // Last-close used to checkpoint between batches. Keep that boundary
        // and avoid leaving old WAL frames with a replaced main file. Never
        // wait behind an external reader just to retain a connection.
        if !checkpoint_idle(&connection) {
            return false;
        }
        let writer = IdleWriter {
            connection,
            identity,
        };
        let Ok(mut slot) = self.idle.lock() else {
            return false;
        };
        if slot.is_some() {
            return false;
        }
        *slot = Some(writer);
        true
    }

    pub(super) fn release(&self) {
        let writer = self.idle.lock().ok().and_then(|mut slot| slot.take());
        drop(writer);
    }
}

#[cfg(unix)]
fn checkpoint_idle(connection: &Connection) -> bool {
    use std::time::Duration;
    if connection.busy_timeout(Duration::ZERO).is_err() {
        return false;
    }
    let result = connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
    });
    matches!(result, Ok((0, 0))) && connection.busy_timeout(Duration::from_secs(5)).is_ok()
}

#[cfg(not(unix))]
impl WriterSlot {
    pub(super) fn take(&self, _: &Path) -> Option<Connection> {
        None
    }
    pub(super) fn put(&self, _: &Path, _: Connection) -> bool {
        false
    }
    pub(super) fn release(&self) {}
}
