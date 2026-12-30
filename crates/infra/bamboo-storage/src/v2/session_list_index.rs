//! SQLite authority for the derived V2 session list. The JSON file is an idle
//! snapshot for readers that consume the legacy index format.
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

use bamboo_domain::SessionKind;
use chrono::{DateTime, Utc};
use fs2::FileExt;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Mutex, RwLock};

use super::{
    atomic_rename_blocking, durable_atomic_write_blocking, lock_index_file_exclusive_at,
    ProjectionStamp, SessionIndexEntry, SessionsIndex, SESSIONS_INDEX_VERSION,
};

const SNAPSHOT_IDLE: Duration = Duration::from_secs(5);
const SCHEMA_VERSION: u32 = 1;
const DATABASE_FILE: &str = "sessions-index.sqlite3";
const DATABASE_LIFETIME_LOCK: &str = ".sessions-index-database.lock";
const RECOVERY_DIRECTORY: &str = ".sessions-index-recovery";

type Cache = Arc<RwLock<SessionsIndex>>;

#[derive(Debug)]
pub(super) struct SessionListIndex {
    database: Arc<Database>,
    cache: Cache,
    changed: mpsc::Sender<()>,
}

#[derive(Debug)]
struct Database {
    connection: Arc<Mutex<DatabaseState>>,
    directory: PathBuf,
    cache: Cache,
}

#[derive(Debug)]
struct DatabaseState {
    connection: Connection,
    cached_generation: i64,
    _lifetime: File,
}

struct Header {
    version: u32,
    updated_at: DateTime<Utc>,
    rebuild_in_progress: bool,
    generation: i64,
    exported_generation: i64,
}

pub(super) struct Write<T> {
    pub result: T,
    pub wait: Duration,
    pub hold: Duration,
}

enum Change {
    Entry(String, Option<Box<SessionIndexEntry>>, bool),
    Snapshot(Box<SessionsIndex>),
}

enum Export {
    Clean,
    Busy,
    Snapshot(i64, Box<SessionsIndex>),
}

#[derive(Debug, thiserror::Error)]
enum IndexError {
    #[error("session list SQLite index: {0}")]
    Sql(#[source] rusqlite::Error),
    #[error("invalid persisted session list entry: {0}")]
    Entry(#[source] serde_json::Error),
}

fn sql(error: rusqlite::Error) -> io::Error {
    io::Error::other(IndexError::Sql(error))
}

#[derive(Serialize, Deserialize)]
struct Location {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    delivery_watch_hint: bool,
    id: String,
    kind: SessionKind,
    rel_path: String,
    root_session_id: String,
    parent_session_id: Option<String>,
    spawn_depth: u32,
    created_at: DateTime<Utc>,
}

impl From<Location> for SessionIndexEntry {
    fn from(location: Location) -> Self {
        Self {
            delivery_watch_hint: location.delivery_watch_hint,
            id: location.id,
            kind: location.kind,
            rel_path: location.rel_path,
            root_session_id: location.root_session_id,
            parent_session_id: location.parent_session_id,
            spawn_depth: location.spawn_depth,
            created_at: location.created_at,
            updated_at: location.created_at,
            last_activity_at: location.created_at,
            title_generated: true,
            ..Self::default()
        }
    }
}

fn decode_entry(payload: &str) -> io::Result<SessionIndexEntry> {
    // Existing databases may carry a rich legacy snapshot. New records carry
    // only the fields needed to locate the Session and its Root.
    serde_json::from_str::<SessionIndexEntry>(payload)
        .or_else(|_| serde_json::from_str::<Location>(payload).map(Into::into))
        .map_err(|error| io::Error::other(IndexError::Entry(error)))
}

fn is_corrupt(error: &io::Error) -> bool {
    match error
        .get_ref()
        .and_then(|error| error.downcast_ref::<IndexError>())
    {
        Some(IndexError::Entry(_)) => true,
        Some(IndexError::Sql(rusqlite::Error::SqliteFailure(failure, _))) => matches!(
            failure.code,
            rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase
        ),
        _ => false,
    }
}

fn empty_rebuild() -> SessionsIndex {
    SessionsIndex {
        version: 0,
        rebuild_in_progress: true,
        ..SessionsIndex::empty()
    }
}

fn read_header(connection: &Connection) -> io::Result<Option<Header>> {
    connection
        .query_row(
            "SELECT version, updated_at, rebuilding, generation, exported_generation
             FROM index_metadata WHERE id = 1",
            [],
            |row| {
                Ok(Header {
                    version: row.get(0)?,
                    updated_at: row.get(1)?,
                    rebuild_in_progress: row.get(2)?,
                    generation: row.get(3)?,
                    exported_generation: row.get(4)?,
                })
            },
        )
        .optional()
        .map_err(sql)
}

fn header(connection: &Connection) -> io::Result<Header> {
    read_header(connection)?.ok_or_else(|| io::Error::other("missing session list index metadata"))
}

fn load_snapshot(connection: &Connection, header: &Header) -> io::Result<SessionsIndex> {
    let mut query = connection
        .prepare_cached("SELECT id, payload FROM index_entries")
        .map_err(sql)?;
    let rows = query
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql)?;
    let mut sessions = std::collections::HashMap::new();
    for row in rows {
        let (id, payload) = row.map_err(sql)?;
        sessions.insert(id, decode_entry(&payload)?);
    }
    Ok(SessionsIndex {
        version: header.version,
        updated_at: header.updated_at,
        rebuild_in_progress: header.rebuild_in_progress,
        sessions,
        projected_at: Default::default(),
        project_categories: Default::default(),
        project_activity: Default::default(),
        active_runs: Default::default(),
        direct_children: Default::default(),
    })
}

fn load_entry(connection: &Connection, id: &str) -> io::Result<Option<SessionIndexEntry>> {
    let payload: Option<String> = connection
        .prepare_cached("SELECT payload FROM index_entries WHERE id = ?1")
        .map_err(sql)?
        .query_row([id], |row| row.get(0))
        .optional()
        .map_err(sql)?;
    payload.as_deref().map(decode_entry).transpose()
}

fn write_entry(connection: &Connection, id: &str, entry: &SessionIndexEntry) -> io::Result<()> {
    let location = Location {
        delivery_watch_hint: entry.delivery_watch_hint,
        id: entry.id.clone(),
        kind: entry.kind,
        rel_path: entry.rel_path.clone(),
        root_session_id: entry.root_session_id.clone(),
        parent_session_id: entry.parent_session_id.clone(),
        spawn_depth: entry.spawn_depth,
        created_at: entry.created_at,
    };
    connection
        .prepare_cached(
            "INSERT INTO index_entries (id, payload) VALUES (?1, ?2)
             ON CONFLICT(id) DO UPDATE SET payload = excluded.payload
             WHERE index_entries.payload <> excluded.payload",
        )
        .map_err(sql)?
        .execute(params![id, serde_json::to_string(&location)?])
        .map_err(sql)?;
    Ok(())
}

fn import_legacy(directory: &Path) -> io::Result<(SessionsIndex, bool)> {
    let path = directory.join("sessions.json");
    match std::fs::read(&path) {
        Ok(bytes) => match serde_json::from_slice::<SessionsIndex>(&bytes) {
            Ok(index) if index.version >= SESSIONS_INDEX_VERSION => Ok((index, true)),
            Ok(index) if index.rebuild_in_progress => Ok((index, false)),
            Ok(index) => Ok((
                SessionsIndex {
                    version: index.version,
                    rebuild_in_progress: true,
                    ..SessionsIndex::empty()
                },
                false,
            )),
            Err(error) => {
                let backup = directory.join("sessions.json.bak");
                // Keep the original until SQLite commits its rebuild marker.
                if let Err(backup_error) =
                    durable_atomic_write_blocking(&backup, &bytes, |_| Ok(()))
                {
                    tracing::warn!(%backup_error, "could not preserve corrupt legacy session index");
                }
                tracing::warn!(%error, "rebuilding corrupt legacy session index from session files");
                Ok((empty_rebuild(), false))
            }
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            Ok((SessionsIndex::empty(), false))
        }
        Err(error) => Err(error),
    }
}

fn has_pending_recovery(path: &Path) -> io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "session list recovery path must be a directory",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn open_index(directory: &Path) -> io::Result<(DatabaseState, SessionsIndex)> {
    let lifetime = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(DATABASE_LIFETIME_LOCK))?;
    FileExt::lock_shared(&lifetime)?;

    let opened = if has_pending_recovery(&directory.join(RECOVERY_DIRECTORY))? {
        None
    } else {
        match open_database(directory, false) {
            Ok(opened) => Some(opened),
            Err(error) if is_corrupt(&error) => {
                tracing::warn!(%error, "rebuilding corrupt SQLite session list index");
                None
            }
            Err(error) => return Err(error),
        }
    };
    let (connection, index, generation) = match opened {
        Some(opened) => opened,
        None => {
            // The caller holds the index file claim across the open, including
            // the lock-mode change. Never rename a database with a live handle.
            FileExt::unlock(&lifetime)?;
            FileExt::try_lock_exclusive(&lifetime).map_err(|error| {
                if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
                    io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "session list index recovery waits for other stores to close",
                    )
                } else {
                    error
                }
            })?;
            let opened = quarantine_and_reopen(directory)?;
            FileExt::unlock(&lifetime)?;
            FileExt::lock_shared(&lifetime)?;
            opened
        }
    };
    Ok((
        DatabaseState {
            connection,
            cached_generation: generation,
            _lifetime: lifetime,
        },
        index,
    ))
}

fn quarantine_and_reopen(directory: &Path) -> io::Result<(Connection, SessionsIndex, i64)> {
    let pending = directory.join(RECOVERY_DIRECTORY);
    if !has_pending_recovery(&pending)? {
        let staging = directory.join(format!(".sessions-index-recovery-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&staging)?;
        if let Err(error) = atomic_rename_blocking(&staging, &pending) {
            let _ = std::fs::remove_dir(&staging);
            return Err(error);
        }
    }
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;

    // A crash leaves the pending directory in place. Each retry has a fresh
    // backup subdirectory and never overwrites an earlier copy or imports the
    // possibly stale JSON snapshot as the new authority.
    let backup = pending.join(format!("attempt-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&backup)?;
    #[cfg(unix)]
    File::open(&pending)?.sync_all()?;
    for suffix in ["-wal", "-shm", "-journal", ""] {
        let name = format!("{DATABASE_FILE}{suffix}");
        let source = directory.join(&name);
        if source.try_exists()? {
            atomic_rename_blocking(&source, &backup.join(name))?;
        }
    }
    #[cfg(unix)]
    {
        File::open(&backup)?.sync_all()?;
        File::open(directory)?.sync_all()?;
    }

    let opened = open_database(directory, true)?;
    let archive = directory.join(format!("{DATABASE_FILE}.corrupt.{}", uuid::Uuid::new_v4()));
    atomic_rename_blocking(&pending, &archive)?;
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    Ok(opened)
}

fn open_database(directory: &Path, rebuild: bool) -> io::Result<(Connection, SessionsIndex, i64)> {
    let mut connection = Connection::open(directory.join(DATABASE_FILE)).map_err(sql)?;
    connection
        .busy_timeout(Duration::from_secs(5))
        .map_err(sql)?;
    let mode: String = connection
        .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))
        .map_err(sql)?;
    if mode != "wal" {
        return Err(io::Error::other(format!(
            "SQLite session list requires WAL, found {mode}"
        )));
    }
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(sql)?;
    // Keep the same power-loss sync boundary as File::sync_all on macOS.
    #[cfg(target_os = "macos")]
    connection
        .pragma_update(None, "fullfsync", true)
        .map_err(sql)?;
    let schema: u32 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(sql)?;
    if schema > SCHEMA_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported session list SQLite schema {schema}"),
        ));
    }
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sql)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS index_metadata (
             id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL,
             updated_at TEXT NOT NULL, rebuilding INTEGER NOT NULL,
             generation INTEGER NOT NULL, exported_generation INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS index_entries (
             id TEXT PRIMARY KEY, payload TEXT NOT NULL
         ) WITHOUT ROWID;",
    )
    .map_err(sql)?;
    let (mut index, generation) = if let Some(current) = read_header(&tx)? {
        (load_snapshot(&tx, &current)?, current.generation)
    } else {
        let (index, exported) = if rebuild {
            (empty_rebuild(), false)
        } else {
            import_legacy(directory)?
        };
        for (id, entry) in &index.sessions {
            write_entry(&tx, id, entry)?;
        }
        tx.execute(
            "INSERT INTO index_metadata VALUES (1, ?1, ?2, ?3, 0, ?4)",
            params![
                index.version,
                index.updated_at,
                index.rebuild_in_progress,
                if exported { 0 } else { -1 },
            ],
        )
        .map_err(sql)?;
        (index, 0)
    };
    if index.version < SESSIONS_INDEX_VERSION && !index.rebuild_in_progress {
        // Keep known entries available while the existing canonical rebuild
        // reconciles the new index version with files on disk.
        index.rebuild_in_progress = true;
        tx.execute("UPDATE index_metadata SET rebuilding = 1 WHERE id = 1", [])
            .map_err(sql)?;
    }
    if schema != SCHEMA_VERSION {
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)
            .map_err(sql)?;
    }
    tx.commit().map_err(sql)?;
    Ok((connection, index, generation))
}

impl Database {
    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut DatabaseState) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        // Queue on Tokio before entering the blocking pool. A burst of
        // session saves needs just one blocking worker for this connection.
        let mut state = self.connection.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || operation(&mut state))
            .await
            .map_err(io::Error::other)?
    }

    async fn export(&self, force: bool) -> io::Result<bool> {
        // Serialize compatibility exports across processes, then read the
        // newest committed revision. SQLite mutations can run during the write.
        let path = self.directory.join("sessions.json");
        let claim = lock_index_file_exclusive_at(&self.directory).await?;
        let missing = !tokio::fs::try_exists(&path).await?;
        let cache = self.cache.clone();
        let export = self
            .run(move |state| {
                let tx = state.connection.transaction().map_err(sql)?;
                let current = header(&tx)?;
                if !force && !missing && current.generation == current.exported_generation {
                    return Ok(Export::Clean);
                }
                if !force
                    && !missing
                    && Utc::now().signed_duration_since(current.updated_at)
                        < chrono::Duration::from_std(SNAPSHOT_IDLE)
                            .expect("valid snapshot interval")
                {
                    return Ok(Export::Busy);
                }
                let mut index = load_snapshot(&tx, &current)?;
                index.retain_projections(&cache.blocking_read());
                Ok(Export::Snapshot(current.generation, Box::new(index)))
            })
            .await?;
        let (generation, index) = match export {
            Export::Clean => return Ok(true),
            Export::Busy => return Ok(false),
            Export::Snapshot(generation, index) => (generation, index),
        };
        tokio::task::spawn_blocking(move || {
            // Keep the claim through the rename even if the caller is cancelled.
            let _claim = claim;
            durable_atomic_write_blocking(&path, &serde_json::to_vec_pretty(&index)?, |_| Ok(()))
        })
        .await
        .map_err(io::Error::other)??;
        self.run(move |state| {
            state
                .connection
                .execute(
                    "UPDATE index_metadata SET exported_generation = ?1
                 WHERE id = 1 AND exported_generation < ?1",
                    [generation],
                )
                .map_err(sql)?;
            Ok(())
        })
        .await?;
        Ok(true)
    }
}

impl SessionListIndex {
    pub async fn open(directory: &Path) -> io::Result<(Self, Cache, bool)> {
        let claim = lock_index_file_exclusive_at(directory).await?;
        let home = directory.to_owned();
        let (connection, index) = tokio::task::spawn_blocking(move || {
            let _claim = claim;
            let (connection, mut index) = open_index(&home)?;
            index.rebuild_derived_indexes();
            Ok::<_, io::Error>((connection, index))
        })
        .await
        .map_err(io::Error::other)??;
        let needs_rebuild = index.rebuild_in_progress || index.version < SESSIONS_INDEX_VERSION;
        let cache = Arc::new(RwLock::new(index));
        let database = Arc::new(Database {
            connection: Arc::new(Mutex::new(connection)),
            directory: directory.to_owned(),
            cache: cache.clone(),
        });
        let (changed, receiver) = mpsc::channel(1);
        tokio::spawn(export_when_idle(Arc::downgrade(&database), receiver));
        let _ = changed.try_send(());
        Ok((
            Self {
                database,
                cache: cache.clone(),
                changed,
            },
            cache,
            needs_rebuild,
        ))
    }

    pub async fn export_now(&self) -> io::Result<()> {
        self.database.export(true).await.map(|_| ())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_sql(&self, sql_text: &'static str) -> io::Result<()> {
        self.database
            .run(move |state| state.connection.execute_batch(sql_text).map_err(sql))
            .await
    }

    pub async fn refresh(&self) -> io::Result<Vec<SessionIndexEntry>> {
        let cache = self.cache.clone();
        self.database
            .run(move |state| {
                let tx = state.connection.transaction().map_err(sql)?;
                let current = header(&tx)?;
                if current.generation != state.cached_generation {
                    let index = load_snapshot(&tx, &current)?;
                    cache.blocking_write().replace_cached_snapshot(index);
                    state.cached_generation = current.generation;
                }
                let cached = cache.blocking_read();
                Ok(cached
                    .sessions
                    .values()
                    .filter(|entry| {
                        !matches!(
                            cached.projected_at.get(&entry.id),
                            Some(ProjectionStamp::Full(_))
                        )
                    })
                    .cloned()
                    .collect())
            })
            .await
    }

    /// Select a potential peer without materializing the full catalog.
    /// The caller still verifies the Session against the live authority.
    pub(super) async fn has_location(&self, id: &str) -> io::Result<bool> {
        let id = id.to_owned();
        self.database
            .run(move |state| {
                state
                    .connection
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM index_entries WHERE id = ?1)",
                        [id],
                        |row| row.get(0),
                    )
                    .map_err(sql)
            })
            .await
    }

    /// Read a small lexical range from the existing catalog key.
    pub(super) async fn ordered_ids_after(
        &self,
        after: &str,
        limit: usize,
    ) -> io::Result<Vec<String>> {
        let after = after.to_owned();
        let limit = i64::try_from(limit).map_err(io::Error::other)?;
        self.database
            .run(move |state| {
                let mut query = state
                    .connection
                    .prepare_cached(
                        "SELECT id FROM index_entries WHERE id > ?1 ORDER BY id LIMIT ?2",
                    )
                    .map_err(sql)?;
                let rows = query
                    .query_map(params![after, limit], |row| row.get::<_, String>(0))
                    .map_err(sql)?;
                rows.collect::<rusqlite::Result<Vec<_>>>().map_err(sql)
            })
            .await
    }

    pub(super) async fn ordered_id_bounds(&self) -> io::Result<(i64, Option<String>)> {
        self.database
            .run(|state| {
                state
                    .connection
                    .query_row(
                        "SELECT generation, (SELECT MAX(id) FROM index_entries)
                         FROM index_metadata WHERE id = 1",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(sql)
            })
            .await
    }

    pub(super) async fn location_ids(&self) -> io::Result<HashSet<String>> {
        self.database
            .run(|state| {
                let mut query = state
                    .connection
                    .prepare_cached("SELECT id FROM index_entries")
                    .map_err(sql)?;
                let rows = query.query_map([], |row| row.get(0)).map_err(sql)?;
                rows.collect::<rusqlite::Result<HashSet<_>>>().map_err(sql)
            })
            .await
    }

    /// Publish display and activity fields with an existing, unchanged
    /// placement. Only membership and placement changes need a WAL commit.
    pub async fn publish_existing(
        &self,
        mut entry: SessionIndexEntry,
        preserve_newer: bool,
        observed_at: SystemTime,
        keep_cached_hint: bool,
    ) -> Option<SessionIndexEntry> {
        let index = &mut *self.cache.write().await;
        let projected_at = index.projected_at.get(&entry.id).copied();
        let newer_projection = projected_at.is_some_and(|stamp| stamp.observed_at() > observed_at);
        let Some(cached) = index.sessions.get_mut(&entry.id) else {
            return Some(entry);
        };
        if !cached.same_location(&entry) {
            return Some(entry);
        }
        let id = entry.id.clone();
        if !preserve_newer
            || (!newer_projection
                && (projected_at.is_none() || cached.updated_at <= entry.updated_at))
        {
            if keep_cached_hint && entry.material_notification_hint.is_none() {
                entry.material_notification_hint = cached.material_notification_hint.take();
            }
            index.project_categories.replace(
                cached.root_project_category(),
                entry.root_project_category(),
            );
            index
                .project_activity
                .replace(cached.project_activity(), entry.project_activity());
            index
                .active_runs
                .replace(&id, cached.recovery_status(), entry.recovery_status());
            *cached = entry;
        }
        if !newer_projection {
            index
                .projected_at
                .insert(id, ProjectionStamp::Full(observed_at));
        }
        None
    }

    pub async fn edit_cached<T>(
        &self,
        id: &str,
        edit: impl FnOnce(&mut SessionIndexEntry) -> T,
    ) -> Option<T> {
        let cache = &mut *self.cache.write().await;
        let entry = cache.sessions.get_mut(id)?;
        let previous_project = entry.project_id.clone();
        let previous_activity = entry.last_activity_at;
        let previous_status = entry.recovery_status();
        let previous_parent = entry.direct_parent().map(str::to_owned);
        let previous_category = entry
            .root_project_category()
            .map(|(_, category)| category.to_owned());
        let result = edit(entry);
        cache.project_categories.replace(
            previous_project
                .as_deref()
                .zip(previous_category.as_deref()),
            entry.root_project_category(),
        );
        cache.project_activity.replace(
            previous_project
                .as_deref()
                .map(|project| (project, previous_activity)),
            entry.project_activity(),
        );
        cache
            .active_runs
            .replace(id, previous_status, entry.recovery_status());
        cache
            .direct_children
            .replace(id, previous_parent.as_deref(), entry.direct_parent());
        // A partial edit can race a directory notification for another
        // field. Reject old in-flight reads and let the next refresh hydrate
        // the entire row, regardless of the notification's mtime.
        cache
            .projected_at
            .insert(id.to_owned(), ProjectionStamp::Partial(SystemTime::now()));
        Some(result)
    }

    pub async fn finish_projection_attempt(&self, location: &SessionIndexEntry, at: SystemTime) {
        let mut cache = self.cache.write().await;
        if cache
            .sessions
            .get(&location.id)
            .is_some_and(|entry| entry.same_location(location))
        {
            let stamp = cache
                .projected_at
                .entry(location.id.clone())
                .or_insert(ProjectionStamp::Full(at));
            if matches!(stamp, ProjectionStamp::Partial(edited) if *edited <= at) {
                *stamp = ProjectionStamp::Full(at);
            }
        }
    }

    pub async fn entry(&self, id: &str) -> io::Result<Option<SessionIndexEntry>> {
        let id = id.to_owned();
        self.database
            .run(move |state| load_entry(&state.connection, &id))
            .await
    }

    pub async fn edit_entry<T: Send + 'static>(
        &self,
        id: String,
        guards: Option<Arc<dyn Send + Sync>>,
        edit: impl FnOnce(&mut Option<SessionIndexEntry>) -> io::Result<T> + Send + 'static,
    ) -> io::Result<Write<T>> {
        let cache = self.cache.clone();
        self.write(guards, move |tx, _| {
            let previous = load_entry(tx, &id)?;
            let mut entry = previous.as_ref().map(|placement| {
                cache
                    .blocking_read()
                    .sessions
                    .get(&id)
                    .filter(|cached| placement.same_location(cached))
                    .unwrap_or(placement)
                    .clone()
            });
            let result = edit(&mut entry)?;
            let moved = match (&previous, &entry) {
                (Some(previous), Some(entry)) => !previous.same_location(entry),
                (None, None) => false,
                _ => true,
            };
            if moved {
                if let Some(entry) = &entry {
                    write_entry(tx, &id, entry)?;
                } else {
                    tx.prepare_cached("DELETE FROM index_entries WHERE id = ?1")
                        .map_err(sql)?
                        .execute([&id])
                        .map_err(sql)?;
                }
            }
            Ok((result, Change::Entry(id, entry.map(Box::new), moved)))
        })
        .await
    }

    pub async fn edit<T: Send + 'static>(
        &self,
        edit: impl FnOnce(&mut SessionsIndex) -> io::Result<T> + Send + 'static,
    ) -> io::Result<Write<T>> {
        let cache = self.cache.clone();
        self.write(None, move |tx, current| {
            let mut index = load_snapshot(tx, current)?;
            index.retain_projections(&cache.blocking_read());
            let old_entries = index.sessions.clone();
            let result = edit(&mut index)?;
            for id in old_entries.keys() {
                if !index.sessions.contains_key(id) {
                    tx.prepare_cached("DELETE FROM index_entries WHERE id = ?1")
                        .map_err(sql)?
                        .execute([id])
                        .map_err(sql)?;
                }
            }
            for (id, entry) in &index.sessions {
                if !old_entries
                    .get(id)
                    .is_some_and(|previous| previous.same_location(entry))
                {
                    write_entry(tx, id, entry)?;
                }
            }
            Ok((result, Change::Snapshot(Box::new(index))))
        })
        .await
    }

    async fn write<T: Send + 'static>(
        &self,
        guards: Option<Arc<dyn Send + Sync>>,
        operation: impl FnOnce(&Transaction<'_>, &Header) -> io::Result<(T, Change)> + Send + 'static,
    ) -> io::Result<Write<T>> {
        let cache = self.cache.clone();
        let changed = self.changed.clone();
        let enqueued = Instant::now();
        self.database
            .run(move |state| {
                // Retain the canonical writer's authority through the derived
                // transaction, including when its waiting caller is cancelled.
                let _guards = guards;
                let tx = state
                    .connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(sql)?;
                let wait = enqueued.elapsed();
                let held = Instant::now();
                let mut current = header(&tx)?;
                let needs_refresh = current.generation != state.cached_generation;
                let (result, change) = operation(&tx, &current)?;
                if let Change::Snapshot(index) = &change {
                    current.version = index.version;
                    current.rebuild_in_progress = index.rebuild_in_progress;
                }
                let changed_catalog = !matches!(change, Change::Entry(_, _, false));
                if changed_catalog {
                    current.generation += 1;
                    current.updated_at = Utc::now();
                    tx.execute(
                        "UPDATE index_metadata SET version=?1, updated_at=?2, rebuilding=?3,
                     generation=?4 WHERE id=1",
                        params![
                            current.version,
                            current.updated_at,
                            current.rebuild_in_progress,
                            current.generation
                        ],
                    )
                    .map_err(sql)?;
                }
                let refreshed = (needs_refresh && matches!(change, Change::Entry(..)))
                    .then(|| load_snapshot(&tx, &current))
                    .transpose()?;
                tx.commit().map_err(sql)?;
                let hold = held.elapsed();

                // Commit and the local projection publish in the same owned job,
                // so cancellation of the waiting caller cannot leave stale cache.
                let mut index = cache.blocking_write();
                if let Some(refreshed) = refreshed {
                    index.replace_cached_snapshot(refreshed);
                }
                match change {
                    Change::Entry(id, entry, _) => {
                        let index = &mut *index;
                        index.project_categories.replace(
                            index
                                .sessions
                                .get(&id)
                                .and_then(SessionIndexEntry::root_project_category),
                            entry
                                .as_deref()
                                .and_then(SessionIndexEntry::root_project_category),
                        );
                        index.project_activity.replace(
                            index
                                .sessions
                                .get(&id)
                                .and_then(SessionIndexEntry::project_activity),
                            entry
                                .as_deref()
                                .and_then(SessionIndexEntry::project_activity),
                        );
                        index.active_runs.replace(
                            &id,
                            index
                                .sessions
                                .get(&id)
                                .and_then(SessionIndexEntry::recovery_status),
                            entry
                                .as_deref()
                                .and_then(SessionIndexEntry::recovery_status),
                        );
                        index.direct_children.replace(
                            &id,
                            index
                                .sessions
                                .get(&id)
                                .and_then(SessionIndexEntry::direct_parent),
                            entry.as_deref().and_then(SessionIndexEntry::direct_parent),
                        );
                        if let Some(entry) = entry {
                            index
                                .projected_at
                                .insert(id.clone(), ProjectionStamp::Full(SystemTime::now()));
                            index.sessions.insert(id, *entry);
                        } else {
                            index.sessions.remove(&id);
                            index.projected_at.remove(&id);
                        }
                    }
                    Change::Snapshot(snapshot) => index.replace_cached_snapshot(*snapshot),
                }
                index.updated_at = current.updated_at;
                state.cached_generation = current.generation;
                if changed_catalog {
                    let _ = changed.try_send(());
                }
                Ok(Write { result, wait, hold })
            })
            .await
    }
}

async fn export_when_idle(database: Weak<Database>, mut changes: mpsc::Receiver<()>) {
    while changes.recv().await.is_some() {
        loop {
            tokio::time::sleep(SNAPSHOT_IDLE).await;
            let Some(open) = database.upgrade() else {
                return;
            };
            let result = open.export(false).await;
            drop(open);
            match result {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(%error, "could not export the session list snapshot");
                }
            }
            if changes.is_closed() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use bamboo_domain::{
        ActorDirectoryPort, Message, ProjectId, Session, SessionPresentationMutation, Storage,
        SESSION_CATEGORY_METADATA_KEY,
    };
    use chrono::TimeZone;
    use std::collections::{BTreeMap, HashMap};

    use super::super::{ProjectSessionSummary, SessionStoreV2};
    use super::*;

    async fn generation(store: &SessionStoreV2) -> io::Result<i64> {
        store
            .session_list_index
            .database
            .run(|state| Ok(header(&state.connection)?.generation))
            .await
    }

    #[tokio::test]
    #[ignore = "release benchmark for a parent's direct child status list"]
    async fn benchmark_direct_child_run_statuses() -> io::Result<()> {
        const SAMPLES: usize = 200;
        const PARENT: &str = "session-4";
        let expected: Vec<_> = (0..4)
            .map(|number| {
                (
                    format!("session-{number}"),
                    (number % 2 == 0).then(|| "completed".to_owned()),
                )
            })
            .collect();
        for size in [1_000, 20_000, 100_000] {
            let home = tempfile::tempdir()?;
            let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
            store
                .update_index(move |index| {
                    index.sessions.reserve(size);
                    for number in 0..size {
                        let id = format!("session-{number}");
                        let parent = if number < 4 {
                            Some(PARENT.to_owned())
                        } else if number >= 10 && number % 5 == 0 {
                            Some(format!("session-{}", number - 1))
                        } else {
                            None
                        };
                        let mut entry = SessionIndexEntry {
                            rel_path: format!("sessions/{id}"),
                            root_session_id: id.clone(),
                            id: id.clone(),
                            ..SessionIndexEntry::default()
                        };
                        if let Some(parent) = parent {
                            entry.rel_path = format!("sessions/{parent}/children/{id}");
                            entry.root_session_id = parent.clone();
                            entry.parent_session_id = Some(parent);
                            entry.kind = SessionKind::Child;
                            entry.spawn_depth = 1;
                            entry.last_run_status = (number % 2 == 0).then(|| "completed".into());
                        }
                        index.sessions.insert(id, entry);
                    }
                    Ok(())
                })
                .await?;

            let mut samples = Vec::with_capacity(SAMPLES);
            for _ in 0..SAMPLES {
                let start = Instant::now();
                let mut statuses = store.list_child_run_statuses(PARENT).await?;
                samples.push(start.elapsed());
                statuses.sort_unstable();
                assert_eq!(statuses, expected);
            }
            samples.sort_unstable();
            eprintln!(
                "BENCH direct-children sessions={size} p50_ns={} p95_ns={}",
                samples[(SAMPLES - 1) / 2].as_nanos(),
                samples[(SAMPLES * 95).div_ceil(100) - 1].as_nanos()
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "release benchmark for recovery candidates in a large session catalog"]
    async fn benchmark_recovery_candidates() -> io::Result<()> {
        const SAMPLES: usize = 200;
        for size in [1_000, 20_000, 100_000] {
            let home = tempfile::tempdir()?;
            let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
            store
                .update_index(move |index| {
                    index.sessions.reserve(size);
                    for number in 0..size {
                        let id = format!("session-{number}");
                        let status = match number {
                            0..=3 => "suspended",
                            4..=7 => "running",
                            _ => "completed",
                        };
                        index.sessions.insert(
                            id.clone(),
                            SessionIndexEntry {
                                rel_path: format!("sessions/{id}"),
                                root_session_id: id.clone(),
                                id,
                                last_run_status: Some(status.to_owned()),
                                ..SessionIndexEntry::default()
                            },
                        );
                    }
                    Ok(())
                })
                .await?;

            for (status, range) in [("suspended", 0..4), ("running", 4..8)] {
                let expected: Vec<_> = range
                    .map(|number| (format!("session-{number}"), None))
                    .collect();
                let mut samples = Vec::with_capacity(SAMPLES);
                for _ in 0..SAMPLES {
                    let start = Instant::now();
                    let mut entries = store.list_sessions_by_run_status(status).await?;
                    samples.push(start.elapsed());
                    entries.sort_unstable();
                    assert_eq!(entries, expected);
                }
                samples.sort_unstable();
                eprintln!(
                    "BENCH recovery-candidates status={status} sessions={size} p50_ns={} p95_ns={}",
                    samples[(SAMPLES - 1) / 2].as_nanos(),
                    samples[(SAMPLES * 95).div_ceil(100) - 1].as_nanos()
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "release benchmark for project summaries over a large Session index"]
    async fn benchmark_project_session_summaries() -> io::Result<()> {
        const PROJECTS: [&str; 4] = ["gui", "infra", "support", "tools"];
        const SAMPLES: usize = 200;
        let project_ids = PROJECTS.map(|id| ProjectId::parse(id).unwrap());
        for size in [1_000, 20_000, 100_000] {
            let home = tempfile::tempdir()?;
            let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
            store
                .update_index(move |index| {
                    index.sessions.reserve(size);
                    for number in 0..size {
                        let id = format!("session-{number}");
                        index.sessions.insert(
                            id.clone(),
                            SessionIndexEntry {
                                rel_path: format!("sessions/{id}"),
                                root_session_id: id.clone(),
                                id,
                                project_id: PROJECTS.get(number % 5).map(|name| name.to_string()),
                                last_activity_at: Utc.timestamp_opt(number as i64, 0).unwrap(),
                                ..SessionIndexEntry::default()
                            },
                        );
                    }
                    Ok(())
                })
                .await?;
            let expected: HashMap<_, _> = PROJECTS
                .iter()
                .enumerate()
                .map(|(index, id)| {
                    (
                        id.to_string(),
                        ProjectSessionSummary {
                            session_count: size / 5,
                            last_activity_at: Some(
                                Utc.timestamp_opt((size - 5 + index) as i64, 0).unwrap(),
                            ),
                        },
                    )
                })
                .collect();
            assert_eq!(
                store.project_session_summaries(&project_ids).await,
                expected
            );
            let mut samples = Vec::with_capacity(SAMPLES);
            for _ in 0..SAMPLES {
                let start = Instant::now();
                let summaries = store.project_session_summaries(&project_ids).await;
                samples.push(start.elapsed());
                assert_eq!(summaries, expected);
            }
            samples.sort_unstable();
            eprintln!(
                "BENCH project-overview sessions={size} p50_ns={} p95_ns={}",
                samples[(SAMPLES - 1) / 2].as_nanos(),
                samples[(SAMPLES * 95).div_ceil(100) - 1].as_nanos()
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "release-mode performance benchmark"]
    async fn benchmark_project_session_category_counts() -> io::Result<()> {
        let project = ProjectId::parse("selected").unwrap();
        let categories = ["Build", "Docs", "Support"];
        let expected: BTreeMap<_, _> = categories
            .iter()
            .map(|name| (name.to_string(), 32))
            .collect();

        for size in [100, 1_000, 20_000, 120_000] {
            let home = tempfile::tempdir()?;
            let store = SessionStoreV2::new(home.path().to_owned()).await?;
            store
                .update_index(move |index| {
                    index.sessions.reserve(size);
                    for number in 0..size {
                        let id = format!("session-{number}");
                        let project_id = if number < 96 {
                            "selected".to_owned()
                        } else {
                            format!("project-{}", number % 64)
                        };
                        index.sessions.insert(
                            id.clone(),
                            SessionIndexEntry {
                                rel_path: format!("sessions/{id}"),
                                root_session_id: id.clone(),
                                id,
                                project_id: Some(project_id),
                                category: Some(categories[number % categories.len()].to_owned()),
                                ..SessionIndexEntry::default()
                            },
                        );
                    }
                    Ok(())
                })
                .await?;

            for _ in 0..10 {
                assert_eq!(
                    store.project_session_category_counts(&project).await,
                    expected
                );
            }
            let mut samples = Vec::with_capacity(200);
            for _ in 0..200 {
                let start = Instant::now();
                let counts = store.project_session_category_counts(&project).await;
                samples.push(start.elapsed());
                assert_eq!(counts, expected);
            }
            samples.sort_unstable();
            eprintln!(
                "sessions={size:>6} p50={:?} p95={:?}",
                samples[99], samples[189],
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn project_summaries_follow_activity_and_membership_changes() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let projects = ["left", "right", "empty"].map(|id| ProjectId::parse(id).unwrap());
        let [earlier, recent, newest] =
            [1, 2, 3].map(|second| Utc.timestamp_opt(second, 0).unwrap());
        let summary = |session_count, timestamp| ProjectSessionSummary {
            session_count,
            last_activity_at: Some(timestamp),
        };
        let empty = ProjectSessionSummary::default();
        let expected = |left, right| {
            HashMap::from([
                ("left".to_owned(), left),
                ("right".to_owned(), right),
                ("empty".to_owned(), empty),
            ])
        };

        for (id, kind, timestamp) in [
            ("older", SessionKind::Root, earlier),
            ("recent", SessionKind::Root, recent),
            ("moving", SessionKind::Child, recent),
        ] {
            let entry = SessionIndexEntry {
                id: id.into(),
                kind,
                root_session_id: if kind == SessionKind::Child {
                    "older".into()
                } else {
                    id.into()
                },
                project_id: Some("left".into()),
                last_activity_at: timestamp,
                ..SessionIndexEntry::default()
            };
            store
                .update_index_entry(id, None, move |slot| {
                    *slot = Some(entry);
                    Ok(())
                })
                .await?;
        }
        assert_eq!(
            store.project_session_summaries(&projects).await,
            expected(summary(3, recent), empty)
        );

        let mut moving = store.get_index_entry("moving").await.unwrap();
        moving.last_activity_at = newest;
        assert!(store
            .session_list_index
            .publish_existing(moving, false, SystemTime::now(), false)
            .await
            .is_none());
        assert_eq!(
            store.project_session_summaries(&projects).await,
            expected(summary(3, newest), empty)
        );

        store
            .session_list_index
            .edit_cached("moving", |entry| entry.last_activity_at = recent)
            .await
            .unwrap();
        store
            .update_index_entry("recent", None, |slot| {
                *slot = None;
                Ok(())
            })
            .await?;
        assert_eq!(
            store.project_session_summaries(&projects).await,
            expected(summary(2, recent), empty)
        );

        store
            .session_list_index
            .edit_cached("moving", |entry| entry.project_id = Some("right".into()))
            .await
            .unwrap();
        assert_eq!(
            store.project_session_summaries(&projects).await,
            expected(summary(1, earlier), summary(1, recent))
        );

        store
            .update_index(|index| {
                index.sessions.remove("older");
                Ok(())
            })
            .await?;
        assert_eq!(
            store.project_session_summaries(&projects).await,
            expected(empty, summary(1, recent))
        );
        Ok(())
    }

    #[tokio::test]
    async fn project_category_counts_follow_runtime_moves_and_peer_deletion() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let writer = SessionStoreV2::new(home.path().to_owned()).await?;
        let left = ProjectId::parse("left").unwrap();
        let right = ProjectId::parse("right").unwrap();
        let new_session = |id| {
            let mut session = Session::new(id, "model");
            session.set_project_id_meta(left.as_str());
            session
                .metadata
                .insert(SESSION_CATEGORY_METADATA_KEY.into(), "Support".into());
            session
        };
        let mut moved = new_session("moved-category-root");
        writer.save_session(&moved).await?;
        writer
            .save_session(&new_session("kept-category-root"))
            .await?;

        let peer = SessionStoreV2::new(home.path().to_owned()).await?;
        let one = BTreeMap::from([("Support".to_owned(), 1)]);
        assert_eq!(
            peer.project_session_category_counts(&left).await,
            BTreeMap::from([("Support".to_owned(), 2)])
        );

        moved.set_project_id_meta(right.as_str());
        moved.metadata_version += 1;
        writer.save_runtime_state(&moved).await?;
        assert_eq!(writer.project_session_category_counts(&left).await, one);
        assert_eq!(writer.project_session_category_counts(&right).await, one);

        assert!(writer.delete_session(&moved.id).await?);
        assert!(writer
            .project_session_category_counts(&right)
            .await
            .is_empty());
        peer.refresh_session_list_snapshot().await?;
        assert_eq!(peer.project_session_category_counts(&left).await, one);
        assert!(peer
            .project_session_category_counts(&right)
            .await
            .is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn recovery_candidates_follow_status_changes_and_peer_deletion() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let writer = SessionStoreV2::new(home.path().to_owned()).await?;
        let mut root = Session::new("recovery-root", "model");
        root.set_last_run_status("running");
        writer.save_session(&root).await?;
        let mut child = Session::new_child_of("recovery-child", &root, "model", "fixture");
        child.set_last_run_status("suspended");
        writer.save_session(&child).await?;

        let peer = SessionStoreV2::new(home.path().to_owned()).await?;
        let root_row = (root.id.clone(), None);
        let child_row = (child.id.clone(), Some(root.id.clone()));
        assert_eq!(
            peer.list_sessions_by_run_status("suspended").await?,
            vec![child_row.clone()]
        );

        child.set_last_run_status("running");
        child.metadata_version += 1;
        child.updated_at = Utc::now();
        writer.save_session(&child).await?;
        assert!(writer
            .list_sessions_by_run_status("suspended")
            .await?
            .is_empty());
        let mut running = writer.list_sessions_by_run_status("running").await?;
        running.sort_unstable();
        assert_eq!(running, vec![child_row.clone(), root_row.clone()]);

        writer
            .session_list_index
            .edit_cached(&child.id, |entry| {
                entry.last_run_status = Some("completed".into());
            })
            .await
            .unwrap();
        assert_eq!(
            writer.list_sessions_by_run_status("running").await?,
            vec![root_row.clone()]
        );
        assert_eq!(
            writer.list_sessions_by_run_status("completed").await?,
            vec![child_row]
        );

        assert!(writer.delete_session(&child.id).await?);
        peer.refresh_session_list_snapshot().await?;
        assert!(peer
            .list_sessions_by_run_status("suspended")
            .await?
            .is_empty());
        assert_eq!(
            peer.list_sessions_by_run_status("running").await?,
            vec![root_row]
        );
        Ok(())
    }

    #[tokio::test]
    async fn published_list_and_parent_links_are_available_while_sqlite_is_locked() -> io::Result<()>
    {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let root = Session::new("snapshot-root", "model");
        store.save_session(&root).await?;
        let child = Session::new_child_of("snapshot-child", &root, "model", "fixture");
        store.save_session(&child).await?;

        let _catalog = store.session_list_index.database.connection.lock().await;
        let (entries, links) = tokio::time::timeout(Duration::from_millis(500), async {
            let entries = store.session_list_snapshot().await;
            let links = store
                .session_parent_links([child.id.as_str(), root.id.as_str()])
                .await;
            (entries, links)
        })
        .await
        .map_err(io::Error::other)?;
        assert_eq!(entries.len(), 2);
        assert_eq!(links, vec![(child.id, root.id)]);
        Ok(())
    }

    #[tokio::test]
    async fn checkpoints_and_metadata_edits_leave_the_existing_catalog_row_untouched(
    ) -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let before_create = generation(&store).await?;
        let mut root = Session::new("catalog-root", "model");
        store.save_session(&root).await?;
        assert_eq!(generation(&store).await?, before_create + 1);
        let mut child = Session::new_child_of("catalog-child", &root, "model", "fixture");
        child.add_message(Message::assistant("Retained task result", None));
        child.set_last_run_status("completed");
        store.save_session(&child).await?;
        let after_create = generation(&store).await?;
        assert_eq!(after_create, before_create + 2);
        let payload: String = store
            .session_list_index
            .database
            .run(|state| {
                state
                    .connection
                    .query_row(
                        "SELECT payload FROM index_entries WHERE id = 'catalog-root'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(sql)
            })
            .await?;
        let location: serde_json::Value = serde_json::from_str(&payload)?;
        assert!(location["title"].is_null());
        assert!(location["message_count"].is_null());
        let directory = home.path().join("sessions").join(&root.id);
        assert!(directory
            .join(super::super::session_metadata::FILE_NAME)
            .is_file());
        assert!(directory
            .join("children")
            .join(&child.id)
            .join(super::super::session_metadata::FILE_NAME)
            .is_file());

        store
            .ensure_actor(&root.id)
            .await
            .map_err(io::Error::other)?;
        store.fail_index_publication(true).await?;
        for turn in 0..10 {
            root.add_message(Message::user(format!("turn {turn}")));
            store.save_session(&root).await?;
        }

        let main_path = directory.join("session.json");
        let runtime_path = directory.join("runtime.json");
        let main = tokio::fs::read(&main_path).await?;
        let runtime = tokio::fs::read(&runtime_path).await?;
        let mut renamed = store.load_session(&root.id).await?.unwrap();
        renamed.title = "Independent title file".into();
        renamed.title_generated = true;
        renamed.title_version += 1;
        renamed.metadata_version += 1;
        renamed.updated_at = Utc::now();
        let committed = store
            .save_presentation_metadata_committed(&renamed, SessionPresentationMutation::Title)
            .await?;
        store
            .validate_presentation_metadata_observations(&committed)
            .await?;
        assert_eq!(tokio::fs::read(&main_path).await?, main);
        assert_eq!(tokio::fs::read(&runtime_path).await?, runtime);
        assert_eq!(generation(&store).await?, after_create);
        assert_eq!(
            store.get_index_entry(&root.id).await.unwrap().title,
            renamed.title
        );
        store.fail_index_publication(false).await?;
        store.flush_search_index().await;
        drop(store);

        let reopened = SessionStoreV2::new(home.path().to_owned()).await?;
        let restored = reopened.get_index_entry(&root.id).await.unwrap();
        assert_eq!(restored.title, renamed.title);
        assert_eq!(restored.message_count, 10);
        let restored_child = reopened.get_index_entry(&child.id).await.unwrap();
        assert_eq!(restored_child.message_count, 1);
        assert_eq!(restored_child.last_run_status.as_deref(), Some("completed"));
        assert_eq!(
            reopened.load_session(&root.id).await?.unwrap().title,
            renamed.title
        );
        assert_eq!(generation(&reopened).await?, after_create);
        Ok(())
    }

    #[tokio::test]
    async fn external_metadata_edit_refreshes_the_existing_reader_without_a_catalog_write(
    ) -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let writer = SessionStoreV2::new(home.path().to_owned()).await?;
        let mut root = Session::new("external-metadata-edit", "model");
        writer.save_session(&root).await?;
        let reader = SessionStoreV2::new(home.path().to_owned()).await?;
        let prepared_mtime = SystemTime::now() - Duration::from_secs(5);
        let initial_generation = generation(&writer).await?;
        root.title = "Updated in another store".into();
        root.title_version += 1;
        root.metadata_version += 1;
        root.title_generated = true;
        root.updated_at = Utc::now();
        writer.save_manual_title(&root).await?;
        // A durable replacement can carry the mtime of a temporary file
        // created before the reader's previous projection.
        let path = home
            .path()
            .join("sessions")
            .join(&root.id)
            .join(super::super::session_metadata::FILE_NAME);
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .set_times(std::fs::FileTimes::new().set_modified(prepared_mtime))?;
        assert_eq!(generation(&writer).await?, initial_generation);
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if reader
                    .list_index_entries()
                    .await
                    .iter()
                    .any(|entry| entry.title == root.title)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .map_err(io::Error::other)?;
        Ok(())
    }

    #[tokio::test]
    async fn partial_hint_edit_refreshes_a_peer_title_without_catalog_writes() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let writer = SessionStoreV2::new(home.path().to_owned()).await?;
        let mut root = Session::new("peer-title-before-hint", "model");
        writer.save_session(&root).await?;
        let reader = SessionStoreV2::new(home.path().to_owned()).await?;
        let initial = reader.list_index_entries().await;
        assert_eq!(initial[0].title, root.title);
        let initial_generation = generation(&writer).await?;
        let older_read = SystemTime::now();

        root.title = "Title committed by the peer".into();
        root.title_version += 1;
        root.metadata_version += 1;
        root.title_generated = true;
        root.updated_at = Utc::now();
        writer.save_manual_title(&root).await?;

        {
            let _writer = reader.acquire_session_maintenance_lock(&root.id).await?;
            reader
                .mark_material_notification_hint(&root.id, root.created_at, "new-receipt")
                .await?;
        }
        assert!(reader
            .session_list_index
            .publish_existing(initial[0].clone(), true, older_read, false)
            .await
            .is_none());
        reader
            .session_list_index
            .finish_projection_attempt(&initial[0], older_read)
            .await;
        assert_eq!(
            reader
                .get_index_entry(&root.id)
                .await
                .unwrap()
                .material_notification_hint
                .as_deref(),
            Some("new-receipt")
        );
        let entries = reader.list_index_entries().await;
        assert_eq!(entries[0].title, root.title);
        assert_eq!(
            entries[0].material_notification_hint.as_deref(),
            Some("new-receipt")
        );
        assert_eq!(generation(&writer).await?, initial_generation);
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_sqlite_index_recovers_sessions_and_preserves_the_damaged_file(
    ) -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path();
        let session = Session::new("sqlite-index-recovery", "model");
        {
            let store = SessionStoreV2::new(path.to_owned()).await?;
            store.save_session(&session).await?;
            store.export_session_index().await?;
            store.flush_search_index().await;
        }

        let damaged = b"invalid SQLite database".repeat(8);
        std::fs::write(path.join(DATABASE_FILE), &damaged)?;
        std::fs::write(
            path.join("sessions.json"),
            serde_json::to_vec(&SessionsIndex::empty())?,
        )?;

        let recovered = SessionStoreV2::new(path.to_owned()).await?;
        assert!(recovered.get_index_entry(&session.id).await.is_some());
        assert!(recovered.load_session(&session.id).await?.is_some());
        let exported: SessionsIndex =
            serde_json::from_slice(&std::fs::read(recovered.index_path())?)?;
        assert!(exported.sessions.contains_key(&session.id));

        let archive = std::fs::read_dir(path)?
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .find(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("sessions-index.sqlite3.corrupt.")
            })
            .expect("damaged database archive");
        let mut attempts = std::fs::read_dir(archive.path())?;
        let backup = attempts
            .next()
            .expect("original damaged database attempt")?;
        assert_eq!(std::fs::read(backup.path().join(DATABASE_FILE))?, damaged);
        assert!(!path.join(RECOVERY_DIRECTORY).exists());
        recovered.flush_search_index().await;
        Ok(())
    }

    #[tokio::test]
    async fn directory_catalog_ranges_cover_large_retained_child_sets() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let (index, cache, _) = SessionListIndex::open(home.path()).await?;
        index
            .test_sql(
                "BEGIN;
                 WITH RECURSIVE child(number) AS (
                     VALUES(0)
                     UNION ALL SELECT number + 1 FROM child WHERE number < 49999
                 ), location(id) AS (
                     SELECT printf('retained-child-%05d', number) FROM child
                 )
                 INSERT INTO index_entries (id, payload)
                 SELECT id, json_object(
                     'id', id, 'kind', 'child',
                     'rel_path', 'sessions/retained-root/children/' || id,
                     'root_session_id', 'retained-root',
                     'parent_session_id', 'retained-root',
                     'spawn_depth', 1, 'created_at', '2026-01-01T00:00:00Z'
                 ) FROM location;
                 UPDATE index_metadata SET generation = generation + 1 WHERE id = 1;
                 COMMIT;",
            )
            .await?;

        let first = index.ordered_ids_after("", 64).await?;
        assert_eq!(
            first,
            (0..64)
                .map(|number| format!("retained-child-{number:05}"))
                .collect::<Vec<_>>()
        );
        let last = index.ordered_ids_after("retained-child-49997", 64).await?;
        assert_eq!(last, ["retained-child-49998", "retained-child-49999"]);
        assert_eq!(
            index.ordered_id_bounds().await?.1.as_deref(),
            Some("retained-child-49999")
        );
        assert!(index
            .ordered_ids_after("retained-child-49999", 64)
            .await?
            .is_empty());
        assert!(cache.read().await.sessions.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn pending_sqlite_recovery_waits_for_the_live_database_handle() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path();
        let (live, _, _) = SessionListIndex::open(path).await?;
        std::fs::create_dir(path.join(RECOVERY_DIRECTORY))?;

        let error = SessionListIndex::open(path)
            .await
            .expect_err("a live handle must prevent database relocation");
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(path.join(DATABASE_FILE).is_file());

        drop(live);
        let (_, _, rebuild) = SessionListIndex::open(path).await?;
        assert!(rebuild);
        assert!(!path.join(RECOVERY_DIRECTORY).exists());
        Ok(())
    }
}
