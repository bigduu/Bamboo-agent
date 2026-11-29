//! SQLite authority for the derived V2 session list. The JSON file is an idle
//! snapshot for readers that consume the legacy index format.
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use tokio::sync::{mpsc, Mutex, RwLock};

use super::{
    durable_atomic_write_blocking, lock_index_file_exclusive_at, SessionIndexEntry, SessionsIndex,
    SESSIONS_INDEX_VERSION,
};

const SNAPSHOT_IDLE: Duration = Duration::from_secs(5);
const SCHEMA_VERSION: u32 = 1;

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
}

#[derive(Debug)]
struct DatabaseState {
    connection: Connection,
    cached_generation: i64,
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
    Entry(String, Option<SessionIndexEntry>),
    Snapshot(SessionsIndex),
}

enum Export {
    Clean,
    Busy,
    Snapshot(i64, SessionsIndex),
}

fn sql(error: rusqlite::Error) -> io::Error {
    io::Error::other(format!("session list SQLite index: {error}"))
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
        sessions.insert(id, serde_json::from_str(&payload)?);
    }
    Ok(SessionsIndex {
        version: header.version,
        updated_at: header.updated_at,
        rebuild_in_progress: header.rebuild_in_progress,
        sessions,
    })
}

fn load_entry(connection: &Connection, id: &str) -> io::Result<Option<SessionIndexEntry>> {
    let payload: Option<String> = connection
        .prepare_cached("SELECT payload FROM index_entries WHERE id = ?1")
        .map_err(sql)?
        .query_row([id], |row| row.get(0))
        .optional()
        .map_err(sql)?;
    payload
        .map(|payload| serde_json::from_str(&payload).map_err(Into::into))
        .transpose()
}

fn write_entry(connection: &Connection, id: &str, entry: &SessionIndexEntry) -> io::Result<()> {
    connection
        .prepare_cached(
            "INSERT INTO index_entries (id, payload) VALUES (?1, ?2)
             ON CONFLICT(id) DO UPDATE SET payload = excluded.payload
             WHERE index_entries.payload <> excluded.payload",
        )
        .map_err(sql)?
        .execute(params![id, serde_json::to_string(entry)?])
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
                Ok((
                    SessionsIndex {
                        version: 0,
                        rebuild_in_progress: true,
                        ..SessionsIndex::empty()
                    },
                    false,
                ))
            }
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            Ok((SessionsIndex::empty(), false))
        }
        Err(error) => Err(error),
    }
}

fn open_database(directory: &Path) -> io::Result<(DatabaseState, SessionsIndex)> {
    let mut connection = Connection::open(directory.join("sessions-index.sqlite3")).map_err(sql)?;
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
        let (index, exported) = import_legacy(directory)?;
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
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)
        .map_err(sql)?;
    tx.commit().map_err(sql)?;
    Ok((
        DatabaseState {
            connection,
            cached_generation: generation,
        },
        index,
    ))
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
        let export = self
            .run(move |state| {
                let tx = state.connection.transaction().map_err(sql)?;
                let current = header(&tx)?;
                if !missing && current.generation == current.exported_generation {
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
                let index = load_snapshot(&tx, &current)?;
                Ok(Export::Snapshot(current.generation, index))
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
                    "UPDATE index_metadata SET exported_generation = MAX(exported_generation, ?1)
                 WHERE id = 1",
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
            open_database(&home)
        })
        .await
        .map_err(io::Error::other)??;
        let needs_rebuild = index.rebuild_in_progress || index.version < SESSIONS_INDEX_VERSION;
        let cache = Arc::new(RwLock::new(index));
        let database = Arc::new(Database {
            connection: Arc::new(Mutex::new(connection)),
            directory: directory.to_owned(),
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

    #[cfg(test)]
    pub async fn test_sql(&self, sql_text: &'static str) -> io::Result<()> {
        self.database
            .run(move |state| state.connection.execute_batch(sql_text).map_err(sql))
            .await
    }

    pub async fn refresh(&self) -> io::Result<()> {
        let cache = self.cache.clone();
        self.database
            .run(move |state| {
                let tx = state.connection.transaction().map_err(sql)?;
                let current = header(&tx)?;
                if current.generation != state.cached_generation {
                    let index = load_snapshot(&tx, &current)?;
                    *cache.blocking_write() = index;
                    state.cached_generation = current.generation;
                }
                Ok(())
            })
            .await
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
        self.write(guards, move |tx, _| {
            let mut entry = load_entry(tx, &id)?;
            let result = edit(&mut entry)?;
            if let Some(entry) = &entry {
                write_entry(tx, &id, entry)?;
            } else {
                tx.prepare_cached("DELETE FROM index_entries WHERE id = ?1")
                    .map_err(sql)?
                    .execute([&id])
                    .map_err(sql)?;
            }
            Ok((result, Change::Entry(id, entry)))
        })
        .await
    }

    pub async fn edit<T: Send + 'static>(
        &self,
        edit: impl FnOnce(&mut SessionsIndex) -> io::Result<T> + Send + 'static,
    ) -> io::Result<Write<T>> {
        self.write(None, move |tx, current| {
            let mut index = load_snapshot(tx, current)?;
            let old_ids: Vec<_> = index.sessions.keys().cloned().collect();
            let result = edit(&mut index)?;
            for id in old_ids {
                if !index.sessions.contains_key(&id) {
                    tx.prepare_cached("DELETE FROM index_entries WHERE id = ?1")
                        .map_err(sql)?
                        .execute([id])
                        .map_err(sql)?;
                }
            }
            for (id, entry) in &index.sessions {
                write_entry(tx, id, entry)?;
            }
            Ok((result, Change::Snapshot(index)))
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
                let (result, mut change) = operation(&tx, &current)?;
                current.generation += 1;
                current.updated_at = Utc::now();
                if let Change::Snapshot(index) = &change {
                    current.version = index.version;
                    current.rebuild_in_progress = index.rebuild_in_progress;
                }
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
                if needs_refresh && matches!(change, Change::Entry(..)) {
                    change = Change::Snapshot(load_snapshot(&tx, &current)?);
                }
                tx.commit().map_err(sql)?;
                let hold = held.elapsed();

                // Commit and the local projection publish in the same owned job,
                // so cancellation of the waiting caller cannot leave stale cache.
                let mut index = cache.blocking_write();
                match change {
                    Change::Entry(id, Some(entry)) => {
                        index.sessions.insert(id, entry);
                    }
                    Change::Entry(id, None) => {
                        index.sessions.remove(&id);
                    }
                    Change::Snapshot(snapshot) => *index = snapshot,
                }
                index.updated_at = current.updated_at;
                state.cached_generation = current.generation;
                let _ = changed.try_send(());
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
