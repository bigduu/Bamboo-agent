use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rusqlite::functions::FunctionFlags;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use tokio::task;

use bamboo_domain::{Role, Session, SessionKind};

mod delta;
#[cfg(test)]
mod incremental_tests;
mod schema;
mod visible;

pub use visible::{visible_message_preview, VisibleMessageSearchCandidate};

const INDEX_RECENT_DAYS: i64 = 7;
const PURGE_OLDER_THAN_DAYS: i64 = 10;
const VACUUM_MIN_DB_BYTES: u64 = 256 * 1024 * 1024;
const VACUUM_MIN_PURGED_ROWS: usize = 500;
const MAX_CJK_BIGRAMS_PER_TEXT: usize = 131_072;
const MAX_LITERAL_TRIGRAMS_PER_TEXT: usize = 131_072;
const CJK_PROJECTION_TRUNCATED_TOKEN: &str = "bamboo_cjk_projection_truncated";
const LITERAL_PROJECTION_TRUNCATED_TOKEN: &str = "bamboo_literal_projection_truncated";
const SESSION_MATCH_CLASS_FUNCTION: &str = "bamboo_session_match_class";

/// How long a contended writer waits for the lock before giving up with
/// `SQLITE_BUSY`. SQLite's default is `0` (fail immediately); a non-zero
/// `busy_timeout` makes writers block-and-retry, which matters here because
/// `upsert_session_db` holds the write lock across a `BEGIN IMMEDIATE`
/// transaction while a concurrent indexer/pruner may also be writing. #357.
const SQLITE_BUSY_TIMEOUT_MS: u64 = 5000;

fn to_io_error(message: impl Into<String>) -> std::io::Error {
    std::io::Error::other(message.into())
}

/// Apply the search index's busy timeout and NORMAL synchronization policy.
///
/// Both settings are per connection, so all readers and writers must open via
/// this helper. WAL remains a persistent database setting applied by init_db.
fn open_db(db_path: &Path) -> std::io::Result<Connection> {
    let conn =
        Connection::open(db_path).map_err(|e| to_io_error(format!("sqlite open failed: {e}")))?;
    conn.busy_timeout(std::time::Duration::from_millis(SQLITE_BUSY_TIMEOUT_MS))
        .map_err(|e| to_io_error(format!("sqlite busy_timeout failed: {e}")))?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(|e| to_io_error(format!("sqlite pragma synchronous failed: {e}")))?;
    register_message_matcher(&conn)?;
    Ok(conn)
}

pub(super) fn register_message_matcher(conn: &Connection) -> std::io::Result<()> {
    conn.create_scalar_function(
        SESSION_MATCH_CLASS_FUNCTION,
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |context| {
            let content = context.get::<String>(0)?;
            let query = context.get::<String>(1)?;
            Ok(session_content_match_class(&content, &query))
        },
    )
    .map_err(|e| to_io_error(format!("sqlite register search matcher failed: {e}")))
}

#[derive(Debug, Clone)]
pub struct SessionSearchIndex {
    db_path: PathBuf,
}

struct SearchSourceRevision {
    path: PathBuf,
    expected: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionSearchMatch {
    pub match_type: String,
    pub session_id: String,
    pub session_title: String,
    pub session_kind: String,
    pub root_session_id: String,
    pub parent_session_id: Option<String>,
    pub pinned: bool,
    pub updated_at: DateTime<Utc>,
    pub rank: f64,
    pub message_id: Option<String>,
    pub message_index: Option<usize>,
    pub role: Option<String>,
    pub content_preview: Option<String>,
}

/// One bounded message hit from an exact Session-scoped history search.
#[derive(Debug, Clone, Serialize)]
pub struct SessionMessageSearchMatch {
    pub message_id: String,
    pub message_index: usize,
    pub role: String,
    pub created_at: DateTime<Utc>,
    pub compressed: bool,
    pub content_len: usize,
    pub content_preview: String,
    pub match_source: String,
    pub rank: Option<f64>,
}

/// Results and backend provenance for an exact Session-scoped message search.
#[derive(Debug, Clone, Serialize)]
pub struct SessionMessageSearchPage {
    pub matches: Vec<SessionMessageSearchMatch>,
    pub fts_match_count: usize,
    pub used_literal_fallback: bool,
    pub query_backend: String,
    pub results_complete: bool,
    pub indexed_source_revision: Option<String>,
    pub indexed_updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompressedMessageCacheRow {
    pub message_id: String,
    pub message_index: usize,
    pub role: String,
    pub created_at: DateTime<Utc>,
    pub content: String,
    pub content_len: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionCompressedCacheSnapshot {
    pub session_id: String,
    pub summary: Option<String>,
    pub total_compressed_messages: usize,
    pub offset: usize,
    pub limit: usize,
    pub messages: Vec<CompressedMessageCacheRow>,
}

impl SessionSearchIndex {
    pub fn new(db_path: impl AsRef<Path>) -> Self {
        Self {
            db_path: db_path.as_ref().to_path_buf(),
        }
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub async fn init(&self) -> std::io::Result<()> {
        let db_path = self.db_path.clone();
        task::spawn_blocking(move || init_db(&db_path))
            .await
            .map_err(|error| to_io_error(format!("session search init join error: {error}")))?
    }

    pub async fn upsert_session(&self, session: &Session) -> std::io::Result<()> {
        let db_path = self.db_path.clone();
        let session = session.clone();
        task::spawn_blocking(move || upsert_session_db(&db_path, &session, None).map(|_| ()))
            .await
            .map_err(|error| to_io_error(format!("session search upsert join error: {error}")))?
    }

    pub(crate) async fn upsert_session_if_current(
        &self,
        session: Arc<Session>,
        revision_path: &Path,
        expected_revision: &str,
    ) -> std::io::Result<()> {
        let db_path = self.db_path.clone();
        let revision = SearchSourceRevision {
            path: revision_path.to_path_buf(),
            expected: expected_revision.to_string(),
        };
        task::spawn_blocking(move || {
            upsert_session_db(&db_path, &session, Some(&revision)).map(|_| ())
        })
        .await
        .map_err(|error| {
            to_io_error(format!("guarded session search upsert join error: {error}"))
        })?
    }

    pub async fn delete_session(&self, session_id: &str) -> std::io::Result<()> {
        let db_path = self.db_path.clone();
        let session_id = session_id.to_string();
        task::spawn_blocking(move || delete_session_db(&db_path, &session_id, None))
            .await
            .map_err(|error| to_io_error(format!("session search delete join error: {error}")))?
    }

    pub(crate) async fn delete_session_if_source_missing(
        &self,
        session_id: &str,
        revision_path: &Path,
    ) -> std::io::Result<()> {
        let db_path = self.db_path.clone();
        let session_id = session_id.to_string();
        let revision_path = revision_path.to_path_buf();
        task::spawn_blocking(move || delete_session_db(&db_path, &session_id, Some(&revision_path)))
            .await
            .map_err(|error| {
                to_io_error(format!("guarded session search delete join error: {error}"))
            })?
    }

    pub async fn prune_stale_sessions(&self) -> std::io::Result<usize> {
        let db_path = self.db_path.clone();
        task::spawn_blocking(move || prune_stale_sessions_db(&db_path))
            .await
            .map_err(|error| to_io_error(format!("session search prune join error: {error}")))?
    }

    pub async fn maybe_vacuum_if_needed(&self, purged_rows: usize) -> std::io::Result<bool> {
        let db_path = self.db_path.clone();
        task::spawn_blocking(move || maybe_vacuum_db(&db_path, purged_rows))
            .await
            .map_err(|error| to_io_error(format!("session search vacuum join error: {error}")))?
    }

    pub async fn search(
        &self,
        query: &str,
        limit: usize,
    ) -> std::io::Result<Vec<SessionSearchMatch>> {
        let db_path = self.db_path.clone();
        let query = query.to_string();
        let limit = limit.min(200);
        task::spawn_blocking(move || search_db(&db_path, &query, limit))
            .await
            .map_err(|error| to_io_error(format!("session search query join error: {error}")))?
    }

    /// Select visible user and assistant message candidates within a
    /// caller-selected corpus. The Host validates candidates against storage.
    pub async fn search_visible_message_candidates(
        &self,
        query: String,
        allowed_sessions: HashSet<String>,
        limit: usize,
    ) -> std::io::Result<Vec<VisibleMessageSearchCandidate>> {
        let db_path = self.db_path.clone();
        task::spawn_blocking(move || visible::search(&db_path, &query, allowed_sessions, limit))
            .await
            .map_err(|error| to_io_error(format!("visible message search join error: {error}")))?
    }

    /// Search message content in exactly one Session.
    ///
    /// `before_message_index` is an exclusive transcript boundary supplied by
    /// the caller so the currently executing search call cannot match itself.
    /// `excluded_message_ids` removes prior generated self-history calls and
    /// results. Neither filter changes the indexed or durable Session state.
    pub async fn search_messages_in_session(
        &self,
        session_id: &str,
        query: &str,
        before_message_index: usize,
        excluded_message_ids: &[String],
        limit: usize,
    ) -> std::io::Result<SessionMessageSearchPage> {
        let session_id = session_id.trim();
        let query = query.trim();
        if session_id.is_empty() || query.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "session_id and query must be non-empty",
            ));
        }
        let db_path = self.db_path.clone();
        let session_id = session_id.to_string();
        let query = query.to_string();
        let excluded_message_ids = excluded_message_ids.to_vec();
        let limit = limit.min(50);
        task::spawn_blocking(move || {
            search_session_messages_db(
                &db_path,
                &session_id,
                &query,
                before_message_index,
                &excluded_message_ids,
                limit,
            )
        })
        .await
        .map_err(|error| {
            to_io_error(format!(
                "session-scoped message search query join error: {error}"
            ))
        })?
    }

    pub async fn read_compressed_cache(
        &self,
        session_id: &str,
        offset: usize,
        limit: usize,
        truncate_chars: usize,
    ) -> std::io::Result<SessionCompressedCacheSnapshot> {
        let db_path = self.db_path.clone();
        let session_id = session_id.to_string();
        let offset = offset.min(1_000_000);
        let limit = limit.min(500);
        let truncate_chars = truncate_chars.min(20_000);
        task::spawn_blocking(move || {
            read_compressed_cache_db(&db_path, &session_id, offset, limit, truncate_chars)
        })
        .await
        .map_err(|error| {
            to_io_error(format!("session compressed cache read join error: {error}"))
        })?
    }
}

pub fn should_index_session(updated_at: DateTime<Utc>) -> bool {
    updated_at >= Utc::now() - Duration::days(INDEX_RECENT_DAYS)
}

pub fn should_purge_session(updated_at: DateTime<Utc>) -> bool {
    updated_at < Utc::now() - Duration::days(PURGE_OLDER_THAN_DAYS)
}

fn init_db(db_path: &Path) -> std::io::Result<()> {
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut conn = open_db(db_path)?;
    conn.pragma_update(None, "journal_mode", "WAL")
        .map_err(|e| to_io_error(format!("sqlite pragma journal_mode failed: {e}")))?;
    schema::initialize(&mut conn)
}

fn upsert_session_db(
    db_path: &Path,
    session: &Session,
    source_revision: Option<&SearchSourceRevision>,
) -> std::io::Result<delta::Changes> {
    let conn = open_db(db_path)?;
    conn.execute_batch("BEGIN IMMEDIATE TRANSACTION;")
        .map_err(|e| to_io_error(format!("sqlite begin transaction failed: {e}")))?;

    let result = (|| {
        if let Some(source_revision) = source_revision {
            match std::fs::read_to_string(&source_revision.path) {
                Ok(current) if current.trim() == source_revision.expected => {}
                Ok(_) => {
                    conn.execute_batch("COMMIT;").map_err(|e| {
                        to_io_error(format!("sqlite commit superseded no-op failed: {e}"))
                    })?;
                    return Ok(delta::Changes::default());
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    conn.execute_batch("COMMIT;").map_err(|e| {
                        to_io_error(format!("sqlite commit deleted-source no-op failed: {e}"))
                    })?;
                    return Ok(delta::Changes::default());
                }
                Err(error) => return Err(error),
            }
        }

        let indexed_updated_at = conn
            .query_row(
                "SELECT updated_at FROM sessions_search WHERE session_id = ?1",
                params![session.id],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(|e| to_io_error(format!("sqlite read indexed revision failed: {e}")))?
            .and_then(|value| {
                DateTime::parse_from_rfc3339(&value)
                    .ok()
                    .map(|value| value.with_timezone(&Utc))
            });
        if indexed_updated_at.is_some_and(|updated_at| updated_at > session.updated_at) {
            conn.execute_batch("COMMIT;")
                .map_err(|e| to_io_error(format!("sqlite commit stale no-op failed: {e}")))?;
            return Ok(delta::Changes::default());
        }

        if !should_index_session(session.updated_at) {
            delete_session_rows(&conn, &session.id)?;
            conn.execute_batch("COMMIT;")
                .map_err(|e| to_io_error(format!("sqlite commit expiry delete failed: {e}")))?;
            return Ok(delta::Changes::default());
        }

        let indexed_source_revision = source_revision.map(|revision| revision.expected.as_str());
        let changes = delta::sync_session(&conn, session, indexed_source_revision)
            .map_err(|e| to_io_error(format!("sqlite synchronize session search failed: {e}")))?;

        conn.execute_batch("COMMIT;")
            .map_err(|e| to_io_error(format!("sqlite commit failed: {e}")))?;
        Ok(changes)
    })();

    if result.is_err() {
        let _ = conn.execute_batch("ROLLBACK;");
    }
    result
}

fn delete_session_db(
    db_path: &Path,
    session_id: &str,
    required_missing_revision: Option<&Path>,
) -> std::io::Result<()> {
    let conn = open_db(db_path)?;
    conn.execute_batch("BEGIN IMMEDIATE TRANSACTION;")
        .map_err(|e| to_io_error(format!("sqlite begin delete transaction failed: {e}")))?;
    let result = (|| {
        if let Some(revision_path) = required_missing_revision {
            match std::fs::metadata(revision_path) {
                Ok(_) => {
                    conn.execute_batch("COMMIT;").map_err(|e| {
                        to_io_error(format!("sqlite commit recreated-source no-op failed: {e}"))
                    })?;
                    return Ok(());
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        delete_session_rows(&conn, session_id)?;
        conn.execute_batch("COMMIT;")
            .map_err(|e| to_io_error(format!("sqlite commit delete failed: {e}")))?;
        Ok(())
    })();
    if result.is_err() {
        let _ = conn.execute_batch("ROLLBACK;");
    }
    result
}

fn delete_session_rows(conn: &Connection, session_id: &str) -> std::io::Result<()> {
    delta::delete_session(conn, session_id)
        .map_err(|e| to_io_error(format!("sqlite delete session search rows failed: {e}")))
}

fn prune_stale_sessions_db(db_path: &Path) -> std::io::Result<usize> {
    let conn = open_db(db_path)?;
    let cutoff = (Utc::now() - Duration::days(PURGE_OLDER_THAN_DAYS)).to_rfc3339();
    let mut stmt = conn
        .prepare("SELECT session_id FROM sessions_search WHERE updated_at < ?1")
        .map_err(|e| to_io_error(format!("sqlite prepare prune query failed: {e}")))?;
    let ids = stmt
        .query_map(params![cutoff], |row| row.get::<_, String>(0))
        .map_err(|e| to_io_error(format!("sqlite run prune query failed: {e}")))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| to_io_error(format!("sqlite read prune rows failed: {e}")))?;
    let count = ids.len();
    for id in ids {
        delete_session_db(db_path, &id, None)?;
    }
    Ok(count)
}

fn maybe_vacuum_db(db_path: &Path, purged_rows: usize) -> std::io::Result<bool> {
    if purged_rows < VACUUM_MIN_PURGED_ROWS {
        return Ok(false);
    }
    let size_bytes = std::fs::metadata(db_path)
        .map(|meta| meta.len())
        .unwrap_or(0);
    if size_bytes < VACUUM_MIN_DB_BYTES {
        return Ok(false);
    }

    let conn = open_db(db_path)?;
    conn.execute_batch("VACUUM;")
        .map_err(|e| to_io_error(format!("sqlite vacuum failed: {e}")))?;
    Ok(true)
}

// Keep the bm25 score columns, but order by the qualified hidden rank so
// SQLite can consume FTS5 results in rank order without a temporary sort.
const SESSION_SEARCH_SQL: &str = r#"
SELECT
    session_id,
    title,
    summary,
    bm25(sessions_search_fts) AS rank,
    snippet(sessions_search_fts, 1, '[', ']', '...', 24) AS snippet
FROM sessions_search_fts
WHERE sessions_search_fts MATCH ?1
ORDER BY sessions_search_fts.rank
LIMIT ?2
"#;

const MESSAGE_SEARCH_SQL: &str = r#"
SELECT
    s.session_id,
    s.title,
    s.kind,
    s.root_session_id,
    s.parent_session_id,
    s.pinned,
    s.updated_at,
    bm25(session_messages_search_fts) AS rank,
    m.message_id,
    m.message_index,
    m.role,
    snippet(session_messages_search_fts, 4, '[', ']', '...', 24) AS snippet
FROM session_messages_search_fts
JOIN sessions_search s ON s.session_id = session_messages_search_fts.session_id
JOIN session_messages_search m
  ON m.session_id = session_messages_search_fts.session_id
 AND m.message_id = session_messages_search_fts.message_id
WHERE session_messages_search_fts MATCH ?1
ORDER BY session_messages_search_fts.rank
LIMIT ?2
"#;

// Restrict each FTS scan to the rowid range of the relevant messages. Use one
// canonical content-only FTS cursor to reuse BM25 corpus statistics across the
// candidate rows. Helper-only substring hits retain a NULL rank.
const SESSION_MESSAGE_SEARCH_SQL: &str = r#"
WITH session_rowids AS MATERIALIZED (
    SELECT min(search_rowid) AS first_row, max(search_rowid) AS last_row
    FROM session_messages_search
    WHERE session_id = ?2 AND message_index < ?3 AND history_search_artifact = 0
), candidates AS MATERIALIZED (
    SELECT m.search_rowid, bamboo_session_match_class(m.content, ?4) AS match_class
    FROM session_messages_current_search_fts
    JOIN session_messages_search m
      ON m.session_id = session_messages_current_search_fts.session_id
     AND m.message_id = session_messages_current_search_fts.message_id
    WHERE session_messages_current_search_fts MATCH ?1
      AND session_messages_current_search_fts.rowid BETWEEN
          (SELECT first_row FROM session_rowids) AND (SELECT last_row FROM session_rowids)
      AND m.session_id = ?2
      AND m.message_index < ?3
      AND m.history_search_artifact = 0
      AND bamboo_session_match_class(m.content, ?4) > 0
), candidate_rowids AS MATERIALIZED (
    SELECT min(search_rowid) AS first_row, max(search_rowid) AS last_row FROM candidates
), canonical_ranks AS MATERIALIZED (
    SELECT session_messages_search_fts.rowid AS search_rowid,
           bm25(session_messages_search_fts) AS rank
    FROM session_messages_search_fts
    CROSS JOIN candidates
    WHERE session_messages_search_fts MATCH ?6
      AND session_messages_search_fts.rowid BETWEEN
          (SELECT first_row FROM candidate_rowids) AND (SELECT last_row FROM candidate_rowids)
      AND candidates.search_rowid = session_messages_search_fts.rowid
)
SELECT m.message_id, m.message_index, m.role, canonical_ranks.rank, m.content, m.compressed,
       m.created_at, length(m.content) AS content_len, candidates.match_class
FROM candidates
JOIN session_messages_search m ON m.search_rowid = candidates.search_rowid
LEFT JOIN canonical_ranks ON canonical_ranks.search_rowid = candidates.search_rowid
ORDER BY candidates.match_class DESC, canonical_ranks.rank IS NULL,
         canonical_ranks.rank, m.message_index DESC
LIMIT ?5
"#;

const SESSION_MESSAGE_LITERAL_SEARCH_SQL: &str = r#"
SELECT
    message_id,
    message_index,
    role,
    content,
    compressed,
    created_at,
    length(content) AS content_len
FROM session_messages_search
WHERE session_id = ?1
  AND message_index < ?2
  AND history_search_artifact = 0
  AND bamboo_session_match_class(content, ?3) > 0
ORDER BY bamboo_session_match_class(content, ?3) DESC, message_index DESC
LIMIT ?4
"#;

fn search_db(
    db_path: &Path,
    query: &str,
    limit: usize,
) -> std::io::Result<Vec<SessionSearchMatch>> {
    let conn = open_db(db_path)?;
    let fts_query = build_fts_query(query);
    let mut matches = Vec::new();

    let mut session_stmt = conn
        .prepare(SESSION_SEARCH_SQL)
        .map_err(|e| to_io_error(format!("sqlite prepare session search failed: {e}")))?;
    let session_rows = session_stmt
        .query_map(params![fts_query, limit as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, f64>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })
        .map_err(|e| to_io_error(format!("sqlite run session search failed: {e}")))?;
    for row in session_rows {
        let (session_id, title, rank, snippet) =
            row.map_err(|e| to_io_error(format!("sqlite read session match failed: {e}")))?;
        if let Some(meta) = conn
            .query_row(
                r#"
                SELECT kind, root_session_id, parent_session_id, pinned, updated_at
                FROM sessions_search
                WHERE session_id = ?1
                "#,
                params![session_id],
                |row| {
                    let updated_at_raw: String = row.get(4)?;
                    let updated_at = chrono::DateTime::parse_from_rfc3339(&updated_at_raw)
                        .map(|dt| dt.with_timezone(&Utc))
                        .map_err(|error| {
                            rusqlite::Error::FromSqlConversionFailure(
                                4,
                                rusqlite::types::Type::Text,
                                Box::new(error),
                            )
                        })?;
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, i64>(3)? != 0,
                        updated_at,
                    ))
                },
            )
            .optional()
            .map_err(|e| to_io_error(format!("sqlite lookup session metadata failed: {e}")))?
        {
            matches.push(SessionSearchMatch {
                match_type: "session".to_string(),
                session_id,
                session_title: title,
                session_kind: meta.0,
                root_session_id: meta.1,
                parent_session_id: meta.2,
                pinned: meta.3,
                updated_at: meta.4,
                rank,
                message_id: None,
                message_index: None,
                role: None,
                content_preview: snippet,
            });
        }
    }

    if matches.len() < limit {
        let remaining = limit - matches.len();
        let mut message_stmt = conn
            .prepare(MESSAGE_SEARCH_SQL)
            .map_err(|e| to_io_error(format!("sqlite prepare message search failed: {e}")))?;
        let message_rows = message_stmt
            .query_map(
                params![build_message_fts_query(query), remaining as i64],
                |row| {
                    let updated_at_raw: String = row.get(6)?;
                    let updated_at = chrono::DateTime::parse_from_rfc3339(&updated_at_raw)
                        .map(|dt| dt.with_timezone(&Utc))
                        .map_err(|error| {
                            rusqlite::Error::FromSqlConversionFailure(
                                6,
                                rusqlite::types::Type::Text,
                                Box::new(error),
                            )
                        })?;
                    Ok(SessionSearchMatch {
                        match_type: "message".to_string(),
                        session_id: row.get(0)?,
                        session_title: row.get(1)?,
                        session_kind: row.get(2)?,
                        root_session_id: row.get(3)?,
                        parent_session_id: row.get(4)?,
                        pinned: row.get::<_, i64>(5)? != 0,
                        updated_at,
                        rank: row.get::<_, f64>(7)?,
                        message_id: row.get(8)?,
                        message_index: row.get::<_, i64>(9).ok().map(|value| value as usize),
                        role: row.get(10)?,
                        content_preview: row.get::<_, Option<String>>(11)?,
                    })
                },
            )
            .map_err(|e| to_io_error(format!("sqlite run message search failed: {e}")))?;
        for row in message_rows {
            matches.push(
                row.map_err(|e| to_io_error(format!("sqlite read message match failed: {e}")))?,
            );
        }
    }

    Ok(matches)
}

#[derive(Debug)]
struct SessionMessageQueryPlan {
    fts_query: Option<String>,
    fts_match_source: &'static str,
    has_literal_trigrams: bool,
    needs_literal_fallback: bool,
}

fn is_cjk_scalar(character: char) -> bool {
    matches!(
        character as u32,
        0x3400..=0x4DBF
            | 0x4E00..=0x9FFF
            | 0xF900..=0xFAFF
            | 0x20000..=0x2EBEF
            | 0x30000..=0x323AF
            | 0x3040..=0x309F
            | 0x30A0..=0x30FF
            | 0x31F0..=0x31FF
            | 0xFF66..=0xFF9D
            | 0x1100..=0x11FF
            | 0x3130..=0x318F
            | 0xA960..=0xA97F
            | 0xAC00..=0xD7AF
            | 0xD7B0..=0xD7FF
    )
}

/// Build the deterministic document/query projection stored in the dedicated
/// CJK FTS column. Punctuation and non-CJK scalars terminate a run, so grams
/// never bridge lexical boundaries. The cap bounds derived amplification for
/// pathological messages without changing canonical content.
pub(super) fn cjk_bigram_projection(value: &str) -> String {
    if value.is_ascii() {
        return String::new();
    }
    let mut projection = String::new();
    let mut previous = None;
    let mut emitted = 0usize;
    for character in value.chars() {
        if !is_cjk_scalar(character) {
            previous = None;
            continue;
        }
        if let Some(previous) = previous {
            if emitted > 0 {
                projection.push(' ');
            }
            projection.push(previous);
            projection.push(character);
            emitted += 1;
            if emitted == MAX_CJK_BIGRAMS_PER_TEXT {
                projection.push(' ');
                projection.push_str(CJK_PROJECTION_TRUNCATED_TOKEN);
                break;
            }
        }
        previous = Some(character);
    }
    projection
}

/// Project non-CJK alphanumeric runs into overlapping trigrams. Combined with
/// prefix terms, this makes the FTS expression a superset of both branches in
/// `session_content_match_class`: token prefixes and literal infixes. Short
/// runs remain on the explicit literal path instead of adding high-fanout
/// unigram or bigram terms for ordinary Latin text. Rust lowercase mapping is
/// applied before grams are emitted so indexed and query projections agree
/// even for mappings newer than SQLite's unicode61 tables.
pub(super) fn literal_trigram_projection(value: &str) -> String {
    // Each ASCII byte folds to one scalar. At most len - 2 trigrams
    // can be emitted, so leave all possible truncation to the general path.
    if value.len().saturating_sub(2) < MAX_LITERAL_TRIGRAMS_PER_TEXT && value.is_ascii() {
        let mut projection = Vec::new();
        for run in value.as_bytes().split(|byte| !byte.is_ascii_alphanumeric()) {
            for [a, b, c] in run.array_windows::<3>() {
                projection.extend_from_slice(&[
                    a.to_ascii_lowercase(),
                    b.to_ascii_lowercase(),
                    c.to_ascii_lowercase(),
                    b' ',
                ]);
            }
        }
        // Append whole grams in one write, then drop the final separator.
        projection.pop();
        return String::from_utf8(projection).expect("ASCII trigrams are valid UTF-8");
    }

    let mut projection = String::new();
    let mut previous = [None, None];
    let mut emitted = 0usize;
    'input: for character in value.chars() {
        if is_cjk_scalar(character) || !character.is_alphanumeric() {
            previous = [None, None];
            continue;
        }
        for folded in character.to_lowercase() {
            // A lowercase expansion may contain a combining mark. Ignore that
            // derived scalar without splitting the original alphanumeric run;
            // canonical original-content validation still rejects collisions.
            if is_cjk_scalar(folded) || !folded.is_alphanumeric() {
                continue;
            }
            if let [Some(first), Some(second)] = previous {
                if emitted > 0 {
                    projection.push(' ');
                }
                projection.push(first);
                projection.push(second);
                projection.push(folded);
                emitted += 1;
                if emitted == MAX_LITERAL_TRIGRAMS_PER_TEXT {
                    projection.push(' ');
                    projection.push_str(LITERAL_PROJECTION_TRUNCATED_TOKEN);
                    break 'input;
                }
            }
            previous = [previous[1], Some(folded)];
        }
    }
    projection
}

fn quoted_fts_term(column: &str, value: &str) -> String {
    let escaped = value.replace('"', "\"\"");
    format!("{column} : \"{escaped}\"")
}

/// Mirror original-content validation by treating punctuation as a token
/// boundary and ANDing each safe prefix. Quoting keeps all user input data,
/// while independent terms avoid narrowing token-AND matches to a phrase.
fn current_session_unicode_prefix_terms(value: &str) -> Vec<String> {
    value
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .map(|term| format!("{}*", quoted_fts_term("content", term)))
        .collect()
}

fn has_leading_short_non_cjk_token(value: &str) -> bool {
    let mut characters = value
        .chars()
        .skip_while(|character| !character.is_alphanumeric());
    let Some(first) = characters.next() else {
        return false;
    };
    if is_cjk_scalar(first) {
        return false;
    }
    1 + characters
        .take_while(|character| character.is_alphanumeric() && !is_cjk_scalar(*character))
        .count()
        < 3
}

fn has_short_non_cjk_run(value: &str) -> bool {
    let mut run_len = 0usize;
    for character in value.chars() {
        if character.is_alphanumeric() && !is_cjk_scalar(character) {
            run_len = run_len.saturating_add(1);
        } else {
            if matches!(run_len, 1 | 2) {
                return true;
            }
            run_len = 0;
        }
    }
    matches!(run_len, 1 | 2)
}

fn session_message_query_plan(query: &str) -> SessionMessageQueryPlan {
    let characters = query.chars().collect::<Vec<_>>();
    let mut cjk_terms = Vec::new();
    let mut unicode_terms = Vec::new();
    let mut literal_trigram_terms = Vec::new();
    let mut has_single_cjk_run = false;
    let mut has_cjk_bigram = false;
    let mut cursor = 0usize;
    while cursor < characters.len() {
        let cjk = is_cjk_scalar(characters[cursor]);
        let start = cursor;
        cursor += 1;
        while cursor < characters.len() && is_cjk_scalar(characters[cursor]) == cjk {
            cursor += 1;
        }
        let run = characters[start..cursor].iter().collect::<String>();
        if cjk {
            let grams = cjk_bigram_projection(&run);
            if grams.is_empty() {
                has_single_cjk_run = true;
            } else {
                has_cjk_bigram = true;
                cjk_terms.extend(
                    grams
                        .split_whitespace()
                        .filter(|gram| *gram != CJK_PROJECTION_TRUNCATED_TOKEN)
                        .map(|gram| quoted_fts_term("content_cjk_bigrams", gram)),
                );
            }
        } else {
            unicode_terms.extend(current_session_unicode_prefix_terms(&run));
            literal_trigram_terms.extend(
                literal_trigram_projection(&run)
                    .split_whitespace()
                    .filter(|gram| *gram != LITERAL_PROJECTION_TRUNCATED_TOKEN)
                    .map(|gram| quoted_fts_term("content_literal_trigrams", gram)),
            );
        }
    }

    let mut prefix_terms = Vec::new();
    if !cjk_terms.is_empty() {
        let truncated = quoted_fts_term("content_cjk_bigrams", CJK_PROJECTION_TRUNCATED_TOKEN);
        prefix_terms.push(format!("({} OR {truncated})", cjk_terms.join(" AND ")));
    }
    prefix_terms.extend(unicode_terms);

    let has_literal_trigrams = !literal_trigram_terms.is_empty();
    let mut candidate_groups = Vec::new();
    if !prefix_terms.is_empty() {
        candidate_groups.push(format!("({})", prefix_terms.join(" AND ")));
    }
    if has_literal_trigrams {
        let mut literal_terms = cjk_terms;
        literal_terms.extend(literal_trigram_terms);
        let mut alternatives = vec![format!("({})", literal_terms.join(" AND "))];
        if has_cjk_bigram {
            alternatives.push(quoted_fts_term(
                "content_cjk_bigrams",
                CJK_PROJECTION_TRUNCATED_TOKEN,
            ));
        }
        alternatives.push(quoted_fts_term(
            "content_literal_trigrams",
            LITERAL_PROJECTION_TRUNCATED_TOKEN,
        ));
        candidate_groups.push(format!("({})", alternatives.join(" OR ")));
    }

    let has_short_token = has_leading_short_non_cjk_token(query)
        || ((has_single_cjk_run || has_cjk_bigram) && has_short_non_cjk_run(query));
    let needs_literal_fallback = has_single_cjk_run
        || has_short_token
        || (candidate_groups.is_empty() && !has_literal_trigrams);

    SessionMessageQueryPlan {
        fts_query: (!candidate_groups.is_empty()).then(|| candidate_groups.join(" OR ")),
        fts_match_source: if has_cjk_bigram {
            "fts_cjk_bigram"
        } else {
            "fts_unicode"
        },
        has_literal_trigrams,
        needs_literal_fallback,
    }
}

fn session_content_match_class(content: &str, query: &str) -> i64 {
    let folded_content = content.to_lowercase();
    let folded_query = query.to_lowercase();
    if folded_content.contains(&folded_query) {
        return 2;
    }

    let content_tokens = content
        .split(|character: char| !character.is_alphanumeric())
        .filter(|part| !part.is_empty())
        .map(str::to_lowercase)
        .collect::<Vec<_>>();
    let query_tokens = query
        .split(|character: char| !character.is_alphanumeric())
        .filter(|part| !part.is_empty())
        .map(str::to_lowercase)
        .collect::<Vec<_>>();
    if !query_tokens.is_empty()
        && query_tokens.iter().all(|query_token| {
            if query_token.chars().any(is_cjk_scalar) {
                folded_content.contains(query_token)
            } else {
                content_tokens
                    .iter()
                    .any(|content_token| content_token.starts_with(query_token))
            }
        })
    {
        1
    } else {
        0
    }
}

/// Validate one derived current-Session search candidate against canonical
/// message content using the same literal/lexical contract as the SQLite UDF.
pub fn session_message_content_matches(content: &str, query: &str) -> bool {
    session_content_match_class(content, query) > 0
}

pub(super) fn message_search_plan(query: &str) -> (Option<String>, bool) {
    let plan = session_message_query_plan(query);
    (plan.fts_query, plan.needs_literal_fallback)
}

/// Identify generated self-history call/result messages so derived current-
/// Session reads can exclude self-reinforcing retrieval artifacts without
/// treating them as conversation evidence.
///
/// The persisted column retains its v5 compatibility name
/// `history_search_artifact`, but it covers every self-history retrieval action.
pub fn session_history_search_artifact_ids(session: &Session) -> HashSet<String> {
    let mut call_ids = HashSet::new();
    let mut message_ids = HashSet::new();
    for message in &session.messages {
        let generated = message.tool_calls.as_ref().is_some_and(|calls| {
            let mut generated = false;
            for call in calls {
                let canonical_name = bamboo_domain::canonical_tool_name(&call.function.name);
                // Retain persisted names in derived-history classification
                // after retiring their callable aliases.
                let is_history_tool = [
                    "session_history",
                    "session_history_current",
                    "recall",
                    "session_inspector",
                    "sessionInspector",
                ]
                .iter()
                .any(|name| canonical_name.eq_ignore_ascii_case(name));
                let is_history_retrieval = is_history_tool
                    && serde_json::from_str::<serde_json::Value>(&call.function.arguments)
                        .ok()
                        .is_some_and(|arguments| {
                            matches!(
                                arguments.get("action").and_then(serde_json::Value::as_str),
                                Some(
                                    "search_current"
                                        | "read_current"
                                        | "read_around"
                                        | "read_slice"
                                )
                            )
                        });
                if is_history_retrieval {
                    call_ids.insert(call.id.as_str());
                    generated = true;
                }
            }
            generated
        });
        if generated {
            message_ids.insert(message.id.clone());
        }
    }
    for message in &session.messages {
        if message
            .tool_call_id
            .as_deref()
            .is_some_and(|call_id| call_ids.contains(call_id))
        {
            message_ids.insert(message.id.clone());
        }
    }
    message_ids
}

fn search_session_messages_db(
    db_path: &Path,
    session_id: &str,
    query: &str,
    before_message_index: usize,
    excluded_message_ids: &[String],
    limit: usize,
) -> std::io::Result<SessionMessageSearchPage> {
    let mut conn = open_db(db_path)?;
    let transaction = conn.transaction().map_err(|error| {
        to_io_error(format!(
            "sqlite begin session-scoped search snapshot failed: {error}"
        ))
    })?;
    let page = search_session_messages_snapshot(
        &transaction,
        session_id,
        query,
        before_message_index,
        excluded_message_ids,
        limit,
    )?;
    transaction.commit().map_err(|error| {
        to_io_error(format!(
            "sqlite commit session-scoped search snapshot failed: {error}"
        ))
    })?;
    Ok(page)
}

/// Read freshness metadata and candidate rows from one SQLite snapshot. A
/// concurrent index commit between those reads must not pair an old revision
/// with hits (or omissions) from a newer derived snapshot.
fn search_session_messages_snapshot(
    conn: &Connection,
    session_id: &str,
    query: &str,
    before_message_index: usize,
    excluded_message_ids: &[String],
    limit: usize,
) -> std::io::Result<SessionMessageSearchPage> {
    let (indexed_source_revision, indexed_updated_at) = conn
        .query_row(
            "SELECT source_revision, updated_at FROM sessions_search WHERE session_id = ?1",
            [session_id],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()
        .map_err(|error| {
            to_io_error(format!(
                "sqlite read session-scoped search freshness failed: {error}"
            ))
        })?
        .map_or((None, None), |(revision, updated_at)| {
            let updated_at = DateTime::parse_from_rfc3339(&updated_at)
                .ok()
                .map(|value| value.with_timezone(&Utc));
            (revision, updated_at)
        });
    let plan = session_message_query_plan(query);

    if limit == 0 {
        let indexed_backend = if plan.has_literal_trigrams {
            format!("{}+fts_literal_trigram", plan.fts_match_source)
        } else {
            plan.fts_match_source.to_string()
        };
        return Ok(SessionMessageSearchPage {
            matches: Vec::new(),
            fts_match_count: 0,
            used_literal_fallback: false,
            query_backend: if plan.needs_literal_fallback || plan.fts_query.is_none() {
                "literal".to_string()
            } else {
                indexed_backend
            },
            results_complete: true,
            indexed_source_revision,
            indexed_updated_at,
        });
    }

    // Fetch a bounded surplus so filtered history-search artifacts do not
    // consume the caller's visible result limit.
    const MAX_CANDIDATES: usize = 1_000;
    let candidate_limit = limit
        .saturating_add(excluded_message_ids.len())
        .min(MAX_CANDIDATES)
        .max(limit);
    let before_message_index = i64::try_from(before_message_index).unwrap_or(i64::MAX);
    let excluded = excluded_message_ids
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let mut matches = Vec::with_capacity(limit);
    let mut seen = HashSet::new();
    let mut candidate_cap_reached = false;

    // Plans with an unrepresented one-character CJK, a leading one/two-char
    // non-CJK infix, or such a run anywhere in a mixed CJK query use the
    // literal path exclusively. Mixing an incomplete FTS
    // page with literal hits could otherwise let lower-ranked prefix matches
    // fill LIMIT before a higher-ranked literal match is considered.
    if let (false, Some(fts_query)) = (plan.needs_literal_fallback, &plan.fts_query) {
        let canonical_rank_query = current_session_unicode_prefix_terms(query).join(" AND ");
        debug_assert!(!canonical_rank_query.is_empty());
        let mut fts_stmt = conn.prepare(SESSION_MESSAGE_SEARCH_SQL).map_err(|error| {
            to_io_error(format!(
                "sqlite prepare session-scoped FTS message search failed: {error}"
            ))
        })?;
        let fts_rows = fts_stmt
            .query_map(
                params![
                    fts_query,
                    session_id,
                    before_message_index,
                    query,
                    candidate_limit as i64,
                    canonical_rank_query
                ],
                |row| {
                    let created_at_raw: String = row.get(6)?;
                    let created_at = DateTime::parse_from_rfc3339(&created_at_raw)
                        .map(|value| value.with_timezone(&Utc))
                        .map_err(|error| {
                            rusqlite::Error::FromSqlConversionFailure(
                                6,
                                rusqlite::types::Type::Text,
                                Box::new(error),
                            )
                        })?;
                    let content: String = row.get(4)?;
                    let match_class = row.get::<_, i64>(8)?;
                    Ok(SessionMessageSearchMatch {
                        message_id: row.get(0)?,
                        message_index: row.get::<_, i64>(1)?.max(0) as usize,
                        role: row.get(2)?,
                        rank: row.get(3)?,
                        content_preview: literal_excerpt(&content, query, 600),
                        compressed: row.get::<_, i64>(5)? != 0,
                        created_at,
                        content_len: row.get::<_, i64>(7)?.max(0) as usize,
                        match_source: if match_class == 2 && plan.has_literal_trigrams {
                            "fts_literal_trigram".to_string()
                        } else {
                            plan.fts_match_source.to_string()
                        },
                    })
                },
            )
            .map_err(|error| {
                to_io_error(format!(
                    "sqlite run session-scoped FTS message search failed: {error}"
                ))
            })?;
        let mut candidate_count = 0usize;
        for row in fts_rows {
            candidate_count += 1;
            let hit = row.map_err(|error| {
                to_io_error(format!(
                    "sqlite read session-scoped FTS message match failed: {error}"
                ))
            })?;
            if excluded.contains(hit.message_id.as_str()) || !seen.insert(hit.message_id.clone()) {
                continue;
            }
            matches.push(hit);
            if matches.len() == limit {
                break;
            }
        }
        candidate_cap_reached |= candidate_count == candidate_limit && matches.len() < limit;
    }
    let fts_match_count = matches.len();

    // One-character CJK, leading one/two-character non-CJK runs, short
    // non-CJK runs in mixed CJK queries, and punctuation-only queries have no
    // bounded low-fanout projection. Keep
    // their explicit Session-scoped literal path; fully projected queries do
    // not scan the ordinary content table merely because a page under-fills.
    let used_literal_fallback = plan.needs_literal_fallback;
    if used_literal_fallback {
        let mut literal_stmt =
            conn.prepare(SESSION_MESSAGE_LITERAL_SEARCH_SQL)
                .map_err(|error| {
                    to_io_error(format!(
                        "sqlite prepare session-scoped literal message search failed: {error}"
                    ))
                })?;
        let literal_rows = literal_stmt
            .query_map(
                params![
                    session_id,
                    before_message_index,
                    query,
                    candidate_limit as i64
                ],
                |row| {
                    let created_at_raw: String = row.get(5)?;
                    let created_at = DateTime::parse_from_rfc3339(&created_at_raw)
                        .map(|value| value.with_timezone(&Utc))
                        .map_err(|error| {
                            rusqlite::Error::FromSqlConversionFailure(
                                5,
                                rusqlite::types::Type::Text,
                                Box::new(error),
                            )
                        })?;
                    let content: String = row.get(3)?;
                    Ok(SessionMessageSearchMatch {
                        message_id: row.get(0)?,
                        message_index: row.get::<_, i64>(1)?.max(0) as usize,
                        role: row.get(2)?,
                        content_preview: literal_excerpt(&content, query, 600),
                        compressed: row.get::<_, i64>(4)? != 0,
                        created_at,
                        content_len: row.get::<_, i64>(6)?.max(0) as usize,
                        match_source: "literal".to_string(),
                        rank: None,
                    })
                },
            )
            .map_err(|error| {
                to_io_error(format!(
                    "sqlite run session-scoped literal message search failed: {error}"
                ))
            })?;
        let mut candidate_count = 0usize;
        for row in literal_rows {
            candidate_count += 1;
            let hit = row.map_err(|error| {
                to_io_error(format!(
                    "sqlite read session-scoped literal message match failed: {error}"
                ))
            })?;
            if excluded.contains(hit.message_id.as_str()) || !seen.insert(hit.message_id.clone()) {
                continue;
            }
            matches.push(hit);
            if matches.len() == limit {
                break;
            }
        }
        candidate_cap_reached |= candidate_count == candidate_limit && matches.len() < limit;
    }

    let query_backend = match (&plan.fts_query, used_literal_fallback) {
        (_, true) | (None, false) => "literal".to_string(),
        (Some(_), false) if plan.has_literal_trigrams => {
            format!("{}+fts_literal_trigram", plan.fts_match_source)
        }
        (Some(_), false) => plan.fts_match_source.to_string(),
    };

    let results_complete = matches.len() == limit || !candidate_cap_reached;
    Ok(SessionMessageSearchPage {
        matches,
        fts_match_count,
        used_literal_fallback,
        query_backend,
        results_complete,
        indexed_source_revision,
        indexed_updated_at,
    })
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let mut iter = value.chars();
    let mut out = String::new();
    for _ in 0..max_chars {
        let Some(ch) = iter.next() else {
            return value.to_string();
        };
        out.push(ch);
    }
    if iter.next().is_some() {
        out.push_str("...");
    }
    out
}

fn read_compressed_cache_db(
    db_path: &Path,
    session_id: &str,
    offset: usize,
    limit: usize,
    truncate_chars_limit: usize,
) -> std::io::Result<SessionCompressedCacheSnapshot> {
    let conn = open_db(db_path)?;

    let summary = conn
        .query_row(
            "SELECT summary FROM sessions_search WHERE session_id = ?1",
            params![session_id],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(|e| to_io_error(format!("sqlite load summary failed: {e}")))?
        .flatten();

    let total_compressed_messages: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM session_messages_search WHERE session_id = ?1 AND compressed = 1",
            params![session_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(|e| to_io_error(format!("sqlite count compressed rows failed: {e}")))?
        .unwrap_or(0)
        .max(0) as usize;

    if total_compressed_messages == 0 || limit == 0 {
        return Ok(SessionCompressedCacheSnapshot {
            session_id: session_id.to_string(),
            summary,
            total_compressed_messages,
            offset,
            limit,
            messages: Vec::new(),
        });
    }

    let mut stmt = conn
        .prepare(
            r#"
            SELECT message_id, message_index, role, content, created_at
            FROM session_messages_search
            WHERE session_id = ?1 AND compressed = 1
            ORDER BY message_index ASC
            LIMIT ?2 OFFSET ?3
            "#,
        )
        .map_err(|e| to_io_error(format!("sqlite prepare compressed rows failed: {e}")))?;

    let rows = stmt
        .query_map(params![session_id, limit as i64, offset as i64], |row| {
            let created_at_raw: String = row.get(4)?;
            let created_at = chrono::DateTime::parse_from_rfc3339(&created_at_raw)
                .map(|dt| dt.with_timezone(&Utc))
                .map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        4,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })?;
            let content: String = row.get(3)?;
            let content_len = content.chars().count();
            Ok(CompressedMessageCacheRow {
                message_id: row.get(0)?,
                message_index: row.get::<_, i64>(1)?.max(0) as usize,
                role: row.get(2)?,
                created_at,
                content: truncate_chars(&content, truncate_chars_limit),
                content_len,
            })
        })
        .map_err(|e| to_io_error(format!("sqlite run compressed rows query failed: {e}")))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| to_io_error(format!("sqlite read compressed rows failed: {e}")))?;

    Ok(SessionCompressedCacheSnapshot {
        session_id: session_id.to_string(),
        summary,
        total_compressed_messages,
        offset,
        limit,
        messages: rows,
    })
}

pub(super) fn literal_excerpt(content: &str, query: &str, max_chars: usize) -> String {
    let content_len = content.chars().count();
    if content_len <= max_chars {
        return content.to_string();
    }

    let folded_content = content.to_lowercase();
    let folded_query = query.to_lowercase();
    let match_char = folded_content
        .find(&folded_query)
        .map(|byte| folded_content[..byte].chars().count())
        .unwrap_or(0);
    let query_chars = query.chars().count();
    let start = match_char.saturating_sub(max_chars / 3);
    let end = start
        .saturating_add(max_chars)
        .max(match_char.saturating_add(query_chars))
        .min(content_len);
    let start = end.saturating_sub(max_chars);
    let mut excerpt = content
        .chars()
        .skip(start)
        .take(end.saturating_sub(start))
        .collect::<String>();
    if start > 0 {
        excerpt.insert_str(0, "...");
    }
    if end < content_len {
        excerpt.push_str("...");
    }
    excerpt
}

fn build_fts_query(query: &str) -> String {
    let parts = query
        .split_whitespace()
        .filter_map(|part| {
            let cleaned = part
                .trim()
                .trim_matches(|ch: char| {
                    !ch.is_alphanumeric() && ch != '_' && ch != '-' && ch != '/'
                })
                .replace('"', "");
            if cleaned.is_empty() {
                None
            } else {
                Some(format!("{}*", cleaned))
            }
        })
        .collect::<Vec<_>>();

    if parts.is_empty() {
        query.trim().to_string()
    } else {
        parts.join(" ")
    }
}

/// Keep legacy cross-Session message search constrained to canonical content.
/// The v5 CJK and literal projections are implementation details of
/// `search_current` and must not broaden global search semantics or expose
/// their truncation sentinels.
fn build_message_fts_query(query: &str) -> String {
    format!("content : ({})", build_fts_query(query))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{ConversationSummary, FunctionCall, Message, ToolCall};
    use serde_json::json;
    use tempfile::TempDir;

    fn sample_session() -> Session {
        let mut session = Session::new("session-1", "gpt-4o-mini");
        session.title = "Context Compression Investigation".to_string();
        session.add_message(Message::system("system"));
        session.add_message(Message::user("Investigate SQLite FTS search integration"));
        session.add_message(Message::assistant(
            "Plan: index session history into SQLite and enable search recall.",
            None,
        ));
        session
    }

    #[test]
    fn self_history_artifacts_cover_current_and_persisted_legacy_retrieval_names() {
        let mut session = Session::new("history-artifacts", "test-model");
        let mut expected = HashSet::new();
        for (index, (tool_name, action)) in [
            ("session_history", "search_current"),
            ("session_history", "read_current"),
            ("session_history", "read_around"),
            ("recall", "read_current"),
            ("session_inspector", "search_current"),
            ("sessionInspector", "read_around"),
            ("default::recall", "read_current"),
            ("DEFAULT::session_inspector", "search_current"),
            ("session_history_current", "search_current"),
            ("session_history_current", "read_current"),
            ("session_history_current", "read_around"),
            ("session_history_current", "read_slice"),
        ]
        .into_iter()
        .enumerate()
        {
            let call_id = format!("history-call-{index}");
            let call_message_id = format!("history-call-message-{index}");
            let result_message_id = format!("history-result-message-{index}");
            let mut call_message = Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: call_id.clone(),
                    tool_type: "function".to_string(),
                    function: FunctionCall {
                        name: tool_name.to_string(),
                        arguments: json!({"action":action}).to_string(),
                    },
                }]),
            );
            call_message.id = call_message_id.clone();
            let mut result_message = Message::tool_result(&call_id, "generated result");
            result_message.id = result_message_id.clone();
            session.add_message(call_message);
            session.add_message(result_message);
            expected.insert(call_message_id);
            expected.insert(result_message_id);
        }

        let ordinary_call_id = "root-read-messages";
        let mut ordinary_call = Message::assistant(
            "ordinary root viewer call",
            Some(vec![ToolCall {
                id: ordinary_call_id.to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "session_history".to_string(),
                    arguments: json!({"action":"read_messages","session_id":"target"}).to_string(),
                },
            }]),
        );
        ordinary_call.id = "ordinary-call-message".to_string();
        let mut ordinary_result = Message::tool_result(ordinary_call_id, "ordinary result");
        ordinary_result.id = "ordinary-result-message".to_string();
        session.add_message(ordinary_call);
        session.add_message(ordinary_result);

        assert_eq!(session_history_search_artifact_ids(&session), expected);
    }

    #[test]
    fn cjk_projection_covers_supported_scripts_respects_boundaries_and_is_bounded() {
        assert_eq!(cjk_bigram_projection("上下文管理"), "上下 下文 文管 管理");
        assert_eq!(cjk_bigram_projection("かな検索"), "かな な検 検索");
        assert_eq!(cjk_bigram_projection("カタカナ"), "カタ タカ カナ");
        assert_eq!(cjk_bigram_projection("문맥검색"), "문맥 맥검 검색");
        assert_eq!(cjk_bigram_projection("上-下 A中B"), "");
        assert_eq!(
            cjk_bigram_projection("\u{20000}\u{20001}"),
            "\u{20000}\u{20001}"
        );

        let pathological = "上下".repeat(MAX_CJK_BIGRAMS_PER_TEXT + 1);
        let projection = cjk_bigram_projection(&pathological);
        let projected_terms = projection.split_whitespace().collect::<Vec<_>>();
        assert_eq!(projected_terms.len(), MAX_CJK_BIGRAMS_PER_TEXT + 1);
        assert_eq!(
            projected_terms.last().copied(),
            Some(CJK_PROJECTION_TRUNCATED_TOKEN)
        );
    }

    #[test]
    fn ascii_search_projections_match_unicode_at_boundaries_and_at_the_cap() {
        let check = |text: &str| {
            // Leading punctuation selects Unicode processing without adding a term.
            let unicode = format!("。{text}");
            assert_eq!(
                literal_trigram_projection(text),
                literal_trigram_projection(&unicode)
            );
            assert!(cjk_bigram_projection(text).is_empty());
        };
        for text in ["", "A", "AB", "ABC", "aBCDef-12_Z345", "one TWO 12345"] {
            check(text);
        }
        for byte in 0..=127u8 {
            check(&format!("abC{}DeF", char::from(byte)));
        }
        for text in [
            "a-b-c---1-2-3".repeat(4096),
            "word ".repeat(13105),
            "Ab9_cdE-fGH!iJk.LMno ".repeat(4096),
        ] {
            check(&text);
        }
        for extra in 1..=3 {
            check(&"A".repeat(MAX_LITERAL_TRIGRAMS_PER_TEXT + extra));
        }
    }

    #[test]
    fn literal_trigram_projection_covers_infixes_respects_boundaries_and_is_bounded() {
        assert_eq!(
            literal_trigram_projection("release-v2 压缩 café"),
            "rel ele lea eas ase caf afé"
        );
        assert_eq!(
            literal_trigram_projection("ԨԨԨԨ"),
            literal_trigram_projection("ԩԩԩԩ")
        );
        assert_eq!(literal_trigram_projection("ԨԨԨԨ"), "ԩԩԩ ԩԩԩ");
        assert_eq!(literal_trigram_projection("ab-cde/fghi"), "cde fgh ghi");

        let pathological = "a".repeat(MAX_LITERAL_TRIGRAMS_PER_TEXT + 3);
        let projection = literal_trigram_projection(&pathological);
        let projected_terms = projection.split_whitespace().collect::<Vec<_>>();
        assert_eq!(projected_terms.len(), MAX_LITERAL_TRIGRAMS_PER_TEXT + 1);
        assert_eq!(
            projected_terms.last().copied(),
            Some(LITERAL_PROJECTION_TRUNCATED_TOKEN)
        );
    }

    #[test]
    fn current_session_query_plan_keeps_fts_syntax_data_and_routes_cjk_runs() {
        let cjk = session_message_query_plan("压缩上下");
        let expression = cjk.fts_query.as_deref().unwrap();
        assert!(expression.contains("content_cjk_bigrams : \"压缩\""));
        assert!(expression.contains("content_cjk_bigrams : \"缩上\""));
        assert!(expression.contains("content_cjk_bigrams : \"上下\""));
        assert!(expression.contains(CJK_PROJECTION_TRUNCATED_TOKEN));
        assert_eq!(cjk.fts_match_source, "fts_cjk_bigram");
        assert!(!cjk.has_literal_trigrams);
        assert!(!cjk.needs_literal_fallback);

        let mixed = session_message_query_plan("压缩 context-v2");
        let expression = mixed.fts_query.as_deref().unwrap();
        assert!(expression.contains("content_cjk_bigrams : \"压缩\""));
        assert!(expression.contains("content : \"context\"*"));
        assert!(expression.contains("content : \"v2\"*"));
        assert!(expression.contains("content_literal_trigrams : \"con\""));
        assert!(mixed.has_literal_trigrams);
        assert!(mixed.needs_literal_fallback);

        let infix = session_message_query_plan("lease");
        let expression = infix.fts_query.as_deref().unwrap();
        assert!(expression.contains("content : \"lease\"*"));
        assert!(expression.contains("content_literal_trigrams : \"lea\""));
        assert!(expression.contains(LITERAL_PROJECTION_TRUNCATED_TOKEN));
        assert!(infix.has_literal_trigrams);
        assert!(!infix.needs_literal_fallback);

        let short_infix = session_message_query_plan("el");
        assert!(short_infix.fts_query.is_some());
        assert!(short_infix.needs_literal_fallback);
        assert!(session_message_query_plan("/el").needs_literal_fallback);
        assert!(!session_message_query_plan("/tmp").needs_literal_fallback);
        assert!(session_message_query_plan("中文a").needs_literal_fallback);
        assert!(session_message_query_plan("context中文ab").needs_literal_fallback);

        let single = session_message_query_plan("压");
        assert!(single.fts_query.is_none());
        assert!(single.needs_literal_fallback);

        let syntax = session_message_query_plan("a OR NEAR(foo) \"quoted\"");
        let syntax = syntax.fts_query.unwrap();
        assert!(syntax.contains("\"OR\"*"));
        assert!(syntax.contains("\"NEAR\"*"));
        assert!(syntax.contains("\"foo\"*"));
        assert!(syntax.contains("\"quoted\"*"));
    }

    #[tokio::test]
    async fn truncated_projection_sentinel_preserves_exact_tail_matches() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");
        let mut session = Session::new("truncated-projection", "test-model");
        let content = format!("{}压缩", "上".repeat(MAX_CJK_BIGRAMS_PER_TEXT + 2));
        let mut message = Message::user(content);
        message.id = "tail-match".to_string();
        session.add_message(message);
        index.upsert_session(&session).await.unwrap();

        let page = index
            .search_messages_in_session(&session.id, "压缩", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert_eq!(page.matches.len(), 1);
        assert_eq!(page.matches[0].message_id, "tail-match");
        assert_eq!(page.matches[0].match_source, "fts_cjk_bigram");
        assert!(!page.used_literal_fallback);
        assert!(
            index.search("压缩", 10).await.unwrap().is_empty(),
            "the current-Session projection must not broaden legacy global CJK search"
        );
        assert!(
            index.search("bamboo", 10).await.unwrap().is_empty(),
            "the internal truncation sentinel must not be globally searchable"
        );

        let mut literal_session = Session::new("truncated-literal-projection", "test-model");
        let content = format!("{}lease", "a".repeat(MAX_LITERAL_TRIGRAMS_PER_TEXT + 3));
        let mut message = Message::user(content);
        message.id = "literal-tail-match".to_string();
        literal_session.add_message(message);
        index.upsert_session(&literal_session).await.unwrap();
        let page = index
            .search_messages_in_session(&literal_session.id, "lease", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert_eq!(page.matches.len(), 1);
        assert_eq!(page.matches[0].message_id, "literal-tail-match");
        assert_eq!(page.matches[0].match_source, "fts_literal_trigram");
        assert!(!page.used_literal_fallback);
        assert!(
            index
                .search("literal_projection_truncated", 10)
                .await
                .unwrap()
                .is_empty(),
            "the literal truncation sentinel must remain private to current-Session search"
        );
    }

    #[tokio::test]
    async fn cjk_bigrams_cover_scripts_mixed_queries_and_reject_false_candidates_before_limit() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");

        let mut session = Session::new("cjk-session", "test-model");
        for (id, content) in [
            ("han-valid", "我们要压缩上下文，然后继续 context-v2"),
            ("han-false", "压缩。缩上。上下：这些 bigram 并不连续"),
            ("hiragana", "かな検索履歴を確認する"),
            ("katakana", "コンテキスト検索を使う"),
            ("hangul", "문맥검색기록을 확인한다"),
            (
                "identifier-path",
                "release_checklist_v2 lives at /tmp/release-checklist.md",
            ),
            (
                "punctuated-token-and",
                "alpha notes eventually mention marker",
            ),
            ("latin-infix", "release notes describe search behavior"),
            ("mixed-short-suffix", "相邻脚本中文a仍然可搜索"),
            ("unicode-new-case", "ԨԨԨԨ"),
        ] {
            let mut message = Message::user(content);
            message.id = id.to_string();
            session.add_message(message);
        }
        index.upsert_session(&session).await.unwrap();

        for (query, expected) in [
            ("压缩", "han-valid"),
            ("压缩上", "han-valid"),
            ("压缩上下文", "han-valid"),
            ("な検索", "hiragana"),
            ("テキスト", "katakana"),
            ("검색기", "hangul"),
            ("压缩 context", "han-valid"),
        ] {
            let page = index
                .search_messages_in_session(&session.id, query, usize::MAX, &[], 10)
                .await
                .unwrap();
            assert!(
                page.matches.iter().any(|hit| hit.message_id == expected),
                "query={query:?}, matches={:?}",
                page.matches
            );
            assert!(page
                .matches
                .iter()
                .all(|hit| hit.match_source == "fts_cjk_bigram"));
            assert!(!page.used_literal_fallback, "query={query:?}");
        }

        let false_positive = index
            .search_messages_in_session(&session.id, "压缩上下", usize::MAX, &[], 1)
            .await
            .unwrap();
        let connection = open_db(index.db_path()).unwrap();
        let raw_candidate_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM session_messages_current_search_fts
                 WHERE session_messages_current_search_fts MATCH ?1 AND session_id = ?2",
                params![
                    session_message_query_plan("压缩上下").fts_query.unwrap(),
                    session.id
                ],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            raw_candidate_count, 2,
            "fixture must contain one false candidate"
        );
        assert_eq!(false_positive.matches.len(), 1);
        assert_eq!(false_positive.matches[0].message_id, "han-valid");

        let single = index
            .search_messages_in_session(&session.id, "压", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert!(single.used_literal_fallback);
        assert!(single
            .matches
            .iter()
            .all(|hit| hit.match_source == "literal"));

        let negative = index
            .search_messages_in_session(&session.id, "不存在词", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert!(negative.matches.is_empty());
        assert!(!negative.used_literal_fallback);
        assert!(negative.results_complete);

        for query in ["release_check", "/tmp/release-checklist.md"] {
            let page = index
                .search_messages_in_session(&session.id, query, usize::MAX, &[], 10)
                .await
                .unwrap();
            assert_eq!(page.matches.len(), 1, "query={query:?}");
            assert_eq!(page.matches[0].message_id, "identifier-path");
            assert_eq!(page.matches[0].match_source, "fts_literal_trigram");
            assert!(!page.used_literal_fallback);
        }

        let infix = index
            .search_messages_in_session(&session.id, "lease notes", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert_eq!(infix.matches.len(), 1);
        assert_eq!(infix.matches[0].message_id, "latin-infix");
        assert_eq!(infix.matches[0].match_source, "fts_literal_trigram");
        assert!(!infix.used_literal_fallback);

        let short_infix = index
            .search_messages_in_session(&session.id, "el", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert!(short_infix.used_literal_fallback);
        assert!(short_infix
            .matches
            .iter()
            .any(|hit| hit.message_id == "latin-infix"));
        assert!(short_infix
            .matches
            .iter()
            .all(|hit| hit.match_source == "literal"));

        let mixed_short_suffix = index
            .search_messages_in_session(&session.id, "中文a", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert!(mixed_short_suffix.used_literal_fallback);
        assert_eq!(mixed_short_suffix.matches.len(), 1);
        assert_eq!(
            mixed_short_suffix.matches[0].message_id,
            "mixed-short-suffix"
        );
        assert_eq!(mixed_short_suffix.matches[0].match_source, "literal");

        let unicode_new_case = index
            .search_messages_in_session(&session.id, "ԩԩԩ", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert!(!unicode_new_case.used_literal_fallback);
        assert_eq!(unicode_new_case.matches.len(), 1);
        assert_eq!(unicode_new_case.matches[0].message_id, "unicode-new-case");
        assert_eq!(
            unicode_new_case.matches[0].match_source,
            "fts_literal_trigram"
        );

        let punctuated = index
            .search_messages_in_session(&session.id, "alpha_marker", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert_eq!(punctuated.matches.len(), 1);
        assert_eq!(punctuated.matches[0].message_id, "punctuated-token-and");
        assert_eq!(punctuated.matches[0].match_source, "fts_unicode");
        assert!(!punctuated.used_literal_fallback);
    }

    #[tokio::test]
    async fn session_scoped_order_prefers_exact_class_then_rank_and_recent_ties() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");
        let mut session = Session::new("ordered-search", "test-model");
        for (id, content) in [
            ("exact-older", "release checklist exact phrase"),
            ("lexical-newer", "release-checklist lexical form"),
            ("cjk-older", "共同压缩上下文"),
            ("cjk-newer", "共同压缩上下文"),
        ] {
            let mut message = Message::user(content);
            message.id = id.to_string();
            session.add_message(message);
        }
        index.upsert_session(&session).await.unwrap();

        let latin = index
            .search_messages_in_session(&session.id, "release checklist", usize::MAX, &[], 2)
            .await
            .unwrap();
        assert_eq!(
            latin
                .matches
                .iter()
                .map(|hit| hit.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["exact-older", "lexical-newer"]
        );

        let cjk = index
            .search_messages_in_session(&session.id, "压缩上下", usize::MAX, &[], 2)
            .await
            .unwrap();
        assert_eq!(
            cjk.matches
                .iter()
                .map(|hit| hit.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["cjk-newer", "cjk-older"]
        );
    }

    #[test]
    fn session_scoped_search_pairs_freshness_and_hits_from_one_snapshot() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("search.db");
        let revision_path = temp.path().join("search.revision");
        init_db(&path).expect("init");

        let mut first = Session::new("snapshot-search", "test-model");
        let mut first_message = Message::user("the snapshot-needle is still present");
        first_message.id = "snapshot-message".to_string();
        first.add_message(first_message);
        std::fs::write(&revision_path, "revision-1").expect("write first revision");
        upsert_session_db(
            &path,
            &first,
            Some(&SearchSourceRevision {
                path: revision_path.clone(),
                expected: "revision-1".to_string(),
            }),
        )
        .expect("index first snapshot");

        let mut reader = open_db(&path).expect("open snapshot reader");
        let transaction = reader.transaction().expect("begin read snapshot");
        let pinned_revision: Option<String> = transaction
            .query_row(
                "SELECT source_revision FROM sessions_search WHERE session_id = ?1",
                [&first.id],
                |row| row.get(0),
            )
            .expect("establish old read snapshot");
        assert_eq!(pinned_revision.as_deref(), Some("revision-1"));

        let mut second = first.clone();
        second.updated_at = first.updated_at + Duration::milliseconds(1);
        second.messages.clear();
        let mut second_message = Message::user("replacement content without the target");
        second_message.id = "snapshot-message".to_string();
        second.add_message(second_message);
        std::fs::write(&revision_path, "revision-2").expect("write second revision");
        upsert_session_db(
            &path,
            &second,
            Some(&SearchSourceRevision {
                path: revision_path.clone(),
                expected: "revision-2".to_string(),
            }),
        )
        .expect("commit concurrent index snapshot");

        let pinned_page = search_session_messages_snapshot(
            &transaction,
            &first.id,
            "snapshot-needle",
            usize::MAX,
            &[],
            10,
        )
        .expect("search pinned snapshot");
        assert_eq!(
            pinned_page.indexed_source_revision.as_deref(),
            Some("revision-1")
        );
        assert_eq!(pinned_page.indexed_updated_at, Some(first.updated_at));
        assert_eq!(pinned_page.matches.len(), 1);
        assert_eq!(pinned_page.matches[0].message_id, "snapshot-message");
        transaction.commit().expect("finish read snapshot");

        let current_page =
            search_session_messages_db(&path, &second.id, "snapshot-needle", usize::MAX, &[], 10)
                .expect("search current snapshot");
        assert_eq!(
            current_page.indexed_source_revision.as_deref(),
            Some("revision-2")
        );
        assert_eq!(current_page.indexed_updated_at, Some(second.updated_at));
        assert!(current_page.matches.is_empty());
    }

    #[test]
    fn open_db_sets_busy_timeout_and_normal_synchronization() {
        // #357: every connection must carry a non-zero busy_timeout so a contended
        // writer blocks-and-retries instead of failing immediately with SQLITE_BUSY.
        let temp = TempDir::new().expect("tempdir");
        let conn = open_db(&temp.path().join("search.db")).expect("open");
        let timeout: i64 = conn
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .expect("read busy_timeout");
        assert_eq!(timeout, SQLITE_BUSY_TIMEOUT_MS as i64);
        let synchronous: i64 = conn
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .expect("read synchronous");
        assert_eq!(synchronous, 1, "fresh connections use NORMAL");
        conn.pragma_update(None, "synchronous", "FULL").unwrap();
        drop(conn);
        let reopened = open_db(&temp.path().join("search.db")).unwrap();
        let synchronous: i64 = reopened
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .unwrap();
        assert_eq!(synchronous, 1, "reopened connections reapply NORMAL");
    }

    #[tokio::test]
    async fn current_search_schema_allows_store_reopen_while_writer_is_active() {
        let temp = TempDir::new().unwrap();
        let first = crate::SessionStoreV2::new(temp.path().to_path_buf())
            .await
            .unwrap();
        let session = sample_session();
        first.search_index().upsert_session(&session).await.unwrap();
        let mut writer = open_db(&temp.path().join("session_search.db")).unwrap();
        let active_write = writer
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();

        let reopened = crate::SessionStoreV2::new(temp.path().to_path_buf())
            .await
            .expect("reopen with an active search writer");
        let matches = reopened.search_index().search("SQLite", 10).await.unwrap();
        assert!(matches.iter().any(|entry| entry.session_id == session.id));
        active_write.rollback().unwrap();
    }

    #[tokio::test]
    async fn populated_search_index_retains_data_and_connection_policy_across_init() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("search.db");
        let index = SessionSearchIndex::new(&path);
        index.init().await.unwrap();
        index.upsert_session(&sample_session()).await.unwrap();
        // Existing files use the same schema. Simulate the old opener on a
        // populated database before reopening through the per-connection policy.
        let legacy_connection = Connection::open(&path).unwrap();
        legacy_connection
            .pragma_update(None, "synchronous", "FULL")
            .unwrap();
        drop(legacy_connection);
        let title_before =
            serde_json::to_value(index.search("Compression", 10).await.unwrap()).unwrap();
        let message_before =
            serde_json::to_value(index.search("SQLite", 10).await.unwrap()).unwrap();
        for _ in 0..2 {
            index
                .init()
                .await
                .expect("existing index initialization remains idempotent");
            let connection = open_db(&path).unwrap();
            let timeout: i64 = connection
                .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
                .unwrap();
            let synchronous: i64 = connection
                .query_row("PRAGMA synchronous", [], |row| row.get(0))
                .unwrap();
            let journal: String = connection
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .unwrap();
            assert_eq!(timeout, 5000);
            assert_eq!(synchronous, 1);
            assert_eq!(journal, "wal");
            drop(connection);
            assert_eq!(
                serde_json::to_value(index.search("Compression", 10).await.unwrap()).unwrap(),
                title_before
            );
            assert_eq!(
                serde_json::to_value(index.search("SQLite", 10).await.unwrap()).unwrap(),
                message_before
            );
        }
    }

    #[test]
    #[ignore = "manual synthetic performance evidence for #1156"]
    fn benchmark_current_session_query_shape() {
        use std::time::Instant;

        fn percentile(samples: &[u128], percentile: usize) -> u128 {
            let index = (samples.len() - 1) * percentile / 100;
            samples[index]
        }

        for (distribution, message_count) in
            [("small", 64usize), ("typical", 1_000), ("largest", 5_000)]
        {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("search.db");
            init_db(&path).unwrap();
            let mut session = Session::new(format!("benchmark-{distribution}"), "test-model");
            for index in 0..message_count {
                let content = if index % 97 == 0 {
                    format!(
                        "synthetic item {index}: 我们要压缩上下文 context-v2 \
                         release_checklist_v2 /tmp/release-checklist.md"
                    )
                } else {
                    format!("synthetic ordinary history item {index} with stable payload")
                };
                let mut message = Message::user(content);
                message.id = format!("message-{index}");
                session.messages.push(message);
            }
            let write_started = Instant::now();
            upsert_session_db(&path, &session, None).unwrap();
            let initial_write_us = write_started.elapsed().as_micros();
            let db_bytes = std::fs::metadata(&path).unwrap().len();

            for (label, query) in [
                ("cjk_1_positive", "压"),
                ("cjk_2_positive", "压缩"),
                ("cjk_3_positive", "压缩上"),
                ("cjk_long_positive", "压缩上下文"),
                ("cjk_long_negative", "完全不存在"),
                ("latin_positive", "context"),
                ("latin_infix_positive", "lease_check"),
                ("latin_short_infix_positive", "el"),
                ("identifier_positive", "release_check"),
                ("path_positive", "/tmp/release-checklist.md"),
                ("mixed_positive", "压缩 context"),
                ("punctuation_negative", "---"),
            ] {
                let first_started = Instant::now();
                let first =
                    search_session_messages_db(&path, &session.id, query, usize::MAX, &[], 20)
                        .unwrap();
                let first_open_us = first_started.elapsed().as_micros();
                let mut warm_us = Vec::with_capacity(100);
                for _ in 0..100 {
                    let started = Instant::now();
                    let page =
                        search_session_messages_db(&path, &session.id, query, usize::MAX, &[], 20)
                            .unwrap();
                    assert_eq!(page.matches.len(), first.matches.len());
                    warm_us.push(started.elapsed().as_micros());
                }
                warm_us.sort_unstable();
                println!(
                    "BENCH search distribution={distribution} messages={message_count} \
                     query={label} first_open_us={first_open_us} warm_p50_us={} \
                     warm_p95_us={} warm_p99_us={} matches={} backend={}",
                    percentile(&warm_us, 50),
                    percentile(&warm_us, 95),
                    percentile(&warm_us, 99),
                    first.matches.len(),
                    first.query_backend
                );
            }

            let mut appended = Message::user("incremental synthetic 压缩上下文 context-v2");
            appended.id = "incremental-message".to_string();
            session.messages.push(appended);
            let incremental_started = Instant::now();
            let changes = upsert_session_db(&path, &session, None).unwrap();
            let incremental_write_us = incremental_started.elapsed().as_micros();
            println!(
                "BENCH index distribution={distribution} messages={message_count} \
                 initial_write_us={initial_write_us} incremental_write_us={incremental_write_us} \
                 db_bytes={db_bytes} incremental_changes={changes:?}"
            );
        }
    }

    #[tokio::test]
    async fn search_index_can_find_session_and_message_content() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");

        let session = sample_session();
        index.upsert_session(&session).await.expect("upsert");

        let title_matches = index.search("Compression", 10).await.expect("search title");
        assert!(!title_matches.is_empty());
        assert!(title_matches.iter().any(|m| m.session_id == session.id));

        let message_matches = index.search("SQLite", 10).await.expect("search message");
        assert!(!message_matches.is_empty());
        assert!(message_matches
            .iter()
            .any(|m| m.match_type == "message" || m.match_type == "session"));
    }

    #[test]
    #[ignore = "release benchmark for current-Session search in a shared index"]
    fn benchmark_scoped_history_search_in_shared_index() {
        use std::time::Instant;

        const SELECTED_MESSAGES: usize = 256;
        const LIMIT: usize = 20;
        const SAMPLES: usize = 20;

        fn add_session(path: &Path, id: &str, message_count: usize) {
            let mut session = Session::new(id, "test-model");
            for index in 0..message_count {
                let mut message = Message::user("needle shared history keyword fixture");
                message.id = format!("message-{index}");
                session.messages.push(message);
            }
            upsert_session_db(path, &session, None).unwrap();
        }

        for unrelated in [0, 20_000, 100_000] {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("search.db");
            init_db(&path).unwrap();
            let add_archive = |group| {
                for batch in 0..unrelated / 2_000 {
                    add_session(&path, &format!("archive-{group}-{batch}"), 1_000);
                }
            };
            add_archive("before");
            add_session(&path, "selected", SELECTED_MESSAGES);
            add_archive("after");

            let mut samples = Vec::with_capacity(SAMPLES);
            for iteration in 0..=SAMPLES {
                let started = Instant::now();
                let page =
                    search_session_messages_db(&path, "selected", "needle", usize::MAX, &[], LIMIT)
                        .unwrap();
                let elapsed = started.elapsed();
                assert!(page
                    .matches
                    .iter()
                    .map(|item| item.message_index)
                    .eq((SELECTED_MESSAGES - LIMIT..SELECTED_MESSAGES).rev()));
                assert!(page.matches.iter().all(|item| item.rank.is_some()));
                if iteration > 0 {
                    samples.push(elapsed);
                }
            }
            samples.sort_unstable();
            println!(
                "BENCH scoped-history unrelated={unrelated} p50_us={} p95_us={}",
                samples[(SAMPLES - 1) / 2].as_micros(),
                samples[(SAMPLES * 95).div_ceil(100) - 1].as_micros(),
            );
        }
    }

    #[tokio::test]
    async fn session_scoped_search_reads_compressed_and_active_messages_without_mutation() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");

        let mut target = Session::new("target-session", "test-model");
        let mut compressed = Message::user(
            "前置文字：现在可以搜索自己的历史消息；artifact /tmp/release-checklist.md",
        );
        compressed.id = "compressed-hit".to_string();
        compressed.compressed = true;
        compressed.compressed_by_event_id = Some("compression-event-1".to_string());
        target.add_message(compressed);
        let mut active = Message::assistant(
            format!("ACTIVE-HISTORY-SENTINEL {}", "x".repeat(2_000)),
            None,
        );
        active.id = "active-hit".to_string();
        target.add_message(active);

        let mut other = Session::new("other-session", "test-model");
        let mut other_message = Message::user("CROSS-SESSION-ONLY-SENTINEL");
        other_message.id = "other-hit".to_string();
        other.add_message(other_message);

        index.upsert_session(&target).await.unwrap();
        index.upsert_session(&other).await.unwrap();
        let before = serde_json::to_value(
            index
                .read_compressed_cache(&target.id, 0, 10, 2_000)
                .await
                .unwrap(),
        )
        .unwrap();

        let cjk = index
            .search_messages_in_session(&target.id, "搜索自己的历史", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert_eq!(cjk.matches.len(), 1);
        assert_eq!(cjk.matches[0].message_id, "compressed-hit");
        assert!(cjk.matches[0].compressed);
        assert_eq!(cjk.matches[0].match_source, "fts_cjk_bigram");
        assert!(!cjk.used_literal_fallback);
        assert!(cjk.matches[0].content_preview.contains("搜索自己的历史"));

        let path = index
            .search_messages_in_session(
                &target.id,
                "/tmp/release-checklist.md",
                usize::MAX,
                &[],
                10,
            )
            .await
            .unwrap();
        assert_eq!(path.matches.len(), 1);
        assert_eq!(path.matches[0].message_id, "compressed-hit");

        let active = index
            .search_messages_in_session(&target.id, "ACTIVE-HISTORY-SENTINEL", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert_eq!(active.matches.len(), 1);
        assert!(!active.matches[0].compressed);
        assert!(active.matches[0].content_preview.chars().count() <= 603);

        let cross_session = index
            .search_messages_in_session(
                &target.id,
                "CROSS-SESSION-ONLY-SENTINEL",
                usize::MAX,
                &[],
                10,
            )
            .await
            .unwrap();
        assert!(cross_session.matches.is_empty());

        let after = serde_json::to_value(
            index
                .read_compressed_cache(&target.id, 0, 10, 2_000)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            after, before,
            "search must not mutate compression cache rows"
        );
    }

    #[tokio::test]
    async fn session_scoped_search_honors_boundary_exclusions_and_safe_fts_terms() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");

        let mut session = Session::new("boundary-session", "test-model");
        for (id, content) in [
            ("prior", "release-checklist /tmp/release-checklist.md"),
            ("generated", "release-checklist generated search result"),
            ("current", "release-checklist current call"),
            ("future", "release-checklist future result"),
        ] {
            let mut message = Message::user(content);
            message.id = id.to_string();
            session.add_message(message);
        }
        index.upsert_session(&session).await.unwrap();

        let page = index
            .search_messages_in_session(
                &session.id,
                "release-checklist",
                2,
                &["generated".to_string()],
                10,
            )
            .await
            .unwrap();
        assert_eq!(
            page.matches
                .iter()
                .map(|hit| hit.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["prior"]
        );
    }

    async fn populate_rank_fixture(index: &SessionSearchIndex) -> Vec<Session> {
        let mut sessions = Vec::new();
        for (id, title, contents) in [
            ("rank-a", "nebula nebula nebula", vec!["nebula context"]),
            (
                "rank-b",
                "nebula",
                vec!["nebula sparse context", "messageonly token"],
            ),
            ("rank-c", "nebula", vec!["messageonly token"]),
            (
                "rank-d",
                "background",
                vec!["nebula nebula nebula", "messageonly token"],
            ),
        ] {
            let mut session = Session::new(id, "fixture-model");
            session.title = title.to_string();
            if id == "rank-c" {
                session.kind = SessionKind::Child;
                session.root_session_id = "rank-a".to_string();
                session.parent_session_id = Some("rank-a".to_string());
                session.pinned = true;
            }
            for (message_index, content) in contents.into_iter().enumerate() {
                let mut message = if message_index % 2 == 0 {
                    Message::user(content)
                } else {
                    Message::assistant(content, None)
                };
                message.id = format!("{id}-message-{message_index}");
                session.add_message(message);
            }
            index.upsert_session(&session).await.unwrap();
            sessions.push(session);
        }
        sessions
    }

    #[tokio::test]
    async fn production_search_queries_use_native_rank_without_temporary_order_sort() {
        let temp = TempDir::new().unwrap();
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.unwrap();
        populate_rank_fixture(&index).await;
        let connection = open_db(index.db_path()).unwrap();
        for (sql, query) in [
            (SESSION_SEARCH_SQL, build_fts_query("nebula")),
            (MESSAGE_SEARCH_SQL, build_message_fts_query("nebula")),
        ] {
            let mut statement = connection
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap();
            let plan = statement
                .query_map(params![query, 10], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(
                !plan
                    .iter()
                    .any(|step| step.contains("TEMP B-TREE") && step.contains("ORDER BY")),
                "production FTS ordering must not require a temporary ORDER BY tree: {plan:?}"
            );
        }
    }

    #[tokio::test]
    async fn message_rank_excludes_current_session_helper_projection_lengths() {
        let temp = TempDir::new().unwrap();
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.unwrap();
        let mut session = Session::new("global-rank-projection", "fixture-model");
        session.title = "background".to_string();

        let mut projection_heavy = Message::user(format!("needle {}", "a".repeat(512)));
        projection_heavy.id = "canonical-short".to_string();
        session.add_message(projection_heavy);
        let long_tail = (0..20)
            .map(|index| format!("w{index:02}"))
            .collect::<Vec<_>>()
            .join(" ");
        let mut canonical_long = Message::user(format!("needle {long_tail}"));
        canonical_long.id = "canonical-long".to_string();
        session.add_message(canonical_long);
        index.upsert_session(&session).await.unwrap();

        let connection = open_db(index.db_path()).unwrap();
        let projected_first: String = connection
            .query_row(
                "SELECT message_id FROM session_messages_current_search_fts
                 WHERE session_messages_current_search_fts MATCH ?1
                 ORDER BY session_messages_current_search_fts.rank LIMIT 1",
                [build_message_fts_query("needle")],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            projected_first, "canonical-long",
            "fixture must expose helper-token document-length distortion"
        );

        let results = index.search("needle", 1).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].message_id.as_deref(), Some("canonical-short"));

        let current_session = index
            .search_messages_in_session(&session.id, "needle", usize::MAX, &[], 1)
            .await
            .unwrap();
        assert_eq!(current_session.matches.len(), 1);
        assert_eq!(
            current_session.matches[0].message_id, "canonical-short",
            "current-Session candidates must rank against canonical content, not helper grams"
        );
        assert!(current_session.matches[0].rank.is_some());
    }

    #[tokio::test]
    async fn session_scoped_search_ranks_interleaved_rows_before_the_boundary() {
        let temp = TempDir::new().unwrap();
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.unwrap();

        let mut selected = Session::new("interleaved-target", "fixture-model");
        let mut exact = Message::user("needle first");
        exact.id = "exact".to_string();
        selected.add_message(exact);
        index.upsert_session(&selected).await.unwrap();

        let mut other = Session::new("interleaved-other", "fixture-model");
        let mut shared_id = Message::user("needle");
        shared_id.id = "exact".to_string();
        other.add_message(shared_id);
        index.upsert_session(&other).await.unwrap();

        let mut helper_only = Message::user("hayneedle");
        helper_only.id = "substring".to_string();
        selected.add_message(helper_only);
        index.upsert_session(&selected).await.unwrap();

        let page = index
            .search_messages_in_session(&selected.id, "needle", usize::MAX, &[], 10)
            .await
            .unwrap();
        assert_eq!(
            page.matches
                .iter()
                .map(|hit| hit.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["exact", "substring"],
        );
        assert!(page.matches[0].rank.is_some());
        assert!(page.matches[1].rank.is_none());

        let bounded = index
            .search_messages_in_session(&selected.id, "needle", 1, &[], 10)
            .await
            .unwrap();
        assert_eq!(bounded.matches.len(), 1);
        assert_eq!(bounded.matches[0].message_id, "exact");
        assert_eq!(bounded.matches[0].rank, page.matches[0].rank);
    }

    #[tokio::test]
    async fn native_rank_preserves_bm25_scores_snippets_metadata_and_session_first_results() {
        use std::collections::HashMap;

        let temp = TempDir::new().unwrap();
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.unwrap();
        let sessions = populate_rank_fixture(&index).await;
        let connection = open_db(index.db_path()).unwrap();
        for query in ["nebula", "messageonly"] {
            // Use the previous explicit bm25 ordering as the score/snippet
            // oracle, keyed by identity so equal ranks imply no tie order.
            let mut expected = HashMap::new();
            for (sql, table, score_column, snippet_column, message_column) in [
                (SESSION_SEARCH_SQL, "sessions_search_fts", 3, 4, None),
                (
                    MESSAGE_SEARCH_SQL,
                    "session_messages_search_fts",
                    7,
                    11,
                    Some(8),
                ),
            ] {
                let baseline = sql.replace(
                    &format!("ORDER BY {table}.rank"),
                    &format!("ORDER BY bm25({table})"),
                );
                let mut statement = connection.prepare(&baseline).unwrap();
                let fts_query = if message_column.is_some() {
                    build_message_fts_query(query)
                } else {
                    build_fts_query(query)
                };
                let rows = statement
                    .query_map(params![fts_query, 200], |row| {
                        Ok((
                            (
                                row.get::<_, String>(0)?,
                                message_column
                                    .map(|column| row.get::<_, String>(column))
                                    .transpose()?,
                            ),
                            (
                                row.get::<_, f64>(score_column)?,
                                row.get::<_, Option<String>>(snippet_column)?,
                            ),
                        ))
                    })
                    .unwrap();
                for row in rows {
                    let (key, value) = row.unwrap();
                    assert!(expected.insert(key, value).is_none());
                }
            }
            let matches = index.search(query, 200).await.unwrap();
            assert_eq!(matches.len(), expected.len());
            assert_eq!(
                matches
                    .iter()
                    .map(|hit| (hit.session_id.clone(), hit.message_id.clone()))
                    .collect::<std::collections::HashSet<_>>(),
                expected
                    .keys()
                    .cloned()
                    .collect::<std::collections::HashSet<_>>(),
                "all matching identities survive even when bm25 scores tie"
            );
            for hit in &matches {
                let (rank, snippet) = expected
                    .get(&(hit.session_id.clone(), hit.message_id.clone()))
                    .unwrap();
                assert_eq!(hit.rank, *rank);
                assert_eq!(hit.content_preview, *snippet);
                let session = sessions
                    .iter()
                    .find(|session| session.id == hit.session_id)
                    .unwrap();
                assert_eq!(hit.session_title, session.title);
                assert_eq!(
                    hit.session_kind,
                    if session.kind == SessionKind::Child {
                        "child"
                    } else {
                        "root"
                    }
                );
                assert_eq!(hit.root_session_id, session.root_session_id);
                assert_eq!(hit.parent_session_id, session.parent_session_id);
                assert_eq!(hit.pinned, session.pinned);
                assert_eq!(hit.updated_at, session.updated_at);
                if let Some(message_id) = &hit.message_id {
                    let (message_index, message) = session
                        .messages
                        .iter()
                        .enumerate()
                        .find(|(_, message)| &message.id == message_id)
                        .unwrap();
                    assert_eq!(hit.match_type, "message");
                    assert_eq!(hit.message_index, Some(message_index));
                    assert_eq!(
                        hit.role.as_deref(),
                        Some(if message.role == Role::User {
                            "user"
                        } else {
                            "assistant"
                        })
                    );
                } else {
                    assert_eq!(hit.match_type, "session");
                    assert!(hit.message_index.is_none());
                    assert!(hit.role.is_none());
                }
            }
            for match_type in ["session", "message"] {
                let ranks = matches
                    .iter()
                    .filter(|hit| hit.match_type == match_type)
                    .map(|hit| hit.rank)
                    .collect::<Vec<_>>();
                assert!(ranks.windows(2).all(|pair| pair[0] <= pair[1]));
            }
            if query == "nebula" {
                assert!(matches[..3].iter().all(|hit| hit.match_type == "session"));
                assert!(matches[3..].iter().all(|hit| hit.match_type == "message"));
                let tied = matches
                    .iter()
                    .filter(|hit| {
                        hit.match_type == "session"
                            && matches!(hit.session_id.as_str(), "rank-b" | "rank-c")
                    })
                    .collect::<Vec<_>>();
                assert_eq!(tied.len(), 2);
                assert_eq!(tied[0].rank, tied[1].rank);
                for limit in [1, 2, 3, 4] {
                    let limited = index.search(query, limit).await.unwrap();
                    assert_eq!(limited.len(), limit);
                    assert!(limited[..limit.min(3)]
                        .iter()
                        .all(|hit| hit.match_type == "session"));
                    if limit > 3 {
                        assert_eq!(limited[3].match_type, "message");
                    }
                }
            } else {
                assert_eq!(matches.len(), 3);
                assert!(matches.iter().all(|hit| hit.match_type == "message"));
                assert!(matches.iter().all(|hit| hit.rank == matches[0].rank));
            }
            assert!(index.search(query, 0).await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn native_rank_preserves_result_limit_cap_for_sessions_and_messages() {
        let temp = TempDir::new().unwrap();
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.unwrap();
        for id in 0..205 {
            let mut session = Session::new(format!("capacity-{id}"), "fixture-model");
            session.title = "titlecapacity".to_string();
            session.add_message(Message::user("messagecapacity"));
            index.upsert_session(&session).await.unwrap();
        }
        for (query, match_type) in [("titlecapacity", "session"), ("messagecapacity", "message")] {
            let rows = index.search(query, usize::MAX).await.unwrap();
            assert_eq!(rows.len(), 200);
            assert!(rows.iter().all(|hit| hit.match_type == match_type));
            let identities = rows
                .iter()
                .map(|hit| (&hit.session_id, &hit.message_id))
                .collect::<std::collections::HashSet<_>>();
            assert_eq!(identities.len(), 200);
            // All scores tie; the contract limits the count, not which tied
            // identities SQLite happens to place on either side of the cutoff.
            assert!(rows.iter().all(|hit| hit.rank == rows[0].rank));
            assert!(index.search(query, 0).await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn search_index_delete_session_removes_results() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");

        let session = sample_session();
        index.upsert_session(&session).await.expect("upsert");
        assert!(!index
            .search("Compression", 10)
            .await
            .expect("pre-search")
            .is_empty());

        index.delete_session(&session.id).await.expect("delete");
        assert!(index
            .search("Compression", 10)
            .await
            .expect("post-search")
            .is_empty());
    }

    #[tokio::test]
    async fn search_index_ignores_superseded_upserts() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");

        let mut newest = sample_session();
        newest.title = "Newest searchable revision".to_string();
        newest.updated_at = Utc::now();
        index.upsert_session(&newest).await.expect("newest upsert");

        let mut stale = newest.clone();
        stale.title = "Superseded searchable revision".to_string();
        stale.updated_at = newest.updated_at - Duration::days(8);
        index.upsert_session(&stale).await.expect("stale no-op");

        let newest_matches = index.search("Newest", 10).await.expect("search newest");
        assert!(newest_matches
            .iter()
            .any(|entry| entry.session_id == newest.id));
        let stale_matches = index.search("Superseded", 10).await.expect("search stale");
        assert!(stale_matches
            .iter()
            .all(|entry| entry.session_id != newest.id));
    }

    #[test]
    fn recent_window_policy_works() {
        assert!(should_index_session(Utc::now() - Duration::days(3)));
        assert!(!should_index_session(Utc::now() - Duration::days(8)));
        assert!(should_purge_session(Utc::now() - Duration::days(11)));
        assert!(!should_purge_session(Utc::now() - Duration::days(5)));
    }

    #[tokio::test]
    async fn read_compressed_cache_returns_summary_and_compressed_rows() {
        let temp = TempDir::new().expect("tempdir");
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        index.init().await.expect("init");

        let mut session = sample_session();
        session.conversation_summary = Some(ConversationSummary::new(
            "compressed summary for recall",
            2,
            30,
        ));
        session.add_message(Message::user("older user detail"));
        session.add_message(Message::assistant("older assistant detail", None));
        if let Some(message) = session.messages.get_mut(1) {
            message.compressed = true;
        }
        if let Some(message) = session.messages.get_mut(2) {
            message.compressed = true;
        }

        index.upsert_session(&session).await.expect("upsert");

        let snapshot = index
            .read_compressed_cache(&session.id, 0, 10, 200)
            .await
            .expect("read compressed cache");
        assert_eq!(snapshot.session_id, session.id);
        assert_eq!(
            snapshot.summary.as_deref(),
            Some("compressed summary for recall")
        );
        assert_eq!(snapshot.total_compressed_messages, 2);
        assert_eq!(snapshot.messages.len(), 2);
        assert!(snapshot.messages[0].content_len > 0);
    }
}
