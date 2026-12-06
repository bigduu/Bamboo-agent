//! Rebuildable search over committed, user-visible local chat messages.

use super::*;

use crate::search_index::{
    cjk_bigram_projection, literal_excerpt, literal_trigram_projection, message_search_plan,
    register_message_matcher, session_message_content_matches,
};
use bamboo_domain::sha256_hex;
use rusqlite::OpenFlags;
use std::borrow::Cow;
use std::io::Read;

const MAX_QUERY_CHARS: usize = 256;
const MAX_MATCHES: usize = 50;
const PREVIEW_CHARS: usize = 240;
const LITERAL_SEARCH_WINDOW: i64 = 2048;

#[derive(Debug)]
pub struct MessageSearchHit {
    pub session_id: String,
    pub message_id: String,
    pub role: Role,
    pub created_at: DateTime<Utc>,
    pub content_preview: String,
}

#[derive(Debug, Default)]
pub(super) struct PendingSearch {
    generation: u64,
    chats: HashMap<String, u64>,
}

impl PendingSearch {
    fn mark(&mut self, id: &str) {
        self.generation = self.generation.wrapping_add(1);
        self.chats.insert(id.to_owned(), self.generation);
    }
}

#[derive(Default)]
struct Checkpoint {
    position: Position,
    last_offset: u64,
    last_digest: String,
    prefix: Option<RecordSource>,
}

#[derive(Clone)]
struct RecordSource {
    offset: u64,
    digest: String,
}

impl RecordSource {
    fn read(&self, reader: &mut impl BufRead, remaining: u64) -> io::Result<Option<Record>> {
        let mut bytes = Vec::new();
        if !read_complete_line(reader, &mut bytes, remaining)? || sha256_hex(&bytes) != self.digest
        {
            return Ok(None);
        }
        serde_json::from_slice(&bytes).map(Some).map_err(invalid)
    }
}

impl Store {
    pub(super) fn mark_search_dirty(&self, id: &str) {
        self.search_pending.lock().unwrap().mark(id);
    }

    /// Schedule startup recovery without reading transcripts on the Host request path.
    pub fn queue_search_backfill(&self, known: &HashSet<String>) -> io::Result<()> {
        let previous = self.read_search_index().and_then(|db| {
            let Some(db) = db else {
                return Ok(Vec::new());
            };
            let mut rows = db
                .prepare("SELECT chat_id FROM chat_search_checkpoint")
                .map_err(db_error)?;
            let ids = rows
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(db_error)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(db_error)?;
            Ok(ids)
        });
        let mut pending = self.search_pending.lock().unwrap();
        for id in known.iter().filter(|id| is_local_chat_id(id)) {
            pending.mark(id);
        }
        for id in previous?.into_iter().filter(|id| is_local_chat_id(id)) {
            pending.mark(&id);
        }
        Ok(())
    }

    /// Update the text projection from queued journals. The caller can retry
    /// a busy journal after its writer releases the lock.
    pub fn flush_search_index(&self) -> io::Result<()> {
        let pending = self.search_pending.lock().unwrap().chats.clone();
        if pending.is_empty() {
            return Ok(());
        }

        let mut db = self.index_connection()?;
        if !search_schema_present(&db)? {
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if !search_schema_present(&tx)? {
                tx.execute_batch(
                    "CREATE TABLE IF NOT EXISTS chat_search_checkpoint (
                         chat_id TEXT PRIMARY KEY, log_bytes INTEGER NOT NULL,
                         record_seq INTEGER NOT NULL, last_offset INTEGER NOT NULL,
                         last_digest TEXT NOT NULL, prefix_offset INTEGER, prefix_hash TEXT
                     );
                     CREATE TABLE IF NOT EXISTS chat_search_source (
                         rowid INTEGER PRIMARY KEY, chat_id TEXT NOT NULL, message_id TEXT NOT NULL,
                         byte_offset INTEGER NOT NULL, record_hash TEXT NOT NULL,
                         prefix_offset INTEGER, prefix_hash TEXT,
                         UNIQUE (chat_id, message_id)
                     );
                     CREATE VIRTUAL TABLE IF NOT EXISTS chat_search_fts USING fts5(
                         content, content_cjk_bigrams, content_literal_trigrams
                     );
                     DELETE FROM chat_search_checkpoint;
                     DELETE FROM chat_search_source;
                     DELETE FROM chat_search_fts;",
                )
                .map_err(db_error)?;
            }
            tx.commit().map_err(db_error)?;
        }

        let mut retry = None;
        for (id, generation) in pending {
            let result = (|| {
                let tx = db
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(db_error)?;
                // Capture a durable prefix under the writer lock. Decoding,
                // indexing and committing run after releasing that lock.
                match self.open_committed_prefix(&id) {
                    Ok((file, end)) => refresh_chat(&tx, &id, file, end)?,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        clear_chat(&tx, &id)?;
                        tx.execute("DELETE FROM chat_list WHERE id = ?1", [&id])
                            .map_err(db_error)?;
                    }
                    Err(error) => return Err(error),
                }
                tx.commit().map_err(db_error)?;
                let mut pending = self.search_pending.lock().unwrap();
                if pending.chats.get(&id) == Some(&generation) {
                    pending.chats.remove(&id);
                }
                Ok(())
            })();
            if let Err(error) = result {
                retry.get_or_insert(error);
            }
        }
        retry.map_or(Ok(()), Err)
    }

    fn open_committed_prefix(&self, id: &str) -> io::Result<(File, u64)> {
        let path = self.path(id)?;
        let _ownership = self.lock(id)?;
        let file = File::open(path)?;
        let end = file.metadata()?.len();
        Ok((file, end))
    }

    /// Return bounded matches from committed local chat history. Verify each
    /// derived candidate at its journal offset so stale index rows cannot
    /// return text from a deleted or replaced chat. Short literal queries also
    /// consider the most recent 2048 rows of indexed text.
    pub fn search_messages(&self, query: &str, limit: usize) -> io::Result<Vec<MessageSearchHit>> {
        self.search_messages_scoped(query, None, limit)
    }

    /// Apply an exact chat scope before selecting ranked or literal candidates.
    pub fn search_messages_scoped(
        &self,
        query: &str,
        session_id: Option<&str>,
        limit: usize,
    ) -> io::Result<Vec<MessageSearchHit>> {
        let query = query.trim();
        if query.chars().take(MAX_QUERY_CHARS + 1).count() > MAX_QUERY_CHARS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Local chat search query is too long",
            ));
        }
        let limit = limit.min(MAX_MATCHES);
        if query.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let (fts_query, needs_literal_fallback) = message_search_plan(query);
        let Some(db) = self.read_search_index()? else {
            return Ok(Vec::new());
        };
        register_message_matcher(&db)?;
        let mut statement = db
            .prepare(
                "WITH ranked AS MATERIALIZED (
                     SELECT chat_search_fts.rowid FROM chat_search_fts
                     JOIN chat_search_source s ON s.rowid = chat_search_fts.rowid
                     WHERE ?1 IS NOT NULL AND chat_search_fts MATCH ?1
                       AND (?6 IS NULL OR s.chat_id = ?6)
                     ORDER BY chat_search_fts.rank LIMIT ?2
                 ), recent AS MATERIALIZED (
                     SELECT rowid FROM chat_search_source WHERE ?3 AND (?6 IS NULL OR chat_id = ?6)
                     ORDER BY rowid DESC LIMIT ?4
                 ), literal AS MATERIALIZED (
                     SELECT recent.rowid FROM recent JOIN chat_search_fts f ON f.rowid = recent.rowid
                     WHERE bamboo_session_match_class(f.content, ?5) > 0
                     AND recent.rowid NOT IN (SELECT rowid FROM ranked)
                     ORDER BY recent.rowid DESC LIMIT ?2
                 ), candidates AS (SELECT rowid FROM ranked UNION ALL SELECT rowid FROM literal)
                 SELECT s.chat_id, s.message_id, s.byte_offset, s.record_hash, s.prefix_offset, s.prefix_hash
                 FROM candidates JOIN chat_search_source s ON s.rowid = candidates.rowid",
            )
            .map_err(db_error)?;
        // The FTS projections can yield false positives for non-contiguous
        // grams. Read a bounded candidate window and verify actual content.
        let mut rows = statement
            .query(params![
                fts_query,
                (limit * 8) as i64,
                needs_literal_fallback,
                LITERAL_SEARCH_WINDOW,
                query,
                session_id,
            ])
            .map_err(db_error)?;
        let mut matches = Vec::new();
        while let Some(row) = rows.next().map_err(db_error)? {
            let id: String = row.get(0).map_err(db_error)?;
            let message_id: String = row.get(1).map_err(db_error)?;
            let source_ref = RecordSource {
                offset: read_offset(row, 2).map_err(db_error)?,
                digest: row.get(3).map_err(db_error)?,
            };
            let prefix = read_optional_source(row, 4).map_err(db_error)?;
            let file = match File::open(self.path(&id)?) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let end = file.metadata()?.len();
            let mut source = BufReader::new(file);
            source.seek(SeekFrom::Start(source_ref.offset))?;
            let Some(record) =
                source_ref.read(&mut source, end.saturating_sub(source_ref.offset))?
            else {
                continue;
            };
            let Some(message) = visible_message(&record).filter(|message| message.id == message_id)
            else {
                continue;
            };
            let Some(content) = search_text(message, &record, prefix.as_ref(), &mut source, end)?
                .filter(|text| session_message_content_matches(text, query))
            else {
                continue;
            };
            matches.push(MessageSearchHit {
                session_id: id,
                message_id,
                role: message.role.clone(),
                created_at: message.created_at,
                content_preview: literal_excerpt(&content, query, PREVIEW_CHARS),
            });
            if matches.len() == limit {
                break;
            }
        }
        Ok(matches)
    }

    fn read_search_index(&self) -> io::Result<Option<Connection>> {
        let path = self.directory.join("index.sqlite3");
        if !path.try_exists()? {
            return Ok(None);
        }
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(db_error)?;
        Ok(search_schema_present(&db)?.then_some(db))
    }
}

fn search_schema_present(db: &Connection) -> io::Result<bool> {
    db.query_row(
        "SELECT COUNT(*) = 3 FROM sqlite_schema WHERE type = 'table'
         AND name IN ('chat_search_checkpoint', 'chat_search_source', 'chat_search_fts')",
        [],
        |row| row.get(0),
    )
    .map_err(db_error)
}

fn read_offset(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(column)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

fn read_optional_source(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<Option<RecordSource>> {
    let digest: Option<String> = row.get(column + 1)?;
    digest
        .map(|digest| {
            Ok(RecordSource {
                offset: read_offset(row, column)?,
                digest,
            })
        })
        .transpose()
}

fn optional_offset(source: Option<&RecordSource>) -> io::Result<Option<i64>> {
    source
        .map(|source| i64::try_from(source.offset).map_err(invalid))
        .transpose()
}

fn refresh_chat(db: &Connection, id: &str, file: File, end: u64) -> io::Result<()> {
    let mut checkpoint = db
        .query_row(
            "SELECT log_bytes, record_seq, last_offset, last_digest, prefix_offset, prefix_hash
             FROM chat_search_checkpoint WHERE chat_id = ?1",
            [id],
            |row| {
                Ok(Checkpoint {
                    position: Position {
                        len: read_offset(row, 0)?,
                        seq: read_offset(row, 1)?,
                    },
                    last_offset: read_offset(row, 2)?,
                    last_digest: row.get(3)?,
                    prefix: read_optional_source(row, 4)?,
                })
            },
        )
        .optional()
        .map_err(db_error)?
        .unwrap_or_default();

    let mut source = BufReader::new(file);
    let mut bytes = Vec::new();
    if checkpoint.position.seq != 0 {
        source.seek(SeekFrom::Start(checkpoint.last_offset))?;
        if !read_complete_line(
            &mut source,
            &mut bytes,
            end.saturating_sub(checkpoint.last_offset),
        )? || source.stream_position()? != checkpoint.position.len
            || sha256_hex(&bytes) != checkpoint.last_digest
        {
            clear_chat(db, id)?;
            checkpoint = Checkpoint::default();
        }
    }

    source.seek(SeekFrom::Start(checkpoint.position.len))?;
    let mut replay = (checkpoint.position.seq == 0).then(Transcript::default);
    while read_complete_line(&mut source, &mut bytes, end - checkpoint.position.len)? {
        let record: Record = serde_json::from_slice(&bytes).map_err(invalid)?;
        if record.version != FORMAT_VERSION || record.seq != checkpoint.position.seq + 1 {
            return Err(invalid(
                "Invalid local chat search record version or sequence",
            ));
        }
        if let Some(log) = replay.as_ref() {
            log.validate(&record)?;
        }
        let offset = checkpoint.position.len;
        let digest = sha256_hex(&bytes);
        let prefix = match &record.kind {
            RecordKind::TurnAccepted { .. } => None,
            RecordKind::DelegationRequested { request, .. } if !request.content.is_empty() => {
                Some(RecordSource {
                    offset,
                    digest: digest.clone(),
                })
            }
            _ => checkpoint.prefix.take(),
        };
        if let Some(message) = visible_message(&record) {
            let reply_prefix = prefix.as_ref().filter(|_| message.role == Role::Assistant);
            let text = search_text(message, &record, reply_prefix, &mut source, end)?.ok_or_else(
                || invalid("Local chat search reply has no matching delegation prefix"),
            )?;
            if reply_prefix.is_some() {
                source.seek(SeekFrom::Start(offset + bytes.len() as u64))?;
            }
            if !text.trim().is_empty() {
                db.execute(
                    "INSERT INTO chat_search_source (chat_id, message_id, byte_offset, record_hash,
                 prefix_offset, prefix_hash) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        id,
                        message.id,
                        i64::try_from(offset).map_err(invalid)?,
                        digest,
                        optional_offset(reply_prefix)?,
                        reply_prefix.map(|record| record.digest.as_str()),
                    ],
                )
                .map_err(db_error)?;
                db.execute(
                    "INSERT INTO chat_search_fts (rowid, content, content_cjk_bigrams,
                 content_literal_trigrams) VALUES (?1, ?2, ?3, ?4)",
                    params![
                        db.last_insert_rowid(),
                        text.as_ref(),
                        cjk_bigram_projection(&text),
                        literal_trigram_projection(&text),
                    ],
                )
                .map_err(db_error)?;
            }
        }
        checkpoint = Checkpoint {
            position: Position {
                len: offset + bytes.len() as u64,
                seq: record.seq,
            },
            last_offset: offset,
            last_digest: digest,
            prefix: prefix.filter(|_| !matches!(record.kind, RecordKind::TurnFinished { .. })),
        };
        if let Some(log) = replay.as_mut() {
            log.apply(record, bytes.len());
        }
    }
    if checkpoint.position.seq != 0 {
        db.execute(
            "INSERT INTO chat_search_checkpoint VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(chat_id) DO UPDATE SET log_bytes=excluded.log_bytes,
             record_seq=excluded.record_seq, last_offset=excluded.last_offset,
             last_digest=excluded.last_digest, prefix_offset=excluded.prefix_offset,
             prefix_hash=excluded.prefix_hash WHERE log_bytes != excluded.log_bytes",
            params![
                id,
                i64::try_from(checkpoint.position.len).map_err(invalid)?,
                i64::try_from(checkpoint.position.seq).map_err(invalid)?,
                i64::try_from(checkpoint.last_offset).map_err(invalid)?,
                checkpoint.last_digest,
                optional_offset(checkpoint.prefix.as_ref())?,
                checkpoint
                    .prefix
                    .as_ref()
                    .map(|record| record.digest.as_str()),
            ],
        )
        .map_err(db_error)?;
    }
    Ok(())
}

fn clear_chat(db: &Connection, id: &str) -> io::Result<()> {
    db.execute(
        "DELETE FROM chat_search_fts WHERE rowid IN
         (SELECT rowid FROM chat_search_source WHERE chat_id = ?1)",
        [id],
    )
    .map_err(db_error)?;
    db.execute("DELETE FROM chat_search_source WHERE chat_id = ?1", [id])
        .map_err(db_error)?;
    db.execute(
        "DELETE FROM chat_search_checkpoint WHERE chat_id = ?1",
        [id],
    )
    .map_err(db_error)?;
    Ok(())
}

fn read_complete_line(
    source: &mut impl BufRead,
    bytes: &mut Vec<u8>,
    remaining: u64,
) -> io::Result<bool> {
    bytes.clear();
    source.take(remaining).read_until(b'\n', bytes)?;
    Ok(bytes.last() == Some(&b'\n'))
}

fn visible_message(record: &Record) -> Option<&Message> {
    let message = match &record.kind {
        RecordKind::TurnAccepted { input } => &input.user,
        RecordKind::TurnFinished {
            outcome: Outcome::Completed { assistant, .. },
            ..
        } => assistant.as_ref(),
        _ => return None,
    };
    (!is_hidden_from_ui(message)).then_some(message)
}

fn search_text<'a>(
    message: &'a Message,
    record: &Record,
    prefix: Option<&RecordSource>,
    source: &mut (impl BufRead + Seek),
    end: u64,
) -> io::Result<Option<Cow<'a, str>>> {
    let Some(prefix) = prefix else {
        return Ok(Some(Cow::Borrowed(&message.content)));
    };
    let RecordKind::TurnFinished { message_id, .. } = &record.kind else {
        return Ok(None);
    };
    source.seek(SeekFrom::Start(prefix.offset))?;
    match prefix.read(source, end.saturating_sub(prefix.offset))? {
        Some(Record {
            kind:
                RecordKind::DelegationRequested {
                    message_id: request_id,
                    request,
                    ..
                },
            ..
        }) if request_id == *message_id => Ok(Some(Cow::Owned(assembled_reply_content(
            &request.content,
            &message.content,
        )))),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_chat::tests::{completed, input};

    #[test]
    fn captured_search_prefix_does_not_lock_writers_or_index_later_appends() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let user = input("The durable opening question");
        let user_id = user.user.id.clone();
        let id = session_id(Uuid::parse_str(&user_id).unwrap());
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user).unwrap())
            .unwrap();
        drop(writer);
        store.flush_search_index().unwrap();

        let (captured, end) = store.open_committed_prefix(&id).unwrap();
        let mut transcript = store.load(&id).unwrap();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        let reply = transcript
            .finish(&id, user_id, completed("A subsequent answer"))
            .unwrap();
        writer.append(&reply).unwrap();

        let mut db = store.index_connection().unwrap();
        let tx = db.transaction().unwrap();
        refresh_chat(&tx, &id, captured, end).unwrap();
        tx.commit().unwrap();
        assert!(store.search_messages("subsequent", 10).unwrap().is_empty());
        drop(writer);
        store.flush_search_index().unwrap();
        assert_eq!(store.search_messages("subsequent", 10).unwrap().len(), 1);
    }

    #[test]
    fn deletion_does_not_wait_for_the_shared_sqlite_writer() {
        use std::sync::mpsc;
        use std::time::Duration;

        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let user = input("Delete the stale lighthouse journal");
        let id = session_id(Uuid::parse_str(&user.user.id).unwrap());
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user).unwrap())
            .unwrap();
        drop(writer);
        store.flush_index().unwrap();
        store.flush_search_index().unwrap();

        let mut db = store.index_connection().unwrap();
        let locked = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let (finished, result) = mpsc::channel();
        let deletion = std::thread::spawn({
            let store = store.clone();
            let id = id.clone();
            move || finished.send(store.delete(&id))
        });
        let result = result.recv_timeout(Duration::from_secs(2));
        locked.commit().unwrap();
        deletion.join().unwrap().unwrap();
        result
            .expect("journal deletion must not wait for the SQLite write lock")
            .unwrap();
        assert!(store.search_messages("lighthouse", 10).unwrap().is_empty());
        store.flush_search_index().unwrap();
        assert_eq!(
            db.query_row(
                "SELECT COUNT(*) FROM chat_list WHERE id = ?1",
                [id],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }
}
