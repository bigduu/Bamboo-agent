use std::collections::HashMap;

use bamboo_domain::session::history::is_hidden_from_ui;

use super::{
    cjk_bigram_projection, literal_trigram_projection, params, session_history_search_artifact_ids,
    Connection, OptionalExtension, Role, Session, SessionKind,
};

// Counts track logical ordinary/FTS rows, excluding FTS shadow-table internals.
// A message FTS change is counted once even though the canonical global row and
// current-Session projection row share one transactional repair lifecycle.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Changes {
    pub sessions: usize,
    pub messages: usize,
    pub session_fts: usize,
    pub message_fts: usize,
}

pub(super) const DELETE_SESSION_FTS: &str = "DELETE FROM sessions_search_fts WHERE rowid IN
    (SELECT search_rowid FROM sessions_search WHERE session_id = ?1)";
pub(super) const DELETE_MESSAGE_FTS: &str = "DELETE FROM session_messages_search_fts WHERE rowid IN
    (SELECT search_rowid FROM session_messages_search WHERE session_id = ?1)";
pub(super) const DELETE_CURRENT_MESSAGE_FTS: &str =
    "DELETE FROM session_messages_current_search_fts WHERE rowid IN
    (SELECT search_rowid FROM session_messages_search WHERE session_id = ?1)";
const DELETE_MESSAGE_FTS_ROW: &str = "DELETE FROM session_messages_search_fts WHERE rowid = ?1";
const DELETE_CURRENT_MESSAGE_FTS_ROW: &str =
    "DELETE FROM session_messages_current_search_fts WHERE rowid = ?1";

#[derive(Debug, PartialEq, Eq)]
struct MessageMetadata {
    rowid: i64,
    index: i64,
    role: String,
    compressed: bool,
    created_at: String,
    history_search_artifact: bool,
}

fn sync_session_row(
    conn: &Connection,
    session: &Session,
    source_revision: Option<&str>,
) -> rusqlite::Result<Changes> {
    let summary = session
        .conversation_summary
        .as_ref()
        .map(|summary| summary.content.as_str());
    let sessions = conn.execute(
        "INSERT INTO sessions_search
            (session_id, title, kind, root_session_id, parent_session_id, pinned, updated_at, summary,
             source_revision)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(session_id) DO UPDATE SET
            title=excluded.title, kind=excluded.kind, root_session_id=excluded.root_session_id,
            parent_session_id=excluded.parent_session_id, pinned=excluded.pinned,
            updated_at=excluded.updated_at, summary=excluded.summary,
            source_revision=excluded.source_revision
         WHERE title IS NOT excluded.title OR kind IS NOT excluded.kind
            OR root_session_id IS NOT excluded.root_session_id
            OR parent_session_id IS NOT excluded.parent_session_id
            OR pinned IS NOT excluded.pinned OR updated_at IS NOT excluded.updated_at
            OR summary IS NOT excluded.summary
            OR source_revision IS NOT excluded.source_revision",
        params![
            session.id,
            session.title,
            match session.kind {
                SessionKind::Root => "root",
                SessionKind::Child => "child",
            },
            session.root_session_id,
            session.parent_session_id,
            session.pinned,
            session.updated_at.to_rfc3339(),
            summary,
            source_revision,
        ],
    )?;
    let mut changes = Changes {
        sessions,
        ..Default::default()
    };
    let rowid: i64 = conn.query_row(
        "SELECT search_rowid FROM sessions_search WHERE session_id = ?1",
        [&session.id],
        |row| row.get(0),
    )?;
    let fts_matches = conn
        .query_row(
            "SELECT session_id, title, summary FROM sessions_search_fts WHERE rowid = ?1",
            [rowid],
            |row| {
                Ok(
                    row.get::<_, Option<String>>(0)?.as_deref() == Some(&session.id)
                        && row.get::<_, Option<String>>(1)?.as_deref() == Some(&session.title)
                        && row.get::<_, Option<String>>(2)?.as_deref()
                            == Some(summary.unwrap_or_default()),
                )
            },
        )
        .optional()?
        .unwrap_or(false);
    if !fts_matches {
        changes.session_fts = conn.execute(
            "INSERT OR REPLACE INTO sessions_search_fts (rowid, session_id, title, summary)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                rowid,
                session.id,
                session.title,
                summary.unwrap_or_default()
            ],
        )?;
    }
    Ok(changes)
}

// Equal bytes already match a valid Rust string. On a mismatch let rusqlite
// retain the existing NULL semantics and column-specific conversion errors.
fn fts_text_matches(
    row: &rusqlite::Row<'_>,
    column: usize,
    expected: &str,
) -> rusqlite::Result<bool> {
    if matches!(row.get_ref(column)?, rusqlite::types::ValueRef::Text(bytes) if bytes == expected.as_bytes())
    {
        return Ok(true);
    }
    Ok(row.get::<_, Option<String>>(column)?.as_deref() == Some(expected))
}

// The ordinary table requires TEXT, including for rows about to be deleted.
// Equal bytes match a valid Rust string. For other values preserve rusqlite's
// conversion errors without keeping the previous message body in the delta.
fn message_text_matches(
    row: &rusqlite::Row<'_>,
    column: usize,
    expected: Option<&str>,
) -> rusqlite::Result<bool> {
    if let rusqlite::types::ValueRef::Text(bytes) = row.get_ref(column)? {
        if expected.is_some_and(|text| text.as_bytes() == bytes) {
            return Ok(true);
        }
        if std::str::from_utf8(bytes).is_ok() {
            return Ok(false);
        }
    }
    Ok(Some(row.get::<_, String>(column)?.as_str()) == expected)
}

pub(super) fn role_name(role: &Role) -> &'static str {
    match role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    }
}

pub(super) fn sync_session(
    conn: &Connection,
    session: &Session,
    source_revision: Option<&str>,
    prefixes: Option<&mut super::append::Prefixes>,
) -> rusqlite::Result<Changes> {
    let mut contents = HashMap::with_capacity(session.messages.len());
    if session.messages.iter().any(|message| {
        contents
            .insert(&message.id, message.content.as_str())
            .is_some()
    }) {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY),
            Some("duplicate message ID in search snapshot".to_string()),
        ));
    }
    let history_search_artifacts = session_history_search_artifact_ids(session);
    let skip = match prefixes {
        Some(cache) => cache.unchanged_rows(conn, session, &history_search_artifacts)?,
        None => 0,
    };
    let mut changes = sync_session_row(conn, session, source_revision)?;
    if let Some(revision) = source_revision {
        // This projection is stamped by the same transaction as the searchable
        // text. Legacy writers can still use the index, but their revisions do
        // not publish matches through browser search until rebuilt.
        let hidden_ids: Vec<_> = session
            .messages
            .iter()
            .filter(|message| is_hidden_from_ui(message))
            .map(|message| &message.id)
            .collect();
        let hidden_ids = serde_json::to_string(&hidden_ids)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        conn.execute(
            "INSERT INTO session_search_visibility (session_id, source_revision, hidden_message_ids)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(session_id) DO UPDATE SET source_revision=excluded.source_revision,
               hidden_message_ids=excluded.hidden_message_ids
             WHERE source_revision IS NOT excluded.source_revision
                OR hidden_message_ids IS NOT excluded.hidden_message_ids",
            params![session.id, revision, hidden_ids],
        )?;
    }
    // A verified prefix covers *all* rows of the previous snapshot. Its
    // suffix is insert-only. Otherwise keep the full comparison/repair path.
    let mut stored = if skip == 0 {
        conn.prepare(
            "SELECT message_id, search_rowid, message_index, role, content, compressed, created_at,
                    history_search_artifact
            FROM session_messages_search WHERE session_id = ?1",
        )?
        .query_map([&session.id], |row| {
            let id = row.get::<_, String>(0)?;
            let rowid = row.get(1)?;
            let index = row.get(2)?;
            let role = row.get(3)?;
            let same_text = message_text_matches(row, 4, contents.get(&id).copied())?;
            let metadata = MessageMetadata {
                rowid,
                index,
                role,
                compressed: row.get(5)?,
                created_at: row.get(6)?,
                history_search_artifact: row.get(7)?,
            };
            Ok((id, (metadata, same_text)))
        })?
        .collect::<rusqlite::Result<HashMap<_, _>>>()?
    } else {
        HashMap::new()
    };

    let mut insert = conn.prepare(
        "INSERT INTO session_messages_search
        (session_id, message_id, message_index, role, content, compressed, created_at,
         history_search_artifact)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?;
    let mut update = conn.prepare(
        "UPDATE session_messages_search
        SET message_index=?2, role=?3, content=?4, compressed=?5, created_at=?6,
            history_search_artifact=?7
        WHERE search_rowid=?1",
    )?;
    let mut current_fts_read = conn.prepare(
        "SELECT session_id, message_id, message_index, role, content, content_cjk_bigrams,
                content_literal_trigrams
        FROM session_messages_current_search_fts WHERE rowid=?1",
    )?;
    let mut current_fts_write = conn.prepare(
        "INSERT OR REPLACE INTO session_messages_current_search_fts
        (rowid, session_id, message_id, message_index, role, content, content_cjk_bigrams,
         content_literal_trigrams)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?;
    let mut canonical_fts_read = conn.prepare(
        "SELECT session_id, message_id, message_index, role, content
        FROM session_messages_search_fts WHERE rowid=?1",
    )?;
    let mut canonical_fts_write = conn.prepare(
        "INSERT OR REPLACE INTO session_messages_search_fts
        (rowid, session_id, message_id, message_index, role, content)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?;
    for (index, message) in session.messages.iter().enumerate().skip(skip) {
        let old = stored.remove(&message.id);
        let mut next = MessageMetadata {
            rowid: old.as_ref().map_or(0, |(row, _)| row.rowid),
            index: index as i64,
            role: role_name(&message.role).to_string(),
            compressed: message.compressed,
            created_at: message.created_at.to_rfc3339(),
            history_search_artifact: history_search_artifacts.contains(&message.id),
        };
        if let Some((old, same_text)) = old {
            if !same_text || old != next {
                changes.messages += update.execute(params![
                    next.rowid,
                    next.index,
                    next.role,
                    message.content,
                    next.compressed,
                    next.created_at,
                    next.history_search_artifact
                ])?;
            }
        } else {
            changes.messages += insert.execute(params![
                session.id,
                message.id,
                next.index,
                next.role,
                message.content,
                next.compressed,
                next.created_at,
                next.history_search_artifact
            ])?;
            next.rowid = conn.last_insert_rowid();
        }
        // Compare the point-addressed FTS projection too. Unchanged normal rows
        // must still repair missing/stale FTS during upsert or startup rebuild.
        let cjk_projection = cjk_bigram_projection(&message.content);
        let literal_projection = literal_trigram_projection(&message.content);
        let message_matches = |row: &rusqlite::Row<'_>| -> rusqlite::Result<bool> {
            Ok(fts_text_matches(row, 0, &session.id)?
                && fts_text_matches(row, 1, &message.id)?
                && row.get::<_, Option<i64>>(2)? == Some(next.index)
                && fts_text_matches(row, 3, &next.role)?
                && fts_text_matches(row, 4, &message.content)?)
        };
        let current_fts_matches = current_fts_read
            .query_row([next.rowid], |row| {
                Ok(message_matches(row)?
                    && fts_text_matches(row, 5, &cjk_projection)?
                    && fts_text_matches(row, 6, &literal_projection)?)
            })
            .optional()?
            .unwrap_or(false);
        let canonical_fts_matches = canonical_fts_read
            .query_row([next.rowid], message_matches)
            .optional()?
            .unwrap_or(false);
        if !current_fts_matches {
            current_fts_write.execute(params![
                next.rowid,
                session.id,
                message.id,
                next.index,
                next.role,
                message.content,
                cjk_projection,
                literal_projection
            ])?;
        }
        if !canonical_fts_matches {
            canonical_fts_write.execute(params![
                next.rowid,
                session.id,
                message.id,
                next.index,
                next.role,
                message.content
            ])?;
        }
        if !current_fts_matches || !canonical_fts_matches {
            changes.message_fts += 1;
        }
    }
    let mut canonical_fts_delete = conn.prepare(DELETE_MESSAGE_FTS_ROW)?;
    let mut current_fts_delete = conn.prepare(DELETE_CURRENT_MESSAGE_FTS_ROW)?;
    let mut delete = conn.prepare("DELETE FROM session_messages_search WHERE search_rowid=?1")?;
    for (removed, _) in stored.into_values() {
        let canonical_fts_deleted = canonical_fts_delete.execute([removed.rowid])?;
        let current_fts_deleted = current_fts_delete.execute([removed.rowid])?;
        changes.message_fts += usize::from(canonical_fts_deleted > 0 || current_fts_deleted > 0);
        changes.messages += delete.execute([removed.rowid])?;
    }
    Ok(changes)
}

pub(super) fn delete_session(conn: &Connection, session_id: &str) -> rusqlite::Result<()> {
    // Resolve FTS rowids through indexed ordinary identity columns before
    // deleting those ordinary rows. UNINDEXED FTS session_id is never scanned.
    conn.execute(DELETE_SESSION_FTS, [session_id])?;
    conn.execute(DELETE_MESSAGE_FTS, [session_id])?;
    conn.execute(DELETE_CURRENT_MESSAGE_FTS, [session_id])?;
    conn.execute(
        "DELETE FROM session_messages_search WHERE session_id=?1",
        [session_id],
    )?;
    conn.execute(
        "DELETE FROM sessions_search WHERE session_id=?1",
        [session_id],
    )?;
    conn.execute(
        "DELETE FROM session_search_visibility WHERE session_id=?1",
        [session_id],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_text_matches_preserve_required_and_nullable_string_comparisons() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection
            .prepare("SELECT '', NULL, '中文', 'e\u{301}', 'a' || char(0) || 'b', x'61', CAST(x'ff' AS TEXT)")
            .unwrap();
        let mut rows = statement.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();
        for expected in ["", "中文", "中文本", "é", "e\u{301}", "a\0b", "a"] {
            for column in 0..7 {
                for candidate in [Some(expected), None] {
                    let required = row
                        .get::<_, String>(column)
                        .map(|text| Some(text.as_str()) == candidate);
                    assert_eq!(
                        message_text_matches(row, column, candidate),
                        required,
                        "column {column}, {candidate:?}"
                    );
                }
                let original = row
                    .get::<_, Option<String>>(column)
                    .map(|text| text.as_deref() == Some(expected));
                assert_eq!(
                    fts_text_matches(row, column, expected),
                    original,
                    "column {column}, {expected:?}"
                );
            }
        }
    }
}
