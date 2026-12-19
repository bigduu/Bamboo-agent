//! Indexed message matches for Host Session navigation.

use std::collections::HashSet;
use std::io;
use std::path::Path;

use bamboo_domain::{session::history::is_hidden_from_ui, Message, Role};
use rusqlite::{functions::FunctionFlags, params};

use super::{
    literal_excerpt, message_search_plan, open_db, session_message_content_matches, to_io_error,
};

const MAX_MATCHES: usize = 200;
const MAX_LITERAL_ROWS: i64 = 2048;
const PREVIEW_CHARS: usize = 240;

const SEARCH_SQL: &str = "
    WITH eligible AS NOT MATERIALIZED (
        SELECT m.search_rowid, m.session_id, m.message_id, m.message_index, m.content
        FROM session_messages_search m
        JOIN sessions_search s ON s.session_id = m.session_id
        JOIN session_search_visibility v ON v.session_id = s.session_id
            AND v.source_revision = s.source_revision
        WHERE bamboo_host_search_allowed(m.session_id)
            AND m.role IN ('user', 'assistant')
            AND NOT EXISTS (
                SELECT 1 FROM json_each(v.hidden_message_ids) hidden
                WHERE hidden.value = m.message_id
            )
    ), ranked AS MATERIALIZED (
        SELECT eligible.search_rowid, session_messages_current_search_fts.rank AS score
        FROM session_messages_current_search_fts
        JOIN eligible ON eligible.search_rowid = session_messages_current_search_fts.rowid
        WHERE ?1 IS NOT NULL AND session_messages_current_search_fts MATCH ?1
          AND bamboo_session_match_class(eligible.content, ?5) > 0
        ORDER BY session_messages_current_search_fts.rank
        LIMIT ?2
    ), recent AS MATERIALIZED (
        SELECT search_rowid FROM eligible WHERE ?3 ORDER BY search_rowid DESC LIMIT ?4
    ), literal AS MATERIALIZED (
        SELECT recent.search_rowid FROM recent
        JOIN session_messages_search m ON m.search_rowid = recent.search_rowid
        WHERE bamboo_session_match_class(m.content, ?5) > 0
          AND recent.search_rowid NOT IN (SELECT search_rowid FROM ranked)
        ORDER BY recent.search_rowid DESC LIMIT ?2
    ), candidates AS (
        SELECT search_rowid, 0 AS source, score FROM ranked
        UNION ALL SELECT search_rowid, 1, 0 FROM literal
    )
    SELECT e.session_id, e.message_id, e.message_index
    FROM candidates JOIN eligible e ON e.search_rowid = candidates.search_rowid
    ORDER BY candidates.source, candidates.score, candidates.search_rowid DESC
    LIMIT ?2";

#[derive(Debug)]
pub struct VisibleMessageSearchCandidate {
    pub session_id: String,
    pub message_id: String,
    pub message_index: usize,
}

/// Use the committed Message to validate an index candidate and build its excerpt.
pub fn visible_message_preview(message: &Message, query: &str) -> Option<String> {
    (matches!(message.role, Role::User | Role::Assistant)
        && !is_hidden_from_ui(message)
        && session_message_content_matches(&message.content, query))
    .then(|| literal_excerpt(&message.content, query, PREVIEW_CHARS))
}

pub(super) fn search(
    path: &Path,
    query: &str,
    allowed_sessions: HashSet<String>,
    limit: usize,
) -> io::Result<Vec<VisibleMessageSearchCandidate>> {
    let query = query.trim();
    if query.chars().take(257).count() > 256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Session search query is too long",
        ));
    }
    let limit = limit.min(MAX_MATCHES);
    if allowed_sessions.is_empty() || limit == 0 || query.is_empty() {
        return Ok(Vec::new());
    }
    let conn = open_db(path)?;
    conn.create_scalar_function(
        "bamboo_host_search_allowed",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        move |ctx| {
            Ok(ctx
                .get_raw(0)
                .as_str()
                .is_ok_and(|id| allowed_sessions.contains(id)))
        },
    )
    .map_err(index_error)?;

    let (fts, fallback) = message_search_plan(query);
    let mut statement = conn.prepare(SEARCH_SQL).map_err(index_error)?;
    let mut rows = statement
        .query(params![
            fts,
            limit as i64,
            fallback,
            MAX_LITERAL_ROWS,
            query
        ])
        .map_err(index_error)?;
    let mut matches = Vec::new();
    while let Some(row) = rows.next().map_err(index_error)? {
        let message_index: i64 = row.get(2).map_err(index_error)?;
        matches.push(VisibleMessageSearchCandidate {
            session_id: row.get(0).map_err(index_error)?,
            message_id: row.get(1).map_err(index_error)?,
            message_index: usize::try_from(message_index)
                .map_err(|_| to_io_error("invalid message index in Session search"))?,
        });
    }
    Ok(matches)
}

fn index_error(error: rusqlite::Error) -> io::Error {
    to_io_error(format!("visible message search failed: {error}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bamboo_domain::{Message, Session};
    use serde_json::json;

    use crate::search_index::SessionSearchIndex;

    use super::*;

    #[tokio::test]
    async fn visible_matches_require_a_guarded_projection_after_upgrading() {
        let temp = tempfile::tempdir().unwrap();
        let index = SessionSearchIndex::new(temp.path().join("search.db"));
        let revision = temp.path().join("session.revision");
        std::fs::write(&revision, "r1").unwrap();
        index.init().await.unwrap();

        let mut allowed = Session::new("allowed", "test-model");
        let visible = Message::user("回访 the search token");
        let visible_id = visible.id.clone();
        allowed.add_message(visible);
        let mut hidden = Message::user("回访 hidden");
        hidden.metadata = Some(json!({"hidden_from_ui": true}));
        allowed.add_message(hidden);
        allowed.add_message(Message::system("回访 system"));
        let allowed = Arc::new(allowed);
        index
            .upsert_session_if_current(Arc::clone(&allowed), &revision, "r1")
            .await
            .unwrap();

        let mut excluded = Session::new("excluded", "test-model");
        excluded.add_message(Message::user("回访 excluded"));
        let excluded = Arc::new(excluded);
        index
            .upsert_session_if_current(Arc::clone(&excluded), &revision, "r1")
            .await
            .unwrap();

        open_db(index.db_path())
            .unwrap()
            .execute_batch("DROP TABLE session_search_visibility;")
            .unwrap();
        index.init().await.unwrap();
        let scope = HashSet::from([allowed.id.clone()]);
        assert!(index
            .search_visible_message_candidates("回访".into(), scope.clone(), 1)
            .await
            .unwrap()
            .is_empty());
        assert!(!index
            .search_messages_in_session(&allowed.id, "search token", usize::MAX, &[], 1)
            .await
            .unwrap()
            .matches
            .is_empty());

        for session in [Arc::clone(&allowed), excluded] {
            index
                .upsert_session_if_current(session, &revision, "r1")
                .await
                .unwrap();
        }
        for query in ["回访", "search token"] {
            let matches = index
                .search_visible_message_candidates(query.into(), scope.clone(), 1)
                .await
                .unwrap();
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].session_id, allowed.id);
            assert_eq!(matches[0].message_id, visible_id);
            assert_eq!(matches[0].message_index, 0);
        }

        index.upsert_session(&allowed).await.unwrap();
        assert!(index
            .search_visible_message_candidates("回访".into(), scope, 1)
            .await
            .unwrap()
            .is_empty());
    }
}
