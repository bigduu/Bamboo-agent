use super::{
    cjk_bigram_projection, literal_trigram_projection, params, Connection, OptionalExtension,
};
use std::io;

const VERSION: &str = "5";
const LEGACY_SESSION_COLUMNS: &str =
    "session_id, title, kind, root_session_id, parent_session_id, pinned, updated_at, summary";
const SESSION_COLUMNS: &str =
    "session_id, title, kind, root_session_id, parent_session_id, pinned, updated_at, summary, source_revision";
const LEGACY_MESSAGE_COLUMNS: &str =
    "session_id, message_id, message_index, role, content, compressed, created_at";
const MESSAGE_COLUMNS: &str =
    "session_id, message_id, message_index, role, content, compressed, created_at, history_search_artifact";
const SESSION_FIELDS: &str = "session_id TEXT NOT NULL UNIQUE, title TEXT NOT NULL,
    kind TEXT NOT NULL, root_session_id TEXT NOT NULL, parent_session_id TEXT,
    pinned INTEGER NOT NULL, updated_at TEXT NOT NULL, summary TEXT, source_revision TEXT";
const MESSAGE_FIELDS: &str = "session_id TEXT NOT NULL, message_id TEXT NOT NULL,
    message_index INTEGER NOT NULL, role TEXT NOT NULL, content TEXT NOT NULL,
    compressed INTEGER NOT NULL, created_at TEXT NOT NULL,
    history_search_artifact INTEGER NOT NULL DEFAULT 0, UNIQUE(session_id, message_id)";
const FTS_SCHEMA: &str = "
    CREATE VIRTUAL TABLE IF NOT EXISTS sessions_search_fts USING fts5(
        session_id UNINDEXED, title, summary
    );
    CREATE VIRTUAL TABLE IF NOT EXISTS session_messages_search_fts USING fts5(
        session_id UNINDEXED, message_id UNINDEXED, message_index UNINDEXED,
        role UNINDEXED, content
    );
    CREATE VIRTUAL TABLE IF NOT EXISTS session_messages_current_search_fts USING fts5(
        session_id UNINDEXED, message_id UNINDEXED, message_index UNINDEXED,
        role UNINDEXED, content, content_cjk_bigrams, content_literal_trigrams
    );";
const PUBLISH_VERSION: &str =
    "INSERT INTO session_search_meta (key, value) VALUES ('schema_version', ?1)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value WHERE value != excluded.value";

fn sql_error(error: rusqlite::Error) -> io::Error {
    io::Error::other(format!("sqlite search schema failed: {error}"))
}

fn create_table(conn: &Connection, name: &str, fields: &str) -> io::Result<()> {
    // Names/fields are static application definitions, never database input.
    conn.execute_batch(&format!(
        "CREATE TABLE {name} (search_rowid INTEGER PRIMARY KEY, {fields});"
    ))
    .map_err(sql_error)
}

fn validate_fts_shape(conn: &Connection, search_projections: bool) -> io::Result<()> {
    let mut definitions = vec![
        (
            "sessions_search_fts",
            "session_id,title,summary",
            "session_idunindexed,title,summary",
        ),
        (
            "session_messages_search_fts",
            "session_id,message_id,message_index,role,content",
            "session_idunindexed,message_idunindexed,message_indexunindexed,roleunindexed,content",
        ),
    ];
    if search_projections {
        definitions.push((
            "session_messages_current_search_fts",
            "session_id,message_id,message_index,role,content,content_cjk_bigrams,content_literal_trigrams",
            "session_idunindexed,message_idunindexed,message_indexunindexed,roleunindexed,content,content_cjk_bigrams,content_literal_trigrams",
        ));
    }
    for (table, expected, definition) in definitions {
        let sql: String = conn
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name=?1",
                [table],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error)?
            .ok_or_else(|| io::Error::other(format!("unsupported search FTS shape: {table}")))?;
        let columns = conn
            .prepare(&format!("PRAGMA table_info({table})"))
            .map_err(sql_error)?
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(sql_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_error)?;
        let compact_sql: String = sql
            .to_ascii_lowercase()
            .chars()
            .filter(|ch| !ch.is_whitespace())
            .collect();
        if columns.join(",") != expected
            || !compact_sql.contains(&format!("usingfts5({definition})"))
        {
            return Err(io::Error::other(format!(
                "unsupported search FTS shape: {table}"
            )));
        }
    }
    Ok(())
}

fn validate_fts(conn: &Connection) -> io::Result<()> {
    validate_fts_shape(conn, true)
}

fn has_v5_column(conn: &Connection) -> io::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('sessions_search')
         WHERE name = 'source_revision')",
        [],
        |row| row.get(0),
    )
    .map_err(sql_error)
}

fn validate_columns(
    conn: &Connection,
    table: &str,
    columns: &str,
    stable_ids: bool,
) -> io::Result<()> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .map_err(sql_error)?;
    let actual = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(5)?,
                row.get::<_, bool>(3)?,
            ))
        })
        .map_err(sql_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_error)?;
    let expected = columns.split(", ").collect::<Vec<_>>();
    let offset = usize::from(stable_ids);
    if actual.len() != expected.len() + offset
        || !actual[offset..]
            .iter()
            .map(|column| column.0.as_str())
            .eq(expected)
        || (stable_ids
            && (actual[0].0 != "search_rowid"
                || !actual[0].1.eq_ignore_ascii_case("INTEGER")
                || actual[0].2 != 1))
    {
        return Err(io::Error::other(format!(
            "unsupported search index table shape: {table}"
        )));
    }
    for (name, kind, primary_key, not_null) in &actual[offset..] {
        let expected_type = match name.as_str() {
            "pinned" | "message_index" | "compressed" | "history_search_artifact" => "INTEGER",
            _ => "TEXT",
        };
        let expected_pk = if stable_ids {
            0
        } else {
            match name.as_str() {
                "session_id" => 1,
                "message_id" => 2,
                _ => 0,
            }
        };
        let expected_not_null =
            !matches!(
                name.as_str(),
                "parent_session_id" | "summary" | "source_revision"
            ) && (stable_ids || table != "sessions_search" || name != "session_id");
        if !kind.eq_ignore_ascii_case(expected_type)
            || *primary_key != expected_pk
            || *not_null != expected_not_null
        {
            return Err(io::Error::other(format!(
                "unsupported search column: {table}.{name}"
            )));
        }
    }
    if stable_ids {
        let unique_keys = conn
            .prepare(&format!("PRAGMA index_list({table})"))
            .map_err(sql_error)?
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, bool>(4)?,
                ))
            })
            .map_err(sql_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_error)?;
        let expected_key: &[&str] = if table == "sessions_search" {
            &["session_id"]
        } else {
            &["session_id", "message_id"]
        };
        let mut found_key = false;
        for (name, unique, origin, partial) in unique_keys {
            // INTEGER PRIMARY KEY DESC is not a rowid alias and creates a PK
            // index. Reject it (and composite PKs) rather than trust VACUUM.
            if origin == "pk" {
                return Err(io::Error::other(format!(
                    "search_rowid must alias rowid: {table}"
                )));
            }
            if unique && !partial {
                let names = conn
                    .prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")
                    .map_err(sql_error)?
                    .query_map([name], |row| row.get::<_, Option<String>>(0))
                    .map_err(sql_error)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(sql_error)?;
                found_key |= names
                    .iter()
                    .map(Option::as_deref)
                    .eq(expected_key.iter().copied().map(Some));
            }
        }
        if !found_key {
            return Err(io::Error::other(format!(
                "missing search identity constraint: {table}"
            )));
        }
    }
    Ok(())
}

fn rebuild_fts(conn: &Connection) -> io::Result<()> {
    conn.execute_batch(
        "DROP TABLE IF EXISTS sessions_search_fts;
         DROP TABLE IF EXISTS session_messages_search_fts;
         DROP TABLE IF EXISTS session_messages_current_search_fts;",
    )
    .map_err(sql_error)?;
    conn.execute_batch(FTS_SCHEMA).map_err(sql_error)?;
    validate_fts(conn)?;
    conn.execute_batch(
        "INSERT INTO sessions_search_fts (rowid, session_id, title, summary)
            SELECT search_rowid, session_id, title, COALESCE(summary, '') FROM sessions_search;",
    )
    .map_err(sql_error)?;

    let mut select = conn
        .prepare(
            "SELECT search_rowid, session_id, message_id, message_index, role, content
             FROM session_messages_search ORDER BY search_rowid",
        )
        .map_err(sql_error)?;
    let mut messages = select.query([]).map_err(sql_error)?;
    let mut insert = conn
        .prepare(
            "INSERT INTO session_messages_current_search_fts
             (rowid, session_id, message_id, message_index, role, content, content_cjk_bigrams,
              content_literal_trigrams)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .map_err(sql_error)?;
    let mut canonical_insert = conn
        .prepare(
            "INSERT INTO session_messages_search_fts
             (rowid, session_id, message_id, message_index, role, content)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .map_err(sql_error)?;
    while let Some(row) = messages.next().map_err(sql_error)? {
        let rowid = row.get::<_, i64>(0).map_err(sql_error)?;
        let session_id = row.get::<_, String>(1).map_err(sql_error)?;
        let message_id = row.get::<_, String>(2).map_err(sql_error)?;
        let message_index = row.get::<_, i64>(3).map_err(sql_error)?;
        let role = row.get::<_, String>(4).map_err(sql_error)?;
        let content = row.get::<_, String>(5).map_err(sql_error)?;
        let cjk_projection = cjk_bigram_projection(&content);
        let literal_projection = literal_trigram_projection(&content);
        insert
            .execute(params![
                rowid,
                session_id,
                message_id,
                message_index,
                role,
                content,
                cjk_projection,
                literal_projection
            ])
            .map_err(sql_error)?;
        canonical_insert
            .execute(params![
                rowid,
                session_id,
                message_id,
                message_index,
                role,
                content
            ])
            .map_err(sql_error)?;
    }
    Ok(())
}

fn migrate_v3(conn: &Connection) -> io::Result<()> {
    validate_columns(conn, "sessions_search", LEGACY_SESSION_COLUMNS, false)?;
    validate_columns(
        conn,
        "session_messages_search",
        LEGACY_MESSAGE_COLUMNS,
        false,
    )?;
    validate_fts_shape(conn, false)?;

    // DROP TABLE removes its indexes/triggers. Preserve their exact SQL,
    // including user objects; SQLite-owned autoindexes come from constraints.
    let objects = conn
        .prepare(
            "SELECT type, name, sql FROM sqlite_schema WHERE tbl_name IN
            ('sessions_search', 'session_messages_search')
            AND type IN ('index', 'trigger') AND sql IS NOT NULL ORDER BY type, name",
        )
        .map_err(sql_error)?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sql_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_error)?;

    // Remove attached triggers together before either table is replaced: a
    // trigger on one table can reference the other during schema validation.
    for (kind, name, _) in &objects {
        if kind == "trigger" {
            conn.execute_batch(&format!("DROP TRIGGER \"{}\"", name.replace('"', "\"\"")))
                .map_err(sql_error)?;
        }
    }
    for (table, fields, columns) in [
        ("sessions_search", SESSION_FIELDS, LEGACY_SESSION_COLUMNS),
        (
            "session_messages_search",
            MESSAGE_FIELDS,
            LEGACY_MESSAGE_COLUMNS,
        ),
    ] {
        let replacement = format!("{table}_v5");
        create_table(conn, &replacement, fields)?;
        conn.execute_batch(&format!(
            "INSERT INTO {replacement} (search_rowid, {columns})
                SELECT rowid, {columns} FROM {table};
             DROP TABLE {table};
             ALTER TABLE {replacement} RENAME TO {table};"
        ))
        .map_err(sql_error)?;
    }
    for (_, _, sql) in objects {
        conn.execute_batch(&sql).map_err(sql_error)?;
    }

    // The legacy FTS rowids were independent. Rebuild this derived cache once
    // so every FTS row uses the stable ordinary-table ID and carries the v5 CJK
    // projection.
    rebuild_fts(conn)
}

fn migrate_v4(conn: &Connection) -> io::Result<()> {
    validate_columns(conn, "sessions_search", LEGACY_SESSION_COLUMNS, true)?;
    validate_columns(
        conn,
        "session_messages_search",
        LEGACY_MESSAGE_COLUMNS,
        true,
    )?;
    validate_fts_shape(conn, false)?;
    conn.execute_batch("ALTER TABLE sessions_search ADD COLUMN source_revision TEXT;")
        .map_err(sql_error)?;
    conn.execute_batch(
        "ALTER TABLE session_messages_search
         ADD COLUMN history_search_artifact INTEGER NOT NULL DEFAULT 0;",
    )
    .map_err(sql_error)?;
    rebuild_fts(conn)
}

fn validate_v5(conn: &Connection) -> io::Result<()> {
    validate_columns(conn, "sessions_search", SESSION_COLUMNS, true)?;
    validate_columns(conn, "session_messages_search", MESSAGE_COLUMNS, true)?;
    validate_fts(conn)
}

fn read_schema_version(conn: &Connection) -> io::Result<Option<String>> {
    let has_meta: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'session_search_meta')",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error)?;
    if has_meta {
        conn.query_row(
            "SELECT value FROM session_search_meta WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error)
    } else {
        Ok(None)
    }
}

pub(super) fn initialize(conn: &mut Connection) -> io::Result<()> {
    // Validate an already initialized index from one read snapshot. An
    // ordinary index writer can keep running while another Store opens.
    let read = conn.transaction().map_err(sql_error)?;
    if read_schema_version(&read)?.as_deref() == Some(VERSION)
        && read
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'index'
                        AND name = 'idx_session_messages_search_session_id'
                        AND tbl_name = 'session_messages_search')
                    AND EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table'
                        AND name = 'session_search_visibility')
                    AND NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'trigger'
                        AND tbl_name = 'session_search_meta')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error)?
    {
        validate_v5(&read)?;
        // Preparation still checks that the version key supports the upsert.
        drop(read.prepare(PUBLISH_VERSION).map_err(sql_error)?);
        return read.commit().map_err(sql_error);
    }
    read.rollback().map_err(sql_error)?;

    // Initialization, migration, or index repair takes the write lock and
    // reads the version again because another opener may already have acted.
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(sql_error)?;
    let version = read_schema_version(&tx)?;
    match version.as_deref() {
        Some("3" | "4") if has_v5_column(&tx)? => {
            // A stale version row must not send an already migrated index
            // through an older migration. Republish it only after validating
            // every v5 table and FTS definition inside this transaction.
            validate_v5(&tx)?;
        }
        Some("3") => migrate_v3(&tx)?,
        Some("4") => migrate_v4(&tx)?,
        Some(VERSION) => {
            // Validate before any IF NOT EXISTS creation so a partial v5
            // schema is rejected instead of silently creating an empty FTS.
            validate_v5(&tx)?;
        }
        None => {
            // Never overwrite an unversioned/partial owned schema as a new DB.
            let existing: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name IN
                    ('sessions_search', 'session_messages_search',
                     'sessions_search_fts', 'session_messages_search_fts',
                     'session_messages_current_search_fts'))",
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error)?;
            if existing {
                return Err(io::Error::other(
                    "unversioned existing search index schema".to_owned(),
                ));
            }
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS session_search_meta
                (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
            )
            .map_err(sql_error)?;
            create_table(&tx, "sessions_search", SESSION_FIELDS)?;
            create_table(&tx, "session_messages_search", MESSAGE_FIELDS)?;
        }
        Some(unknown) => {
            return Err(io::Error::other(format!(
                "unsupported search index schema version: {unknown}"
            )));
        }
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_session_messages_search_session_id
        ON session_messages_search(session_id, message_index);
        CREATE TABLE IF NOT EXISTS session_search_visibility (
            session_id TEXT PRIMARY KEY NOT NULL,
            source_revision TEXT NOT NULL,
            hidden_message_ids TEXT NOT NULL
        );",
    )
    .map_err(sql_error)?;
    tx.execute_batch(FTS_SCHEMA).map_err(sql_error)?;
    validate_fts(&tx)?;
    tx.execute(PUBLISH_VERSION, [VERSION]).map_err(sql_error)?;
    tx.commit().map_err(sql_error)
}
