//! A prefix is reusable only on the SQLite connection that synchronized it.
//! No persisted hint is trusted across restarts or independent writers.
use super::{open_db, upsert_with_connection, Connection, SearchSourceRevision, Session};
use ring::digest::{Context, Digest, SHA256};
use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Default)]
pub(super) struct Writer(Arc<Mutex<Option<Idle>>>);

#[derive(Debug)]
struct Idle {
    path: PathBuf,
    conn: Connection,
    prefixes: Prefixes,
}

impl Idle {
    fn current(&self, path: &Path) -> bool {
        if path != self.path {
            return false;
        }
        // An open database may have been renamed and replaced on Unix.
        #[cfg(unix)]
        {
            let mut moved = 1;
            self.conn
                .file_control(
                    Some(rusqlite::MAIN_DB),
                    rusqlite::FileControl::HasMoved(&mut moved),
                )
                .is_ok()
                && moved == 0
        }
        // SQLite's Windows VFS opens the database without FILE_SHARE_DELETE.
        #[cfg(not(unix))]
        {
            cfg!(windows)
        }
    }
}

impl Writer {
    #[cfg(test)]
    pub(super) fn skipped(&self) -> usize {
        self.0.lock().unwrap().as_ref().unwrap().prefixes.skipped
    }

    pub(super) fn upsert(
        &self,
        path: &Path,
        session: &Session,
        revision: &SearchSourceRevision,
    ) -> std::io::Result<super::delta::Changes> {
        let Ok(canonical) = path.canonicalize() else {
            return super::upsert_session_db(path, session, Some(revision));
        };
        // Never hold the pool lock during I/O. Concurrent writers get their
        // own connection, and SQLite serializes them at BEGIN IMMEDIATE.
        let idle = self.0.lock().unwrap().take();
        let mut writer = match idle.filter(|w| w.current(&canonical)) {
            Some(writer) => writer,
            None => Idle {
                path: canonical,
                conn: open_db(path)?,
                prefixes: Prefixes::default(),
            },
        };
        // The private prefix map is published only after COMMIT. Discard the
        // whole connection on any failure, including an ambiguous COMMIT.
        let changes = upsert_with_connection(
            &writer.conn,
            session,
            Some(revision),
            Some(&mut writer.prefixes),
        )?;
        let previous = self.0.lock().unwrap().replace(writer);
        drop(previous);
        Ok(changes)
    }
}

#[derive(Debug)]
struct Prefix {
    len: usize,
    digest: Digest,
}

#[derive(Default, Debug)]
pub(super) struct Prefixes {
    data_version: Option<i64>,
    sessions: VecDeque<(String, Prefix)>,
    #[cfg(test)]
    skipped: usize,
}

impl Prefixes {
    pub(super) fn remove(&mut self, id: &str) {
        self.take(id);
    }

    fn take(&mut self, id: &str) -> Option<Prefix> {
        let index = self.sessions.iter().position(|(key, _)| key == id)?;
        self.sessions.remove(index).map(|(_, prefix)| prefix)
    }

    // Called under the same IMMEDIATE transaction as the writes. The SQLite
    // data_version pragma detects commits from *other* connections, including
    // direct repairs, deletes, VACUUM and writes by another Bamboo process.
    // This connection is used exclusively for these guarded upserts. With
    // user triggers, even our own writes can change unrelated messages.
    pub(super) fn unchanged_rows(
        &mut self,
        conn: &Connection,
        session: &Session,
        artifacts: &HashSet<String>,
    ) -> rusqlite::Result<usize> {
        const MAX_SESSIONS: usize = 64;
        const MAX_ID_BYTES: usize = 512;
        #[cfg(test)]
        {
            self.skipped = 0;
        }
        let version: i64 = conn.query_row("PRAGMA main.data_version", [], |row| row.get(0))?;
        if self.data_version != Some(version) {
            self.sessions.clear();
            self.data_version = None;
            let triggers: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='trigger')",
                [],
                |row| row.get(0),
            )?;
            if triggers {
                return Ok(0);
            }
            self.data_version = Some(version);
        }
        if session.id.len() > MAX_ID_BYTES {
            return Ok(0);
        }
        let old = self.take(&session.id);
        let mut skip = 0;
        let mut hash = Context::new(&SHA256);
        for (index, message) in session.messages.iter().enumerate() {
            // Hash the exact inputs to both FTS projections and the ordinary
            // row, in index order. Reclassify artifacts over the full session:
            // an appended tool call can affect a preceding message.
            let role = super::delta::role_name(&message.role);
            for field in [
                message.id.as_str(),
                role,
                &message.created_at.to_rfc3339(),
                &message.content,
            ] {
                hash.update(&(field.len() as u64).to_le_bytes());
                hash.update(field.as_bytes());
            }
            hash.update(&[
                u8::from(message.compressed),
                u8::from(artifacts.contains(&message.id)),
            ]);
            if let Some(old) = old.as_ref().filter(|p| p.len == index + 1) {
                if old.digest.as_ref() == hash.clone().finish().as_ref() {
                    skip = old.len;
                }
            }
        }
        if self.sessions.len() == MAX_SESSIONS {
            self.sessions.pop_front();
        }
        self.sessions.push_back((
            session.id.clone(),
            Prefix {
                len: session.messages.len(),
                digest: hash.finish(),
            },
        ));
        #[cfg(test)]
        {
            self.skipped = skip;
        }
        Ok(skip)
    }
}
