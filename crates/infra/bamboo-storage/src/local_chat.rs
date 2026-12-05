//! Canonical append-only transcript for ordinary local text chat. SQLite
//! projections can be discarded and rebuilt from the complete log records.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};

use bamboo_domain::{
    reasoning::ReasoningEffort, session::history::is_hidden_from_ui, FinalReplyTurnStats, Message,
    ProviderModelRef, Role, SessionKind, TokenUsage,
};
use chrono::{DateTime, Utc};
use fs2::FileExt;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::SessionIndexEntry;

mod search;
pub use search::MessageSearchHit;

const PREFIX: &str = "local-chat-";
const FORMAT_VERSION: u8 = 1;

/// The Actor lineage Root backs a JSONL conversation and follows its lifecycle.
pub const DELEGATION_LINEAGE_ORIGIN: &str = "local_chat_delegation";

pub fn session_id(message_id: Uuid) -> String {
    format!("{PREFIX}{message_id}")
}

pub fn is_local_chat_id(id: &str) -> bool {
    id.strip_prefix(PREFIX)
        .and_then(|raw| Uuid::parse_str(raw).ok().filter(|id| id.to_string() == raw))
        .is_some()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Input {
    pub user: Message,
    pub receipt_digest: String,
    pub model_ref: ProviderModelRef,
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub system_prompt: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub enhance_prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    Completed {
        assistant: Box<Message>,
        usage: TokenUsage,
    },
    Error {
        message: String,
    },
    Cancelled,
    Interrupted,
}

impl Outcome {
    pub fn status(&self) -> &'static str {
        match self {
            Self::Completed { .. } => "completed",
            Self::Error { .. } | Self::Interrupted => "error",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn error(&self) -> Option<&str> {
        match self {
            Self::Error { message } => Some(message),
            Self::Interrupted => Some("Bamboo restarted before the response was committed."),
            _ => None,
        }
    }
}

#[derive(Debug, Default)]
pub struct Transcript {
    pub turns: Vec<Turn>,
    message_ids: HashSet<String>,
    task_ids: HashSet<Uuid>,
    reply_count: usize,
    visible_history: Vec<VisibleMessage>,
    position: Position,
}

#[derive(Debug)]
enum VisibleMessage {
    User(usize),
    Assistant(usize),
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Position {
    seq: u64,
    len: u64,
}

impl Position {
    pub fn includes(self, sequence: u64) -> bool {
        self.seq >= sequence
    }
}

#[derive(Debug)]
pub struct Turn {
    pub input: Input,
    pub outcome: Option<Outcome>,
    pub delegation: Option<Delegation>,
    updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct Delegation {
    pub task_id: Uuid,
    pub request: Message,
    pub usage: TokenUsage,
    pub result: Option<DelegationResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DelegationResult {
    pub status: DelegationStatus,
    pub content: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegationStatus {
    Completed,
    Error,
    Cancelled,
    Unavailable,
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    version: u8,
    seq: u64,
    #[serde(flatten)]
    kind: RecordKind,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RecordKind {
    TurnAccepted {
        input: Box<Input>,
    },
    TurnFinished {
        message_id: String,
        at: DateTime<Utc>,
        outcome: Outcome,
    },
    DelegationRequested {
        message_id: String,
        task_id: Uuid,
        request: Box<Message>,
        usage: TokenUsage,
    },
    DelegationFinished {
        message_id: String,
        task_id: Uuid,
        result: DelegationResult,
    },
}

/// One validated change and its derived list row, ready for the disk writer.
pub struct Append {
    record: Record,
    entry: SessionIndexEntry,
}

impl Append {
    pub fn sequence(&self) -> u64 {
        self.record.seq
    }

    pub fn index_entry(&self) -> &SessionIndexEntry {
        &self.entry
    }

    pub fn created(&self) -> Option<&SessionIndexEntry> {
        (self.record.seq == 1).then_some(&self.entry)
    }

    pub fn finished_run_id(&self) -> Option<&str> {
        match &self.record.kind {
            RecordKind::TurnFinished { message_id, .. } => Some(message_id),
            _ => None,
        }
    }
}

impl Transcript {
    /// Capture the durable prefix returned by `Store::load` before staging turns.
    pub fn position(&self) -> Position {
        self.position
    }

    pub fn accept(&mut self, id: &str, input: Input) -> io::Result<Append> {
        self.stage(
            id,
            RecordKind::TurnAccepted {
                input: Box::new(input),
            },
        )
    }

    pub fn finish(
        &mut self,
        id: &str,
        message_id: String,
        mut outcome: Outcome,
    ) -> io::Result<Append> {
        let at = Utc::now();
        if let Outcome::Completed { assistant, usage } = &mut outcome {
            let metadata = assistant
                .metadata
                .get_or_insert_with(|| serde_json::json!({}));
            if let Some(metadata) = metadata.as_object_mut() {
                metadata.insert(
                    FinalReplyTurnStats::METADATA_KEY.into(),
                    serde_json::json!(FinalReplyTurnStats {
                        completed_at: at,
                        total_tokens: usage.total_tokens,
                    }),
                );
            }
        }
        self.stage(
            id,
            RecordKind::TurnFinished {
                message_id,
                at,
                outcome,
            },
        )
    }

    pub fn request_delegation(
        &mut self,
        id: &str,
        message_id: String,
        task_id: Uuid,
        request: Message,
        usage: TokenUsage,
    ) -> io::Result<Append> {
        self.stage(
            id,
            RecordKind::DelegationRequested {
                message_id,
                task_id,
                request: Box::new(request),
                usage,
            },
        )
    }

    pub fn finish_delegation(
        &mut self,
        id: &str,
        message_id: String,
        task_id: Uuid,
        result: DelegationResult,
    ) -> io::Result<Append> {
        self.stage(
            id,
            RecordKind::DelegationFinished {
                message_id,
                task_id,
                result,
            },
        )
    }

    fn stage(&mut self, id: &str, kind: RecordKind) -> io::Result<Append> {
        let record = Record {
            version: FORMAT_VERSION,
            seq: self.position.seq + 1,
            kind,
        };
        self.validate(&record)?;
        self.apply(record.clone(), 0);
        let entry = self.index_entry(id).expect("a staged record has an input");
        Ok(Append { record, entry })
    }

    fn validate(&self, record: &Record) -> io::Result<()> {
        if record.version != FORMAT_VERSION || record.seq != self.position.seq + 1 {
            return Err(invalid("Invalid local chat record version or sequence"));
        }
        match &record.kind {
            RecordKind::TurnAccepted { input } => {
                if input.user.role != Role::User
                    || self.turns.last().is_some_and(|turn| turn.outcome.is_none())
                    || self.message_ids.contains(&input.user.id)
                {
                    return Err(invalid("Invalid local chat input"));
                }
            }
            RecordKind::TurnFinished {
                message_id,
                outcome,
                ..
            } => {
                let turn = self.open_turn(message_id)?;
                if turn
                    .delegation
                    .as_ref()
                    .is_some_and(|task| task.result.is_none())
                {
                    return Err(invalid("Local chat turn has an unfinished delegation"));
                }
                if let Outcome::Completed { assistant, .. } = outcome {
                    if assistant.role != Role::Assistant {
                        return Err(invalid("Invalid local chat assistant message"));
                    }
                }
            }
            RecordKind::DelegationRequested {
                message_id,
                task_id,
                request,
                ..
            } => {
                let turn = self.open_turn(message_id)?;
                if turn.delegation.is_some()
                    || task_id.is_nil()
                    || self.task_ids.contains(task_id)
                    || request.role != Role::Assistant
                    || !request
                        .tool_calls
                        .as_ref()
                        .is_some_and(|calls| calls.len() == 1 && !calls[0].id.is_empty())
                {
                    return Err(invalid("Invalid local chat delegation request"));
                }
            }
            RecordKind::DelegationFinished {
                message_id,
                task_id,
                ..
            } => {
                if self
                    .open_turn(message_id)?
                    .delegation
                    .as_ref()
                    .is_none_or(|task| task.task_id != *task_id || task.result.is_some())
                {
                    return Err(invalid(
                        "Local chat delegation result has no matching request",
                    ));
                }
            }
        }
        Ok(())
    }

    fn open_turn(&self, message_id: &str) -> io::Result<&Turn> {
        self.turns
            .last()
            .filter(|turn| turn.outcome.is_none() && turn.input.user.id == message_id)
            .ok_or_else(|| invalid("Local chat change has no matching accepted turn"))
    }

    fn apply(&mut self, record: Record, bytes: usize) {
        match record.kind {
            RecordKind::TurnAccepted { input } => {
                self.message_ids.insert(input.user.id.clone());
                if !is_hidden_from_ui(&input.user) {
                    self.visible_history
                        .push(VisibleMessage::User(self.turns.len()));
                }
                self.turns.push(Turn {
                    updated_at: input.user.created_at,
                    input: *input,
                    outcome: None,
                    delegation: None,
                });
            }
            RecordKind::TurnFinished {
                at, mut outcome, ..
            } => {
                let turn_index = self.turns.len() - 1;
                let turn = &mut self.turns[turn_index];
                if let Outcome::Completed { assistant, .. } = &mut outcome {
                    self.reply_count += 1;
                    // The final record contains only the text generated after
                    // the tool call. Expose one assembled reply to readers.
                    if let Some(task) = &turn.delegation {
                        if !task.request.content.is_empty() {
                            assistant.content =
                                assembled_reply_content(&task.request.content, &assistant.content);
                        }
                        if let Some(prefix) = &task.request.reasoning {
                            assistant
                                .reasoning
                                .get_or_insert_with(String::new)
                                .insert_str(0, prefix);
                        }
                    }
                    if !is_hidden_from_ui(assistant) {
                        self.visible_history
                            .push(VisibleMessage::Assistant(turn_index));
                    }
                }
                turn.updated_at = at;
                turn.outcome = Some(outcome);
            }
            RecordKind::DelegationRequested {
                task_id,
                request,
                usage,
                ..
            } => {
                self.task_ids.insert(task_id);
                self.turns.last_mut().expect("validated turn").delegation = Some(Delegation {
                    task_id,
                    request: *request,
                    usage,
                    result: None,
                });
            }
            RecordKind::DelegationFinished { result, .. } => {
                self.turns
                    .last_mut()
                    .and_then(|turn| turn.delegation.as_mut())
                    .expect("validated delegation")
                    .result = Some(result);
            }
        }
        self.position.seq = record.seq;
        self.position.len += bytes as u64;
    }

    pub fn messages(&self) -> impl Iterator<Item = &Message> {
        self.turns.iter().flat_map(|turn| {
            let reply = match &turn.outcome {
                Some(Outcome::Completed { assistant, .. }) => Some(assistant.as_ref()),
                _ => None,
            };
            std::iter::once(&turn.input.user).chain(reply)
        })
    }

    /// Visible message ordinals over the append-only transcript. Only turn
    /// positions are stored, so a page can seek without cloning the prefix.
    pub fn visible_messages(&self) -> impl ExactSizeIterator<Item = &Message> {
        self.visible_history.iter().map(|message| match *message {
            VisibleMessage::User(index) => &self.turns[index].input.user,
            VisibleMessage::Assistant(index) => match &self.turns[index].outcome {
                Some(Outcome::Completed { assistant, .. }) => assistant.as_ref(),
                _ => unreachable!("visible reply must belong to a completed turn"),
            },
        })
    }

    pub fn index_entry(&self, id: &str) -> Option<SessionIndexEntry> {
        let first = self.turns.first()?;
        let last = self.turns.last()?;
        Some(SessionIndexEntry {
            id: id.into(),
            root_session_id: id.into(),
            kind: SessionKind::Root,
            rel_path: format!("local-chats/{id}.jsonl"),
            title: first.input.user.content.trim().chars().take(72).collect(),
            title_generated: true,
            created_at: first.input.user.created_at,
            updated_at: last.updated_at,
            last_activity_at: last.updated_at,
            model: last.input.model_ref.model.clone(),
            model_ref: Some(last.input.model_ref.clone()),
            reasoning_effort: last.input.reasoning_effort,
            message_count: self.turns.len() + self.reply_count,
            last_run_status: Some(
                last.outcome
                    .as_ref()
                    .map_or(
                        if last.delegation.is_some() {
                            "pending"
                        } else {
                            "running"
                        },
                        Outcome::status,
                    )
                    .into(),
            ),
            last_run_error: last
                .outcome
                .as_ref()
                .and_then(Outcome::error)
                .map(str::to_owned),
            ..SessionIndexEntry::default()
        })
    }
}

/// Exclusive writer for one durable prefix. The Host owns logical admission.
pub struct Writer {
    file: File,
    _ownership: File,
    store: Store,
    id: String,
    position: Position,
}

impl Writer {
    pub fn position(&self) -> Position {
        self.position
    }

    pub fn append(&mut self, change: &Append) -> io::Result<()> {
        let Append { record, entry } = change;
        if entry.id != self.id || record.seq != self.position.seq + 1 {
            return Err(invalid("Local chat write is out of sequence"));
        }
        let mut bytes = serde_json::to_vec(record).map_err(invalid)?;
        bytes.push(b'\n');
        let offset = self.position.len;
        self.file.seek(SeekFrom::Start(offset))?;
        let commit = self
            .file
            .write_all(&bytes)
            .and_then(|()| self.file.sync_all())
            .and_then(|()| {
                if offset == 0 {
                    sync_dir(&self.store.directory)
                } else {
                    Ok(())
                }
            });
        if let Err(error) = commit {
            // Preserve the accepted prefix if a write was interrupted by ENOSPC.
            let _ = self
                .file
                .set_len(offset)
                .and_then(|()| self.file.sync_all());
            return Err(error);
        }
        self.position = Position {
            seq: record.seq,
            len: offset + bytes.len() as u64,
        };
        self.store
            .pending
            .lock()
            .unwrap()
            .insert(self.id.clone(), (self.position.len, entry.clone()));
        self.store.mark_search_dirty(&self.id);
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct Store {
    directory: PathBuf,
    pending: Arc<Mutex<HashMap<String, (u64, SessionIndexEntry)>>>,
    search_pending: Arc<Mutex<search::PendingSearch>>,
}

impl Store {
    pub fn new(home: &Path) -> Self {
        Self {
            directory: home.join("local-chats"),
            pending: Arc::new(Mutex::new(HashMap::new())),
            search_pending: Arc::new(Mutex::new(search::PendingSearch::default())),
        }
    }

    fn path(&self, id: &str) -> io::Result<PathBuf> {
        if !is_local_chat_id(id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Invalid local chat ID",
            ));
        }
        Ok(self.directory.join(format!("{id}.jsonl")))
    }

    pub async fn contains(&self, id: &str) -> bool {
        let Ok(path) = self.path(id) else {
            return false;
        };
        // Permission and I/O errors must not route a known log to Actor.
        match tokio::fs::metadata(path).await {
            Ok(_) => true,
            Err(error) => error.kind() != io::ErrorKind::NotFound,
        }
    }

    /// Claim this store before assigning turn IDs in memory, and discover the
    /// existing logs without parsing any transcript or consulting SQLite.
    pub fn claim_host(&self) -> io::Result<(File, HashSet<String>)> {
        self.create_directory()?;
        let lease = self.lock(".host")?;
        let mut ids = HashSet::new();
        for log in fs::read_dir(&self.directory)? {
            let log = log?;
            if let Some(id) = log.file_name().to_str().and_then(log_id) {
                ids.insert(id.to_owned());
            }
        }
        Ok((lease, ids))
    }

    fn create_directory(&self) -> io::Result<()> {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        builder.mode(0o700);
        match builder.create(&self.directory) {
            Ok(()) => sync_dir(self.directory.parent().expect("local chat home")),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub fn open_writer(&self, id: &str, position: Position) -> io::Result<Writer> {
        let path = self.path(id)?;
        let create = position.seq == 0;
        if create {
            self.create_directory()?;
        }
        let ownership = self.lock(id)?;
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(true)
            .create(create)
            .truncate(false);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(path)?;
        let len = file.metadata()?.len();
        if len < position.len {
            return Err(invalid("Local chat durable prefix was shortened"));
        }
        if len > position.len {
            file.seek(SeekFrom::Start(position.len))?;
            let mut tail = Vec::new();
            BufReader::new(&mut file).read_until(b'\n', &mut tail)?;
            if tail.last() == Some(&b'\n') {
                return Err(invalid("Local chat durable prefix has changed"));
            }
            file.set_len(position.len)?;
            file.sync_all()?;
        }
        Ok(Writer {
            file,
            _ownership: ownership,
            store: self.clone(),
            id: id.into(),
            position,
        })
    }

    pub fn load(&self, id: &str) -> io::Result<Transcript> {
        read_log(File::open(self.path(id)?)?)
    }

    pub fn delete(&self, id: &str) -> io::Result<()> {
        let path = self.path(id)?;
        let _ownership = self.lock(id)?;
        fs::remove_file(path)?;
        self.pending.lock().unwrap().remove(id);
        self.mark_search_dirty(id);
        sync_dir(&self.directory)?;
        if let Ok(db) = Connection::open_with_flags(
            self.directory.join("index.sqlite3"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        ) {
            let cleanup = db
                .busy_timeout(std::time::Duration::ZERO)
                .and_then(|()| db.execute("DELETE FROM chat_list WHERE id = ?1", [id]));
            if let Err(error) = cleanup {
                tracing::debug!(%id, %error, "Deferred the deleted local chat list entry cleanup");
            }
        }
        Ok(())
    }

    fn lock(&self, id: &str) -> io::Result<File> {
        // Use a stable sidecar so reading the committed prefix during a turn
        // also works with mandatory file locking on Windows. Retain the lock
        // file after deletion so concurrent opens still lock the same inode.
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        options.mode(0o600);
        let file = options.open(self.directory.join(format!("{id}.lock")))?;
        FileExt::try_lock_exclusive(&file).map_err(|error| {
            if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
                io::Error::new(io::ErrorKind::WouldBlock, error)
            } else {
                error
            }
        })?;
        Ok(file)
    }

    fn index_connection(&self) -> io::Result<Connection> {
        let db = Connection::open(self.directory.join("index.sqlite3")).map_err(db_error)?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS chat_list (
                 id TEXT PRIMARY KEY, log_bytes INTEGER NOT NULL, summary TEXT NOT NULL
             );",
        )
        .map_err(db_error)?;
        Ok(db)
    }

    /// Apply only the latest queued projection of each chat. The journal keeps
    /// its own durability boundary and never waits for this secondary index.
    pub fn flush_index(&self) -> io::Result<()> {
        let changes = self.pending.lock().unwrap().clone();
        if changes.is_empty() {
            return Ok(());
        }
        let mut db = self.index_connection()?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        for (id, (bytes, entry)) in &changes {
            tx.execute(
                "INSERT INTO chat_list VALUES (?1, ?2, ?3)
                 ON CONFLICT(id) DO UPDATE SET log_bytes=excluded.log_bytes, summary=excluded.summary",
                params![id, i64::try_from(*bytes).map_err(invalid)?, serde_json::to_string(entry).map_err(invalid)?],
            ).map_err(db_error)?;
        }
        tx.commit().map_err(db_error)?;
        let mut pending = self.pending.lock().unwrap();
        pending
            .retain(|id, (bytes, _)| changes.get(id).is_none_or(|(written, _)| written != bytes));
        Ok(())
    }

    /// Reconcile log lengths on list reads. Unchanged rows come from SQLite;
    /// missing or stale projections replay only the affected logs.
    pub fn list(&self) -> io::Result<Vec<SessionIndexEntry>> {
        let logs = match fs::read_dir(&self.directory) {
            Ok(logs) => logs,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let mut db = self.index_connection()?;
        // Concurrent sidebar refreshes must not both take a read snapshot and
        // then race to upgrade it after one has projected a new turn.
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let mut entries = Vec::new();
        let mut projected = Vec::new();
        for log in logs {
            let log = log?;
            let name = log.file_name();
            let Some(id) = name.to_str().and_then(log_id) else {
                continue;
            };
            let len = match log.metadata() {
                Ok(metadata) if metadata.is_file() => metadata.len(),
                Ok(_) => continue,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let cached: Option<String> = tx
                .query_row(
                    "SELECT summary FROM chat_list WHERE id = ?1 AND log_bytes = ?2",
                    params![id, i64::try_from(len).map_err(invalid)?],
                    |row| row.get(0),
                )
                .optional()
                .map_err(db_error)?;
            if let Some(entry) = cached.and_then(|raw| serde_json::from_str(&raw).ok()) {
                entries.push(entry);
                continue;
            }
            let current = self
                .pending
                .lock()
                .unwrap()
                .get(id)
                .filter(|(bytes, _)| *bytes == len)
                .map(|(_, entry)| entry.clone());
            let (entry, log_bytes) = if let Some(entry) = current {
                (Some(entry), len)
            } else {
                match self.load(id) {
                    Ok(log) => (log.index_entry(id), log.position.len),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => {
                        tracing::warn!(%id, %error, "Cannot project local chat");
                        continue;
                    }
                }
            };
            if let Some(entry) = entry {
                tx.execute(
                    "INSERT INTO chat_list VALUES (?1, ?2, ?3)
                     ON CONFLICT(id) DO UPDATE SET log_bytes=excluded.log_bytes, summary=excluded.summary",
                    params![id, i64::try_from(log_bytes).map_err(invalid)?, serde_json::to_string(&entry).map_err(invalid)?],
                ).map_err(db_error)?;
                projected.push((entry.id.clone(), log_bytes));
                entries.push(entry);
            }
        }
        tx.commit().map_err(db_error)?;
        let mut pending = self.pending.lock().unwrap();
        for (id, bytes) in projected {
            if pending
                .get(&id)
                .is_some_and(|(current, _)| *current == bytes)
            {
                pending.remove(&id);
            }
        }
        Ok(entries)
    }
}

fn log_id(name: &str) -> Option<&str> {
    name.strip_suffix(".jsonl")
        .filter(|id| is_local_chat_id(id))
}

fn assembled_reply_content(before_delegation: &str, final_reply: &str) -> String {
    [before_delegation, final_reply].concat()
}

fn read_log(source: impl io::Read) -> io::Result<Transcript> {
    let mut reader = BufReader::new(source);
    let mut transcript = Transcript::default();
    let mut line = Vec::new();
    loop {
        line.clear();
        let bytes = reader.read_until(b'\n', &mut line)?;
        if bytes == 0 || line.last() != Some(&b'\n') {
            return Ok(transcript);
        }
        let record = serde_json::from_slice(&line).map_err(invalid)?;
        transcript.validate(&record)?;
        transcript.apply(record, bytes);
    }
}

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

fn db_error(error: rusqlite::Error) -> io::Error {
    io::Error::other(error)
}

#[cfg(unix)]
fn sync_dir(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

#[cfg(not(unix))]
fn sync_dir(_directory: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn input(text: &str) -> Input {
        Input {
            user: Message::user(text),
            receipt_digest: bamboo_domain::sha256_hex(text.as_bytes()),
            model_ref: ProviderModelRef::new("fixture", "model"),
            reasoning_effort: None,
            system_prompt: "test instructions".into(),
            enhance_prompt: String::new(),
        }
    }

    pub(super) fn completed(text: &str) -> Outcome {
        Outcome::Completed {
            assistant: Box::new(Message::assistant(text, None)),
            usage: TokenUsage::default(),
        }
    }

    #[test]
    fn search_indexes_visible_records_and_appends_from_the_last_checkpoint() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let user = input("我在整理会话搜索的文档");
        let id = session_id(Uuid::parse_str(&user.user.id).unwrap());
        let user_id = user.user.id.clone();
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user).unwrap())
            .unwrap();
        drop(writer);
        store.flush_search_index().unwrap();

        let hits = store.search_messages("会话搜索", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].session_id, id);
        assert_eq!(hits[0].message_id, user_id);
        assert_eq!(hits[0].role, Role::User);
        assert!(!hits[0].content_preview.is_empty());
        assert_eq!(
            store.search_messages("话", 10).unwrap()[0].message_id,
            user_id
        );

        // Fail if incremental repair tries to insert the original record again.
        store
            .index_connection()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER reject_replayed_search_row BEFORE INSERT ON chat_search_source
             WHEN NEW.byte_offset = 0 BEGIN SELECT RAISE(ABORT, 'original record replayed'); END;",
            )
            .unwrap();
        let mut transcript = store.load(&id).unwrap();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        let reply = completed("The exact orchard answer");
        let Outcome::Completed { assistant, .. } = &reply else {
            unreachable!()
        };
        let reply_id = assistant.id.clone();
        let staged = transcript.finish(&id, user_id, reply).unwrap();
        assert!(store.search_messages("orchard", 10).unwrap().is_empty());
        writer.append(&staged).unwrap();
        let mut hidden = input("concealed operating note");
        hidden.user.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
        writer
            .append(&transcript.accept(&id, hidden).unwrap())
            .unwrap();
        drop(writer);
        store.flush_search_index().unwrap();
        let hits = store.search_messages("orchard", 1).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].message_id, reply_id);
        assert_eq!(hits[0].role, Role::Assistant);
        assert_eq!(
            store.search_messages("ch", 10).unwrap()[0].message_id,
            reply_id
        );
        assert!(store.search_messages("concealed", 10).unwrap().is_empty());
    }

    #[test]
    fn search_uses_the_complete_visible_reply_after_delegation_commits() {
        use bamboo_domain::session::{FunctionCall, ToolCall};

        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let user = input("A task the user asked to delegate");
        let user_id = user.user.id.clone();
        let id = session_id(Uuid::parse_str(&user_id).unwrap());
        let task_id = Uuid::new_v4();
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user).unwrap())
            .unwrap();
        let request = Message::assistant(
            "The silver ",
            Some(vec![ToolCall {
                id: "delegate-result".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "SubAgent".into(),
                    arguments: "{}".into(),
                },
            }]),
        );
        writer
            .append(
                &transcript
                    .request_delegation(
                        &id,
                        user_id.clone(),
                        task_id,
                        request,
                        TokenUsage::default(),
                    )
                    .unwrap(),
            )
            .unwrap();
        drop(writer);
        store.flush_search_index().unwrap();
        assert!(store.search_messages("silver", 10).unwrap().is_empty());

        let reopened = Store::new(home.path());
        let mut transcript = reopened.load(&id).unwrap();
        let mut writer = reopened.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(
                &transcript
                    .finish_delegation(
                        &id,
                        user_id.clone(),
                        task_id,
                        DelegationResult {
                            status: DelegationStatus::Completed,
                            content: "internal submarine telemetry".into(),
                        },
                    )
                    .unwrap(),
            )
            .unwrap();
        let reply = completed("compass is ready");
        let Outcome::Completed { assistant, .. } = &reply else {
            unreachable!()
        };
        let reply_id = assistant.id.clone();
        writer
            .append(&transcript.finish(&id, user_id, reply).unwrap())
            .unwrap();
        drop(writer);
        reopened.flush_search_index().unwrap();

        let hits = reopened.search_messages("silver compass", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].message_id, reply_id);
        assert_eq!(hits[0].content_preview, "The silver compass is ready");
        assert_eq!(
            reopened.search_messages("silver", 10).unwrap()[0].message_id,
            reply_id
        );
        assert!(reopened
            .search_messages("submarine", 10)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn search_rebuilds_from_old_journals_and_ignores_incomplete_and_deleted_records() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let user = input("searchable historical record");
        let id = session_id(Uuid::parse_str(&user.user.id).unwrap());
        let user_id = user.user.id.clone();
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user).unwrap())
            .unwrap();
        drop(writer);
        let path = store.path(&id).unwrap();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(br#"{"version":1,"seq":2,"type":"unfinished marker""#)
            .unwrap();
        let original = fs::read(&path).unwrap();
        let reopened = Store::new(home.path());
        reopened
            .queue_search_backfill(&HashSet::from([id.clone()]))
            .unwrap();
        reopened.flush_search_index().unwrap();
        assert_eq!(
            reopened.search_messages("historical", 10).unwrap()[0].message_id,
            user_id
        );
        assert!(reopened
            .search_messages("unfinished", 10)
            .unwrap()
            .is_empty());
        assert_eq!(fs::read(&path).unwrap(), original);

        reopened.delete(&id).unwrap();
        // Readback rejects a stale index row before the background deletion.
        assert!(reopened
            .search_messages("historical", 10)
            .unwrap()
            .is_empty());
        let mut user = input("replacement journal only");
        user.user.id = user_id;
        let mut transcript = Transcript::default();
        let mut writer = reopened.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user).unwrap())
            .unwrap();
        drop(writer);
        assert!(reopened
            .search_messages("historical", 10)
            .unwrap()
            .is_empty());
        reopened.flush_search_index().unwrap();
        assert_eq!(
            reopened.search_messages("replacement", 10).unwrap()[0].session_id,
            id
        );

        fs::remove_file(reopened.directory.join("index.sqlite3")).unwrap();
        let rebuilt = Store::new(home.path());
        rebuilt
            .queue_search_backfill(&HashSet::from([id.clone()]))
            .unwrap();
        rebuilt.flush_search_index().unwrap();
        assert_eq!(
            rebuilt.search_messages("replacement", 10).unwrap()[0].session_id,
            id
        );
    }

    #[test]
    fn local_chat_reopens_legacy_reply_without_turn_stats() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let user = input("Legacy question");
        let message_id = user.user.id.clone();
        let id = session_id(Uuid::parse_str(&message_id).unwrap());
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user).unwrap())
            .unwrap();
        writer
            .append(
                &transcript
                    .stage(
                        &id,
                        RecordKind::TurnFinished {
                            message_id,
                            at: Utc::now(),
                            outcome: completed("Legacy reply"),
                        },
                    )
                    .unwrap(),
            )
            .unwrap();
        drop(writer);

        let reopened = store.load(&id).unwrap();
        let reply = reopened.messages().last().unwrap();
        assert_eq!(reply.content, "Legacy reply");
        assert!(reply.metadata.is_none());
    }

    #[test]
    fn local_chat_requires_one_result_for_the_exact_delegated_task() {
        use bamboo_domain::session::{FunctionCall, ToolCall};

        let id = session_id(Uuid::new_v4());
        let mut transcript = Transcript::default();
        let input = input("Delegate");
        let message_id = input.user.id.clone();
        let task_id = Uuid::new_v4();
        let request = Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "provider-call".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "SubAgent".into(),
                    arguments: "{}".into(),
                },
            }]),
        );
        let result = DelegationResult {
            status: DelegationStatus::Completed,
            content: "result".into(),
        };
        transcript.accept(&id, input).unwrap();
        assert!(transcript
            .finish_delegation(&id, message_id.clone(), task_id, result.clone())
            .is_err());
        transcript
            .request_delegation(
                &id,
                message_id.clone(),
                task_id,
                request,
                TokenUsage::default(),
            )
            .unwrap();
        assert!(transcript
            .finish(&id, message_id.clone(), completed("reply"))
            .is_err());
        assert!(transcript
            .finish_delegation(&id, message_id.clone(), Uuid::new_v4(), result.clone())
            .is_err());
        transcript
            .finish_delegation(&id, message_id.clone(), task_id, result.clone())
            .unwrap();
        assert!(transcript
            .finish_delegation(&id, message_id.clone(), task_id, result)
            .is_err());
        transcript
            .finish(&id, message_id, completed("reply"))
            .unwrap();
    }

    #[test]
    fn local_chat_appends_only_new_records_and_rebuilds_sqlite_projection() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let id = session_id(Uuid::new_v4());
        let user = input("First user");
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        writer
            .append(&transcript.accept(&id, user.clone()).unwrap())
            .unwrap();
        let path = store.path(&id).unwrap();
        let accepted = fs::read(&path).unwrap();
        assert_eq!(accepted.iter().filter(|byte| **byte == b'\n').count(), 1);
        assert_eq!(store.list().unwrap()[0].message_count, 1);
        assert_eq!(
            store
                .open_writer(&id, writer.position())
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        writer
            .append(
                &transcript
                    .finish(&id, user.user.id, completed("First assistant"))
                    .unwrap(),
            )
            .unwrap();
        let position = writer.position();
        drop(writer);
        let first_turn = fs::read(&path).unwrap();
        assert!(first_turn.starts_with(&accepted));
        let second_user = input("Second user");
        let mut writer = store.open_writer(&id, position).unwrap();
        writer
            .append(&transcript.accept(&id, second_user.clone()).unwrap())
            .unwrap();
        writer
            .append(
                &transcript
                    .finish(&id, second_user.user.id, completed("Second assistant"))
                    .unwrap(),
            )
            .unwrap();
        drop(writer);
        let all = fs::read(&path).unwrap();
        assert!(all.starts_with(&first_turn));
        assert_eq!(all.iter().filter(|byte| **byte == b'\n').count(), 4);
        assert_eq!(store.list().unwrap()[0].message_count, 4);
        fs::remove_file(store.directory.join("index.sqlite3")).unwrap();
        let restored = Store::new(home.path());
        assert_eq!(restored.list().unwrap()[0].message_count, 4);
        assert_eq!(
            restored
                .load(&id)
                .unwrap()
                .messages()
                .last()
                .unwrap()
                .content,
            "Second assistant"
        );
        assert_eq!(fs::read(path).unwrap(), all);
    }

    #[test]
    fn local_chat_repairs_only_an_incomplete_tail_and_keeps_the_accepted_receipt() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let id = session_id(Uuid::new_v4());
        let mut transcript = Transcript::default();
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        let user = input("Accepted before the crash");
        writer
            .append(&transcript.accept(&id, user.clone()).unwrap())
            .unwrap();
        drop(writer);
        let path = store.path(&id).unwrap();
        let accepted = fs::read(&path).unwrap();
        let mut torn = accepted.clone();
        torn.extend_from_slice(br#"{"version":1,"seq":2"#);
        fs::write(&path, &torn).unwrap();
        let mut transcript = store.load(&id).unwrap();
        assert_eq!(transcript.turns[0].input.user.id, user.user.id);
        assert_eq!(fs::read(&path).unwrap(), torn);
        let mut writer = store.open_writer(&id, transcript.position()).unwrap();
        assert_eq!(fs::read(&path).unwrap(), accepted);
        writer
            .append(
                &transcript
                    .finish(&id, user.user.id, Outcome::Interrupted)
                    .unwrap(),
            )
            .unwrap();
        let position = writer.position();
        drop(writer);
        let mut invalid = fs::read(&path).unwrap();
        invalid.extend_from_slice(b"{}\n");
        fs::write(&path, &invalid).unwrap();
        assert_eq!(
            store.open_writer(&id, position).err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            store.load(&id).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(fs::read(path).unwrap(), invalid);
    }
}
