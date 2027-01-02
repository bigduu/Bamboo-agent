use bamboo_domain::io_error::optional_io;
use bamboo_domain::io_error::{invalid_data, invalid_input};
use bamboo_domain::ResultContext;
use std::collections::HashSet;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{fmt, io};

use bamboo_domain::ledger::{
    LedgerRecord, LedgerRecordChange, LedgerRecordChangeKind, LedgerScope, RecordKind, RecordStatus,
};
use bamboo_domain::TaskPriority;
use chrono::{DateTime, Duration, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::fs;
use tokio::sync::Mutex;

use crate::atomic_fs::{atomic_write, atomic_write_batch};

use super::paths::LedgerPathResolver;
use super::{
    build_status_index, build_time_index, build_todo_markdown_view, parse_record_document,
    render_record_document, validate_record_id, validate_record_title, LedgerAuditEntry,
    LedgerRecordDocument, TimeIndex, AGENDA_VIEW_FILE, AUDIT_LOG_FILE, BY_STATUS_INDEX_FILE,
    BY_TIME_INDEX_FILE, TODO_VIEW_FILE,
};

/// Process-wide per-scope write locks, mirroring the memory store's
/// serialization discipline: every read-modify-write plus artifact refresh for
/// a scope happens under its lock.
fn scope_locks() -> &'static DashMap<PathBuf, Arc<Mutex<()>>> {
    static SCOPE_LOCKS: OnceLock<DashMap<PathBuf, Arc<Mutex<()>>>> = OnceLock::new();
    SCOPE_LOCKS.get_or_init(DashMap::new)
}

static RECORD_SEQ: AtomicU64 = AtomicU64::new(0);

/// A process-unique record id (`rec_<nanos-hex><seq>`); no uuid dependency
/// needed at human ledger volumes.
pub fn new_record_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let seq = RECORD_SEQ.fetch_add(1, Ordering::Relaxed) & 0xfff;
    format!("rec_{nanos:x}{seq:03x}")
}

/// Start a partial update with the stored revision, or build a fresh record.
/// Only the caller knows the authenticated author and authorized project.
pub fn prepare_upsert(
    existing: Option<LedgerRecordDocument>,
    id: Option<&str>,
    title: Option<&str>,
    kind: Option<&str>,
) -> Result<(LedgerRecord, Option<DateTime<Utc>>), String> {
    use bamboo_domain::ledger::input::parse_kind;
    let title = title.and_then(bamboo_domain::trim_nonempty);
    if let Some(document) = existing {
        let mut record = document.record;
        if let Some(title) = title {
            record.title = title.to_owned();
        }
        if let Some(kind) = kind {
            record.kind = parse_kind(kind)?;
        }
        let revision = record.updated_at;
        return Ok((record, Some(revision)));
    }
    let title = title.ok_or("creating a record requires a title")?;
    let id = id
        .and_then(bamboo_domain::trim_nonempty_owned)
        .unwrap_or_else(new_record_id);
    let kind = kind.map(parse_kind).transpose()?.unwrap_or_default();
    Ok((LedgerRecord::new(id, kind, title), None))
}

/// Exact identity for extractor suggestions within one Ledger scope.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct LedgerSuggestionIdentity {
    title: String,
    kind: RecordKind,
    due_at: Option<DateTime<Utc>>,
    starts_at: Option<DateTime<Utc>>,
}

impl From<&LedgerRecord> for LedgerSuggestionIdentity {
    fn from(record: &LedgerRecord) -> Self {
        Self {
            title: record.title.trim().to_lowercase(),
            kind: record.kind.clone(),
            due_at: record.time.due_at,
            starts_at: record.time.starts_at,
        }
    }
}

/// Filter for [`LedgerStore::list_records`]. Empty filter = every non-terminal
/// record.
#[derive(Debug, Clone, Default)]
pub struct RecordFilter {
    pub statuses: Option<HashSet<RecordStatus>>,
    pub kinds: Option<HashSet<RecordKind>>,
    pub tags: Vec<String>,
    pub parent_id: Option<String>,
    pub anchor_before: Option<DateTime<Utc>>,
    pub anchor_after: Option<DateTime<Utc>>,
    /// Include Done/Cancelled/Expired records when no explicit `statuses`
    /// filter is set.
    pub include_terminal: bool,
    pub limit: Option<usize>,
}

impl RecordFilter {
    fn matches(&self, record: &LedgerRecord) -> bool {
        if let Some(statuses) = &self.statuses {
            if !statuses.contains(&record.status) {
                return false;
            }
        } else if !self.include_terminal && record.status.is_terminal() {
            return false;
        }
        if let Some(kinds) = &self.kinds {
            if !kinds.contains(&record.kind) {
                return false;
            }
        }
        if let Some(parent_id) = &self.parent_id {
            if record.relations.parent_id.as_deref() != Some(parent_id.as_str()) {
                return false;
            }
        }
        if !self.tags.is_empty()
            && !self
                .tags
                .iter()
                .all(|tag| record.tags.iter().any(|have| have == tag))
        {
            return false;
        }
        let anchor = record.time_anchor();
        if let Some(before) = self.anchor_before {
            match anchor {
                Some(anchor) if anchor < before => {}
                _ => return false,
            }
        }
        if let Some(after) = self.anchor_after {
            match anchor {
                Some(anchor) if anchor >= after => {}
                _ => return false,
            }
        }
        true
    }
}

/// One agenda line: a record plus where it came from, so multi-scope agendas
/// (personal + current project) stay attributable.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AgendaItem {
    pub id: String,
    pub scope: LedgerScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub kind: RecordKind,
    pub title: String,
    pub status: RecordStatus,
    pub priority: TaskPriority,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<DateTime<Utc>>,
}

/// Time-bucketed agenda: what the assistant leads with.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct AgendaSnapshot {
    pub generated_at: DateTime<Utc>,
    /// Non-terminal records whose anchor is in the past.
    pub overdue: Vec<AgendaItem>,
    /// Anchored within the next 24 hours.
    pub today: Vec<AgendaItem>,
    /// Anchored after 24h and within the horizon.
    pub upcoming: Vec<AgendaItem>,
    /// Open records with no time anchor (top priorities first, capped).
    pub undated: Vec<AgendaItem>,
}

impl AgendaSnapshot {
    pub fn is_empty(&self) -> bool {
        self.overdue.is_empty()
            && self.today.is_empty()
            && self.upcoming.is_empty()
            && self.undated.is_empty()
    }
}

const UNDATED_AGENDA_CAP: usize = 10;

fn priority_rank(priority: &TaskPriority) -> u8 {
    match priority {
        TaskPriority::Critical => 3,
        TaskPriority::High => 2,
        TaskPriority::Medium => 1,
        TaskPriority::Low => 0,
    }
}

fn agenda_item(record: &LedgerRecord, now: DateTime<Utc>) -> AgendaItem {
    AgendaItem {
        id: record.id.clone(),
        scope: record.scope,
        project_key: record.project_key.clone(),
        kind: record.kind.clone(),
        title: record.title.clone(),
        status: record.status,
        priority: record.priority.clone(),
        anchor_at: record.agenda_at(now),
        due_at: record.time.due_at,
    }
}

/// Bucket confirmed commitments into an agenda shared by the views, tool, and
/// prompt layer. The record list still exposes extractor suggestions for review.
pub fn build_agenda_snapshot(
    records: &[LedgerRecord],
    now: DateTime<Utc>,
    horizon_days: i64,
) -> AgendaSnapshot {
    let day_ahead = now + Duration::hours(24);
    let horizon = now + Duration::days(horizon_days.max(1));
    let mut snapshot = AgendaSnapshot {
        generated_at: now,
        ..AgendaSnapshot::default()
    };

    for record in records {
        if record.status.is_terminal() || record.is_suggestion() {
            continue;
        }
        let item = agenda_item(record, now);
        match item.anchor_at {
            Some(anchor) if anchor < now => snapshot.overdue.push(item),
            Some(anchor) if anchor < day_ahead => snapshot.today.push(item),
            Some(anchor) if anchor < horizon => snapshot.upcoming.push(item),
            Some(_) => {}
            None => snapshot.undated.push(item),
        }
    }

    let by_anchor = |left: &AgendaItem, right: &AgendaItem| {
        left.anchor_at
            .cmp(&right.anchor_at)
            .then_with(|| left.id.cmp(&right.id))
    };
    snapshot.overdue.sort_by(by_anchor);
    snapshot.today.sort_by(by_anchor);
    snapshot.upcoming.sort_by(by_anchor);
    snapshot.undated.sort_by(|left, right| {
        priority_rank(&right.priority)
            .cmp(&priority_rank(&left.priority))
            .then_with(|| left.id.cmp(&right.id))
    });
    snapshot.undated.truncate(UNDATED_AGENDA_CAP);
    snapshot
}

/// Render an agenda as markdown — used for `AGENDA.md` and reused by the
/// prompt-injection layer.
pub fn build_agenda_markdown(snapshot: &AgendaSnapshot) -> String {
    fn push_section(out: &mut String, heading: &str, items: &[AgendaItem]) {
        if items.is_empty() {
            return;
        }
        out.push_str(&format!("## {heading}\n"));
        for item in items {
            let when = item
                .anchor_at
                .map(|at| format!(" — {}", at.format("%Y-%m-%d %H:%M UTC")))
                .unwrap_or_default();
            out.push_str(&format!(
                "- `{}` [{}] {}{}\n",
                item.id,
                item.kind.as_str(),
                item.title,
                when,
            ));
        }
        out.push('\n');
    }

    let mut out = String::from("# Ledger Agenda\n\n");
    if snapshot.is_empty() {
        out.push_str("_(nothing scheduled or open)_\n");
        return out;
    }
    push_section(&mut out, "Overdue", &snapshot.overdue);
    push_section(&mut out, "Next 24 hours", &snapshot.today);
    push_section(&mut out, "Upcoming", &snapshot.upcoming);
    push_section(&mut out, "Open (no date)", &snapshot.undated);
    out
}

type LedgerChangePermit = Box<dyn FnOnce(LedgerRecordChange) + Send>;
type LedgerChangeReservation =
    dyn Fn() -> Pin<Box<dyn Future<Output = io::Result<LedgerChangePermit>> + Send>> + Send + Sync;

/// Persistence for ledger records under `{data_dir}/ledger/v1`.
#[derive(Clone)]
pub struct LedgerStore {
    resolver: LedgerPathResolver,
    change_reservation: Option<Arc<LedgerChangeReservation>>,
}

impl fmt::Debug for LedgerStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LedgerStore")
            .field("resolver", &self.resolver)
            .finish_non_exhaustive()
    }
}

impl Default for LedgerStore {
    fn default() -> Self {
        Self::with_defaults()
    }
}

impl LedgerStore {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            resolver: LedgerPathResolver::from_data_dir(data_dir),
            change_reservation: None,
        }
    }

    pub fn with_defaults() -> Self {
        Self {
            resolver: LedgerPathResolver::default(),
            change_reservation: None,
        }
    }

    /// Reserve feed capacity before writing. The returned callback consumes
    /// that capacity synchronously after the record, views, and audit commit.
    /// A failed mutation drops its reservation. The scope lock orders commits
    /// and their notifications, so callbacks must avoid re-entering the store.
    pub fn with_change_reservation<F, Fut, P>(mut self, reserve: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<P>> + Send + 'static,
        P: FnOnce(LedgerRecordChange) + Send + 'static,
    {
        self.change_reservation = Some(Arc::new(move || {
            let reservation = reserve();
            Box::pin(async move {
                reservation
                    .await
                    .map(|send| Box::new(send) as LedgerChangePermit)
            })
        }));
        self
    }

    pub fn resolver(&self) -> &LedgerPathResolver {
        &self.resolver
    }

    async fn lock_scope(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = scope_locks()
            .entry(self.resolver.scope_root(scope, project_key))
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        lock.lock_owned().await
    }

    /// Create or replace a record document. Preserves `created_at` (and the
    /// body, when `body` is `None`) of an existing record with the same id;
    /// always bumps `updated_at`.
    pub async fn write_record(
        &self,
        record: LedgerRecord,
        body: Option<String>,
    ) -> io::Result<LedgerRecordDocument> {
        let path = self.validated_record_path(&record)?;
        let _guard = self
            .lock_scope(record.scope, record.project_key.as_deref())
            .await;
        let existing = self.load_record_at(&path).await?;
        self.write_record_locked(record, body, path, existing).await
    }

    /// Optimistic editor writes compare the revision inside the same scope lock
    /// as the write. None represents a create, never an unconditional overwrite.
    pub async fn write_if_current(
        &self,
        record: LedgerRecord,
        body: Option<String>,
        expected: Option<DateTime<Utc>>,
    ) -> io::Result<Option<LedgerRecordDocument>> {
        let path = self.validated_record_path(&record)?;
        let _guard = self
            .lock_scope(record.scope, record.project_key.as_deref())
            .await;
        let existing = self.load_record_at(&path).await?;
        if existing.as_ref().map(|doc| doc.record.updated_at) != expected {
            return Ok(None);
        }
        self.write_record_locked(record, body, path, existing)
            .await
            .map(Some)
    }

    /// Serialize scheduler side effects with all record writers. A stale
    /// snapshot must never reschedule a completed record or replace newer edits.
    pub async fn reconcile_schedules(
        &self,
        doc: &LedgerRecordDocument,
        bridge: &dyn super::LedgerScheduleBridge,
    ) -> Result<LedgerRecordDocument, String> {
        let record = &doc.record;
        let _guard = self
            .lock_scope(record.scope, record.project_key.as_deref())
            .await;
        let existing = self
            .get_record(record.scope, record.project_key.as_deref(), &record.id)
            .await
            .stringify_err()?
            .ok_or("ledger record missing")?;
        if existing.record != *record {
            return Err("ledger record changed during sync".into());
        }
        let ids = if record.schedules_allowed()
            && (!record.time.remind_at.is_empty() || record.time.recurrence.is_some())
        {
            bridge
                .sync_record_schedules(record)
                .await
                .error_context("schedule sync failed")?
        } else {
            if !record.schedule_ids.is_empty() {
                bridge
                    .release_schedules(&record.schedule_ids)
                    .await
                    .error_context("schedule release failed")?;
            }
            Vec::new()
        };
        if ids == record.schedule_ids {
            return Ok(existing);
        }
        let mut updated = record.clone();
        updated.schedule_ids = ids.clone();
        match self
            .write_record_locked(updated, None, existing.path.clone(), Some(existing))
            .await
        {
            Ok(saved) => Ok(saved),
            Err(e) => {
                // A failure rebuilding views can occur after the durable write.
                let persisted = self
                    .get_record(record.scope, record.project_key.as_deref(), &record.id)
                    .await;
                if matches!(persisted,Ok(Some(ref d)) if d.record.schedule_ids != ids) {
                    let _ = bridge.release_schedules(&ids).await;
                }
                Err(format!("failed to persist schedule ids: {e}"))
            }
        }
    }

    /// Insert a suggestion only once in this scope. The caller assigns an
    /// exact source id so that retries still recognize a terminal or edited
    /// record. Distinct source ids compete only with nonterminal matches.
    pub async fn insert_extracted_suggestion(&self, record: LedgerRecord) -> io::Result<bool> {
        let path = self.validated_record_path(&record)?;
        let scope = record.scope;
        let project_key = record.project_key.as_deref();
        let _guard = self.lock_scope(scope, project_key).await;
        if self.load_record_at(&path).await?.is_some() {
            // The original write may have committed the record before a
            // refresh failed. Repair derived artifacts without rewriting it.
            self.refresh_scope_artifacts(scope, project_key).await?;
            return Ok(false);
        }

        let identity = LedgerSuggestionIdentity::from(&record);
        let duplicate = self
            .load_scope_records(scope, project_key)
            .await?
            .iter()
            .any(|existing| {
                !existing.record.status.is_terminal()
                    && LedgerSuggestionIdentity::from(&existing.record) == identity
            });
        if duplicate {
            return Ok(false);
        }
        self.write_record_locked(record, None, path, None).await?;
        Ok(true)
    }

    fn validated_record_path(&self, record: &LedgerRecord) -> io::Result<PathBuf> {
        validate_record_id(&record.id)?;
        validate_record_title(&record.title)?;
        if record.scope == LedgerScope::Project && record.project_key.is_none() {
            return Err(invalid_input(
                "project-scoped records require a project_key",
            ));
        }
        Ok(self
            .resolver
            .record_path(record.scope, record.project_key.as_deref(), &record.id))
    }

    async fn write_record_locked(
        &self,
        mut record: LedgerRecord,
        body: Option<String>,
        path: PathBuf,
        existing: Option<LedgerRecordDocument>,
    ) -> io::Result<LedgerRecordDocument> {
        let previous = existing.as_ref().map(|old| {
            record.created_at = old.record.created_at;
            old.record.status
        });
        let body = body
            .or_else(|| existing.map(|old| old.body))
            .unwrap_or_default();
        record.updated_at = Utc::now();
        let doc = LedgerRecordDocument { record, body, path };
        let record = &doc.record;
        let reason = record
            .transitions
            .last()
            .and_then(|change| change.reason.as_deref());
        self.persist_locked(
            &doc,
            record.scope,
            record.project_key.as_deref(),
            &record.id,
            previous,
            reason,
        )
        .await?;
        Ok(doc)
    }

    async fn persist_locked(
        &self,
        doc: &LedgerRecordDocument,
        scope: LedgerScope,
        project_key: Option<&str>,
        record_id: &str,
        previous: Option<RecordStatus>,
        reason: Option<&str>,
    ) -> io::Result<()> {
        let record = &doc.record;
        let rendered = render_record_document(record, &doc.body)?;
        let permit = match &self.change_reservation {
            Some(reserve) => Some(reserve().await?),
            None => None,
        };
        atomic_write(&doc.path, rendered.as_bytes()).await?;
        self.refresh_scope_artifacts(scope, project_key).await?;

        use LedgerRecordChangeKind::{Cancelled, Created, Updated};
        let (action, summary, kind) = match previous {
            None => ("create".into(), record.title.as_str(), Created),
            Some(status) if status == record.status => {
                ("update".into(), record.title.as_str(), Updated)
            }
            Some(_) => (
                format!("transition:{}", record.status.as_str()),
                reason.unwrap_or_default(),
                if record.status == RecordStatus::Cancelled {
                    Cancelled
                } else {
                    Updated
                },
            ),
        };
        self.append_audit(scope, project_key, record_id, action, summary)
            .await?;
        if let Some(send) = permit {
            send(LedgerRecordChange {
                record_id: record.id.clone(),
                scope,
                project_key: project_key
                    .filter(|_| scope == LedgerScope::Project)
                    .map(str::to_owned),
                revision: record.updated_at,
                kind,
            });
        }
        Ok(())
    }

    /// Look up an id in the requested scope, or globally before trying
    /// the caller's project. A missing project key never authorizes a read.
    pub async fn locate_record(
        &self,
        id: &str,
        scope: Option<LedgerScope>,
        project_key: Option<&str>,
    ) -> io::Result<Option<LedgerRecordDocument>> {
        if scope != Some(LedgerScope::Project) {
            if let Some(doc) = self.get_record(LedgerScope::Global, None, id).await? {
                return Ok(Some(doc));
            }
        }
        if scope != Some(LedgerScope::Global) && project_key.is_some() {
            return self.get_record(LedgerScope::Project, project_key, id).await;
        }
        Ok(None)
    }

    pub async fn get_record(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
        record_id: &str,
    ) -> io::Result<Option<LedgerRecordDocument>> {
        let record_id = validate_record_id(record_id)?;
        let path = self.resolver.record_path(scope, project_key, record_id);
        self.load_record_at(&path).await
    }

    /// Transition a record's status (recording history) and refresh artifacts.
    /// Returns the updated document, or `None` when either the record does not
    /// exist or the status is already the target (no-op).
    pub async fn transition_record(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
        record_id: &str,
        status: RecordStatus,
        reason: Option<&str>,
    ) -> io::Result<Option<LedgerRecordDocument>> {
        let record_id = validate_record_id(record_id)?;
        let _guard = self.lock_scope(scope, project_key).await;

        let path = self.resolver.record_path(scope, project_key, record_id);
        let Some(mut doc) = self.load_record_at(&path).await? else {
            return Ok(None);
        };
        let previous_status = doc.record.status;
        if !doc.record.transition_to(status, reason) {
            return Ok(None);
        }

        self.persist_locked(
            &doc,
            scope,
            project_key,
            record_id,
            Some(previous_status),
            reason,
        )
        .await?;
        Ok(Some(doc))
    }

    /// Load and filter a scope's records, anchored records first (ascending),
    /// undated records after (most recently updated first).
    pub async fn list_records(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
        filter: &RecordFilter,
    ) -> io::Result<Vec<LedgerRecordDocument>> {
        let mut docs: Vec<LedgerRecordDocument> = self
            .load_scope_records(scope, project_key)
            .await?
            .into_iter()
            .filter(|doc| filter.matches(&doc.record))
            .collect();
        docs.sort_by(|left, right| {
            match (left.record.time_anchor(), right.record.time_anchor()) {
                (Some(l), Some(r)) => l.cmp(&r),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => right.record.updated_at.cmp(&left.record.updated_at),
            }
            .then_with(|| left.record.id.cmp(&right.record.id))
        });
        if let Some(limit) = filter.limit {
            docs.truncate(limit);
        }
        Ok(docs)
    }

    /// Build a time-bucketed agenda across one or more scopes (typically the
    /// global scope plus the current project's).
    pub async fn agenda(
        &self,
        scopes: &[(LedgerScope, Option<String>)],
        now: DateTime<Utc>,
        horizon_days: i64,
    ) -> io::Result<AgendaSnapshot> {
        let mut records: Vec<LedgerRecord> = Vec::new();
        for (scope, project_key) in scopes {
            let docs = self
                .load_scope_records(*scope, project_key.as_deref())
                .await?;
            records.extend(docs.into_iter().map(|doc| doc.record));
        }
        Ok(build_agenda_snapshot(&records, now, horizon_days))
    }

    /// Cheap agenda read for the prompt layer: derived purely from
    /// `by_time.json` plus the undated slice of `by_status.json` would lose
    /// priority ordering, so today it re-reads records; scale is human-sized.
    pub async fn read_time_index(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
    ) -> io::Result<Option<TimeIndex>> {
        let path = self
            .resolver
            .indexes_dir(scope, project_key)
            .join(BY_TIME_INDEX_FILE);
        Ok(optional_io(fs::read_to_string(&path).await)?
            .and_then(|raw| serde_json::from_str(&raw).ok()))
    }

    /// Project keys that have a ledger scope directory on disk — the iteration
    /// surface for background maintenance across every scope.
    pub async fn list_project_keys(&self) -> io::Result<Vec<String>> {
        let dir = self.resolver.projects_root();
        let Some(mut reader) = optional_io(fs::read_dir(&dir).await)? else {
            return Ok(Vec::new());
        };
        let mut keys = Vec::new();
        while let Some(entry) = reader.next_entry().await? {
            if entry.file_type().await.is_ok_and(|ft| ft.is_dir()) {
                if let Some(name) = entry.file_name().to_str() {
                    keys.push(name.to_string());
                }
            }
        }
        keys.sort();
        Ok(keys)
    }

    /// Rebuild every derived artifact for a scope from the record documents.
    pub async fn rebuild_scope(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
    ) -> io::Result<()> {
        let _guard = self.lock_scope(scope, project_key).await;
        self.refresh_scope_artifacts(scope, project_key).await
    }

    async fn load_record_at(&self, path: &PathBuf) -> io::Result<Option<LedgerRecordDocument>> {
        let Some(raw) = optional_io(fs::read_to_string(path).await)? else {
            return Ok(None);
        };
        let (record, body) = parse_record_document(&raw)?;
        Ok(Some(LedgerRecordDocument {
            record,
            body,
            path: path.clone(),
        }))
    }

    async fn load_scope_records(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
    ) -> io::Result<Vec<LedgerRecordDocument>> {
        let dir = self.resolver.records_dir(scope, project_key);
        let Some(mut reader) = optional_io(fs::read_dir(&dir).await)? else {
            return Ok(Vec::new());
        };
        let mut docs = Vec::new();
        while let Some(entry) = reader.next_entry().await? {
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("md") {
                continue;
            }
            match self.load_record_at(&path).await {
                Ok(Some(doc)) => docs.push(doc),
                Ok(None) => {}
                // A corrupt document must not take the whole ledger down; it
                // stays on disk for manual repair and is skipped here.
                Err(error) => {
                    tracing::warn!(path = %path.display(), error = %error, "skipping unreadable ledger record");
                }
            }
        }
        Ok(docs)
    }

    async fn refresh_scope_artifacts(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
    ) -> io::Result<()> {
        let records: Vec<LedgerRecord> = self
            .load_scope_records(scope, project_key)
            .await?
            .into_iter()
            .map(|doc| doc.record)
            .collect();
        let now = Utc::now();

        let time_index = build_time_index(&records, now);
        let status_index = build_status_index(&records, now);
        let agenda = build_agenda_snapshot(&records, now, 7);

        let indexes_dir = self.resolver.indexes_dir(scope, project_key);
        let views_dir = self.resolver.views_dir(scope, project_key);
        atomic_write_batch(vec![
            (
                indexes_dir.join(BY_TIME_INDEX_FILE),
                serde_json::to_vec_pretty(&time_index).map_err(invalid_data)?,
            ),
            (
                indexes_dir.join(BY_STATUS_INDEX_FILE),
                serde_json::to_vec_pretty(&status_index).map_err(invalid_data)?,
            ),
            (
                views_dir.join(AGENDA_VIEW_FILE),
                build_agenda_markdown(&agenda).into_bytes(),
            ),
            (
                views_dir.join(TODO_VIEW_FILE),
                build_todo_markdown_view(&records).into_bytes(),
            ),
        ])
        .await
    }

    async fn append_audit(
        &self,
        scope: LedgerScope,
        project_key: Option<&str>,
        record_id: &str,
        action: String,
        summary: &str,
    ) -> io::Result<()> {
        let entry = LedgerAuditEntry {
            timestamp: Utc::now().to_rfc3339(),
            action,
            scope,
            project_key: project_key.map(ToOwned::to_owned),
            record_id: record_id.to_string(),
            summary: summary.chars().take(200).collect(),
        };
        let path = self
            .resolver
            .logs_dir(scope, project_key)
            .join(AUDIT_LOG_FILE);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }
        let mut line = serde_json::to_string(&entry).map_err(invalid_data)?;
        line.push('\n');
        use tokio::io::AsyncWriteExt;
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        file.write_all(line.as_bytes()).await?;
        file.sync_all().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::ledger::RecordKind;
    use chrono::TimeZone;
    use tempfile::tempdir;

    fn utc(y: i32, mo: u32, d: u32, h: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, 0, 0).unwrap()
    }

    fn todo(id: &str, title: &str, due: Option<DateTime<Utc>>) -> LedgerRecord {
        let mut record = LedgerRecord::new(id, RecordKind::Todo, title);
        record.time.due_at = due;
        record
    }

    #[tokio::test]
    async fn changes_report_committed_revisions_and_skip_rejected_or_unchanged_writes() {
        let dir = tempdir().unwrap();
        let (sender, mut changes) = tokio::sync::mpsc::unbounded_channel();
        let store = LedgerStore::new(dir.path()).with_change_reservation(move || {
            let sender = sender.clone();
            std::future::ready(Ok(move |change| sender.send(change).unwrap()))
        });

        let mut record = todo("rec_feed", "Book a room", None);
        record.scope = LedgerScope::Project;
        record.project_key = Some("project-a".into());
        let created = store.write_record(record, None).await.unwrap();
        assert_eq!(
            changes.try_recv().unwrap(),
            LedgerRecordChange {
                record_id: created.record.id.clone(),
                scope: LedgerScope::Project,
                project_key: Some("project-a".into()),
                revision: created.record.updated_at,
                kind: LedgerRecordChangeKind::Created,
            },
        );

        let mut record = created.record;
        record.title = "Confirm the room".into();
        let updated = store.write_record(record, None).await.unwrap();
        let change = changes.try_recv().unwrap();
        assert_eq!(change.kind, LedgerRecordChangeKind::Updated);
        assert_eq!(change.revision, updated.record.updated_at);

        let cancel = || {
            store.transition_record(
                LedgerScope::Project,
                Some("project-a"),
                "rec_feed",
                RecordStatus::Cancelled,
                None,
            )
        };
        let cancelled = cancel().await.unwrap().unwrap();
        let change = changes.try_recv().unwrap();
        assert_eq!(change.kind, LedgerRecordChangeKind::Cancelled);
        assert_eq!(change.revision, cancelled.record.updated_at);

        assert!(cancel().await.unwrap().is_none());
        assert!(store
            .write_record(todo("rec_invalid", "", None), None)
            .await
            .is_err());
        assert!(matches!(
            changes.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn failed_feed_reservation_rejects_write_before_persisting() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path()).with_change_reservation(|| async {
            Err::<fn(LedgerRecordChange), _>(io::ErrorKind::TimedOut.into())
        });
        let result = store
            .write_record(todo("rec_feed_busy", "Book a room", None), None)
            .await;

        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(store
            .get_record(LedgerScope::Global, None, "rec_feed_busy")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn write_get_transition_round_trip() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());

        let record = todo("rec_passport", "Renew passport", Some(utc(2026, 8, 1, 9)));
        let written = store
            .write_record(record, Some("Bring the old one.".to_string()))
            .await
            .unwrap();
        assert!(written
            .path
            .ends_with("scopes/global/records/rec_passport.md"));

        let fetched = store
            .get_record(LedgerScope::Global, None, "rec_passport")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched.record.title, "Renew passport");
        assert_eq!(fetched.body, "Bring the old one.");

        let done = store
            .transition_record(
                LedgerScope::Global,
                None,
                "rec_passport",
                RecordStatus::Done,
                Some("picked it up"),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.record.status, RecordStatus::Done);
        assert_eq!(done.record.transitions.len(), 1);

        // No-op transition returns None and records nothing further.
        let noop = store
            .transition_record(
                LedgerScope::Global,
                None,
                "rec_passport",
                RecordStatus::Done,
                None,
            )
            .await
            .unwrap();
        assert!(noop.is_none());
    }

    #[tokio::test]
    async fn concurrent_suggestions_share_one_scope_admission() {
        let dir = tempdir().unwrap();
        let first_writer = LedgerStore::new(dir.path());
        let second_writer = LedgerStore::new(dir.path());
        let suggestion = |id: &str, title: &str| {
            let mut record = todo(id, title, Some(utc(2026, 8, 1, 9)));
            record.scope = LedgerScope::Project;
            record.project_key = Some("project-fixture".into());
            record.source.created_by = bamboo_domain::ledger::RecordActor::Extractor;
            record.tags = vec!["suggested".into()];
            record
        };
        let first = suggestion("rec_source_a", "Check the schedule");
        let second = suggestion("rec_source_b", "  CHECK the schedule  ");
        let (a, b) = tokio::join!(
            first_writer.insert_extracted_suggestion(first),
            second_writer.insert_extracted_suggestion(second)
        );
        assert_eq!(usize::from(a.unwrap()) + usize::from(b.unwrap()), 1);
        let records = first_writer
            .list_records(
                LedgerScope::Project,
                Some("project-fixture"),
                &RecordFilter::default(),
            )
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
    }

    #[tokio::test]
    async fn update_preserves_created_at_and_body() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());

        let first = store
            .write_record(
                todo("rec_1", "Original", None),
                Some("original body".to_string()),
            )
            .await
            .unwrap();

        let mut updated = first.record.clone();
        updated.title = "Renamed".to_string();
        let second = store.write_record(updated, None).await.unwrap();

        assert_eq!(second.record.created_at, first.record.created_at);
        assert_eq!(second.body, "original body");
        assert!(second.record.updated_at >= first.record.updated_at);
        assert_eq!(second.record.title, "Renamed");
    }

    #[tokio::test]
    async fn project_scope_requires_project_key_and_separates_records() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());

        let mut orphan = todo("rec_orphan", "No key", None);
        orphan.scope = LedgerScope::Project;
        assert!(store.write_record(orphan, None).await.is_err());

        let mut scoped = todo("rec_scoped", "Project item", None);
        scoped.scope = LedgerScope::Project;
        scoped.project_key = Some("proj-1".to_string());
        store.write_record(scoped, None).await.unwrap();

        assert!(store
            .get_record(LedgerScope::Global, None, "rec_scoped")
            .await
            .unwrap()
            .is_none());
        assert!(store
            .get_record(LedgerScope::Project, Some("proj-1"), "rec_scoped")
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn record_lookup_honors_scope_and_prefers_global_for_ambiguous_ids() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());
        let mut local = todo("rec_shared", "Local", None);
        local.scope = LedgerScope::Project;
        local.project_key = Some("p".into());
        store.write_record(local, None).await.unwrap();
        assert!(store
            .locate_record("rec_shared", None, None)
            .await
            .unwrap()
            .is_none());
        assert!(store
            .locate_record("rec_shared", Some(LedgerScope::Global), Some("p"))
            .await
            .unwrap()
            .is_none());
        assert!(store
            .locate_record("rec_shared", None, Some("p"))
            .await
            .unwrap()
            .is_some());
        store
            .write_record(todo("rec_shared", "Global", None), None)
            .await
            .unwrap();
        for (scope, key, expected) in [
            (None, Some("p"), Some("Global")),
            (Some(LedgerScope::Project), Some("p"), Some("Local")),
            (Some(LedgerScope::Project), None, None),
            (Some(LedgerScope::Project), Some("q"), None),
        ] {
            let doc = store.locate_record("rec_shared", scope, key).await.unwrap();
            assert_eq!(doc.as_ref().map(|doc| doc.record.title.as_str()), expected);
        }
    }

    #[tokio::test]
    async fn list_records_filters_and_sorts_anchored_first() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());

        store
            .write_record(todo("rec_later", "Later", Some(utc(2026, 8, 2, 9))), None)
            .await
            .unwrap();
        store
            .write_record(todo("rec_soon", "Soon", Some(utc(2026, 7, 20, 9))), None)
            .await
            .unwrap();
        store
            .write_record(todo("rec_undated", "Undated", None), None)
            .await
            .unwrap();
        store
            .transition_record(
                LedgerScope::Global,
                None,
                "rec_later",
                RecordStatus::Cancelled,
                None,
            )
            .await
            .unwrap();

        let open = store
            .list_records(LedgerScope::Global, None, &RecordFilter::default())
            .await
            .unwrap();
        let ids: Vec<&str> = open.iter().map(|doc| doc.record.id.as_str()).collect();
        assert_eq!(ids, vec!["rec_soon", "rec_undated"]);

        let terminal_only = store
            .list_records(
                LedgerScope::Global,
                None,
                &RecordFilter {
                    statuses: Some(HashSet::from([RecordStatus::Cancelled])),
                    ..RecordFilter::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(terminal_only.len(), 1);
        assert_eq!(terminal_only[0].record.id, "rec_later");
    }

    #[tokio::test]
    async fn writes_refresh_indexes_views_and_audit_log() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());

        // Relative due date: the on-write artifact refresh buckets against the
        // real clock, so a fixed date would drift out of the 7-day window.
        store
            .write_record(
                todo("rec_1", "Send report", Some(Utc::now() + Duration::days(2))),
                None,
            )
            .await
            .unwrap();

        let scope_root = store.resolver().scope_root(LedgerScope::Global, None);
        let time_index: TimeIndex = serde_json::from_str(
            &std::fs::read_to_string(scope_root.join("indexes").join(BY_TIME_INDEX_FILE)).unwrap(),
        )
        .unwrap();
        assert_eq!(time_index.items.len(), 1);
        assert_eq!(time_index.items[0].id, "rec_1");

        let agenda_view =
            std::fs::read_to_string(scope_root.join("views").join(AGENDA_VIEW_FILE)).unwrap();
        assert!(agenda_view.contains("Send report"));

        let audit = std::fs::read_to_string(scope_root.join("logs").join(AUDIT_LOG_FILE)).unwrap();
        assert!(audit.contains("\"action\":\"create\""));
    }

    #[test]
    fn agenda_separates_deadlines_from_early_and_elapsed_reminders() {
        let now = utc(2026, 7, 13, 10);
        let early = utc(2026, 7, 13, 9);
        let deadline = utc(2026, 7, 13, 11);
        let mut item = todo("rec_due", "Submit", Some(deadline));
        item.time.remind_at = vec![early];
        assert_eq!(item.time_anchor(), Some(early));
        let snapshot = build_agenda_snapshot(&[item.clone()], now, 7);
        assert!(snapshot.overdue.is_empty());
        assert_eq!(snapshot.today[0].anchor_at, Some(deadline));
        assert!(item.is_overdue_at(utc(2026, 7, 13, 12)));
        item.time.due_at = None;
        assert_eq!(item.agenda_at(now), None);
        item.time.remind_at.push(deadline);
        assert_eq!(item.agenda_at(now), Some(deadline));
    }

    #[tokio::test]
    async fn agenda_buckets_by_time_distance() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());
        let now = utc(2026, 7, 13, 12);

        store
            .write_record(
                todo("rec_overdue", "Yesterday", Some(utc(2026, 7, 12, 9))),
                None,
            )
            .await
            .unwrap();
        store
            .write_record(
                todo("rec_today", "Tonight", Some(utc(2026, 7, 13, 20))),
                None,
            )
            .await
            .unwrap();
        store
            .write_record(
                todo("rec_week", "This week", Some(utc(2026, 7, 16, 9))),
                None,
            )
            .await
            .unwrap();
        store
            .write_record(
                todo("rec_far", "Next month", Some(utc(2026, 8, 20, 9))),
                None,
            )
            .await
            .unwrap();
        store
            .write_record(todo("rec_undated", "Someday", None), None)
            .await
            .unwrap();

        let snapshot = store
            .agenda(&[(LedgerScope::Global, None)], now, 7)
            .await
            .unwrap();
        let ids =
            |items: &[AgendaItem]| items.iter().map(|item| item.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&snapshot.overdue), vec!["rec_overdue"]);
        assert_eq!(ids(&snapshot.today), vec!["rec_today"]);
        assert_eq!(ids(&snapshot.upcoming), vec!["rec_week"]);
        assert_eq!(ids(&snapshot.undated), vec!["rec_undated"]);

        let markdown = build_agenda_markdown(&snapshot);
        assert!(markdown.contains("## Overdue"));
        assert!(markdown.contains("rec_today"));
        assert!(!markdown.contains("rec_far"));
    }

    #[tokio::test]
    async fn agenda_excludes_pending_extractions_until_confirmed() {
        let dir = tempdir().unwrap();
        let store = LedgerStore::new(dir.path());
        let now = utc(2026, 7, 13, 12);
        let overdue = Some(utc(2026, 7, 12, 9));
        let scopes = [(LedgerScope::Global, None)];

        let manual = todo("rec_manual", "Renew membership", overdue);
        store.write_record(manual, None).await.unwrap();
        let mut pending = todo("rec_pending", "Review a suggested appointment", overdue);
        pending.source.created_by = bamboo_domain::ledger::RecordActor::Extractor;
        pending.tags.push("suggested".to_string());
        store.write_record(pending.clone(), None).await.unwrap();

        let agenda = store.agenda(&scopes, now, 7).await.unwrap();
        let overdue_ids: Vec<_> = agenda.overdue.iter().map(|item| item.id.as_str()).collect();
        assert_eq!(overdue_ids, ["rec_manual"]);
        let suggestions = store
            .list_records(
                LedgerScope::Global,
                None,
                &RecordFilter {
                    tags: vec!["suggested".to_string()],
                    ..RecordFilter::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(suggestions.len(), 1);
        assert_eq!(suggestions[0].record.id, "rec_pending");

        pending.tags.clear();
        store.write_record(pending, None).await.unwrap();
        let agenda = store.agenda(&scopes, now, 7).await.unwrap();
        let overdue_ids: Vec<_> = agenda.overdue.iter().map(|item| item.id.as_str()).collect();
        assert_eq!(overdue_ids, ["rec_manual", "rec_pending"]);
    }

    #[test]
    fn new_record_ids_are_unique_and_path_safe() {
        let a = new_record_id();
        let b = new_record_id();
        assert_ne!(a, b);
        assert!(validate_record_id(&a).is_ok());
    }
}
