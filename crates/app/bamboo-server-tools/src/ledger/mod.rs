//! `ledger` overlay tool — the agent-facing surface of the prospective-memory
//! record ledger (todos, events, reminders, habits).
//!
//! Mirrors [`crate::memory::MemoryTool`]'s shape (one action-dispatched tool)
//! so the model transfers its habits: `upsert`/`transition`/`decompose`/
//! `promote` mutate records, `get`/`query`/`agenda` read them. Reminder and
//! recurrence times are synced onto real `ScheduleSpec`s through the
//! [`LedgerScheduleBridge`] port, which the server implements over its
//! schedule store — this crate never sees the scheduler directly.

use bamboo_domain::{JsonFields, ResultContext, TaskItemStatus};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use bamboo_agent_core::tools::{Tool, ToolClass, ToolCtx, ToolError, ToolOutcome, ToolResult};
use bamboo_domain::ledger::input::{
    parse_datetime, parse_kind, parse_priority, parse_scope, parse_status,
};
use bamboo_domain::ledger::{LedgerRecord, LedgerScope, RecordActor, RecordKind, RecordStatus};
use bamboo_domain::schedule::ScheduleTrigger;
use bamboo_engine::project_context::{ProjectContextResolver, SessionProjectIdentity};
use bamboo_memory::ledger_store::store::{new_record_id, prepare_upsert};
use bamboo_memory::ledger_store::{LedgerRecordDocument, LedgerStore, RecordFilter};

mod personal;
pub use personal::PersonalLedgerTool;

#[cfg(test)]
mod tests;

const MAX_QUERY_LIMIT: usize = 50;
const DEFAULT_QUERY_LIMIT: usize = 20;
const MAX_DECOMPOSE_CHILDREN: usize = 20;
const DEFAULT_AGENDA_HORIZON_DAYS: i64 = 7;

// The schedule-bridge port lives beside the store so background maintenance
// (the engine's ledger gardener) can reconcile schedules through the same
// seam; re-exported here for existing callers.
pub use bamboo_memory::ledger_store::LedgerScheduleBridge;

#[derive(Clone)]
pub struct LedgerTool {
    session_repo: bamboo_engine::SessionRepository,
    store: LedgerStore,
    schedule_bridge: Option<Arc<dyn LedgerScheduleBridge>>,
    project_store: Option<Arc<bamboo_projects::ProjectStore>>,
}

#[derive(Debug, Deserialize)]
struct ChildSpec {
    title: String,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    due_at: Option<String>,
    #[serde(default)]
    priority: Option<String>,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    tags: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Default)]
struct LedgerArgs {
    action: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    priority: Option<String>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    project_key: Option<String>,
    #[serde(default)]
    due_at: Option<String>,
    #[serde(default)]
    starts_at: Option<String>,
    #[serde(default)]
    ends_at: Option<String>,
    #[serde(default)]
    remind_at: Option<Vec<String>>,
    #[serde(default)]
    recurrence: Option<Value>,
    #[serde(default)]
    timezone: Option<String>,
    #[serde(default)]
    parent_id: Option<String>,
    #[serde(default)]
    depends_on: Option<Vec<String>>,
    #[serde(default)]
    related: Option<Vec<String>>,
    #[serde(default)]
    tags: Option<Vec<String>>,
    #[serde(default)]
    excerpt: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    statuses: Option<Vec<String>>,
    #[serde(default)]
    kinds: Option<Vec<String>>,
    #[serde(default)]
    due_before: Option<String>,
    #[serde(default)]
    due_after: Option<String>,
    #[serde(default)]
    include_terminal: Option<bool>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    horizon_days: Option<i64>,
    #[serde(default)]
    children: Option<Vec<ChildSpec>>,
    #[serde(default)]
    task_ids: Option<Vec<String>>,
}

impl LedgerArgs {
    fn explicit_scope(&self) -> Result<Option<LedgerScope>, ToolError> {
        self.scope
            .as_deref()
            .map(parse_scope)
            .transpose()
            .map_err(ToolError::InvalidArguments)
    }
}

fn record_json(doc: &LedgerRecordDocument) -> Value {
    json!({
        "record": doc.record,
        "body": doc.body,
    })
}

impl LedgerTool {
    pub fn new(
        session_repo: bamboo_engine::SessionRepository,
        data_dir: impl Into<std::path::PathBuf>,
    ) -> Self {
        Self::with_store(session_repo, LedgerStore::new(data_dir))
    }

    pub fn with_store(session_repo: bamboo_engine::SessionRepository, store: LedgerStore) -> Self {
        Self {
            session_repo,
            store,
            schedule_bridge: None,
            project_store: None,
        }
    }

    pub fn with_project_store(mut self, project_store: Arc<bamboo_projects::ProjectStore>) -> Self {
        self.project_store = Some(project_store);
        self
    }

    pub fn with_schedule_bridge(mut self, bridge: Arc<dyn LedgerScheduleBridge>) -> Self {
        self.schedule_bridge = Some(bridge);
        self
    }

    async fn resolve_project_key(
        &self,
        explicit: Option<&str>,
        session_id: &str,
    ) -> Result<Option<String>, ToolError> {
        let explicit = explicit.and_then(bamboo_domain::trim_nonempty);
        let Some(session) = self.session_repo.load(session_id).await else {
            ToolError::invalid_if(
                explicit.is_some(),
                "A missing session cannot select an arbitrary project_key",
            )?;
            return Ok(None);
        };
        match ProjectContextResolver::session_project_identity(&session) {
            SessionProjectIdentity::Assigned(project_id) => {
                if explicit.is_some_and(|requested| requested != project_id.as_str()) {
                    return Err(ToolError::InvalidArguments(format!(
                        "project_key does not match assigned Project '{}'",
                        project_id
                    )));
                }
                let project_store = self.project_store.as_ref().ok_or_else(|| {
                    ToolError::execution("Assigned Project ledger resolution is unavailable")
                })?;
                project_store
                    .get(&project_id)
                    .map_err_context("Assigned Project is unavailable", ToolError::Execution)?;
                Ok(Some(project_id.to_string()))
            }
            SessionProjectIdentity::Invalid { raw, message } => Err(ToolError::Execution(format!(
                "Session '{session_id}' has invalid Project identity '{raw}': {message}"
            ))),
            SessionProjectIdentity::Unassigned if explicit.is_some() => {
                Err(ToolError::invalid_arguments(
                    "Unassigned sessions cannot select an arbitrary project_key",
                ))
            }
            SessionProjectIdentity::Unassigned => Ok(None),
        }
    }

    async fn locate_record(
        &self,
        id: &str,
        scope: Option<LedgerScope>,
        project_key: Option<&str>,
    ) -> Result<Option<LedgerRecordDocument>, ToolError> {
        self.store
            .locate_record(id, scope, project_key)
            .await
            .map_err_context("Failed to read record", ToolError::Execution)
    }

    /// Reconcile managed schedules with the record's current state, persisting
    /// any change to the record's `schedule_ids`. Bridge failures degrade to a
    /// warning string instead of failing the mutation: the record write
    /// already succeeded, and losing it over a scheduler hiccup would be worse.
    async fn sync_schedules(
        &self,
        doc: LedgerRecordDocument,
    ) -> (LedgerRecordDocument, Vec<String>) {
        let Some(bridge) = &self.schedule_bridge else {
            return (doc, Vec::new());
        };
        match self.store.reconcile_schedules(&doc, bridge.as_ref()).await {
            Ok(saved) => (saved, Vec::new()),
            Err(error) => (doc, vec![error]),
        }
    }

    fn apply_time_args(record: &mut LedgerRecord, args: &LedgerArgs) -> Result<(), ToolError> {
        record
            .time
            .apply_input(
                args.due_at.as_deref(),
                args.starts_at.as_deref(),
                args.ends_at.as_deref(),
                args.remind_at.as_deref(),
            )
            .map_err(ToolError::InvalidArguments)?;
        if let Some(raw) = &args.recurrence {
            if raw.is_null() {
                record.time.recurrence = None;
            } else {
                let trigger: ScheduleTrigger =
                    serde_json::from_value(raw.clone()).map_err(|error| {
                        ToolError::InvalidArguments(format!(
                            "recurrence must be a schedule trigger object \
                             (e.g. {{\"type\":\"daily\",\"hour\":9,\"minute\":0}}): {error}"
                        ))
                    })?;
                record.time.recurrence = Some(trigger);
            }
        }
        if let Some(tz) = &args.timezone {
            record.time.timezone = Some(tz.clone());
        }
        Ok(())
    }

    async fn handle_upsert(&self, args: &LedgerArgs, session_id: &str) -> Result<Value, ToolError> {
        let explicit_scope = args.explicit_scope()?;
        let project_key = self
            .resolve_project_key(args.project_key.as_deref(), session_id)
            .await?;
        let project_key = project_key.as_deref();

        let existing = match args.id.as_deref().and_then(bamboo_domain::trim_nonempty) {
            Some(id) => self.locate_record(id, explicit_scope, project_key).await?,
            None => None,
        };

        let (mut record, revision) = prepare_upsert(
            existing,
            args.id.as_deref(),
            args.title.as_deref(),
            args.kind.as_deref(),
        )
        .map_err(ToolError::InvalidArguments)?;
        if revision.is_none() {
            record.source.session_id = Some(session_id.to_string());
            record.source.created_by = RecordActor::Agent;
            if explicit_scope == Some(LedgerScope::Project) {
                let key = project_key.ok_or_else(|| {
                    ToolError::invalid_arguments("project scope requires an assigned Project")
                })?;
                record.scope = LedgerScope::Project;
                record.project_key = Some(key.to_owned());
            }
        }
        if let Some(raw) = args.priority.as_deref() {
            record.priority = parse_priority(raw).map_err(ToolError::InvalidArguments)?;
        }
        if let Some(raw) = args.status.as_deref() {
            let status = parse_status(raw).map_err(ToolError::InvalidArguments)?;
            record.transition_to(status, args.reason.as_deref());
        }
        if let Some(parent_id) = &args.parent_id {
            record.relations.parent_id = bamboo_domain::trim_nonempty_owned(parent_id);
        }
        if let Some(depends_on) = &args.depends_on {
            record.relations.depends_on = depends_on.clone();
        }
        if let Some(related) = &args.related {
            record.relations.related = related.clone();
        }
        if let Some(tags) = &args.tags {
            record.tags = bamboo_memory::memory_store::normalize_tags(tags.iter());
        }
        if let Some(excerpt) = &args.excerpt {
            record.source.excerpt = Some(excerpt.clone());
        }
        Self::apply_time_args(&mut record, args)?;
        if args.remind_at.is_some() {
            record.time.reminder_lead_minutes = None;
        } else if let (Some(lead), Some(due)) =
            (record.time.reminder_lead_minutes, record.time.due_at)
        {
            record.time.remind_at = vec![due - chrono::Duration::minutes(i64::from(lead))];
        }

        let body = args.body.clone();
        let action = if revision.is_some() {
            "update"
        } else {
            "create"
        };
        let doc = self
            .store
            .write_if_current(record, body, revision)
            .await
            .map_err_context("Failed to write record", ToolError::Execution)?
            .ok_or_else(|| ToolError::execution("Ledger record changed. Reload before editing."))?;
        let (doc, warnings) = self.sync_schedules(doc).await;

        Ok(json!({
            "action": "upsert",
            "result": action,
            "data": record_json(&doc),
            "warnings": warnings,
        }))
    }

    async fn handle_transition(
        &self,
        args: &LedgerArgs,
        session_id: &str,
    ) -> Result<Value, ToolError> {
        let id = args
            .id
            .as_deref()
            .and_then(bamboo_domain::trim_nonempty)
            .ok_or_else(|| ToolError::invalid_arguments("transition requires an id"))?;
        let status = parse_status(
            args.status
                .as_deref()
                .ok_or_else(|| ToolError::invalid_arguments("transition requires a status"))?,
        )
        .map_err(ToolError::InvalidArguments)?;
        let project_key = self
            .resolve_project_key(args.project_key.as_deref(), session_id)
            .await?;
        let Some(located) = self
            .locate_record(id, args.explicit_scope()?, project_key.as_deref())
            .await?
        else {
            return Err(ToolError::Execution(format!("record not found: {id}")));
        };

        let updated = self
            .store
            .transition_record(
                located.record.scope,
                located.record.project_key.as_deref(),
                id,
                status,
                args.reason.as_deref(),
            )
            .await
            .map_err_context("Failed to transition", ToolError::Execution)?;
        let doc = match updated {
            Some(doc) => doc,
            // No-op transition: report current state rather than erroring.
            None => located,
        };
        let (doc, warnings) = self.sync_schedules(doc).await;

        Ok(json!({
            "action": "transition",
            "data": record_json(&doc),
            "warnings": warnings,
        }))
    }

    async fn handle_get(&self, args: &LedgerArgs, session_id: &str) -> Result<Value, ToolError> {
        let id = args
            .id
            .as_deref()
            .and_then(bamboo_domain::trim_nonempty)
            .ok_or_else(|| ToolError::invalid_arguments("get requires an id"))?;
        let project_key = self
            .resolve_project_key(args.project_key.as_deref(), session_id)
            .await?;
        let scope = args.explicit_scope()?;
        let Some(doc) = self
            .locate_record(id, scope, project_key.as_deref())
            .await?
        else {
            return Err(ToolError::Execution(format!("record not found: {id}")));
        };

        let children = self
            .store
            .list_records(
                doc.record.scope,
                doc.record.project_key.as_deref(),
                &RecordFilter {
                    parent_id: Some(doc.record.id.clone()),
                    include_terminal: true,
                    ..RecordFilter::default()
                },
            )
            .await
            .map_err_context("Failed to list children", ToolError::Execution)?;

        Ok(json!({
            "action": "get",
            "data": record_json(&doc),
            "children": children.iter().map(|child| &child.record).collect::<Vec<_>>(),
        }))
    }

    async fn handle_query(&self, args: &LedgerArgs, session_id: &str) -> Result<Value, ToolError> {
        let project_key = self
            .resolve_project_key(args.project_key.as_deref(), session_id)
            .await?;
        let scopes: Vec<(LedgerScope, Option<String>)> = match args.scope.as_deref() {
            Some("global") => vec![(LedgerScope::Global, None)],
            Some("project") => vec![(LedgerScope::Project, project_key.clone())],
            None | Some("all") => {
                let mut scopes = vec![(LedgerScope::Global, None)];
                if project_key.is_some() {
                    scopes.push((LedgerScope::Project, project_key.clone()));
                }
                scopes
            }
            Some(other) => {
                return Err(ToolError::InvalidArguments(format!(
                    "scope must be global, project, or all, got: {other}"
                )))
            }
        };

        let statuses = args
            .statuses
            .as_ref()
            .map(|raws| {
                raws.iter()
                    .map(|raw| parse_status(raw))
                    .collect::<Result<HashSet<_>, _>>()
            })
            .transpose()
            .map_err(ToolError::InvalidArguments)?;
        let kinds = args
            .kinds
            .as_ref()
            .map(|raws| {
                raws.iter()
                    .map(|raw| parse_kind(raw))
                    .collect::<Result<HashSet<_>, _>>()
            })
            .transpose()
            .map_err(ToolError::InvalidArguments)?;
        let filter = RecordFilter {
            statuses,
            kinds,
            tags: args.tags.clone().unwrap_or_default(),
            parent_id: args.parent_id.clone(),
            anchor_before: args
                .due_before
                .as_deref()
                .map(|raw| parse_datetime(raw, "due_before"))
                .transpose()
                .map_err(ToolError::InvalidArguments)?,
            anchor_after: args
                .due_after
                .as_deref()
                .map(|raw| parse_datetime(raw, "due_after"))
                .transpose()
                .map_err(ToolError::InvalidArguments)?,
            include_terminal: args.include_terminal.unwrap_or(false),
            limit: None,
        };
        let limit = args
            .limit
            .unwrap_or(DEFAULT_QUERY_LIMIT)
            .clamp(1, MAX_QUERY_LIMIT);

        let mut records = Vec::new();
        for (scope, key) in &scopes {
            ToolError::invalid_if(
                *scope == LedgerScope::Project && key.is_none(),
                "project scope requires an assigned Project",
            )?;
            let docs = self
                .store
                .list_records(*scope, key.as_deref(), &filter)
                .await
                .map_err_context("Failed to query", ToolError::Execution)?;
            records.extend(docs.into_iter().map(|doc| doc.record));
        }
        let total = records.len();
        records.truncate(limit);

        Ok(json!({
            "action": "query",
            "records": records,
            "returned": records.len(),
            "matched": total,
        }))
    }

    async fn handle_agenda(&self, args: &LedgerArgs, session_id: &str) -> Result<Value, ToolError> {
        let project_key = self
            .resolve_project_key(args.project_key.as_deref(), session_id)
            .await?;
        let mut scopes: Vec<(LedgerScope, Option<String>)> = vec![(LedgerScope::Global, None)];
        if project_key.is_some() {
            scopes.push((LedgerScope::Project, project_key));
        }
        let horizon = args
            .horizon_days
            .unwrap_or(DEFAULT_AGENDA_HORIZON_DAYS)
            .clamp(1, 31);
        let snapshot = self
            .store
            .agenda(&scopes, Utc::now(), horizon)
            .await
            .map_err_context("Failed to build agenda", ToolError::Execution)?;
        Ok(json!({
            "action": "agenda",
            "horizon_days": horizon,
            "agenda": snapshot,
        }))
    }

    async fn handle_decompose(
        &self,
        args: &LedgerArgs,
        session_id: &str,
    ) -> Result<Value, ToolError> {
        let parent_id = args
            .parent_id
            .as_deref()
            .or(args.id.as_deref())
            .and_then(bamboo_domain::trim_nonempty)
            .ok_or_else(|| ToolError::invalid_arguments("decompose requires a parent_id"))?;
        let children = args
            .children
            .as_ref()
            .filter(|c| !c.is_empty())
            .ok_or_else(|| {
                ToolError::invalid_arguments("decompose requires a non-empty children array")
            })?;
        if children.len() > MAX_DECOMPOSE_CHILDREN {
            return Err(ToolError::InvalidArguments(format!(
                "decompose supports at most {MAX_DECOMPOSE_CHILDREN} children per call"
            )));
        }
        let project_key = self
            .resolve_project_key(args.project_key.as_deref(), session_id)
            .await?;
        let Some(parent) = self
            .locate_record(parent_id, None, project_key.as_deref())
            .await?
        else {
            return Err(ToolError::Execution(format!(
                "parent record not found: {parent_id}"
            )));
        };
        let mut created = Vec::with_capacity(children.len());
        for child in children {
            let kind = match child.kind.as_deref() {
                Some(raw) => parse_kind(raw).map_err(ToolError::InvalidArguments)?,
                None => parent.record.kind.clone(),
            };
            let mut record = LedgerRecord::new(new_record_id(), kind, child.title.trim());
            record.scope = parent.record.scope;
            record.project_key = parent.record.project_key.clone();
            record.relations.parent_id = Some(parent.record.id.clone());
            record.source.session_id = Some(session_id.to_string());
            record.source.created_by = RecordActor::Agent;
            if let Some(raw) = child.due_at.as_deref() {
                record.time.due_at = Some(
                    parse_datetime(raw, "children[].due_at")
                        .map_err(ToolError::InvalidArguments)?,
                );
            }
            if let Some(raw) = child.priority.as_deref() {
                record.priority = parse_priority(raw).map_err(ToolError::InvalidArguments)?;
            }
            if let Some(tags) = &child.tags {
                record.tags = bamboo_memory::memory_store::normalize_tags(tags.iter());
            }
            let doc = self
                .store
                .write_record(record, child.body.clone())
                .await
                .map_err_context("Failed to write child record", ToolError::Execution)?;
            created.push(doc.record);
        }

        Ok(json!({
            "action": "decompose",
            "parent_id": parent.record.id,
            "created": created,
        }))
    }

    async fn handle_promote(
        &self,
        args: &LedgerArgs,
        session_id: &str,
    ) -> Result<Value, ToolError> {
        let session = self
            .session_repo
            .load(session_id)
            .await
            .ok_or_else(|| ToolError::Execution(format!("session not found: {session_id}")))?;
        // The shared task list lives on the root session of the tree.
        let root = if session.root_session_id != session.id {
            self.session_repo
                .load(&session.root_session_id)
                .await
                .unwrap_or(session)
        } else {
            session
        };
        let Some(task_list) = root
            .task_list
            .as_ref()
            .filter(|list| !list.items.is_empty())
        else {
            return Err(ToolError::execution(
                "the session has no task list to promote",
            ));
        };

        let selected: Vec<&bamboo_domain::TaskItem> = match &args.task_ids {
            Some(ids) => {
                let wanted: HashSet<&str> = ids.iter().map(String::as_str).collect();
                task_list
                    .items
                    .iter()
                    .filter(|item| wanted.contains(item.id.as_str()))
                    .collect()
            }
            None => task_list
                .items
                .iter()
                .filter(|item| item.status != TaskItemStatus::Completed)
                .collect(),
        };
        ToolError::fail_if(selected.is_empty(), "no matching task items to promote")?;

        // Task-item ids are session-local; co-promoted parents/dependencies are
        // remapped onto the new record ids, references to unpromoted items drop.
        let id_map: HashMap<&str, String> = selected
            .iter()
            .map(|item| (item.id.as_str(), new_record_id()))
            .collect();
        let mut created = Vec::with_capacity(selected.len());
        for item in &selected {
            let mut record = LedgerRecord::new(
                id_map[item.id.as_str()].clone(),
                RecordKind::Todo,
                item.description.trim(),
            );
            record.priority = item.priority.clone();
            record.status = match item.status {
                TaskItemStatus::InProgress => RecordStatus::InProgress,
                TaskItemStatus::Blocked => RecordStatus::Blocked,
                TaskItemStatus::Completed => RecordStatus::Done,
                TaskItemStatus::Pending => RecordStatus::Open,
            };
            record.relations.parent_id = item
                .parent_id
                .as_deref()
                .and_then(|parent| id_map.get(parent).cloned());
            record.relations.depends_on = item
                .depends_on
                .iter()
                .filter_map(|dep| id_map.get(dep.as_str()).cloned())
                .collect();
            record.source.session_id = Some(session_id.to_string());
            record.source.created_by = RecordActor::Agent;
            let body = (!item.notes.trim().is_empty()).then(|| item.notes.clone());
            let doc = self
                .store
                .write_record(record, body)
                .await
                .map_err_context("Failed to promote task item", ToolError::Execution)?;
            created.push(doc.record);
        }

        Ok(json!({
            "action": "promote",
            "created": created,
        }))
    }
}

#[async_trait]
impl Tool for LedgerTool {
    bamboo_agent_core::static_tool_metadata!(
        "ledger",
        "Personal ledger for todos, events, reminders, and habits. Use the read-only \
         agenda action when the task needs today's agenda, upcoming events, or due commitments. \
         Use this tool to record a user's commitment, deadline, appointment, or recurring \
         routine so it survives across sessions. \
         Actions: upsert (create/update a record; due_at/starts_at/remind_at accept \
         RFC3339 or YYYY-MM-DD; remind_at/recurrence become real fired reminders), \
         transition (done/cancel/block/reopen), get, query (by status/kind/time window), \
         agenda (overdue + next 24h + upcoming), decompose (split a record into child \
         records), promote (lift the current session's Task list into durable records).",
    );

    fn parameters_schema(&self) -> Value {
        // Built in two json! expansions: one deeply-nested literal blows the
        // macro recursion limit.
        let children_schema = json!({
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "title": {"type": "string"},
                    "kind": {"type": "string"},
                    "due_at": {"type": "string"},
                    "priority": {"type": "string"},
                    "body": {"type": "string"},
                    "tags": {"type": "array", "items": {"type": "string"}}
                },
                "required": ["title"]
            }
        });
        json!({
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["upsert", "transition", "get", "query", "agenda", "decompose", "promote"]
                },
                "id": {"type": "string"},
                "kind": {"type": "string", "description": "todo | event | reminder | habit | custom kind"},
                "title": {"type": "string"},
                "body": {"type": "string", "description": "Free markdown notes for the record"},
                "status": {"type": "string", "enum": ["open", "in_progress", "blocked", "done", "cancelled", "expired"]},
                "priority": {"type": "string", "enum": ["low", "medium", "high", "critical"]},
                "scope": {"type": "string", "enum": ["global", "project", "all"], "description": "global = personal life (default); project = current workspace"},
                "project_key": {"type": "string"},
                "due_at": {"type": "string", "description": "RFC3339 or YYYY-MM-DD"},
                "starts_at": {"type": "string"},
                "ends_at": {"type": "string"},
                "remind_at": {"type": "array", "items": {"type": "string"}, "description": "Reminder times; each becomes a one-shot schedule that wakes the agent"},
                "recurrence": {"type": "object", "description": "Schedule trigger object, e.g. {\"type\":\"daily\",\"hour\":9,\"minute\":0}"},
                "timezone": {"type": "string"},
                "parent_id": {"type": "string"},
                "depends_on": {"type": "array", "items": {"type": "string"}},
                "related": {"type": "array", "items": {"type": "string"}},
                "tags": {"type": "array", "items": {"type": "string"}},
                "excerpt": {"type": "string", "description": "The user's sentence that spawned this record"},
                "reason": {"type": "string"},
                "statuses": {"type": "array", "items": {"type": "string"}},
                "kinds": {"type": "array", "items": {"type": "string"}},
                "due_before": {"type": "string"},
                "due_after": {"type": "string"},
                "include_terminal": {"type": "boolean"},
                "limit": {"type": "integer"},
                "horizon_days": {"type": "integer"},
                "children": children_schema,
                "task_ids": {"type": "array", "items": {"type": "string"}, "description": "promote: specific session task-item ids (default: all incomplete)"}
            },
            "required": ["action"]
        })
    }

    fn classify(&self, args: &Value) -> ToolClass {
        let action = args
            .str_field("action")
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        match action.as_str() {
            "get" | "query" | "agenda" => ToolClass::READONLY_PARALLEL,
            _ => ToolClass::MUTATING_SERIAL,
        }
    }

    async fn invoke(&self, args: Value, ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
        let session_id = ctx.require_session_id("ledger")?;
        let parsed: LedgerArgs = serde_json::from_value(args)
            .map_err_context("Invalid ledger args", ToolError::InvalidArguments)?;

        let value = match parsed.action.trim().to_ascii_lowercase().as_str() {
            "upsert" => self.handle_upsert(&parsed, session_id).await?,
            "transition" => self.handle_transition(&parsed, session_id).await?,
            "get" => self.handle_get(&parsed, session_id).await?,
            "query" => self.handle_query(&parsed, session_id).await?,
            "agenda" => self.handle_agenda(&parsed, session_id).await?,
            "decompose" => self.handle_decompose(&parsed, session_id).await?,
            "promote" => self.handle_promote(&parsed, session_id).await?,
            other => {
                return Err(ToolError::InvalidArguments(format!(
                    "unknown ledger action: {other}"
                )))
            }
        };
        Ok(ToolOutcome::Completed(ToolResult::json(value)))
    }
}
