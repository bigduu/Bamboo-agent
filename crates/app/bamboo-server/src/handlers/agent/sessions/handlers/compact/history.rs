//! On-demand history. Bodies never travel in progress events or map receipts.
use super::{conflict, not_found, run_owned, AppState};
use crate::error::json_internal_server_error;
use actix_web::{web, HttpResponse, Result};
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_config::ContextManagementStrategy as Strategy;
use bamboo_domain::{
    storage::SummarySegmentScope, CompressionEvent, CompressionEventKind as Kind, Message, Role,
    Session, SessionKind, SummaryOrigin, SummaryRevision, SummaryVersion,
};
use bamboo_engine::runtime::runner::{summary_pin_id, summary_pins, SUMMARY_PINS};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

mod model;
mod pages;
pub(crate) use model::Reviews;
pub use model::{cancel_summary_review, start_summary_review, summary_review_status};
use pages::HistoryQuery;

const MAX_BODY: usize = 64 * 1024;
const MAX_PINS: usize = 8;

#[derive(Deserialize)]
pub struct Change {
    revision: String,
    #[serde(flatten)]
    pub(super) action: Action,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(super) enum Action {
    Edit { content: String },
    Pin { source: String, pinned: bool },
    Rebuild { key: String },
    Restore { version: usize },
    Reopen,
}

fn digest(value: impl serde::Serialize) -> Result<String> {
    // A conversation can contain large attachments. Stream into the digest
    // so observation does not allocate another copy of the transcript.
    struct Sink(Sha256);
    impl std::io::Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Sink(Sha256::new());
    {
        let mut buffered = std::io::BufWriter::new(&mut sink);
        serde_json::to_writer(&mut buffered, &value)
            .map_err(|_| json_internal_server_error("Unable to verify the archive"))?;
    }
    Ok(hex::encode(sink.0.finalize()))
}

// The actor lease and other transient bookkeeping change on admission. The
// write itself separately compares the complete post-admission snapshot.
pub(super) fn revision(session: &Session) -> Result<String> {
    let scope = SummarySegmentScope::for_session(session)
        .ok_or_else(|| json_internal_server_error("Unable to identify the archive"))?;
    digest((
        &session.id,
        scope.generation(),
        &session.messages,
        &session.compression_events,
        &session.conversation_summary,
        summary_pins(session),
    ))
}

fn archive(session: &Session) -> Option<String> {
    let rows = session
        .messages
        .iter()
        .filter(|m| m.compressed)
        .map(|m| {
            (
                &m.id,
                &m.role,
                m.created_at,
                &m.content,
                &m.tool_calls,
                &m.tool_call_id,
                &m.tool_success,
                &m.content_parts,
                &m.metadata,
                &m.image_ocr,
                &m.phase,
            )
        })
        .collect::<Vec<_>>();
    let scope = SummarySegmentScope::for_session(session)?;
    digest((
        &session.id,
        scope.generation(),
        session.compression_events.last()?.kind,
        rows,
    ))
    .ok()
}

fn verified(session: &Session) -> bool {
    session.messages.iter().any(|row| row.compressed)
        && session.reopened_compaction_history().is_ok()
}

pub(super) fn valid(session: &Session, change: &Change) -> bool {
    verified(session) && revision(session).is_ok_and(|v| v == change.revision)
}

fn same_mode(session: &Session, strategy: Strategy) -> bool {
    matches!(
        (session.compression_events.last().map(|e| e.kind), strategy),
        (Some(Kind::Summary), Strategy::Summary)
            | (Some(Kind::MessageSummary), Strategy::MessageSummary)
    )
}

pub(super) fn can_rebuild(session: &Session, strategy: Strategy, key: &str) -> bool {
    same_mode(session, strategy)
        && session
            .compression_events
            .last()
            .is_some_and(|e| e.summary_parts.iter().any(|part| part.key == key))
}

pub(super) fn rebuilt(old: &Session, next: &Session, key: &str) -> bool {
    old.compression_events
        .last()
        .zip(next.compression_events.last())
        .is_some_and(|(a, b)| {
            a.id != b.id
                && a.kind == b.kind
                && b.rebuilt_from_history
                && b.summary_parts
                    .iter()
                    .any(|part| part.key == key && !part.reused)
        })
}

fn previous(session: &Session) -> Option<SummaryRevision> {
    let summary = session.conversation_summary.as_ref()?;
    if summary.content.len() > MAX_BODY {
        return None;
    }
    Some(SummaryRevision {
        version_info: summary.version_info.clone(),
        archive: archive(session)?,
        content: summary.content.clone(),
        updated_at: summary.updated_at,
    })
}

pub(super) fn remember(before: &Session, after: &mut Session) {
    if let Some(info) = after
        .conversation_summary
        .as_mut()
        .and_then(|s| s.version_info.as_mut())
    {
        info.origin = SummaryOrigin::Rebuilt;
    }
    let Some(prior) = previous(before) else {
        return;
    };
    if archive(after).as_ref() != Some(&prior.archive) {
        return;
    }
    if let (Some(old), Some(new)) = (
        &before.conversation_summary,
        &mut after.conversation_summary,
    ) {
        new.version_info = Some(SummaryVersion {
            number: prior
                .version_info
                .as_ref()
                .map_or(1, |v| v.number.saturating_add(1)),
            origin: SummaryOrigin::Rebuilt,
            restored_from: None,
        });
        new.previous_versions = old.previous_versions.clone();
        new.previous_versions
            .retain(|v| v.archive == prior.archive && v.content != new.content);
        if prior.content != new.content {
            new.previous_versions.insert(0, prior);
        }
        new.previous_versions.truncate(3);
    }
}

fn replace(
    session: &mut Session,
    content: String,
    restoring: bool,
    restored_from: Option<u32>,
) -> std::result::Result<(), &'static str> {
    let old = previous(session).ok_or("No editable version")?;
    let summary = session
        .conversation_summary
        .as_mut()
        .ok_or("No current summary")?;
    let text = content.trim();
    if text.is_empty() || content.len() > MAX_BODY || text == old.content.trim() {
        return Err("Invalid or unchanged summary");
    }
    let counter = TiktokenTokenCounter::default();
    let tokens = counter.count_text(&content);
    if !restoring
        && tokens
            > counter
                .count_text(&old.content)
                .max(summary.target_token_count)
                .min(16384)
    {
        return Err("Correction exceeds the summary budget");
    }
    summary
        .previous_versions
        .retain(|v| v.archive == old.archive && v.content != content);
    summary.version_info = Some(SummaryVersion {
        number: old
            .version_info
            .as_ref()
            .map_or(1, |v| v.number.saturating_add(1)),
        origin: if restoring {
            SummaryOrigin::Restored
        } else {
            SummaryOrigin::Edited
        },
        restored_from,
    });
    summary.previous_versions.insert(0, old);
    summary.previous_versions.truncate(3);
    summary.content = content;
    summary.token_count = tokens;
    summary.updated_at = chrono::Utc::now();
    Ok(())
}

pub(super) fn apply(
    session: &mut Session,
    action: Action,
) -> std::result::Result<(), &'static str> {
    match action {
        Action::Edit { content } => replace(session, content, false, None)?,
        Action::Restore { version } => {
            let prior = session
                .conversation_summary
                .as_ref()
                .and_then(|s| s.previous_versions.get(version))
                .filter(|v| archive(session).as_ref() == Some(&v.archive))
                .ok_or("The source no longer matches")?;
            replace(
                session,
                prior.content.clone(),
                true,
                prior.version_info.as_ref().map(|v| v.number),
            )?;
        }
        Action::Pin { source, pinned } => {
            let key = session
                .messages
                .iter()
                .find(|m| m.id == source)
                .and_then(|m| summary_pin_id(session, m))
                .ok_or("Original instruction is unavailable")?;
            let mut pins = summary_pins(session);
            pins = session
                .messages
                .iter()
                .filter_map(|m| summary_pin_id(session, m))
                .filter(|k| pins.contains(k))
                .collect();
            if pinned {
                pins.insert(key);
            } else {
                pins.remove(&key);
            }
            if pins.len() > MAX_PINS {
                return Err("Too many pinned instructions");
            }
            session
                .metadata
                .insert(SUMMARY_PINS.into(), json!(pins).to_string());
        }
        Action::Reopen => {
            session.clear_derived_context_state();
            session.metadata.remove(SUMMARY_PINS);
        }
        Action::Rebuild { .. } => return Err("Rebuild requires the compaction pipeline"),
    }
    session.token_usage = None;
    session.prompt_snapshot = None;
    session.metadata.remove("responses.previous_response_id");
    session
        .reset_model_context_epoch(bamboo_domain::ModelContextResetReason::ExplicitHistoryRewrite);
    session.updated_at = chrono::Utc::now();
    Ok(())
}

// Keep newest-first ordering (the first event owns rebuild) while reserving
// space for older pins. Both a source and its owner are needed to unpin it.
fn history_window<'a, T>(
    newest_first: impl Iterator<Item = &'a T>,
    limit: usize,
    reserved: &HashSet<&str>,
    id: impl Fn(&T) -> &str,
) -> Vec<&'a T> {
    let mut remaining = limit.saturating_sub(reserved.len());
    newest_first
        .filter(|item| {
            if reserved.contains(id(item)) {
                true
            } else if remaining > 0 {
                remaining -= 1;
                true
            } else {
                false
            }
        })
        .take(limit)
        .collect()
}

struct Window<'a> {
    events: Vec<&'a CompressionEvent>,
    sources: Vec<Value>,
    next_cursor: Option<String>,
}

fn select_window<'a>(
    session: &'a Session,
    query: &HistoryQuery,
    revision: &str,
    ready: bool,
) -> Result<Window<'a>> {
    let newest = session.compression_events.iter().rev();
    if query.limit.is_some() && query.event.is_none() {
        let (events, next_cursor) = query.page(newest, revision)?;
        return Ok(Window {
            events,
            sources: Vec::new(),
            next_cursor,
        });
    }
    let pins = summary_pins(session);
    let rows = session.messages.iter().filter(|m| {
        m.compressed
            && m.compressed_by_event_id.is_some()
            && matches!(m.role, Role::User | Role::Assistant)
            && !bamboo_domain::session::history::is_hidden_from_ui(m)
            && !m.content.trim().is_empty()
    });
    let mut pinned_rows = HashSet::new();
    let mut pinned_events = HashSet::new();
    if !pins.is_empty() {
        for row in rows.clone().rev() {
            if summary_pin_id(session, row).is_some_and(|key| pins.contains(&key)) {
                pinned_rows.insert(row.id.as_str());
                if let Some(owner) = row.compressed_by_event_id.as_deref() {
                    pinned_events.insert(owner);
                }
                if pinned_rows.len() >= pins.len().min(MAX_PINS) {
                    break;
                }
            }
        }
    }
    let preview = |m: &Message| {
        let key = summary_pin_id(session, m);
        let pinned = key.as_ref().is_some_and(|k| pins.contains(k));
        let limit = if key.is_some() { 4096 } else { 240 };
        let preview = m.content.chars().take(limit).collect::<String>();
        json!({
            "id": m.id, "role": m.role, "event": m.compressed_by_event_id,
            "truncated": preview.len() < m.content.len(), "preview": preview,
            "pinned": pinned, "can_pin": ready && key.is_some() && (pinned || pinned_rows.len() < MAX_PINS)
        })
    };
    if let Some(event) = &query.event {
        let visible = rows
            .rev()
            .filter(|row| row.compressed_by_event_id.as_ref() == Some(event));
        let (page, next_cursor) = query.page(visible, revision)?;
        let sources = page.into_iter().map(preview).collect::<Vec<_>>();
        return Ok(Window {
            events: Vec::new(),
            sources,
            next_cursor,
        });
    }

    // Older clients need the original bounded snapshot with reserved pins.
    let events = history_window(newest, 32, &pinned_events, |e| &e.id);
    let owners: HashSet<_> = events.iter().map(|event| event.id.as_str()).collect();
    let visible = rows.rev().filter(|row| {
        row.compressed_by_event_id
            .as_deref()
            .is_some_and(|id| owners.contains(id))
    });
    let sources = history_window(visible, 128, &pinned_rows, |row| &row.id)
        .into_iter()
        .map(preview)
        .collect();
    Ok(Window {
        events,
        sources,
        next_cursor: None,
    })
}

fn event_receipts(session: &Session, events: Vec<&CompressionEvent>, ready: bool) -> Vec<Value> {
    let owners: HashSet<_> = events.iter().map(|event| event.id.as_str()).collect();
    let mut ranges = std::collections::HashMap::new();
    for message in &session.messages {
        if let Some(owner) = message
            .compressed_by_event_id
            .as_ref()
            .filter(|id| owners.contains(id.as_str()))
        {
            let range = ranges.entry(owner).or_insert((&message.id, &message.id));
            range.1 = &message.id;
        }
    }
    let codes = if ready {
        bamboo_engine::runtime::runner::summary_check_codes_for_events(session, &owners)
    } else {
        Default::default()
    };
    events.into_iter().map(|event| {
        let projection = event.projection.or_else(|| {
            (event.kind == Kind::RetrievalWindow && event.retrieval_active_tokens_before > 0)
                .then_some(bamboo_domain::CompressionProjection {
                    before: event.retrieval_active_tokens_before,
                    after: event.retrieval_active_tokens_after,
                })
        });
        let quality = event.quality.as_ref().map(|q| {
            let examples = q.examples.iter().take(12).filter_map(|check| {
                let code = codes.get(&(check.source.clone(), check.fingerprint.clone()))?;
                Some(json!({"source":check.source, "outcome":check.outcome, "code":code}))
            }).collect::<Vec<_>>();
            let mut result = json!(q);
            result["examples"] = json!(examples);
            result
        });
        let range = ranges.get(&event.id);
        json!({
            "projection":projection,"quality":quality,
            "id": event.id, "created_at": event.created_at, "strategy": event.kind,
            "messages": event.messages_compressed, "first": range.map(|r|r.0), "last": range.map(|r|r.1),
            "source_tokens": event.source_tokens, "summary_tokens": event.actual_summary_tokens,
            "latency_ms": event.latency_ms, "parts": event.summary_parts, "rebuilt": event.rebuilt_from_history
        })
    }).collect()
}

/// Inspect bounded source excerpts and committed map receipts for an ordinary chat.
pub async fn get_compaction_history(
    query: web::Query<HistoryQuery>,
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    query.validate()?;
    let id = path.into_inner();
    let Some(session) = state
        .storage
        .load_session(&id)
        .await
        .map_err(|_| json_internal_server_error("Unable to load history"))?
    else {
        return Ok(not_found());
    };
    if session.kind != SessionKind::Root || !session.authority_identity.is_ordinary() {
        return Ok(conflict("History requires an ordinary chat"));
    }
    let revision = revision(&session)?;
    if query.revision.as_ref().is_some_and(|r| r != &revision) {
        return Ok(conflict(
            "Summary history changed. Refresh before loading more.",
        ));
    }
    if let Some(event) = &query.event {
        if !session.compression_events.iter().any(|e| &e.id == event) {
            return Err(
                crate::error::AppError::BadRequest("Unknown compression event".into()).into(),
            );
        }
    }
    let ready = verified(&session);
    let Window {
        events,
        sources,
        next_cursor,
    } = select_window(&session, &query, &revision, ready)?;
    if let Some(event) = &query.event {
        return Ok(HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(json!({
                "session_id":id, "revision":revision, "event":event,
                "sources":sources, "next_cursor":next_cursor,
            })));
    }
    let events = event_receipts(&session, events, ready);
    if query.cursor.is_some() {
        return Ok(HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(json!({
                "session_id":id, "revision":revision, "events":events, "next_cursor":next_cursor,
            })));
    }
    let strategy = state.config.read().await.context_management.strategy;
    let editable = ready
        && session
            .conversation_summary
            .as_ref()
            .is_some_and(|s| s.content.len() <= MAX_BODY);
    let fingerprint = session
        .conversation_summary
        .as_ref()
        .filter(|s| !s.previous_versions.is_empty())
        .and_then(|_| archive(&session));
    let model_review = if editable {
        model::describe(&state, &session).await
    } else {
        None
    };
    let review = if ready {
        bamboo_engine::runtime::runner::review_current_summary(&session)
    } else {
        None
    };
    let summary = session.conversation_summary.as_ref();
    let counter = TiktokenTokenCounter::default();
    let versions = summary
        .into_iter()
        .flat_map(|s| s.previous_versions.iter())
        .enumerate()
        .filter(|(_, v)| editable && Some(&v.archive) == fingerprint.as_ref())
        .map(|(index, v)| json!({"version":index,"updated_at":v.updated_at,"content":v.content,"info":v.version_info,"tokens":counter.count_text(&v.content)}))
        .collect::<Vec<_>>();
    let mut snapshot = json!({
        "review":review,"model_review":model_review,
        "session_id":id,"revision":revision,"events":events,"versions":versions,"sources":sources,
        "current":summary.map(|s|json!({"content":s.content,"tokens":counter.count_text(&s.content),"info":s.version_info,"updated_at":s.updated_at})),
        "capabilities":{"edit":editable,"restore":editable && !versions.is_empty(),"reopen":ready,"pin":ready,
            "rebuild":ready && same_mode(&session,strategy)}
    });
    if query.limit.is_some() {
        snapshot["next_cursor"] = json!(next_cursor);
    }
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(snapshot))
}

/// Apply an explicit revision-bound action through the same idle-session writer.
pub async fn update_compaction_history(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<Change>,
) -> Result<HttpResponse> {
    run_owned(state, path.into_inner(), Some(body.into_inner())).await
}
