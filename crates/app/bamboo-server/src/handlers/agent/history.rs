//! Session history API handler.
//!
//! This module provides the HTTP endpoint for retrieving chat session history,
//! with optional forward deltas and pages of earlier visible messages.

use actix_web::{http::header, web, HttpRequest, HttpResponse, Responder};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use bamboo_agent_core::{CompressionEvent, Message, Role, Session};
use bamboo_domain::session::history::{
    history_page_start, is_hidden_from_ui, HistoryScope, SessionHistoryWindow,
    RECENT_HISTORY_MESSAGE_LIMIT,
};

use bamboo_domain::MessagePart;
use bamboo_storage::local_chat::Transcript;

use crate::app_state::AppState;

/// Hard cap on the number of UI-visible messages a cold (non-delta) history
/// fetch returns, so a pathological long-running session can't return an
/// unbounded array (#252). The most recent messages are kept — the tail is what
/// a chat UI renders first — and `truncated` is surfaced so a client knows
/// earlier messages were dropped. A delta fetch is already bounded by its cursor
/// and is never trimmed.
const MAX_HISTORY_MESSAGES: usize = 2000;

fn authority_unavailable_response(session_id: &str) -> HttpResponse {
    HttpResponse::Conflict().json(serde_json::json!({
        "error": {
            "type": "api_error",
            "code": "session_authority_unavailable",
            "message": "Session authority could not be verified; recover the session before retrying",
        },
        "session_id": session_id,
    }))
}

/// Cold-fetch cap for the history response: when returning a full (non-delta)
/// history that exceeds [`MAX_HISTORY_MESSAGES`], drop the oldest overflow so
/// only the newest `MAX_HISTORY_MESSAGES` remain. Returns whether it trimmed.
///
/// The count-based drop is tool-pair aware: `is_tool_result` reports whether a
/// message is a `tool_result`, and after the count trim any LEADING orphaned
/// tool_result(s) are dropped too. Otherwise a session over the cap could start
/// a cold fetch mid-pair — the assistant `tool_call` was in the dropped overflow
/// but its `tool_result` survived at the head, leaving a dangling result the LLM
/// (and frontend) can't match to a call. A parallel-call turn can leave several
/// consecutive orphaned results, so all leading ones are dropped to the next
/// safe turn boundary. (#422)
fn cap_cold_history<T>(
    messages: &mut Vec<T>,
    is_delta: bool,
    is_tool_result: impl Fn(&T) -> bool,
) -> bool {
    if is_delta || messages.len() <= MAX_HISTORY_MESSAGES {
        return false;
    }
    let drop = messages.len() - MAX_HISTORY_MESSAGES;
    messages.drain(..drop);

    let orphan_head = messages.iter().take_while(|m| is_tool_result(m)).count();
    if orphan_head > 0 {
        messages.drain(..orphan_head);
    }
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryProjection {
    Messages,
}

#[derive(Debug, Default, Deserialize)]
pub struct HistoryQuery {
    /// When set, return only UI-visible messages appended *after* the message
    /// with this id (a delta). Falls back to the full history if the id is not
    /// found (e.g. the client is far behind, or the message was edited away).
    #[serde(default)]
    pub since_message_id: Option<String>,
    /// Return an empty observation while the requested input is absent.
    #[serde(default)]
    pub require_cursor: bool,
    /// Maximum recent page size before extending left to keep a tool group.
    #[serde(default)]
    pub limit: Option<usize>,
    /// The opaque boundary returned by the previous page in this transcript.
    #[serde(default)]
    pub before_message_id: Option<String>,
    /// The default remains the existing full-fidelity history contract.
    #[serde(default)]
    pub projection: Option<HistoryProjection>,
}

#[derive(Clone, Copy)]
struct HistoryPageRequest<'a> {
    limit: usize,
    before: Option<&'a str>,
}

enum LocalHistory {
    Page {
        window: SessionHistoryWindow,
        start: usize,
    },
    Legacy(Box<Session>),
}

#[derive(Serialize)]
struct HistoryBody<'a> {
    session_id: &'a str,
    messages: Vec<Message>,
    is_delta: bool,
    truncated: bool,
    total_message_count: usize,
    compression_events: Vec<CompressionEvent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gold_config: Option<bamboo_engine::config::GoldConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    goal_state: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct HistoryPageBody<'a> {
    #[serde(flatten)]
    history: HistoryBody<'a>,
    next_before_message_id: Option<String>,
    history_start_index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_refs: Option<std::collections::BTreeMap<usize, String>>,
}

pub(super) enum HistoryPageError {
    InvalidQuery,
    StaleCursor,
}

impl HistoryPageError {
    pub(super) fn response(self, session_id: &str) -> HttpResponse {
        let (mut response, code, message) = match self {
            Self::InvalidQuery => (
                HttpResponse::BadRequest(),
                "invalid_history_page",
                "History pages require a limit from 1 to 100 and a valid cursor query",
            ),
            Self::StaleCursor => (
                HttpResponse::Conflict(),
                "history_cursor_stale",
                "The history cursor is no longer present in the conversation",
            ),
        };
        response.json(serde_json::json!({
            "error": { "type": "api_error", "code": code, "message": message },
            "session_id": session_id
        }))
    }
}

impl HistoryQuery {
    fn page(&self) -> Result<Option<HistoryPageRequest<'_>>, HistoryPageError> {
        if self.require_cursor && self.since_message_id.as_deref().is_none_or(str::is_empty) {
            return Err(HistoryPageError::InvalidQuery);
        }
        if self.limit.is_none() && self.before_message_id.is_none() {
            return Ok(None);
        }
        let limit = self.limit.unwrap_or(RECENT_HISTORY_MESSAGE_LIMIT);
        let before = self.before_message_id.as_deref();
        if !(1..=RECENT_HISTORY_MESSAGE_LIMIT).contains(&limit)
            || self.since_message_id.is_some()
            || self.projection.is_some()
            || before.is_some_and(str::is_empty)
        {
            return Err(HistoryPageError::InvalidQuery);
        }
        Ok(Some(HistoryPageRequest { limit, before }))
    }

    pub(super) fn wants_page(&self) -> bool {
        self.limit.is_some() || self.before_message_id.is_some()
    }
}

#[derive(Debug, Serialize)]
struct ProjectedMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    thread_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    in_reply_to: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    correlation_id: Option<String>,
    id: String,
    role: ProjectedRole,
    content: String,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
enum ProjectedRole {
    User,
    Assistant,
}

/// Build an independently serialized DTO. Tool/system messages, tool calls and
/// results, reasoning/signatures, images/content parts, compression state, and
/// arbitrary metadata never enter the projected value.
fn project_message(message: Message) -> Option<ProjectedMessage> {
    let role = match message.role {
        Role::User => ProjectedRole::User,
        Role::Assistant => ProjectedRole::Assistant,
        Role::System | Role::Tool => return None,
    };

    // Image-only/tool-call-only records have no text for this transport.
    if message.content.is_empty() {
        return None;
    }

    Some(ProjectedMessage {
        thread_id: message_reference(&message, "thread_id"),
        in_reply_to: message_reference(&message, "in_reply_to"),
        correlation_id: message_reference(&message, "correlation_id"),
        id: message.id,
        role,
        content: message.content,
        created_at: message.created_at,
    })
}

fn message_reference(message: &Message, field: &str) -> Option<String> {
    message
        .metadata
        .as_ref()?
        .get("session_message")?
        .get(field)?
        .as_str()
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .map(str::to_owned)
}

/// Return the conversation history in chronological order. The default
/// response and forward delta stay compatible with existing readers.
pub async fn handler(
    state: web::Data<AppState>,
    request: HttpRequest,
    path: web::Path<String>,
    query: web::Query<HistoryQuery>,
) -> impl Responder {
    let session_id = path.into_inner();
    let mut query = query.into_inner();
    // A separate preference leaves the recent-page Accept header compatible
    // with older hosts. Only explicit history pages honor the preference.
    let defer_reasoning = request
        .headers()
        .get("prefer")
        .is_some_and(|value| value == "bamboo-reasoning=defer");
    // The chat can opt in to the default initial page without changing its
    // existing URL. An explicit query selects the requested representation.
    if !query.wants_page()
        && query.since_message_id.is_none()
        && query.projection.is_none()
        && request
            .headers()
            .get(header::ACCEPT)
            .is_some_and(|value| value == "application/json; bamboo-history-limit=100")
    {
        query.limit = Some(RECENT_HISTORY_MESSAGE_LIMIT);
    }
    if state.local_chats.contains(&session_id).await {
        if crate::handlers::settings::is_local_request(&request) {
            super::local_chat::resume_delegation(&state, &session_id).await;
        }
        let read = state
            .local_chats
            .read(&session_id, |log, persistence, _| {
                let first = log.turns.first()?;
                let created_at = first.input.user.created_at;
                let history = query.page().and_then(|page| match page {
                    Some(page) => select_local_history_page(&session_id, log, created_at, page),
                    None => {
                        let mut session =
                            Session::new(session_id.clone(), first.input.model_ref.model.clone());
                        session.created_at = created_at;
                        session.messages = match query.since_message_id.as_deref() {
                            Some(cursor) if query.require_cursor => log
                                .visible_messages()
                                .skip_while(|message| message.id != cursor)
                                .cloned()
                                .collect(),
                            _ => log.messages().cloned().collect(),
                        };
                        Ok(LocalHistory::Legacy(Box::new(session)))
                    }
                });
                Some((history, persistence))
            })
            .await;
        let (history, persistence) = match read {
            Ok(Some(current)) => current,
            Ok(None) => {
                return super::local_chat::storage_error(std::io::ErrorKind::NotFound.into())
            }
            Err(error) => return super::local_chat::storage_error(error),
        };
        let mut response = match history {
            Ok(LocalHistory::Page { window, start }) => history_response(render_history_page(
                &session_id,
                window,
                start,
                defer_reasoning,
            )),
            Ok(LocalHistory::Legacy(session)) => {
                match render_history(&session_id, *session, &query) {
                    Ok(body) => history_response(body),
                    Err(error) => return error.response(&session_id),
                }
            }
            Err(error) => return error.response(&session_id),
        };
        response.headers_mut().insert(
            header::HeaderName::from_static("bamboo-history-persistence"),
            header::HeaderValue::from_static(persistence.as_str()),
        );
        return response;
    }
    match query.page() {
        Ok(Some(page)) => {
            return read_history_page(&state, &session_id, page, defer_reasoning).await
        }
        Ok(None) => {}
        Err(error) => return error.response(&session_id),
    }

    // When an agent runner is active the in-memory session cache (`state.sessions`)
    // may lag behind disk because the loop works with a local `&mut Session` and only
    // writes back to the cache after `run_agent_loop` returns.  The agent *does* persist
    // to disk after significant changes (conclusion_with_options, compaction, finalize), so reading
    // from disk gives the frontend the freshest snapshot during execution.
    let runner_active = {
        let runners = state.agent_runners.read().await;
        runners
            .get(&session_id)
            .is_some_and(|r| r.completed_at.is_none())
    };

    let mut session = if runner_active {
        // Prefer disk – the agent loop may have persisted messages that
        // are not yet in the memory cache.
        match state.storage.load_session(&session_id).await {
            Ok(Some(s)) => Some(s),
            Ok(None) => {
                // A Root cache cannot replace missing durable authority.
                let cached = bamboo_engine::read_cached_session(&state.sessions, &session_id);
                if cached
                    .as_ref()
                    .is_some_and(|session| session.kind == bamboo_agent_core::SessionKind::Root)
                {
                    return authority_unavailable_response(&session_id);
                }
                cached
            }
            Err(e)
                if e.get_ref()
                    .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()) =>
            {
                tracing::error!(%session_id, %e, "session history authority unavailable during active execution");
                return authority_unavailable_response(&session_id);
            }
            Err(e) => {
                let cached = bamboo_engine::read_cached_session(&state.sessions, &session_id);
                if cached
                    .as_ref()
                    .is_some_and(|session| session.kind == bamboo_agent_core::SessionKind::Root)
                {
                    tracing::error!(%session_id, %e, "active Root history authority could not be verified");
                    return authority_unavailable_response(&session_id);
                }
                tracing::warn!(%session_id, %e, "disk read failed during active execution; using cached history");
                cached
            }
        }
    } else {
        // No active runner – memory cache is authoritative.
        bamboo_engine::read_cached_session(&state.sessions, &session_id)
    };

    // A quiet Root can still have a cached transcript while its durable main
    // record or tool authority proof has become unreadable or belongs to a new
    // Session birth. Validate the full record before serving cached history.
    if !runner_active {
        if let Some(cached) = session
            .as_ref()
            .filter(|cached| cached.kind == bamboo_agent_core::SessionKind::Root)
        {
            match state.storage.load_session(&session_id).await {
                Ok(Some(durable))
                    if cached
                        .clone()
                        .adopt_root_tool_authority_from(&durable)
                        .is_ok() => {}
                Ok(Some(_)) | Ok(None) => {
                    return authority_unavailable_response(&session_id);
                }
                Err(error) => {
                    tracing::error!(%session_id, %error, "cached history Root record or authority unavailable");
                    return authority_unavailable_response(&session_id);
                }
            }
        }
    }

    if session.is_none() {
        match state.storage.load_session(&session_id).await {
            Ok(Some(s)) => session = Some(s),
            Ok(None) => {
                // Canonical nested error envelope — matches `AppError`'s shape
                // (#251 finding 2), with `session_id` kept as a sibling field
                // for callers that already read it off this endpoint.
                return HttpResponse::NotFound().json(serde_json::json!({
                    "error": crate::error::error_value("Session not found"),
                    "session_id": session_id
                }));
            }
            Err(e)
                if e.get_ref()
                    .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()) =>
            {
                tracing::error!(%session_id, %e, "session history authority unavailable on cold load");
                return authority_unavailable_response(&session_id);
            }
            Err(e) => {
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "error": crate::error::error_value(format!("Failed to load session: {e}")),
                    "session_id": session_id
                }));
            }
        }
    }

    let Some(session) = session else {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": crate::error::error_value("Session load unexpectedly returned no data"),
            "session_id": session_id
        }));
    };

    match render_history(&session_id, session, &query) {
        Ok(body) => history_response(body),
        Err(error) => error.response(&session_id),
    }
}

fn history_response(body: impl Serialize) -> HttpResponse {
    HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .insert_header((header::VARY, "Accept, Prefer"))
        .json(body)
}

fn select_local_history_page(
    session_id: &str,
    log: &Transcript,
    created_at: DateTime<Utc>,
    page: HistoryPageRequest<'_>,
) -> Result<LocalHistory, HistoryPageError> {
    // A local journal is append-only for its lifetime. Its first input is the
    // same creation witness used by the legacy history renderer.
    let scope = HistoryScope {
        created_at,
        conversation_revision: 0,
    };
    let messages = log.visible_messages();
    let total = messages.len();
    let end = match page.before {
        Some(cursor) => {
            let end = history_cursor_index(cursor)
                .filter(|&index| index > 0)
                .ok_or(HistoryPageError::StaleCursor)?;
            let boundary = log
                .visible_messages()
                .nth(end)
                .ok_or(HistoryPageError::StaleCursor)?;
            if history_cursor(session_id, scope, end, boundary) != cursor {
                return Err(HistoryPageError::StaleCursor);
            }
            end
        }
        None => total,
    };
    // The journal exposes User and Assistant messages, so there is no tool
    // result group to extend past the nominal left edge of the page.
    let start = end.saturating_sub(page.limit);
    let window = SessionHistoryWindow {
        scope,
        messages: messages.skip(start).take(end - start).cloned().collect(),
        total_message_count: total,
        compression_events: Vec::new(),
        metadata: Default::default(),
    };
    Ok(LocalHistory::Page { window, start })
}

async fn read_history_page(
    state: &AppState,
    session_id: &str,
    page: HistoryPageRequest<'_>,
    defer_reasoning: bool,
) -> HttpResponse {
    let result = if let Some(cursor) = page.before {
        // Zero can never be a continuation boundary. Still resolve the Session
        // so a malformed cursor preserves NotFound and authority error precedence.
        let end = history_cursor_index(cursor).unwrap_or(0);
        state
            .storage
            .load_session_history_before(session_id, end, page.limit)
            .await
            .map(|found| {
                found.map(|page| {
                    let boundary = page
                        .boundary
                        .as_ref()
                        .ok_or(HistoryPageError::StaleCursor)?;
                    if history_cursor(session_id, page.window.scope, end, boundary) != cursor {
                        return Err(HistoryPageError::StaleCursor);
                    }
                    let start = end - page.window.messages.len();
                    Ok(render_history_page(
                        session_id,
                        page.window,
                        start,
                        defer_reasoning,
                    ))
                })
            })
    } else {
        state
            .storage
            .load_recent_session_history(session_id)
            .await
            .map(|window| {
                window.map(|mut window| {
                    let start =
                        history_page_start(&window.messages, window.messages.len(), page.limit);
                    window.messages.drain(..start);
                    let oldest_index = window.total_message_count - window.messages.len();
                    Ok(render_history_page(
                        session_id,
                        window,
                        oldest_index,
                        defer_reasoning,
                    ))
                })
            })
    };
    committed_history_response(session_id, result)
}

fn committed_history_response<T: Serialize>(
    session_id: &str,
    result: std::io::Result<Option<Result<T, HistoryPageError>>>,
) -> HttpResponse {
    match result {
        Ok(Some(Ok(body))) => history_response(body),
        Ok(Some(Err(error))) => error.response(session_id),
        Ok(None) => HttpResponse::NotFound().json(serde_json::json!({
            "error": crate::error::error_value("Session not found"),
            "session_id": session_id
        })),
        Err(error) => {
            tracing::error!(%session_id, %error, "committed history page could not be read");
            if error
                .get_ref()
                .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>())
            {
                return authority_unavailable_response(session_id);
            }
            HttpResponse::InternalServerError().json(serde_json::json!({
                "error": crate::error::error_value("Failed to load session history"),
                "session_id": session_id
            }))
        }
    }
}

/// A reply observer can discard the prefix as it scans. A history reader
/// retains it so a stale synchronization cursor can still reload the page.
fn select_after_cursor<T>(
    mut source: impl Iterator<Item = T>,
    query: &HistoryQuery,
    id: impl Fn(&T) -> &str,
) -> Option<(Vec<T>, bool)> {
    let Some(cursor) = query.since_message_id.as_deref().filter(|s| !s.is_empty()) else {
        return Some((source.collect(), false));
    };
    if query.require_cursor {
        return source
            .any(|message| id(&message) == cursor)
            .then(|| (source.collect(), true));
    }
    let mut messages: Vec<_> = source.collect();
    if let Some(index) = messages.iter().position(|message| id(message) == cursor) {
        messages.drain(..=index);
        return Some((messages, true));
    }
    Some((messages, false))
}

fn missing_cursor(session_id: &str, query: &HistoryQuery) -> serde_json::Value {
    let mut body = serde_json::json!({
        "session_id": session_id, "messages": [], "is_delta": false,
        "truncated": false, "total_message_count": 0, "cursor_found": false,
    });
    if query.projection.is_some() {
        body["projection"] = serde_json::json!("messages");
    }
    body
}

/// Render a selected immutable Session after the caller has checked its authority.
pub(super) fn render_history(
    session_id: &str,
    session: Session,
    query: &HistoryQuery,
) -> Result<serde_json::Value, HistoryPageError> {
    let page = query.page()?;
    if query.projection == Some(HistoryProjection::Messages) {
        let visible = session
            .messages
            .into_iter()
            .filter(|message| !is_hidden_from_ui(message))
            .filter_map(project_message);
        let Some((mut messages, is_delta)) = select_after_cursor(visible, query, |m| &m.id) else {
            return Ok(missing_cursor(session_id, query));
        };

        let total_message_count = messages.len();
        // A selected child can still have a very long transcript. Bound both
        // cold and delta responses, and tell the client when older projected
        // messages were omitted. Projected records have no tool pairs to keep
        // together, so a plain tail trim is sufficient.
        let truncated = messages.len() > MAX_HISTORY_MESSAGES;
        if truncated {
            messages.drain(..messages.len() - MAX_HISTORY_MESSAGES);
        }

        return Ok(serde_json::json!({
            "session_id": session_id,
            "projection": "messages",
            "messages": messages,
            "is_delta": is_delta,
            "truncated": truncated,
            "total_message_count": total_message_count
        }));
    }

    let scope = HistoryScope::from(&session);
    let visible = session
        .messages
        .into_iter()
        .filter(|message| !is_hidden_from_ui(message));
    let Some((mut messages, is_delta)) = select_after_cursor(visible, query, |m| &m.id) else {
        return Ok(missing_cursor(session_id, query));
    };

    if let Some(page) = page {
        let total_message_count = messages.len();
        let end = match page.before {
            Some(cursor) => history_cursor_position(session_id, scope, &messages, cursor)
                .ok_or(HistoryPageError::StaleCursor)?,
            None => total_message_count,
        };
        let start = history_page_start(&messages, end, page.limit);
        let window = SessionHistoryWindow {
            scope,
            messages: messages.drain(start..end).collect(),
            total_message_count,
            compression_events: session.compression_events,
            metadata: session.metadata,
        };
        return Ok(
            serde_json::to_value(render_history_page(session_id, window, start, false)).unwrap(),
        );
    }

    // Bound a cold fetch: a session that never used the delta cursor would
    // otherwise return its entire (unbounded) message history in one response
    // (#252). The count *before* capping is reported so a client can tell it
    // received a truncated tail.
    let total_message_count = messages.len();
    let truncated = cap_cold_history(&mut messages, is_delta, |m| matches!(m.role, Role::Tool));

    let window = SessionHistoryWindow {
        scope,
        messages,
        total_message_count,
        compression_events: session.compression_events,
        metadata: session.metadata,
    };
    Ok(serde_json::to_value(render_full_history(session_id, window, is_delta, truncated)).unwrap())
}

/// A cursor identifies a visible occurrence, including legacy rows with missing
/// or repeated IDs. The witness survives append, archive and prompt compaction;
/// conversation reset or a changed boundary requires restarting at the tail.
fn history_cursor(
    session_id: &str,
    scope: HistoryScope,
    index: usize,
    message: &Message,
) -> String {
    let mut witness = Sha256::new();
    witness.update(b"bamboo-history-occurrence-v1");
    witness.update(scope.created_at.timestamp().to_be_bytes());
    witness.update(scope.created_at.timestamp_subsec_nanos().to_be_bytes());
    witness.update(scope.conversation_revision.to_be_bytes());
    witness.update((index as u64).to_be_bytes());
    hash_history_field(&mut witness, session_id);
    let role = match message.role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    };
    hash_history_field(&mut witness, role);
    hash_history_field(&mut witness, &message.content);
    hash_history_field(
        &mut witness,
        message.tool_call_id.as_deref().unwrap_or_default(),
    );
    for part in message.content_parts.as_deref().unwrap_or_default() {
        match part {
            MessagePart::Text { text } => {
                hash_history_field(&mut witness, "text");
                hash_history_field(&mut witness, text);
            }
            MessagePart::ImageUrl { image_url } => {
                hash_history_field(&mut witness, "image_url");
                hash_history_field(&mut witness, &image_url.url);
            }
        }
    }
    for call in message.tool_calls.as_deref().unwrap_or_default() {
        hash_history_field(&mut witness, "call");
        hash_history_field(&mut witness, &call.id);
        hash_history_field(&mut witness, &call.function.name);
        hash_history_field(&mut witness, &call.function.arguments);
    }
    format!("{index}.{}", URL_SAFE_NO_PAD.encode(witness.finalize()))
}

fn hash_history_field(witness: &mut Sha256, value: &str) {
    witness.update((value.len() as u64).to_be_bytes());
    witness.update(value.as_bytes());
}

fn history_cursor_index(cursor: &str) -> Option<usize> {
    cursor.split_once('.')?.0.parse().ok()
}

fn history_cursor_position(
    session_id: &str,
    scope: HistoryScope,
    messages: &[Message],
    cursor: &str,
) -> Option<usize> {
    let index = history_cursor_index(cursor)?;
    let message = messages.get(index)?;
    (index > 0
        && history_page_start(messages, index + 1, 1) == index
        && history_cursor(session_id, scope, index, message) == cursor)
        .then_some(index)
}

fn saved_reasoning(message: &Message) -> Option<&str> {
    message
        .reasoning
        .as_deref()
        .filter(|text| !text.trim().is_empty())
        .or_else(|| {
            message
                .metadata
                .as_ref()?
                .get("reasoning")?
                .as_str()
                .filter(|text| !text.trim().is_empty())
        })
}

/// Like a page cursor, a reasoning reference names a visible occurrence, not
/// a message ID (legacy IDs may be absent or repeated). Bind the actual text
/// as well so a replacement at the same position invalidates an open panel.
fn reasoning_ref(
    session_id: &str,
    scope: HistoryScope,
    index: usize,
    message: &Message,
) -> Option<String> {
    if message.role != Role::Assistant || is_hidden_from_ui(message) {
        return None;
    }
    let text = saved_reasoning(message)?;
    let mut witness = Sha256::new();
    witness.update(b"bamboo-history-reasoning-v1");
    hash_history_field(
        &mut witness,
        &history_cursor(session_id, scope, index, message),
    );
    hash_history_field(&mut witness, text);
    Some(format!(
        "{index}.{}",
        URL_SAFE_NO_PAD.encode(witness.finalize())
    ))
}

#[derive(Serialize)]
struct ReasoningDetail {
    reference: String,
    reasoning: String,
}

/// Read only the selected block from the same committed history as the page.
/// No model transcript, signatures, or unrelated messages are returned.
pub async fn reasoning(
    state: web::Data<AppState>,
    path: web::Path<(String, String)>,
) -> HttpResponse {
    let (session_id, reference) = path.into_inner();
    let Some(index) = history_cursor_index(&reference).filter(|index| {
        reference.split_once('.').is_some_and(|(ordinal, digest)| {
            ordinal == index.to_string()
                && digest.len() == 43
                && URL_SAFE_NO_PAD.decode(digest).is_ok()
        })
    }) else {
        return HistoryPageError::StaleCursor.response(&session_id);
    };
    let selected = if state.local_chats.contains(&session_id).await {
        match state
            .local_chats
            .read(&session_id, |log, _, _| {
                let scope = HistoryScope {
                    created_at: log.turns.first()?.input.user.created_at,
                    conversation_revision: 0,
                };
                Some((scope, log.visible_messages().nth(index).cloned()))
            })
            .await
        {
            Ok(found) => Ok(found),
            Err(error) => return super::local_chat::storage_error(error),
        }
    } else if index == 0 {
        // A first visible message cannot be the boundary of an earlier page.
        state.storage.load_session(&session_id).await.map(|found| {
            found.map(|session| {
                (
                    HistoryScope::from(&session),
                    session.messages.into_iter().find(|m| !is_hidden_from_ui(m)),
                )
            })
        })
    } else {
        // Zero preceding messages selects only the boundary. In particular,
        // opening a block after a large tool group must not load that group.
        state
            .storage
            .load_session_history_before(&session_id, index, 0)
            .await
            .map(|found| found.map(|page| (page.window.scope, page.boundary)))
    };
    committed_history_response(
        &session_id,
        selected.map(|found| {
            found.map(|(scope, message)| {
                let message = message.ok_or(HistoryPageError::StaleCursor)?;
                if reasoning_ref(&session_id, scope, index, &message).as_deref() != Some(&reference)
                {
                    return Err(HistoryPageError::StaleCursor);
                }
                Ok(ReasoningDetail {
                    reference,
                    reasoning: saved_reasoning(&message)
                        .ok_or(HistoryPageError::StaleCursor)?
                        .to_owned(),
                })
            })
        }),
    )
}

fn render_history_page(
    session_id: &str,
    mut window: SessionHistoryWindow,
    oldest_index: usize,
    defer_reasoning: bool,
) -> HistoryPageBody<'_> {
    let has_older = oldest_index > 0;
    let next = window
        .messages
        .first()
        .filter(|_| has_older)
        .map(|message| history_cursor(session_id, window.scope, oldest_index, message));
    let mut reasoning_refs = std::collections::BTreeMap::new();
    if defer_reasoning {
        for (offset, message) in window.messages.iter_mut().enumerate() {
            let index = oldest_index + offset;
            if let Some(reference) = reasoning_ref(session_id, window.scope, index, message) {
                reasoning_refs.insert(index, reference);
            }
            message.reasoning = None;
            message.reasoning_signature = None;
            if let Some(fields) = message
                .metadata
                .as_mut()
                .and_then(serde_json::Value::as_object_mut)
            {
                fields.remove("reasoning");
                fields.remove("reasoning_signature");
            }
        }
    }
    HistoryPageBody {
        reasoning_refs: defer_reasoning.then_some(reasoning_refs),
        history: render_full_history(session_id, window, false, has_older),
        next_before_message_id: next,
        history_start_index: oldest_index,
    }
}

fn render_full_history(
    session_id: &str,
    mut window: SessionHistoryWindow,
    is_delta: bool,
    truncated: bool,
) -> HistoryBody<'_> {
    // Include the session-level gold config so the frontend can update its
    // local session summary after sync-recovery without an extra round-trip.
    let gold_config = window
        .metadata
        .get(bamboo_engine::model_config_helper::GOLD_CONFIG_METADATA_KEY)
        .and_then(|raw| serde_json::from_str::<bamboo_engine::config::GoldConfig>(raw).ok());

    // Include the runtime goal state (status, continuation count, and the
    // side-channel double-check eval history) so the frontend can show live
    // goal progress, not just the configured objective. Stored as a JSON blob
    // under `goal.state` (see `bamboo_engine::runtime::goal_state`).
    let goal_state = window
        .metadata
        .get("goal.state")
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());

    for message in &mut window.messages {
        if let Some(metadata) = message
            .metadata
            .as_mut()
            .and_then(serde_json::Value::as_object_mut)
        {
            metadata.remove(bamboo_tools::tools::exec_command::BACKGROUND_COMMAND_INVOCATION_KEY);
        }
    }

    HistoryBody {
        session_id,
        messages: window.messages,
        is_delta,
        truncated,
        total_message_count: window.total_message_count,
        compression_events: window.compression_events,
        gold_config,
        goal_state,
    }
}

// Pure cold-fetch-cap unit test — kept in its own module that does NOT import
// `actix_web::test`, so the built-in `#[test]` attribute isn't shadowed by the
// actix test-macro re-export.
#[cfg(test)]
mod cold_cap_tests {
    use super::{cap_cold_history, MAX_HISTORY_MESSAGES};

    #[test]
    fn cap_cold_history_trims_cold_fetch_to_newest() {
        // A cold fetch over the cap keeps only the newest MAX_HISTORY_MESSAGES,
        // preserving the tail and dropping the oldest overflow (#252).
        let mut over: Vec<u32> = (0..(MAX_HISTORY_MESSAGES as u32 + 5)).collect();
        let newest = *over.last().unwrap();
        assert!(cap_cold_history(&mut over, false, |_| false));
        assert_eq!(over.len(), MAX_HISTORY_MESSAGES);
        assert_eq!(*over.last().unwrap(), newest, "keeps the newest message");
        assert_eq!(over[0], 5, "drops the oldest overflow");

        // At/under the cap the cold fetch is untouched.
        let mut small: Vec<u32> = (0..10).collect();
        assert!(!cap_cold_history(&mut small, false, |_| false));
        assert_eq!(small.len(), 10);

        // A delta fetch is never trimmed, even when large.
        let mut delta: Vec<u32> = (0..(MAX_HISTORY_MESSAGES as u32 + 5)).collect();
        assert!(!cap_cold_history(&mut delta, true, |_| false));
        assert_eq!(delta.len(), MAX_HISTORY_MESSAGES + 5);
    }

    #[test]
    fn cap_cold_history_drops_leading_orphaned_tool_results_to_safe_boundary() {
        // (value, is_tool_result). The count trim drops the oldest overflow; if
        // that lands the head on a tool_result whose assistant tool_call was
        // dropped, the cap must advance past the leading orphaned result(s) to the
        // next safe turn boundary. (#422)
        let mut msgs: Vec<(u32, bool)> = (0..(MAX_HISTORY_MESSAGES as u32 + 3))
            .map(|i| (i, false))
            .collect();
        // len = MAX+3 → drops the oldest 3 (indices 0,1,2), head becomes index 3.
        // Mark indices 3 and 4 as orphaned tool_results (a parallel-call pair);
        // index 5 is a normal message — the safe boundary.
        msgs[3].1 = true;
        msgs[4].1 = true;
        let is_tool = |m: &(u32, bool)| m.1;

        assert!(cap_cold_history(&mut msgs, false, is_tool));
        assert!(
            !msgs.first().unwrap().1,
            "head must not be a leading orphaned tool_result"
        );
        assert_eq!(
            msgs.first().unwrap().0,
            5,
            "trimmed past the orphaned pair to the next safe boundary"
        );
        // 3 dropped by count + 2 orphaned results → slightly under the cap.
        assert_eq!(msgs.len(), MAX_HISTORY_MESSAGES - 2);
    }

    #[test]
    fn cap_cold_history_keeps_head_when_boundary_already_safe() {
        // If the count trim lands on a non-tool message, nothing extra is dropped.
        let mut msgs: Vec<(u32, bool)> = (0..(MAX_HISTORY_MESSAGES as u32 + 3))
            .map(|i| (i, false))
            .collect();
        let is_tool = |m: &(u32, bool)| m.1;

        assert!(cap_cold_history(&mut msgs, false, is_tool));
        assert_eq!(msgs.len(), MAX_HISTORY_MESSAGES, "no extra orphan trim");
        assert_eq!(
            msgs.first().unwrap().0,
            3,
            "only the count overflow dropped"
        );
    }
}

#[cfg(test)]
mod tests {
    use actix_web::{http::StatusCode, test, web, App};
    use serde_json::Value;
    use tempfile::tempdir;

    use crate::routes::configure_routes;
    use crate::AppState;
    use bamboo_agent_core::{Message, Session};
    use bamboo_domain::{ProviderModelRef, TokenUsage};
    use bamboo_storage::local_chat::{self, Input, Outcome, Store, Transcript, Writer};

    fn append_local_turn(
        log: &mut Transcript,
        writer: &mut Writer,
        session_id: &str,
        user: Message,
        outcome: Outcome,
    ) {
        let message_id = user.id.clone();
        let input = Input {
            user,
            receipt_digest: "fixture".into(),
            model_ref: ProviderModelRef::new("fixture", "model"),
            reasoning_effort: None,
            system_prompt: String::new(),
            enhance_prompt: String::new(),
        };
        writer
            .append(&log.accept(session_id, input).unwrap())
            .unwrap();
        writer
            .append(&log.finish(session_id, message_id, outcome).unwrap())
            .unwrap();
    }

    fn local_reply(assistant: Message) -> Outcome {
        Outcome::Completed {
            assistant: Box::new(assistant),
            usage: TokenUsage::default(),
        }
    }

    #[actix_web::test]
    async fn local_history_cursor_counts_visible_messages_across_append_and_reopen() {
        let home = tempdir().unwrap();
        let store = Store::new(home.path());
        let id = local_chat::session_id(uuid::Uuid::new_v4());
        let url = format!("/api/v1/sessions/{id}/history");
        let mut log = Transcript::default();
        let mut writer = store.open_writer(&id, log.position()).unwrap();
        let mut hidden_user = Message::user("hidden user");
        hidden_user.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
        append_local_turn(
            &mut log,
            &mut writer,
            &id,
            hidden_user,
            local_reply(Message::assistant_with_reasoning(
                "first visible reply",
                None,
                Some("journal detail".into()),
            )),
        );
        let mut hidden_reply = Message::assistant("hidden reply", None);
        hidden_reply.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
        append_local_turn(
            &mut log,
            &mut writer,
            &id,
            Message::user("second visible message"),
            local_reply(hidden_reply),
        );
        append_local_turn(
            &mut log,
            &mut writer,
            &id,
            Message::user("cancelled input"),
            Outcome::Cancelled,
        );
        let position = writer.position();
        drop(writer);
        store.flush_index().unwrap();
        let mut legacy = Session::new(&id, "model");
        legacy.created_at = log.turns[0].input.user.created_at;
        legacy.messages = log.messages().cloned().collect();
        let expected = super::render_history(
            &id,
            legacy,
            &super::HistoryQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .ok()
        .unwrap();
        let cursor = {
            let state = web::Data::new(AppState::new(home.path().to_path_buf()).await.unwrap());
            let app = test::init_service(
                App::new()
                    .app_data(state.clone())
                    .configure(configure_routes),
            )
            .await;
            let response = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&format!("{url}?limit=1"))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response
                    .headers()
                    .get("bamboo-history-persistence")
                    .unwrap(),
                "saved"
            );
            let latest: Value = test::read_body_json(response).await;
            assert_eq!(latest, expected);
            assert_eq!(latest["total_message_count"], 3);
            assert_eq!(latest["history_start_index"], 2);
            assert_eq!(seqs(&latest["messages"]), ["cancelled input"]);
            state.shutdown().await;
            latest["next_before_message_id"]
                .as_str()
                .unwrap()
                .to_owned()
        };

        let mut writer = store.open_writer(&id, position).unwrap();
        append_local_turn(
            &mut log,
            &mut writer,
            &id,
            Message::user("new question"),
            local_reply(Message::assistant("new reply", None)),
        );
        drop(writer);
        store.flush_index().unwrap();
        let state = web::Data::new(AppState::new(home.path().to_path_buf()).await.unwrap());
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let page: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("{url}?limit=2&before_message_id={cursor}"))
                .to_request(),
        )
        .await;
        assert_eq!(page["total_message_count"], 5);
        assert_eq!(page["history_start_index"], 0);
        assert_eq!(
            seqs(&page["messages"]),
            ["first visible reply", "second visible message"]
        );
        assert!(page["next_before_message_id"].is_null());
        let deferred: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("{url}?limit=2&before_message_id={cursor}"))
                .insert_header(("prefer", "bamboo-reasoning=defer"))
                .to_request(),
        )
        .await;
        assert!(deferred["messages"][0].get("reasoning").is_none());
        let reference = deferred["reasoning_refs"]["0"].as_str().unwrap();
        let detail: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("{url}/reasoning/{reference}"))
                .to_request(),
        )
        .await;
        assert_eq!(detail["reasoning"], "journal detail");
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("{url}?limit=2&before_message_id={cursor}x"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "history_cursor_stale");
        state.shutdown().await;
    }

    #[actix_web::test]
    #[ignore = "manual synthetic performance evidence for local history"]
    async fn benchmark_local_history_first_page() {
        use std::time::Instant;

        for turns in [100, 1_000, 10_000] {
            let home = tempdir().unwrap();
            let store = Store::new(home.path());
            let id = local_chat::session_id(uuid::Uuid::new_v4());
            let mut log = Transcript::default();
            let mut writer = store.open_writer(&id, log.position()).unwrap();
            for index in 0..turns {
                let answer = if index < turns - 50 {
                    "An earlier detailed answer about the current project. ".repeat(72)
                } else {
                    "A short recent answer.".into()
                };
                append_local_turn(
                    &mut log,
                    &mut writer,
                    &id,
                    Message::user(format!("Question {index}")),
                    local_reply(Message::assistant(answer, None)),
                );
            }
            drop(writer);
            drop(log);
            store.flush_index().unwrap();

            let state = web::Data::new(AppState::new(home.path().to_path_buf()).await.unwrap());
            let app = test::init_service(
                App::new()
                    .app_data(state.clone())
                    .configure(configure_routes),
            )
            .await;
            let url = format!("/api/v1/sessions/{id}/history");
            let mut samples = Vec::with_capacity(50);
            for _ in 0..=50 {
                let request = test::TestRequest::get()
                    .uri(&url)
                    .insert_header(("accept", "application/json; bamboo-history-limit=100"))
                    .to_request();
                let start = Instant::now();
                let response = test::call_service(&app, request).await;
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = test::read_body(response).await;
                samples.push(start.elapsed());
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(body["total_message_count"], turns * 2);
                assert_eq!(body["messages"].as_array().unwrap().len(), 100);
            }
            let first_read = samples.remove(0);
            samples.sort_unstable();
            println!(
                "BENCH local_history turns={turns} first_read_us={} p50_us={} p95_us={}",
                first_read.as_micros(),
                samples[24].as_micros(),
                samples[47].as_micros()
            );
            state.shutdown().await;
        }
    }

    async fn app_state_with_session(messages: Vec<Message>) -> (web::Data<AppState>, String) {
        let temp_dir = tempdir().expect("tempdir").keep();
        bamboo_config::paths::init_bamboo_dir(temp_dir.clone());
        let state = web::Data::new(AppState::new(temp_dir).await.expect("app state"));
        let mut session = Session::new("hist-delta", "model");
        for m in messages {
            session.add_message(m);
        }
        state.save_and_cache_session(&mut session).await;
        (state, "hist-delta".to_string())
    }

    fn seqs(messages: &Value) -> Vec<String> {
        messages
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["content"].as_str().unwrap().to_string())
            .collect()
    }

    #[actix_web::test]
    async fn active_history_rejects_broken_root_authority_instead_of_cached_transcript() {
        let home = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(home.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(home.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let id = "hist-root-authority";
        let mut root = Session::new(id, "model");
        root.add_message(Message::user("cached text"));
        state.save_and_cache_session(&mut root).await;
        root.set_root_orchestration_only(true).unwrap();
        state.storage.save_session(&root).await.unwrap();
        state
            .agent_runners
            .write()
            .await
            .insert(id.to_string(), bamboo_engine::AgentRunner::new());
        let proof = state
            .session_store
            .sessions_root_dir()
            .join(id)
            .join("root-tool-authority.json");
        let valid_proof = tokio::fs::read(&proof).await.unwrap();
        tokio::fs::write(&proof, b"{").await.unwrap();

        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{id}/history"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "session_authority_unavailable");

        assert!(!body.to_string().contains("cached text"));

        state.agent_runners.write().await.remove(id);
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{id}/history"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "session_authority_unavailable");

        tokio::fs::write(&proof, valid_proof).await.unwrap();
        let main = state
            .session_store
            .sessions_root_dir()
            .join(id)
            .join("session.json");
        tokio::fs::write(&main, b"{").await.unwrap();
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{id}/history"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "session_authority_unavailable");
    }

    #[actix_web::test]
    async fn deferred_history_reads_one_visible_reasoning_occurrence_and_rejects_rewrites() {
        use bamboo_domain::{FunctionCall, ToolCall};
        let home = tempdir().unwrap();
        let state = web::Data::new(AppState::new(home.path().to_path_buf()).await.unwrap());
        let id = "deferred-history";
        let mut root = Session::new(id, "model");
        let mut first =
            Message::assistant_with_reasoning("first", None, Some("first thought".into()));
        first.id = "legacy-duplicate".into();
        root.add_message(first);
        let mut hidden = Message::assistant_with_reasoning("hidden", None, Some("private".into()));
        hidden.metadata = Some(serde_json::json!({"hidden_from_ui":true}));
        root.add_message(hidden);
        let thought = "saved reasoning ".repeat(10000);
        let mut call = Message::assistant_with_reasoning(
            "",
            Some(vec![ToolCall {
                id: "call-1".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Read".into(),
                    arguments: "{}".into(),
                },
            }]),
            Some(thought.clone()),
        )
        .with_reasoning_signature(Some("signature".into()));
        call.id = "legacy-duplicate".into();
        call.metadata = Some(serde_json::json!({
            "reasoning":thought, "reasoning_signature":"legacy signature", "other":"preserved"
        }));
        root.add_message(call);
        root.add_message(Message::tool_result("call-1", "read result"));
        state.storage.save_session(&root).await.unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let request = || {
            test::TestRequest::get()
                .uri(&format!("/api/v1/history/{id}"))
                .insert_header(("accept", "application/json; bamboo-history-limit=100"))
        };
        let full: Value = test::call_and_read_body_json(&app, request().to_request()).await;
        let response = test::call_service(
            &app,
            request()
                .insert_header(("prefer", "bamboo-reasoning=defer"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        let bytes = test::read_body(response).await;
        assert!(bytes.len() < 4096);
        let page: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(full["messages"][1]["reasoning"], thought);
        assert_eq!(full["messages"][1]["reasoning_signature"], "signature");
        assert!(full.get("reasoning_refs").is_none());
        assert_eq!(page["reasoning_refs"].as_object().unwrap().len(), 2);
        assert_eq!(page["messages"].as_array().unwrap().len(), 3);
        assert_eq!(
            page["messages"][1]["metadata"],
            serde_json::json!({"other":"preserved"})
        );
        for m in page["messages"].as_array().unwrap() {
            assert!(m.get("reasoning").is_none() && m.get("reasoning_signature").is_none());
        }
        let refs = &page["reasoning_refs"];
        root.add_message(Message::user("appended"));
        state.storage.save_session(&root).await.unwrap();
        let detail = |reference: &str| {
            test::TestRequest::get()
                .uri(&format!(
                    "/api/v1/sessions/{id}/history/reasoning/{reference}"
                ))
                .to_request()
        };
        for (position, expected) in [("0", "first thought"), ("1", thought.as_str())] {
            let reference = refs[position].as_str().unwrap();
            let response = test::call_service(&app, detail(reference)).await;
            assert_eq!(response.status(), StatusCode::OK);
            let result: Value = test::read_body_json(response).await;
            assert_eq!(
                result,
                serde_json::json!({"reference":reference,"reasoning":expected})
            );
        }
        let original = refs["1"].as_str().unwrap();
        root.messages[2].reasoning = Some("replaced".into());
        state.storage.save_session(&root).await.unwrap();
        for stale in [original, "1.invalid", "malformed"] {
            let response = test::call_service(&app, detail(stale)).await;
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body: Value = test::read_body_json(response).await;
            assert_eq!(body["error"]["code"], "history_cursor_stale");
        }
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn paged_history_recovers_originals_in_order_after_append_and_restart() {
        use bamboo_domain::{FunctionCall, ImageUrlRef, MessagePart, ToolCall};

        let home = tempdir().expect("tempdir");
        let data_dir = home.path().to_path_buf();
        bamboo_config::paths::init_bamboo_dir(data_dir.clone());
        let session_id = "paged-history";
        let url = format!("/api/v1/sessions/{session_id}/history");
        let accept = ("accept", "application/json; bamboo-history-limit=100");
        let mut root = Session::new(session_id, "model");
        let mut oldest = Message::user_with_parts(
            "original archived question",
            vec![MessagePart::ImageUrl {
                image_url: ImageUrlRef {
                    url: format!("/api/v1/sessions/{session_id}/attachments/original.png"),
                    detail: None,
                },
            }],
        );
        oldest.compressed = true;
        root.add_message(oldest);
        for index in 1..2_004 {
            let mut message = Message::user(format!("message {index}"));
            message.compressed = index % 2 == 0;
            root.add_message(message);
        }
        // The latest 100 would start inside the tool batch on its System row.
        let mut call = Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "tool-pair".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "synthetic".into(),
                    arguments: "{}".into(),
                },
            }]),
        );
        call.compressed = true;
        let tool_call_message_id = call.id.clone();
        root.add_message(call);
        root.add_message(Message::system("system within tool batch"));
        let mut result = Message::tool_result("tool-pair", "original archived tool result");
        result.compressed = true;
        root.add_message(result);
        for index in 0..98 {
            root.add_message(Message::user(format!("tail {index}")));
        }
        let expected_ids = root
            .messages
            .iter()
            .map(|message| message.id.clone())
            .collect::<Vec<_>>();
        let mut internal = Message::user("internal notice");
        internal.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
        root.add_message(internal);

        let latest = {
            let state = web::Data::new(AppState::new(data_dir.clone()).await.unwrap());
            state.storage.save_session(&root).await.unwrap();
            let app = test::init_service(
                App::new()
                    .app_data(state.clone())
                    .configure(configure_routes),
            )
            .await;
            let response = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&url)
                    .insert_header(accept)
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
            let latest: Value = test::read_body_json(response).await;
            assert_eq!(latest["total_message_count"], expected_ids.len());
            assert_eq!(latest["messages"][0]["id"], tool_call_message_id);
            assert_eq!(
                latest["messages"][2]["content"],
                "original archived tool result"
            );
            assert_eq!(latest["messages"].as_array().unwrap().len(), 101);
            assert_eq!(latest["history_start_index"], 2_004);
            assert!(latest["next_before_message_id"].is_string());
            let legacy: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get().uri(&url).to_request(),
            )
            .await;
            assert_eq!(legacy["messages"].as_array().unwrap().len(), 2_000);
            assert!(legacy.get("next_before_message_id").is_none());

            root.add_message(Message::assistant("appended between pages", None));
            state.storage.save_session(&root).await.unwrap();
            state.shutdown().await;
            latest
        };

        let state = web::Data::new(AppState::new(data_dir).await.unwrap());
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let mut observed = latest["messages"].as_array().unwrap().clone();
        let mut cursor = latest["next_before_message_id"].as_str().map(str::to_owned);
        while let Some(before) = cursor {
            let page: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get()
                    .uri(&format!("{url}?limit=100&before_message_id={before}"))
                    .to_request(),
            )
            .await;
            assert_eq!(page["total_message_count"], expected_ids.len() + 1);
            let next = page["next_before_message_id"].as_str().map(str::to_owned);
            assert_ne!(next.as_deref(), Some(before.as_str()));
            observed.splice(0..0, page["messages"].as_array().unwrap().iter().cloned());
            cursor = next;
        }
        let observed_ids = observed
            .iter()
            .map(|message| message["id"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(observed_ids, expected_ids);
        assert_eq!(observed[0]["content"], "original archived question");
        assert_eq!(observed[0]["compressed"], true);
        assert_eq!(
            observed[0]["content_parts"][0]["image_url"]["url"],
            format!("/api/v1/sessions/{session_id}/attachments/original.png")
        );
        let stale = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("{url}?limit=100&before_message_id=obsolete"))
                .to_request(),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(stale).await;
        assert_eq!(body["error"]["code"], "history_cursor_stale");
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn paged_history_can_cross_legacy_missing_and_duplicate_ids() {
        let (state, id) = app_state_with_session(
            [
                "oldest",
                "duplicate left",
                "legacy",
                "duplicate right",
                "newest",
            ]
            .into_iter()
            .map(Message::user)
            .collect(),
        )
        .await;
        let canonical = state.storage.load_session(&id).await.unwrap().unwrap();
        let mut legacy = serde_json::to_value(canonical).unwrap();
        legacy["messages"][1]["id"] = Value::String("repeated".into());
        let missing = legacy["messages"][2].as_object_mut().unwrap();
        missing.remove("id");
        missing.remove("created_at");
        legacy["messages"][3]["id"] = Value::String("repeated".into());
        let main = state
            .session_store
            .sessions_root_dir()
            .join(&id)
            .join("session.json");
        tokio::fs::write(&main, serde_json::to_vec(&legacy).unwrap())
            .await
            .unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let base = format!("/api/v1/sessions/{id}/history?limit=1");
        let mut next = Some(base.clone());
        let mut observed = Vec::new();
        while let Some(url) = next {
            let page: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get().uri(&url).to_request(),
            )
            .await;
            assert_eq!(page["total_message_count"], 5);
            assert_eq!(page["history_start_index"], 4 - observed.len());
            observed.extend(seqs(&page["messages"]));
            next = page["next_before_message_id"]
                .as_str()
                .map(|cursor| format!("{base}&before_message_id={cursor}"));
        }
        assert_eq!(
            observed,
            [
                "newest",
                "duplicate right",
                "legacy",
                "duplicate left",
                "oldest"
            ]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&tokio::fs::read(main).await.unwrap()).unwrap(),
            legacy
        );
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn delta_history_returns_only_messages_after_cursor() {
        let (state, id) = app_state_with_session(vec![
            Message::user("m1"),
            Message::assistant("m2", None),
            Message::user("m3"),
        ])
        .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        // Full history.
        let full: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/history/{id}"))
                .to_request(),
        )
        .await;
        assert_eq!(full["is_delta"], false);
        assert_eq!(seqs(&full["messages"]), vec!["m1", "m2", "m3"]);
        let cursor = full["messages"][0]["id"].as_str().unwrap().to_string();

        // Delta from the first message: should be exactly the tail [m2, m3],
        // including the assistant message which has no MessageAppended event.
        let delta: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/history/{id}?since_message_id={cursor}"))
                .to_request(),
        )
        .await;
        assert_eq!(delta["is_delta"], true);
        assert_eq!(seqs(&delta["messages"]), vec!["m2", "m3"]);
    }

    #[actix_web::test]
    async fn message_projection_serializes_only_visible_text_fields() {
        let mut assistant = Message::assistant_with_reasoning(
            "VISIBLE_ASSISTANT_TEXT",
            None,
            Some("PRIVATE_REASONING".to_string()),
        );
        assistant.reasoning_signature = Some("PRIVATE_SIGNATURE".to_string());
        assistant.metadata = Some(serde_json::json!({"private": "PRIVATE_METADATA"}));
        assistant.content_parts = Some(vec![serde_json::from_value(serde_json::json!({
            "type": "image_url",
            "image_url": {"url": "PRIVATE_IMAGE_DATA"}
        }))
        .unwrap()]);
        assistant.tool_calls = Some(vec![serde_json::from_value(serde_json::json!({
            "id": "call-1",
            "type": "function",
            "function": {"name": "PRIVATE_TOOL_NAME", "arguments": "PRIVATE_TOOL_ARGUMENTS"}
        }))
        .unwrap()]);

        let (state, id) = app_state_with_session(vec![
            Message::system("PRIVATE_SYSTEM_TEXT"),
            Message::user("VISIBLE_USER_TEXT"),
            assistant,
            Message::tool_result("call-1", "PRIVATE_TOOL_RESULT"),
        ])
        .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let body: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!(
                    "/api/v1/sessions/{id}/history?projection=messages"
                ))
                .to_request(),
        )
        .await;

        assert_eq!(body["projection"], "messages");
        assert_eq!(
            seqs(&body["messages"]),
            vec!["VISIBLE_USER_TEXT", "VISIBLE_ASSISTANT_TEXT"]
        );
        for message in body["messages"].as_array().unwrap() {
            let object = message.as_object().unwrap();
            assert_eq!(
                object.len(),
                4,
                "projected DTO must remain a strict whitelist"
            );
            for key in ["id", "role", "content", "created_at"] {
                assert!(object.contains_key(key), "missing projected field {key}");
            }
        }

        let encoded = serde_json::to_string(&body).unwrap();
        for forbidden in [
            "PRIVATE_SYSTEM_TEXT",
            "PRIVATE_TOOL_RESULT",
            "PRIVATE_REASONING",
            "PRIVATE_SIGNATURE",
            "PRIVATE_METADATA",
            "PRIVATE_IMAGE_DATA",
            "PRIVATE_TOOL_NAME",
            "PRIVATE_TOOL_ARGUMENTS",
            "reasoning",
            "tool_calls",
            "content_parts",
            "metadata",
            "compression_events",
            "goal_state",
            "gold_config",
        ] {
            assert!(
                !encoded.contains(forbidden),
                "message projection leaked forbidden payload: {forbidden}"
            );
        }
    }

    #[actix_web::test]
    async fn message_projection_caps_long_responses_and_reports_truncation() {
        let messages: Vec<_> = (0..(super::MAX_HISTORY_MESSAGES + 5))
            .map(|index| Message::user(format!("message-{index}")))
            .collect();
        let (state, id) = app_state_with_session(messages).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let projected: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!(
                    "/api/v1/sessions/{id}/history?projection=messages"
                ))
                .to_request(),
        )
        .await;
        assert_eq!(projected["truncated"], true);
        assert_eq!(
            projected["total_message_count"],
            super::MAX_HISTORY_MESSAGES + 5
        );
        let projected_messages = projected["messages"].as_array().unwrap();
        assert_eq!(projected_messages.len(), super::MAX_HISTORY_MESSAGES);
        assert_eq!(projected_messages.first().unwrap()["content"], "message-5");
        assert_eq!(
            projected_messages.last().unwrap()["content"],
            format!("message-{}", super::MAX_HISTORY_MESSAGES + 4)
        );

        let full: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{id}/history"))
                .to_request(),
        )
        .await;
        assert_eq!(full["truncated"], true);
        assert_eq!(
            full["messages"].as_array().unwrap().len(),
            super::MAX_HISTORY_MESSAGES
        );
        assert_eq!(full["messages"][0]["content"], "message-5");
    }

    #[actix_web::test]
    async fn message_projection_cursor_uses_only_projected_ids() {
        let (state, id) = app_state_with_session(vec![
            Message::user("first"),
            Message::tool_result("call-1", "PRIVATE_TOOL_RESULT"),
            Message::assistant("second", None),
            Message::user("third"),
        ])
        .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let base = format!("/api/v1/sessions/{id}/history?projection=messages");
        let projected: Value =
            test::call_and_read_body_json(&app, test::TestRequest::get().uri(&base).to_request())
                .await;
        let first_id = projected["messages"][0]["id"].as_str().unwrap();
        let delta: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("{base}&since_message_id={first_id}"))
                .to_request(),
        )
        .await;
        assert_eq!(delta["is_delta"], true);
        assert_eq!(seqs(&delta["messages"]), vec!["second", "third"]);

        let full: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{id}/history"))
                .to_request(),
        )
        .await;
        let tool_id = full["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["content"] == "PRIVATE_TOOL_RESULT")
            .unwrap()["id"]
            .as_str()
            .unwrap();
        for cursor in ["unknown", tool_id] {
            let recovery: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get()
                    .uri(&format!("{base}&since_message_id={cursor}"))
                    .to_request(),
            )
            .await;
            assert_eq!(recovery["is_delta"], false);
            assert_eq!(
                seqs(&recovery["messages"]),
                vec!["first", "second", "third"]
            );
        }
    }

    #[actix_web::test]
    async fn history_response_includes_goal_state() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let mut session = Session::new("hist-goal", "model");
        session.add_message(Message::user("do it"));
        // Seed the durable goal state exactly as the engine persists it.
        session.metadata.insert(
            "goal.state".to_string(),
            serde_json::json!({
                "objective": "ship it",
                "status": "complete",
                "continuation_count": 1,
                "eval_history": [{
                    "checkpoint": "terminal",
                    "iteration": 3,
                    "decision": "achieved",
                    "confidence": "high",
                    "reasoning": "verified against current state",
                    "recorded_at": "2026-06-16T00:00:00Z"
                }],
                "created_at": "2026-06-16T00:00:00Z",
                "updated_at": "2026-06-16T00:00:00Z"
            })
            .to_string(),
        );
        state.save_and_cache_session(&mut session).await;

        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let resp: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/history/hist-goal")
                .to_request(),
        )
        .await;

        // The runtime goal state is surfaced so the frontend can show live progress.
        assert_eq!(resp["goal_state"]["status"], "complete");
        assert_eq!(resp["goal_state"]["continuation_count"], 1);
        assert_eq!(
            resp["goal_state"]["eval_history"][0]["decision"],
            "achieved"
        );
        assert_eq!(
            resp["goal_state"]["eval_history"][0]["checkpoint"],
            "terminal"
        );
    }

    #[actix_web::test]
    async fn delta_history_unknown_cursor_falls_back_to_full() {
        let (state, id) =
            app_state_with_session(vec![Message::user("a"), Message::user("b")]).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!(
                    "/api/v1/history/{id}?since_message_id=does-not-exist"
                ))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body["is_delta"], false);
        assert_eq!(seqs(&body["messages"]), vec!["a", "b"]);
    }

    #[actix_web::test]
    async fn single_chat_required_cursor_observes_only_the_requested_delta() {
        let user = Message::user("current");
        let cursor = user.id.clone();
        let (state, id) = app_state_with_session(vec![
            Message::user("unrelated history"),
            user,
            Message::assistant("the reply", None),
        ])
        .await;
        let app = test::init_service(App::new().app_data(state).configure(configure_routes)).await;
        for projection in ["", "&projection=messages"] {
            let url = format!("/api/v1/sessions/{id}/history?require_cursor=true{projection}");
            let missing: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get()
                    .uri(&format!("{url}&since_message_id=pending"))
                    .to_request(),
            )
            .await;
            assert_eq!(missing["cursor_found"], false);
            assert_eq!(missing["is_delta"], false);
            assert_eq!(missing["messages"], serde_json::json!([]));
            assert_eq!(missing["total_message_count"], 0);
            let found: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get()
                    .uri(&format!("{url}&since_message_id={cursor}"))
                    .to_request(),
            )
            .await;
            assert_eq!(found["is_delta"], true);
            assert_eq!(seqs(&found["messages"]), vec!["the reply"]);
            let invalid =
                test::call_service(&app, test::TestRequest::get().uri(&url).to_request()).await;
            assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        }
    }

    /// `GET /api/v1/history/{id}` on an unknown session must use the
    /// canonical nested error envelope, not the old flat
    /// `{"error": "<string>"}` shape. #251 (finding 2).
    #[actix_web::test]
    async fn history_not_found_uses_canonical_error_envelope() {
        let (state, _id) = app_state_with_session(vec![]).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/history/does-not-exist")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body["error"]["type"], "api_error");
        assert_eq!(body["error"]["message"], "Session not found");
        assert_eq!(body["session_id"], "does-not-exist");
    }

    /// The same nested history endpoint reachable via its canonical
    /// `/api/v1/sessions/{id}/history` path (#251 finding 4) returns
    /// identical data to the legacy flat `/api/v1/history/{id}` alias.
    #[actix_web::test]
    async fn history_is_reachable_via_canonical_nested_path() {
        let (state, id) = app_state_with_session(vec![Message::user("hi")]).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let resp: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{id}/history"))
                .to_request(),
        )
        .await;
        assert_eq!(seqs(&resp["messages"]), vec!["hi"]);
    }
}
