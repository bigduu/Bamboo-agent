use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use base64::prelude::{Engine as _, BASE64_STANDARD};
use chrono::{DateTime, Utc};
use crossterm::event::{
    DisableBracketedPaste, EnableBracketedPaste, Event, EventStream, KeyCode, KeyEvent,
    KeyEventKind,
};
use futures::StreamExt;
use ratatui::backend::CrosstermBackend;
use ratatui::style::{Modifier, Style};
use ratatui::Terminal;
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, watch};
use tui_textarea::{CursorMove, TextArea};

use crate::api::sse::{SessionSseEvent, SseStream, SESSION_SSE_CHANNEL_CAPACITY};
use crate::api::types::*;
use crate::api::{BambooClient, LoopChatRecord, RespondFailure, SessionLoopPreview};
use crate::clipboard::{self, ClipboardContents, ClipboardImage};
use crate::components::markdown::{copyable_fences, MermaidGlyphs};
use crate::components::session_rows::SessionRows;
use crate::event::{AnswerSubmissionOutcome, AppEvent};
use crate::file_reference::{pasted_files, FileReference};
use crate::history::map_history;
use crate::keymap::{
    text_character, text_widget_input_allowed, ActionAvailability, ActionContext, ActionId,
    HelpEntry, KeyResolution, Keymap, PendingSequence,
};
use crate::schedule_form::{
    parse_schedule_clock, parse_schedule_once_at, ScheduleForm, SCHEDULE_ONCE_AT_INPUT_ERROR,
};
use crate::search::ranked_indices;
use crate::subagents::{SubagentTreeState, SubagentTreeStatus, MAX_SUBAGENT_TREE_SESSIONS};
use crate::task_plan::{TaskPlanOverlayState, TaskPlanPane, TaskProgressState};
use crate::ui::workspace::{SettingsMenu, TerminalSetting, Workspace, WorkspaceAction};

mod catalog_results;
mod chat_stream;
mod child_stream;
mod permission_results;
mod question_results;
mod session_browsing;
mod session_results;
mod tool_stream;

#[cfg(test)]
mod action_keymap_integration_tests;
#[cfg(test)]
mod auto_serve_tests;
#[cfg(test)]
mod command_palette_tests;
#[cfg(test)]
mod file_change_navigation_tests;
#[cfg(test)]
mod question_tests;
#[cfg(test)]
mod run_status_tests;
#[cfg(test)]
mod subagent_tree_navigation_tests;
#[cfg(test)]
mod task_plan_integration_tests;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Tab {
    Chat,
    Sessions,
    Mcp,
    Schedules,
    Skills,
    Config,
}

impl Tab {
    pub const ALL: [Tab; 6] = [
        Tab::Chat,
        Tab::Sessions,
        Tab::Mcp,
        Tab::Schedules,
        Tab::Skills,
        Tab::Config,
    ];

    pub fn title(self) -> &'static str {
        match self {
            Tab::Chat => "Chat",
            Tab::Sessions => "Sessions",
            Tab::Mcp => "MCP",
            Tab::Schedules => "Schedules",
            Tab::Skills => "Skills",
            Tab::Config => "Config",
        }
    }

    fn next(self) -> Tab {
        let idx = Self::ALL.iter().position(|&t| t == self).unwrap_or(0);
        Self::ALL[(idx + 1) % Self::ALL.len()]
    }

    fn prev(self) -> Tab {
        let idx = Self::ALL.iter().position(|&t| t == self).unwrap_or(0);
        if idx == 0 {
            Self::ALL[Self::ALL.len() - 1]
        } else {
            Self::ALL[idx - 1]
        }
    }

    fn from_index(i: usize) -> Option<Tab> {
        Self::ALL.get(i).copied()
    }
}

// ── Chat state ──

#[derive(Debug, Clone)]
pub enum MessageRole {
    User,
    Assistant,
}

#[derive(Debug, Clone)]
pub struct ToolCallDisplay {
    /// `tool_call_id` from the SSE stream. Tool events (Complete/Error/
    /// Lifecycle) are paired by this id, not list position — with parallel
    /// tool calls, position-based pairing lands results on the wrong entry.
    pub id: String,
    pub tool_name: String,
    pub arguments: String,
    pub result: Option<String>,
    /// Incremental output received through `ToolToken` before the terminal
    /// result arrives. It belongs to this tool id and must never be mixed into
    /// assistant markdown.
    pub stream_output: String,
    pub error: Option<String>,
    pub phase: String,
}

impl ToolCallDisplay {
    pub(crate) fn display_output(&self) -> &str {
        if self.phase == "complete" {
            self.result
                .as_deref()
                .filter(|result| !result.is_empty())
                .unwrap_or(&self.stream_output)
        } else if !self.stream_output.is_empty() {
            &self.stream_output
        } else {
            self.result.as_deref().unwrap_or_default()
        }
    }

    fn file_change_payload(&self) -> Option<&str> {
        self.result
            .as_deref()
            .filter(|value| !value.is_empty())
            .or_else(|| self.error.as_deref().filter(|value| !value.is_empty()))
            .or_else(|| (!self.stream_output.is_empty()).then_some(self.stream_output.as_str()))
    }

    pub(crate) fn parse_file_change(&self) -> Option<crate::file_change::FileChangeView> {
        crate::file_change::FileChangeView::from_tool_result(
            &self.tool_name,
            self.file_change_payload()?,
        )
    }
}

#[derive(Debug, Clone)]
pub struct SubAgentDisplay {
    pub child_session_id: String,
    pub title: Option<String>,
    /// "running" | "completed" | "cancelled" | "error" | "skipped".
    pub status: String,
    pub error: Option<String>,
}

fn subagent_status_is_running(status: &str) -> bool {
    matches!(
        status.to_ascii_lowercase().as_str(),
        "running" | "running_in_background" | "queued" | "starting" | "in_progress"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ChildStartIntent {
    Exact(String),
    Any,
}

fn is_subagent_tool_name(name: &str) -> bool {
    name.chars()
        .filter(|character| !matches!(character, '_' | '-'))
        .flat_map(char::to_lowercase)
        .eq("subagent".chars())
}

fn child_start_intent(tool_name: &str, arguments: &serde_json::Value) -> Option<ChildStartIntent> {
    if !is_subagent_tool_name(tool_name) {
        return None;
    }
    let action = arguments.get("action")?.as_str()?;
    let child_id = || {
        arguments
            .get("child_session_id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(|id| ChildStartIntent::Exact(id.to_string()))
    };
    match action {
        "create"
            if arguments
                .get("auto_run")
                .and_then(serde_json::Value::as_bool)
                != Some(false) =>
        {
            Some(ChildStartIntent::Any)
        }
        "run" => child_id(),
        "send_message"
            if arguments
                .get("auto_run")
                .and_then(serde_json::Value::as_bool)
                != Some(false) =>
        {
            child_id()
        }
        "update"
            if arguments
                .get("auto_run")
                .and_then(serde_json::Value::as_bool)
                == Some(true) =>
        {
            child_id()
        }
        _ => None,
    }
}

fn historical_child_start_intent(tool: &ToolCallDisplay) -> Option<ChildStartIntent> {
    let arguments = serde_json::from_str(&tool.arguments).ok()?;
    let intent = child_start_intent(&tool.tool_name, &arguments)?;
    if intent != ChildStartIntent::Any {
        return Some(intent);
    }
    tool.result
        .as_deref()
        .and_then(|result| serde_json::from_str::<serde_json::Value>(result).ok())
        .and_then(|result| {
            result
                .get("child_session_id")
                .and_then(serde_json::Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .map(|id| ChildStartIntent::Exact(id.to_string()))
        })
        .or(Some(ChildStartIntent::Any))
}

#[derive(Debug, Clone)]
pub struct ChatMessage {
    /// Stable history message id, or a deterministic in-memory id for a live
    /// turn. Block ids are derived from this plus tool/child ids.
    pub id: String,
    pub role: MessageRole,
    pub content: String,
    pub image_count: usize,
    pub tool_calls: Vec<ToolCallDisplay>,
    pub reasoning: Option<String>,
    pub sub_agents: Vec<SubAgentDisplay>,
    pub terminal_status: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationBlockUiState {
    pub expanded: bool,
    /// First visible detail line for bounded tool/reasoning inspectors.
    pub scroll: usize,
    /// File-change rows wrap by default. Toggling this clips long rows for a
    /// dense overview without changing the authoritative copied diff.
    pub diff_wrap: bool,
}

impl Default for ConversationBlockUiState {
    fn default() -> Self {
        Self {
            expanded: false,
            scroll: 0,
            diff_wrap: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationBlockLineRange {
    pub id: String,
    pub start: u16,
    pub end: u16,
}

/// Structured rendering shape shared by resumed history and live streaming.
/// The payloads borrow the authoritative transcript state; the owned `id` is
/// the stable key used for focus/expansion/inspector scroll state.
#[derive(Debug)]
pub struct ConversationBlock<'a> {
    pub id: String,
    pub kind: ConversationBlockKind<'a>,
}

#[derive(Debug)]
pub enum ConversationBlockKind<'a> {
    UserMessage {
        content: &'a str,
        image_count: usize,
    },
    AssistantMarkdown {
        content: &'a str,
        streaming: bool,
    },
    Reasoning {
        content: &'a str,
        streaming: bool,
    },
    ToolCall {
        tool: &'a ToolCallDisplay,
        streaming: bool,
    },
    SubAgent {
        child: &'a SubAgentDisplay,
    },
    Question {
        question: &'a str,
        source: Option<&'a str>,
        submitting: bool,
        dismissed: bool,
    },
    TerminalStatus(&'a str),
}

impl ConversationBlock<'_> {
    fn expandable(&self) -> bool {
        matches!(
            self.kind,
            ConversationBlockKind::Reasoning { .. }
                | ConversationBlockKind::ToolCall { .. }
                | ConversationBlockKind::SubAgent { .. }
        )
    }

    fn copy_text(&self) -> String {
        match &self.kind {
            ConversationBlockKind::UserMessage { content, .. }
            | ConversationBlockKind::TerminalStatus(content) => (*content).to_string(),
            ConversationBlockKind::AssistantMarkdown { content, .. }
            | ConversationBlockKind::Reasoning { content, .. } => (*content).to_string(),
            ConversationBlockKind::ToolCall { tool, .. } => {
                if let Some(change) = tool.parse_file_change() {
                    return change.unified().to_string();
                }
                let output = tool.display_output();
                format!(
                    "{}\nargs: {}\n{}{}",
                    tool.tool_name,
                    tool.arguments,
                    output,
                    tool.error
                        .as_ref()
                        .map(|error| format!("\nError: {error}"))
                        .unwrap_or_default()
                )
            }
            ConversationBlockKind::SubAgent { child, .. } => format!(
                "{}\nstatus: {}\nid: {}{}",
                child.title.as_deref().unwrap_or("sub-agent"),
                child.status,
                child.child_session_id,
                child
                    .error
                    .as_ref()
                    .map(|error| format!("\nerror: {error}"))
                    .unwrap_or_default()
            ),
            ConversationBlockKind::Question { question, .. } => (*question).to_string(),
        }
    }

    fn detail_line_count(&self, width: u16, diff_wrap: bool) -> usize {
        match &self.kind {
            ConversationBlockKind::Reasoning { content, .. } => {
                inspector_lines(content, width.saturating_sub(1) as usize).len()
            }
            ConversationBlockKind::ToolCall { tool, .. } => tool.parse_file_change().map_or_else(
                || inspector_lines(tool.display_output(), width.saturating_sub(3) as usize).len(),
                |change| {
                    change
                        .rendered_rows(width.saturating_sub(3) as usize, diff_wrap)
                        .len()
                },
            ),
            _ => 0,
        }
    }
}

pub(crate) const CONVERSATION_DETAIL_VIEWPORT: usize = 10;

fn chat_placeholder_for(keymap: &Keymap) -> String {
    format!(
        "Type a message... ({} send · {} newline)",
        keymap.hint(ActionContext::Chat, ActionId::SendMessage),
        keymap.hint(ActionContext::Chat, ActionId::InsertNewline),
    )
}

fn tool_block_id(turn_id: &str, tool_call_id: &str) -> String {
    format!("{turn_id}:tool:{tool_call_id}")
}

fn subagent_block_id(turn_id: &str, child_session_id: &str) -> String {
    format!("{turn_id}:subagent:{child_session_id}")
}

/// Split inspector payloads into terminal-width visual lines without changing
/// their authoritative stored value (copy still uses the original text).
/// Ratatui can wrap a single logical line into hundreds of rows, so counting
/// only `str::lines()` would make the supposedly bounded inspector flood the
/// transcript and leave j/k unable to reach the hidden portions.
pub(crate) fn inspector_lines(value: &str, width: usize) -> Vec<String> {
    crate::text::hard_wrap(value, width)
}

#[derive(Debug)]
struct InspectorCacheEntry {
    source_ptr: usize,
    source_len: usize,
    width: usize,
    lines: Vec<String>,
}

#[derive(Debug)]
struct FileChangeCacheEntry {
    source_ptr: usize,
    source_len: usize,
    tool_name: String,
    view: Option<Arc<crate::file_change::FileChangeView>>,
}

#[derive(Clone, Debug)]
pub(crate) enum ComposerAttachment {
    File(FileReference),
    Image(Arc<ClipboardImage>),
}

impl PartialEq for ComposerAttachment {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::File(left), Self::File(right)) => left == right,
            // A fresh paste is a distinct draft attachment, even when its
            // pixels match an image currently being submitted.
            (Self::Image(left), Self::Image(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl Eq for ComposerAttachment {}

impl ComposerAttachment {
    fn image(&self) -> Option<&Arc<ClipboardImage>> {
        match self {
            Self::Image(image) => Some(image),
            Self::File(_) => None,
        }
    }
}

pub struct ChatState {
    /// Stable UI identity for this conversation view. A newly-authored chat
    /// does not have a server session id until the first `/chat` request
    /// returns, so async results use this identity until `session_id` exists.
    context_id: u64,
    /// Whether this view has installed authoritative history (or originated a
    /// local first turn). A startup `--session-id` sets only the id and must
    /// still perform its initial fetch instead of taking the cache fast path.
    history_loaded: bool,
    pub session_id: Option<String>,
    pub(crate) parent_session_id: Option<String>,
    /// Project inherited from the opened/selected session and propagated when
    /// Ctrl+N creates a new root session.
    pub project_id: Option<String>,
    pub messages: Vec<ChatMessage>,
    pub textarea: TextArea<'static>,
    pub(crate) composer_attachments: Vec<ComposerAttachment>,
    reading_clipboard: bool,
    pending_chat_composer: Option<(String, ComposerSnapshot)>,
    pub(crate) attachment_remove_buttons:
        RefCell<Vec<(ratatui::layout::Rect, Arc<ClipboardImage>)>>,
    pressed_attachment_remove: Option<Arc<ClipboardImage>>,
    pending_loop_composer: Option<ComposerSnapshot>,
    loop_watch: Option<LoopWatch>,
    loop_discovery_token: Option<String>,
    pub scroll_offset: u16,
    /// Largest meaningful `scroll_offset` for the transcript as last rendered
    /// (`total_lines - visible_height`), refreshed every frame by
    /// `ui::chat::render`. `App` only has `&App` at render time, so this is a
    /// `Cell` — it lets the render function record the bound through a shared
    /// reference instead of needing `&mut App` there. Key/mouse handlers clamp
    /// against `.get()` so scrolling past the bottom can't require an equal
    /// number of up-presses to "catch up" before the view visibly moves.
    pub max_scroll: Cell<u16>,
    pub auto_scroll: bool,
    /// Number of conversation updates received while auto-scroll is detached.
    /// It is independent from notification-log alerts.
    pub unseen_updates: usize,
    /// Events received while this session was not the foreground view. Cleared
    /// only when the operator switches back to this session.
    pub background_unread: usize,
    /// Lightweight status learned from summary polling after this context's
    /// full SSE subscription was evicted. Live events and authoritative
    /// resume clear the hint again.
    observed_activity: Option<SessionActivityStatus>,
    /// Newest locally-issued summary request incorporated into this context.
    /// This orders dynamic runner state that can change without advancing the
    /// persisted session timestamp (notably `running_child_count`).
    latest_summary_observation_epoch: u64,
    pub streaming: bool,
    pub current_response: String,
    pub current_tool_calls: Vec<ToolCallDisplay>,
    pub current_reasoning: String,
    pub current_turn_id: Option<String>,
    // Clear on a live ExecutionStarted. Otherwise the SSE subscriber may have missed a prefix.
    late_chat_input: Option<(String, Option<String>)>,
    queued_chat_input: Option<String>,
    awaiting_chat: bool,
    pub current_terminal_status: Option<String>,
    pub model: String,
    /// Stored per-session override. `None` deliberately means provider
    /// default rather than a client-assumed concrete effort.
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Requested/effective permission posture of the open session. These are
    /// persisted in the header even when no approval modal is visible.
    pub permission_mode: SessionPermissionMode,
    pub bypass_permissions: bool,
    /// Provider paired with `model` when the selection has an authoritative
    /// catalog/session identity. Kept across Ctrl+N so a new session does not
    /// silently fall back to another provider for a same-named model.
    pub provider: Option<String>,
    pub token_usage: Option<TokenUsage>,
    pub plan_mode: bool,
    /// Authoritative task snapshot plus monotonic live-event reducer state.
    pub(crate) task_progress: TaskProgressState,
    /// Typed, durable execution state for this exact session context. It moves
    /// with the rest of `ChatState`, so background events can never overwrite
    /// whichever session happens to be visible.
    pub(crate) run_status: RunStatusState,
    /// Expansion default captured by detail blocks when they first appear.
    /// Existing blocks keep their independent state when this changes.
    pub expand_tools: bool,
    /// Sub-agents spawned by the current run (child lifecycle).
    pub sub_agents: Vec<SubAgentDisplay>,
    /// Per-block state means expanding or scrolling one detail never alters
    /// any sibling. `expand_tools` is only the default captured at insertion.
    pub block_ui: HashMap<String, ConversationBlockUiState>,
    pub focused_block: Option<String>,
    pub block_line_ranges: RefCell<Vec<ConversationBlockLineRange>>,
    pub content_height: Cell<u16>,
    pub content_width: Cell<u16>,
    pub(crate) transcript_area: Cell<ratatui::layout::Rect>,
    pressed_block: Option<String>,
    /// Tool/reasoning payloads can be hundreds of KiB. Cache their wrapped
    /// rows so the fixed redraw tick only clones the bounded visible window
    /// instead of re-walking every byte on every frame.
    inspector_cache: RefCell<HashMap<String, InspectorCacheEntry>>,
    /// Parsing the bounded JSON/unified payload is still too expensive for
    /// every redraw tick. Cache by stable block id and immutable result buffer.
    file_change_cache: RefCell<HashMap<String, FileChangeCacheEntry>>,
    #[cfg(test)]
    inspector_cache_builds: Cell<usize>,
    /// IDs installed from a running session's history (or from an intermediate
    /// live round flushed while execution continues). Replayed lifecycle
    /// events update those authoritative rows instead of creating duplicate
    /// `unknown` live blocks.
    replay_tool_ids: HashSet<String>,
    /// Names established by ToolStart in the currently observed model round.
    /// A browser_eval Lifecycle may also narrow a name to private display.
    /// An unfinished card or run-status entry can outlive its round when a
    /// terminal event is missed, so neither authorizes a later reused ID.
    live_tool_names: HashMap<String, String>,
    /// ToolToken can precede ToolStart. Keep those bytes out of every display
    /// surface until a named tool establishes whether they are safe to show.
    unclassified_tool_tokens: HashMap<String, String>,
    /// RunnerProgress is emitted at the start of each model round, including
    /// rounds that produce no text token before their tool call.
    last_runner_round_count: Option<u32>,
    replay_child_ids: HashSet<String>,
    /// SubAgent tool calls that can legitimately begin a new lifecycle for an
    /// existing child id. The tool-call key makes the authorization single-use
    /// and lets terminal tool events revoke it when enqueue never happened.
    child_start_intents: HashMap<String, ChildStartIntent>,
    /// Child ids whose latest-user-turn history authoritatively describes a
    /// queued/running generation. The server's replay cache exposes only the
    /// newest lifecycle state per stable child id.
    replay_expected_child_ids: HashSet<String>,
    /// Child sessions observed as started in the current turn/stream
    /// generation. Historical rows are presentation state only and must never
    /// keep a later parent turn artificially open.
    active_child_ids: HashSet<String>,
    /// Child identities attributed to the latest user turn. Unlike
    /// `active_child_ids`, ownership survives terminal lifecycle frames: a
    /// reconnect boundary can transiently repeat an older buffered transition,
    /// and the following Start must still be recognized as this turn's child.
    /// The set is cleared only when the parent generation is superseded.
    current_turn_child_ids: HashSet<String>,
    /// A parent `ExecutionStarted` (or authoritative running-session resume)
    /// has established that unmatched child starts belong to this generation.
    /// It stays false before a fresh parent execution has actually started.
    current_execution_started: bool,
    /// Turn whose stop request has already been dispatched. A late chat POST
    /// response for this same optimistic turn must not attach SSE and start an
    /// execution after the operator has asked to cancel it.
    stop_requested_turn_id: Option<String>,
    /// The parent emitted its terminal event while background children were
    /// still running. The transport remains attached until the final child
    /// lifecycle event arrives.
    parent_terminal_pending: bool,
    next_ui_id: u64,
}

impl ChatState {
    pub(crate) fn has_composer_draft(&self) -> bool {
        !self.composer_attachments.is_empty()
            || self
                .textarea
                .lines()
                .iter()
                .any(|line| !line.trim().is_empty())
    }

    pub fn new() -> Self {
        let mut textarea = TextArea::default();
        textarea.set_placeholder_text(chat_placeholder_for(&Keymap::default()));
        apply_textarea_palette(&mut textarea, crate::theme::ThemePalette::TrueColor);
        Self {
            context_id: 0,
            history_loaded: false,
            session_id: None,
            parent_session_id: None,
            project_id: None,
            messages: Vec::new(),
            textarea,
            composer_attachments: Vec::new(),
            reading_clipboard: false,
            pending_chat_composer: None,
            attachment_remove_buttons: RefCell::new(Vec::new()),
            pressed_attachment_remove: None,
            pending_loop_composer: None,
            loop_watch: None,
            loop_discovery_token: None,
            scroll_offset: 0,
            max_scroll: Cell::new(0),
            auto_scroll: true,
            unseen_updates: 0,
            background_unread: 0,
            observed_activity: None,
            latest_summary_observation_epoch: 0,
            streaming: false,
            current_response: String::new(),
            current_tool_calls: Vec::new(),
            current_reasoning: String::new(),
            current_turn_id: None,
            late_chat_input: None,
            queued_chat_input: None,
            awaiting_chat: false,
            current_terminal_status: None,
            model: String::new(),
            reasoning_effort: None,
            permission_mode: SessionPermissionMode::Default,
            bypass_permissions: false,
            provider: None,
            token_usage: None,
            plan_mode: false,
            task_progress: TaskProgressState::default(),
            run_status: RunStatusState::default(),
            expand_tools: false,
            sub_agents: Vec::new(),
            block_ui: HashMap::new(),
            focused_block: None,
            block_line_ranges: RefCell::new(Vec::new()),
            content_height: Cell::new(0),
            content_width: Cell::new(0),
            transcript_area: Cell::new(ratatui::layout::Rect::default()),
            pressed_block: None,
            inspector_cache: RefCell::new(HashMap::new()),
            file_change_cache: RefCell::new(HashMap::new()),
            #[cfg(test)]
            inspector_cache_builds: Cell::new(0),
            replay_tool_ids: HashSet::new(),
            live_tool_names: HashMap::new(),
            unclassified_tool_tokens: HashMap::new(),
            last_runner_round_count: None,
            replay_child_ids: HashSet::new(),
            child_start_intents: HashMap::new(),
            replay_expected_child_ids: HashSet::new(),
            active_child_ids: HashSet::new(),
            current_turn_child_ids: HashSet::new(),
            current_execution_started: false,
            stop_requested_turn_id: None,
            parent_terminal_pending: false,
            next_ui_id: 0,
        }
    }

    fn with_context_id(context_id: u64) -> Self {
        let mut chat = Self::new();
        chat.context_id = context_id;
        chat
    }

    fn allocate_ui_id(&mut self, kind: &str) -> String {
        self.next_ui_id = self.next_ui_id.wrapping_add(1);
        format!("live:{kind}:{}", self.next_ui_id)
    }

    fn ensure_current_turn_id(&mut self) -> String {
        if let Some(id) = &self.current_turn_id {
            return id.clone();
        }
        let id = self.allocate_ui_id("assistant");
        self.current_turn_id = Some(id.clone());
        id
    }

    fn register_block(&mut self, id: String) {
        self.block_ui.entry(id).or_insert(ConversationBlockUiState {
            expanded: self.expand_tools,
            scroll: 0,
            diff_wrap: true,
        });
    }

    fn note_update(&mut self) {
        if !self.auto_scroll {
            self.unseen_updates = self.unseen_updates.saturating_add(1);
        }
    }

    pub(crate) fn inspector_slice(
        &self,
        key: &str,
        value: &str,
        width: usize,
        start: usize,
        limit: usize,
    ) -> (usize, Vec<String>) {
        let width = width.max(1);
        let source_ptr = value.as_ptr() as usize;
        let source_len = value.len();
        let mut cache = self.inspector_cache.borrow_mut();
        let rebuild = cache.get(key).is_none_or(|entry| {
            entry.source_ptr != source_ptr || entry.source_len != source_len || entry.width != width
        });
        if rebuild {
            cache.insert(
                key.to_string(),
                InspectorCacheEntry {
                    source_ptr,
                    source_len,
                    width,
                    lines: inspector_lines(value, width),
                },
            );
            #[cfg(test)]
            self.inspector_cache_builds
                .set(self.inspector_cache_builds.get().saturating_add(1));
        }
        let entry = cache
            .get(key)
            .expect("inspector cache entry was just populated");
        let total = entry.lines.len();
        let lines = entry
            .lines
            .iter()
            .skip(start.min(total))
            .take(limit)
            .cloned()
            .collect();
        (total, lines)
    }

    pub(crate) fn file_change_view(
        &self,
        key: &str,
        tool: &ToolCallDisplay,
    ) -> Option<Arc<crate::file_change::FileChangeView>> {
        let payload = tool.file_change_payload()?;
        let source_ptr = payload.as_ptr() as usize;
        let source_len = payload.len();
        let mut cache = self.file_change_cache.borrow_mut();
        let rebuild = cache.get(key).is_none_or(|entry| {
            entry.source_ptr != source_ptr
                || entry.source_len != source_len
                || entry.tool_name != tool.tool_name
        });
        if rebuild {
            cache.insert(
                key.to_string(),
                FileChangeCacheEntry {
                    source_ptr,
                    source_len,
                    tool_name: tool.tool_name.clone(),
                    view: tool.parse_file_change().map(Arc::new),
                },
            );
        }
        cache.get(key).and_then(|entry| entry.view.clone())
    }

    fn prepare_replay_reconciliation(&mut self) {
        self.live_tool_names.clear();
        self.unclassified_tool_tokens.clear();
        self.last_runner_round_count = None;
        // Only the transcript suffix owned by the latest user turn can still
        // receive lifecycle replay. Older unresolved-looking rows are display
        // history and provider IDs may be reused by the active turn.
        let active_turn_start = self
            .messages
            .iter()
            .rposition(|message| matches!(&message.role, MessageRole::User))
            .map_or(0, |index| index.saturating_add(1));
        self.replay_tool_ids = self
            .messages
            .iter()
            .skip(active_turn_start)
            .flat_map(|message| {
                message
                    .tool_calls
                    .iter()
                    .filter(|tool| !matches!(tool.phase.as_str(), "complete" | "error"))
                    .map(|tool| tool.id.clone())
            })
            .collect();
        self.replay_child_ids = self
            .messages
            .iter()
            .flat_map(|message| {
                message
                    .sub_agents
                    .iter()
                    .map(|child| child.child_session_id.clone())
            })
            .collect();
        let historical_start_calls = self
            .messages
            .iter()
            .skip(active_turn_start)
            .flat_map(|message| message.tool_calls.iter())
            .filter(|tool| tool.phase != "error")
            .filter_map(|tool| {
                historical_child_start_intent(tool).map(|intent| {
                    (
                        tool.id.clone(),
                        intent,
                        !matches!(tool.phase.as_str(), "complete" | "error"),
                    )
                })
            })
            .collect::<Vec<_>>();
        // Only an unfinished call can still own an unseen Start. Completed
        // calls are considered below solely as evidence that their latest
        // child generation is queued/running; they never mint a one-shot Start
        // authorization by themselves.
        self.child_start_intents = historical_start_calls
            .iter()
            .filter(|(_, _, unfinished)| *unfinished)
            .map(|(tool_call_id, intent, _)| (tool_call_id.clone(), intent.clone()))
            .collect();
        self.replay_expected_child_ids = historical_start_calls
            .iter()
            .filter_map(|(_, intent, unfinished)| match intent {
                ChildStartIntent::Exact(child_id)
                    if *unfinished
                        || self.messages.iter().any(|message| {
                            message.sub_agents.iter().any(|child| {
                                child.child_session_id == *child_id
                                    && subagent_status_is_running(&child.status)
                            })
                        }) =>
                {
                    Some(child_id.clone())
                }
                ChildStartIntent::Exact(_) | ChildStartIntent::Any => None,
            })
            .collect();
        self.current_turn_child_ids = historical_start_calls
            .iter()
            .filter_map(|(_, intent, _)| match intent {
                ChildStartIntent::Exact(child_id) => Some(child_id.clone()),
                ChildStartIntent::Any => None,
            })
            .collect();
        self.current_turn_child_ids
            .extend(
                self.messages
                    .iter()
                    .skip(active_turn_start)
                    .flat_map(|message| {
                        message
                            .sub_agents
                            .iter()
                            .map(|child| child.child_session_id.clone())
                    }),
            );
        self.active_child_ids = self
            .messages
            .iter()
            .skip(active_turn_start)
            .flat_map(|message| {
                message
                    .sub_agents
                    .iter()
                    .filter(|child| subagent_status_is_running(&child.status))
                    .map(|child| child.child_session_id.clone())
            })
            .collect();
        self.active_child_ids.extend(
            self.replay_expected_child_ids
                .iter()
                .filter(|child_id| {
                    self.messages.iter().any(|message| {
                        message.sub_agents.iter().any(|child| {
                            child.child_session_id == child_id.as_str()
                                && subagent_status_is_running(&child.status)
                        })
                    })
                })
                .cloned(),
        );
        self.current_turn_child_ids
            .extend(self.active_child_ids.iter().cloned());
        self.current_execution_started = true;
    }

    fn take_child_start_intent(&mut self, child_session_id: &str, allow_any: bool) -> bool {
        let exact =
            self.child_start_intents
                .iter()
                .find_map(|(tool_call_id, intent)| match intent {
                    ChildStartIntent::Exact(child_id) if child_id == child_session_id => {
                        Some(tool_call_id.clone())
                    }
                    _ => None,
                });
        let matching_tool_call = exact.or_else(|| {
            if allow_any {
                self.child_start_intents
                    .iter()
                    .find_map(|(tool_call_id, intent)| {
                        (intent == &ChildStartIntent::Any).then(|| tool_call_id.clone())
                    })
            } else {
                None
            }
        });
        matching_tool_call
            .and_then(|tool_call_id| self.child_start_intents.remove(&tool_call_id))
            .is_some()
    }

    fn clear_replay_reconciliation(&mut self) {
        self.replay_tool_ids.clear();
        self.live_tool_names.clear();
        self.unclassified_tool_tokens.clear();
        self.last_runner_round_count = None;
        self.replay_child_ids.clear();
        self.child_start_intents.clear();
        self.replay_expected_child_ids.clear();
        self.active_child_ids.clear();
        self.current_turn_child_ids.clear();
        self.current_execution_started = false;
        self.stop_requested_turn_id = None;
        self.parent_terminal_pending = false;
    }

    fn reset_conversation_ui(&mut self) {
        self.block_ui.clear();
        self.focused_block = None;
        self.block_line_ranges.borrow_mut().clear();
        self.content_height.set(0);
        self.content_width.set(0);
        self.inspector_cache.borrow_mut().clear();
        self.file_change_cache.borrow_mut().clear();
        self.clear_replay_reconciliation();
        self.unseen_updates = 0;
        self.current_turn_id = None;
        self.current_terminal_status = None;
    }
}

/// Remove `tui-textarea`'s fixed DarkGray/LightBlue defaults and express all
/// editor state through Bamboo's selected palette.  Reversed/underlined
/// modifiers remain meaningful in no-colour mode without assuming a terminal
/// background, while the placeholder follows the semantic inactive role.
fn apply_textarea_palette(textarea: &mut TextArea<'_>, palette: crate::theme::ThemePalette) {
    textarea.set_style(Style::default());
    textarea.set_placeholder_style(
        Style::default().fg(palette.color(crate::theme::ColorRole::Inactive)),
    );
    textarea.set_cursor_line_style(Style::default().add_modifier(Modifier::UNDERLINED));
    textarea.set_cursor_style(Style::default().add_modifier(Modifier::REVERSED));
    textarea.set_selection_style(Style::default().add_modifier(Modifier::REVERSED));
}

/// Result of a session resume (history + summary + pending question fetched
/// off the event loop), posted back as `AppEvent::SessionOpened`. Kept
/// separate from `ChatState` since it's a one-shot transfer object, not
/// long-lived UI state.
pub struct OpenedSession {
    pub messages: Vec<ChatMessage>,
    pub parent_session_id: Option<String>,
    pub model: String,
    pub provider: Option<String>,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub project_id: Option<String>,
    pub permission_mode: SessionPermissionMode,
    pub bypass_permissions: bool,
    pub is_running: bool,
    pub running_child_count: u32,
    pub last_run_status: Option<String>,
    pub pending: Option<PendingQuestion>,
    /// The server dropped older messages to stay under its cold-fetch cap.
    pub truncated: bool,
    /// Pre-cap message count, for the "showing last N of M" notice.
    pub total_message_count: usize,
}

struct LoopWatch {
    id: String,
    token: String,
    pending: bool,
    displayed_run: Option<String>,
    attached_run: Option<String>,
    draining: bool,
    question_recovery: LoopQuestionRecovery,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum LoopQuestionRecovery {
    #[default]
    None,
    Requested,
    Retry,
}

pub(crate) enum LoopObservation {
    Inactive,
    Waiting,
    Active {
        run_id: String,
        has_pending_question: bool,
        draining: bool,
    },
    History {
        run_id: String,
        history: HistoryResponse,
        last_run_status: Option<String>,
        draining: bool,
    },
}

fn same_history_snapshot(before: &SessionSummary, after: &SessionSummary) -> bool {
    before.id == after.id
        && before.parent_session_id == after.parent_session_id
        && before.is_running == after.is_running
        && before.has_pending_question == after.has_pending_question
        && before.running_child_count == after.running_child_count
        && before.last_run_status == after.last_run_status
        && before.message_count == after.message_count
        && before.updated_at == after.updated_at
}

async fn observe_loop(
    client: &BambooClient,
    session_id: &str,
    loop_id: &str,
    displayed_run: Option<&str>,
    attached_run: Option<&str>,
    draining: bool,
) -> Result<LoopObservation> {
    let Some(record) = client
        .session_loop_status(session_id)
        .await?
        .filter(|record| record.id.as_deref() == Some(loop_id))
    else {
        return Ok(LoopObservation::Inactive);
    };
    let draining = draining || record.state != "scheduled";
    let Some(run_id) = record.last_run_id.filter(|id| {
        let id = Some(id.as_str());
        id != displayed_run && (!draining || id == attached_run)
    }) else {
        return Ok(if draining {
            LoopObservation::Inactive
        } else {
            LoopObservation::Waiting
        });
    };
    let before = client.get_session(session_id).await?;
    anyhow::ensure!(before.id == session_id, "Invalid loop Session summary");
    if before.is_running || before.has_pending_question {
        return Ok(match record.last_run_status.as_deref() {
            Some("running" | "unconfirmed" | "suspended") => LoopObservation::Active {
                run_id,
                has_pending_question: before.has_pending_question,
                draining,
            },
            _ => LoopObservation::Waiting,
        });
    }
    // Between reservation and launch the loop has a new run ID while the
    // Session is still idle. Wait for either activity or a confirmed outcome.
    if !matches!(
        record.last_run_status.as_deref(),
        Some("completed" | "failed" | "cancelled" | "dispatch_failed")
    ) {
        return Ok(LoopObservation::Waiting);
    }
    let history = client.get_history(session_id).await?;
    anyhow::ensure!(
        history.session_id == session_id,
        "Invalid loop Session history"
    );
    let after = client.get_session(session_id).await?;
    if !same_history_snapshot(&before, &after) {
        return Ok(LoopObservation::Waiting);
    }
    Ok(LoopObservation::History {
        run_id,
        history,
        last_run_status: after.last_run_status,
        draining,
    })
}

// ── Per-tab states ──

pub(crate) enum SessionListLoopStatus {
    Loading,
    Available(Option<SessionLoopPreview>),
    Unavailable,
}

struct SessionLoopLookup {
    session_id: String,
    status: SessionListLoopStatus,
}

pub struct SessionsState {
    pub sessions: Vec<SessionSummary>,
    pub selected: usize,
    pub loading: bool,
    pub error: Option<String>,
    /// Total sessions across all pages, as reported by the server envelope
    /// (#421). Used to render `page X/Y · total N`.
    pub total: usize,
    /// Offset of the currently-loaded page. Advanced/retreated by `]`/`[`.
    pub offset: usize,
    /// The page size the server actually applied (its clamped default, or the
    /// client-requested value echoed back) — used both to render the page
    /// number and to step `offset` by a full page on `[`. `0` until the first
    /// page loads, at which point `list_sessions` is asked for the server's
    /// own default instead of an arbitrary client guess.
    pub page_limit: usize,
    /// Offset to request for the next page, or `None` on the last page —
    /// gates whether `]` does anything.
    pub next_offset: Option<usize>,
    /// Newest list request issued for this tab. A slower prior page must not
    /// replace newer rows after a rapid refresh.
    summary_observation_epoch: u64,
    loop_status_generation: u64,
    loop_lookup: Option<SessionLoopLookup>,
}

impl SessionsState {
    pub fn new() -> Self {
        Self {
            sessions: Vec::new(),
            selected: 0,
            loading: false,
            error: None,
            total: 0,
            offset: 0,
            page_limit: 0,
            next_offset: None,
            summary_observation_epoch: 0,
            loop_status_generation: 0,
            loop_lookup: None,
        }
    }

    fn selected_id(&self) -> Option<&str> {
        self.sessions.get(self.selected).map(|row| row.id.as_str())
    }

    fn select(&mut self, index: usize) {
        if self.selected != index {
            self.selected = index;
            self.loop_lookup = None;
        }
    }
}

pub struct McpState {
    pub servers: Vec<McpServer>,
    pub selected: usize,
    pub tools: Vec<ToolInfo>,
    pub loading: bool,
    pub error: Option<String>,
}

impl McpState {
    pub fn new() -> Self {
        Self {
            servers: Vec::new(),
            selected: 0,
            tools: Vec::new(),
            loading: false,
            error: None,
        }
    }
}

pub struct SchedulesState {
    pub schedules: Vec<Schedule>,
    pub selected: usize,
    pub loading: bool,
    pub error: Option<String>,
    catalog_generation: u64,
    toggle: ScheduleUpdate<bool>,
    toggle_error: Option<(String, String)>,
}

// Each editor owns its own sequence. A late reply for the same row (or
// a reply for a different row at the same generation) must not consume it.
struct ScheduleUpdate<T> {
    generation: u64,
    pending: Option<(String, T)>,
}

impl<T> ScheduleUpdate<T> {
    fn new() -> Self {
        Self {
            generation: 0,
            pending: None,
        }
    }

    fn start(&mut self, id: &str, expected: T) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        self.pending = Some((id.to_owned(), expected));
        self.generation
    }

    fn pending_for(&self, id: &str) -> bool {
        self.pending.as_ref().is_some_and(|(row, _)| row == id)
    }

    fn finish(&mut self, generation: u64, id: &str) -> Option<T> {
        if generation != self.generation {
            return None;
        }
        self.pending
            .take_if(|(row, _)| row == id)
            .map(|(_, value)| value)
    }
}

pub(crate) struct ScheduleRename {
    schedule_id: String,
    pub(crate) draft: String,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Copy)]
pub(crate) enum ScheduleCadenceKind {
    Interval,
    Clock(ScheduleClockKind),
    OnceAt,
    CronExpression,
}

#[derive(Clone)]
enum ScheduleCadenceValue {
    Interval(u64),
    Clock(ScheduleClockKind, ScheduleClockTime),
    OnceAt(DateTime<Utc>),
    CronExpression(String),
}

const INTERVAL_INPUT_ERROR: &str = "Enter a positive whole number of seconds";
const INTERVAL_TOO_LARGE: &str = "Interval is too large";
const SCHEDULE_CLOCK_INPUT_ERROR: &str = "Enter a time in HH:MM or HH:MM:SS format";
const SCHEDULE_CRON_INPUT_ERROR: &str = "Enter a Cron expression";

pub(crate) struct ScheduleCadenceEdit {
    schedule_id: String,
    pub(crate) kind: ScheduleCadenceKind,
    pub(crate) timezone: Option<String>,
    pub(crate) calendar_days: Option<String>,
    pub(crate) draft: String,
    pub(crate) error: Option<String>,
}

impl ScheduleCadenceEdit {
    fn value(&self) -> Result<ScheduleCadenceValue, &'static str> {
        match self.kind {
            ScheduleCadenceKind::Interval if self.draft.bytes().all(|byte| byte == b'0') => {
                Err(INTERVAL_INPUT_ERROR)
            }
            ScheduleCadenceKind::Interval => self
                .draft
                .parse::<u64>()
                .ok()
                .filter(|seconds| is_valid_schedule_interval(*seconds))
                .map(ScheduleCadenceValue::Interval)
                .ok_or(INTERVAL_TOO_LARGE),
            ScheduleCadenceKind::Clock(kind) => parse_schedule_clock(&self.draft)
                .map(|time| ScheduleCadenceValue::Clock(kind, time))
                .ok_or(SCHEDULE_CLOCK_INPUT_ERROR),
            ScheduleCadenceKind::OnceAt => {
                parse_schedule_once_at(&self.draft, Utc::now()).map(ScheduleCadenceValue::OnceAt)
            }
            ScheduleCadenceKind::CronExpression => {
                let expression = self.draft.trim();
                if expression.is_empty() {
                    Err(SCHEDULE_CRON_INPUT_ERROR)
                } else {
                    Ok(ScheduleCadenceValue::CronExpression(expression.to_owned()))
                }
            }
        }
    }

    fn push_character(&mut self, character: char) {
        let (allowed, limit, invalid, overflow) = match self.kind {
            ScheduleCadenceKind::Interval => (
                character.is_ascii_digit(),
                Some(20),
                INTERVAL_INPUT_ERROR,
                INTERVAL_TOO_LARGE,
            ),
            ScheduleCadenceKind::Clock(_) => (
                character.is_ascii_digit() || character == ':',
                Some(8),
                SCHEDULE_CLOCK_INPUT_ERROR,
                SCHEDULE_CLOCK_INPUT_ERROR,
            ),
            ScheduleCadenceKind::OnceAt => (
                character.is_ascii_digit() || "-+:TtZz. ".contains(character),
                Some(64),
                SCHEDULE_ONCE_AT_INPUT_ERROR,
                "Once timestamp is too long",
            ),
            ScheduleCadenceKind::CronExpression => (
                valid_cron_editor_character(character),
                None,
                SCHEDULE_CRON_INPUT_ERROR,
                SCHEDULE_CRON_INPUT_ERROR,
            ),
        };
        if !allowed {
            self.error = Some(invalid.into());
        } else if limit.is_some_and(|limit| self.draft.len() >= limit) {
            self.error = Some(overflow.into());
        } else {
            self.draft.push(character);
            self.error = None;
        }
    }
}

fn valid_cron_editor_character(character: char) -> bool {
    !character.is_control() || matches!(character, '\t' | '\r' | '\n')
}

pub(crate) struct SchedulePromptEdit {
    schedule_id: String,
    pub(crate) textarea: TextArea<'static>,
    pub(crate) error: Option<String>,
}

pub(crate) enum ScheduleRunsContent {
    Loading,
    Loaded(Vec<ScheduleRunView>),
    Failed(String),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ScheduleRunCancelState {
    Sending,
    Requested,
    Failed(String),
}

pub(crate) struct ScheduleRunsPane {
    schedule_id: String,
    request_id: u64,
    pub name: String,
    pub selected: usize,
    pub rows_per_page: Cell<usize>,
    pub content: ScheduleRunsContent,
    pub session_open_error: Option<&'static str>,
    pub(crate) cancellations: HashMap<String, ScheduleRunCancelState>,
    pub(crate) refreshing: bool,
    pub(crate) refresh_error: Option<String>,
}

impl ScheduleRunsPane {
    pub(crate) fn new(schedule_id: String, name: String, request_id: u64) -> Self {
        Self {
            schedule_id,
            request_id,
            name,
            selected: 0,
            rows_per_page: Cell::new(1),
            content: ScheduleRunsContent::Loading,
            session_open_error: None,
            cancellations: HashMap::new(),
            refreshing: false,
            refresh_error: None,
        }
    }

    fn selected_run(&self) -> Option<&ScheduleRunView> {
        match &self.content {
            ScheduleRunsContent::Loaded(runs) => runs.get(self.selected),
            _ => None,
        }
    }

    pub(crate) fn selected_session_id(&self) -> Option<&str> {
        self.selected_run()?
            .session_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
    }

    pub(crate) fn selected_run_can_request_cancel(&self) -> bool {
        self.selected_run().is_some_and(|run| {
            run.status == "running"
                && run.workflow_run_id.is_none()
                && self.selected_session_id().is_some()
                && !matches!(
                    self.cancellations.get(&run.run_id),
                    Some(ScheduleRunCancelState::Sending | ScheduleRunCancelState::Requested)
                )
        })
    }

    pub(crate) fn selected_cancel_state(&self) -> Option<&ScheduleRunCancelState> {
        self.cancellations.get(&self.selected_run()?.run_id)
    }

    fn install_refreshed_runs(&mut self, mut runs: Vec<ScheduleRunView>) {
        let selected = self
            .selected_run()
            .map(|run| (run.run_id.as_str(), run.session_id.as_deref()));
        if let ScheduleRunsContent::Loaded(previous) = &self.content {
            // A History GET sampled before cancellation can finish after the
            // exact POST receipt. Keep any terminal outcome already observed.
            let terminal: HashMap<_, _> = previous
                .iter()
                .filter(|run| run.is_terminal())
                .map(|run| (run.run_id.as_str(), run))
                .collect();
            for run in &mut runs {
                if let Some(previous) = terminal
                    .get(run.run_id.as_str())
                    .copied()
                    .filter(|_| !run.is_terminal())
                {
                    *run = previous.clone();
                }
            }
        }
        let selection = selected
            .and_then(|(run_id, _)| runs.iter().position(|run| run.run_id == run_id))
            .unwrap_or_else(|| self.selected.min(runs.len().saturating_sub(1)));
        let new_selected = runs
            .get(selection)
            .map(|run| (run.run_id.as_str(), run.session_id.as_deref()));
        if new_selected != selected {
            self.session_open_error = None;
        }
        self.selected = selection;
        self.cancellations.retain(|run_id, _| {
            runs.iter()
                .any(|run| &run.run_id == run_id && !run.is_terminal())
        });
        self.content = ScheduleRunsContent::Loaded(runs);
    }

    fn finish_cancellation(
        &mut self,
        run_id: String,
        result: Result<CancelScheduleRunOutcome, String>,
    ) {
        if self.cancellations.get(&run_id) != Some(&ScheduleRunCancelState::Sending) {
            return;
        }
        let next = match result {
            Ok(CancelScheduleRunOutcome::Requested) => ScheduleRunCancelState::Requested,
            Ok(CancelScheduleRunOutcome::Terminal(run))
                if run.run_id == run_id && run.is_terminal() =>
            {
                if let ScheduleRunsContent::Loaded(runs) = &mut self.content {
                    if let Some(current) = runs
                        .iter_mut()
                        .find(|item| item.run_id == run_id && !item.is_terminal())
                    {
                        *current = run;
                    }
                }
                self.cancellations.remove(&run_id);
                return;
            }
            Ok(CancelScheduleRunOutcome::Terminal(_)) => {
                ScheduleRunCancelState::Failed("Invalid schedule cancellation response".into())
            }
            Err(error) => ScheduleRunCancelState::Failed(error),
        };
        self.cancellations.insert(run_id, next);
    }

    fn move_selection(&mut self, distance: isize) {
        if let ScheduleRunsContent::Loaded(runs) = &self.content {
            self.selected = self
                .selected
                .saturating_add_signed(distance)
                .min(runs.len().saturating_sub(1));
        }
    }
}

pub(crate) enum ScheduleSessionsContent {
    Loading,
    Loaded(Vec<SessionSummary>),
    Failed(String),
}

pub(crate) struct ScheduleSessionsPane {
    schedule_id: String,
    request_id: u64,
    pub(crate) name: String,
    pub(crate) selected: usize,
    pub(crate) rows_per_page: Cell<usize>,
    pub(crate) content: ScheduleSessionsContent,
    pub(crate) session_open_error: Option<&'static str>,
}

impl ScheduleSessionsPane {
    pub(crate) fn new(schedule_id: String, name: String, request_id: u64) -> Self {
        Self {
            schedule_id,
            request_id,
            name,
            selected: 0,
            rows_per_page: Cell::new(1),
            content: ScheduleSessionsContent::Loading,
            session_open_error: None,
        }
    }

    pub(crate) fn selected_session(&self) -> Option<&SessionSummary> {
        match &self.content {
            ScheduleSessionsContent::Loaded(sessions) => sessions.get(self.selected),
            _ => None,
        }
    }

    fn move_selection(&mut self, distance: isize) {
        if let ScheduleSessionsContent::Loaded(sessions) = &self.content {
            self.selected = self
                .selected
                .saturating_add_signed(distance)
                .min(sessions.len().saturating_sub(1));
        }
    }
}

enum ScheduleSessionOpenOrigin {
    Run { request_id: u64, run_id: String },
    SessionList { request_id: u64 },
}

pub(crate) struct FenceCopyEntry {
    pub(crate) language: Option<String>,
    pub(crate) source: String,
}

pub(crate) struct FenceSourcePreview {
    pub(crate) line_count: usize,
    widest_line: usize,
    first_line: Cell<usize>,
    first_column: Cell<usize>,
    rows_per_page: Cell<usize>,
    columns_per_page: Cell<usize>,
}

impl FenceSourcePreview {
    pub(crate) fn new(source: &str) -> Self {
        let mut line_count = 0;
        let mut widest_line = 0;
        for line in source.lines() {
            line_count += 1;
            let line = crate::text::code_source_line(line);
            widest_line = widest_line.max(crate::text::grapheme_cell_width(&line));
        }
        Self {
            line_count,
            widest_line,
            first_line: Cell::new(0),
            first_column: Cell::new(0),
            rows_per_page: Cell::new(1),
            columns_per_page: Cell::new(1),
        }
    }

    pub(crate) fn set_viewport(&self, rows: usize, cols: usize) {
        self.rows_per_page.set(rows.max(1));
        self.columns_per_page.set(cols.max(1));
        self.move_by(0, 0);
    }

    pub(crate) fn first_line(&self) -> usize {
        self.first_line.get()
    }

    pub(crate) fn first_column(&self) -> usize {
        self.first_column.get()
    }

    pub(crate) fn move_by(&self, lines: isize, columns: isize) {
        self.first_line.set(
            self.first_line()
                .saturating_add_signed(lines)
                .min(self.line_count.saturating_sub(self.rows_per_page.get())),
        );
        self.first_column.set(
            self.first_column()
                .saturating_add_signed(columns)
                .min(self.widest_line.saturating_sub(self.columns_per_page.get())),
        );
    }
}

pub(crate) struct FenceCopyPicker {
    context_id: u64,
    block_id: String,
    original_len: usize,
    seen_source: String,
    pub(crate) entries: Vec<FenceCopyEntry>,
    pub(crate) selected: usize,
    pub(crate) rows_per_page: Cell<usize>,
    pub(crate) preview: Option<FenceSourcePreview>,
}

impl FenceCopyPicker {
    pub(crate) fn new(
        context_id: u64,
        block_id: String,
        original_len: usize,
        seen_source: String,
        entries: Vec<FenceCopyEntry>,
    ) -> Self {
        Self {
            context_id,
            block_id,
            original_len,
            seen_source,
            entries,
            selected: 0,
            rows_per_page: Cell::new(1),
            preview: None,
        }
    }

    fn move_vertical(&mut self, distance: isize) {
        if let Some(preview) = &self.preview {
            preview.move_by(distance, 0);
        } else {
            self.selected = self
                .selected
                .saturating_add_signed(distance)
                .min(self.entries.len().saturating_sub(1));
        }
    }
}

impl SchedulesState {
    pub fn new() -> Self {
        Self {
            schedules: Vec::new(),
            selected: 0,
            loading: false,
            error: None,
            catalog_generation: 0,
            toggle: ScheduleUpdate::new(),
            toggle_error: None,
        }
    }

    pub(crate) fn has_pending_toggle(&self) -> bool {
        self.toggle.pending.is_some()
    }

    pub(crate) fn toggle_pending_for(&self, id: &str) -> bool {
        self.toggle.pending_for(id)
    }

    pub(crate) fn toggle_error_for(&self, id: &str) -> Option<&str> {
        self.toggle_error
            .as_ref()
            .filter(|(schedule_id, _)| schedule_id == id)
            .map(|(_, error)| error.as_str())
    }

    fn install_catalog(&mut self, schedules: Vec<Schedule>) {
        self.selected = self
            .schedules
            .get(self.selected)
            .and_then(|selected| schedules.iter().position(|row| row.id == selected.id))
            .unwrap_or_else(|| self.selected.min(schedules.len().saturating_sub(1)));
        if self
            .toggle_error
            .as_ref()
            .is_some_and(|(id, _)| !schedules.iter().any(|row| row.id == *id))
        {
            self.toggle_error = None;
        }
        self.schedules = schedules;
        self.error = None;
    }
}

pub struct SkillsState {
    pub skills: Vec<Skill>,
    pub selected: usize,
    pub detail: Option<SkillDetail>,
    pub loading: bool,
    pub error: Option<String>,
}

impl SkillsState {
    pub fn new() -> Self {
        Self {
            skills: Vec::new(),
            selected: 0,
            detail: None,
            loading: false,
            error: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigView {
    Raw,
    Permissions,
}

pub struct PermissionPolicyState {
    pub snapshot: Option<PermissionPolicyResponse>,
    pub selected: usize,
    pub loading: bool,
    pub error: Option<String>,
    pub diagnosis: Option<serde_json::Value>,
}

impl PermissionPolicyState {
    pub fn new() -> Self {
        Self {
            snapshot: None,
            selected: 0,
            loading: false,
            error: None,
            diagnosis: None,
        }
    }

    pub fn selected_rule(&self) -> Option<&DurablePermissionRule> {
        self.snapshot
            .as_ref()?
            .policy
            .durable_rules
            .get(self.selected)
    }
}

pub struct ConfigState {
    pub config: Option<serde_json::Value>,
    pub view: ConfigView,
    pub permissions: PermissionPolicyState,
    pub loading: bool,
    pub error: Option<String>,
    pub scroll_offset: u16,
    /// Largest meaningful `scroll_offset` for the raw config view as last
    /// rendered; see `ChatState::max_scroll` for the `Cell`-through-`&App`
    /// rationale.
    pub max_scroll: Cell<u16>,
}

impl ConfigState {
    pub fn new() -> Self {
        Self {
            config: None,
            view: ConfigView::Raw,
            permissions: PermissionPolicyState::new(),
            loading: false,
            error: None,
            scroll_offset: 0,
            max_scroll: Cell::new(0),
        }
    }
}

// ── Notifications ──

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeLevel {
    Info,
    Warn,
    Error,
}

/// One entry in the notification scrollback (viewed with `Ctrl+L`). Errors and
/// warnings would otherwise be lost when the next status message overwrites the
/// single status line.
#[derive(Debug, Clone)]
pub struct Notification {
    pub level: NoticeLevel,
    pub text: String,
    pub at: DateTime<Utc>,
    /// Background session that produced the notice. `Enter` in the log jumps
    /// to the most recent linked session.
    pub session_id: Option<String>,
    /// Structured activity category. Ordinary notices retain `Notice`, while
    /// run lifecycle entries let the Activity overlay group and label durable
    /// execution state without parsing display text.
    pub kind: ActivityKind,
    /// Server run identity when the event contract exposes one. Entries that
    /// arrive before `ExecutionStarted` remain grouped under the session.
    pub run_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityKind {
    Notice,
    Run,
    Tool,
    Input,
    Permission,
    Connection,
    Compression,
    Plan,
    Budget,
    SubAgent,
}

impl ActivityKind {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Notice => "notice",
            Self::Run => "run",
            Self::Tool => "tool",
            Self::Input => "input",
            Self::Permission => "permission",
            Self::Connection => "connection",
            Self::Compression => "compression",
            Self::Plan => "plan",
            Self::Budget => "budget",
            Self::SubAgent => "sub-agent",
        }
    }
}

/// Durable execution phase for one session view. Terminal phases are sticky:
/// replayed or out-of-order progress cannot turn a completed/failed run back
/// into running. Only a distinct `ExecutionStarted` run id or an explicit
/// local send begins a successor generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum RunPhase {
    #[default]
    Idle,
    Starting,
    Running,
    WaitingForInput,
    WaitingForPermission,
    Stopping,
    Completed,
    Cancelled,
    Failed,
    BudgetExceeded,
}

impl RunPhase {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::WaitingForInput => "waiting for input",
            Self::WaitingForPermission => "waiting for permission",
            Self::Stopping => "stopping",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::BudgetExceeded => "budget exceeded",
        }
    }

    pub(crate) fn glyph(self) -> &'static str {
        match self {
            Self::Idle => "·",
            Self::Starting => "…",
            Self::Running => "▶",
            Self::WaitingForInput => "?",
            Self::WaitingForPermission => "!",
            Self::Stopping => "■",
            Self::Completed => "✓",
            Self::Cancelled => "■",
            Self::Failed => "✗",
            Self::BudgetExceeded => "!",
        }
    }

    pub(crate) fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Cancelled | Self::Failed | Self::BudgetExceeded
        )
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ConnectionStatus {
    #[default]
    Unknown,
    Connecting,
    Online,
    Reconnecting,
    Offline,
}

impl ConnectionStatus {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Connecting => "connecting",
            Self::Online => "online",
            Self::Reconnecting => "reconnecting",
            Self::Offline => "offline",
        }
    }

    pub(crate) fn glyph(self) -> &'static str {
        match self {
            Self::Unknown => "○",
            Self::Connecting => "…",
            Self::Online => "●",
            Self::Reconnecting => "↻",
            Self::Offline => "○",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolRunPhase {
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl ToolRunPhase {
    fn from_lifecycle(phase: &str, error: bool) -> Self {
        if error {
            return Self::Failed;
        }
        match phase.to_ascii_lowercase().as_str() {
            "complete" | "completed" | "finish" | "finished" | "success" => Self::Completed,
            "error" | "failed" | "failure" => Self::Failed,
            "cancelled" | "canceled" | "stopped" => Self::Cancelled,
            _ => Self::Running,
        }
    }

    fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunToolStatus {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) phase: ToolRunPhase,
    pub(crate) elapsed_ms: Option<u64>,
    pub(crate) is_mutating: bool,
    pub(crate) auto_approved: bool,
    pub(crate) summary: Option<String>,
    pub(crate) error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompressionRunStatus {
    pub(crate) phase: String,
    pub(crate) status: String,
    pub(crate) active: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PlanRunStatus {
    pub(crate) active: bool,
    pub(crate) reason: Option<String>,
    pub(crate) file_path: Option<String>,
    pub(crate) status: Option<PlanModeStatus>,
    pub(crate) entered_at: Option<String>,
    pub(crate) pre_permission_mode: Option<String>,
    pub(crate) content_summary: Option<String>,
    pub(crate) plan: Option<String>,
    pub(crate) last_outcome: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BudgetRunStatus {
    pub(crate) kind: String,
    pub(crate) limit: u64,
    pub(crate) actual: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubAgentRunPhase {
    Running,
    Suspended,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SubAgentRunStatus {
    id: String,
    phase: SubAgentRunPhase,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SubAgentCounts {
    pub(crate) running: usize,
    pub(crate) suspended: usize,
    pub(crate) completed: usize,
    pub(crate) failed: usize,
}

impl SubAgentCounts {
    pub(crate) fn total(&self) -> usize {
        self.running + self.suspended + self.completed + self.failed
    }
}

const MAX_RUN_TOOLS: usize = 32;
const MAX_RUN_SUBAGENTS: usize = 64;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RunStatusState {
    pub(crate) generation: u64,
    pub(crate) run_id: Option<String>,
    pub(crate) phase: RunPhase,
    pub(crate) started_at: Option<String>,
    pub(crate) terminal_reason: Option<String>,
    pub(crate) connection: ConnectionStatus,
    pub(crate) tools: VecDeque<RunToolStatus>,
    pub(crate) compression: Option<CompressionRunStatus>,
    pub(crate) plan: PlanRunStatus,
    /// Increments for every live plan lifecycle event observed by this exact
    /// session view, guarding it from late HTTP refresh responses.
    pub(crate) plan_revision: u64,
    pub(crate) budget: Option<BudgetRunStatus>,
    sub_agents: VecDeque<SubAgentRunStatus>,
    /// Recently observed server run ids for this session. A delayed
    /// `ExecutionStarted` from an older generation must not reopen it after a
    /// successor has become current or terminal.
    seen_run_ids: VecDeque<String>,
}

impl RunStatusState {
    fn reset_for_successor(&mut self, phase: RunPhase) {
        let plan = self.plan.clone();
        let connection = self.connection;
        self.generation = self.generation.wrapping_add(1).max(1);
        self.run_id = None;
        self.phase = phase;
        self.started_at = None;
        self.terminal_reason = None;
        self.connection = connection;
        self.tools.clear();
        self.compression = None;
        self.plan = plan;
        self.budget = None;
        self.sub_agents.clear();
    }

    fn begin_local(&mut self) {
        self.reset_for_successor(RunPhase::Starting);
    }

    fn resume_after_answer(&mut self) {
        self.reset_for_successor(RunPhase::Running);
    }

    /// Returns true only when this event establishes a new current run id.
    /// Duplicate and recently superseded ids are rejected, keeping both the
    /// reducer state and Activity history replay-idempotent.
    fn begin_server(&mut self, run_id: String, started_at: String) -> bool {
        if self.run_id.as_deref() == Some(run_id.as_str()) {
            return false;
        }

        if self.seen_run_ids.iter().any(|seen| seen == &run_id) {
            return false;
        }

        if self.run_id.is_none()
            && matches!(
                self.phase,
                RunPhase::Starting
                    | RunPhase::Running
                    | RunPhase::WaitingForInput
                    | RunPhase::WaitingForPermission
                    | RunPhase::Stopping
            )
        {
            self.run_id = Some(run_id);
            self.remember_run_id();
            self.started_at = Some(started_at);
            if !matches!(
                self.phase,
                RunPhase::WaitingForInput | RunPhase::WaitingForPermission | RunPhase::Stopping
            ) {
                self.phase = RunPhase::Running;
            }
            return true;
        }

        self.reset_for_successor(RunPhase::Running);
        self.run_id = Some(run_id);
        self.remember_run_id();
        self.started_at = Some(started_at);
        true
    }

    fn remember_run_id(&mut self) {
        const MAX_SEEN_RUN_IDS: usize = 16;
        let Some(run_id) = self.run_id.clone() else {
            return;
        };
        self.seen_run_ids.push_back(run_id);
        if self.seen_run_ids.len() > MAX_SEEN_RUN_IDS {
            self.seen_run_ids.pop_front();
        }
    }

    fn mark_running(&mut self) {
        if self.phase.is_terminal() {
            return;
        }
        if self.phase == RunPhase::Idle {
            self.generation = self.generation.wrapping_add(1).max(1);
        }
        if !matches!(
            self.phase,
            RunPhase::WaitingForInput | RunPhase::WaitingForPermission | RunPhase::Stopping
        ) {
            self.phase = RunPhase::Running;
        }
    }

    fn resolve_wait(&mut self) {
        if matches!(
            self.phase,
            RunPhase::WaitingForInput | RunPhase::WaitingForPermission
        ) {
            self.phase = RunPhase::Running;
        }
    }

    fn wait_for(&mut self, phase: RunPhase) {
        if !self.phase.is_terminal() {
            self.phase = phase;
        }
    }

    fn mark_stopping(&mut self) {
        if !self.phase.is_terminal() {
            self.phase = RunPhase::Stopping;
        }
    }

    fn finish(&mut self, phase: RunPhase, reason: impl Into<String>) {
        debug_assert!(phase.is_terminal());
        let reason = reason.into();
        if self.phase.is_terminal() {
            return;
        }
        self.phase = phase;
        self.terminal_reason = Some(reason);
        for tool in &mut self.tools {
            if !tool.phase.is_terminal() {
                tool.phase = if matches!(self.phase, RunPhase::Failed) {
                    ToolRunPhase::Failed
                } else {
                    ToolRunPhase::Cancelled
                };
            }
        }
        if let Some(compression) = self.compression.as_mut() {
            compression.active = false;
        }
    }

    fn restore_summary(
        &mut self,
        is_running: bool,
        has_pending_question: bool,
        last_run_status: Option<&str>,
    ) {
        if has_pending_question {
            if self.phase.is_terminal() || self.phase == RunPhase::Idle {
                self.reset_for_successor(RunPhase::WaitingForInput);
            } else {
                self.phase = RunPhase::WaitingForInput;
            }
            return;
        }
        if is_running {
            if self.phase.is_terminal() || self.phase == RunPhase::Idle {
                self.reset_for_successor(RunPhase::Running);
            } else {
                self.phase = RunPhase::Running;
            }
            return;
        }
        let Some(status) = last_run_status else {
            if !self.phase.is_terminal() {
                self.phase = RunPhase::Idle;
            }
            return;
        };
        let normalized = status.to_ascii_lowercase();
        let phase = if normalized.contains("budget") {
            RunPhase::BudgetExceeded
        } else if normalized.contains("error") || normalized.contains("fail") {
            RunPhase::Failed
        } else if normalized.contains("cancel") || normalized.contains("stop") {
            RunPhase::Cancelled
        } else if normalized.contains("wait") || normalized.contains("pause") {
            RunPhase::WaitingForInput
        } else {
            RunPhase::Completed
        };
        if phase.is_terminal() {
            if self.phase == RunPhase::BudgetExceeded
                && matches!(phase, RunPhase::Completed | RunPhase::Cancelled)
            {
                return;
            }
            if self.phase.is_terminal() && self.phase != phase {
                self.reset_for_successor(RunPhase::Idle);
            }
            self.finish(phase, status);
        } else if !self.phase.is_terminal() {
            self.phase = phase;
            self.terminal_reason = Some(status.to_string());
        }
    }

    fn tool_started(&mut self, id: String, name: String) {
        if self.phase.is_terminal() {
            return;
        }
        self.mark_running();
        if let Some(tool) = self.tools.iter_mut().find(|tool| tool.id == id) {
            if !tool.phase.is_terminal() {
                tool.name = name;
                tool.phase = ToolRunPhase::Running;
            }
            return;
        }
        if self.tools.len() >= MAX_RUN_TOOLS {
            self.tools.pop_front();
        }
        self.tools.push_back(RunToolStatus {
            id,
            name,
            phase: ToolRunPhase::Running,
            elapsed_ms: None,
            is_mutating: false,
            auto_approved: false,
            summary: None,
            error: None,
        });
    }

    fn tool_finished(&mut self, id: String, succeeded: bool, detail: Option<String>) -> bool {
        if !self.tools.iter().any(|tool| tool.id == id) {
            if self.phase.is_terminal() {
                return false;
            }
            self.tool_started(id.clone(), "unknown".to_string());
        }
        if let Some(tool) = self.tools.iter_mut().find(|tool| tool.id == id) {
            if tool.phase.is_terminal() {
                return false;
            }
            tool.phase = if succeeded {
                ToolRunPhase::Completed
            } else {
                ToolRunPhase::Failed
            };
            if succeeded {
                tool.summary = detail;
            } else {
                tool.error = detail;
            }
            return true;
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn tool_lifecycle(
        &mut self,
        id: String,
        name: String,
        phase: String,
        elapsed_ms: Option<u64>,
        is_mutating: bool,
        auto_approved: bool,
        summary: Option<String>,
        error: Option<String>,
    ) -> bool {
        let next_phase = ToolRunPhase::from_lifecycle(&phase, error.is_some());
        if !self.tools.iter().any(|tool| tool.id == id) {
            if self.phase.is_terminal() {
                return false;
            }
            self.tool_started(id.clone(), name.clone());
        }
        if let Some(tool) = self.tools.iter_mut().find(|tool| tool.id == id) {
            if tool.phase.is_terminal() {
                return false;
            }
            if self.phase.is_terminal() && !next_phase.is_terminal() {
                return false;
            }
            tool.name = name;
            tool.phase = next_phase;
            tool.elapsed_ms = elapsed_ms.or(tool.elapsed_ms);
            tool.is_mutating = is_mutating;
            tool.auto_approved = auto_approved;
            if summary.is_some() {
                tool.summary = summary;
            }
            if error.is_some() {
                tool.error = error;
            }
            return true;
        }
        false
    }

    fn tool_token(&mut self, id: String) {
        if self.phase.is_terminal() {
            return;
        }
        if !self.tools.iter().any(|tool| tool.id == id) {
            self.tool_started(id, "unknown".to_string());
        }
    }

    pub(crate) fn current_tool(&self) -> Option<&RunToolStatus> {
        self.tools
            .iter()
            .rev()
            .find(|tool| !tool.phase.is_terminal())
    }

    fn set_compression(&mut self, phase: String, status: String) {
        if self.phase.is_terminal() {
            return;
        }
        let normalized = format!("{phase} {status}").to_ascii_lowercase();
        let active = ![
            "complete",
            "completed",
            "done",
            "failed",
            "error",
            "cancelled",
            "canceled",
            "idle",
        ]
        .iter()
        .any(|terminal| normalized.contains(terminal));
        self.compression = Some(CompressionRunStatus {
            phase,
            status,
            active,
        });
    }

    fn enter_plan(
        &mut self,
        reason: Option<String>,
        file_path: Option<String>,
        status: Option<PlanModeStatus>,
        entered_at: Option<String>,
        pre_permission_mode: Option<String>,
    ) {
        self.plan_revision = self.plan_revision.wrapping_add(1).max(1);
        self.plan.active = true;
        self.plan.reason = reason;
        self.plan.file_path = file_path;
        self.plan.status = status;
        self.plan.entered_at = entered_at;
        self.plan.pre_permission_mode = pre_permission_mode;
        self.plan.content_summary = None;
        self.plan.plan = None;
        self.plan.last_outcome = None;
    }

    fn restore_plan(&mut self, plan: Option<PlanModeState>) {
        match plan {
            Some(plan) => {
                self.plan = PlanRunStatus {
                    active: true,
                    file_path: plan.plan_file_path,
                    status: Some(plan.status),
                    entered_at: Some(plan.entered_at),
                    pre_permission_mode: Some(plan.pre_permission_mode),
                    ..PlanRunStatus::default()
                };
            }
            None => self.plan = PlanRunStatus::default(),
        }
    }

    fn exit_plan(&mut self, approved: bool, plan: Option<String>) {
        self.plan_revision = self.plan_revision.wrapping_add(1).max(1);
        self.plan.active = false;
        self.plan.status = None;
        if plan.is_some() {
            self.plan.plan = plan;
        }
        self.plan.last_outcome = Some(if approved {
            "approved".to_string()
        } else {
            "rejected or exited".to_string()
        });
    }

    fn update_plan_file(
        &mut self,
        file_path: String,
        content_summary: Option<String>,
        status: Option<PlanModeStatus>,
    ) {
        self.plan_revision = self.plan_revision.wrapping_add(1).max(1);
        self.plan.file_path = Some(file_path);
        self.plan.content_summary = content_summary;
        if status.is_some() {
            self.plan.active = true;
            self.plan.status = status;
        }
    }

    fn exceed_budget(&mut self, kind: String, limit: u64, actual: u64) -> bool {
        if self.phase.is_terminal() {
            return false;
        }
        self.budget = Some(BudgetRunStatus {
            kind: kind.clone(),
            limit,
            actual,
        });
        self.phase = RunPhase::BudgetExceeded;
        self.terminal_reason = Some(format!("{kind}: {actual}/{limit}"));
        true
    }

    fn subagent_started(&mut self, id: String, authoritative_successor: bool) {
        if let Some(child) = self.sub_agents.iter_mut().find(|child| child.id == id) {
            if matches!(
                child.phase,
                SubAgentRunPhase::Running | SubAgentRunPhase::Suspended
            ) || authoritative_successor
            {
                child.phase = SubAgentRunPhase::Running;
            }
            return;
        }
        if self.sub_agents.len() >= MAX_RUN_SUBAGENTS {
            self.sub_agents.pop_front();
        }
        self.sub_agents.push_back(SubAgentRunStatus {
            id,
            phase: SubAgentRunPhase::Running,
        });
    }

    fn subagent_heartbeat(&mut self, id: String) {
        if self.sub_agents.iter().any(|child| child.id == id) {
            // A heartbeat cannot prove a suspended or terminal child resumed.
            return;
        }
        if self.sub_agents.len() >= MAX_RUN_SUBAGENTS {
            self.sub_agents.pop_front();
        }
        self.sub_agents.push_back(SubAgentRunStatus {
            id,
            phase: SubAgentRunPhase::Running,
        });
    }

    fn subagent_finished(&mut self, id: String, status: &str) {
        let normalized = status.to_ascii_lowercase();
        let phase = if normalized == "suspended" {
            SubAgentRunPhase::Suspended
        } else if normalized.contains("error") || normalized.contains("fail") {
            SubAgentRunPhase::Failed
        } else if normalized.contains("cancel") || normalized.contains("stop") {
            SubAgentRunPhase::Cancelled
        } else {
            SubAgentRunPhase::Completed
        };
        if let Some(child) = self.sub_agents.iter_mut().find(|child| child.id == id) {
            child.phase = phase;
            return;
        }
        if self.sub_agents.len() >= MAX_RUN_SUBAGENTS {
            self.sub_agents.pop_front();
        }
        self.sub_agents.push_back(SubAgentRunStatus { id, phase });
    }

    pub(crate) fn subagent_counts(&self) -> SubAgentCounts {
        let mut counts = SubAgentCounts::default();
        for child in &self.sub_agents {
            match child.phase {
                SubAgentRunPhase::Running => counts.running += 1,
                SubAgentRunPhase::Suspended => counts.suspended += 1,
                SubAgentRunPhase::Completed => counts.completed += 1,
                SubAgentRunPhase::Failed | SubAgentRunPhase::Cancelled => counts.failed += 1,
            }
        }
        counts
    }
}

// ── Interactive question (permission gate / clarification) ──

/// An agent question awaiting the operator's answer, driven by the modal.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QuestionIdentity {
    pub session_id: String,
    pub tool_call_id: Option<String>,
    /// Child approval generation. Parent permissions and clarifications leave
    /// these unset; child approvals require both values so a terminal event or
    /// late HTTP response from an older attempt cannot close a newer prompt
    /// that reused the same request id.
    pub child_session_id: Option<String>,
    pub child_attempt: Option<u32>,
    pub child_version: Option<u64>,
    /// Server-issued generation for parent permission requests whose provider
    /// tool-call id may be reused in a later round.
    pub permission_generation: Option<String>,
    /// Fallback discriminator for older/external events that do not carry a
    /// tool-call id. The server-side optimistic guard is available whenever
    /// `tool_call_id` is present; this keeps local replay/draft state separate
    /// even for legacy events.
    pub question: String,
}

impl QuestionIdentity {
    fn new(session_id: String, tool_call_id: Option<String>, question: String) -> Self {
        let fallback_question = if tool_call_id.is_none() {
            question
        } else {
            String::new()
        };
        Self {
            session_id,
            tool_call_id,
            child_session_id: None,
            child_attempt: None,
            child_version: None,
            permission_generation: None,
            question: fallback_question,
        }
    }

    fn permission(session_id: String, request_id: String, request_generation: String) -> Self {
        Self {
            session_id,
            tool_call_id: Some(request_id),
            child_session_id: None,
            child_attempt: None,
            child_version: None,
            permission_generation: Some(request_generation),
            question: String::new(),
        }
    }

    fn child(
        parent_session_id: String,
        child_session_id: String,
        request_id: String,
        child_attempt: u32,
        child_version: u64,
    ) -> Self {
        Self {
            session_id: parent_session_id,
            tool_call_id: Some(request_id),
            child_session_id: Some(child_session_id),
            child_attempt: Some(child_attempt),
            child_version: Some(child_version),
            permission_generation: None,
            question: String::new(),
        }
    }
}

const MAX_QUESTION_DRAFTS: usize = 64;

/// Draft cache key. Typed questions are keyed by their durable tool-call id;
/// legacy questions additionally retain the visible contract so a later
/// `/pending` hydration cannot carry text onto a different prompt that happens
/// to reuse the same question label.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct QuestionDraftKey {
    identity: QuestionIdentity,
    fallback_options: Vec<String>,
    fallback_allow_custom: bool,
}

impl QuestionDraftKey {
    fn new(
        session_id: String,
        tool_call_id: Option<String>,
        question: String,
        options: Vec<String>,
        allow_custom: bool,
    ) -> Self {
        let legacy = tool_call_id.is_none();
        Self {
            identity: QuestionIdentity::new(session_id, tool_call_id, question),
            fallback_options: if legacy { options } else { Vec::new() },
            fallback_allow_custom: legacy && allow_custom,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct QuestionOptionHitbox {
    pub x: u16,
    pub y: u16,
    pub width: u16,
    pub index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionStage {
    Decision,
    Matcher(PermissionDecisionKind),
    GlobalConfirm { matcher_index: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionInspectTarget {
    Request,
    Matcher {
        decision: PermissionDecisionKind,
        matcher_index: usize,
    },
    GlobalScope {
        matcher_index: usize,
    },
}

#[derive(Debug, Clone)]
pub struct PermissionQuestion {
    pub request: PermissionRequest,
    /// Preformatted once when the authoritative pending contract is hydrated;
    /// rendering must never repeatedly pretty-print an attacker-sized value.
    pub tool_arguments_preview: String,
    pub tool_arguments_truncated: bool,
    /// Presentation only. The server-owned request and parked invocation stay
    /// unchanged for the decision receipt.
    private_eval_display: bool,
    pub(crate) proposed_file_change: Option<Arc<crate::file_change::FileChangeView>>,
    pub stage: PermissionStage,
    pub matcher_selected: usize,
    pub inspect_target: Option<PermissionInspectTarget>,
    pub reviewed_matcher: Option<(PermissionDecisionKind, usize)>,
    /// Global authorization is never submitted directly from a clipped
    /// preview. The operator must first enter and leave the exact scope/matcher
    /// inspector for this confirmation stage.
    pub global_scope_reviewed: bool,
}

/// Mirror the server's private browser resource boundary for presentation.
/// TUI API types are intentionally independent of the server permission crate.
pub(crate) fn is_browser_display_tool_name(tool_name: &str) -> bool {
    tool_name
        .trim()
        .rsplit("::")
        .next()
        .is_some_and(|name| name.trim().eq_ignore_ascii_case("browser"))
}

pub(crate) fn tool_name_for_display(tool_name: &str) -> String {
    if is_browser_display_tool_name(tool_name) {
        "browser".to_string()
    } else {
        tool_name.to_string()
    }
}

fn is_private_browser_resource(tool_name: &str, resource: &str) -> bool {
    if is_browser_eval_tool_name(tool_name) {
        return resource.starts_with("browser_eval:");
    }
    if !is_browser_display_tool_name(tool_name) {
        return false;
    }
    let mut parts = resource.splitn(4, ':');
    if parts.next() != Some("browser")
        || !parts
            .next()
            .is_some_and(|epoch| epoch.parse::<u64>().is_ok())
    {
        return false;
    }
    match (parts.next(), parts.next()) {
        (Some("type" | "key"), Some(_)) => true,
        (Some("press"), Some("page")) => true,
        (Some("press"), Some(rest)) => rest.starts_with("focused:key:"),
        (Some("select_option"), Some(rest)) => rest.starts_with("options:"),
        (Some("set_file_input"), Some(rest)) => rest.starts_with("upload:"),
        (Some("dialog_respond"), Some(rest)) => rest.split(':').next().is_some_and(|id| {
            id.len() == 24
                && id
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        }),
        (Some("download"), Some(rest)) => rest.strip_prefix("css:").is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }),
        _ => false,
    }
}

/// Legacy provider tool calls may retain a namespace such as `default::` in
/// live events and stored history. The executable name is the final segment.
pub(crate) fn is_browser_eval_tool_name(tool_name: &str) -> bool {
    tool_name
        .trim()
        .rsplit("::")
        .next()
        .is_some_and(|name| name.trim().eq_ignore_ascii_case("browser_eval"))
}

fn focused_browser_action<'a>(tool_name: &str, args: &'a serde_json::Value) -> Option<&'a str> {
    if !is_browser_display_tool_name(tool_name) {
        return None;
    }
    let action = args.get("action")?.as_str()?;
    match action {
        "type" | "key" | "dialog_respond" | "set_file_input" => Some(action),
        "press" if !valid_browser_press_target(args) => Some(action),
        _ => None,
    }
}

/// A display-only mirror of the browser permission target boundary. Invalid
/// targets never reach the browser, but their raw key must not be previewed.
fn valid_browser_press_target(args: &serde_json::Value) -> bool {
    let selector = args.get("selector").filter(|value| !value.is_null());
    let target = args.get("target").filter(|value| !value.is_null());
    match (selector, target) {
        (Some(serde_json::Value::String(value)), None) => !value.trim().is_empty(),
        (None, Some(serde_json::Value::Object(target))) => {
            let text = |key: &str, max: usize| {
                target
                    .get(key)
                    .and_then(serde_json::Value::as_str)
                    .filter(|value| !value.trim().is_empty() && value.encode_utf16().count() <= max)
            };
            let frame_valid =
                !target.contains_key("frame_selector") || text("frame_selector", 512).is_some();
            let exact_valid = target
                .get("exact")
                .is_none_or(serde_json::Value::is_boolean);
            let (required_valid, allowed): (bool, &[&str]) = match text("kind", 16) {
                Some("role") => (
                    text("role", 64).is_some_and(|role| {
                        role.chars()
                            .all(|character| character.is_ascii_lowercase() || character == '-')
                    }) && (!target.contains_key("name") || text("name", 256).is_some()),
                    &["kind", "role", "name", "exact", "frame_selector"],
                ),
                Some("label" | "text") => (
                    text("value", 256).is_some(),
                    &["kind", "value", "exact", "frame_selector"],
                ),
                _ => return false,
            };
            required_valid
                && frame_valid
                && exact_valid
                && target.keys().all(|key| allowed.contains(&key.as_str()))
        }
        _ => false,
    }
}

pub(crate) fn tool_arguments_for_display(tool_name: &str, raw: &str) -> String {
    if is_browser_eval_tool_name(tool_name) {
        return serde_json::json!({"tool":"browser_eval","source":"[redacted]"}).to_string();
    }
    if !is_browser_display_tool_name(tool_name) {
        return raw.to_string();
    }
    let Ok(args) = serde_json::from_str::<serde_json::Value>(raw) else {
        return "[browser arguments unavailable]".to_string();
    };
    if is_browser_download_args(tool_name, &args) {
        let mut display = serde_json::json!({"action":"download"});
        if let Some(epoch) = args
            .get("expected_epoch")
            .and_then(serde_json::Value::as_u64)
        {
            display["expected_epoch"] = serde_json::json!(epoch);
        }
        return display.to_string();
    }
    if args.get("data_base64").is_some() {
        return serde_json::json!({"action":"set_file_input","input":"[redacted]"}).to_string();
    }
    if let Some(action) = focused_browser_action(tool_name, &args) {
        return serde_json::json!({"action":action,"input":"[redacted]"}).to_string();
    }
    if args.get("action").and_then(serde_json::Value::as_str) == Some("select_option") {
        return serde_json::json!({"action":"select_option","selection":"[redacted]"}).to_string();
    }
    raw.to_string()
}

fn is_browser_download_args(tool_name: &str, args: &serde_json::Value) -> bool {
    is_browser_display_tool_name(tool_name)
        && args.get("action").and_then(serde_json::Value::as_str) == Some("download")
}

pub(crate) fn is_browser_download_display_call(tool_name: &str, arguments: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(arguments)
        .ok()
        .is_some_and(|args| is_browser_download_args(tool_name, &args))
}

pub(crate) fn browser_download_result_for_display(raw: &str, success: bool) -> String {
    let pending = serde_json::from_str::<serde_json::Value>(raw)
        .ok()
        .is_some_and(|payload| {
            payload.get("status").and_then(serde_json::Value::as_str)
                == Some("awaiting_permission_approval")
                || payload.get("permission_request").is_some()
        });
    if pending {
        "Browser download awaiting permission approval"
    } else if success {
        "Browser download completed"
    } else {
        "Browser download failed"
    }
    .to_string()
}

fn has_download_result_key(raw: &str) -> bool {
    if !raw.trim_start().starts_with('{') {
        return false;
    }
    const KEY: &str = "\"data_base64\"";
    raw.match_indices(KEY)
        .any(|(start, _)| raw[start + KEY.len()..].trim_start().starts_with(':'))
}

fn has_select_result_key(raw: &str) -> bool {
    if !raw.trim_start().starts_with('{') {
        return false;
    }
    const KEY: &str = "\"selected_values\"";
    raw.match_indices(KEY)
        .any(|(start, _)| raw[start + KEY.len()..].trim_start().starts_with(':'))
}

pub(crate) fn tool_complete_result_for_display(
    tool_name: &str,
    raw: &str,
    unknown_tool: bool,
) -> String {
    if is_browser_eval_tool_name(tool_name) {
        let pending = serde_json::from_str::<serde_json::Value>(raw)
            .ok()
            .is_some_and(|payload| {
                payload.get("status").and_then(serde_json::Value::as_str)
                    == Some("awaiting_permission_approval")
                    || payload.get("permission_request").is_some()
            });
        return if pending {
            "Browser page JavaScript awaiting permission approval"
        } else {
            "Browser page JavaScript result hidden"
        }
        .to_string();
    }
    if unknown_tool {
        // A dropped ToolStart provides no authority for showing arbitrary
        // result bytes. Recognizable browser states receive fixed labels.
        if let Ok(payload) = serde_json::from_str::<serde_json::Value>(raw) {
            if payload
                .get("pending_dialog")
                .is_some_and(|dialog| !dialog.is_null())
            {
                return "Browser JavaScript dialog pending".to_string();
            }
            if payload.get("status").and_then(serde_json::Value::as_str)
                == Some("awaiting_permission_approval")
                || payload.get("permission_request").is_some()
            {
                return "Tool awaiting permission approval".to_string();
            }
            if payload.get("selected_values").is_some() {
                return "Browser options selected".to_string();
            }
        }
        if raw.contains("awaiting_permission_approval") || raw.contains("permission_request") {
            return "Tool awaiting permission approval".to_string();
        }
        if raw.contains("pending_dialog") || has_select_result_key(raw) {
            return "Browser result unavailable".to_string();
        }
        if has_download_result_key(raw) {
            return "Browser download result hidden".to_string();
        }
        return "Tool result hidden".to_string();
    }
    let browser = is_browser_display_tool_name(tool_name);
    let Ok(payload) = serde_json::from_str::<serde_json::Value>(raw) else {
        return if browser
            && (raw.contains("awaiting_permission_approval") || raw.contains("permission_request"))
        {
            "Browser input awaiting permission approval".to_string()
        } else if browser && (raw.contains("pending_dialog") || has_select_result_key(raw)) {
            "Browser result unavailable".to_string()
        } else if browser && has_download_result_key(raw) {
            "Browser download result hidden".to_string()
        } else if browser && raw.trim_start().starts_with('{') {
            // A truncated JSON result may end before data_base64 appears,
            // leaving a private filename or URL in its prefix. Snapshot text
            // has its own non-JSON envelope and remains visible below.
            "Browser result unavailable".to_string()
        } else {
            raw.to_string()
        };
    };
    let pending_approval = payload.get("status").and_then(serde_json::Value::as_str)
        == Some("awaiting_permission_approval");
    let nested_browser = payload.get("permission_request").is_some_and(|request| {
        request
            .get("tool_name")
            .and_then(serde_json::Value::as_str)
            .is_some_and(is_browser_display_tool_name)
    });
    let approval_clue = pending_approval || payload.get("permission_request").is_some();
    if browser
        && payload
            .get("pending_dialog")
            .is_some_and(|dialog| !dialog.is_null())
    {
        "Browser JavaScript dialog pending".to_string()
    } else if approval_clue && (browser || nested_browser) {
        "Browser input awaiting permission approval".to_string()
    } else if browser && payload.get("selected_values").is_some() {
        "Browser options selected".to_string()
    } else if browser && payload.get("data_base64").is_some() {
        "Browser download completed".to_string()
    } else {
        raw.to_string()
    }
}

impl PermissionQuestion {
    fn has_private_browser_resource(&self) -> bool {
        self.request.permission_type == PermissionType::BrowserInteraction
            && (self.private_eval_display
                || is_browser_eval_tool_name(&self.request.tool_name)
                || (is_browser_display_tool_name(&self.request.tool_name)
                    && (self.request.resource == "[redacted]"
                        || is_private_browser_resource(
                            &self.request.tool_name,
                            &self.request.resource,
                        ))))
    }

    pub(crate) fn display_operation_summary(&self) -> &str {
        if self.private_eval_display || is_browser_eval_tool_name(&self.request.tool_name) {
            "Run browser page JavaScript"
        } else {
            &self.request.operation_summary
        }
    }

    pub(crate) fn display_resource_label(&self) -> &str {
        if self.has_private_browser_resource() {
            "resource (redacted)"
        } else {
            "exact resource"
        }
    }

    pub(crate) fn display_resource(&self) -> &str {
        if self.has_private_browser_resource() {
            "<redacted>"
        } else {
            &self.request.resource
        }
    }

    pub(crate) fn display_matcher_value<'a>(&self, value: &'a str) -> &'a str {
        if self.has_private_browser_resource() {
            "<redacted>"
        } else {
            value
        }
    }

    pub fn inspector_title(&self) -> &'static str {
        match self.inspect_target {
            Some(PermissionInspectTarget::Request) | None => "Permission request inspector",
            Some(PermissionInspectTarget::Matcher { .. }) => "Remembered scope inspector",
            Some(PermissionInspectTarget::GlobalScope { .. }) => "GLOBAL authorization inspector",
        }
    }

    pub(crate) fn base_inspector_text(&self) -> String {
        let request = &self.request;
        let mut lines = vec![
            format!("request id: {}", request.request_id),
            format!("request generation: {}", request.request_generation),
            format!("session id: {}", request.session_id),
            format!(
                "registered workspace: {}",
                request.workspace_path.as_deref().unwrap_or("<unavailable>")
            ),
            format!("tool: {}", request.tool_name),
            format!("permission type: {}", request.permission_type.label()),
            format!("operation summary: {}", self.display_operation_summary()),
            format!(
                "{}: {}",
                self.display_resource_label(),
                self.display_resource()
            ),
            format!(
                "tool arguments{}:\n{}",
                if self.tool_arguments_truncated {
                    " (server/local bounded and truncated)"
                } else {
                    ""
                },
                self.tool_arguments_preview
            ),
            format!("risk level: {}", request.risk_level.label()),
            format!("reason code: {}", request.reason_code.label()),
            format!("effective mode: {}", request.effective_mode.label()),
            format!("bypass requested: {}", request.bypass_requested),
            format!("auto approve requested: {}", request.auto_approve_requested),
            format!("policy revision: {}", request.policy_revision),
        ];

        match &request.matched_rule {
            Some(rule) => {
                lines.push(format!("matched rule id: {}", rule.id));
                lines.push(format!("matched rule effect: {:?}", rule.effect));
                lines.push(format!("matched rule scope: {:?}", rule.scope));
                lines.push(format!("matched rule source: {:?}", rule.source));
            }
            None => lines.push("matched rule: <none>".to_string()),
        }

        let selected = match self.inspect_target {
            Some(PermissionInspectTarget::Matcher {
                decision,
                matcher_index,
            }) => Some((decision, matcher_index)),
            Some(PermissionInspectTarget::GlobalScope { matcher_index }) => {
                Some((PermissionDecisionKind::AllowGlobal, matcher_index))
            }
            Some(PermissionInspectTarget::Request) | None => None,
        };
        if let Some((decision, matcher_index)) = selected {
            lines.push(format!("decision: {}", decision.label()));
            lines.push(match decision {
                PermissionDecisionKind::AllowSession | PermissionDecisionKind::DenySession => {
                    format!("remembered scope: session {}", request.session_id)
                }
                PermissionDecisionKind::AllowWorkspace => format!(
                    "remembered scope: registered workspace {} (origin session {})",
                    request.workspace_path.as_deref().unwrap_or("<unavailable>"),
                    request.session_id
                ),
                PermissionDecisionKind::AllowGlobal => {
                    "remembered scope: GLOBAL - every session and workspace".to_string()
                }
                PermissionDecisionKind::AllowOnce | PermissionDecisionKind::DenyOnce => {
                    format!(
                        "scope: request occurrence {} / {}",
                        request.request_id, request.request_generation
                    )
                }
            });
            match request.suggested_matchers.get(matcher_index) {
                Some(matcher) => {
                    lines.push(format!("matcher id: {}", matcher.id));
                    lines.push(format!("matcher kind: {}", matcher.kind.label()));
                    lines.push(format!(
                        "matcher exact value: {}",
                        self.display_matcher_value(&matcher.value)
                    ));
                }
                None => lines.push("matcher: <missing - submission disabled>".to_string()),
            }
        }
        lines.join("\n")
    }

    pub(crate) fn proposed_file_change(&self) -> Option<&crate::file_change::FileChangeView> {
        if !matches!(
            self.inspect_target,
            Some(PermissionInspectTarget::Request) | None
        ) {
            None
        } else {
            self.proposed_file_change.as_deref()
        }
    }

    pub fn inspector_text(&self) -> String {
        let mut text = self.base_inspector_text();
        if let Some(change) = self.proposed_file_change() {
            text.push_str("\n\nPROPOSED FILE CHANGE (server-supplied; not yet applied):\n");
            text.push_str(change.unified());
        }
        text
    }
}

#[derive(Debug, Clone)]
pub struct ChildApprovalQuestion {
    pub parent_session_id: String,
    pub child_session_id: String,
    pub child_attempt: u32,
    pub request_id: String,
    pub version: u64,
    pub tool_name: String,
    pub permission: String,
    pub resource: String,
    pub exact_reviewed: bool,
}

impl ChildApprovalQuestion {
    pub(crate) fn display_resource_label(&self) -> &str {
        if is_private_browser_resource(&self.tool_name, &self.resource) {
            "resource (redacted)"
        } else {
            "exact resource"
        }
    }

    pub(crate) fn display_resource(&self) -> &str {
        if is_private_browser_resource(&self.tool_name, &self.resource) {
            "<redacted>"
        } else {
            &self.resource
        }
    }

    pub fn inspector_text(&self) -> String {
        [
            format!("parent session id: {}", self.parent_session_id),
            format!("child session id: {}", self.child_session_id),
            format!("child attempt: {}", self.child_attempt),
            format!("approval version: {}", self.version),
            format!("request id: {}", self.request_id),
            format!("tool: {}", self.tool_name),
            format!("permission: {}", self.permission),
            format!(
                "{}: {}",
                self.display_resource_label(),
                self.display_resource()
            ),
        ]
        .join("\n")
    }
}

#[derive(Debug, Clone)]
struct QueuedChildApproval {
    record: ChildApprovalRecord,
    /// `ChildApprovalRequested` predates durable attempt/version fields. It is
    /// kept as a non-actionable signal until the snapshot (or a durable changed
    /// event) supplies the exact identity.
    authoritative: bool,
}

#[derive(Debug, Clone)]
pub enum ActiveQuestionKind {
    Clarification,
    Permission(PermissionQuestion),
    PermissionUnavailable { reason: String },
    ChildApproval(ChildApprovalQuestion),
}

#[derive(Debug, Clone)]
enum QuestionSubmission {
    Clarification(String),
    Permission(PermissionDecision),
    ChildApproval {
        parent_session_id: String,
        child_session_id: String,
        child_attempt: u32,
        request_id: String,
        expected_version: u64,
        approved: bool,
    },
}

impl QuestionSubmission {
    fn label(&self) -> String {
        match self {
            Self::Clarification(answer) => answer.clone(),
            Self::Permission(decision) => decision.decision.label().to_string(),
            Self::ChildApproval { approved: true, .. } => "Approve child action".to_string(),
            Self::ChildApproval {
                approved: false, ..
            } => "Deny child action".to_string(),
        }
    }
}

fn build_permission_decision(
    request: &PermissionRequest,
    decision: PermissionDecisionKind,
    matcher_index: Option<usize>,
    confirm_global: bool,
) -> std::result::Result<PermissionDecision, String> {
    if !request.allowed_decisions.contains(&decision) {
        return Err("The server did not allow that permission decision".to_string());
    }
    let remembered = decision.remembers();
    let matcher_id = if remembered {
        let index = matcher_index.ok_or_else(|| {
            "A server-supplied exact matcher must be reviewed before remembering".to_string()
        })?;
        Some(
            request
                .suggested_matchers
                .get(index)
                .ok_or_else(|| "The selected matcher is no longer available".to_string())?
                .id
                .clone(),
        )
    } else {
        None
    };
    if decision == PermissionDecisionKind::AllowGlobal && !confirm_global {
        return Err("Global permission requires a separate confirmation".to_string());
    }
    if decision == PermissionDecisionKind::AllowWorkspace
        && request
            .workspace_path
            .as_deref()
            .map(str::trim)
            .filter(|workspace| !workspace.is_empty())
            .is_none()
    {
        return Err(
            "Workspace permission requires a registered, server-authoritative workspace"
                .to_string(),
        );
    }
    Ok(PermissionDecision {
        request_id: request.request_id.clone(),
        request_generation: request.request_generation.clone(),
        decision,
        matcher_id,
        expected_policy_revision: matches!(
            decision,
            PermissionDecisionKind::AllowWorkspace | PermissionDecisionKind::AllowGlobal
        )
        .then_some(request.policy_revision),
        confirm_global: decision == PermissionDecisionKind::AllowGlobal && confirm_global,
    })
}

impl QuestionOptionHitbox {
    fn contains(self, column: u16, row: u16) -> bool {
        row == self.y && column >= self.x && column < self.x.saturating_add(self.width)
    }
}

/// An agent question awaiting the operator's answer, driven by the modal.
pub struct ActiveQuestion {
    /// Immutable render/focus identity. Protocol identity may hydrate from a
    /// legacy event to a durable tool_call_id, but UI expansion/focus state
    /// must not jump to a different block when that happens.
    pub ui_id: String,
    pub session_id: String,
    pub tool_call_id: Option<String>,
    pub tool_name: Option<String>,
    pub source: Option<String>,
    pub kind: ActiveQuestionKind,
    pub question: String,
    /// Preset choices; empty means free-text only.
    pub options: Vec<String>,
    /// Highlighted option index (option-select mode).
    pub selected: usize,
    pub allow_custom: bool,
    /// `Some(buf)` = free-text entry mode (typing into `buf`); `None` =
    /// option-select mode. Starts `Some("")` when there are no options.
    pub custom: Option<String>,
    /// Draft retained while focus returns to the option list. The currently
    /// edited value lives in `custom`; `custom_draft` keeps it when custom mode
    /// is temporarily closed.
    pub custom_draft: String,
    /// Numeric jump entry (`g`, digits, Enter) reaches options beyond 1-9
    /// without submitting an ambiguous/truncated display label.
    pub number_entry: Option<String>,
    /// Full-text inspector for long questions and selected option values.
    pub inspecting: bool,
    /// `false` inspects/copies the question; `true` the selected exact option.
    pub inspect_option: bool,
    pub inspect_scroll: u16,
    /// Last maximum scroll measured by the renderer. Input handling clamps to
    /// this value so a terminal resize cannot leave an unreachable raw offset.
    pub inspect_max_scroll: Cell<u16>,
    /// Last submission error, rendered in the modal until the next retry.
    pub error: Option<String>,
    /// Option rows recorded by the renderer for click hit-testing.
    pub option_hitboxes: RefCell<Vec<QuestionOptionHitbox>>,
    pub mouse_pressed_option: Option<usize>,
    /// An answer POST is in flight for this question: the modal renders a
    /// "Submitting answer…" state and `handle_question_key` swallows every
    /// key (preventing a double-submit on repeated Enter, and preventing the
    /// modal from being dismissed/mutated out from under the request) until
    /// `AppEvent::AnswerSubmitted` lands. Cleared on failure so the operator
    /// can retry; on success the whole question is dropped.
    pub submitting: bool,
    /// A legacy/external event omitted its durable tool-call identity. The
    /// modal remains inspectable but cannot submit until `/pending` supplies
    /// the exact CAS guard.
    pub identity_syncing: bool,
}

impl ActiveQuestion {
    // A resize can leave a stale offset beyond the newly rendered content.
    // Clamp before applying the movement so the first Up still moves one line.
    fn scroll_inspector(&mut self, delta: i16) {
        let limit = self.inspect_max_scroll.get();
        self.inspect_scroll = self
            .inspect_scroll
            .min(limit)
            .saturating_add_signed(delta)
            .min(limit);
    }

    fn navigate_inspector(&mut self, action: Option<ActionId>) {
        match action {
            Some(ActionId::NavigateUp) => self.scroll_inspector(-1),
            Some(ActionId::NavigateDown) => self.scroll_inspector(1),
            Some(ActionId::PageUp) => self.scroll_inspector(-5),
            Some(ActionId::PageDown) => self.scroll_inspector(5),
            Some(ActionId::JumpFirst) => self.inspect_scroll = 0,
            Some(ActionId::JumpLast) => self.inspect_scroll = self.inspect_max_scroll.get(),
            _ => {}
        }
    }

    /// Build the modal state from a `GET .../pending` response. Mirrors the
    /// SSE `NeedClarification` handler: no preset options opens straight into
    /// free-text entry instead of an empty option list.
    fn from_pending(
        ui_id: String,
        session_id: String,
        pending: &PendingQuestion,
        draft: String,
    ) -> Self {
        let typed_permission = pending.permission_request.clone().filter(|request| {
            request.session_id == session_id
                && !request.request_generation.trim().is_empty()
                && pending.tool_call_id.as_deref() == Some(request.request_id.as_str())
        });
        let private_eval_display = pending
            .tool_name
            .as_deref()
            .is_some_and(is_browser_eval_tool_name)
            || typed_permission
                .as_ref()
                .is_some_and(|request| is_browser_eval_tool_name(&request.tool_name));
        let kind = match (pending.interaction_kind, typed_permission) {
            (Some(PendingInteractionKind::Permission), Some(mut request)) => {
                request.tool_name = tool_name_for_display(&request.tool_name);
                let mut preview = if private_eval_display {
                    tool_arguments_for_display("browser_eval", "")
                } else {
                    pending
                        .tool_arguments
                        .as_ref()
                        .and_then(|value| serde_json::to_string_pretty(value).ok())
                        .unwrap_or_else(|| "not supplied".to_string())
                };
                const MAX_PREVIEW_CHARS: usize = 16 * 1024;
                let locally_truncated = preview.chars().count() > MAX_PREVIEW_CHARS;
                if locally_truncated {
                    preview = preview.chars().take(MAX_PREVIEW_CHARS).collect();
                    preview.push('…');
                }
                let proposed_file_change = pending
                    .proposed_file_change
                    .as_ref()
                    .and_then(|value| {
                        crate::file_change::FileChangeView::from_proposed_value(
                            &request.tool_name,
                            value,
                        )
                    })
                    .map(Arc::new);
                ActiveQuestionKind::Permission(PermissionQuestion {
                    request,
                    tool_arguments_preview: preview,
                    tool_arguments_truncated: pending.tool_arguments_truncated
                        || locally_truncated,
                    private_eval_display,
                    proposed_file_change,
                    stage: PermissionStage::Decision,
                    matcher_selected: 0,
                    inspect_target: None,
                    reviewed_matcher: None,
                    global_scope_reviewed: false,
                })
            }
            (Some(PendingInteractionKind::Clarification), None) => {
                ActiveQuestionKind::Clarification
            }
            (Some(PendingInteractionKind::Permission), None) => {
                ActiveQuestionKind::PermissionUnavailable {
                    reason: "The server identified a permission request but could not recover its typed contract. Upgrade/restart the server or retry synchronization; legacy answers are disabled."
                        .to_string(),
                }
            }
            (Some(PendingInteractionKind::Clarification), Some(_)) => {
                ActiveQuestionKind::PermissionUnavailable {
                    reason: "The server returned contradictory clarification and permission contracts. Legacy answers are disabled until the server contract is refreshed."
                        .to_string(),
                }
            }
            (None, _) => ActiveQuestionKind::PermissionUnavailable {
                reason: "The server did not explicitly classify this pending interaction. Upgrade the server or retry synchronization; untyped legacy answers are disabled."
                    .to_string(),
            },
        };
        let is_permission = matches!(
            &kind,
            ActiveQuestionKind::Permission(_) | ActiveQuestionKind::PermissionUnavailable { .. }
        );
        let options = if is_permission || private_eval_display {
            Vec::new()
        } else {
            pending.options.clone().unwrap_or_default()
        };
        let allow_custom = !is_permission && !private_eval_display && pending.allow_custom;
        let custom = if options.is_empty() && allow_custom {
            Some(draft.clone())
        } else {
            None
        };
        Self {
            ui_id,
            session_id,
            tool_call_id: pending.tool_call_id.clone(),
            tool_name: pending.tool_name.as_deref().map(tool_name_for_display),
            source: pending.source.clone(),
            kind,
            question: if private_eval_display {
                "Allow browser page JavaScript?".to_string()
            } else {
                pending.question.clone()
            },
            options,
            selected: 0,
            allow_custom,
            custom,
            custom_draft: draft,
            number_entry: None,
            inspecting: false,
            inspect_option: false,
            inspect_scroll: 0,
            inspect_max_scroll: Cell::new(0),
            error: None,
            option_hitboxes: RefCell::new(Vec::new()),
            mouse_pressed_option: None,
            submitting: false,
            identity_syncing: pending.tool_call_id.is_none(),
        }
    }

    fn identity(&self) -> QuestionIdentity {
        if let ActiveQuestionKind::ChildApproval(child) = &self.kind {
            return QuestionIdentity::child(
                child.parent_session_id.clone(),
                child.child_session_id.clone(),
                child.request_id.clone(),
                child.child_attempt,
                child.version,
            );
        }
        if let ActiveQuestionKind::Permission(permission) = &self.kind {
            return QuestionIdentity::permission(
                self.session_id.clone(),
                permission.request.request_id.clone(),
                permission.request.request_generation.clone(),
            );
        }
        QuestionIdentity::new(
            self.session_id.clone(),
            self.tool_call_id.clone(),
            self.question.clone(),
        )
    }

    fn draft_key(&self) -> QuestionDraftKey {
        let legacy = self.tool_call_id.is_none();
        QuestionDraftKey {
            identity: self.identity(),
            fallback_options: if legacy {
                self.options.clone()
            } else {
                Vec::new()
            },
            fallback_allow_custom: legacy && self.allow_custom,
        }
    }

    /// A legacy live event can omit the durable tool-call id while exposing
    /// the rest of the exact question contract.  Let the authoritative
    /// `/pending` snapshot fill in that one missing identity component in
    /// place so an operator's custom draft survives the handshake.  Contract
    /// mismatches still replace the modal instead of carrying input onto a
    /// different question.
    fn can_hydrate_identity_from(&self, incoming: &Self) -> bool {
        let missing_tool_id = self.tool_call_id.is_none()
            && incoming.tool_call_id.is_some()
            && self.session_id == incoming.session_id
            && self.question == incoming.question
            && self.options == incoming.options
            && self.allow_custom == incoming.allow_custom;
        // A generic SSE approval signal carries the provider id but not the
        // authoritative permission generation. While that placeholder is
        // explicitly identity-syncing, hydrate the exact pending snapshot in
        // place so focus and drafts survive. An already-typed question never
        // takes this path, so a later generation with the same id still
        // supersedes it instead of inheriting its local answer state.
        let generic_same_tool_id = self.identity_syncing
            && self.session_id == incoming.session_id
            && self.tool_call_id.is_some()
            && self.tool_call_id == incoming.tool_call_id
            && !matches!(&self.kind, ActiveQuestionKind::ChildApproval(_));
        missing_tool_id || generic_same_tool_id
    }

    fn refresh_contract(&mut self, incoming: Self) {
        let was_identity_syncing = self.identity_syncing;
        self.tool_call_id = incoming.tool_call_id;
        self.tool_name = incoming.tool_name;
        self.source = incoming.source;
        self.kind = match (&self.kind, incoming.kind) {
            (ActiveQuestionKind::Permission(current), ActiveQuestionKind::Permission(mut next))
                if current.request.request_id == next.request.request_id =>
            {
                // A reconnect/conflict refresh can advance the policy revision.
                // Reset the confirmation stage so the operator sees the new
                // authoritative scope/matcher before retrying.
                next.stage = PermissionStage::Decision;
                ActiveQuestionKind::Permission(next)
            }
            (_, next) => next,
        };
        self.question = incoming.question;
        self.options = incoming.options;
        self.option_hitboxes.borrow_mut().clear();
        self.mouse_pressed_option = None;
        self.inspecting = false;
        self.inspect_scroll = 0;
        self.allow_custom = incoming.allow_custom;
        self.identity_syncing = incoming.identity_syncing;
        if was_identity_syncing && !self.identity_syncing {
            self.error = None;
        }
        self.selected = self.selected.min(self.options.len().saturating_sub(1));
        if self.options.is_empty() && self.inspect_option {
            self.inspect_option = false;
            self.inspect_scroll = 0;
        }
        if !self.allow_custom {
            if let Some(draft) = self.custom.take() {
                self.custom_draft = draft;
            }
        } else if self.options.is_empty() && self.custom.is_none() {
            self.custom = Some(std::mem::take(&mut self.custom_draft));
        }
    }

    fn draft(&self) -> &str {
        self.custom.as_deref().unwrap_or(&self.custom_draft)
    }

    fn child_approval(ui_id: String, queued: &QueuedChildApproval) -> Self {
        let record = &queued.record;
        let parent_session_id = record.parent_session_id.clone();
        let child_session_id = record.child_session_id.clone();
        let request_id = record.request_id.clone();
        let tool_name = record.tool_name.clone();
        let permission = record.permission.clone();
        let resource = record.resource.clone();
        let question = format!("Child {child_session_id} requests {permission}");
        Self {
            ui_id,
            session_id: parent_session_id.clone(),
            tool_call_id: Some(request_id.clone()),
            tool_name: Some(tool_name.clone()),
            source: Some("child_approval".to_string()),
            kind: ActiveQuestionKind::ChildApproval(ChildApprovalQuestion {
                parent_session_id,
                child_session_id,
                child_attempt: record.child_attempt,
                request_id,
                version: record.version,
                tool_name,
                permission,
                resource,
                exact_reviewed: false,
            }),
            question,
            options: vec![
                "Approve child action".to_string(),
                "Deny child action".to_string(),
            ],
            selected: 0,
            allow_custom: false,
            custom: None,
            custom_draft: String::new(),
            number_entry: None,
            inspecting: false,
            inspect_option: false,
            inspect_scroll: 0,
            inspect_max_scroll: Cell::new(0),
            error: None,
            option_hitboxes: RefCell::new(Vec::new()),
            mouse_pressed_option: None,
            submitting: false,
            identity_syncing: !queued.authoritative,
        }
    }
}

/// In-place editor for the raw config JSON (opened with `e` on the Config tab).
/// The buffer is a multi-line `TextArea`; on save it must parse as JSON before
/// it is PATCHed to the server.
pub struct ConfigEditor {
    pub textarea: TextArea<'static>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionEditorMode {
    Create,
    Edit { rule_id: String },
    Diagnose,
}

/// Raw JSON is deliberate here: permission rules are typed at the API
/// boundary, while an exact editor avoids hiding less-common matcher variants.
/// Parse/validation errors never close or replace the draft.
pub struct PermissionEditor {
    pub epoch: u64,
    pub mode: PermissionEditorMode,
    pub expected_revision: u64,
    pub textarea: TextArea<'static>,
    pub error: Option<String>,
    pub submitting: bool,
    /// Set only after a 409. The next authoritative policy load rebases the
    /// CAS token while preserving the draft; saving again remains explicit.
    pub refresh_revision_on_load: bool,
}

pub struct PermissionRuleConfirm {
    pub epoch: u64,
    pub mode: PermissionEditorMode,
    pub expected_revision: u64,
    pub rule: DurablePermissionRule,
    pub scroll: u16,
    pub max_scroll: Cell<u16>,
    pub error: Option<String>,
    pub submitting: bool,
}

impl PermissionRuleConfirm {
    pub fn exact_text(&self) -> String {
        serde_json::to_string_pretty(&self.rule)
            .unwrap_or_else(|error| format!("<failed to render exact rule: {error}>"))
    }
}

pub struct PermissionDeleteConfirm {
    pub rule_id: String,
    pub rule: DurablePermissionRule,
    pub expected_revision: u64,
    pub error: Option<String>,
    pub submitting: bool,
}

pub struct PermissionModeConfirm {
    pub epoch: u64,
    pub session_id: String,
    pub from: SessionPermissionMode,
    pub to: SessionPermissionMode,
    pub metadata_version: u64,
    pub error: Option<String>,
    pub submitting: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ModelPickerHitboxKind {
    Model(usize),
    Reasoning(Option<ReasoningEffort>),
    Apply,
}

#[derive(Clone, Debug)]
pub(crate) struct ModelPickerHitbox {
    pub(crate) kind: ModelPickerHitboxKind,
    pub(crate) x: u16,
    pub(crate) y: u16,
    pub(crate) width: u16,
}

impl ModelPickerHitbox {
    pub(crate) fn contains(&self, column: u16, row: u16) -> bool {
        row == self.y && column >= self.x && column < self.x.saturating_add(self.width)
    }
}

/// In-progress execution-profile picker (`Ctrl+O` on the Chat tab). Opens
/// immediately with `loading: true`; catalog capabilities and the active
/// session's versioned profile are fetched together off the event loop.
pub struct ModelPicker {
    pub epoch: u64,
    pub session_id: Option<String>,
    pub metadata_version: Option<u64>,
    pub models: Vec<CatalogModel>,
    pub visible: Vec<usize>,
    pub query: String,
    pub selected: usize,
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Preserve an explicit draft across a conflict-triggered catalog/session
    /// refresh instead of replacing it with the newly-fetched stored value.
    pub reasoning_touched: bool,
    pub loading: bool,
    pub applying: bool,
    pub error: Option<String>,
    pub(crate) hitboxes: RefCell<Vec<ModelPickerHitbox>>,
    pub(crate) mouse_pressed: Option<ModelPickerHitboxKind>,
}

impl ModelPicker {
    pub(crate) fn selected_model(&self) -> Option<&CatalogModel> {
        self.visible
            .get(self.selected)
            .and_then(|index| self.models.get(*index))
    }

    pub(crate) fn selected_supports_reasoning(&self) -> bool {
        self.selected_model()
            .is_some_and(|model| model.capabilities.supports_reasoning)
    }

    fn set_reasoning_effort(&mut self, effort: Option<ReasoningEffort>) {
        if effort.is_none() || self.selected_supports_reasoning() {
            self.reasoning_effort = effort;
            self.reasoning_touched = true;
            self.error = None;
        }
    }

    fn cycle_reasoning_effort(&mut self, delta: i32) {
        // An unsupported model can only resolve an existing override back to
        // provider default. This is deliberate and visible; model navigation
        // never clears the override behind the operator's back.
        if !self.selected_supports_reasoning() {
            self.set_reasoning_effort(None);
            return;
        }
        let choices = [
            None,
            Some(ReasoningEffort::Disabled),
            Some(ReasoningEffort::Low),
            Some(ReasoningEffort::Medium),
            Some(ReasoningEffort::High),
            Some(ReasoningEffort::Xhigh),
            Some(ReasoningEffort::Max),
        ];
        let current = choices
            .iter()
            .position(|candidate| *candidate == self.reasoning_effort)
            .unwrap_or_default();
        let next = if delta < 0 {
            current.saturating_sub(1)
        } else {
            current.saturating_add(1).min(choices.len() - 1)
        };
        self.set_reasoning_effort(choices[next]);
    }

    pub(crate) fn reasoning_label(&self) -> String {
        self.reasoning_effort
            .map(ReasoningEffort::as_str)
            .unwrap_or("provider default")
            .to_string()
    }

    pub(crate) fn hitbox_at(&self, column: u16, row: u16) -> Option<ModelPickerHitboxKind> {
        self.hitboxes
            .borrow()
            .iter()
            .find(|hitbox| hitbox.contains(column, row))
            .map(|hitbox| hitbox.kind.clone())
    }

    fn refresh_filter(&mut self, preserve: Option<(String, String)>) {
        // Keep the catalog's current/recent/provider grouping stable while
        // filtering. `ranked_indices` still supplies fuzzy subsequence
        // matching, but visible rows retain their pre-grouped source order
        // instead of interleaving providers by match score.
        let ranked = ranked_indices(&self.models, &self.query, model_search_text);
        let mut matched = vec![false; self.models.len()];
        for index in ranked {
            if let Some(slot) = matched.get_mut(index) {
                *slot = true;
            }
        }
        self.visible = matched
            .into_iter()
            .enumerate()
            .filter_map(|(index, is_match)| is_match.then_some(index))
            .collect();
        self.selected = preserve
            .and_then(|key| {
                self.visible.iter().position(|index| {
                    self.models
                        .get(*index)
                        .is_some_and(|model| model_key(model) == key)
                })
            })
            .unwrap_or(0)
            .min(self.visible.len().saturating_sub(1));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionPickerIntent {
    Rename,
    Pin(bool),
}

#[derive(Debug)]
pub enum SessionPickerMode {
    Browse,
    Rename {
        session_id: String,
        draft: String,
        /// Title represented by the ETag preparation snapshot. A fresh GET
        /// must reconcile this baseline before its version can authorize the
        /// draft, otherwise a stale list row could silently revert a rename.
        base_title: String,
        draft_dirty: bool,
        metadata_version: Option<u64>,
        loading_version: bool,
        submitting: bool,
        error: Option<String>,
    },
    Pinning {
        session_id: String,
        target: bool,
        loading_version: bool,
        submitting: bool,
        error: Option<String>,
    },
}

impl SessionPickerMode {
    fn matches(&self, session_id: &str, intent: &SessionPickerIntent) -> bool {
        match (self, intent) {
            (Self::Rename { session_id: id, .. }, SessionPickerIntent::Rename) => id == session_id,
            (
                Self::Pinning {
                    session_id: id,
                    target,
                    ..
                },
                SessionPickerIntent::Pin(expected),
            ) => id == session_id && target == expected,
            _ => false,
        }
    }
}

pub struct SessionPicker {
    pub epoch: u64,
    pub sessions: Vec<SessionSummary>,
    pub visible: Vec<usize>,
    pub query: String,
    pub selected: usize,
    /// Once the operator moves or filters the cursor, later lazy pages must
    /// preserve that choice instead of jumping back to the active session.
    pub selection_touched: bool,
    pub loading: bool,
    pub error: Option<String>,
    pub total: usize,
    pub page_limit: usize,
    pub next_offset: Option<usize>,
    pub mode: SessionPickerMode,
    pub(crate) session_rows: SessionRows,
}

impl SessionPicker {
    pub(crate) fn selected_session(&self) -> Option<&SessionSummary> {
        self.visible
            .get(self.selected)
            .and_then(|index| self.sessions.get(*index))
    }

    fn refresh_filter(&mut self, preserve_id: Option<String>) {
        self.visible = ranked_indices(&self.sessions, &self.query, session_search_text);
        self.selected = preserve_id
            .and_then(|id| {
                self.visible.iter().position(|index| {
                    self.sessions
                        .get(*index)
                        .is_some_and(|session| session.id == id)
                })
            })
            .unwrap_or(0)
            .min(self.visible.len().saturating_sub(1));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandPaletteTrigger {
    Slash,
    Global,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CommandPaletteEntry {
    Builtin(ActionId),
    Server(Box<CommandItem>),
}

impl CommandPaletteEntry {
    pub(crate) fn key(&self) -> String {
        match self {
            Self::Builtin(action) => format!("builtin:{}", action.key()),
            Self::Server(command) => format!(
                "server:{}:{}",
                command.command_type.to_lowercase(),
                command.name
            ),
        }
    }

    pub(crate) fn display_name(&self) -> &str {
        match self {
            Self::Builtin(action) => action.label(),
            Self::Server(command) if command.display_name.trim().is_empty() => &command.name,
            Self::Server(command) => &command.display_name,
        }
    }

    pub(crate) fn description(&self) -> &str {
        match self {
            Self::Builtin(action) => action.description(),
            Self::Server(command) => &command.description,
        }
    }

    pub(crate) fn type_label(&self) -> &str {
        match self {
            Self::Builtin(_) => "ui",
            Self::Server(command) => &command.command_type,
        }
    }

    pub(crate) fn source_label(&self) -> &str {
        match self {
            Self::Builtin(_) => "builtin",
            Self::Server(command) => command
                .metadata
                .get("source")
                .and_then(serde_json::Value::as_str)
                .or_else(|| {
                    command
                        .metadata
                        .get("serverId")
                        .and_then(serde_json::Value::as_str)
                })
                .filter(|source| !source.trim().is_empty())
                .unwrap_or("server"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComposerSnapshot {
    lines: Vec<String>,
    cursor: (usize, usize),
    attachments: Vec<ComposerAttachment>,
}

impl ComposerSnapshot {
    fn capture(chat: &ChatState) -> Self {
        Self {
            lines: chat.textarea.lines().to_vec(),
            cursor: chat.textarea.cursor(),
            attachments: chat.composer_attachments.clone(),
        }
    }

    fn still_matches(&self, chat: &ChatState) -> bool {
        self.lines == chat.textarea.lines()
            && self.cursor == chat.textarea.cursor()
            && self.attachments == chat.composer_attachments
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandPaletteHitbox {
    pub index: usize,
    pub x: u16,
    pub y: u16,
    pub width: u16,
    pub height: u16,
}

impl CommandPaletteHitbox {
    fn contains(&self, column: u16, row: u16) -> bool {
        column >= self.x
            && column < self.x.saturating_add(self.width)
            && row >= self.y
            && row < self.y.saturating_add(self.height)
    }
}

pub struct CommandPalette {
    pub epoch: u64,
    pub session_id: Option<String>,
    pub trigger: CommandPaletteTrigger,
    /// Search text without the leading slash. For slash invocation, the first
    /// whitespace-delimited token filters commands and the remainder is kept
    /// as command arguments.
    pub input: String,
    pub entries: Vec<CommandPaletteEntry>,
    pub visible: Vec<usize>,
    pub selected: usize,
    pub loading: bool,
    pub resolving: bool,
    pub resolving_key: Option<String>,
    pub error: Option<String>,
    pub original_composer: ComposerSnapshot,
    pub hitboxes: RefCell<Vec<CommandPaletteHitbox>>,
    pub mouse_pressed_item: Option<usize>,
}

impl CommandPalette {
    fn selected_entry(&self) -> Option<&CommandPaletteEntry> {
        self.visible
            .get(self.selected)
            .and_then(|index| self.entries.get(*index))
    }

    fn search_query(&self) -> &str {
        match self.trigger {
            CommandPaletteTrigger::Slash => slash_input_parts(&self.input).0,
            CommandPaletteTrigger::Global => self.input.as_str(),
        }
    }

    fn arguments(&self) -> &str {
        match self.trigger {
            CommandPaletteTrigger::Slash => slash_input_parts(&self.input).1,
            CommandPaletteTrigger::Global => "",
        }
    }

    fn refresh_filter(&mut self, preserve_key: Option<String>) {
        // A pointer press is tied to the exact rendered result set. Any
        // catalog or query change invalidates those visible indices before a
        // later mouse-up can activate a different command in the same row.
        self.mouse_pressed_item = None;
        self.visible = ranked_indices(&self.entries, self.search_query(), command_search_text);
        self.selected = preserve_key
            .and_then(|key| {
                self.visible.iter().position(|index| {
                    self.entries
                        .get(*index)
                        .is_some_and(|entry| entry.key() == key)
                })
            })
            .unwrap_or(0)
            .min(self.visible.len().saturating_sub(1));
    }
}

fn slash_input_parts(input: &str) -> (&str, &str) {
    let query_end = input
        .char_indices()
        .find_map(|(index, character)| character.is_whitespace().then_some(index))
        .unwrap_or(input.len());
    let arguments = input[query_end..].trim_start_matches(char::is_whitespace);
    (&input[..query_end], arguments)
}

fn command_search_text(entry: &CommandPaletteEntry) -> String {
    match entry {
        CommandPaletteEntry::Builtin(action) => {
            let alias = if *action == ActionId::OpenModelPicker {
                " effort"
            } else {
                ""
            };
            format!(
                "{} {} ui builtin {}{alias}",
                action.label(),
                action.description(),
                action.key()
            )
        }
        CommandPaletteEntry::Server(command) => format!(
            "{} {} {} {} {} {} {} {} {}",
            command.name,
            command.display_name,
            command.description,
            command.command_type,
            command
                .metadata
                .get("source")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            command
                .metadata
                .get("serverId")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            command
                .metadata
                .get("originalName")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            command.category.as_deref().unwrap_or_default(),
            command.tags.as_deref().unwrap_or_default().join(" ")
        ),
    }
}

fn builtin_command_palette_entries() -> Vec<CommandPaletteEntry> {
    ActionId::palette_actions()
        .map(CommandPaletteEntry::Builtin)
        .collect()
}

/// Merge defensively while preserving the server's first-wins order. The
/// server already applies workspace > Project > global > preset > catalog >
/// MCP precedence; keeping the first `(type, name)` prevents a malformed or
/// mixed-version response from undoing that choice in the TUI.
fn merged_command_palette_entries(commands: Vec<CommandItem>) -> Vec<CommandPaletteEntry> {
    let mut entries = builtin_command_palette_entries();
    let mut seen = HashSet::new();
    for command in commands {
        let key = (command.command_type.to_lowercase(), command.name.clone());
        if seen.insert(key) {
            entries.push(CommandPaletteEntry::Server(Box::new(command)));
        }
    }
    entries
}

const MAX_SESSION_PICKER_SESSIONS: usize = 1_000;
const MAX_RECENT_MODELS: usize = 8;
/// Full transcript/editor state is intentionally bounded. The active context
/// lives directly on `App`, so this is the number of additional recent views.
const MAX_SESSION_UI_STATES: usize = 24;
/// Each SSE subscription owns a Tokio task and a bounded channel. Retain a
/// small full-fidelity set; one shared summary poller observes older runs and
/// authoritative history closes content gaps when they are revisited.
const MAX_SESSION_SUBSCRIPTIONS: usize = 8;
const MAX_SSE_EVENTS_PER_TICK: usize = 512;
const MAX_SSE_EVENTS_PER_SUBSCRIPTION: usize = MAX_SSE_EVENTS_PER_TICK / MAX_SESSION_SUBSCRIPTIONS;
const BACKGROUND_STATUS_POLL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const LOOP_CHAT_TIMEOUT: Duration = Duration::from_secs(30);

fn model_key(model: &CatalogModel) -> (String, String) {
    (
        model.reference.provider.clone(),
        model.reference.model.clone(),
    )
}

fn model_search_text(model: &CatalogModel) -> String {
    format!(
        "{} {} {} {} {} {} {} {} {}",
        model.display_name,
        model.provider_display_name,
        model.reference.provider,
        model.reference.model,
        if model.capabilities.supports_tools {
            "tools"
        } else {
            ""
        },
        if model.capabilities.supports_vision {
            "vision"
        } else {
            ""
        },
        if model.capabilities.supports_reasoning {
            "reasoning"
        } else {
            ""
        },
        if model.capabilities.supports_streaming == Some(true) {
            "streaming"
        } else {
            ""
        },
        model
            .source
            .map(CatalogModelSource::label)
            .unwrap_or_default(),
    )
}

fn session_search_text(session: &SessionSummary) -> String {
    let status = if session.is_running {
        "running"
    } else if session.has_pending_question {
        "question awaiting"
    } else {
        session.last_run_status.as_deref().unwrap_or("idle")
    };
    format!(
        "{} {} {} {} {}",
        session.title,
        session.model,
        session.id,
        status,
        if session.pinned { "pinned" } else { "" }
    )
}

fn current_model_key(
    models: &[CatalogModel],
    current_provider: Option<&str>,
    current_model: &str,
) -> Option<(String, String)> {
    if current_model.trim().is_empty() {
        return None;
    }
    if let Some(provider) = current_provider.filter(|provider| !provider.trim().is_empty()) {
        return Some((provider.to_string(), current_model.to_string()));
    }

    // Legacy sessions expose only a bare model id. Treat it as Current only
    // when the catalog maps that id to exactly one provider; duplicate ids are
    // deliberately left unmarked rather than claiming several providers are
    // simultaneously active.
    let mut matches = models
        .iter()
        .filter(|model| model.reference.model == current_model)
        .map(model_key);
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

fn sort_catalog_models(
    models: &mut [CatalogModel],
    current: Option<&(String, String)>,
    recent: &VecDeque<(String, String)>,
) {
    models.sort_by_key(|model| {
        let key = model_key(model);
        let current_rank = usize::from(current != Some(&key));
        let recent_rank = recent
            .iter()
            .position(|candidate| candidate == &key)
            .unwrap_or(usize::MAX);
        (
            current_rank,
            recent_rank,
            model.provider_display_name.to_lowercase(),
            model.display_name.to_lowercase(),
            key,
        )
    });
}

// ── Auto-serve (local `bamboo serve` bootstrap) ──

/// How `App::run`'s startup connectivity check should react when it fails
/// against a loopback URL (see [`is_loopback_url`]); irrelevant for a remote
/// URL, which always just warns regardless of this. Set once from CLI flags
/// (`--auto-serve` / `--no-auto-serve`, mutually exclusive) and consumed by
/// `run` before the main loop starts — nothing later re-reads it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AutoServeMode {
    /// `--auto-serve`: skip the y/n offer and start spawning immediately.
    Auto,
    /// Default: open the [`ServeOffer`] y/n modal.
    Prompt,
    /// `--no-auto-serve`: never offer or spawn; just warn, like a remote URL.
    Off,
}

/// Startup-only "start a local server?" y/n prompt (`AutoServeMode::Prompt`).
/// Exists ONLY before `App::run`'s main loop starts driving any other
/// modal — nothing after startup ever sets it again — which is why it is
/// checked first in `handle_key`'s modal-precedence chain.
pub struct ServeOffer {
    pub url: String,
}

/// The `serve` subcommand's own compiled-in defaults (`bamboo-config`'s
/// `default_port`/`default_bind`). Duplicated here rather than imported —
/// `bamboo-tui` intentionally has no dependency on the server crates (see
/// `Cargo.toml`) — and used only to decide whether the auto-spawned server
/// needs explicit `--port`/`--bind` overrides at all.
const DEFAULT_SERVER_PORT: u16 = 9562;
const DEFAULT_SERVER_BIND: &str = "127.0.0.1";

/// Split an http(s) URL's authority into `(host, port)`. Pure string
/// parsing — no new deps, no DNS resolution. Handles a bracketed IPv6 host
/// (`[::1]:9562`), userinfo (`user:pass@host`), and a missing port (`None`,
/// meaning the server's own default applies).
fn parse_authority(url: &str) -> (String, Option<u16>) {
    let without_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    // Drop any path/query/fragment after the authority.
    let authority = without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or(without_scheme);
    // Drop userinfo, if present.
    let authority = authority
        .rsplit_once('@')
        .map(|(_, host)| host)
        .unwrap_or(authority);

    if let Some(rest) = authority.strip_prefix('[') {
        // Bracketed IPv6: `[::1]:9562` or bare `[::1]`.
        let mut parts = rest.splitn(2, ']');
        let host = parts.next().unwrap_or(rest).to_string();
        let port = parts
            .next()
            .and_then(|tail| tail.strip_prefix(':'))
            .and_then(|p| p.parse().ok());
        (host, port)
    } else {
        match authority.rsplit_once(':') {
            Some((host, port)) => (host.to_string(), port.parse().ok()),
            None => (authority.to_string(), None),
        }
    }
}

/// Whether `url`'s host is loopback (`127.0.0.1`/`127.x.x.x`, `localhost`,
/// `::1` — bracketed or not) — i.e. safe to offer auto-starting a local
/// `bamboo serve` for. A hostname other than the literal `localhost` is
/// never resolved/DNS-checked; this is a syntactic check only, matching
/// `parse_authority`'s no-new-deps string parsing. The `127.x.x.x` case
/// parses `host` as a strict `Ipv4Addr` literal (std, no new dep) rather
/// than `starts_with("127.")` — the latter would also match a non-loopback
/// hostname like `127.0.0.1.evil.example.com`, wrongly offering/auto-
/// starting a local server for what the operator meant as a remote URL.
pub fn is_loopback_url(url: &str) -> bool {
    let (host, _) = parse_authority(url);
    host == "localhost"
        || host == "::1"
        || host
            .parse::<std::net::Ipv4Addr>()
            .is_ok_and(|ip| ip.octets()[0] == 127)
}

/// `bamboo`'s platform binary name, used both by `discover_bamboo_bin` and
/// its tests.
fn bamboo_bin_name() -> &'static str {
    if cfg!(windows) {
        "bamboo.exe"
    } else {
        "bamboo"
    }
}

/// Resolve the `bamboo` binary to spawn for auto-serve, in precedence order:
/// (a) `$BAMBOO_BIN`, if set — even when the path doesn't exist, so a
///     typo'd override fails loudly at spawn time instead of silently
///     falling through to a different binary; (b) a `bamboo`/`bamboo.exe`
///     binary sitting next to the running `bamboo-tui` executable (the
///     layout when both ship together, e.g. bodhi's sidecar bundle); (c) the
///     first `bamboo` found on `$PATH`.
///
/// Takes its inputs as plain parameters instead of reading
/// `std::env`/`std::env::current_exe` itself — the caller
/// (`App::spawn_local_server`) snapshots the environment once, which keeps
/// this function pure and its tests parallel-safe (no process-global env
/// mutation to serialize against).
pub fn discover_bamboo_bin(
    env_override: Option<PathBuf>,
    exe_dir: Option<&Path>,
    path_var: Option<&str>,
) -> Option<PathBuf> {
    if let Some(path) = env_override {
        return Some(path);
    }
    let name = bamboo_bin_name();
    if let Some(dir) = exe_dir {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    if let Some(path_var) = path_var {
        for dir in std::env::split_paths(path_var) {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

// ── Main App ──

/// Everything that must follow a chat session when it moves between the
/// foreground and background. Keeping the existing foreground fields on
/// `App` avoids a broad UI rewrite; switching is a move, not a clone, so
/// textarea cursor state, `Cell`/`RefCell` render caches, modal drafts, and
/// live task handles all remain exact.
struct SessionUiContext {
    chat: ChatState,
    pending_question: Option<ActiveQuestion>,
    dismissed_question: Option<ActiveQuestion>,
    answer_epoch: u64,
    answer_task: Option<tokio::task::JoinHandle<()>>,
    pending_child_approvals: VecDeque<QueuedChildApproval>,
    child_approval_snapshot_epoch: u64,
    child_approval_revision: u64,
    sse_tx: Option<mpsc::Sender<SessionSseEvent>>,
    sse_rx: Option<mpsc::Receiver<SessionSseEvent>>,
    sse_task: Option<tokio::task::JoinHandle<()>>,
    sse_epoch: u64,
    pending_reconcile_epoch: u64,
    sse_ready: Option<watch::Receiver<bool>>,
    stream_disconnected: bool,
    pending_answer_run_started: bool,
    /// A bounded subscription was evicted or exhausted. Reopening this view
    /// must fetch history before attaching again so non-critical SSE gaps are
    /// recovered without appending duplicate partial blocks.
    needs_history_refresh: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionActivityStatus {
    Running,
    Waiting,
    Completed,
    Failed,
    Disconnected,
    Idle,
}

impl SessionActivityStatus {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Waiting => "question",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Disconnected => "reconnect",
            Self::Idle => "idle",
        }
    }

    pub(crate) fn glyph(self) -> &'static str {
        match self {
            Self::Running => "▶",
            Self::Waiting => "?",
            Self::Completed => "✓",
            Self::Failed => "✗",
            Self::Disconnected => "↻",
            Self::Idle => "·",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionActivity {
    pub(crate) session_id: String,
    pub(crate) status: SessionActivityStatus,
    pub(crate) unread: usize,
    pub(crate) active: bool,
}

impl SessionUiContext {
    fn blank(context_id: u64) -> Self {
        Self {
            chat: ChatState::with_context_id(context_id),
            pending_question: None,
            dismissed_question: None,
            answer_epoch: 0,
            answer_task: None,
            pending_child_approvals: VecDeque::new(),
            child_approval_snapshot_epoch: 0,
            child_approval_revision: 0,
            sse_tx: None,
            sse_rx: None,
            sse_task: None,
            sse_epoch: 0,
            pending_reconcile_epoch: 0,
            sse_ready: None,
            stream_disconnected: false,
            pending_answer_run_started: false,
            needs_history_refresh: false,
        }
    }

    fn cache_key(&self) -> String {
        self.chat
            .session_id
            .clone()
            .unwrap_or_else(|| format!("@local:{}", self.chat.context_id))
    }

    fn abort_background_work(&mut self) {
        if let Some(task) = self.sse_task.take() {
            task.abort();
        }
        if let Some(task) = self.answer_task.take() {
            task.abort();
        }
        self.sse_tx = None;
        self.sse_rx = None;
        self.sse_ready = None;
        self.sse_epoch = self.sse_epoch.wrapping_add(1);
        self.pending_reconcile_epoch = self.pending_reconcile_epoch.wrapping_add(1);
    }
}

struct TerminalToolDisplay {
    activity_name: String,
    private_download: bool,
    unresolved_browser: bool,
    typed_known: bool,
}

pub struct App {
    pub running: bool,
    pub tab: Tab,
    pub theme: crate::theme::ThemePalette,
    pub(crate) mermaid_glyphs: MermaidGlyphs,
    pub(crate) terminal_settings: Option<SettingsMenu>,
    pub(crate) workspace_hints: bool,
    pub(crate) keymap: Keymap,
    pending_key_sequence: Option<PendingSequence>,
    routed_action: Option<(ActionContext, ActionId)>,
    pub terminal_width: u16,
    pub terminal_height: u16,
    pub client: BambooClient,
    pub chat: ChatState,
    /// The local launch directory used when the first message creates a session.
    pub(crate) launch_workspace: Option<String>,
    /// Recently visited non-foreground chats, keyed by server session id (or a
    /// temporary local id until the first chat request creates the session).
    session_views: HashMap<String, SessionUiContext>,
    session_view_order: VecDeque<String>,
    next_context_id: u64,
    /// Set only while reducing an event for a cached background session. It
    /// keeps transient foreground status stable and prefixes log notices with
    /// the session that actually produced them.
    routing_background_session: Option<String>,
    /// A single bounded poller observes cached runs whose full event stream
    /// was evicted. It replaces one-task-per-session polling and is guarded by
    /// an epoch so stale summaries cannot overwrite a reattached context.
    background_status_poll_epoch: u64,
    background_status_poll_task: Option<tokio::task::JoinHandle<()>>,
    /// Shared issue-order clock for every endpoint that returns a
    /// `SessionSummary`. The epoch is allocated before spawning the request,
    /// so a slow older response cannot overwrite a newer list/picker/poll.
    summary_observation_epoch: u64,
    pub sessions: SessionsState,
    pub mcp: McpState,
    pub schedules: SchedulesState,
    pub skills: SkillsState,
    pub config: ConfigState,
    /// Short-lived operator feedback. Durable run/permission/connection state
    /// lives in `ChatState::run_status` and is rendered independently.
    pub status_message: String,
    status_message_observed: String,
    status_message_expires_at: Option<Instant>,
    pub connected: bool,
    pub help_visible: bool,
    pub help_scroll: u16,
    pub help_max_scroll: Cell<u16>,
    pub spinner_tick: usize,
    spinner_rendered: Cell<bool>,
    /// Startup-only "start a local server?" y/n offer; see [`ServeOffer`].
    /// Set at most once, by `run`'s initial health check, and cleared by
    /// `handle_serve_offer_key` before anything else can run — see the
    /// modal-precedence doc on `handle_key`.
    pub serve_offer: Option<ServeOffer>,
    /// The `bamboo serve` child this TUI spawned via auto-serve, if any.
    /// Held with `kill_on_drop(true)` so it dies when `App` (and hence this
    /// field) is dropped — the *graceful* death-link, covering a clean quit
    /// or panic-unwind. The *crash-safe* backstop (SIGKILL, force-quit — no
    /// Rust destructor runs at all) is the `--parent-pid <this pid>` flag
    /// passed to the child in `spawn_local_server`, which self-exits when it
    /// notices this process is gone — the same double death-link bodhi's
    /// sidecar uses (`bodhi/src-tauri/src/sidecar.rs`).
    pub spawned_server: Option<Child>,
    /// The agent's pending question (permission gate / clarification). When
    /// `Some`, a modal captures the answer and keystrokes route to it.
    pub pending_question: Option<ActiveQuestion>,
    /// The most recently *dismissed* (Esc'd) pending question, kept around
    /// because dismissing the modal does NOT tell the server to stop
    /// waiting — the run is still blocked on an answer. `Ctrl+Q` restores it
    /// without a round-trip; cleared once answered/resumed or on a fresh
    /// session (`Ctrl+N` / opening a different session).
    pub dismissed_question: Option<ActiveQuestion>,
    /// In-progress new-schedule form (Schedules tab). When `Some`, a modal
    /// captures the fields.
    pub schedule_form: Option<ScheduleForm>,
    pub(crate) schedule_rename: Option<ScheduleRename>,
    rename_update: ScheduleUpdate<String>,
    pub(crate) schedule_cadence: Option<ScheduleCadenceEdit>,
    cadence_update: ScheduleUpdate<ScheduleCadenceValue>,
    pub(crate) schedule_prompt: Option<SchedulePromptEdit>,
    prompt_update: ScheduleUpdate<String>,
    pub(crate) schedule_runs: Option<ScheduleRunsPane>,
    schedule_runs_request_id: u64,
    pub(crate) schedule_sessions: Option<ScheduleSessionsPane>,
    schedule_sessions_request_id: u64,
    schedule_sessions_task: Option<tokio::task::JoinHandle<()>>,
    pub(crate) fence_copy_picker: Option<FenceCopyPicker>,
    /// In-progress raw-JSON config editor (Config tab). When `Some`, a modal
    /// textarea captures all keystrokes.
    pub config_editor: Option<ConfigEditor>,
    pub permission_editor: Option<PermissionEditor>,
    pub permission_rule_confirm: Option<PermissionRuleConfirm>,
    pub permission_delete: Option<PermissionDeleteConfirm>,
    pub permission_mode_confirm: Option<PermissionModeConfirm>,
    /// In-progress model picker (`Ctrl+O`, Chat tab). When `Some`, a modal
    /// captures navigation/apply keystrokes.
    pub model_picker: Option<ModelPicker>,
    /// In-progress contextual session picker (`Ctrl+P`, Chat tab). Unlike the
    /// Sessions management tab, closing this overlay leaves the transcript,
    /// composer draft/cursor, and scroll position untouched.
    pub session_picker: Option<SessionPicker>,
    /// Focusable, relationship-aware view of the active root/child session
    /// graph. It is global overlay state rather than part of a session view;
    /// opening a row closes it before moving the exact cached Chat context.
    pub(crate) subagent_tree: Option<SubagentTreeState>,
    subagent_tree_epoch: u64,
    subagent_tree_task: Option<tokio::task::JoinHandle<()>>,
    /// Read-only task/plan inspector for the active Chat session.
    pub(crate) task_plan: Option<TaskPlanOverlayState>,
    task_plan_epoch: u64,
    task_plan_task: Option<tokio::task::JoinHandle<()>>,
    /// Combined built-in/server command palette (`Ctrl+K` globally or `/` as
    /// the first composer character). It never mutates the composer until a
    /// selection succeeds, so cancellation and every async failure preserve
    /// the exact draft and cursor beneath it.
    pub command_palette: Option<CommandPalette>,
    /// Pending session-delete confirmation (Sessions tab, `d`): `(id, title)`
    /// of the session awaiting `y`/Enter confirm or `n`/Esc cancel. Kept as a
    /// modal (rather than deleting immediately) so a stray `d` can't destroy a
    /// session, and the actual DELETE runs off the event loop like every other
    /// mutation.
    pub pending_delete: Option<(String, String)>,
    /// Pending schedule-delete confirmation (`d` on the Schedules tab):
    /// `(id, name)` awaiting `y`/Enter confirm or `n`/Esc cancel.
    pub pending_schedule_delete: Option<(String, String)>,
    /// Session id whose DELETE request is currently in flight. When it is the
    /// active Chat session, submission stays blocked until the result arrives
    /// so a concurrent chat POST cannot recreate the session being deleted.
    deleting_session_id: Option<String>,
    /// Schedule id whose DELETE request is currently in flight.
    deleting_schedule_id: Option<String>,
    /// Capped scrollback of past status messages so errors/warnings aren't lost
    /// when the single status line is overwritten. Viewed with `Ctrl+L`.
    pub notifications: Vec<Notification>,
    /// Whether the notification-log overlay is open.
    pub notifications_visible: bool,
    /// First notification row shown in the log (newest-first). The renderer
    /// records a bounded maximum so resize and input always stay reachable.
    pub notification_scroll: u16,
    pub notification_max_scroll: Cell<u16>,
    /// Count of warn/error notifications since the log was last opened; shown as
    /// a badge in the status bar.
    pub unseen_alerts: usize,
    /// Monotonic epoch for answer submissions (see
    /// `AppEvent::AnswerSubmitted`): bumped by `submit_answer` when it spawns
    /// the POST (the in-flight task carries a copy) and by
    /// `supersede_pending_answer` whenever the question context changes
    /// underneath it, so a late response for a superseded question is
    /// discarded instead of applied to the wrong question/session.
    answer_epoch: u64,
    /// Tracked answer task so stopping, switching sessions, or superseding a
    /// question cancels the network operation itself.  Ignoring only the late
    /// result is insufficient: a task waiting for SSE readiness could still
    /// POST after the UI already reported the run stopped.
    answer_task: Option<tokio::task::JoinHandle<()>>,
    permission_editor_epoch: u64,
    permission_policy_epoch: u64,
    permission_mode_epoch: u64,
    /// Actionable child approvals are queued independently from the single
    /// visible question modal. Parent questions and concurrent children can
    /// therefore never overwrite one another.
    pending_child_approvals: VecDeque<QueuedChildApproval>,
    child_approval_snapshot_epoch: u64,
    child_approval_revision: u64,
    /// Free-text drafts survive dismissal, session switches, and SSE replay,
    /// keyed by the typed question identity rather than the active tab.
    question_drafts: HashMap<QuestionDraftKey, String>,
    /// Insertion/LRU order for the bounded draft cache. Drafts are useful
    /// across session switches, but must not accumulate for the lifetime of a
    /// long-running TUI process.
    question_draft_order: VecDeque<QuestionDraftKey>,
    /// Latest session whose async resume result is authoritative. An older
    /// request finishing later must not switch the operator back.
    opening_session_id: Option<String>,
    /// Exact generation of `opening_session_id`, including failures. Repeated
    /// opens of the same session must not let request A satisfy request B.
    opening_session_epoch: u64,
    opening_schedule_session: Option<ScheduleSessionOpenOrigin>,
    /// At most one history/summary resume request may exist. Generation
    /// checks protect state; retaining the handle also bounds network tasks.
    opening_session_task: Option<tokio::task::JoinHandle<()>>,
    /// Shared monotonic identity for picker fetches/mutations. Closing and
    /// reopening a picker invalidates every result from the previous overlay.
    picker_epoch: u64,
    model_picker_task: Option<tokio::task::JoinHandle<()>>,
    session_picker_task: Option<tokio::task::JoinHandle<()>>,
    command_palette_epoch: u64,
    command_palette_task: Option<tokio::task::JoinHandle<()>>,
    recent_models: VecDeque<(String, String)>,
    /// Sender into the main event loop, used to post results of background API
    /// calls (so those calls never block the UI thread). Set in [`run`].
    event_tx: Option<mpsc::UnboundedSender<AppEvent>>,
    #[cfg(all(test, target_os = "macos"))]
    next_clipboard_contents: Option<ClipboardContents>,
    sse_tx: Option<mpsc::Sender<SessionSseEvent>>,
    sse_rx: Option<mpsc::Receiver<SessionSseEvent>>,
    sse_task: Option<tokio::task::JoinHandle<()>>,
    /// Monotonic identity for an attached SSE task. Control/data events from a
    /// detached generation are ignored even if they were already queued when
    /// a replacement stream was installed.
    sse_epoch: u64,
    /// Monotonic identity for pending-question reconciliation requests. One
    /// SSE generation can reconnect more than once; a slower earlier GET must
    /// never overwrite a newer authoritative snapshot for the same session
    /// and answer epoch.
    pending_reconcile_epoch: u64,
    /// Handshake state for the current SSE generation. Pending answers wait
    /// until this is true before POSTing because the server may resume the run
    /// before the respond HTTP request returns.
    sse_ready: Option<watch::Receiver<bool>>,
    /// The agent may still be running but its event transport is unavailable.
    /// Kept separate from `chat.streaming` so input stays blocked and partial
    /// output remains intact while the operator can still request Stop.
    pub stream_disconnected: bool,
    /// A new execution generation was observed after the currently-submitting
    /// clarification answer. Its Complete is a real terminal event even if the
    /// respond HTTP result has not yet arrived to clear the local modal.
    pending_answer_run_started: bool,
    active_needs_history_refresh: bool,
}

impl Drop for App {
    fn drop(&mut self) {
        if let Some(task) = self.sse_task.take() {
            task.abort();
        }
        if let Some(task) = self.answer_task.take() {
            task.abort();
        }
        if let Some(task) = self.background_status_poll_task.take() {
            task.abort();
        }
        if let Some(task) = self.opening_session_task.take() {
            task.abort();
        }
        if let Some(task) = self.subagent_tree_task.take() {
            task.abort();
        }
        if let Some(task) = self.task_plan_task.take() {
            task.abort();
        }
        for context in self.session_views.values_mut() {
            context.abort_background_work();
        }
    }
}

/// Move a list selection by `delta` (positive = down, negative = up),
/// clamped to `[0, len-1]` (or `0` when the list is empty). Shared by every
/// list tab's mouse-wheel handling in `App::handle_mouse`.
fn scroll_selection(selected: usize, len: usize, delta: i32) -> usize {
    if len == 0 {
        return 0;
    }
    let next = selected as i64 + delta as i64;
    next.clamp(0, (len - 1) as i64) as usize
}

fn short_session_id(session_id: &str) -> String {
    session_id
        .strip_prefix("@local:")
        .map(|id| format!("draft:{id}"))
        .unwrap_or_else(|| session_id.chars().take(8).collect())
}

fn question_option_at(question: &ActiveQuestion, column: u16, row: u16) -> Option<usize> {
    if question.inspecting || question.custom.is_some() || question.number_entry.is_some() {
        return None;
    }
    question
        .option_hitboxes
        .borrow()
        .iter()
        .find(|hitbox| hitbox.contains(column, row))
        .map(|hitbox| hitbox.index)
}

fn command_palette_item_at(palette: &CommandPalette, column: u16, row: u16) -> Option<usize> {
    palette
        .hitboxes
        .borrow()
        .iter()
        .find(|hitbox| hitbox.contains(column, row))
        .map(|hitbox| hitbox.index)
}

/// Copy text through the terminal-standard OSC 52 clipboard sequence. The
/// payload is base64 encoded, so arbitrary Unicode and line breaks remain
/// exact and never terminate the control sequence early.
fn copy_via_osc52(value: &str) -> std::io::Result<()> {
    let encoded = BASE64_STANDARD.encode(value.as_bytes());
    let mut stdout = std::io::stdout().lock();
    write!(stdout, "\x1b]52;c;{encoded}\x07")?;
    stdout.flush()
}

impl App {
    pub fn new(client: BambooClient) -> Self {
        Self {
            running: true,
            tab: Tab::Chat,
            theme: crate::theme::ThemePalette::TrueColor,
            mermaid_glyphs: MermaidGlyphs::default(),
            terminal_settings: None,
            workspace_hints: true,
            keymap: Keymap::default(),
            pending_key_sequence: None,
            routed_action: None,
            terminal_width: u16::MAX,
            terminal_height: u16::MAX,
            client,
            chat: ChatState::with_context_id(1),
            launch_workspace: None,
            session_views: HashMap::new(),
            session_view_order: VecDeque::new(),
            next_context_id: 1,
            routing_background_session: None,
            background_status_poll_epoch: 0,
            background_status_poll_task: None,
            summary_observation_epoch: 0,
            sessions: SessionsState::new(),
            mcp: McpState::new(),
            schedules: SchedulesState::new(),
            skills: SkillsState::new(),
            config: ConfigState::new(),
            status_message: String::new(),
            status_message_observed: String::new(),
            status_message_expires_at: None,
            connected: false,
            help_visible: false,
            help_scroll: 0,
            help_max_scroll: Cell::new(0),
            spinner_tick: 0,
            spinner_rendered: Cell::new(false),
            serve_offer: None,
            spawned_server: None,
            pending_question: None,
            dismissed_question: None,
            schedule_form: None,
            schedule_rename: None,
            rename_update: ScheduleUpdate::new(),
            schedule_cadence: None,
            cadence_update: ScheduleUpdate::new(),
            schedule_prompt: None,
            prompt_update: ScheduleUpdate::new(),
            schedule_runs: None,
            schedule_runs_request_id: 0,
            schedule_sessions: None,
            schedule_sessions_request_id: 0,
            schedule_sessions_task: None,
            fence_copy_picker: None,
            config_editor: None,
            permission_editor: None,
            permission_rule_confirm: None,
            permission_delete: None,
            permission_mode_confirm: None,
            model_picker: None,
            session_picker: None,
            subagent_tree: None,
            subagent_tree_epoch: 0,
            subagent_tree_task: None,
            task_plan: None,
            task_plan_epoch: 0,
            task_plan_task: None,
            command_palette: None,
            pending_delete: None,
            pending_schedule_delete: None,
            deleting_session_id: None,
            deleting_schedule_id: None,
            notifications: Vec::new(),
            notifications_visible: false,
            notification_scroll: 0,
            notification_max_scroll: Cell::new(0),
            unseen_alerts: 0,
            answer_epoch: 0,
            answer_task: None,
            permission_editor_epoch: 0,
            permission_policy_epoch: 0,
            permission_mode_epoch: 0,
            pending_child_approvals: VecDeque::new(),
            child_approval_snapshot_epoch: 0,
            child_approval_revision: 0,
            question_drafts: HashMap::new(),
            question_draft_order: VecDeque::new(),
            opening_session_id: None,
            opening_session_epoch: 0,
            opening_schedule_session: None,
            opening_session_task: None,
            picker_epoch: 0,
            model_picker_task: None,
            session_picker_task: None,
            command_palette_epoch: 0,
            command_palette_task: None,
            recent_models: VecDeque::new(),
            event_tx: None,
            #[cfg(all(test, target_os = "macos"))]
            next_clipboard_contents: None,
            sse_tx: None,
            sse_rx: None,
            sse_task: None,
            sse_epoch: 0,
            pending_reconcile_epoch: 0,
            sse_ready: None,
            stream_disconnected: false,
            pending_answer_run_started: false,
            active_needs_history_refresh: false,
        }
    }

    fn allocate_context_id(&mut self) -> u64 {
        self.next_context_id = self.next_context_id.wrapping_add(1).max(1);
        self.next_context_id
    }

    fn next_summary_observation_epoch(&mut self) -> u64 {
        self.summary_observation_epoch = self.summary_observation_epoch.wrapping_add(1).max(1);
        self.summary_observation_epoch
    }

    fn cancel_opening_session(&mut self) {
        if let Some(task) = self.opening_session_task.take() {
            task.abort();
        }
        self.opening_session_id = None;
        self.opening_schedule_session = None;
    }

    fn take_active_context(&mut self) -> SessionUiContext {
        SessionUiContext {
            chat: std::mem::replace(&mut self.chat, ChatState::with_context_id(0)),
            pending_question: self.pending_question.take(),
            dismissed_question: self.dismissed_question.take(),
            answer_epoch: std::mem::take(&mut self.answer_epoch),
            answer_task: self.answer_task.take(),
            pending_child_approvals: std::mem::take(&mut self.pending_child_approvals),
            child_approval_snapshot_epoch: std::mem::take(&mut self.child_approval_snapshot_epoch),
            child_approval_revision: std::mem::take(&mut self.child_approval_revision),
            sse_tx: self.sse_tx.take(),
            sse_rx: self.sse_rx.take(),
            sse_task: self.sse_task.take(),
            sse_epoch: std::mem::take(&mut self.sse_epoch),
            pending_reconcile_epoch: std::mem::take(&mut self.pending_reconcile_epoch),
            sse_ready: self.sse_ready.take(),
            stream_disconnected: std::mem::take(&mut self.stream_disconnected),
            pending_answer_run_started: std::mem::take(&mut self.pending_answer_run_started),
            needs_history_refresh: std::mem::take(&mut self.active_needs_history_refresh),
        }
    }

    fn install_active_context(&mut self, context: SessionUiContext) {
        self.chat = context.chat;
        self.pending_question = context.pending_question;
        self.dismissed_question = context.dismissed_question;
        self.answer_epoch = context.answer_epoch;
        self.answer_task = context.answer_task;
        self.pending_child_approvals = context.pending_child_approvals;
        self.child_approval_snapshot_epoch = context.child_approval_snapshot_epoch;
        self.child_approval_revision = context.child_approval_revision;
        self.sse_tx = context.sse_tx;
        self.sse_rx = context.sse_rx;
        self.sse_task = context.sse_task;
        self.sse_epoch = context.sse_epoch;
        self.pending_reconcile_epoch = context.pending_reconcile_epoch;
        self.sse_ready = context.sse_ready;
        self.stream_disconnected = context.stream_disconnected;
        self.pending_answer_run_started = context.pending_answer_run_started;
        self.active_needs_history_refresh = context.needs_history_refresh;
        apply_textarea_palette(&mut self.chat.textarea, self.theme);
    }

    fn active_context_is_meaningful(&self) -> bool {
        self.chat.session_id.is_some() || self.chat.streaming || self.pending_question.is_some()
    }

    fn cache_context(&mut self, context: SessionUiContext) {
        let key = context.cache_key();
        if let Some(mut replaced) = self.session_views.remove(&key) {
            replaced.abort_background_work();
        }
        self.session_view_order.retain(|existing| existing != &key);
        self.session_view_order.push_back(key.clone());
        self.session_views.insert(key, context);

        while self.session_views.len() > MAX_SESSION_UI_STATES {
            let Some(oldest) = self.session_view_order.pop_front() else {
                break;
            };
            if let Some(mut evicted) = self.session_views.remove(&oldest) {
                evicted.abort_background_work();
            }
        }
        self.enforce_subscription_limit();
    }

    fn park_active_context(&mut self) {
        let meaningful = self.active_context_is_meaningful();
        let mut context = self.take_active_context();
        if meaningful {
            self.cache_context(context);
        } else {
            context.abort_background_work();
        }
    }

    fn take_cached_session(&mut self, session_id: &str) -> Option<SessionUiContext> {
        self.session_view_order
            .retain(|existing| existing != session_id);
        self.session_views.remove(session_id)
    }

    fn cached_key_for_context(&self, context_id: u64) -> Option<String> {
        self.session_views
            .iter()
            .find_map(|(key, context)| (context.chat.context_id == context_id).then(|| key.clone()))
    }

    fn context_id_for_session(&self, session_id: &str) -> Option<u64> {
        if self.chat.session_id.as_deref() == Some(session_id) {
            return Some(self.chat.context_id);
        }
        self.session_views
            .get(session_id)
            .map(|context| context.chat.context_id)
    }

    fn take_cached_context_id(&mut self, context_id: u64) -> Option<SessionUiContext> {
        let key = self.cached_key_for_context(context_id)?;
        self.session_view_order.retain(|existing| existing != &key);
        self.session_views.remove(&key)
    }

    fn enforce_subscription_limit(&mut self) {
        let mut subscriptions = usize::from(self.sse_task.is_some())
            + self
                .session_views
                .values()
                .filter(|context| context.sse_task.is_some())
                .count();
        if subscriptions <= MAX_SESSION_SUBSCRIPTIONS {
            return;
        }
        let oldest = self.session_view_order.iter().cloned().collect::<Vec<_>>();
        for key in oldest {
            if subscriptions <= MAX_SESSION_SUBSCRIPTIONS {
                break;
            }
            let Some(context) = self.session_views.get_mut(&key) else {
                continue;
            };
            let Some(task) = context.sse_task.take() else {
                continue;
            };
            task.abort();
            context.sse_tx = None;
            context.sse_rx = None;
            context.sse_ready = None;
            context.sse_epoch = context.sse_epoch.wrapping_add(1);
            context.pending_reconcile_epoch = context.pending_reconcile_epoch.wrapping_add(1);
            context.stream_disconnected =
                context.chat.streaming || context.chat.parent_terminal_pending;
            if context.stream_disconnected {
                context.chat.run_status.connection = ConnectionStatus::Offline;
            }
            context.needs_history_refresh = true;
            subscriptions -= 1;
        }
    }

    fn prepare_visible_session_switch(&mut self) {
        self.terminal_settings = None;
        self.fence_copy_picker = None;
        self.close_schedule_sessions();
        self.schedule_rename = None;
        self.schedule_cadence = None;
        self.schedule_prompt = None;
        self.chat.pressed_block = None;
        self.chat.pressed_attachment_remove = None;
        self.invalidate_permission_mode_context();
        if self.session_picker.is_some() {
            self.pending_delete = None;
        }
        self.close_subagent_tree();
        self.close_task_plan();
        self.cancel_task_plan_refresh();
        self.close_session_picker();
        self.close_model_picker();
        self.close_command_palette();
    }

    /// Fast path for a recent session whose transcript and live subscription
    /// are still resident. A context marked stale deliberately falls back to
    /// `resume_session` so history closes any SSE gap before it is displayed.
    fn activate_cached_session(&mut self, session_id: &str) -> bool {
        if self.chat.session_id.as_deref() == Some(session_id)
            && self.chat.history_loaded
            && !self.active_needs_history_refresh
        {
            self.chat.background_unread = 0;
            self.schedule_rename = None;
            self.schedule_cadence = None;
            self.schedule_prompt = None;
            self.set_tab(Tab::Chat);
            self.status_message = "Session already active".to_string();
            self.discover_active_loop();
            return true;
        }
        let Some(context) = self.take_cached_session(session_id) else {
            return false;
        };
        if context.needs_history_refresh {
            self.cache_context(context);
            return false;
        }
        self.prepare_visible_session_switch();
        self.park_active_context();
        self.install_active_context(context);
        self.chat.background_unread = 0;
        self.set_tab(Tab::Chat);
        self.status_message = if self.pending_question.is_some() {
            "Switched session — waiting for a decision".to_string()
        } else if self.chat.streaming {
            "Switched session — streaming".to_string()
        } else {
            "Switched session".to_string()
        };
        self.discover_active_loop();
        true
    }

    fn activity_from_parts(
        chat: &ChatState,
        pending_question: bool,
        stream_disconnected: bool,
        active: bool,
        fallback_key: Option<&str>,
    ) -> Option<SessionActivity> {
        if chat.session_id.is_none()
            && !chat.streaming
            && chat.messages.is_empty()
            && chat.current_response.is_empty()
            && chat.current_tool_calls.is_empty()
            && chat.current_reasoning.is_empty()
            && chat.current_terminal_status.is_none()
            && chat.background_unread == 0
            && chat.textarea.lines().iter().all(String::is_empty)
        {
            return None;
        }
        let session_id = chat
            .session_id
            .clone()
            .or_else(|| fallback_key.map(str::to_string))?;
        let terminal = chat.current_terminal_status.as_deref().or_else(|| {
            chat.messages
                .iter()
                .rev()
                .find_map(|message| message.terminal_status.as_deref())
        });
        let status = if pending_question {
            SessionActivityStatus::Waiting
        } else if let Some(observed) = chat.observed_activity {
            observed
        } else if stream_disconnected && (chat.streaming || chat.parent_terminal_pending) {
            SessionActivityStatus::Disconnected
        } else if chat.streaming || chat.parent_terminal_pending {
            SessionActivityStatus::Running
        } else if terminal.is_some_and(|status| {
            let status = status.to_ascii_lowercase();
            status.contains("error") || status.contains("fail")
        }) {
            SessionActivityStatus::Failed
        } else if terminal.is_some() {
            SessionActivityStatus::Completed
        } else {
            SessionActivityStatus::Idle
        };
        Some(SessionActivity {
            session_id,
            status,
            unread: chat.background_unread,
            active,
        })
    }

    fn activity_from_summary(summary: &SessionSummary) -> SessionActivityStatus {
        if summary.has_pending_question {
            SessionActivityStatus::Waiting
        } else if summary.is_running || summary.running_child_count > 0 {
            SessionActivityStatus::Running
        } else if summary.last_run_status.as_deref().is_some_and(|status| {
            let status = status.to_ascii_lowercase();
            status.contains("error") || status.contains("fail")
        }) {
            SessionActivityStatus::Failed
        } else if summary.last_run_status.is_some() {
            SessionActivityStatus::Completed
        } else {
            SessionActivityStatus::Idle
        }
    }

    /// Install a summary only when its request was issued after every summary
    /// already seen by this cached context. Server `updated_at` alone cannot
    /// order runner-backed fields such as `is_running` and
    /// `running_child_count`, so all summary-producing requests share a local
    /// observation epoch allocated before they are spawned.
    fn apply_summary_to_cached_context(
        context: &mut SessionUiContext,
        summary: &SessionSummary,
        observation_epoch: u64,
    ) -> Option<SessionActivityStatus> {
        if context.sse_task.is_some()
            || observation_epoch <= context.chat.latest_summary_observation_epoch
        {
            return None;
        }
        context.chat.latest_summary_observation_epoch = observation_epoch;
        if !summary.has_pending_question
            && (context.pending_question.is_some()
                || context.dismissed_question.is_some()
                || context.answer_task.is_some())
        {
            context.answer_epoch = context.answer_epoch.wrapping_add(1);
            if let Some(task) = context.answer_task.take() {
                task.abort();
            }
            context.pending_question = None;
            context.dismissed_question = None;
            context.pending_answer_run_started = false;
        }

        let status = Self::activity_from_summary(summary);
        context.chat.observed_activity = Some(status);
        context.chat.streaming = summary.is_running || summary.has_pending_question;
        context.chat.parent_terminal_pending =
            !summary.is_running && summary.running_child_count > 0;
        context.chat.current_terminal_status = summary.last_run_status.clone();
        context.chat.model.clone_from(&summary.model);
        context.chat.provider = summary
            .model_ref
            .as_ref()
            .map(|model_ref| model_ref.provider.clone())
            .or_else(|| summary.provider.clone());
        context.chat.reasoning_effort = summary.reasoning_effort;
        context
            .chat
            .parent_session_id
            .clone_from(&summary.parent_session_id);
        context.chat.project_id.clone_from(&summary.project_id);
        context.chat.permission_mode = summary.permission_mode;
        context.chat.bypass_permissions = summary.bypass_permissions;
        context.chat.run_status.restore_summary(
            summary.is_running,
            summary.has_pending_question,
            summary.last_run_status.as_deref(),
        );
        context.stream_disconnected = false;
        // A lightweight summary proves status, not transcript contents.
        context.needs_history_refresh = true;
        Some(status)
    }

    fn observe_cached_summaries(&mut self, summaries: &[SessionSummary], observation_epoch: u64) {
        let mut notices = Vec::new();
        for summary in summaries {
            if let Some(context) = self.session_views.get_mut(&summary.id) {
                let previous = Self::activity_from_parts(
                    &context.chat,
                    context.pending_question.is_some() || context.dismissed_question.is_some(),
                    context.stream_disconnected,
                    false,
                    Some(&summary.id),
                )
                .map(|activity| activity.status)
                .unwrap_or(SessionActivityStatus::Idle);
                let Some(status) =
                    Self::apply_summary_to_cached_context(context, summary, observation_epoch)
                else {
                    continue;
                };
                if status != previous {
                    if let Some((level, text)) = Self::background_transition_notice(status) {
                        context.chat.background_unread =
                            context.chat.background_unread.saturating_add(1);
                        notices.push((summary.id.clone(), level, text));
                    }
                }
            }
        }
        for (session_id, level, text) in notices {
            self.notify_background_session(&session_id, level, text);
        }
    }

    fn background_transition_notice(
        status: SessionActivityStatus,
    ) -> Option<(NoticeLevel, &'static str)> {
        match status {
            SessionActivityStatus::Running => Some((
                NoticeLevel::Info,
                "Background run continues (status monitoring restored)",
            )),
            SessionActivityStatus::Waiting => Some((
                NoticeLevel::Warn,
                "Background session is waiting for a decision",
            )),
            SessionActivityStatus::Completed => {
                Some((NoticeLevel::Info, "Background run completed"))
            }
            SessionActivityStatus::Failed => Some((NoticeLevel::Error, "Background run failed")),
            SessionActivityStatus::Disconnected | SessionActivityStatus::Idle => None,
        }
    }

    pub(crate) fn session_activity(&self, session_id: &str) -> Option<SessionActivity> {
        if self.chat.session_id.as_deref() == Some(session_id) {
            return Self::activity_from_parts(
                &self.chat,
                self.pending_question.is_some() || self.dismissed_question.is_some(),
                self.stream_disconnected,
                true,
                Some(session_id),
            );
        }
        let context = self.session_views.get(session_id)?;
        Self::activity_from_parts(
            &context.chat,
            context.pending_question.is_some() || context.dismissed_question.is_some(),
            context.stream_disconnected,
            false,
            Some(session_id),
        )
    }

    pub(crate) fn session_activity_for_summary(
        &self,
        summary: &SessionSummary,
    ) -> Option<SessionActivity> {
        let mut activity = self.session_activity(&summary.id)?;
        let has_no_live_subscription = if activity.active {
            self.sse_task.is_none()
        } else {
            self.session_views
                .get(&summary.id)
                .is_some_and(|context| context.sse_task.is_none())
        };
        if has_no_live_subscription {
            // A freshly fetched Sessions/picker row is more authoritative
            // than disconnected or last-polled state when there is no live
            // SSE, including for the foreground session.
            activity.status = Self::activity_from_summary(summary);
        }
        Some(activity)
    }

    pub(crate) fn session_strip_activities(&self) -> Vec<SessionActivity> {
        let mut activities = Vec::new();
        let active_key = format!("@local:{}", self.chat.context_id);
        if let Some(active) = Self::activity_from_parts(
            &self.chat,
            self.pending_question.is_some() || self.dismissed_question.is_some(),
            self.stream_disconnected,
            true,
            Some(&active_key),
        ) {
            activities.push(active);
        }
        for key in self.session_view_order.iter().rev() {
            let Some(context) = self.session_views.get(key) else {
                continue;
            };
            let Some(activity) = Self::activity_from_parts(
                &context.chat,
                context.pending_question.is_some() || context.dismissed_question.is_some(),
                context.stream_disconnected,
                false,
                Some(key),
            ) else {
                continue;
            };
            if activity.status != SessionActivityStatus::Idle || activity.unread > 0 {
                activities.push(activity);
            }
            if activities.len() >= MAX_SESSION_SUBSCRIPTIONS {
                break;
            }
        }
        activities
    }

    pub(crate) fn active_run_phase(&self) -> RunPhase {
        let question = self
            .pending_question
            .as_ref()
            .or(self.dismissed_question.as_ref());
        match question.map(|question| &question.kind) {
            Some(ActiveQuestionKind::Clarification) => RunPhase::WaitingForInput,
            Some(
                ActiveQuestionKind::Permission(_)
                | ActiveQuestionKind::PermissionUnavailable { .. }
                | ActiveQuestionKind::ChildApproval(_),
            ) => RunPhase::WaitingForPermission,
            None => self.chat.run_status.phase,
        }
    }

    /// Resolve connection state from the per-session stream rather than the
    /// global health bit alone. The SSE readiness watch flips false while its
    /// retry loop is active, so reconnecting is visible even before another
    /// parsed event reaches the reducer.
    pub(crate) fn active_connection_status(&self) -> ConnectionStatus {
        if self.sse_task.is_some() {
            let ready = self.sse_ready.as_ref().is_some_and(|ready| *ready.borrow());
            if ready {
                return ConnectionStatus::Online;
            }
            return if self.chat.run_status.connection == ConnectionStatus::Online {
                ConnectionStatus::Reconnecting
            } else {
                ConnectionStatus::Connecting
            };
        }
        if self.stream_disconnected {
            ConnectionStatus::Offline
        } else if self.connected {
            ConnectionStatus::Online
        } else {
            ConnectionStatus::Offline
        }
    }

    /// Select the semantic palette and apply it to stateful third-party
    /// widgets whose styles are stored rather than resolved during render.
    pub fn set_theme(&mut self, palette: crate::theme::ThemePalette) {
        self.theme = palette;
        apply_textarea_palette(&mut self.chat.textarea, palette);
        if let Some(editor) = self.schedule_prompt.as_mut() {
            apply_textarea_palette(&mut editor.textarea, palette);
        }
        if let Some(editor) = self.config_editor.as_mut() {
            apply_textarea_palette(&mut editor.textarea, palette);
        }
        if let Some(editor) = self.permission_editor.as_mut() {
            apply_textarea_palette(&mut editor.textarea, palette);
        }
    }

    pub(crate) fn set_keymap(&mut self, keymap: Keymap, warning: Option<String>) {
        self.keymap = keymap;
        self.pending_key_sequence = None;
        let placeholder = self.chat_placeholder();
        self.chat.textarea.set_placeholder_text(placeholder);
        if let Some(warning) = warning {
            self.notify(NoticeLevel::Warn, warning);
        }
    }

    pub(crate) fn key_hint(&self, context: ActionContext, action: ActionId) -> String {
        self.keymap.hint(context, action)
    }

    pub(crate) fn primary_key_hint(&self, context: ActionContext, action: ActionId) -> String {
        self.key_hint(context, action)
            .split('/')
            .next()
            .unwrap_or("unbound")
            .to_string()
    }

    pub(crate) fn action_key_phrase(
        &self,
        context: ActionContext,
        action: ActionId,
        verb: &str,
    ) -> String {
        let hint = self.key_hint(context, action);
        if hint == "unbound" {
            format!("{} is unbound", action.label())
        } else {
            format!("{hint} {verb}")
        }
    }

    pub(crate) fn help_entries(&self) -> Vec<HelpEntry> {
        self.keymap.help_entries()
    }

    pub(crate) fn action_hint(&self, action: ActionId) -> Option<String> {
        self.keymap.action_hint(action)
    }

    fn chat_placeholder(&self) -> String {
        chat_placeholder_for(&self.keymap)
    }

    pub async fn run(
        &mut self,
        terminal: &mut Terminal<CrosstermBackend<std::io::Stdout>>,
        auto_serve_mode: AutoServeMode,
    ) -> Result<()> {
        let (event_tx, mut event_rx) = mpsc::unbounded_channel::<AppEvent>();
        // Keep a sender so background API tasks can post their results back.
        // Set BEFORE the initial health check below: for `AutoServeMode::Auto`
        // that check may call `spawn_local_server`, which needs this sender to
        // post its health-poll waiter's result back as `LocalServerReady`.
        self.event_tx = Some(event_tx.clone());
        let workspace_wake = Arc::new(tokio::sync::Notify::new());
        let mut workspace = Workspace::new(self, event_tx.clone(), workspace_wake.clone())?;

        self.connected = self.client.health().await.unwrap_or(false);
        if self.connected {
            self.status_message = "Connected".to_string();
        } else {
            let url = self.client.base_url.clone();
            match (is_loopback_url(&url), auto_serve_mode) {
                (true, AutoServeMode::Auto) => self.spawn_local_server(),
                (true, AutoServeMode::Prompt) => {
                    self.open_serve_offer(url);
                }
                // Loopback but auto-serve explicitly disabled, or a remote URL
                // (never auto-started regardless of flags): keep the previous
                // "just warn" behavior, improved to name the URL.
                (true, AutoServeMode::Off) | (false, _) => {
                    self.notify(
                        NoticeLevel::Warn,
                        format!("Cannot connect to server at {url}"),
                    );
                }
            }
        }

        // Kick off the initial tab's data load without blocking startup.
        self.load_tab_data();

        // `--session-id` on the command line: resume it the same way `Enter`
        // on the Sessions tab does (history replay + live reattach + pending
        // question recovery), not a bespoke startup-only path.
        if let Some(session_id) = self.chat.session_id.clone() {
            self.resume_session(session_id);
        }

        // Spawn crossterm event reader.
        let tx = event_tx.clone();
        tokio::spawn(async move {
            let mut reader = EventStream::new();
            while let Some(event) = reader.next().await {
                match event {
                    Ok(Event::Key(key))
                        if key.kind != KeyEventKind::Release
                            && tx.send(AppEvent::Key(key)).is_err() =>
                    {
                        break;
                    }
                    Ok(Event::Mouse(mouse)) if tx.send(AppEvent::Mouse(mouse)).is_err() => {
                        break;
                    }
                    Ok(Event::Paste(text)) => {
                        if tx.send(AppEvent::Paste(text)).is_err() {
                            break;
                        }
                    }
                    Ok(Event::Resize(width, height))
                        if tx.send(AppEvent::Resize(width, height)).is_err() =>
                    {
                        break;
                    }
                    _ => {}
                }
            }
        });

        // Keep polling cached session streams and deadlines during quiet runs.
        // A tick alone does not require transcript layout.
        let mut redraw_interval = tokio::time::interval(Duration::from_millis(120));
        redraw_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut background_status_interval =
            tokio::time::interval(std::time::Duration::from_secs(2));
        background_status_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        // Main event loop.
        let mut bracketed_paste = false;
        let mut changed = true;
        while self.running {
            let size = terminal.size()?;
            changed |= (self.terminal_width, self.terminal_height) != (size.width, size.height);
            self.terminal_width = size.width;
            self.terminal_height = size.height;
            if self.prepare_frame(Instant::now(), changed) {
                let wants_paste = self.wants_bracketed_paste();
                if wants_paste != bracketed_paste {
                    let result = if wants_paste {
                        crossterm::execute!(terminal.backend_mut(), EnableBracketedPaste)
                    } else {
                        crossterm::execute!(terminal.backend_mut(), DisableBracketedPaste)
                    };
                    if let Err(error) = result {
                        if error.kind() != std::io::ErrorKind::Unsupported {
                            return Err(error.into());
                        }
                    }
                    bracketed_paste = wants_paste;
                }
                terminal.draw(|frame| workspace.render(frame, self))?;
                workspace.check_error()?;
            }

            changed = tokio::select! {
                event = event_rx.recv() => {
                    match event {
                        Some(AppEvent::Mouse(mouse))
                            if self.workspace_controls_enabled() && workspace.handle_mouse(mouse) => {}
                        Some(event) => self.handle_event(event).await?,
                        None => break,
                    }
                    true
                }
                _ = workspace_wake.notified() => true,
                sse_event = async {
                    if let Some(rx) = &mut self.sse_rx {
                        rx.recv().await
                    } else {
                        std::future::pending().await
                    }
                } => {
                    if let Some(event) = sse_event {
                        if let Err(e) = self.handle_session_sse_event(event) {
                            self.notify(NoticeLevel::Error, format!("SSE error: {e}"));
                        }
                    } else {
                        // A closed channel would otherwise stay immediately ready.
                        self.sse_rx = None;
                    }
                    true
                }
                _ = redraw_interval.tick() => false,
                _ = background_status_interval.tick() => {
                    self.refresh_evicted_session_statuses();
                    self.poll_active_loop_watch();
                    // These views show relative ages or time-sensitive options.
                    self.subagent_tree.is_some() || self.tab == Tab::Schedules || self.schedule_form.is_some()
                }
            };
        }

        Ok(())
    }

    pub(crate) fn spinner(&self) -> &'static str {
        use crate::theme::BRAILLE_SPINNER;
        self.spinner_rendered.set(true);
        BRAILLE_SPINNER[self.spinner_tick % BRAILLE_SPINNER.len()]
    }

    fn prepare_frame(&mut self, now: Instant, mut changed: bool) -> bool {
        if let Some(message) = self.keymap.expire(&mut self.pending_key_sequence, now) {
            self.status_message = message;
            changed = true;
        }
        changed |= self.refresh_transient_status(now);
        changed |= self.poll_sse();
        // Reconnects can change the HUD before any session event arrives.
        if let Some(ready) = &mut self.sse_ready {
            changed |= ready.borrow_and_update().has_changed();
        }
        // Let the previous frame request animation, without walking the history
        // to rediscover active tools and children on every idle tick.
        changed |= self.spinner_rendered.replace(false);
        if changed {
            self.spinner_tick = self.spinner_tick.wrapping_add(1);
        }
        changed
    }

    fn open_serve_offer(&mut self, url: String) {
        let confirm =
            self.action_key_phrase(ActionContext::ServeOffer, ActionId::Confirm, "starts");
        let reject = self.action_key_phrase(ActionContext::ServeOffer, ActionId::Reject, "skips");
        self.status_message = format!(
            "Bamboo server is not reachable at {url}. Start a local server? ({confirm}; {reject})"
        );
        self.serve_offer = Some(ServeOffer { url });
    }

    fn poll_sse(&mut self) -> bool {
        let mut events: Vec<SessionSseEvent> = if let Some(rx) = &mut self.sse_rx {
            std::iter::from_fn(|| rx.try_recv().ok())
                .take(MAX_SSE_EVENTS_PER_SUBSCRIPTION)
                .collect()
        } else {
            Vec::new()
        };
        // Use the explicit LRU order rather than randomized HashMap iteration.
        // Event arrival order therefore produces the same subsequent eviction
        // choice in every process.
        let ordered_keys = self.session_view_order.iter().cloned().collect::<Vec<_>>();
        for key in ordered_keys {
            if let Some(rx) = self
                .session_views
                .get_mut(&key)
                .and_then(|context| context.sse_rx.as_mut())
            {
                events.extend(
                    std::iter::from_fn(|| rx.try_recv().ok()).take(MAX_SSE_EVENTS_PER_SUBSCRIPTION),
                );
            }
        }
        let received = !events.is_empty();
        for event in events {
            if let Err(e) = self.handle_session_sse_event(event) {
                self.notify(NoticeLevel::Error, format!("SSE error: {e}"));
            }
        }
        received
    }

    fn discover_active_loop(&mut self) {
        if self.chat.loop_watch.is_some() {
            return;
        }
        let (Some(session_id), Some(tx)) = (self.chat.session_id.clone(), self.event_tx.clone())
        else {
            return;
        };
        let token = self.chat.allocate_ui_id("loop-discovery");
        self.chat.loop_discovery_token = Some(token.clone());
        let context_id = self.chat.context_id;
        let client = self.client.clone();
        tokio::spawn(async move {
            // Older backends and sessions with no schedule need no watcher.
            // Discovery must not delay or change a successful Session open.
            if let Ok(Ok(Some(record))) = tokio::time::timeout(
                BACKGROUND_STATUS_POLL_TIMEOUT,
                client.session_loop_status(&session_id),
            )
            .await
            {
                if record.state == "scheduled" && record.id.is_some() {
                    let _ = tx.send(AppEvent::SessionLoopDiscovered {
                        context_id,
                        session_id,
                        token,
                        record,
                    });
                }
            }
        });
    }

    fn update_loop_watch(&mut self, record: Option<&LoopChatRecord>) {
        self.chat.loop_discovery_token = None;
        let previous = self.chat.loop_watch.take();
        let scheduled_loop_id = record
            .filter(|record| record.state == "scheduled")
            .and_then(|record| record.id.as_ref());
        let watch = match (scheduled_loop_id, previous) {
            (Some(id), Some(mut watch)) if watch.id == *id => {
                watch.draining = false;
                watch
            }
            (Some(id), _) => LoopWatch {
                id: id.clone(),
                token: String::new(),
                pending: false,
                displayed_run: None,
                attached_run: None,
                draining: false,
                question_recovery: LoopQuestionRecovery::None,
            },
            (None, Some(mut watch)) if watch.attached_run.is_some() => {
                // Stopping the schedule leaves the already accepted run alone.
                // Its late subscription still needs the durable token prefix.
                watch.draining = true;
                watch
            }
            (None, _) => return,
        };
        self.chat.loop_watch = Some(LoopWatch {
            token: self.chat.allocate_ui_id("loop-watch"),
            pending: false,
            ..watch
        });
    }

    fn needs_loop_question_reconciliation(&self) -> bool {
        self.pending_question
            .as_ref()
            .or(self.dismissed_question.as_ref())
            .is_none_or(|question| {
                !question.submitting
                    && (question.identity_syncing
                        || matches!(
                            question.kind,
                            ActiveQuestionKind::PermissionUnavailable { .. }
                                | ActiveQuestionKind::ChildApproval(_)
                        ))
            })
    }

    fn can_observe_loop(&self) -> bool {
        self.opening_session_id.is_none()
            && self.routing_background_session.is_none()
            && self.sse_task.as_ref().is_none_or(|task| task.is_finished())
            && (!self.chat.streaming || self.stream_disconnected || self.sse_task.is_some())
            && self
                .pending_question
                .as_ref()
                .is_none_or(|question| !question.submitting)
    }

    fn poll_active_loop_watch(&mut self) {
        if self.stream_is_ready() && self.needs_loop_question_reconciliation() {
            if let Some(watch) = self.chat.loop_watch.as_mut() {
                if watch.question_recovery == LoopQuestionRecovery::Retry {
                    if let Some(session_id) = self.chat.session_id.clone() {
                        watch.question_recovery = LoopQuestionRecovery::Requested;
                        self.reconcile_pending_question_after_stream_connect(session_id);
                    }
                }
            }
        }
        if !self.can_observe_loop() {
            return;
        }
        let (Some(session_id), Some(tx), Some(watch)) = (
            self.chat.session_id.clone(),
            self.event_tx.clone(),
            self.chat.loop_watch.as_mut(),
        ) else {
            return;
        };
        if watch.pending {
            return;
        }
        watch.pending = true;
        let loop_id = watch.id.clone();
        let watch_token = watch.token.clone();
        let displayed_run = watch.displayed_run.clone();
        let attached_run = watch.attached_run.clone();
        let draining = watch.draining;
        let client = self.client.clone();
        let stream_epoch = self.sse_epoch;
        let context_id = self.chat.context_id;
        tokio::spawn(async move {
            let result = match tokio::time::timeout(
                BACKGROUND_STATUS_POLL_TIMEOUT,
                observe_loop(
                    &client,
                    &session_id,
                    &loop_id,
                    displayed_run.as_deref(),
                    attached_run.as_deref(),
                    draining,
                ),
            )
            .await
            {
                Ok(result) => result.map_err(|error| error.to_string()),
                Err(_) => Err("Session loop status timed out".to_string()),
            };
            let _ = tx.send(AppEvent::SessionLoopObserved {
                context_id,
                session_id,
                watch_token,
                stream_epoch,
                result,
            });
        });
    }

    fn handle_loop_observation(
        &mut self,
        session_id: String,
        watch_token: String,
        stream_epoch: u64,
        result: Result<LoopObservation, String>,
    ) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        let Some(watch) = self
            .chat
            .loop_watch
            .as_mut()
            .filter(|watch| watch.token == watch_token)
        else {
            return;
        };
        watch.pending = false;
        if self.sse_epoch != stream_epoch || !self.can_observe_loop() {
            return;
        }
        match result {
            Ok(LoopObservation::Inactive) => self.chat.loop_watch = None,
            Ok(LoopObservation::Waiting) | Err(_) => {}
            Ok(LoopObservation::Active {
                run_id,
                has_pending_question,
                draining,
            }) => {
                if let Some(watch) = self.chat.loop_watch.as_mut() {
                    watch.attached_run = Some(run_id.clone());
                    watch.draining = draining;
                }
                self.chat
                    .run_status
                    .restore_summary(true, has_pending_question, None);
                self.chat
                    .current_turn_id
                    .get_or_insert_with(|| format!("run:{run_id}"));
                self.chat.current_terminal_status = None;
                self.chat.streaming = true;
                self.chat.prepare_replay_reconciliation();
                // ExecutionStarted and the initial token prefix may already
                // have passed. Keep observing this occurrence until history
                // has been reconciled, even after the stream's terminal event.
                if self.attach_stream(session_id) {
                    self.active_needs_history_refresh = true;
                } else {
                    self.stream_disconnected = true;
                }
            }
            Ok(LoopObservation::History {
                run_id,
                history,
                last_run_status,
                draining,
            }) => {
                if self.chat.streaming || self.chat.parent_terminal_pending {
                    self.chat.parent_terminal_pending = false;
                    self.finalize_streaming();
                }
                self.chat
                    .run_status
                    .restore_summary(false, false, last_run_status.as_deref());
                if self
                    .fence_copy_picker
                    .as_ref()
                    .is_some_and(|picker| picker.context_id == self.chat.context_id)
                {
                    self.fence_copy_picker = None;
                }
                self.chat.messages = map_history(history.messages);
                self.chat.history_loaded = true;
                self.active_needs_history_refresh = false;
                if draining {
                    self.chat.loop_watch = None;
                } else if let Some(watch) = self.chat.loop_watch.as_mut() {
                    watch.displayed_run = Some(run_id);
                    watch.attached_run = None;
                    watch.question_recovery = LoopQuestionRecovery::None;
                }
                self.sync_conversation_block_ui();
                self.chat.note_update();
            }
        }
    }

    fn refresh_evicted_session_statuses(&mut self) {
        if self.background_status_poll_task.is_some() {
            return;
        }
        let ordered_keys = self.session_view_order.iter().cloned().collect::<Vec<_>>();
        for key in ordered_keys {
            let Some(context) = self.session_views.get_mut(&key) else {
                continue;
            };
            if !context
                .sse_task
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
            {
                continue;
            }
            context.sse_task = None;
            context.sse_tx = None;
            context.sse_rx = None;
            context.sse_ready = None;
            context.sse_epoch = context.sse_epoch.wrapping_add(1);
            context.pending_reconcile_epoch = context.pending_reconcile_epoch.wrapping_add(1);
            context.stream_disconnected =
                context.chat.streaming || context.chat.parent_terminal_pending;
            context.needs_history_refresh = true;
        }
        let targets = self
            .session_view_order
            .iter()
            .filter_map(|key| {
                let context = self.session_views.get(key)?;
                let session_id = context.chat.session_id.clone()?;
                if self.opening_session_id.as_deref() == Some(session_id.as_str()) {
                    return None;
                }
                (context.sse_task.is_none()
                    && (context.chat.streaming
                        || context.stream_disconnected
                        || context.chat.parent_terminal_pending))
                    .then_some((context.chat.context_id, session_id, context.sse_epoch))
            })
            .collect::<Vec<_>>();
        if targets.is_empty() {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        self.background_status_poll_epoch = self.background_status_poll_epoch.wrapping_add(1);
        let epoch = self.background_status_poll_epoch;
        let observation_epoch = self.next_summary_observation_epoch();
        let client = self.client.clone();
        self.background_status_poll_task = Some(tokio::spawn(async move {
            let mut results = futures::stream::iter(targets.into_iter().enumerate())
                .map(|(order, (context_id, session_id, stream_epoch))| {
                    let client = client.clone();
                    async move {
                        let result = match tokio::time::timeout(
                            BACKGROUND_STATUS_POLL_TIMEOUT,
                            client.get_session(&session_id),
                        )
                        .await
                        {
                            Ok(result) => result.map_err(|error| error.to_string()),
                            Err(_) => Err("background status request timed out".to_string()),
                        };
                        (order, context_id, session_id, stream_epoch, result)
                    }
                })
                .buffer_unordered(4)
                .collect::<Vec<_>>()
                .await;
            results.sort_by_key(|(order, ..)| *order);
            let results = results
                .into_iter()
                .map(|(_, context_id, session_id, stream_epoch, result)| {
                    (context_id, session_id, stream_epoch, result)
                })
                .collect();
            let _ = tx.send(AppEvent::BackgroundSessionStatusesLoaded {
                epoch,
                observation_epoch,
                results,
            });
        }));
    }

    fn apply_background_statuses(
        &mut self,
        epoch: u64,
        observation_epoch: u64,
        results: Vec<(u64, String, u64, Result<SessionSummary, String>)>,
    ) {
        if epoch != self.background_status_poll_epoch {
            return;
        }
        self.background_status_poll_task = None;
        let mut notices = Vec::new();
        for (context_id, session_id, stream_epoch, result) in results {
            let Some(context) = self.session_views.get_mut(&session_id) else {
                continue;
            };
            if context.chat.context_id != context_id
                || context.sse_epoch != stream_epoch
                || context.sse_task.is_some()
            {
                continue;
            }
            let previous = Self::activity_from_parts(
                &context.chat,
                context.pending_question.is_some() || context.dismissed_question.is_some(),
                context.stream_disconnected,
                false,
                Some(&session_id),
            )
            .map(|activity| activity.status)
            .unwrap_or(SessionActivityStatus::Idle);
            let Ok(summary) = result else {
                // Retain the explicit reconnect state. The poll is retried by
                // the single coordinator rather than creating per-session
                // retry tasks or repeated error notifications.
                continue;
            };
            let Some(status) =
                Self::apply_summary_to_cached_context(context, &summary, observation_epoch)
            else {
                continue;
            };

            if status == previous {
                continue;
            }
            if let Some((level, text)) = Self::background_transition_notice(status) {
                context.chat.background_unread = context.chat.background_unread.saturating_add(1);
                notices.push((session_id, level, text));
            }
        }
        for (session_id, level, text) in notices {
            self.notify_background_session(&session_id, level, text);
        }
    }

    /// Resolve the session context owned by an async result. `Some(None)` means
    /// the event is session-scoped but its bounded UI context was evicted, so
    /// it must be ignored instead of falling through to the visible chat.
    fn event_context_target(&self, event: &AppEvent) -> Option<Option<u64>> {
        let session_target = |session_id: &str| self.context_id_for_session(session_id);
        match event {
            AppEvent::ClipboardRead { context_id, .. }
            | AppEvent::ChatStarted { context_id, .. }
            | AppEvent::ChatTurnHistory { context_id, .. }
            | AppEvent::QueuedChatReply { context_id, .. }
            | AppEvent::QueuedChatQuestion { context_id, .. }
            | AppEvent::LoopChatFinished { context_id, .. }
            | AppEvent::SessionLoopDiscovered { context_id, .. }
            | AppEvent::SessionLoopObserved { context_id, .. } => Some(Some(*context_id)),
            AppEvent::StopFinished { session_id, .. }
            | AppEvent::PendingQuestionChecked { session_id, .. }
            | AppEvent::PendingQuestionReconciled { session_id, .. }
            | AppEvent::PendingQuestionRefreshed { session_id, .. }
            | AppEvent::ChildApprovalSnapshotLoaded { session_id, .. } => {
                Some(session_target(session_id))
            }
            AppEvent::AnswerSubmitted { identity, .. } => {
                Some(session_target(&identity.session_id))
            }
            _ => None,
        }
    }

    async fn handle_event(&mut self, event: AppEvent) -> Result<()> {
        match self.event_context_target(&event) {
            Some(None) => return Ok(()),
            Some(Some(context_id)) if context_id != self.chat.context_id => {
                let Some(background) = self.take_cached_context_id(context_id) else {
                    return Ok(());
                };
                let foreground_status = self.status_message.clone();
                let foreground_connected = self.connected;
                let foreground = self.take_active_context();
                self.install_active_context(background);
                self.routing_background_session = self
                    .chat
                    .session_id
                    .clone()
                    .or_else(|| Some(format!("@local:{}", self.chat.context_id)));
                let mark_unread = !matches!(
                    &event,
                    AppEvent::ClipboardRead { .. }
                        | AppEvent::SessionLoopDiscovered { .. }
                        | AppEvent::SessionLoopObserved { .. }
                );
                let result = self.handle_event_current(event).await;
                if mark_unread {
                    self.chat.background_unread = self.chat.background_unread.saturating_add(1);
                }
                let background = self.take_active_context();
                self.routing_background_session = None;
                self.install_active_context(foreground);
                self.status_message = foreground_status;
                self.connected = foreground_connected;
                self.cache_context(background);
                return result;
            }
            _ => {}
        }
        self.handle_event_current(event).await
    }

    async fn handle_event_current(&mut self, event: AppEvent) -> Result<()> {
        if let AppEvent::Resize(width, height) = event {
            self.terminal_width = width;
            self.terminal_height = height;
            return Ok(());
        }

        let terminal_too_small = self.terminal_width < crate::ui::MIN_TERMINAL_WIDTH
            || self.terminal_height < crate::ui::MIN_TERMINAL_HEIGHT;

        if terminal_too_small {
            // The compact warning replaces the interactive UI, so hidden
            // keys and mouse gestures must not mutate it. Background work is
            // different: SSE, loads, and mutation completions must keep
            // advancing or a resize could strand the app in a stale state.
            match &event {
                AppEvent::Key(key) => {
                    if key.kind == KeyEventKind::Press
                        && self.resolve_context_action(ActionContext::Global, *key)
                            == Some(ActionId::QuitOrStop)
                    {
                        self.running = false;
                    }
                    return Ok(());
                }
                AppEvent::Paste(_) | AppEvent::Mouse(_) | AppEvent::WorkspaceAction(_) => {
                    return Ok(());
                }
                _ => {}
            }
        }

        match event {
            AppEvent::Key(key) => self.handle_key(key).await?,
            AppEvent::Paste(text) => {
                if self.active_action_contexts().first() == Some(&ActionContext::SchedulePrompt) {
                    self.pending_key_sequence = None;
                    if !self.schedule_prompt_is_saving() {
                        if let Some(editor) = self.schedule_prompt.as_mut() {
                            editor.textarea.insert_str(&text);
                            editor.error = None;
                        }
                    }
                } else if self.cron_editor_focused() {
                    self.paste_cron_expression(&text);
                } else if self.chat_composer_focused() {
                    self.pending_key_sequence = None;
                    self.insert_composer_text(&text);
                }
            }
            AppEvent::ClipboardRead { result, .. } => self.finish_clipboard_paste(result),
            AppEvent::Mouse(mouse) => self.handle_mouse(mouse),
            AppEvent::WorkspaceAction(action) => self.handle_workspace_action(action),
            AppEvent::SessionsLoaded {
                observation_epoch,
                result: r,
            } => {
                if observation_epoch < self.sessions.summary_observation_epoch {
                    return Ok(());
                }
                self.sessions.summary_observation_epoch = observation_epoch;
                self.sessions.loading = false;
                self.sessions.loop_lookup = None;
                match r {
                    Ok(envelope) => {
                        self.observe_cached_summaries(&envelope.sessions, observation_epoch);
                        let selected = self
                            .sessions
                            .selected
                            .min(envelope.sessions.len().saturating_sub(1));
                        self.sessions.select(selected);
                        self.sessions.total = envelope.total;
                        self.sessions.offset = envelope.offset;
                        self.sessions.page_limit = envelope.limit;
                        self.sessions.next_offset = envelope.next_offset;
                        self.sessions.sessions = envelope.sessions;
                        self.sessions.error = None;
                    }
                    Err(e) => self.sessions.error = Some(e),
                }
            }
            AppEvent::SelectedSessionLoopStatusLoaded {
                generation,
                session_id,
                result,
            } => {
                if generation == self.sessions.loop_status_generation
                    && matches!(
                        self.selected_session_loop_lookup(),
                        Some(lookup)
                            if lookup.session_id == session_id
                                && matches!(lookup.status, SessionListLoopStatus::Loading)
                    )
                {
                    self.sessions.loop_lookup = Some(SessionLoopLookup {
                        session_id,
                        status: match result {
                            Ok(preview) => SessionListLoopStatus::Available(preview),
                            Err(()) => SessionListLoopStatus::Unavailable,
                        },
                    });
                }
            }
            AppEvent::McpServersLoaded(r) => {
                self.mcp.loading = false;
                match r {
                    Ok(s) => {
                        self.mcp.selected = self.mcp.selected.min(s.len().saturating_sub(1));
                        self.mcp.servers = s;
                        self.mcp.error = None;
                    }
                    Err(e) => self.mcp.error = Some(e),
                }
            }
            AppEvent::McpToolsLoaded(r) => {
                self.mcp.loading = false;
                match r {
                    Ok(t) => {
                        self.mcp.tools = t;
                        self.mcp.error = None;
                    }
                    Err(e) => self.mcp.error = Some(e),
                }
            }
            AppEvent::SchedulesLoaded { generation, result } => {
                if self.schedules.loading && self.schedules.catalog_generation == generation {
                    self.schedules.loading = false;
                    match result {
                        Ok(schedules) => self.schedules.install_catalog(schedules),
                        Err(error) => self.schedules.error = Some(error),
                    }
                }
            }
            AppEvent::ScheduleToggleFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_toggle(generation, schedule_id, result);
            }
            AppEvent::ScheduleRenameFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_rename(generation, schedule_id, result);
            }
            AppEvent::ScheduleCadenceFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_cadence(generation, schedule_id, result);
            }
            AppEvent::SchedulePromptFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_prompt(generation, schedule_id, result);
            }
            AppEvent::SkillsLoaded(r) => {
                self.skills.loading = false;
                match r {
                    Ok(s) => {
                        self.skills.skills = s;
                        self.skills.error = None;
                    }
                    Err(e) => self.skills.error = Some(e),
                }
            }
            AppEvent::ConfigLoaded(r) => {
                self.config.loading = false;
                match r {
                    Ok(c) => {
                        self.config.config = Some(c);
                        self.config.error = None;
                    }
                    Err(e) => self.config.error = Some(e),
                }
            }
            AppEvent::PermissionPolicyLoaded { epoch, result } => {
                self.on_permission_policy_loaded(epoch, result)
            }
            AppEvent::PermissionRuleSaved { epoch, result } => {
                self.on_permission_rule_saved(epoch, result)
            }
            AppEvent::PermissionRuleDeleted { rule_id, result } => {
                self.on_permission_rule_deleted(rule_id, result)
            }
            AppEvent::PermissionDiagnosed { epoch, result } => {
                let Some(editor) = self
                    .permission_editor
                    .as_mut()
                    .filter(|editor| editor.epoch == epoch)
                else {
                    return Ok(());
                };
                editor.submitting = false;
                match result {
                    Ok(outcome) => {
                        self.permission_editor = None;
                        self.config.permissions.diagnosis = Some(outcome);
                        self.notify(NoticeLevel::Info, "Permission diagnosis completed");
                    }
                    Err(error) => {
                        if let Some(editor) = self.permission_editor.as_mut() {
                            editor.error = Some(error.clone());
                        }
                        self.notify(NoticeLevel::Error, error);
                    }
                }
            }
            AppEvent::PermissionModeLoaded {
                epoch,
                session_id,
                result,
            } => self.on_permission_mode_loaded(epoch, session_id, result),
            AppEvent::PermissionModePatched {
                epoch,
                session_id,
                result,
            } => self.on_permission_mode_patched(epoch, session_id, result),
            AppEvent::ChildApprovalSnapshotLoaded {
                epoch,
                session_id,
                result,
            } => self.on_child_approval_snapshot_loaded(epoch, session_id, result),
            AppEvent::ScheduleRunsLoaded {
                request_id,
                schedule_id,
                result,
            } => {
                if let Some(pane) = self
                    .schedule_runs
                    .as_mut()
                    .filter(|pane| pane.request_id == request_id && pane.schedule_id == schedule_id)
                {
                    if std::mem::take(&mut pane.refreshing) {
                        match result {
                            Ok(runs) => pane.install_refreshed_runs(runs),
                            Err(error) => pane.refresh_error = Some(error),
                        }
                    } else if matches!(pane.content, ScheduleRunsContent::Loading) {
                        pane.content = match result {
                            Ok(runs) => ScheduleRunsContent::Loaded(runs),
                            Err(error) => ScheduleRunsContent::Failed(error),
                        };
                    }
                    if !self.schedule_run_session_is_opening() {
                        self.cancel_schedule_run_session_open();
                    }
                }
            }
            AppEvent::ScheduleRunCancellationFinished {
                request_id,
                schedule_id,
                run_id,
                result,
            } => {
                if let Some(pane) = self
                    .schedule_runs
                    .as_mut()
                    .filter(|pane| pane.request_id == request_id && pane.schedule_id == schedule_id)
                {
                    pane.finish_cancellation(run_id, result);
                    if !self.schedule_run_session_is_opening() {
                        self.cancel_schedule_run_session_open();
                    }
                }
            }
            AppEvent::ScheduleSessionsLoaded {
                request_id,
                schedule_id,
                result,
            } => {
                if let Some(pane) = self.schedule_sessions.as_mut().filter(|pane| {
                    pane.request_id == request_id
                        && pane.schedule_id == schedule_id
                        && matches!(pane.content, ScheduleSessionsContent::Loading)
                }) {
                    self.schedule_sessions_task = None;
                    pane.content = match result {
                        Ok(sessions) => ScheduleSessionsContent::Loaded(sessions),
                        Err(error) => ScheduleSessionsContent::Failed(error),
                    };
                }
            }
            AppEvent::ActionDone {
                outcome,
                reload_tab,
                session_picker_epoch,
            } => {
                let succeeded = outcome.is_ok();
                match outcome {
                    Ok(msg) => self.notify(NoticeLevel::Info, msg),
                    Err(msg) => self.notify(NoticeLevel::Error, msg),
                }
                if reload_tab {
                    let reload_origin_picker = succeeded
                        && session_picker_epoch.is_some_and(|epoch| {
                            self.session_picker.as_ref().is_some_and(|picker| {
                                picker.epoch == epoch
                                    && matches!(picker.mode, SessionPickerMode::Browse)
                            })
                        });
                    if reload_origin_picker {
                        self.reload_session_picker();
                    }
                    self.load_tab_data();
                }
            }
            AppEvent::SessionDeleted {
                session_id,
                result,
                session_picker_epoch,
            } => self.on_session_deleted(session_id, result, session_picker_epoch),
            AppEvent::ScheduleDeleted {
                schedule_id,
                result,
            } => {
                if self.deleting_schedule_id.as_deref() == Some(schedule_id.as_str()) {
                    self.deleting_schedule_id = None;
                }
                match result {
                    Ok(()) => self.notify(NoticeLevel::Info, "Schedule deleted"),
                    Err(error) => self.notify(NoticeLevel::Error, error),
                }
                self.load_tab_data();
            }
            AppEvent::ChatStarted {
                context_id: _,
                turn_id,
                result: r,
            } => self.on_chat_started(turn_id, r),
            AppEvent::LoopChatFinished {
                context_id: _,
                session_id,
                message,
                result,
            } => self.on_loop_chat_finished(session_id, message, result),
            AppEvent::SessionLoopDiscovered {
                context_id: _,
                session_id,
                token,
                record,
            } => {
                if self.chat.session_id.as_deref() == Some(session_id.as_str())
                    && self.chat.loop_discovery_token.as_deref() == Some(token.as_str())
                {
                    self.update_loop_watch(Some(&record));
                }
            }
            AppEvent::SessionLoopObserved {
                context_id: _,
                session_id,
                watch_token,
                stream_epoch,
                result,
            } => self.handle_loop_observation(session_id, watch_token, stream_epoch, result),
            AppEvent::QueuedChatQuestion {
                session_id,
                local_input,
                input,
                pending,
                ..
            } => {
                if self.chat.session_id.as_deref() == Some(&session_id)
                    && self.chat.queued_chat_input.as_deref() == Some(&local_input)
                {
                    self.chat.late_chat_input = Some((local_input, Some(input)));
                    self.show_confirmed_pending_question(session_id, &pending);
                }
            }
            AppEvent::QueuedChatReply {
                session_id,
                local_input,
                result,
                ..
            } => {
                if self.chat.session_id.as_deref() == Some(&session_id)
                    && self.chat.queued_chat_input.as_deref() == Some(&local_input)
                {
                    self.chat.queued_chat_input = None;
                    match result {
                        Ok(rows) => {
                            self.finish_parent_terminal("reply received".into());
                            self.reconcile_turn_history(&local_input, rows);
                        }
                        Err(error) => {
                            self.end_queued_watch();
                            self.notify(
                                NoticeLevel::Warn,
                                format!(
                                    "Queued message accepted; reading its reply failed: {error}"
                                ),
                            );
                        }
                    }
                }
            }
            AppEvent::ChatTurnHistory {
                session_id,
                local_input,
                rows,
                ..
            } => {
                if self.chat.session_id.as_deref() == Some(&session_id) {
                    self.reconcile_turn_history(&local_input, rows);
                }
            }
            AppEvent::StopFinished {
                session_id,
                turn_id,
                stream_epoch,
                result: r,
            } => self.on_stop_finished(session_id, turn_id, stream_epoch, r),
            AppEvent::SkillDetailLoaded(r) => match r {
                Ok(detail) => {
                    self.skills.detail = Some(detail);
                    self.skills.error = None;
                }
                Err(e) => self.skills.error = Some(e),
            },
            AppEvent::SessionOpened {
                session_id,
                epoch,
                result,
            } => self.on_session_opened(session_id, epoch, result),
            AppEvent::TaskPlanSnapshotLoaded {
                epoch,
                session_id,
                plan_revision,
                result,
            } => {
                if epoch != self.task_plan_epoch
                    || self.chat.session_id.as_deref() != Some(session_id.as_str())
                {
                    return Ok(());
                }
                self.task_plan_task = None;
                match result {
                    Ok((tasks, plan_mode)) => {
                        self.chat.task_progress.install_snapshot(&session_id, tasks);
                        if self.chat.run_status.plan_revision == plan_revision {
                            self.chat.plan_mode = plan_mode.is_some();
                            self.chat.run_status.restore_plan(plan_mode);
                        }
                    }
                    Err(error) => {
                        self.chat
                            .task_progress
                            .fail_refresh(&session_id, error.clone());
                        if self.task_plan.is_some() {
                            self.status_message = format!("Task/plan refresh failed: {error}");
                        }
                    }
                }
            }
            AppEvent::BackgroundSessionStatusesLoaded {
                epoch,
                observation_epoch,
                results,
            } => {
                self.apply_background_statuses(epoch, observation_epoch, results);
            }
            AppEvent::PendingQuestionChecked {
                session_id,
                epoch,
                result,
            } => {
                if epoch != self.answer_epoch
                    || self.chat.session_id.as_deref() != Some(session_id.as_str())
                {
                    return Ok(());
                }
                match result {
                    Ok(pending) if pending.has_pending_question => {
                        self.show_confirmed_pending_question(session_id, &pending);
                    }
                    Ok(_) => {
                        self.notify(NoticeLevel::Info, "No pending question on the server");
                    }
                    Err(e) => {
                        self.notify(
                            NoticeLevel::Error,
                            format!("Failed to check pending question: {e}"),
                        );
                    }
                }
            }
            AppEvent::PendingQuestionReconciled {
                session_id,
                epoch,
                reconcile_epoch,
                result,
            } => self.on_pending_question_reconciled(session_id, epoch, reconcile_epoch, result),
            AppEvent::PendingQuestionRefreshed {
                session_id,
                epoch,
                identity,
                result,
            } => self.on_pending_question_refreshed(session_id, epoch, identity, result),
            AppEvent::AnswerSubmitted {
                epoch,
                identity,
                answer,
                result,
            } => self.on_answer_submitted(epoch, identity, answer, result),
            AppEvent::CommandCatalogLoaded {
                epoch,
                session_id,
                result,
            } => self.on_command_catalog_loaded(epoch, session_id, result),
            AppEvent::CommandResolved {
                epoch,
                session_id,
                command_key,
                result,
            } => self.on_command_resolved(epoch, session_id, command_key, result),
            AppEvent::CatalogLoaded {
                epoch,
                session_id,
                result,
                session,
            } => self.on_catalog_loaded(epoch, session_id, result, session),
            AppEvent::ModelPatched {
                epoch,
                session_id,
                model,
                reasoning_effort,
                result,
            } => self.on_model_patched(epoch, session_id, model, reasoning_effort, result),
            AppEvent::SessionPickerPageLoaded {
                epoch,
                offset,
                observation_epoch,
                result,
            } => self.on_session_picker_page_loaded(epoch, offset, observation_epoch, result),
            AppEvent::SubagentTreeRootLoaded {
                epoch,
                active_session_id,
                result,
            } => self.on_subagent_tree_root_loaded(epoch, active_session_id, result),
            AppEvent::SubagentTreePageLoaded {
                epoch,
                offset,
                result,
            } => self.on_subagent_tree_page_loaded(epoch, offset, result),
            AppEvent::SessionPickerVersionLoaded {
                epoch,
                session_id,
                intent,
                result,
            } => self.on_session_picker_version_loaded(epoch, session_id, intent, result),
            AppEvent::SessionPickerPatched {
                epoch,
                session_id,
                intent,
                result,
            } => self.on_session_picker_patched(epoch, session_id, intent, result),
            AppEvent::LocalServerReady(Ok(pid)) => {
                self.connected = true;
                self.notify(
                    NoticeLevel::Info,
                    format!("Local server started (pid {pid})"),
                );
                self.load_tab_data();
                // The `--session-id` startup resume (in `run`) ran while
                // disconnected and so left `chat.session_id` set but
                // `chat.messages` empty — retry it now that the server is up.
                if self.chat.messages.is_empty() {
                    if let Some(session_id) = self.chat.session_id.clone() {
                        self.resume_session(session_id);
                    }
                }
            }
            AppEvent::LocalServerReady(Err(e)) => {
                self.notify(
                    NoticeLevel::Error,
                    format!("Local server failed to start: {e}"),
                );
                if let Some(mut child) = self.spawned_server.take() {
                    let _ = child.start_kill();
                }
                self.connected = false;
            }
            _ => {}
        }
        Ok(())
    }

    /// Mouse wheel: on the two scrollable-text tabs (Chat/Config) it scrolls
    /// the view; everywhere else (the four list tabs) there's nothing to
    /// scroll independently of the selection, so the wheel moves the
    /// selection instead (3 rows per notch, clamped) rather than being a
    /// dead input.
    fn handle_mouse(&mut self, mouse: crossterm::event::MouseEvent) {
        use crossterm::event::{MouseButton, MouseEventKind};
        if self.chat.pressed_block.is_some() && !self.workspace_controls_enabled() {
            self.chat.pressed_block = None;
        }
        if self.chat.pressed_attachment_remove.is_some()
            && (self.tab != Tab::Chat || !self.workspace_controls_enabled())
        {
            self.chat.pressed_attachment_remove = None;
        }
        if self.notifications_visible {
            let max = self.notification_max_scroll.get();
            match mouse.kind {
                MouseEventKind::ScrollUp => {
                    self.notification_scroll = self.notification_scroll.saturating_sub(3);
                }
                MouseEventKind::ScrollDown => {
                    self.notification_scroll = self.notification_scroll.saturating_add(3).min(max);
                }
                _ => {}
            }
            return;
        }
        if self.help_visible && !self.any_modal_open() {
            let max = self.help_max_scroll.get();
            match mouse.kind {
                MouseEventKind::ScrollUp => {
                    self.help_scroll = self.help_scroll.saturating_sub(3);
                }
                MouseEventKind::ScrollDown => {
                    self.help_scroll = self.help_scroll.saturating_add(3).min(max);
                }
                _ => {}
            }
            return;
        }
        if self.pending_question.is_some() {
            let mut clarification_submit = None;
            let mut activate_typed_question = false;
            {
                let question = self.pending_question.as_mut().unwrap();
                if question.submitting {
                    return;
                }
                match mouse.kind {
                    MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                        let delta: i32 = if matches!(mouse.kind, MouseEventKind::ScrollUp) {
                            -3
                        } else {
                            3
                        };
                        if question.inspecting {
                            question.scroll_inspector(delta as i16);
                        } else if let ActiveQuestionKind::Permission(permission) =
                            &mut question.kind
                        {
                            match permission.stage {
                                PermissionStage::Matcher(_) => {
                                    permission.matcher_selected = scroll_selection(
                                        permission.matcher_selected,
                                        permission.request.suggested_matchers.len(),
                                        delta,
                                    );
                                }
                                PermissionStage::Decision
                                | PermissionStage::GlobalConfirm { .. } => {
                                    question.selected = scroll_selection(
                                        question.selected,
                                        permission.request.allowed_decisions.len(),
                                        delta,
                                    );
                                }
                            }
                            question.error = None;
                        } else if question.custom.is_none() && !question.options.is_empty() {
                            question.selected =
                                scroll_selection(question.selected, question.options.len(), delta);
                            question.error = None;
                        }
                    }
                    MouseEventKind::Down(MouseButton::Left) => {
                        question.mouse_pressed_option =
                            question_option_at(question, mouse.column, mouse.row);
                    }
                    MouseEventKind::Up(MouseButton::Left) => {
                        let pressed = question.mouse_pressed_option.take();
                        if let Some(index) = question_option_at(question, mouse.column, mouse.row)
                            .filter(|index| Some(*index) == pressed)
                        {
                            // Commit the selection only on release. Updating it
                            // on mouse-down recenters a long option window on
                            // the next redraw and moves the hitboxes before the
                            // matching mouse-up arrives.
                            question.error = None;
                            match &mut question.kind {
                                ActiveQuestionKind::Clarification => {
                                    question.selected = index;
                                    clarification_submit = question.options.get(index).cloned();
                                }
                                ActiveQuestionKind::Permission(permission) => {
                                    match permission.stage {
                                        PermissionStage::Matcher(_) => {
                                            permission.matcher_selected = index;
                                        }
                                        PermissionStage::Decision
                                        | PermissionStage::GlobalConfirm { .. } => {
                                            question.selected = index;
                                        }
                                    }
                                    // Typed prompts must go through their
                                    // structured decision handlers. Never turn
                                    // their display labels into a clarification
                                    // answer.
                                    activate_typed_question = true;
                                }
                                ActiveQuestionKind::PermissionUnavailable { .. } => {}
                                ActiveQuestionKind::ChildApproval(_) => {
                                    question.selected = index;
                                    // Typed prompts must go through their
                                    // structured decision handlers. Never turn
                                    // their display labels into a clarification
                                    // answer.
                                    activate_typed_question = true;
                                }
                            }
                        }
                    }
                    _ => {
                        question.mouse_pressed_option = None;
                    }
                }
            }
            if let Some(answer) = clarification_submit {
                self.submit_question(QuestionSubmission::Clarification(answer));
            } else if activate_typed_question {
                match self
                    .pending_question
                    .as_ref()
                    .map(|question| &question.kind)
                {
                    Some(ActiveQuestionKind::Permission(_)) => {
                        self.handle_permission_question_action(Some(ActionId::Activate));
                    }
                    Some(ActiveQuestionKind::PermissionUnavailable { .. }) => {}
                    Some(ActiveQuestionKind::ChildApproval(_)) => {
                        self.handle_child_approval_action(Some(ActionId::Activate));
                    }
                    Some(ActiveQuestionKind::Clarification) | None => {}
                }
            }
            return;
        }

        // Non-pointer modal owners still consume mouse input. In particular,
        // a delete confirmation must not let the wheel move the Session row
        // hidden behind it; cancel then returns to the exact prior selection.
        if self.serve_offer.is_some()
            || self.pending_delete.is_some()
            || self.pending_schedule_delete.is_some()
            || self.schedule_form.is_some()
            || self.schedule_rename.is_some()
            || self.schedule_cadence.is_some()
            || self.schedule_prompt.is_some()
            || self.schedule_runs.is_some()
            || self.schedule_sessions.is_some()
            || self.config_editor.is_some()
            || self.permission_editor.is_some()
            || self.permission_rule_confirm.is_some()
            || self.permission_delete.is_some()
            || self.permission_mode_confirm.is_some()
            || self.permission_editor.is_some()
            || self.permission_delete.is_some()
            || self.permission_mode_confirm.is_some()
        {
            return;
        }

        if let Some(tree) = self.subagent_tree.as_mut() {
            if let Some(session_id) = tree.session_rows.handle_mouse(mouse) {
                self.open_subagent_session(session_id);
            } else {
                match mouse.kind {
                    MouseEventKind::ScrollUp => tree.move_selection(-3),
                    MouseEventKind::ScrollDown => tree.move_selection(3),
                    _ => {}
                }
            }
            return;
        }

        if let Some(picker) = self.session_picker.as_mut() {
            if matches!(picker.mode, SessionPickerMode::Browse) {
                if let Some(session_id) = picker.session_rows.handle_mouse(mouse) {
                    self.close_session_picker();
                    self.resume_session(session_id);
                    return;
                }
                let delta = match mouse.kind {
                    MouseEventKind::ScrollUp => -3,
                    MouseEventKind::ScrollDown => 3,
                    _ => return,
                };
                picker.selected = scroll_selection(picker.selected, picker.visible.len(), delta);
                picker.selection_touched = true;
            }
            return;
        }

        if let Some(settings) = self.terminal_settings.as_mut() {
            if let Some(setting) = settings.handle_mouse(mouse) {
                self.activate_terminal_setting(setting);
            }
            return;
        }

        if self.model_picker.is_some() {
            let mut apply = None;
            {
                let picker = self.model_picker.as_mut().unwrap();
                if picker.loading || picker.applying {
                    return;
                }
                match mouse.kind {
                    MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                        let delta = if matches!(mouse.kind, MouseEventKind::ScrollUp) {
                            -3
                        } else {
                            3
                        };
                        picker.selected =
                            scroll_selection(picker.selected, picker.visible.len(), delta);
                        picker.mouse_pressed = None;
                    }
                    MouseEventKind::Down(MouseButton::Left) => {
                        picker.mouse_pressed = picker.hitbox_at(mouse.column, mouse.row);
                    }
                    MouseEventKind::Up(MouseButton::Left) => {
                        let released = picker.hitbox_at(mouse.column, mouse.row);
                        let pressed = picker.mouse_pressed.take();
                        if pressed == released {
                            match released {
                                Some(ModelPickerHitboxKind::Model(model_index)) => {
                                    if let Some(visible_index) = picker
                                        .visible
                                        .iter()
                                        .position(|candidate| *candidate == model_index)
                                    {
                                        picker.selected = visible_index;
                                        picker.error = None;
                                    }
                                }
                                Some(ModelPickerHitboxKind::Reasoning(effort)) => {
                                    picker.set_reasoning_effort(effort);
                                }
                                Some(ModelPickerHitboxKind::Apply) => {
                                    apply = picker.selected_model().cloned();
                                }
                                None => {}
                            }
                        }
                    }
                    _ => picker.mouse_pressed = None,
                }
            }
            if let Some(model) = apply {
                self.apply_model(model);
            }
            return;
        }

        if self.command_palette.is_some() {
            let mut activate = false;
            {
                let palette = self.command_palette.as_mut().unwrap();
                if palette.resolving {
                    return;
                }
                match mouse.kind {
                    MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                        let delta = if matches!(mouse.kind, MouseEventKind::ScrollUp) {
                            -3
                        } else {
                            3
                        };
                        palette.selected =
                            scroll_selection(palette.selected, palette.visible.len(), delta);
                        palette.mouse_pressed_item = None;
                    }
                    MouseEventKind::Down(MouseButton::Left) => {
                        palette.mouse_pressed_item =
                            command_palette_item_at(palette, mouse.column, mouse.row);
                    }
                    MouseEventKind::Up(MouseButton::Left) => {
                        let pressed = palette.mouse_pressed_item.take();
                        if let Some(index) =
                            command_palette_item_at(palette, mouse.column, mouse.row)
                                .filter(|index| Some(*index) == pressed)
                        {
                            palette.selected = index.min(palette.visible.len().saturating_sub(1));
                            activate = true;
                        }
                    }
                    _ => palette.mouse_pressed_item = None,
                }
            }
            if activate {
                self.activate_command_palette_selection();
            }
            return;
        }

        if self.fence_copy_picker.is_some() {
            if !self.fence_copy_picker_matches_reply() {
                self.fence_copy_picker = None;
                return;
            }
            if let Some(picker) = self.fence_copy_picker.as_mut() {
                match mouse.kind {
                    MouseEventKind::ScrollUp => picker.move_vertical(-3),
                    MouseEventKind::ScrollDown => picker.move_vertical(3),
                    _ => {}
                }
            }
            return;
        }

        if self.tab == Tab::Chat && self.workspace_controls_enabled() {
            match mouse.kind {
                MouseEventKind::Down(MouseButton::Left) => {
                    self.chat.pressed_attachment_remove =
                        self.attachment_remove_at(mouse.column, mouse.row);
                    self.chat.pressed_block = if self.chat.pressed_attachment_remove.is_none() {
                        self.transcript_block_at(mouse.column, mouse.row)
                    } else {
                        None
                    };
                    return;
                }
                MouseEventKind::Up(MouseButton::Left) => {
                    if let Some(pressed) = self.chat.pressed_attachment_remove.take() {
                        if self
                            .attachment_remove_at(mouse.column, mouse.row)
                            .is_some_and(|image| Arc::ptr_eq(&image, &pressed))
                        {
                            self.chat.composer_attachments.retain(|attachment| {
                                attachment
                                    .image()
                                    .is_none_or(|image| !Arc::ptr_eq(image, &pressed))
                            });
                        }
                        return;
                    }
                    if let Some(pressed) = self.chat.pressed_block.take() {
                        if self.transcript_block_at(mouse.column, mouse.row).as_ref()
                            == Some(&pressed)
                        {
                            self.activate_clicked_conversation_block(&pressed);
                        }
                    }
                    return;
                }
                MouseEventKind::Drag(_) => {
                    self.chat.pressed_block = None;
                    self.chat.pressed_attachment_remove = None;
                }
                _ => {}
            }
        }
        let delta: i32 = match mouse.kind {
            MouseEventKind::ScrollUp => -3,
            MouseEventKind::ScrollDown => 3,
            _ => return,
        };
        match self.tab {
            Tab::Chat => {
                self.normalize_conversation_focus();
                if self.chat.focused_block.is_some() {
                    self.scroll_focused_block(delta);
                } else if delta < 0 {
                    self.chat_scroll_up(delta.unsigned_abs() as u16);
                } else {
                    self.chat_scroll_down(delta as u16);
                }
            }
            Tab::Config => {
                if delta < 0 {
                    self.config_scroll_up(delta.unsigned_abs() as u16);
                } else {
                    self.config_scroll_down(delta as u16);
                }
            }
            Tab::Sessions => {
                let selected =
                    scroll_selection(self.sessions.selected, self.sessions.sessions.len(), delta);
                self.sessions.select(selected);
            }
            Tab::Mcp => {
                self.mcp.selected =
                    scroll_selection(self.mcp.selected, self.mcp.servers.len(), delta);
            }
            Tab::Schedules => {
                self.schedules.selected = scroll_selection(
                    self.schedules.selected,
                    self.schedules.schedules.len(),
                    delta,
                );
            }
            Tab::Skills => {
                self.skills.selected =
                    scroll_selection(self.skills.selected, self.skills.skills.len(), delta);
            }
        }
    }

    fn attachment_remove_at(&self, column: u16, row: u16) -> Option<Arc<ClipboardImage>> {
        let position = ratatui::layout::Position::new(column, row);
        self.chat
            .attachment_remove_buttons
            .borrow()
            .iter()
            .find(|(area, _)| area.contains(position))
            .map(|(_, image)| Arc::clone(image))
    }

    fn transcript_block_at(&self, column: u16, row: u16) -> Option<String> {
        use ratatui::layout::Position;

        let area = self.chat.transcript_area.get();
        if !area.contains(Position::new(column, row)) {
            return None;
        }
        let scroll = if self.chat.auto_scroll {
            self.chat.max_scroll.get()
        } else {
            self.chat.scroll_offset.min(self.chat.max_scroll.get())
        };
        let line = scroll.saturating_add(row - area.y);
        self.chat
            .block_line_ranges
            .borrow()
            .iter()
            .find(|range| (range.start..=range.end).contains(&line))
            .map(|range| range.id.clone())
    }

    fn activate_clicked_conversation_block(&mut self, id: &str) {
        let blocks = self.conversation_blocks();
        let Some((index, block)) = blocks.iter().enumerate().find(|(_, block)| block.id == id)
        else {
            return;
        };
        if let ConversationBlockKind::SubAgent { child } = block.kind {
            self.resume_session(child.child_session_id.clone());
        } else if block.expandable() {
            self.focus_conversation_block_at(index);
            self.toggle_conversation_details();
        }
    }

    /// Scroll the chat transcript down by `delta` lines, clamped to
    /// `chat.max_scroll` (see its doc comment) so repeated presses past the
    /// bottom don't leave the opposite key needing an equal number of presses
    /// before the view visibly moves.
    fn chat_scroll_down(&mut self, delta: u16) {
        let max_scroll = self.chat.max_scroll.get();
        let current = if self.chat.auto_scroll {
            max_scroll
        } else {
            self.chat.scroll_offset.min(max_scroll)
        };
        self.chat.scroll_offset = current.saturating_add(delta).min(max_scroll);
        self.chat.auto_scroll = self.chat.scroll_offset >= max_scroll;
        if self.chat.auto_scroll {
            self.chat.unseen_updates = 0;
        }
    }

    /// Scroll the chat transcript up by `delta` lines; naturally bounded at 0.
    fn chat_scroll_up(&mut self, delta: u16) {
        let current = if self.chat.auto_scroll {
            self.chat.max_scroll.get()
        } else {
            self.chat.scroll_offset.min(self.chat.max_scroll.get())
        };
        self.chat.auto_scroll = false;
        self.chat.scroll_offset = current.saturating_sub(delta);
    }

    /// `g`: jump to the top of the transcript.
    fn chat_scroll_top(&mut self) {
        self.chat.auto_scroll = false;
        self.chat.scroll_offset = 0;
    }

    /// `G`: jump to the bottom and resume auto-scroll.
    fn chat_scroll_bottom(&mut self) {
        self.chat.auto_scroll = true;
        self.chat.scroll_offset = self.chat.max_scroll.get();
        self.chat.unseen_updates = 0;
    }

    fn focus_last_conversation_block(&mut self) {
        let len = self.conversation_blocks().len();
        if len == 0 {
            self.status_message = "No conversation block to focus".to_string();
            return;
        }
        self.focus_conversation_block_at(len - 1);
    }

    fn focus_conversation_block_at(&mut self, index: usize) {
        let id = self
            .conversation_blocks()
            .get(index)
            .map(|block| block.id.clone());
        let Some(id) = id else {
            return;
        };
        self.chat.focused_block = Some(id.clone());
        self.scroll_to_conversation_block(&id);
        self.status_message = format!(
            "Block focused — {}/{} move · {} use · {} copy · {} composer",
            self.primary_key_hint(
                ActionContext::ConversationBlock,
                ActionId::PreviousConversationBlock,
            ),
            self.primary_key_hint(
                ActionContext::ConversationBlock,
                ActionId::NextConversationBlock,
            ),
            self.primary_key_hint(ActionContext::ConversationBlock, ActionId::Activate),
            self.primary_key_hint(ActionContext::ConversationBlock, ActionId::CopyValue),
            self.primary_key_hint(
                ActionContext::ConversationBlock,
                ActionId::ExitConversationBlocks,
            ),
        );
    }

    fn move_conversation_block_focus(&mut self, delta: i32) {
        let ids = self
            .conversation_blocks()
            .into_iter()
            .map(|block| block.id)
            .collect::<Vec<_>>();
        if ids.is_empty() {
            self.chat.focused_block = None;
            return;
        }
        let current = self
            .chat
            .focused_block
            .as_ref()
            .and_then(|focused| ids.iter().position(|id| id == focused))
            .unwrap_or(ids.len() - 1);
        let next = (current as i64 + delta as i64).clamp(0, (ids.len() - 1) as i64) as usize;
        self.chat.focused_block = Some(ids[next].clone());
        self.scroll_to_conversation_block(&ids[next]);
    }

    fn scroll_to_conversation_block(&mut self, id: &str) {
        let range = self
            .chat
            .block_line_ranges
            .borrow()
            .iter()
            .find(|range| range.id == id)
            .cloned();
        let Some(range) = range else {
            return;
        };
        let height = self.chat.content_height.get().max(1);
        let max_scroll = self.chat.max_scroll.get();
        let current = if self.chat.auto_scroll {
            max_scroll
        } else {
            self.chat.scroll_offset.min(max_scroll)
        };
        self.chat.auto_scroll = false;
        self.chat.scroll_offset = if range.start < current {
            range.start
        } else if range.end >= current.saturating_add(height) {
            range.end.saturating_add(1).saturating_sub(height)
        } else {
            current
        }
        .min(max_scroll);
    }

    fn toggle_conversation_details(&mut self) {
        let focused = self.chat.focused_block.clone();
        if let Some(id) = focused {
            let expandable = self
                .conversation_blocks()
                .into_iter()
                .find(|block| block.id == id)
                .is_some_and(|block| block.expandable());
            if expandable {
                let state = self.chat.block_ui.entry(id).or_default();
                state.expanded = !state.expanded;
                state.scroll = 0;
                self.status_message = if state.expanded {
                    "Focused block expanded".to_string()
                } else {
                    "Focused block collapsed".to_string()
                };
                return;
            }
            self.status_message = "Focused block has no expandable details".to_string();
            return;
        }

        self.toggle_default_tool_details();
    }

    fn toggle_default_tool_details(&mut self) {
        // This default is captured only when future detail blocks are
        // inserted. Existing block state is intentionally untouched.
        self.chat.expand_tools = !self.chat.expand_tools;
        self.status_message = if self.chat.expand_tools {
            "New detail blocks will start expanded".to_string()
        } else {
            "New detail blocks will start collapsed".to_string()
        };
    }

    fn scroll_focused_block(&mut self, delta: i32) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let diff_wrap = self
            .chat
            .block_ui
            .get(&id)
            .map(|state| state.diff_wrap)
            .unwrap_or(true);
        let total = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .map(|block| block.detail_line_count(self.chat.content_width.get(), diff_wrap))
            .unwrap_or(0);
        let state = self.chat.block_ui.entry(id).or_default();
        if !state.expanded || total <= CONVERSATION_DETAIL_VIEWPORT {
            return;
        }
        let max_scroll = total.saturating_sub(CONVERSATION_DETAIL_VIEWPORT);
        state.scroll = (state.scroll as i64 + delta as i64).clamp(0, max_scroll as i64) as usize;
    }

    fn jump_focused_diff_hunk(&mut self, forward: bool) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let width = self.chat.content_width.get().saturating_sub(3) as usize;
        let state = self.chat.block_ui.get(&id).cloned().unwrap_or_default();
        let hunk_offsets = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .and_then(|block| match block.kind {
                ConversationBlockKind::ToolCall { tool, .. } => tool.parse_file_change(),
                _ => None,
            })
            .map(|change| change.hunk_offsets(width, state.diff_wrap));
        let Some(offsets) = hunk_offsets.filter(|offsets| !offsets.is_empty()) else {
            self.status_message = "Focused block has no navigable diff hunks".to_string();
            return;
        };
        let (target_index, target) = if forward {
            offsets
                .iter()
                .enumerate()
                .find(|(_, offset)| **offset > state.scroll)
                .or_else(|| offsets.last().map(|offset| (offsets.len() - 1, offset)))
                .expect("non-empty hunk offsets")
        } else {
            offsets
                .iter()
                .enumerate()
                .rev()
                .find(|(_, offset)| **offset < state.scroll)
                .or_else(|| offsets.first().map(|offset| (0, offset)))
                .expect("non-empty hunk offsets")
        };
        let ui_state = self.chat.block_ui.entry(id).or_default();
        ui_state.expanded = true;
        // Keep the exact hunk offset even when the renderer clamps the last
        // viewport. This preserves deterministic previous/next navigation.
        ui_state.scroll = *target;
        self.status_message = format!("Diff hunk {}/{}", target_index + 1, offsets.len());
    }

    fn toggle_focused_diff_wrap(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let is_diff = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .is_some_and(|block| match block.kind {
                ConversationBlockKind::ToolCall { tool, .. } => tool.parse_file_change().is_some(),
                _ => false,
            });
        if !is_diff {
            self.status_message = "Focused block has no unified diff".to_string();
            return;
        }
        let state = self.chat.block_ui.entry(id).or_default();
        state.diff_wrap = !state.diff_wrap;
        state.scroll = 0;
        self.status_message = if state.diff_wrap {
            "Diff lines wrap; copied content remains exact".to_string()
        } else {
            "Diff lines clipped; press wrap again or copy for exact content".to_string()
        };
    }

    fn activate_focused_conversation_block(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let block = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id);
        match block.map(|block| block.kind) {
            Some(ConversationBlockKind::SubAgent { child, .. }) => {
                let child_id = child.child_session_id.clone();
                self.resume_session(child_id);
            }
            Some(ConversationBlockKind::AssistantMarkdown {
                content,
                streaming: false,
            }) => {
                let (seen_source, fences) = copyable_fences(content);
                if !fences.is_empty() {
                    let entries = fences
                        .into_iter()
                        .map(|fence| FenceCopyEntry {
                            language: fence.language.map(str::to_owned),
                            source: fence.source.to_owned(),
                        })
                        .collect();
                    self.fence_copy_picker = Some(FenceCopyPicker::new(
                        self.chat.context_id,
                        id,
                        content.len(),
                        seen_source.to_owned(),
                        entries,
                    ));
                }
            }
            _ => self.toggle_conversation_details(),
        }
    }

    fn fence_copy_picker_matches_reply(&self) -> bool {
        let Some(picker) = self.fence_copy_picker.as_ref() else {
            return false;
        };
        if self.tab != Tab::Chat
            || self.chat.context_id != picker.context_id
            || self.chat.focused_block.as_ref() != Some(&picker.block_id)
        {
            return false;
        }
        self.conversation_blocks().into_iter().any(|block| {
            block.id == picker.block_id
                && matches!(
                    block.kind,
                    ConversationBlockKind::AssistantMarkdown { content, streaming: false }
                        if content.len() == picker.original_len
                            && content.starts_with(&picker.seen_source)
                )
        })
    }

    fn handle_fence_copy_picker_key(
        &mut self,
        key: KeyEvent,
        copy: impl FnOnce(&str) -> std::io::Result<()>,
    ) {
        let action = self.resolve_context_action(ActionContext::FenceCopyPicker, key);
        if !self.fence_copy_picker_matches_reply() {
            self.fence_copy_picker = None;
            return;
        }
        let Some(picker) = self.fence_copy_picker.as_mut() else {
            return;
        };
        let page = picker.preview.as_ref().map_or_else(
            || picker.rows_per_page.get(),
            |preview| preview.rows_per_page.get(),
        ) as isize;
        match action {
            Some(ActionId::Cancel) => {
                if picker.preview.take().is_none() {
                    self.fence_copy_picker = None;
                }
            }
            Some(ActionId::Activate) if picker.preview.is_none() => {
                if let Some(entry) = picker.entries.get(picker.selected) {
                    picker.preview = Some(FenceSourcePreview::new(&entry.source));
                }
            }
            Some(ActionId::NavigateUp) => picker.move_vertical(-1),
            Some(ActionId::NavigateDown) => picker.move_vertical(1),
            Some(ActionId::PageUp) => picker.move_vertical(-page),
            Some(ActionId::PageDown) => picker.move_vertical(page),
            Some(ActionId::PanLeft | ActionId::PanRight) => {
                if let Some(preview) = &picker.preview {
                    let columns = if action == Some(ActionId::PanLeft) {
                        -4
                    } else {
                        4
                    };
                    preview.move_by(0, columns);
                }
            }
            Some(ActionId::CopyValue) => {
                if let Some(entry) = picker.entries.get(picker.selected) {
                    match copy(&entry.source) {
                        Ok(()) => self.status_message = "Copied code fence".to_string(),
                        Err(error) => self.notify(
                            NoticeLevel::Error,
                            format!("Failed to copy code fence: {error}"),
                        ),
                    }
                }
            }
            _ => {}
        }
    }

    fn copy_focused_conversation_block(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let value = self
            .conversation_blocks()
            .into_iter()
            .find(|block| block.id == id)
            .map(|block| block.copy_text());
        let Some(value) = value else {
            return;
        };
        match copy_via_osc52(&value) {
            Ok(()) => self.status_message = "Copied focused block".to_string(),
            Err(error) => self.notify(
                NoticeLevel::Error,
                format!("Failed to copy focused block: {error}"),
            ),
        }
    }

    /// Drop focus when its transient block no longer exists (for example, a
    /// question block after a successful answer). Without this guard the
    /// invisible focus owner consumes every composer keystroke until Esc.
    fn normalize_conversation_focus(&mut self) {
        let Some(id) = self.chat.focused_block.clone() else {
            return;
        };
        let exists = self
            .conversation_blocks()
            .into_iter()
            .any(|block| block.id == id);
        if !exists {
            self.chat.focused_block = None;
        }
    }

    /// Scroll the raw config view down by `delta` lines, clamped to
    /// `config.max_scroll` — same rationale as `chat_scroll_down`.
    fn config_scroll_down(&mut self, delta: u16) {
        self.config.scroll_offset = self
            .config
            .scroll_offset
            .saturating_add(delta)
            .min(self.config.max_scroll.get());
    }

    /// Scroll the raw config view up by `delta` lines; naturally bounded at 0.
    fn config_scroll_up(&mut self, delta: u16) {
        self.config.scroll_offset = self.config.scroll_offset.saturating_sub(delta);
    }

    /// Whether an exclusive modal currently owns the keyboard. `F1`/Ctrl+`?`/
    /// Ctrl+L are gated on this so they can't stack a second overlay on top.
    fn any_modal_open(&self) -> bool {
        self.serve_offer.is_some()
            || self.pending_question.is_some()
            || self.pending_delete.is_some()
            || self.pending_schedule_delete.is_some()
            || self.subagent_tree.is_some()
            || self.task_plan.is_some()
            || self.session_picker.is_some()
            || self.model_picker.is_some()
            || self.command_palette.is_some()
            || self.schedule_form.is_some()
            || self.schedule_rename.is_some()
            || self.schedule_cadence.is_some()
            || self.schedule_prompt.is_some()
            || self.schedule_runs.is_some()
            || self.schedule_sessions.is_some()
            || self.fence_copy_picker.is_some()
            || self.config_editor.is_some()
            || self.terminal_settings.is_some()
    }

    fn pending_question_context(&self) -> ActionContext {
        match self.pending_question.as_ref() {
            Some(question) if question.inspecting => ActionContext::QuestionInspect,
            Some(question) if question.number_entry.is_some() => ActionContext::QuestionNumber,
            Some(question) if question.custom.is_some() => ActionContext::QuestionCustom,
            _ => ActionContext::QuestionOptions,
        }
    }

    fn session_picker_context(&self) -> ActionContext {
        match self.session_picker.as_ref().map(|picker| &picker.mode) {
            Some(SessionPickerMode::Rename { .. }) => ActionContext::SessionPickerRename,
            Some(SessionPickerMode::Pinning { .. }) => ActionContext::SessionPickerPinning,
            _ => ActionContext::SessionPickerBrowse,
        }
    }

    fn tab_context(&self) -> ActionContext {
        match self.tab {
            Tab::Chat if self.chat.focused_block.is_some() => ActionContext::ConversationBlock,
            Tab::Chat => ActionContext::Chat,
            Tab::Sessions => ActionContext::Sessions,
            Tab::Mcp => ActionContext::Mcp,
            Tab::Schedules => ActionContext::Schedules,
            Tab::Skills => ActionContext::Skills,
            Tab::Config if self.config.view == ConfigView::Permissions => {
                ActionContext::Permissions
            }
            Tab::Config => ActionContext::Config,
        }
    }

    /// Build the one authoritative precedence stack used by the resolver.
    /// The first context with a binding wins; global bindings are therefore
    /// fallbacks behind the visible modal, overlay, or focused widget.
    fn active_action_contexts(&self) -> Vec<ActionContext> {
        let primary = if self.notifications_visible {
            ActionContext::Notifications
        } else if self.help_visible && !self.any_modal_open() {
            ActionContext::Help
        } else if self.serve_offer.is_some() {
            ActionContext::ServeOffer
        } else if self.pending_question.is_some() {
            self.pending_question_context()
        } else if self.permission_rule_confirm.is_some() {
            ActionContext::PermissionRuleConfirm
        } else if self.permission_delete.is_some() {
            ActionContext::PermissionDeleteConfirm
        } else if self.permission_mode_confirm.is_some() {
            ActionContext::PermissionModeConfirm
        } else if self.pending_delete.is_some() {
            ActionContext::SessionDeleteConfirm
        } else if self.pending_schedule_delete.is_some() {
            ActionContext::ScheduleDeleteConfirm
        } else if self.subagent_tree.is_some() {
            ActionContext::SubagentTree
        } else if self.task_plan.is_some() {
            ActionContext::TaskPlan
        } else if self.session_picker.is_some() {
            self.session_picker_context()
        } else if self.model_picker.is_some() {
            ActionContext::ModelPicker
        } else if self.command_palette.is_some() {
            ActionContext::CommandPalette
        } else if self.schedule_rename.is_some() {
            ActionContext::ScheduleRename
        } else if self.schedule_cadence.is_some() {
            ActionContext::ScheduleInterval
        } else if self.schedule_prompt.is_some() {
            ActionContext::SchedulePrompt
        } else if self.schedule_form.is_some() {
            ActionContext::ScheduleForm
        } else if self.schedule_sessions.is_some() {
            ActionContext::ScheduleSessions
        } else if self.schedule_runs.is_some() {
            ActionContext::ScheduleRuns
        } else if self.fence_copy_picker.is_some() {
            ActionContext::FenceCopyPicker
        } else if self.config_editor.is_some() {
            ActionContext::ConfigEditor
        } else if self.permission_editor.is_some() {
            ActionContext::PermissionEditor
        } else if self.terminal_settings.is_some() {
            ActionContext::TerminalSettings
        } else {
            self.tab_context()
        };

        let mut contexts = vec![primary];
        if primary == ActionContext::ConversationBlock {
            contexts.push(ActionContext::Chat);
        }
        if !self.any_modal_open()
            && !self.help_visible
            && !self.notifications_visible
            && self.tab != Tab::Chat
        {
            contexts.push(ActionContext::Navigation);
        }
        contexts.push(ActionContext::Global);
        contexts
    }

    fn resolve_context_action(
        &mut self,
        context: ActionContext,
        key: KeyEvent,
    ) -> Option<ActionId> {
        self.resolve_action_in(&[context], key)
            .map(|(_, action)| action)
    }

    fn resolve_action_in(
        &mut self,
        contexts: &[ActionContext],
        key: KeyEvent,
    ) -> Option<(ActionContext, ActionId)> {
        if let Some((routed_context, action)) = self.routed_action.take() {
            debug_assert!(contexts.contains(&routed_context));
            return contexts
                .contains(&routed_context)
                .then_some((routed_context, action));
        }
        match self.keymap.resolve(
            contexts,
            &mut self.pending_key_sequence,
            key,
            std::time::Instant::now(),
        ) {
            KeyResolution::Action { context, action } => Some((context, action)),
            KeyResolution::Pending(message) | KeyResolution::Cancelled(message) => {
                self.status_message = message;
                None
            }
            KeyResolution::NoMatch => None,
        }
    }

    /// State-dependent availability shared by direct shortcuts and built-in
    /// command-palette entries. Focus ownership is checked separately because
    /// the palette itself is an exclusive modal.
    fn action_disabled_reason(&self, action: ActionId) -> Option<&'static str> {
        match action.availability() {
            ActionAvailability::Always => None,
            ActionAvailability::Chat if self.tab != Tab::Chat => {
                Some("Switch to Chat before using this action")
            }
            ActionAvailability::Chat
                if action == ActionId::OpenParentSession && self.parent_session_id().is_none() =>
            {
                Some("The active session has no parent")
            }
            ActionAvailability::ActiveRun if !self.chat.streaming => Some("No active run to stop"),
            _ => None,
        }
    }

    fn global_focus_disabled_reason(&self, action: ActionId) -> Option<&'static str> {
        (self.any_modal_open()
            && !matches!(action, ActionId::QuitOrStop | ActionId::ShowNotifications))
        .then_some("Close the active dialog before using this action")
    }

    fn surface_disabled_action(&mut self, action: ActionId, reason: &str) {
        let message = format!("{} — {reason}", action.label());
        if let Some(question) = self.pending_question.as_mut() {
            question.error = Some(message.clone());
        } else if let Some(rename) = self.schedule_rename.as_mut() {
            rename.error = Some(message.clone());
        } else if let Some(cadence) = self.schedule_cadence.as_mut() {
            cadence.error = Some(message.clone());
        } else if let Some(editor) = self.schedule_prompt.as_mut() {
            editor.error = Some(message.clone());
        } else if let Some(form) = self.schedule_form.as_mut() {
            form.error = Some(message.clone());
        } else if let Some(editor) = self.config_editor.as_mut() {
            editor.error = Some(message.clone());
        } else if let Some(editor) = self.permission_editor.as_mut() {
            editor.error = Some(message.clone());
        } else if let Some(confirm) = self.permission_delete.as_mut() {
            confirm.error = Some(message.clone());
        } else if let Some(confirm) = self.permission_mode_confirm.as_mut() {
            confirm.error = Some(message.clone());
        } else if let Some(palette) = self.command_palette.as_mut() {
            palette.error = Some(message.clone());
        } else if let Some(picker) = self.model_picker.as_mut() {
            picker.error = Some(message.clone());
        } else if let Some(picker) = self.session_picker.as_mut() {
            picker.error = Some(message.clone());
        } else if let Some(tree) = self.subagent_tree.as_mut() {
            tree.error = Some(message.clone());
        } else if self.task_plan.is_some() {
            self.chat.task_progress.error = Some(message.clone());
        }
        self.status_message = message;
    }

    /// Resolve and dispatch one key. Raw key semantics live only in the
    /// keymap normalizer and focused text-widget fallbacks below.
    async fn handle_key(&mut self, key: KeyEvent) -> Result<()> {
        if key.kind == KeyEventKind::Release {
            return Ok(());
        }
        self.normalize_conversation_focus();
        let contexts = self.active_action_contexts();
        let primary = contexts[0];
        let resolution = self.keymap.resolve(
            &contexts,
            &mut self.pending_key_sequence,
            key,
            std::time::Instant::now(),
        );
        match resolution {
            KeyResolution::Pending(message) | KeyResolution::Cancelled(message) => {
                self.status_message = message;
            }
            KeyResolution::NoMatch => {
                self.dispatch_context_key(primary, None, key).await?;
            }
            KeyResolution::Action { context, action } => {
                if key.kind == KeyEventKind::Repeat && !action.repeatable() {
                    return Ok(());
                }
                let disabled_reason = self.action_disabled_reason(action).or_else(|| {
                    (context == ActionContext::Global)
                        .then(|| self.global_focus_disabled_reason(action))
                        .flatten()
                });
                if let Some(reason) = disabled_reason {
                    self.surface_disabled_action(action, reason);
                } else if context == ActionContext::Global {
                    self.handle_global_action(action);
                } else if context == ActionContext::Navigation {
                    self.handle_navigation_action(action);
                } else {
                    self.dispatch_context_key(context, Some(action), key)
                        .await?;
                }
            }
        }
        Ok(())
    }

    fn handle_global_action(&mut self, action: ActionId) {
        match action {
            ActionId::QuitOrStop if self.chat.streaming => self.stop_streaming(),
            ActionId::QuitOrStop => self.running = false,
            ActionId::ShowHelp => {
                self.notifications_visible = false;
                self.help_visible = true;
                self.help_scroll = 0;
            }
            ActionId::ShowNotifications => {
                self.help_visible = false;
                self.notifications_visible = true;
                self.notification_scroll = 0;
                self.unseen_alerts = 0;
            }
            ActionId::OpenCommandPalette => {
                self.open_command_palette(CommandPaletteTrigger::Global)
            }
            ActionId::NewSession => self.new_session(),
            ActionId::ReopenPendingQuestion => self.reopen_pending_question(),
            ActionId::OpenModelPicker => self.open_model_picker(),
            ActionId::OpenSessionPicker => self.open_session_picker(),
            ActionId::OpenParentSession => {
                if let Some(parent) = self.parent_session_id().map(str::to_string) {
                    self.resume_session(parent);
                }
            }
            ActionId::OpenSubagentTree => self.open_subagent_tree(),
            ActionId::OpenTaskPlan => self.open_task_plan(),
            ActionId::StopRun => self.stop_streaming(),
            ActionId::ToggleDetails => self.toggle_conversation_details(),
            ActionId::OpenTerminalSettings => {
                self.terminal_settings = Some(SettingsMenu::default());
            }
            ActionId::OpenChatTab => self.open_tab(Tab::Chat),
            ActionId::OpenSessionsTab => self.open_tab(Tab::Sessions),
            ActionId::OpenMcpTab => self.open_tab(Tab::Mcp),
            ActionId::OpenSkillsTab => self.open_tab(Tab::Skills),
            ActionId::OpenConfigTab => self.open_tab(Tab::Config),
            ActionId::OpenPermissionPolicy => self.open_permission_policy(),
            ActionId::TogglePermissionBypass => self.begin_permission_mode_toggle(),
            ActionId::OpenSchedulesTab => self.open_tab(Tab::Schedules),
            ActionId::NextTab => self.open_tab(self.tab.next()),
            ActionId::PreviousTab => self.open_tab(self.tab.prev()),
            _ => {}
        }
    }

    fn open_tab(&mut self, tab: Tab) {
        self.set_tab(tab);
        self.load_tab_data();
    }

    fn set_tab(&mut self, tab: Tab) {
        if self.tab == Tab::Sessions && tab != Tab::Sessions {
            self.sessions.loop_lookup = None;
        }
        self.tab = tab;
    }

    pub(crate) fn workspace_controls_enabled(&self) -> bool {
        self.running && self.active_action_contexts()[0] == self.tab_context()
    }

    fn chat_composer_focused(&self) -> bool {
        self.active_action_contexts()[0] == ActionContext::Chat
    }

    fn cron_editor_focused(&self) -> bool {
        self.schedule_cadence
            .as_ref()
            .is_some_and(|editor| matches!(editor.kind, ScheduleCadenceKind::CronExpression))
            && self.active_action_contexts()[0] == ActionContext::ScheduleInterval
    }

    fn wants_bracketed_paste(&self) -> bool {
        self.chat_composer_focused() || self.cron_editor_focused()
    }

    pub(crate) fn workspace_context_id(&self) -> u64 {
        self.chat.context_id
    }

    pub(crate) fn parent_session_id(&self) -> Option<&str> {
        let session_id = self.chat.session_id.as_deref()?;
        self.chat
            .parent_session_id
            .as_deref()
            .filter(|parent| !parent.trim().is_empty() && *parent != session_id)
    }

    pub(crate) fn has_visible_subagents(&self) -> bool {
        self.chat.parent_terminal_pending
            || !self.chat.sub_agents.is_empty()
            || self
                .chat
                .messages
                .iter()
                .any(|message| !message.sub_agents.is_empty())
    }

    fn handle_workspace_action(&mut self, press: WorkspaceAction) {
        if !self.workspace_controls_enabled()
            || press.tab != self.tab
            || press.context_id != self.workspace_context_id()
        {
            return;
        }
        if self.action_disabled_reason(press.action).is_none() {
            self.pending_key_sequence = None;
            if press.action == ActionId::SendMessage && self.tab == Tab::Chat {
                self.submit_chat_draft();
            } else {
                self.handle_global_action(press.action);
            }
        }
    }

    fn handle_terminal_settings_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::TerminalSettings, key);
        let Some(settings) = self.terminal_settings.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::NavigateUp) => settings.move_selection(-1),
            Some(ActionId::NavigateDown) => settings.move_selection(1),
            Some(ActionId::Activate) => {
                let setting = settings.selected();
                self.activate_terminal_setting(setting);
            }
            Some(ActionId::Cancel) => self.terminal_settings = None,
            _ => {}
        }
    }

    fn activate_terminal_setting(&mut self, setting: TerminalSetting) {
        use crate::theme::ThemePalette;
        match setting {
            TerminalSetting::Appearance => self.set_theme(match self.theme {
                ThemePalette::TrueColor => ThemePalette::Light,
                ThemePalette::Light => ThemePalette::System,
                ThemePalette::System => ThemePalette::NoColor,
                ThemePalette::NoColor => ThemePalette::TrueColor,
            }),
            TerminalSetting::ToolDetails => self.toggle_default_tool_details(),
            TerminalSetting::KeyHints => self.workspace_hints = !self.workspace_hints,
            TerminalSetting::MermaidGlyphs => {
                self.mermaid_glyphs = match self.mermaid_glyphs {
                    MermaidGlyphs::Unicode => MermaidGlyphs::Ascii,
                    MermaidGlyphs::Ascii => MermaidGlyphs::Unicode,
                };
            }
            TerminalSetting::ServerConfig => {
                self.terminal_settings = None;
                self.config.view = ConfigView::Raw;
                self.open_tab(Tab::Config);
            }
            TerminalSetting::Permissions => {
                self.terminal_settings = None;
                self.open_permission_policy();
            }
        }
    }

    fn handle_navigation_action(&mut self, action: ActionId) {
        let index = match action {
            ActionId::SwitchTab1 => Some(0),
            ActionId::SwitchTab2 => Some(1),
            ActionId::SwitchTab3 => Some(2),
            ActionId::SwitchTab4 => Some(3),
            ActionId::SwitchTab5 => Some(4),
            ActionId::SwitchTab6 => Some(5),
            ActionId::ShowHelp => {
                self.help_visible = true;
                self.help_scroll = 0;
                None
            }
            _ => None,
        };
        if let Some(index) = index {
            self.open_tab(Tab::from_index(index).unwrap_or(self.tab));
        }
    }

    async fn dispatch_context_key(
        &mut self,
        context: ActionContext,
        action: Option<ActionId>,
        key: KeyEvent,
    ) -> Result<()> {
        self.routed_action = action.map(|action| (context, action));
        match context {
            ActionContext::Help => self.handle_help_key(key),
            ActionContext::Notifications => self.handle_notifications_key(key),
            ActionContext::ServeOffer => self.handle_serve_offer_key(key),
            ActionContext::QuestionOptions
            | ActionContext::QuestionCustom
            | ActionContext::QuestionNumber
            | ActionContext::QuestionInspect => self.handle_question_key(key).await?,
            ActionContext::SessionDeleteConfirm => self.handle_delete_confirm_key(key).await?,
            ActionContext::ScheduleDeleteConfirm => self.handle_schedule_delete_confirm_key(key),
            ActionContext::PermissionDeleteConfirm => {
                self.handle_permission_delete_confirm_key(key)
            }
            ActionContext::PermissionRuleConfirm => self.handle_permission_rule_confirm_key(key),
            ActionContext::PermissionModeConfirm => self.handle_permission_mode_confirm_key(key),
            ActionContext::SubagentTree => self.handle_subagent_tree_key(key),
            ActionContext::TaskPlan => self.handle_task_plan_key(key),
            ActionContext::SessionPickerBrowse
            | ActionContext::SessionPickerRename
            | ActionContext::SessionPickerPinning => self.handle_session_picker_key(key).await?,
            ActionContext::ModelPicker => self.handle_model_picker_key(key).await?,
            ActionContext::CommandPalette => self.handle_command_palette_key(key),
            ActionContext::ScheduleRename => self.handle_schedule_rename_key(key),
            ActionContext::ScheduleInterval => self.handle_schedule_cadence_key(key),
            ActionContext::SchedulePrompt => self.handle_schedule_prompt_key(key),
            ActionContext::ScheduleForm => self.handle_schedule_form_key(key),
            ActionContext::ScheduleRuns => self.handle_schedule_runs_key(key),
            ActionContext::ScheduleSessions => self.handle_schedule_sessions_key(key),
            ActionContext::FenceCopyPicker => {
                self.handle_fence_copy_picker_key(key, copy_via_osc52)
            }
            ActionContext::ConfigEditor => self.handle_config_editor_key(key)?,
            ActionContext::PermissionEditor => self.handle_permission_editor_key(key)?,
            ActionContext::TerminalSettings => self.handle_terminal_settings_key(key),
            ActionContext::Chat | ActionContext::ConversationBlock => {
                self.handle_chat_key(key).await?
            }
            ActionContext::Sessions => self.handle_sessions_key(key).await?,
            ActionContext::Mcp => self.handle_mcp_key(key).await?,
            ActionContext::Schedules => self.handle_schedules_key(key).await?,
            ActionContext::Skills => self.handle_skills_key(key).await?,
            ActionContext::Config => self.handle_config_key(key),
            ActionContext::Permissions => self.handle_permissions_key(key),
            ActionContext::Global | ActionContext::Navigation => {}
        }
        self.routed_action = None;
        Ok(())
    }

    fn handle_help_key(&mut self, key: KeyEvent) {
        let Some(action) = self.resolve_context_action(ActionContext::Help, key) else {
            return;
        };
        let max = self.help_max_scroll.get();
        match action {
            ActionId::NavigateUp => self.help_scroll = self.help_scroll.saturating_sub(1),
            ActionId::NavigateDown => {
                self.help_scroll = self.help_scroll.saturating_add(1).min(max)
            }
            ActionId::PageUp => self.help_scroll = self.help_scroll.saturating_sub(10),
            ActionId::PageDown => self.help_scroll = self.help_scroll.saturating_add(10).min(max),
            ActionId::JumpFirst => self.help_scroll = 0,
            ActionId::JumpLast => self.help_scroll = max,
            ActionId::Cancel => self.help_visible = false,
            _ => {}
        }
    }

    fn handle_notifications_key(&mut self, key: KeyEvent) {
        let Some(action) = self.resolve_context_action(ActionContext::Notifications, key) else {
            return;
        };
        let max = self.notification_max_scroll.get();
        match action {
            ActionId::NavigateUp => {
                self.notification_scroll = self.notification_scroll.saturating_sub(1)
            }
            ActionId::NavigateDown => {
                self.notification_scroll = self.notification_scroll.saturating_add(1).min(max)
            }
            ActionId::PageUp => {
                self.notification_scroll = self.notification_scroll.saturating_sub(10)
            }
            ActionId::PageDown => {
                self.notification_scroll = self.notification_scroll.saturating_add(10).min(max)
            }
            ActionId::JumpFirst => self.notification_scroll = 0,
            ActionId::JumpLast => self.notification_scroll = max,
            ActionId::Activate => {
                let session_id = self
                    .notifications
                    .iter()
                    .rev()
                    .find_map(|notification| notification.session_id.clone());
                if let Some(session_id) = session_id {
                    self.notifications_visible = false;
                    if session_id.starts_with("@local:") {
                        if !self.activate_cached_session(&session_id) {
                            self.status_message =
                                "The originating local chat is no longer cached".to_string();
                        }
                    } else {
                        self.resume_session(session_id);
                    }
                } else {
                    self.status_message = "No background-session notification to open".to_string();
                }
            }
            ActionId::Cancel => self.notifications_visible = false,
            _ => {}
        }
    }

    /// Drive the startup "start a local server?" offer (`ServeOffer`):
    /// `y`/Enter starts the spawn flow (`spawn_local_server`); `n`/Esc
    /// dismisses without spawning, leaving the operator to restart with
    /// `--auto-serve` or start `bamboo serve` themselves. Every other key is
    /// swallowed — see the modal-precedence doc on `handle_key`.
    fn handle_serve_offer_key(&mut self, key: KeyEvent) {
        let Some(action) = self.resolve_context_action(ActionContext::ServeOffer, key) else {
            return;
        };
        match action {
            ActionId::Confirm => {
                self.serve_offer = None;
                self.spawn_local_server();
            }
            ActionId::Reject => {
                self.serve_offer = None;
                self.status_message =
                    "Not connected — restart with --auto-serve or start 'bamboo serve' yourself"
                        .to_string();
            }
            _ => {}
        }
    }

    /// Resolve the `bamboo` binary and spawn `bamboo serve` as an auto-serve
    /// child. Everything here is off the UI loop except the actual
    /// `Command::spawn()` call, which is synchronous but non-blocking (it
    /// forks/execs and returns immediately, it doesn't wait on the child) —
    /// only the health-poll wait *after* the spawn is a `tokio::spawn`'d
    /// task. The `Child` is created and stored here (not inside that task)
    /// so it lands in `self.spawned_server` — and hence gets `kill_on_drop`
    /// protection — before this function returns, rather than floating in a
    /// detached task with no owner in the meantime.
    fn spawn_local_server(&mut self) {
        let Some(bin) = discover_bamboo_bin(
            std::env::var_os("BAMBOO_BIN").map(PathBuf::from),
            std::env::current_exe()
                .ok()
                .as_deref()
                .and_then(Path::parent),
            std::env::var("PATH").ok().as_deref(),
        ) else {
            self.notify(
                NoticeLevel::Error,
                "Can't find a `bamboo` binary to auto-start — set BAMBOO_BIN or add it to PATH",
            );
            return;
        };

        // `serve`'s stdout is NOT quiet (tracing_subscriber fmt lines plus a
        // raw `println!`) — inheriting it here would corrupt this
        // alternate-screen TUI, so both streams are redirected to a log file
        // instead (mirrors bodhi's sidecar, which drains and re-logs rather
        // than inheriting).
        let log_path = std::env::temp_dir().join("bamboo-tui-server.log");
        let (stdout_file, stderr_file) = match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .and_then(|f| Ok((f.try_clone()?, f)))
        {
            Ok(files) => files,
            Err(e) => {
                self.notify(
                    NoticeLevel::Error,
                    format!("Failed to open server log {}: {e}", log_path.display()),
                );
                return;
            }
        };

        let mut args = vec![
            "serve".to_string(),
            // Crash-safe orphan guard: `serve` exits if this TUI process
            // disappears without running any cleanup (SIGKILL) — the second
            // line of defense behind `spawned_server`'s `kill_on_drop`.
            "--parent-pid".to_string(),
            std::process::id().to_string(),
        ];
        let (host, port) = parse_authority(&self.client.base_url);
        if let Some(port) = port {
            if port != DEFAULT_SERVER_PORT {
                args.push("--port".to_string());
                args.push(port.to_string());
                args.push("--bind".to_string());
                args.push(if host.is_empty() {
                    DEFAULT_SERVER_BIND.to_string()
                } else {
                    host
                });
            }
        }

        let mut command = Command::new(&bin);
        command
            .args(&args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::from(stdout_file))
            .stderr(std::process::Stdio::from(stderr_file))
            .kill_on_drop(true);

        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(e) => {
                self.notify(
                    NoticeLevel::Error,
                    format!(
                        "Failed to spawn {} serve: {e} (log: {})",
                        bin.display(),
                        log_path.display()
                    ),
                );
                return;
            }
        };
        // `Child::id()` only returns `None` once the child has already been
        // reaped (`wait`ed on) — never true immediately after a successful
        // `spawn()`, so `0` here is unreachable in practice, not a silently
        // wrong pid.
        let pid = child.id().unwrap_or(0);

        let Some(tx) = self.event_tx.clone() else {
            // No event loop to report back to (shouldn't happen — `run` sets
            // this before the health check that leads here) — best-effort
            // kill so an orphaned child isn't left behind either.
            let _ = child.start_kill();
            return;
        };
        self.spawned_server = Some(child);
        self.status_message = "Starting local server...".to_string();

        let client = self.client.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
            loop {
                if matches!(client.health().await, Ok(true)) {
                    let _ = tx.send(AppEvent::LocalServerReady(Ok(pid)));
                    return;
                }
                if tokio::time::Instant::now() >= deadline {
                    let _ = tx.send(AppEvent::LocalServerReady(Err(format!(
                        "local server did not become healthy within 20s (log: {})",
                        log_path.display()
                    ))));
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
        });
    }

    fn dismiss_pending_question(&mut self) {
        self.supersede_pending_answer();
        self.dismissed_question = self.pending_question.take();
        let reopen = self.action_key_phrase(
            ActionContext::Global,
            ActionId::ReopenPendingQuestion,
            "reopens",
        );
        let stop =
            self.action_key_phrase(ActionContext::Global, ActionId::QuitOrStop, "stops the run");
        self.status_message =
            format!("Question dismissed (still pending on the server — {reopen}, {stop})");
    }

    fn quick_answer_index(action: ActionId) -> Option<usize> {
        match action {
            ActionId::QuickAnswer1 => Some(0),
            ActionId::QuickAnswer2 => Some(1),
            ActionId::QuickAnswer3 => Some(2),
            ActionId::QuickAnswer4 => Some(3),
            ActionId::QuickAnswer5 => Some(4),
            ActionId::QuickAnswer6 => Some(5),
            ActionId::QuickAnswer7 => Some(6),
            ActionId::QuickAnswer8 => Some(7),
            ActionId::QuickAnswer9 => Some(8),
            _ => None,
        }
    }

    fn handle_permission_question_action(&mut self, action: Option<ActionId>) {
        enum Next {
            None,
            Dismiss,
            Submit(PermissionDecision),
            Copy(String),
        }

        let next = {
            let Some(question) = self.pending_question.as_mut() else {
                return;
            };
            if question.submitting {
                return;
            }
            let ActiveQuestionKind::Permission(permission) = &mut question.kind else {
                return;
            };
            if question.inspecting {
                match action {
                    Some(ActionId::Cancel) => {
                        match permission.inspect_target {
                            Some(PermissionInspectTarget::Matcher {
                                decision,
                                matcher_index,
                            }) => {
                                permission.reviewed_matcher = Some((decision, matcher_index));
                            }
                            Some(PermissionInspectTarget::GlobalScope { matcher_index }) => {
                                permission.reviewed_matcher =
                                    Some((PermissionDecisionKind::AllowGlobal, matcher_index));
                                permission.global_scope_reviewed = true;
                            }
                            Some(PermissionInspectTarget::Request) | None => {}
                        }
                        question.inspecting = false;
                        question.inspect_scroll = 0;
                        permission.inspect_target = None;
                        Next::None
                    }
                    Some(ActionId::CopyValue) => Next::Copy(permission.inspector_text()),
                    other => {
                        question.navigate_inspector(other);
                        Next::None
                    }
                }
            } else {
                match permission.stage {
                    PermissionStage::Decision => {
                        let len = permission.request.allowed_decisions.len();
                        match action {
                            Some(ActionId::NavigateUp) => {
                                question.selected = question.selected.saturating_sub(1);
                                question.error = None;
                                Next::None
                            }
                            Some(ActionId::NavigateDown) => {
                                question.selected = question
                                    .selected
                                    .saturating_add(1)
                                    .min(len.saturating_sub(1));
                                question.error = None;
                                Next::None
                            }
                            Some(quick) if Self::quick_answer_index(quick).is_some() => {
                                let index = Self::quick_answer_index(quick).unwrap_or_default();
                                if index < len {
                                    question.selected = index;
                                }
                                Next::None
                            }
                            Some(ActionId::Activate) => {
                                let Some(decision) = permission
                                    .request
                                    .allowed_decisions
                                    .get(question.selected)
                                    .copied()
                                else {
                                    question.error = Some(
                                        "The server did not supply an allowed decision".to_string(),
                                    );
                                    return;
                                };
                                if decision.remembers() {
                                    if permission.request.suggested_matchers.is_empty() {
                                        question.error = Some(
                                        "The server supplied no safe matcher for this remembered decision"
                                            .to_string(),
                                    );
                                        Next::None
                                    } else {
                                        permission.matcher_selected = 0;
                                        permission.stage = PermissionStage::Matcher(decision);
                                        permission.reviewed_matcher = None;
                                        permission.global_scope_reviewed = false;
                                        question.error = None;
                                        Next::None
                                    }
                                } else {
                                    match build_permission_decision(
                                        &permission.request,
                                        decision,
                                        None,
                                        false,
                                    ) {
                                        Ok(decision) => Next::Submit(decision),
                                        Err(error) => {
                                            question.error = Some(error);
                                            Next::None
                                        }
                                    }
                                }
                            }
                            Some(ActionId::InspectValue) => {
                                permission.inspect_target = Some(PermissionInspectTarget::Request);
                                question.inspecting = true;
                                question.inspect_scroll = 0;
                                Next::None
                            }
                            Some(ActionId::Cancel) => Next::Dismiss,
                            _ => Next::None,
                        }
                    }
                    PermissionStage::Matcher(decision) => {
                        let len = permission.request.suggested_matchers.len();
                        match action {
                            Some(ActionId::NavigateUp) => {
                                permission.matcher_selected =
                                    permission.matcher_selected.saturating_sub(1);
                                permission.reviewed_matcher = None;
                                permission.global_scope_reviewed = false;
                                question.error = None;
                                Next::None
                            }
                            Some(ActionId::NavigateDown) => {
                                permission.matcher_selected = permission
                                    .matcher_selected
                                    .saturating_add(1)
                                    .min(len.saturating_sub(1));
                                permission.reviewed_matcher = None;
                                permission.global_scope_reviewed = false;
                                question.error = None;
                                Next::None
                            }
                            Some(ActionId::Activate) => {
                                let selection = (decision, permission.matcher_selected);
                                if permission.reviewed_matcher != Some(selection) {
                                    permission.inspect_target =
                                        if decision == PermissionDecisionKind::AllowGlobal {
                                            Some(PermissionInspectTarget::GlobalScope {
                                                matcher_index: permission.matcher_selected,
                                            })
                                        } else {
                                            Some(PermissionInspectTarget::Matcher {
                                                decision,
                                                matcher_index: permission.matcher_selected,
                                            })
                                        };
                                    question.inspecting = true;
                                    question.inspect_scroll = 0;
                                    question.error = Some(
                                    "Review the exact remembered scope and matcher before submission"
                                        .to_string(),
                                );
                                    Next::None
                                } else if decision == PermissionDecisionKind::AllowGlobal {
                                    permission.stage = PermissionStage::GlobalConfirm {
                                        matcher_index: permission.matcher_selected,
                                    };
                                    question.error = None;
                                    Next::None
                                } else {
                                    match build_permission_decision(
                                        &permission.request,
                                        decision,
                                        Some(permission.matcher_selected),
                                        false,
                                    ) {
                                        Ok(decision) => Next::Submit(decision),
                                        Err(error) => {
                                            question.error = Some(error);
                                            Next::None
                                        }
                                    }
                                }
                            }
                            Some(ActionId::InspectValue) => {
                                permission.inspect_target =
                                    Some(PermissionInspectTarget::Matcher {
                                        decision,
                                        matcher_index: permission.matcher_selected,
                                    });
                                question.inspecting = true;
                                question.inspect_scroll = 0;
                                Next::None
                            }
                            Some(ActionId::Cancel) => {
                                permission.stage = PermissionStage::Decision;
                                question.selected = 0;
                                permission.reviewed_matcher = None;
                                permission.global_scope_reviewed = false;
                                permission.inspect_target = None;
                                question.error = None;
                                Next::None
                            }
                            _ => Next::None,
                        }
                    }
                    PermissionStage::GlobalConfirm { matcher_index } => match action {
                        Some(ActionId::Activate) if !permission.global_scope_reviewed => {
                            permission.inspect_target =
                                Some(PermissionInspectTarget::GlobalScope { matcher_index });
                            question.inspecting = true;
                            question.inspect_scroll = 0;
                            question.error = Some(
                                "Review the exact GLOBAL scope and matcher before confirmation"
                                    .to_string(),
                            );
                            Next::None
                        }
                        Some(ActionId::Activate) => {
                            match build_permission_decision(
                                &permission.request,
                                PermissionDecisionKind::AllowGlobal,
                                Some(matcher_index),
                                true,
                            ) {
                                Ok(decision) => Next::Submit(decision),
                                Err(error) => {
                                    question.error = Some(error);
                                    permission.stage = PermissionStage::Decision;
                                    Next::None
                                }
                            }
                        }
                        Some(ActionId::InspectValue) => {
                            permission.inspect_target =
                                Some(PermissionInspectTarget::GlobalScope { matcher_index });
                            question.inspecting = true;
                            question.inspect_scroll = 0;
                            Next::None
                        }
                        Some(ActionId::Cancel) => {
                            permission.stage =
                                PermissionStage::Matcher(PermissionDecisionKind::AllowGlobal);
                            permission.global_scope_reviewed = false;
                            permission.inspect_target = None;
                            Next::None
                        }
                        _ => Next::None,
                    },
                }
            }
        };

        match next {
            Next::Submit(decision) => {
                self.submit_question(QuestionSubmission::Permission(decision))
            }
            Next::Dismiss => self.dismiss_pending_question(),
            Next::Copy(value) => match copy_via_osc52(&value) {
                Ok(()) => self.status_message = "Copied exact permission details".to_string(),
                Err(error) => {
                    self.notify(NoticeLevel::Error, format!("Failed to copy text: {error}"))
                }
            },
            Next::None => {}
        }
    }

    fn handle_child_approval_action(&mut self, action: Option<ActionId>) {
        enum Next {
            None,
            Dismiss,
            Copy(String),
            Submit {
                parent_session_id: String,
                child_session_id: String,
                child_attempt: u32,
                request_id: String,
                expected_version: u64,
                approved: bool,
            },
        }
        let next = {
            let Some(question) = self.pending_question.as_mut() else {
                return;
            };
            if question.submitting {
                return;
            }
            let ActiveQuestionKind::ChildApproval(child) = &mut question.kind else {
                return;
            };
            if question.inspecting {
                match action {
                    Some(ActionId::Cancel) => {
                        question.inspecting = false;
                        question.inspect_scroll = 0;
                        child.exact_reviewed = true;
                        Next::None
                    }
                    Some(ActionId::CopyValue) => Next::Copy(child.inspector_text()),
                    other => {
                        question.navigate_inspector(other);
                        Next::None
                    }
                }
            } else {
                match action {
                    Some(ActionId::NavigateUp) => {
                        question.selected = question.selected.saturating_sub(1);
                        Next::None
                    }
                    Some(ActionId::NavigateDown) => {
                        question.selected = question.selected.saturating_add(1).min(1);
                        Next::None
                    }
                    Some(quick) if Self::quick_answer_index(quick).is_some() => {
                        let index = Self::quick_answer_index(quick).unwrap_or_default();
                        if index < 2 {
                            question.selected = index;
                        }
                        Next::None
                    }
                    Some(ActionId::Activate) if question.selected == 0 && !child.exact_reviewed => {
                        question.inspecting = true;
                        question.inspect_scroll = 0;
                        question.error = Some(
                            "Review the exact child identity and resource before approval"
                                .to_string(),
                        );
                        Next::None
                    }
                    Some(ActionId::Activate) => Next::Submit {
                        parent_session_id: child.parent_session_id.clone(),
                        child_session_id: child.child_session_id.clone(),
                        child_attempt: child.child_attempt,
                        request_id: child.request_id.clone(),
                        expected_version: child.version,
                        approved: question.selected == 0,
                    },
                    Some(ActionId::InspectValue) => {
                        question.inspecting = true;
                        question.inspect_scroll = 0;
                        Next::None
                    }
                    Some(ActionId::Cancel) => Next::Dismiss,
                    _ => Next::None,
                }
            }
        };
        match next {
            Next::Submit {
                parent_session_id,
                child_session_id,
                child_attempt,
                request_id,
                expected_version,
                approved,
            } => self.submit_question(QuestionSubmission::ChildApproval {
                parent_session_id,
                child_session_id,
                child_attempt,
                request_id,
                expected_version,
                approved,
            }),
            Next::Copy(value) => match copy_via_osc52(&value) {
                Ok(()) => self.status_message = "Copied exact child approval details".to_string(),
                Err(error) => {
                    self.notify(NoticeLevel::Error, format!("Failed to copy text: {error}"))
                }
            },
            Next::Dismiss => self.dismiss_pending_question(),
            Next::None => {}
        }
    }

    fn handle_unavailable_permission_action(&mut self, action: Option<ActionId>) {
        match action {
            Some(ActionId::Activate) => {
                if let Some(session_id) = self.chat.session_id.clone() {
                    self.status_message =
                        "Retrying typed permission contract recovery...".to_string();
                    self.reconcile_pending_question_after_stream_connect(session_id);
                }
            }
            Some(ActionId::Cancel) => self.dismiss_pending_question(),
            _ => {}
        }
    }

    /// Drive the pending-question modal. Returns an answer to submit (if the
    /// keystroke commits one) without holding a borrow across the async submit.
    async fn handle_question_key(&mut self, key: KeyEvent) -> Result<()> {
        enum QAction {
            None,
            Dismiss,
            CloseCustom,
            Submit(String),
            Copy(String),
        }

        let context = self.pending_question_context();
        let key_action = self.resolve_context_action(context, key);

        match self
            .pending_question
            .as_ref()
            .map(|question| &question.kind)
        {
            Some(ActiveQuestionKind::Permission(_)) => {
                self.handle_permission_question_action(key_action);
                return Ok(());
            }
            Some(ActiveQuestionKind::PermissionUnavailable { .. }) => {
                self.handle_unavailable_permission_action(key_action);
                return Ok(());
            }
            Some(ActiveQuestionKind::ChildApproval(_)) => {
                self.handle_child_approval_action(key_action);
                return Ok(());
            }
            _ => {}
        }

        let action = {
            let Some(q) = self.pending_question.as_mut() else {
                return Ok(());
            };
            if q.submitting {
                // An answer POST is in flight: swallow every key. This both
                // prevents a double-submit on repeated Enter and keeps the
                // question from being dismissed/mutated out from under the
                // request (Ctrl+C at the top of `handle_key` still preempts).
                return Ok(());
            }

            if q.inspecting {
                match key_action {
                    Some(ActionId::Cancel) => {
                        q.inspecting = false;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    Some(ActionId::ToggleInspectorPane) if !q.options.is_empty() => {
                        q.inspect_option = !q.inspect_option;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    Some(ActionId::CopyValue) => {
                        let value = if q.inspect_option {
                            q.options.get(q.selected).cloned().unwrap_or_default()
                        } else {
                            q.question.clone()
                        };
                        QAction::Copy(value)
                    }
                    other => {
                        q.navigate_inspector(other);
                        QAction::None
                    }
                }
            } else if let Some(entry) = q.number_entry.as_mut() {
                match key_action {
                    Some(ActionId::Backspace) => {
                        entry.pop();
                        QAction::None
                    }
                    Some(ActionId::Cancel) => {
                        q.number_entry = None;
                        QAction::None
                    }
                    Some(ActionId::Activate) => {
                        let requested = entry.parse::<usize>().ok();
                        q.number_entry = None;
                        match requested.and_then(|number| number.checked_sub(1)) {
                            Some(index) if index < q.options.len() => {
                                q.selected = index;
                                q.error = None;
                            }
                            _ => {
                                q.error = Some("That option number does not exist".to_string());
                            }
                        }
                        QAction::None
                    }
                    _ => {
                        if let Some(digit) = text_character(key).filter(char::is_ascii_digit) {
                            entry.push(digit);
                        }
                        QAction::None
                    }
                }
            } else if let Some(buf) = q.custom.as_mut() {
                // Free-text entry mode.
                match key_action {
                    Some(ActionId::Activate) => {
                        if buf.trim().is_empty() {
                            QAction::None
                        } else {
                            QAction::Submit(buf.clone())
                        }
                    }
                    Some(ActionId::Cancel) => {
                        // Back to option-select if there were options, else dismiss.
                        if q.options.is_empty() {
                            QAction::Dismiss
                        } else {
                            QAction::CloseCustom
                        }
                    }
                    Some(ActionId::Backspace) => {
                        buf.pop();
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::InspectValue) => {
                        q.inspecting = true;
                        q.inspect_option = false;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    _ => {
                        if let Some(character) = text_character(key) {
                            buf.push(character);
                            q.error = None;
                        }
                        QAction::None
                    }
                }
            } else {
                // Option-select mode.
                match key_action {
                    Some(ActionId::NavigateUp) => {
                        q.selected = q.selected.saturating_sub(1);
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::NavigateDown) => {
                        if q.selected + 1 < q.options.len() {
                            q.selected += 1;
                        }
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::PageUp) => {
                        q.selected = q.selected.saturating_sub(5);
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::PageDown) => {
                        q.selected = q
                            .selected
                            .saturating_add(5)
                            .min(q.options.len().saturating_sub(1));
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::JumpFirst) => {
                        q.selected = 0;
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::JumpLast) => {
                        q.selected = q.options.len().saturating_sub(1);
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::CustomAnswer) if q.allow_custom => {
                        // Switch to free-text entry without discarding a draft
                        // entered before dismissal/session switching.
                        q.custom = Some(std::mem::take(&mut q.custom_draft));
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::NumberAnswer) if !q.options.is_empty() => {
                        q.number_entry = Some(String::new());
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::InspectValue) => {
                        q.inspecting = true;
                        q.inspect_option = false;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    Some(ActionId::CopyValue) => {
                        let value = q
                            .options
                            .get(q.selected)
                            .cloned()
                            .unwrap_or_else(|| q.question.clone());
                        QAction::Copy(value)
                    }
                    Some(ActionId::Activate) => q
                        .options
                        .get(q.selected)
                        .cloned()
                        .map(QAction::Submit)
                        .unwrap_or(QAction::None),
                    Some(
                        quick @ (ActionId::QuickAnswer1
                        | ActionId::QuickAnswer2
                        | ActionId::QuickAnswer3
                        | ActionId::QuickAnswer4
                        | ActionId::QuickAnswer5
                        | ActionId::QuickAnswer6
                        | ActionId::QuickAnswer7
                        | ActionId::QuickAnswer8
                        | ActionId::QuickAnswer9),
                    ) => {
                        let idx = match quick {
                            ActionId::QuickAnswer1 => 0,
                            ActionId::QuickAnswer2 => 1,
                            ActionId::QuickAnswer3 => 2,
                            ActionId::QuickAnswer4 => 3,
                            ActionId::QuickAnswer5 => 4,
                            ActionId::QuickAnswer6 => 5,
                            ActionId::QuickAnswer7 => 6,
                            ActionId::QuickAnswer8 => 7,
                            ActionId::QuickAnswer9 => 8,
                            _ => unreachable!(),
                        };
                        q.options
                            .get(idx)
                            .cloned()
                            .map(QAction::Submit)
                            .unwrap_or(QAction::None)
                    }
                    Some(ActionId::Cancel) => QAction::Dismiss,
                    _ => QAction::None,
                }
            }
        };

        match action {
            QAction::Submit(answer) => {
                self.submit_question(QuestionSubmission::Clarification(answer))
            }
            QAction::CloseCustom => {
                if let Some(question) = self.pending_question.as_mut() {
                    question.custom_draft = question.custom.take().unwrap_or_default();
                }
            }
            QAction::Copy(value) => match copy_via_osc52(&value) {
                Ok(()) => self.status_message = "Copied exact text".to_string(),
                Err(error) => {
                    self.notify(NoticeLevel::Error, format!("Failed to copy text: {error}"))
                }
            },
            QAction::Dismiss => self.dismiss_pending_question(),
            QAction::None => {}
        }
        Ok(())
    }

    fn stash_question_drafts(&mut self) {
        let drafts = [
            self.pending_question.as_ref(),
            self.dismissed_question.as_ref(),
        ]
        .into_iter()
        .flatten()
        .filter(|question| question.allow_custom)
        .map(|question| (question.draft_key(), question.draft().to_string()))
        .collect::<Vec<_>>();
        for (key, draft) in drafts {
            self.store_question_draft(key, draft);
        }
    }

    fn store_question_draft(&mut self, key: QuestionDraftKey, draft: String) {
        self.question_draft_order
            .retain(|existing| existing != &key);
        if draft.is_empty() {
            self.question_drafts.remove(&key);
            return;
        }

        self.question_drafts.insert(key.clone(), draft);
        self.question_draft_order.push_back(key);
        while self.question_draft_order.len() > MAX_QUESTION_DRAFTS {
            if let Some(oldest) = self.question_draft_order.pop_front() {
                self.question_drafts.remove(&oldest);
            }
        }
    }

    fn take_question_draft(&mut self, key: &QuestionDraftKey) -> Option<String> {
        let draft = self.question_drafts.remove(key);
        if draft.is_some() {
            self.question_draft_order.retain(|existing| existing != key);
        }
        draft
    }

    fn remove_question_drafts_for_identity(&mut self, identity: &QuestionIdentity) {
        self.question_drafts
            .retain(|key, _| &key.identity != identity);
        self.question_draft_order
            .retain(|key| &key.identity != identity);
    }

    fn show_confirmed_pending_question(&mut self, session_id: String, pending: &PendingQuestion) {
        self.chat.queued_chat_input = None;
        self.stash_question_drafts();
        self.supersede_pending_answer();
        self.pending_question = Some(self.question_from_pending(session_id.clone(), pending));
        self.chat.note_update();
        // An answer can start the successor before its HTTP response returns.
        self.attach_stream(session_id);
        self.chat.streaming = true;
        self.chat.run_status.restore_summary(false, true, None);
        self.status_message = "Question reopened".to_string();
    }

    fn question_from_pending(
        &mut self,
        session_id: String,
        pending: &PendingQuestion,
    ) -> ActiveQuestion {
        let exact_key = QuestionDraftKey::new(
            session_id.clone(),
            pending.tool_call_id.clone(),
            pending.question.clone(),
            pending.options.clone().unwrap_or_default(),
            pending.allow_custom,
        );
        let draft = if pending.allow_custom {
            self.take_question_draft(&exact_key).or_else(|| {
                pending.tool_call_id.as_ref()?;
                let legacy_key = QuestionDraftKey::new(
                    session_id.clone(),
                    None,
                    pending.question.clone(),
                    pending.options.clone().unwrap_or_default(),
                    pending.allow_custom,
                );
                self.take_question_draft(&legacy_key)
            })
        } else {
            None
        }
        .unwrap_or_default();
        let ui_id = self.chat.allocate_ui_id("question");
        ActiveQuestion::from_pending(ui_id, session_id, pending, draft)
    }

    fn invalidate_child_approval_snapshot(&mut self) {
        self.child_approval_snapshot_epoch = self.child_approval_snapshot_epoch.wrapping_add(1);
    }

    fn clear_child_approval_context(&mut self) {
        self.invalidate_child_approval_snapshot();
        self.child_approval_revision = 0;
        self.pending_child_approvals.clear();
        let active_is_child = self
            .pending_question
            .as_ref()
            .is_some_and(|question| matches!(question.kind, ActiveQuestionKind::ChildApproval(_)));
        let dismissed_is_child = self
            .dismissed_question
            .as_ref()
            .is_some_and(|question| matches!(question.kind, ActiveQuestionKind::ChildApproval(_)));
        if active_is_child {
            self.supersede_pending_answer();
            self.pending_question = None;
        }
        if dismissed_is_child {
            self.dismissed_question = None;
        }
    }

    fn refresh_child_approvals(&mut self, session_id: String) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        self.invalidate_child_approval_snapshot();
        let epoch = self.child_approval_snapshot_epoch;
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .get_subagent_snapshot()
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ChildApprovalSnapshotLoaded {
                epoch,
                session_id,
                result,
            });
        });
    }

    fn child_question_matches_record(
        question: &ActiveQuestion,
        record: &ChildApprovalRecord,
    ) -> bool {
        matches!(
            &question.kind,
            ActiveQuestionKind::ChildApproval(child)
                if child.parent_session_id == record.parent_session_id
                    && child.child_session_id == record.child_session_id
                    && child.request_id == record.request_id
                    && (question.identity_syncing
                        || child.child_attempt == record.child_attempt)
        )
    }

    fn refresh_child_question(question: &mut ActiveQuestion, queued: &QueuedChildApproval) {
        let record = &queued.record;
        let ActiveQuestionKind::ChildApproval(child) = &mut question.kind else {
            return;
        };
        if child.parent_session_id != record.parent_session_id
            || child.child_session_id != record.child_session_id
            || child.request_id != record.request_id
            || (!question.identity_syncing && child.child_attempt != record.child_attempt)
            || (!question.identity_syncing && child.version > record.version)
        {
            return;
        }
        let exact_identity_changed = child.child_attempt != record.child_attempt
            || child.version != record.version
            || child.tool_name != record.tool_name
            || child.permission != record.permission
            || child.resource != record.resource;
        child.child_attempt = record.child_attempt;
        child.version = record.version;
        child.tool_name.clone_from(&record.tool_name);
        child.permission.clone_from(&record.permission);
        child.resource.clone_from(&record.resource);
        if exact_identity_changed {
            child.exact_reviewed = false;
            question.inspecting = false;
            question.inspect_scroll = 0;
        }
        question.tool_name = Some(record.tool_name.clone());
        question.question = format!(
            "Child {} requests {}",
            record.child_session_id, record.permission
        );
        question.identity_syncing = !queued.authoritative;
        if queued.authoritative {
            question.error = None;
        }
    }

    fn upsert_child_approval(&mut self, mut queued: QueuedChildApproval) {
        queued.record.tool_name = tool_name_for_display(&queued.record.tool_name);
        let record = &queued.record;
        if self.chat.session_id.as_deref() != Some(record.parent_session_id.as_str())
            || record.state != ChildApprovalState::Pending
        {
            return;
        }

        if queued.authoritative {
            self.pending_child_approvals.retain(|existing| {
                existing.authoritative
                    || existing.record.parent_session_id != record.parent_session_id
                    || existing.record.child_session_id != record.child_session_id
                    || existing.record.request_id != record.request_id
            });
        } else if self.pending_child_approvals.iter().any(|existing| {
            existing.record.parent_session_id == record.parent_session_id
                && existing.record.child_session_id == record.child_session_id
                && existing.record.request_id == record.request_id
        }) {
            return;
        }

        let exact_index = self.pending_child_approvals.iter().position(|existing| {
            existing.record.parent_session_id == record.parent_session_id
                && existing.record.child_session_id == record.child_session_id
                && existing.record.child_attempt == record.child_attempt
                && existing.record.request_id == record.request_id
        });
        if let Some(index) = exact_index {
            if self.pending_child_approvals[index].record.version > record.version {
                return;
            }
            self.pending_child_approvals[index] = queued.clone();
        } else {
            self.pending_child_approvals.push_back(queued.clone());
        }

        if let Some(question) = self.pending_question.as_mut().filter(|question| {
            !question.submitting && Self::child_question_matches_record(question, record)
        }) {
            Self::refresh_child_question(question, &queued);
        }
        if let Some(question) = self
            .dismissed_question
            .as_mut()
            .filter(|question| Self::child_question_matches_record(question, record))
        {
            Self::refresh_child_question(question, &queued);
        }
        self.sync_subagent_tree_permissions();
        self.show_next_child_approval();
    }

    fn show_next_child_approval(&mut self) {
        if self.pending_question.is_some() || self.dismissed_question.is_some() {
            return;
        }
        let Some(parent_session_id) = self.chat.session_id.as_deref() else {
            return;
        };
        while self.pending_child_approvals.front().is_some_and(|queued| {
            queued.record.parent_session_id != parent_session_id
                || queued.record.state != ChildApprovalState::Pending
        }) {
            self.pending_child_approvals.pop_front();
        }
        let Some(queued) = self.pending_child_approvals.front().cloned() else {
            return;
        };
        self.supersede_pending_answer();
        let ui_id = self.chat.allocate_ui_id("child-approval");
        self.pending_question = Some(ActiveQuestion::child_approval(ui_id, &queued));
        self.status_message = if queued.authoritative {
            "Child agent requires an approval decision".to_string()
        } else {
            "Synchronizing child approval identity...".to_string()
        };
        self.chat.note_update();
    }

    fn remove_child_approval_generation(
        &mut self,
        parent_session_id: &str,
        child_session_id: &str,
        child_attempt: u32,
        request_id: &str,
        terminal_version: u64,
    ) {
        self.pending_child_approvals.retain(|queued| {
            queued.record.parent_session_id != parent_session_id
                || queued.record.child_session_id != child_session_id
                || queued.record.child_attempt != child_attempt
                || queued.record.request_id != request_id
                || queued.record.version > terminal_version
        });
        self.sync_subagent_tree_permissions();
    }

    fn retire_parent_question_context(&mut self) {
        let active_is_child = self
            .pending_question
            .as_ref()
            .is_some_and(|question| matches!(question.kind, ActiveQuestionKind::ChildApproval(_)));
        let dismissed_is_child = self
            .dismissed_question
            .as_ref()
            .is_some_and(|question| matches!(question.kind, ActiveQuestionKind::ChildApproval(_)));
        if !active_is_child && self.pending_question.is_some() {
            self.supersede_pending_answer();
            self.pending_question = None;
        }
        if !dismissed_is_child {
            self.dismissed_question = None;
        }
        self.show_next_child_approval();
    }

    /// Invalidate any in-flight answer POST by bumping `answer_epoch`. Called
    /// from every site that changes the pending-question context (a new
    /// question arriving, a session switch/resume, the run finalizing, the
    /// modal being dismissed or reopened) so that a late
    /// `AppEvent::AnswerSubmitted` carrying an older epoch is discarded in
    /// `handle_event` instead of applied to a question it doesn't belong to.
    fn supersede_pending_answer(&mut self) {
        if let Some(task) = self.answer_task.take() {
            task.abort();
        }
        self.answer_epoch = self.answer_epoch.wrapping_add(1);
        self.pending_answer_run_started = false;
    }

    /// Submit an answer to the agent's pending question WITHOUT blocking the
    /// event loop: the `respond` POST is spawned off the UI thread (this used
    /// to be awaited inline inside `handle_event`, freezing every redraw/key/
    /// SSE drain until the server replied) and its outcome comes back as
    /// `AppEvent::AnswerSubmitted`. Until then the modal stays open in a
    /// "Submitting answer…" state with input disabled.
    fn submit_question(&mut self, submission: QuestionSubmission) {
        let Some(identity) = self.pending_question.as_ref().map(ActiveQuestion::identity) else {
            return;
        };
        if self.chat.session_id.as_deref() != Some(identity.session_id.as_str()) {
            self.notify(
                NoticeLevel::Warn,
                "Question belongs to a different session; reopen that session before answering",
            );
            return;
        }
        if self
            .pending_question
            .as_ref()
            .is_some_and(|question| question.identity_syncing)
        {
            let child_parent = self.pending_question.as_ref().and_then(|question| {
                if let ActiveQuestionKind::ChildApproval(child) = &question.kind {
                    Some(child.parent_session_id.clone())
                } else {
                    None
                }
            });
            if let Some(question) = self.pending_question.as_mut() {
                question.error = Some(
                    "Waiting for the server's exact question identity; answer not sent".to_string(),
                );
            }
            self.status_message = "Synchronizing question identity...".to_string();
            if let Some(parent_session_id) = child_parent {
                self.refresh_child_approvals(parent_session_id);
            } else {
                self.reconcile_pending_question_after_stream_connect(identity.session_id);
            }
            return;
        }
        if identity.tool_call_id.is_none() {
            if let Some(question) = self.pending_question.as_mut() {
                question.identity_syncing = true;
                question.error = Some(
                    "Waiting for the server's exact question identity; answer not sent".to_string(),
                );
            }
            self.status_message = "Synchronizing question identity...".to_string();
            self.reconcile_pending_question_after_stream_connect(identity.session_id);
            return;
        }
        // The old pause activation can have queued its terminal Complete while
        // its SSE task/readiness flag still looks live. Reusing that generation
        // creates a gap: the server closes it at Complete and a fast successor
        // run can finish before the UI processes Complete and reconnects.
        // Always install and await a fresh subscriber generation before POSTing
        // the answer; attaching also discards any queued terminal from the old
        // pause stream.
        if !self.attach_stream(identity.session_id.clone()) {
            if let Some(question) = self.pending_question.as_mut() {
                question.error = Some("Could not attach the event stream; answer not sent".into());
            }
            return;
        }
        let Some(mut sse_ready) = self.sse_ready.clone() else {
            if let Some(question) = self.pending_question.as_mut() {
                question.error = Some("Event stream is unavailable; answer not sent".into());
            }
            return;
        };
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let Some(q) = self.pending_question.as_mut() else {
            return;
        };
        if q.submitting {
            // Belt-and-braces double-submit guard: `handle_question_key`
            // already swallows every key while in flight.
            return;
        }
        q.submitting = true;
        q.error = None;
        self.pending_answer_run_started = false;

        // Claim a fresh epoch for this submission; the spawned task carries a
        // copy so the handler can tell whether the response still belongs to
        // the current question when it lands.
        self.supersede_pending_answer();
        let epoch = self.answer_epoch;
        let answer = submission.label();
        self.status_message = format!("Submitting answer: {answer}…");

        let client = self.client.clone();
        let session_id = identity.session_id.clone();
        let expected_tool_call_id = identity.tool_call_id.clone();
        let submitted_identity = identity.clone();
        self.answer_task = Some(tokio::spawn(async move {
            let stream_ready = if *sse_ready.borrow() {
                Ok(())
            } else {
                tokio::time::timeout(
                    std::time::Duration::from_secs(15),
                    sse_ready.wait_for(|ready| *ready),
                )
                .await
                .map_err(|_| "timed out waiting for the event stream".to_string())
                .and_then(|result| {
                    result
                        .map(|_| ())
                        .map_err(|_| "event stream closed before subscribing".to_string())
                })
            };
            let result = match stream_ready {
                Ok(()) => match submission {
                    QuestionSubmission::Clarification(answer) => client
                        .respond(&session_id, &answer, expected_tool_call_id.as_deref())
                        .await
                        .map(
                            |auto_resume_status| AnswerSubmissionOutcome::Clarification {
                                auto_resume_status,
                            },
                        ),
                    QuestionSubmission::Permission(decision) => client
                        .submit_permission_decision(&session_id, &decision)
                        .await
                        .map(AnswerSubmissionOutcome::Permission),
                    QuestionSubmission::ChildApproval {
                        parent_session_id,
                        child_session_id,
                        child_attempt,
                        request_id,
                        expected_version,
                        approved,
                    } => client
                        .submit_child_approval(
                            &child_session_id,
                            &ChildApprovalDecision {
                                parent_session_id,
                                child_attempt,
                                request_id,
                                expected_version,
                                approved,
                            },
                        )
                        .await
                        .map(|_| AnswerSubmissionOutcome::ChildApproval),
                },
                Err(message) => Err(RespondFailure::unavailable(format!(
                    "Answer not sent: {message}"
                ))),
            };
            let _ = tx.send(AppEvent::AnswerSubmitted {
                epoch,
                identity: submitted_identity,
                answer,
                result,
            });
        }));
    }

    fn refresh_question_after_rejection(&mut self, identity: QuestionIdentity, error: String) {
        let Some(tx) = self.event_tx.clone() else {
            if let Some(question) = self.pending_question.as_mut() {
                question.submitting = false;
                question.error = Some(error);
            }
            return;
        };
        if let Some(question) = self.pending_question.as_mut() {
            // Keep input disabled until the authoritative pending state is
            // known; retrying during reconciliation could repeat the same
            // stale submission.
            question.error = Some(format!("{error}; refreshing from server..."));
        }
        self.supersede_pending_answer();
        let epoch = self.answer_epoch;
        let session_id = identity.session_id.clone();
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .get_pending_question(&session_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::PendingQuestionRefreshed {
                session_id,
                epoch,
                identity,
                result,
            });
        });
    }

    /// Drive the delete-confirmation modal (`d` on the Sessions tab). `y`/Enter
    /// confirms and spawns the DELETE off the event loop (never `?` on the UI
    /// thread — a failed delete must surface via `notify`, not tear down the
    /// TUI); `n`/Esc cancels without calling the server.
    async fn handle_delete_confirm_key(&mut self, key: KeyEvent) -> Result<()> {
        let Some((id, _title)) = self.pending_delete.clone() else {
            return Ok(());
        };
        let Some(action) = self.resolve_context_action(ActionContext::SessionDeleteConfirm, key)
        else {
            return Ok(());
        };
        match action {
            ActionId::Confirm => {
                self.pending_delete = None;
                if self.deleting_session_id.is_some() {
                    self.notify(
                        NoticeLevel::Warn,
                        "Wait for the current session delete to finish",
                    );
                    return Ok(());
                }
                if self.chat.streaming && self.chat.session_id.as_deref() == Some(id.as_str()) {
                    self.notify(
                        NoticeLevel::Warn,
                        "Stop the active run before deleting its session",
                    );
                    return Ok(());
                }
                let Some(tx) = self.event_tx.clone() else {
                    self.notify(
                        NoticeLevel::Error,
                        "Session delete is not attached to an event loop",
                    );
                    return Ok(());
                };
                self.deleting_session_id = Some(id.clone());
                self.status_message = "Deleting session...".to_string();
                let client = self.client.clone();
                let session_picker_epoch = self.session_picker.as_ref().map(|picker| picker.epoch);
                tokio::spawn(async move {
                    let result = client
                        .delete_session(&id)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(AppEvent::SessionDeleted {
                        session_id: id,
                        result,
                        session_picker_epoch,
                    });
                });
            }
            ActionId::Reject => {
                self.pending_delete = None;
            }
            _ => {}
        }
        Ok(())
    }

    /// Drive the schedule-delete confirmation. The server round-trip is
    /// spawned off the event loop so redraw and input remain responsive.
    fn handle_schedule_delete_confirm_key(&mut self, key: KeyEvent) {
        let Some((id, _name)) = self.pending_schedule_delete.clone() else {
            return;
        };
        let Some(action) = self.resolve_context_action(ActionContext::ScheduleDeleteConfirm, key)
        else {
            return;
        };
        match action {
            ActionId::Confirm => {
                self.pending_schedule_delete = None;
                if self.deleting_schedule_id.is_some() {
                    self.notify(
                        NoticeLevel::Warn,
                        "Wait for the current schedule delete to finish",
                    );
                    return;
                }
                let Some(tx) = self.event_tx.clone() else {
                    self.notify(
                        NoticeLevel::Error,
                        "Schedule delete is not attached to an event loop",
                    );
                    return;
                };
                self.deleting_schedule_id = Some(id.clone());
                self.status_message = "Deleting schedule...".to_string();
                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = client
                        .delete_schedule(&id)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(AppEvent::ScheduleDeleted {
                        schedule_id: id,
                        result,
                    });
                });
            }
            ActionId::Reject => {
                self.pending_schedule_delete = None;
            }
            _ => {}
        }
    }

    /// Load the current tab's data WITHOUT blocking the event loop: mark the
    /// tab loading and spawn the fetch, which posts its result back as an
    /// `AppEvent` handled in `handle_event`.
    fn load_tab_data(&mut self) {
        if self.tab == Tab::Sessions {
            self.sessions.loop_lookup = None;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        match self.tab {
            Tab::Chat => {}
            Tab::Sessions => {
                self.sessions.loading = true;
                let observation_epoch = self.next_summary_observation_epoch();
                self.sessions.summary_observation_epoch = observation_epoch;
                let offset = self.sessions.offset;
                // `0` means "no page size established yet" — let the server
                // pick its own bounded default rather than guessing one here.
                let limit = (self.sessions.page_limit > 0).then_some(self.sessions.page_limit);
                tokio::spawn(async move {
                    let r = client
                        .list_sessions(limit, Some(offset))
                        .await
                        .map_err(|e| e.to_string());
                    let _ = tx.send(AppEvent::SessionsLoaded {
                        observation_epoch,
                        result: r,
                    });
                });
            }
            Tab::Mcp => {
                self.mcp.loading = true;
                tokio::spawn(async move {
                    let r = client.list_mcp_servers().await.map_err(|e| e.to_string());
                    let _ = tx.send(AppEvent::McpServersLoaded(r));
                });
            }
            Tab::Schedules => self.load_schedule_catalog(client, tx),
            Tab::Skills => {
                self.skills.loading = true;
                tokio::spawn(async move {
                    let r = client.list_skills().await.map_err(|e| e.to_string());
                    let _ = tx.send(AppEvent::SkillsLoaded(r));
                });
            }
            Tab::Config => {
                if self.config.view == ConfigView::Permissions {
                    self.permission_policy_epoch = self.permission_policy_epoch.wrapping_add(1);
                    let epoch = self.permission_policy_epoch;
                    self.config.permissions.loading = true;
                    tokio::spawn(async move {
                        let r = client
                            .get_permission_policy()
                            .await
                            .map_err(|e| e.to_string());
                        let _ = tx.send(AppEvent::PermissionPolicyLoaded { epoch, result: r });
                    });
                } else {
                    self.config.loading = true;
                    tokio::spawn(async move {
                        let r = client.get_config().await.map_err(|e| e.to_string());
                        let _ = tx.send(AppEvent::ConfigLoaded(r));
                    });
                }
            }
        }
    }

    fn load_schedule_catalog(&mut self, client: BambooClient, tx: mpsc::UnboundedSender<AppEvent>) {
        let generation = self.schedules.catalog_generation.wrapping_add(1);
        self.schedules.catalog_generation = generation;
        self.schedules.loading = true;
        tokio::spawn(async move {
            let result = client
                .list_schedules()
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::SchedulesLoaded { generation, result });
        });
    }

    fn start_clipboard_paste(&mut self) {
        if !self.chat_composer_focused() || self.chat.reading_clipboard {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let context_id = self.chat.context_id;
        self.chat.reading_clipboard = true;
        self.status_message = "Reading clipboard…".to_string();
        #[cfg(all(test, target_os = "macos"))]
        if let Some(contents) = self.next_clipboard_contents.take() {
            let _ = tx.send(AppEvent::ClipboardRead {
                context_id,
                result: Ok(contents),
            });
            return;
        }
        tokio::spawn(async move {
            let result = tokio::task::spawn_blocking(clipboard::read)
                .await
                .map_err(|error| format!("Clipboard read ended unexpectedly: {error}"))
                .and_then(|result| result.map_err(|error| error.to_string()));
            let _ = tx.send(AppEvent::ClipboardRead { context_id, result });
        });
    }

    fn finish_clipboard_paste(&mut self, result: Result<ClipboardContents, String>) {
        self.chat.reading_clipboard = false;
        match result {
            Ok(ClipboardContents {
                image: Some(image), ..
            }) => {
                let total_bytes = self
                    .chat
                    .composer_attachments
                    .iter()
                    .filter_map(ComposerAttachment::image)
                    .map(|image| image.size())
                    .sum::<usize>();
                if total_bytes + image.size() > clipboard::MAX_IMAGE_BYTES {
                    self.status_message =
                        "Draft screenshots exceed the 18 MiB image limit".to_string();
                } else {
                    self.chat
                        .composer_attachments
                        .push(ComposerAttachment::Image(image));
                    self.status_message = "Screenshot attached".to_string();
                }
            }
            Ok(ClipboardContents {
                text: Some(text), ..
            }) => {
                self.status_message.clear();
                self.insert_composer_text(&text);
            }
            Ok(_) => self.status_message = "The clipboard has no screenshot or text".to_string(),
            Err(error) => self.status_message = error,
        }
    }

    fn insert_composer_text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        if let Some(files) = pasted_files(&text) {
            self.chat
                .composer_attachments
                .extend(files.into_iter().map(ComposerAttachment::File));
            self.status_message = "Backspace at the start removes the last file".to_string();
        } else {
            let text: String = text
                .chars()
                .filter(|character| !character.is_control() || matches!(character, '\n' | '\t'))
                .collect();
            if !text.is_empty() {
                self.chat.textarea.insert_str(text);
            }
        }
    }

    async fn handle_chat_key(&mut self, key: KeyEvent) -> Result<()> {
        self.normalize_conversation_focus();
        let contexts: &[ActionContext] = if self.chat.focused_block.is_some() {
            &[
                ActionContext::ConversationBlock,
                ActionContext::Chat,
                ActionContext::Global,
            ]
        } else {
            &[ActionContext::Chat, ActionContext::Global]
        };
        let resolved = self.resolve_action_in(contexts, key);
        if let Some((ActionContext::ConversationBlock, action)) = resolved {
            self.handle_conversation_block_action(action);
            return Ok(());
        }

        match resolved.map(|(_, action)| action) {
            Some(ActionId::QuitOrStop) if self.chat.streaming => self.stop_streaming(),
            Some(ActionId::QuitOrStop) => self.running = false,
            Some(ActionId::StopRun) if self.chat.streaming => self.stop_streaming(),
            Some(ActionId::StopRun) => {
                self.status_message = "No active run to stop".to_string();
            }
            Some(ActionId::ScrollTranscriptBottom) => self.chat_scroll_bottom(),
            Some(ActionId::ScrollTranscriptTop) => self.chat_scroll_top(),
            Some(ActionId::FocusConversationBlocks) => self.focus_last_conversation_block(),
            Some(ActionId::ToggleDetails) => self.toggle_conversation_details(),
            Some(ActionId::OpenSlashPalette)
                if !self.chat.streaming && self.chat.textarea.cursor() == (0, 0) =>
            {
                self.open_command_palette(CommandPaletteTrigger::Slash);
            }
            Some(ActionId::OpenSlashPalette) => {
                if text_widget_input_allowed(key) {
                    self.chat.textarea.input(key);
                }
            }
            Some(ActionId::ScrollTranscriptDown) => self.chat_scroll_down(10),
            Some(ActionId::ScrollTranscriptUp) => self.chat_scroll_up(10),
            Some(ActionId::InsertNewline) => self.chat.textarea.insert_newline(),
            Some(ActionId::PasteClipboard) => self.start_clipboard_paste(),
            Some(ActionId::SendMessage) => self.submit_chat_draft(),
            None if key.code == KeyCode::Backspace
                && key.modifiers.is_empty()
                && self.chat.textarea.cursor() == (0, 0)
                && self.chat.textarea.selection_range().is_none()
                && !self.chat.composer_attachments.is_empty() =>
            {
                let attachment = self.chat.composer_attachments.pop().unwrap();
                self.status_message = match attachment {
                    ComposerAttachment::File(_) => "File removed",
                    ComposerAttachment::Image(_) => "Screenshot removed",
                }
                .to_string();
            }
            None => {
                if text_widget_input_allowed(key) {
                    self.chat.textarea.input(key);
                }
            }
            Some(_) => {}
        }
        Ok(())
    }

    fn submit_chat_draft(&mut self) {
        if self.chat.reading_clipboard {
            self.status_message =
                "Reading the clipboard — send when the attachment appears".to_string();
            return;
        }
        let text = self.chat.textarea.lines().join("\n");
        let draft = std::iter::once(text.trim())
            .filter(|text| !text.is_empty())
            .chain(self.chat.composer_attachments.iter().filter_map(
                |attachment| match attachment {
                    ComposerAttachment::File(file) => Some(file.path.as_str()),
                    ComposerAttachment::Image(_) => None,
                },
            ))
            .collect::<Vec<_>>()
            .join("\n");
        let loop_command = Self::is_loop_chat_command(&draft);
        if self.chat.streaming && !loop_command {
            self.status_message = format!(
                "Run active — draft preserved; {}",
                self.action_key_phrase(
                    ActionContext::Chat,
                    ActionId::SendMessage,
                    "sends after completion"
                )
            );
            return;
        }
        // Never submit against the old session while a resume is in flight.
        if self.opening_session_id.is_some() {
            self.status_message = "Session is still resuming — message kept as draft".to_string();
            return;
        }
        if self.chat.session_id.as_ref().is_some_and(|session_id| {
            self.deleting_session_id.as_deref() == Some(session_id.as_str())
        }) {
            self.status_message = "Session is being deleted — message kept as draft".to_string();
            return;
        }
        let images = self
            .chat
            .composer_attachments
            .iter()
            .filter_map(ComposerAttachment::image)
            .cloned()
            .collect::<Vec<_>>();
        if draft.is_empty() && images.is_empty() {
            return;
        }
        if loop_command && !images.is_empty() {
            self.status_message = "Remove screenshots before sending a /loop command".to_string();
            return;
        }
        self.send_message(draft, images);
    }

    fn handle_conversation_block_action(&mut self, action: ActionId) {
        match action {
            ActionId::ExitConversationBlocks => {
                self.chat.focused_block = None;
                self.status_message = "Composer focused".to_string();
            }
            ActionId::PreviousConversationBlock => self.move_conversation_block_focus(-1),
            ActionId::NextConversationBlock => self.move_conversation_block_focus(1),
            ActionId::JumpFirst => self.focus_conversation_block_at(0),
            ActionId::JumpLast => {
                let len = self.conversation_blocks().len();
                self.focus_conversation_block_at(len.saturating_sub(1));
            }
            ActionId::ScrollBlockUp => self.scroll_focused_block(-1),
            ActionId::ScrollBlockDown => self.scroll_focused_block(1),
            ActionId::ScrollBlockPageUp => {
                self.scroll_focused_block(-(CONVERSATION_DETAIL_VIEWPORT as i32))
            }
            ActionId::ScrollBlockPageDown => {
                self.scroll_focused_block(CONVERSATION_DETAIL_VIEWPORT as i32)
            }
            ActionId::PreviousDiffHunk => self.jump_focused_diff_hunk(false),
            ActionId::NextDiffHunk => self.jump_focused_diff_hunk(true),
            ActionId::ToggleDiffWrap => self.toggle_focused_diff_wrap(),
            ActionId::ToggleDetails => self.toggle_conversation_details(),
            ActionId::Activate => self.activate_focused_conversation_block(),
            ActionId::CopyValue => self.copy_focused_conversation_block(),
            _ => {}
        }
    }

    fn clear_chat_composer(&mut self) {
        let mut textarea = TextArea::default();
        textarea.set_placeholder_text(self.chat_placeholder());
        apply_textarea_palette(&mut textarea, self.theme);
        self.chat.textarea = textarea;
        self.chat.composer_attachments.clear();
    }

    fn finish_chat_submission(&mut self, turn_id: &str, accepted: bool) {
        if self
            .chat
            .pending_chat_composer
            .as_ref()
            .is_none_or(|(id, _)| id != turn_id)
        {
            return;
        }
        let (_, submitted) = self.chat.pending_chat_composer.take().unwrap();
        if !accepted {
            return;
        }
        if submitted.lines == self.chat.textarea.lines()
            && submitted.attachments == self.chat.composer_attachments
        {
            self.clear_chat_composer();
        } else {
            self.chat.composer_attachments.retain(|attachment| {
                attachment.image().is_none_or(|image| {
                    !submitted
                        .attachments
                        .iter()
                        .filter_map(ComposerAttachment::image)
                        .any(|sent| Arc::ptr_eq(sent, image))
                })
            });
        }
    }

    /// Send a chat message WITHOUT blocking the event loop: the user turn is
    /// shown immediately (optimistic), and the `chat` POST runs on a task that
    /// posts the run receipt back. Subscription is read-only.
    fn send_message(&mut self, message: String, images: Vec<Arc<ClipboardImage>>) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let model = if self.chat.model.is_empty() {
            "default".to_string()
        } else {
            self.chat.model.clone()
        };
        let client = self.client.clone();
        let context_id = self.chat.context_id;
        let mut req = ChatRequest {
            message_id: None,
            thread_id: None,
            in_reply_to: None,
            correlation_id: None,
            message: message.clone(),
            images: Vec::new(),
            session_id: self.chat.session_id.clone(),
            project_id: self.chat.project_id.clone(),
            workspace_path: if self.chat.session_id.is_none() && self.chat.project_id.is_none() {
                self.launch_workspace.clone()
            } else {
                None
            },
            execution: Some(TurnOptions {
                model: (!self.chat.model.is_empty()).then(|| self.chat.model.clone()),
                provider: self.chat.provider.clone(),
                reasoning_effort: self.chat.reasoning_effort,
            }),
            model: Some(model),
            provider: self.chat.provider.clone(),
            reasoning_effort: self.chat.reasoning_effort,
        };
        if Self::is_loop_chat_command(&message) {
            if self.chat.pending_loop_composer.is_some() {
                self.status_message = "Loop command is still pending — draft preserved".to_string();
                return;
            }
            self.chat.pending_loop_composer = Some(ComposerSnapshot::capture(&self.chat));
            let session_id = req.session_id.clone();
            tokio::spawn(async move {
                let result = match tokio::time::timeout(
                    LOOP_CHAT_TIMEOUT,
                    client.submit_loop_chat(req),
                )
                .await
                {
                    Ok(result) => result.map_err(|error| error.to_string()),
                    Err(_) => Err(
                        "Loop command confirmation timed out. Check /loop status before retrying."
                            .to_string(),
                    ),
                };
                let _ = tx.send(AppEvent::LoopChatFinished {
                    context_id,
                    session_id,
                    message,
                    result,
                });
            });
            return;
        }
        let turn_id = self.begin_chat_turn(message, images.len());
        self.chat.awaiting_chat = true;
        // A launch directory can require explicit Project selection. Keep
        // the editable message and attachments until the Host accepts it.
        self.chat.pending_chat_composer = if images.is_empty() && req.workspace_path.is_none() {
            self.clear_chat_composer();
            None
        } else {
            Some((turn_id.clone(), ComposerSnapshot::capture(&self.chat)))
        };
        tokio::spawn(async move {
            let encoded = if images.is_empty() {
                Ok(Vec::new())
            } else {
                tokio::task::spawn_blocking(move || {
                    images.iter().map(|image| image.to_chat_image()).collect()
                })
                .await
            };
            let result = match encoded {
                Ok(images) => {
                    req.images = images;
                    client.chat(req).await.map_err(|error| error.to_string())
                }
                Err(error) => Err(format!("Screenshot encoding ended unexpectedly: {error}")),
            };
            let _ = tx.send(AppEvent::ChatStarted {
                context_id,
                turn_id,
                result,
            });
        });
    }

    fn is_loop_chat_command(message: &str) -> bool {
        message
            .split_whitespace()
            .next()
            .is_some_and(|name| name.eq_ignore_ascii_case("/loop"))
    }

    fn begin_chat_turn(&mut self, message: String, image_count: usize) -> String {
        // A completed parent may leave its transport attached solely to watch
        // background child lifecycle. Supersede that generation before the
        // next optimistic turn so a replayed old Complete can never finalize
        // the new run; the fresh subscription replays durable child events.
        if self.chat.parent_terminal_pending {
            self.detach_stream();
            self.chat.parent_terminal_pending = false;
        }
        // Tool-call IDs are provider scoped, not globally unique across turns.
        // A fresh user turn must never reconcile against a pending row from an
        // older generation. Child history identities remain available for late
        // lifecycle replay, but only children started in this turn may hold its
        // parent terminal open.
        self.chat.replay_tool_ids.clear();
        self.chat.live_tool_names.clear();
        self.chat.unclassified_tool_tokens.clear();
        self.chat.last_runner_round_count = None;
        self.chat.child_start_intents.clear();
        self.chat.replay_expected_child_ids.clear();
        self.chat.active_child_ids.clear();
        self.chat.current_turn_child_ids.clear();
        self.chat.current_execution_started = false;
        self.chat.stop_requested_turn_id = None;
        self.chat.awaiting_chat = false;
        self.chat.late_chat_input = None;
        self.chat.queued_chat_input = None;
        // Optimistic UI: show the user's turn and switch to streaming right away.
        let user_message_id = self.chat.allocate_ui_id("user");
        let assistant_turn_id = self.chat.allocate_ui_id("assistant");
        self.chat.messages.push(ChatMessage {
            id: user_message_id,
            role: MessageRole::User,
            content: message,
            image_count,
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            terminal_status: None,
        });
        self.chat.auto_scroll = true;
        self.chat.unseen_updates = 0;
        self.chat.run_status.begin_local();
        self.chat.streaming = true;
        self.chat.current_response.clear();
        self.chat.current_tool_calls.clear();
        self.chat.current_reasoning.clear();
        self.chat.sub_agents.clear();
        self.chat.current_turn_id = Some(assistant_turn_id.clone());
        self.chat.current_terminal_status = None;
        self.status_message = "Sending...".to_string();
        self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run starting");
        assistant_turn_id
    }

    fn accept_chat_start(&mut self, response: ChatResponse) {
        let session_id = response.session_id;
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            self.clear_child_approval_context();
        }
        self.chat.session_id = Some(session_id.clone());
        self.chat.history_loaded = true;
        self.chat.observed_activity = None;
        self.rebind_command_palette_to_active_session();
        self.status_message = "Streaming...".to_string();
        if response.status == "start_failed" {
            let message = response
                .start_error
                .map(|e| e.message)
                .unwrap_or_else(|| "The server could not start this turn".into());
            self.chat.current_terminal_status = Some(format!("failed to start: {message}"));
            self.chat
                .run_status
                .finish(RunPhase::Failed, message.clone());
            self.finalize_streaming();
            self.notify(
                NoticeLevel::Error,
                format!("Message accepted; run failed to start: {message}"),
            );
            return;
        }
        if self.chat.stop_requested_turn_id.is_some()
            && !matches!(
                response.status.as_str(),
                "completed" | "accepted" | "queued"
            )
        {
            if let Some(run_id) = response.run_id.as_deref().or_else(|| {
                (response.status == "local_started")
                    .then_some(response.message_id.as_deref())
                    .flatten()
            }) {
                self.spawn_stop(session_id, Some(run_id.to_owned()));
                return;
            }
            self.notify(
                NoticeLevel::Warn,
                "The server has not identified this turn's run for cancellation",
            );
        }
        let observed_input = response.message_id.is_some();
        self.chat.late_chat_input = self
            .chat
            .messages
            .iter()
            .rfind(|m| matches!(m.role, MessageRole::User))
            .map(|m| (m.id.clone(), response.message_id));
        if response.status == "queued" || (observed_input && response.status == "accepted") {
            let waiting_to_stop = self.chat.stop_requested_turn_id.is_some();
            if !waiting_to_stop && observed_input {
                self.status_message = "Message queued — waiting for its reply".into();
                self.queued_chat_history();
            } else {
                self.end_queued_watch();
                if !observed_input {
                    self.notify(
                        NoticeLevel::Warn,
                        "Queued message has no input ID to follow",
                    );
                }
            }
            return;
        }
        if response.status == "completed" {
            self.finish_parent_terminal("completed".into());
            return;
        }
        if response.status == "accepted" {
            self.chat.late_chat_input = None;
            self.chat.run_status.phase = RunPhase::Idle;
            self.chat.streaming = false;
            self.chat.current_turn_id = None;
            self.chat.stop_requested_turn_id = None;
            self.chat.note_update();
            self.status_message = "Message accepted".into();
            return;
        }
        if !self.attach_stream(session_id) {
            self.active_needs_history_refresh = true;
            self.chat.run_status.connection = ConnectionStatus::Offline;
        }
    }

    /// Open the SSE stream for `session_id`, wiring `sse_tx`/`sse_rx` so
    /// `poll_sse`/`run`'s select loop starts receiving events. Shared by a
    /// freshly submitted turn and reattaching to an already-running session on
    /// resume (`AppEvent::SessionOpened` with `is_running: true`). Successful
    /// retries also trigger an authoritative pending-question reconciliation,
    /// because that state is not part of the server's critical-event replay.
    /// Returns whether the connection was opened; on failure it has already
    /// `notify`'d.
    fn attach_stream(&mut self, session_id: String) -> bool {
        // A background refresh cannot replace observation of a particular queued input.
        if self.chat.queued_chat_input.is_some() {
            return false;
        }
        self.detach_stream();
        let stream_epoch = self.sse_epoch;
        let (sse_tx, sse_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
        self.sse_tx = Some(sse_tx.clone());
        self.sse_rx = Some(sse_rx);
        self.stream_disconnected = true;
        self.chat.run_status.connection = ConnectionStatus::Connecting;
        let base_url = self.client.base_url.clone();
        match SseStream::start(&base_url, &session_id, stream_epoch, sse_tx) {
            Ok((task, ready)) => {
                self.sse_task = Some(task);
                self.sse_ready = Some(ready);
                self.active_needs_history_refresh = false;
                self.enforce_subscription_limit();
            }
            Err(error) => {
                self.chat.run_status.connection = ConnectionStatus::Offline;
                self.detach_stream();
                self.notify(NoticeLevel::Error, format!("SSE start failed: {error}"));
                return false;
            }
        }
        true
    }

    fn stream_is_ready(&self) -> bool {
        self.sse_task
            .as_ref()
            .is_some_and(|task| !task.is_finished())
            && self.sse_ready.as_ref().is_some_and(|ready| *ready.borrow())
    }

    fn detach_stream(&mut self) {
        self.sse_epoch = self.sse_epoch.wrapping_add(1);
        self.pending_reconcile_epoch = self.pending_reconcile_epoch.wrapping_add(1);
        if let Some(task) = self.sse_task.take() {
            task.abort();
        }
        self.sse_ready = None;
        self.sse_tx = None;
        self.sse_rx = None;
    }

    /// Resume a session fully off the event loop: fetch its history + summary
    /// (+ pending question, when the summary reports one), map the history
    /// into chat messages, and post a single `SessionOpened` event. Used both
    /// by `Enter` on the Sessions tab and by `--session-id` at startup so
    /// there's exactly one resume code path.
    fn resume_session(&mut self, session_id: String) {
        self.resume_session_from(session_id, None);
    }

    fn resume_session_from(
        &mut self,
        session_id: String,
        schedule_origin: Option<ScheduleSessionOpenOrigin>,
    ) {
        self.cancel_opening_session();
        let require_history_identity = matches!(
            &schedule_origin,
            Some(ScheduleSessionOpenOrigin::SessionList { .. })
        );
        let mismatch_error = match &schedule_origin {
            Some(ScheduleSessionOpenOrigin::Run { .. }) => {
                Some("session response did not match the selected run")
            }
            Some(ScheduleSessionOpenOrigin::SessionList { .. }) => {
                Some("session response did not match the selected session")
            }
            None => None,
        };
        let from_schedule = mismatch_error.is_some();
        if !from_schedule && self.activate_cached_session(&session_id) {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let summary_observation_epoch = self.next_summary_observation_epoch();
        self.opening_session_id = Some(session_id.clone());
        self.opening_session_epoch = summary_observation_epoch;
        let client = self.client.clone();
        if !from_schedule {
            self.status_message = "Resuming session...".to_string();
        }
        self.opening_schedule_session = schedule_origin;
        self.opening_session_task = Some(tokio::spawn(async move {
            // Bracket history with two summary reads. If completion or a
            // permission transition lands between them, retry so a terminal
            // summary can never be paired with a pre-terminal transcript.
            // A still-running stable snapshot attaches SSE below; its replayed
            // terminal boundary marks history stale for the next revisit.
            const MAX_CONSISTENCY_ATTEMPTS: usize = 3;
            let mut attempt = 0;
            let (history, summary) = loop {
                let before = match client.get_session(&session_id).await {
                    Ok(summary) => summary,
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                };
                let history = match client.get_history(&session_id).await {
                    Ok(history) => history,
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                };
                let after = match client.get_session(&session_id).await {
                    Ok(summary) => summary,
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                };
                if let Some(error) = mismatch_error.filter(|_| {
                    before.id != session_id
                        || after.id != session_id
                        || (history.session_id != session_id
                            && (require_history_identity || !history.session_id.is_empty()))
                }) {
                    let _ = tx.send(AppEvent::SessionOpened {
                        session_id,
                        epoch: summary_observation_epoch,
                        result: Err(error.to_string()),
                    });
                    return;
                }
                if same_history_snapshot(&before, &after) {
                    break (history, after);
                }
                attempt += 1;
                if attempt >= MAX_CONSISTENCY_ATTEMPTS {
                    let _ = tx.send(AppEvent::SessionOpened {
                        session_id,
                        epoch: summary_observation_epoch,
                        result: Err(
                            "session kept changing while history was loading; retry the open"
                                .to_string(),
                        ),
                    });
                    return;
                }
            };
            // Only fetch the pending question when the summary says there is
            // one. A detail-fetch failure is fatal to this open attempt: the
            // summary is authoritative that input must remain blocked, so
            // opening without the modal would silently expose an unusable
            // chat composer and lose the discoverable retry path.
            let pending = if summary.has_pending_question {
                match client.get_pending_question(&session_id).await {
                    Ok(pending) if pending.has_pending_question => Some(pending),
                    Ok(_) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(
                                "pending-question state changed while loading; retry the open"
                                    .to_string(),
                            ),
                        });
                        return;
                    }
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(format!(
                                "session has a pending question, but its details could not be loaded: {error}"
                            )),
                        });
                        return;
                    }
                }
            } else {
                None
            };
            let provider = summary
                .model_ref
                .as_ref()
                .map(|model_ref| model_ref.provider.clone())
                .or_else(|| summary.provider.clone());
            let opened = OpenedSession {
                messages: map_history(history.messages),
                parent_session_id: summary.parent_session_id,
                model: summary.model,
                provider,
                reasoning_effort: summary.reasoning_effort,
                project_id: summary.project_id,
                permission_mode: if summary.permission_mode == SessionPermissionMode::Default
                    && summary.bypass_permissions
                {
                    SessionPermissionMode::Bypass
                } else {
                    summary.permission_mode
                },
                bypass_permissions: summary.bypass_permissions,
                is_running: summary.is_running,
                running_child_count: summary.running_child_count,
                last_run_status: summary.last_run_status,
                pending,
                truncated: history.truncated,
                total_message_count: history.total_message_count,
            };
            let _ = tx.send(AppEvent::SessionOpened {
                session_id,
                epoch: summary_observation_epoch,
                result: Ok(opened),
            });
        }));
    }

    /// `Ctrl+N`: park the exact current context and start a fresh session.
    /// The new composer inherits the selected model and Project membership;
    /// every per-session field remains attached to the parked context.
    fn new_session(&mut self) {
        self.cancel_opening_session();
        self.replace_with_new_session(true);
    }

    fn replace_with_new_session(&mut self, preserve_current: bool) {
        self.stash_question_drafts();
        let model = self.chat.model.clone();
        let provider = self.chat.provider.clone();
        let reasoning_effort = self.chat.reasoning_effort;
        let project_id = self.chat.project_id.clone();
        let expand_tools = self.chat.expand_tools;
        self.prepare_visible_session_switch();
        let context_id = self.allocate_context_id();
        let preserved_composer = if preserve_current {
            self.park_active_context();
            None
        } else {
            let mut discarded = self.take_active_context();
            let textarea = std::mem::take(&mut discarded.chat.textarea);
            let attachments = std::mem::take(&mut discarded.chat.composer_attachments);
            discarded.abort_background_work();
            Some((textarea, attachments))
        };
        self.install_active_context(SessionUiContext::blank(context_id));
        if let Some((textarea, attachments)) = preserved_composer {
            self.chat.textarea = textarea;
            self.chat.composer_attachments = attachments;
            apply_textarea_palette(&mut self.chat.textarea, self.theme);
        }
        self.chat.model = model;
        self.chat.provider = provider;
        self.chat.reasoning_effort = reasoning_effort;
        self.chat.project_id = project_id;
        self.chat.expand_tools = expand_tools;
        self.opening_session_id = None;
        self.set_tab(Tab::Chat);
        self.status_message = "New session".to_string();
    }

    /// `Ctrl+Q`: restore the last dismissed question if one is cached; else,
    /// if there's an active session, check the server off the event loop (the
    /// result comes back as `AppEvent::PendingQuestionChecked`).
    fn reopen_pending_question(&mut self) {
        if let Some(q) = self.dismissed_question.take() {
            // Reopening counts as a new question context too: any answer
            // somehow still in flight for the pre-dismissal modal must not
            // land on the reopened one.
            self.supersede_pending_answer();
            self.pending_question = Some(q);
            self.status_message = "Question reopened".to_string();
            return;
        }
        let Some(session_id) = self.chat.session_id.clone() else {
            self.notify(NoticeLevel::Info, "No pending question to reopen");
            return;
        };
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        self.supersede_pending_answer();
        let epoch = self.answer_epoch;
        let client = self.client.clone();
        self.status_message = "Checking for a pending question...".to_string();
        tokio::spawn(async move {
            let r = client
                .get_pending_question(&session_id)
                .await
                .map_err(|e| e.to_string());
            let _ = tx.send(AppEvent::PendingQuestionChecked {
                session_id,
                epoch,
                result: r,
            });
        });
    }

    fn reconcile_pending_question_after_stream_connect(&mut self, session_id: String) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let epoch = self.answer_epoch;
        self.pending_reconcile_epoch = self.pending_reconcile_epoch.wrapping_add(1);
        let reconcile_epoch = self.pending_reconcile_epoch;
        let recover_loop_question = self
            .chat
            .loop_watch
            .as_mut()
            .filter(|watch| watch.attached_run.is_some())
            .is_some_and(|watch| {
                // A successful empty snapshot on connect does not cover a
                // permission request that arrives later on this same stream.
                watch.question_recovery = LoopQuestionRecovery::Requested;
                true
            });
        let client = self.client.clone();
        tokio::spawn(async move {
            let request = client.get_pending_question(&session_id);
            let result = if recover_loop_question {
                match tokio::time::timeout(BACKGROUND_STATUS_POLL_TIMEOUT, request).await {
                    Ok(result) => result.map_err(|error| error.to_string()),
                    Err(_) => Err("Session loop question timed out".to_string()),
                }
            } else {
                request.await.map_err(|error| error.to_string())
            };
            let _ = tx.send(AppEvent::PendingQuestionReconciled {
                session_id,
                epoch,
                reconcile_epoch,
                result,
            });
        });
    }

    /// Find the in-progress tool call matching `tool_call_id`. Tool events are
    /// paired by this server-assigned id rather than list position/name so
    /// that parallel tool calls (multiple in-flight at once) each get their
    /// own Complete/Error/Lifecycle update instead of clobbering whichever
    /// entry happens to be last in the list.
    fn terminal_tool_name(&self, tool_call_id: &str) -> Option<&str> {
        self.chat
            .live_tool_names
            .get(tool_call_id)
            .map(String::as_str)
            .filter(|name| *name != "unknown")
    }

    fn terminal_tool_display(&mut self, tool_call_id: &str) -> TerminalToolDisplay {
        let activity_name = self
            .terminal_tool_name(tool_call_id)
            .unwrap_or(tool_call_id)
            .to_owned();
        let (private_download, action_known) = self
            .find_tool_mut(tool_call_id, false)
            .and_then(|tool| {
                let args = serde_json::from_str::<serde_json::Value>(&tool.arguments).ok()?;
                Some((
                    is_browser_download_args(&tool.tool_name, &args),
                    args.get("action").is_some_and(serde_json::Value::is_string),
                ))
            })
            .unwrap_or_default();
        TerminalToolDisplay {
            private_download,
            unresolved_browser: is_browser_display_tool_name(&activity_name) && !action_known,
            typed_known: self
                .chat
                .run_status
                .tools
                .iter()
                .any(|tool| tool.id == tool_call_id),
            activity_name,
        }
    }

    fn retire_terminal_tool(&mut self, tool_call_id: &str) {
        // Replay identity applies only to the unfinished call. A provider may reuse the ID.
        self.chat.replay_tool_ids.remove(tool_call_id);
        self.chat.live_tool_names.remove(tool_call_id);
        self.chat.child_start_intents.remove(tool_call_id);
        self.chat.note_update();
    }

    fn find_tool_mut(
        &mut self,
        tool_call_id: &str,
        include_terminal_current: bool,
    ) -> Option<&mut ToolCallDisplay> {
        if let Some(index) = self.chat.current_tool_calls.iter().position(|tool| {
            tool.id == tool_call_id
                && (include_terminal_current
                    || !matches!(tool.phase.as_str(), "complete" | "error"))
        }) {
            return self.chat.current_tool_calls.get_mut(index);
        }
        if !self.chat.replay_tool_ids.contains(tool_call_id) {
            return None;
        }
        self.chat.messages.iter_mut().rev().find_map(|message| {
            message.tool_calls.iter_mut().find(|tool| {
                tool.id == tool_call_id && !matches!(tool.phase.as_str(), "complete" | "error")
            })
        })
    }

    fn find_subagent_mut(&mut self, child_session_id: &str) -> Option<&mut SubAgentDisplay> {
        if let Some(index) = self
            .chat
            .sub_agents
            .iter()
            .position(|child| child.child_session_id == child_session_id)
        {
            return self.chat.sub_agents.get_mut(index);
        }
        if !self.chat.replay_child_ids.contains(child_session_id) {
            return None;
        }
        self.chat.messages.iter_mut().rev().find_map(|message| {
            message
                .sub_agents
                .iter_mut()
                .find(|child| child.child_session_id == child_session_id)
        })
    }

    fn has_running_subagents(&self) -> bool {
        !self.chat.active_child_ids.is_empty()
    }

    /// A tool-bearing assistant message is one persisted LLM round. The next
    /// Token/ReasoningToken belongs to the following round, so seal the tool
    /// round before appending it; otherwise live ordering differs from the
    /// authoritative history after resume.
    fn begin_next_round_after_tools(&mut self) {
        if !self.chat.current_tool_calls.is_empty()
            && self
                .chat
                .current_tool_calls
                .iter()
                .all(|tool| matches!(tool.phase.as_str(), "complete" | "error"))
        {
            self.flush_streaming_output();
        }
    }

    fn begin_next_model_round_after_tools(&mut self) {
        // RunnerProgress is emitted before every model round on the ordered
        // SSE stream. A model token can also be interleaved with live tool
        // events, so it is not by itself proof that their round ended. A
        // changed RunnerProgress retires those identities. After reconnect,
        // prepare_replay_reconciliation sets the count to None: without an
        // observed round marker, remain fail-closed even if an old ToolStart
        // and a later token share a provider call ID.
        if self.chat.last_runner_round_count.is_none() {
            self.chat.live_tool_names.clear();
            self.chat.unclassified_tool_tokens.clear();
            self.chat.replay_tool_ids.clear();
        }
        self.begin_next_round_after_tools();
    }

    /// Produce the one structured rendering shape used by both history and
    /// live state. No block-level UI state is embedded here: expansion,
    /// inspector scroll, and focus are looked up independently by `id`.
    pub(crate) fn conversation_blocks(&self) -> Vec<ConversationBlock<'_>> {
        let mut blocks = Vec::new();
        for (index, message) in self.chat.messages.iter().enumerate() {
            let message_id = if message.id.is_empty() {
                format!("history:{index}")
            } else {
                message.id.clone()
            };
            match message.role {
                MessageRole::User => {
                    if !message.content.is_empty() || message.image_count > 0 {
                        blocks.push(ConversationBlock {
                            id: format!("{message_id}:user"),
                            kind: ConversationBlockKind::UserMessage {
                                content: &message.content,
                                image_count: message.image_count,
                            },
                        });
                    }
                }
                MessageRole::Assistant => {
                    if !message.content.is_empty() {
                        blocks.push(ConversationBlock {
                            id: format!("{message_id}:assistant"),
                            kind: ConversationBlockKind::AssistantMarkdown {
                                content: &message.content,
                                streaming: false,
                            },
                        });
                    }
                    if let Some(reasoning) = message.reasoning.as_deref() {
                        if !reasoning.is_empty() {
                            blocks.push(ConversationBlock {
                                id: format!("{message_id}:reasoning"),
                                kind: ConversationBlockKind::Reasoning {
                                    content: reasoning,
                                    streaming: false,
                                },
                            });
                        }
                    }
                    for tool in &message.tool_calls {
                        blocks.push(ConversationBlock {
                            id: tool_block_id(&message_id, &tool.id),
                            kind: ConversationBlockKind::ToolCall {
                                tool,
                                streaming: false,
                            },
                        });
                    }
                    for child in &message.sub_agents {
                        blocks.push(ConversationBlock {
                            id: subagent_block_id(&message_id, &child.child_session_id),
                            kind: ConversationBlockKind::SubAgent { child },
                        });
                    }
                    if let Some(status) = message.terminal_status.as_deref() {
                        blocks.push(ConversationBlock {
                            id: format!("{message_id}:terminal"),
                            kind: ConversationBlockKind::TerminalStatus(status),
                        });
                    }
                }
            }
        }

        let live_id = self
            .chat
            .current_turn_id
            .as_deref()
            .or(self.chat.session_id.as_deref())
            .unwrap_or("live");
        if !self.chat.current_response.is_empty() {
            blocks.push(ConversationBlock {
                id: format!("{live_id}:assistant"),
                kind: ConversationBlockKind::AssistantMarkdown {
                    content: &self.chat.current_response,
                    streaming: self.chat.streaming,
                },
            });
        }
        if !self.chat.current_reasoning.is_empty() {
            blocks.push(ConversationBlock {
                id: format!("{live_id}:reasoning"),
                kind: ConversationBlockKind::Reasoning {
                    content: &self.chat.current_reasoning,
                    streaming: self.chat.streaming,
                },
            });
        }
        for tool in &self.chat.current_tool_calls {
            blocks.push(ConversationBlock {
                id: tool_block_id(live_id, &tool.id),
                kind: ConversationBlockKind::ToolCall {
                    tool,
                    streaming: self.chat.streaming,
                },
            });
        }
        for child in &self.chat.sub_agents {
            blocks.push(ConversationBlock {
                id: subagent_block_id(live_id, &child.child_session_id),
                kind: ConversationBlockKind::SubAgent { child },
            });
        }
        let waiting_for_answer = self
            .pending_question
            .as_ref()
            .is_some_and(|question| !question.submitting)
            || self.dismissed_question.is_some();
        if self.chat.streaming && !waiting_for_answer {
            blocks.push(ConversationBlock {
                id: format!("{live_id}:terminal"),
                kind: ConversationBlockKind::TerminalStatus(if self.stream_disconnected {
                    "stream disconnected — draft preserved"
                } else {
                    "running — draft sends after completion"
                }),
            });
        }
        if let Some(question) = self.pending_question.as_ref() {
            blocks.push(ConversationBlock {
                id: question.ui_id.clone(),
                kind: ConversationBlockKind::Question {
                    question: &question.question,
                    source: question.source.as_deref(),
                    submitting: question.submitting,
                    dismissed: false,
                },
            });
        } else if let Some(question) = self.dismissed_question.as_ref() {
            blocks.push(ConversationBlock {
                id: question.ui_id.clone(),
                kind: ConversationBlockKind::Question {
                    question: &question.question,
                    source: question.source.as_deref(),
                    submitting: false,
                    dismissed: true,
                },
            });
        }
        blocks
    }

    fn sync_conversation_block_ui(&mut self) {
        let mut ids = Vec::new();
        for (index, message) in self.chat.messages.iter().enumerate() {
            let message_id = if message.id.is_empty() {
                format!("history:{index}")
            } else {
                message.id.clone()
            };
            if message
                .reasoning
                .as_ref()
                .is_some_and(|value| !value.is_empty())
            {
                ids.push(format!("{message_id}:reasoning"));
            }
            ids.extend(
                message
                    .tool_calls
                    .iter()
                    .map(|tool| tool_block_id(&message_id, &tool.id)),
            );
            ids.extend(
                message
                    .sub_agents
                    .iter()
                    .map(|child| subagent_block_id(&message_id, &child.child_session_id)),
            );
        }
        let valid = ids.iter().cloned().collect::<HashSet<_>>();
        self.chat.block_ui.retain(|id, _| valid.contains(id));
        if self
            .chat
            .focused_block
            .as_ref()
            .is_some_and(|id| !valid.contains(id))
        {
            self.chat.focused_block = None;
        }
        for id in ids {
            self.chat.register_block(id);
        }
    }

    fn handle_session_sse_event(&mut self, message: SessionSseEvent) -> Result<()> {
        let (session_id, stream_epoch) = match &message {
            SessionSseEvent::Event {
                session_id,
                stream_epoch,
                ..
            }
            | SessionSseEvent::Connected {
                session_id,
                stream_epoch,
                ..
            }
            | SessionSseEvent::TransportFailed {
                session_id,
                stream_epoch,
                ..
            } => (session_id.clone(), *stream_epoch),
        };
        if self.chat.session_id.as_deref() == Some(session_id.as_str()) {
            return self.handle_session_sse_event_current(message);
        }

        let Some(mut background) = self.take_cached_session(&session_id) else {
            return Ok(());
        };
        if background.sse_epoch != stream_epoch {
            self.cache_context(background);
            return Ok(());
        }
        let reconnecting = matches!(
            &message,
            SessionSseEvent::Connected {
                reconnecting: true,
                ..
            }
        );
        let question_event = matches!(
            &message,
            SessionSseEvent::Event { event, .. }
                if matches!(
                    event.as_ref(),
                    AgentEvent::NeedClarification { .. }
                        | AgentEvent::ToolApprovalRequested { .. }
                        | AgentEvent::ChildApprovalRequested { .. }
                )
        );
        let complete_event = matches!(
            &message,
            SessionSseEvent::Event { event, .. }
                if matches!(event.as_ref(), AgentEvent::Complete { .. })
        );
        let cancelled_event = matches!(
            &message,
            SessionSseEvent::Event { event, .. }
                if matches!(event.as_ref(), AgentEvent::Cancelled { .. })
        );
        let foreground_status = self.status_message.clone();
        let foreground_connected = self.connected;
        let foreground = self.take_active_context();
        self.install_active_context(background);
        self.routing_background_session = Some(session_id.clone());
        let question_before = self
            .pending_question
            .as_ref()
            .or(self.dismissed_question.as_ref())
            .map(ActiveQuestion::identity);
        let result = self.handle_session_sse_event_current(message);
        self.chat.background_unread = self.chat.background_unread.saturating_add(1);
        let question_after = self
            .pending_question
            .as_ref()
            .or(self.dismissed_question.as_ref())
            .map(ActiveQuestion::identity);
        let notice = if reconnecting {
            Some((NoticeLevel::Info, "Background event stream reconnected"))
        } else if question_event && (question_after != question_before || question_after.is_none())
        {
            Some((
                NoticeLevel::Warn,
                "Background session is waiting for a decision",
            ))
        } else if complete_event && !self.chat.streaming && !self.chat.parent_terminal_pending {
            Some((NoticeLevel::Info, "Background run completed"))
        } else if complete_event && self.chat.parent_terminal_pending {
            Some((
                NoticeLevel::Info,
                "Background parent completed; child agents are still running",
            ))
        } else if cancelled_event && !self.chat.parent_terminal_pending {
            Some((NoticeLevel::Info, "Background run cancelled"))
        } else if cancelled_event {
            Some((
                NoticeLevel::Info,
                "Background parent cancelled; child agents are still running",
            ))
        } else {
            None
        };
        if let Some((level, text)) = notice {
            self.notify(level, text);
        }
        background = self.take_active_context();
        self.routing_background_session = None;
        self.install_active_context(foreground);
        self.status_message = foreground_status;
        self.connected = foreground_connected;
        self.cache_context(background);
        result
    }

    fn handle_session_sse_event_current(&mut self, message: SessionSseEvent) -> Result<()> {
        match message {
            SessionSseEvent::Event {
                session_id,
                stream_epoch,
                event,
            } => {
                if self.chat.session_id.as_deref() != Some(session_id.as_str())
                    || self.sse_epoch != stream_epoch
                {
                    return Ok(());
                }
                self.chat.observed_activity = None;
                self.handle_sse_event(*event)
            }
            SessionSseEvent::Connected {
                session_id,
                stream_epoch,
                reconnecting,
            } => {
                if self.chat.session_id.as_deref() != Some(session_id.as_str())
                    || self.sse_epoch != stream_epoch
                {
                    return Ok(());
                }
                self.connected = true;
                self.stream_disconnected = false;
                self.chat.run_status.connection = ConnectionStatus::Online;
                self.chat.observed_activity = None;
                if reconnecting {
                    self.record_activity(
                        ActivityKind::Connection,
                        NoticeLevel::Info,
                        "Event stream reconnected",
                    );
                    self.status_message = "SSE reconnected — synchronizing".to_string();
                    self.active_needs_history_refresh = true;
                    self.chat.note_update();
                }
                // Answer submission deliberately attaches a fresh stream
                // before POST. Its watch readiness can wake the POST task
                // before this Connected control message reaches the UI loop;
                // a pending GET issued here could then observe the consumed
                // question as `none` and invalidate the still-pending
                // AnswerSubmitted result. The answer outcome owns
                // reconciliation while the modal is submitting.
                if self
                    .pending_question
                    .as_ref()
                    .is_none_or(|question| !question.submitting)
                {
                    self.reconcile_pending_question_after_stream_connect(session_id.clone());
                    self.refresh_child_approvals(session_id.clone());
                }
                if reconnecting && self.routing_background_session.is_none() {
                    self.refresh_task_plan_snapshot(session_id);
                }
                Ok(())
            }
            SessionSseEvent::TransportFailed {
                session_id,
                stream_epoch,
                message,
            } => {
                if self.chat.session_id.as_deref() != Some(session_id.as_str())
                    || self.sse_epoch != stream_epoch
                {
                    return Ok(());
                }
                // Transport failure is not an AgentEvent::Error: the server
                // may still be waiting on the visible question. Detach the
                // exhausted stream but preserve modal/dismissed state, draft,
                // identity, and answer epoch for a safe retry.
                self.detach_stream();
                self.connected = false;
                self.stream_disconnected = true;
                self.chat.run_status.connection = ConnectionStatus::Offline;
                self.active_needs_history_refresh = true;
                self.chat.note_update();
                self.record_activity(
                    ActivityKind::Connection,
                    NoticeLevel::Error,
                    format!("Event stream offline: {message}"),
                );
                self.notify(NoticeLevel::Error, format!("SSE disconnected: {message}"));
                Ok(())
            }
        }
    }

    fn reduce_task_event(
        &mut self,
        event: &AgentEvent,
        envelope_session_id: Option<&str>,
        shared_source: bool,
    ) -> bool {
        let Some(active_session_id) = self.chat.session_id.clone() else {
            return false;
        };
        if self.chat.task_progress.requested_session_id.is_none() {
            self.chat.task_progress.begin_refresh(&active_session_id);
        }
        let applied = match event {
            AgentEvent::TaskListUpdated { task_list, version } => {
                let source = envelope_session_id.unwrap_or(active_session_id.as_str());
                self.chat.task_progress.apply_list(
                    source,
                    task_list.clone(),
                    *version,
                    shared_source,
                )
            }
            AgentEvent::TaskListItemProgress {
                session_id,
                item_id,
                status,
                version,
                item,
                ..
            } => {
                if envelope_session_id.is_some_and(|envelope| envelope != session_id) {
                    return true;
                }
                self.chat.task_progress.apply_item(
                    session_id,
                    item_id.clone(),
                    *status,
                    *version,
                    item.clone(),
                    shared_source,
                )
            }
            AgentEvent::TaskListCompleted {
                session_id,
                total_rounds,
                total_tool_calls,
                version,
                ..
            } => {
                if envelope_session_id.is_some_and(|envelope| envelope != session_id) {
                    return true;
                }
                self.chat.task_progress.apply_completed(
                    session_id,
                    *version,
                    *total_rounds,
                    *total_tool_calls,
                    shared_source,
                )
            }
            AgentEvent::TaskEvaluationStarted {
                session_id,
                items_count,
                generation,
            } => {
                if envelope_session_id.is_some_and(|envelope| envelope != session_id) {
                    return true;
                }
                self.chat.task_progress.evaluation_started(
                    session_id,
                    *items_count,
                    *generation,
                    shared_source,
                )
            }
            AgentEvent::TaskEvaluationCompleted {
                session_id,
                updates_count,
                reasoning,
                generation,
            } => {
                if envelope_session_id.is_some_and(|envelope| envelope != session_id) {
                    return true;
                }
                self.chat.task_progress.evaluation_finished(
                    session_id,
                    format!("evaluation applied {updates_count} updates · {reasoning}"),
                    *generation,
                    shared_source,
                )
            }
            AgentEvent::TaskEvaluationCancelled {
                session_id,
                reason,
                generation,
            } => {
                if envelope_session_id.is_some_and(|envelope| envelope != session_id) {
                    return true;
                }
                self.chat.task_progress.evaluation_finished(
                    session_id,
                    format!("evaluation cancelled · {reason}"),
                    *generation,
                    shared_source,
                )
            }
            _ => return false,
        };
        if matches!(applied, crate::task_plan::ApplyResult::Applied) {
            self.chat.note_update();
        }
        true
    }

    fn handle_sse_event(&mut self, event: AgentEvent) -> Result<()> {
        if self.reduce_task_event(&event, None, false) {
            return Ok(());
        }
        match event {
            AgentEvent::Token { content } => {
                if self.chat.run_status.phase.is_terminal() {
                    return Ok(());
                }
                self.chat.run_status.mark_running();
                self.begin_next_model_round_after_tools();
                self.chat.ensure_current_turn_id();
                self.chat.current_response.push_str(&content);
                self.chat.note_update();
            }
            AgentEvent::ExecutionStarted {
                run_id,
                session_id,
                started_at,
            } => self.on_execution_started(run_id, session_id, started_at),
            AgentEvent::RunnerProgress {
                session_id,
                round_count,
            } => {
                if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
                    return Ok(());
                }
                if self.chat.last_runner_round_count != Some(round_count) {
                    self.chat.live_tool_names.clear();
                    self.chat.unclassified_tool_tokens.clear();
                    self.chat.replay_tool_ids.clear();
                }
                self.chat.last_runner_round_count = Some(round_count);
                if let Some(tree) = self
                    .subagent_tree
                    .as_mut()
                    .filter(|tree| tree.contains_session(&session_id))
                {
                    tree.apply_runner_progress(&session_id, round_count);
                }
            }
            AgentEvent::ReasoningToken { content } => {
                if self.chat.run_status.phase.is_terminal() {
                    return Ok(());
                }
                self.chat.run_status.mark_running();
                self.begin_next_model_round_after_tools();
                let turn_id = self.chat.ensure_current_turn_id();
                self.chat.register_block(format!("{turn_id}:reasoning"));
                self.chat.current_reasoning.push_str(&content);
                self.chat.note_update();
            }
            AgentEvent::ToolStart {
                tool_call_id,
                tool_name,
                arguments,
            } => self.on_tool_start(tool_call_id, tool_name, arguments),
            AgentEvent::ToolComplete {
                tool_call_id,
                result,
            } => self.on_tool_complete(tool_call_id, result),
            AgentEvent::ToolError {
                tool_call_id,
                error,
            } => self.on_tool_error(tool_call_id, error),
            AgentEvent::ToolLifecycle {
                tool_call_id,
                tool_name,
                phase,
                elapsed_ms,
                is_mutating,
                auto_approved,
                summary,
                error,
            } => {
                let display_tool_name = tool_name_for_display(&tool_name);
                let browser_action = self
                    .find_tool_mut(&tool_call_id, false)
                    .and_then(|tool| {
                        serde_json::from_str::<serde_json::Value>(&tool.arguments).ok()
                    })
                    .and_then(|args| {
                        args.get("action")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string)
                    });
                let private_download = is_browser_display_tool_name(&tool_name)
                    && browser_action.as_deref() == Some("download");
                let browser_unclassified =
                    is_browser_display_tool_name(&tool_name) && browser_action.is_none();
                let (summary, error) = if is_browser_eval_tool_name(&tool_name) {
                    (
                        summary.map(|_| "Browser page JavaScript activity".to_string()),
                        error.map(|_| "Browser page JavaScript failed".to_string()),
                    )
                } else if private_download {
                    (
                        summary.map(|_| "Browser download activity".to_string()),
                        error.map(|_| "Browser download failed".to_string()),
                    )
                } else if browser_unclassified {
                    (
                        summary.map(|_| "Browser activity".to_string()),
                        error.map(|_| "Browser action failed".to_string()),
                    )
                } else {
                    (summary, error)
                };
                if !self.chat.run_status.tool_lifecycle(
                    tool_call_id.clone(),
                    display_tool_name.clone(),
                    phase.clone(),
                    elapsed_ms,
                    is_mutating,
                    auto_approved,
                    summary.clone(),
                    error.clone(),
                ) {
                    return Ok(());
                }
                if is_browser_eval_tool_name(&tool_name) {
                    // This identity only narrows display to fixed eval text.
                    // An ordinary Lifecycle without ToolStart does not grant
                    // authority to show a later terminal payload verbatim.
                    self.chat
                        .live_tool_names
                        .insert(tool_call_id.clone(), display_tool_name.clone());
                } else if self
                    .chat
                    .live_tool_names
                    .get(&tool_call_id)
                    .is_some_and(|known| known != &display_tool_name)
                {
                    self.chat.live_tool_names.remove(&tool_call_id);
                }
                let buffered_tokens = self
                    .chat
                    .unclassified_tool_tokens
                    .remove(&tool_call_id)
                    .unwrap_or_default();
                let private_browser_output = is_browser_eval_tool_name(&tool_name)
                    || private_download
                    || browser_unclassified;
                let detail = elapsed_ms
                    .map(|elapsed| format!(" ({elapsed}ms)"))
                    .unwrap_or_default();
                let failure = error
                    .as_deref()
                    .map(|error| format!(": {error}"))
                    .unwrap_or_default();
                self.record_activity(
                    ActivityKind::Tool,
                    if error.is_some() {
                        NoticeLevel::Error
                    } else {
                        NoticeLevel::Info
                    },
                    format!("Tool {display_tool_name} [{tool_call_id}]: {phase}{detail}{failure}"),
                );
                // Lifecycle phases ("begin"/"executing"/"finished"/"cancelled")
                // are supplementary progress strings, not the UI's terminal
                // vocabulary ("complete"/"error") — once ToolComplete/ToolError
                // has set one of those, a later Lifecycle event must not
                // overwrite it back to a non-terminal phase (the UI's ✓/✗ icon
                // is keyed on those exact strings).
                if let Some(tc) = self.find_tool_mut(&tool_call_id, true) {
                    if tc.phase != "complete" && tc.phase != "error" {
                        if tc.tool_name == "unknown" {
                            tc.tool_name = display_tool_name;
                        }
                        if private_browser_output {
                            tc.stream_output.clear();
                        } else {
                            tc.stream_output.push_str(&buffered_tokens);
                        }
                        tc.phase = phase;
                        if let Some(s) = summary {
                            tc.result = Some(s);
                        }
                        if let Some(e) = error {
                            tc.error = Some(e);
                        }
                    }
                } else if !private_browser_output && !buffered_tokens.is_empty() {
                    self.chat
                        .unclassified_tool_tokens
                        .insert(tool_call_id.clone(), buffered_tokens);
                }
                self.chat.note_update();
                // No matching entry: a Lifecycle event with no known Start is
                // dropped (it carries only supplementary progress info, unlike
                // Complete/Error's definitive terminal result).
            }
            AgentEvent::ToolApprovalRequested { tool_name, .. } => {
                if self.chat.run_status.phase.is_terminal() {
                    return Ok(());
                }
                let display_tool_name = tool_name_for_display(&tool_name);
                self.chat
                    .run_status
                    .wait_for(RunPhase::WaitingForPermission);
                self.record_activity(
                    ActivityKind::Permission,
                    NoticeLevel::Warn,
                    format!("Permission required for {display_tool_name}"),
                );
                if let Some(session_id) = self.chat.session_id.clone() {
                    if let Some(tree) = self
                        .subagent_tree
                        .as_mut()
                        .filter(|tree| tree.contains_session(&session_id))
                    {
                        tree.mark_waiting_permission(
                            &session_id,
                            format!("permission for {display_tool_name}"),
                        );
                    }
                    self.status_message = "Synchronizing typed permission request...".to_string();
                    self.reconcile_pending_question_after_stream_connect(session_id);
                }
            }
            AgentEvent::ChildApprovalRequested {
                child_session_id,
                request_id,
                tool_name,
                permission,
                resource,
            } => self.on_child_approval_requested(
                child_session_id,
                request_id,
                tool_name,
                permission,
                resource,
            ),
            AgentEvent::ChildApprovalChanged {
                parent_session_id,
                child_session_id,
                child_attempt,
                request_id,
                version,
                status,
                reason,
                tool_name,
                permission,
                resource,
                created_at,
                resolved_at,
            } => {
                if self.chat.session_id.as_deref() != Some(parent_session_id.as_str()) {
                    return Ok(());
                }
                self.invalidate_child_approval_snapshot();
                // Early `ChildApprovalChanged` producers emitted 0/0 because
                // the event did not yet carry the durable attempt/version
                // identity. Treat that shape exactly like the legacy
                // `ChildApprovalRequested` signal: it may make the request
                // visible, but it must never make an approval actionable or
                // retire a concrete generation. The snapshot below supplies
                // the authoritative identity.
                // Attempt zero is the first real child run. Version zero is
                // the compatibility sentinel: every durable registry record
                // starts at a positive version.
                let authoritative_identity = version > 0;
                if status == "pending" || authoritative_identity {
                    if let Some(tree) = self
                        .subagent_tree
                        .as_mut()
                        .filter(|tree| tree.contains_session(&parent_session_id))
                    {
                        tree.apply_child_approval_changed(
                            &parent_session_id,
                            &child_session_id,
                            &status,
                            authoritative_identity,
                        );
                    }
                }
                if status == "pending" {
                    self.chat
                        .run_status
                        .wait_for(RunPhase::WaitingForPermission);
                    self.record_activity(
                        ActivityKind::Permission,
                        NoticeLevel::Warn,
                        format!("Child {child_session_id} approval pending"),
                    );
                    self.upsert_child_approval(QueuedChildApproval {
                        record: ChildApprovalRecord {
                            parent_session_id: parent_session_id.clone(),
                            child_session_id: child_session_id.clone(),
                            child_attempt,
                            request_id: request_id.clone(),
                            tool_name,
                            permission,
                            resource,
                            created_at: created_at.clone(),
                            updated_at: created_at,
                            version,
                            state: ChildApprovalState::Pending,
                            approved: None,
                            reason: reason.clone(),
                        },
                        authoritative: authoritative_identity,
                    });
                } else if authoritative_identity {
                    self.remove_child_approval_generation(
                        &parent_session_id,
                        &child_session_id,
                        child_attempt,
                        &request_id,
                        version,
                    );
                    let matches_terminal = |question: &ActiveQuestion| {
                        matches!(
                            &question.kind,
                            ActiveQuestionKind::ChildApproval(child)
                                if !question.identity_syncing
                                    && child.parent_session_id == parent_session_id
                                    && child.child_session_id == child_session_id
                                    && child.child_attempt == child_attempt
                                    && child.request_id == request_id
                                    && child.version <= version
                        )
                    };
                    if self.pending_question.as_ref().is_some_and(matches_terminal) {
                        self.supersede_pending_answer();
                        self.pending_question = None;
                    }
                    if self
                        .dismissed_question
                        .as_ref()
                        .is_some_and(matches_terminal)
                    {
                        self.dismissed_question = None;
                    }
                    let detail = reason
                        .filter(|value| !value.is_empty())
                        .map(|value| format!(": {value}"))
                        .unwrap_or_default();
                    self.notify(
                        if matches!(status.as_str(), "delivery_failed" | "expired") {
                            NoticeLevel::Warn
                        } else {
                            NoticeLevel::Info
                        },
                        format!("Child approval {status}{detail}"),
                    );
                    self.record_activity(
                        ActivityKind::Permission,
                        if matches!(status.as_str(), "delivery_failed" | "expired") {
                            NoticeLevel::Warn
                        } else {
                            NoticeLevel::Info
                        },
                        format!("Child {child_session_id} approval {status}{detail}"),
                    );
                    let _ = resolved_at;
                    self.show_next_child_approval();
                    if self.pending_question.is_none()
                        && self.pending_child_approvals.is_empty()
                        && self.chat.run_status.phase == RunPhase::WaitingForPermission
                    {
                        self.chat.run_status.resolve_wait();
                    }
                } else {
                    // A terminal compatibility event with no durable identity
                    // cannot prove which generation it resolved. Reconcile
                    // from the snapshot instead of guessing.
                    let _ = (reason, resolved_at);
                }
                self.chat.note_update();
                self.refresh_child_approvals(parent_session_id);
            }
            AgentEvent::NeedClarification {
                question,
                options,
                tool_call_id,
                tool_name,
                allow_custom,
                source,
            } => self.on_need_clarification(
                question,
                options,
                tool_call_id,
                tool_name,
                allow_custom,
                source,
            ),
            AgentEvent::Complete { usage } => {
                if self.chat.run_status.phase.is_terminal() && !self.chat.streaming {
                    return Ok(());
                }
                if let Some(session_id) = self.chat.session_id.clone() {
                    if let Some(tree) = self
                        .subagent_tree
                        .as_mut()
                        .filter(|tree| tree.contains_session(&session_id))
                    {
                        tree.apply_completed(&session_id, "completed", None);
                    }
                }
                self.handle_complete(usage);
            }
            AgentEvent::Cancelled { message } => self.on_cancelled(message),
            AgentEvent::Error { message } => {
                if self.chat.run_status.phase.is_terminal() && !self.chat.streaming {
                    return Ok(());
                }
                if let Some(session_id) = self.chat.session_id.clone() {
                    if let Some(tree) = self
                        .subagent_tree
                        .as_mut()
                        .filter(|tree| tree.contains_session(&session_id))
                    {
                        tree.apply_completed(&session_id, "error", Some(message.clone()));
                    }
                }
                self.chat
                    .run_status
                    .finish(RunPhase::Failed, message.clone());
                let terminal = if self.chat.run_status.phase == RunPhase::BudgetExceeded {
                    format!(
                        "budget exceeded: {}",
                        self.chat
                            .run_status
                            .terminal_reason
                            .as_deref()
                            .unwrap_or("configured limit reached")
                    )
                } else {
                    format!("error: {message}")
                };
                self.record_activity(
                    ActivityKind::Run,
                    NoticeLevel::Error,
                    format!("Run terminal: {terminal}"),
                );
                self.notify(NoticeLevel::Error, format!("Error: {message}"));
                self.finish_parent_terminal(terminal);
            }
            AgentEvent::BudgetExceeded {
                kind,
                limit,
                actual,
            } => {
                if !self
                    .chat
                    .run_status
                    .exceed_budget(kind.clone(), limit, actual)
                {
                    return Ok(());
                }
                self.record_activity(
                    ActivityKind::Budget,
                    NoticeLevel::Warn,
                    format!("Budget exceeded: {kind} {actual}/{limit}"),
                );
                // Precedes the run's normal `Complete`/`Cancelled` terminal
                // event (see bamboo_agent_core::AgentEvent::BudgetExceeded) —
                // just surface why the run is about to stop; the terminal
                // event still finalizes streaming.
                self.notify(
                    NoticeLevel::Warn,
                    format!("Run budget exceeded ({kind}: {actual}/{limit}) — stopping."),
                );
            }
            AgentEvent::ToolToken {
                tool_call_id,
                content,
            } => self.on_tool_token(tool_call_id, content),
            AgentEvent::ContextCompressionStatus { phase, status } => {
                self.chat
                    .run_status
                    .set_compression(phase.clone(), status.clone());
                self.record_activity(
                    ActivityKind::Compression,
                    if status.to_ascii_lowercase().contains("fail")
                        || status.to_ascii_lowercase().contains("error")
                    {
                        NoticeLevel::Error
                    } else {
                        NoticeLevel::Info
                    },
                    format!("Compression {status} ({phase})"),
                );
                self.status_message = format!("Compression: {} ({})", status, phase);
            }
            AgentEvent::PlanModeEntered {
                reason,
                pre_permission_mode,
                entered_at,
                status,
                plan_file_path,
                ..
            } => {
                self.chat.run_status.enter_plan(
                    reason.clone(),
                    plan_file_path,
                    status,
                    entered_at,
                    pre_permission_mode,
                );
                self.record_activity(ActivityKind::Plan, NoticeLevel::Info, "Plan mode entered");
                self.chat.plan_mode = true;
                self.status_message = format!(
                    "Plan mode active{}",
                    reason
                        .as_ref()
                        .map(|r| format!(": {}", r))
                        .unwrap_or_default()
                );
            }
            AgentEvent::PlanModeExited { approved, plan, .. } => {
                self.chat.run_status.exit_plan(approved, plan);
                self.record_activity(
                    ActivityKind::Plan,
                    NoticeLevel::Info,
                    if approved {
                        "Plan mode exited (approved)"
                    } else {
                        "Plan mode exited"
                    },
                );
                self.chat.plan_mode = false;
                self.status_message = if approved {
                    "Plan mode exited (approved)".to_string()
                } else {
                    "Plan mode exited".to_string()
                };
            }
            AgentEvent::PlanFileUpdated {
                file_path,
                content_summary,
                status,
                ..
            } => {
                self.chat
                    .run_status
                    .update_plan_file(file_path.clone(), content_summary, status);
                self.record_activity(
                    ActivityKind::Plan,
                    NoticeLevel::Info,
                    format!("Plan updated: {file_path}"),
                );
                self.status_message = format!("Plan updated: {}", file_path);
            }
            AgentEvent::SubAgentEvent {
                child_session_id,
                event,
            } => {
                let identity_matches = match event.as_ref() {
                    AgentEvent::ExecutionStarted { session_id, .. }
                    | AgentEvent::RunnerProgress { session_id, .. } => {
                        session_id == &child_session_id
                    }
                    _ => true,
                };
                if !identity_matches {
                    return Ok(());
                }
                self.reduce_task_event(&event, Some(&child_session_id), true);
                let parent_session_id = self.chat.session_id.clone();
                if let (Some(parent_session_id), Some(tree)) =
                    (parent_session_id, self.subagent_tree.as_mut())
                {
                    if tree.contains_session(&parent_session_id) {
                        tree.apply_started(&parent_session_id, &child_session_id, None, false);
                        tree.apply_forwarded_event(&child_session_id, &event);
                    }
                }
            }
            AgentEvent::TaskListUpdated { .. }
            | AgentEvent::TaskListItemProgress { .. }
            | AgentEvent::TaskListCompleted { .. }
            | AgentEvent::TaskEvaluationStarted { .. }
            | AgentEvent::TaskEvaluationCompleted { .. }
            | AgentEvent::TaskEvaluationCancelled { .. } => {
                unreachable!("task events are reduced before the main event match")
            }
            AgentEvent::SubAgentStarted {
                child_session_id,
                title,
            } => self.on_subagent_started(child_session_id, title),
            AgentEvent::SubAgentHeartbeat { child_session_id } => {
                self.chat
                    .run_status
                    .subagent_heartbeat(child_session_id.clone());
                if let Some(parent_session_id) = self.chat.session_id.as_deref() {
                    if let Some(tree) = self
                        .subagent_tree
                        .as_mut()
                        .filter(|tree| tree.contains_session(parent_session_id))
                    {
                        tree.apply_heartbeat(&child_session_id);
                    }
                }
            }
            AgentEvent::SubAgentCompleted {
                child_session_id,
                status,
                error,
            } => self.on_subagent_completed(child_session_id, status, error),
        }
        Ok(())
    }

    fn finalize_streaming(&mut self) {
        self.chat.streaming = false;
        self.chat
            .current_terminal_status
            .get_or_insert_with(|| "completed".to_string());
        self.chat.note_update();
        self.flush_streaming_output();
        self.status_message = "Ready".to_string();
        self.detach_stream();
        self.stream_disconnected = false;
        self.pending_answer_run_started = false;
        // A run that ended (completed / cancelled / stopped) can no longer accept
        // an answer, so drop any open (or dismissed-but-cached) question modal
        // to avoid answering a dead session — and invalidate any answer POST
        // still in flight for it.
        self.retire_parent_question_context();
        self.chat.clear_replay_reconciliation();
    }

    fn end_queued_watch(&mut self) {
        self.detach_stream();
        self.chat.queued_chat_input = None;
        self.chat.late_chat_input = None;
        self.chat.stop_requested_turn_id = None;
        self.chat.current_turn_id = None;
        self.chat.run_status.phase = RunPhase::Idle;
        self.chat.streaming = false;
        self.chat.note_update();
        self.status_message = "Stopped watching the queued message".into();
    }

    fn queued_chat_history(&mut self) {
        let Some((local_input, Some(input))) = self.chat.late_chat_input.take() else {
            return;
        };
        let (Some(session_id), Some(tx)) = (self.chat.session_id.clone(), self.event_tx.clone())
        else {
            return;
        };
        self.detach_stream();
        self.chat.queued_chat_input = Some(local_input.clone());
        let client = self.client.clone();
        let context_id = self.chat.context_id;
        self.sse_task = Some(tokio::spawn(async move {
            let mut interval = Duration::from_millis(250);
            loop {
                let result = client
                    .turn_history(&session_id, Some(&input), "", true)
                    .await;
                match result {
                    Ok(messages)
                        if messages.iter().any(|m| {
                            m.role == "assistant"
                                && m.phase.as_deref() != Some("commentary")
                                && !m.content.trim().is_empty()
                                && m.tool_calls.as_ref().is_none_or(Vec::is_empty)
                        }) =>
                    {
                        let _ = tx.send(AppEvent::QueuedChatReply {
                            context_id,
                            session_id,
                            local_input,
                            result: Ok(crate::history::map_history(messages)),
                        });
                        return;
                    }
                    Ok(messages)
                        if messages.iter().any(|m| {
                            m.tool_calls.as_ref().is_some_and(|calls| !calls.is_empty())
                        }) =>
                    {
                        if let Ok(pending) = client.get_pending_question(&session_id).await {
                            let own_question = pending.tool_call_id.as_ref().is_some_and(|id| {
                                messages
                                    .iter()
                                    .flat_map(|m| m.tool_calls.iter().flatten())
                                    .any(|call| &call.id == id)
                            });
                            if pending.has_pending_question && own_question {
                                let _ = tx.send(AppEvent::QueuedChatQuestion {
                                    context_id,
                                    session_id,
                                    local_input,
                                    input,
                                    pending: Box::new(pending),
                                });
                                return;
                            }
                        }
                    }
                    Err(error)
                        if error.downcast_ref::<reqwest::Error>().is_some_and(|e| {
                            e.is_connect()
                                || e.is_timeout()
                                || e.status()
                                    .is_some_and(|s| s.is_server_error() || s.as_u16() == 429)
                        }) => {}
                    Err(error) => {
                        let _ = tx.send(AppEvent::QueuedChatReply {
                            context_id,
                            session_id,
                            local_input,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                    _ => {}
                }
                tokio::time::sleep(interval).await;
                interval = (interval * 2).min(Duration::from_secs(2));
            }
        }));
    }

    fn recover_late_chat(&mut self) {
        let Some((local_input, input)) = self.chat.late_chat_input.take() else {
            return;
        };
        let (Some(session_id), Some(tx)) = (self.chat.session_id.clone(), self.event_tx.clone())
        else {
            return;
        };
        let Some(user) = self.chat.messages.iter().find(|m| m.id == local_input) else {
            return;
        };
        let text = if input.is_none() {
            user.content.clone()
        } else {
            String::new()
        };
        let context_id = self.chat.context_id;
        let client = self.client.clone();
        tokio::spawn(async move {
            let mut rows = Vec::new();
            for attempt in 0..4 {
                if attempt > 0 {
                    tokio::time::sleep(Duration::from_millis(50 * attempt)).await;
                }
                match client
                    .turn_history(&session_id, input.as_deref(), &text, false)
                    .await
                {
                    Ok(history) => {
                        rows = crate::history::map_history(history);
                        if !rows.is_empty() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            let _ = tx.send(AppEvent::ChatTurnHistory {
                context_id,
                session_id,
                local_input,
                rows,
            });
        });
    }

    fn reconcile_turn_history(&mut self, local_input: &str, mut rows: Vec<ChatMessage>) {
        let Some(user) = self
            .chat
            .messages
            .iter()
            .position(|m| matches!(m.role, MessageRole::User) && m.id == local_input)
        else {
            return;
        };
        if rows.is_empty() {
            self.active_needs_history_refresh = true;
            return;
        }
        let start = user + 1;
        let end = self.chat.messages[start..]
            .iter()
            .position(|m| matches!(m.role, MessageRole::User))
            .map_or(self.chat.messages.len(), |offset| start + offset);
        let previous = &self.chat.messages[start..end];
        if let Some(last) = rows.last_mut() {
            last.terminal_status = previous
                .iter()
                .rev()
                .find_map(|m| m.terminal_status.clone());
            for child in previous.iter().flat_map(|m| &m.sub_agents) {
                if !last
                    .sub_agents
                    .iter()
                    .any(|old| old.child_session_id == child.child_session_id)
                {
                    last.sub_agents.push(child.clone());
                }
            }
        }
        self.chat.messages.splice(start..end, rows);
        self.chat.note_update();
    }

    fn finish_parent_terminal(&mut self, status: String) {
        self.recover_late_chat();
        if !self.chat.run_status.phase.is_terminal() {
            let normalized = status.to_ascii_lowercase();
            let phase = if normalized.contains("error") || normalized.contains("fail") {
                RunPhase::Failed
            } else if normalized.contains("cancel") || normalized.contains("stop") {
                RunPhase::Cancelled
            } else {
                RunPhase::Completed
            };
            self.chat.run_status.finish(phase, status.clone());
        }
        self.chat.child_start_intents.clear();
        self.chat.current_execution_started = false;
        self.chat.current_terminal_status = Some(status);
        if !self.has_running_subagents() {
            self.finalize_streaming();
            return;
        }

        // The parent run is terminal and the composer must be usable now, but
        // the session stream deliberately remains open while background
        // children finish. Flush the parent round, retain replay identities,
        // and detach only after the last child lifecycle event (or when a new
        // turn supersedes this watcher).
        self.chat.parent_terminal_pending = true;
        self.chat.streaming = false;
        self.chat.note_update();
        self.flush_streaming_output();
        self.status_message = "Ready — background child agents still running".to_string();
        self.stream_disconnected = false;
        self.pending_answer_run_started = false;
        self.retire_parent_question_context();
    }

    fn handle_complete(&mut self, usage: TokenUsage) {
        let answer_in_flight = self
            .pending_question
            .as_ref()
            .is_some_and(|question| question.submitting);
        if (self.pending_question.is_some() || self.dismissed_question.is_some())
            && !self.pending_answer_run_started
            && !answer_in_flight
        {
            // Legacy servers may still expose the Complete emitted by the
            // activation that suspended at NeedClarification. That boundary is
            // not terminal user work: preserve the exact modal/draft and keep
            // the session input-blocked.
            self.chat.current_terminal_status = Some("paused — waiting for answer".to_string());
            self.chat.note_update();
            self.flush_streaming_output();
            self.chat.token_usage = Some(usage);
            self.chat.streaming = true;
            self.chat.run_status.wait_for(RunPhase::WaitingForInput);
            self.record_activity(
                ActivityKind::Input,
                NoticeLevel::Warn,
                "Run paused while waiting for input",
            );
            self.status_message = "Paused — waiting for your answer".to_string();
            if let Some(session_id) = self.chat.session_id.clone() {
                self.attach_stream(session_id);
            }
            return;
        }
        self.chat.token_usage = Some(usage);
        self.chat
            .run_status
            .finish(RunPhase::Completed, "completed");
        if self.chat.run_status.phase == RunPhase::BudgetExceeded {
            self.record_activity(
                ActivityKind::Run,
                NoticeLevel::Warn,
                "Run stopped at its budget limit",
            );
            let status = format!(
                "budget exceeded: {}",
                self.chat
                    .run_status
                    .terminal_reason
                    .as_deref()
                    .unwrap_or("configured limit reached")
            );
            self.finish_parent_terminal(status);
        } else {
            self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run completed");
            self.finish_parent_terminal("completed".to_string());
        }
    }

    fn flush_streaming_output(&mut self) {
        self.chat.replay_tool_ids.extend(
            self.chat
                .current_tool_calls
                .iter()
                .filter(|tool| !matches!(tool.phase.as_str(), "complete" | "error"))
                .map(|tool| tool.id.clone()),
        );
        self.chat.replay_child_ids.extend(
            self.chat
                .sub_agents
                .iter()
                .map(|child| child.child_session_id.clone()),
        );
        if !self.chat.current_response.is_empty()
            || !self.chat.current_tool_calls.is_empty()
            || !self.chat.current_reasoning.is_empty()
            || !self.chat.sub_agents.is_empty()
            || self.chat.current_terminal_status.is_some()
        {
            let id = self.chat.ensure_current_turn_id();
            self.chat.messages.push(ChatMessage {
                id,
                role: MessageRole::Assistant,
                content: std::mem::take(&mut self.chat.current_response),
                tool_calls: std::mem::take(&mut self.chat.current_tool_calls),
                reasoning: if self.chat.current_reasoning.is_empty() {
                    None
                } else {
                    Some(std::mem::take(&mut self.chat.current_reasoning))
                },
                sub_agents: std::mem::take(&mut self.chat.sub_agents),
                image_count: 0,
                terminal_status: self.chat.current_terminal_status.take(),
            });
        }
        self.chat.current_turn_id = None;
    }

    /// Stop the current run WITHOUT blocking the event loop: the `stop` POST
    /// is spawned off the UI thread and its outcome comes back as
    /// `AppEvent::StopFinished` (handled in `handle_event`, which finalizes
    /// streaming either way). Previously this awaited `client.stop()` and
    /// `?`-propagated a network error — a dead server hit at the worst
    /// possible moment (pressing Ctrl+C to stop a run) tore down the whole
    /// TUI instead of just failing the stop.
    fn stop_streaming(&mut self) {
        // Cancel a clarification answer before launching the stop request.
        // In particular this prevents a task blocked on SSE readiness from
        // waking later and POSTing into a session the operator already
        // stopped.
        self.supersede_pending_answer();
        if self.chat.queued_chat_input.is_some() {
            self.end_queued_watch();
            return;
        }
        if self.chat.awaiting_chat {
            self.chat.stop_requested_turn_id = self.chat.current_turn_id.clone();
            self.chat.run_status.mark_stopping();
            self.status_message = "Stopping...".to_string();
            return;
        }
        let Some(sid) = self.chat.session_id.clone() else {
            // Nothing to stop server-side; still clear local streaming state.
            self.chat.current_terminal_status = Some("stopped".to_string());
            self.chat.run_status.finish(RunPhase::Cancelled, "stopped");
            self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run stopped");
            self.finalize_streaming();
            self.status_message = "Stopped".to_string();
            return;
        };
        self.spawn_stop(sid, None);
    }

    fn spawn_stop(&mut self, sid: String, run_id: Option<String>) {
        let Some(tx) = self.event_tx.clone() else {
            self.chat.current_terminal_status = Some("stopped locally".to_string());
            self.chat
                .run_status
                .finish(RunPhase::Cancelled, "stopped locally");
            self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run stopped locally");
            self.finalize_streaming();
            return;
        };
        self.chat.run_status.mark_stopping();
        self.record_activity(ActivityKind::Run, NoticeLevel::Warn, "Stopping run");
        self.status_message = "Stopping...".to_string();
        let client = self.client.clone();
        let stream_epoch = self.sse_epoch;
        let turn_id = self.chat.ensure_current_turn_id();
        self.chat.stop_requested_turn_id = Some(turn_id.clone());
        tokio::spawn(async move {
            let r = client
                .stop(&sid, run_id.as_deref())
                .await
                .map_err(|e| e.to_string());
            let _ = tx.send(AppEvent::StopFinished {
                session_id: sid,
                turn_id,
                stream_epoch,
                result: r,
            });
        });
    }

    fn selected_session_loop_lookup(&self) -> Option<&SessionLoopLookup> {
        self.sessions.loop_lookup.as_ref().filter(|lookup| {
            self.tab == Tab::Sessions
                && self.sessions.selected_id() == Some(lookup.session_id.as_str())
        })
    }

    pub(crate) fn selected_session_loop_status(&self) -> Option<&SessionListLoopStatus> {
        self.selected_session_loop_lookup()
            .map(|lookup| &lookup.status)
    }

    fn inspect_selected_session_loop(&mut self) {
        if self.sessions.loading
            || self.sessions.error.is_some()
            || matches!(
                self.selected_session_loop_status(),
                Some(SessionListLoopStatus::Loading)
            )
        {
            return;
        }
        let (Some(session_id), Some(tx)) = (self.sessions.selected_id(), self.event_tx.clone())
        else {
            return;
        };
        let session_id = session_id.to_owned();
        let generation = self.sessions.loop_status_generation.wrapping_add(1);
        self.sessions.loop_status_generation = generation;
        self.sessions.loop_lookup = Some(SessionLoopLookup {
            session_id: session_id.clone(),
            status: SessionListLoopStatus::Loading,
        });
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .selected_session_loop_status(&session_id)
                .await
                .map_err(|_| ());
            let _ = tx.send(AppEvent::SelectedSessionLoopStatusLoaded {
                generation,
                session_id,
                result,
            });
        });
    }

    async fn handle_sessions_key(&mut self, key: KeyEvent) -> Result<()> {
        let action = self.resolve_context_action(ActionContext::Sessions, key);
        match action {
            Some(ActionId::NavigateDown) if !self.sessions.sessions.is_empty() => {
                let selected = (self.sessions.selected + 1).min(self.sessions.sessions.len() - 1);
                self.sessions.select(selected);
            }
            Some(ActionId::NavigateUp) => {
                self.sessions
                    .select(self.sessions.selected.saturating_sub(1));
            }
            Some(ActionId::Activate) => {
                // Full resume, off the event loop: history replay + live
                // reattach (if the run is still going) + pending-question
                // recovery, all landing in one `SessionOpened` event.
                if let Some(session) = self.sessions.sessions.get(self.sessions.selected) {
                    self.resume_session(session.id.clone());
                }
            }
            Some(ActionId::DeleteSelection) => {
                // Open a confirmation modal instead of deleting immediately — the
                // actual DELETE is fired from `handle_delete_confirm_key` off the
                // event loop, never `?`-propagated on the UI thread.
                if let Some(session) = self.sessions.sessions.get(self.sessions.selected) {
                    self.pending_delete = Some((session.id.clone(), session.title.clone()));
                }
            }
            Some(ActionId::InspectSelectedSessionLoop) => self.inspect_selected_session_loop(),
            Some(ActionId::Refresh) => {
                self.load_tab_data();
            }
            Some(ActionId::NextPage) => {
                if let Some(next) = self.sessions.next_offset {
                    self.sessions.offset = next;
                    self.sessions.select(0);
                    self.load_tab_data();
                }
            }
            Some(ActionId::PreviousPage) if self.sessions.offset > 0 => {
                let step = self.sessions.page_limit.max(1);
                self.sessions.offset = self.sessions.offset.saturating_sub(step);
                self.sessions.select(0);
                self.load_tab_data();
            }
            _ => {}
        }
        Ok(())
    }

    async fn handle_mcp_key(&mut self, key: KeyEvent) -> Result<()> {
        let action = self.resolve_context_action(ActionContext::Mcp, key);
        match action {
            Some(ActionId::NavigateDown) if !self.mcp.servers.is_empty() => {
                self.mcp.selected = (self.mcp.selected + 1).min(self.mcp.servers.len() - 1);
            }
            Some(ActionId::NavigateUp) => {
                self.mcp.selected = self.mcp.selected.saturating_sub(1);
            }
            Some(ActionId::Activate) => {
                if let (Some(server), Some(tx)) = (
                    self.mcp.servers.get(self.mcp.selected),
                    self.event_tx.clone(),
                ) {
                    let id = server.id.clone();
                    let connected = server.connected.unwrap_or(false);
                    let client = self.client.clone();
                    self.mcp.loading = true;
                    tokio::spawn(async move {
                        let res = if connected {
                            client.disconnect_mcp(&id).await
                        } else {
                            client.connect_mcp(&id).await
                        };
                        let outcome = match res {
                            Ok(()) => Ok(if connected {
                                "Disconnected".to_string()
                            } else {
                                "Connected".to_string()
                            }),
                            Err(e) => Err(format!("MCP action failed: {e}")),
                        };
                        let _ = tx.send(AppEvent::ActionDone {
                            outcome,
                            reload_tab: true,
                            session_picker_epoch: None,
                        });
                    });
                }
            }
            Some(ActionId::ShowTools) => {
                if let (Some(server), Some(tx)) = (
                    self.mcp.servers.get(self.mcp.selected),
                    self.event_tx.clone(),
                ) {
                    let id = server.id.clone();
                    let client = self.client.clone();
                    tokio::spawn(async move {
                        let r = client.get_mcp_tools(&id).await.map_err(|e| e.to_string());
                        let _ = tx.send(AppEvent::McpToolsLoaded(r));
                    });
                }
            }
            Some(ActionId::Refresh) => {
                self.load_tab_data();
            }
            _ => {}
        }
        Ok(())
    }

    async fn handle_schedules_key(&mut self, key: KeyEvent) -> Result<()> {
        // Note: when `schedule_form` is open, `handle_key` routes every key
        // straight to `handle_schedule_form_key` before reaching here.
        let action = self.resolve_context_action(ActionContext::Schedules, key);
        match action {
            Some(ActionId::NewSchedule) => {
                self.schedule_form = Some(ScheduleForm::default());
            }
            Some(ActionId::Activate) => self.open_schedule_runs(),
            Some(ActionId::OpenScheduleSessions) => self.open_schedule_sessions(),
            Some(ActionId::ToggleScheduleEnabled) => self.toggle_selected_schedule(),
            Some(ActionId::RenameSchedule) => self.open_schedule_rename(),
            Some(ActionId::EditScheduleInterval) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Interval)
            }
            Some(ActionId::EditScheduleDailyTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Clock(ScheduleClockKind::Daily))
            }
            Some(ActionId::EditScheduleWeeklyTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Clock(ScheduleClockKind::Weekly))
            }
            Some(ActionId::EditScheduleMonthlyTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Clock(ScheduleClockKind::Monthly))
            }
            Some(ActionId::EditScheduleOnceTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::OnceAt)
            }
            Some(ActionId::EditScheduleCronExpression) => {
                self.open_schedule_cadence(ScheduleCadenceKind::CronExpression)
            }
            Some(ActionId::EditSchedulePrompt) => self.open_schedule_prompt(),
            Some(ActionId::NavigateDown) if !self.schedules.schedules.is_empty() => {
                self.schedules.selected =
                    (self.schedules.selected + 1).min(self.schedules.schedules.len() - 1);
            }
            Some(ActionId::NavigateUp) => {
                self.schedules.selected = self.schedules.selected.saturating_sub(1);
            }
            Some(ActionId::DeleteSelection) => {
                if self.deleting_schedule_id.is_some() {
                    self.notify(
                        NoticeLevel::Warn,
                        "Wait for the current schedule delete to finish",
                    );
                    return Ok(());
                }
                if let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) {
                    if self.schedule_edit_pending_for(&schedule.id) {
                        self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
                        return Ok(());
                    }
                    self.pending_schedule_delete = Some((
                        schedule.id.clone(),
                        schedule
                            .name
                            .clone()
                            .unwrap_or_else(|| "(unnamed)".to_string()),
                    ));
                }
            }
            Some(ActionId::RunSchedule) => {
                if let (Some(schedule), Some(tx)) = (
                    self.schedules.schedules.get(self.schedules.selected),
                    self.event_tx.clone(),
                ) {
                    let id = schedule.id.clone();
                    let client = self.client.clone();
                    tokio::spawn(async move {
                        let outcome = match client.run_schedule_now(&id).await {
                            Ok(()) => Ok("Schedule triggered".to_string()),
                            Err(error) => Err(error.to_string()),
                        };
                        let _ = tx.send(AppEvent::ActionDone {
                            outcome,
                            reload_tab: false,
                            session_picker_epoch: None,
                        });
                    });
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn schedule_edit_pending_for(&self, id: &str) -> bool {
        self.rename_update.pending_for(id)
            || self.cadence_update.pending_for(id)
            || self.prompt_update.pending_for(id)
    }

    fn schedule_update_blocked(&self, id: &str) -> bool {
        self.schedule_edit_pending_for(id)
            || self.deleting_schedule_id.as_deref() == Some(id)
            || self.schedules.toggle_pending_for(id)
    }

    fn open_schedule_rename(&mut self) {
        let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) else {
            return;
        };
        if self.schedule_rename_is_saving() || self.schedule_update_blocked(&schedule.id) {
            self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
            return;
        }
        self.schedule_rename = Some(ScheduleRename {
            schedule_id: schedule.id.clone(),
            draft: schedule.name.clone().unwrap_or_default(),
            error: None,
        });
    }

    pub(crate) fn schedule_rename_is_saving(&self) -> bool {
        self.rename_update.pending.is_some()
    }

    fn handle_schedule_rename_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleRename, key);
        if self.schedule_rename_is_saving() {
            return;
        }
        let Some(rename) = self.schedule_rename.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => self.schedule_rename = None,
            Some(ActionId::Backspace) => {
                rename.draft.pop();
                rename.error = None;
            }
            Some(ActionId::Activate) => {
                let name = rename.draft.trim().to_owned();
                if name.is_empty() {
                    rename.error = Some("Enter a schedule name".into());
                    return;
                }
                let Some(tx) = self.event_tx.clone() else {
                    rename.error = Some("Host connection is unavailable".into());
                    return;
                };
                let schedule_id = rename.schedule_id.clone();
                let generation = self.rename_update.start(&schedule_id, name.clone());
                rename.error = None;

                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = client
                        .rename_schedule(&schedule_id, &name)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(AppEvent::ScheduleRenameFinished {
                        generation,
                        schedule_id,
                        result,
                    });
                });
            }
            None => {
                if let Some(character) = text_character(key) {
                    rename.draft.push(character);
                    rename.error = None;
                }
            }
            _ => {}
        }
    }

    fn finish_schedule_rename(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<String, String>,
    ) {
        let Some(expected_name) = self.rename_update.finish(generation, &schedule_id) else {
            return;
        };
        match result {
            Ok(name) if name == expected_name => {
                if let Some(row) = self
                    .schedules
                    .schedules
                    .iter_mut()
                    .find(|row| row.id == schedule_id)
                {
                    row.name = Some(name);
                }
                if self.schedule_rename.take().is_some() {
                    self.status_message = "Schedule renamed".into();
                }
                self.refresh_schedule_catalog_after_change();
            }
            result => {
                if let Some(rename) = self.schedule_rename.as_mut() {
                    rename.error = Some(
                        result
                            .err()
                            .unwrap_or_else(|| "Invalid schedule rename response".into()),
                    );
                }
            }
        }
    }

    fn open_schedule_cadence(&mut self, kind: ScheduleCadenceKind) {
        let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) else {
            return;
        };
        let (draft, timezone, calendar_days) = match kind {
            ScheduleCadenceKind::Interval => {
                let Some(every_seconds) = schedule.interval_seconds else {
                    return;
                };
                (every_seconds.to_string(), None, None)
            }
            ScheduleCadenceKind::OnceAt => {
                let Some(draft) = schedule
                    .upcoming_once_at(Utc::now())
                    .and_then(format_schedule_once_at)
                else {
                    return;
                };
                (draft, None, None)
            }
            ScheduleCadenceKind::CronExpression => {
                let Some(expression) = &schedule.cron_expression else {
                    return;
                };
                let timezone = schedule.timezone.as_deref().unwrap_or("UTC").to_owned();
                (expression.clone(), Some(timezone), None)
            }
            ScheduleCadenceKind::Clock(kind) => {
                let Some(ScheduleClockTime {
                    hour,
                    minute,
                    second,
                }) = schedule.clock_time(kind)
                else {
                    return;
                };
                let draft = if second == 0 {
                    format!("{hour:02}:{minute:02}")
                } else {
                    format!("{hour:02}:{minute:02}:{second:02}")
                };
                let timezone = schedule.timezone.as_deref().unwrap_or("UTC").to_owned();
                let calendar_days = match kind {
                    ScheduleClockKind::Daily => None,
                    ScheduleClockKind::Weekly => schedule
                        .weekly_time
                        .as_ref()
                        .map(|weekly| format_schedule_weekdays(&weekly.weekdays)),
                    ScheduleClockKind::Monthly => schedule
                        .monthly_time
                        .as_ref()
                        .map(|monthly| format_schedule_month_days(&monthly.days)),
                };
                (draft, Some(timezone), calendar_days)
            }
        };
        if self.schedule_cadence_is_saving() || self.schedule_update_blocked(&schedule.id) {
            self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
            return;
        }
        self.schedule_cadence = Some(ScheduleCadenceEdit {
            schedule_id: schedule.id.clone(),
            kind,
            timezone,
            calendar_days,
            draft,
            error: None,
        });
    }

    pub(crate) fn schedule_cadence_is_saving(&self) -> bool {
        self.cadence_update.pending.is_some()
    }

    fn paste_cron_expression(&mut self, text: &str) {
        if self.schedule_cadence_is_saving() {
            return;
        }
        self.pending_key_sequence = None;
        if let Some(editor) = self.schedule_cadence.as_mut() {
            if text.chars().all(valid_cron_editor_character) {
                editor.draft.push_str(text);
                editor.error = None;
            } else {
                editor.error = Some(SCHEDULE_CRON_INPUT_ERROR.into());
            }
        }
    }

    fn handle_schedule_cadence_key(&mut self, key: KeyEvent) {
        // Share the existing cadence editor's input and remappable save keys.
        let action = self.resolve_context_action(ActionContext::ScheduleInterval, key);
        if self.schedule_cadence_is_saving() {
            return;
        }
        let Some(edit) = self.schedule_cadence.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => self.schedule_cadence = None,
            Some(ActionId::Backspace) => {
                edit.draft.pop();
                edit.error = None;
            }
            Some(ActionId::ClearInput) => {
                edit.draft.clear();
                edit.error = None;
            }
            Some(ActionId::Activate) => {
                let value = match edit.value() {
                    Ok(value) => value,
                    Err(error) => {
                        edit.error = Some(error.into());
                        return;
                    }
                };
                let Some(tx) = self.event_tx.clone() else {
                    edit.error = Some("Host connection is unavailable".into());
                    return;
                };
                let schedule_id = edit.schedule_id.clone();
                let generation = self.cadence_update.start(&schedule_id, value.clone());
                edit.error = None;

                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = match value {
                        ScheduleCadenceValue::Interval(seconds) => {
                            client.update_schedule_interval(&schedule_id, seconds).await
                        }
                        ScheduleCadenceValue::Clock(kind, time) => {
                            client
                                .update_schedule_clock_time(&schedule_id, kind, time)
                                .await
                        }
                        ScheduleCadenceValue::OnceAt(at) => {
                            client.update_schedule_once_at(&schedule_id, at).await
                        }
                        ScheduleCadenceValue::CronExpression(expression) => {
                            client
                                .update_schedule_cron_expression(&schedule_id, &expression)
                                .await
                        }
                    };
                    let _ = tx.send(AppEvent::ScheduleCadenceFinished {
                        generation,
                        schedule_id,
                        result: result.map_err(|error| error.to_string()),
                    });
                });
            }
            None => {
                if let Some(character) = text_character(key) {
                    edit.push_character(character);
                }
            }
            _ => {}
        }
    }

    fn finish_schedule_cadence(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<Schedule, String>,
    ) {
        let Some(value) = self.cadence_update.finish(generation, &schedule_id) else {
            return;
        };
        let (invalid_response, saved_status) = match value {
            ScheduleCadenceValue::Interval(_) => (
                "Invalid schedule interval response",
                "Schedule interval saved",
            ),
            ScheduleCadenceValue::Clock(ScheduleClockKind::Daily, _) => {
                ("Invalid Daily time response", "Daily schedule time saved")
            }
            ScheduleCadenceValue::Clock(ScheduleClockKind::Weekly, _) => {
                ("Invalid Weekly time response", "Weekly schedule time saved")
            }
            ScheduleCadenceValue::Clock(ScheduleClockKind::Monthly, _) => (
                "Invalid Monthly time response",
                "Monthly schedule time saved",
            ),
            ScheduleCadenceValue::OnceAt(_) => {
                ("Invalid Once time response", "Once schedule time saved")
            }
            ScheduleCadenceValue::CronExpression(_) => (
                "Invalid Cron expression response",
                "Cron schedule expression saved",
            ),
        };
        let correct_value = |schedule: &Schedule| match &value {
            ScheduleCadenceValue::Interval(seconds) => schedule.interval_seconds == Some(*seconds),
            ScheduleCadenceValue::Clock(kind, time) => schedule.clock_time(*kind) == Some(*time),
            ScheduleCadenceValue::OnceAt(at) => {
                schedule.once_at == Some(*at) && schedule.next_run == Some(*at)
            }
            ScheduleCadenceValue::CronExpression(expression) => {
                schedule.cron_expression.as_deref().map(str::trim) == Some(expression.as_str())
            }
        };
        let result = result.and_then(|schedule| {
            if schedule.id == schedule_id && correct_value(&schedule) {
                Ok(schedule)
            } else {
                Err(invalid_response.into())
            }
        });
        match result {
            Ok(schedule) => {
                if let Some(row) = self.schedules.schedules.iter_mut().find(|row| {
                    row.id == schedule_id
                        && match &value {
                            ScheduleCadenceValue::Interval(_) => row.interval_seconds.is_some(),
                            ScheduleCadenceValue::Clock(kind, _) => row.clock_time(*kind).is_some(),
                            ScheduleCadenceValue::OnceAt(_) => row.once_at.is_some(),
                            ScheduleCadenceValue::CronExpression(_) => {
                                row.cron_expression.is_some()
                            }
                        }
                }) {
                    match value {
                        ScheduleCadenceValue::Interval(seconds) => {
                            row.interval_seconds = Some(seconds);
                        }
                        ScheduleCadenceValue::Clock(..) => {
                            row.daily_time = schedule.daily_time;
                            row.weekly_time = schedule.weekly_time;
                            row.monthly_time = schedule.monthly_time;
                            row.timezone = schedule.timezone;
                        }
                        ScheduleCadenceValue::OnceAt(at) => {
                            row.once_at = Some(at);
                            row.timezone = schedule.timezone;
                        }
                        ScheduleCadenceValue::CronExpression(_) => {
                            row.cron = schedule.cron;
                            row.cron_expression = schedule.cron_expression;
                            row.timezone = schedule.timezone;
                        }
                    }
                    row.cadence_detail = schedule.cadence_detail;
                    row.next_run = schedule.next_run;
                }
                if self
                    .schedule_cadence
                    .take_if(|edit| edit.schedule_id == schedule_id)
                    .is_some()
                {
                    self.status_message = saved_status.into();
                }
                self.refresh_schedule_catalog_after_change();
            }
            Err(error) => {
                if let Some(edit) = self
                    .schedule_cadence
                    .as_mut()
                    .filter(|edit| edit.schedule_id == schedule_id)
                {
                    edit.error = Some(error);
                }
            }
        }
    }

    fn open_schedule_prompt(&mut self) {
        let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) else {
            return;
        };
        let Some(prompt) = schedule
            .prompt
            .as_deref()
            .filter(|prompt| !prompt.trim().is_empty())
        else {
            return;
        };
        if self.schedule_prompt_is_saving() || self.schedule_update_blocked(&schedule.id) {
            self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
            return;
        }
        let mut textarea = TextArea::new(prompt.split('\n').map(str::to_string).collect());
        apply_textarea_palette(&mut textarea, self.theme);
        textarea.move_cursor(CursorMove::Bottom);
        textarea.move_cursor(CursorMove::End);
        self.schedule_prompt = Some(SchedulePromptEdit {
            schedule_id: schedule.id.clone(),
            textarea,
            error: None,
        });
    }

    pub(crate) fn schedule_prompt_is_saving(&self) -> bool {
        self.prompt_update.pending.is_some()
    }

    fn handle_schedule_prompt_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SchedulePrompt, key);
        if self.schedule_prompt_is_saving() {
            return;
        }
        let Some(edit) = self.schedule_prompt.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => self.schedule_prompt = None,
            Some(ActionId::SaveSchedulePrompt) => {
                let task_message = edit.textarea.lines().join("\n");
                if task_message.trim().is_empty() {
                    edit.error = Some("Enter a task prompt".into());
                    return;
                }
                let Some(tx) = self.event_tx.clone() else {
                    edit.error = Some("Host connection is unavailable".into());
                    return;
                };
                let schedule_id = edit.schedule_id.clone();
                let generation = self.prompt_update.start(&schedule_id, task_message.clone());
                edit.error = None;

                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = client
                        .set_schedule_prompt(&schedule_id, &task_message)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(AppEvent::SchedulePromptFinished {
                        generation,
                        schedule_id,
                        result,
                    });
                });
            }
            None if text_widget_input_allowed(key) => {
                edit.textarea.input(key);
                edit.error = None;
            }
            _ => {}
        }
    }

    fn finish_schedule_prompt(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<String, String>,
    ) {
        let Some(expected_message) = self.prompt_update.finish(generation, &schedule_id) else {
            return;
        };
        let result = result.and_then(|task_message| {
            if task_message == expected_message {
                Ok(task_message)
            } else {
                Err("Invalid schedule prompt response".into())
            }
        });
        match result {
            Ok(task_message) => {
                if let Some(row) = self
                    .schedules
                    .schedules
                    .iter_mut()
                    .find(|row| row.id == schedule_id && row.prompt.is_some())
                {
                    row.prompt = Some(task_message);
                }
                if self
                    .schedule_prompt
                    .take_if(|edit| edit.schedule_id == schedule_id)
                    .is_some()
                {
                    self.status_message = "Task prompt saved".into();
                }
                self.refresh_schedule_catalog_after_change();
            }
            Err(error) => {
                if let Some(edit) = self
                    .schedule_prompt
                    .as_mut()
                    .filter(|edit| edit.schedule_id == schedule_id)
                {
                    edit.error = Some(error);
                }
            }
        }
    }

    fn refresh_schedule_catalog_after_change(&mut self) {
        // A catalog already in flight may have read the old saved fields.
        if std::mem::take(&mut self.schedules.loading) {
            if let Some(tx) = self.event_tx.clone() {
                self.load_schedule_catalog(self.client.clone(), tx);
            }
        }
    }

    fn toggle_selected_schedule(&mut self) {
        if self.schedules.has_pending_toggle() {
            return;
        }
        let (Some(schedule), Some(tx)) = (
            self.schedules.schedules.get(self.schedules.selected),
            self.event_tx.clone(),
        ) else {
            return;
        };
        let Some(enabled) = schedule.enabled else {
            return;
        };
        if self.schedule_update_blocked(&schedule.id) {
            return;
        }

        let schedule_id = schedule.id.clone();
        let enabled = !enabled;
        if self.schedules.toggle_error_for(&schedule_id).is_some() {
            self.schedules.toggle_error = None;
        }
        let generation = self.schedules.toggle.start(&schedule_id, enabled);

        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .set_schedule_enabled(&schedule_id, enabled)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleToggleFinished {
                generation,
                schedule_id,
                result,
            });
        });
    }

    fn finish_schedule_toggle(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<Schedule, String>,
    ) {
        let Some(expected) = self.schedules.toggle.finish(generation, &schedule_id) else {
            return;
        };
        let result = result.and_then(|schedule| {
            if schedule.id == schedule_id && schedule.enabled == Some(expected) {
                Ok(schedule)
            } else {
                Err("Invalid schedule toggle response".into())
            }
        });
        let row = self
            .schedules
            .schedules
            .iter_mut()
            .find(|row| row.id == schedule_id);
        match result {
            Ok(schedule) => {
                if let Some(row) = row {
                    *row = schedule;
                }
                self.refresh_schedule_catalog_after_change();
            }
            Err(error) if row.is_some() => {
                self.schedules.toggle_error = Some((schedule_id, error));
            }
            Err(_) => {}
        }
    }

    fn open_schedule_runs(&mut self) {
        let (Some(schedule), Some(tx)) = (
            self.schedules.schedules.get(self.schedules.selected),
            self.event_tx.clone(),
        ) else {
            return;
        };
        let schedule_id = schedule.id.clone();
        let name = schedule.name.as_deref().unwrap_or("(unnamed)").to_owned();
        self.close_schedule_sessions();
        self.schedule_runs_request_id = self.schedule_runs_request_id.wrapping_add(1);
        let request_id = self.schedule_runs_request_id;
        self.cancel_schedule_run_session_open();
        self.schedule_runs = Some(ScheduleRunsPane::new(schedule_id.clone(), name, request_id));
        Self::load_schedule_runs(self.client.clone(), tx, schedule_id, request_id);
    }

    fn load_schedule_runs(
        client: BambooClient,
        tx: mpsc::UnboundedSender<AppEvent>,
        schedule_id: String,
        request_id: u64,
    ) {
        tokio::spawn(async move {
            let result = client
                .list_schedule_runs(&schedule_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleRunsLoaded {
                request_id,
                schedule_id,
                result,
            });
        });
    }

    fn refresh_schedule_runs(&mut self) {
        let (Some(pane), Some(tx)) = (self.schedule_runs.as_mut(), self.event_tx.clone()) else {
            return;
        };
        // Initial load and refresh share one history request in this pane.
        if pane.refreshing || matches!(pane.content, ScheduleRunsContent::Loading) {
            return;
        }
        pane.refreshing = true;
        pane.refresh_error = None;
        Self::load_schedule_runs(
            self.client.clone(),
            tx,
            pane.schedule_id.clone(),
            pane.request_id,
        );
    }

    fn request_schedule_run_cancel(&mut self) {
        let (Some(pane), Some(tx)) = (self.schedule_runs.as_mut(), self.event_tx.clone()) else {
            return;
        };
        let Some(run) = pane
            .selected_run()
            .filter(|_| pane.selected_run_can_request_cancel())
        else {
            return;
        };
        let run_id = run.run_id.clone();
        let schedule_id = pane.schedule_id.clone();
        let request_id = pane.request_id;
        pane.cancellations
            .insert(run_id.clone(), ScheduleRunCancelState::Sending);
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .cancel_schedule_run(&schedule_id, &run_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleRunCancellationFinished {
                request_id,
                schedule_id,
                run_id,
                result,
            });
        });
    }

    fn schedule_session_open_is_current(
        &self,
        origin: &ScheduleSessionOpenOrigin,
        session_id: &str,
    ) -> bool {
        match origin {
            ScheduleSessionOpenOrigin::Run { request_id, run_id } => {
                self.schedule_runs.as_ref().is_some_and(|pane| {
                    pane.request_id == *request_id
                        && pane.selected_run().is_some_and(|run| run.run_id == *run_id)
                        && pane.selected_session_id() == Some(session_id)
                })
            }
            ScheduleSessionOpenOrigin::SessionList { request_id } => {
                self.schedule_sessions.as_ref().is_some_and(|pane| {
                    pane.request_id == *request_id
                        && pane
                            .selected_session()
                            .is_some_and(|session| session.id == session_id)
                })
            }
        }
    }

    fn active_schedule_session_open(&self) -> Option<&ScheduleSessionOpenOrigin> {
        self.opening_schedule_session
            .as_ref()
            .zip(self.opening_session_id.as_deref())
            .filter(|(origin, id)| self.schedule_session_open_is_current(origin, id))
            .map(|(origin, _)| origin)
    }

    pub(crate) fn schedule_run_session_is_opening(&self) -> bool {
        matches!(
            self.active_schedule_session_open(),
            Some(ScheduleSessionOpenOrigin::Run { .. })
        )
    }

    fn cancel_schedule_run_session_open(&mut self) {
        if matches!(
            self.opening_schedule_session,
            Some(ScheduleSessionOpenOrigin::Run { .. })
        ) {
            self.cancel_opening_session();
        }
    }

    fn open_schedule_run_session(&mut self) {
        if self.schedule_run_session_is_opening() {
            return;
        }
        let Some(pane) = self.schedule_runs.as_mut() else {
            return;
        };
        let Some((run, session_id)) = pane.selected_run().zip(pane.selected_session_id()) else {
            return;
        };
        let origin = ScheduleSessionOpenOrigin::Run {
            request_id: pane.request_id,
            run_id: run.run_id.clone(),
        };
        let session_id = session_id.to_owned();
        pane.session_open_error = None;
        self.resume_session_from(session_id, Some(origin));
    }

    fn handle_schedule_runs_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleRuns, key);
        let Some(pane) = self.schedule_runs.as_mut() else {
            return;
        };
        let page = pane.rows_per_page.get() as isize;
        let selected = pane.selected;
        match action {
            Some(ActionId::Cancel) => {
                self.cancel_schedule_run_session_open();
                self.schedule_runs = None;
                return;
            }
            Some(ActionId::Activate) => {
                self.open_schedule_run_session();
                return;
            }
            Some(ActionId::CancelScheduledRun) => {
                self.request_schedule_run_cancel();
                return;
            }
            Some(ActionId::Refresh) => {
                self.refresh_schedule_runs();
                return;
            }
            Some(ActionId::NavigateUp) => pane.move_selection(-1),
            Some(ActionId::NavigateDown) => pane.move_selection(1),
            Some(ActionId::PageUp) => pane.move_selection(-page),
            Some(ActionId::PageDown) => pane.move_selection(page),
            _ => {}
        }
        if pane.selected != selected {
            pane.session_open_error = None;
            self.cancel_schedule_run_session_open();
        }
    }

    fn open_schedule_sessions(&mut self) {
        let (Some(schedule), Some(tx)) = (
            self.schedules.schedules.get(self.schedules.selected),
            self.event_tx.clone(),
        ) else {
            return;
        };
        let schedule_id = schedule.id.clone();
        let name = schedule.name.as_deref().unwrap_or("(unnamed)").to_owned();
        self.cancel_schedule_run_session_open();
        self.schedule_runs = None;
        self.close_schedule_sessions();
        self.schedule_sessions_request_id = self.schedule_sessions_request_id.wrapping_add(1);
        let request_id = self.schedule_sessions_request_id;
        self.schedule_sessions = Some(ScheduleSessionsPane::new(
            schedule_id.clone(),
            name,
            request_id,
        ));

        let client = self.client.clone();
        self.schedule_sessions_task = Some(tokio::spawn(async move {
            let result = client
                .list_schedule_sessions(&schedule_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleSessionsLoaded {
                request_id,
                schedule_id,
                result,
            });
        }));
    }

    pub(crate) fn schedule_session_is_opening(&self) -> bool {
        matches!(
            self.active_schedule_session_open(),
            Some(ScheduleSessionOpenOrigin::SessionList { .. })
        )
    }

    fn cancel_schedule_session_list_open(&mut self) {
        if matches!(
            self.opening_schedule_session,
            Some(ScheduleSessionOpenOrigin::SessionList { .. })
        ) {
            self.cancel_opening_session();
        }
    }

    fn close_schedule_sessions(&mut self) {
        self.cancel_schedule_session_list_open();
        if let Some(task) = self.schedule_sessions_task.take() {
            task.abort();
        }
        self.schedule_sessions = None;
    }

    fn open_selected_schedule_session(&mut self) {
        if self.schedule_session_is_opening() {
            return;
        }
        let Some(pane) = self.schedule_sessions.as_mut() else {
            return;
        };
        let Some(session) = pane.selected_session() else {
            return;
        };
        let session_id = session.id.clone();
        let origin = ScheduleSessionOpenOrigin::SessionList {
            request_id: pane.request_id,
        };
        pane.session_open_error = None;
        self.resume_session_from(session_id, Some(origin));
    }

    fn handle_schedule_sessions_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleSessions, key);
        let Some(pane) = self.schedule_sessions.as_mut() else {
            return;
        };
        let page = pane.rows_per_page.get() as isize;
        let selected = pane.selected;
        match action {
            Some(ActionId::Cancel) => {
                self.close_schedule_sessions();
                return;
            }
            Some(ActionId::Activate) => {
                self.open_selected_schedule_session();
                return;
            }
            Some(ActionId::NavigateUp) => pane.move_selection(-1),
            Some(ActionId::NavigateDown) => pane.move_selection(1),
            Some(ActionId::PageUp) => pane.move_selection(-page),
            Some(ActionId::PageDown) => pane.move_selection(page),
            _ => {}
        }
        if pane.selected != selected {
            pane.session_open_error = None;
            self.cancel_schedule_session_list_open();
        }
    }

    /// Drive the new-schedule form modal. On Enter (all fields filled) it POSTs
    /// create_schedule off the event loop and reloads the tab.
    fn handle_schedule_form_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleForm, key);
        let Some(form) = self.schedule_form.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => {
                self.schedule_form = None;
            }
            Some(ActionId::NextField) => {
                form.move_focus(1);
            }
            Some(ActionId::PreviousField) => {
                form.move_focus(-1);
            }
            Some(ActionId::NextTrigger) => {
                form.change_trigger(1);
            }
            Some(ActionId::PreviousTrigger) => {
                form.change_trigger(-1);
            }
            Some(ActionId::Backspace) => {
                if let Some(value) = form.current_mut() {
                    value.pop();
                    form.error = None;
                }
            }
            Some(ActionId::Activate) => {
                let project_id = self
                    .sessions
                    .sessions
                    .get(self.sessions.selected)
                    .and_then(|session| session.project_id.clone());
                let req = match form.request(project_id, Utc::now()) {
                    Ok(request) => request,
                    Err(error) => {
                        form.error = Some(error.to_string());
                        return;
                    }
                };
                self.schedule_form = None;
                if let Some(tx) = self.event_tx.clone() {
                    let client = self.client.clone();
                    tokio::spawn(async move {
                        let outcome = match client.create_schedule(req).await {
                            Ok(()) => Ok("Schedule created".to_string()),
                            Err(error) => Err(error.to_string()),
                        };
                        let _ = tx.send(AppEvent::ActionDone {
                            outcome,
                            reload_tab: true,
                            session_picker_epoch: None,
                        });
                    });
                }
            }
            _ => {
                if let (Some(character), Some(value)) = (text_character(key), form.current_mut()) {
                    value.push(character);
                    form.error = None;
                }
            }
        }
    }

    async fn handle_skills_key(&mut self, key: KeyEvent) -> Result<()> {
        let action = self.resolve_context_action(ActionContext::Skills, key);
        match action {
            Some(ActionId::NavigateDown) if !self.skills.skills.is_empty() => {
                self.skills.selected = (self.skills.selected + 1).min(self.skills.skills.len() - 1);
            }
            Some(ActionId::NavigateUp) => {
                self.skills.selected = self.skills.selected.saturating_sub(1);
            }
            Some(ActionId::Activate) => {
                // Fetch the detail off the event loop: `get_skill` used to be
                // awaited right here on the UI thread, so a slow/unreachable
                // server froze every keystroke until it returned.
                if let (Some(skill), Some(tx)) = (
                    self.skills.skills.get(self.skills.selected),
                    self.event_tx.clone(),
                ) {
                    let id = skill.id.clone();
                    let client = self.client.clone();
                    tokio::spawn(async move {
                        let r = client.get_skill(&id).await.map_err(|e| e.to_string());
                        let _ = tx.send(AppEvent::SkillDetailLoaded(r));
                    });
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Record a notification in the scrollback log and mirror it to the
    /// transient status line. Warn/error entries bump the unseen-alert badge
    /// until the log is opened. The log is capped so it can't grow unbounded.
    fn notify_background_session(
        &mut self,
        session_key: &str,
        level: NoticeLevel,
        text: impl Into<String>,
    ) {
        let previous = self
            .routing_background_session
            .replace(session_key.to_string());
        self.notify(level, text);
        self.routing_background_session = previous;
    }

    fn notify(&mut self, level: NoticeLevel, text: impl Into<String>) {
        let mut text = text.into();
        if let Some(session) = &self.routing_background_session {
            text = format!("[{}] {text}", short_session_id(session));
        }
        if matches!(level, NoticeLevel::Warn | NoticeLevel::Error) {
            self.unseen_alerts = self.unseen_alerts.saturating_add(1);
        }
        // Background work belongs in the durable notification log, but must
        // never overwrite the transient status of the session on screen.
        if self.routing_background_session.is_none() {
            self.status_message = text.clone();
        }
        self.notifications.push(Notification {
            level,
            text,
            at: Utc::now(),
            session_id: self.routing_background_session.clone(),
            kind: ActivityKind::Notice,
            run_id: None,
        });
        const CAP: usize = 200;
        if self.notifications.len() > CAP {
            let excess = self.notifications.len() - CAP;
            self.notifications.drain(0..excess);
        }
    }

    fn record_activity(&mut self, kind: ActivityKind, level: NoticeLevel, text: impl Into<String>) {
        let text = text.into();
        let session_id = self
            .routing_background_session
            .clone()
            .or_else(|| self.chat.session_id.clone())
            .or_else(|| Some(format!("@local:{}", self.chat.context_id)));
        let run_id = self.chat.run_status.run_id.clone();
        if self.notifications.last().is_some_and(|entry| {
            entry.kind == kind
                && entry.session_id == session_id
                && entry.run_id == run_id
                && entry.text == text
        }) {
            return;
        }
        if matches!(level, NoticeLevel::Warn | NoticeLevel::Error) {
            self.unseen_alerts = self.unseen_alerts.saturating_add(1);
        }
        self.notifications.push(Notification {
            level,
            text,
            at: Utc::now(),
            session_id,
            kind,
            run_id,
        });
        const CAP: usize = 200;
        if self.notifications.len() > CAP {
            let excess = self.notifications.len() - CAP;
            self.notifications.drain(0..excess);
        }
    }

    fn refresh_transient_status(&mut self, now: Instant) -> bool {
        const STATUS_TTL: Duration = Duration::from_secs(5);
        if self.status_message != self.status_message_observed {
            self.status_message_observed
                .clone_from(&self.status_message);
            self.status_message_expires_at =
                (!self.status_message.is_empty()).then_some(now + STATUS_TTL);
            return true;
        }
        if self
            .status_message_expires_at
            .is_some_and(|deadline| deadline <= now)
        {
            self.status_message.clear();
            self.status_message_observed.clear();
            self.status_message_expires_at = None;
            return true;
        }
        false
    }

    fn handle_config_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::Config, key);
        match action {
            Some(ActionId::NavigateDown) => self.config_scroll_down(1),
            Some(ActionId::NavigateUp) => self.config_scroll_up(1),
            Some(ActionId::PageDown) => self.config_scroll_down(10),
            Some(ActionId::PageUp) => self.config_scroll_up(10),
            Some(ActionId::EditConfig) => {
                // Open the raw-JSON editor prefilled with the current config.
                match &self.config.config {
                    Some(val) => {
                        let pretty =
                            serde_json::to_string_pretty(val).unwrap_or_else(|_| val.to_string());
                        let lines: Vec<String> = pretty.lines().map(String::from).collect();
                        let mut textarea = TextArea::new(lines);
                        apply_textarea_palette(&mut textarea, self.theme);
                        self.config_editor = Some(ConfigEditor {
                            textarea,
                            error: None,
                        });
                    }
                    None => {
                        self.notify(NoticeLevel::Warn, "No config loaded to edit");
                    }
                }
            }
            Some(ActionId::OpenPermissionPolicy) => self.open_permission_policy(),
            _ => {}
        }
    }

    /// Drive the raw-JSON config editor modal. `Ctrl+S` validates the buffer as
    /// JSON and, if valid, PATCHes it to the server off the event loop; `Esc`
    /// cancels. Every other key edits the text buffer.
    fn handle_config_editor_key(&mut self, key: KeyEvent) -> Result<()> {
        let action = self.resolve_context_action(ActionContext::ConfigEditor, key);
        if action == Some(ActionId::Cancel) {
            self.config_editor = None;
            self.status_message = "Edit cancelled".to_string();
            return Ok(());
        }
        if action == Some(ActionId::SaveConfig) {
            let text = self
                .config_editor
                .as_ref()
                .map(|e| e.textarea.lines().join("\n"))
                .unwrap_or_default();
            match serde_json::from_str::<serde_json::Value>(&text) {
                Ok(val) => {
                    self.config_editor = None;
                    self.status_message = "Saving config...".to_string();
                    if let Some(tx) = self.event_tx.clone() {
                        let client = self.client.clone();
                        tokio::spawn(async move {
                            let outcome = match client.set_config(&val).await {
                                Ok(()) => Ok("Config saved".to_string()),
                                Err(e) => Err(format!("Save failed: {e}")),
                            };
                            let _ = tx.send(AppEvent::ActionDone {
                                outcome,
                                reload_tab: true,
                                session_picker_epoch: None,
                            });
                        });
                    }
                }
                Err(e) => {
                    if let Some(editor) = self.config_editor.as_mut() {
                        editor.error = Some(format!("Invalid JSON: {e}"));
                    }
                }
            }
            return Ok(());
        }
        if action.is_none() {
            if let Some(editor) = self.config_editor.as_mut() {
                editor.error = None;
                if text_widget_input_allowed(key) {
                    editor.textarea.input(key);
                }
            }
        }
        Ok(())
    }

    fn open_permission_policy(&mut self) {
        self.set_tab(Tab::Config);
        self.config.view = ConfigView::Permissions;
        self.load_permission_policy();
    }

    fn load_permission_policy(&mut self) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        self.permission_policy_epoch = self.permission_policy_epoch.wrapping_add(1);
        let epoch = self.permission_policy_epoch;
        self.config.permissions.loading = true;
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .get_permission_policy()
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::PermissionPolicyLoaded { epoch, result });
        });
    }

    fn open_permission_editor(&mut self, mode: PermissionEditorMode, json: String) {
        let Some(revision) = self
            .config
            .permissions
            .snapshot
            .as_ref()
            .map(|snapshot| snapshot.revision)
        else {
            self.notify(
                NoticeLevel::Warn,
                "Load the permission policy before editing",
            );
            return;
        };
        self.permission_editor_epoch = self.permission_editor_epoch.wrapping_add(1);
        let mut textarea = TextArea::new(json.lines().map(str::to_string).collect());
        apply_textarea_palette(&mut textarea, self.theme);
        self.permission_editor = Some(PermissionEditor {
            epoch: self.permission_editor_epoch,
            mode,
            expected_revision: revision,
            textarea,
            error: None,
            submitting: false,
            refresh_revision_on_load: false,
        });
    }

    fn handle_permissions_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::Permissions, key);
        let rule_count = self
            .config
            .permissions
            .snapshot
            .as_ref()
            .map_or(0, |snapshot| snapshot.policy.durable_rules.len());
        match action {
            Some(ActionId::NavigateUp) => {
                self.config.permissions.selected =
                    self.config.permissions.selected.saturating_sub(1)
            }
            Some(ActionId::NavigateDown) => {
                self.config.permissions.selected = self
                    .config
                    .permissions
                    .selected
                    .saturating_add(1)
                    .min(rule_count.saturating_sub(1));
            }
            Some(ActionId::Cancel) => {
                self.config.view = ConfigView::Raw;
                self.load_tab_data();
            }
            Some(ActionId::Refresh) => self.load_permission_policy(),
            Some(ActionId::TogglePermissionBypass) => self.begin_permission_mode_toggle(),
            Some(ActionId::NewPermissionRule) => {
                let template = serde_json::json!({
                    "id": "new-rule-id",
                    "permission_type": "write_file",
                    "effect": "allow",
                    "scope": "global",
                    "matcher": {
                        "id": "exact_resource",
                        "kind": "exact_resource",
                        "value": "/absolute/resource"
                    },
                    "source": "user"
                });
                self.open_permission_editor(
                    PermissionEditorMode::Create,
                    serde_json::to_string_pretty(&template).unwrap_or_default(),
                );
            }
            Some(ActionId::EditPermissionRule | ActionId::Activate) => {
                if let Some(rule) = self.config.permissions.selected_rule().cloned() {
                    let json = serde_json::to_string_pretty(&rule).unwrap_or_default();
                    self.open_permission_editor(
                        PermissionEditorMode::Edit {
                            rule_id: rule.id.clone(),
                        },
                        json,
                    );
                } else {
                    self.notify(NoticeLevel::Warn, "No permission rule selected");
                }
            }
            Some(ActionId::DeleteSelection) => {
                if let (Some(rule), Some(snapshot)) = (
                    self.config.permissions.selected_rule(),
                    self.config.permissions.snapshot.as_ref(),
                ) {
                    self.permission_delete = Some(PermissionDeleteConfirm {
                        rule_id: rule.id.clone(),
                        rule: rule.clone(),
                        expected_revision: snapshot.revision,
                        error: None,
                        submitting: false,
                    });
                }
            }
            Some(ActionId::DiagnosePermission) => {
                let template = serde_json::json!({
                    "request_id": "diagnostic-only",
                    "session_id": self.chat.session_id.clone().unwrap_or_default(),
                    "tool_name": "Write",
                    "tool_args": {"path": "/absolute/resource"},
                    "permission_type": "write_file",
                    "resource": "/absolute/resource",
                    "operation_summary": "diagnose without consuming a grant",
                    "bypass_requested": false,
                    "auto_approve_requested": false
                });
                self.open_permission_editor(
                    PermissionEditorMode::Diagnose,
                    serde_json::to_string_pretty(&template).unwrap_or_default(),
                );
            }
            _ => {}
        }
    }

    fn handle_permission_editor_key(&mut self, key: KeyEvent) -> Result<()> {
        let action = self.resolve_context_action(ActionContext::PermissionEditor, key);
        if self
            .permission_editor
            .as_ref()
            .is_some_and(|editor| editor.submitting)
        {
            return Ok(());
        }
        if action == Some(ActionId::Cancel) {
            self.permission_editor = None;
            self.status_message = "Permission edit cancelled".to_string();
            return Ok(());
        }
        if action == Some(ActionId::SavePermissionForm) {
            let Some(editor) = self.permission_editor.as_ref() else {
                return Ok(());
            };
            let text = editor.textarea.lines().join("\n");
            let epoch = editor.epoch;
            let expected_revision = editor.expected_revision;
            let mode = editor.mode.clone();
            match mode {
                PermissionEditorMode::Create | PermissionEditorMode::Edit { .. } => {
                    let rule = match serde_json::from_str::<DurablePermissionRule>(&text) {
                        Ok(rule) => rule,
                        Err(error) => {
                            if let Some(editor) = self.permission_editor.as_mut() {
                                editor.error =
                                    Some(format!("Invalid permission rule JSON: {error}"));
                            }
                            return Ok(());
                        }
                    };
                    if let PermissionEditorMode::Edit { rule_id } = &mode {
                        if &rule.id != rule_id {
                            if let Some(editor) = self.permission_editor.as_mut() {
                                editor.error =
                                    Some(format!("Rule id must remain '{rule_id}' while editing"));
                            }
                            return Ok(());
                        }
                    }
                    if rule.effect == PermissionRuleEffect::Allow
                        && rule.scope == PermissionRuleScope::Global
                    {
                        if let Some(editor) = self.permission_editor.as_mut() {
                            editor.error = None;
                        }
                        self.permission_rule_confirm = Some(PermissionRuleConfirm {
                            epoch,
                            mode,
                            expected_revision,
                            rule,
                            scroll: 0,
                            max_scroll: Cell::new(0),
                            error: None,
                            submitting: false,
                        });
                    } else {
                        let _ = self.submit_permission_rule_request(
                            epoch,
                            mode,
                            expected_revision,
                            rule,
                        );
                    }
                }
                PermissionEditorMode::Diagnose => {
                    let request = match serde_json::from_str::<DiagnosePermissionRequest>(&text) {
                        Ok(request) => request,
                        Err(error) => {
                            if let Some(editor) = self.permission_editor.as_mut() {
                                editor.error =
                                    Some(format!("Invalid diagnosis request JSON: {error}"));
                            }
                            return Ok(());
                        }
                    };
                    let Some(tx) = self.event_tx.clone() else {
                        if let Some(editor) = self.permission_editor.as_mut() {
                            editor.error = Some("TUI event loop is unavailable".to_string());
                        }
                        return Ok(());
                    };
                    let client = self.client.clone();
                    if let Some(editor) = self.permission_editor.as_mut() {
                        editor.submitting = true;
                        editor.error = None;
                    }
                    tokio::spawn(async move {
                        let result = client
                            .diagnose_permission(&request)
                            .await
                            .map_err(|error| error.to_string());
                        let _ = tx.send(AppEvent::PermissionDiagnosed { epoch, result });
                    });
                }
            }
            return Ok(());
        }
        if action.is_none() {
            if let Some(editor) = self.permission_editor.as_mut() {
                editor.error = None;
                if text_widget_input_allowed(key) {
                    editor.textarea.input(key);
                }
            }
        }
        Ok(())
    }

    fn submit_permission_rule_request(
        &mut self,
        epoch: u64,
        mode: PermissionEditorMode,
        expected_revision: u64,
        rule: DurablePermissionRule,
    ) -> bool {
        let Some(tx) = self.event_tx.clone() else {
            if let Some(editor) = self.permission_editor.as_mut() {
                editor.error = Some("TUI event loop is unavailable".to_string());
            }
            return false;
        };
        let client = self.client.clone();
        if let Some(editor) = self
            .permission_editor
            .as_mut()
            .filter(|editor| editor.epoch == epoch)
        {
            editor.submitting = true;
            editor.error = None;
        } else {
            return false;
        }
        tokio::spawn(async move {
            let result = match mode {
                PermissionEditorMode::Create => {
                    client
                        .create_permission_rule(expected_revision, &rule)
                        .await
                }
                PermissionEditorMode::Edit { .. } => {
                    client
                        .update_permission_rule(expected_revision, &rule)
                        .await
                }
                PermissionEditorMode::Diagnose => unreachable!(),
            };
            let _ = tx.send(AppEvent::PermissionRuleSaved { epoch, result });
        });
        true
    }

    fn handle_permission_rule_confirm_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::PermissionRuleConfirm, key);
        if self
            .permission_rule_confirm
            .as_ref()
            .is_some_and(|confirm| confirm.submitting)
        {
            return;
        }
        match action {
            Some(ActionId::Reject) => {
                self.permission_rule_confirm = None;
                self.status_message =
                    "Global allow confirmation cancelled; draft preserved".to_string();
            }
            Some(ActionId::NavigateUp) => {
                if let Some(confirm) = self.permission_rule_confirm.as_mut() {
                    confirm.scroll = confirm.scroll.saturating_sub(1);
                }
            }
            Some(ActionId::NavigateDown) => {
                if let Some(confirm) = self.permission_rule_confirm.as_mut() {
                    confirm.scroll = confirm
                        .scroll
                        .saturating_add(1)
                        .min(confirm.max_scroll.get());
                }
            }
            Some(ActionId::PageUp) => {
                if let Some(confirm) = self.permission_rule_confirm.as_mut() {
                    confirm.scroll = confirm.scroll.saturating_sub(8);
                }
            }
            Some(ActionId::PageDown) => {
                if let Some(confirm) = self.permission_rule_confirm.as_mut() {
                    confirm.scroll = confirm
                        .scroll
                        .saturating_add(8)
                        .min(confirm.max_scroll.get());
                }
            }
            Some(ActionId::JumpFirst) => {
                if let Some(confirm) = self.permission_rule_confirm.as_mut() {
                    confirm.scroll = 0;
                }
            }
            Some(ActionId::JumpLast) => {
                if let Some(confirm) = self.permission_rule_confirm.as_mut() {
                    confirm.scroll = confirm.max_scroll.get();
                }
            }
            Some(ActionId::Confirm) => {
                let Some(confirm) = self.permission_rule_confirm.as_ref() else {
                    return;
                };
                let current_revision = self
                    .config
                    .permissions
                    .snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.revision);
                let editor_matches = self.permission_editor.as_ref().is_some_and(|editor| {
                    editor.epoch == confirm.epoch
                        && editor.expected_revision == confirm.expected_revision
                        && editor.mode == confirm.mode
                });
                if !editor_matches || current_revision != Some(confirm.expected_revision) {
                    self.permission_rule_confirm = None;
                    if let Some(editor) = self.permission_editor.as_mut() {
                        editor.error = Some(
                            "Global allow confirmation expired; policy is refreshing. Review the draft and confirm again."
                                .to_string(),
                        );
                        editor.refresh_revision_on_load = true;
                    }
                    self.load_permission_policy();
                    return;
                }
                let epoch = confirm.epoch;
                let mode = confirm.mode.clone();
                let expected_revision = confirm.expected_revision;
                let rule = confirm.rule.clone();
                let submitted =
                    self.submit_permission_rule_request(epoch, mode, expected_revision, rule);
                if let Some(confirm) = self.permission_rule_confirm.as_mut() {
                    confirm.submitting = submitted;
                    confirm.error = (!submitted)
                        .then(|| "TUI event loop is unavailable; nothing was sent".to_string());
                }
            }
            _ => {}
        }
    }

    fn handle_permission_delete_confirm_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::PermissionDeleteConfirm, key);
        let Some(confirm) = self.permission_delete.as_mut() else {
            return;
        };
        if confirm.submitting {
            return;
        }
        match action {
            Some(ActionId::Reject) => self.permission_delete = None,
            Some(ActionId::Confirm) => {
                let Some(tx) = self.event_tx.clone() else {
                    return;
                };
                let client = self.client.clone();
                let rule_id = confirm.rule_id.clone();
                let expected_revision = confirm.expected_revision;
                confirm.submitting = true;
                confirm.error = None;
                tokio::spawn(async move {
                    let result = client
                        .delete_permission_rule(&rule_id, expected_revision)
                        .await;
                    let _ = tx.send(AppEvent::PermissionRuleDeleted { rule_id, result });
                });
            }
            _ => {}
        }
    }

    fn begin_permission_mode_toggle(&mut self) {
        let Some(session_id) = self.chat.session_id.clone() else {
            self.notify(
                NoticeLevel::Warn,
                "Open an existing session before changing its permission mode",
            );
            return;
        };
        self.permission_mode_epoch = self.permission_mode_epoch.wrapping_add(1);
        self.fetch_permission_mode(session_id);
    }

    fn invalidate_permission_mode_context(&mut self) {
        self.permission_mode_epoch = self.permission_mode_epoch.wrapping_add(1);
        self.permission_mode_confirm = None;
    }

    fn fetch_permission_mode(&mut self, session_id: String) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let epoch = self.permission_mode_epoch;
        let client = self.client.clone();
        self.status_message = "Loading current session permission mode...".to_string();
        tokio::spawn(async move {
            let result = client
                .get_session_versioned(&session_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::PermissionModeLoaded {
                epoch,
                session_id,
                result,
            });
        });
    }

    fn handle_permission_mode_confirm_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::PermissionModeConfirm, key);
        if self
            .permission_mode_confirm
            .as_ref()
            .is_some_and(|confirm| {
                self.chat.session_id.as_deref() != Some(confirm.session_id.as_str())
                    || confirm.epoch != self.permission_mode_epoch
            })
        {
            self.invalidate_permission_mode_context();
            self.notify(
                NoticeLevel::Warn,
                "Permission-mode confirmation expired after the session changed",
            );
            return;
        }
        let Some(confirm) = self.permission_mode_confirm.as_mut() else {
            return;
        };
        if confirm.submitting {
            return;
        }
        match action {
            Some(ActionId::Reject) => self.permission_mode_confirm = None,
            Some(ActionId::Refresh) => {
                let session_id = confirm.session_id.clone();
                self.permission_mode_epoch = self.permission_mode_epoch.wrapping_add(1);
                self.permission_mode_confirm = None;
                self.fetch_permission_mode(session_id);
            }
            Some(ActionId::Confirm) => {
                let Some(tx) = self.event_tx.clone() else {
                    return;
                };
                let client = self.client.clone();
                let epoch = confirm.epoch;
                let session_id = confirm.session_id.clone();
                let expected_version = confirm.metadata_version;
                let target = confirm.to;
                confirm.submitting = true;
                confirm.error = None;
                tokio::spawn(async move {
                    let result = client
                        .patch_session_permission_mode(&session_id, expected_version, target)
                        .await;
                    let _ = tx.send(AppEvent::PermissionModePatched {
                        epoch,
                        session_id,
                        result,
                    });
                });
            }
            _ => {}
        }
    }

    // ── Task and plan progress (Leader+T) ──

    fn open_task_plan(&mut self) {
        let Some(session_id) = self.chat.session_id.clone() else {
            self.status_message =
                "Start or open a session before inspecting task progress".to_string();
            return;
        };
        self.task_plan = Some(TaskPlanOverlayState::default());
        self.refresh_task_plan_snapshot(session_id);
    }

    fn close_task_plan(&mut self) {
        self.task_plan = None;
    }

    fn cancel_task_plan_refresh(&mut self) {
        self.task_plan_epoch = self.task_plan_epoch.wrapping_add(1);
        if let Some(task) = self.task_plan_task.take() {
            task.abort();
        }
    }

    fn refresh_task_plan_snapshot(&mut self, session_id: String) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        self.cancel_task_plan_refresh();
        self.task_plan_epoch = self.task_plan_epoch.wrapping_add(1).max(1);
        let epoch = self.task_plan_epoch;
        let plan_revision = self.chat.run_status.plan_revision;
        self.chat.task_progress.begin_refresh(&session_id);
        let Some(tx) = self.event_tx.clone() else {
            self.chat.task_progress.fail_refresh(
                &session_id,
                "Task refresh is not attached to the event loop".to_string(),
            );
            return;
        };
        let client = self.client.clone();
        self.task_plan_task = Some(tokio::spawn(async move {
            let (tasks, summary) = tokio::join!(
                client.get_task_list(&session_id),
                client.get_session(&session_id)
            );
            let result = match (tasks, summary) {
                (Ok(tasks), Ok(summary)) => Ok((tasks, summary.plan_mode)),
                (Err(error), _) => Err(error.to_string()),
                (_, Err(error)) => Err(error.to_string()),
            };
            let _ = tx.send(AppEvent::TaskPlanSnapshotLoaded {
                epoch,
                session_id,
                plan_revision,
                result,
            });
        }));
    }

    fn handle_task_plan_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::TaskPlan, key);
        let item_count = self.chat.task_progress.ordered_items().len();
        match action {
            Some(ActionId::NavigateUp) => {
                if let Some(overlay) = self.task_plan.as_mut() {
                    if overlay.pane == TaskPlanPane::Tasks {
                        overlay.move_selection(-1, item_count);
                    } else {
                        overlay.detail_scroll = overlay.detail_scroll.saturating_sub(1);
                    }
                }
            }
            Some(ActionId::NavigateDown) => {
                if let Some(overlay) = self.task_plan.as_mut() {
                    if overlay.pane == TaskPlanPane::Tasks {
                        overlay.move_selection(1, item_count);
                    } else {
                        overlay.detail_scroll = overlay.detail_scroll.saturating_add(1);
                    }
                }
            }
            Some(ActionId::PageUp) => {
                if let Some(overlay) = self.task_plan.as_mut() {
                    if overlay.pane == TaskPlanPane::Tasks {
                        overlay.move_selection(-8, item_count);
                    } else {
                        overlay.detail_scroll = overlay.detail_scroll.saturating_sub(8);
                    }
                }
            }
            Some(ActionId::PageDown) => {
                if let Some(overlay) = self.task_plan.as_mut() {
                    if overlay.pane == TaskPlanPane::Tasks {
                        overlay.move_selection(8, item_count);
                    } else {
                        overlay.detail_scroll = overlay.detail_scroll.saturating_add(8);
                    }
                }
            }
            Some(ActionId::JumpFirst) => {
                if let Some(overlay) = self.task_plan.as_mut() {
                    overlay.selected = 0;
                    overlay.detail_scroll = 0;
                }
            }
            Some(ActionId::JumpLast) => {
                if let Some(overlay) = self.task_plan.as_mut() {
                    if overlay.pane == TaskPlanPane::Tasks {
                        overlay.selected = item_count.saturating_sub(1);
                    } else {
                        overlay.detail_scroll = usize::MAX / 2;
                    }
                }
            }
            Some(ActionId::ToggleInspectorPane) => {
                if let Some(overlay) = self.task_plan.as_mut() {
                    overlay.toggle_pane();
                }
            }
            Some(ActionId::Refresh) => {
                if let Some(session_id) = self.chat.session_id.clone() {
                    self.refresh_task_plan_snapshot(session_id);
                }
            }
            Some(ActionId::Cancel) => self.close_task_plan(),
            _ => {}
        }
    }

    // ── Persistent child-session tree (Leader+A) ──

    fn open_subagent_tree(&mut self) {
        let Some(active_session_id) = self.chat.session_id.clone() else {
            self.status_message =
                "Start or open a session before inspecting sub-agents".to_string();
            return;
        };
        if self.event_tx.is_none() {
            self.status_message = "Sub-agent tree is not attached to the event loop".to_string();
            return;
        }
        if let Some(task) = self.subagent_tree_task.take() {
            task.abort();
        }
        self.subagent_tree_epoch = self.subagent_tree_epoch.wrapping_add(1).max(1);
        let epoch = self.subagent_tree_epoch;
        self.subagent_tree = Some(SubagentTreeState::new(epoch, active_session_id.clone()));
        self.sync_subagent_tree_permissions();
        self.load_subagent_tree_root(epoch, active_session_id);
    }

    fn close_subagent_tree(&mut self) {
        if let Some(task) = self.subagent_tree_task.take() {
            task.abort();
        }
        self.subagent_tree = None;
    }

    fn reload_subagent_tree(&mut self) {
        let Some(active_session_id) = self
            .subagent_tree
            .as_ref()
            .map(|tree| tree.active_session_id.clone())
        else {
            return;
        };
        if let Some(task) = self.subagent_tree_task.take() {
            task.abort();
        }
        self.subagent_tree_epoch = self.subagent_tree_epoch.wrapping_add(1).max(1);
        let epoch = self.subagent_tree_epoch;
        self.subagent_tree = Some(SubagentTreeState::new(epoch, active_session_id.clone()));
        self.sync_subagent_tree_permissions();
        self.load_subagent_tree_root(epoch, active_session_id);
    }

    fn load_subagent_tree_root(&mut self, epoch: u64, active_session_id: String) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        self.subagent_tree_task = Some(tokio::spawn(async move {
            let result = client
                .get_session_tree(&active_session_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::SubagentTreeRootLoaded {
                epoch,
                active_session_id,
                result,
            });
        }));
    }

    fn load_subagent_tree_page(&mut self, epoch: u64, offset: usize) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let Some(tree) = self
            .subagent_tree
            .as_mut()
            .filter(|tree| tree.epoch == epoch)
        else {
            return;
        };
        if tree.scanned >= MAX_SUBAGENT_TREE_SESSIONS {
            tree.capped = tree.scanned < tree.total;
            tree.loading_page = false;
            return;
        }
        tree.loading_page = true;
        let limit = (tree.page_limit > 0).then_some(tree.page_limit);
        let client = self.client.clone();
        self.subagent_tree_task = Some(tokio::spawn(async move {
            let result = client
                .list_session_tree(limit, (offset > 0).then_some(offset))
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::SubagentTreePageLoaded {
                epoch,
                offset,
                result,
            });
        }));
    }

    fn sync_subagent_tree_permissions(&mut self) {
        let pending = self
            .pending_child_approvals
            .iter()
            .filter(|queued| queued.record.state == ChildApprovalState::Pending)
            .map(|queued| {
                (
                    queued.record.parent_session_id.clone(),
                    queued.record.child_session_id.clone(),
                )
            })
            .collect::<Vec<_>>();
        if let Some(tree) = self.subagent_tree.as_mut() {
            tree.sync_pending_permissions(
                pending
                    .iter()
                    .map(|(parent, child)| (parent.as_str(), child.as_str())),
            );
        }
    }

    fn focus_child_approval(&mut self, child_session_id: &str) -> bool {
        let active_matches = self.pending_question.as_ref().is_some_and(|question| {
            matches!(
                &question.kind,
                ActiveQuestionKind::ChildApproval(child)
                    if child.child_session_id == child_session_id
            )
        });
        if active_matches {
            return true;
        }
        let dismissed_matches = self.dismissed_question.as_ref().is_some_and(|question| {
            matches!(
                &question.kind,
                ActiveQuestionKind::ChildApproval(child)
                    if child.child_session_id == child_session_id
            )
        });
        if dismissed_matches {
            self.pending_question = self.dismissed_question.take();
            self.status_message = format!("Child {child_session_id} approval reopened");
            return true;
        }
        let Some(index) = self.pending_child_approvals.iter().position(|queued| {
            queued.record.child_session_id == child_session_id
                && queued.record.state == ChildApprovalState::Pending
        }) else {
            return false;
        };
        let Some(queued) = self.pending_child_approvals.remove(index) else {
            return false;
        };
        self.pending_child_approvals.push_front(queued);
        self.show_next_child_approval();
        self.pending_question.is_some()
    }

    fn open_selected_subagent_session(&mut self) {
        let selected = self
            .subagent_tree
            .as_ref()
            .and_then(SubagentTreeState::selected_id)
            .map(str::to_string);
        let Some(session_id) = selected else {
            return;
        };
        self.open_subagent_session(session_id);
    }

    fn open_subagent_session(&mut self, session_id: String) {
        let already_active = self.chat.session_id.as_deref() == Some(session_id.as_str());
        self.close_subagent_tree();
        if already_active {
            self.status_message = "Already viewing the selected session".to_string();
        } else {
            self.resume_session(session_id);
        }
    }

    fn open_selected_subagent_pending(&mut self) {
        let selected = self.subagent_tree.as_ref().and_then(|tree| {
            tree.selected_node().map(|node| {
                (
                    node.summary.id.clone(),
                    node.status(),
                    node.summary.has_pending_question,
                )
            })
        });
        let Some((session_id, status, has_pending_question)) = selected else {
            return;
        };
        if !status.is_pending() {
            if let Some(tree) = self.subagent_tree.as_mut() {
                tree.error = Some("The selected session has no pending request".to_string());
            }
            return;
        }
        self.close_subagent_tree();
        match status {
            SubagentTreeStatus::WaitingForPermission => {
                if !self.focus_child_approval(&session_id) {
                    if self.chat.session_id.as_deref() == Some(session_id.as_str()) {
                        self.reopen_pending_question();
                    } else if has_pending_question {
                        self.resume_session(session_id);
                    } else if let Some(parent_session_id) = self.chat.session_id.clone() {
                        self.refresh_child_approvals(parent_session_id);
                        self.status_message = format!(
                            "Refreshing the exact pending permission for child {session_id}"
                        );
                    }
                }
            }
            SubagentTreeStatus::WaitingForInput => {
                if self.chat.session_id.as_deref() == Some(session_id.as_str()) {
                    self.reopen_pending_question();
                } else {
                    self.resume_session(session_id);
                }
            }
            _ => unreachable!("pending status checked above"),
        }
    }

    fn handle_subagent_tree_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SubagentTree, key);
        match action {
            Some(ActionId::NavigateUp) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.move_selection(-1);
                }
            }
            Some(ActionId::NavigateDown) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.move_selection(1);
                }
            }
            Some(ActionId::PageUp) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.move_selection(-8);
                }
            }
            Some(ActionId::PageDown) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.move_selection(8);
                }
            }
            Some(ActionId::JumpFirst) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.select_first();
                }
            }
            Some(ActionId::JumpLast) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.select_last();
                }
            }
            Some(ActionId::ExpandTreeNode) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.expand_or_descend();
                }
            }
            Some(ActionId::CollapseTreeNode) => {
                if let Some(tree) = self.subagent_tree.as_mut() {
                    tree.collapse_or_ascend();
                }
            }
            Some(ActionId::Activate) => self.open_selected_subagent_session(),
            Some(ActionId::OpenPendingRequest) => self.open_selected_subagent_pending(),
            Some(ActionId::Refresh) => self.reload_subagent_tree(),
            Some(ActionId::Cancel) => self.close_subagent_tree(),
            _ => {}
        }
    }

    // ── Contextual session picker (Ctrl+P) ──

    fn open_session_picker(&mut self) {
        self.picker_epoch = self.picker_epoch.wrapping_add(1);
        let epoch = self.picker_epoch;
        self.session_picker = Some(SessionPicker {
            epoch,
            sessions: Vec::new(),
            visible: Vec::new(),
            query: String::new(),
            selected: 0,
            selection_touched: false,
            loading: true,
            error: None,
            total: 0,
            page_limit: 0,
            next_offset: None,
            mode: SessionPickerMode::Browse,
            session_rows: SessionRows::default(),
        });
        self.load_session_picker_page(epoch, 0);
    }

    fn close_session_picker(&mut self) {
        if let Some(task) = self.session_picker_task.take() {
            task.abort();
        }
        self.session_picker = None;
    }

    /// Give every page or mutation request its own generation. Aborting a
    /// Tokio task is best-effort: its event may already be queued, so changing
    /// the epoch is what prevents an old response from satisfying a later
    /// rename or pin operation for the same session.
    fn advance_session_picker_epoch(&mut self) -> Option<u64> {
        if let Some(task) = self.session_picker_task.take() {
            task.abort();
        }
        self.picker_epoch = self.picker_epoch.wrapping_add(1);
        let picker = self.session_picker.as_mut()?;
        picker.epoch = self.picker_epoch;
        Some(self.picker_epoch)
    }

    fn reload_session_picker(&mut self) {
        let Some(picker) = self.session_picker.as_mut() else {
            return;
        };
        if let Some(task) = self.session_picker_task.take() {
            task.abort();
        }
        self.picker_epoch = self.picker_epoch.wrapping_add(1);
        picker.epoch = self.picker_epoch;
        picker.sessions.clear();
        picker.visible.clear();
        picker.selected = 0;
        picker.selection_touched = false;
        picker.loading = true;
        picker.error = None;
        picker.total = 0;
        picker.page_limit = 0;
        picker.next_offset = None;
        picker.mode = SessionPickerMode::Browse;
        self.load_session_picker_page(self.picker_epoch, 0);
    }

    fn load_session_picker_page(&mut self, epoch: u64, offset: usize) {
        let Some(tx) = self.event_tx.clone() else {
            if let Some(picker) = self.session_picker.as_mut() {
                picker.loading = false;
                picker.error = Some("Session picker is not attached to an event loop".to_string());
            }
            return;
        };
        let Some(picker) = self
            .session_picker
            .as_mut()
            .filter(|picker| picker.epoch == epoch)
        else {
            return;
        };
        picker.loading = true;
        let limit = (picker.page_limit > 0).then_some(picker.page_limit);
        let observation_epoch = self.next_summary_observation_epoch();
        let client = self.client.clone();
        self.session_picker_task = Some(tokio::spawn(async move {
            let result = client
                .list_sessions(limit, (offset > 0).then_some(offset))
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::SessionPickerPageLoaded {
                epoch,
                offset,
                observation_epoch,
                result,
            });
        }));
    }

    fn load_next_session_picker_page(&mut self) {
        if self.session_picker_task.is_some() {
            return;
        }
        let Some((epoch, offset)) = self
            .session_picker
            .as_ref()
            .and_then(|picker| picker.next_offset.map(|offset| (picker.epoch, offset)))
        else {
            return;
        };
        self.load_session_picker_page(epoch, offset);
    }

    async fn handle_session_picker_key(&mut self, key: KeyEvent) -> Result<()> {
        let mode = self
            .session_picker
            .as_ref()
            .map(|picker| match picker.mode {
                SessionPickerMode::Browse => 0,
                SessionPickerMode::Rename { .. } => 1,
                SessionPickerMode::Pinning { .. } => 2,
            });
        match mode {
            Some(0) => self.handle_session_picker_browse_key(key),
            Some(1) => self.handle_session_picker_rename_key(key),
            Some(2) => self.handle_session_picker_pinning_key(key),
            _ => {}
        }
        Ok(())
    }

    fn handle_session_picker_browse_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SessionPickerBrowse, key);
        match action {
            Some(ActionId::Refresh) => self.reload_session_picker(),
            Some(ActionId::ClearInput) => {
                if let Some(picker) = self.session_picker.as_mut() {
                    let preserve = picker.selected_session().map(|s| s.id.clone());
                    picker.query.clear();
                    picker.selection_touched = true;
                    picker.refresh_filter(preserve);
                }
            }
            Some(ActionId::DeleteSelection) => {
                if let Some(session) = self
                    .session_picker
                    .as_ref()
                    .and_then(SessionPicker::selected_session)
                {
                    self.pending_delete = Some((session.id.clone(), session.title.clone()));
                }
            }
            Some(ActionId::NavigateUp) => {
                if let Some(picker) = self.session_picker.as_mut() {
                    picker.selected = picker.selected.saturating_sub(1);
                    picker.selection_touched = true;
                }
            }
            Some(ActionId::NavigateDown) => {
                let load_more = if let Some(picker) = self.session_picker.as_mut() {
                    picker.selection_touched = true;
                    if picker.selected + 1 < picker.visible.len() {
                        picker.selected += 1;
                        false
                    } else {
                        picker.next_offset.is_some()
                    }
                } else {
                    false
                };
                if load_more {
                    self.load_next_session_picker_page();
                }
            }
            Some(ActionId::LoadMore) => self.load_next_session_picker_page(),
            Some(ActionId::Activate) => {
                let session_id = self
                    .session_picker
                    .as_ref()
                    .and_then(SessionPicker::selected_session)
                    .map(|session| session.id.clone());
                if let Some(session_id) = session_id {
                    self.close_session_picker();
                    self.resume_session(session_id);
                }
            }
            Some(ActionId::RenameSession) => self.begin_session_rename(),
            Some(ActionId::ToggleSessionPin) => self.begin_session_pin_toggle(),
            Some(ActionId::Cancel) => self.close_session_picker(),
            Some(ActionId::Backspace) => {
                if let Some(picker) = self.session_picker.as_mut() {
                    let preserve = picker.selected_session().map(|s| s.id.clone());
                    picker.query.pop();
                    picker.selection_touched = true;
                    picker.refresh_filter(preserve);
                }
            }
            None => {
                if let Some(character) = text_character(key) {
                    if let Some(picker) = self.session_picker.as_mut() {
                        let preserve = picker.selected_session().map(|s| s.id.clone());
                        picker.query.push(character);
                        picker.selection_touched = true;
                        picker.refresh_filter(preserve);
                    }
                    if self.session_picker.as_ref().is_some_and(|picker| {
                        !picker.query.is_empty() && picker.next_offset.is_some()
                    }) {
                        self.load_next_session_picker_page();
                    }
                }
            }
            Some(_) => {}
        }
    }

    fn begin_session_rename(&mut self) {
        let Some((session_id, draft)) = self.session_picker.as_ref().and_then(|picker| {
            picker
                .selected_session()
                .map(|session| (session.id.clone(), session.title.clone()))
        }) else {
            return;
        };
        let Some(epoch) = self.advance_session_picker_epoch() else {
            return;
        };
        if let Some(picker) = self.session_picker.as_mut() {
            picker.mode = SessionPickerMode::Rename {
                session_id: session_id.clone(),
                base_title: draft.clone(),
                draft,
                draft_dirty: false,
                metadata_version: None,
                loading_version: true,
                submitting: false,
                error: None,
            };
        }
        self.spawn_session_picker_version_load(epoch, session_id, SessionPickerIntent::Rename);
    }

    fn begin_session_pin_toggle(&mut self) {
        let Some((session_id, target)) = self.session_picker.as_ref().and_then(|picker| {
            picker
                .selected_session()
                .map(|session| (session.id.clone(), !session.pinned))
        }) else {
            return;
        };
        let Some(epoch) = self.advance_session_picker_epoch() else {
            return;
        };
        if let Some(picker) = self.session_picker.as_mut() {
            picker.mode = SessionPickerMode::Pinning {
                session_id: session_id.clone(),
                target,
                loading_version: true,
                submitting: false,
                error: None,
            };
        }
        self.spawn_session_picker_version_load(epoch, session_id, SessionPickerIntent::Pin(target));
    }

    fn handle_session_picker_rename_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SessionPickerRename, key);
        let mut retry = None;
        let mut submit = None;
        let mut cancel = false;
        let Some(picker) = self.session_picker.as_mut() else {
            return;
        };
        let SessionPickerMode::Rename {
            session_id,
            draft,
            draft_dirty,
            metadata_version,
            loading_version,
            submitting,
            error,
            ..
        } = &mut picker.mode
        else {
            return;
        };

        if action == Some(ActionId::Refresh) {
            if !*submitting {
                *metadata_version = None;
                *loading_version = true;
                *error = None;
                retry = Some((picker.epoch, session_id.clone()));
            }
        } else if *submitting {
            return;
        } else {
            match action {
                Some(ActionId::Activate) if !draft.trim().is_empty() => {
                    if let Some(version) = *metadata_version {
                        *submitting = true;
                        *error = None;
                        submit = Some((
                            picker.epoch,
                            session_id.clone(),
                            version,
                            draft.trim().to_string(),
                        ));
                    } else if !*loading_version {
                        *error = Some("No current version — use Refresh to retry".to_string());
                    }
                }
                Some(ActionId::Cancel) => cancel = true,
                Some(ActionId::Backspace) => {
                    draft.pop();
                    *draft_dirty = true;
                    *error = None;
                }
                None => {
                    if let Some(character) = text_character(key) {
                        draft.push(character);
                        *draft_dirty = true;
                        *error = None;
                    }
                }
                _ => {}
            }
        }

        if cancel {
            self.advance_session_picker_epoch();
            if let Some(picker) = self.session_picker.as_mut() {
                picker.mode = SessionPickerMode::Browse;
            }
        } else if let Some((epoch, session_id)) = retry {
            let epoch = self.advance_session_picker_epoch().unwrap_or(epoch);
            self.spawn_session_picker_version_load(epoch, session_id, SessionPickerIntent::Rename);
        } else if let Some((epoch, session_id, version, title)) = submit {
            self.spawn_session_picker_patch(
                epoch,
                session_id,
                version,
                SessionPickerIntent::Rename,
                PatchSessionMetadataRequest {
                    title: Some(title),
                    pinned: None,
                },
            );
        }
    }

    fn handle_session_picker_pinning_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SessionPickerPinning, key);
        let mut retry = None;
        let mut cancel = false;
        let Some(picker) = self.session_picker.as_mut() else {
            return;
        };
        let SessionPickerMode::Pinning {
            session_id,
            target,
            loading_version,
            submitting,
            error,
        } = &mut picker.mode
        else {
            return;
        };
        if action == Some(ActionId::Refresh) {
            if !*submitting {
                *loading_version = true;
                *error = None;
                retry = Some((picker.epoch, session_id.clone(), *target));
            }
        } else if action == Some(ActionId::Cancel) && !*submitting {
            cancel = true;
        }

        if cancel {
            self.advance_session_picker_epoch();
            if let Some(picker) = self.session_picker.as_mut() {
                picker.mode = SessionPickerMode::Browse;
            }
        } else if let Some((epoch, session_id, target)) = retry {
            let epoch = self.advance_session_picker_epoch().unwrap_or(epoch);
            self.spawn_session_picker_version_load(
                epoch,
                session_id,
                SessionPickerIntent::Pin(target),
            );
        }
    }

    fn spawn_session_picker_version_load(
        &mut self,
        epoch: u64,
        session_id: String,
        intent: SessionPickerIntent,
    ) {
        if let Some(task) = self.session_picker_task.take() {
            task.abort();
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        self.session_picker_task = Some(tokio::spawn(async move {
            let result = client
                .get_session_versioned(&session_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::SessionPickerVersionLoaded {
                epoch,
                session_id,
                intent,
                result,
            });
        }));
    }

    fn spawn_session_picker_patch(
        &mut self,
        epoch: u64,
        session_id: String,
        expected_version: u64,
        intent: SessionPickerIntent,
        patch: PatchSessionMetadataRequest,
    ) {
        if let Some(task) = self.session_picker_task.take() {
            task.abort();
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        self.session_picker_task = Some(tokio::spawn(async move {
            let result = client
                .patch_session_metadata(&session_id, expected_version, &patch)
                .await;
            let _ = tx.send(AppEvent::SessionPickerPatched {
                epoch,
                session_id,
                intent,
                result,
            });
        }));
    }

    // ── Discoverable command palette (Ctrl+K or leading slash) ──

    fn open_command_palette(&mut self, trigger: CommandPaletteTrigger) {
        if let Some(task) = self.command_palette_task.take() {
            task.abort();
        }
        self.command_palette_epoch = self.command_palette_epoch.wrapping_add(1);
        let epoch = self.command_palette_epoch;
        let mut palette = CommandPalette {
            epoch,
            session_id: self.chat.session_id.clone(),
            trigger,
            input: String::new(),
            entries: builtin_command_palette_entries(),
            visible: Vec::new(),
            selected: 0,
            loading: true,
            resolving: false,
            resolving_key: None,
            error: None,
            original_composer: ComposerSnapshot::capture(&self.chat),
            hitboxes: RefCell::new(Vec::new()),
            mouse_pressed_item: None,
        };
        palette.refresh_filter(None);
        self.help_visible = false;
        self.notifications_visible = false;
        self.command_palette = Some(palette);
        self.load_command_catalog(epoch);
    }

    fn load_command_catalog(&mut self, epoch: u64) {
        if let Some(task) = self.command_palette_task.take() {
            task.abort();
        }
        let Some(session_id) = self
            .command_palette
            .as_ref()
            .filter(|palette| palette.epoch == epoch)
            .map(|palette| palette.session_id.clone())
        else {
            return;
        };
        let Some(tx) = self.event_tx.clone() else {
            if let Some(palette) = self.command_palette.as_mut() {
                palette.loading = false;
                palette.error = Some(
                    "Command palette is not attached to an event loop; built-ins remain available"
                        .to_string(),
                );
            }
            return;
        };
        if let Some(palette) = self.command_palette.as_mut() {
            palette.loading = true;
            palette.error = None;
        }
        let client = self.client.clone();
        self.command_palette_task = Some(tokio::spawn(async move {
            let result = client
                .list_commands(session_id.as_deref())
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::CommandCatalogLoaded {
                epoch,
                session_id,
                result,
            });
        }));
    }

    fn reload_command_catalog(&mut self) {
        if let Some(task) = self.command_palette_task.take() {
            task.abort();
        }
        let preserve_key = self
            .command_palette
            .as_ref()
            .and_then(CommandPalette::selected_entry)
            .map(CommandPaletteEntry::key);
        self.command_palette_epoch = self.command_palette_epoch.wrapping_add(1);
        let epoch = self.command_palette_epoch;
        let Some(palette) = self.command_palette.as_mut() else {
            return;
        };
        palette.epoch = epoch;
        palette.loading = true;
        palette.resolving = false;
        palette.resolving_key = None;
        palette.error = None;
        palette.mouse_pressed_item = None;
        palette.refresh_filter(preserve_key);
        self.load_command_catalog(epoch);
    }

    /// A palette opened before a newly-created Session receives its id must
    /// not install the global catalog into that Session context. Keep the
    /// built-ins and query visible while starting a fresh scoped request.
    fn rebind_command_palette_to_active_session(&mut self) {
        let current_session = self.chat.session_id.clone();
        let changed = self
            .command_palette
            .as_ref()
            .is_some_and(|palette| palette.session_id != current_session);
        if !changed {
            return;
        }
        if let Some(task) = self.command_palette_task.take() {
            task.abort();
        }
        let preserve_key = self
            .command_palette
            .as_ref()
            .and_then(CommandPalette::selected_entry)
            .filter(|entry| matches!(entry, CommandPaletteEntry::Builtin(_)))
            .map(CommandPaletteEntry::key);
        self.command_palette_epoch = self.command_palette_epoch.wrapping_add(1);
        let epoch = self.command_palette_epoch;
        let Some(palette) = self.command_palette.as_mut() else {
            return;
        };
        palette.epoch = epoch;
        palette.session_id = current_session;
        palette.entries = builtin_command_palette_entries();
        palette.loading = true;
        palette.resolving = false;
        palette.resolving_key = None;
        palette.error = None;
        palette.mouse_pressed_item = None;
        palette.refresh_filter(preserve_key);
        self.load_command_catalog(epoch);
    }

    fn close_command_palette(&mut self) {
        if let Some(task) = self.command_palette_task.take() {
            task.abort();
        }
        self.command_palette_epoch = self.command_palette_epoch.wrapping_add(1);
        self.command_palette = None;
    }

    fn handle_command_palette_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::CommandPalette, key);
        let resolving = self
            .command_palette
            .as_ref()
            .is_some_and(|palette| palette.resolving);
        if resolving {
            if action == Some(ActionId::Cancel) {
                self.close_command_palette();
            }
            return;
        }

        match action {
            Some(ActionId::Cancel) => self.close_command_palette(),
            Some(ActionId::ClearInput) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    let preserve = palette.selected_entry().map(CommandPaletteEntry::key);
                    palette.input.clear();
                    palette.error = None;
                    palette.refresh_filter(preserve);
                }
            }
            Some(ActionId::Refresh) => {
                if self
                    .command_palette
                    .as_ref()
                    .is_some_and(|palette| !palette.loading)
                {
                    self.reload_command_catalog();
                }
            }
            Some(ActionId::NavigateUp) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    palette.selected = palette.selected.saturating_sub(1);
                    palette.error = None;
                }
            }
            Some(ActionId::NavigateDown) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    if palette.selected + 1 < palette.visible.len() {
                        palette.selected += 1;
                    }
                    palette.error = None;
                }
            }
            Some(ActionId::PageUp) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    palette.selected = palette.selected.saturating_sub(8);
                    palette.error = None;
                }
            }
            Some(ActionId::PageDown) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    palette.selected = palette
                        .selected
                        .saturating_add(8)
                        .min(palette.visible.len().saturating_sub(1));
                    palette.error = None;
                }
            }
            Some(ActionId::JumpFirst) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    palette.selected = 0;
                    palette.error = None;
                }
            }
            Some(ActionId::JumpLast) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    palette.selected = palette.visible.len().saturating_sub(1);
                    palette.error = None;
                }
            }
            Some(ActionId::Activate) => self.activate_command_palette_selection(),
            Some(ActionId::Backspace) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    let preserve = palette.selected_entry().map(CommandPaletteEntry::key);
                    palette.input.pop();
                    palette.error = None;
                    palette.refresh_filter(preserve);
                }
            }
            None => {
                if let Some(character) = text_character(key) {
                    if let Some(palette) = self.command_palette.as_mut() {
                        let preserve = palette.selected_entry().map(CommandPaletteEntry::key);
                        palette.input.push(character);
                        palette.error = None;
                        palette.refresh_filter(preserve);
                    }
                }
            }
            Some(_) => {}
        }
    }

    pub(crate) fn command_palette_disabled_reason(
        &self,
        entry: &CommandPaletteEntry,
    ) -> Option<&'static str> {
        match entry {
            CommandPaletteEntry::Builtin(action) => self.action_disabled_reason(*action),
            CommandPaletteEntry::Server(_) if self.chat.streaming => {
                Some("Unavailable while an agent run is active")
            }
            CommandPaletteEntry::Server(_) if self.opening_session_id.is_some() => {
                Some("Composer commands are unavailable while a session is resuming")
            }
            CommandPaletteEntry::Server(_)
                if self.chat.session_id.as_ref().is_some_and(|session_id| {
                    self.deleting_session_id.as_deref() == Some(session_id.as_str())
                }) =>
            {
                Some("Composer commands are unavailable while the session is being deleted")
            }
            CommandPaletteEntry::Server(command)
                if !matches!(
                    command.command_type.to_ascii_lowercase().as_str(),
                    "prompt" | "workflow" | "skill" | "mcp"
                ) =>
            {
                Some("Unsupported server command type")
            }
            _ => None,
        }
    }

    fn activate_command_palette_selection(&mut self) {
        if let Some(palette) = self.command_palette.as_mut().filter(|palette| {
            palette.trigger == CommandPaletteTrigger::Slash
                && palette.search_query().eq_ignore_ascii_case("loop")
        }) {
            if !palette.original_composer.still_matches(&self.chat) {
                palette.error = Some("Composer changed while selecting; draft preserved".into());
                return;
            }
            let draft = format!("/{}", palette.input.trim());
            self.install_command_draft(draft);
            self.close_command_palette();
            let send = self.action_key_phrase(ActionContext::Chat, ActionId::SendMessage, "sends");
            self.status_message = format!("Loop command inserted · {send}");
            return;
        }
        let Some(entry) = self
            .command_palette
            .as_ref()
            .and_then(CommandPalette::selected_entry)
            .cloned()
        else {
            if let Some(palette) = self.command_palette.as_mut() {
                palette.error = Some(if palette.loading {
                    "Commands are still loading".to_string()
                } else {
                    "No command matches the current query".to_string()
                });
            }
            return;
        };

        if let Some(reason) = self.command_palette_disabled_reason(&entry) {
            if let Some(palette) = self.command_palette.as_mut() {
                palette.error = Some(reason.to_string());
            }
            return;
        }

        match entry {
            CommandPaletteEntry::Builtin(action) => self.run_builtin_palette_action(action),
            CommandPaletteEntry::Server(command) => {
                match command.command_type.to_ascii_lowercase().as_str() {
                    "prompt" | "workflow" => self.resolve_command_into_composer(*command),
                    "skill" | "mcp" => self.insert_slash_command(*command),
                    _ => {
                        if let Some(palette) = self.command_palette.as_mut() {
                            palette.error = Some("Unsupported server command type".to_string());
                        }
                    }
                }
            }
        }
    }

    fn run_builtin_palette_action(&mut self, action: ActionId) {
        self.close_command_palette();
        self.handle_global_action(action);
    }

    fn resolve_command_into_composer(&mut self, command: CommandItem) {
        let Some(tx) = self.event_tx.clone() else {
            if let Some(palette) = self.command_palette.as_mut() {
                palette.error = Some(
                    "Command resolution cannot run without the event loop; draft preserved"
                        .to_string(),
                );
            }
            return;
        };
        if let Some(task) = self.command_palette_task.take() {
            task.abort();
        }
        self.command_palette_epoch = self.command_palette_epoch.wrapping_add(1);
        let epoch = self.command_palette_epoch;
        let Some(palette) = self.command_palette.as_mut() else {
            return;
        };
        let session_id = palette.session_id.clone();
        let arguments = palette.arguments().to_string();
        let command_key = CommandPaletteEntry::Server(Box::new(command.clone())).key();
        palette.epoch = epoch;
        palette.resolving = true;
        palette.resolving_key = Some(command_key.clone());
        palette.error = None;
        let command_type = command.command_type.clone();
        let command_name = command.name.clone();
        let client = self.client.clone();
        self.command_palette_task = Some(tokio::spawn(async move {
            let result = client
                .get_command(
                    &command_type,
                    &command_name,
                    session_id.as_deref(),
                    (!arguments.is_empty()).then_some(arguments.as_str()),
                )
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::CommandResolved {
                epoch,
                session_id,
                command_key,
                result,
            });
        }));
    }

    fn insert_slash_command(&mut self, command: CommandItem) {
        let Some(palette) = self.command_palette.as_ref() else {
            return;
        };
        if !palette.original_composer.still_matches(&self.chat) {
            if let Some(palette) = self.command_palette.as_mut() {
                palette.error =
                    Some("Composer changed while selecting; draft was not replaced".to_string());
            }
            return;
        }
        let arguments = palette.arguments();
        let mut draft = format!("/{}", command.name.trim_start_matches('/'));
        if !arguments.is_empty() {
            draft.push(' ');
            draft.push_str(arguments);
        }
        self.install_command_draft(draft);
        self.set_tab(Tab::Chat);
        self.close_command_palette();
        let kind = match command.command_type.to_ascii_lowercase().as_str() {
            "skill" => "Skill",
            "mcp" => "MCP",
            _ => "Command",
        };
        let send = self.action_key_phrase(ActionContext::Chat, ActionId::SendMessage, "sends");
        self.status_message = format!("{kind} command inserted — review; {send}");
    }

    fn install_command_draft(&mut self, content: String) {
        let lines = if content.is_empty() {
            vec![String::new()]
        } else {
            content.split('\n').map(str::to_string).collect::<Vec<_>>()
        };
        let row = lines.len().saturating_sub(1).min(u16::MAX as usize) as u16;
        let column = lines
            .last()
            .map(|line| line.chars().count())
            .unwrap_or_default()
            .min(u16::MAX as usize) as u16;
        let mut textarea = TextArea::from(lines);
        textarea.set_placeholder_text(self.chat_placeholder());
        apply_textarea_palette(&mut textarea, self.theme);
        textarea.move_cursor(CursorMove::Jump(row, column));
        self.chat.textarea = textarea;
    }

    // ── Searchable model picker (Ctrl+O) ──

    fn open_model_picker(&mut self) {
        self.picker_epoch = self.picker_epoch.wrapping_add(1);
        let epoch = self.picker_epoch;
        self.model_picker = Some(ModelPicker {
            epoch,
            session_id: self.chat.session_id.clone(),
            metadata_version: None,
            models: Vec::new(),
            visible: Vec::new(),
            query: String::new(),
            selected: 0,
            reasoning_effort: self.chat.reasoning_effort,
            reasoning_touched: false,
            loading: true,
            applying: false,
            error: None,
            hitboxes: RefCell::new(Vec::new()),
            mouse_pressed: None,
        });
        self.load_model_catalog(epoch);
    }

    fn reload_model_catalog(&mut self) {
        if let Some(task) = self.model_picker_task.take() {
            task.abort();
        }
        self.picker_epoch = self.picker_epoch.wrapping_add(1);
        let Some(picker) = self.model_picker.as_mut() else {
            return;
        };
        picker.epoch = self.picker_epoch;
        self.load_model_catalog(self.picker_epoch);
    }

    fn load_model_catalog(&mut self, epoch: u64) {
        if let Some(task) = self.model_picker_task.take() {
            task.abort();
        }
        let Some(tx) = self.event_tx.clone() else {
            if let Some(picker) = self.model_picker.as_mut() {
                picker.loading = false;
                picker.error = Some("Model picker is not attached to an event loop".to_string());
            }
            return;
        };
        if let Some(picker) = self.model_picker.as_mut() {
            picker.loading = true;
            picker.error = None;
            picker.metadata_version = None;
            picker.mouse_pressed = None;
        }
        let client = self.client.clone();
        let session_id = self
            .model_picker
            .as_ref()
            .and_then(|picker| picker.session_id.clone());
        self.model_picker_task = Some(tokio::spawn(async move {
            let catalog = client.get_provider_catalog();
            let (result, session) = if let Some(id) = session_id.as_deref() {
                let session = client.get_session_versioned(id);
                let (catalog, session) = tokio::join!(catalog, session);
                (
                    catalog.map_err(|error| error.to_string()),
                    Some(session.map_err(|error| error.to_string())),
                )
            } else {
                (catalog.await.map_err(|error| error.to_string()), None)
            };
            let _ = tx.send(AppEvent::CatalogLoaded {
                epoch,
                session_id,
                result,
                session,
            });
        }));
    }

    fn close_model_picker(&mut self) {
        if let Some(task) = self.model_picker_task.take() {
            task.abort();
        }
        self.model_picker = None;
    }

    async fn handle_model_picker_key(&mut self, key: KeyEvent) -> Result<()> {
        let action = self.resolve_context_action(ActionContext::ModelPicker, key);
        let Some(picker) = self.model_picker.as_ref() else {
            return Ok(());
        };
        if picker.applying {
            return Ok(());
        }
        if action == Some(ActionId::ClearInput) {
            if let Some(picker) = self.model_picker.as_mut() {
                let preserve = picker.selected_model().map(model_key);
                picker.query.clear();
                picker.refresh_filter(preserve);
            }
            return Ok(());
        }

        match action {
            Some(ActionId::NavigateUp) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    picker.selected = picker.selected.saturating_sub(1);
                }
            }
            Some(ActionId::NavigateDown) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    if picker.selected + 1 < picker.visible.len() {
                        picker.selected += 1;
                    }
                }
            }
            Some(ActionId::PageUp) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    picker.selected = picker.selected.saturating_sub(8);
                }
            }
            Some(ActionId::PageDown) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    picker.selected = picker
                        .selected
                        .saturating_add(8)
                        .min(picker.visible.len().saturating_sub(1));
                }
            }
            Some(ActionId::JumpFirst) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    picker.selected = 0;
                }
            }
            Some(ActionId::JumpLast) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    picker.selected = picker.visible.len().saturating_sub(1);
                }
            }
            Some(ActionId::Activate) => {
                let model = self
                    .model_picker
                    .as_ref()
                    .and_then(ModelPicker::selected_model)
                    .cloned();
                if let Some(model) = model {
                    self.apply_model(model);
                }
            }
            Some(ActionId::PreviousReasoningEffort) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    picker.cycle_reasoning_effort(-1);
                }
            }
            Some(ActionId::NextReasoningEffort) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    picker.cycle_reasoning_effort(1);
                }
            }
            Some(ActionId::Cancel) => self.close_model_picker(),
            Some(ActionId::Backspace) => {
                if let Some(picker) = self.model_picker.as_mut() {
                    let preserve = picker.selected_model().map(model_key);
                    picker.query.pop();
                    picker.refresh_filter(preserve);
                }
            }
            Some(ActionId::Refresh) => {
                self.reload_model_catalog();
            }
            None => {
                if let Some(character) = text_character(key) {
                    if let Some(picker) = self.model_picker.as_mut() {
                        let preserve = picker.selected_model().map(model_key);
                        picker.query.push(character);
                        picker.refresh_filter(preserve);
                    }
                }
            }
            Some(_) => {}
        }
        Ok(())
    }

    /// Apply only after the server accepts the active-session PATCH. This
    /// avoids the old half-applied state where the local badge changed and the
    /// modal closed even though persistence failed.
    fn apply_model(&mut self, model: CatalogModel) {
        let reasoning_effort = self
            .model_picker
            .as_ref()
            .map(|picker| picker.reasoning_effort)
            .unwrap_or(self.chat.reasoning_effort);
        if !model.capabilities.supports_reasoning && reasoning_effort.is_some() {
            if let Some(picker) = self.model_picker.as_mut() {
                picker.error = Some(
                    "Selected model does not support reasoning; choose provider default before applying"
                        .to_string(),
                );
            }
            return;
        }
        let Some(session_id) = self.chat.session_id.clone() else {
            self.commit_model_selection(model, reasoning_effort);
            return;
        };
        let Some(tx) = self.event_tx.clone() else {
            if let Some(picker) = self.model_picker.as_mut() {
                picker.error = Some("Model update cannot run without the event loop".to_string());
            }
            return;
        };
        let Some(picker) = self.model_picker.as_mut() else {
            return;
        };
        let Some(metadata_version) = picker.metadata_version else {
            picker.error = Some(
                "Session profile is not loaded; refresh before applying this change".to_string(),
            );
            return;
        };
        picker.applying = true;
        picker.error = None;
        let epoch = picker.epoch;
        let model_ref = model.reference.clone();
        let client = self.client.clone();
        self.model_picker_task = Some(tokio::spawn(async move {
            let result = client
                .patch_session_execution_profile(
                    &session_id,
                    metadata_version,
                    &model_ref,
                    reasoning_effort,
                )
                .await;
            let _ = tx.send(AppEvent::ModelPatched {
                epoch,
                session_id,
                model,
                reasoning_effort,
                result,
            });
        }));
    }

    pub(crate) fn model_group_label(&self, model: &CatalogModel) -> String {
        let current = self.model_picker.as_ref().and_then(|picker| {
            current_model_key(
                &picker.models,
                self.chat.provider.as_deref(),
                &self.chat.model,
            )
        });
        if current.as_ref() == Some(&model_key(model)) {
            "Current".to_string()
        } else if self.recent_models.contains(&model_key(model)) {
            "Recent".to_string()
        } else {
            let provider = if model.provider_display_name.trim().is_empty() {
                model.reference.provider.as_str()
            } else {
                model.provider_display_name.as_str()
            };
            format!("Provider: {provider}")
        }
    }

    fn commit_model_selection(
        &mut self,
        model: CatalogModel,
        reasoning_effort: Option<ReasoningEffort>,
    ) {
        let key = model_key(&model);
        let provider_label = if model.provider_display_name.trim().is_empty() {
            model.reference.provider.clone()
        } else {
            model.provider_display_name.clone()
        };
        self.recent_models.retain(|candidate| candidate != &key);
        self.recent_models.push_front(key);
        self.recent_models.truncate(MAX_RECENT_MODELS);
        self.chat.model = model.reference.model.clone();
        self.chat.provider = Some(model.reference.provider.clone());
        self.chat.reasoning_effort = reasoning_effort;
        self.model_picker = None;
        let reasoning = reasoning_effort
            .map(ReasoningEffort::as_str)
            .unwrap_or("provider default");
        self.status_message = format!(
            "Model: {} ({provider_label}) · reasoning {reasoning}",
            model.display_name
        );
    }
}
