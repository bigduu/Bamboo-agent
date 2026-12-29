//! State owned by one chat, including the composer and per-block display caches.
use super::*;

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
    pub(super) fn is_terminal(&self) -> bool {
        matches!(self.phase.as_str(), "complete" | "error")
    }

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

pub(super) fn subagent_status_is_running(status: &str) -> bool {
    matches!(
        status.to_ascii_lowercase().as_str(),
        "running" | "running_in_background" | "queued" | "starting" | "in_progress"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ChildStartIntent {
    Exact(String),
    Any,
}

fn is_subagent_tool_name(name: &str) -> bool {
    name.chars()
        .filter(|character| !matches!(character, '_' | '-'))
        .flat_map(char::to_lowercase)
        .eq("subagent".chars())
}

pub(super) fn child_start_intent(
    tool_name: &str,
    arguments: &serde_json::Value,
) -> Option<ChildStartIntent> {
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

pub(super) fn historical_child_start_intent(tool: &ToolCallDisplay) -> Option<ChildStartIntent> {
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
    pub(super) fn expandable(&self) -> bool {
        matches!(
            self.kind,
            ConversationBlockKind::Reasoning { .. }
                | ConversationBlockKind::ToolCall { .. }
                | ConversationBlockKind::SubAgent { .. }
        )
    }

    pub(super) fn copy_text(&self) -> String {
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

    pub(super) fn detail_line_count(&self, width: u16, diff_wrap: bool) -> usize {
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

pub(super) fn chat_placeholder_for(keymap: &Keymap) -> String {
    format!(
        "Type a message... ({} send · {} newline)",
        keymap.hint(ActionContext::Chat, ActionId::SendMessage),
        keymap.hint(ActionContext::Chat, ActionId::InsertNewline),
    )
}

pub(super) fn tool_block_id(turn_id: &str, tool_call_id: &str) -> String {
    format!("{turn_id}:tool:{tool_call_id}")
}

pub(super) fn subagent_block_id(turn_id: &str, child_session_id: &str) -> String {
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
    pub(super) fn image(&self) -> Option<&Arc<ClipboardImage>> {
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
    pub(super) context_id: u64,
    /// Whether this view has installed authoritative history (or originated a
    /// local first turn). A startup `--session-id` sets only the id and must
    /// still perform its initial fetch instead of taking the cache fast path.
    pub(super) history_loaded: bool,
    pub session_id: Option<String>,
    pub(crate) parent_session_id: Option<String>,
    /// Project inherited from the opened/selected session and propagated when
    /// Ctrl+N creates a new root session.
    pub project_id: Option<String>,
    pub messages: Vec<ChatMessage>,
    pub textarea: TextArea<'static>,
    pub(crate) composer_attachments: Vec<ComposerAttachment>,
    pub(super) reading_clipboard: bool,
    pub(super) pending_chat_composer: Option<(String, ComposerSnapshot)>,
    pub(crate) attachment_remove_buttons:
        RefCell<Vec<(ratatui::layout::Rect, Arc<ClipboardImage>)>>,
    pub(super) pressed_attachment_remove: Option<Arc<ClipboardImage>>,
    pub(super) pending_loop_composer: Option<ComposerSnapshot>,
    pub(super) loop_watch: Option<LoopWatch>,
    pub(super) loop_discovery_token: Option<String>,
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
    pub(super) observed_activity: Option<SessionActivityStatus>,
    /// Newest locally-issued summary request incorporated into this context.
    /// This orders dynamic runner state that can change without advancing the
    /// persisted session timestamp (notably `running_child_count`).
    pub(super) latest_summary_observation_epoch: u64,
    pub streaming: bool,
    pub current_response: String,
    pub current_tool_calls: Vec<ToolCallDisplay>,
    pub current_reasoning: String,
    pub current_turn_id: Option<String>,
    // Clear on a live ExecutionStarted. Otherwise the SSE subscriber may have missed a prefix.
    pub(super) late_chat_input: Option<(String, Option<String>)>,
    pub(super) queued_chat_input: Option<String>,
    pub(super) awaiting_chat: bool,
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
    pub(super) pressed_block: Option<String>,
    /// Tool/reasoning payloads can be hundreds of KiB. Cache their wrapped
    /// rows so the fixed redraw tick only clones the bounded visible window
    /// instead of re-walking every byte on every frame.
    inspector_cache: RefCell<HashMap<String, InspectorCacheEntry>>,
    /// Parsing the bounded JSON/unified payload is still too expensive for
    /// every redraw tick. Cache by stable block id and immutable result buffer.
    file_change_cache: RefCell<HashMap<String, FileChangeCacheEntry>>,
    #[cfg(test)]
    pub(super) inspector_cache_builds: Cell<usize>,
    /// IDs installed from a running session's history (or from an intermediate
    /// live round flushed while execution continues). Replayed lifecycle
    /// events update those authoritative rows instead of creating duplicate
    /// `unknown` live blocks.
    pub(super) replay_tool_ids: HashSet<String>,
    /// Names established by ToolStart in the currently observed model round.
    /// A browser_eval Lifecycle may also narrow a name to private display.
    /// An unfinished card or run-status entry can outlive its round when a
    /// terminal event is missed, so neither authorizes a later reused ID.
    pub(super) live_tool_names: HashMap<String, String>,
    /// ToolToken can precede ToolStart. Keep those bytes out of every display
    /// surface until a named tool establishes whether they are safe to show.
    pub(super) unclassified_tool_tokens: HashMap<String, String>,
    /// RunnerProgress is emitted at the start of each model round, including
    /// rounds that produce no text token before their tool call.
    pub(super) last_runner_round_count: Option<u32>,
    pub(super) replay_child_ids: HashSet<String>,
    /// SubAgent tool calls that can legitimately begin a new lifecycle for an
    /// existing child id. The tool-call key makes the authorization single-use
    /// and lets terminal tool events revoke it when enqueue never happened.
    pub(super) child_start_intents: HashMap<String, ChildStartIntent>,
    /// Child ids whose latest-user-turn history authoritatively describes a
    /// queued/running generation. The server's replay cache exposes only the
    /// newest lifecycle state per stable child id.
    pub(super) replay_expected_child_ids: HashSet<String>,
    /// Child sessions observed as started in the current turn/stream
    /// generation. Historical rows are presentation state only and must never
    /// keep a later parent turn artificially open.
    pub(super) active_child_ids: HashSet<String>,
    /// Child identities attributed to the latest user turn. Unlike
    /// `active_child_ids`, ownership survives terminal lifecycle frames: a
    /// reconnect boundary can transiently repeat an older buffered transition,
    /// and the following Start must still be recognized as this turn's child.
    /// The set is cleared only when the parent generation is superseded.
    pub(super) current_turn_child_ids: HashSet<String>,
    /// A parent `ExecutionStarted` (or authoritative running-session resume)
    /// has established that unmatched child starts belong to this generation.
    /// It stays false before a fresh parent execution has actually started.
    pub(super) current_execution_started: bool,
    /// Turn whose stop request has already been dispatched. A late chat POST
    /// response for this same optimistic turn must not attach SSE and start an
    /// execution after the operator has asked to cancel it.
    pub(super) stop_requested_turn_id: Option<String>,
    /// The parent emitted its terminal event while background children were
    /// still running. The transport remains attached until the final child
    /// lifecycle event arrives.
    pub(super) parent_terminal_pending: bool,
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

    pub(super) fn with_context_id(context_id: u64) -> Self {
        let mut chat = Self::new();
        chat.context_id = context_id;
        chat
    }

    fn next_id(counter: &mut u64, kind: &str) -> String {
        *counter = counter.wrapping_add(1);
        format!("live:{kind}:{counter}")
    }

    pub(super) fn allocate_ui_id(&mut self, kind: &str) -> String {
        Self::next_id(&mut self.next_ui_id, kind)
    }

    pub(super) fn ensure_current_turn_id(&mut self) -> &str {
        self.current_turn_id
            .get_or_insert_with(|| Self::next_id(&mut self.next_ui_id, "assistant"))
    }

    pub(super) fn register_block(&mut self, id: String) {
        self.block_ui.entry(id).or_insert(ConversationBlockUiState {
            expanded: self.expand_tools,
            scroll: 0,
            diff_wrap: true,
        });
    }

    pub(super) fn note_update(&mut self) {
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

    pub(super) fn prepare_replay_reconciliation(&mut self) {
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
                    .filter(|tool| !tool.is_terminal())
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
                historical_child_start_intent(tool)
                    .map(|intent| (tool.id.clone(), intent, !tool.is_terminal()))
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

    pub(super) fn take_child_start_intent(
        &mut self,
        child_session_id: &str,
        allow_any: bool,
    ) -> bool {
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

    pub(super) fn clear_replay_reconciliation(&mut self) {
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

    pub(super) fn reset_conversation_ui(&mut self) {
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
pub(super) fn apply_textarea_palette(
    textarea: &mut TextArea<'_>,
    palette: crate::theme::ThemePalette,
) {
    textarea.set_style(Style::default());
    textarea.set_placeholder_style(
        Style::default().fg(palette.color(crate::theme::ColorRole::Inactive)),
    );
    textarea.set_cursor_line_style(Style::default().add_modifier(Modifier::UNDERLINED));
    textarea.set_cursor_style(Style::default().add_modifier(Modifier::REVERSED));
    textarea.set_selection_style(Style::default().add_modifier(Modifier::REVERSED));
}
