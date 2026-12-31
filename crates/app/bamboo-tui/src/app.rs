//! Coordinates terminal setup, input, and the event loop. Feature modules own
//! their state and implement their part of the same App. Keep the names that
//! rendering and event producers use explicit here.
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
use crate::event::{loaded, AnswerSubmissionOutcome, AppEvent, ScheduleTextField};
use crate::file_reference::{pasted_files, FileReference};
use crate::history::map_history;
use crate::keymap::{
    text_character, text_widget_input_allowed, ActionAvailability, ActionContext, ActionId,
    HelpEntry, KeyResolution, Keymap, PendingSequence,
};
use crate::schedule_form::{
    parse_schedule_clock, parse_schedule_once_at, ScheduleForm, SCHEDULE_ONCE_AT_INPUT_ERROR,
};
use crate::search::{matching_indices, ranked_indices, selected_index};
use crate::subagents::{SubagentTreeState, SubagentTreeStatus, MAX_SUBAGENT_TREE_SESSIONS};
use crate::task_plan::{TaskPlanOverlayState, TaskPlanPane, TaskProgressState};
use crate::ui::workspace::{SettingsMenu, TerminalSetting, Workspace, WorkspaceAction};

mod actions;
mod agent_events;
mod answers;
mod catalog_results;
mod chat_input;
mod chat_state;
mod chat_stream;
mod child_approvals;
mod child_stream;
mod command_palette;
mod events;
mod local_server;
mod loop_monitor;
mod model_picker;
mod mouse;
pub(crate) use mouse::RowHitbox;
mod notifications;
mod permission_editor;
mod permission_results;
mod picker_input;
mod progress_views;
mod question_input;
mod question_results;
mod questions;
mod run_status;
mod schedule_editor;
mod schedule_history;
mod schedule_state;
mod session_browsing;
mod session_cache;
mod session_open;
mod session_picker;
mod session_results;
mod session_routing;
mod tab_results;
mod tabs;
mod tool_display;
mod tool_stream;
mod transcript;
mod turn_history;

use chat_state::{
    apply_textarea_palette, chat_placeholder_for, child_start_intent, subagent_block_id,
    subagent_status_is_running, tool_block_id,
};
#[cfg(test)]
use chat_state::{historical_child_start_intent, inspector_lines, ChildStartIntent};
pub(crate) use chat_state::{
    ChatMessage, ChatState, ComposerAttachment, ConversationBlock, ConversationBlockKind,
    ConversationBlockLineRange, ConversationBlockUiState, MessageRole, SubAgentDisplay,
    ToolCallDisplay, CONVERSATION_DETAIL_VIEWPORT,
};
#[cfg(test)]
use command_palette::{builtin_command_palette_entries, command_search_text};
use command_palette::{merged_command_palette_entries, ComposerSnapshot};
pub(crate) use command_palette::{
    CommandPalette, CommandPaletteEntry, CommandPaletteHitbox, CommandPaletteTrigger,
};
#[cfg(test)]
use local_server::{bamboo_bin_name, discover_bamboo_bin};
pub(crate) use local_server::{is_loopback_url, ServeOffer};
pub(crate) use loop_monitor::LoopObservation;
use loop_monitor::{LoopQuestionRecovery, LoopWatch};
use model_picker::{current_model_key, model_key, sort_catalog_models};
pub(crate) use model_picker::{ModelPicker, ModelPickerHitboxKind};
pub(crate) use notifications::{ActivityKind, NoticeLevel, Notification};
pub(crate) use permission_editor::{
    PermissionDeleteConfirm, PermissionEditor, PermissionEditorMode, PermissionModeConfirm,
    PermissionRuleConfirm,
};
use picker_input::{navigation_delta, picker_selection, FilterEdit};
use questions::{
    build_permission_decision, ChildApprovalQuestion, QuestionDraftKey, QuestionSubmission,
    QueuedChildApproval, MAX_QUESTION_DRAFTS,
};
pub(crate) use questions::{
    ActiveQuestion, ActiveQuestionKind, PermissionInspectTarget, PermissionQuestion,
    PermissionStage, QuestionIdentity,
};
pub(crate) use run_status::{ConnectionStatus, PlanRunStatus, RunPhase};
use run_status::{RunStatusState, RunToolStatus, ToolRunPhase};
#[cfg(test)]
use run_status::{SubAgentCounts, MAX_RUN_SUBAGENTS, MAX_RUN_TOOLS};
use schedule_history::{ScheduleRows, ScheduleSessionOpenOrigin};
pub(crate) use schedule_history::{
    ScheduleRunCancelState, ScheduleRunsContent, ScheduleRunsPane, ScheduleSessionsContent,
    ScheduleSessionsPane,
};
#[cfg(test)]
use schedule_state::SCHEDULE_CLOCK_INPUT_ERROR;
use schedule_state::{
    valid_cron_editor_character, ScheduleCadenceValue, SchedulePromptEdit, ScheduleUpdate,
    SchedulesState, SCHEDULE_CRON_INPUT_ERROR,
};
pub(crate) use schedule_state::{ScheduleCadenceEdit, ScheduleCadenceKind, ScheduleRename};
use session_cache::same_history_snapshot;
pub(crate) use session_cache::OpenedSession;
pub(crate) use session_picker::{
    SessionChange, SessionEdit, SessionEditState, SessionPickerIntent,
};
use session_picker::{SessionPicker, MAX_SESSION_PICKER_SESSIONS};
pub(crate) use tabs::{ConfigEditor, ConfigView, SessionListLoopStatus};
use tabs::{ConfigState, McpState, SessionLoopLookup, SessionsState, SkillsState};
pub(crate) use tool_display::{
    browser_download_result_for_display, is_browser_display_tool_name,
    is_browser_download_display_call, is_browser_eval_tool_name, tool_arguments_for_display,
    tool_complete_result_for_display, tool_name_for_display,
};
use tool_display::{is_browser_download_args, is_private_browser_resource};
pub(crate) use transcript::{FenceCopyEntry, FenceCopyPicker, FenceSourcePreview};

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

// A cancelled request may already have queued an event. Callers still own
// their generation checks and advance them at the original transition.
fn abort_task(slot: &mut Option<tokio::task::JoinHandle<()>>) {
    if let Some(task) = slot.take() {
        task.abort();
    }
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
        abort_task(&mut self.sse_task);
        abort_task(&mut self.answer_task);
        self.sse_tx = None;
        self.sse_rx = None;
        self.sse_ready = None;
        self.sse_epoch = self.sse_epoch.wrapping_add(1);
        self.pending_reconcile_epoch = self.pending_reconcile_epoch.wrapping_add(1);
    }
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
        abort_task(&mut self.sse_task);
        abort_task(&mut self.answer_task);
        abort_task(&mut self.background_status_poll_task);
        abort_task(&mut self.opening_session_task);
        abort_task(&mut self.subagent_tree_task);
        abort_task(&mut self.task_plan_task);
        for context in self.session_views.values_mut() {
            context.abort_background_work();
        }
    }
}

pub(crate) fn short_session_id(session_id: &str) -> String {
    session_id
        .strip_prefix("@local:")
        .map(|id| format!("draft:{id}"))
        .unwrap_or_else(|| session_id.chars().take(8).collect())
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
    /// Run a single-reply Host request off the UI thread. Callers choose the event
    /// and capture its session or generation before dispatch.
    fn spawn_request<F>(
        &self,
        tx: mpsc::UnboundedSender<AppEvent>,
        request: impl FnOnce(BambooClient) -> F,
    ) where
        F: std::future::Future<Output = AppEvent> + Send + 'static,
    {
        let reply = request(self.client.clone());
        tokio::spawn(async move {
            let _ = tx.send(reply.await);
        });
    }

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
            sessions: SessionsState::default(),
            mcp: McpState::default(),
            schedules: SchedulesState::default(),
            skills: SkillsState::default(),
            config: ConfigState::default(),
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
            rename_update: ScheduleUpdate::default(),
            schedule_cadence: None,
            cadence_update: ScheduleUpdate::default(),
            schedule_prompt: None,
            prompt_update: ScheduleUpdate::default(),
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
                        Some(event) => self.handle_event(event),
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
}
