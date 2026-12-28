//! Load the top-level tabs and handle session, MCP, skill and config commands.
use super::*;

pub(crate) enum SessionListLoopStatus {
    Loading,
    Available(Option<SessionLoopPreview>),
    Unavailable,
}

pub(super) struct SessionLoopLookup {
    pub(super) session_id: String,
    pub(super) status: SessionListLoopStatus,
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
    pub(super) summary_observation_epoch: u64,
    pub(super) loop_status_generation: u64,
    pub(super) loop_lookup: Option<SessionLoopLookup>,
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

    pub(super) fn selected_id(&self) -> Option<&str> {
        self.sessions.get(self.selected).map(|row| row.id.as_str())
    }

    pub(super) fn select(&mut self, index: usize) {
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

/// In-place editor for the raw config JSON (opened with `e` on the Config tab).
/// The buffer is a multi-line `TextArea`; on save it must parse as JSON before
/// it is PATCHed to the server.
pub struct ConfigEditor {
    pub textarea: TextArea<'static>,
    pub error: Option<String>,
}

impl App {
    /// Scroll the raw config view down by `delta` lines, clamped to
    /// `config.max_scroll` — same rationale as `chat_scroll_down`.
    pub(super) fn config_scroll_down(&mut self, delta: u16) {
        self.config.scroll_offset = self
            .config
            .scroll_offset
            .saturating_add(delta)
            .min(self.config.max_scroll.get());
    }

    /// Scroll the raw config view up by `delta` lines; naturally bounded at 0.
    pub(super) fn config_scroll_up(&mut self, delta: u16) {
        self.config.scroll_offset = self.config.scroll_offset.saturating_sub(delta);
    }

    /// Drive the delete-confirmation modal (`d` on the Sessions tab). `y`/Enter
    /// confirms and spawns the DELETE off the event loop (never `?` on the UI
    /// thread — a failed delete must surface via `notify`, not tear down the
    /// TUI); `n`/Esc cancels without calling the server.
    pub(super) fn handle_delete_confirm_key(&mut self, key: KeyEvent) {
        let Some((id, _title)) = self.pending_delete.clone() else {
            return;
        };
        let Some(action) = self.resolve_context_action(ActionContext::SessionDeleteConfirm, key)
        else {
            return;
        };
        match action {
            ActionId::Confirm => {
                self.pending_delete = None;
                if self.deleting_session_id.is_some() {
                    self.notify(
                        NoticeLevel::Warn,
                        "Wait for the current session delete to finish",
                    );
                    return;
                }
                if self.chat.streaming && self.chat.session_id.as_deref() == Some(id.as_str()) {
                    self.notify(
                        NoticeLevel::Warn,
                        "Stop the active run before deleting its session",
                    );
                    return;
                }
                let Some(tx) = self.event_tx.clone() else {
                    self.notify(
                        NoticeLevel::Error,
                        "Session delete is not attached to an event loop",
                    );
                    return;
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
    }

    /// Load the current tab's data WITHOUT blocking the event loop: mark the
    /// tab loading and spawn the fetch, which posts its result back as an
    /// `AppEvent` handled in `handle_event`.
    pub(super) fn load_tab_data(&mut self) {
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

    pub(super) fn load_schedule_catalog(
        &mut self,
        client: BambooClient,
        tx: mpsc::UnboundedSender<AppEvent>,
    ) {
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

    pub(super) fn selected_session_loop_lookup(&self) -> Option<&SessionLoopLookup> {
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

    pub(super) fn handle_sessions_key(&mut self, key: KeyEvent) {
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
    }

    pub(super) fn handle_mcp_key(&mut self, key: KeyEvent) {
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
    }

    pub(super) fn handle_skills_key(&mut self, key: KeyEvent) {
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
    }

    pub(super) fn handle_config_key(&mut self, key: KeyEvent) {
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
    pub(super) fn handle_config_editor_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ConfigEditor, key);
        if action == Some(ActionId::Cancel) {
            self.config_editor = None;
            self.status_message = "Edit cancelled".to_string();
            return;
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
            return;
        }
        if action.is_none() {
            if let Some(editor) = self.config_editor.as_mut() {
                editor.error = None;
                if text_widget_input_allowed(key) {
                    editor.textarea.input(key);
                }
            }
        }
    }
}
