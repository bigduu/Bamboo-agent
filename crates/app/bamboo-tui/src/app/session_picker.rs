//! Browse, rename and pin sessions in the contextual picker.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPickerIntent {
    Rename,
    Pin(bool),
}

impl SessionPickerIntent {
    pub(crate) fn context(self) -> ActionContext {
        match self {
            Self::Rename => ActionContext::SessionPickerRename,
            Self::Pin(_) => ActionContext::SessionPickerPinning,
        }
    }
}

pub struct SessionEdit {
    pub session_id: String,
    pub change: SessionChange,
    pub state: SessionEditState,
}

pub enum SessionChange {
    Rename {
        draft: String,
        /// Never authorize a dirty draft against a newer server title
        /// without an explicit retry against that baseline.
        base_title: String,
        draft_dirty: bool,
    },
    Pin(bool),
}

impl SessionChange {
    pub(crate) fn intent(&self) -> SessionPickerIntent {
        match self {
            Self::Rename { .. } => SessionPickerIntent::Rename,
            Self::Pin(target) => SessionPickerIntent::Pin(*target),
        }
    }
}

pub enum SessionEditState {
    Loading,
    Ready(u64),
    Submitting,
    // Typing dismisses the message, but cannot restore an invalidated version.
    NeedsRefresh(Option<String>),
}

impl SessionEditState {
    pub(crate) fn error(&self) -> Option<&str> {
        match self {
            Self::NeedsRefresh(error) => error.as_deref(),
            _ => None,
        }
    }
}

#[derive(Default)]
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
    pub edit: Option<SessionEdit>,
    pub(crate) session_rows: SessionRows,
}

impl SessionPicker {
    pub(super) fn update_summary(&mut self, id: &str, summary: SessionSummary) {
        if let Some(row) = self.sessions.iter_mut().find(|row| row.id == id) {
            *row = summary;
        }
    }

    pub(crate) fn selected_session(&self) -> Option<&SessionSummary> {
        self.visible
            .get(self.selected)
            .and_then(|index| self.sessions.get(*index))
    }

    pub(super) fn refresh_filter(&mut self, preserve_id: Option<String>) {
        self.visible = ranked_indices(&self.sessions, &self.query, session_search_text);
        self.selected = selected_index(&self.sessions, &self.visible, preserve_id, |s, id| {
            &s.id == id
        });
    }
}

pub(super) const MAX_SESSION_PICKER_SESSIONS: usize = 1_000;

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

impl App {
    // ── Contextual session picker (Ctrl+P) ──

    pub(super) fn open_session_picker(&mut self) {
        self.picker_epoch = self.picker_epoch.wrapping_add(1);
        let epoch = self.picker_epoch;
        self.session_picker = Some(SessionPicker {
            epoch,
            loading: true,
            ..Default::default()
        });
        self.load_session_picker_page(epoch, 0);
    }

    pub(super) fn close_session_picker(&mut self) {
        abort_task(&mut self.session_picker_task);
        self.session_picker = None;
    }

    /// Give every page or mutation request its own generation. Aborting a
    /// Tokio task is best-effort: its event may already be queued, so changing
    /// the epoch is what prevents an old response from satisfying a later
    /// rename or pin operation for the same session.
    fn advance_session_picker_epoch(&mut self) -> Option<&mut SessionPicker> {
        let picker = self.session_picker.as_mut()?;
        abort_task(&mut self.session_picker_task);
        self.picker_epoch = self.picker_epoch.wrapping_add(1);
        picker.epoch = self.picker_epoch;
        Some(picker)
    }

    pub(super) fn reload_session_picker(&mut self) {
        let Some(picker) = self.advance_session_picker_epoch() else {
            return;
        };
        *picker = SessionPicker {
            epoch: picker.epoch,
            loading: true,
            query: std::mem::take(&mut picker.query),
            session_rows: std::mem::take(&mut picker.session_rows),
            ..Default::default()
        };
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
            let result = loaded(
                client
                    .list_sessions(limit, (offset > 0).then_some(offset))
                    .await,
            );
            let _ = tx.send(AppEvent::SessionPickerPageLoaded {
                epoch,
                offset,
                observation_epoch,
                result,
            });
        }));
    }

    pub(super) fn load_next_session_picker_page(&mut self) {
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

    pub(super) fn handle_session_picker_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(self.session_picker_context(), key);
        let Some(picker) = self.session_picker.as_mut() else {
            return;
        };
        if picker.edit.is_some() {
            self.handle_session_edit_key(action, key);
            return;
        }
        if let Some(edit) = FilterEdit::from_key(action, key) {
            let preserve = picker.selected_session().map(|s| s.id.clone());
            edit.apply(&mut picker.query);
            picker.selection_touched = true;
            picker.refresh_filter(preserve);
            // Only newly typed characters can request another page.
            if matches!(edit, FilterEdit::Insert(_))
                && !picker.query.is_empty()
                && picker.next_offset.is_some()
            {
                self.load_next_session_picker_page();
            }
            return;
        }
        match action {
            Some(ActionId::Refresh) => self.reload_session_picker(),
            Some(ActionId::DeleteSelection) => {
                if let Some(session) = picker.selected_session() {
                    self.pending_delete = Some((session.id.clone(), session.title.clone()));
                }
            }
            Some(ActionId::NavigateUp) => {
                picker.selected = picker.selected.saturating_sub(1);
                picker.selection_touched = true;
            }
            Some(ActionId::NavigateDown) => {
                picker.selection_touched = true;
                if picker.selected + 1 < picker.visible.len() {
                    picker.selected += 1;
                } else if picker.next_offset.is_some() {
                    self.load_next_session_picker_page();
                }
            }
            Some(ActionId::LoadMore) => self.load_next_session_picker_page(),
            Some(ActionId::Activate) => {
                if let Some(id) = picker.selected_session().map(|session| session.id.clone()) {
                    self.close_session_picker();
                    self.resume_session(id);
                }
            }
            Some(kind @ (ActionId::RenameSession | ActionId::ToggleSessionPin)) => {
                let Some(session) = picker.selected_session() else {
                    return;
                };
                let change = if kind == ActionId::RenameSession {
                    SessionChange::Rename {
                        draft: session.title.clone(),
                        base_title: session.title.clone(),
                        draft_dirty: false,
                    }
                } else {
                    SessionChange::Pin(!session.pinned)
                };
                picker.edit = Some(SessionEdit {
                    session_id: session.id.clone(),
                    change,
                    state: SessionEditState::Loading,
                });
                self.refresh_session_edit();
            }
            Some(ActionId::Cancel) => self.close_session_picker(),
            _ => {}
        }
    }

    fn refresh_session_edit(&mut self) {
        let Some(picker) = self.advance_session_picker_epoch() else {
            return;
        };
        let Some(edit) = &mut picker.edit else { return };
        edit.state = SessionEditState::Loading;
        let (epoch, id, intent) = (picker.epoch, edit.session_id.clone(), edit.change.intent());
        self.spawn_session_picker_version_load(epoch, id, intent);
    }

    fn handle_session_edit_key(&mut self, action: Option<ActionId>, key: KeyEvent) {
        let Some(SessionPicker {
            epoch,
            edit: Some(edit),
            ..
        }) = &mut self.session_picker
        else {
            return;
        };
        if matches!(edit.state, SessionEditState::Submitting) {
            return;
        }
        match action {
            Some(ActionId::Cancel) => {
                if let Some(picker) = self.advance_session_picker_epoch() {
                    picker.edit = None;
                }
                return;
            }
            Some(ActionId::Refresh) => return self.refresh_session_edit(),
            _ => {}
        }
        let SessionChange::Rename {
            draft, draft_dirty, ..
        } = &mut edit.change
        else {
            return;
        };
        if action == Some(ActionId::Activate) && !draft.trim().is_empty() {
            match edit.state {
                SessionEditState::Ready(version) => {
                    edit.state = SessionEditState::Submitting;
                    let (epoch, id, title) =
                        (*epoch, edit.session_id.clone(), draft.trim().to_owned());
                    self.spawn_session_picker_patch(
                        epoch,
                        id,
                        version,
                        SessionPickerIntent::Rename,
                        PatchSessionMetadataRequest {
                            title: Some(title),
                            pinned: None,
                        },
                    );
                }
                SessionEditState::NeedsRefresh(ref mut error) => {
                    *error = Some("No current version — use Refresh to retry".into());
                }
                _ => {}
            }
        } else if let Some(input @ (FilterEdit::Backspace | FilterEdit::Insert(_))) =
            FilterEdit::from_key(action, key)
        {
            input.apply(draft);
            *draft_dirty = true;
            if let SessionEditState::NeedsRefresh(error) = &mut edit.state {
                *error = None;
            }
        }
    }

    fn spawn_session_picker_version_load(
        &mut self,
        epoch: u64,
        session_id: String,
        intent: SessionPickerIntent,
    ) {
        abort_task(&mut self.session_picker_task);
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        self.session_picker_task = Some(tokio::spawn(async move {
            let result = loaded(client.get_session_versioned(&session_id).await);
            let _ = tx.send(AppEvent::SessionPickerVersionLoaded {
                epoch,
                session_id,
                intent,
                result,
            });
        }));
    }

    pub(super) fn spawn_session_picker_patch(
        &mut self,
        epoch: u64,
        session_id: String,
        expected_version: u64,
        intent: SessionPickerIntent,
        patch: PatchSessionMetadataRequest,
    ) {
        abort_task(&mut self.session_picker_task);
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
}
