//! Browse, rename and pin sessions in the contextual picker.
use super::*;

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
    pub(super) fn matches(&self, session_id: &str, intent: &SessionPickerIntent) -> bool {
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

    pub(super) fn close_session_picker(&mut self) {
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

    pub(super) fn reload_session_picker(&mut self) {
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
    }

    fn handle_session_picker_browse_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SessionPickerBrowse, key);
        if let Some(edit) = FilterEdit::from_key(action, key) {
            if let Some(picker) = self.session_picker.as_mut() {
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
            }
            return;
        }
        match action {
            Some(ActionId::Refresh) => self.reload_session_picker(),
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
            _ => {}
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

    pub(super) fn spawn_session_picker_patch(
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
}
