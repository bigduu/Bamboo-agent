use super::*;
use crate::api::{SessionMutationFailure, VersionedSession};
use crate::event::Loaded;

impl App {
    pub(super) fn on_session_picker_page_loaded(
        &mut self,
        epoch: u64,
        offset: usize,
        observation_epoch: u64,
        result: Loaded<ListSessionsEnvelope>,
    ) {
        let retry = self.action_key_phrase(
            ActionContext::SessionPickerBrowse,
            ActionId::Refresh,
            "retries",
        );
        if !self
            .session_picker
            .as_ref()
            .is_some_and(|picker| picker.epoch == epoch)
        {
            return;
        }
        if let Ok(envelope) = &result {
            self.observe_cached_summaries(&envelope.sessions, observation_epoch);
        }
        let Some(picker) = self
            .session_picker
            .as_mut()
            .filter(|picker| picker.epoch == epoch)
        else {
            return;
        };
        self.session_picker_task = None;
        picker.loading = false;
        let selected_before = picker.selected_session().map(|session| session.id.clone());
        let loaded_page = result.is_ok();
        match result {
            Ok(envelope) => {
                if offset == 0 {
                    picker.sessions.clear();
                }
                for session in envelope.sessions {
                    if picker.sessions.len() >= MAX_SESSION_PICKER_SESSIONS {
                        break;
                    }
                    if let Some(existing) = picker
                        .sessions
                        .iter_mut()
                        .find(|existing| existing.id == session.id)
                    {
                        *existing = session;
                    } else {
                        picker.sessions.push(session);
                    }
                }
                picker.total = envelope.total;
                picker.page_limit = envelope.limit;
                picker.next_offset = (picker.sessions.len() < MAX_SESSION_PICKER_SESSIONS)
                    .then_some(envelope.next_offset)
                    .flatten()
                    .filter(|next| *next > offset);
                picker.error = None;
                let preserve_id = if picker.selection_touched {
                    selected_before
                } else {
                    self.chat
                        .session_id
                        .clone()
                        .filter(|active_id| {
                            picker
                                .sessions
                                .iter()
                                .any(|session| &session.id == active_id)
                        })
                        .or(selected_before)
                };
                picker.refresh_filter(preserve_id);
            }
            Err(error) => {
                picker.error = Some(format!("Failed to load sessions: {error} — {retry}"));
            }
        }
        let should_continue = self.session_picker.as_ref().is_some_and(|picker| {
            loaded_page
                && !picker.query.is_empty()
                && picker.next_offset.is_some()
                && picker.sessions.len() < MAX_SESSION_PICKER_SESSIONS
        });
        if should_continue {
            self.load_next_session_picker_page();
        }
    }

    pub(super) fn on_subagent_tree_root_loaded(
        &mut self,
        epoch: u64,
        active_session_id: String,
        result: Loaded<SessionTreeSummary>,
    ) {
        let current_session_matches =
            self.chat.session_id.as_deref() == Some(active_session_id.as_str());
        let Some(tree) = self
            .subagent_tree
            .as_mut()
            .filter(|tree| tree.epoch == epoch && tree.active_session_id == active_session_id)
        else {
            return;
        };
        self.subagent_tree_task = None;
        tree.loading_root = false;
        if !current_session_matches {
            tree.error =
                Some("Active session changed while the child tree was loading".to_string());
            return;
        }
        let mut load_first_page = false;
        match result {
            Ok(summary) if summary.id == active_session_id => {
                tree.error = None;
                tree.install_root(summary);
                load_first_page = true;
            }
            Ok(summary) => {
                tree.error = Some(format!(
                    "Session detail identity mismatch: requested {active_session_id}, received {}",
                    summary.id
                ));
            }
            Err(error) => {
                tree.error = Some(format!(
                    "Failed to discover the child-session root: {error}"
                ));
            }
        }
        if load_first_page {
            self.load_subagent_tree_page(epoch, 0);
        }
    }

    pub(super) fn on_subagent_tree_page_loaded(
        &mut self,
        epoch: u64,
        offset: usize,
        result: Loaded<ListSessionTreeEnvelope>,
    ) {
        let Some(tree) = self
            .subagent_tree
            .as_mut()
            .filter(|tree| tree.epoch == epoch)
        else {
            return;
        };
        self.subagent_tree_task = None;
        tree.loading_page = false;
        match result {
            Ok(envelope) => {
                tree.error = None;
                tree.install_page(
                    envelope.sessions,
                    envelope.total,
                    envelope.limit,
                    envelope.offset,
                    envelope.next_offset,
                );
            }
            Err(error) => {
                tree.error = Some(format!(
                    "Failed to load child-session relationships: {error}"
                ));
            }
        }
        self.sync_subagent_tree_permissions();
        let next_offset = self
            .subagent_tree
            .as_ref()
            .filter(|tree| tree.epoch == epoch && !tree.capped)
            .and_then(|tree| tree.next_offset)
            .filter(|next| *next > offset);
        if let Some(next_offset) = next_offset {
            self.load_subagent_tree_page(epoch, next_offset);
        }
    }

    pub(super) fn on_session_picker_version_loaded(
        &mut self,
        epoch: u64,
        session_id: String,
        intent: SessionPickerIntent,
        result: Loaded<VersionedSession>,
    ) {
        let retry_context = match &intent {
            SessionPickerIntent::Rename => ActionContext::SessionPickerRename,
            SessionPickerIntent::Pin(_) => ActionContext::SessionPickerPinning,
        };
        let retry = self.action_key_phrase(retry_context, ActionId::Refresh, "retries");
        let Some(picker) = self
            .session_picker
            .as_mut()
            .filter(|picker| picker.epoch == epoch)
        else {
            return;
        };
        if !picker.mode.matches(&session_id, &intent) {
            return;
        }
        self.session_picker_task = None;
        let mut patch = None;
        match result {
            Ok(versioned) => {
                let fresh_title = versioned.summary.title.clone();
                let fresh_version = versioned.metadata_version;
                if let Some(existing) = picker
                    .sessions
                    .iter_mut()
                    .find(|session| session.id == session_id)
                {
                    *existing = versioned.summary;
                }
                match &mut picker.mode {
                    SessionPickerMode::Rename {
                        draft,
                        base_title,
                        draft_dirty,
                        metadata_version,
                        loading_version,
                        error,
                        ..
                    } => {
                        *loading_version = false;
                        if *draft_dirty && *base_title != fresh_title {
                            // The user edited a title derived from a
                            // stale list row. Do not bind that draft to
                            // a newer ETag until the conflict has been
                            // made visible and explicitly retried.
                            *metadata_version = None;
                            *base_title = fresh_title;
                            *error = Some(format!(
                                        "Title changed on the server; draft preserved — {retry} against the latest title"
                                    ));
                        } else {
                            if !*draft_dirty {
                                *draft = fresh_title.clone();
                            }
                            *base_title = fresh_title;
                            *metadata_version = Some(fresh_version);
                            *error = None;
                        }
                    }
                    SessionPickerMode::Pinning {
                        target,
                        loading_version,
                        submitting,
                        error,
                        ..
                    } => {
                        *loading_version = false;
                        *submitting = true;
                        *error = None;
                        patch = Some((fresh_version, *target));
                    }
                    SessionPickerMode::Browse => {}
                }
            }
            Err(error_message) => match &mut picker.mode {
                SessionPickerMode::Rename {
                    loading_version,
                    error,
                    ..
                }
                | SessionPickerMode::Pinning {
                    loading_version,
                    error,
                    ..
                } => {
                    *loading_version = false;
                    *error = Some(format!(
                        "Failed to prepare update: {error_message} — {retry}"
                    ));
                }
                SessionPickerMode::Browse => {}
            },
        }
        if let Some((version, target)) = patch {
            self.spawn_session_picker_patch(
                epoch,
                session_id,
                version,
                SessionPickerIntent::Pin(target),
                PatchSessionMetadataRequest {
                    title: None,
                    pinned: Some(target),
                },
            );
        }
    }

    pub(super) fn on_session_picker_patched(
        &mut self,
        epoch: u64,
        session_id: String,
        intent: SessionPickerIntent,
        result: Result<VersionedSession, SessionMutationFailure>,
    ) {
        let retry_context = match &intent {
            SessionPickerIntent::Rename => ActionContext::SessionPickerRename,
            SessionPickerIntent::Pin(_) => ActionContext::SessionPickerPinning,
        };
        let retry = self.action_key_phrase(retry_context, ActionId::Refresh, "retries");
        let Some(picker) = self
            .session_picker
            .as_mut()
            .filter(|picker| picker.epoch == epoch)
        else {
            return;
        };
        if !picker.mode.matches(&session_id, &intent) {
            return;
        }
        self.session_picker_task = None;
        match result {
            Ok(versioned) => {
                if let Some(existing) = picker
                    .sessions
                    .iter_mut()
                    .find(|session| session.id == session_id)
                {
                    *existing = versioned.summary;
                }
                picker.mode = SessionPickerMode::Browse;
                picker.refresh_filter(Some(session_id));
                self.status_message = match intent {
                    SessionPickerIntent::Rename => "Session renamed".to_string(),
                    SessionPickerIntent::Pin(true) => "Session pinned".to_string(),
                    SessionPickerIntent::Pin(false) => "Session unpinned".to_string(),
                };
            }
            Err(failure) => {
                let prefix = if failure.conflict {
                    "Version conflict; refetch before retry"
                } else {
                    "Session update failed"
                };
                let current = failure
                    .current_version
                    .map(|version| format!(" (server version {version})"))
                    .unwrap_or_default();
                let message = format!("{prefix}{current}: {failure} — {retry}");
                match &mut picker.mode {
                    SessionPickerMode::Rename {
                        metadata_version,
                        submitting,
                        error,
                        ..
                    } => {
                        *metadata_version = None;
                        *submitting = false;
                        *error = Some(message);
                    }
                    SessionPickerMode::Pinning {
                        submitting, error, ..
                    } => {
                        *submitting = false;
                        *error = Some(message);
                    }
                    SessionPickerMode::Browse => {}
                }
            }
        }
    }
}
