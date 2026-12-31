use super::*;
use crate::api::{SessionMutationFailure, VersionedSession};
use crate::event::Loaded;

impl App {
    pub(super) fn on_command_catalog_loaded(
        &mut self,
        epoch: u64,
        session_id: Option<String>,
        result: Loaded<CommandListResponse>,
    ) {
        let retry =
            self.action_key_phrase(ActionContext::CommandPalette, ActionId::Refresh, "retries");
        let current_session = self.chat.session_id.clone();
        let selected_key = self
            .command_palette
            .as_ref()
            .filter(|palette| {
                palette.epoch == epoch
                    && palette.session_id == session_id
                    && current_session == session_id
            })
            .and_then(CommandPalette::selected_entry)
            .map(CommandPaletteEntry::key);
        let Some(palette) = self.command_palette.as_mut().filter(|palette| {
            palette.epoch == epoch
                && palette.session_id == session_id
                && current_session == session_id
        }) else {
            return;
        };
        self.command_palette_task = None;
        palette.loading = false;
        palette.mouse_pressed_item = None;
        match result {
            Ok(catalog) => {
                palette.entries = merged_command_palette_entries(catalog.commands);
                palette.error = None;
                palette.refresh_filter(selected_key);
            }
            Err(error) => {
                palette.error = Some(format!("Failed to load commands: {error} — {retry}"));
            }
        }
    }

    pub(super) fn on_command_resolved(
        &mut self,
        epoch: u64,
        session_id: Option<String>,
        command_key: String,
        result: Loaded<CommandDetail>,
    ) {
        let retry =
            self.action_key_phrase(ActionContext::CommandPalette, ActionId::Activate, "retries");
        let send = self.action_key_phrase(ActionContext::Chat, ActionId::SendMessage, "sends");
        let current_session = self.chat.session_id.clone();
        let Some(palette) = self.command_palette.as_mut().filter(|palette| {
            palette.epoch == epoch
                && palette.session_id == session_id
                && current_session == session_id
                && palette.resolving_key.as_deref() == Some(command_key.as_str())
        }) else {
            return;
        };
        self.command_palette_task = None;
        palette.resolving = false;
        palette.resolving_key = None;
        match result {
            Ok(detail) => {
                if !palette.original_composer.still_matches(&self.chat) {
                    palette.error = Some(
                        "Composer changed while resolving; draft was not replaced".to_string(),
                    );
                    return;
                }
                let selected_type = palette
                    .entries
                    .iter()
                    .find(|entry| entry.key() == command_key)
                    .and_then(|entry| match entry {
                        CommandPaletteEntry::Server(command) => Some(command.command_type.as_str()),
                        CommandPaletteEntry::Builtin(_) => None,
                    });
                let arguments = palette.arguments().to_string();
                let mut content = detail.content;
                if selected_type.is_some_and(|kind| kind.eq_ignore_ascii_case("workflow"))
                    && !arguments.is_empty()
                {
                    if !content.is_empty() {
                        content.push_str("\n\n");
                    }
                    content.push_str(&arguments);
                }
                self.install_command_draft(content);
                self.set_tab(Tab::Chat);
                self.close_command_palette();
                self.status_message = format!("Command loaded into composer — review; {send}");
            }
            Err(error) => {
                palette.error = Some(format!("Failed to resolve command: {error} — {retry}"));
            }
        }
    }

    pub(super) fn on_catalog_loaded(
        &mut self,
        epoch: u64,
        session_id: Option<String>,
        result: Loaded<ProviderCatalog>,
        session: Option<Loaded<VersionedSession>>,
    ) {
        let retry =
            self.action_key_phrase(ActionContext::ModelPicker, ActionId::Refresh, "retries");
        if self.chat.session_id != session_id {
            return;
        }
        if !self
            .model_picker
            .as_ref()
            .is_some_and(|picker| picker.epoch == epoch && picker.session_id == session_id)
        {
            return;
        }
        let selected_key = self
            .model_picker
            .as_ref()
            .filter(|picker| picker.epoch == epoch && picker.session_id == session_id)
            .and_then(ModelPicker::selected_model)
            .map(model_key);
        let reasoning_touched = self
            .model_picker
            .as_ref()
            .is_some_and(|picker| picker.epoch == epoch && picker.reasoning_touched);

        let (profile, profile_error) = match (session_id.as_deref(), session) {
            (None, None) => (None, None),
            (Some(expected), Some(Ok(versioned))) if versioned.summary.id == expected => {
                (Some(versioned), None)
            }
            (Some(_), Some(Ok(_))) => (
                None,
                Some("Session profile response belonged to a different session".to_string()),
            ),
            (Some(_), Some(Err(error))) => (
                None,
                Some(format!("Failed to load session profile: {error} — {retry}")),
            ),
            (Some(_), None) => (
                None,
                Some(format!("Session profile was not loaded — {retry}")),
            ),
            (None, Some(_)) => (
                None,
                Some("Unexpected session profile for a new chat".to_string()),
            ),
        };
        if let Some(versioned) = profile.as_ref() {
            self.chat.model.clone_from(&versioned.summary.model);
            self.chat.provider = versioned
                .summary
                .model_ref
                .as_ref()
                .map(|model_ref| model_ref.provider.clone())
                .or_else(|| versioned.summary.provider.clone());
            self.chat.reasoning_effort = versioned.summary.reasoning_effort;
        }
        let Some(picker) = self
            .model_picker
            .as_mut()
            .filter(|picker| picker.epoch == epoch && picker.session_id == session_id)
        else {
            return;
        };
        self.model_picker_task = None;
        picker.loading = false;
        picker.metadata_version = profile.as_ref().map(|value| value.metadata_version);
        if !reasoning_touched {
            if let Some(versioned) = profile.as_ref() {
                picker.reasoning_effort = versioned.summary.reasoning_effort;
            }
        }
        match result {
            Ok(mut catalog) => {
                catalog.models.retain(|model| {
                    !model.reference.provider.trim().is_empty()
                        && !model.reference.model.trim().is_empty()
                });
                let current = current_model_key(
                    &catalog.models,
                    self.chat.provider.as_deref(),
                    &self.chat.model,
                );
                sort_catalog_models(&mut catalog.models, current.as_ref(), &self.recent_models);
                picker.models = catalog.models;
                picker.error = picker
                    .models
                    .is_empty()
                    .then(|| format!("No models in provider catalog — {retry}"));
                picker.refresh_filter(selected_key);
            }
            Err(error) => {
                picker.error = Some(format!(
                    "Failed to load provider catalog: {error} — {retry}"
                ));
            }
        }
        if let Some(profile_error) = profile_error {
            picker.error = Some(match picker.error.take() {
                Some(error) => format!("{error}; {profile_error}"),
                None => profile_error,
            });
        }
    }

    pub(super) fn on_model_patched(
        &mut self,
        epoch: u64,
        session_id: String,
        model: CatalogModel,
        reasoning_effort: Option<ReasoningEffort>,
        result: Result<VersionedSession, SessionMutationFailure>,
    ) {
        let retry =
            self.action_key_phrase(ActionContext::ModelPicker, ActionId::Activate, "retries");
        let cancel =
            self.action_key_phrase(ActionContext::ModelPicker, ActionId::Cancel, "cancels");
        let Some(picker) = self.model_picker.as_mut().filter(|picker| {
            picker.epoch == epoch && picker.session_id.as_deref() == Some(session_id.as_str())
        }) else {
            return;
        };
        self.model_picker_task = None;
        picker.applying = false;
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            picker.error = Some(
                "Active session changed while applying the model — reopen the picker".to_string(),
            );
            return;
        }
        match result {
            Ok(updated) => {
                let provider = updated
                    .summary
                    .model_ref
                    .as_ref()
                    .map(|model_ref| model_ref.provider.as_str())
                    .or(updated.summary.provider.as_deref());
                if updated.summary.id != session_id
                    || updated.summary.model != model.reference.model
                    || provider != Some(model.reference.provider.as_str())
                    || updated.summary.reasoning_effort != reasoning_effort
                {
                    picker.error = Some(
                        "Server returned a different execution profile; refresh before retrying"
                            .to_string(),
                    );
                    picker.metadata_version = None;
                    return;
                }
                picker.metadata_version = Some(updated.metadata_version);
                self.commit_model_selection(model, updated.summary.reasoning_effort);
            }
            Err(error) => {
                if error.conflict {
                    picker.metadata_version = None;
                    picker.error = Some(format!(
                        "Session profile changed in another client: {error} — {retry}; {cancel}"
                    ));
                } else {
                    picker.error = Some(format!(
                        "Failed to update execution profile: {error} — {retry}; {cancel}"
                    ));
                }
            }
        }
    }
}
