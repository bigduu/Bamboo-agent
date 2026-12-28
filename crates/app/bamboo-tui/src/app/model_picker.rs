//! Model catalog selection and reasoning preferences.
use super::*;

impl App {
    // ── Searchable model picker (Ctrl+O) ──

    pub(super) fn open_model_picker(&mut self) {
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

    pub(super) fn close_model_picker(&mut self) {
        if let Some(task) = self.model_picker_task.take() {
            task.abort();
        }
        self.model_picker = None;
    }

    pub(super) fn handle_model_picker_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ModelPicker, key);
        let Some(picker) = self.model_picker.as_mut().filter(|p| !p.applying) else {
            return;
        };
        if let Some(edit) = FilterEdit::from_key(action, key) {
            let preserve = picker.selected_model().map(model_key);
            edit.apply(&mut picker.query);
            picker.refresh_filter(preserve);
        } else if let Some(selected) =
            picker_selection(action, picker.selected, picker.visible.len())
        {
            picker.selected = selected;
        } else {
            match action {
                Some(ActionId::Activate) => {
                    if let Some(model) = picker.selected_model().cloned() {
                        self.apply_model(model);
                    }
                }
                Some(ActionId::PreviousReasoningEffort) => picker.cycle_reasoning_effort(-1),
                Some(ActionId::NextReasoningEffort) => picker.cycle_reasoning_effort(1),
                Some(ActionId::Cancel) => self.close_model_picker(),
                Some(ActionId::Refresh) => self.reload_model_catalog(),
                _ => {}
            }
        }
    }

    /// Apply only after the server accepts the active-session PATCH. This
    /// avoids the old half-applied state where the local badge changed and the
    /// modal closed even though persistence failed.
    pub(super) fn apply_model(&mut self, model: CatalogModel) {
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

    pub(super) fn commit_model_selection(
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
