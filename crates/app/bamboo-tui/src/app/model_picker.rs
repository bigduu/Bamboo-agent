//! Model catalog selection and reasoning preferences.
use super::*;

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

    pub(super) fn set_reasoning_effort(&mut self, effort: Option<ReasoningEffort>) {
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

    pub(super) fn refresh_filter(&mut self, preserve: Option<(String, String)>) {
        // Provider groups already have their own order, independent of the fuzzy score.
        self.visible = matching_indices(&self.models, &self.query, model_search_text);
        self.selected = selected_index(
            &self.models,
            &self.visible,
            preserve,
            |m, (provider, name)| &m.reference.provider == provider && &m.reference.model == name,
        );
    }
}

const MAX_RECENT_MODELS: usize = 8;

pub(super) fn model_key(model: &CatalogModel) -> (String, String) {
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

pub(super) fn current_model_key(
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

pub(super) fn sort_catalog_models(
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
            picker_selection(action, picker.selected, picker.visible.len(), 8)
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
