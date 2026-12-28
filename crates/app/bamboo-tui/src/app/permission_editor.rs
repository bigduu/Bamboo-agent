//! Policy, rule and mode editors and their confirmation steps.
use super::*;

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

impl App {
    pub(super) fn open_permission_policy(&mut self) {
        self.set_tab(Tab::Config);
        self.config.view = ConfigView::Permissions;
        self.load_permission_policy();
    }

    pub(super) fn load_permission_policy(&mut self) {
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

    pub(super) fn open_permission_editor(&mut self, mode: PermissionEditorMode, json: String) {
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

    pub(super) fn handle_permissions_key(&mut self, key: KeyEvent) {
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

    pub(super) fn handle_permission_editor_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::PermissionEditor, key);
        if self
            .permission_editor
            .as_ref()
            .is_some_and(|editor| editor.submitting)
        {
            return;
        }
        if action == Some(ActionId::Cancel) {
            self.permission_editor = None;
            self.status_message = "Permission edit cancelled".to_string();
            return;
        }
        if action == Some(ActionId::SavePermissionForm) {
            let Some(editor) = self.permission_editor.as_ref() else {
                return;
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
                            return;
                        }
                    };
                    if let PermissionEditorMode::Edit { rule_id } = &mode {
                        if &rule.id != rule_id {
                            if let Some(editor) = self.permission_editor.as_mut() {
                                editor.error =
                                    Some(format!("Rule id must remain '{rule_id}' while editing"));
                            }
                            return;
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
                            return;
                        }
                    };
                    let Some(tx) = self.event_tx.clone() else {
                        if let Some(editor) = self.permission_editor.as_mut() {
                            editor.error = Some("TUI event loop is unavailable".to_string());
                        }
                        return;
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
            return;
        }
        if action.is_none() {
            if let Some(editor) = self.permission_editor.as_mut() {
                editor.error = None;
                if text_widget_input_allowed(key) {
                    editor.textarea.input(key);
                }
            }
        }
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

    pub(super) fn handle_permission_rule_confirm_key(&mut self, key: KeyEvent) {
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

    pub(super) fn handle_permission_delete_confirm_key(&mut self, key: KeyEvent) {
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

    pub(super) fn begin_permission_mode_toggle(&mut self) {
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

    pub(super) fn invalidate_permission_mode_context(&mut self) {
        self.permission_mode_epoch = self.permission_mode_epoch.wrapping_add(1);
        self.permission_mode_confirm = None;
    }

    pub(super) fn fetch_permission_mode(&mut self, session_id: String) {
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

    pub(super) fn handle_permission_mode_confirm_key(&mut self, key: KeyEvent) {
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
}
