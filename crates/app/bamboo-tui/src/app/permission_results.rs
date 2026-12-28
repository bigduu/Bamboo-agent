use super::*;
use crate::api::{PermissionMutationFailure, SessionMutationFailure, VersionedSession};
use crate::event::Loaded;

/// Ignore a completion that belongs to an editor that has since been replaced.
fn finish_submission(
    editor: &mut Option<PermissionEditor>,
    epoch: u64,
) -> Option<&mut PermissionEditor> {
    let editor = editor.as_mut().filter(|editor| editor.epoch == epoch)?;
    editor.submitting = false;
    Some(editor)
}

impl App {
    pub(super) fn on_permission_diagnosed(
        &mut self,
        epoch: u64,
        result: Loaded<serde_json::Value>,
    ) {
        let Some(editor) = finish_submission(&mut self.permission_editor, epoch) else {
            return;
        };
        match result {
            Ok(outcome) => {
                self.permission_editor = None;
                self.config.permissions.diagnosis = Some(outcome);
                self.notify(NoticeLevel::Info, "Permission diagnosis completed");
            }
            Err(error) => {
                editor.error = Some(error.clone());
                self.notify(NoticeLevel::Error, error);
            }
        }
    }

    pub(super) fn on_permission_policy_loaded(
        &mut self,
        epoch: u64,
        result: Loaded<PermissionPolicyResponse>,
    ) {
        if epoch != self.permission_policy_epoch {
            return;
        }
        self.config.permissions.loading = false;
        match result {
            Ok(snapshot) => {
                if self
                    .config
                    .permissions
                    .snapshot
                    .as_ref()
                    .is_some_and(|current| current.revision > snapshot.revision)
                {
                    return;
                }
                let global_confirmation_invalidated = self
                    .permission_rule_confirm
                    .as_ref()
                    .is_some_and(|confirm| confirm.expected_revision != snapshot.revision);
                if global_confirmation_invalidated {
                    self.permission_rule_confirm = None;
                    if let Some(editor) = self.permission_editor.as_mut() {
                        editor.expected_revision = snapshot.revision;
                        editor.refresh_revision_on_load = false;
                        editor.error = Some(
                                    "Global allow confirmation expired after the policy changed; review the draft and confirm again."
                                        .to_string(),
                                );
                    }
                }
                let selected_id = self
                    .config
                    .permissions
                    .selected_rule()
                    .map(|rule| rule.id.clone());
                self.config.permissions.selected = selected_id
                    .and_then(|id| {
                        snapshot
                            .policy
                            .durable_rules
                            .iter()
                            .position(|rule| rule.id == id)
                    })
                    .unwrap_or(0)
                    .min(snapshot.policy.durable_rules.len().saturating_sub(1));
                if let Some(editor) = self
                    .permission_editor
                    .as_mut()
                    .filter(|editor| editor.refresh_revision_on_load)
                {
                    editor.expected_revision = snapshot.revision;
                    editor.refresh_revision_on_load = false;
                }
                self.config.permissions.snapshot = Some(snapshot);
                self.config.permissions.error = None;
                if global_confirmation_invalidated {
                    self.notify(
                        NoticeLevel::Warn,
                        "Global allow confirmation invalidated by a newer policy revision",
                    );
                }
            }
            Err(error) => self.config.permissions.error = Some(error),
        }
    }

    pub(super) fn on_permission_rule_saved(
        &mut self,
        epoch: u64,
        result: Result<PermissionPolicyResponse, PermissionMutationFailure>,
    ) {
        if let Some(confirm) = self
            .permission_rule_confirm
            .as_mut()
            .filter(|confirm| confirm.epoch == epoch)
        {
            confirm.submitting = false;
        }
        let Some(editor) = finish_submission(&mut self.permission_editor, epoch) else {
            return;
        };
        match result {
            Ok(snapshot) => {
                self.permission_policy_epoch = self.permission_policy_epoch.wrapping_add(1);
                let selected_id = match &editor.mode {
                    PermissionEditorMode::Edit { rule_id } => Some(rule_id.clone()),
                    PermissionEditorMode::Create => serde_json::from_str::<DurablePermissionRule>(
                        &editor.textarea.lines().join("\n"),
                    )
                    .ok()
                    .map(|rule| rule.id),
                    PermissionEditorMode::Diagnose => None,
                };
                self.permission_rule_confirm = None;
                self.permission_editor = None;
                self.config.permissions.selected = selected_id
                    .and_then(|id| {
                        snapshot
                            .policy
                            .durable_rules
                            .iter()
                            .position(|rule| rule.id == id)
                    })
                    .unwrap_or(0);
                self.config.permissions.snapshot = Some(snapshot);
                self.config.permissions.error = None;
                self.notify(NoticeLevel::Info, "Permission rule saved");
            }
            Err(error) => {
                let conflict = error.conflict;
                let message = error.to_string();
                editor.refresh_revision_on_load = conflict;
                editor.error = Some(if conflict {
                    format!(
                        "Policy revision changed; draft preserved and policy is refreshing. Review, then save again. {message}"
                    )
                } else {
                    message.clone()
                });
                if conflict {
                    // The CAS token and exact rule body reviewed by the
                    // operator are stale. Never silently rebase a
                    // global authorization confirmation.
                    self.permission_rule_confirm = None;
                    self.load_permission_policy();
                } else if let Some(confirm) = self
                    .permission_rule_confirm
                    .as_mut()
                    .filter(|confirm| confirm.epoch == epoch)
                {
                    confirm.error = Some(message.clone());
                }
                self.notify(NoticeLevel::Error, message);
            }
        }
    }

    pub(super) fn on_permission_rule_deleted(
        &mut self,
        rule_id: String,
        result: Result<PermissionPolicyResponse, PermissionMutationFailure>,
    ) {
        let Some(confirm) = self
            .permission_delete
            .as_mut()
            .filter(|confirm| confirm.rule_id == rule_id)
        else {
            return;
        };
        confirm.submitting = false;
        match result {
            Ok(snapshot) => {
                self.permission_policy_epoch = self.permission_policy_epoch.wrapping_add(1);
                self.permission_delete = None;
                self.config.permissions.selected = self
                    .config
                    .permissions
                    .selected
                    .min(snapshot.policy.durable_rules.len().saturating_sub(1));
                self.config.permissions.snapshot = Some(snapshot);
                self.notify(
                    NoticeLevel::Info,
                    format!("Deleted permission rule {rule_id}"),
                );
            }
            Err(error) => {
                let conflict = error.conflict;
                let message = error.to_string();
                if conflict {
                    // Never silently rebase a destructive confirmation
                    // onto a different rule body/revision. Refresh the
                    // list and require the operator to inspect and open
                    // a new confirmation.
                    self.permission_delete = None;
                } else if let Some(confirm) = self.permission_delete.as_mut() {
                    confirm.error = Some(message.clone());
                }
                if conflict {
                    self.load_permission_policy();
                }
                self.notify(NoticeLevel::Error, message);
            }
        }
    }

    pub(super) fn on_permission_mode_loaded(
        &mut self,
        epoch: u64,
        session_id: String,
        result: Loaded<VersionedSession>,
    ) {
        if epoch != self.permission_mode_epoch
            || self.chat.session_id.as_deref() != Some(session_id.as_str())
        {
            return;
        }
        match result {
            Ok(versioned) => {
                let from = if versioned.summary.permission_mode == SessionPermissionMode::Default
                    && versioned.summary.bypass_permissions
                {
                    SessionPermissionMode::Bypass
                } else {
                    versioned.summary.permission_mode
                };
                let to = if from == SessionPermissionMode::Bypass {
                    SessionPermissionMode::Default
                } else {
                    SessionPermissionMode::Bypass
                };
                self.permission_mode_confirm = Some(PermissionModeConfirm {
                    epoch,
                    session_id,
                    from,
                    to,
                    metadata_version: versioned.metadata_version,
                    error: None,
                    submitting: false,
                });
                self.status_message = "Review the permission-mode warning".to_string();
            }
            Err(error) => self.notify(
                NoticeLevel::Error,
                format!("Could not load current permission mode: {error}"),
            ),
        }
    }

    pub(super) fn on_permission_mode_patched(
        &mut self,
        epoch: u64,
        session_id: String,
        result: Result<VersionedSession, SessionMutationFailure>,
    ) {
        if epoch != self.permission_mode_epoch
            || self.chat.session_id.as_deref() != Some(session_id.as_str())
            || self
                .permission_mode_confirm
                .as_ref()
                .is_none_or(|confirm| confirm.epoch != epoch)
        {
            return;
        }
        match result {
            Ok(versioned) => {
                self.chat.permission_mode = versioned.summary.permission_mode;
                self.chat.bypass_permissions = versioned.summary.bypass_permissions;
                self.permission_mode_confirm = None;
                self.notify(
                    if self.chat.permission_mode == SessionPermissionMode::Bypass {
                        NoticeLevel::Warn
                    } else {
                        NoticeLevel::Info
                    },
                    format!(
                        "Session permission mode is now {}",
                        self.chat.permission_mode.label()
                    ),
                );
            }
            Err(error) if error.conflict => {
                if let Some(confirm) = self.permission_mode_confirm.as_mut() {
                    confirm.error = Some(
                                "Session changed concurrently; current state is being refetched. You must confirm again."
                                    .to_string(),
                            );
                    confirm.submitting = false;
                }
                self.fetch_permission_mode(session_id);
            }
            Err(error) => {
                let message = error.to_string();
                if let Some(confirm) = self.permission_mode_confirm.as_mut() {
                    confirm.error = Some(message.clone());
                    confirm.submitting = false;
                }
                self.notify(NoticeLevel::Error, message);
            }
        }
    }

    pub(super) fn on_child_approval_snapshot_loaded(
        &mut self,
        epoch: u64,
        session_id: String,
        result: Loaded<SubagentSnapshotResponse>,
    ) {
        if epoch != self.child_approval_snapshot_epoch
            || self.chat.session_id.as_deref() != Some(session_id.as_str())
        {
            return;
        }
        match result {
            Ok(snapshot) => {
                if snapshot.schema_version != 1 {
                    self.notify(
                        NoticeLevel::Error,
                        format!(
                            "Unsupported child-approval snapshot schema {}",
                            snapshot.schema_version
                        ),
                    );
                    return;
                }
                if snapshot.approvals_revision < self.child_approval_revision {
                    return;
                }
                self.child_approval_revision = snapshot.approvals_revision;
                self.pending_child_approvals = snapshot
                    .approvals
                    .into_iter()
                    .filter(|record| {
                        record.parent_session_id == session_id
                            && record.state == ChildApprovalState::Pending
                    })
                    .map(|record| QueuedChildApproval {
                        record,
                        authoritative: true,
                    })
                    .collect();
                self.sync_subagent_tree_permissions();

                let active_match = self.pending_question.as_ref().and_then(|question| {
                    matches!(question.kind, ActiveQuestionKind::ChildApproval(_)).then(|| {
                        self.pending_child_approvals
                            .iter()
                            .find(|queued| {
                                Self::child_question_matches_record(question, &queued.record)
                            })
                            .cloned()
                    })
                });
                match active_match {
                    Some(Some(queued)) => {
                        if let Some(question) = self.pending_question.as_mut() {
                            Self::refresh_child_question(question, &queued);
                        }
                    }
                    Some(None)
                        if self
                            .pending_question
                            .as_ref()
                            .is_some_and(|question| !question.submitting) =>
                    {
                        self.supersede_pending_answer();
                        self.pending_question = None;
                    }
                    _ => {}
                }

                let dismissed_match = self.dismissed_question.as_ref().and_then(|question| {
                    matches!(question.kind, ActiveQuestionKind::ChildApproval(_)).then(|| {
                        self.pending_child_approvals
                            .iter()
                            .find(|queued| {
                                Self::child_question_matches_record(question, &queued.record)
                            })
                            .cloned()
                    })
                });
                match dismissed_match {
                    Some(Some(queued)) => {
                        if let Some(question) = self.dismissed_question.as_mut() {
                            Self::refresh_child_question(question, &queued);
                        }
                    }
                    Some(None) => self.dismissed_question = None,
                    None => {}
                }
                self.show_next_child_approval();
            }
            Err(error) => {
                if let Some(question) = self.pending_question.as_mut().filter(|question| {
                    matches!(question.kind, ActiveQuestionKind::ChildApproval(_))
                        && question.identity_syncing
                }) {
                    question.error = Some(format!(
                        "Could not recover exact child approval identity: {error}"
                    ));
                }
                self.notify(
                    NoticeLevel::Error,
                    format!("Failed to reconcile child approvals: {error}"),
                );
            }
        }
    }
}
