//! Clarification and approval input. Keep typed decisions separate from display labels.
use super::*;

impl App {
    pub(super) fn dismiss_pending_question(&mut self) {
        self.supersede_pending_answer();
        self.dismissed_question = self.pending_question.take();
        let reopen = self.action_key_phrase(
            ActionContext::Global,
            ActionId::ReopenPendingQuestion,
            "reopens",
        );
        let stop =
            self.action_key_phrase(ActionContext::Global, ActionId::QuitOrStop, "stops the run");
        self.status_message =
            format!("Question dismissed (still pending on the server — {reopen}, {stop})");
    }

    fn quick_answer_index(action: ActionId) -> Option<usize> {
        match action {
            ActionId::QuickAnswer1 => Some(0),
            ActionId::QuickAnswer2 => Some(1),
            ActionId::QuickAnswer3 => Some(2),
            ActionId::QuickAnswer4 => Some(3),
            ActionId::QuickAnswer5 => Some(4),
            ActionId::QuickAnswer6 => Some(5),
            ActionId::QuickAnswer7 => Some(6),
            ActionId::QuickAnswer8 => Some(7),
            ActionId::QuickAnswer9 => Some(8),
            _ => None,
        }
    }

    pub(super) fn handle_permission_question_action(&mut self, action: Option<ActionId>) {
        enum Next {
            None,
            Dismiss,
            Submit(PermissionDecision),
            Copy(String),
        }

        let next = {
            let Some(question) = self.pending_question.as_mut() else {
                return;
            };
            if question.submitting {
                return;
            }
            let ActiveQuestionKind::Permission(permission) = &mut question.kind else {
                return;
            };
            if question.inspecting {
                match action {
                    Some(ActionId::Cancel) => {
                        match permission.inspect_target {
                            Some(PermissionInspectTarget::Matcher {
                                decision,
                                matcher_index,
                            }) => {
                                permission.reviewed_matcher = Some((decision, matcher_index));
                            }
                            Some(PermissionInspectTarget::GlobalScope { matcher_index }) => {
                                permission.reviewed_matcher =
                                    Some((PermissionDecisionKind::AllowGlobal, matcher_index));
                                permission.global_scope_reviewed = true;
                            }
                            Some(PermissionInspectTarget::Request) | None => {}
                        }
                        question.inspecting = false;
                        question.inspect_scroll = 0;
                        permission.inspect_target = None;
                        Next::None
                    }
                    Some(ActionId::CopyValue) => Next::Copy(permission.inspector_text()),
                    other => {
                        question.navigate_inspector(other);
                        Next::None
                    }
                }
            } else {
                match permission.stage {
                    PermissionStage::Decision => {
                        let len = permission.request.allowed_decisions.len();
                        match action {
                            Some(ActionId::NavigateUp) => {
                                question.selected = question.selected.saturating_sub(1);
                                question.error = None;
                                Next::None
                            }
                            Some(ActionId::NavigateDown) => {
                                question.selected = question
                                    .selected
                                    .saturating_add(1)
                                    .min(len.saturating_sub(1));
                                question.error = None;
                                Next::None
                            }
                            Some(quick) if Self::quick_answer_index(quick).is_some() => {
                                let index = Self::quick_answer_index(quick).unwrap_or_default();
                                if index < len {
                                    question.selected = index;
                                }
                                Next::None
                            }
                            Some(ActionId::Activate) => {
                                let Some(decision) = permission
                                    .request
                                    .allowed_decisions
                                    .get(question.selected)
                                    .copied()
                                else {
                                    question.error = Some(
                                        "The server did not supply an allowed decision".to_string(),
                                    );
                                    return;
                                };
                                if decision.remembers() {
                                    if permission.request.suggested_matchers.is_empty() {
                                        question.error = Some(
                                        "The server supplied no safe matcher for this remembered decision"
                                            .to_string(),
                                    );
                                        Next::None
                                    } else {
                                        permission.matcher_selected = 0;
                                        permission.stage = PermissionStage::Matcher(decision);
                                        permission.reviewed_matcher = None;
                                        permission.global_scope_reviewed = false;
                                        question.error = None;
                                        Next::None
                                    }
                                } else {
                                    match build_permission_decision(
                                        &permission.request,
                                        decision,
                                        None,
                                        false,
                                    ) {
                                        Ok(decision) => Next::Submit(decision),
                                        Err(error) => {
                                            question.error = Some(error);
                                            Next::None
                                        }
                                    }
                                }
                            }
                            Some(ActionId::InspectValue) => {
                                permission.inspect_target = Some(PermissionInspectTarget::Request);
                                question.inspecting = true;
                                question.inspect_scroll = 0;
                                Next::None
                            }
                            Some(ActionId::Cancel) => Next::Dismiss,
                            _ => Next::None,
                        }
                    }
                    PermissionStage::Matcher(decision) => {
                        let len = permission.request.suggested_matchers.len();
                        match action {
                            Some(ActionId::NavigateUp) => {
                                permission.matcher_selected =
                                    permission.matcher_selected.saturating_sub(1);
                                permission.reviewed_matcher = None;
                                permission.global_scope_reviewed = false;
                                question.error = None;
                                Next::None
                            }
                            Some(ActionId::NavigateDown) => {
                                permission.matcher_selected = permission
                                    .matcher_selected
                                    .saturating_add(1)
                                    .min(len.saturating_sub(1));
                                permission.reviewed_matcher = None;
                                permission.global_scope_reviewed = false;
                                question.error = None;
                                Next::None
                            }
                            Some(ActionId::Activate) => {
                                let selection = (decision, permission.matcher_selected);
                                if permission.reviewed_matcher != Some(selection) {
                                    permission.inspect_target =
                                        if decision == PermissionDecisionKind::AllowGlobal {
                                            Some(PermissionInspectTarget::GlobalScope {
                                                matcher_index: permission.matcher_selected,
                                            })
                                        } else {
                                            Some(PermissionInspectTarget::Matcher {
                                                decision,
                                                matcher_index: permission.matcher_selected,
                                            })
                                        };
                                    question.inspecting = true;
                                    question.inspect_scroll = 0;
                                    question.error = Some(
                                    "Review the exact remembered scope and matcher before submission"
                                        .to_string(),
                                );
                                    Next::None
                                } else if decision == PermissionDecisionKind::AllowGlobal {
                                    permission.stage = PermissionStage::GlobalConfirm {
                                        matcher_index: permission.matcher_selected,
                                    };
                                    question.error = None;
                                    Next::None
                                } else {
                                    match build_permission_decision(
                                        &permission.request,
                                        decision,
                                        Some(permission.matcher_selected),
                                        false,
                                    ) {
                                        Ok(decision) => Next::Submit(decision),
                                        Err(error) => {
                                            question.error = Some(error);
                                            Next::None
                                        }
                                    }
                                }
                            }
                            Some(ActionId::InspectValue) => {
                                permission.inspect_target =
                                    Some(PermissionInspectTarget::Matcher {
                                        decision,
                                        matcher_index: permission.matcher_selected,
                                    });
                                question.inspecting = true;
                                question.inspect_scroll = 0;
                                Next::None
                            }
                            Some(ActionId::Cancel) => {
                                permission.stage = PermissionStage::Decision;
                                question.selected = 0;
                                permission.reviewed_matcher = None;
                                permission.global_scope_reviewed = false;
                                permission.inspect_target = None;
                                question.error = None;
                                Next::None
                            }
                            _ => Next::None,
                        }
                    }
                    PermissionStage::GlobalConfirm { matcher_index } => match action {
                        Some(ActionId::Activate) if !permission.global_scope_reviewed => {
                            permission.inspect_target =
                                Some(PermissionInspectTarget::GlobalScope { matcher_index });
                            question.inspecting = true;
                            question.inspect_scroll = 0;
                            question.error = Some(
                                "Review the exact GLOBAL scope and matcher before confirmation"
                                    .to_string(),
                            );
                            Next::None
                        }
                        Some(ActionId::Activate) => {
                            match build_permission_decision(
                                &permission.request,
                                PermissionDecisionKind::AllowGlobal,
                                Some(matcher_index),
                                true,
                            ) {
                                Ok(decision) => Next::Submit(decision),
                                Err(error) => {
                                    question.error = Some(error);
                                    permission.stage = PermissionStage::Decision;
                                    Next::None
                                }
                            }
                        }
                        Some(ActionId::InspectValue) => {
                            permission.inspect_target =
                                Some(PermissionInspectTarget::GlobalScope { matcher_index });
                            question.inspecting = true;
                            question.inspect_scroll = 0;
                            Next::None
                        }
                        Some(ActionId::Cancel) => {
                            permission.stage =
                                PermissionStage::Matcher(PermissionDecisionKind::AllowGlobal);
                            permission.global_scope_reviewed = false;
                            permission.inspect_target = None;
                            Next::None
                        }
                        _ => Next::None,
                    },
                }
            }
        };

        match next {
            Next::Submit(decision) => {
                self.submit_question(QuestionSubmission::Permission(decision))
            }
            Next::Dismiss => self.dismiss_pending_question(),
            Next::Copy(value) => match copy_via_osc52(&value) {
                Ok(()) => self.status_message = "Copied exact permission details".to_string(),
                Err(error) => {
                    self.notify(NoticeLevel::Error, format!("Failed to copy text: {error}"))
                }
            },
            Next::None => {}
        }
    }

    pub(super) fn handle_child_approval_action(&mut self, action: Option<ActionId>) {
        enum Next {
            None,
            Dismiss,
            Copy(String),
            Submit {
                parent_session_id: String,
                child_session_id: String,
                child_attempt: u32,
                request_id: String,
                expected_version: u64,
                approved: bool,
            },
        }
        let next = {
            let Some(question) = self.pending_question.as_mut() else {
                return;
            };
            if question.submitting {
                return;
            }
            let ActiveQuestionKind::ChildApproval(child) = &mut question.kind else {
                return;
            };
            if question.inspecting {
                match action {
                    Some(ActionId::Cancel) => {
                        question.inspecting = false;
                        question.inspect_scroll = 0;
                        child.exact_reviewed = true;
                        Next::None
                    }
                    Some(ActionId::CopyValue) => Next::Copy(child.inspector_text()),
                    other => {
                        question.navigate_inspector(other);
                        Next::None
                    }
                }
            } else {
                match action {
                    Some(ActionId::NavigateUp) => {
                        question.selected = question.selected.saturating_sub(1);
                        Next::None
                    }
                    Some(ActionId::NavigateDown) => {
                        question.selected = question.selected.saturating_add(1).min(1);
                        Next::None
                    }
                    Some(quick) if Self::quick_answer_index(quick).is_some() => {
                        let index = Self::quick_answer_index(quick).unwrap_or_default();
                        if index < 2 {
                            question.selected = index;
                        }
                        Next::None
                    }
                    Some(ActionId::Activate) if question.selected == 0 && !child.exact_reviewed => {
                        question.inspecting = true;
                        question.inspect_scroll = 0;
                        question.error = Some(
                            "Review the exact child identity and resource before approval"
                                .to_string(),
                        );
                        Next::None
                    }
                    Some(ActionId::Activate) => Next::Submit {
                        parent_session_id: child.parent_session_id.clone(),
                        child_session_id: child.child_session_id.clone(),
                        child_attempt: child.child_attempt,
                        request_id: child.request_id.clone(),
                        expected_version: child.version,
                        approved: question.selected == 0,
                    },
                    Some(ActionId::InspectValue) => {
                        question.inspecting = true;
                        question.inspect_scroll = 0;
                        Next::None
                    }
                    Some(ActionId::Cancel) => Next::Dismiss,
                    _ => Next::None,
                }
            }
        };
        match next {
            Next::Submit {
                parent_session_id,
                child_session_id,
                child_attempt,
                request_id,
                expected_version,
                approved,
            } => self.submit_question(QuestionSubmission::ChildApproval {
                parent_session_id,
                child_session_id,
                child_attempt,
                request_id,
                expected_version,
                approved,
            }),
            Next::Copy(value) => match copy_via_osc52(&value) {
                Ok(()) => self.status_message = "Copied exact child approval details".to_string(),
                Err(error) => {
                    self.notify(NoticeLevel::Error, format!("Failed to copy text: {error}"))
                }
            },
            Next::Dismiss => self.dismiss_pending_question(),
            Next::None => {}
        }
    }

    fn handle_unavailable_permission_action(&mut self, action: Option<ActionId>) {
        match action {
            Some(ActionId::Activate) => {
                if let Some(session_id) = self.chat.session_id.clone() {
                    self.status_message =
                        "Retrying typed permission contract recovery...".to_string();
                    self.reconcile_pending_question_after_stream_connect(session_id);
                }
            }
            Some(ActionId::Cancel) => self.dismiss_pending_question(),
            _ => {}
        }
    }

    /// Drive the pending-question modal. Returns an answer to submit (if the
    /// keystroke commits one) without holding a borrow across the async submit.
    pub(super) fn handle_question_key(&mut self, key: KeyEvent) {
        enum QAction {
            None,
            Dismiss,
            CloseCustom,
            Submit(String),
            Copy(String),
        }

        let context = self.pending_question_context();
        let key_action = self.resolve_context_action(context, key);

        match self
            .pending_question
            .as_ref()
            .map(|question| &question.kind)
        {
            Some(ActiveQuestionKind::Permission(_)) => {
                self.handle_permission_question_action(key_action);
                return;
            }
            Some(ActiveQuestionKind::PermissionUnavailable { .. }) => {
                self.handle_unavailable_permission_action(key_action);
                return;
            }
            Some(ActiveQuestionKind::ChildApproval(_)) => {
                self.handle_child_approval_action(key_action);
                return;
            }
            _ => {}
        }

        let action = {
            let Some(q) = self.pending_question.as_mut() else {
                return;
            };
            if q.submitting {
                // An answer POST is in flight: swallow every key. This both
                // prevents a double-submit on repeated Enter and keeps the
                // question from being dismissed/mutated out from under the
                // request (Ctrl+C at the top of `handle_key` still preempts).
                return;
            }

            if q.inspecting {
                match key_action {
                    Some(ActionId::Cancel) => {
                        q.inspecting = false;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    Some(ActionId::ToggleInspectorPane) if !q.options.is_empty() => {
                        q.inspect_option = !q.inspect_option;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    Some(ActionId::CopyValue) => {
                        let value = if q.inspect_option {
                            q.options.get(q.selected).cloned().unwrap_or_default()
                        } else {
                            q.question.clone()
                        };
                        QAction::Copy(value)
                    }
                    other => {
                        q.navigate_inspector(other);
                        QAction::None
                    }
                }
            } else if let Some(entry) = q.number_entry.as_mut() {
                match key_action {
                    Some(ActionId::Backspace) => {
                        entry.pop();
                        QAction::None
                    }
                    Some(ActionId::Cancel) => {
                        q.number_entry = None;
                        QAction::None
                    }
                    Some(ActionId::Activate) => {
                        let requested = entry.parse::<usize>().ok();
                        q.number_entry = None;
                        match requested.and_then(|number| number.checked_sub(1)) {
                            Some(index) if index < q.options.len() => {
                                q.selected = index;
                                q.error = None;
                            }
                            _ => {
                                q.error = Some("That option number does not exist".to_string());
                            }
                        }
                        QAction::None
                    }
                    _ => {
                        if let Some(digit) = text_character(key).filter(char::is_ascii_digit) {
                            entry.push(digit);
                        }
                        QAction::None
                    }
                }
            } else if let Some(buf) = q.custom.as_mut() {
                // Free-text entry mode.
                match key_action {
                    Some(ActionId::Activate) => {
                        if buf.trim().is_empty() {
                            QAction::None
                        } else {
                            QAction::Submit(buf.clone())
                        }
                    }
                    Some(ActionId::Cancel) => {
                        // Back to option-select if there were options, else dismiss.
                        if q.options.is_empty() {
                            QAction::Dismiss
                        } else {
                            QAction::CloseCustom
                        }
                    }
                    Some(ActionId::Backspace) => {
                        buf.pop();
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::InspectValue) => {
                        q.inspecting = true;
                        q.inspect_option = false;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    _ => {
                        if let Some(character) = text_character(key) {
                            buf.push(character);
                            q.error = None;
                        }
                        QAction::None
                    }
                }
            } else {
                // Option-select mode.
                match key_action {
                    Some(ActionId::NavigateUp) => {
                        q.selected = q.selected.saturating_sub(1);
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::NavigateDown) => {
                        if q.selected + 1 < q.options.len() {
                            q.selected += 1;
                        }
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::PageUp) => {
                        q.selected = q.selected.saturating_sub(5);
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::PageDown) => {
                        q.selected = q
                            .selected
                            .saturating_add(5)
                            .min(q.options.len().saturating_sub(1));
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::JumpFirst) => {
                        q.selected = 0;
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::JumpLast) => {
                        q.selected = q.options.len().saturating_sub(1);
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::CustomAnswer) if q.allow_custom => {
                        // Switch to free-text entry without discarding a draft
                        // entered before dismissal/session switching.
                        q.custom = Some(std::mem::take(&mut q.custom_draft));
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::NumberAnswer) if !q.options.is_empty() => {
                        q.number_entry = Some(String::new());
                        q.error = None;
                        QAction::None
                    }
                    Some(ActionId::InspectValue) => {
                        q.inspecting = true;
                        q.inspect_option = false;
                        q.inspect_scroll = 0;
                        QAction::None
                    }
                    Some(ActionId::CopyValue) => {
                        let value = q
                            .options
                            .get(q.selected)
                            .cloned()
                            .unwrap_or_else(|| q.question.clone());
                        QAction::Copy(value)
                    }
                    Some(ActionId::Activate) => q
                        .options
                        .get(q.selected)
                        .cloned()
                        .map(QAction::Submit)
                        .unwrap_or(QAction::None),
                    Some(
                        quick @ (ActionId::QuickAnswer1
                        | ActionId::QuickAnswer2
                        | ActionId::QuickAnswer3
                        | ActionId::QuickAnswer4
                        | ActionId::QuickAnswer5
                        | ActionId::QuickAnswer6
                        | ActionId::QuickAnswer7
                        | ActionId::QuickAnswer8
                        | ActionId::QuickAnswer9),
                    ) => {
                        let idx = match quick {
                            ActionId::QuickAnswer1 => 0,
                            ActionId::QuickAnswer2 => 1,
                            ActionId::QuickAnswer3 => 2,
                            ActionId::QuickAnswer4 => 3,
                            ActionId::QuickAnswer5 => 4,
                            ActionId::QuickAnswer6 => 5,
                            ActionId::QuickAnswer7 => 6,
                            ActionId::QuickAnswer8 => 7,
                            ActionId::QuickAnswer9 => 8,
                            _ => unreachable!(),
                        };
                        q.options
                            .get(idx)
                            .cloned()
                            .map(QAction::Submit)
                            .unwrap_or(QAction::None)
                    }
                    Some(ActionId::Cancel) => QAction::Dismiss,
                    _ => QAction::None,
                }
            }
        };

        match action {
            QAction::Submit(answer) => {
                self.submit_question(QuestionSubmission::Clarification(answer))
            }
            QAction::CloseCustom => {
                if let Some(question) = self.pending_question.as_mut() {
                    question.custom_draft = question.custom.take().unwrap_or_default();
                }
            }
            QAction::Copy(value) => match copy_via_osc52(&value) {
                Ok(()) => self.status_message = "Copied exact text".to_string(),
                Err(error) => {
                    self.notify(NoticeLevel::Error, format!("Failed to copy text: {error}"))
                }
            },
            QAction::Dismiss => self.dismiss_pending_question(),
            QAction::None => {}
        }
    }
}
