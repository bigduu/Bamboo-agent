//! Input to the question modal. Borrow the active question for one local
//! transition, then perform any clipboard, dismissal or submission work.
use super::*;

enum QuestionEffect {
    None,
    Dismiss,
    Copy(String, &'static str),
    Submit(QuestionSubmission),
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

// Typed decisions support single-row movement only. Digits highlight a
// choice, but only Activate may advance a review or submit a decision.
fn approval_row(action: ActionId, current: usize, len: usize) -> Option<usize> {
    match action {
        ActionId::NavigateUp => Some(current.saturating_sub(1)),
        ActionId::NavigateDown => Some(current.saturating_add(1).min(len.saturating_sub(1))),
        _ => None,
    }
}

impl PermissionQuestion {
    fn clear_review(&mut self) {
        self.reviewed_matcher = None;
        self.global_scope_reviewed = false;
    }

    fn finish_inspection(&mut self) {
        match self.inspect_target.take() {
            Some(PermissionInspectTarget::Matcher {
                decision,
                matcher_index,
            }) => {
                self.reviewed_matcher = Some((decision, matcher_index));
            }
            Some(PermissionInspectTarget::GlobalScope { matcher_index }) => {
                self.reviewed_matcher = Some((PermissionDecisionKind::AllowGlobal, matcher_index));
                self.global_scope_reviewed = true;
            }
            Some(PermissionInspectTarget::Request) | None => {}
        }
    }

    fn inspection_target(&self) -> PermissionInspectTarget {
        match self.stage {
            PermissionStage::Decision => PermissionInspectTarget::Request,
            PermissionStage::Matcher(decision) => PermissionInspectTarget::Matcher {
                decision,
                matcher_index: self.matcher_selected,
            },
            PermissionStage::GlobalConfirm { matcher_index } => {
                PermissionInspectTarget::GlobalScope { matcher_index }
            }
        }
    }
}

impl ActiveQuestion {
    fn start_inspecting(&mut self) {
        self.inspecting = true;
        self.inspect_scroll = 0;
    }

    fn inspector_input(&mut self, action: Option<ActionId>) -> QuestionEffect {
        match action {
            Some(ActionId::Cancel) => {
                self.inspecting = false;
                self.inspect_scroll = 0;
                match &mut self.kind {
                    ActiveQuestionKind::Permission(p) => p.finish_inspection(),
                    ActiveQuestionKind::ChildApproval(child) => child.exact_reviewed = true,
                    _ => {}
                }
            }
            Some(ActionId::ToggleInspectorPane)
                if matches!(self.kind, ActiveQuestionKind::Clarification)
                    && !self.options.is_empty() =>
            {
                self.inspect_option = !self.inspect_option;
                self.inspect_scroll = 0;
            }
            Some(ActionId::CopyValue) => {
                return match &self.kind {
                    ActiveQuestionKind::Permission(p) => {
                        QuestionEffect::Copy(p.inspector_text(), "Copied exact permission details")
                    }
                    ActiveQuestionKind::ChildApproval(child) => QuestionEffect::Copy(
                        child.inspector_text(),
                        "Copied exact child approval details",
                    ),
                    ActiveQuestionKind::Clarification => {
                        let text = if self.inspect_option {
                            self.options.get(self.selected).cloned().unwrap_or_default()
                        } else {
                            self.question.clone()
                        };
                        QuestionEffect::Copy(text, "Copied exact text")
                    }
                    ActiveQuestionKind::PermissionUnavailable { .. } => QuestionEffect::None,
                };
            }
            other => self.navigate_inspector(other),
        }
        QuestionEffect::None
    }

    fn permission_input(&mut self, action: Option<ActionId>) -> QuestionEffect {
        let ActiveQuestionKind::Permission(p) = &mut self.kind else {
            return QuestionEffect::None;
        };
        if self.inspecting {
            return self.inspector_input(action);
        }
        let Some(action) = action else {
            return QuestionEffect::None;
        };
        match action {
            ActionId::Activate => return self.activate_permission(),
            ActionId::InspectValue => {
                p.inspect_target = Some(p.inspection_target());
                self.start_inspecting();
            }
            ActionId::Cancel => match p.stage {
                PermissionStage::Decision => return QuestionEffect::Dismiss,
                PermissionStage::Matcher(_) => {
                    p.stage = PermissionStage::Decision;
                    self.selected = 0;
                    p.clear_review();
                    p.inspect_target = None;
                    self.error = None;
                }
                PermissionStage::GlobalConfirm { .. } => {
                    p.stage = PermissionStage::Matcher(PermissionDecisionKind::AllowGlobal);
                    p.global_scope_reviewed = false;
                    p.inspect_target = None;
                }
            },
            _ => match p.stage {
                PermissionStage::Decision => {
                    let len = p.request.allowed_decisions.len();
                    if let Some(index) = approval_row(action, self.selected, len) {
                        self.selected = index;
                        self.error = None;
                    } else if let Some(index) = quick_answer_index(action).filter(|i| *i < len) {
                        self.selected = index;
                    }
                }
                PermissionStage::Matcher(_) => {
                    if let Some(index) = approval_row(
                        action,
                        p.matcher_selected,
                        p.request.suggested_matchers.len(),
                    ) {
                        p.matcher_selected = index;
                        // Even an arrow at the boundary invalidates the previous review.
                        p.clear_review();
                        self.error = None;
                    }
                }
                PermissionStage::GlobalConfirm { .. } => {}
            },
        }
        QuestionEffect::None
    }

    fn activate_permission(&mut self) -> QuestionEffect {
        let ActiveQuestionKind::Permission(p) = &mut self.kind else {
            return QuestionEffect::None;
        };
        let (decision, matcher, confirm_global) = match p.stage {
            PermissionStage::Decision => {
                let Some(&decision) = p.request.allowed_decisions.get(self.selected) else {
                    self.error = Some("The server did not supply an allowed decision".to_string());
                    return QuestionEffect::None;
                };
                if decision.remembers() {
                    if p.request.suggested_matchers.is_empty() {
                        self.error = Some(
                            "The server supplied no safe matcher for this remembered decision"
                                .to_string(),
                        );
                    } else {
                        p.matcher_selected = 0;
                        p.stage = PermissionStage::Matcher(decision);
                        p.clear_review();
                        self.error = None;
                    }
                    return QuestionEffect::None;
                }
                (decision, None, false)
            }
            PermissionStage::Matcher(decision) => {
                let matcher_index = p.matcher_selected;
                let global = decision == PermissionDecisionKind::AllowGlobal;
                if p.reviewed_matcher != Some((decision, matcher_index)) {
                    // Explicit inspection of a matcher alone does not count as
                    // reviewing its global scope.
                    p.inspect_target = Some(if global {
                        PermissionInspectTarget::GlobalScope { matcher_index }
                    } else {
                        PermissionInspectTarget::Matcher {
                            decision,
                            matcher_index,
                        }
                    });
                    self.start_inspecting();
                    self.error = Some(
                        "Review the exact remembered scope and matcher before submission"
                            .to_string(),
                    );
                    return QuestionEffect::None;
                }
                if global {
                    p.stage = PermissionStage::GlobalConfirm { matcher_index };
                    self.error = None;
                    return QuestionEffect::None;
                }
                (decision, Some(matcher_index), false)
            }
            PermissionStage::GlobalConfirm { matcher_index } => {
                if !p.global_scope_reviewed {
                    p.inspect_target = Some(PermissionInspectTarget::GlobalScope { matcher_index });
                    self.start_inspecting();
                    self.error = Some(
                        "Review the exact GLOBAL scope and matcher before confirmation".to_string(),
                    );
                    return QuestionEffect::None;
                }
                (
                    PermissionDecisionKind::AllowGlobal,
                    Some(matcher_index),
                    true,
                )
            }
        };
        match build_permission_decision(&p.request, decision, matcher, confirm_global) {
            Ok(receipt) => QuestionEffect::Submit(QuestionSubmission::Permission(receipt)),
            Err(error) => {
                self.error = Some(error);
                if confirm_global {
                    p.stage = PermissionStage::Decision;
                }
                QuestionEffect::None
            }
        }
    }

    fn child_approval_input(&mut self, action: Option<ActionId>) -> QuestionEffect {
        let ActiveQuestionKind::ChildApproval(child) = &mut self.kind else {
            return QuestionEffect::None;
        };
        if self.inspecting {
            return self.inspector_input(action);
        }
        let Some(action) = action else {
            return QuestionEffect::None;
        };
        match action {
            ActionId::Activate if self.selected == 0 && !child.exact_reviewed => {
                self.start_inspecting();
                self.error = Some(
                    "Review the exact child identity and resource before approval".to_string(),
                );
            }
            ActionId::Activate => {
                return QuestionEffect::Submit(QuestionSubmission::ChildApproval {
                    parent_session_id: child.parent_session_id.clone(),
                    child_session_id: child.child_session_id.clone(),
                    child_attempt: child.child_attempt,
                    request_id: child.request_id.clone(),
                    expected_version: child.version,
                    approved: self.selected == 0,
                })
            }
            ActionId::InspectValue => self.start_inspecting(),
            ActionId::Cancel => return QuestionEffect::Dismiss,
            _ => {
                if let Some(index) = approval_row(action, self.selected, 2)
                    .or_else(|| quick_answer_index(action).filter(|i| *i < 2))
                {
                    self.selected = index;
                }
            }
        }
        QuestionEffect::None
    }

    fn number_input(&mut self, key: KeyEvent, action: Option<ActionId>) {
        let Some(entry) = self.number_entry.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Backspace) => {
                entry.pop();
            }
            Some(ActionId::Cancel) => self.number_entry = None,
            Some(ActionId::Activate) => {
                let requested = entry.parse::<usize>().ok();
                self.number_entry = None;
                match requested.and_then(|number| number.checked_sub(1)) {
                    Some(index) if index < self.options.len() => {
                        self.selected = index;
                        self.error = None;
                    }
                    _ => self.error = Some("That option number does not exist".to_string()),
                }
            }
            _ => {
                if let Some(digit) = text_character(key).filter(char::is_ascii_digit) {
                    entry.push(digit);
                }
            }
        }
    }

    fn clarification_input(&mut self, key: KeyEvent, action: Option<ActionId>) -> QuestionEffect {
        if self.inspecting {
            return self.inspector_input(action);
        }
        if self.number_entry.is_some() {
            self.number_input(key, action);
            return QuestionEffect::None;
        }
        if action == Some(ActionId::InspectValue) {
            self.start_inspecting();
            self.inspect_option = false;
            return QuestionEffect::None;
        }
        if let Some(buf) = self.custom.as_mut() {
            match action {
                Some(ActionId::Activate) => {
                    if !buf.trim().is_empty() {
                        return QuestionEffect::Submit(QuestionSubmission::Clarification(
                            buf.clone(),
                        ));
                    }
                }
                Some(ActionId::Cancel) => {
                    if self.options.is_empty() {
                        return QuestionEffect::Dismiss;
                    }
                    self.custom_draft = self.custom.take().unwrap_or_default();
                }
                Some(ActionId::Backspace) => {
                    buf.pop();
                    self.error = None;
                }
                _ => {
                    if let Some(ch) = text_character(key) {
                        buf.push(ch);
                        self.error = None;
                    }
                }
            }
            return QuestionEffect::None;
        }
        if let Some(index) = picker_selection(action, self.selected, self.options.len(), 5) {
            self.selected = index;
            self.error = None;
            return QuestionEffect::None;
        }
        match action {
            Some(ActionId::CustomAnswer) if self.allow_custom => {
                self.custom = Some(std::mem::take(&mut self.custom_draft));
                self.error = None;
            }
            Some(ActionId::NumberAnswer) if !self.options.is_empty() => {
                self.number_entry = Some(String::new());
                self.error = None;
            }
            Some(ActionId::CopyValue) => {
                let text = self
                    .options
                    .get(self.selected)
                    .unwrap_or(&self.question)
                    .clone();
                return QuestionEffect::Copy(text, "Copied exact text");
            }
            Some(ActionId::Cancel) => return QuestionEffect::Dismiss,
            other => {
                let index = match other {
                    Some(ActionId::Activate) => Some(self.selected),
                    _ => other.and_then(quick_answer_index),
                };
                if let Some(answer) = index.and_then(|i| self.options.get(i)) {
                    return QuestionEffect::Submit(QuestionSubmission::Clarification(
                        answer.clone(),
                    ));
                }
            }
        }
        QuestionEffect::None
    }
}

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

    fn apply_question_effect(&mut self, effect: QuestionEffect) {
        match effect {
            QuestionEffect::Submit(answer) => self.submit_question(answer),
            QuestionEffect::Dismiss => self.dismiss_pending_question(),
            QuestionEffect::Copy(value, message) => match copy_via_osc52(&value) {
                Ok(()) => self.status_message = message.to_string(),
                Err(error) => {
                    self.notify(NoticeLevel::Error, format!("Failed to copy text: {error}"))
                }
            },
            QuestionEffect::None => {}
        }
    }

    // While an answer is in flight, neither a key nor a click may mutate
    // or dismiss the question. The global stop shortcut is handled earlier.
    fn editable_question(&mut self) -> Option<&mut ActiveQuestion> {
        self.pending_question.as_mut().filter(|q| !q.submitting)
    }

    pub(super) fn handle_permission_question_action(&mut self, action: Option<ActionId>) {
        if let Some(q) = self.editable_question() {
            let effect = q.permission_input(action);
            self.apply_question_effect(effect);
        }
    }

    pub(super) fn handle_child_approval_action(&mut self, action: Option<ActionId>) {
        if let Some(q) = self.editable_question() {
            let effect = q.child_approval_input(action);
            self.apply_question_effect(effect);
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

    pub(super) fn handle_question_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(self.pending_question_context(), key);
        match self.pending_question.as_ref().map(|q| &q.kind) {
            Some(ActiveQuestionKind::Permission(_)) => {
                self.handle_permission_question_action(action)
            }
            Some(ActiveQuestionKind::ChildApproval(_)) => self.handle_child_approval_action(action),
            Some(ActiveQuestionKind::PermissionUnavailable { .. }) => {
                self.handle_unavailable_permission_action(action)
            }
            Some(ActiveQuestionKind::Clarification) => {
                if let Some(q) = self.editable_question() {
                    let effect = q.clarification_input(key, action);
                    self.apply_question_effect(effect);
                }
            }
            None => {}
        }
    }
}
