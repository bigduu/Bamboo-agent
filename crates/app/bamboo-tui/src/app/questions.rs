//! Typed question contracts, drafts and the fields carried by a submitted answer.
use super::*;

/// An agent question awaiting the operator's answer, driven by the modal.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QuestionIdentity {
    pub session_id: String,
    pub tool_call_id: Option<String>,
    /// Child approval generation. Parent permissions and clarifications leave
    /// these unset; child approvals require both values so a terminal event or
    /// late HTTP response from an older attempt cannot close a newer prompt
    /// that reused the same request id.
    pub child_session_id: Option<String>,
    pub child_attempt: Option<u32>,
    pub child_version: Option<u64>,
    /// Server-issued generation for parent permission requests whose provider
    /// tool-call id may be reused in a later round.
    pub permission_generation: Option<String>,
    /// Fallback discriminator for older/external events that do not carry a
    /// tool-call id. The server-side optimistic guard is available whenever
    /// `tool_call_id` is present; this keeps local replay/draft state separate
    /// even for legacy events.
    pub question: String,
}

impl QuestionIdentity {
    fn new(session_id: String, tool_call_id: Option<String>, question: String) -> Self {
        let fallback_question = if tool_call_id.is_none() {
            question
        } else {
            String::new()
        };
        Self {
            session_id,
            tool_call_id,
            child_session_id: None,
            child_attempt: None,
            child_version: None,
            permission_generation: None,
            question: fallback_question,
        }
    }

    fn permission(session_id: String, request_id: String, request_generation: String) -> Self {
        Self {
            session_id,
            tool_call_id: Some(request_id),
            child_session_id: None,
            child_attempt: None,
            child_version: None,
            permission_generation: Some(request_generation),
            question: String::new(),
        }
    }

    fn child(
        parent_session_id: String,
        child_session_id: String,
        request_id: String,
        child_attempt: u32,
        child_version: u64,
    ) -> Self {
        Self {
            session_id: parent_session_id,
            tool_call_id: Some(request_id),
            child_session_id: Some(child_session_id),
            child_attempt: Some(child_attempt),
            child_version: Some(child_version),
            permission_generation: None,
            question: String::new(),
        }
    }
}

pub(super) const MAX_QUESTION_DRAFTS: usize = 64;

/// Draft cache key. Typed questions are keyed by their durable tool-call id;
/// legacy questions additionally retain the visible contract so a later
/// `/pending` hydration cannot carry text onto a different prompt that happens
/// to reuse the same question label.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct QuestionDraftKey {
    pub(super) identity: QuestionIdentity,
    fallback_options: Vec<String>,
    fallback_allow_custom: bool,
}

impl QuestionDraftKey {
    pub(super) fn new(
        session_id: String,
        tool_call_id: Option<String>,
        question: String,
        options: Vec<String>,
        allow_custom: bool,
    ) -> Self {
        let legacy = tool_call_id.is_none();
        Self {
            identity: QuestionIdentity::new(session_id, tool_call_id, question),
            fallback_options: if legacy { options } else { Vec::new() },
            fallback_allow_custom: legacy && allow_custom,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct QuestionOptionHitbox {
    pub x: u16,
    pub y: u16,
    pub width: u16,
    pub index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionStage {
    Decision,
    Matcher(PermissionDecisionKind),
    GlobalConfirm { matcher_index: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionInspectTarget {
    Request,
    Matcher {
        decision: PermissionDecisionKind,
        matcher_index: usize,
    },
    GlobalScope {
        matcher_index: usize,
    },
}

#[derive(Debug, Clone)]
pub struct PermissionQuestion {
    pub request: PermissionRequest,
    /// Preformatted once when the authoritative pending contract is hydrated;
    /// rendering must never repeatedly pretty-print an attacker-sized value.
    pub tool_arguments_preview: String,
    pub tool_arguments_truncated: bool,
    /// Presentation only. The server-owned request and parked invocation stay
    /// unchanged for the decision receipt.
    private_eval_display: bool,
    pub(crate) proposed_file_change: Option<Arc<crate::file_change::FileChangeView>>,
    pub stage: PermissionStage,
    pub matcher_selected: usize,
    pub inspect_target: Option<PermissionInspectTarget>,
    pub reviewed_matcher: Option<(PermissionDecisionKind, usize)>,
    /// Global authorization is never submitted directly from a clipped
    /// preview. The operator must first enter and leave the exact scope/matcher
    /// inspector for this confirmation stage.
    pub global_scope_reviewed: bool,
}

impl PermissionQuestion {
    fn has_private_browser_resource(&self) -> bool {
        self.request.permission_type == PermissionType::BrowserInteraction
            && (self.private_eval_display
                || is_browser_eval_tool_name(&self.request.tool_name)
                || (is_browser_display_tool_name(&self.request.tool_name)
                    && (self.request.resource == "[redacted]"
                        || is_private_browser_resource(
                            &self.request.tool_name,
                            &self.request.resource,
                        ))))
    }

    pub(crate) fn display_operation_summary(&self) -> &str {
        if self.private_eval_display || is_browser_eval_tool_name(&self.request.tool_name) {
            "Run browser page JavaScript"
        } else {
            &self.request.operation_summary
        }
    }

    pub(crate) fn display_resource_label(&self) -> &str {
        if self.has_private_browser_resource() {
            "resource (redacted)"
        } else {
            "exact resource"
        }
    }

    pub(crate) fn display_resource(&self) -> &str {
        if self.has_private_browser_resource() {
            "<redacted>"
        } else {
            &self.request.resource
        }
    }

    pub(crate) fn display_matcher_value<'a>(&self, value: &'a str) -> &'a str {
        if self.has_private_browser_resource() {
            "<redacted>"
        } else {
            value
        }
    }

    pub fn inspector_title(&self) -> &'static str {
        match self.inspect_target {
            Some(PermissionInspectTarget::Request) | None => "Permission request inspector",
            Some(PermissionInspectTarget::Matcher { .. }) => "Remembered scope inspector",
            Some(PermissionInspectTarget::GlobalScope { .. }) => "GLOBAL authorization inspector",
        }
    }

    pub(crate) fn base_inspector_text(&self) -> String {
        let request = &self.request;
        let mut lines = vec![
            format!("request id: {}", request.request_id),
            format!("request generation: {}", request.request_generation),
            format!("session id: {}", request.session_id),
            format!(
                "registered workspace: {}",
                request.workspace_path.as_deref().unwrap_or("<unavailable>")
            ),
            format!("tool: {}", request.tool_name),
            format!("permission type: {}", request.permission_type.label()),
            format!("operation summary: {}", self.display_operation_summary()),
            format!(
                "{}: {}",
                self.display_resource_label(),
                self.display_resource()
            ),
            format!(
                "tool arguments{}:\n{}",
                if self.tool_arguments_truncated {
                    " (server/local bounded and truncated)"
                } else {
                    ""
                },
                self.tool_arguments_preview
            ),
            format!("risk level: {}", request.risk_level.label()),
            format!("reason code: {}", request.reason_code.label()),
            format!("effective mode: {}", request.effective_mode.label()),
            format!("bypass requested: {}", request.bypass_requested),
            format!("auto approve requested: {}", request.auto_approve_requested),
            format!("policy revision: {}", request.policy_revision),
        ];

        match &request.matched_rule {
            Some(rule) => {
                lines.push(format!("matched rule id: {}", rule.id));
                lines.push(format!("matched rule effect: {:?}", rule.effect));
                lines.push(format!("matched rule scope: {:?}", rule.scope));
                lines.push(format!("matched rule source: {:?}", rule.source));
            }
            None => lines.push("matched rule: <none>".to_string()),
        }

        let selected = match self.inspect_target {
            Some(PermissionInspectTarget::Matcher {
                decision,
                matcher_index,
            }) => Some((decision, matcher_index)),
            Some(PermissionInspectTarget::GlobalScope { matcher_index }) => {
                Some((PermissionDecisionKind::AllowGlobal, matcher_index))
            }
            Some(PermissionInspectTarget::Request) | None => None,
        };
        if let Some((decision, matcher_index)) = selected {
            lines.push(format!("decision: {}", decision.label()));
            lines.push(match decision {
                PermissionDecisionKind::AllowSession | PermissionDecisionKind::DenySession => {
                    format!("remembered scope: session {}", request.session_id)
                }
                PermissionDecisionKind::AllowWorkspace => format!(
                    "remembered scope: registered workspace {} (origin session {})",
                    request.workspace_path.as_deref().unwrap_or("<unavailable>"),
                    request.session_id
                ),
                PermissionDecisionKind::AllowGlobal => {
                    "remembered scope: GLOBAL - every session and workspace".to_string()
                }
                PermissionDecisionKind::AllowOnce | PermissionDecisionKind::DenyOnce => {
                    format!(
                        "scope: request occurrence {} / {}",
                        request.request_id, request.request_generation
                    )
                }
            });
            match request.suggested_matchers.get(matcher_index) {
                Some(matcher) => {
                    lines.push(format!("matcher id: {}", matcher.id));
                    lines.push(format!("matcher kind: {}", matcher.kind.label()));
                    lines.push(format!(
                        "matcher exact value: {}",
                        self.display_matcher_value(&matcher.value)
                    ));
                }
                None => lines.push("matcher: <missing - submission disabled>".to_string()),
            }
        }
        lines.join("\n")
    }

    pub(crate) fn proposed_file_change(&self) -> Option<&crate::file_change::FileChangeView> {
        if !matches!(
            self.inspect_target,
            Some(PermissionInspectTarget::Request) | None
        ) {
            None
        } else {
            self.proposed_file_change.as_deref()
        }
    }

    pub fn inspector_text(&self) -> String {
        let mut text = self.base_inspector_text();
        if let Some(change) = self.proposed_file_change() {
            text.push_str("\n\nPROPOSED FILE CHANGE (server-supplied; not yet applied):\n");
            text.push_str(change.unified());
        }
        text
    }
}

#[derive(Debug, Clone)]
pub struct ChildApprovalQuestion {
    pub parent_session_id: String,
    pub child_session_id: String,
    pub child_attempt: u32,
    pub request_id: String,
    pub version: u64,
    pub tool_name: String,
    pub permission: String,
    pub resource: String,
    pub exact_reviewed: bool,
}

impl ChildApprovalQuestion {
    pub(crate) fn display_resource_label(&self) -> &str {
        if is_private_browser_resource(&self.tool_name, &self.resource) {
            "resource (redacted)"
        } else {
            "exact resource"
        }
    }

    pub(crate) fn display_resource(&self) -> &str {
        if is_private_browser_resource(&self.tool_name, &self.resource) {
            "<redacted>"
        } else {
            &self.resource
        }
    }

    pub fn inspector_text(&self) -> String {
        [
            format!("parent session id: {}", self.parent_session_id),
            format!("child session id: {}", self.child_session_id),
            format!("child attempt: {}", self.child_attempt),
            format!("approval version: {}", self.version),
            format!("request id: {}", self.request_id),
            format!("tool: {}", self.tool_name),
            format!("permission: {}", self.permission),
            format!(
                "{}: {}",
                self.display_resource_label(),
                self.display_resource()
            ),
        ]
        .join("\n")
    }
}

#[derive(Debug, Clone)]
pub(super) struct QueuedChildApproval {
    pub(super) record: ChildApprovalRecord,
    /// `ChildApprovalRequested` predates durable attempt/version fields. It is
    /// kept as a non-actionable signal until the snapshot (or a durable changed
    /// event) supplies the exact identity.
    pub(super) authoritative: bool,
}

#[derive(Debug, Clone)]
pub enum ActiveQuestionKind {
    Clarification,
    Permission(PermissionQuestion),
    PermissionUnavailable { reason: String },
    ChildApproval(ChildApprovalQuestion),
}

#[derive(Debug, Clone)]
pub(super) enum QuestionSubmission {
    Clarification(String),
    Permission(PermissionDecision),
    ChildApproval {
        parent_session_id: String,
        child_session_id: String,
        child_attempt: u32,
        request_id: String,
        expected_version: u64,
        approved: bool,
    },
}

impl QuestionSubmission {
    pub(super) fn label(&self) -> String {
        match self {
            Self::Clarification(answer) => answer.clone(),
            Self::Permission(decision) => decision.decision.label().to_string(),
            Self::ChildApproval { approved: true, .. } => "Approve child action".to_string(),
            Self::ChildApproval {
                approved: false, ..
            } => "Deny child action".to_string(),
        }
    }
}

pub(super) fn build_permission_decision(
    request: &PermissionRequest,
    decision: PermissionDecisionKind,
    matcher_index: Option<usize>,
    confirm_global: bool,
) -> std::result::Result<PermissionDecision, String> {
    if !request.allowed_decisions.contains(&decision) {
        return Err("The server did not allow that permission decision".to_string());
    }
    let remembered = decision.remembers();
    let matcher_id = if remembered {
        let index = matcher_index.ok_or_else(|| {
            "A server-supplied exact matcher must be reviewed before remembering".to_string()
        })?;
        Some(
            request
                .suggested_matchers
                .get(index)
                .ok_or_else(|| "The selected matcher is no longer available".to_string())?
                .id
                .clone(),
        )
    } else {
        None
    };
    if decision == PermissionDecisionKind::AllowGlobal && !confirm_global {
        return Err("Global permission requires a separate confirmation".to_string());
    }
    if decision == PermissionDecisionKind::AllowWorkspace
        && request
            .workspace_path
            .as_deref()
            .map(str::trim)
            .filter(|workspace| !workspace.is_empty())
            .is_none()
    {
        return Err(
            "Workspace permission requires a registered, server-authoritative workspace"
                .to_string(),
        );
    }
    Ok(PermissionDecision {
        request_id: request.request_id.clone(),
        request_generation: request.request_generation.clone(),
        decision,
        matcher_id,
        expected_policy_revision: matches!(
            decision,
            PermissionDecisionKind::AllowWorkspace | PermissionDecisionKind::AllowGlobal
        )
        .then_some(request.policy_revision),
        confirm_global: decision == PermissionDecisionKind::AllowGlobal && confirm_global,
    })
}

impl QuestionOptionHitbox {
    pub(super) fn contains(self, column: u16, row: u16) -> bool {
        row == self.y && column >= self.x && column < self.x.saturating_add(self.width)
    }
}

/// An agent question awaiting the operator's answer, driven by the modal.
pub struct ActiveQuestion {
    /// Immutable render/focus identity. Protocol identity may hydrate from a
    /// legacy event to a durable tool_call_id, but UI expansion/focus state
    /// must not jump to a different block when that happens.
    pub ui_id: String,
    pub session_id: String,
    pub tool_call_id: Option<String>,
    pub tool_name: Option<String>,
    pub source: Option<String>,
    pub kind: ActiveQuestionKind,
    pub question: String,
    /// Preset choices; empty means free-text only.
    pub options: Vec<String>,
    /// Highlighted option index (option-select mode).
    pub selected: usize,
    pub allow_custom: bool,
    /// `Some(buf)` = free-text entry mode (typing into `buf`); `None` =
    /// option-select mode. Starts `Some("")` when there are no options.
    pub custom: Option<String>,
    /// Draft retained while focus returns to the option list. The currently
    /// edited value lives in `custom`; `custom_draft` keeps it when custom mode
    /// is temporarily closed.
    pub custom_draft: String,
    /// Numeric jump entry (`g`, digits, Enter) reaches options beyond 1-9
    /// without submitting an ambiguous/truncated display label.
    pub number_entry: Option<String>,
    /// Full-text inspector for long questions and selected option values.
    pub inspecting: bool,
    /// `false` inspects/copies the question; `true` the selected exact option.
    pub inspect_option: bool,
    pub inspect_scroll: u16,
    /// Last maximum scroll measured by the renderer. Input handling clamps to
    /// this value so a terminal resize cannot leave an unreachable raw offset.
    pub inspect_max_scroll: Cell<u16>,
    /// Last submission error, rendered in the modal until the next retry.
    pub error: Option<String>,
    /// Option rows recorded by the renderer for click hit-testing.
    pub option_hitboxes: RefCell<Vec<QuestionOptionHitbox>>,
    pub mouse_pressed_option: Option<usize>,
    /// An answer POST is in flight for this question: the modal renders a
    /// "Submitting answer…" state and `handle_question_key` swallows every
    /// key (preventing a double-submit on repeated Enter, and preventing the
    /// modal from being dismissed/mutated out from under the request) until
    /// `AppEvent::AnswerSubmitted` lands. Cleared on failure so the operator
    /// can retry; on success the whole question is dropped.
    pub submitting: bool,
    /// A legacy/external event omitted its durable tool-call identity. The
    /// modal remains inspectable but cannot submit until `/pending` supplies
    /// the exact CAS guard.
    pub identity_syncing: bool,
}

impl ActiveQuestion {
    // A resize can leave a stale offset beyond the newly rendered content.
    // Clamp before applying the movement so the first Up still moves one line.
    pub(super) fn scroll_inspector(&mut self, delta: i16) {
        let limit = self.inspect_max_scroll.get();
        self.inspect_scroll = self
            .inspect_scroll
            .min(limit)
            .saturating_add_signed(delta)
            .min(limit);
    }

    pub(super) fn navigate_inspector(&mut self, action: Option<ActionId>) {
        match action {
            Some(ActionId::NavigateUp) => self.scroll_inspector(-1),
            Some(ActionId::NavigateDown) => self.scroll_inspector(1),
            Some(ActionId::PageUp) => self.scroll_inspector(-5),
            Some(ActionId::PageDown) => self.scroll_inspector(5),
            Some(ActionId::JumpFirst) => self.inspect_scroll = 0,
            Some(ActionId::JumpLast) => self.inspect_scroll = self.inspect_max_scroll.get(),
            _ => {}
        }
    }

    /// Build the modal state from a `GET .../pending` response. Mirrors the
    /// SSE `NeedClarification` handler: no preset options opens straight into
    /// free-text entry instead of an empty option list.
    pub(super) fn from_pending(
        ui_id: String,
        session_id: String,
        pending: &PendingQuestion,
        draft: String,
    ) -> Self {
        let typed_permission = pending.permission_request.clone().filter(|request| {
            request.session_id == session_id
                && !request.request_generation.trim().is_empty()
                && pending.tool_call_id.as_deref() == Some(request.request_id.as_str())
        });
        let private_eval_display = pending
            .tool_name
            .as_deref()
            .is_some_and(is_browser_eval_tool_name)
            || typed_permission
                .as_ref()
                .is_some_and(|request| is_browser_eval_tool_name(&request.tool_name));
        let kind = match (pending.interaction_kind, typed_permission) {
            (Some(PendingInteractionKind::Permission), Some(mut request)) => {
                request.tool_name = tool_name_for_display(&request.tool_name);
                let mut preview = if private_eval_display {
                    tool_arguments_for_display("browser_eval", "")
                } else {
                    pending
                        .tool_arguments
                        .as_ref()
                        .and_then(|value| serde_json::to_string_pretty(value).ok())
                        .unwrap_or_else(|| "not supplied".to_string())
                };
                const MAX_PREVIEW_CHARS: usize = 16 * 1024;
                let locally_truncated = preview.chars().count() > MAX_PREVIEW_CHARS;
                if locally_truncated {
                    preview = preview.chars().take(MAX_PREVIEW_CHARS).collect();
                    preview.push('…');
                }
                let proposed_file_change = pending
                    .proposed_file_change
                    .as_ref()
                    .and_then(|value| {
                        crate::file_change::FileChangeView::from_proposed_value(
                            &request.tool_name,
                            value,
                        )
                    })
                    .map(Arc::new);
                ActiveQuestionKind::Permission(PermissionQuestion {
                    request,
                    tool_arguments_preview: preview,
                    tool_arguments_truncated: pending.tool_arguments_truncated
                        || locally_truncated,
                    private_eval_display,
                    proposed_file_change,
                    stage: PermissionStage::Decision,
                    matcher_selected: 0,
                    inspect_target: None,
                    reviewed_matcher: None,
                    global_scope_reviewed: false,
                })
            }
            (Some(PendingInteractionKind::Clarification), None) => {
                ActiveQuestionKind::Clarification
            }
            (Some(PendingInteractionKind::Permission), None) => {
                ActiveQuestionKind::PermissionUnavailable {
                    reason: "The server identified a permission request but could not recover its typed contract. Upgrade/restart the server or retry synchronization; legacy answers are disabled."
                        .to_string(),
                }
            }
            (Some(PendingInteractionKind::Clarification), Some(_)) => {
                ActiveQuestionKind::PermissionUnavailable {
                    reason: "The server returned contradictory clarification and permission contracts. Legacy answers are disabled until the server contract is refreshed."
                        .to_string(),
                }
            }
            (None, _) => ActiveQuestionKind::PermissionUnavailable {
                reason: "The server did not explicitly classify this pending interaction. Upgrade the server or retry synchronization; untyped legacy answers are disabled."
                    .to_string(),
            },
        };
        let is_permission = matches!(
            &kind,
            ActiveQuestionKind::Permission(_) | ActiveQuestionKind::PermissionUnavailable { .. }
        );
        let options = if is_permission || private_eval_display {
            Vec::new()
        } else {
            pending.options.clone().unwrap_or_default()
        };
        let allow_custom = !is_permission && !private_eval_display && pending.allow_custom;
        let custom = if options.is_empty() && allow_custom {
            Some(draft.clone())
        } else {
            None
        };
        Self {
            ui_id,
            session_id,
            tool_call_id: pending.tool_call_id.clone(),
            tool_name: pending.tool_name.as_deref().map(tool_name_for_display),
            source: pending.source.clone(),
            kind,
            question: if private_eval_display {
                "Allow browser page JavaScript?".to_string()
            } else {
                pending.question.clone()
            },
            options,
            selected: 0,
            allow_custom,
            custom,
            custom_draft: draft,
            number_entry: None,
            inspecting: false,
            inspect_option: false,
            inspect_scroll: 0,
            inspect_max_scroll: Cell::new(0),
            error: None,
            option_hitboxes: RefCell::new(Vec::new()),
            mouse_pressed_option: None,
            submitting: false,
            identity_syncing: pending.tool_call_id.is_none(),
        }
    }

    pub(super) fn identity(&self) -> QuestionIdentity {
        if let ActiveQuestionKind::ChildApproval(child) = &self.kind {
            return QuestionIdentity::child(
                child.parent_session_id.clone(),
                child.child_session_id.clone(),
                child.request_id.clone(),
                child.child_attempt,
                child.version,
            );
        }
        if let ActiveQuestionKind::Permission(permission) = &self.kind {
            return QuestionIdentity::permission(
                self.session_id.clone(),
                permission.request.request_id.clone(),
                permission.request.request_generation.clone(),
            );
        }
        QuestionIdentity::new(
            self.session_id.clone(),
            self.tool_call_id.clone(),
            self.question.clone(),
        )
    }

    pub(super) fn draft_key(&self) -> QuestionDraftKey {
        let legacy = self.tool_call_id.is_none();
        QuestionDraftKey {
            identity: self.identity(),
            fallback_options: if legacy {
                self.options.clone()
            } else {
                Vec::new()
            },
            fallback_allow_custom: legacy && self.allow_custom,
        }
    }

    /// A legacy live event can omit the durable tool-call id while exposing
    /// the rest of the exact question contract.  Let the authoritative
    /// `/pending` snapshot fill in that one missing identity component in
    /// place so an operator's custom draft survives the handshake.  Contract
    /// mismatches still replace the modal instead of carrying input onto a
    /// different question.
    pub(super) fn can_hydrate_identity_from(&self, incoming: &Self) -> bool {
        let missing_tool_id = self.tool_call_id.is_none()
            && incoming.tool_call_id.is_some()
            && self.session_id == incoming.session_id
            && self.question == incoming.question
            && self.options == incoming.options
            && self.allow_custom == incoming.allow_custom;
        // A generic SSE approval signal carries the provider id but not the
        // authoritative permission generation. While that placeholder is
        // explicitly identity-syncing, hydrate the exact pending snapshot in
        // place so focus and drafts survive. An already-typed question never
        // takes this path, so a later generation with the same id still
        // supersedes it instead of inheriting its local answer state.
        let generic_same_tool_id = self.identity_syncing
            && self.session_id == incoming.session_id
            && self.tool_call_id.is_some()
            && self.tool_call_id == incoming.tool_call_id
            && !matches!(&self.kind, ActiveQuestionKind::ChildApproval(_));
        missing_tool_id || generic_same_tool_id
    }

    pub(super) fn refresh_contract(&mut self, incoming: Self) {
        let was_identity_syncing = self.identity_syncing;
        self.tool_call_id = incoming.tool_call_id;
        self.tool_name = incoming.tool_name;
        self.source = incoming.source;
        self.kind = match (&self.kind, incoming.kind) {
            (ActiveQuestionKind::Permission(current), ActiveQuestionKind::Permission(mut next))
                if current.request.request_id == next.request.request_id =>
            {
                // A reconnect/conflict refresh can advance the policy revision.
                // Reset the confirmation stage so the operator sees the new
                // authoritative scope/matcher before retrying.
                next.stage = PermissionStage::Decision;
                ActiveQuestionKind::Permission(next)
            }
            (_, next) => next,
        };
        self.question = incoming.question;
        self.options = incoming.options;
        self.option_hitboxes.borrow_mut().clear();
        self.mouse_pressed_option = None;
        self.inspecting = false;
        self.inspect_scroll = 0;
        self.allow_custom = incoming.allow_custom;
        self.identity_syncing = incoming.identity_syncing;
        if was_identity_syncing && !self.identity_syncing {
            self.error = None;
        }
        self.selected = self.selected.min(self.options.len().saturating_sub(1));
        if self.options.is_empty() && self.inspect_option {
            self.inspect_option = false;
            self.inspect_scroll = 0;
        }
        if !self.allow_custom {
            if let Some(draft) = self.custom.take() {
                self.custom_draft = draft;
            }
        } else if self.options.is_empty() && self.custom.is_none() {
            self.custom = Some(std::mem::take(&mut self.custom_draft));
        }
    }

    pub(super) fn draft(&self) -> &str {
        self.custom.as_deref().unwrap_or(&self.custom_draft)
    }

    pub(super) fn child_approval(ui_id: String, queued: &QueuedChildApproval) -> Self {
        let record = &queued.record;
        let parent_session_id = record.parent_session_id.clone();
        let child_session_id = record.child_session_id.clone();
        let request_id = record.request_id.clone();
        let tool_name = record.tool_name.clone();
        let permission = record.permission.clone();
        let resource = record.resource.clone();
        let question = format!("Child {child_session_id} requests {permission}");
        Self {
            ui_id,
            session_id: parent_session_id.clone(),
            tool_call_id: Some(request_id.clone()),
            tool_name: Some(tool_name.clone()),
            source: Some("child_approval".to_string()),
            kind: ActiveQuestionKind::ChildApproval(ChildApprovalQuestion {
                parent_session_id,
                child_session_id,
                child_attempt: record.child_attempt,
                request_id,
                version: record.version,
                tool_name,
                permission,
                resource,
                exact_reviewed: false,
            }),
            question,
            options: vec![
                "Approve child action".to_string(),
                "Deny child action".to_string(),
            ],
            selected: 0,
            allow_custom: false,
            custom: None,
            custom_draft: String::new(),
            number_entry: None,
            inspecting: false,
            inspect_option: false,
            inspect_scroll: 0,
            inspect_max_scroll: Cell::new(0),
            error: None,
            option_hitboxes: RefCell::new(Vec::new()),
            mouse_pressed_option: None,
            submitting: false,
            identity_syncing: !queued.authoritative,
        }
    }
}
