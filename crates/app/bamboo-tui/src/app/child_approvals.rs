//! Reconcile legacy approval hints, live events, and versioned snapshots.
use super::*;
use crate::event::Loaded;

/// A request id can be reused by a later attempt. Only a legacy hint may
/// match a request without knowing which attempt produced it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct ChildApprovalKey<'a> {
    pub(super) parent: &'a str,
    pub(super) child: &'a str,
    pub(super) request: &'a str,
    pub(super) attempt: u32,
}

impl ChildApprovalKey<'_> {
    fn same_request(self, other: Self) -> bool {
        self.parent == other.parent && self.child == other.child && self.request == other.request
    }
}

impl QueuedChildApproval {
    fn key(&self) -> ChildApprovalKey<'_> {
        ChildApprovalKey {
            parent: &self.record.parent_session_id,
            child: &self.record.child_session_id,
            request: &self.record.request_id,
            attempt: self.record.child_attempt,
        }
    }
}

impl ChildApprovalQuestion {
    pub(super) fn key(&self) -> ChildApprovalKey<'_> {
        ChildApprovalKey {
            parent: &self.parent_session_id,
            child: &self.child_session_id,
            request: &self.request_id,
            attempt: self.child_attempt,
        }
    }
}

impl ActiveQuestion {
    fn is_child_approval(&self) -> bool {
        matches!(self.kind, ActiveQuestionKind::ChildApproval(_))
    }

    /// Refresh from the first matching record. Keep unrelated questions and
    /// questions that are still in the snapshot, even if its version is stale.
    fn reconcile_snapshot(&mut self, queue: &VecDeque<QueuedChildApproval>) -> bool {
        !self.is_child_approval()
            || queue
                .iter()
                .any(|queued| self.refresh_child_approval(queued))
    }

    /// Return whether the identity matches, even if the version was stale.
    fn refresh_child_approval(&mut self, queued: &QueuedChildApproval) -> bool {
        let ActiveQuestionKind::ChildApproval(child) = &mut self.kind else {
            return false;
        };
        if self.identity_syncing {
            if !child.key().same_request(queued.key()) {
                return false;
            }
        } else if child.key() != queued.key() {
            return false;
        } else if child.version > queued.record.version {
            return true;
        }
        let record = &queued.record;
        let exact_identity_changed = child.child_attempt != record.child_attempt
            || child.version != record.version
            || child.tool_name != record.tool_name
            || child.permission != record.permission
            || child.resource != record.resource;
        child.child_attempt = record.child_attempt;
        child.version = record.version;
        child.tool_name.clone_from(&record.tool_name);
        child.permission.clone_from(&record.permission);
        child.resource.clone_from(&record.resource);
        if exact_identity_changed {
            child.exact_reviewed = false;
            self.inspecting = false;
            self.inspect_scroll = 0;
        }
        self.tool_name = Some(record.tool_name.clone());
        self.question = format!(
            "Child {} requests {}",
            record.child_session_id, record.permission
        );
        self.identity_syncing = !queued.authoritative;
        if queued.authoritative {
            self.error = None;
        }
        true
    }
}

impl App {
    fn remove_questions_if(&mut self, matches: impl Fn(&ActiveQuestion) -> bool) {
        if self.pending_question.as_ref().is_some_and(&matches) {
            self.supersede_pending_answer();
            self.pending_question = None;
        }
        if self.dismissed_question.as_ref().is_some_and(matches) {
            self.dismissed_question = None;
        }
    }

    pub(super) fn retire_parent_question_context(&mut self) {
        self.remove_questions_if(|question| !question.is_child_approval());
        self.show_next_child_approval();
    }

    pub(super) fn invalidate_child_approval_snapshot(&mut self) {
        self.child_approval_snapshot_epoch = self.child_approval_snapshot_epoch.wrapping_add(1);
    }

    pub(super) fn clear_child_approval_context(&mut self) {
        self.invalidate_child_approval_snapshot();
        self.child_approval_revision = 0;
        self.pending_child_approvals.clear();
        self.remove_questions_if(ActiveQuestion::is_child_approval);
    }

    pub(super) fn refresh_child_approvals(&mut self, session_id: String) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        self.invalidate_child_approval_snapshot();
        let epoch = self.child_approval_snapshot_epoch;
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .get_subagent_snapshot()
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ChildApprovalSnapshotLoaded {
                epoch,
                session_id,
                result,
            });
        });
    }

    pub(super) fn on_child_approval_requested(
        &mut self,
        child_session_id: String,
        request_id: String,
        tool_name: String,
        permission: String,
        resource: String,
    ) {
        if self.chat.run_status.phase.is_terminal() {
            return;
        }
        self.chat
            .run_status
            .wait_for(RunPhase::WaitingForPermission);
        self.record_activity(
            ActivityKind::Permission,
            NoticeLevel::Warn,
            format!(
                "Child {child_session_id} requires permission for {}",
                tool_name_for_display(&tool_name)
            ),
        );
        let Some(parent_session_id) = self.chat.session_id.clone() else {
            self.notify(
                NoticeLevel::Warn,
                "Ignored child approval without an active parent session",
            );
            return;
        };
        // This legacy event intentionally lacks the durable attempt
        // and version. Queue it without making it actionable, then
        // hydrate from the authoritative account snapshot.
        self.upsert_child_approval(QueuedChildApproval {
            record: ChildApprovalRecord {
                parent_session_id: parent_session_id.clone(),
                child_session_id,
                child_attempt: 0,
                request_id,
                tool_name,
                permission,
                resource,
                created_at: String::new(),
                updated_at: String::new(),
                version: 0,
                state: ChildApprovalState::Pending,
                approved: None,
                reason: None,
            },
            authoritative: false,
        });
        self.refresh_child_approvals(parent_session_id);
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

                if self.pending_question.as_mut().is_some_and(|question| {
                    !question.reconcile_snapshot(&self.pending_child_approvals)
                        && !question.submitting
                }) {
                    self.supersede_pending_answer();
                    self.pending_question = None;
                }
                if self.dismissed_question.as_mut().is_some_and(|question| {
                    !question.reconcile_snapshot(&self.pending_child_approvals)
                }) {
                    self.dismissed_question = None;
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

    pub(super) fn upsert_child_approval(&mut self, mut queued: QueuedChildApproval) {
        queued.record.tool_name = tool_name_for_display(&queued.record.tool_name);
        let record = &queued.record;
        if self.chat.session_id.as_deref() != Some(record.parent_session_id.as_str())
            || record.state != ChildApprovalState::Pending
        {
            return;
        }

        let key = queued.key();
        let queue = &mut self.pending_child_approvals;
        if queued.authoritative {
            queue.retain(|existing| existing.authoritative || !existing.key().same_request(key));
        } else if queue
            .iter()
            .any(|existing| existing.key().same_request(key))
        {
            return;
        }

        let current = queue.iter_mut().find(|existing| existing.key() == key);
        if current
            .as_ref()
            .is_some_and(|entry| entry.record.version > record.version)
        {
            return;
        }
        if let Some(question) = self.pending_question.as_mut().filter(|q| !q.submitting) {
            question.refresh_child_approval(&queued);
        }
        if let Some(question) = &mut self.dismissed_question {
            question.refresh_child_approval(&queued);
        }
        if let Some(entry) = current {
            *entry = queued;
        } else {
            queue.push_back(queued);
        }
        self.sync_subagent_tree_permissions();
        self.show_next_child_approval();
    }

    pub(super) fn show_next_child_approval(&mut self) {
        if self.pending_question.is_some() || self.dismissed_question.is_some() {
            return;
        }
        let Some(parent_session_id) = self.chat.session_id.as_deref() else {
            return;
        };
        while self.pending_child_approvals.front().is_some_and(|queued| {
            queued.record.parent_session_id != parent_session_id
                || queued.record.state != ChildApprovalState::Pending
        }) {
            self.pending_child_approvals.pop_front();
        }
        let Some(queued) = self.pending_child_approvals.front() else {
            return;
        };
        let ui_id = self.chat.allocate_ui_id("child-approval");
        let question = ActiveQuestion::child_approval(ui_id, queued);
        let status = if queued.authoritative {
            "Child agent requires an approval decision"
        } else {
            "Synchronizing child approval identity..."
        };
        self.supersede_pending_answer();
        self.pending_question = Some(question);
        self.status_message = status.to_string();
        self.chat.note_update();
    }

    pub(super) fn remove_child_approval_generation(
        &mut self,
        key: ChildApprovalKey<'_>,
        terminal_version: u64,
    ) {
        self.pending_child_approvals
            .retain(|queued| queued.key() != key || queued.record.version > terminal_version);
        self.sync_subagent_tree_permissions();
    }

    pub(super) fn resolve_child_approval(
        &mut self,
        key: ChildApprovalKey<'_>,
        version: u64,
        status: &str,
        reason: Option<String>,
    ) {
        self.remove_child_approval_generation(key, version);
        self.remove_questions_if(|question| {
            matches!(&question.kind, ActiveQuestionKind::ChildApproval(child)
                    if !question.identity_syncing && child.key() == key && child.version <= version)
        });
        let detail = reason
            .filter(|value| !value.is_empty())
            .map(|value| format!(": {value}"))
            .unwrap_or_default();
        let level = if matches!(status, "delivery_failed" | "expired") {
            NoticeLevel::Warn
        } else {
            NoticeLevel::Info
        };
        self.notify(level, format!("Child approval {status}{detail}"));
        self.record_activity(
            ActivityKind::Permission,
            level,
            format!("Child {} approval {status}{detail}", key.child),
        );
        self.show_next_child_approval();
        if self.pending_question.is_none()
            && self.pending_child_approvals.is_empty()
            && self.chat.run_status.phase == RunPhase::WaitingForPermission
        {
            self.chat.run_status.resolve_wait();
        }
    }
}
