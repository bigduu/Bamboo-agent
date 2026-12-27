use super::*;

impl App {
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

    pub(super) fn on_subagent_started(&mut self, child_session_id: String, title: Option<String>) {
        let tree_title = title.clone();
        let replay_expected = self
            .chat
            .replay_expected_child_ids
            .contains(&child_session_id);
        let already_active = self.chat.active_child_ids.contains(&child_session_id);
        let owned_by_current_turn = self.chat.current_turn_child_ids.contains(&child_session_id);
        let current_execution_started = self.chat.current_execution_started;
        let current_row_is_running = self
            .chat
            .sub_agents
            .iter()
            .find(|child| child.child_session_id == child_session_id)
            .is_some_and(|child| subagent_status_is_running(&child.status));
        // Exact intents always match their named child. An identity-
        // agnostic resident create, however, must remain available
        // when this Start is already attributable to a replayed or
        // active child; otherwise one child can steal another's
        // pending create authorization during multi-child replay.
        let fresh_start = self.chat.take_child_start_intent(
            &child_session_id,
            !(replay_expected
                || already_active
                || owned_by_current_turn
                || (current_row_is_running && current_execution_started)),
        );
        let is_current_row = self
            .chat
            .sub_agents
            .iter()
            .any(|child| child.child_session_id == child_session_id);
        let active_in_current_turn =
            if let Some(existing) = self.find_subagent_mut(&child_session_id) {
                if title.is_some() {
                    existing.title = title;
                }
                let belongs_to_current_generation = fresh_start
                    || replay_expected
                    || already_active
                    || owned_by_current_turn
                    || (is_current_row && current_execution_started);
                // Lifecycle frames are state transitions, not historical
                // hints. Server replay keeps only the latest child state,
                // and ordered live delivery may legitimately start a new
                // generation after a terminal frame, so the last frame the
                // reducer receives must win for presentation state.
                existing.status = "running".to_string();
                existing.error = None;
                belongs_to_current_generation
            } else {
                let turn_id = self.chat.ensure_current_turn_id();
                self.chat
                    .register_block(subagent_block_id(&turn_id, &child_session_id));
                self.chat.sub_agents.push(SubAgentDisplay {
                    child_session_id: child_session_id.clone(),
                    title,
                    status: "running".to_string(),
                    error: None,
                });
                fresh_start || replay_expected || owned_by_current_turn || current_execution_started
            };
        self.chat.run_status.subagent_started(
            child_session_id.clone(),
            fresh_start || active_in_current_turn,
        );
        self.record_activity(
            ActivityKind::SubAgent,
            NoticeLevel::Info,
            format!("Sub-agent {child_session_id} started"),
        );
        if let Some(parent_session_id) = self.chat.session_id.clone() {
            if let Some(tree) = self
                .subagent_tree
                .as_mut()
                .filter(|tree| tree.contains_session(&parent_session_id))
            {
                let resumes_suspended_child = tree
                    .nodes
                    .get(&child_session_id)
                    .is_some_and(|child| child.status() == SubagentTreeStatus::Suspended);
                tree.apply_started(
                    &parent_session_id,
                    &child_session_id,
                    tree_title,
                    fresh_start || active_in_current_turn || resumes_suspended_child,
                );
            }
        }
        if active_in_current_turn {
            self.chat
                .current_turn_child_ids
                .insert(child_session_id.clone());
            self.chat.active_child_ids.insert(child_session_id);
        } else {
            self.chat.active_child_ids.remove(&child_session_id);
        }
        self.chat.note_update();
    }

    pub(super) fn on_subagent_completed(
        &mut self,
        child_session_id: String,
        status: String,
        error: Option<String>,
    ) {
        if let Some(parent_session_id) = self.chat.session_id.as_deref() {
            if let Some(tree) = self
                .subagent_tree
                .as_mut()
                .filter(|tree| tree.contains_session(parent_session_id))
            {
                tree.apply_completed(&child_session_id, &status, error.clone());
            }
        }
        self.chat
            .run_status
            .subagent_finished(child_session_id.clone(), &status);
        self.record_activity(
            ActivityKind::SubAgent,
            if status.contains("error") || status.contains("fail") {
                NoticeLevel::Error
            } else {
                NoticeLevel::Info
            },
            format!("Sub-agent {child_session_id} {status}"),
        );
        self.chat.active_child_ids.remove(&child_session_id);
        self.chat
            .replay_expected_child_ids
            .remove(&child_session_id);
        if let Some(sa) = self.find_subagent_mut(&child_session_id) {
            sa.status = status;
            sa.error = error;
        } else {
            let turn_id = self.chat.ensure_current_turn_id();
            self.chat
                .register_block(subagent_block_id(&turn_id, &child_session_id));
            self.chat.sub_agents.push(SubAgentDisplay {
                child_session_id,
                title: None,
                status,
                error,
            });
        }
        self.chat.note_update();
        if self.chat.parent_terminal_pending && !self.has_running_subagents() {
            self.chat.parent_terminal_pending = false;
            self.detach_stream();
            self.stream_disconnected = false;
            self.status_message = "Ready".to_string();
        }
    }
}
