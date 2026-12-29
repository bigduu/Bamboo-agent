use super::*;

impl App {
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
                let id = subagent_block_id(self.chat.ensure_current_turn_id(), &child_session_id);
                self.chat.register_block(id);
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
        if let Some((parent, tree)) = self.active_session_tree() {
            let resumes_suspended_child = tree
                .nodes
                .get(&child_session_id)
                .is_some_and(|child| child.status() == SubagentTreeStatus::Suspended);
            tree.apply_started(
                parent,
                &child_session_id,
                tree_title,
                fresh_start || active_in_current_turn || resumes_suspended_child,
            );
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
        if let Some((_, tree)) = self.active_session_tree() {
            tree.apply_completed(&child_session_id, &status, error.clone());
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
            let id = subagent_block_id(self.chat.ensure_current_turn_id(), &child_session_id);
            self.chat.register_block(id);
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

impl App {
    fn find_subagent_mut(&mut self, child_session_id: &str) -> Option<&mut SubAgentDisplay> {
        if let Some(index) = self
            .chat
            .sub_agents
            .iter()
            .position(|child| child.child_session_id == child_session_id)
        {
            return self.chat.sub_agents.get_mut(index);
        }
        if !self.chat.replay_child_ids.contains(child_session_id) {
            return None;
        }
        self.chat.messages.iter_mut().rev().find_map(|message| {
            message
                .sub_agents
                .iter_mut()
                .find(|child| child.child_session_id == child_session_id)
        })
    }

    pub(super) fn has_running_subagents(&self) -> bool {
        !self.chat.active_child_ids.is_empty()
    }
}
