//! Task plans and child sessions for the selected conversation.
use super::*;

impl App {
    // ── Task and plan progress (Leader+T) ──

    pub(super) fn open_task_plan(&mut self) {
        let Some(session_id) = self.chat.session_id.clone() else {
            self.status_message =
                "Start or open a session before inspecting task progress".to_string();
            return;
        };
        self.task_plan = Some(TaskPlanOverlayState::default());
        self.refresh_task_plan_snapshot(session_id);
    }

    pub(super) fn close_task_plan(&mut self) {
        self.task_plan = None;
    }

    pub(super) fn cancel_task_plan_refresh(&mut self) {
        self.task_plan_epoch = self.task_plan_epoch.wrapping_add(1);
        if let Some(task) = self.task_plan_task.take() {
            task.abort();
        }
    }

    pub(super) fn refresh_task_plan_snapshot(&mut self, session_id: String) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        self.cancel_task_plan_refresh();
        self.task_plan_epoch = self.task_plan_epoch.wrapping_add(1).max(1);
        let epoch = self.task_plan_epoch;
        let plan_revision = self.chat.run_status.plan_revision;
        self.chat.task_progress.begin_refresh(&session_id);
        let Some(tx) = self.event_tx.clone() else {
            self.chat.task_progress.fail_refresh(
                &session_id,
                "Task refresh is not attached to the event loop".to_string(),
            );
            return;
        };
        let client = self.client.clone();
        self.task_plan_task = Some(tokio::spawn(async move {
            let (tasks, summary) = tokio::join!(
                client.get_task_list(&session_id),
                client.get_session(&session_id)
            );
            let result = match (tasks, summary) {
                (Ok(tasks), Ok(summary)) => Ok((tasks, summary.plan_mode)),
                (Err(error), _) => Err(error.to_string()),
                (_, Err(error)) => Err(error.to_string()),
            };
            let _ = tx.send(AppEvent::TaskPlanSnapshotLoaded {
                epoch,
                session_id,
                plan_revision,
                result,
            });
        }));
    }

    pub(super) fn handle_task_plan_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::TaskPlan, key);
        if action == Some(ActionId::Refresh) {
            if let Some(session_id) = self.chat.session_id.clone() {
                self.refresh_task_plan_snapshot(session_id);
            }
            return;
        }
        if action == Some(ActionId::Cancel) {
            return self.close_task_plan();
        }
        let Some(overlay) = self.task_plan.as_mut() else {
            return;
        };
        let count = self.chat.task_progress.item_count();
        match action {
            Some(ActionId::JumpFirst) => {
                overlay.selected = 0;
                overlay.detail_scroll = 0;
            }
            Some(ActionId::JumpLast) if overlay.pane == TaskPlanPane::Tasks => {
                overlay.selected = count.saturating_sub(1)
            }
            Some(ActionId::JumpLast) => overlay.detail_scroll = usize::MAX / 2,
            Some(ActionId::ToggleInspectorPane) => overlay.toggle_pane(),
            _ => {
                let Some(delta) = navigation_delta(action, 8) else {
                    return;
                };
                if overlay.pane == TaskPlanPane::Tasks {
                    overlay.move_selection(delta, count);
                } else {
                    overlay.detail_scroll = overlay.detail_scroll.saturating_add_signed(delta);
                }
            }
        }
    }

    // ── Persistent child-session tree (Leader+A) ──

    pub(super) fn open_subagent_tree(&mut self) {
        let Some(active_session_id) = self.chat.session_id.clone() else {
            self.status_message =
                "Start or open a session before inspecting sub-agents".to_string();
            return;
        };
        if self.event_tx.is_none() {
            self.status_message = "Sub-agent tree is not attached to the event loop".to_string();
            return;
        }
        if let Some(task) = self.subagent_tree_task.take() {
            task.abort();
        }
        self.subagent_tree_epoch = self.subagent_tree_epoch.wrapping_add(1).max(1);
        let epoch = self.subagent_tree_epoch;
        self.subagent_tree = Some(SubagentTreeState::new(epoch, active_session_id.clone()));
        self.sync_subagent_tree_permissions();
        self.load_subagent_tree_root(epoch, active_session_id);
    }

    pub(super) fn close_subagent_tree(&mut self) {
        if let Some(task) = self.subagent_tree_task.take() {
            task.abort();
        }
        self.subagent_tree = None;
    }

    fn reload_subagent_tree(&mut self) {
        let Some(active_session_id) = self
            .subagent_tree
            .as_ref()
            .map(|tree| tree.active_session_id.clone())
        else {
            return;
        };
        if let Some(task) = self.subagent_tree_task.take() {
            task.abort();
        }
        self.subagent_tree_epoch = self.subagent_tree_epoch.wrapping_add(1).max(1);
        let epoch = self.subagent_tree_epoch;
        self.subagent_tree = Some(SubagentTreeState::new(epoch, active_session_id.clone()));
        self.sync_subagent_tree_permissions();
        self.load_subagent_tree_root(epoch, active_session_id);
    }

    fn load_subagent_tree_root(&mut self, epoch: u64, active_session_id: String) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let client = self.client.clone();
        self.subagent_tree_task = Some(tokio::spawn(async move {
            let result = client
                .get_session_tree(&active_session_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::SubagentTreeRootLoaded {
                epoch,
                active_session_id,
                result,
            });
        }));
    }

    pub(super) fn load_subagent_tree_page(&mut self, epoch: u64, offset: usize) {
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let Some(tree) = self
            .subagent_tree
            .as_mut()
            .filter(|tree| tree.epoch == epoch)
        else {
            return;
        };
        if tree.scanned >= MAX_SUBAGENT_TREE_SESSIONS {
            tree.capped = tree.scanned < tree.total;
            tree.loading_page = false;
            return;
        }
        tree.loading_page = true;
        let limit = (tree.page_limit > 0).then_some(tree.page_limit);
        let client = self.client.clone();
        self.subagent_tree_task = Some(tokio::spawn(async move {
            let result = client
                .list_session_tree(limit, (offset > 0).then_some(offset))
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::SubagentTreePageLoaded {
                epoch,
                offset,
                result,
            });
        }));
    }

    pub(super) fn sync_subagent_tree_permissions(&mut self) {
        let pending = self
            .pending_child_approvals
            .iter()
            .filter(|queued| queued.record.state == ChildApprovalState::Pending)
            .map(|queued| {
                (
                    queued.record.parent_session_id.clone(),
                    queued.record.child_session_id.clone(),
                )
            })
            .collect::<Vec<_>>();
        if let Some(tree) = self.subagent_tree.as_mut() {
            tree.sync_pending_permissions(
                pending
                    .iter()
                    .map(|(parent, child)| (parent.as_str(), child.as_str())),
            );
        }
    }

    fn focus_child_approval(&mut self, child_session_id: &str) -> bool {
        let active_matches = self.pending_question.as_ref().is_some_and(|question| {
            matches!(
                &question.kind,
                ActiveQuestionKind::ChildApproval(child)
                    if child.child_session_id == child_session_id
            )
        });
        if active_matches {
            return true;
        }
        let dismissed_matches = self.dismissed_question.as_ref().is_some_and(|question| {
            matches!(
                &question.kind,
                ActiveQuestionKind::ChildApproval(child)
                    if child.child_session_id == child_session_id
            )
        });
        if dismissed_matches {
            self.pending_question = self.dismissed_question.take();
            self.status_message = format!("Child {child_session_id} approval reopened");
            return true;
        }
        let Some(index) = self.pending_child_approvals.iter().position(|queued| {
            queued.record.child_session_id == child_session_id
                && queued.record.state == ChildApprovalState::Pending
        }) else {
            return false;
        };
        let Some(queued) = self.pending_child_approvals.remove(index) else {
            return false;
        };
        self.pending_child_approvals.push_front(queued);
        self.show_next_child_approval();
        self.pending_question.is_some()
    }

    pub(super) fn open_selected_subagent_session(&mut self) {
        let selected = self
            .subagent_tree
            .as_ref()
            .and_then(SubagentTreeState::selected_id)
            .map(str::to_string);
        let Some(session_id) = selected else {
            return;
        };
        self.open_subagent_session(session_id);
    }

    pub(super) fn open_subagent_session(&mut self, session_id: String) {
        let already_active = self.chat.session_id.as_deref() == Some(session_id.as_str());
        self.close_subagent_tree();
        if already_active {
            self.status_message = "Already viewing the selected session".to_string();
        } else {
            self.resume_session(session_id);
        }
    }

    pub(super) fn open_selected_subagent_pending(&mut self) {
        let selected = self.subagent_tree.as_ref().and_then(|tree| {
            tree.selected_node().map(|node| {
                (
                    node.summary.id.clone(),
                    node.status(),
                    node.summary.has_pending_question,
                )
            })
        });
        let Some((session_id, status, has_pending_question)) = selected else {
            return;
        };
        if !status.is_pending() {
            if let Some(tree) = self.subagent_tree.as_mut() {
                tree.error = Some("The selected session has no pending request".to_string());
            }
            return;
        }
        self.close_subagent_tree();
        match status {
            SubagentTreeStatus::WaitingForPermission => {
                if !self.focus_child_approval(&session_id) {
                    if self.chat.session_id.as_deref() == Some(session_id.as_str()) {
                        self.reopen_pending_question();
                    } else if has_pending_question {
                        self.resume_session(session_id);
                    } else if let Some(parent_session_id) = self.chat.session_id.clone() {
                        self.refresh_child_approvals(parent_session_id);
                        self.status_message = format!(
                            "Refreshing the exact pending permission for child {session_id}"
                        );
                    }
                }
            }
            SubagentTreeStatus::WaitingForInput => {
                if self.chat.session_id.as_deref() == Some(session_id.as_str()) {
                    self.reopen_pending_question();
                } else {
                    self.resume_session(session_id);
                }
            }
            _ => unreachable!("pending status checked above"),
        }
    }

    pub(super) fn handle_subagent_tree_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SubagentTree, key);
        match action {
            Some(ActionId::Activate) => return self.open_selected_subagent_session(),
            Some(ActionId::OpenPendingRequest) => return self.open_selected_subagent_pending(),
            Some(ActionId::Refresh) => return self.reload_subagent_tree(),
            Some(ActionId::Cancel) => return self.close_subagent_tree(),
            _ => {}
        }
        let Some(tree) = self.subagent_tree.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::JumpFirst) => tree.select_first(),
            Some(ActionId::JumpLast) => tree.select_last(),
            Some(ActionId::ExpandTreeNode) => tree.expand_or_descend(),
            Some(ActionId::CollapseTreeNode) => tree.collapse_or_ascend(),
            _ => {
                if let Some(distance) = navigation_delta(action, 8) {
                    tree.move_selection(distance);
                }
            }
        }
    }
}
