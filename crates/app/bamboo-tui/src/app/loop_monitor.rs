//! Watch active loops and reconcile questions that may have arrived while detached.
use super::*;

pub(super) struct LoopWatch {
    pub(super) id: String,
    pub(super) token: String,
    pub(super) pending: bool,
    pub(super) displayed_run: Option<String>,
    pub(super) attached_run: Option<String>,
    pub(super) draining: bool,
    pub(super) question_recovery: LoopQuestionRecovery,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum LoopQuestionRecovery {
    #[default]
    None,
    Requested,
    Retry,
}

pub(crate) enum LoopObservation {
    Inactive,
    Waiting,
    Active {
        run_id: String,
        has_pending_question: bool,
        draining: bool,
    },
    History {
        run_id: String,
        history: HistoryResponse,
        last_run_status: Option<String>,
        draining: bool,
    },
}

async fn observe_loop(
    client: &BambooClient,
    session_id: &str,
    loop_id: &str,
    displayed_run: Option<&str>,
    attached_run: Option<&str>,
    draining: bool,
) -> Result<LoopObservation> {
    let Some(record) = client
        .session_loop_status(session_id)
        .await?
        .filter(|record| record.id.as_deref() == Some(loop_id))
    else {
        return Ok(LoopObservation::Inactive);
    };
    let draining = draining || record.state != "scheduled";
    let Some(run_id) = record.last_run_id.filter(|id| {
        let id = Some(id.as_str());
        id != displayed_run && (!draining || id == attached_run)
    }) else {
        return Ok(if draining {
            LoopObservation::Inactive
        } else {
            LoopObservation::Waiting
        });
    };
    let before = client.get_session(session_id).await?;
    anyhow::ensure!(before.id == session_id, "Invalid loop Session summary");
    if before.is_running || before.has_pending_question {
        return Ok(match record.last_run_status.as_deref() {
            Some("running" | "unconfirmed" | "suspended") => LoopObservation::Active {
                run_id,
                has_pending_question: before.has_pending_question,
                draining,
            },
            _ => LoopObservation::Waiting,
        });
    }
    // Between reservation and launch the loop has a new run ID while the
    // Session is still idle. Wait for either activity or a confirmed outcome.
    if !matches!(
        record.last_run_status.as_deref(),
        Some("completed" | "failed" | "cancelled" | "dispatch_failed")
    ) {
        return Ok(LoopObservation::Waiting);
    }
    let history = client.get_history(session_id).await?;
    anyhow::ensure!(
        history.session_id == session_id,
        "Invalid loop Session history"
    );
    let after = client.get_session(session_id).await?;
    if !same_history_snapshot(&before, &after) {
        return Ok(LoopObservation::Waiting);
    }
    Ok(LoopObservation::History {
        run_id,
        history,
        last_run_status: after.last_run_status,
        draining,
    })
}

impl App {
    pub(super) fn discover_active_loop(&mut self) {
        if self.chat.loop_watch.is_some() {
            return;
        }
        let (Some(session_id), Some(tx)) = (self.chat.session_id.clone(), self.event_tx.clone())
        else {
            return;
        };
        let token = self.chat.allocate_ui_id("loop-discovery");
        self.chat.loop_discovery_token = Some(token.clone());
        let context_id = self.chat.context_id;
        let client = self.client.clone();
        tokio::spawn(async move {
            // Older backends and sessions with no schedule need no watcher.
            // Discovery must not delay or change a successful Session open.
            if let Ok(Ok(Some(record))) = tokio::time::timeout(
                BACKGROUND_STATUS_POLL_TIMEOUT,
                client.session_loop_status(&session_id),
            )
            .await
            {
                if record.state == "scheduled" && record.id.is_some() {
                    let _ = tx.send(AppEvent::SessionLoopDiscovered {
                        context_id,
                        session_id,
                        token,
                        record,
                    });
                }
            }
        });
    }

    pub(super) fn update_loop_watch(&mut self, record: Option<&LoopChatRecord>) {
        self.chat.loop_discovery_token = None;
        let previous = self.chat.loop_watch.take();
        let scheduled_loop_id = record
            .filter(|record| record.state == "scheduled")
            .and_then(|record| record.id.as_ref());
        let watch = match (scheduled_loop_id, previous) {
            (Some(id), Some(mut watch)) if watch.id == *id => {
                watch.draining = false;
                watch
            }
            (Some(id), _) => LoopWatch {
                id: id.clone(),
                token: String::new(),
                pending: false,
                displayed_run: None,
                attached_run: None,
                draining: false,
                question_recovery: LoopQuestionRecovery::None,
            },
            (None, Some(mut watch)) if watch.attached_run.is_some() => {
                // Stopping the schedule leaves the already accepted run alone.
                // Its late subscription still needs the durable token prefix.
                watch.draining = true;
                watch
            }
            (None, _) => return,
        };
        self.chat.loop_watch = Some(LoopWatch {
            token: self.chat.allocate_ui_id("loop-watch"),
            pending: false,
            ..watch
        });
    }

    pub(super) fn needs_loop_question_reconciliation(&self) -> bool {
        self.pending_question
            .as_ref()
            .or(self.dismissed_question.as_ref())
            .is_none_or(|question| {
                !question.submitting
                    && (question.identity_syncing
                        || matches!(
                            question.kind,
                            ActiveQuestionKind::PermissionUnavailable { .. }
                                | ActiveQuestionKind::ChildApproval(_)
                        ))
            })
    }

    fn can_observe_loop(&self) -> bool {
        self.opening_session_id.is_none()
            && self.routing_background_session.is_none()
            && self.sse_task.as_ref().is_none_or(|task| task.is_finished())
            && (!self.chat.streaming || self.stream_disconnected || self.sse_task.is_some())
            && self
                .pending_question
                .as_ref()
                .is_none_or(|question| !question.submitting)
    }

    pub(super) fn poll_active_loop_watch(&mut self) {
        if self.stream_is_ready() && self.needs_loop_question_reconciliation() {
            if let Some(watch) = self.chat.loop_watch.as_mut() {
                if watch.question_recovery == LoopQuestionRecovery::Retry {
                    if let Some(session_id) = self.chat.session_id.clone() {
                        watch.question_recovery = LoopQuestionRecovery::Requested;
                        self.reconcile_pending_question_after_stream_connect(session_id);
                    }
                }
            }
        }
        if !self.can_observe_loop() {
            return;
        }
        let (Some(session_id), Some(tx), Some(watch)) = (
            self.chat.session_id.clone(),
            self.event_tx.clone(),
            self.chat.loop_watch.as_mut(),
        ) else {
            return;
        };
        if watch.pending {
            return;
        }
        watch.pending = true;
        let loop_id = watch.id.clone();
        let watch_token = watch.token.clone();
        let displayed_run = watch.displayed_run.clone();
        let attached_run = watch.attached_run.clone();
        let draining = watch.draining;
        let client = self.client.clone();
        let stream_epoch = self.sse_epoch;
        let context_id = self.chat.context_id;
        tokio::spawn(async move {
            let result = match tokio::time::timeout(
                BACKGROUND_STATUS_POLL_TIMEOUT,
                observe_loop(
                    &client,
                    &session_id,
                    &loop_id,
                    displayed_run.as_deref(),
                    attached_run.as_deref(),
                    draining,
                ),
            )
            .await
            {
                Ok(result) => result.map_err(|error| error.to_string()),
                Err(_) => Err("Session loop status timed out".to_string()),
            };
            let _ = tx.send(AppEvent::SessionLoopObserved {
                context_id,
                session_id,
                watch_token,
                stream_epoch,
                result,
            });
        });
    }

    pub(super) fn handle_loop_observation(
        &mut self,
        session_id: String,
        watch_token: String,
        stream_epoch: u64,
        result: Result<LoopObservation, String>,
    ) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        let Some(watch) = self
            .chat
            .loop_watch
            .as_mut()
            .filter(|watch| watch.token == watch_token)
        else {
            return;
        };
        watch.pending = false;
        if self.sse_epoch != stream_epoch || !self.can_observe_loop() {
            return;
        }
        match result {
            Ok(LoopObservation::Inactive) => self.chat.loop_watch = None,
            Ok(LoopObservation::Waiting) | Err(_) => {}
            Ok(LoopObservation::Active {
                run_id,
                has_pending_question,
                draining,
            }) => {
                if let Some(watch) = self.chat.loop_watch.as_mut() {
                    watch.attached_run = Some(run_id.clone());
                    watch.draining = draining;
                }
                self.chat
                    .run_status
                    .restore_summary(true, has_pending_question, None);
                self.chat
                    .current_turn_id
                    .get_or_insert_with(|| format!("run:{run_id}"));
                self.chat.current_terminal_status = None;
                self.chat.streaming = true;
                self.chat.prepare_replay_reconciliation();
                // ExecutionStarted and the initial token prefix may already
                // have passed. Keep observing this occurrence until history
                // has been reconciled, even after the stream's terminal event.
                if self.attach_stream(session_id) {
                    self.active_needs_history_refresh = true;
                } else {
                    self.stream_disconnected = true;
                }
            }
            Ok(LoopObservation::History {
                run_id,
                history,
                last_run_status,
                draining,
            }) => {
                if self.chat.streaming || self.chat.parent_terminal_pending {
                    self.chat.parent_terminal_pending = false;
                    self.finalize_streaming();
                }
                self.chat
                    .run_status
                    .restore_summary(false, false, last_run_status.as_deref());
                if self
                    .fence_copy_picker
                    .as_ref()
                    .is_some_and(|picker| picker.context_id == self.chat.context_id)
                {
                    self.fence_copy_picker = None;
                }
                self.chat.messages = map_history(history.messages);
                self.chat.history_loaded = true;
                self.active_needs_history_refresh = false;
                if draining {
                    self.chat.loop_watch = None;
                } else if let Some(watch) = self.chat.loop_watch.as_mut() {
                    watch.displayed_run = Some(run_id);
                    watch.attached_run = None;
                    watch.question_recovery = LoopQuestionRecovery::None;
                }
                self.sync_conversation_block_ui();
                self.chat.note_update();
            }
        }
    }
}
