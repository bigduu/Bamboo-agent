//! An accepted Inbox receipt and an uncommitted envelope are mutually
//! exclusive. Only a new envelope can be decorated by Native Skills.
use super::*;
use bamboo_domain::{Session, SessionInboxReceipt, SessionMessageEnvelope};
use bamboo_storage::session_merge::SessionLockGuard;

pub(super) enum Input {
    Queued {
        receipt: SessionInboxReceipt,
        replay: bool,
    },
    Native(SessionMessageEnvelope),
    Root(SessionMessageEnvelope),
}

pub(super) enum Write {
    Native(SessionMessageEnvelope),
    Selected(Option<SessionMessageEnvelope>),
    Metadata,
}

impl Input {
    // Selected(None) updates Workflow state for an already admitted input.
    // Preserve its existing receipt across the metadata-only write.
    pub(super) fn into_write(
        self,
        workflow_changed: bool,
    ) -> (Write, Option<SessionInboxReceipt>, bool) {
        match self {
            Self::Native(input) => (Write::Native(input), None, false),
            Self::Root(input) => (Write::Selected(Some(input)), None, false),
            Self::Queued { receipt, replay } => {
                let write = if workflow_changed {
                    Write::Selected(None)
                } else {
                    Write::Metadata
                };
                (write, Some(receipt), replay)
            }
        }
    }
}

// Only failures that used to synchronously release a pin take this path.
// A durable receipt retains its normal recovery path on later errors.
async fn checked<T>(result: ResponseResult<T>, staging: &mut Staging) -> ResponseResult<T> {
    if result.is_err() {
        release(staging).await;
    }
    result
}

impl Chat<'_> {
    pub(super) async fn receive(
        &self,
        session: &mut Session,
        effective_message: &str,
        mut first_chat: Option<&mut SessionCreateOperationRecord>,
        queue_root_input: bool,
        queued_delegation: Option<bool>,
        staging: &mut Staging,
    ) -> ResponseResult<Input> {
        let Chat {
            state,
            req,
            http_request,
            delivery,
            ..
        } = *self;
        let admission = if let Some(retry) = delivery.task_retry() {
            ingress::queue_task_retry(state, session, req, effective_message, http_request, retry)
                .await
        } else {
            ingress::queue(
                state,
                session,
                req,
                effective_message,
                http_request,
                first_chat.as_deref_mut(),
                queued_delegation,
            )
            .await
        };

        if let Some(receipt) = checked(admission, staging).await? {
            let mut replay = false;
            if req.expected_root_mode.is_none() {
                match state
                    .session_inbox
                    .was_admitted(&session.id, &receipt.id)
                    .await
                {
                    Ok(false) => {
                        session
                            .metadata
                            .insert("chat.queued_ingress.v1".into(), receipt.id.to_string());
                        crate::handlers::agent::events::mark_pending_turn(session);
                    }
                    Ok(true) => replay = true,
                    Err(error) => {
                        return Err(Box::new(crate::error::json_error(
                            actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
                            error.to_string(),
                        )))
                    }
                }
            }

            return Ok(Input::Queued { receipt, replay });
        }
        if !queue_root_input {
            let mut envelope = checked(
                images::construct_native_envelope(state, session, req, effective_message).await,
                staging,
            )
            .await?;
            if let Some(admission) = first_chat.as_ref().and_then(|op| op.first_chat.as_ref()) {
                envelope.id = admission.input_id.clone();
            }

            return Ok(Input::Native(envelope));
        }

        // queue() borrows the session immutably. Only append_user_message
        // mutates the two maps, so other admission routes avoid these copies.
        let metadata_before_input = session.metadata.clone();
        let runtime_metadata_before_input = session.runtime_metadata.clone();

        checked(
            images::append_user_message(state, session, effective_message, req.images.as_deref())
                .await,
            staging,
        )
        .await?;
        let skill_request = ingress::skill_request(req)?;
        let message = session
            .messages
            .pop()
            .expect("append_user_message produced a User turn");
        // A queued turn has not replaced the previous execution's handoff yet.
        // Restore the entire metadata checkpoint, including startup/error keys.
        session.metadata = metadata_before_input;
        session.runtime_metadata = runtime_metadata_before_input;
        let mut envelope =
            bamboo_domain::SessionMessageEnvelope::user_input(session.id.clone(), message.content);
        envelope.id = match bamboo_domain::SessionMessageId::parse(&message.id) {
            Ok(id) => id,
            Err(error) => {
                release(staging).await;
                return Err(Box::new(crate::error::json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Invalid Root input identity: {error}"),
                )));
            }
        };
        envelope.created_at = message.created_at;

        let bamboo_domain::SessionMessageBody::Content(ref mut content) = envelope.body else {
            unreachable!("user_input constructs a content envelope")
        };
        content.parts = message.content_parts.unwrap_or_default();
        content.skill_request = skill_request;
        content.root_orchestration_prompt = queued_delegation;
        Ok(Input::Root(envelope))
    }

    pub(super) async fn prepare_skills(
        &self,
        session: &Session,
        input: &mut Input,
        persistence_guard: &SessionLockGuard,
        staging: &mut Staging,
    ) -> ResponseResult<()> {
        let Chat {
            state,
            session_id,
            req,
            ..
        } = *self;
        if matches!(input, Input::Queued { .. }) && req.expected_root_mode.is_some() {
            return Ok(());
        }
        // Keep the real durable checkpoint and only the permitted post-hook
        // observations in F; staged Workflow authority is committed afterwards.
        let checkpoint = match state.persistence.storage().load_session(session_id).await {
            Ok(Some(checkpoint)) => checkpoint,
            Ok(None) => {
                return Err(Box::new(crate::error::json_error(
                    actix_web::http::StatusCode::CONFLICT,
                    "Native Skill checkpoint is missing",
                )))
            }
            Err(error) => {
                return Err(Box::new(crate::error::json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    error.to_string(),
                )))
            }
        };
        // A queued input must still report a missing checkpoint, but has
        // no pending envelope to decorate.
        let envelope = match input {
            Input::Queued { .. } => return Ok(()),
            Input::Native(envelope) | Input::Root(envelope) => envelope,
        };
        let mut candidate = checkpoint.clone();
        if let Some(observed) = session.agent_runtime_state.as_ref() {
            let runtime = candidate
                .agent_runtime_state
                .get_or_insert_with(|| bamboo_domain::AgentRuntimeState::new(&checkpoint.id));
            runtime.checkpoints = observed.checkpoints.clone();
            runtime.hook_contexts = observed.hook_contexts.clone();
            runtime.stop_hook_forced_continuations = observed.stop_hook_forced_continuations;
        }
        const PRECHECK: &str = "runtime.plugin_prompt_prechecked";
        match session.metadata.get(PRECHECK) {
            Some(value) => {
                candidate.metadata.insert(PRECHECK.into(), value.clone());
            }
            None => {
                candidate.metadata.remove(PRECHECK);
            }
        }

        if let Err(error) = crate::skill_runtime::prepare_envelope(
            state.clone(),
            &candidate,
            &checkpoint,
            persistence_guard,
            envelope,
            req.workflow_selection.as_ref(),
        )
        .await
        {
            release(staging).await;
            return Err(Box::new(crate::error::json_error(
                actix_web::http::StatusCode::BAD_REQUEST,
                error.to_string(),
            )));
        }
        Ok(())
    }
}

pub(super) fn retire(session: &mut Session) {
    // The old candidate can otherwise be restored on the next execute,
    // even after the visible Workflow selection was removed. Preserve the
    // deactivation event and run history while retiring executable state.
    session.metadata.retain(|key, _| {
        !key.starts_with("skill_runtime_")
            && !matches!(
                key.as_str(),
                "skill.context"
                    | "workflow.context_cache.v1"
                    | "workflow.dynamic_context.last.v1"
                    | "workflow.catalog_diagnostic.v1"
            )
    });
    bamboo_engine::runner::refresh_prompt_snapshot(session);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queued_workflow_writes_preserve_receipt_and_replay_without_another_envelope() {
        for changed in [false, true] {
            for replay in [false, true] {
                let receipt = SessionInboxReceipt {
                    id: SessionMessageEnvelope::user_input("s".to_owned(), "queued".to_owned()).id,
                    generation: 37,
                };
                let (write, actual, seen) = Input::Queued {
                    receipt: receipt.clone(),
                    replay,
                }
                .into_write(changed);
                assert!(matches!(
                    (write, changed),
                    (Write::Selected(None), true) | (Write::Metadata, false)
                ));
                assert_eq!(Some(receipt), actual);
                assert_eq!(seen, replay);
            }
        }
    }

    #[test]
    fn new_envelopes_have_one_owner_and_no_receipt_until_commit() {
        for changed in [false, true] {
            let envelope = SessionMessageEnvelope::user_input("s".to_owned(), "new".to_owned());
            let (native, receipt, replay) = Input::Native(envelope.clone()).into_write(changed);
            assert!(matches!(native,Write::Native(e) if e==envelope));
            assert_eq!((receipt, replay), (None, false));
            let (root, receipt, replay) = Input::Root(envelope.clone()).into_write(changed);
            assert!(matches!(root,Write::Selected(Some(e)) if e==envelope));
            assert_eq!((receipt, replay), (None, false));
        }
    }
}
