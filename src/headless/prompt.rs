//! Keep the saved transcript and the ACP actor's inbox on their respective write paths.
use super::{
    originals, setup::SessionSetup, AppState, HeadlessArgs, Message, OutputMode, PermissionMode,
    RunControl, RunDeadline, Session, StreamResult,
};
use bamboo_agent_core::storage::Storage as _;

impl SessionSetup {
    /// Snapshot protected input before delivery. A live ACP actor can consume
    /// the inbox before the caller starts the execute request.
    pub(super) async fn admit_prompt(
        &self,
        state: &AppState,
        args: &HeadlessArgs,
        output: OutputMode,
        control: &RunControl,
        admission_deadline: Option<RunDeadline>,
        terminal: &mut StreamResult,
    ) -> Result<Option<originals::Snapshot>, String> {
        self.prepare_recovery(args, control, terminal).await?;
        let mut session = state
            .storage
            .load_session(&self.id)
            .await
            .map_err(|e| format!("load session: {e}"))?
            .ok_or_else(|| "session vanished".to_string())?;
        let originals = originals::prepare(
            args,
            &session,
            &control.cancellation,
            admission_deadline,
            terminal,
        )
        .await?;
        if let Some(snapshot) = &originals {
            eprintln!("Workspace originals: {}", snapshot.receipt());
        }

        // A live actor owns the transcript after the first ACP turn. We still
        // need a local copy of its input for the run artifact.
        let via_inbox = matches!(output, OutputMode::Protocol) && args.session.is_some();
        let prompt = if via_inbox {
            self.admit_to_inbox(state, &session, &args.prompt).await?
        } else {
            Message::user(args.prompt.clone())
        };
        let message_id = prompt.id.clone();
        session.add_message(prompt);
        if !via_inbox {
            self.save_prompt(state, &mut session).await?;
        }
        if let Some(artifacts) = terminal.artifacts.as_mut() {
            let permission_mode = state
                .permission_checker
                .permission_config()
                .map(|checker| checker.mode());
            artifacts
                .admit_prompt(
                    &session,
                    message_id,
                    args,
                    &self.config,
                    permission_mode,
                    originals.as_ref(),
                )
                .map_err(|error| format!("checkpoint run prompt: {error}"))?;
        }
        Ok(originals)
    }

    async fn prepare_recovery(
        &self,
        args: &HeadlessArgs,
        control: &RunControl,
        terminal: &mut StreamResult,
    ) -> Result<(), String> {
        let Some(directory) = args.recovery_dir.clone() else {
            return Ok(());
        };
        let roots = args.recovery_roots.clone();
        let data = args.data_dir.clone();
        let artifacts = control
            .artifact_root
            .clone()
            .or_else(|| args.artifacts_dir.clone());
        let workspace = args.protect_workspace_originals.clone();
        let owner = self.id.clone();
        // Inventory the operator's roots before any tool runs, off the ACP event loop.
        let prepared = tokio::task::spawn_blocking(move || {
            let mut excluded = vec![data.as_path()];
            if let Some(root) = artifacts.as_deref() {
                excluded.push(root);
            }
            bamboo_tools::tools::exec_command::OutputRecovery::begin(
                &directory,
                &roots,
                &excluded,
                workspace.as_deref(),
                &owner,
            )
        })
        .await
        .map_err(|error| format!("prepare local recovery worker: {error}"))?
        .map_err(|error| format!("prepare local recovery: {error}"))?;
        terminal.recovery = Some(prepared);
        Ok(())
    }

    async fn admit_to_inbox(
        &self,
        state: &AppState,
        session: &Session,
        text: &str,
    ) -> Result<Message, String> {
        let envelope = bamboo_domain::SessionMessageEnvelope::user_input(&self.id, text);
        let prompt = envelope
            .to_provider_message()
            .map_err(|error| format!("prepare ACP prompt: {error}"))?;
        let expected = bamboo_domain::RootChatModePrecondition {
            birth_token: session.root_mode_birth_token(),
            epoch: session.root_mode_transition_epoch,
            tool_authority_revision: session.root_tool_authority_revision,
        };
        state
            .session_messenger
            .admit_with_root_chat_mode(
                envelope,
                bamboo_domain::SessionActivationPolicy::RespectSpecificWait,
                &expected,
            )
            .await
            .map_err(|error| format!("admit ACP prompt: {error}"))?;
        Ok(prompt)
    }

    async fn save_prompt(&self, state: &AppState, session: &mut Session) -> Result<(), String> {
        if let Some(mode) = self.permission {
            let session_mode = match mode {
                PermissionMode::Auto => bamboo_domain::SessionPermissionMode::Auto,
                PermissionMode::BypassPermissions => bamboo_domain::SessionPermissionMode::Bypass,
                _ => bamboo_domain::SessionPermissionMode::Default,
            };
            session
                .agent_runtime_state
                .get_or_insert_with(bamboo_domain::AgentRuntimeState::default)
                .set_permission_mode(session_mode);
        }
        // Both provider-model cascades prefer the session pin to a request hint.
        // The no-human-approver flag belongs to ExecuteRequest and is reset per turn.
        if let Some(target) = &self.models.model_ref {
            bamboo_engine::session_app::provider_model::persist_model_ref(session, target);
        }
        state
            .storage
            .save_session(session)
            .await
            .map_err(|e| format!("save session: {e}"))?;
        // Unlike first creation, refreshing this existing index is best effort.
        let _ = state.session_store.save_session(session).await;
        Ok(())
    }
}
