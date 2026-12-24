//! Own request ledger rollback across preflight, retry and stream bootstrap.
use super::{fit_inputs, transcript_only_extension, RuntimeSessionPersistence, Session};

/// Reconciliation changes just these two lanes before the asynchronous
/// footprint check. Restore them on every exit (including a dropped future)
/// until a commit succeeds or this request needs no persistence.
pub(super) struct RequestDraft<'a> {
    pub(super) session: &'a mut Session,
    prior: Option<Box<RequestLedger>>,
}

struct RequestLedger {
    context: Option<bamboo_domain::ModelContextState>,
    native: bamboo_domain::ProviderTranscriptState,
    updated_at: chrono::DateTime<chrono::Utc>,
}

impl<'a> RequestDraft<'a> {
    pub(super) fn begin(session: &'a mut Session) -> Self {
        let prior = Some(Box::new(RequestLedger {
            context: session.model_context_state.clone(),
            native: session.provider_transcript.clone(),
            updated_at: session.updated_at,
        }));
        Self { session, prior }
    }
}

impl RequestDraft<'_> {
    pub(super) fn transcript_extension(&self) -> bool {
        let Some(prior) = &self.prior else {
            return false;
        };
        let session = &self.session;
        prior.native == session.provider_transcript
            && prior
                .context
                .as_ref()
                .zip(session.model_context_state.as_ref())
                .is_some_and(|(old, new)| transcript_only_extension(old, new))
    }
}

impl Drop for RequestDraft<'_> {
    fn drop(&mut self) {
        self.restore();
    }
}

impl RequestDraft<'_> {
    pub(super) fn restore(&mut self) {
        if let Some(prior) = self.prior.take() {
            self.session.model_context_state = prior.context;
            self.session.provider_transcript = prior.native;
            self.session.updated_at = prior.updated_at;
        }
    }
}

/// The runner owns the request source until the checkpoint succeeds. Persist
/// a separate candidate so failed or dropped futures cannot leak a partial
/// rebase into the next request. A successful rebase belongs to the runner
/// even when the response prepared against the old version must be discarded.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum RequestChange {
    Transcript,
    Refit,
    Unchanged,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CheckpointFit {
    Rebuild,
    Reusable,
    TeamObservation,
}

fn same_observation_request(before: &Session, committed: &Session) -> bool {
    before.id == committed.id
        && before.created_at == committed.created_at
        && before.kind == committed.kind
        && before.model == committed.model
        && before.model_ref == committed.model_ref
        && before.host_run_id() == committed.host_run_id()
        && before
            .agent_runtime_state
            .as_ref()
            .map(|state| &state.run_id)
            == committed
                .agent_runtime_state
                .as_ref()
                .map(|state| &state.run_id)
        && before.conversation_reset == committed.conversation_reset
        && before.provider_transcript == committed.provider_transcript
        && committed.messages.starts_with(&before.messages)
}

impl RequestDraft<'_> {
    pub(super) fn accept(&mut self) {
        self.prior = None;
    }
    pub(super) async fn checkpoint(
        &mut self,
        writer: &dyn RuntimeSessionPersistence,
        fit: CheckpointFit,
    ) -> std::io::Result<RequestChange> {
        let mut candidate = Box::new(self.session.clone());
        writer.checkpoint_runtime_session(&mut candidate).await?;
        if fit == CheckpointFit::TeamObservation
            && !same_observation_request(self.session, &candidate)
        {
            return Err(std::io::Error::other(
                "team observation request was replaced",
            ));
        }
        let change = request_change(self.session, &candidate, fit != CheckpointFit::Rebuild);
        *self.session = *candidate;
        self.accept();
        Ok(change)
    }
}

fn request_change(before: &Session, committed: &Session, reusable_fit: bool) -> RequestChange {
    // Compare both typed lanes, including edits retaining their original IDs.
    // Bookkeeping alone must not trigger a second paid vision description.
    if before.messages != committed.messages
        || before.provider_transcript != committed.provider_transcript
    {
        return RequestChange::Transcript;
    }
    if reusable_fit && fit_inputs(before).is_some_and(|old| Some(old) == fit_inputs(committed)) {
        return RequestChange::Unchanged;
    }
    RequestChange::Refit
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{Message, ProviderFamily, ProviderProtocol};

    fn activate(session: &mut Session) {
        assert!(session
            .activate_provider_transcript_route(
                ProviderFamily::OpenAi,
                ProviderProtocol::OpenAiResponsesV1,
                &"a".repeat(64),
            )
            .unwrap());
    }

    enum Outcome {
        Fail,
        Wait,
        Commit,
    }

    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for Outcome {
        async fn save_runtime_session(&self, _: &mut Session) -> std::io::Result<()> {
            unreachable!()
        }

        async fn load_runtime_session(&self, _: &str) -> std::io::Result<Option<Session>> {
            unreachable!()
        }

        async fn checkpoint_runtime_session(&self, candidate: &mut Session) -> std::io::Result<()> {
            candidate.messages[0].content = "changed in place".into();
            candidate.title = "adopted".into();
            match self {
                Self::Wait => std::future::pending().await,
                Self::Fail => Err(std::io::Error::other("checkpoint refused")),
                Self::Commit => Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn cancellation_or_failure_rolls_back_ledger_and_isolates_partial_rebase() {
        let mut live = Session::new("draft", "model");
        live.add_message(Message::user("original"));
        let original = serde_json::to_value(&live).unwrap();
        for outcome in [Outcome::Fail, Outcome::Wait] {
            {
                let mut draft = RequestDraft::begin(&mut live);
                draft.session.model_context_state = Some(Default::default());
                activate(draft.session);
                let mut saving = Box::pin(draft.checkpoint(&outcome, CheckpointFit::Reusable));
                match outcome {
                    Outcome::Wait => assert!(futures::poll!(&mut saving).is_pending()),
                    _ => assert!(saving.await.is_err()),
                }
            }
            assert_eq!(serde_json::to_value(&live).unwrap(), original);
        }
        let id = live.messages[0].id.clone();
        {
            let mut draft = RequestDraft::begin(&mut live);
            draft.session.model_context_state = Some(Default::default());
            assert_eq!(
                draft
                    .checkpoint(&Outcome::Commit, CheckpointFit::Reusable)
                    .await
                    .unwrap(),
                RequestChange::Transcript
            );
        }
        assert!(live.model_context_state.is_some());
        assert_eq!(live.messages[0].id, id);
        assert_eq!(live.messages[0].content, "changed in place");
        assert_eq!(live.title, "adopted");
    }

    #[tokio::test]
    async fn team_reprepare_rejects_an_in_place_edit_before_adoption() {
        let mut live = Session::new("parent", "model");
        live.add_message(Message::user("original"));
        let mut draft = RequestDraft::begin(&mut live);
        let error = draft
            .checkpoint(&Outcome::Commit, CheckpointFit::TeamObservation)
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("team observation request was replaced"));
        assert_eq!(draft.session.messages[0].content, "original");
    }

    #[test]
    fn team_reprepare_preserves_only_an_append_to_the_same_request() {
        let mut live = Session::new("parent", "model");
        live.add_message(Message::user("original"));
        let mut appended = live.clone();
        appended.add_message(Message::user("pending user input"));
        assert!(same_observation_request(&live, &appended));
        for edit in [
            |s: &mut Session| s.messages[0].content = "changed".into(),
            |s: &mut Session| s.created_at += chrono::Duration::seconds(1),
            |s: &mut Session| s.id = "other".into(),
            |s: &mut Session| s.model = "other".into(),
            activate,
        ] {
            let mut changed = appended.clone();
            edit(&mut changed);
            assert!(!same_observation_request(&live, &changed));
        }
    }

    #[test]
    fn response_requires_both_transcripts_and_control_inputs_to_match() {
        let live = Session::new("version", "model");
        let mut changed = live.clone();
        changed.updated_at += chrono::Duration::seconds(1);
        assert_eq!(
            request_change(&live, &changed, true),
            RequestChange::Unchanged
        );
        changed.lesson_context = Some("new lesson".into());
        assert_eq!(request_change(&live, &changed, true), RequestChange::Refit);
        activate(&mut changed);
        assert_eq!(
            request_change(&live, &changed, true),
            RequestChange::Transcript
        );
    }
}
