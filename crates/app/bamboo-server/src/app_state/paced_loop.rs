//! Human-owned scheduled turns in an existing Session. Each tick reserves
//! the ordinary execution owner and releases it between turns.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bamboo_domain::session::{inbox::PACED_LOOP_INSTRUCTION, PACED_LOOP_METADATA_KEY};
use bamboo_domain::{
    is_matching_session_message, ActorDirectoryPort, ActorLogicalState, AgentStatusState, Session,
    SessionInboxPort, SessionKind, SessionMessageEnvelope, SessionMessageId, Storage,
};
use bamboo_engine::{ChildCompletionCoordinator, SessionCache, SessionSnapshot};
use bamboo_storage::{LockedSessionStore, SessionStoreV2};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod adaptive;
mod model_tool;
mod natural_request;
pub(super) use adaptive::ScheduleLoopWakeupTool;
use adaptive::{AdaptiveTurn, LoopMode, NextWakeup, ADAPTIVE_FALLBACK_SECONDS};
pub(super) use model_tool::SessionLoopTool;

const MAX_PROMPT_BYTES: usize = 16 * 1024;
const LIFETIME: TimeDelta = TimeDelta::days(7);
const RETRY_DELAY: TimeDelta = TimeDelta::seconds(5);
const MAX_ATTEMPTS_PER_TICK: usize = 4;
const ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

const SYSTEM_GUIDANCE: &str = "This turn was triggered by the user's fixed-interval Bamboo loop. Carry out one occurrence of the scheduled task now. Any timing language in the request is the cadence Bamboo already manages. Use relevant context from this session. Re-check the current state before repeating work with side effects. Use the normal tool and permission policy. If an action fails or requires input, briefly report what happened and what remains. Avoid repeatedly retrying an unavailable action within this turn. Finish the turn normally: Bamboo owns the timer and will attempt later iterations, including after errors. Do not wait for the next tick in this turn or create another schedule to continue this loop.";
const ADAPTIVE_SYSTEM_GUIDANCE: &str = "This turn was triggered by the user's adaptive Bamboo loop. Carry out one occurrence of the scheduled task now. Use the normal tool and permission policy and re-check state before repeating work with side effects. Before finishing, call schedule_loop_wakeup if available, with a delay between 60 and 3600 seconds and a short reason based on what you observed. Choose a shorter wait for work actively changing and a longer wait when there is little to check. Report blockers and finish normally. Bamboo keeps the schedule after errors or missing wakeup suggestions. Do not sleep, wait for another occurrence, or create a second schedule.";

pub(crate) fn has_mentioned_interval(text: &str) -> bool {
    natural_request::has_mentioned_interval(text)
}

pub(crate) fn is_natural_loop_control(text: &str) -> bool {
    natural_request::stop(text.trim()) || natural_request::resume(text.trim())
}

pub(crate) enum PacedLoopCommand {
    Status,
    Start {
        interval_seconds: u64,
        prompt: String,
    },
    StartAdaptive {
        prompt: String,
    },
    Stop,
    Resume,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum PacedLoopError {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Internal(String),
    #[error("Session not found")]
    NotFound,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum LoopStatus {
    Scheduled,
    Paused,
    Stopped,
    Expired,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum InboxAttention {
    BlockedActivation,
}

#[derive(Serialize)]
pub(crate) struct PacedLoopRecord {
    id: Uuid,
    prompt: String,
    mode: LoopMode,
    interval_seconds: u64,
    state: LoopStatus,
    next_fire_at: Option<DateTime<Utc>>,
    expires_at: DateTime<Utc>,
    iteration: u64,
    last_run_id: Option<String>,
    last_run_status: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_wakeup_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inbox_attention: Option<InboxAttention>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PacedLoopState {
    version: u32,
    id: Uuid,
    host_instance: Uuid,
    interval_seconds: u64,
    prompt: String,
    next_fire_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    stopped: bool,
    iteration: u64,
    last_run_id: Option<String>,
    dispatch_failed: bool,
    #[serde(default, skip_serializing_if = "LoopMode::is_fixed")]
    mode: LoopMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    adaptive_turn: Option<AdaptiveTurn>,
}

#[derive(Deserialize)]
struct RecordedOutcome {
    run_id: String,
    status: String,
    finished_at: Option<DateTime<Utc>>,
}

impl PacedLoopState {
    fn read(session: &Session) -> Result<Option<Self>, PacedLoopError> {
        let Some(raw) = session.metadata.get(PACED_LOOP_METADATA_KEY) else {
            return Ok(None);
        };
        let state = serde_json::from_str::<Self>(raw)
            .map_err(|_| PacedLoopError::Internal("Stored session loop is unreadable".into()))?;
        if state.version != 1
            || validate_start(state.interval_seconds, &state.prompt).is_err()
            || (state.mode.is_fixed() && state.adaptive_turn.is_some())
            || (!state.mode.is_fixed() && state.interval_seconds != ADAPTIVE_FALLBACK_SECONDS)
            || state
                .adaptive_turn
                .as_ref()
                .and_then(|turn| turn.advice.as_ref())
                .is_some_and(|advice| !advice.is_valid())
        {
            return Err(PacedLoopError::Internal(
                "Stored session loop is invalid".into(),
            ));
        }
        Ok(Some(state))
    }

    fn status(&self, host_instance: Uuid, now: DateTime<Utc>) -> LoopStatus {
        if self.stopped {
            LoopStatus::Stopped
        } else if self.expires_at <= now {
            LoopStatus::Expired
        } else if self.host_instance != host_instance {
            LoopStatus::Paused
        } else {
            LoopStatus::Scheduled
        }
    }

    fn last_run_status(&self, session: &Session) -> Option<&'static str> {
        if self.dispatch_failed {
            return Some("dispatch_failed");
        }
        let run_id = self.last_run_id.as_deref()?;
        if let Some(status) =
            self.outcome(session)
                .and_then(|outcome| match outcome.status.as_str() {
                    "completed" => Some("completed"),
                    "failed" => Some("failed"),
                    "cancelled" => Some("cancelled"),
                    "suspended" => Some("suspended"),
                    _ => None,
                })
        {
            return Some(status);
        }
        if session.agent_runtime_state.as_ref().is_some_and(|runtime| {
            runtime.run_id == run_id
                && matches!(
                    runtime.status,
                    AgentStatusState::Initializing
                        | AgentStatusState::Running
                        | AgentStatusState::Finalizing
                )
        }) {
            Some("running")
        } else {
            Some("unconfirmed")
        }
    }

    fn outcome(&self, session: &Session) -> Option<RecordedOutcome> {
        let raw = session
            .metadata
            .get(bamboo_domain::session::PACED_LOOP_OUTCOME_METADATA_KEY)?;
        let outcome: RecordedOutcome = serde_json::from_str(raw).ok()?;
        (self.last_run_id.as_deref() == Some(outcome.run_id.as_str())).then_some(outcome)
    }

    fn committed_run(&self, session: &Session) -> Option<&str> {
        let run_id = self.last_run_id.as_deref()?;
        // Ordinary Root executions use fenced Inbox admission instead of a
        // Child's host-run marker. Verify the exact published occurrence.
        let message_id = SessionMessageId::stable(
            PACED_LOOP_INSTRUCTION,
            &serde_json::json!({
                "generation": self.id,
                "occurrence": self.iteration,
                "run_id": run_id,
            }),
        );
        session
            .session_inbox_admission()?
            .receipt_for(message_id.as_str())?;
        let message = session
            .messages
            .iter()
            .rev()
            .find(|message| message.id == message_id.as_str())?;
        let marker = message.metadata.as_ref()?.get("session_message")?;
        let envelope = SessionMessageEnvelope::deserialize(marker).ok()?;
        (envelope.target_session_id == session.id
            && envelope.paced_loop_run_id() == Some(run_id)
            && is_matching_session_message(message, &envelope))
        .then_some(run_id)
    }

    fn next_wakeup(&self, session: &Session) -> NextWakeup<'_> {
        let fallback = NextWakeup {
            at: self.next_fire_at,
            advice: None,
            awaiting_outcome: false,
        };
        let Some(turn) = self
            .adaptive_turn
            .as_ref()
            .filter(|_| !self.dispatch_failed)
        else {
            return fallback;
        };
        let Some(outcome) = self.outcome(session) else {
            return NextWakeup {
                awaiting_outcome: true,
                ..fallback
            };
        };
        let Some(finished_at) = outcome.finished_at else {
            return fallback;
        };
        let advice = turn
            .advice
            .as_ref()
            .filter(|_| outcome.status == "completed");
        // A backwards wall-clock adjustment cannot move this wakeup before
        // the time when the iteration was admitted.
        let admitted_at = self
            .next_fire_at
            .checked_sub_signed(TimeDelta::seconds(ADAPTIVE_FALLBACK_SECONDS as i64))
            .unwrap_or(finished_at);
        let delay = advice.map_or(ADAPTIVE_FALLBACK_SECONDS, |advice| advice.delay_seconds);
        NextWakeup {
            at: finished_at
                .max(admitted_at)
                .checked_add_signed(TimeDelta::seconds(delay as i64))
                .unwrap_or(fallback.at),
            advice,
            awaiting_outcome: false,
        }
    }

    fn project(
        &self,
        session: &Session,
        host_instance: Uuid,
        now: DateTime<Utc>,
    ) -> PacedLoopRecord {
        let state = self.status(host_instance, now);
        let wakeup = self.next_wakeup(session);
        PacedLoopRecord {
            id: self.id,
            prompt: self.prompt.clone(),
            mode: self.mode,
            interval_seconds: wakeup
                .advice
                .map_or(self.interval_seconds, |advice| advice.delay_seconds),
            state,
            next_fire_at: matches!(state, LoopStatus::Scheduled)
                .then_some(wakeup.at)
                .filter(|at| *at < self.expires_at),
            expires_at: self.expires_at,
            iteration: self.iteration,
            last_run_id: self.last_run_id.clone(),
            last_run_status: self.last_run_status(session),
            next_wakeup_reason: wakeup.advice.map(|advice| advice.reason.clone()),
            inbox_attention: None,
        }
    }

    fn advance(&mut self, now: DateTime<Utc>) {
        if self.mode.is_fixed() {
            let interval = self.interval_seconds as i64;
            let elapsed = (now - self.next_fire_at).num_seconds().max(0);
            let cadence_steps = elapsed / interval + 1;
            self.next_fire_at += TimeDelta::seconds(cadence_steps * interval);
        } else {
            // Commit a fallback before dispatch so a proposal is never required
            // in order for this generation to keep running.
            self.next_fire_at = now + TimeDelta::seconds(ADAPTIVE_FALLBACK_SECONDS as i64);
            self.adaptive_turn = Some(AdaptiveTurn::default());
        }
        self.iteration += 1;
    }
}

fn validate_start(interval_seconds: u64, prompt: &str) -> Result<(), PacedLoopError> {
    if !(60..=86_400).contains(&interval_seconds) {
        return Err(PacedLoopError::Invalid(
            "Loop interval must be between 1 minute and 1 day".into(),
        ));
    }
    if prompt.trim().is_empty() || prompt.len() > MAX_PROMPT_BYTES {
        return Err(PacedLoopError::Invalid(
            "Loop prompt must contain 1 to 16384 UTF-8 bytes".into(),
        ));
    }
    Ok(())
}

pub(crate) fn supported_root(session: &Session) -> bool {
    session.kind == SessionKind::Root
        && session.authority_identity.is_ordinary()
        && session.parent_session_id.is_none()
        && !session
            .metadata
            .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
}

pub(crate) fn waiting_for_existing_work(session: &Session) -> bool {
    waiting_for_pending_work(session) || reports_active_execution(session)
}

fn waiting_for_pending_work(session: &Session) -> bool {
    session.has_runtime_wait()
        || session.metadata.contains_key("runtime.suspend_reason")
        || session
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
        || bamboo_engine::session_app::execute::has_pending_user_message(session)
}

fn reports_active_execution(session: &Session) -> bool {
    session.agent_runtime_state.as_ref().is_some_and(|runtime| {
        matches!(
            runtime.status,
            AgentStatusState::Initializing
                | AgentStatusState::Running
                | AgentStatusState::Finalizing
        )
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Due {
    generation: Uuid,
    at: DateTime<Utc>,
}

pub(super) struct PacedLoops {
    host_instance: Uuid,
    // Process-local hints only. The canonical Session record controls admission.
    due: Mutex<HashMap<String, Due>>,
    store: Arc<SessionStoreV2>,
    persistence: Arc<LockedSessionStore>,
    sessions: SessionCache,
    inbox: Arc<dyn SessionInboxPort>,
    coordinator: Arc<ChildCompletionCoordinator>,
}

impl PacedLoops {
    pub(super) fn new(
        store: Arc<SessionStoreV2>,
        persistence: Arc<LockedSessionStore>,
        sessions: SessionCache,
        inbox: Arc<dyn SessionInboxPort>,
        coordinator: Arc<ChildCompletionCoordinator>,
    ) -> Self {
        Self {
            host_instance: Uuid::new_v4(),
            due: Mutex::new(HashMap::new()),
            store,
            persistence,
            sessions,
            inbox,
            coordinator,
        }
    }

    fn schedule(&self, id: &str, state: &PacedLoopState, now: DateTime<Utc>) {
        let mut due = self.due.lock().expect("paced loop hints poisoned");
        if matches!(state.status(self.host_instance, now), LoopStatus::Scheduled) {
            // On an adaptive dispatch, start observing the existing terminal
            // checkpoint before the durable fallback is due.
            let at = if state.adaptive_turn.is_some() && !state.dispatch_failed {
                now + RETRY_DELAY
            } else {
                state.next_fire_at
            };
            due.insert(
                id.to_owned(),
                Due {
                    generation: state.id,
                    at: at.min(state.expires_at),
                },
            );
        } else {
            due.remove(id);
        }
    }

    async fn commit(
        &self,
        session: Session,
        state: &PacedLoopState,
        owner: Option<&bamboo_domain::RootActorRuntimeWrite>,
    ) -> Result<Session, PacedLoopError> {
        let value = serde_json::to_string(state)
            .map_err(|_| PacedLoopError::Internal("Could not serialize session loop".into()))?;
        let store = self.store.clone();
        let id = session.id.clone();
        let owner = owner.cloned();
        // The V2 writer reloads and publishes a full Session. Poll it outside
        // the nested model-tool stack while retaining the exact Actor fence.
        let result = tokio::spawn(async move {
            Box::pin(store.save_paced_loop_metadata_with_owner(&session, value, owner.as_ref()))
                .await
        })
        .await
        .map_err(|error| {
            tracing::warn!(session_id = %id, %error, "session loop storage task did not finish");
            PacedLoopError::Internal("Session loop storage task did not finish".into())
        })?;
        let saved = result.map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => PacedLoopError::NotFound,
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::AlreadyExists => {
                PacedLoopError::Conflict(
                    "Session changed while updating the loop. Try again.".into(),
                )
            }
            _ => {
                tracing::warn!(session_id = %id, %error, "could not persist session loop");
                PacedLoopError::Internal("Could not persist the session loop".into())
            }
        })?;
        self.sessions.insert(
            saved.id.clone(),
            Arc::new(SessionSnapshot::new(saved.clone())),
        );
        Ok(saved)
    }

    async fn load(&self, id: &str) -> Result<Session, PacedLoopError> {
        Self::loaded(id, self.store.load_session(id).await)
    }

    fn loaded(
        id: &str,
        result: std::io::Result<Option<Session>>,
    ) -> Result<Session, PacedLoopError> {
        result
            .map_err(|error| {
                tracing::warn!(session_id = id, %error, "could not load loop Session");
                PacedLoopError::Internal("Could not load the session".into())
            })?
            .ok_or(PacedLoopError::NotFound)
    }

    async fn status(
        &self,
        id: &str,
        router: &bamboo_engine::SessionActivationRouter,
    ) -> Result<Option<PacedLoopRecord>, PacedLoopError> {
        let session = {
            let _guard = self.persistence.acquire_lock(id).await;
            Self::loaded(id, self.store.load_session_status(id).await)?
        };
        let Some(state) = PacedLoopState::read(&session)? else {
            return Ok(None);
        };
        let now = Utc::now();
        let mut record = state.project(&session, self.host_instance, now);
        // Never hold the Session lock while checking for an execution owner.
        // An unavailable observation must not hide a known stopped loop.
        if matches!(record.state, LoopStatus::Stopped) {
            record.inbox_attention = tokio::time::timeout(
                ADMISSION_WAIT,
                self.inbox_attention(&session, state.id, router, now),
            )
            .await
            .ok()
            .flatten();
        }
        Ok(Some(record))
    }

    async fn inbox_attention(
        &self,
        session: &Session,
        loop_id: Uuid,
        router: &bamboo_engine::SessionActivationRouter,
        now: DateTime<Utc>,
    ) -> Option<InboxAttention> {
        use bamboo_storage::v2::TerminalRecoveryCandidate::Inspect;

        let id = &session.id;
        let entry = self.store.get_index_entry(id).await?;
        let candidates = self.store.recovery_candidates(&entry).await;
        let Inspect(Some(version)) = candidates.terminal else {
            return None;
        };
        if !candidates.inbox
            || !version.blocks_expired_root_reservation(session, now)
            || !self.inbox.inspect(id).await.ok()?.activation_pending()
        {
            return None;
        }
        // Recheck the stopped generation and the physical snapshot around the
        // Inbox read. A replacement or repair invalidates the old observation.
        let current = self.store.load_session_status(id).await.ok()??;
        let state = PacedLoopState::read(&current).ok()??;
        if state.id != loop_id
            || !state.stopped
            || !version.blocks_expired_root_reservation(&current, now)
        {
            return None;
        }
        let latest = self.store.get_index_entry(id).await?;
        if !matches!(self.store.recovery_candidates(&latest).await.terminal, Inspect(Some(after)) if after == version)
            || router.has_activation_owner_or_reservation(id).await
        {
            return None;
        }
        Some(InboxAttention::BlockedActivation)
    }

    async fn apply(
        &self,
        id: &str,
        command: PacedLoopCommand,
    ) -> Result<Option<PacedLoopRecord>, PacedLoopError> {
        let _guard = self.persistence.acquire_lock(id).await;
        let session = self.load(id).await?;
        self.apply_to_session(session, command, None).await
    }

    async fn apply_from_model(
        &self,
        id: &str,
        input: model_tool::HumanInput<'_>,
    ) -> Result<Option<PacedLoopRecord>, PacedLoopError> {
        let _guard = self.persistence.acquire_lock(id).await;
        let session = self.load(id).await?;
        let owner = input.owner;
        let command = input.command(&session)?;
        self.apply_to_session(session, command, Some(owner)).await
    }

    fn start(
        &self,
        session: &Session,
        previous: Option<&PacedLoopState>,
        now: DateTime<Utc>,
        mode: LoopMode,
        interval_seconds: u64,
        prompt: String,
    ) -> Result<PacedLoopState, PacedLoopError> {
        validate_start(interval_seconds, &prompt)?;
        if !supported_root(session) {
            return Err(PacedLoopError::Conflict(
                "Loops require an ordinary Root session".into(),
            ));
        }
        if previous.is_some_and(|state| {
            matches!(
                state.status(self.host_instance, now),
                LoopStatus::Scheduled | LoopStatus::Paused
            )
        }) {
            return Err(PacedLoopError::Conflict(
                "This session already has a loop. Stop or resume it first.".into(),
            ));
        }
        Ok(PacedLoopState {
            version: 1,
            id: Uuid::new_v4(),
            host_instance: self.host_instance,
            mode,
            interval_seconds,
            prompt,
            next_fire_at: if mode.is_fixed() {
                now + TimeDelta::seconds(interval_seconds as i64)
            } else {
                now
            },
            expires_at: now + LIFETIME,
            stopped: false,
            iteration: 0,
            last_run_id: None,
            dispatch_failed: false,
            adaptive_turn: None,
        })
    }

    async fn apply_to_session(
        &self,
        session: Session,
        command: PacedLoopCommand,
        owner: Option<&bamboo_domain::RootActorRuntimeWrite>,
    ) -> Result<Option<PacedLoopRecord>, PacedLoopError> {
        let id = session.id.clone();
        let now = Utc::now();
        let previous = PacedLoopState::read(&session)?;
        let state = match command {
            PacedLoopCommand::Status => {
                return Ok(previous.map(|state| state.project(&session, self.host_instance, now)));
            }
            PacedLoopCommand::Start {
                interval_seconds,
                prompt,
            } => self.start(
                &session,
                previous.as_ref(),
                now,
                LoopMode::Fixed,
                interval_seconds,
                prompt,
            )?,
            PacedLoopCommand::StartAdaptive { prompt } => self.start(
                &session,
                previous.as_ref(),
                now,
                LoopMode::Adaptive,
                ADAPTIVE_FALLBACK_SECONDS,
                prompt,
            )?,
            PacedLoopCommand::Stop => {
                let Some(mut state) = previous else {
                    return Ok(None);
                };
                if matches!(
                    state.status(self.host_instance, now),
                    LoopStatus::Stopped | LoopStatus::Expired
                ) {
                    return Ok(Some(state.project(&session, self.host_instance, now)));
                }
                state.stopped = true;
                state.adaptive_turn = None;
                state
            }
            PacedLoopCommand::Resume => {
                let Some(mut state) = previous else {
                    return Err(PacedLoopError::Conflict(
                        "There is no loop to resume".into(),
                    ));
                };
                if !supported_root(&session)
                    || !matches!(state.status(self.host_instance, now), LoopStatus::Paused)
                {
                    return Err(PacedLoopError::Conflict(
                        "Only a paused loop in an ordinary Root session can resume".into(),
                    ));
                }
                state.host_instance = self.host_instance;
                state.adaptive_turn = None;
                state.next_fire_at = if state.mode.is_fixed() {
                    now + TimeDelta::seconds(state.interval_seconds as i64)
                } else {
                    now
                };
                state
            }
        };
        // Register a provisional wake before a Start/Resume write whose
        // acknowledgement could be lost. The tick re-reads the exact canonical
        // generation and Host instance before it can reserve a turn.
        if matches!(state.status(self.host_instance, now), LoopStatus::Scheduled) {
            self.schedule(&id, &state, now);
        }
        let saved = self.commit(session, &state, owner).await?;
        self.schedule(&id, &state, now);
        Ok(Some(state.project(&saved, self.host_instance, now)))
    }

    pub(super) async fn tick(&self, now: DateTime<Utc>) {
        let mut ready: Vec<_> = self
            .due
            .lock()
            .expect("paced loop hints poisoned")
            .iter()
            .filter(|(_, due)| due.at <= now)
            .map(|(id, due)| (id.clone(), *due))
            .collect();
        ready.sort_unstable_by(|a, b| (a.1.at, &a.0).cmp(&(b.1.at, &b.0)));
        for (id, expected) in ready.into_iter().take(MAX_ATTEMPTS_PER_TICK) {
            let retry = match self.fire(&id, expected, now).await {
                Ok(retry) => retry,
                Err(PacedLoopError::NotFound) => false,
                Err(error) => {
                    tracing::warn!(session_id = id, %error, "session loop will retry");
                    true
                }
            };
            // A concurrent command or a successful occurrence may have already
            // replaced the hint. Never revive a stale generation on error.
            let mut due = self.due.lock().expect("paced loop hints poisoned");
            if due.get(&id) == Some(&expected) {
                if retry {
                    due.insert(
                        id,
                        Due {
                            at: now + RETRY_DELAY,
                            ..expected
                        },
                    );
                } else {
                    due.remove(&id);
                }
            }
        }
    }

    async fn waiting_for_existing_turn(&self, session: &Session, state: &PacedLoopState) -> bool {
        if waiting_for_pending_work(session) {
            return true;
        }
        if !reports_active_execution(session) {
            return false;
        }
        // A storage outage may interrupt both the terminal Session save and
        // Actor finalization. Only the loop's own preceding run can leave an
        // active diagnostic that the scheduler is allowed to disregard.
        let Some(run_id) = state.committed_run(session) else {
            return true;
        };
        if session.host_run_id().is_some_and(|id| id != run_id)
            || session.last_run_status().as_deref() == Some("pending")
        {
            return true;
        }
        let Ok(Ok(entry)) =
            tokio::time::timeout(ADMISSION_WAIT, self.store.inspect_actor(&session.id)).await
        else {
            return true;
        };
        // The runtime diagnostic grants no execution authority. Even after
        // confirmed termination or lease expiry, the runner slot and the
        // regular Actor claim still have to succeed.
        !(entry.actor.matches_session(session)
            && entry.actor.project_id == session.project_id_meta()
            && entry.actor.state != ActorLogicalState::Retired
            && entry.activation.is_some_and(|activation| {
                activation.run_id == run_id
                    && (!activation.status.is_live() || activation.lease_expires_at <= Utc::now())
            }))
    }

    async fn fire(&self, id: &str, due: Due, now: DateTime<Utc>) -> Result<bool, PacedLoopError> {
        // Read behind any provisional start/resume under the same lock. This
        // keeps a slow, unacknowledged write from losing its only wake hint.
        // Release the lock before asking the router for an execution owner.
        let initial = {
            let Ok(_guard) =
                tokio::time::timeout(ADMISSION_WAIT, self.persistence.acquire_lock(id)).await
            else {
                return Ok(true);
            };
            self.load(id).await?
        };
        let Some(state) = PacedLoopState::read(&initial)?.filter(|state| {
            state.id == due.generation
                && matches!(state.status(self.host_instance, now), LoopStatus::Scheduled)
        }) else {
            return Ok(false);
        };
        let wakeup = state.next_wakeup(&initial);
        if wakeup.at > now {
            if wakeup.awaiting_outcome {
                return Ok(true);
            }
            // A prior write may have committed before its acknowledgement
            // failed. Rebuild the hint from canonical state, never replay it.
            let mut hints = self.due.lock().expect("paced loop hints poisoned");
            if hints.get(id) == Some(&due) {
                hints.insert(
                    id.to_owned(),
                    Due {
                        generation: state.id,
                        at: wakeup.at.min(state.expires_at),
                    },
                );
            }
            return Ok(false);
        }
        if !supported_root(&initial)
            || !self.coordinator.allows_paced_loop_turn(&initial)
            || self.waiting_for_existing_turn(&initial, &state).await
        {
            return Ok(true);
        }
        // An unrelated in-progress router handoff must not pin the Host's
        // shared wake tick. No durable loop update has happened at this stage.
        let Ok(Some(reservation)) =
            tokio::time::timeout(ADMISSION_WAIT, self.coordinator.reserve_paced_loop_turn(id))
                .await
        else {
            return Ok(true);
        };
        let Ok(guard) =
            tokio::time::timeout(ADMISSION_WAIT, self.persistence.acquire_lock(id)).await
        else {
            drop(reservation);
            return Ok(true);
        };
        let result = self.admit(id, due, now, state.iteration, reservation).await;
        drop(guard);
        result
    }

    fn current_due(
        &self,
        session: &Session,
        due: Due,
        now: DateTime<Utc>,
    ) -> Result<Option<PacedLoopState>, PacedLoopError> {
        Ok(PacedLoopState::read(session)?.filter(|state| {
            state.id == due.generation
                && state.next_wakeup(session).at <= now
                && matches!(state.status(self.host_instance, now), LoopStatus::Scheduled)
        }))
    }

    async fn admit(
        &self,
        id: &str,
        due: Due,
        now: DateTime<Utc>,
        previous_iteration: u64,
        mut reservation: bamboo_engine::execution::SessionExecutionReservation,
    ) -> Result<bool, PacedLoopError> {
        let prepared = async {
            let session = self.load(id).await?;
            let Some(state) = self.current_due(&session, due, now.max(Utc::now()))? else {
                return Ok(None);
            };
            if state.iteration != previous_iteration
                || !supported_root(&session)
                || !self.coordinator.allows_paced_loop_turn(&session)
                || self.waiting_for_existing_turn(&session, &state).await
            {
                return Ok(None);
            }
            let backlog = self.inbox.inspect(id).await.map_err(|_| {
                PacedLoopError::Internal("Session Inbox is temporarily unavailable".into())
            })?;
            if backlog.activation_pending() {
                return Ok(None);
            }
            self.coordinator
                .prepare_paced_loop_turn(&mut reservation, &session)
                .await
                .map_err(|error| {
                    tracing::warn!(session_id = id, %error, "could not bind session loop turn");
                    PacedLoopError::Internal("Could not prepare the session loop turn".into())
                })?;
            Ok(Some((session, state)))
        }
        .await;

        let (session, mut state) = match prepared {
            Ok(Some(candidate)) => candidate,
            result => {
                // Release outside the caller-held persistence guard. The
                // reservation itself provides cancellation-safe cleanup.
                drop(reservation);
                return result.map(|_| true);
            }
        };
        let now = now.max(Utc::now());
        if !matches!(state.status(self.host_instance, now), LoopStatus::Scheduled) {
            drop(reservation);
            return Ok(false);
        }
        if !self.coordinator.allows_paced_loop_turn(&session) {
            return Ok(true);
        }
        let before = if session.is_project_manager_session() {
            PacedLoopState::read(&session)?
        } else {
            None
        };
        let previous = state.last_run_status(&session).unwrap_or("none");
        state.advance(now);
        state.last_run_id = Some(reservation.run_id().to_owned());
        state.dispatch_failed = false;
        let saved = self.commit(session, &state, None).await?;
        self.schedule(id, &state, now);
        let adaptive = !state.mode.is_fixed();
        let instructions = if adaptive {
            ADAPTIVE_SYSTEM_GUIDANCE
        } else {
            SYSTEM_GUIDANCE
        };
        let guidance = format!(
            "{instructions}\n\nScheduled iteration {}. Previous scheduled turn status: {previous}.",
            state.iteration
        );
        match self
            .coordinator
            .dispatch_paced_loop_turn(
                reservation,
                saved.clone(),
                state.prompt.clone(),
                state.id,
                state.iteration,
                Some(guidance),
                adaptive,
            )
            .await
        {
            Ok(true) => (),
            Ok(false) => {
                // The Manager paused during commit. No message was published.
                // Restore the exact due item under the same session lock.
                if let Some(before) = before {
                    self.commit(saved, &before, None).await?;
                    self.schedule(id, &before, now);
                }
                return Ok(true);
            }
            Err(error) => {
                tracing::warn!(session_id = id, %error, "session loop dispatch failed; future iterations stay scheduled");
                state.dispatch_failed = true;
                self.commit(saved, &state, None).await?;
            }
        }
        Ok(false)
    }
}

impl super::AppState {
    pub(crate) async fn apply_paced_loop(
        &self,
        session_id: &str,
        command: PacedLoopCommand,
    ) -> Result<Option<PacedLoopRecord>, PacedLoopError> {
        if matches!(command, PacedLoopCommand::Status) {
            return self
                .paced_loops
                .status(session_id, &self.session_activation_router)
                .await;
        }
        // As with native chat admission, a dropped HTTP request must not
        // cancel the canonical write or leave its scheduler handoff stranded.
        let loops = self.paced_loops.clone();
        let session_id = session_id.to_owned();
        tokio::spawn(async move { loops.apply(&session_id, command).await })
            .await
            .map_err(|error| {
                tracing::error!(%error, "session loop command task failed");
                PacedLoopError::Internal("Session loop command did not finish".into())
            })?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overdue_ticks_advance_once_and_keep_the_original_cadence() {
        let due = DateTime::from_timestamp(1_000, 0).unwrap();
        let mut state = PacedLoopState {
            version: 1,
            id: Uuid::new_v4(),
            host_instance: Uuid::new_v4(),
            interval_seconds: 60,
            prompt: "Check the build".to_owned(),
            next_fire_at: due,
            expires_at: due + LIFETIME,
            stopped: false,
            iteration: 0,
            last_run_id: None,
            dispatch_failed: false,
            mode: LoopMode::Fixed,
            adaptive_turn: None,
        };
        let legacy = serde_json::to_value(&state).unwrap();
        assert!(legacy.get("mode").is_none());
        assert!(legacy.get("adaptive_turn").is_none());
        assert!(serde_json::from_value::<PacedLoopState>(legacy)
            .unwrap()
            .mode
            .is_fixed());
        state.advance(due + TimeDelta::seconds(145));
        assert_eq!(state.iteration, 1);
        assert_eq!(state.next_fire_at, due + TimeDelta::seconds(180));
        assert!(matches!(
            state.status(Uuid::new_v4(), due),
            LoopStatus::Paused
        ));
        assert!(matches!(
            state.status(state.host_instance, state.expires_at),
            LoopStatus::Expired
        ));
    }
}

#[cfg(test)]
mod host_tests;
