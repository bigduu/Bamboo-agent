//! Opt-in Personal Bot checks. Only an owner action in this running Host
//! can enable analysis. The model may propose a goal but cannot start it.
mod book;
mod evidence;
mod model;
mod persistence;
mod policy;
mod runtime;
mod timing;
mod tool;

#[cfg(test)]
mod tests;

pub(crate) use book::Edit;
pub(crate) use tool::PersonalFollowupTool;

use super::ticket_application::TicketApplication;
use bamboo_domain::{
    Session, SessionCallerReference, SessionConversationFence, Storage, SupervisorReference,
    DEFAULT_SUPERVISOR_SESSION_ID,
};
use bamboo_engine::{events::AccountEventSink, SessionActivationRouter};
use bamboo_llm::{Config, ProviderRegistry};
use bamboo_memory::ledger_store::LedgerStore;
use book::{Book, Command, ReportKind, Watch};
use chrono::Utc;
use persistence::{Guard, Store};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc};
use tokio::sync::{watch, RwLock};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("Invalid or unsupported follow-up request")]
    Invalid,
    #[error("Refresh the follow-up list and try again")]
    Conflict,
    #[error("Personal follow-ups require current owner access")]
    Forbidden,
    #[error("Personal follow-ups are unavailable")]
    Unavailable,
}

impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Unavailable
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", from = "InputSource")]
pub(crate) enum Source {
    Agenda,
    Ticket { ticket_id: String },
    Inbox,
}

// Empty structs, rather than serde's unit variants, reject extra arguments.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum InputSource {
    Agenda {},
    Ticket { ticket_id: String },
    Inbox {},
}

impl From<InputSource> for Source {
    fn from(value: InputSource) -> Self {
        match value {
            InputSource::Agenda {} => Self::Agenda,
            InputSource::Ticket { ticket_id } => Self::Ticket { ticket_id },
            InputSource::Inbox {} => Self::Inbox,
        }
    }
}

impl Source {
    fn validate(&self) -> Result<(), Error> {
        if let Self::Ticket { ticket_id } = self {
            if ticket_id.trim() != ticket_id
                || ticket_id.is_empty()
                || ticket_id.len() > 256
                || ticket_id.chars().any(char::is_control)
            {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Owner {
    supervisor: SupervisorReference,
    conversation: SessionConversationFence,
}

impl Owner {
    fn capture(session: &Session) -> Result<Self, Error> {
        Ok(Self {
            supervisor: SupervisorReference {
                session_id: session.id.clone(),
                incarnation_id: session
                    .supervisor_incarnation_id()
                    .ok_or(Error::Forbidden)?,
            },
            conversation: SessionConversationFence::capture(session)?,
        })
    }
}

pub(crate) struct PersonalFollowups {
    storage: Arc<dyn Storage>,
    store: Store,
    config: Arc<RwLock<Config>>,
    registry: Arc<ProviderRegistry>,
    router: Arc<SessionActivationRouter>,
    ledger: LedgerStore,
    tickets: Arc<TicketApplication>,
    shutdown: CancellationToken,
    changes: watch::Sender<u64>,
}

impl PersonalFollowups {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        data_dir: &Path,
        storage: Arc<dyn Storage>,
        config: Arc<RwLock<Config>>,
        registry: Arc<ProviderRegistry>,
        router: Arc<SessionActivationRouter>,
        account: &Arc<AccountEventSink>,
        tickets: Arc<TicketApplication>,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        Arc::new(Self {
            storage,
            store: Store::new(data_dir),
            config,
            registry,
            router,
            ledger: account.ledger_store(data_dir.to_path_buf()),
            tickets,
            shutdown: shutdown.child_token(),
            changes: watch::channel(0).0,
        })
    }

    /// Stop admission and cancel in-flight inference before the HTTP and
    /// local chat drains. This cannot stop the other Host services.
    pub(crate) fn stop(&self) {
        self.shutdown.cancel();
    }

    async fn current(&self) -> Result<(Session, Owner), Error> {
        if self.shutdown.is_cancelled() {
            return Err(Error::Unavailable);
        }
        let session = self
            .storage
            .load_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
            .await?
            .ok_or(Error::Forbidden)?;
        let owner = Owner::capture(&session)?;
        let observed = self
            .storage
            .inspect_supervisor_current_user_scope(&owner.supervisor)
            .await
            .map_err(|_| Error::Forbidden)?;
        if observed.created_at != session.created_at
            || self
                .storage
                .find_host_session_scope(&SessionCallerReference::from(&session))
                .await?
                .is_some()
        {
            return Err(Error::Forbidden);
        }
        Ok((session, owner))
    }

    async fn allowed(&self, session: &Session, source: Option<&Source>) -> Result<(), Error> {
        let mut disabled = self.config.read().await.disabled_tool_references();
        if let Some(raw) = session.metadata.get("disabled_tools") {
            let names: Vec<String> = serde_json::from_str(raw).map_err(|_| Error::Forbidden)?;
            disabled.extend(names);
        }
        let disabled = disabled
            .iter()
            .filter_map(|raw| {
                bamboo_domain::resolve_disabled_tool_reference_name(raw.trim(), |n| {
                    matches!(
                        n,
                        "personal_followup" | "ledger" | "personal_ledger" | "work_inspect"
                    )
                })
            })
            .collect::<std::collections::BTreeSet<_>>();
        if disabled.contains("personal_followup")
            || match source {
                Some(Source::Agenda) => {
                    disabled.contains("ledger") || disabled.contains("personal_ledger")
                }
                Some(Source::Ticket { .. }) => disabled.contains("work_inspect"),
                _ => false,
            }
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    async fn access(&self, caller: Option<&Session>) -> Result<(Guard, Session), Error> {
        let mut guard = self.store.access().await;
        let (current, owner) = self.current().await?;
        if let Some(caller) = caller {
            if Owner::capture(caller)? != owner {
                return Err(Error::Forbidden);
            }
            self.allowed(&current, None).await?;
        }
        self.store.load(&mut guard, owner).await?;
        // Individually paused and failed watches have no ticking worker.
        // A client must see Expired before it can renew a seven-day grant.
        let book = &mut guard.as_mut().ok_or(Error::Unavailable)?.book;
        if book.expire(Utc::now()) {
            book.revision = Uuid::new_v4();
        }
        Ok((guard, current))
    }

    pub(crate) async fn read(&self, status_only: bool) -> Result<Value, Error> {
        let (guard, _) = self.access(None).await?;
        let book = &guard.as_ref().ok_or(Error::Unavailable)?.book;
        Ok(if status_only {
            book.status()
        } else {
            book.snapshot()
        })
    }

    // Cancellation, removal and report reads must remain available even
    // after the owner disables a source or disables this tool entirely.
    pub(crate) async fn edit(&self, edit: Edit) -> Result<Value, Error> {
        let (guard, session) = self.access(None).await?;
        let mut next = guard.as_ref().ok_or(Error::Unavailable)?.book.clone();
        if edit.expected_revision != next.revision {
            return Err(Error::Conflict);
        }
        let mut notify = true;
        let source = match &edit.command {
            Command::Configure { settings }
                if settings.morning.is_some() || settings.evening.is_some() =>
            {
                Some(Source::Agenda)
            }
            Command::Start { source, .. } => Some(source.clone()),
            Command::Resume { id, .. } | Command::Signal { id, .. } => {
                Some(next.watch_mut(*id)?.source.clone())
            }
            Command::ResumeAll {} => {
                self.allowed(&session, None).await?;
                None
            }
            Command::Ack { .. } => {
                notify = false;
                None
            }
            _ => None,
        };
        if let Some(source) = source {
            source.validate()?;
            self.allowed(&session, Some(&source)).await?;
            if matches!(source, Source::Ticket { .. }) {
                evidence::observe(&self.ledger, &self.tickets, &source, Utc::now())
                    .await
                    .map_err(|_| Error::Invalid)?;
            }
        }
        if !next.apply(edit, Utc::now())? {
            return Ok(guard.as_ref().ok_or(Error::Unavailable)?.book.snapshot());
        }
        if self.current().await?.1 != next.owner {
            return Err(Error::Forbidden);
        }
        next.revision = Uuid::new_v4();
        let snapshot = next.snapshot();
        self.store
            .commit(
                guard,
                next,
                self.shutdown.clone(),
                notify.then(|| self.changes.clone()),
            )
            .await?;
        Ok(snapshot)
    }

    async fn propose(
        &self,
        caller: &Session,
        goal: String,
        source: Source,
        request_id: String,
    ) -> Result<Value, Error> {
        let (guard, session) = self.access(Some(caller)).await?;
        self.allowed(&session, Some(&source)).await?;
        source.validate()?;
        if matches!(source, Source::Ticket { .. }) {
            evidence::observe(&self.ledger, &self.tickets, &source, Utc::now())
                .await
                .map_err(|_| Error::Invalid)?;
        }
        let mut next = guard.as_ref().ok_or(Error::Unavailable)?.book.clone();
        let key = request_id;
        let replay = next.proposal_keys.iter().any(|(k, _)| *k == key);
        let receipt = next.propose(goal, source, key)?;
        if replay {
            return Ok(receipt);
        }
        next.revision = Uuid::new_v4();
        self.store
            .commit(guard, next, self.shutdown.clone(), None)
            .await?;
        Ok(receipt)
    }

    async fn list(&self, caller: &Session) -> Result<Value, Error> {
        let (guard, _) = self.access(Some(caller)).await?;
        let book = &guard.as_ref().ok_or(Error::Unavailable)?.book;
        Ok(json!({"watches":book.watches.iter().map(Watch::summary).collect::<Vec<_>>()}))
    }
}
