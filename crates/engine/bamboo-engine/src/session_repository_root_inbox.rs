//! A bounded provider-boundary consumer for ordinary Root inputs.
use super::*;
use bamboo_domain::session::inbox::WorkRootInput;
use bamboo_domain::{
    ActorActivation, ActorActivationStatus, RootActorRuntimeWrite, RootInboxAdmission,
    SessionActivationPolicy, SessionInboxConsumerId, SessionInboxError, SessionInboxLeaseRequest,
    SessionInboxOwnedClaim, SessionInboxPort, SessionInboxReceipt, SessionRuntimeStartup,
};
use bamboo_storage::ChildOutcomeBudget;
use std::io;

struct PendingClaim {
    inbox: Arc<dyn SessionInboxPort>,
    target: String,
    claim: Option<SessionInboxOwnedClaim>,
}

impl Drop for PendingClaim {
    fn drop(&mut self) {
        let Some(claim) = self.claim.take() else {
            return;
        };
        let inbox = self.inbox.clone();
        let target = self.target.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                // One exact release, no retry and no consumer-failure report.
                // A lost/expired owner leaves the lease for normal recovery.
                if let Err(error) = inbox.release_owned(&target, &claim).await {
                    tracing::debug!(session_id = %target, %error, "Root Inbox claim remains recoverable");
                }
            });
        }
    }
}

async fn observe_inbox_owner(
    directory: &dyn bamboo_domain::ActorDirectoryPort,
    owner: &RootActorRuntimeWrite,
) -> io::Result<ActorActivation> {
    // Preserve the directory's canonical metadata/lineage observation before
    // admission, even at an empty provider boundary. The physical Inbox
    // writer independently proves the owner before starting a claim lease.
    let entry = directory
        .inspect_actor(&owner.fence.actor_id)
        .await
        .map_err(io::Error::other)?;
    running_owner(entry, owner)
}

pub(super) fn running_owner(
    entry: bamboo_domain::ActorDirectoryEntry,
    owner: &RootActorRuntimeWrite,
) -> io::Result<ActorActivation> {
    let current = entry
        .activation
        .ok_or_else(|| io::Error::other("Root has no current activation"))?;
    if current.fence() != owner.fence || current.status != ActorActivationStatus::Running {
        return Err(io::Error::other("Root Inbox activation is lost or expired"));
    }
    Ok(current)
}

pub(super) async fn lease_request(
    directory: &dyn bamboo_domain::ActorDirectoryPort,
    owner: &RootActorRuntimeWrite,
    consumer: &SessionInboxConsumerId,
) -> io::Result<SessionInboxLeaseRequest> {
    directory
        .service_root_heartbeat(owner)
        .await
        .map_err(root_actor_binding_error)?;
    let current = observe_inbox_owner(directory, owner).await?;
    let now = chrono::Utc::now();
    if current.lease_expires_at <= now {
        return Err(io::Error::other("Root Inbox activation is lost or expired"));
    }
    Ok(SessionInboxLeaseRequest {
        consumer: consumer.clone(),
        now,
        duration: (current.lease_expires_at - now).min(chrono::Duration::seconds(5)),
    })
}

enum InputAdmission {
    /// No further input can be admitted at this boundary.
    Empty,
    Recovered,
    RecoveredExecStartup(Box<bamboo_domain::Message>),
    New(Box<bamboo_domain::Message>),
}

pub(super) enum Admission<'a> {
    Initial,
    Continuing,
    Work(&'a bamboo_domain::SessionMessageId),
}

#[derive(Clone, Copy)]
enum RootInputSelection<'a> {
    Any,
    Interjections,
    Bound(&'a RootInboxSelection),
    Work(&'a bamboo_domain::SessionMessageId),
    WorkPeer(&'a str),
    Runtime(&'a SessionInboxReceipt),
}

impl RootInputSelection<'_> {
    fn receipt(&self) -> Option<&SessionInboxReceipt> {
        match self {
            Self::Bound(selection) => Some(selection.receipt()),
            Self::Runtime(receipt) => Some(receipt),
            Self::Any | Self::Interjections | Self::Work(_) | Self::WorkPeer(_) => None,
        }
    }
}

/// Only the already-admitted, running Work owner may consume peer notes.
/// ManagedWorkRun installs the local plan after proving the dispatch ACK.
fn work_peer_binding(session: &Session, run_id: &str) -> Option<(String, usize)> {
    use crate::ticket_worker_plan::{TICKET_LOCAL_PLAN_KEY, TICKET_QUESTION_YIELD_KEY};
    let dispatch = crate::ticket_runtime::read_dispatch(session).ok()??;
    if session.agent_runtime_state.as_ref()?.run_id != run_id
        || session.metadata.get(TICKET_LOCAL_PLAN_KEY)? != &dispatch.assignment_id
        || session.session_inbox_admission().is_none()
        || session.has_runtime_wait()
        || session.metadata.contains_key(TICKET_QUESTION_YIELD_KEY)
        || session
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
    {
        return None;
    }
    let fact = session
        .runtime_metadata
        .as_ref()?
        .supervised_root_outcomes
        .as_ref()?
        .facts
        .last()?;
    if fact.run_id != run_id
        || fact.result.is_some()
        || !fact
            .inputs
            .iter()
            .any(|input| input.supervisor_origin.is_some())
    {
        return None;
    }
    let remaining = bamboo_domain::session::MAX_SUPERVISED_ROOT_OUTCOME_INPUTS
        .saturating_sub(fact.inputs.len());
    let binding = session
        .metadata
        .get(crate::ticket_runtime::TICKET_DISPATCH_KEY)?;
    (remaining > 0).then(|| (binding.clone(), remaining))
}

impl SessionRepository {
    pub(crate) const ROOT_INBOX_BATCH: usize = 128;

    pub(super) async fn admit_owned_root_inbox(
        &self,
        session: &mut Session,
        inbox: Arc<dyn SessionInboxPort>,
        active_run_id: Option<&str>,
        boundary: Admission<'_>,
    ) -> io::Result<Option<RootInboxAdmission>> {
        let peer_binding = if !matches!(boundary, Admission::Work(_))
            && crate::ticket_runtime::is_managed_work_root(session)
        {
            let Some(binding) = active_run_id
                .filter(|_| {
                    matches!(boundary, Admission::Continuing)
                        && self.root_actor_owner.is_some()
                        && self.root_inbox_receipt.is_none()
                })
                .and_then(|run| work_peer_binding(session, run))
            else {
                return Ok(Some(RootInboxAdmission::default()));
            };
            Some(binding)
        } else {
            None
        };
        let Some((_, owner)) = &self.root_actor_owner else {
            return Ok(None);
        };
        let expected_work_input = match boundary {
            Admission::Work(id) => Some(id),
            _ => None,
        };
        if session.id != owner.fence.actor_id
            || active_run_id.is_some_and(|id| id != owner.fence.run_id)
            || expected_work_input.is_some() && active_run_id != Some(owner.fence.run_id.as_str())
            || expected_work_input
                .zip(self.root_inbox_receipt.as_ref())
                .is_some_and(|(expected, selection)| expected != &selection.receipt().id)
        {
            return Err(io::Error::other("Root Inbox execution target mismatch"));
        }
        // Probe/bind before claim changes this queue's durable protocol version.
        let inbox = self.storage.bind_root_actor_inbox(owner, inbox)?;
        let consumer = SessionInboxConsumerId::new();
        let mut admission = RootInboxAdmission::default();
        let selection = match (self.root_inbox_receipt.as_ref(), expected_work_input) {
            // The startup receipt still scopes tool authority. Only the
            // Inbox read changes once this exact iteration has started.
            (Some(RootInboxSelection::PacedLoop(receipt)), None)
                if matches!(boundary, Admission::Continuing)
                    && active_run_id == Some(owner.fence.run_id.as_str())
                    && crate::runtime::paced_loop_wakeup::admitted_paced_loop(
                        session,
                        receipt,
                        &owner.fence.run_id,
                    ) =>
            {
                RootInputSelection::Interjections
            }
            (Some(selection), _) => RootInputSelection::Bound(selection),
            (None, Some(id)) => RootInputSelection::Work(id),
            (None, None) => peer_binding
                .as_ref()
                .map_or(RootInputSelection::Any, |(binding, _)| {
                    RootInputSelection::WorkPeer(binding)
                }),
        };
        let admits_batch = matches!(
            selection,
            RootInputSelection::Any
                | RootInputSelection::Interjections
                | RootInputSelection::WorkPeer(_)
        );
        let mut outcome_budget =
            admits_batch.then(|| ChildOutcomeBudget::from_inbox(inbox.as_ref()));
        let mut confirmed_input = false;
        let limit = if let Some((_, remaining)) = &peer_binding {
            Self::ROOT_INBOX_BATCH.min(*remaining)
        } else if admits_batch {
            Self::ROOT_INBOX_BATCH
        } else {
            1
        };
        for _ in 0..limit {
            match self
                .admit_one_root_input(
                    session,
                    inbox.clone(),
                    &consumer,
                    selection,
                    outcome_budget.as_mut(),
                )
                .await
            {
                Ok(InputAdmission::Empty) => break,
                Ok(InputAdmission::Recovered | InputAdmission::RecoveredExecStartup(_)) => {
                    confirmed_input = true;
                }
                Ok(InputAdmission::New(message)) => {
                    admission.merged += 1;
                    admission.committed_messages.push(*message);
                    confirmed_input = true;
                }
                Err(error) => {
                    if let Some(rejected) = SessionInboxError::rejected_root_chat_input(&error) {
                        tracing::debug!(session_id = %session.id, message_id = %rejected.id,
                            generation = rejected.generation, "Retired stale Root chat input");
                        admission.rejected_root_chat_input.get_or_insert(rejected);
                        continue;
                    }
                    admission.admission_error = Some(error.to_string());
                    break;
                }
            }
        }
        // A retired sibling cannot revoke a durable, acknowledged input.
        if confirmed_input || admission.admission_error.is_some() {
            admission.rejected_root_chat_input = None;
        }
        Ok(Some(admission))
    }
    pub(super) async fn admit_owned_root_runtime_startup(
        &self,
        session: &mut Session,
        inbox: Arc<dyn SessionInboxPort>,
        startup: &SessionRuntimeStartup,
        run_id: &str,
    ) -> io::Result<bamboo_domain::Message> {
        let (_, owner) = self
            .root_actor_owner
            .as_ref()
            .ok_or_else(|| io::Error::other("Runtime Inbox startup requires an owned Root"))?;
        if self.root_inbox_receipt.is_some()
            || owner.fence.run_id != run_id
            || owner.fence.actor_id != session.id
            || startup.target_created_at != owner.created_at
            || session.created_at != owner.created_at
        {
            return Err(io::Error::other("Runtime Inbox startup target changed"));
        }
        let latest = self
            .storage
            .load_session(&session.id)
            .await?
            .ok_or_else(|| io::Error::other("Runtime Inbox startup target disappeared"))?;
        if latest.created_at != owner.created_at
            || crate::ticket_runtime::is_managed_work_root(&latest)
            || session.check_conversation_generation(&latest).is_err()
            || latest.has_pending_question()
            || latest
                .metadata
                .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
            || latest.has_runtime_wait()
        {
            return Err(io::Error::other(
                "Runtime Inbox startup target has a conflicting gate",
            ));
        }
        let inbox = self.storage.bind_root_actor_inbox(owner, inbox)?;
        let mut selected = latest;
        match self
            .admit_one_root_input(
                &mut selected,
                inbox,
                &SessionInboxConsumerId::new(),
                RootInputSelection::Runtime(&startup.receipt),
                None,
            )
            .await?
        {
            InputAdmission::New(message) | InputAdmission::RecoveredExecStartup(message) => {
                *session = selected;
                Ok(*message)
            }
            InputAdmission::Empty | InputAdmission::Recovered => Err(io::Error::other(
                "selected Runtime Inbox startup receipt is no longer pending",
            )),
        }
    }

    async fn admit_one_root_input(
        &self,
        session: &mut Session,
        inbox: Arc<dyn SessionInboxPort>,
        consumer: &SessionInboxConsumerId,
        selection: RootInputSelection<'_>,
        outcome_budget: Option<&mut ChildOutcomeBudget>,
    ) -> io::Result<InputAdmission> {
        let (directory, owner) = self
            .root_actor_owner
            .as_ref()
            .ok_or_else(|| io::Error::other("Inbox admission requires an owned Root"))?;
        directory
            .service_root_heartbeat(owner)
            .await
            .map_err(root_actor_binding_error)?;
        if matches!(selection, RootInputSelection::Any) {
            let (entry, empty) = directory
                .inspect_root_input(owner, inbox.as_ref())
                .await
                .map_err(io::Error::other)?;
            running_owner(entry, owner)?;
            if empty {
                return Ok(InputAdmission::Empty);
            }
        } else {
            observe_inbox_owner(directory.as_ref(), owner).await?;
        }
        let run_id = &owner.fence.run_id;
        let receipt = selection.receipt();
        let mut claim = match selection {
            RootInputSelection::Work(id) => {
                inbox
                    .claim_work_root_input(
                        &session.id,
                        run_id,
                        WorkRootInput::Dispatch(id),
                        consumer,
                    )
                    .await
            }
            RootInputSelection::WorkPeer(binding) => {
                inbox
                    .claim_work_root_input(
                        &session.id,
                        run_id,
                        WorkRootInput::Peer { binding },
                        consumer,
                    )
                    .await
            }
            RootInputSelection::Interjections => {
                inbox
                    .claim_root_interjection(&session.id, run_id, consumer)
                    .await
            }
            _ => {
                inbox
                    .claim_root_input(&session.id, run_id, receipt, consumer)
                    .await
            }
        };
        // Even when the claim expired after a transport write, replaying the
        // selected receipt cannot accidentally admit a neighboring input.
        if receipt.is_some() && matches!(claim, Err(SessionInboxError::OwnedLeaseExpired)) {
            claim = inbox
                .claim_root_input(&session.id, run_id, receipt, consumer)
                .await;
        }
        let claim = claim.map_err(io::Error::other)?;
        let Some(claim) = claim else {
            return Ok(InputAdmission::Empty);
        };
        let mut pending = PendingClaim {
            inbox: inbox.clone(),
            target: session.id.clone(),
            claim: Some(claim.clone()),
        };
        let envelope = &claim.claim.envelope;
        match selection {
            RootInputSelection::Interjections if !envelope.is_round_guidance() => {
                return Err(io::Error::other(
                    "Expected an after-round user interjection",
                ));
            }
            RootInputSelection::WorkPeer(_)
                if envelope.kind != bamboo_domain::SessionMessageKind::PeerMessage
                    || envelope.thread_id.is_none()
                    || claim.claim.activation_policy
                        != SessionActivationPolicy::RespectSpecificWait =>
            {
                return Err(io::Error::other("Expected a queued Work peer message"));
            }
            RootInputSelection::Work(expected) if &envelope.id != expected => {
                return Err(io::Error::other(
                    "Root input differs from the reserved Work dispatch",
                ));
            }
            RootInputSelection::Bound(RootInboxSelection::Human(_))
                if envelope.source != bamboo_domain::SessionMessageSource::User
                    || envelope.kind != bamboo_domain::SessionMessageKind::UserInput =>
            {
                return Err(io::Error::other(
                    "Selected Root receipt is not an ordinary User input",
                ));
            }
            RootInputSelection::Bound(RootInboxSelection::PacedLoop(_))
                if envelope.paced_loop_run_id() != Some(owner.fence.run_id.as_str()) =>
            {
                return Err(io::Error::other(
                    "Selected paced Loop receipt does not belong to this Root turn",
                ));
            }
            RootInputSelection::Runtime(_)
                if !envelope.is_exact_runtime_startup()
                    || claim.claim.activation_policy
                        != SessionActivationPolicy::RespectSpecificWait =>
            {
                return Err(io::Error::other(
                    "selected Runtime Inbox receipt is ineligible for startup",
                ));
            }
            _ => {}
        }
        let matching = session
            .messages
            .iter()
            .any(|message| bamboo_domain::is_matching_session_message(message, envelope));
        if session
            .messages
            .iter()
            .any(|message| message.id == envelope.id.as_str())
            && !matching
        {
            return Err(io::Error::other(
                "Root Inbox stable id conflicts with typed transcript",
            ));
        }
        if session
            .session_inbox_admission()
            .is_some_and(|cursor| cursor.contains(&envelope.id))
            && !matching
        {
            return Err(io::Error::other(
                "Root Inbox cursor has no matching typed transcript",
            ));
        }
        let outcome_bytes = match outcome_budget.as_ref() {
            Some(budget) => budget.admission_bytes(envelope, matching)?,
            None => Some(0),
        };
        let Some(outcome_bytes) = outcome_bytes else {
            inbox
                .release_owned(&session.id, &claim)
                .await
                .map_err(io::Error::other)?;
            pending.claim = None;
            return Ok(InputAdmission::Empty);
        };
        let before = session.clone();
        if !matching {
            let message = envelope.to_provider_message().map_err(io::Error::other)?;
            session.add_message(message);
        }
        crate::runtime::runner::state_bridge::stage_inbox_admission(
            session,
            envelope,
            claim.claim.generation,
            matching,
        );
        let mut checkpoint = self
            .persistence
            .checkpoint_root_input(session, inbox.clone(), &claim)
            .await;
        if checkpoint
            .as_ref()
            .err()
            .is_some_and(SessionInboxError::is_owned_lease_expired)
        {
            let receipt = SessionInboxReceipt {
                id: envelope.id.clone(),
                generation: claim.claim.generation,
            };
            match inbox
                .claim_root_input(&session.id, run_id, Some(&receipt), consumer)
                .await
            {
                Ok(Some(reclaimed)) => {
                    // The full writer merges by typed message identity. If
                    // Main already committed before ACK expired, the retry
                    // confirms that same message and does not append it again.
                    pending.claim = Some(reclaimed.clone());
                    checkpoint = self
                        .persistence
                        .checkpoint_root_input(session, inbox.clone(), &reclaimed)
                        .await;
                }
                Ok(None) => {}
                Err(error) => checkpoint = Err(io::Error::other(error)),
            }
        }
        if let Err(error) = checkpoint {
            *session = before;
            if let Some(rejected) = SessionInboxError::rejected_root_chat_input(&error) {
                pending.claim = None; // The exact input has been retired.
                session.retire_queued_chat_projection(&rejected.id);
            }
            return Err(error);
        }
        pending.claim = None; // Main and exact ACK both confirmed.
        if let Some(budget) = outcome_budget {
            budget.record_committed(outcome_bytes);
        }
        // A recovered background startup was checkpointed before ACK but
        // has not reached the provider. Storage proved its exact current
        // checkpoint when claiming it, so continue with the existing input.
        let recovered_exec_startup = matching
            && matches!(selection, RootInputSelection::Runtime(_))
            && envelope.background_exec_completion_handle().is_some();
        if matching && !recovered_exec_startup {
            return Ok(InputAdmission::Recovered);
        }
        let message = session
            .messages
            .iter()
            .find(|message| bamboo_domain::is_matching_session_message(message, envelope))
            .ok_or_else(|| io::Error::other("Root checkpoint lost its typed input"))?;
        let message = Box::new(message.clone());
        Ok(if recovered_exec_startup {
            InputAdmission::RecoveredExecStartup(message)
        } else {
            InputAdmission::New(message)
        })
    }
}
