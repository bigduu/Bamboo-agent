//! Ordinary Root input uses the existing full writer and owned Maildir lease.
use super::root_actor_runtime::{conflict, RootActorWriteProof};
use super::*;
use crate::session_inbox::{FileSessionInbox, InboxAuthority, OwnedFilesystem};
use bamboo_domain::{
    RootActorRuntimePublisher, RootActorRuntimeWrite, RootChatModePin, SessionActivationPolicy,
    SessionInboxActivationIntent, SessionInboxError, SessionInboxOwnedClaim, SessionInboxPort,
    SessionMessageEnvelope,
};

/// A detached physical job can outlive the async waiter. Dropping the waiter
/// cancels the same gate that the final synchronous effect must commit.
struct CancelPendingOnDrop {
    gate: bamboo_domain::AdmissionGate,
    armed: bool,
}

impl CancelPendingOnDrop {
    fn new(gate: bamboo_domain::AdmissionGate) -> Self {
        Self { gate, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelPendingOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.gate.cancel_if_pending();
        }
    }
}

/// Nonserializable, process-local observation. It is not provider authority.
struct LiveBootstrapCapture {
    owner: RootActorRuntimeWrite,
    committed: serde_json::Value,
    inbox_directory: PathBuf,
    inbox_generation: u64,
    consumed: AtomicBool,
}

impl LiveBootstrapCapture {
    fn matches_owner(&self, owner: &RootActorRuntimeWrite) -> bool {
        self.owner.fence == owner.fence
            && self.owner.created_at == owner.created_at
            && self.owner.conversation_generation == owner.conversation_generation
    }
}

fn ensure_live_bootstrap_canonical_file_sizes(directory: &Path) -> io::Result<()> {
    for name in [
        "session.json",
        RUNTIME_SIDECAR_FILE,
        "actor-authority.json",
        "actor-authority.initialized.json",
    ] {
        let meta = std::fs::symlink_metadata(directory.join(name))?;
        if !meta.file_type().is_file()
            || meta.len() > crate::session_merge::LIVE_BOOTSTRAP_SESSION_JSON_LIMIT as u64
        {
            return Err(crate::invalid_data(
                "live bootstrap canonical file exceeds limit or is invalid",
            ));
        }
        if name == "session.json" {
            crate::v2::cold_main::read_blocking(
                &directory.join(name),
                crate::session_merge::LIVE_BOOTSTRAP_SESSION_JSON_LIMIT,
            )?;
        }
    }
    Ok(())
}

fn input_claim_error(error: SessionInboxError) -> io::Error {
    match error {
        SessionInboxError::OwnedLeaseExpired => io::Error::new(io::ErrorKind::WouldBlock, error),
        _ => conflict(error),
    }
}

/// Preserve only Workspace proofs tied to retained canonical Run facts.
pub(super) fn retain_managed_workspace_bindings(
    candidate: &mut Session,
    durable: Option<&Session>,
) {
    use bamboo_domain::session::{managed_workspace_binding_key, MANAGED_WORKSPACE_BINDING_PREFIX};

    if candidate.kind != SessionKind::Root {
        return;
    }
    candidate
        .metadata
        .retain(|key, _| !key.starts_with(MANAGED_WORKSPACE_BINDING_PREFIX));
    let Some(durable) = durable else { return };
    let Some(outcomes) = durable
        .runtime_metadata
        .as_ref()
        .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
    else {
        return;
    };
    for fact in &outcomes.facts {
        if let Some(digest) = fact.assigned_workspace_digest(durable) {
            candidate.metadata.insert(
                managed_workspace_binding_key(&fact.run_id),
                digest.to_owned(),
            );
        }
    }
}

#[derive(Clone)]
pub(super) struct RootActorInputProof {
    inbox: FileSessionInbox,
    directory: PathBuf,
    claim: SessionInboxOwnedClaim,
    intent: Option<Box<SessionInboxActivationIntent>>,
    message_policy: Option<SessionActivationPolicy>,
    work_peer_binding: Option<String>,
    chat_mode_pin: Option<Box<RootChatModePin>>,
}

pub(super) async fn root_chat_mode_acks_complete(
    cursor: &bamboo_domain::SessionInboxAdmissionState,
    pin: &RootChatModePin,
    directory: &Path,
) -> bool {
    if !FileSessionInbox::has_owned_admitted_receipt(directory, &pin.message_id, pin.generation)
        .await
    {
        return false;
    }
    for entry in cursor.admissions_since(&pin.message_id) {
        if entry.id != pin.message_id
            && !FileSessionInbox::has_owned_admitted_receipt(directory, &entry.id, entry.sequence)
                .await
        {
            return false;
        }
    }
    true
}

pub(super) async fn retain_root_chat_mode_pin(
    candidate: &mut Session,
    durable: Option<&Session>,
    input: Option<&RootActorInputProof>,
    finalized: bool,
    directory: &Path,
) -> io::Result<()> {
    let cursor = durable.and_then(Session::session_inbox_admission);
    let prior = cursor.and_then(|state| state.root_chat_mode_pin.as_ref());
    let claim = input.map(|input| &input.claim.claim);
    let new_input = claim.is_some_and(|claim| {
        cursor
            .and_then(|cursor| cursor.receipt_for(claim.envelope.id.as_str()))
            .is_none_or(|receipt| receipt.generation != claim.generation)
    });
    let prior_settled = match (prior.filter(|pin| pin.terminal_checkpointed), cursor) {
        (Some(pin), Some(cursor)) => root_chat_mode_acks_complete(cursor, pin, directory).await,
        _ => false,
    };
    let proposed = input
        .filter(|_| new_input || !prior_settled)
        .and_then(|input| input.chat_mode_pin.as_ref());
    let pin = prior.filter(|_| !prior_settled).or(proposed);

    let keep = if let Some(pin) = pin {
        if !pin.expected.matches_tool_mode(candidate) {
            return Err(conflict(
                "the unfinished chat turn owns the effective Root mode",
            ));
        }
        let status = candidate.last_run_status();
        let terminal = finalized
            && matches!(status.as_deref(), Some("completed" | "cancelled" | "error"))
            && !candidate.has_runtime_wait()
            && cursor.is_some_and(|durable| {
                candidate.session_inbox_admission().is_some_and(|proposed| {
                    proposed.last_admitted_sequence >= durable.last_admitted_sequence
                })
            });
        let released = match cursor.filter(|_| terminal) {
            Some(cursor) => root_chat_mode_acks_complete(cursor, pin, directory).await,
            None => false,
        };
        (!released).then(|| {
            let mut pin = pin.clone();
            // A selected newer input can complete before an earlier ACK.
            // Preserve the actual completed outcome for a later mode CAS.
            pin.terminal_checkpointed = !new_input && pin.terminal_checkpointed
                || terminal && matches!(status.as_deref(), Some("completed" | "cancelled"));
            pin
        })
    } else {
        None
    };
    if candidate
        .session_inbox_admission()
        .and_then(|state| state.root_chat_mode_pin.as_ref())
        != keep.as_ref()
    {
        candidate.session_inbox_admission_mut().root_chat_mode_pin = keep;
    }
    Ok(())
}

impl RootActorInputProof {
    fn capture(
        inbox: FileSessionInbox,
        directory: PathBuf,
        claim: SessionInboxOwnedClaim,
        root: &RootActorWriteProof,
    ) -> io::Result<Self> {
        let input = inbox
            .locked_owned_claim_with_message_policy(
                &directory,
                &claim.claim.envelope.target_session_id,
                &claim,
                Utc::now(),
                false,
            )
            .map_err(input_claim_error)?;
        let envelope = input.envelope;
        let intent = input.intent;
        let chat_mode_pin = if let Some(expected) = intent
            .as_ref()
            .and_then(SessionInboxActivationIntent::root_chat_mode)
        {
            let (durable, expiry) = root.validate_with_lease_expiry()?;
            SessionStoreV2::validate_root_inbox_deadline(expiry, claim.lease.expires_at)?;
            let pin = durable
                .session_inbox_admission()
                .and_then(|state| state.root_chat_mode_pin.as_ref());
            let already_checkpointed = durable
                .messages
                .iter()
                .any(|message| bamboo_domain::is_matching_session_message(message, &envelope));
            if !envelope.is_human_interactive_input() {
                return Err(conflict("mode-bound Root input is not interactive chat"));
            }
            if !already_checkpointed && !expected.matches_session(&durable) {
                return Err(io::Error::other(
                    SessionInboxError::RootChatModeExecutionConflict {
                        message_id: envelope.id,
                        generation: claim.claim.generation,
                    },
                ));
            }
            // Hosts from the publication-only contract could checkpoint this
            // input before a later mode change. Finish its exact ACK against
            // the existing typed transcript and cursor without granting a new
            // admission or changing the mode of a later turn.
            if already_checkpointed && !expected.matches_tool_mode(&durable) {
                if pin.is_some_and(|pin| pin.message_id == envelope.id) {
                    return Err(conflict(
                        "checkpointed chat pin differs from its effective Root mode",
                    ));
                }
                let receipt = durable
                    .session_inbox_admission()
                    .and_then(|cursor| cursor.receipt_for(envelope.id.as_str()));
                if receipt.is_none_or(|receipt| receipt.generation != claim.claim.generation) {
                    return Err(conflict(
                        "historical chat checkpoint lacks its exact admission cursor",
                    ));
                }
                pin.cloned()
            } else if already_checkpointed && pin.is_some() {
                pin.cloned()
            } else {
                Some(Box::new(RootChatModePin {
                    message_id: envelope.id,
                    generation: claim.claim.generation,
                    expected: expected.clone(),
                    terminal_checkpointed: false,
                }))
            }
        } else {
            None
        };
        Ok(Self {
            inbox,
            directory,
            claim,
            intent: intent.map(Box::new),
            message_policy: input.message_policy,
            work_peer_binding: input.work_peer_binding,
            chat_mode_pin,
        })
    }

    pub(super) fn validate_locked_claim(
        &self,
        root_lease_expires_at: DateTime<Utc>,
        allow_terminal: bool,
    ) -> io::Result<()> {
        SessionStoreV2::validate_root_inbox_deadline(
            root_lease_expires_at,
            self.claim.lease.expires_at,
        )?;
        self.inbox
            .locked_owned_claim(
                &self.directory,
                &self.claim.claim.envelope.target_session_id,
                &self.claim,
                Utc::now(),
                allow_terminal,
            )
            .map(|_| ())
            .map_err(input_claim_error)
    }

    pub(super) fn validate_transcript(&self, session: &Session) -> io::Result<()> {
        if !session.messages.iter().any(|message| {
            bamboo_domain::is_matching_session_message(message, &self.claim.claim.envelope)
        }) || !session.session_inbox_admission().is_some_and(|cursor| {
            cursor.contains(&self.claim.claim.envelope.id)
                && cursor.last_admitted_sequence >= self.claim.claim.generation
        }) {
            return Err(conflict(
                "Root input checkpoint lacks typed message and admission proof",
            ));
        }
        Ok(())
    }

    /// Derive the Main-owned facts only from this live Actor and the exact
    /// retained Inbox lease. An ordinary Root message has no Child-style
    /// checkpoint marker; its original intent comes from the locked transport.
    pub(super) fn outcomes_after_input(
        &self,
        root: &RootActorWriteProof,
        durable: &Session,
        runtime: Option<&Session>,
    ) -> io::Result<(
        Option<bamboo_domain::SupervisedRootOutcomes>,
        Option<String>,
    )> {
        root.validate_deadline(self.claim.lease.expires_at)?;
        let envelope = &self.claim.claim.envelope;
        let intent = self.intent.as_deref();
        let message_policy = self.message_policy;
        let mcp_completion = envelope.mcp_task_completion();
        if mcp_completion
            .as_ref()
            .is_some_and(|completion| !completion.conversation.matches(durable))
        {
            return Err(conflict("MCP task completion target conversation changed"));
        }
        if envelope.is_child_wait_expiry_notice()
            && (intent.is_some()
                || message_policy != Some(SessionActivationPolicy::RespectSpecificWait)
                || !runtime.is_some_and(|latest| {
                    bamboo_domain::CommittedChildWaitExpiry::matches_input(
                        latest,
                        envelope,
                        self.claim.claim.generation,
                    )
                }))
        {
            return Err(conflict(
                "child wait expiry receipt lacks a current committed disposition",
            ));
        }
        let exact_startup = if mcp_completion.is_some() {
            intent.and_then(|intent| intent.delivery())
                == Some(bamboo_domain::SessionMessageDeliveryIntent::TriggerTurn)
        } else {
            intent.is_none()
                && message_policy == Some(SessionActivationPolicy::RespectSpecificWait)
                && envelope.is_exact_runtime_startup()
        };
        if exact_startup
            && std::iter::once(durable).chain(runtime).any(|source| {
                source.has_pending_question()
                    || source
                        .metadata
                        .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
            })
        {
            return Err(conflict("Runtime startup has a newer Human gate"));
        }
        let origin = intent
            .and_then(bamboo_domain::SessionInboxActivationIntent::supervised_root_origin)
            .cloned();
        if origin
            .as_ref()
            .is_some_and(|origin| !origin.matches_input_envelope(envelope))
        {
            return Err(conflict("Root input origin differs from its owned claim"));
        }
        let previous = durable
            .runtime_metadata
            .as_ref()
            .and_then(|metadata| metadata.supervised_root_outcomes.clone());
        if let Some(binding) = &self.work_peer_binding {
            // A queued note cannot create a Work run or follow a reassignment.
            // Confirm the dispatch and its first input at the durable checkpoint.
            let fence = &root.owner().fence;
            let running = previous
                .as_ref()
                .and_then(|ledger| ledger.facts.last())
                .is_some_and(|fact| {
                    fact.run_id == fence.run_id
                        && fact.activation_id == fence.activation_id
                        && fact.result.is_none()
                        && fact
                            .inputs
                            .iter()
                            .any(|input| input.supervisor_origin.is_some())
                });
            if !running
                || !intent.is_some_and(SessionInboxActivationIntent::is_queue_only)
                || std::iter::once(durable).chain(runtime).any(|session| {
                    session.has_runtime_wait()
                        || session
                            .metadata
                            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
                        || session
                            .metadata
                            .get(bamboo_domain::session::inbox::TICKET_DISPATCH_KEY)
                            .is_none_or(|current| {
                                FileSessionInbox::work_peer_binding_digest(current) != *binding
                            })
                })
            {
                return Err(conflict(
                    "Work peer no longer matches its running assignment",
                ));
            }
        }
        if previous.is_none() && origin.is_none() {
            return Ok((None, None));
        }
        let owner = root.owner();
        let mut outcomes = match previous {
            Some(outcomes) => outcomes,
            None => bamboo_domain::SupervisedRootOutcomes::new(&durable.id, durable.created_at)
                .map_err(conflict)?,
        };
        let reset = durable.conversation_reset_sha256().map_err(conflict)?;
        // Unrelated later Human/peer runs must not allocate a supervised fact.
        // Inputs admitted during an already tracked run remain associated with
        // that run, even when their own Supervisor origin is unknown.
        if origin.is_none()
            && outcomes
                .facts
                .last()
                .is_none_or(|fact| fact.run_id != owner.fence.run_id || fact.result.is_some())
        {
            // The coordinator staged this completion and opened it separately.
            // A queue prefix or an interrupt cannot prove that the old wait resumed.
            let resumed_exec = intent.is_none()
                && message_policy == Some(SessionActivationPolicy::RespectSpecificWait)
                && self.claim.claim.activation_policy
                    == SessionActivationPolicy::RespectSpecificWait
                && outcomes
                    .reserve_background_exec_resume(
                        &owner.fence,
                        durable,
                        envelope,
                        self.claim.claim.generation,
                    )
                    .map_err(conflict)?;
            // Partial results can interrupt an All wait. The final result and
            // the committed expiry use RespectSpecificWait. Both still require
            // the per-message grant and the exact suspended membership.
            let resumed_child = !resumed_exec
                && intent.is_none()
                && message_policy.is_some()
                && !std::iter::once(durable).chain(runtime).any(|s| {
                    s.has_pending_question()
                        || s.metadata
                            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
                })
                && outcomes
                    .reserve_child_wait_resume(
                        &owner.fence,
                        durable,
                        envelope,
                        self.claim.claim.generation,
                    )
                    .map_err(conflict)?;
            if !resumed_exec && !resumed_child {
                if outcomes
                    .facts
                    .last()
                    .is_some_and(|fact| fact.result.is_none() && fact.run_id != owner.fence.run_id)
                {
                    outcomes
                        .mark_predecessor_interrupted(&owner.fence, reset.as_deref())
                        .map_err(conflict)?;
                }
                return Ok((Some(outcomes), None));
            }
        }
        let first_managed_input = origin.is_some()
            && !outcomes.facts.last().is_some_and(|fact| {
                fact.run_id == owner.fence.run_id
                    && fact
                        .inputs
                        .iter()
                        .any(|input| input.supervisor_origin.is_some())
            });
        if outcomes
            .facts
            .last()
            .is_some_and(|fact| fact.result.is_none() && fact.run_id != owner.fence.run_id)
        {
            // The current Root proof establishes this newer live Actor fence;
            // unresolved predecessor evidence is marked unknown, never success.
            outcomes
                .recover_predecessor_and_reserve(&owner.fence, reset.as_deref())
                .map_err(conflict)?;
        } else {
            outcomes
                .reserve(&owner.fence, reset.as_deref())
                .map_err(conflict)?;
        }
        let recorded = outcomes
            .record_input(
                &owner.fence,
                bamboo_domain::SupervisedRootOutcomeInput {
                    receipt_id: envelope.id.clone(),
                    generation: self.claim.claim.generation,
                    supervisor_origin: origin,
                },
            )
            .map_err(conflict)?;
        let workspace_binding = if first_managed_input && recorded {
            bamboo_domain::session::managed_workspace_binding_digest(durable)
        } else {
            None
        };
        Ok((Some(outcomes), workspace_binding))
    }
}

impl SessionStoreV2 {
    pub(crate) fn root_sessions_directory(&self) -> &Path {
        &self.sessions_dir
    }

    pub(super) fn bound_root_inbox(
        &self,
        owner: &RootActorRuntimeWrite,
        inbox: &Arc<dyn SessionInboxPort>,
    ) -> io::Result<FileSessionInbox> {
        inbox
            .as_any()
            .and_then(|any| any.downcast_ref::<FileSessionInbox>())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "Root admission requires the concrete owned Inbox",
                )
            })?
            .bind_root_owner(owner, &self.sessions_dir)
    }

    async fn root_input_guards(
        &self,
        target: &str,
        owner: &RootActorRuntimeWrite,
    ) -> io::Result<Arc<DefaultWriterGuards>> {
        self.root_input_guards_inner(target, owner, false).await
    }

    async fn root_input_guards_inner(
        &self,
        target: &str,
        owner: &RootActorRuntimeWrite,
        limit_recovery_files: bool,
    ) -> io::Result<Arc<DefaultWriterGuards>> {
        if target != owner.fence.actor_id {
            return Err(conflict("Root Inbox target changed"));
        }
        validate_session_id(target)?;
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session = self
            .acquire_session_write_lock(target, SaveKind::Full)
            .await?;
        let directory = self.sessions_dir.join(target);
        let proof = RootActorWriteProof::new(directory.clone(), owner.clone());
        let guards = DefaultWriterGuards::shared_with_root_actor(
            lifecycle,
            task,
            session,
            Some(proof.clone()),
        );
        Self::default_writer_job(&guards, move || {
            if limit_recovery_files {
                ensure_live_bootstrap_canonical_file_sizes(&directory)?;
            }
            proof.validate().map(|_| ())
        })
        .await?;
        Ok(guards)
    }

    pub(crate) async fn root_owned_inbox_filesystem(
        &self,
        inbox: &FileSessionInbox,
        target: &str,
        owner: &RootActorRuntimeWrite,
    ) -> io::Result<(PathBuf, OwnedFilesystem)> {
        let guards = self.root_input_guards(target, owner).await?;
        let proof = guards.root_actor.clone().expect("bound Root proof");
        let (directory, filesystem) = inbox
            .filesystem_with_authority(
                target,
                InboxAuthority::Root {
                    _guard: guards.physical.clone(),
                },
            )
            .await
            .map_err(conflict)?;
        Ok((
            directory,
            filesystem.with_actor_lease_proof(move || {
                proof.validate_with_lease_expiry().map(|(_, expiry)| expiry)
            }),
        ))
    }

    pub(crate) fn root_inbox_terminal_check(
        &self,
        owner: &RootActorRuntimeWrite,
        envelope: &SessionMessageEnvelope,
    ) -> Arc<dyn Fn() -> io::Result<()> + Send + Sync> {
        let proof =
            RootActorWriteProof::new(self.sessions_dir.join(&owner.fence.actor_id), owner.clone());
        let envelope = envelope.clone();
        Arc::new(move || {
            let durable = proof.validate()?;
            if (bamboo_domain::is_scoped_loop_control(&envelope)
                && bamboo_domain::has_scoped_loop_consumption(&durable, &envelope)
                && durable
                    .session_inbox_admission()
                    .is_some_and(|cursor| cursor.contains(&envelope.id)))
                || (!bamboo_domain::is_scoped_loop_control(&envelope)
                    && durable.messages.iter().any(|message| {
                        bamboo_domain::is_matching_session_message(message, &envelope)
                    }))
            {
                Ok(())
            } else {
                Err(conflict(
                    "terminal Inbox receipt lacks typed canonical proof",
                ))
            }
        })
    }

    pub(super) async fn checkpoint_root_live_bootstrap_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &Session,
        inbox: Arc<dyn SessionInboxPort>,
        gate: bamboo_domain::AdmissionGate,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<bamboo_domain::LiveBootstrapProof> {
        let mut cancel_on_drop = CancelPendingOnDrop::new(gate.clone());
        if gate.is_cancelled() || gate.is_committed() {
            return Err(conflict("live bootstrap gate unavailable"));
        }
        let started = Instant::now();
        let inbox = self.bound_root_inbox(owner, &inbox)?;
        let mut guards = self
            .root_input_guards_inner(&session.id, owner, true)
            .await?;
        let root = guards.root_actor.clone().expect("bound Root proof");
        let (directory, filesystem) = inbox
            .filesystem_with_authority(
                &session.id,
                InboxAuthority::Root {
                    _guard: guards.physical.clone(),
                },
            )
            .await
            .map_err(conflict)?;
        if directory != self.sessions_dir.join(&session.id).join("inbox") {
            return Err(conflict("Root Inbox directory changed"));
        }
        // The started physical writer retains Inbox as well as Session/Actor
        // even if its awaiting task is cancelled during a blocking write.
        Arc::get_mut(&mut guards)
            .expect("new Root guards are private")
            ._input_filesystem = Some(filesystem.clone());
        let candidate = session.clone();
        let check_root = root.clone();
        let check_session_directory = self.sessions_dir.join(&session.id);
        let check_dir = directory.clone();
        let check_filesystem = filesystem.clone();
        let check_gate = gate.clone();
        let before = Self::default_writer_job(&guards, move || {
            if check_gate.is_cancelled() || check_gate.is_committed() {
                return Err(conflict("live bootstrap gate unavailable"));
            }
            ensure_live_bootstrap_canonical_file_sizes(&check_session_directory)?;
            check_root.validate_candidate(&candidate)?;
            let current = check_root.validate()?;
            crate::session_merge::validate_live_bootstrap_candidate(&candidate, &current)?;
            crate::session_inbox::empty_live_bootstrap_generation_locked(
                &check_dir,
                &check_filesystem,
            )
            .map_err(conflict)
        })
        .await?;
        // Keep the original complete precheck, then bind the exact normalized
        // checkpoint which the owned writer will actually persist.
        let (checkpoint, _) = self
            .normalize_terminal_runtime_write(session, &Self::root_rel_path(&session.id), &guards)
            .await?;
        let expected = crate::session_merge::bounded_live_bootstrap_value(&checkpoint)?;
        self.save_session_after_lock(&checkpoint, started, &guards, None)
            .await?;
        let check_root = root.clone();
        let check_session_directory = self.sessions_dir.join(&session.id);
        let check_dir = directory.clone();
        let check_filesystem = filesystem.clone();
        let check_expected = expected.clone();
        let check_gate = gate.clone();
        Self::default_writer_job(&guards, move || {
            if check_gate.is_cancelled() || check_gate.is_committed() {
                return Err(conflict("live bootstrap gate unavailable"));
            }
            ensure_live_bootstrap_canonical_file_sizes(&check_session_directory)?;
            let saved = check_root.validate()?;
            if crate::session_merge::bounded_live_bootstrap_value(&saved)? != check_expected {
                return Err(conflict("live bootstrap Session readback changed"));
            }
            let after = crate::session_inbox::empty_live_bootstrap_generation_locked(
                &check_dir,
                &check_filesystem,
            )
            .map_err(conflict)?;
            if after != before {
                return Err(conflict("live bootstrap Inbox changed"));
            }
            Ok(())
        })
        .await?;
        // Reuse the existing guarded cache publication, not an event or grant.
        self.publish_root_actor_runtime(&guards, publish).await?;
        if gate.is_cancelled() || gate.is_committed() {
            return Err(conflict("live bootstrap gate unavailable"));
        }
        let proof = bamboo_domain::LiveBootstrapProof::from_storage(
            LiveBootstrapCapture {
                owner: owner.clone(),
                committed: expected,
                inbox_directory: directory,
                inbox_generation: before,
                consumed: AtomicBool::new(false),
            },
            gate,
        );
        cancel_on_drop.disarm();
        Ok(proof)
    }

    pub(super) async fn confirm_root_live_bootstrap_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        proof: &bamboo_domain::LiveBootstrapProof,
        inbox: Arc<dyn SessionInboxPort>,
        publish: bamboo_domain::RootActorRuntimeEventPublisher,
    ) -> io::Result<()> {
        let captured = proof
            .storage_ref::<LiveBootstrapCapture>()
            .ok_or_else(|| conflict("wrong live bootstrap proof"))?;
        let mut cancel_on_drop = CancelPendingOnDrop::new(proof.storage_gate());
        // Storage validates the actor and commits a supplied synchronous
        // effect once; it cannot create a provider continuation. The private
        // Host must supply that effect only for a live provider-created offer
        // whose gate matches this proof.
        if !captured.matches_owner(owner) {
            return Err(conflict("live bootstrap owner unavailable"));
        }
        let inbox = self.bound_root_inbox(owner, &inbox)?;
        let mut guards = self
            .root_input_guards_inner(&owner.fence.actor_id, owner, true)
            .await?;
        let root = guards.root_actor.clone().expect("bound Root proof");
        let (directory, filesystem) = inbox
            .filesystem_with_authority(
                &owner.fence.actor_id,
                InboxAuthority::Root {
                    _guard: guards.physical.clone(),
                },
            )
            .await
            .map_err(conflict)?;
        if directory != self.sessions_dir.join(&owner.fence.actor_id).join("inbox")
            || directory != captured.inbox_directory
        {
            return Err(conflict("Root Inbox directory changed"));
        }
        Arc::get_mut(&mut guards)
            .expect("new Root guards are private")
            ._input_filesystem = Some(filesystem.clone());
        let held = proof.clone();
        let session_directory = self.sessions_dir.join(&owner.fence.actor_id);
        let result = Self::default_writer_job(&guards, move || {
            let captured = held
                .storage_ref::<LiveBootstrapCapture>()
                .ok_or_else(|| conflict("wrong live bootstrap proof"))?;
            let check = || -> io::Result<()> {
                ensure_live_bootstrap_canonical_file_sizes(&session_directory)?;
                let current = root.validate()?;
                if crate::session_merge::bounded_live_bootstrap_value(&current)?
                    != captured.committed
                {
                    return Err(conflict("live bootstrap Session changed"));
                }
                let generation = crate::session_inbox::empty_live_bootstrap_generation_locked(
                    &directory,
                    &filesystem,
                )
                .map_err(conflict)?;
                if generation != captured.inbox_generation {
                    return Err(conflict("live bootstrap Inbox changed"));
                }
                Ok(())
            };
            check()?;
            match held.storage_gate().commit(|| {
                check()?;
                // Burn before invoking the callback: even a lost ACK after an
                // effect must not let a retry invoke the decision twice.
                if captured.consumed.swap(true, Ordering::AcqRel) {
                    return Err(conflict("live bootstrap proof already consumed"));
                }
                publish(&check)
            })? {
                bamboo_domain::AdmissionCommit::Committed(()) => Ok(()),
                bamboo_domain::AdmissionCommit::Cancelled => {
                    Err(conflict("live bootstrap cancelled"))
                }
                bamboo_domain::AdmissionCommit::AlreadyCommitted => {
                    Err(conflict("live bootstrap already committed"))
                }
            }
        })
        .await;
        if result.is_ok() {
            cancel_on_drop.disarm();
        }
        result
    }

    pub(super) async fn save_root_actor_input_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        inbox: Arc<dyn SessionInboxPort>,
        claim: &SessionInboxOwnedClaim,
        publish: RootActorRuntimePublisher,
        inherited: Option<&bamboo_domain::InheritedChildWait>,
    ) -> io::Result<()> {
        let total_started = Instant::now();
        let inbox = self.bound_root_inbox(owner, &inbox)?;
        let mut guards = self.root_input_guards(&session.id, owner).await?;
        let root_proof = guards.root_actor.clone().expect("bound Root proof");
        let (directory, filesystem) = inbox
            .filesystem_with_authority(
                &session.id,
                InboxAuthority::Root {
                    _guard: guards.physical.clone(),
                },
            )
            .await
            .map_err(conflict)?;
        let input = {
            let inbox = inbox.clone();
            let directory = directory.clone();
            let claim = claim.clone();
            let root = root_proof.clone();
            Self::default_writer_job(&guards, move || {
                RootActorInputProof::capture(inbox, directory, claim, &root)
            })
            .await
        };
        let input = match input {
            Ok(input) => input,
            Err(error) if SessionInboxError::rejected_root_chat_input(&error).is_some() => {
                // Earlier Hosts projected referenced chat as pending at
                // publication. Remove that exact unlaunched work marker before
                // retiring its transport so a crash cannot leave a dangling ID.
                let mut current = bamboo_domain::future::boxed_for_debug(|| {
                    self.load_session_unlocked(&session.id)
                })
                .await?
                .ok_or_else(|| conflict("Root disappeared before retiring chat input"))?;
                if current.retire_queued_chat_projection(&claim.claim.envelope.id) {
                    Arc::get_mut(&mut guards)
                        .expect("Root retirement writer")
                        ._input_filesystem = Some(filesystem.clone());
                    Box::pin(self.save_runtime_state_after_lock(
                        &current,
                        &Self::root_rel_path(&session.id),
                        total_started,
                        &guards,
                        Some(publish.clone()),
                        None,
                    ))
                    .await?;
                }
                // Move exactly the verified, not-yet-committed lease to the
                // existing terminal tombstones. No adjacent input is touched.
                let verified = {
                    let inbox = inbox.clone();
                    let directory = directory.clone();
                    let claim = claim.clone();
                    filesystem
                        .with_actor_lease_proof(move || {
                            root_proof
                                .validate_with_lease_expiry()
                                .map(|(_, expiry)| expiry)
                        })
                        .with_verified_actor_lease(move |expiry| {
                            Self::validate_root_inbox_deadline(expiry, claim.lease.expires_at)?;
                            inbox
                                .locked_owned_claim(
                                    &directory,
                                    &claim.claim.envelope.target_session_id,
                                    &claim,
                                    Utc::now(),
                                    false,
                                )
                                .map(|_| ())
                                .map_err(input_claim_error)
                        })
                };
                let name = &claim.claim.claim_id;
                verified
                    .cancel_if_absent(&directory, &directory.join("cur").join(name), name)
                    .await?;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let ack_input = Arc::new(input.clone());
        let cleanup_input = ack_input.clone();
        // The committed receipt fixes the exact claim under these same guards.
        // Its cleanup still requires the live Root and the canonical checkpoint.
        let cleanup = filesystem.with_actor_lease_proof(move || {
            root_proof.validate_inbox_cleanup(|durable| cleanup_input.validate_transcript(durable))
        });
        let filesystem = cleanup.clone().with_verified_actor_lease(move |deadline| {
            ack_input.validate_locked_claim(deadline, true)
        });
        let mutable = Arc::get_mut(&mut guards).expect("new Root writer has no borrowers");
        mutable.input = Some(input);
        mutable._input_filesystem = Some(filesystem.clone());
        let reconciled = match inherited {
            Some(inherited) => Some(
                bamboo_domain::future::boxed_for_debug(|| {
                    self.reconcile_inherited_runtime_snapshot(session, inherited, false)
                })
                .await?,
            ),
            None => None,
        };
        self.save_session_after_lock(
            reconciled.as_ref().unwrap_or(session),
            total_started,
            &guards,
            None,
        )
        .await?;
        self.publish_root_actor_runtime(&guards, publish).await?;
        if let Some(reconciled) = reconciled {
            *session = reconciled;
        }
        // No provider boundary or new lease driver between Main and ACK.
        inbox
            .ack_owned_with_filesystem(
                &directory,
                &session.id,
                claim,
                Utc::now(),
                filesystem,
                Some(&cleanup),
            )
            .await
            .map_err(input_claim_error)
    }
}
