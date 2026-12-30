//! Final reads for finite Host scopes. Never borrow Supervisor authority.

use super::default_actor_context::LifecycleGuard;
use super::*;
use crate::host_session_scope::{HostSessionScopeAbsence, HostSessionScopeUse};
use bamboo_domain::{
    HostScopeSessionObservation, HostSessionRight, HostSessionScopeBinding, HostSessionScopeToken,
    HostSessionTargetScope, SessionCallerReference,
};
use std::collections::BTreeSet;

fn denied(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message.into())
}

pub(crate) fn validate_host_peer_envelope(
    caller: &SessionCallerReference,
    target_created_at: chrono::DateTime<chrono::Utc>,
    envelope: &bamboo_domain::SessionMessageEnvelope,
    run_fenced: bool,
) -> io::Result<bamboo_domain::HostSessionPeerIdentity> {
    use bamboo_domain::{SessionMessageBody, SessionMessageKind, SessionMessageSource};
    envelope
        .validate()
        .map_err(|error| denied(error.to_string()))?;
    let operation = envelope
        .correlation_id
        .as_deref()
        .ok_or_else(|| denied("host_session_send_operation_missing"))?;
    bamboo_domain::SessionMessageId::parse(operation).map_err(|error| denied(error.to_string()))?;
    let identity = if run_fenced {
        bamboo_domain::HostSessionPeerIdentity::for_running_peer
    } else {
        bamboo_domain::HostSessionPeerIdentity::for_caller
    }(
        caller,
        &envelope.target_session_id,
        target_created_at,
        operation,
    );
    let text = match &envelope.body {
        SessionMessageBody::Content(content)
            if content.parts.is_empty() && content.skill_request.is_none() =>
        {
            &content.text
        }
        _ => return Err(denied("host_session_send_requires_bounded_text")),
    };
    if envelope.source
        != (SessionMessageSource::Session {
            session_id: caller.session_id.clone(),
        })
        || envelope.kind != SessionMessageKind::PeerMessage
        || envelope.id != identity.message_id
        || envelope.thread_id != identity.thread_id
        || envelope.in_reply_to.is_some()
        || envelope.attempt.is_some()
        || text.trim().is_empty()
        || text.contains('\0')
        || text.len() > bamboo_domain::MAX_SESSION_PEER_MESSAGE_BYTES
    {
        return Err(denied("host_session_send_envelope_mismatch"));
    }
    Ok(identity)
}

pub(super) fn validate_project_root_peer_pair(
    source: &Session,
    target: &Session,
) -> io::Result<()> {
    for session in [source, target] {
        if !SessionCallerReference::from(session).is_ordinary_root()
            || session.root_session_id != session.id
            || session
                .metadata
                .contains_key(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY)
        {
            return Err(denied("native Project peers must be ordinary Roots"));
        }
    }
    let project = source
        .project_id_meta()
        .and_then(|id| bamboo_domain::ProjectId::parse(id).ok())
        .ok_or_else(|| denied("Project peer requires a current Project"))?;
    if source.id == target.id || target.project_id_meta().as_deref() != Some(project.as_str()) {
        return Err(denied("target is outside native Project peer authority"));
    }
    Ok(())
}

/// Publication → lifecycle → Task → canonical depth/ID Sessions → sorted trees.
/// The same set is retained by any owned physical Inbox job using this scope.
pub(crate) struct HostScopedSessionGuards {
    pub(super) project_proof: Option<Box<dyn Send + Sync>>,
    trees: Vec<ActorTreeWriteGuard>,
    tree_roots: BTreeSet<String>,
    sessions: Vec<SessionWriteGuard>,
    _task: RuntimeTaskTransactionReadGuard,
    _lifecycle: LifecycleGuard,
    _scope: Option<HostSessionScopeUse>,
    pub(super) uninstalled_scope: Option<HostSessionScopeAbsence>,
}

impl HostScopedSessionGuards {
    pub(super) fn retains_exclusive_lifecycle(&self) -> bool {
        self._lifecycle.retains_exclusive()
    }

    /// Report only the physical tree guards successfully acquired by this set.
    /// Writers use this owned authority to avoid reacquiring the same lock.
    pub(super) fn holds_tree(&self, root_id: &str) -> bool {
        self.tree_roots.contains(root_id)
    }
}

impl Drop for HostScopedSessionGuards {
    fn drop(&mut self) {
        drop(self.project_proof.take());
        while let Some(guard) = self.trees.pop() {
            drop(guard);
        }
        while let Some(guard) = self.sessions.pop() {
            drop(guard);
        }
    }
}

/// A SendPeer check is inseparable from these original physical guards. The
/// existing Inbox owns this value until every started filesystem job completes.
pub(crate) struct HostScopedDeliveryGuards {
    pub(crate) inbox_dir: PathBuf,
    pub(crate) identity: bamboo_domain::HostSessionPeerIdentity,
    pub(crate) caller: SessionCallerReference,
    pub(crate) target: HostScopeSessionObservation,
    pub(crate) ticket_bound: bool,
    _authority: HostScopedSessionGuards,
}

enum LegacySessionDeliveryAuthority {
    Peer {
        _guard: PeerDeliveryGuard,
    },
    CurrentUserPeer {
        _guard: Box<HostScopedSessionGuards>,
        ticket_binding: Option<String>,
    },
    Supervisor {
        _guard: Box<super::supervisor_management::CurrentUserTargetGuard>,
    },
}

/// Compatibility authority, with a retained never-installed publication fence.
/// Physical authority drops before its publication guard.
pub(crate) struct LegacySessionDeliveryGuards {
    pub(crate) inbox_dir: PathBuf,
    _authority: LegacySessionDeliveryAuthority,
    _absence: Option<HostSessionScopeAbsence>,
}

impl LegacySessionDeliveryGuards {
    pub(crate) fn current_user_ticket_binding(&self) -> Option<&str> {
        match &self._authority {
            LegacySessionDeliveryAuthority::CurrentUserPeer { ticket_binding, .. } => {
                ticket_binding.as_deref()
            }
            _ => None,
        }
    }

    pub(crate) fn peer_requires_worker_gate(&self, queue_only: bool) -> bool {
        match &self._authority {
            LegacySessionDeliveryAuthority::Peer { _guard } => _guard.ticket_bound,
            // Only the current-user path permits bounded peer text at a
            // running Worker's safe point. It cannot request a new turn.
            LegacySessionDeliveryAuthority::CurrentUserPeer { ticket_binding, .. } => {
                ticket_binding.is_some() && !queue_only
            }
            LegacySessionDeliveryAuthority::Supervisor { .. } => false,
        }
    }

    pub(crate) fn is_supervisor_root_target(&self) -> bool {
        matches!(
            &self._authority,
            LegacySessionDeliveryAuthority::Supervisor { _guard }
                if _guard.target.kind == SessionKind::Root
        )
    }

    pub(crate) fn supervisor_sessions(&self) -> Option<(&Session, &Session)> {
        match &self._authority {
            LegacySessionDeliveryAuthority::Supervisor { _guard } => {
                Some((&_guard.source, &_guard.target))
            }
            LegacySessionDeliveryAuthority::Peer { .. }
            | LegacySessionDeliveryAuthority::CurrentUserPeer { .. } => None,
        }
    }
}

/// The namespace publication fence is retained through physical Inbox work.
/// Absence is a retained observation too, never permission to race installation.
pub(crate) enum CurrentUserSendScope {
    Scoped { scope: HostSessionScopeUse },
    NeverInstalled { _absence: HostSessionScopeAbsence },
}

impl SessionStoreV2 {
    pub(crate) async fn retain_current_user_send_scope(
        &self,
        caller: &SessionCallerReference,
    ) -> io::Result<CurrentUserSendScope> {
        match self.host_scope_registry.lookup(caller).await? {
            Some(token) => Ok(CurrentUserSendScope::Scoped {
                scope: self.host_scope_registry.retain(&token, caller).await?,
            }),
            None => Ok(CurrentUserSendScope::NeverInstalled {
                _absence: self
                    .host_scope_registry
                    .retain_never_installed(&caller.session_id)
                    .await?,
            }),
        }
    }

    pub(crate) fn validate_current_user_send_scope(
        &self,
        lease: &CurrentUserSendScope,
        authority: &super::supervisor_management::CurrentUserTargetGuard,
    ) -> io::Result<()> {
        if let CurrentUserSendScope::Scoped { scope } = lease {
            let binding = scope.token().binding();
            binding
                .caller
                .check_session(&authority.source)
                .map_err(|error| denied(error.to_string()))?;
            let target = binding
                .target(&authority.target.id, HostSessionRight::SendPeer)
                .map_err(|error| denied(error.to_string()))?;
            target
                .observation
                .check_session(&authority.target)
                .map_err(|error| denied(error.to_string()))?;
            let observed = bamboo_domain::SupervisorCurrentUserTarget::capture_with_ancestors(
                &authority.target,
                &target.observation.ancestors,
            )
            .map_err(denied)?;
            if observed != authority.reference {
                return Err(denied("host_session_scope_ancestry_changed"));
            }
        }
        Ok(())
    }

    /// Retain both trees and the caller's publication fence through physical
    /// delivery. Neither a Supervisor nor a Project Manager gets control rights
    /// from this path, and a revoked Host grant cannot fall back to it.
    pub(crate) async fn lock_current_user_peer_delivery(
        &self,
        caller: &SessionCallerReference,
        target: &Session,
        reply_to: Option<&bamboo_domain::SessionMessageEnvelope>,
    ) -> io::Result<LegacySessionDeliveryGuards> {
        validate_session_id(&caller.session_id)?;
        if caller.session_id == target.id {
            return Err(denied("peer delivery requires a distinct Session"));
        }
        let absence = self
            .host_scope_registry
            .retain_never_installed(&caller.session_id)
            .await?;
        let wait = SessionLockWait::Wait;
        let (_, source) = self
            .current_user_peer_source(&caller.session_id, wait)
            .await?
            .ok_or_else(|| denied("peer caller is unavailable"))?;
        let (_, receiver) = self
            .current_user_peer_source(&target.id, wait)
            .await?
            .ok_or_else(|| denied("peer target is unavailable"))?;
        let (guards, [source, receiver]) = self
            .lock_host_scope_control_observations(&[source, receiver], wait)
            .await?;
        if !caller.matches_session(&source)
            || bamboo_domain::SessionPeerEntry::reference(target)?
                != bamboo_domain::SessionPeerEntry::reference(&receiver)?
        {
            return Err(denied("peer Session identity changed"));
        }
        for endpoint in [&source, &receiver] {
            let root = self
                .load_root_authority_unchecked(&endpoint.root_session_id)
                .await?
                .ok_or_else(|| denied("peer Root is unavailable"))?;
            if !Self::local_peer_origin(&root) || !Self::local_peer_origin(endpoint) {
                return Err(denied("current-user peers require local Session trees"));
            }
        }
        // A reset keeps the same Session birth. The exact received marker
        // (including created_at) must still belong to the live conversation.
        if let Some(proof) = reply_to {
            if receiver
                .conversation_reset
                .as_ref()
                .and_then(|state| state.receipts.last())
                .is_some_and(|receipt| proof.created_at <= receipt.reset_at)
            {
                return Err(denied("peer reply predates the target conversation"));
            }
            self.check_peer_reply_proof(&source.id, &source.root_session_id, proof)
                .await?;
        }
        let relative = match receiver.kind {
            SessionKind::Root => Self::root_rel_path(&receiver.id),
            SessionKind::Child => Self::child_rel_path(&receiver.root_session_id, &receiver.id),
        };
        Ok(LegacySessionDeliveryGuards {
            inbox_dir: self.abs_path_from_rel(&relative).join("inbox"),
            _authority: LegacySessionDeliveryAuthority::CurrentUserPeer {
                _guard: Box::new(guards),
                ticket_binding: receiver
                    .metadata
                    .get(bamboo_domain::session::inbox::TICKET_DISPATCH_KEY)
                    .cloned(),
            },
            _absence: Some(absence),
        })
    }

    pub(crate) async fn lock_unscoped_peer_delivery(
        &self,
        caller: &SessionCallerReference,
        source: &bamboo_domain::ActorSession,
        target: &bamboo_domain::ActorSession,
    ) -> io::Result<LegacySessionDeliveryGuards> {
        validate_session_id(&caller.session_id)?;
        if caller.session_id != source.actor_id
            || caller.authority_identity != bamboo_domain::SessionAuthorityIdentity::Ordinary
        {
            return Err(denied("host_session_legacy_caller_mismatch"));
        }
        let absence = self
            .host_scope_registry
            .retain_never_installed(&caller.session_id)
            .await?;
        let authority = self.lock_peer_delivery(source, target, None).await?;
        let current = self
            .peer_delivery_session(&caller.session_id, &caller.root_session_id)
            .await?;
        if !caller.matches_session(&current) {
            return Err(denied("host_session_operation_caller_changed"));
        }
        Ok(LegacySessionDeliveryGuards {
            inbox_dir: authority.inbox_dir.clone(),
            _authority: LegacySessionDeliveryAuthority::Peer { _guard: authority },
            _absence: Some(absence),
        })
    }

    pub(crate) async fn lock_remote_peer_to_parent(
        &self,
        caller: &SessionCallerReference,
        source: &bamboo_domain::ActorSession,
        parent: &bamboo_domain::ActorSession,
        fence: &bamboo_domain::ActorActivationFence,
        placement: &bamboo_domain::ActorPlacementRef,
    ) -> io::Result<(LegacySessionDeliveryGuards, bamboo_domain::AdmissionGate)> {
        if source.parent_actor_id.as_deref() != Some(parent.actor_id.as_str())
            || caller
                .parent_created_at
                .is_some_and(|birth| birth != parent.session_created_at)
        {
            return Err(denied("remote peer target must be the canonical parent"));
        }
        let authority = self
            .lock_unscoped_peer_delivery(caller, source, parent)
            .await?;
        let current = self
            .peer_delivery_control_session(&source.actor_id, &source.root_actor_id)
            .await?;
        if current
            .agent_runtime_state
            .as_ref()
            .is_some_and(|state| state.plan_mode.is_some())
        {
            return Err(denied("remote peer send is unavailable in Plan mode"));
        }
        let deadline = self
            .remote_peer_commit_deadline(&current, fence, placement)
            .await
            .map_err(|error| denied(error.to_string()))?;
        Ok((
            authority,
            bamboo_domain::AdmissionGate::with_deadline(deadline),
        ))
    }

    pub(crate) async fn lock_unscoped_supervisor_delivery(
        &self,
        caller: &SessionCallerReference,
        supervisor: &bamboo_domain::SupervisorReference,
        target_id: &str,
        target_created_at: chrono::DateTime<chrono::Utc>,
    ) -> io::Result<LegacySessionDeliveryGuards> {
        validate_session_id(&caller.session_id)?;
        if caller.session_id != supervisor.session_id
            || caller.authority_identity
                != (bamboo_domain::SessionAuthorityIdentity::Supervisor {
                    incarnation_id: supervisor.incarnation_id,
                })
        {
            return Err(denied("host_session_legacy_caller_mismatch"));
        }
        let authority = self.lock_current_user_target(supervisor, target_id).await?;
        if authority.target.created_at != target_created_at {
            return Err(denied("Supervisor followup target lifetime changed"));
        }
        if !caller.matches_session(&authority.source) {
            return Err(denied("host_session_operation_caller_changed"));
        }
        let relative = if authority.target.kind == SessionKind::Root {
            Self::root_rel_path(target_id)
        } else {
            Self::child_rel_path(&authority.target.root_session_id, target_id)
        };
        Ok(LegacySessionDeliveryGuards {
            inbox_dir: self.abs_path_from_rel(&relative).join("inbox"),
            _authority: LegacySessionDeliveryAuthority::Supervisor {
                _guard: Box::new(authority),
            },
            _absence: None,
        })
    }

    /// Explicit trusted in-process Host installation, never a model tool/HTTP
    /// capability. Empty/default stores and ordinary save paths install nothing.
    pub async fn install_host_session_scope(
        &self,
        expected_revision: u64,
        binding: HostSessionScopeBinding,
    ) -> io::Result<HostSessionScopeToken> {
        binding
            .validate()
            .map_err(|error| denied(error.to_string()))?;
        let publication = self
            .host_scope_registry
            .begin_install(&binding.caller.identity.session_id, expected_revision)
            .await?;
        let observations: Vec<_> = std::iter::once(binding.caller.clone())
            .chain(
                binding
                    .targets
                    .values()
                    .map(|target| target.observation.clone()),
            )
            .collect();
        let _guards = self
            .lock_host_scope_observations(&observations, None, &[])
            .await?;
        // All filesystem observations completed under the physical guards. No
        // scope is published when validation fails or this awaiter disappears.
        publication.install(binding)
    }

    pub async fn revoke_host_session_scope(
        &self,
        caller_id: &str,
        expected_revision: u64,
    ) -> io::Result<u64> {
        validate_session_id(caller_id)?;
        self.host_scope_registry
            .revoke(caller_id, expected_revision)
            .await
    }

    async fn check_host_scope_lineage(
        &self,
        observation: &HostScopeSessionObservation,
        session: &Session,
        control_only: bool,
    ) -> io::Result<()> {
        let root = &observation.identity.root_session_id;
        let mut ancestor;
        let mut current = session;
        for expected in &observation.ancestors {
            let parent_id = current
                .parent_session_id
                .as_deref()
                .ok_or_else(|| denied("host_session_scope_ancestry_changed"))?;
            if parent_id != expected.actor_id {
                return Err(denied("host_session_scope_ancestry_changed"));
            }
            let parent = self
                .peer_delivery_session_view(parent_id, root, control_only)
                .await?;
            parent
                .validate_conversation_state()
                .map_err(|error| denied(error.to_string()))?;
            if parent.id != expected.actor_id
                || parent.created_at != expected.session_created_at
                || parent.metadata_version != expected.metadata_version
                || parent.project_id_meta() != current.project_id_meta()
                || current.parent_created_at != Some(parent.created_at)
                || parent.spawn_depth.checked_add(1) != Some(current.spawn_depth)
            {
                return Err(denied("host_session_scope_ancestry_changed"));
            }
            ancestor = parent;
            current = &ancestor;
        }
        if current.id != *root
            || current.kind != SessionKind::Root
            || current.parent_session_id.is_some()
            || current.spawn_depth != 0
        {
            return Err(denied("host_session_scope_ancestry_changed"));
        }
        Ok(())
    }

    pub(super) async fn lock_host_scope_observations(
        &self,
        observations: &[HostScopeSessionObservation],
        scope: Option<HostSessionScopeUse>,
        extra_root_ids: &[String],
    ) -> io::Result<HostScopedSessionGuards> {
        let guards = self
            .acquire_host_scope_observation_guards(
                observations,
                scope,
                extra_root_ids,
                false,
                super::SessionLockWait::Wait,
            )
            .await?;
        for observation in observations {
            self.checked_host_scope_session(&guards, observation, false)
                .await?;
        }
        Ok(guards)
    }

    pub(super) async fn lock_host_scope_control_observations(
        &self,
        observations: &[HostScopeSessionObservation; 2],
        wait: super::SessionLockWait,
    ) -> io::Result<(HostScopedSessionGuards, [Session; 2])> {
        let guards = self
            .acquire_host_scope_observation_guards(observations, None, &[], true, wait)
            .await?;
        let [caller, target] = observations;
        let caller = self
            .checked_host_scope_session(&guards, caller, true)
            .await?;
        let target = self
            .checked_host_scope_session(&guards, target, true)
            .await?;
        Ok((guards, [caller, target]))
    }

    // Preflight selects lock locations. Each caller must validate its observations
    // again with checked_host_scope_session while these physical guards are held.
    async fn acquire_host_scope_observation_guards(
        &self,
        observations: &[HostScopeSessionObservation],
        scope: Option<HostSessionScopeUse>,
        extra_root_ids: &[String],
        control_only: bool,
        wait: super::SessionLockWait,
    ) -> io::Result<HostScopedSessionGuards> {
        // Only a reserved Root birth needs exclusive lifecycle. Ordinary
        // scoped reads keep their existing shared concurrency contract.
        let lifecycle = if extra_root_ids.is_empty() {
            LifecycleGuard::Shared {
                _guard: self.lock_session_lifecycle_shared().await?,
            }
        } else {
            LifecycleGuard::Exclusive {
                _guard: self.lock_session_lifecycle_exclusive().await?,
            }
        };
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let mut ordered = BTreeSet::new();
        let mut roots = BTreeSet::new();
        // A creation-purpose writer may reserve its new Root before creating
        // any files. These are lock locations, never observations or grants.
        if extra_root_ids.len() > bamboo_domain::MAX_HOST_SESSION_CREATES {
            return Err(denied("host_session_scope_reserved_root_limit"));
        }
        for id in extra_root_ids {
            validate_session_id(id)?;
            ordered.insert((0, id.clone()));
            roots.insert(id.clone());
        }
        for observation in observations {
            observation
                .validate()
                .map_err(|error| denied(error.to_string()))?;
            let expected = &observation.identity;
            validate_session_id(&expected.session_id)?;
            validate_session_id(&expected.root_session_id)?;
            // Canonical preflight only selects a lock order. It cannot authorize
            // a later read; every observation is checked again under the set.
            let current = self
                .peer_delivery_session_view(
                    &expected.session_id,
                    &expected.root_session_id,
                    control_only,
                )
                .await?;
            observation
                .check_session(&current)
                .map_err(|error| denied(error.to_string()))?;
            current
                .check_execution_compatibility()
                .map_err(|error| denied(error.to_string()))?;
            ordered.insert((0, expected.root_session_id.clone()));
            ordered.insert((current.spawn_depth, current.id.clone()));
            roots.insert(current.root_session_id.clone());
        }
        let mut sessions = Vec::with_capacity(ordered.len());
        for (_, id) in ordered {
            sessions.push(match wait {
                super::SessionLockWait::Wait => self.acquire_session_maintenance_lock(&id).await?,
                super::SessionLockWait::Try => {
                    self.try_acquire_session_maintenance_lock(&id).await?
                }
            });
        }
        let mut trees = Vec::with_capacity(roots.len());
        let mut tree_roots = BTreeSet::new();
        for root in roots {
            trees.push(
                self.acquire_actor_tree_write_guard_with_wait(&root, wait)
                    .await?,
            );
            tree_roots.insert(root);
        }
        Ok(HostScopedSessionGuards {
            project_proof: None,
            uninstalled_scope: None,
            trees,
            tree_roots,
            sessions,
            _task: task,
            _lifecycle: lifecycle,
            _scope: scope,
        })
    }

    async fn checked_host_scope_session(
        &self,
        _guards: &HostScopedSessionGuards,
        observation: &HostScopeSessionObservation,
        control_only: bool,
    ) -> io::Result<Session> {
        let expected = &observation.identity;
        let current = self
            .peer_delivery_session_view(
                &expected.session_id,
                &expected.root_session_id,
                control_only,
            )
            .await?;
        observation
            .check_session(&current)
            .map_err(|error| denied(error.to_string()))?;
        current
            .check_execution_compatibility()
            .map_err(|error| denied(error.to_string()))?;
        self.check_host_scope_lineage(observation, &current, control_only)
            .await?;
        Ok(current)
    }

    pub(super) async fn list_host_scoped_targets_impl(
        &self,
        token: &HostSessionScopeToken,
        caller: &SessionCallerReference,
    ) -> io::Result<Vec<HostSessionTargetScope>> {
        let scope = self.host_scope_registry.retain(token, caller).await?;
        let binding = scope.token().binding();
        let targets: Vec<_> = binding
            .targets
            .values()
            .filter(|target| target.rights.contains(&HostSessionRight::ListMetadata))
            .cloned()
            .collect();
        let observations: Vec<_> = std::iter::once(binding.caller.clone())
            .chain(targets.iter().map(|target| target.observation.clone()))
            .collect();
        let _guards = self
            .lock_host_scope_observations(&observations, Some(scope), &[])
            .await?;
        let current = self
            .peer_delivery_session(&caller.session_id, &caller.root_session_id)
            .await?;
        // The stable grant survives reset; the original operation never does.
        if !caller.matches_session(&current) {
            return Err(denied("host_session_operation_caller_changed"));
        }
        Ok(targets)
    }

    pub(super) async fn load_host_scoped_target_impl(
        &self,
        token: &HostSessionScopeToken,
        caller: &SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        let scope = self.host_scope_registry.retain(token, caller).await?;
        let binding = scope.token().binding();
        let target = binding
            .target(target_id, HostSessionRight::InspectBoundedProgress)
            .map_err(|error| denied(error.to_string()))?
            .observation
            .clone();
        let observations = [binding.caller.clone(), target.clone()];
        let _guards = self
            .lock_host_scope_observations(&observations, Some(scope), &[])
            .await?;
        let current = self
            .peer_delivery_session(&caller.session_id, &caller.root_session_id)
            .await?;
        if !caller.matches_session(&current) {
            return Err(denied("host_session_operation_caller_changed"));
        }
        self.peer_delivery_session(
            &target.identity.session_id,
            &target.identity.root_session_id,
        )
        .await
    }

    pub(super) async fn load_host_scoped_context_target_impl(
        &self,
        token: &HostSessionScopeToken,
        caller: &SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        let scope = self.host_scope_registry.retain(token, caller).await?;
        let binding = scope.token().binding();
        let target = binding
            .target(target_id, HostSessionRight::ReadContextView)
            .map_err(|error| denied(error.to_string()))?
            .observation
            .clone();
        if target.identity.session_id != target.identity.root_session_id {
            return Err(denied("context view requires an independent Root target"));
        }
        let observations = [binding.caller.clone(), target];
        let _guards = self
            .lock_host_scope_observations(&observations, Some(scope), &[])
            .await?;
        let current = self
            .peer_delivery_session(&caller.session_id, &caller.root_session_id)
            .await?;
        if !caller.matches_session(&current) {
            return Err(denied("host_session_operation_caller_changed"));
        }
        self.load_root_authority_unchecked(target_id)
            .await?
            .ok_or_else(|| denied("context view target disappeared"))
    }

    pub(crate) async fn lock_host_scoped_peer_delivery(
        &self,
        token: &HostSessionScopeToken,
        caller: &SessionCallerReference,
        envelope: &bamboo_domain::SessionMessageEnvelope,
        run_fenced: bool,
    ) -> io::Result<HostScopedDeliveryGuards> {
        let scope = self.host_scope_registry.retain(token, caller).await?;
        let binding = scope.token().binding();
        let target = binding
            .target(&envelope.target_session_id, HostSessionRight::SendPeer)
            .map_err(|error| denied(error.to_string()))?
            .observation
            .clone();
        let identity =
            validate_host_peer_envelope(caller, target.identity.created_at, envelope, run_fenced)?;
        let observations = [binding.caller.clone(), target.clone()];
        let guards = self
            .lock_host_scope_observations(&observations, Some(scope), &[])
            .await?;
        let current = self
            .peer_delivery_session(&caller.session_id, &caller.root_session_id)
            .await?;
        if !caller.matches_session(&current) {
            return Err(denied("host_session_operation_caller_changed"));
        }
        let current_target = self
            .peer_delivery_control_session(
                &target.identity.session_id,
                &target.identity.root_session_id,
            )
            .await?;
        if run_fenced && current.root_session_id != target.identity.root_session_id {
            validate_project_root_peer_pair(&current, &current_target)?;
        }
        let rel = if target.identity.session_id == target.identity.root_session_id {
            Self::root_rel_path(&target.identity.session_id)
        } else {
            Self::child_rel_path(
                &target.identity.root_session_id,
                &target.identity.session_id,
            )
        };
        Ok(HostScopedDeliveryGuards {
            inbox_dir: self.abs_path_from_rel(&rel).join("inbox"),
            identity,
            caller: caller.clone(),
            target,
            ticket_bound: current_target
                .metadata
                .contains_key(bamboo_domain::session::inbox::TICKET_DISPATCH_KEY),
            _authority: guards,
        })
    }
}

#[cfg(test)]
#[path = "host_session_scope_tests.rs"]
mod tests;
