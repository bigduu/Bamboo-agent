//! Terminal projection and restart repair share the Actor's physical locks.
//! Authority is committed first; a failed projection is replayable by the same
//! fence or by startup reconciliation, without a version migration.

use super::*;
use crate::v2::DefaultWriterGuards;
use bamboo_domain::{
    is_root_compaction_lease_owner, AgentRuntimeState, AgentStatusState, SessionKind,
};

const HOST_PRIOR_ACTIVATION: &str = "runtime.host_prior_activation_fence";

// Read identity only; neither phase is authority to invent a terminal outcome.
fn completion_source_run(session: &Session) -> io::Result<Option<String>> {
    let Some(raw) = session.metadata.get("runtime.child_completion_source_v1") else {
        return Ok(None);
    };
    if raw.len() > 8192 {
        return Err(conflict("Child completion source exceeds bound"));
    }
    let value: serde_json::Value =
        serde_json::from_str(raw).map_err(|_| conflict("Child completion source is invalid"))?;
    let source = if let Some(pending) = value.get("pending_confirmation") {
        if value.as_object().is_none_or(|object| object.len() != 1) {
            return Err(conflict("Child completion source phase is ambiguous"));
        }
        pending
    } else {
        &value
    };
    let run = source
        .get("activation_run_id")
        .and_then(|id| id.as_str())
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| conflict("Child completion source identity is unavailable"))?;
    Ok(Some(run.into()))
}

fn conflict(message: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        bamboo_domain::SessionAuthorityConflict(message.into()),
    )
}

pub(super) fn terminal_status(status: ActorActivationStatus) -> Option<&'static str> {
    match status {
        ActorActivationStatus::Succeeded => Some("completed"),
        ActorActivationStatus::Cancelled => Some("cancelled"),
        ActorActivationStatus::Failed => Some("error"),
        _ => None,
    }
}

fn pending_delivery(session: &Session) -> bool {
    session
        .metadata
        .get("runtime.child_completion_source_v1")
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .is_some_and(|source| source.get("pending_confirmation").is_some())
}

pub(super) fn same_terminal_class(left: &str, right: &str) -> bool {
    let class = |status| match status {
        "completed" | "skipped" => Some(0),
        "cancelled" => Some(1),
        "error" | "failed" | "timeout" => Some(2),
        _ => None,
    };
    class(left).is_some() && class(left) == class(right)
}

fn runtime_status(session: &Session) -> Option<AgentStatusState> {
    let legacy = session
        .metadata
        .get("agent.runtime.state")
        .and_then(|raw| serde_json::from_str::<AgentRuntimeState>(raw).ok());
    session
        .agent_runtime_state
        .as_ref()
        .or(legacy.as_ref())
        .map(|state| state.status)
}

pub(super) fn runtime_identity(session: &Session) -> io::Result<Option<String>> {
    let legacy = session
        .metadata
        .get("agent.runtime.state")
        .map(|raw| serde_json::from_str::<AgentRuntimeState>(raw))
        .transpose()
        .map_err(|_| conflict("runtime identity mirror is invalid"))?;
    let typed = session.agent_runtime_state.as_ref();
    if typed
        .zip(legacy.as_ref())
        .is_some_and(|(a, b)| a.run_id != b.run_id)
    {
        return Err(conflict("runtime identity mirror differs"));
    }
    Ok(typed.or(legacy.as_ref()).map(|state| state.run_id.clone()))
}

pub(super) fn idle_control_state(session: &Session) -> bool {
    runtime_status(session) == Some(AgentStatusState::Idle)
}

impl SessionStoreV2 {
    pub(super) async fn projection_target(
        &self,
        id: &str,
        rel: &str,
    ) -> io::Result<Option<Session>> {
        let (kind, root) = Self::copy_source_identity_from_rel(id, rel)?;
        Self::regular_actor_file(
            &self
                .abs_path_from_rel(rel)
                .join(super::super::RUNTIME_SIDECAR_FILE),
        )
        .await
        .map_err(io::Error::other)?;
        self.load_session_from_dir_strict(&self.abs_path_from_rel(rel), id, kind, &root)
            .await
    }

    pub(super) async fn observed_runtime_actor(
        &self,
        path: &Path,
        session: &Session,
    ) -> Result<Option<ActorDirectoryEntry>, ActorDirectoryError> {
        self.observed_runtime_actor_if(path, session, |_| true)
            .await
    }

    pub(super) async fn observed_runtime_actor_if(
        &self,
        path: &Path,
        session: &Session,
        include: fn(&ActorDirectoryEntry) -> bool,
    ) -> Result<Option<ActorDirectoryEntry>, ActorDirectoryError> {
        if !Self::regular_actor_file(path).await? {
            if Self::regular_actor_file(&path.with_file_name(ACTOR_INITIALIZED_FILE)).await? {
                return Err(ActorDirectoryError::Corrupt);
            }
            return Ok(None);
        }
        let record = fs::read(path).await.map_err(storage)?;
        if !Self::regular_actor_file(&path.with_file_name(ACTOR_INITIALIZED_FILE)).await? {
            return Err(ActorDirectoryError::Corrupt);
        }
        if !Self::regular_actor_file(&path.with_file_name(super::super::RUNTIME_SIDECAR_FILE))
            .await?
        {
            return Err(ActorDirectoryError::Corrupt);
        }
        let marker = fs::read(path.with_file_name(ACTOR_INITIALIZED_FILE))
            .await
            .map_err(storage)?;
        // An unverified row can only exclude itself. All returned entries
        // must still match the canonical Session, marker and Project.
        let entry = serde_json::from_slice(&record).map_err(|_| ActorDirectoryError::Corrupt)?;
        if !include(&entry) {
            return Ok(None);
        }
        let project = session
            .project_id_meta()
            .map(ProjectId::parse)
            .transpose()
            .map_err(|_| ActorDirectoryError::InvalidIdentity)?;
        validate_census_witnesses(&record, &marker, session, project.as_ref()).map_err(storage)?;
        Ok(Some(entry))
    }

    pub(super) async fn commit_runtime_projection(
        &self,
        before: &Session,
        after: &Session,
        rel: &str,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<(), ActorDirectoryError> {
        let old = super::super::runtime_sidecar_snapshot(before);
        let new = super::super::runtime_sidecar_snapshot(after);
        if serde_json::to_value(&old).map_err(|_| ActorDirectoryError::Corrupt)?
            != serde_json::to_value(&new).map_err(|_| ActorDirectoryError::Corrupt)?
        {
            self.write_actor_bytes(
                &self
                    .abs_path_from_rel(rel)
                    .join(super::super::RUNTIME_SIDECAR_FILE),
                serde_json::to_vec_pretty(&new).map_err(|_| ActorDirectoryError::Corrupt)?,
                guards,
            )
            .await?;
        } else {
            // A previous AfterReplace error leaves readable bytes but an
            // unconfirmed directory commit. Replay its actual sync boundary.
            let directory = self.abs_path_from_rel(rel);
            let runtime = directory.join(super::super::RUNTIME_SIDECAR_FILE);
            let file = if Self::regular_actor_file(&runtime).await? {
                runtime
            } else {
                directory.join("session.json")
            };
            self.confirm_actor_file_durable(&file, guards).await?;
        }
        // Replay an interrupted index publication without rewriting settled
        // records on every watchdog sweep.
        if self.get_index_entry(&after.id).await.is_none_or(|entry| {
            entry.last_run_status != after.last_run_status()
                || entry.last_run_error != after.last_run_error()
                || entry.updated_at != after.updated_at
        }) {
            self.upsert_index_from_session_inner(
                after,
                rel.into(),
                false,
                None,
                Some(guards.clone()),
            )
            .await
            .map_err(storage)?;
        }
        Ok(())
    }

    pub(super) async fn project_actor_terminal(
        &self,
        entry: &ActorDirectoryEntry,
        rel: &str,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<(), ActorDirectoryError> {
        let Some(activation) = entry.activation.as_ref() else {
            return Ok(());
        };
        if is_root_compaction_lease_owner(&activation.lease_owner) {
            return Ok(());
        }
        let Some(status) = terminal_status(activation.status) else {
            return Ok(());
        };
        let (kind, root) =
            Self::copy_source_identity_from_rel(&entry.actor.actor_id, rel).map_err(storage)?;
        if !Self::regular_actor_file(
            &self
                .abs_path_from_rel(rel)
                .join(super::super::RUNTIME_SIDECAR_FILE),
        )
        .await?
        {
            return Err(ActorDirectoryError::Corrupt);
        }
        let Some(before) = self
            .load_session_from_dir_strict(
                &self.abs_path_from_rel(rel),
                &entry.actor.actor_id,
                kind,
                &root,
            )
            .await
            .map_err(storage)?
        else {
            return Err(ActorDirectoryError::InvalidIdentity);
        };
        if !entry.actor.matches_session(&before) {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        super::super::reject_incompatible_session_write(&before).map_err(storage)?;
        if (before.kind == bamboo_domain::SessionKind::Root
            && (before
                .metadata
                .contains_key(super::root_terminal_runtime::ROOT_OBSERVATION)
                || before.conversation_reset.is_some()))
            || before.has_runtime_wait()
            || pending_delivery(&before)
            || !before.host_run_matches_launch()
            || before.last_run_status().as_deref() == Some("pending")
            || (before.host_run_id().is_some()
                && !super::super::child_wait_control_plane::terminal(
                    before.last_run_status().as_deref().unwrap_or(""),
                ))
            || before
                .host_run_id()
                .is_some_and(|id| id != activation.run_id)
        {
            return Ok(());
        }
        let mut after = before.clone();
        let prior = before.last_run_status();
        if prior
            .as_deref()
            .is_some_and(super::super::child_wait_control_plane::terminal)
        {
            if !prior
                .as_deref()
                .is_some_and(|prior| same_terminal_class(prior, status))
            {
                if before.host_run_id().is_some()
                    || before
                        .metadata
                        .contains_key("runtime.child_completion_source_v1")
                {
                    return Err(ActorDirectoryError::InvalidTransition);
                }
                // An unmarked legacy predecessor without a sealed Host source
                // cannot override this exact current activation's outcome.
                after.set_last_run_status(status);
                after.clear_last_run_error();
            }
        } else {
            after.set_last_run_status(status);
        }
        if status == "completed"
            && !prior
                .as_deref()
                .is_some_and(super::super::child_wait_control_plane::terminal)
        {
            after.clear_last_run_error();
        }
        // A completed child wait can already have opened the parent's next
        // input gate. Replaying its old outcome must not close that ready gate.
        if !idle_control_state(&before)
            || !prior
                .as_deref()
                .is_some_and(|prior| same_terminal_class(prior, status))
        {
            after.synchronize_terminal_runtime_status();
        }
        self.commit_runtime_projection(&before, &after, rel, guards)
            .await
    }

    pub(crate) async fn begin_host_run_impl(
        &self,
        expected: &Session,
        run_id: &str,
    ) -> io::Result<()> {
        if run_id.trim().is_empty() {
            return Err(conflict("empty Host run identity"));
        }
        let (rel, path, guards) = self
            .lock_actor_runtime(&expected.id)
            .await
            .map_err(io::Error::other)?;
        let mut latest = self
            .projection_target(&expected.id, &rel)
            .await?
            .ok_or_else(|| conflict("Host run Session disappeared"))?;
        super::super::reject_incompatible_session_write(&latest)?;
        super::super::reject_incompatible_session_write(expected)?;
        super::super::child_wait_control_plane::validate_incarnation(expected, &latest)?;
        if expected.parent_created_at != latest.parent_created_at {
            return Err(conflict("Host run parent incarnation changed"));
        }
        if expected.child_launch_generation() != latest.child_launch_generation() {
            return Err(conflict("Host startup launch generation was superseded"));
        }
        if expected.kind == SessionKind::Child
            && expected.last_run_status().as_deref() == Some("pending")
            && latest.host_run_id() != Some(run_id)
            && (latest.last_run_status().as_deref() != Some("pending")
                || latest.is_child_launch_cancelled(latest.child_launch_generation()))
        {
            return Err(conflict("queued Host launch was closed before startup"));
        }
        if latest.host_run_id() != Some(run_id) && latest.host_run_id() != expected.host_run_id() {
            return Err(conflict("Host run was superseded before startup"));
        }
        let mut observed_entry = self
            .observed_runtime_actor(&path, &latest)
            .await
            .map_err(io::Error::other)?;
        if let Some(entry) = observed_entry.as_mut() {
            if let Some(activation) = entry
                .activation
                .as_mut()
                .filter(|a| a.status.is_live() && a.run_id != run_id)
            {
                if activation.lease_expires_at > Utc::now() || latest.kind != SessionKind::Child {
                    return Err(conflict("another Actor attempt owns Host startup"));
                }
                // Match existing Child lease-loss recovery under the same
                // physical locks as renewal and takeover. Capturing an expired
                // live fence alone would allow A to renew after binding B.
                let source_for_predecessor =
                    completion_source_run(&latest)?.as_deref() == Some(activation.run_id.as_str());
                if source_for_predecessor
                    || latest.last_run_status().as_deref().is_some_and(|status| {
                        super::super::child_wait_control_plane::terminal(status)
                            && !same_terminal_class(status, "error")
                    })
                {
                    return Err(conflict(
                        "expired predecessor retains a conflicting Host terminal fact",
                    ));
                }
                activation.status = ActorActivationStatus::Failed;
                activation.finished_at = Some(Utc::now());
                entry.actor.state = ActorLogicalState::Failed;
                entry.revision = checked_next(entry.revision).map_err(io::Error::other)?;
                let ended = (latest.host_run_id() == Some(activation.run_id.as_str())
                    && latest.host_run_matches_launch()
                    && !latest.has_runtime_wait()
                    && latest.last_run_status().as_deref() != Some("pending"))
                .then(|| {
                    let mut ended = latest.clone();
                    ended.set_last_run_status("error");
                    ended.set_last_run_error(
                        "Child activation lease expired before successor Host startup",
                    );
                    ended.synchronize_terminal_runtime_status();
                    ended
                });
                entry.validate().map_err(io::Error::other)?;
                let runtime = ended
                    .as_ref()
                    .map(|ended| {
                        Ok::<_, io::Error>((
                            self.abs_path_from_rel(&rel)
                                .join(super::super::RUNTIME_SIDECAR_FILE),
                            serde_json::to_vec_pretty(&super::super::runtime_sidecar_snapshot(
                                ended,
                            ))?,
                        ))
                    })
                    .transpose()?;
                self.write_actor_bytes_followed_by_runtime(
                    &path,
                    serde_json::to_vec_pretty(entry)?,
                    runtime,
                    &guards,
                )
                .await
                .map_err(io::Error::other)?;
                if let Some(ended) = ended {
                    self.upsert_index_from_session_inner(
                        &ended,
                        rel.clone(),
                        false,
                        None,
                        Some(guards.clone()),
                    )
                    .await?;
                    latest = ended;
                }
            }
        }
        let observed = observed_entry.and_then(|entry| entry.activation);
        if latest.host_run_id() == Some(run_id) {
            if !latest.host_run_matches_launch() {
                return Err(conflict("Host run launch identity changed"));
            }
            self.commit_runtime_projection(&latest, &latest, &rel, &guards)
                .await
                .map_err(io::Error::other)?;
            return Ok(());
        }
        if latest.host_run_id() != expected.host_run_id() {
            return Err(conflict("Host run was superseded before startup"));
        }
        let mut after = latest.clone();
        after.set_host_run_id(run_id);
        after.metadata.remove(HOST_PRIOR_ACTIVATION);
        if let Some(prior) = observed
            .filter(|activation| !activation.status.is_live() && activation.run_id != run_id)
        {
            after.metadata.insert(
                HOST_PRIOR_ACTIVATION.into(),
                serde_json::to_string(&prior.fence())?,
            );
        }
        after.metadata.remove("runtime.reconciled_activation_fence");
        after
            .metadata
            .remove("runtime.reconciled_terminal_generation");
        after.set_last_run_status("running");
        after.clear_last_run_error();
        if !after.has_runtime_wait() {
            let state = after
                .agent_runtime_state
                .get_or_insert_with(|| AgentRuntimeState::new(&after.id));
            state.status = AgentStatusState::Initializing;
            after
                .metadata
                .insert("agent.runtime.state".into(), serde_json::to_string(state)?);
        }
        after.updated_at = Utc::now();
        self.commit_runtime_projection(&latest, &after, &rel, &guards)
            .await
            .map_err(io::Error::other)
    }

    pub(crate) async fn fail_child_host_startup_impl(
        &self,
        expected: &Session,
        run_id: &str,
        error: &str,
        publish: &bamboo_domain::storage::RootActorRuntimePublisher,
    ) -> io::Result<Option<Session>> {
        let (rel, path, guards) = self
            .lock_actor_runtime(&expected.id)
            .await
            .map_err(io::Error::other)?;
        let Some(latest) = self.projection_target(&expected.id, &rel).await? else {
            return Ok(None);
        };
        super::super::reject_incompatible_session_write(&latest)?;
        super::super::child_wait_control_plane::validate_incarnation(expected, &latest)?;
        super::super::reject_incompatible_session_write(expected)?;
        let work = "execute.pending_turn_message_id";
        if latest.kind != SessionKind::Child
            || latest.host_run_id() != Some(run_id)
            || latest.parent_created_at != expected.parent_created_at
            || latest.child_launch_generation() != expected.child_launch_generation()
            || !latest.host_run_matches_launch()
            || latest.has_runtime_wait()
            || latest.session_inbox_admission() != expected.session_inbox_admission()
            || latest.messages.last().map(|m| &m.id) != expected.messages.last().map(|m| &m.id)
            || latest
                .metadata
                .get(work)
                .is_some_and(|id| expected.metadata.get(work) != Some(id))
        {
            return Ok(None);
        }
        if completion_source_run(&latest)?.as_deref() == Some(run_id) {
            return Ok(None);
        }
        if let Some(activation) = self
            .observed_runtime_actor(&path, &latest)
            .await
            .map_err(io::Error::other)?
            .and_then(|entry| entry.activation)
        {
            let prior = latest
                .metadata
                .get(HOST_PRIOR_ACTIVATION)
                .and_then(|raw| serde_json::from_str::<ActorActivationFence>(raw).ok());
            if activation.status.is_live() || prior.as_ref() != Some(&activation.fence()) {
                return Ok(None);
            }
        }
        let detail = format!("Child startup failed before execution: {error}");
        if super::super::child_wait_control_plane::terminal(
            latest.last_run_status().as_deref().unwrap_or(""),
        ) && !(latest.last_run_status().as_deref() == Some("error")
            && latest.last_run_error().as_deref() == Some(detail.as_str()))
        {
            return Ok(None);
        }
        let mut after = latest.clone();
        after.set_last_run_status("error");
        after.set_last_run_error(&detail);
        after.synchronize_terminal_runtime_status();
        after.metadata.remove(work);
        after.metadata.remove("execute.startup_handoff_at");
        self.commit_runtime_projection(&latest, &after, &rel, &guards)
            .await
            .map_err(io::Error::other)?;
        publish(&after);
        Ok(Some(after))
    }

    async fn confirm_child_host_terminal(
        &self,
        latest: &Session,
        outcome: &str,
        rel: &str,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> io::Result<bool> {
        let path = self.abs_path_from_rel(rel).join("session.json");
        if !Self::regular_actor_file(&path)
            .await
            .map_err(io::Error::other)?
        {
            return Ok(false);
        }
        let bytes = super::super::cold_main::read(&path).await?;
        super::super::compact_main::validate_full_main(&bytes)?;
        let main: Session = serde_json::from_slice(&bytes)?;
        super::super::reject_incompatible_session_write(&main)?;
        if main.id != latest.id
            || main.kind != SessionKind::Child
            || latest.host_run_id().is_none()
            || main.created_at != latest.created_at
            || main.parent_session_id != latest.parent_session_id
            || main.parent_created_at != latest.parent_created_at
            || main.project_id_meta() != latest.project_id_meta()
            || main.host_run_id() != latest.host_run_id()
            || !main.host_run_matches_launch()
            || main.child_launch_generation() != latest.child_launch_generation()
            || main.session_inbox_admission() != latest.session_inbox_admission()
            || runtime_identity(&main)? != runtime_identity(latest)?
            || main.check_conversation_generation(latest).is_err()
            || !main
                .last_run_status()
                .as_deref()
                .is_some_and(|s| same_terminal_class(s, outcome))
        {
            return Ok(false);
        }
        // Runtime may lead a failed Main write. Only an exact Main Host fact
        // can close an unactivated Host, or protect a published source while
        // revoking an expired lease; reconfirm the actual durable boundary.
        self.confirm_actor_file_durable(&path, guards)
            .await
            .map_err(io::Error::other)?;
        Ok(true)
    }

    pub(crate) async fn reconcile_child_runtime_impl(
        &self,
        expected: &Session,
        before: DateTime<Utc>,
        error: Option<&str>,
        publish: Option<&bamboo_domain::storage::RootActorRuntimePublisher>,
    ) -> io::Result<Option<Session>> {
        let (rel, path, guards) = self
            .lock_actor_runtime(&expected.id)
            .await
            .map_err(io::Error::other)?;
        let Some(latest) = self.projection_target(&expected.id, &rel).await? else {
            return Ok(None);
        };
        super::super::reject_incompatible_session_write(&latest)?;
        super::super::reject_incompatible_session_write(expected)?;
        super::super::child_wait_control_plane::validate_incarnation(expected, &latest)?;
        // This is a control-plane CAS, including Host run UUID, pipeline UUID,
        // launch generation, Inbox admission and timestamp, not just a wait CAS.
        if latest.kind != SessionKind::Child
            || latest.has_runtime_wait()
            || pending_delivery(&latest)
            || !latest.host_run_matches_launch()
            || latest.last_run_status().as_deref() == Some("pending")
            || latest.session_inbox_admission() != expected.session_inbox_admission()
            || serde_json::to_value(expected)? != serde_json::to_value(&latest)?
        {
            return Ok(None);
        }
        let mut chosen_status = latest
            .last_run_status()
            .filter(|s| super::super::child_wait_control_plane::terminal(s));
        let mut expired = false;
        let mut recovered_fence = None;
        let source_run = completion_source_run(&latest)?;
        if source_run
            .as_deref()
            .zip(latest.host_run_id())
            .is_some_and(|(source, host)| source != host)
        {
            return Ok(None);
        }
        let observed = self
            .observed_runtime_actor(&path, &latest)
            .await
            .map_err(super::recovery_candidates::terminal_actor_observation_error)?;
        let activation = observed
            .as_ref()
            .and_then(|entry| entry.activation.as_ref());
        if let Some(activation) =
            activation.filter(|a| a.status == ActorActivationStatus::Succeeded)
        {
            if latest.host_run_id().is_some() && chosen_status.is_none() {
                // A successful Worker can hand off to a Host suspension or
                // question. The exact Host marker identifies this
                // in-flight phase; only its already committed Main terminal
                // fact may close it. Actor success alone cannot close it.
                // Failed/Cancelled remain exact negative terminal facts, with
                // durable waits excluded above, including after a failed repair.
                let Some(outcome) = terminal_status(activation.status) else {
                    return Ok(None);
                };
                if !self
                    .confirm_child_host_terminal(&latest, outcome, &rel, &guards)
                    .await?
                {
                    return Ok(None);
                }
            }
        }
        if let Some(host) = chosen_status.as_deref().filter(|_| {
            activation.is_none()
                || (source_run.is_some() && activation.is_some_and(|a| a.status.is_live()))
        }) {
            if !self
                .confirm_child_host_terminal(&latest, host, &rel, &guards)
                .await?
            {
                return Ok(None);
            }
        }
        if let Some(mut entry) = observed {
            if let Some(activation) = entry.activation.as_mut() {
                if latest
                    .host_run_id()
                    .is_some_and(|id| id != activation.run_id)
                    || source_run
                        .as_deref()
                        .is_some_and(|id| id != activation.run_id)
                {
                    return Ok(None);
                }
                if activation.status.is_live() {
                    if latest.updated_at >= before || activation.lease_expires_at > Utc::now() {
                        return Ok(None);
                    }
                    // Check the existing Host fact before changing authority.
                    // Expiry alone cannot revoke a committed success/cancel.
                    if chosen_status
                        .as_deref()
                        .is_some_and(|host| !same_terminal_class(host, "error"))
                    {
                        return Ok(None);
                    }
                    // Expiry revokes logical authority; it does not certify that
                    // a remote Worker stopped or authorize unfenced side effects.
                    activation.status = ActorActivationStatus::Failed;
                    expired = true;
                    activation.finished_at = Some(Utc::now());
                    entry.actor.state = ActorLogicalState::Failed;
                    entry.revision = checked_next(entry.revision).map_err(io::Error::other)?;
                    self.write_actor_entry(&path, &entry, &guards)
                        .await
                        .map_err(io::Error::other)?;
                } else {
                    // Readable AfterReplace authority is still unconfirmed.
                    // Replay the real file+directory sync with these guards.
                    self.confirm_actor_file_durable(&path, &guards)
                        .await
                        .map_err(io::Error::other)?;
                }
                let authoritative = entry
                    .activation
                    .as_ref()
                    .and_then(|a| terminal_status(a.status));
                if !chosen_status
                    .as_deref()
                    .zip(authoritative)
                    .is_some_and(|(host, actor)| same_terminal_class(host, actor))
                {
                    if chosen_status.is_some() {
                        return Err(conflict(
                            "recovery outcome conflicts with committed Host source",
                        ));
                    }
                    chosen_status = authoritative.map(str::to_string);
                }
                recovered_fence = entry.activation.as_ref().map(ActorActivation::fence);
            }
        }
        // No authority and no canonical terminal Host fact means unknown.
        // Absence from a local runner map is not proof of a dead Worker.
        let Some(chosen_status) = chosen_status else {
            return Ok(None);
        };
        let mut after = latest.clone();
        // A negative replay fence, never completion or Worker-stop authority.
        // Include unactivated Host repairs without inventing an Actor fence.
        after.metadata.insert(
            "runtime.reconciled_terminal_generation".into(),
            latest.child_launch_generation().to_string(),
        );
        if let Some(fence) = recovered_fence {
            after.metadata.insert(
                "runtime.reconciled_activation_fence".into(),
                serde_json::to_string(&fence)?,
            );
        }
        after.set_last_run_status(&chosen_status);
        if expired
            && !latest
                .metadata
                .contains_key("runtime.child_completion_source_v1")
        {
            if let Some(error) = error {
                after.set_last_run_error(error)
            }
        }
        if !idle_control_state(&latest)
            || !latest
                .last_run_status()
                .as_deref()
                .is_some_and(super::super::child_wait_control_plane::terminal)
        {
            after.synchronize_terminal_runtime_status();
        }
        self.commit_runtime_projection(&latest, &after, &rel, &guards)
            .await
            .map_err(io::Error::other)?;
        if let Some(publish) = publish {
            publish(&after);
        }
        Ok(Some(after))
    }

    pub(crate) async fn observe_reconciled_child_failure(
        &self,
        expected: &Session,
    ) -> io::Result<Option<DateTime<Utc>>> {
        if expected.kind != SessionKind::Child
            || expected.has_runtime_wait()
            || expected.last_run_status().as_deref() != Some("error")
            || !expected.host_run_matches_launch()
            || expected
                .metadata
                .contains_key("runtime.child_completion_source_v1")
            || expected
                .metadata
                .get("runtime.reconciled_terminal_generation")
                .and_then(|generation| generation.parse().ok())
                != Some(expected.child_launch_generation())
        {
            return Ok(None);
        }
        let Some(fence) = expected
            .metadata
            .get("runtime.reconciled_activation_fence")
            .and_then(|raw| serde_json::from_str::<ActorActivationFence>(raw).ok())
            .filter(|fence| expected.host_run_id() == Some(fence.run_id.as_str()))
        else {
            return Ok(None);
        };
        let (rel, path, guards) = self
            .lock_actor_runtime(&expected.id)
            .await
            .map_err(io::Error::other)?;
        let Some(latest) = self.projection_target(&expected.id, &rel).await? else {
            return Ok(None);
        };
        if serde_json::to_value(&latest)? != serde_json::to_value(expected)? {
            return Ok(None);
        }
        let Some(activation) = self
            .observed_runtime_actor(&path, &latest)
            .await
            .map_err(io::Error::other)?
            .and_then(|entry| entry.activation)
            .filter(|activation| {
                activation.status == ActorActivationStatus::Failed
                    && activation.started_at.is_some()
                    && activation.matches_fence(&fence)
            })
        else {
            return Ok(None);
        };
        // A normal finish requires a live lease. A failure recorded after its
        // expiry is recoverable even if the preceding Host died before it
        // could persist the Runtime repair.
        let Some(failed_at) = activation
            .finished_at
            .filter(|finished| *finished >= activation.lease_expires_at)
        else {
            return Ok(None);
        };
        self.confirm_actor_file_durable(&path, &guards)
            .await
            .map_err(io::Error::other)?;
        self.confirm_actor_file_durable(
            &path.with_file_name(super::super::RUNTIME_SIDECAR_FILE),
            &guards,
        )
        .await
        .map_err(io::Error::other)?;
        Ok(Some(failed_at))
    }

    /// Return the normalized candidate and the effective sidecar read under
    /// the physical Session writer locks, for reuse by the same writer.
    pub(in crate::v2) async fn normalize_terminal_runtime_write(
        &self,
        incoming: &Session,
        rel: &str,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<(Session, Option<Box<Session>>)> {
        let path = self.abs_path_from_rel(rel);
        let previous = Self::read_effective_runtime_sidecar_at(
            &path.join(super::super::RUNTIME_SIDECAR_FILE),
            &incoming.id,
        )
        .await?;
        self.normalize_terminal_from_previous(Box::new(incoming.clone()), rel, guards, previous)
            .await
    }

    pub(in crate::v2) async fn normalize_terminal_from_previous(
        &self,
        incoming: Box<Session>,
        rel: &str,
        guards: &Arc<DefaultWriterGuards>,
        previous: Option<Box<Session>>,
    ) -> io::Result<(Session, Option<Box<Session>>)> {
        let path = self.abs_path_from_rel(rel);
        let bound_fence = guards
            .root_actor
            .as_ref()
            .map(|proof| &proof.owner().fence)
            .or_else(|| {
                guards
                    .child_actor
                    .as_ref()
                    .map(|proof| &proof.owner().fence)
            });
        let successor_startup =
            bound_fence.is_some_and(|fence| incoming.host_run_id() != Some(fence.run_id.as_str()));
        let latest = previous.as_deref();
        let mut observed_incoming = *incoming;
        if observed_incoming.kind == SessionKind::Child {
            observed_incoming
                .metadata
                .remove("runtime.reconciled_terminal_generation");
            if let Some(marker) =
                latest.and_then(|s| s.metadata.get("runtime.reconciled_terminal_generation"))
            {
                observed_incoming.metadata.insert(
                    "runtime.reconciled_terminal_generation".into(),
                    marker.clone(),
                );
            }
        }
        if observed_incoming.kind == bamboo_domain::SessionKind::Root {
            if let Some(proof) = guards
                .root_actor
                .as_ref()
                .filter(|proof| !is_root_compaction_lease_owner(&proof.owner().fence.lease_owner))
            {
                super::root_terminal_runtime::stamp_owned_observation(
                    &mut observed_incoming,
                    proof.owner(),
                    latest.ok_or_else(|| conflict("Root writer requires its canonical runtime"))?,
                )?;
            } else {
                super::root_terminal_runtime::preserve_observation(&mut observed_incoming, latest);
            }
        }
        let incoming = &observed_incoming;
        if let Some(latest) = latest {
            if incoming.child_launch_generation() < latest.child_launch_generation() {
                return Err(conflict(
                    "Host runtime writer belongs to an older launch generation",
                ));
            }
            if latest.host_run_id() != incoming.host_run_id()
                && (latest.host_run_id().is_some() || incoming.host_run_id().is_some())
            {
                return Err(conflict("Host runtime writer belongs to a different run"));
            }
            super::super::broker_receipt::reject_replaying_published_source(latest, incoming)?;
            if latest.host_run_id().is_some()
                && super::super::child_wait_control_plane::terminal(
                    latest.last_run_status().as_deref().unwrap_or(""),
                )
                && !super::super::child_wait_control_plane::terminal(
                    incoming.last_run_status().as_deref().unwrap_or(""),
                )
                && !(incoming.last_run_status().as_deref() == Some("pending")
                    && incoming.child_launch_generation() > latest.child_launch_generation())
                && !pending_delivery(incoming)
                && !successor_startup
            {
                return Err(conflict("Host runtime writer would reopen a terminal run"));
            }
        }
        let mut candidate = observed_incoming;
        // A runtime owner may have prepared its snapshot before a concurrent
        // Host command changed the loop. Use the current sidecar while the
        // physical Session writer is held, independent of presentation revision.
        crate::session_merge::preserve_paced_loop(&mut candidate, latest);
        if let Some(previous) = latest {
            candidate.adopt_model_selection(previous);
        }
        if let Some(latest) = latest.filter(|latest| {
            latest.host_run_id().is_some() && latest.host_run_id() == candidate.host_run_id()
        }) {
            match latest.metadata.get(HOST_PRIOR_ACTIVATION) {
                Some(fence) => {
                    candidate
                        .metadata
                        .insert(HOST_PRIOR_ACTIVATION.into(), fence.clone());
                }
                None => {
                    candidate.metadata.remove(HOST_PRIOR_ACTIVATION);
                }
            }
        }
        if !candidate.host_run_matches_launch()
            && candidate.last_run_status().as_deref() != Some("pending")
        {
            // A queued generation has no new Host run to bind. Its existing
            // generation tombstone closes only that unstarted launch; retaining
            // the predecessor marker prevents its late final-save/finish from
            // becoming proof for this newer cancelled/failed launch.
            if let Some(latest) = latest {
                let same_snapshot =
                    serde_json::to_value(super::super::runtime_sidecar_snapshot(&candidate))?
                        == serde_json::to_value(latest)?;
                if candidate.kind == SessionKind::Child
                    && candidate.child_launch_generation() == latest.child_launch_generation()
                    && candidate.is_child_launch_cancelled(candidate.child_launch_generation())
                    && matches!(
                        candidate.last_run_status().as_deref(),
                        Some("cancelled" | "error" | "skipped")
                    )
                    && (latest.last_run_status().as_deref() == Some("pending") || same_snapshot)
                {
                    return Ok((candidate, previous));
                }
            }
            return Err(conflict(
                "Host runtime writer has no matching launch identity",
            ));
        }
        let observed = if candidate.host_run_id().is_some() || bound_fence.is_some() {
            self.observed_runtime_actor(&path.join(ACTOR_AUTHORITY_FILE), &candidate)
                .await
                .map_err(io::Error::other)?
        } else {
            None
        };
        if guards.root_actor.is_some() {
            super::root_terminal_runtime::validate_projection_identity(
                observed
                    .as_ref()
                    .ok_or_else(|| conflict("Root Actor authority disappeared"))?,
                latest.ok_or_else(|| conflict("Root canonical runtime disappeared"))?,
            )
            .map_err(io::Error::other)?;
        }
        if let Some(activation) = observed.and_then(|entry| entry.activation) {
            if candidate.host_run_id() != Some(activation.run_id.as_str()) {
                // A newly bound executor can checkpoint its startup before
                // begin_host_run replaces the predecessor's (or absent) marker.
                // The ordinary predecessor receives no such grant, including
                // when it retains a wait or pending completion source.
                if bound_fence == Some(&activation.fence()) {
                    return Ok((candidate, previous));
                }
                // A legacy backend claims its Actor inside execute. The exact
                // new Host binding observed this terminal predecessor under the
                // same lock; permit its startup before that claim. Any new
                // Actor fence, including a finished successor, invalidates it.
                if !activation.status.is_live()
                    && latest.is_some_and(|latest| {
                        latest.host_run_id() == candidate.host_run_id()
                            && latest
                                .metadata
                                .get(HOST_PRIOR_ACTIVATION)
                                .and_then(|raw| {
                                    serde_json::from_str::<ActorActivationFence>(raw).ok()
                                })
                                .as_ref()
                                == Some(&activation.fence())
                    })
                {
                    return Ok((candidate, previous));
                }
                if candidate.host_run_id().is_some() {
                    return Err(conflict(
                        "Host runtime writer was superseded by another activation",
                    ));
                }
            }
            if !is_root_compaction_lease_owner(&activation.lease_owner)
                && !candidate.has_runtime_wait()
                && !pending_delivery(&candidate)
                && !latest.is_some_and(|latest| {
                    activation.status == ActorActivationStatus::Succeeded
                        && latest.last_run_status().as_deref() == Some("suspended")
                        && candidate.last_run_status().as_deref() == Some("suspended")
                })
                && candidate.host_run_matches_launch()
                && candidate.last_run_status().as_deref() != Some("pending")
            {
                if let Some(status) = terminal_status(activation.status) {
                    if !candidate
                        .last_run_status()
                        .as_deref()
                        .is_some_and(|candidate| same_terminal_class(candidate, status))
                    {
                        return Err(conflict("Host outcome conflicts with committed activation"));
                    }
                }
            }
        }
        Ok((candidate, previous))
    }
}

#[cfg(test)]
#[path = "terminal_runtime_tests.rs"]
mod tests;
