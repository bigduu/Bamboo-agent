//! Child-wait mutations share the canonical physical Session writer boundary.
//! They own wait/control fields, never transcript or Actor execution authority.

use super::*;
use bamboo_domain::{
    AgentRuntimeState, ChildWaitPolicy, RootActorRuntimePublisher, WaitingForChildrenState,
};

pub(crate) fn runtime(session: &Session) -> AgentRuntimeState {
    session
        .agent_runtime_state
        .clone()
        .or_else(|| {
            session
                .metadata
                .get("agent.runtime.state")
                .and_then(|raw| serde_json::from_str(raw).ok())
        })
        .unwrap_or_else(|| AgentRuntimeState::new(format!("{}-child-wait", session.id)))
}

pub(crate) fn write_runtime(session: &mut Session, state: AgentRuntimeState) -> io::Result<()> {
    session.metadata.insert(
        "agent.runtime.state".into(),
        serde_json::to_string(&state).map_err(|error| other_io_error(error.to_string()))?,
    );
    session.agent_runtime_state = Some(state);
    Ok(())
}

pub(crate) fn validate_incarnation(expected: &Session, latest: &Session) -> io::Result<()> {
    reject_conversation_generation_change(expected, latest)?;
    if expected.id != latest.id
        || expected.created_at != latest.created_at
        || expected.kind != latest.kind
        || expected.parent_session_id != latest.parent_session_id
        || expected.root_session_id != latest.root_session_id
        || expected.authority_identity != latest.authority_identity
        || expected.spawn_depth != latest.spawn_depth
        || expected.project_id_meta() != latest.project_id_meta()
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            bamboo_domain::SessionAuthorityConflict(
                "child wait Session incarnation changed".into(),
            ),
        ));
    }
    Ok(())
}

pub(crate) fn validate_delivery_child(
    parent: &Session,
    child: Option<&Session>,
    attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
) -> io::Result<()> {
    if child.is_some_and(|child| {
        child.parent_session_id.as_deref() == Some(parent.id.as_str())
            && child.created_at == attempt.child_created_at
    }) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::WouldBlock,
        "Child Inbox wait target changed",
    ))
}

pub(crate) fn terminal(status: &str) -> bool {
    matches!(
        status,
        "completed" | "error" | "timeout" | "cancelled" | "skipped"
    )
}

pub(crate) fn is_observation(expected: &Session, updated: &Session) -> bool {
    runtime(expected) == runtime(updated)
        && ["runtime.suspend_reason", "guardian.state"]
            .iter()
            .all(|key| expected.metadata.get(*key) == updated.metadata.get(*key))
        && expected
            .messages
            .iter()
            .map(|message| &message.id)
            .eq(updated.messages.iter().map(|message| &message.id))
}

pub(crate) fn register_pending(
    latest: &mut Session,
    pending: Vec<(String, Option<String>)>,
    policy: ChildWaitPolicy,
    explicit_wait: bool,
    delivery: Option<&bamboo_domain::ChildDeliveryWaitAttempt>,
) -> io::Result<()> {
    let mut state = runtime(latest);
    let mut wait = state
        .waiting_for_children
        .take()
        .unwrap_or_else(|| WaitingForChildrenState::for_children(Vec::new(), policy, Utc::now()));
    // Pre-launch arms add children to the live wait. Only an explicit wait
    // chooses a new release condition for a group that already exists.
    if explicit_wait {
        wait.wait_for = policy;
    }
    for (id, tag) in pending {
        wait.register_child(id, tag, delivery);
    }
    wait.child_session_ids.sort();
    wait.child_session_ids.dedup();
    state.waiting_for_children = Some(wait);
    write_runtime(latest, state)?;
    latest.metadata.insert(
        "runtime.suspend_reason".into(),
        "waiting_for_children".into(),
    );
    latest.updated_at = Utc::now();
    Ok(())
}

pub(crate) fn apply_transition(
    latest: &mut Session,
    expected: &Session,
    updated: &Session,
    runtime_only: bool,
) -> io::Result<()> {
    let mut state = runtime(latest);
    let before = runtime(expected);
    let desired = runtime(updated);
    state.waiting_for_children = desired.waiting_for_children;
    // A partial Guardian outcome can update only its verdict while another
    // activation opens the parent's reasoning gate. Apply the coordinator's
    // actual changes, rather than restoring its older runner snapshot.
    if desired.status != before.status {
        state.status = desired.status;
    }
    if desired.suspension != before.suspension {
        state.suspension = desired.suspension;
    }
    write_runtime(latest, state)?;
    for key in ["runtime.suspend_reason", "guardian.state"] {
        if updated.metadata.get(key) != expected.metadata.get(key) {
            match updated.metadata.get(key) {
                Some(value) => {
                    latest.metadata.insert(key.into(), value.clone());
                }
                None => {
                    latest.metadata.remove(key);
                }
            }
        }
    }
    latest.updated_at = Utc::now();
    if !runtime_only {
        // IDs in the common prefix are already known. Track the remaining
        // candidates without building an index of the entire transcript.
        let common_prefix = |messages: &[Message]| {
            expected
                .messages
                .iter()
                .zip(messages)
                .take_while(|(old, new)| old.id == new.id)
                .count()
        };
        let candidates = &updated.messages[common_prefix(&updated.messages)..];
        let mut new_ids: HashSet<_> = candidates
            .iter()
            .map(|message| message.id.as_str())
            .collect();
        if !new_ids.is_empty() {
            // The durable prefix shared with expected is already covered.
            let durable_tail = &latest.messages[common_prefix(&latest.messages)..];
            for message in expected.messages.iter().chain(durable_tail) {
                new_ids.remove(message.id.as_str());
            }
            latest.messages.extend(
                candidates
                    .iter()
                    .filter(|message| new_ids.remove(message.id.as_str()))
                    .cloned(),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod incremental_wait_tests {
    use super::*;
    use bamboo_domain::{AgentStatusState, SuspensionState};

    #[tokio::test]
    async fn runtime_only_child_wait_registration_and_clear_update_the_index() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let first = SessionStoreV2::new(temp.path().into()).await?;
        let parent = Session::new("runtime-only-parent", "model");
        first.save_session(&parent).await?;
        let main_path = first
            .sessions_root_dir()
            .join(&parent.id)
            .join("session.json");
        let original_main = fs::read(&main_path).await?;
        let second = SessionStoreV2::new(temp.path().into()).await?;

        let (registered, count) = first
            .register_child_wait(
                &parent,
                &[("child".into(), Some("wait-call".into()))],
                ChildWaitPolicy::All,
                false,
                Arc::new(|_| {}),
            )
            .await?;
        assert_eq!(count, 1);
        assert_eq!(
            runtime(&first.load_session(&parent.id).await?.unwrap())
                .waiting_for_children
                .unwrap()
                .child_session_ids,
            ["child"]
        );
        assert!(
            first
                .get_index_entry(&parent.id)
                .await
                .unwrap()
                .waiting_for_children
        );
        // This writer opened before registration and its cached row still says no wait.
        assert!(
            !second
                .get_index_entry(&parent.id)
                .await
                .unwrap()
                .waiting_for_children
        );

        let mut updated = registered.clone();
        let mut state = runtime(&updated);
        state.waiting_for_children = None;
        write_runtime(&mut updated, state)?;
        assert!(
            second
                .compare_exchange_child_wait(&registered, &mut updated, true, Arc::new(|_| {}))
                .await?
        );
        assert!(runtime(&second.load_session(&parent.id).await?.unwrap())
            .waiting_for_children
            .is_none());
        let reopened = SessionStoreV2::new(temp.path().into()).await?;
        assert!(
            !reopened
                .get_index_entry(&parent.id)
                .await
                .unwrap()
                .waiting_for_children
        );
        assert_eq!(fs::read(main_path).await?, original_main);
        Ok(())
    }

    #[tokio::test]
    async fn full_child_wait_preserves_durable_messages_and_new_result_order() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let store = SessionStoreV2::new(temp.path().into()).await?;

        for reordered in [false, true] {
            let first = Message::user("existing input");
            let second = Message::assistant("existing answer", None);
            let concurrent = Message::user("committed while waiting");
            let first_result = Message::assistant("first Child result", None);
            let second_result = Message::assistant("second Child result", None);

            let mut expected = Session::new(format!("full-child-wait-{reordered}"), "model");
            expected.messages = vec![first.clone(), second.clone()];
            store.save_session(&expected).await?;

            let mut latest = expected.clone();
            latest.messages.push(concurrent.clone());
            store.save_session(&latest).await?;

            let mut updated = expected.clone();
            if reordered {
                updated.messages.swap(0, 1);
            }
            let mut stale_concurrent = concurrent.clone();
            stale_concurrent.content = "stale copy of the concurrent message".into();
            let mut duplicate_result = first_result.clone();
            duplicate_result.content = "duplicate Child result".into();
            updated.messages.extend([
                stale_concurrent,
                first_result.clone(),
                duplicate_result,
                second_result.clone(),
            ]);

            assert!(
                store
                    .compare_exchange_child_wait(&expected, &mut updated, false, Arc::new(|_| {}))
                    .await?
            );

            let wanted =
                serde_json::to_value([first, second, concurrent, first_result, second_result])?;
            assert_eq!(serde_json::to_value(&updated.messages)?, wanted);
            let durable = store.load_session(&expected.id).await?.unwrap();
            assert_eq!(serde_json::to_value(&durable.messages)?, wanted);
        }
        Ok(())
    }

    #[tokio::test]
    async fn partial_guardian_verdict_preserves_concurrently_activated_parent() {
        let temp = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::new(temp.path().into()).await.unwrap();
        let mut expected = Session::new("partial-guardian-parent", "model");
        let mut state = AgentRuntimeState::new("waiting-run");
        state.status = AgentStatusState::Suspended;
        let original = WaitingForChildrenState::for_children(
            vec!["guardian".into(), "slow-child".into()],
            ChildWaitPolicy::All,
            Utc::now(),
        );
        state.waiting_for_children = Some(original.clone());
        state.suspension = Some(SuspensionState {
            reason: "waiting_for_children".into(),
            suspended_at: Utc::now(),
            resumable: true,
            hook_point: Some("ChildCompletion".into()),
        });
        write_runtime(&mut expected, state).unwrap();
        store.save_session(&expected).await.unwrap();

        let mut activated = expected.clone();
        let mut running = runtime(&activated);
        running.run_id = "new-parent-owner".into();
        running.status = AgentStatusState::Running;
        running.suspension = None;
        write_runtime(&mut activated, running).unwrap();
        store.save_session(&activated).await.unwrap();

        let mut verdict = expected.clone();
        verdict
            .metadata
            .insert("guardian.state".into(), "approved".into());
        assert!(store
            .compare_exchange_child_wait(&expected, &mut verdict, true, Arc::new(|_| {}),)
            .await
            .unwrap());
        let saved = store.load_session(&expected.id).await.unwrap().unwrap();
        let state = runtime(&saved);
        assert_eq!(state.run_id, "new-parent-owner");
        assert_eq!(state.status, AgentStatusState::Running);
        assert!(state.suspension.is_none());
        assert_eq!(state.waiting_for_children, Some(original));
        assert_eq!(
            saved.metadata.get("guardian.state").map(String::as_str),
            Some("approved")
        );
    }
}

impl SessionStoreV2 {
    /// Test-only barrier after fresh status reads while registration retains
    /// the physical parent writer. No production build exposes this hook.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn pause_child_wait_registration_after_status_read(
        &self,
    ) -> (Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>) {
        let entered = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Barrier::new(2));
        *self.child_wait_registration_pause.lock().unwrap() =
            Some((entered.clone(), release.clone()));
        (entered, release)
    }

    async fn child_wait_guards(&self, id: &str) -> io::Result<Arc<DefaultWriterGuards>> {
        validate_session_id(id)?;
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session = self
            .acquire_session_write_lock(id, SaveKind::Runtime)
            .await?;
        Ok(DefaultWriterGuards::shared(lifecycle, task, session))
    }

    /// Read the canonical owned child path without an instance index. Check
    /// durable linkage before loading any full transcript.
    pub(super) async fn load_child_wait_session(
        &self,
        parent: &Session,
        id: &str,
        full: bool,
    ) -> io::Result<Option<Session>> {
        validate_session_id(id)?;
        let root = if parent.kind == SessionKind::Root {
            &parent.id
        } else {
            &parent.root_session_id
        };
        validate_session_id(&parent.id)?;
        validate_session_id(root)?;
        let directory = self.abs_path_from_rel(&Self::child_rel_path(root, id));
        let read_main = || async {
            match Self::load_session_main_at(&directory.join("session.json")).await {
                Ok((main, _)) => Ok(Some(main)),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
            }
        };
        let runtime = directory.join(RUNTIME_SIDECAR_FILE);
        let (main, side) = if full {
            // The raw sidecar is paired with this exact Main. Resolving it
            // against a separate Main first could mix two assignments.
            let Some(main) = read_main().await? else {
                return Ok(None);
            };
            let side = Self::read_runtime_sidecar_boxed_at(&runtime, id)
                .await?
                .map(|side| *side);
            (Some(main), side)
        } else if let Some(side) = Self::read_runtime_sidecar_at(&runtime, id).await? {
            (None, Some(side))
        } else {
            // Legacy Child Main remains authoritative when its optional
            // sidecar is missing or unreadable.
            (read_main().await?, None)
        };
        let Some(observed) = side.as_ref().or(main.as_ref()) else {
            return Ok(None);
        };
        if observed.id != id
            || observed.kind != SessionKind::Child
            || observed.parent_session_id.as_deref() != Some(&parent.id)
            || observed.root_session_id != *root
            || !self.session_lifetime_is_live(observed).await?
        {
            return Ok(None);
        }
        let Some(main) = main else {
            return Ok(side);
        };
        if let Some(side) = side.as_ref() {
            if main.id != side.id
                || main.created_at != side.created_at
                || main.parent_session_id != side.parent_session_id
                || main.root_session_id != side.root_session_id
                || main.kind != side.kind
                || main.spawn_depth != side.spawn_depth
                || !super::resident_idle_assignment::views_match(&main, side)
            {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    bamboo_domain::SessionAuthorityConflict(
                        "child wait canonical pair changed".into(),
                    ),
                ));
            }
        }
        supervisor::validate_overlay(&main, side.as_ref())?;
        self.validate_root_tool_authority_overlay(id, &main, side.as_ref())
            .await?;
        Ok(Some(if full {
            overlay_runtime_sidecar(main, side)
        } else {
            runtime_sidecar_snapshot(&main)
        }))
    }

    // Check identity, observer policy and terminality against one fresh
    // control plane while holding the parent writer. Never reuse this result
    // for transcript delivery or for a later wait registration.
    async fn observe_wait_target(
        &self,
        parent: &Session,
        id: &str,
        check_terminal: bool,
        delivery: Option<&bamboo_domain::ChildDeliveryWaitAttempt>,
    ) -> io::Result<Option<String>> {
        if !check_terminal && delivery.is_none() && parent.supervisor_management.is_none() {
            return Ok(None);
        }
        let child = self.load_child_wait_session(parent, id, false).await?;
        if let Some(attempt) = delivery {
            validate_delivery_child(parent, child.as_ref(), attempt)?;
        }
        if let (Some(state), Some(child)) = (&parent.supervisor_management, child.as_ref()) {
            if state.classifies_observer(parent, child) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "an Observer cannot become a foreground child wait",
                ));
            }
        }
        // At pre-enqueue registration the preceding run is irrelevant.
        Ok(child
            .filter(|_| check_terminal)
            .and_then(|child| child.last_run_status())
            .filter(|status| terminal(status)))
    }

    async fn publish_child_wait(
        &self,
        guards: &Arc<DefaultWriterGuards>,
        committed: &Session,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        let snapshot = committed.clone();
        Self::default_writer_job(guards, move || {
            publish(&snapshot);
            Ok(())
        })
        .await
    }

    pub(super) async fn register_child_wait(
        &self,
        expected: &Session,
        batch: &[(String, Option<String>)],
        policy: ChildWaitPolicy,
        check_terminal: bool,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<(Session, usize)> {
        self.register_child_wait_with_delivery(
            expected,
            batch,
            policy,
            check_terminal,
            None,
            publish,
        )
        .await
    }

    pub(super) async fn register_child_wait_with_delivery(
        &self,
        expected: &Session,
        batch: &[(String, Option<String>)],
        policy: ChildWaitPolicy,
        check_terminal: bool,
        delivery: Option<&bamboo_domain::ChildDeliveryWaitAttempt>,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<(Session, usize)> {
        let started = Instant::now();
        let guards = self.child_wait_guards(&expected.id).await?;
        let mut latest = self
            .load_runtime_control_plane_unchecked(&expected.id)
            .await?
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "child wait parent disappeared")
            })?;
        validate_incarnation(expected, &latest)?;
        let mut pending = Vec::new();
        let mut satisfied = false;
        // Paired readers have independent sidecars. Bound concurrency to two,
        // keep input order, and preserve sequential observations of repeats.
        for pair in batch.chunks(2) {
            let observe = |index: usize| {
                self.observe_wait_target(&latest, &pair[index].0, check_terminal, delivery)
            };
            let states = match pair {
                [a, b]
                    if a.0 != b.0
                        && check_terminal
                        && delivery.is_none()
                        && latest.supervisor_management.is_none() =>
                {
                    let (first, second) = tokio::join!(observe(0), observe(1));
                    [first?, second?]
                }
                [_, _] => [observe(0).await?, observe(1).await?],
                [_] => [observe(0).await?, None],
                _ => unreachable!("chunks are nonempty"),
            };
            for (entry, status) in pair.iter().zip(states) {
                match status {
                    Some(status) => {
                        satisfied |= policy == ChildWaitPolicy::Any
                            || (policy == ChildWaitPolicy::FirstError
                                && matches!(status.as_str(), "error" | "timeout" | "cancelled"));
                    }
                    None => pending.push(entry.clone()),
                }
            }
        }
        #[cfg(any(test, feature = "test-utils"))]
        {
            let pause = self.child_wait_registration_pause.lock().unwrap().take();
            if let Some((entered, release)) = pause {
                entered.wait().await;
                release.wait().await;
            }
        }
        if satisfied || pending.is_empty() {
            self.publish_child_wait(&guards, &latest, publish).await?;
            return Ok((latest, 0));
        }
        let count = pending.len();
        register_pending(&mut latest, pending, policy, check_terminal, delivery)?;
        let rel = Self::default_writer_rel_path(&latest)?;
        self.save_runtime_state_after_lock(&latest, &rel, started, &guards, None, None)
            .await?;
        self.publish_child_wait(&guards, &latest, publish).await?;
        Ok((latest, count))
    }

    pub(super) async fn expire_root_child_wait(
        &self,
        expected: &Session,
        committed: &bamboo_domain::CommittedChildWaitExpiry,
        inbox: &dyn bamboo_domain::SessionInboxPort,
        now: DateTime<Utc>,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<bool> {
        use crate::session_inbox::FileSessionInbox;

        let inbox = inbox
            .as_any()
            .and_then(|any| any.downcast_ref::<FileSessionInbox>())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "Root child wait expiry requires the concrete Inbox",
                )
            })?;
        let started = Instant::now();
        let mut guards = self.child_wait_guards(&expected.id).await?;
        let Some(mut latest) = self.load_session_unlocked(&expected.id).await? else {
            return Ok(false);
        };
        validate_incarnation(expected, &latest)?;
        let expiry = &committed.expiry;
        let receipt = committed.receipt();
        let mut state = runtime(&latest);
        if latest.kind != SessionKind::Root
            || !latest.authority_identity.is_ordinary()
            || latest.metadata.contains_key("ticket.runtime.dispatch.v1")
            || latest.has_pending_question()
            || latest
                .metadata
                .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
            || latest.last_run_status().as_deref() != Some("suspended")
            || state.has_background_wait()
            || latest
                .metadata
                .get("runtime.suspend_reason")
                .is_some_and(|reason| reason != "waiting_for_children")
            || state
                .suspension
                .as_ref()
                .is_some_and(|suspension| suspension.reason != "waiting_for_children")
            || state
                .plan_mode
                .as_ref()
                .is_some_and(|plan| plan.status == bamboo_domain::PlanModeStatus::AwaitingApproval)
            || state.run_id != expiry.run_id
            || state.waiting_for_children.as_ref() != Some(&expiry.wait)
            || !expiry.matches_lifetime(&latest)
            || !expiry.is_due(now)
            || self
                .child_wait_expiry_activation_id(&latest, &state.run_id)
                .await?
                .as_deref()
                != Some(expiry.actor_activation_id.as_str())
        {
            return Ok(false);
        }
        let envelope = expiry.envelope(&latest.id)?;
        let Some(filesystem) = inbox
            .retain_staged_child_wait_expiry(
                &self.sessions_dir,
                &envelope,
                &receipt,
                guards.physical.clone(),
            )
            .await
            .map_err(io::Error::other)?
        else {
            return Ok(false);
        };
        // Keep the staged receipt protected through the blocking runtime write.
        Arc::get_mut(&mut guards)
            .expect("new child wait guards are private")
            ._input_filesystem = Some(filesystem);

        state.waiting_for_children = None;
        state.status = bamboo_domain::AgentStatusState::Idle;
        state.suspension = None;
        write_runtime(&mut latest, state)?;
        latest.metadata.remove("runtime.suspend_reason");
        latest.metadata.insert(
            bamboo_domain::CHILD_WAIT_EXPIRY_RECEIPT_KEY.into(),
            serde_json::to_string(committed)?,
        );
        latest.updated_at = now;
        let rel = Self::default_writer_rel_path(&latest)?;
        self.save_runtime_state_after_lock(&latest, &rel, started, &guards, None, None)
            .await?;
        self.publish_child_wait(&guards, &latest, publish).await?;
        Ok(true)
    }

    pub(super) async fn compare_exchange_child_wait(
        &self,
        expected: &Session,
        updated: &mut Session,
        runtime_only: bool,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<bool> {
        let started = Instant::now();
        let guards = self.child_wait_guards(&expected.id).await?;
        let latest = if runtime_only {
            self.load_runtime_control_plane_unchecked(&expected.id)
                .await?
        } else {
            self.load_session_unlocked(&expected.id).await?
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "child wait parent disappeared"))?;
        validate_incarnation(expected, &latest)?;
        validate_incarnation(expected, updated)?;
        let state = runtime(&latest);
        if state.waiting_for_children != runtime(expected).waiting_for_children {
            return Ok(false);
        }
        if is_observation(expected, updated) {
            *updated = latest;
            return Ok(true);
        }
        let mut committed = latest;
        apply_transition(&mut committed, expected, updated, runtime_only)?;
        if runtime_only {
            let rel = Self::default_writer_rel_path(&committed)?;
            self.save_runtime_state_after_lock(&committed, &rel, started, &guards, None, None)
                .await?;
        } else {
            self.save_session_after_lock(&committed, started, &guards, None)
                .await?;
        }
        self.publish_child_wait(&guards, &committed, publish)
            .await?;
        *updated = committed;
        Ok(true)
    }
}
