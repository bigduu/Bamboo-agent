//! Canonical current-user resolution. No ACL population or target mutation.

use std::collections::BTreeSet;
use std::fs as disk;

use super::*;
use bamboo_domain::{
    ActorDirectoryError, HostScopeSessionObservation, SupervisorCurrentUserPage,
    SupervisorCurrentUserScope, SupervisorCurrentUserTarget, MAX_SUPERVISOR_DIRECTORY_PAGE,
};

pub(in crate::v2) const DIRECTORY_CANDIDATE_BATCH: usize = 64;
const DIRECTORY_ROOT_LIMIT: usize = 4096;

enum CurrentUserView {
    OrdinaryTarget,
    LocalPeer,
}

#[derive(Debug)]
pub(in crate::v2) struct DirectorySnapshot {
    generation: i64,
    roots: Vec<Arc<DirectoryRootCandidates>>,
    local_ids: Vec<String>,
}

impl DirectorySnapshot {
    pub(in crate::v2) fn scan_through(&self, last_catalog_id: Option<String>) -> String {
        last_catalog_id
            .max(self.local_ids.last().cloned())
            .unwrap_or_default()
    }

    fn root(&self, id: &str) -> Option<&Arc<DirectoryRootCandidates>> {
        self.roots
            .binary_search_by(|root| root.observed.id.as_str().cmp(id))
            .ok()
            .map(|index| &self.roots[index])
    }
}

#[derive(Debug)]
struct DirectoryRoot {
    id: String,
    children_stamp: Option<(SystemTime, u64)>,
    tree_revision: Option<Vec<u8>>,
}

#[derive(Debug)]
struct DirectoryRootCandidates {
    observed: DirectoryRoot,
    committed: Vec<String>,
    pending: Vec<String>,
}

impl DirectoryRootCandidates {
    fn same_directory(&self, root: &DirectoryRoot) -> bool {
        self.observed.id == root.id && self.observed.children_stamp == root.children_stamp
    }

    fn is_current(&self, root: &DirectoryRoot) -> bool {
        self.same_directory(root)
            && (self.pending.is_empty() || self.observed.tree_revision == root.tree_revision)
    }

    fn inspect(&mut self, children: &Path, id: String) -> io::Result<()> {
        // A present Main is checked by canonical selection. A failed save
        // before Main only leaves a name that a later save may complete.
        match disk::symlink_metadata(children.join(&id).join("session.json")) {
            Ok(_) => self.committed.push(id),
            Err(error) if error.kind() == io::ErrorKind::NotFound => self.pending.push(id),
            Err(error) => return Err(error),
        }
        Ok(())
    }
}

fn directory_roots(sessions: &Path) -> io::Result<Vec<DirectoryRoot>> {
    if !disk::symlink_metadata(sessions)?.is_dir() {
        return Err(other_io_error(
            "canonical session tree is not a real directory",
        ));
    }
    let mut roots = Vec::new();
    for entry in disk::read_dir(sessions)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_symlink() {
            return Err(denied("canonical Session directory cannot be a symlink"));
        }
        if !kind.is_dir() {
            continue;
        }
        let id = entry
            .file_name()
            .into_string()
            .map_err(|_| invalid("invalid canonical Root directory name"))?;
        validate_session_id(&id)?;
        if roots.len() == DIRECTORY_ROOT_LIMIT {
            return Err(invalid(
                "canonical Supervisor directory scan budget exceeded",
            ));
        }
        let children_stamp = match disk::symlink_metadata(entry.path().join("children")) {
            Ok(metadata) if metadata.is_dir() => Some((metadata.modified()?, metadata.len())),
            Ok(_) => {
                return Err(other_io_error(
                    "canonical session tree is not a real directory",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        // The normal writer advances this revision before publishing Main,
        // including a retry in a Child directory that already existed.
        let path = entry.path().join(ACTOR_TREE_REVISION_FILE);
        let tree_revision = match disk::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() && metadata.len() <= 4096 => Some(disk::read(path)?),
            Ok(_) => None,
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        roots.push(DirectoryRoot {
            id,
            children_stamp,
            tree_revision,
        });
    }
    roots.sort_unstable_by(|left, right| left.id.cmp(&right.id));
    Ok(roots)
}

fn unindexed_directory_children(
    children: &Path,
    root: DirectoryRoot,
    indexed: &HashSet<String>,
) -> io::Result<DirectoryRootCandidates> {
    let mut candidate = DirectoryRootCandidates {
        observed: root,
        committed: Vec::new(),
        pending: Vec::new(),
    };
    for entry in disk::read_dir(children)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let id = entry
            .file_name()
            .into_string()
            .map_err(|_| other_io_error("invalid canonical Child directory name"))?;
        validate_session_id(&id)?;
        if !indexed.contains(&id) {
            candidate.inspect(children, id)?;
        }
    }
    Ok(candidate)
}

pub(crate) struct CurrentUserTargetGuard {
    pub(crate) lock_wait: SessionLockWait,
    pub(crate) source: Session,
    pub(crate) target: Session,
    pub(crate) inbox_dir: PathBuf,
    pub(crate) reference: SupervisorCurrentUserTarget,
    pub(crate) _authority: super::super::host_session_scope::HostScopedSessionGuards,
    // Drop the physical locks before the namespace publication fence.
    pub(crate) _send_scope: Option<super::super::host_session_scope::CurrentUserSendScope>,
}

struct CurrentUserPeerGuards {
    source: Session,
    target_root: String,
    _authority: super::super::host_session_scope::HostScopedSessionGuards,
    _absence: crate::host_session_scope::HostSessionScopeAbsence,
}

pub(crate) struct ProjectPeerDeliveryGuard {
    pub(crate) inbox_dir: PathBuf,
    pub(crate) target: Session,
    _authority: CurrentUserPeerGuards,
    receipt_only: bool,
}

impl ProjectPeerDeliveryGuard {
    pub(crate) fn is_manager_followup(&self) -> bool {
        self._authority._authority.project_proof.is_some()
    }

    pub(crate) fn worker_blocker(&self) -> Option<&'static str> {
        if self.receipt_only {
            return Some("stale_target");
        }
        bamboo_domain::session::inbox::ProjectWorkerInstruction::admission_blocker(&self.target)
    }

    pub(crate) fn retain_manager(
        &mut self,
        proof: &dyn bamboo_domain::ProjectWorkerFollowupProof,
    ) -> io::Result<()> {
        // The owned Inbox job retains the Project lease along with the two
        // Session lifetimes, even if the requesting tool future is dropped.
        self._authority._authority.project_proof =
            Some(proof.retain(&self._authority.source, &self.target)?);
        self.receipt_only = proof.receipt_only();
        Ok(())
    }
}

impl SessionStoreV2 {
    /// Run a synchronous Host Root-control effect while retaining the original
    /// Supervisor, target, ancestry and never-installed finite-scope fences.
    /// The caller must be the original executing observation; neither it nor
    /// `target` is a grant. Finite Host scopes do not currently confer a cancel
    /// right, so an installed or previously revoked scope fails closed.
    ///
    /// The effect is moved into an owned blocking job with the guards: dropping
    /// the async caller cannot release authority before an already-started
    /// signal. The callback receives the canonical Workspace path while its
    /// guard is held; it must not await or reenter Session storage.
    pub async fn with_unscoped_supervisor_root_control<T, F>(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &SupervisorReference,
        target: &SupervisorCurrentUserTarget,
        effect: F,
    ) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Option<&str>) -> io::Result<T> + Send + 'static,
    {
        let authority = self
            .lock_unscoped_supervisor_root(caller, supervisor, target)
            .await?;
        tokio::task::spawn_blocking(move || {
            let workspace_path = authority.target.workspace_path_meta();
            let result = effect(workspace_path.as_deref());
            // Keep the physical locks alive for the complete blocking effect.
            drop(authority);
            result
        })
        .await
        .map_err(|error| io::Error::other(format!("Root control job failed: {error}")))?
    }

    /// Read both canonical Main sessions under the original Supervisor,
    /// target and finite-scope fences. The callback must not reenter storage.
    pub async fn with_unscoped_supervisor_root_state<T, F>(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &SupervisorReference,
        target: &SupervisorCurrentUserTarget,
        effect: F,
    ) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Session, &Session) -> io::Result<T> + Send + 'static,
    {
        let (authority, source, current) = self
            .lock_supervisor_approval(caller, supervisor, target)
            .await?;
        tokio::task::spawn_blocking(move || {
            let result = effect(&source, &current);
            drop(authority);
            result
        })
        .await
        .map_err(|error| io::Error::other(format!("Root approval job failed: {error}")))?
    }

    pub(crate) async fn lock_supervisor_approval(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &SupervisorReference,
        target: &SupervisorCurrentUserTarget,
    ) -> io::Result<(CurrentUserTargetGuard, Session, Session)> {
        let authority = self
            .lock_unscoped_supervisor_root(caller, supervisor, target)
            .await?;
        let source = self
            .peer_delivery_session(&caller.session_id, &caller.session_id)
            .await?;
        let current = self
            .peer_delivery_session(&target.session_id, &target.session_id)
            .await?;
        if !caller.matches_session(&source) || !target.matches(&current) {
            return Err(denied("Managed approval authority changed"));
        }
        Ok((authority, source, current))
    }

    pub(crate) async fn lock_unscoped_supervisor_root(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        supervisor: &SupervisorReference,
        target: &SupervisorCurrentUserTarget,
    ) -> io::Result<CurrentUserTargetGuard> {
        if caller.session_id != supervisor.session_id
            || caller.authority_identity
                != (SessionAuthorityIdentity::Supervisor {
                    incarnation_id: supervisor.incarnation_id,
                })
            || target.kind != SessionKind::Root
            || target.session_id == caller.session_id
        {
            return Err(denied("invalid Supervisor Root control identity"));
        }
        // Acquire publication before lifecycle/Task/Session/tree locks, as for
        // the existing unscoped Host delivery boundary.
        let scope = self
            .host_scope_registry
            .retain_never_installed(&caller.session_id)
            .await?;
        let mut authority = self
            .lock_current_user_target(supervisor, &target.session_id)
            .await?;
        if !caller.matches_session(&authority.source) || *target != authority.reference {
            return Err(denied("Supervisor caller or Root target changed"));
        }
        authority._send_scope = Some(
            super::host_session_scope::CurrentUserSendScope::NeverInstalled { _absence: scope },
        );
        Ok(authority)
    }

    pub(crate) async fn current_user_supervisor_scope(
        &self,
        reference: &SupervisorReference,
    ) -> io::Result<SupervisorCurrentUserScope> {
        reference_is_valid(reference)?;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        let _sessions = self.management_session_locks(None).await?;
        let current = self.management_supervisor_locked(reference).await?;
        Ok(current_user_scope(reference, &current))
    }

    async fn current_user_target_source(
        &self,
        target_id: &str,
        wait: SessionLockWait,
    ) -> io::Result<Option<(Session, HostScopeSessionObservation)>> {
        target_id_is_valid(target_id)?;
        self.current_user_source(target_id, wait, CurrentUserView::OrdinaryTarget)
            .await
    }

    /// Select canonical lock locations for messaging. The Supervisor can be a
    /// peer, but is still excluded from managed targets and ordinary history.
    /// Recheck these observations under the final retained lock set.
    pub(in crate::v2) async fn current_user_peer_source(
        &self,
        target_id: &str,
        wait: SessionLockWait,
    ) -> io::Result<Option<(Session, HostScopeSessionObservation)>> {
        validate_session_id(target_id)?;
        self.current_user_source(target_id, wait, CurrentUserView::LocalPeer)
            .await
    }

    pub(in crate::v2) fn local_peer_origin(session: &Session) -> bool {
        !session
            .metadata
            .contains_key(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY)
    }

    async fn current_user_source(
        &self,
        target_id: &str,
        wait: SessionLockWait,
        view: CurrentUserView,
    ) -> io::Result<Option<(Session, HostScopeSessionObservation)>> {
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        let _target = match wait {
            SessionLockWait::Wait => self.acquire_session_maintenance_lock(target_id).await?,
            SessionLockWait::Try => self.try_acquire_session_maintenance_lock(target_id).await?,
        };
        let (relative, _) = self
            .actor_authority_location(target_id)
            .await
            .map_err(io::Error::other)?;
        let (_, root_id) = Self::copy_source_identity_from_rel(target_id, &relative)?;
        let root = self
            .load_root_authority_unchecked(&root_id)
            .await?
            .ok_or_else(|| denied("canonical target Root authority is unavailable"))?;
        // Connect chat descendants need not carry the external-origin marker.
        // Exclude their whole tree without breaking an unrelated directory page.
        if matches!(view, CurrentUserView::LocalPeer) && !Self::local_peer_origin(&root) {
            return Ok(None);
        }
        let target = self
            .peer_delivery_control_session(target_id, &root_id)
            .await?;
        if matches!(view, CurrentUserView::LocalPeer) && !Self::local_peer_origin(&target) {
            return Ok(None);
        }
        let actor = bamboo_domain::ActorSession::from_session(&target)
            .map_err(|error| denied(&error.to_string()))?;
        if target_id == DEFAULT_SUPERVISOR_SESSION_ID {
            if target.supervisor_incarnation_id().is_none() {
                return Err(denied("invalid Supervisor peer identity"));
            }
        } else if !target.authority_identity.is_ordinary() {
            return Err(denied("current-user target must be an ordinary Session"));
        }
        // Pre-schema children predate ancestor birth proofs: no `parent_created_at`
        // and no actor-authority record, so strict lineage validation can never
        // succeed. They carry no usable managed-target authority, so exclude them
        // from the directory rather than failing the whole page (#2424).
        if target.kind == bamboo_domain::SessionKind::Child && target.parent_created_at.is_none() {
            return Ok(None);
        }
        // A removed or replaced intermediate Child can leave a persisted
        // descendant. It cannot be contacted, but unrelated peers remain
        // reachable. Preserve actual storage failures and management errors.
        let ancestors = match self.validate_actor_control_lineage(&actor).await {
            Ok(ancestors) => ancestors,
            Err(ActorDirectoryError::NotFound(_) | ActorDirectoryError::InvalidIdentity)
                if matches!(view, CurrentUserView::LocalPeer) =>
            {
                return Ok(None)
            }
            Err(error) => return Err(other_io_error(error.to_string())),
        };
        let observation = HostScopeSessionObservation::capture(&target, ancestors)
            .map_err(|error| denied(&error.to_string()))?;
        Ok(Some((target, observation)))
    }

    pub(in crate::v2) async fn current_user_peer_session(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<Session> {
        let authority = self.lock_current_user_peer(caller, target_id).await?;
        self.peer_delivery_session(target_id, &authority.target_root)
            .await
    }

    async fn lock_current_user_peer(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<CurrentUserPeerGuards> {
        if !caller.is_ordinary_root() {
            return Err(denied(
                "current-user peer history requires an ordinary Root",
            ));
        }
        let scope = self
            .host_scope_registry
            .retain_never_installed(&caller.session_id)
            .await?;
        let wait = SessionLockWait::Wait;
        let (source, source_observation) = self
            .current_user_target_source(&caller.session_id, wait)
            .await?
            .ok_or_else(|| denied("current-user history caller is unavailable"))?;
        validate_peer_history_caller(caller, &source)?;
        let (_, target) = self
            .current_user_target_source(target_id, wait)
            .await?
            .ok_or_else(|| denied("current-user history target is unavailable"))?;
        let target_root = target.identity.root_session_id.clone();
        let (guards, [current, _]) = self
            .lock_host_scope_control_observations(&[source_observation, target], wait)
            .await?;
        for root_id in [&caller.root_session_id, &target_root] {
            self.load_root_authority_unchecked(root_id)
                .await?
                .ok_or_else(|| denied("current-user history Root is unavailable"))?;
        }
        validate_peer_history_caller(caller, &current)?;
        Ok(CurrentUserPeerGuards {
            source: current,
            target_root,
            _authority: guards,
            _absence: scope,
        })
    }

    /// Keep both Root guards and the Project binding for a return notice.
    /// Reverse only the physical address. This is never a Worker instruction.
    pub(crate) async fn lock_project_manager_notice(
        &self,
        manager: &bamboo_domain::SessionCallerReference,
        worker: &str,
        proof: &dyn bamboo_domain::ProjectWorkerFollowupProof,
    ) -> io::Result<ProjectPeerDeliveryGuard> {
        let mut guard = self.lock_same_project_root_peer(manager, worker).await?;
        guard.retain_manager(proof)?;
        if guard.receipt_only {
            return Err(denied("stale Manager notice"));
        }
        guard.inbox_dir = self
            .abs_path_from_rel(&Self::root_rel_path(&manager.session_id))
            .join("inbox");
        Ok(guard)
    }

    pub(crate) async fn lock_same_project_root_peer(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        target_id: &str,
    ) -> io::Result<ProjectPeerDeliveryGuard> {
        if caller.session_id == target_id {
            return Err(denied("Project peer requires a distinct Root"));
        }
        let authority = self.lock_current_user_peer(caller, target_id).await?;
        let target = self
            .peer_delivery_control_session(target_id, &authority.target_root)
            .await?;
        super::super::host_session_scope::validate_project_root_peer_pair(
            &authority.source,
            &target,
        )?;
        let inbox_dir = self
            .abs_path_from_rel(&Self::root_rel_path(target_id))
            .join("inbox");
        Ok(ProjectPeerDeliveryGuard {
            receipt_only: false,
            inbox_dir,
            target,
            _authority: authority,
        })
    }

    pub(crate) async fn lock_current_user_target(
        &self,
        reference: &SupervisorReference,
        target_id: &str,
    ) -> io::Result<CurrentUserTargetGuard> {
        self.lock_current_user_target_with_wait(reference, target_id, super::SessionLockWait::Wait)
            .await
    }

    pub(crate) async fn try_lock_current_user_target(
        &self,
        reference: &SupervisorReference,
        target_id: &str,
    ) -> io::Result<CurrentUserTargetGuard> {
        self.lock_current_user_target_with_wait(reference, target_id, super::SessionLockWait::Try)
            .await
    }

    async fn lock_current_user_target_with_wait(
        &self,
        reference: &SupervisorReference,
        target_id: &str,
        wait: super::SessionLockWait,
    ) -> io::Result<CurrentUserTargetGuard> {
        reference_is_valid(reference)?;
        target_id_is_valid(target_id)?;
        let proof = self
            .load_root_authority(&reference.session_id)
            .await?
            .ok_or_else(|| denied("canonical Supervisor is unavailable"))?;
        if proof.supervisor_incarnation_id() != Some(reference.incarnation_id) {
            return Err(denied("Supervisor current-user incarnation changed"));
        }
        // Compatible legacy pairs can have different optional session_version
        // values in Main and the control sidecar. Capture the same full merged
        // representation that the final guard compares, after checking proof;
        // never rewrite either file merely to normalize an observation.
        let source = self
            .peer_delivery_control_session(&reference.session_id, &reference.session_id)
            .await?;
        if source.created_at != proof.created_at
            || source.authority_identity != proof.authority_identity
        {
            return Err(denied("Supervisor proof and full source lifetime changed"));
        }
        let caller = HostScopeSessionObservation::capture(&source, vec![])
            .map_err(|error| denied(&error.to_string()))?;
        let (_, target) = self
            .current_user_target_source(target_id, wait)
            .await?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "current-user target has no usable actor authority",
                )
            })?;
        let (authority, [source, current]) = self
            .lock_host_scope_control_observations(&[caller, target.clone()], wait)
            .await?;
        // Re-read protected proof while the same source/target/ancestry guards
        // are held. Copying serialized observations never creates authority.
        let proof = self.management_supervisor_locked(reference).await?;
        if source.created_at != proof.created_at
            || source.authority_identity != proof.authority_identity
        {
            return Err(denied("Supervisor proof and full source lifetime changed"));
        }
        self.load_root_authority_unchecked(&target.identity.root_session_id)
            .await?
            .ok_or_else(|| denied("canonical target Root authority changed"))?;
        target
            .check_session(&current)
            .map_err(|error| denied(&error.to_string()))?;
        let reference =
            SupervisorCurrentUserTarget::capture_with_ancestors(&current, &target.ancestors)
                .map_err(denied)?;
        let relative = if current.kind == SessionKind::Root {
            Self::root_rel_path(target_id)
        } else {
            Self::child_rel_path(&current.root_session_id, target_id)
        };
        Ok(CurrentUserTargetGuard {
            lock_wait: wait,
            source,
            target: current,
            inbox_dir: self.abs_path_from_rel(&relative).join("inbox"),
            reference,
            _authority: authority,
            _send_scope: None,
        })
    }

    pub(crate) async fn current_user_supervisor_target(
        &self,
        reference: &SupervisorReference,
        target_id: &str,
    ) -> io::Result<Option<SupervisorCurrentUserTarget>> {
        let guard = match self.lock_current_user_target(reference, target_id).await {
            Ok(guard) => guard,
            // A removed target or a pre-schema Child is absent from the page.
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some(guard.reference.clone()))
    }

    pub(crate) async fn current_user_supervisor_link(
        &self,
        reference: &SupervisorReference,
        target_id: &str,
    ) -> io::Result<SupervisorLinkObservation> {
        let guard = self.lock_current_user_target(reference, target_id).await?;
        Ok(current_user_link(reference, &guard.source, target_id))
    }

    pub(crate) async fn current_user_supervisor_history(
        &self,
        reference: &SupervisorReference,
        target_id: &str,
    ) -> io::Result<Session> {
        let guard = self.lock_current_user_target(reference, target_id).await?;
        self.peer_delivery_session(target_id, &guard.target.root_session_id)
            .await
    }

    pub(crate) async fn current_user_supervisor_context(
        &self,
        reference: &SupervisorReference,
        target_id: &str,
    ) -> io::Result<(Session, SupervisorLinkObservation)> {
        let guard = self.lock_current_user_target(reference, target_id).await?;
        let mut target = guard.target.clone();
        target.messages.clear();
        Ok((
            target,
            current_user_link(reference, &guard.source, target_id),
        ))
    }

    async fn current_user_directory_roots(&self) -> io::Result<Vec<DirectoryRoot>> {
        let sessions = self.sessions_dir.clone();
        tokio::task::spawn_blocking(move || directory_roots(&sessions))
            .await
            .map_err(io::Error::other)?
    }

    pub(in crate::v2) async fn current_user_directory_snapshot(
        &self,
    ) -> io::Result<(Arc<DirectorySnapshot>, Option<String>)> {
        let mut snapshot = self.current_user_directory.lock().await;
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let roots = self.current_user_directory_roots().await?;
        let (generation, last_id) = self.session_list_index.ordered_id_bounds().await?;
        let previous = snapshot
            .as_ref()
            .filter(|current| current.generation == generation);
        if let Some(previous) = previous.filter(|previous| {
            previous.roots.len() == roots.len()
                && previous
                    .roots
                    .iter()
                    .zip(&roots)
                    .all(|(cached, root)| cached.is_current(root))
        }) {
            return Ok((previous.clone(), last_id));
        }

        let mut catalog_ids: Option<Arc<HashSet<String>>> = None;
        let mut candidates = Vec::with_capacity(roots.len());
        for root in roots {
            let cached = previous.and_then(|snapshot| snapshot.root(&root.id));
            if let Some(cached) = cached.filter(|cached| cached.is_current(&root)) {
                candidates.push(cached.clone());
                continue;
            }
            if root.children_stamp.is_none() {
                candidates.push(Arc::new(DirectoryRootCandidates {
                    observed: root,
                    committed: Vec::new(),
                    pending: Vec::new(),
                }));
                continue;
            }
            let children = self.sessions_dir.join(&root.id).join("children");
            let cache = cached
                .filter(|cached| cached.same_directory(&root))
                .cloned();
            // A Child can commit Main before it reaches the catalog. Use the
            // writer's existing Root lock only for a cache miss or for known
            // incomplete paths. An ordinary Actor update cannot rescan an
            // unchanged directory.
            let scan = if let Some(cache) = cache {
                let tree = self.acquire_actor_tree_write_guard(&root.id).await?;
                tokio::task::spawn_blocking(move || {
                    let _tree = tree;
                    let mut candidate = DirectoryRootCandidates {
                        observed: root,
                        committed: cache.committed.clone(),
                        pending: Vec::new(),
                    };
                    for id in &cache.pending {
                        candidate.inspect(&children, id.clone())?;
                    }
                    Ok(candidate)
                })
            } else {
                let indexed = match &catalog_ids {
                    Some(indexed) => indexed.clone(),
                    None => {
                        let indexed = Arc::new(self.session_list_index.location_ids().await?);
                        catalog_ids = Some(indexed.clone());
                        indexed
                    }
                };
                let tree = self.acquire_actor_tree_write_guard(&root.id).await?;
                tokio::task::spawn_blocking(move || {
                    let _tree = tree;
                    unindexed_directory_children(&children, root, &indexed)
                })
            };
            let refreshed = scan.await.map_err(io::Error::other)??;
            candidates.push(Arc::new(refreshed));
        }
        let ids: BTreeSet<_> = candidates
            .iter()
            .flat_map(|root| {
                std::iter::once(root.observed.id.clone()).chain(root.committed.iter().cloned())
            })
            .collect();
        let current = Arc::new(DirectorySnapshot {
            generation,
            roots: candidates,
            local_ids: ids.into_iter().collect(),
        });
        *snapshot = Some(current.clone());
        Ok((current, last_id))
    }

    async fn current_user_project_candidate(&self, id: &str, query: &str) -> io::Result<bool> {
        let _lifecycle = self.lock_session_lifecycle_shared().await?;
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        let _session = self.acquire_session_maintenance_lock(id).await?;
        let (relative, _) = self
            .actor_authority_location(id)
            .await
            .map_err(io::Error::other)?;
        let raw = match crate::v2::joint_runtime::read(
            self.abs_path_from_rel(&relative).join(RUNTIME_SIDECAR_FILE),
        )
        .await
        {
            Ok(raw) => raw,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // A legacy Child may have only canonical Main. Reuse its strict
                // control view; Root runtime/proof and Child lifetime checks
                // remain intact, and messages are never decoded for a query.
                let (_, root_id) = Self::copy_source_identity_from_rel(id, &relative)?;
                let candidate = self.peer_delivery_control_session(id, &root_id).await?;
                return Ok(candidate
                    .project_id_meta()
                    .is_some_and(|project| project.to_lowercase().contains(query)));
            }
            Err(error) => return Err(error),
        };
        #[derive(Deserialize, Default)]
        struct Project {
            #[serde(default)]
            project_id: Option<String>,
        }
        #[derive(Deserialize)]
        struct Candidate {
            #[serde(default)]
            metadata: Project,
            #[serde(default)]
            runtime_metadata: Option<Project>,
        }
        let candidate: Candidate =
            serde_json::from_slice(&raw).map_err(|error| other_io_error(error.to_string()))?;
        Ok(candidate
            .runtime_metadata
            .and_then(|m| m.project_id)
            .or(candidate.metadata.project_id)
            .is_some_and(|project| project.to_lowercase().contains(query)))
    }

    async fn current_user_paged_directory_target(
        &self,
        reference: &SupervisorReference,
        id: &str,
        query: Option<&str>,
    ) -> io::Result<Option<SupervisorCurrentUserTarget>> {
        let project_query = query.filter(|query| !id.to_lowercase().contains(*query));
        if let Some(query) = project_query {
            if !self.current_user_project_candidate(id, query).await? {
                return Ok(None);
            }
        }
        let Some(target) = self.current_user_supervisor_target(reference, id).await? else {
            return Ok(None);
        };
        if project_query.is_some_and(|query| {
            !target
                .project_id
                .as_ref()
                .is_some_and(|project| project.as_str().to_lowercase().contains(query))
        }) {
            return Ok(None);
        }
        Ok(Some(target))
    }

    /// Merge the durable index and Sessions committed before indexing. These
    /// IDs only select candidates. Each caller applies its own authority.
    pub(in crate::v2) async fn directory_candidates(
        &self,
        snapshot: &DirectorySnapshot,
        after: &str,
    ) -> io::Result<Vec<String>> {
        let mut ids = self
            .session_list_index
            .ordered_ids_after(after, DIRECTORY_CANDIDATE_BATCH)
            .await?;
        let next_local = snapshot
            .local_ids
            .partition_point(|id| id.as_str() <= after);
        ids.extend(
            snapshot.local_ids[next_local..]
                .iter()
                .take(DIRECTORY_CANDIDATE_BATCH)
                .cloned(),
        );
        ids.sort_unstable();
        ids.dedup();
        ids.truncate(DIRECTORY_CANDIDATE_BATCH);
        Ok(ids)
    }

    pub(crate) async fn current_user_supervisor_page(
        &self,
        reference: &SupervisorReference,
        query: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> io::Result<SupervisorCurrentUserPage> {
        if !(1..=MAX_SUPERVISOR_DIRECTORY_PAGE).contains(&limit)
            || query.is_some_and(|query| query.len() > 128)
        {
            return Err(invalid("invalid current-user directory bounds"));
        }
        if let Some(after) = after {
            validate_supervisor_target_id(after).map_err(invalid)?;
        }
        let scope = self.current_user_supervisor_scope(reference).await?;
        let query = query
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .map(str::to_lowercase);
        let (snapshot, last_catalog_id) = self.current_user_directory_snapshot().await?;
        let mut scan_after = after.unwrap_or_default().to_owned();
        // Keep the scan's upper key fixed while other Stores publish new IDs.
        let scan_through = snapshot.scan_through(last_catalog_id);
        let mut targets = Vec::with_capacity(limit + 1);
        'scan: while scan_after < scan_through {
            let ids = self.directory_candidates(&snapshot, &scan_after).await?;
            let Some(last) = ids.last() else {
                break;
            };
            scan_after.clone_from(last);
            let end = ids.len() < DIRECTORY_CANDIDATE_BATCH;
            for id in ids {
                if id > scan_through {
                    break 'scan;
                }
                if id == DEFAULT_SUPERVISOR_SESSION_ID {
                    continue;
                }
                match self
                    .current_user_paged_directory_target(reference, &id, query.as_deref())
                    .await
                {
                    Ok(Some(target)) => targets.push(target),
                    Ok(None) => continue,
                    Err(error)
                        if error
                            .get_ref()
                            .and_then(|source| source.downcast_ref::<ActorDirectoryError>())
                            .is_some_and(|source| {
                                matches!(source, ActorDirectoryError::NotFound(missing) if missing == &id)
                            })
                            && snapshot.root(&id).is_none() =>
                    {
                        // A catalog-only candidate can disappear between pages.
                        continue;
                    }
                    Err(error) => return Err(error),
                }
                if targets.len() > limit {
                    break 'scan;
                }
            }
            if end {
                break;
            }
        }
        if self.current_user_supervisor_scope(reference).await? != scope {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Supervisor directory caller changed",
            ));
        }
        let next_after = (targets.len() > limit).then(|| targets[limit - 1].session_id.clone());
        targets.truncate(limit);
        Ok(SupervisorCurrentUserPage {
            scope,
            targets,
            next_after,
        })
    }
}

fn validate_peer_history_caller(
    caller: &bamboo_domain::SessionCallerReference,
    source: &Session,
) -> io::Result<()> {
    if !caller.matches_session(source) {
        return Err(denied("current-user history caller changed"));
    }
    if source
        .metadata
        .contains_key(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY)
    {
        return Err(denied(
            "current-user peer history is unavailable to a Connect chat",
        ));
    }
    Ok(())
}

fn current_user_scope(
    reference: &SupervisorReference,
    session: &Session,
) -> SupervisorCurrentUserScope {
    SupervisorCurrentUserScope {
        supervisor: reference.clone(),
        created_at: session.created_at,
        orchestration_revision: session
            .supervisor_orchestration_revision()
            .expect("canonical Supervisor was checked"),
        legacy_state_revision: session
            .supervisor_management
            .as_ref()
            .map_or(0, |s| s.revision),
    }
}

fn current_user_link(
    reference: &SupervisorReference,
    source: &Session,
    target_id: &str,
) -> SupervisorLinkObservation {
    let state = source.supervisor_management.as_ref();
    SupervisorLinkObservation {
        supervisor: reference.clone(),
        state_revision: state.map_or(0, |s| s.revision),
        target_session_id: target_id.to_owned(),
        link: state.and_then(|s| s.links.get(target_id)).cloned(),
        authorized: true,
    }
}

#[cfg(test)]
mod observed_history_guard_tests {
    use super::*;
    use bamboo_domain::{Message, Storage};
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn directory_reuses_membership_after_an_unrelated_actor_tree_update() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let active = Session::new("active-directory-root", "model");
        let other = Session::new("other-directory-root", "model");
        store.save_session(&active).await?;
        store.save_session(&other).await?;
        let mut child = Session::new_child_of("indexed-directory-child", &active, "model", "Child");
        store.save_session(&child).await?;
        let pending = store
            .sessions_dir
            .join(&other.id)
            .join("children/pending-child");
        fs::create_dir(pending).await?;
        let (first, _) = store.current_user_directory_snapshot().await?;
        assert_eq!(first.root(&other.id).unwrap().pending, ["pending-child"]);
        let revision = store
            .sessions_dir
            .join(&active.id)
            .join(ACTOR_TREE_REVISION_FILE);
        let before = fs::read(&revision).await?;

        child.title = "Renamed in the active Root".into();
        child.title_version += 1;
        child.metadata_version += 1;
        store.save_session(&child).await?;
        assert_ne!(before, fs::read(revision).await?);
        let (next, _) = store.current_user_directory_snapshot().await?;
        assert!(Arc::ptr_eq(&first, &next));
        Ok(())
    }

    #[tokio::test]
    async fn observed_history_guard_fences_same_id_recreation_until_snapshot_finishes(
    ) -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = Arc::new(SessionStoreV2::new(home.path().to_path_buf()).await?);
        let supervisor: SupervisorReference = (&store
            .get_or_create_default_supervisor("synthetic-model")
            .await?)
            .into();
        let mut original = Session::new("observed-history-root", "synthetic-model");
        original.add_message(Message::user("synthetic original"));
        store.save_session(&original).await?;

        // This is the exact guard retained by the public observed-session port.
        let guard = store
            .lock_current_user_target(&supervisor, &original.id)
            .await?;
        let old_observation = guard.reference.clone();
        let writer_store = Arc::clone(&store);
        let target_id = original.id.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let mut writer = tokio::spawn(async move {
            let _ = started.send(());
            assert!(writer_store.delete_session(&target_id).await?);
            let mut replacement = writer_store
                .recreate_root_session(&target_id, "synthetic-model")
                .await?;
            replacement.add_message(Message::user("synthetic replacement"));
            writer_store.save_session(&replacement).await?;
            Ok::<_, io::Error>(replacement)
        });
        ready.await.map_err(io::Error::other)?;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut writer)
                .await
                .is_err(),
            "recreation must wait while the observed history guard is held"
        );
        let guarded = store
            .peer_delivery_session(&original.id, &guard.target.root_session_id)
            .await?;
        assert_eq!(guarded.created_at, old_observation.created_at);
        assert_eq!(guarded.messages[0].content, "synthetic original");
        drop(guard);

        let replacement = writer.await.map_err(io::Error::other)??;
        let (history, new_observation) = store
            .load_supervisor_current_user_observed_session(&supervisor, &original.id)
            .await?;
        assert_ne!(new_observation.created_at, old_observation.created_at);
        assert_eq!(history.created_at, replacement.created_at);
        assert_eq!(history.created_at, new_observation.created_at);
        assert_eq!(history.messages[0].content, "synthetic replacement");
        Ok(())
    }
    #[tokio::test]
    async fn bound_history_rejects_stale_target() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let supervisor: SupervisorReference = (&store
            .get_or_create_default_supervisor("synthetic-model")
            .await?)
            .into();
        let mut original = Session::new("bound-history-checks", "synthetic-model");
        original.add_message(Message::user("synthetic durable"));
        store.save_session(&original).await?;
        let expected = store
            .inspect_supervisor_current_user_target(&supervisor, &original.id)
            .await?;
        let mut stale = expected.clone();
        stale.metadata_version += 1;
        let error = store
            .load_supervisor_current_user_bound_history(&supervisor, &stale)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        let (history, observed) = store
            .load_supervisor_current_user_bound_history(&supervisor, &expected)
            .await?;
        assert_eq!(observed, expected);
        assert_eq!(history.messages[0].content, "synthetic durable");
        Ok(())
    }
}
