//! First publication of a draft and the receipt that identifies its create call.

use bamboo_domain::{AdmissionCommit, AdmissionGate, IdleChildDraftCall};

use super::*;

const CREATE_RECEIPT: &str = "idle-child-draft.sha256";

fn cancelled() -> io::Error {
    io::Error::new(
        io::ErrorKind::Interrupted,
        "SubAgent call cancelled before idle Child draft publication",
    )
}

impl SessionStoreV2 {
    /// Both the canonical Child and its exact-create receipt become visible
    /// in one rename. An interrupted index publication can be repaired from
    /// their known physical path without minting a new Child.
    pub async fn commit_or_read_idle_child_draft(
        &self,
        call: &IdleChildDraftCall,
        initial: Option<&Session>,
        admission: &AdmissionGate,
    ) -> io::Result<Option<Session>> {
        let expected = call.parent();
        let id = call.child_id();
        let parent_id = expected.session_id.as_str();
        let root_id = match expected.kind {
            SessionKind::Root => parent_id,
            SessionKind::Child => expected.root_session_id.as_str(),
        };
        validate_session_id(id)?;
        validate_session_id(parent_id)?;
        validate_session_id(root_id)?;
        if !IdleChildDraftCall::supports_parent(expected) || id == root_id || id == parent_id {
            return Err(other_io_error(
                "idle Child draft requires its original parent",
            ));
        }
        if admission.is_cancelled() {
            return Err(cancelled());
        }
        let rel = Self::child_rel_path(root_id, id);
        let directory = self.abs_path_from_rel(&rel);
        if initial.is_none() {
            match fs::symlink_metadata(&directory).await {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error),
                Ok(_) => {}
            }
        }
        let root_dir = self.sessions_dir.join(root_id);
        let parent_dir = match expected.kind {
            SessionKind::Root => root_dir.clone(),
            SessionKind::Child => root_dir.join("children").join(parent_id),
        };
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        // Authoritative nested writes take the direct ancestor before the
        // Child and the tree. Keep those physical guards through publication.
        let parent_writer = self.acquire_session_maintenance_lock(parent_id).await?;
        let child_writer = self.acquire_session_maintenance_lock(id).await?;
        let parent = self
            .load_session_from_dir_strict_view(&parent_dir, parent_id, expected.kind, root_id, true)
            .await?
            .filter(|parent| call.matches_parent(parent))
            .ok_or_else(|| other_io_error("idle Child draft parent changed"))?;
        let guards = Arc::new((parent_writer, child_writer, task, lifecycle));
        match fs::symlink_metadata(&directory).await {
            Ok(metadata) => {
                if !metadata.is_dir()
                    || fs::read_to_string(directory.join(CREATE_RECEIPT))
                        .await
                        .as_deref()
                        .ok()
                        != Some(call.request_sha256())
                {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "idle Child draft call conflicts with an existing child or different input",
                    ));
                }
                let tree = if parent.kind == SessionKind::Child {
                    Some(self.lock_idle_child_draft_tree(&parent, root_id).await?)
                } else {
                    None
                };
                let child = self
                    .load_session_from_dir_strict(&directory, id, SessionKind::Child, root_id)
                    .await?
                    .filter(|child| {
                        child.parent_session_id.as_deref() == Some(parent.id.as_str())
                            && child.parent_created_at == Some(parent.created_at)
                            && child.project_id_meta() == parent.project_id_meta()
                            && parent.spawn_depth.checked_add(1) == Some(child.spawn_depth)
                    })
                    .ok_or_else(|| {
                        other_io_error("idle Child draft receipt has no matching canonical Child")
                    })?;
                // Reconfirm the name after a previous writer's interrupted
                // directory sync, before returning a reconciled receipt.
                sync_parent_directory_entry(&directory).await?;
                drop(tree);
                self.project_idle_child_draft(&child, rel, &directory, guards)
                    .await?;
                Ok(Some(child))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some(child) = initial else {
                    return Ok(None);
                };
                if self
                    .recorded_resident_idle_assignment_target(call)
                    .await?
                    .is_some()
                {
                    return Err(io::Error::new(io::ErrorKind::WouldBlock,
                        "the original call is bound to an existing resident; retry the original call"));
                }
                if admission.is_cancelled() {
                    return Err(cancelled());
                }
                if child.id != id
                    || child.kind != SessionKind::Child
                    || child.root_session_id != root_id
                    || child.parent_session_id.as_deref() != Some(parent.id.as_str())
                    || child.parent_created_at != Some(parent.created_at)
                    || child.project_id_meta() != parent.project_id_meta()
                    || parent.spawn_depth.checked_add(1) != Some(child.spawn_depth)
                {
                    return Err(other_io_error("idle Child draft does not match its parent"));
                }
                reject_incompatible_session_write(child)?;
                self.validate_authority_for_save(child).await?;
                self.validate_root_context_for_full_save(child).await?;
                self.validate_child_project_for_write(child, true, None)
                    .await?;
                self.reject_regressing_runtime_task(child).await?;
                let main = compact_main::serialize_main(child)?;
                let runtime = serde_json::to_vec_pretty(&runtime_sidecar_snapshot(child))?;
                let staging = self
                    .bamboo_home_dir
                    .join(format!(".idle-child-draft-{}", Uuid::new_v4()));
                fs::create_dir(&staging).await?;

                let result = async {
                    fs::create_dir(staging.join("attachments")).await?;
                    durable_atomic_write(&staging.join("session.json"), &main).await?;
                    durable_atomic_write(&staging.join(RUNTIME_SIDECAR_FILE), &runtime).await?;
                    session_metadata::write_initial(&staging, child).await?;
                    durable_atomic_write(
                        &staging.join(CREATE_RECEIPT),
                        call.request_sha256().as_bytes(),
                    )
                    .await?;
                    durable_atomic_write(
                        &staging.join(SEARCH_INDEX_REVISION_FILE),
                        Uuid::new_v4().to_string().as_bytes(),
                    )
                    .await?;
                    #[cfg(any(test, feature = "test-utils"))]
                    self.maybe_pause_full_save_at_main(id, false).await;
                    #[cfg(feature = "test-utils")]
                    self.check_full_save_fault(id, false)?;
                    if admission.is_cancelled() {
                        return Err(cancelled());
                    }
                    let tree = self.lock_idle_child_draft_tree(&parent, root_id).await?;
                    let root = if parent.kind == SessionKind::Child {
                        Some(self.canonical_actor_tree_root(root_id).await?)
                    } else {
                        None
                    };
                    let ownership = Arc::new((tree, guards.clone()));
                    self.check_child_birth(child, &ownership).await?;
                    let children = root_dir.join("children");
                    match fs::symlink_metadata(&children).await {
                        Ok(metadata) if metadata.is_dir() => {}
                        Ok(_) => return Err(other_io_error("Child collection is not a directory")),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            fs::create_dir(&children).await?;
                            sync_parent_directory_entry(&children).await?;
                        }
                        Err(error) => return Err(error),
                    }
                    // Publish the revision before the visible tree change,
                    // as with the ordinary writer. A cancelled rename can
                    // leave a gap, while readers never miss a Child birth.
                    self.bump_actor_tree_revision(root.as_ref().unwrap_or(&parent))
                        .await?;
                    let from = staging.clone();
                    let to = directory.clone();
                    let gate = admission.clone();
                    owned_filesystem_job(&ownership, move || {
                        // A successful rename consumes the gate even when the
                        // following sync fails. Reconfirm it on exact retry.
                        match gate.commit(|| {
                            atomic_rename_blocking(&from, &to)?;
                            Ok::<_, io::Error>(
                                sync_parent_directory_entry_blocking(&to)
                                    .and_then(|()| sync_parent_directory_entry_blocking(&from)),
                            )
                        })? {
                            AdmissionCommit::Committed(sync) => sync,
                            AdmissionCommit::Cancelled => Err(cancelled()),
                            AdmissionCommit::AlreadyCommitted => {
                                Err(other_io_error("idle Child draft gate was already used"))
                            }
                        }
                    })
                    .await?;
                    drop(ownership);
                    #[cfg(any(test, feature = "test-utils"))]
                    self.maybe_pause_full_save_at_main(id, true).await;
                    #[cfg(feature = "test-utils")]
                    self.check_full_save_fault(id, true)?;
                    self.project_idle_child_draft(child, rel, &directory, guards)
                        .await
                }
                .await;
                if result.is_err() && !admission.is_committed() {
                    if let Err(error) = fs::remove_dir_all(&staging).await {
                        tracing::warn!(child_session_id = id, %error, "idle Child draft staging cleanup failed");
                    }
                }
                result.map(|()| Some(child.clone()))
            }
            Err(error) => Err(error),
        }
    }

    async fn lock_idle_child_draft_tree(
        &self,
        parent: &Session,
        root_id: &str,
    ) -> io::Result<ActorTreeWriteGuard> {
        let tree = self.acquire_actor_tree_write_guard(root_id).await?;
        if parent.kind == SessionKind::Child {
            let invalid = |error| {
                other_io_error(format!("idle Child draft parent lineage changed ({error})"))
            };
            let actor = bamboo_domain::ActorSession::from_session(parent).map_err(invalid)?;
            self.validate_actor_control_lineage(&actor)
                .await
                .map_err(invalid)?;
        }
        Ok(tree)
    }

    pub(super) async fn project_idle_child_draft(
        &self,
        child: &Session,
        rel: String,
        directory: &Path,
        guards: Arc<dyn Send + Sync>,
    ) -> io::Result<()> {
        self.repair_index_from_authoritative_session(child, rel, guards.clone())
            .await?;
        if let Some(revision) = self.search_source_revision(&child.id).await? {
            self.search_index_queue.enqueue_upsert(
                child,
                directory.join(SEARCH_INDEX_REVISION_FILE),
                revision,
            );
        }
        self.publish_recent_history(&directory.join("session.json"), child)
            .await;
        drop(guards);
        Ok(())
    }
}
