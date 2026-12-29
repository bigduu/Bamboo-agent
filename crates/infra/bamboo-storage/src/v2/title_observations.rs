//! Presentation commits advance existing Root and Actor observations.
//! All reads/preflight and publication use the caller's existing Root tree
//! writer scope. No descendant Session lock, ensure_actor, marker or repair.

use super::*;
use bamboo_domain::{
    normalize_session_category, ActorDirectoryEntry, ActorSession, SessionAuthorityConflict,
    SESSION_CATEGORY_METADATA_KEY,
};

fn conflict(message: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        SessionAuthorityConflict(message.into()),
    )
}

fn normalized(session: &Session) -> Session {
    let mut session = session.clone();
    if session.kind == SessionKind::Root && session.root_session_id.is_empty() {
        session.root_session_id = session.id.clone();
    }
    session
}

fn value(session: &Session) -> io::Result<serde_json::Value> {
    serde_json::to_value(normalized(session)).map_err(|e| other_io_error(e.to_string()))
}

/// A complete canonical comparison, not a metadata-version permission grant.
fn validate_presentation_change(
    previous: &Session,
    incoming: &Session,
    mutation: SessionPresentationMutation,
) -> io::Result<()> {
    let mut comparison = incoming.clone();
    match mutation {
        SessionPresentationMutation::Title => {
            comparison.title = previous.title.clone();
            comparison.title_generated = previous.title_generated;
            comparison.title_version = previous.title_version;
            if previous.title_version.checked_add(1) != Some(incoming.title_version) {
                return Err(conflict("title commit requires exactly one title revision"));
            }
        }
        SessionPresentationMutation::Pinned => {
            comparison.pinned = previous.pinned;
            if previous.pinned == incoming.pinned {
                return Err(conflict("pinned commit requires a changed pinned value"));
            }
        }
        SessionPresentationMutation::Category => {
            let previous_category = previous.metadata.get(SESSION_CATEGORY_METADATA_KEY);
            let incoming_category = incoming.metadata.get(SESSION_CATEGORY_METADATA_KEY);
            if previous.kind != SessionKind::Root
                || previous_category == incoming_category
                || incoming_category.is_some_and(|name| {
                    !normalize_session_category(name).is_ok_and(|trimmed| trimmed == name.as_str())
                })
            {
                return Err(conflict(
                    "category commit requires a changed, valid Root category",
                ));
            }
            if let Some(name) = previous_category {
                comparison
                    .metadata
                    .insert(SESSION_CATEGORY_METADATA_KEY.into(), name.clone());
            } else {
                comparison.metadata.remove(SESSION_CATEGORY_METADATA_KEY);
            }
        }
    }
    comparison.metadata_version = previous.metadata_version;
    comparison.updated_at = previous.updated_at;
    if value(previous)? != value(&comparison)? {
        return Err(conflict(
            "canonical non-presentation Session fields changed before metadata commit",
        ));
    }
    if previous.metadata_version.checked_add(1) != Some(incoming.metadata_version) {
        return Err(conflict(
            "presentation commit requires exactly one metadata revision",
        ));
    }
    Ok(())
}

async fn regular_bytes(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::symlink_metadata(path).await {
        Ok(meta) if meta.file_type().is_file() => fs::read(path).await.map(Some),
        Ok(_) => Err(conflict("title observation source is not a regular file")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

impl SessionStoreV2 {
    async fn title_canonical_session(&self, session: &Session) -> io::Result<Session> {
        let rel = Self::default_writer_rel_path(session)?;
        let root = if session.kind == SessionKind::Root {
            &session.id
        } else {
            &session.root_session_id
        };
        self.load_session_from_dir_strict(
            &self.abs_path_from_rel(&rel),
            &session.id,
            session.kind,
            root,
        )
        .await?
        .ok_or_else(|| conflict("canonical title Session is missing"))
    }

    // Offline Supervisor import does not participate in ordinary Host writer
    // locks. Keep that separate persistence path outside this repair.
    async fn ordinary_title_tree(&self, current: &Session) -> io::Result<bool> {
        if current.kind == SessionKind::Root {
            return Ok(current.authority_identity.is_ordinary());
        }
        let root = &current.root_session_id;
        Ok(self
            .load_session_from_dir_strict(
                &self.sessions_dir.join(root),
                root,
                SessionKind::Root,
                root,
            )
            .await?
            .is_some_and(|root| root.authority_identity.is_ordinary()))
    }

    /// Enumerate canonical placements rather than a rebuildable index. The
    /// shared lifecycle/Task and Root tree guards exclude supported Host
    /// creation/deletion and all ordinary Directory and Session publishers.
    async fn title_observation_rows(
        &self,
        root: &str,
    ) -> io::Result<Vec<(PathBuf, ActorDirectoryEntry)>> {
        validate_session_id(root)?;
        let root_dir = self.sessions_dir.join(root);
        let mut directories = vec![root_dir.clone()];
        let children = root_dir.join("children");
        match fs::symlink_metadata(&children).await {
            Ok(meta) if meta.file_type().is_dir() => {
                let mut entries = fs::read_dir(&children).await?;
                while let Some(entry) = entries.next_entry().await? {
                    if !entry.file_type().await?.is_dir() {
                        return Err(conflict(
                            "title observation Child placement is not a directory",
                        ));
                    }
                    directories.push(entry.path());
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
            Ok(_) => {
                return Err(conflict(
                    "title observation children placement is not a directory",
                ))
            }
        }
        directories.sort();
        let mut rows = Vec::new();
        for directory in directories {
            let path = directory.join("actor-authority.json");
            let record = regular_bytes(&path).await?;
            let marker = regular_bytes(&directory.join("actor-authority.initialized.json")).await?;
            let (record, marker) = match (record, marker) {
                (None, None) => continue,
                (Some(record), Some(marker)) => (record, marker),
                _ => {
                    return Err(conflict(
                        "title observation has an incomplete initialized Actor",
                    ))
                }
            };
            let id = directory
                .file_name()
                .and_then(|id| id.to_str())
                .ok_or_else(|| conflict("invalid title observation Actor path"))?;
            // The Directory resolver checks regular placement and rejects
            // duplicate physical Sessions with the same id across Roots.
            let (rel, canonical_path) = self
                .actor_authority_location(id)
                .await
                .map_err(|e| conflict(&e.to_string()))?;
            if canonical_path != path {
                return Err(conflict(
                    "title observation is not at its canonical placement",
                ));
            }
            let (kind, expected_root) = Self::copy_source_identity_from_rel(id, &rel)?;
            if expected_root != root {
                return Err(conflict("title observation Root mismatch"));
            }
            let current = self
                .load_session_from_dir_strict(&directory, id, kind, root)
                .await?
                .ok_or_else(|| conflict("title observation Session is missing"))?;
            let mut expected =
                ActorSession::from_session(&current).map_err(|e| conflict(&e.to_string()))?;
            let project = expected
                .project_id
                .as_deref()
                .map(str::parse::<ProjectId>)
                .transpose()
                .map_err(|_| conflict("invalid title observation Project"))?;
            actor_directory::validate_census_witnesses(
                &record,
                &marker,
                &current,
                project.as_ref(),
            )?;
            let row: ActorDirectoryEntry = serde_json::from_slice(&record)
                .map_err(|_| conflict("invalid title observation Actor row"))?;
            expected.ancestor_observations = self
                .validate_actor_lineage_with_record(&expected, Some(&row.actor))
                .await
                .map_err(|e| conflict(&e.to_string()))?;
            if row.actor.project_id != current.project_id_meta()
                || row.actor.observed_metadata_version != current.metadata_version
                || row.actor.ancestor_observations != expected.ancestor_observations
            {
                return Err(conflict("title observation is stale"));
            }
            rows.push((path, row));
        }
        Ok(rows)
    }

    pub(super) async fn prepare_presentation_observations(
        &self,
        incoming: &mut Session,
        mutation: SessionPresentationMutation,
    ) -> io::Result<Option<Vec<(PathBuf, Vec<u8>)>>> {
        let previous = self.title_canonical_session(incoming).await?;
        if !self.ordinary_title_tree(&previous).await? {
            return Ok(None);
        }
        validate_presentation_change(&previous, incoming, mutation)?;
        let mut writes = Vec::new();
        // Validate the complete initialized set before serializing any write.
        for (path, mut row) in self
            .title_observation_rows(&previous.root_session_id)
            .await?
        {
            let mut changed = false;
            if row.actor.actor_id == previous.id {
                // The whole presentation-only change and current Actor set
                // were validated above, under the same physical tree guards.
                Self::advance_root_metadata_observation(&previous, incoming, &row)?;
                row.actor.observed_metadata_version = incoming.metadata_version;
                changed = true;
            }
            for ancestor in &mut row.actor.ancestor_observations {
                if ancestor.actor_id == previous.id {
                    // Full prior birth/lineage/version equality was required above.
                    ancestor.metadata_version = incoming.metadata_version;
                    changed = true;
                }
            }
            if changed {
                row.revision = row
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| conflict("title observation row revision overflow"))?;
                row.validate().map_err(|e| conflict(&e.to_string()))?;
                let bytes =
                    serde_json::to_vec_pretty(&row).map_err(|e| other_io_error(e.to_string()))?;
                writes.push((path, bytes));
            }
        }
        Ok(Some(writes))
    }

    pub(super) async fn publish_presentation_indexes(
        &self,
        session: &Session,
        rel_path: String,
        guards: &Arc<DefaultWriterGuards>,
        pin: bool,
    ) -> io::Result<()> {
        if pin {
            self.pending_pin_indexes
                .insert(session.id.clone(), session.created_at);
        }
        // The presentation and its observations have committed. A failed
        // search marker must not leave the live session list on the old pin.
        let directory = self.abs_path_from_rel(&rel_path);
        let publication = self
            .publish_default_search_revision(&directory, guards)
            .await;
        if !pin && publication.is_err() {
            return publication.map(|_| ());
        }
        self.upsert_index_from_session_inner(session, rel_path, false, None, Some(guards.clone()))
            .await?;
        let (path, revision) = publication?;
        self.search_index_queue
            .enqueue_upsert(session, path, revision);
        self.pending_pin_indexes.remove(&session.id);
        Ok(())
    }

    pub(super) async fn validate_unchanged_presentation(
        &self,
        expected: &Session,
        confirm_pin: bool,
    ) -> io::Result<()> {
        let lifecycle = self.lock_session_lifecycle_shared().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let session = self.acquire_session_maintenance_lock(&expected.id).await?;
        let guards = DefaultWriterGuards::shared(lifecycle, task, session);
        let expected = normalized(expected);
        let tree = self
            .acquire_actor_tree_write_guard(&expected.root_session_id)
            .await?;
        guards.hold_tree(tree);
        let current = self.title_canonical_session(&expected).await?;
        if value(&current)? != value(&expected)? {
            return Err(conflict(
                "canonical Session changed before title no-op validation",
            ));
        }
        if !self.ordinary_title_tree(&current).await? {
            return Ok(());
        }
        self.title_observation_rows(&current.root_session_id)
            .await?;
        if !confirm_pin {
            return Ok(());
        }
        let pending = self
            .pending_pin_indexes
            .get(&current.id)
            .is_some_and(|birth| *birth == current.created_at);
        let stale = self.get_index_entry(&current.id).await.is_none_or(|entry| {
            entry.created_at != current.created_at || entry.pinned != current.pinned
        });
        if pending || stale {
            // No second metadata revision or event. Rebuild only the derived
            // projections of this exact, guarded canonical session.
            let rel = Self::default_writer_rel_path(&current)?;
            self.publish_presentation_indexes(&current, rel, &guards, true)
                .await?;
        }
        Ok(())
    }
}
