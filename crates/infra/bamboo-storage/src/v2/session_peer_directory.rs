//! Bounded address book for untrusted collaboration messages. The namespace
//! is the application's own store. No principal or alternate path is an input.
use super::{supervisor_management::DIRECTORY_CANDIDATE_BATCH, SessionLockWait, SessionStoreV2};
use bamboo_domain::json_size;
use bamboo_domain::{
    validate_supervisor_target_id, ActorDirectoryError, SessionCallerReference, SessionPeerEntry,
    SessionPeerPage, MAX_SESSION_PEER_TARGET_RESULT_BYTES,
};
use std::io;

impl SessionStoreV2 {
    async fn check_peer_directory_caller(&self, caller: &SessionCallerReference) -> io::Result<()> {
        let Some((current, _)) = self
            .current_user_peer_source(&caller.session_id, SessionLockWait::Wait)
            .await?
        else {
            return Err(io::ErrorKind::PermissionDenied.into());
        };
        if !caller.matches_session(&current) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    async fn peer_directory_entry(
        &self,
        caller: &SessionCallerReference,
        id: &str,
    ) -> io::Result<Option<SessionPeerEntry>> {
        if id == caller.session_id
            || validate_supervisor_target_id(id).is_err()
            || bamboo_domain::SessionMessageId::parse(id).is_err()
        {
            return Ok(None);
        }
        match self
            .current_user_peer_source(id, SessionLockWait::Wait)
            .await
        {
            Ok(Some((session, _))) => SessionPeerEntry::capture(&session).map(Some),
            Ok(None) => Ok(None),
            Err(error) => match error
                .get_ref()
                .and_then(|source| source.downcast_ref::<ActorDirectoryError>())
            {
                Some(ActorDirectoryError::NotFound(missing)) if missing == id => Ok(None),
                _ => Err(error),
            },
        }
    }

    pub(super) async fn current_user_peer_page(
        &self,
        caller: &SessionCallerReference,
        query: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> io::Result<SessionPeerPage> {
        if !(1..=20).contains(&limit)
            || query.is_some_and(|s| s.len() > 256)
            || after.is_some_and(|s| validate_supervisor_target_id(s).is_err())
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        // A finite Host grant (including a revoked grant) never falls back
        // to the full local address book. Hold this across both caller checks.
        let _scope = self
            .host_scope_registry
            .retain_never_installed(&caller.session_id)
            .await?;
        self.check_peer_directory_caller(caller).await?;
        // Prefer a complete address over a substring search. The catalog
        // only selects a candidate and cannot establish its identity.
        let term = query.unwrap_or_default().trim();
        if after.is_none() && !term.is_empty() && self.session_list_index.has_location(term).await?
        {
            if let Some(exact) = self.peer_directory_entry(caller, term).await? {
                self.check_peer_directory_caller(caller).await?;
                let page = SessionPeerPage {
                    targets: vec![exact],
                    next_cursor: None,
                };
                if json_size::measure(&page)? > MAX_SESSION_PEER_TARGET_RESULT_BYTES {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                return Ok(page);
            }
        }
        let (snapshot, last) = self.current_user_directory_snapshot().await?;
        let through = snapshot.scan_through(last);
        let mut scan = after.unwrap_or_default().to_owned();
        let query = term.to_lowercase();
        let mut page = SessionPeerPage {
            targets: Vec::with_capacity(limit),
            next_cursor: None,
        };
        // Reserve room for pagination and JSON framing. Never expose an
        // excluded ID (such as a Connect conversation) through the cursor.
        let mut bytes = 1024;
        let mut visible = None;
        'scan: while scan < through {
            let ids = self.directory_candidates(&snapshot, &scan).await?;
            let Some(last) = ids.last() else { break };
            scan.clone_from(last);
            for id in &ids {
                if id > &through {
                    break 'scan;
                }
                let Some(entry) = self.peer_directory_entry(caller, id).await? else {
                    continue;
                };
                if query.is_empty()
                    || [&entry.session_id, &entry.title]
                        .into_iter()
                        .any(|s| s.to_lowercase().contains(&query))
                    || entry
                        .project_id
                        .as_ref()
                        .is_some_and(|s| s.to_lowercase().contains(&query))
                {
                    bytes += json_size::measure(&entry)? + 1;
                    if page.targets.len() == limit || bytes > MAX_SESSION_PEER_TARGET_RESULT_BYTES {
                        if page.targets.is_empty() {
                            return Err(io::ErrorKind::InvalidData.into());
                        }
                        page.next_cursor = visible;
                        break 'scan;
                    }
                    page.targets.push(entry);
                }
                visible = Some(id.clone());
            }
            if ids.len() < DIRECTORY_CANDIDATE_BATCH || scan >= through {
                break;
            }
            // Continue only if a whole batch was excluded. An authorized
            // cursor also permits progress through sparse search results.
            if visible.is_some() {
                page.next_cursor = visible;
                break;
            }
        }
        self.check_peer_directory_caller(caller).await?;
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{Message, Session, Storage};

    #[tokio::test]
    async fn delegated_child_uses_the_same_public_title_for_listing_and_search() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let mut requester = Session::new("requester", "model");
        requester.set_project_id_meta("alpha");
        let mut owner = Session::new("owner", "model");
        owner.set_project_id_meta("beta");
        let mut child = Session::new_child_of("member-1234abcd", &owner, "model", "Private opener");
        child.set_project_id_meta("beta");
        child.set_subagent_type("explorer");
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        // The assignment may have changed since the initial title was derived.
        child
            .metadata
            .insert("assignment_prompt".into(), "New task".into());
        child.add_message(Message::assistant("Progress", None));
        for session in [&requester, &owner, &child] {
            store.save_session(session).await?;
        }
        let caller = SessionCallerReference::from(&requester);
        let page = store
            .list_current_user_peers(&caller, None, None, 1)
            .await?;
        assert!(page.next_cursor.is_some());
        assert!(!serde_json::to_string(&page)?.contains("opener"));
        let entry = &page.targets[0];
        assert_eq!(entry.title, "explorer · 1234abcd");
        assert_eq!(entry.session_id, child.id);
        assert_eq!(entry.parent_session_id.as_ref(), Some(&owner.id));
        assert_eq!(entry.project_id.as_deref(), Some("beta"));
        assert_eq!(entry.peer_ref, SessionPeerEntry::reference(&child)?);
        for query in [child.id.as_str(), "EXPLORER"] {
            let found = store
                .list_current_user_peers(&caller, Some(query), None, 10)
                .await?;
            assert_eq!(found.targets, page.targets);
        }
        let hidden = store
            .list_current_user_peers(&caller, Some("opener"), None, 10)
            .await?;
        assert!(hidden.targets.is_empty());

        let mut child = store.load_session(&child.id).await?.unwrap();
        child.title = "Public alias".into();
        child.title_version += 1;
        child.metadata_version += 1;
        child.updated_at = chrono::Utc::now();
        store.save_manual_title_committed(&child).await?;
        let renamed = store
            .list_current_user_peers(&caller, Some("alias"), None, 10)
            .await?;
        assert_eq!(renamed.targets[0].title, child.title);
        assert_eq!(renamed.targets[0].peer_ref, entry.peer_ref);
        Ok(())
    }

    #[tokio::test]
    async fn child_can_page_across_projects_and_address_supervisor_without_reading_history(
    ) -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let mut root = Session::new("root", "model");
        root.set_project_id_meta("alpha");
        let mut child = Session::new_child_of("child", &root, "model", "question");
        child.set_project_id_meta("alpha");
        let mut peer = Session::new("peer", "model");
        peer.set_project_id_meta("Beta");
        peer.title = format!("开发\n{}", "员".repeat(100));
        peer.add_message(Message::assistant("transcript-content", None));
        for session in [&root, &child, &peer] {
            store.save_session(session).await?;
        }
        let supervisor = store
            .get_or_create_default_supervisor("model")
            .await
            .unwrap();
        let caller = SessionCallerReference::from(&child);
        let page = store
            .list_current_user_peers(&caller, Some("beta"), None, 10)
            .await?;
        assert_eq!(page.targets.len(), 1);
        let entry = &page.targets[0];
        assert_eq!(entry.session_id, peer.id);
        assert_eq!(entry.peer_ref, SessionPeerEntry::reference(&peer)?);
        assert!(entry.title.starts_with("开发"));
        assert!(entry.title.len() <= 256 && !entry.title.contains('\n'));
        for private in [
            "transcript-content",
            "workspace",
            "messages",
            "authority_identity",
        ] {
            assert!(!serde_json::to_string(&page)?.contains(private));
        }
        let mut cursor = None;
        let mut seen = Vec::new();
        loop {
            let page = store
                .list_current_user_peers(&caller, None, cursor.as_deref(), 1)
                .await?;
            assert!(page.targets.len() <= 1);
            seen.extend(page.targets.into_iter().map(|t| t.session_id));
            let Some(next) = page.next_cursor else { break };
            assert!(cursor.is_none_or(|prev| prev < next));
            cursor = Some(next);
        }
        assert_eq!(seen, vec![supervisor.session_id, peer.id, root.id]);
        Ok(())
    }

    #[tokio::test]
    async fn a_deleted_intermediate_child_does_not_hide_other_peers() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let root = Session::new("root", "model");
        let child = Session::new_child_of("child", &root, "model", "step");
        let orphan = Session::new_child_of("grandchild", &child, "model", "detail");
        let peer = Session::new("peer", "model");
        for session in [&root, &child, &orphan, &peer] {
            store.save_session(session).await?;
        }
        assert!(store.delete_session(&child.id).await?);
        assert!(store.load_session(&orphan.id).await?.is_some());
        let page = store
            .list_current_user_peers(&SessionCallerReference::from(&root), None, None, 10)
            .await?;
        assert_eq!(page.targets.len(), 1);
        assert_eq!(page.targets[0].session_id, peer.id);
        assert!(store
            .list_current_user_peers(&SessionCallerReference::from(&orphan), None, None, 10)
            .await
            .is_err());
        Ok(())
    }

    #[tokio::test]
    async fn external_conversations_and_their_children_have_no_local_directory() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let local = Session::new("local", "model");
        let mut external = Session::new("connect", "model");
        external.metadata.insert(
            bamboo_domain::CONNECT_SESSION_ORIGIN_KEY.into(),
            "external-chat".into(),
        );
        let mut child = Session::new_child_of("unmarked", &external, "model", "child");
        child
            .metadata
            .remove(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY);
        for session in [&local, &external, &child] {
            store.save_session(session).await?;
        }
        let page = store
            .list_current_user_peers(&(&local).into(), None, None, 1)
            .await?;
        assert!(page.targets.is_empty());
        assert!(page.next_cursor.is_none());
        for caller in [&external, &child] {
            assert!(store
                .list_current_user_peers(&caller.into(), None, None, 10)
                .await
                .is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_reused_caller_id_cannot_discover_other_sessions() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_owned()).await?;
        let original = Session::new("caller", "model");
        store.save_session(&original).await?;
        let caller = SessionCallerReference::from(&original);
        store.delete_session(&original.id).await?;
        store.recreate_root_session(&original.id, "model").await?;
        let error = store
            .list_current_user_peers(&caller, None, None, 1)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }
}
