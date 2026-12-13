//! All launch paths serialize the decision through publication of either a
//! durable launch intent or a runner reservation. The permit never spans the
//! run itself. Worker lifetimes and termination belong to the Host.
use crate::execution::{AgentRunner, AgentStatus};
use bamboo_agent_core::storage::Storage;
use bamboo_domain::{Session, SessionKind};
use bamboo_orchestration::write_scope::{Scope, BUSY, KEY};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, LazyLock, Weak},
};
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock};

const UNAVAILABLE: &str = "write_scope_unavailable";
static WRITERS: LazyLock<Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>> = LazyLock::new(Mutex::default);

async fn permit(root: PathBuf) -> OwnedMutexGuard<()> {
    let lock = {
        let mut writers = WRITERS.lock().await;
        writers.retain(|_, weak| weak.strong_count() > 0);
        let slot = writers.entry(root).or_default();
        slot.upgrade().unwrap_or_else(|| {
            let owner = Arc::new(Mutex::new(()));
            *slot = Arc::downgrade(&owner);
            owner
        })
    };
    lock.lock_owned().await
}

async fn scope(
    session: &Session,
    only_root: Option<PathBuf>,
) -> Result<Option<Scope>, &'static str> {
    let Some(raw) = session.metadata.get(KEY) else {
        return Ok(None);
    };
    let mut view = Session::new(&session.id, "");
    view.workspace = session
        .workspace_path_meta()
        .or_else(|| session.workspace.clone());
    view.metadata.insert(KEY.into(), raw.clone());
    tokio::task::spawn_blocking(move || {
        if let (Some(root), Some(peer)) = (only_root, view.workspace.as_deref()) {
            let other = std::path::Path::new(peer);
            if other.canonicalize().is_ok_and(|p| p != root) {
                return Ok(None);
            }
        }
        Scope::from_session(&view)
    })
    .await
    .map_err(|_| UNAVAILABLE)?
}

pub async fn reserve(
    storage: &dyn Storage,
    runners: &RwLock<HashMap<String, AgentRunner>>,
    child: &Session,
) -> Result<Option<OwnedMutexGuard<()>>, &'static str> {
    if child.kind != SessionKind::Child {
        return Ok(None);
    }
    let Some(requested) = scope(child, None).await? else {
        return Ok(None);
    };
    let root = requested.root().to_owned();
    let guard = permit(root.clone()).await;
    // An Inbox reservation can precede the persisted Running status. Copy
    // ids first so no runner lock spans storage or filesystem access.
    let live: HashSet<_> = runners
        .read()
        .await
        .iter()
        .filter(|(_, r)| matches!(r.status, AgentStatus::Running))
        .map(|(id, _)| id.clone())
        .collect();
    let mut ids = live.clone();
    for status in ["pending", "running", "awaiting_response", "suspended"] {
        ids.extend(
            storage
                .list_sessions_by_run_status(status)
                .await
                .map_err(|_| UNAVAILABLE)?
                .into_iter()
                .filter(|(_, p)| p.is_some())
                .map(|(id, _)| id),
        );
    }
    ids.remove(&child.id);
    for id in ids {
        let Some(peer) = storage
            .load_runtime_control_plane(&id)
            .await
            .map_err(|_| UNAVAILABLE)?
        else {
            continue;
        };
        if peer.kind != SessionKind::Child || !peer.metadata.contains_key(KEY) {
            continue;
        }
        if !live.contains(&id)
            && peer.recoverable_child_launch_generation().is_none()
            && !matches!(
                peer.last_run_status().as_deref(),
                Some("running" | "awaiting_response" | "suspended")
            )
        {
            continue;
        }
        if scope(&peer, Some(root.clone()))
            .await
            .map_err(|_| UNAVAILABLE)?
            .is_some_and(|other| requested.overlaps(&other))
        {
            return Err(BUSY);
        }
    }
    Ok(Some(guard))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn locks_are_shared_until_publication_and_independent_across_roots() {
        let first = permit("one".into()).await;
        let second = permit("two".into()).await;
        let waiting = permit("one".into());
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(first);
        let _next = waiting.await;
        drop(second);
    }
}
