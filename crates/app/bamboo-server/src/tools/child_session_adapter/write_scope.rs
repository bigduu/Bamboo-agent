use super::*;
use bamboo_orchestration::write_scope::{Scope, KEY};

// Serialize only the claim check and durable pending-intent publication.
// The storage index survives restart. Terminal generations and unlaunched
// drafts own nothing. No other session's paths or identifiers leave the Host.
static WRITER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn scope(session: &Session) -> Result<Option<Scope>, ChildSessionError> {
    if !session.metadata.contains_key(KEY) {
        return Ok(None);
    }
    let mut view = Session::new(&session.id, "");
    view.workspace = session
        .workspace_path_meta()
        .or_else(|| session.workspace.clone());
    view.metadata
        .insert(KEY.into(), session.metadata[KEY].clone());
    tokio::task::spawn_blocking(move || Scope::from_session(&view))
        .await
        .map_err(|e| ChildSessionError::Execution(e.to_string()))?
        .map_err(|e| ChildSessionError::InvalidArguments(e.into()))
}

impl ChildSessionAdapter {
    pub(super) async fn claim_child_launch(
        &self,
        child: &Session,
    ) -> Result<Session, ChildSessionError> {
        let Some(requested) = scope(child).await? else {
            return self.ensure_child_launch_intent(child).await;
        };
        let _guard = WRITER.lock().await;
        let unavailable =
            |_: std::io::Error| ChildSessionError::Execution("write_scope_unavailable".into());
        let mut seen = std::collections::HashSet::new();
        for status in ["pending", "running", "awaiting_response", "suspended"] {
            for (id, parent) in self
                .storage
                .list_sessions_by_run_status(status)
                .await
                .map_err(unavailable)?
            {
                if parent.is_none() || id == child.id || !seen.insert(id.clone()) {
                    continue;
                }
                let Some(peer) = self
                    .storage
                    .load_runtime_control_plane(&id)
                    .await
                    .map_err(unavailable)?
                else {
                    continue;
                };
                if !peer.metadata.contains_key(KEY) {
                    continue;
                }
                match peer.last_run_status().as_deref() {
                    Some("pending") if peer.recoverable_child_launch_generation().is_some() => {}
                    Some("running" | "awaiting_response" | "suspended") => {}
                    _ => continue,
                }
                if scope(&peer)
                    .await?
                    .is_some_and(|other| requested.overlaps(&other))
                {
                    return Err(ChildSessionError::Execution(
                        bamboo_orchestration::write_scope::BUSY.into(),
                    ));
                }
            }
        }
        let saved = self.ensure_child_launch_intent(child).await?;
        self.ensure_child_indexed(&saved.id).await;
        Ok(saved)
    }
}
