use super::*;

impl ChildSessionAdapter {
    pub(super) async fn claim_child_launch(
        &self,
        child: &Session,
    ) -> Result<Session, ChildSessionError> {
        let permit = bamboo_engine::session_app::write_scope::reserve(
            self.storage.as_ref(),
            &self.agent_runners,
            child,
        )
        .await
        .map_err(|e| ChildSessionError::Execution(e.into()))?;
        let saved = self.ensure_child_launch_intent(child).await?;
        if permit.is_some() {
            self.ensure_child_indexed(&saved.id).await;
        }
        Ok(saved)
    }
}
