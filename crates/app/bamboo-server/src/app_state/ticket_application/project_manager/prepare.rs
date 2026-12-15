//! Explicit Supervisor preparation. Project registration does not start a
//! Worker. The ticket link and the adopted context share one ledger command.
use super::*;
use crate::handlers::agent::worktrees::{check_dispatch_root, prepared_checkout};

impl TicketApplication {
    pub(super) async fn prepare_worktree(
        &self,
        caller: &SessionCallerReference,
        project_id: ProjectId,
        work_id: String,
        repo: String,
        worktree: String,
    ) -> Result<Value> {
        self.require_managed_work_enabled().await?;
        let host = self.project_work_host()?;
        let (service, _) = self.authority(coordinator()).await?;
        let (_, snapshot) = service.published()?;
        let ticket = snapshot
            .tickets
            .get(&work_id)
            .ok_or_else(|| Error::InvalidTransition("Work not found".into()))?;
        if ticket.kind != TicketKind::Work
            || ticket.parent.is_some()
            || ticket.archived
            || ticket.paused
            || ticket.generation != 0
            || ticket.active_assignment.is_some()
            || !matches!(ticket.state, WorkState::Draft | WorkState::Ready)
            || snapshot
                .tickets
                .values()
                .any(|child| child.parent.as_deref() == Some(work_id.as_str()))
        {
            return Err(Error::InvalidTransition(
                "Only unexecuted top-level leaf Work can be prepared".into(),
            ));
        }
        if snapshot
            .project
            .links
            .get(&work_id)
            .is_some_and(|id| id != &project_id)
        {
            return Err(Error::ScopeDenied(
                "Work is already linked to another Project".into(),
            ));
        }
        let settings = self.config.read().await.worktrees.clone();
        let selection = settings.clone();
        let projects = host.creator.projects.clone();
        let (project, tree, register) = tokio::task::spawn_blocking(move || {
            let project = active_project(&projects, &project_id)?;
            let owner = |path: &str| {
                projects
                    .workspace_owner_for_project(path, Some(&project_id))
                    .map_err(|error| Error::ScopeDenied(error.to_string()))
            };
            if owner(&repo)?.is_none_or(|p| p.id != project.id) {
                return Err(Error::ScopeDenied(format!(
                    "Repository {repo} must belong to Project {project_id}"
                )));
            }
            let register = match owner(&worktree)? {
                None => true,
                Some(p) if p.id == project.id => false,
                _ => {
                    return Err(Error::ScopeDenied(format!(
                        "Worktree {worktree} belongs to another Project"
                    )))
                }
            };
            let path = Path::new(&worktree);
            if bamboo_projects::canonicalize_workspace_path(path)
                .ok()
                .as_deref()
                != Some(worktree.as_str())
            {
                return Err(Error::ScopeDenied(format!(
                    "Use the canonical worktree path for {worktree}"
                )));
            }
            check_dispatch_root(&selection, &project_id, path, register)
                .map_err(Error::ScopeDenied)?;
            let tree =
                prepared_checkout(&project, Path::new(&repo), path).map_err(Error::ScopeDenied)?;
            Ok((project, tree, register))
        })
        .await
        .map_err(|e| Error::AuthorityUnavailable(e.to_string()))??;
        let (mut binding, workspace) = execution_workspace(&project, tree)
            .ok_or_else(|| Error::InvalidTransition("Expected a named worktree branch".into()))?;
        bamboo_engine::ticket_worker_plan::files::verify_workspace(workspace.clone()).await?;
        host.creator
            .check_original_caller(caller)
            .await
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        // Git discovery may outlive a config edit or another Work command.
        // Do not register a checkout against the old selection.
        let (_, fresh) = service.published()?;
        if fresh.seq != snapshot.seq
            || fresh.authority_epoch != snapshot.authority_epoch
            || self.config.read().await.worktrees != settings
        {
            return Err(Error::RevisionConflict);
        }
        let project = if register {
            let updated = host
                .creator
                .projects
                .bind_workspace(&project.id, project.revision, binding)
                .map_err(|error| Error::ScopeDenied(error.to_string()))?;
            binding = updated
                .workspace_bindings
                .iter()
                .find(|b| b.path == workspace.worktree)
                .cloned()
                .ok_or(Error::RevisionConflict)?;
            updated
        } else {
            project
        };
        let previous = snapshot
            .project
            .work_contexts
            .get(&work_id)
            .and_then(|hash| snapshot.project.contexts.get(hash));
        let context = ProjectContextSnapshot {
            project_id: project.id.clone(),
            project_revision: project.revision,
            resource_revision: project.resource_revision,
            workspace_binding: binding,
            contract_revision: ticket.contract_revision,
            contract: ticket.contract.clone(),
            sources: previous.map_or_else(Default::default, |prior| prior.sources.clone()),
        };
        if previous != Some(&context) {
            let command = Command {
                operation_id: SessionMessageId::stable(
                    "supervisor-prepare-worktree-v1",
                    &json!([
                        caller.session_id,
                        snapshot.seq,
                        work_id,
                        project.id,
                        workspace.worktree
                    ]),
                )
                .to_string(),
                binding: snapshot.binding.clone(),
                expected_seq: snapshot.seq,
                expected_epoch: snapshot.authority_epoch,
                operations: vec![
                    Operation::AssociateProject {
                        ticket_id: work_id.clone(),
                        project_id: project.id.clone(),
                    },
                    Operation::SetProjectContext {
                        work_id: work_id.clone(),
                        context: context.clone(),
                    },
                ],
                source: None,
            };
            self.update(coordinator(), &command).await?;
        }
        self.validate_project_context(&project.id, Some(&context), true)?;
        let (_, current) = service.published()?;
        if current.project.links.get(&work_id) != Some(&project.id)
            || current
                .project
                .work_contexts
                .get(&work_id)
                .and_then(|hash| current.project.contexts.get(hash))
                != Some(&context)
        {
            return Err(Error::RevisionConflict);
        }
        Ok(
            json!({"work_id":work_id, "project_id":project.id, "workspace":workspace,
            "expected_seq":current.seq,"expected_epoch":current.authority_epoch}),
        )
    }
}
