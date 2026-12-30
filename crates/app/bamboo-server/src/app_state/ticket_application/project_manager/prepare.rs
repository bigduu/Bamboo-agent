//! Explicit Supervisor preparation. Project registration does not start a
//! Worker. The ticket link and the adopted context share one ledger command.
use super::*;
use crate::handlers::agent::worktrees::{
    check_dispatch_root, checked_root, create_project_checkout, dispatch_root, prepared_checkout,
};

pub(super) enum Checkout {
    Existing(String),
    Allocate(u64),
}

impl TicketApplication {
    pub(super) async fn prepare_worktree(
        &self,
        caller: &SessionCallerReference,
        project_id: ProjectId,
        work_id: String,
        repo: String,
        checkout: Checkout,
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
        let previous = snapshot
            .project
            .work_contexts
            .get(&work_id)
            .and_then(|hash| snapshot.project.contexts.get(hash));
        let prior = previous.map(|c| c.workspace_binding.path.clone());
        // Allocation advances the Ticket. Recognize only the original request
        // while its receipt is still the most recent edit to this Work. A
        // project rename or another checkout cannot consume that receipt.
        let (allocation_key, replay) = match &checkout {
            Checkout::Existing(_) => (None, false),
            Checkout::Allocate(expected) => {
                let key = SessionMessageId::stable(
                    "supervisor-allocate-worktree-v1",
                    &json!([
                        caller,
                        snapshot.binding,
                        snapshot.authority_epoch,
                        project_id,
                        work_id,
                        repo,
                        expected
                    ]),
                )
                .to_string();
                let replay = *expected != ticket.record_revision;
                if replay
                    && (prior.is_none()
                        || snapshot
                            .receipts
                            .get(&key)
                            .is_none_or(|receipt| receipt.committed_seq != ticket.updated_seq))
                {
                    return Err(Error::RevisionConflict);
                }
                (Some(key), replay)
            }
        };
        let identity = serde_json::to_vec(&(&project_id, &ticket.scope_id, &work_id, &repo))
            .map_err(|e| Error::InvalidTransition(e.to_string()))?;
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
            let (worktree, expected_branch) = match checkout {
                Checkout::Existing(path) => (path, None),
                Checkout::Allocate(_) => {
                    let source = Path::new(&repo);
                    if source.canonicalize().ok().as_deref() != Some(source) {
                        return Err(Error::ScopeDenied(
                            "Use a canonical source repository".into(),
                        ));
                    }
                    let selected =
                        dispatch_root(&selection, Some(&project_id)).ok_or_else(|| {
                            Error::ScopeDenied(
                                "Configure a durable Project worktree root first".into(),
                            )
                        })?;
                    let root = checked_root(Path::new(selected)).map_err(Error::ScopeDenied)?;
                    let name = format!("ticket-{}", &bamboo_tickets::content_hash(&identity)[..24]);
                    let branch = format!("bamboo/{name}");
                    let target = root.join(&name);
                    check_dispatch_root(&selection, &project_id, &target, true)
                        .map_err(Error::ScopeDenied)?;
                    let path = target
                        .to_str()
                        .ok_or_else(|| Error::ScopeDenied("Worktree must be UTF-8".into()))?;
                    if let Some(bound) = prior {
                        if bound != path {
                            return Err(Error::ScopeDenied(
                                "Ticket already has a different workspace".into(),
                            ));
                        }
                    } else {
                        if owner(path)?.is_some_and(|p| p.id != project.id) {
                            return Err(Error::ScopeDenied(
                                "Destination belongs to another Project".into(),
                            ));
                        }
                        // Never adopt a pre-existing directory on a first call, even
                        // after an interrupted allocation. Explicit preparation can recover it.
                        create_project_checkout(&project, source, &root, &name, &branch)
                            .map_err(Error::ScopeDenied)?;
                    }
                    (path.to_owned(), Some(branch))
                }
            };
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
            if expected_branch.is_some()
                && (tree.branch != expected_branch || tree.dirty != Some(false) || tree.locked)
            {
                return Err(Error::ScopeDenied(
                    "Allocated worktree must retain its branch and be clean and unlocked".into(),
                ));
            }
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
        if replay && register {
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
        let context = ProjectContextSnapshot {
            project_id: project.id.clone(),
            project_revision: if replay {
                previous.ok_or(Error::RevisionConflict)?.project_revision
            } else {
                project.revision
            },
            resource_revision: project.resource_revision,
            workspace_binding: binding,
            contract_revision: ticket.contract_revision,
            contract: ticket.contract.clone(),
            sources: previous.map_or_else(Default::default, |prior| prior.sources.clone()),
        };
        if previous != Some(&context) {
            if replay {
                return Err(Error::RevisionConflict);
            }
            let command = Command {
                operation_id: allocation_key.unwrap_or_else(|| {
                    SessionMessageId::stable(
                        "supervisor-prepare-worktree-v1",
                        &json!([
                            caller.session_id,
                            snapshot.seq,
                            work_id,
                            project.id,
                            workspace.worktree
                        ]),
                    )
                    .to_string()
                }),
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
        self.validate_project_context(&project.id, Some(&context), !replay)?;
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
