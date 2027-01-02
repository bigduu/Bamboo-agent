//! A client names directories, but only the Host supplies Project identity and read grants.
use super::{invalid, sessions::canonical_root, AppState, Endpoint, Error};
use bamboo_domain::{ProjectId, ProjectStatus, Session};
use bamboo_tools::tools::read::{ReadRoot, ReadScope};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn denied() -> Error {
    invalid("Check --project-id and --read-root against the active Project and workspace")
}

pub(super) fn pin(paths: &[PathBuf], state: &AppState) -> Result<Vec<ReadRoot>, String> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let mut roots: Vec<ReadRoot> = Vec::new();
    for path in paths {
        let root =
            ReadRoot::open(path).map_err(|_| "Supply an absolute directory for --read-root")?;
        if roots.len() >= 16
            || roots.iter().any(|other| {
                other.path().starts_with(root.path())
                    || root.path().starts_with(other.path())
                    || root.identity() == other.identity()
            })
        {
            return Err("Supply at most 16 disjoint --read-root directories".into());
        }
        roots.push(root);
    }
    state
        .permission_checker
        .permission_config()
        .ok_or("Native Read restrictions unavailable")?
        .require_scoped_native_reads();
    Ok(roots)
}

#[derive(Clone)]
pub(super) struct Workspace {
    pub cwd: PathBuf,
    pub root: PathBuf,
    // Operator confinement can relocate an ordinary, unassigned workspace.
    pub execution: PathBuf,
    pub extra: Vec<PathBuf>,
    reads: Vec<ReadRoot>,
    pub mcp: super::mcp::Policy,
}

impl Workspace {
    pub fn new(cwd: PathBuf, extra: Vec<PathBuf>, grants: &[ReadRoot]) -> Result<Self, Error> {
        if !cwd.is_absolute() || extra.len() >= 16 || (grants.is_empty() && !extra.is_empty()) {
            return Err(denied());
        }
        let root = canonical_root(&cwd)?;
        let mut reads = Vec::new();
        if !grants.is_empty() {
            for path in std::iter::once(&root).chain(&extra) {
                // Require absolute, canonical additional roots. No implicit
                // descendants or duplicates, even via a filesystem alias.
                let grant = grants
                    .iter()
                    .find(|r| {
                        r.path() == path
                            || Path::new(&bamboo_config::paths::path_to_display_string(r.path()))
                                == path
                    })
                    .ok_or_else(denied)?;
                if reads
                    .iter()
                    .any(|r: &ReadRoot| r.identity() == grant.identity())
                {
                    return Err(denied());
                }
                reads.push(grant.clone());
            }
        }
        let extra = reads
            .iter()
            .skip(1)
            .map(|root| root.path().to_owned())
            .collect();
        let execution = bamboo_agent_core::workspace_state::preview_workspace_path(root.clone());
        Ok(Self {
            execution,
            cwd,
            root,
            extra,
            reads,
            mcp: Vec::new(),
        })
    }

    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        std::iter::once(self.root.as_path()).chain(self.extra.iter().map(PathBuf::as_path))
    }

    pub fn identities(&self) -> Vec<(PathBuf, u64, u64)> {
        self.reads
            .iter()
            .map(|root| {
                let (device, inode) = root.identity();
                (root.path().to_owned(), device, inode)
            })
            .collect()
    }

    pub fn validate(&self, endpoint: &Endpoint) -> Result<(), Error> {
        if canonical_root(&self.cwd)? != self.root || !self.reads.iter().all(ReadRoot::current) {
            return Err(denied());
        }
        let project = endpoint.args.project_id.as_ref();
        for path in self.paths() {
            if let Some(directory) = &endpoint.persistent {
                directory.check_workspace(path)?;
            }
            let resolved = bamboo_server::project_context::validate_workspace_assignment(
                &endpoint.state.project_store,
                project,
                path.to_str(),
            )
            .map_err(|_| denied())?;
            let expected = if path == self.root {
                self.execution.as_path()
            } else {
                path
            };
            if resolved.as_deref() != Some(expected) {
                return Err(denied());
            }
            if path != expected {
                if project.is_some() || !self.reads.is_empty() {
                    return Err(denied());
                }
                if let Some(directory) = &endpoint.persistent {
                    directory.check_workspace(expected)?;
                }
            }
            if !owns(&endpoint.state, project, path) {
                return Err(denied());
            }
        }
        Ok(())
    }

    /// Only materialize a fresh, Host-relocated workspace after approval.
    /// Never recreate a missing client directory or a saved session's path.
    pub fn prepare_first_turn(&self) -> Result<(), Error> {
        if self.execution != self.root {
            let path =
                bamboo_agent_core::workspace_state::resolve_workspace_path(self.root.clone());
            if path != self.execution || canonical_root(&path)? != self.execution {
                return Err(denied());
            }
        }
        Ok(())
    }

    pub fn read_scope(
        &self,
        endpoint: &Endpoint,
        stop: CancellationToken,
    ) -> Option<Arc<ReadScope>> {
        if self.reads.is_empty() {
            return None;
        }
        let state = endpoint.state.clone();
        let project = endpoint.args.project_id.clone();
        let roots = self.reads.clone();
        Some(Arc::new(ReadScope::new(self.reads.clone(), move |path| {
            !stop.is_cancelled()
                && roots
                    .iter()
                    .all(|root| root.current() && owns(&state, project.as_ref(), root.path()))
                && owns(&state, project.as_ref(), path)
                && !stop.is_cancelled()
        })))
    }
}

pub(super) fn owns(state: &AppState, project: Option<&ProjectId>, path: &Path) -> bool {
    let Some(display) = path.to_str() else {
        return false;
    };
    match state
        .project_store
        .workspace_owner_for_project(display, project)
    {
        Ok(Some(owner)) => owner.status == ProjectStatus::Active && Some(&owner.id) == project,
        Ok(None) => project.is_none(),
        Err(_) => false,
    }
}

pub(crate) fn matches_saved(session: &Session, project: Option<&ProjectId>, root: &Path) -> bool {
    bamboo_engine::project_context::ProjectContextResolver::checked_project_id(session, |_, _| ())
        .is_ok_and(|current| current.as_ref() == project)
        && session.workspace.as_deref().is_some_and(|path| {
            Path::new(path)
                .canonicalize()
                .is_ok_and(|saved| saved == root)
                && session
                    .workspace_path_meta()
                    .is_none_or(|stored| stored == path)
        })
}
