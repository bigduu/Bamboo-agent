use super::git;
use bamboo_domain::{ProjectManifest, ProjectStatus};
use bamboo_projects::{ProjectStore, ProjectStoreResult};
use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
    time::Instant,
};

pub(crate) struct DispatchWorktrees {
    pub(crate) worktrees: Vec<git::Worktree>,
    pub(crate) incomplete: bool,
}

/// Use the same bounded Git discovery as worktree management. When an exact
/// path is requested, probe just that repository and verify its native entry.
pub(crate) fn dispatch_worktrees(
    projects: &ProjectStore,
    project: &ProjectManifest,
    requested: Option<&str>,
) -> ProjectStoreResult<DispatchWorktrees> {
    let registry = projects.list()?;
    let is_owned = |path: &Path| {
        let mut owners = registry
            .iter()
            .filter(|project| project.contains_workspace_path(path));
        owners
            .next()
            .is_some_and(|owner| owner.id == project.id && owner.status == ProjectStatus::Active)
            && owners.next().is_none()
    };
    let eligible_checkout =
        |path: &Path| owned_checkout(path, project, requested).filter(|path| is_owned(path));
    let deadline = Instant::now() + git::validation_budget();
    let mut incomplete = false;
    let sources = if let Some(requested) = requested {
        let path = Path::new(requested);
        if project.contains_workspace_path(path) {
            eligible_checkout(path).into_iter().collect()
        } else {
            Vec::new()
        }
    } else {
        let mut sources = Vec::new();
        for root in project.workspace_roots() {
            let discovery = git::discover_until(Path::new(root), deadline);
            incomplete |= !discovery.diagnostics.is_empty();
            sources.extend(
                discovery
                    .repositories
                    .into_iter()
                    .filter(|path| is_owned(path)),
            );
        }
        sources
    };

    let mut seen = HashSet::new();
    let mut worktrees = BTreeMap::<PathBuf, _>::new();
    for source in sources {
        let Ok(common) = git::repository_until(&source, deadline) else {
            incomplete = true;
            continue;
        };
        if !seen.insert(common.clone()) {
            continue;
        }
        // The native registry can include checkouts in other Projects. Limit
        // Git identity and status probes to the selected Project's paths.
        let Ok(entries) = git::list_matching_until(&source, deadline, None, |path| {
            eligible_checkout(path).is_some()
        }) else {
            incomplete = true;
            continue;
        };
        for mut entry in entries {
            if entry.prunable || entry.branch.is_none() {
                continue;
            }
            let Some(path) = eligible_checkout(&entry.path) else {
                continue;
            };
            if !entry.openable {
                incomplete = true;
                continue;
            }
            match git::is_linked_checkout_until(&path, &common, deadline) {
                Ok(true) => {
                    entry.path = path.clone();
                    worktrees.insert(path, entry);
                }
                Ok(false) => {}
                Err(_) => incomplete = true,
            }
        }
    }
    Ok(DispatchWorktrees {
        worktrees: worktrees.into_values().collect(),
        incomplete: incomplete || Instant::now() >= deadline,
    })
}

fn owned_checkout(
    path: &Path,
    project: &ProjectManifest,
    requested: Option<&str>,
) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let path = path.canonicalize().ok()?;
    (requested.is_none_or(|selected| path.as_os_str() == selected)
        && project.contains_workspace_path(&path)
        && path.to_str().is_some()
        && std::fs::symlink_metadata(path.join(".git")).is_ok_and(|entry| entry.is_file()))
    .then_some(path)
}
