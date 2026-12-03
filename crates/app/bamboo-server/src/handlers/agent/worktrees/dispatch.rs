use super::git;
use bamboo_domain::ProjectManifest;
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
    project: &ProjectManifest,
    requested: Option<&str>,
) -> DispatchWorktrees {
    let deadline = Instant::now() + git::inventory_budget();
    let roots = project.workspace_roots().map(Path::new).collect::<Vec<_>>();
    let mut incomplete = false;
    let sources = if let Some(requested) = requested {
        let path = Path::new(requested);
        if roots.iter().any(|root| path.starts_with(root)) {
            owned_checkout(path, &roots, Some(requested))
                .into_iter()
                .collect()
        } else {
            Vec::new()
        }
    } else {
        let mut sources = Vec::new();
        for root in &roots {
            let discovery = git::discover_until(root, deadline);
            incomplete |= !discovery.diagnostics.is_empty();
            sources.extend(discovery.repositories);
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
        let Ok(entries) = git::list_matching_until(&source, deadline, |path| {
            owned_checkout(path, &roots, requested).is_some()
        }) else {
            incomplete = true;
            continue;
        };
        for mut entry in entries {
            if entry.prunable || entry.branch.is_none() {
                continue;
            }
            let Some(path) = owned_checkout(&entry.path, &roots, requested) else {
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
    DispatchWorktrees {
        worktrees: worktrees.into_values().collect(),
        incomplete: incomplete || Instant::now() >= deadline,
    }
}

fn owned_checkout(path: &Path, roots: &[&Path], requested: Option<&str>) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let path = path.canonicalize().ok()?;
    (requested.is_none_or(|selected| path.as_os_str() == selected)
        && roots.iter().any(|root| path.starts_with(root))
        && path.to_str().is_some()
        && std::fs::symlink_metadata(path.join(".git")).is_ok_and(|entry| entry.is_file()))
    .then_some(path)
}
