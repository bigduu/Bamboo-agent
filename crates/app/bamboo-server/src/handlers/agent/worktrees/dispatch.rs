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

fn temporary_checkout(path: &Path) -> bool {
    [
        "/tmp",
        "/private/tmp",
        "/var/folders",
        "/private/var/folders",
    ]
    .iter()
    .any(|prefix| path.starts_with(prefix))
        // Both dispatch paths already require canonical checkout paths.
        // Canonicalize the OS temp directory too, including Windows prefixes.
        || std::env::temp_dir()
            .canonicalize()
            .is_ok_and(|temp| path.starts_with(temp))
}

pub(crate) fn dispatch_root<'a>(
    settings: &'a bamboo_config::WorktreeSettings,
    project: Option<&bamboo_domain::ProjectId>,
) -> Option<&'a str> {
    project
        .and_then(|id| settings.project_roots.get(id.as_str()))
        .or(settings.default_root.as_ref())
        .map(String::as_str)
}

/// Apply the selected Project's root to new managed starts. A pre-existing
/// Project checkout still works without preferences, but adding a new binding
/// always requires an explicit durable location.
pub(crate) fn check_dispatch_root(
    settings: &bamboo_config::WorktreeSettings,
    project: &bamboo_domain::ProjectId,
    checkout: &Path,
    registering: bool,
) -> Result<(), String> {
    let configured = dispatch_root(settings, Some(project));
    let location = checkout.display();
    if let Some(root) = configured {
        let expected = Path::new(root);
        let outside = || {
            format!(
                "Worktree {location} must be inside configured root {root} for Project {project}"
            )
        };
        if !expected.is_absolute()
            || expected
                .components()
                .any(|c| c == std::path::Component::ParentDir)
        {
            return Err(outside());
        }
        let expected = if registering {
            git::root(expected).map_err(|reason| format!("{} ({reason})", outside()))?
        } else {
            expected.canonicalize().map_err(|_| outside())?
        };
        if checkout == expected || !checkout.starts_with(&expected) {
            return Err(outside());
        }
    } else if registering {
        return Err(format!(
            "Set a worktree root for Project {project} before registering {location}"
        ));
    }
    if temporary_checkout(checkout) {
        return Err(format!("Worktree {location} is in temporary storage. Choose a persistent worktree root for Project {project}"));
    }
    Ok(())
}

/// A proposed binding must already be a native linked checkout of a
/// repository discovered inside this Project, not just a folder under a root.
pub(crate) fn prepared_checkout(
    project: &ProjectManifest,
    repo: &Path,
    checkout: &Path,
) -> Result<git::Worktree, String> {
    let deadline = Instant::now() + git::validation_budget();
    if !repo.is_absolute()
        || !project.contains_workspace_path(repo)
        || !project.workspace_roots().any(|root| {
            repo.starts_with(root)
                && git::discover_until(Path::new(root), deadline)
                    .repositories
                    .iter()
                    .any(|source| source == repo)
        })
    {
        return Err(format!(
            "Repository {} is not a discovered source of Project {}",
            repo.display(),
            project.id
        ));
    }
    let common = git::repository_until(repo, deadline)?;
    let entry = git::list_matching_until(repo, deadline, None, |path| path == checkout)?
        .into_iter()
        .find(|tree| {
            tree.path == checkout && tree.openable && !tree.prunable && tree.branch.is_some()
        })
        .ok_or_else(|| {
            format!(
                "Expected a live branch checkout {} of {}",
                checkout.display(),
                repo.display()
            )
        })?;
    if !git::is_linked_checkout_until(checkout, &common, deadline)? {
        return Err("Expected a linked Git worktree".into());
    }
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_config::WorktreeSettings;
    use bamboo_domain::ProjectId;

    #[test]
    fn temporary_checkout_prefixes_are_component_boundaries() {
        let settings = WorktreeSettings::default();
        let id = ProjectId::new();
        for path in [
            "/tmp/task",
            "/private/tmp/task",
            "/var/folders/aa/task",
            "/private/var/folders/aa/task",
        ] {
            assert!(
                check_dispatch_root(&settings, &id, Path::new(path), false).is_err(),
                "{path}"
            );
        }
        assert!(!temporary_checkout(Path::new("/tmp-other/task")));
        assert!(!temporary_checkout(Path::new("/var/folders2/task")));
    }

    #[test]
    fn a_configured_temporary_root_does_not_admit_a_managed_start() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let settings = WorktreeSettings {
            default_root: Some(root.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let checkout = root.join("child");
        let error =
            check_dispatch_root(&settings, &ProjectId::new(), &checkout, false).unwrap_err();
        assert!(error.contains("temporary storage"), "{error}");
    }
}
