//! Prepare a bounded, reversible set of byte changes before touching any file.
use bamboo_agent_core::{agent::Role, Session};
use bamboo_tools::tools::file_change::{
    ensure_no_symlink_components,
    receipt::{digest, Receipt},
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
};

pub(super) type Result<T> = std::result::Result<T, &'static str>;
const MISSING: &str = "A file checkpoint is missing or unverifiable. No restore was started.";
const CONFLICT: &str =
    "File contents no longer match the checkpoint. Keep your edits and review the changes.";
const UNSAFE: &str =
    "A checkpoint is outside this workspace or no longer points to a regular file.";
const LIMIT: &str = "This checkpoint exceeds the restore limit (128 files or 64 MiB).";
const FAILED: &str = "A file could not be restored. The conversation was kept.";
const RECOVERY: &str = "A file changed during recovery. Inspect the workspace before continuing.";
const MAX_BYTES: u64 = 64 * 1024 * 1024;

mod evidence;
mod target;
use target::Target;

struct Change {
    target: Target,
    path: PathBuf,
    original: Option<Vec<u8>>,
    current: Option<Vec<u8>>,
}

pub(super) struct Plan {
    root: PathBuf,
    changes: Vec<Change>,
}

fn inspect(path: &Path) -> Result<Option<fs::Metadata>> {
    ensure_no_symlink_components(path).map_err(|_| UNSAFE)?;
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_file() => {
            #[cfg(unix)]
            if std::os::unix::fs::MetadataExt::nlink(&m) != 1 {
                return Err(UNSAFE);
            }
            Ok(Some(m))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        _ => Err(UNSAFE),
    }
}

fn read(path: &Path, remaining: &mut u64) -> Result<Option<Vec<u8>>> {
    let Some(meta) = inspect(path)? else {
        return Ok(None);
    };
    if meta.len() > *remaining {
        return Err(LIMIT);
    }
    let mut bytes = vec![];
    fs::File::open(path)
        .and_then(|f| f.take(*remaining + 1).read_to_end(&mut bytes))
        .map_err(|_| MISSING)?;
    *remaining = remaining.checked_sub(bytes.len() as u64).ok_or(LIMIT)?;
    Ok(Some(bytes))
}

fn destination(root: &Path, path: &Path) -> Result<()> {
    let relative = path.strip_prefix(root).map_err(|_| UNSAFE)?;
    if relative.as_os_str().is_empty()
        || relative.components().any(|c| {
            !matches!(c, std::path::Component::Normal(_))
                || c.as_os_str().eq_ignore_ascii_case(".git")
        })
    {
        return Err(UNSAFE);
    }
    let parent = path.parent().ok_or(UNSAFE)?;
    if parent.canonicalize().map_err(|_| UNSAFE)? != parent {
        return Err(UNSAFE);
    }
    inspect(path)?;
    Ok(())
}

impl Plan {
    pub(super) fn prepare(session: &Session, keep: usize) -> Result<Self> {
        let workspace = session
            .workspace_path_meta()
            .ok_or("The session has no recorded workspace.")?;
        let root = PathBuf::from(workspace)
            .canonicalize()
            .map_err(|_| UNSAFE)?;
        if !root.is_dir() || root.parent().is_none() {
            return Err(UNSAFE);
        }
        let mut changes: BTreeMap<PathBuf, Change> = BTreeMap::new();
        let mut remaining = MAX_BYTES;
        for receipt in evidence::receipts(session, keep, &root)?.into_iter().rev() {
            let path = receipt.file;
            destination(&root, &path)?;
            if !changes.contains_key(&path) {
                if changes.len() >= 128 {
                    return Err(LIMIT);
                }
                let current = read(&path, &mut remaining)?;
                changes.insert(
                    path.clone(),
                    Change {
                        target: Target::capture(&root, &path)?,
                        path: path.clone(),
                        original: current.clone(),
                        current,
                    },
                );
            }
            let change = changes.get_mut(&path).ok_or(MISSING)?;
            if change.original.as_deref().map(digest) != receipt.after {
                return Err(CONFLICT);
            }
            change.original = match (receipt.before, receipt.backup) {
                (None, None) if receipt.after.is_some() => None,
                (Some(hash), Some(backup)) => {
                    let bytes = read(&backup, &mut remaining)?.ok_or(MISSING)?;
                    if digest(&bytes) != hash {
                        return Err(MISSING);
                    }
                    Some(bytes)
                }
                _ => return Err(MISSING),
            };
        }
        Ok(Self {
            root,
            changes: changes
                .into_values()
                .filter(|c| c.original != c.current)
                .collect(),
        })
    }

    // Message receipts bind the expected byte chain. Also detect edits
    // that restored the same bytes between preview and confirmation.
    pub(super) fn file_state(&self) -> Result<Vec<Value>> {
        self.changes
            .iter()
            .map(|change| {
                let meta = inspect(&change.path)?;
                let modified = meta
                    .as_ref()
                    .map(fs::Metadata::modified)
                    .transpose()
                    .map_err(|_| CONFLICT)?;
                Ok(json!([
                    change.path,
                    change.target.parent_id,
                    change.target.identity,
                    modified,
                    change.current.as_deref().map(digest),
                    change.original.as_deref().map(digest)
                ]))
            })
            .collect()
    }

    pub(super) fn preview(&self) -> Vec<Value> {
        self.changes
            .iter()
            .map(|change| {
                let action = if change.original.is_none() {
                    "remove_created"
                } else if change.current.is_none() {
                    "restore_deleted"
                } else {
                    "restore_modified"
                };
                let path = change
                    .path
                    .strip_prefix(&self.root)
                    .expect("validated workspace");
                json!({"path": path, "action": action})
            })
            .collect()
    }

    pub(super) fn apply(&self) -> Result<()> {
        for (i, change) in self.changes.iter().enumerate() {
            if let Err(e) = change.replace(&self.root, false) {
                self.rollback(i)?;
                return Err(e);
            }
        }
        Ok(())
    }

    fn rollback(&self, count: usize) -> Result<()> {
        let mut result = Ok(());
        for change in self.changes[..count].iter().rev() {
            if change.replace(&self.root, true).is_err() {
                result = Err(RECOVERY)
            }
        }
        result
    }

    pub(super) fn compensate(&self) -> Result<()> {
        self.rollback(self.changes.len())
    }
}

impl Change {
    fn replace(&self, root: &Path, reverse: bool) -> Result<()> {
        let (expected, wanted) = if reverse {
            (&self.original, &self.current)
        } else {
            (&self.current, &self.original)
        };
        self.target.replace(
            root,
            &self.path,
            expected.as_deref(),
            wanted.as_deref(),
            reverse,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_after_the_first_mutation_compensates_without_overwriting_the_edit() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let first = root.join("first");
        let second = root.join("second");
        fs::write(&first, b"agent").unwrap();
        fs::write(&second, b"user").unwrap();
        let plan = Plan {
            root: root.clone(),
            changes: [first.clone(), second.clone()]
                .into_iter()
                .map(|path| Change {
                    target: Target::capture(&root, &path).unwrap(),
                    path,
                    current: Some(b"agent".to_vec()),
                    original: Some(b"prior".to_vec()),
                })
                .collect(),
        };
        assert_eq!(plan.apply(), Err(CONFLICT));
        assert_eq!(fs::read(first).unwrap(), b"agent");
        assert_eq!(fs::read(second).unwrap(), b"user");
    }

    #[cfg(unix)]
    #[test]
    fn swapped_parent_is_refused_even_with_identical_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        fs::create_dir(root.join("nested")).unwrap();
        let path = root.join("nested/file");
        fs::write(&path, b"after").unwrap();
        let target = Target::capture(&root, &path).unwrap();
        fs::rename(root.join("nested"), root.join("moved")).unwrap();
        fs::create_dir(root.join("nested")).unwrap();
        fs::write(&path, b"after").unwrap();
        assert_eq!(
            target.replace(&root, &path, Some(b"after"), None, false),
            Err(CONFLICT)
        );
        assert_eq!(fs::read(path).unwrap(), b"after");
        assert_eq!(fs::read(root.join("moved/file")).unwrap(), b"after");
    }

    #[test]
    fn compensation_does_not_delete_a_same_content_user_replacement() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let path = root.join("restored");
        let target = Target::capture(&root, &path).unwrap();
        let plan = Plan {
            root: root.clone(),
            changes: vec![Change {
                target,
                path: path.clone(),
                original: Some(b"prior".to_vec()),
                current: None,
            }],
        };
        plan.apply().unwrap();
        fs::write(root.join("new"), b"prior").unwrap();
        fs::rename(root.join("new"), &path).unwrap();
        assert_eq!(plan.compensate(), Err(RECOVERY));
        assert_eq!(fs::read(path).unwrap(), b"prior");
    }

    #[test]
    fn missing_file_preview_is_bound_to_the_parent_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let parent = root.join("nested");
        fs::create_dir(&parent).unwrap();
        let path = parent.join("restored");
        let capture = || {
            Plan {
                root: root.clone(),
                changes: vec![Change {
                    target: Target::capture(&root, &path).unwrap(),
                    path: path.clone(),
                    original: Some(vec![1]),
                    current: None,
                }],
            }
            .file_state()
            .unwrap()
        };
        let before = capture();
        fs::rename(&parent, root.join("old")).unwrap();
        fs::create_dir(&parent).unwrap();
        assert_ne!(before, capture());
    }

    #[test]
    fn rejects_foreign_and_ambiguous_destinations() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let outside = tempfile::tempdir().unwrap();
        assert_eq!(
            destination(&root, &outside.path().join("file")),
            Err(UNSAFE)
        );
        assert_eq!(destination(&root, &root.join("../file")), Err(UNSAFE));
        assert_eq!(destination(&root, &root.join(".git/config")), Err(UNSAFE));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside.path(), root.join("link")).unwrap();
            assert_eq!(destination(&root, &root.join("link/file")), Err(UNSAFE));
        }
    }
}
