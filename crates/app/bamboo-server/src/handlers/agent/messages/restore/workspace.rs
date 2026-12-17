//! Prepare a bounded, reversible set of byte changes before touching any file.
use bamboo_agent_core::{agent::Role, Session};
use bamboo_tools::tools::file_change::{
    ensure_no_symlink_components,
    receipt::{digest, Receipt},
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::{Read, Write},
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

struct Change {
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
        let mut calls = HashSet::new();
        for m in &session.messages[keep..] {
            for call in m.tool_calls.iter().flatten() {
                let name = &call.function.name;
                let tool = bamboo_tools::resolve_alias(name).unwrap_or(name);
                if matches!(tool, "Write" | "Edit" | "Delete") && !calls.insert(call.id.as_str()) {
                    return Err(MISSING);
                }
            }
        }
        for m in session.messages[keep..]
            .iter()
            .rev()
            .filter(|m| matches!(m.role, Role::Tool))
        {
            let call = m.tool_call_id.as_deref().unwrap_or_default();
            let payload = serde_json::from_str::<Value>(&m.content).ok();
            let checkpoint = payload.as_ref().and_then(|v| v.get("checkpoint"));
            if !calls.remove(call) {
                if checkpoint.is_some() {
                    return Err(MISSING);
                }
                continue;
            }
            if call.is_empty() || m.tool_success == Some(false) {
                return Err(MISSING);
            }
            let key = checkpoint
                .and_then(|v| v.get("receipt_v1"))
                .and_then(Value::as_str)
                .ok_or(MISSING)?;
            let receipt = Receipt::load(key).map_err(|_| MISSING)?;
            if receipt.session != session.id || receipt.call != call || receipt.workspace != root {
                return Err(UNSAFE);
            }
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
        if !calls.is_empty() {
            return Err(MISSING);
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
        let path = &self.path;
        destination(root, path)?;
        let mut limit = MAX_BYTES;
        if read(path, &mut limit)? != *expected {
            return Err(CONFLICT);
        }
        let Some(bytes) = wanted else {
            return fs::remove_file(path).map_err(|_| FAILED);
        };
        let mut temp =
            tempfile::NamedTempFile::new_in(path.parent().ok_or(UNSAFE)?).map_err(|_| FAILED)?;
        temp.write_all(bytes).map_err(|_| FAILED)?;
        if let Some(meta) = inspect(path)? {
            temp.as_file()
                .set_permissions(meta.permissions())
                .map_err(|_| FAILED)?;
        }
        temp.as_file().sync_all().map_err(|_| FAILED)?;
        destination(root, path)?;
        let mut limit = MAX_BYTES;
        if read(path, &mut limit)? != *expected {
            return Err(CONFLICT);
        }
        if expected.is_some() {
            temp.persist(path)
        } else {
            temp.persist_noclobber(path)
        }
        .map_err(|_| FAILED)?;
        Ok(())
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
            root,
            changes: [first.clone(), second.clone()]
                .into_iter()
                .map(|path| Change {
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
