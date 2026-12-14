//! An optional native alternative for editing existing code. The Worker
//! delivers a reviewable unified diff to an explicitly declared new path.
use super::*;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PatchSource {
    pub file_path: String,
    pub sha256: String,
}

pub(super) fn render(
    store: &store::FileStore,
    board: &Snapshot,
    assignment: &Assignment,
    op: &FileOperation,
    source: &PatchSource,
) -> Result<FileOperation> {
    let FileOperation::Write {
        file_path,
        content,
        expected_sha256: None,
    } = op
    else {
        return Err(Error::InvalidTransition(
            "A proposal needs an absent output".into(),
        ));
    };
    let workspace = assignment
        .workspace
        .as_ref()
        .ok_or_else(|| Error::ScopeDenied("No Assignment workspace".into()))?;
    let relative = |path: &str| {
        Path::new(path)
            .strip_prefix(&workspace.worktree)
            .ok()
            .and_then(Path::to_str)
            .map(str::to_owned)
            .ok_or_else(|| Error::ScopeDenied("Path outside the worktree".into()))
    };
    let out = relative(file_path)?;
    let name = relative(&source.file_path)?;
    if !assignment.allowed_tools.contains("Read")
        || !assignment.allowed_tools.contains("Write")
        || !board.tickets[&assignment.work_id]
            .required_new_files
            .contains(&out)
        || !out.ends_with(".patch")
        || !valid_relative_input(&name)
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._/-+".contains(&b))
    {
        return Err(Error::ScopeDenied(
            "Require Read, Write, a simple worktree source and a declared .patch output".into(),
        ));
    }
    let path = Path::new(&source.file_path);
    let root = file_root(store, workspace, path)?;
    let (dir, leaf) = physical::parent(root, path)?;
    let bytes = physical::read(&dir, &leaf)?
        .ok_or(Error::RevisionConflict)?
        .bytes;
    if content_hash(&bytes) != source.sha256 {
        return Err(Error::RevisionConflict);
    }
    let before = std::str::from_utf8(&bytes)
        .map_err(|_| Error::InvalidTransition("A patch requires UTF-8 source".into()))?;
    if before == content || before.contains('\0') || content.contains('\0') {
        return Err(Error::InvalidTransition(
            "A proposal requires changed text".into(),
        ));
    }
    let range = |text: &str| {
        if text.is_empty() {
            "0,0".to_owned()
        } else {
            format!("1,{}", text.split_inclusive('\n').count())
        }
    };
    let mut patch = format!(
        "Source SHA-256: {}\n--- a/{name}\n+++ b/{name}\n@@ -{} +{} @@\n",
        source.sha256,
        range(before),
        range(content)
    );
    for (prefix, text) in [('-', before), ('+', content.as_str())] {
        for line in text.split_inclusive('\n') {
            patch.push(prefix);
            patch.push_str(line);
            if !line.ends_with('\n') {
                patch.push_str("\n\\ No newline at end of file\n");
            }
            if patch.len() > FILE_BYTES_LIMIT {
                return Err(Error::ContextBudgetExceeded);
            }
        }
    }
    Ok(FileOperation::Write {
        file_path: file_path.clone(),
        content: patch,
        expected_sha256: None,
    })
}
