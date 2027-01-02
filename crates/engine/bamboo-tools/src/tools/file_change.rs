mod line_diff;
pub(crate) use line_diff::LineDiff;
pub mod receipt;
use super::read_tracker::{self, MutationSlot};
use bamboo_agent_core::{ToolCtx, ToolError};
use bamboo_domain::ResultContext;
use chrono::Utc;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const CONTEXT_LINES: usize = 3;
const MAX_DIFF_LINES: usize = 400;
const MAX_DIFF_CHARS: usize = 64_000;

pub async fn read_existing_bytes(path: &Path) -> Result<Option<Vec<u8>>, ToolError> {
    match tokio::fs::read(path).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(ToolError::Execution(format!(
            "Failed to read file before checkpoint: {error}"
        ))),
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum AtomicWriteExpectation<'a> {
    /// Preserve the historical behavior for callers without a read-before-write
    /// baseline.
    Unchecked,
    /// Refuse to replace a path that appeared after the caller observed it as
    /// missing.
    Missing,
    /// Refuse to replace a path unless its bytes still exactly match the version
    /// used to compute the mutation.
    Exact(&'a [u8]),
}

pub fn ensure_no_symlink_components(path: &Path) -> Result<(), ToolError> {
    let mut current = PathBuf::new();
    let mut normal_component_depth = 0usize;

    for component in path.components() {
        current.push(component.as_os_str());
        if matches!(component, std::path::Component::Normal(_)) {
            normal_component_depth += 1;
        }
        match std::fs::symlink_metadata(&current) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    // macOS commonly exposes canonical paths through top-level aliases
                    // such as `/tmp` -> `/private/tmp` and `/var` -> `/private/var`.
                    // Allow only that first segment alias; reject deeper symlink hops.
                    if normal_component_depth == 1 {
                        continue;
                    }
                    return Err(ToolError::Execution(format!(
                        "Refusing to write through symlinked path component: {}",
                        bamboo_config::paths::path_to_display_string(&current)
                    )));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(error) => {
                return Err(ToolError::Execution(format!(
                    "Failed to inspect path component {}: {}",
                    bamboo_config::paths::path_to_display_string(&current),
                    error
                )));
            }
        }
    }

    Ok(())
}

pub async fn atomic_write_text(path: &Path, content: &str) -> Result<(), ToolError> {
    atomic_write_text_with_expectation(path, content, AtomicWriteExpectation::Unchecked).await
}

pub(crate) async fn atomic_write_text_with_expectation(
    path: &Path,
    content: &str,
    expectation: AtomicWriteExpectation<'_>,
) -> Result<(), ToolError> {
    ToolError::invalid_if(!path.is_absolute(), "file path must be absolute")?;

    let target = path.to_owned();
    let parent = tokio::task::spawn_blocking(move || {
        ensure_no_symlink_components(&target)?;
        let parent = target.parent().ok_or_else(|| {
            ToolError::Execution(format!(
                "Target path has no parent directory: {}",
                bamboo_config::paths::path_to_display_string(&target)
            ))
        })?;
        std::fs::create_dir_all(parent)
            .map_err_context("Failed to create parent directory", ToolError::Execution)?;
        ensure_no_symlink_components(&target)?;
        Ok::<_, ToolError>(parent.to_owned())
    })
    .await
    .map_err_context("File preparation worker failed", ToolError::Execution)??;

    let tmp_path = parent.join(format!(
        ".{}.tmp-{}",
        sanitize_file_name(path),
        uuid::Uuid::new_v4()
    ));
    let content_bytes = content.as_bytes();

    let write_result = async {
        let mut tmp_file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .await.map_err_context("Failed to create temporary file", ToolError::Execution)?;

        tmp_file
            .write_all(content_bytes)
            .await.map_err_context("Failed to write temporary file", ToolError::Execution)?;
        tmp_file
            .flush()
            .await.map_err_context("Failed to flush temporary file", ToolError::Execution)?;
        tmp_file
            .sync_all()
            .await.map_err_context("Failed to sync temporary file", ToolError::Execution)?;

        let writer = crate::parallel::reserve_replacement(path).await;
        if let Ok(metadata) = tokio::fs::symlink_metadata(path).await {
            if metadata.file_type().is_symlink() {
                return Err(ToolError::Execution(format!(
                    "Refusing to overwrite symlink target: {}",
                    bamboo_config::paths::path_to_display_string(path)
                )));
            }
        }

        // Validate as late as the portable temp-file + rename strategy allows:
        // after the replacement is fully written and synced, immediately before
        // rename. This closes the larger validation -> temp-write/fsync window.
        // The Exact check still has an unavoidable check -> rename race: an
        // external write in that interval can be overwritten. Post-write
        // verification only controls tracker advancement; it cannot detect or
        // recover an external version that our rename replaced.
        match expectation {
            AtomicWriteExpectation::Unchecked => {}
            AtomicWriteExpectation::Missing => {
                match tokio::fs::symlink_metadata(path).await {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Ok(_) => {
                        return Err(ToolError::execution("Target file was created concurrently; call Read before Write"));
                    }
                    Err(error) => {
                        return Err(ToolError::Execution(format!(
                            "Failed to verify that the target is still missing: {error}"
                        )));
                    }
                }
            }
            AtomicWriteExpectation::Exact(expected) => {
                let file = tokio::fs::File::open(path).await.map_err_context("Target file changed before atomic replacement; call Read again", ToolError::Execution)?;
                let max_bytes = u64::try_from(expected.len()).unwrap_or(u64::MAX);
                let mut reader = file.take(max_bytes.saturating_add(1));
                let mut current = Vec::new();
                reader.read_to_end(&mut current).await.map_err_context("Target file changed before atomic replacement; call Read again", ToolError::Execution)?;
                ToolError::fail_if(current != expected, "Target file changed before atomic replacement; call Read again")?;
            }
        }

        // Dropping the async caller cannot cancel an OS rename. Transfer
        // the reservation to its worker until the actual replacement ends.
        let tmp_path = tmp_path.clone();
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let _writer = writer;
            match std::fs::rename(&tmp_path, &path) {
                Ok(()) => Ok(()),
                #[cfg(windows)]
                Err(error) if std::fs::metadata(&path).is_ok() => {
                    // This inherited remove+rename fallback is not atomic and has
                    // the same check -> replacement race described above.
                    std::fs::remove_file(&path).map_err(|remove_error| {
                        ToolError::Execution(format!(
                            "Failed to replace target file (rename failed with {error}; remove failed with {remove_error})"
                        ))
                    })?;
                    std::fs::rename(&tmp_path, &path).map_err_context("Failed to replace target file after remove", ToolError::Execution)
                }
                Err(error) => Err(ToolError::Execution(format!(
                    "Failed to atomically replace target file: {error}"
                ))),
            }
        }).await.map_err_context("File replacement worker failed", ToolError::Execution)?
    }
    .await;

    if write_result.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    } else {
        super::exec_command::OutputRecovery::committed(
            path,
            matches!(expectation, AtomicWriteExpectation::Missing),
        )
        .await;
    }

    write_result
}

/// Keep the verified Read bytes as both checkpoint source and replacement
/// precondition. Only a session creating a new file has a slot without bytes.
pub(super) async fn commit_text(
    ctx: &ToolCtx,
    operation: &str,
    file_path: &str,
    previous: Option<&[u8]>,
    slot: Option<&MutationSlot>,
    updated: &str,
) -> Result<Value, ToolError> {
    let path = Path::new(file_path);
    let mut checkpoint = create_checkpoint(path, previous).await?;
    let expectation = match (slot, previous) {
        (None, _) => AtomicWriteExpectation::Unchecked,
        (Some(_), None) => AtomicWriteExpectation::Missing,
        (Some(_), Some(bytes)) => AtomicWriteExpectation::Exact(bytes),
    };
    atomic_write_text_with_expectation(path, updated, expectation).await?;
    read_tracker::verify_committed_write(operation, file_path, slot, updated.as_bytes()).await?;
    receipt::record(
        ctx,
        operation,
        path,
        previous,
        updated.as_bytes(),
        &mut checkpoint,
    )
    .await;
    Ok(checkpoint)
}

pub async fn create_checkpoint(
    path: &Path,
    previous_bytes: Option<&[u8]>,
) -> Result<Value, ToolError> {
    let Some(bytes) = previous_bytes else {
        return Ok(json!({
            "created": false,
            "reason": "file_did_not_exist"
        }));
    };

    let now = Utc::now();
    let date_dir = now.format("%Y%m%d").to_string();
    let timestamp = now.format("%Y%m%dT%H%M%S%.3fZ").to_string();
    let checkpoint_id = uuid::Uuid::new_v4().to_string();
    let file_name = sanitize_file_name(path);
    let checkpoint_root = bamboo_config::paths::bamboo_dir()
        .join("checkpoints")
        .join(date_dir);

    tokio::fs::create_dir_all(&checkpoint_root)
        .await
        .map_err_context(
            "Failed to create checkpoint directory",
            ToolError::Execution,
        )?;

    let checkpoint_path = checkpoint_root.join(format!(
        "{timestamp}-{checkpoint_id}-{file_name}.checkpoint"
    ));
    tokio::fs::write(&checkpoint_path, bytes)
        .await
        .map_err_context("Failed to write checkpoint file", ToolError::Execution)?;

    Ok(json!({
        "created": true,
        "id": checkpoint_id,
        "path": bamboo_config::paths::path_to_display_string(&checkpoint_path),
        "size_bytes": bytes.len()
    }))
}

pub fn bytes_to_lossy_text(previous_bytes: Option<&[u8]>) -> String {
    previous_bytes
        .map(|bytes| String::from_utf8_lossy(bytes).to_string())
        .unwrap_or_default()
}

pub fn workspace_for_file(file_path: &Path) -> String {
    let workspace = file_path.parent().unwrap_or(file_path);
    bamboo_config::paths::path_to_display_string(workspace)
}

pub fn build_file_change_payload(
    operation: &str,
    file_path: &Path,
    message: String,
    checkpoint: Value,
    previous_text: &str,
    updated_text: &str,
) -> String {
    build_file_change_payload_value(
        operation,
        file_path,
        message,
        checkpoint,
        previous_text,
        updated_text,
    )
    .to_string()
}

pub fn build_file_change_payload_value(
    operation: &str,
    file_path: &Path,
    message: String,
    checkpoint: Value,
    previous_text: &str,
    updated_text: &str,
) -> Value {
    LineDiff::new(previous_text, updated_text).payload(operation, file_path, message, checkpoint)
}

pub fn touched_line_count(previous_text: &str, updated_text: &str) -> usize {
    if previous_text == updated_text {
        return 0;
    }
    LineDiff::new(previous_text, updated_text).touched_lines()
}

fn sanitize_file_name(path: &Path) -> String {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file")
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '.' || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_reports_trailing_newline_changes() {
        let diff = LineDiff::new("hello\n", "hello").unified("/tmp/demo.txt");
        assert_eq!(diff["old_trailing_newline"], true);
        assert_eq!(diff["new_trailing_newline"], false);
        let unified = diff["unified"].as_str().unwrap_or_default();
        assert!(unified.contains("trailing newline"));
    }

    #[test]
    fn touched_line_count_reports_added_plus_removed_lines() {
        assert_eq!(touched_line_count("a\nb\nc\n", "a\nx\ny\nc\n"), 3);
        assert_eq!(touched_line_count("same\n", "same\n"), 0);
    }

    #[tokio::test]
    async fn competing_replacements_cannot_both_commit_the_same_base() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.txt");
        tokio::fs::write(&path, "base").await.unwrap();
        let (a, b) = tokio::join!(
            atomic_write_text_with_expectation(
                &path,
                "left",
                AtomicWriteExpectation::Exact(b"base")
            ),
            atomic_write_text_with_expectation(
                &path,
                "right",
                AtomicWriteExpectation::Exact(b"base")
            ),
        );
        assert_ne!(a.is_ok(), b.is_ok());
        assert_eq!(
            tokio::fs::read_to_string(path).await.unwrap(),
            if a.is_ok() { "left" } else { "right" }
        );
    }

    #[tokio::test]
    async fn guarded_atomic_write_rejects_unexpected_existing_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("guarded.txt");
        tokio::fs::write(&path, "external").await.unwrap();

        let result = atomic_write_text_with_expectation(
            &path,
            "replacement",
            AtomicWriteExpectation::Exact(b"expected"),
        )
        .await;

        assert!(
            matches!(result, Err(ToolError::Execution(message)) if message.contains("changed"))
        );
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), "external");
    }

    #[tokio::test]
    async fn guarded_atomic_write_rejects_a_concurrently_created_target() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("created.txt");
        tokio::fs::write(&path, "external").await.unwrap();

        let result = atomic_write_text_with_expectation(
            &path,
            "replacement",
            AtomicWriteExpectation::Missing,
        )
        .await;

        assert!(
            matches!(result, Err(ToolError::Execution(message)) if message.contains("created concurrently"))
        );
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), "external");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn atomic_write_rejects_intermediate_and_final_symlinks() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let linked_dir = workspace.path().join("linked-dir");
        symlink(external.path(), &linked_dir).unwrap();
        let intermediate_target = linked_dir.join("intermediate.txt");
        let intermediate = atomic_write_text(&intermediate_target, "nope").await;
        assert!(
            matches!(intermediate, Err(ToolError::Execution(message)) if message.contains("symlinked"))
        );
        assert!(!external.path().join("intermediate.txt").exists());

        let real = workspace.path().join("real.txt");
        let linked_file = workspace.path().join("linked-file.txt");
        tokio::fs::write(&real, "external").await.unwrap();
        symlink(&real, &linked_file).unwrap();
        let final_component = atomic_write_text(&linked_file, "nope").await;
        assert!(matches!(
            final_component,
            Err(ToolError::Execution(message)) if message.contains("symlink")
        ));
        assert_eq!(tokio::fs::read_to_string(&real).await.unwrap(), "external");
    }
}
