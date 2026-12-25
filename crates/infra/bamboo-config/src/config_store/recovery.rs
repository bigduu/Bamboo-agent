//! Bound diagnostic fields to filenames, digests, revisions and counts.
//! No configuration keys, command lines, values or validation details are logged.
use super::*;
use serde_json::Value;

pub(super) const WRONG_FORMAT: &str = "managed settings require the editable section store";

/// The marker is only a reason to decline legacy access. It never grants
/// authority to accept credentials or skip validation of the live bytes.
pub(super) fn guard_legacy(path: &Path) -> ConfigStoreResult<()> {
    let Some(section) = path
        .file_name()
        .and_then(|s| s.to_str())
        .and_then(crate::SectionId::from_file_name)
        .filter(|id| id.uses_plain_file())
    else {
        return Ok(());
    };
    match std::fs::symlink_metadata(editable::state_path(path)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => {
            tracing::warn!(
                file = section.descriptor().file_name,
                actor = std::process::id(),
                "rejected legacy configuration access to an observed plain section"
            );
            Err(ConfigStoreError::Validation(WRONG_FORMAT.into()))
        }
    }
}

pub(super) fn quarantined(
    file: &AtomicFileStore,
    copy: &Path,
    primary: &[u8],
    error: &serde_json::Error,
) {
    let revision = editable::last_revision(file.path()).ok().flatten();
    tracing::warn!(file = ?file.path().file_name(), copy = ?copy.file_name(),
        actor = std::process::id(), trigger = ?error.classify(),
        line = error.line(), column = error.column(), ?revision,
        digest = %hex::encode(Sha256::digest(primary)),
        "preserved malformed configuration in a quarantine copy");
}

/// Count removed map entries and shortened lists without exposing their names.
pub(super) fn removed(before: &Value, after: &Value) -> usize {
    match before {
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| after.get(key).map_or(1, |next| removed(value, next)))
            .sum(),
        Value::Array(items) => items
            .len()
            .saturating_sub(after.as_array().map_or(0, Vec::len)),
        _ => 0,
    }
}

pub(super) fn report_removals(
    path: &Path,
    before: &Value,
    after: &Value,
    revision: u64,
    operation: &str,
) {
    let removed_entries = removed(before, after);
    if removed_entries > 0 {
        tracing::warn!(file = ?path.file_name(), actor = std::process::id(),
            operation, revision, removed_entries, "configuration entries removed");
    }
}
