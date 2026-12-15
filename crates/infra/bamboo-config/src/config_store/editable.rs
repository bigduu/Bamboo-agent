//! Plain settings are the only data authority. A private digest remembers the
//! last API precondition across processes and restarts, never the settings.
//! All operations here run under the corresponding section's file lock.
use super::*;
use serde_json::Value;

#[derive(Serialize, Deserialize)]
struct Observation {
    revision: u64,
    digest: String,
}

fn digest(value: &Value) -> ConfigStoreResult<String> {
    let mut canonical = value.clone();
    canonical.sort_all_objects();
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&canonical)?)))
}

fn state_path(path: &Path) -> PathBuf {
    path.with_file_name(format!(
        ".{}.state",
        path.file_name().unwrap().to_string_lossy()
    ))
}

fn previous(path: &Path) -> ConfigStoreResult<Option<Observation>> {
    crate::credential_migration::read_section_attestation_target(&state_path(path))?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(Into::into))
        .transpose()
}

fn record(path: &Path, observation: Observation) -> ConfigStoreResult<()> {
    AtomicFileStore::new(state_path(path))
        .sensitive(true)
        .install_bytes(&serde_json::to_vec(&observation)?)
}

// Share previews already hold a read lock and must not touch any file.
pub(crate) fn preview_revision(path: &Path, value: &Value, floor: u64) -> ConfigStoreResult<u64> {
    Ok(observation(path, value, floor)?.0.revision)
}

fn observation(path: &Path, value: &Value, floor: u64) -> ConfigStoreResult<(Observation, bool)> {
    let digest = digest(value)?;
    let revision = match previous(path)? {
        Some(old) if old.digest == digest && old.revision >= floor => return Ok((old, false)),
        Some(old) if old.digest != digest => floor.max(
            old.revision
                .checked_add(1)
                .ok_or_else(|| ConfigStoreError::Validation("revision counter exhausted".into()))?,
        ),
        _ => floor,
    };
    Ok((Observation { revision, digest }, true))
}

fn observe(path: &Path, value: &Value, floor: u64) -> ConfigStoreResult<u64> {
    let (state, changed) = observation(path, value, floor)?;
    let revision = state.revision;
    if changed {
        record(path, state)?;
    }
    Ok(revision)
}

pub(super) fn observe_bytes(path: &Path, bytes: &[u8], floor: u64) -> ConfigStoreResult<u64> {
    observe(path, &contents(bytes)?, floor)
}

pub(crate) fn contents(bytes: &[u8]) -> ConfigStoreResult<Value> {
    let mut value: Value = serde_json::from_slice(bytes)?;
    if structurally_observed_revision(bytes).is_some() {
        value = value["data"].take();
    }
    Ok(value)
}

/// Transaction backups must identify the last good snapshot even when the
/// primary is plain JSON. Never stamp an unobserved edit with a stale counter.
pub(super) fn backup_bytes(path: &Path, bytes: &[u8]) -> ConfigStoreResult<Vec<u8>> {
    let data: Value = serde_json::from_slice(bytes)?;
    let plain = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(crate::SectionId::from_file_name)
        .is_some_and(crate::SectionId::uses_plain_file);
    if plain && structurally_observed_revision(bytes).is_none() {
        if let Some(state) = previous(path)? {
            if state.digest == digest(&data)? {
                return Ok(serde_json::to_vec_pretty(&RevisionedDocument {
                    schema_version: crate::section_facade::SECTION_SCHEMA_VERSION,
                    revision: state.revision,
                    data,
                })?);
            }
        }
    }
    Ok(serde_json::to_vec_pretty(&data)?)
}

// A typed projection may omit extension fields that a newer editor understands.
// Keep these on object edits. Replaced lists are atomic.
pub(super) fn keep_unmodeled(output: &mut Value, typed: &Value, raw: &Value) {
    if output == typed {
        *output = raw.clone();
        return;
    }
    if let (Some(dest), Some(old), Some(source)) =
        (output.as_object_mut(), typed.as_object(), raw.as_object())
    {
        for (key, raw) in source {
            match (dest.get_mut(key), old.get(key)) {
                (Some(next), Some(before)) => keep_unmodeled(next, before, raw),
                (None, None) => {
                    dest.insert(key.clone(), raw.clone());
                }
                _ => {}
            }
        }
    }
}

pub(super) fn install(
    file: &AtomicFileStore,
    data: &Value,
    revision: u64,
    expected: Option<&[u8]>,
) -> ConfigStoreResult<()> {
    let bytes = serde_json::to_vec_pretty(data)?;
    let state = Observation {
        digest: digest(data)?,
        revision,
    };
    file.install_checked(file.path(), &bytes, None, || {
        if crate::credential_migration::read_section_attestation_target(file.path())?.as_deref()
            != expected
        {
            return Err(ConfigStoreError::Conflict {
                expected: revision.saturating_sub(1),
                actual: revision,
            });
        }
        Ok(())
    })?;
    // On interruption, observing the new contents will also advance the old base.
    record(file.path(), state).map_err(|_| {
        ConfigStoreError::CommitIndeterminate(
            "settings installed but their API precondition could not be recorded".into(),
        )
    })
}

/// Strip only a complete validated legacy envelope. Raw input (including its
/// whitespace), invalid edits and future schemas are never rewritten.
pub(crate) fn migrate(path: &Path, name: &str, baseline: u64) -> ConfigStoreResult<()> {
    let file = AtomicFileStore::new(path);
    let _lock = file.lock()?;
    migrate_locked(path, name, baseline)
}

pub(crate) fn migrate_locked(path: &Path, name: &str, baseline: u64) -> ConfigStoreResult<()> {
    let file = AtomicFileStore::new(path);
    let Some(bytes) = crate::credential_migration::read_section_attestation_target(path)? else {
        return Ok(());
    };
    let Ok(revision) = crate::section_facade::validate_section_envelope(name, &bytes, 0) else {
        return Ok(());
    };
    let document: RevisionedDocument<Value> = serde_json::from_slice(&bytes)?;
    let revision = observe(path, &document.data, baseline.max(revision))?;
    install(&file, &document.data, revision, Some(&bytes))
}

/// Preserve the exact source bytes for transaction CAS and the encrypted
/// rollback journal. Only the in-memory planner requires a legacy envelope.
pub(crate) fn exact_input(path: &Path, bytes: &[u8]) -> ConfigStoreResult<u64> {
    let file = AtomicFileStore::new(path);
    let _lock = file.lock()?;
    if crate::credential_migration::read_section_attestation_target(path)?.as_deref() != Some(bytes)
    {
        return Err(ConfigStoreError::Validation(
            "settings changed while planning a transaction".into(),
        ));
    }
    observe_bytes(
        path,
        bytes,
        structurally_observed_revision(bytes).unwrap_or_default(),
    )
}
