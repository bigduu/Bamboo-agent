//! Plain settings are the only data authority. A private digest remembers the
//! last API precondition across processes and restarts, never the settings.
//! All operations here run under the corresponding section's file lock.
use super::*;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
struct Observation {
    revision: u64,
    digest: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    bindings: BTreeMap<String, Binding>,
}

#[derive(Serialize, Deserialize)]
struct Binding {
    origins: BTreeSet<String>,
    ciphertext_hash: Option<String>,
}

// Preserve the last approved destination across manual edits and restarts.
// Never store a URL (which can itself contain secrets), key, or ciphertext.
// A credential transaction publishes a fresh ciphertext before its validated
// provider envelope is converted back to plain JSON.
fn check_bindings(
    path: &Path,
    value: &Value,
    state: &mut Observation,
    transaction: bool,
) -> ConfigStoreResult<()> {
    if path.file_name().and_then(|s| s.to_str()) != Some("providers.json") {
        return Ok(());
    }
    let mut origins = BTreeMap::<String, BTreeSet<String>>::new();
    let mut collect = |kind: &str, provider: &Value| {
        let origin = crate::provider_instance::provider_origin(provider["base_url"].as_str());
        let hash = hex::encode(Sha256::digest(format!("{kind}\0{origin}")));
        if let Some(reference) = provider["credential_ref"].as_str() {
            origins
                .entry(reference.into())
                .or_default()
                .insert(hash.clone());
        }
        if provider["api_key_from_env"] == true {
            origins
                .entry(format!("env:{kind}"))
                .or_default()
                .insert(hash);
        }
    };
    for kind in ["openai", "anthropic", "gemini", "bodhi"] {
        collect(kind, &value[kind]);
    }
    if let Some(instances) = value["provider_instances"].as_object() {
        for instance in instances.values() {
            if let Some(kind) = instance["provider_type"].as_str() {
                collect(kind, instance);
            }
        }
    }
    if origins.is_empty() {
        return Ok(());
    }
    let credentials: Value = crate::credential_migration::read_section_attestation_target(
        &path.with_file_name("credentials.json"),
    )?
    .and_then(|bytes| serde_json::from_slice(&bytes).ok())
    .unwrap_or_default();
    for (reference, origins) in origins {
        let ciphertext_hash = credentials["data"]["entries"][&reference]["ciphertext"]
            .as_str()
            .map(|s| hex::encode(Sha256::digest(s.as_bytes())));
        if let Some(bound) = state.bindings.get(&reference) {
            let replaced = transaction
                && ciphertext_hash.is_some()
                && ciphertext_hash != bound.ciphertext_hash;
            if !replaced && !origins.is_subset(&bound.origins) {
                return Err(ConfigStoreError::Validation(
                    "Changing provider origin requires a new API key".into(),
                ));
            }
            if !replaced && ciphertext_hash.is_none() {
                continue;
            }
        }
        state.bindings.insert(
            reference,
            Binding {
                origins,
                ciphertext_hash,
            },
        );
    }
    Ok(())
}

fn digest(value: &Value) -> ConfigStoreResult<String> {
    let mut canonical = value.clone();
    canonical.sort_all_objects();
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&canonical)?)))
}

pub(super) fn state_path(path: &Path) -> PathBuf {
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

pub(super) fn last_revision(path: &Path) -> ConfigStoreResult<Option<u64>> {
    Ok(previous(path)?.map(|state| state.revision))
}

pub(super) fn matching_revision(path: &Path, bytes: &[u8]) -> ConfigStoreResult<u64> {
    let state = previous(path)?
        .ok_or_else(|| ConfigStoreError::Validation(recovery::WRONG_FORMAT.into()))?;
    if state.digest != digest(&contents(bytes)?)? {
        return Err(ConfigStoreError::Validation(recovery::WRONG_FORMAT.into()));
    }
    Ok(state.revision)
}

fn record(path: &Path, observation: &Observation) -> ConfigStoreResult<()> {
    AtomicFileStore::new(state_path(path))
        .sensitive(true)
        .install_bytes(&serde_json::to_vec(observation)?)
}

// Share previews already hold a read lock and must not touch any file.
pub(crate) fn preview_revision(path: &Path, value: &Value, floor: u64) -> ConfigStoreResult<u64> {
    Ok(observation(path, value, floor, false)?.0.revision)
}

fn observation(
    path: &Path,
    value: &Value,
    floor: u64,
    publishing: bool,
) -> ConfigStoreResult<(Observation, bool)> {
    let digest = digest(value)?;
    let mut state = previous(path)?.unwrap_or_else(|| Observation {
        revision: floor,
        digest: String::new(),
        bindings: BTreeMap::new(),
    });
    if !publishing
        && state.digest == digest
        && state.revision >= floor
        && (!state.bindings.is_empty()
            || path.file_name().and_then(|s| s.to_str()) != Some("providers.json"))
    {
        return Ok((state, false));
    }
    let changed = state.digest != digest || state.revision < floor;
    if !state.digest.is_empty() && state.digest != digest {
        state.revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| ConfigStoreError::Validation("revision counter exhausted".into()))?;
    }
    state.digest = digest;
    state.revision = floor.max(state.revision);
    check_bindings(path, value, &mut state, publishing)?;
    let changed = changed || !state.bindings.is_empty();
    Ok((state, changed))
}

fn observe(path: &Path, value: &Value, floor: u64, publishing: bool) -> ConfigStoreResult<u64> {
    let (state, changed) = observation(path, value, floor, publishing)?;
    let revision = state.revision;
    if changed {
        let previous = previous(path)?;
        record(path, &state)?;
        if let Some(old) =
            previous.filter(|old| old.revision != revision || old.digest != state.digest)
        {
            let old_digest = (old.digest.len() == 64
                && old.digest.bytes().all(|b| b.is_ascii_hexdigit()))
            .then_some(old.digest.as_str());
            tracing::info!(file = ?path.file_name(), actor = std::process::id(),
                old_revision = old.revision, revision, ?old_digest,
                new_digest = %state.digest, publishing, "reconciled editable configuration");
        }
    }
    Ok(revision)
}

pub(super) fn observe_bytes(path: &Path, bytes: &[u8], floor: u64) -> ConfigStoreResult<u64> {
    observe(path, &contents(bytes)?, floor, false)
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
    let (mut state, _) = observation(file.path(), data, 0, false)?;
    state.revision = revision;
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
    record(file.path(), &state).map_err(|_| {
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
    migrate_locked(path, name, baseline, false)
}

// Only validated transaction completion can authorize rebinding. Never
// infer permission from a revision number in a user-provided document.
pub(crate) fn publish_locked(path: &Path, name: &str) -> ConfigStoreResult<()> {
    migrate_locked(path, name, 0, true)
}

pub(crate) fn publish(path: &Path, name: &str) -> ConfigStoreResult<()> {
    let file = AtomicFileStore::new(path);
    let _lock = file.lock()?;
    publish_locked(path, name)
}

fn migrate_locked(
    path: &Path,
    name: &str,
    baseline: u64,
    publishing: bool,
) -> ConfigStoreResult<()> {
    let file = AtomicFileStore::new(path);
    let Some(bytes) = crate::credential_migration::read_section_attestation_target(path)? else {
        return Ok(());
    };
    let Ok(revision) = crate::section_facade::validate_section_envelope(name, &bytes, 0) else {
        return Ok(());
    };
    let document: RevisionedDocument<Value> = serde_json::from_slice(&bytes)?;
    let revision = observe(path, &document.data, baseline.max(revision), publishing)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn manual_edit_cannot_redirect_a_key_even_after_restart_or_with_a_forged_revision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("providers.json");
        let credentials = dir.path().join("credentials.json");
        let rotate = |ciphertext| {
            let doc = json!({"data":{"entries":{"provider_instance.work.api_key":{"ciphertext":ciphertext}}}});
            std::fs::write(&credentials, doc.to_string()).unwrap();
        };
        let endpoint = |base_url| {
            json!({"provider_instances":{"work":{
                "provider_type":"openai","base_url":base_url,"credential_ref":"provider_instance.work.api_key"
            }}})
        };
        rotate("one");
        let first = endpoint("https://Example.org/v1");
        observe(&path, &first, 0, false).unwrap();
        let same = endpoint("https://example.org:443/new");
        observe(&path, &same, 0, false).unwrap();
        let other = endpoint("https://example.org:8443/v1");
        assert!(observe(&path, &other, 900, false).is_err());
        assert!(observe(&path, &other, 901, true).is_err());
        rotate("two");
        assert!(observe(&path, &other, 902, false).is_err());
        observe(&path, &other, 903, true).unwrap();
        assert!(observe(&path, &same, 0, false).is_err());
        assert!(observe(&path, &endpoint("http://example.org:8443/v1"), 0, false).is_err());
        assert!(observe(&path, &endpoint("https://other.example:8443/v1"), 0, false).is_err());
        assert!(!std::fs::read_to_string(state_path(&path))
            .unwrap()
            .contains("example.org"));
    }
}
