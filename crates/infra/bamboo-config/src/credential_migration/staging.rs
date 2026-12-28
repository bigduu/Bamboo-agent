//! File preparation for migrations and exact edits. Each caller retains its
//! own validation and decision about when the durable manifest may be published.

use super::*;

pub(super) struct Staging {
    stage_dir: PathBuf,
    backup_dir: PathBuf,
    manifest: MigrationManifest,
}

impl Staging {
    pub(super) fn create(data_dir: &Path) -> ConfigStoreResult<Self> {
        let transaction_id = Uuid::new_v4().to_string();
        let stage_dir_name = format!("{STAGE_PREFIX}{transaction_id}");
        let stage_dir = data_dir.join(&stage_dir_name);
        let backup_dir = data_dir.join(format!("{BACKUP_PREFIX}{transaction_id}"));
        create_private_dir(&stage_dir)?;
        create_private_dir(&backup_dir)?;
        sync_dir(data_dir)?;

        Ok(Self {
            stage_dir,
            backup_dir,
            manifest: MigrationManifest {
                version: MIGRATION_VERSION,
                transaction_id,
                stage_dir: stage_dir_name,
                state: MigrationState::Pending,
                exact_scope: None,
                migration_scope: None,
                provider_instance_deletion: None,
                source_attestation: BTreeMap::new(),
                files: Vec::new(),
            },
        })
    }

    pub(super) fn names(&self) -> BTreeSet<String> {
        self.manifest
            .files
            .iter()
            .map(|file| file.name.clone())
            .collect()
    }

    // The arguments mirror the durable manifest record at every call site; a
    // builder would obscure which original/candidate pair is covered by the hash.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn add(
        &mut self,
        name: &str,
        candidate: &[u8],
        original: Option<&[u8]>,
        sensitive: bool,
        migration_generation: Option<u64>,
        install_mode: InstallMode,
        expected_revision: Option<u64>,
    ) -> ConfigStoreResult<&mut StagedFile> {
        AtomicFileStore::new(self.stage_dir.join(name))
            .sensitive(sensitive)
            .write_bytes_without_backup(candidate)?;
        if let Some(original) = original {
            let plaintext = std::str::from_utf8(original).map_err(|_| {
                ConfigStoreError::Validation(
                    "migration backup source is not valid UTF-8".to_string(),
                )
            })?;
            let encrypted = crate::encryption::encrypt(plaintext).map_err(|error| {
                legacy_crypto_store_error(error, || {
                    "migration backup encryption failed".to_string()
                })
            })?;
            let protected_backup = serde_json::to_vec_pretty(&serde_json::json!({
                "version": 1,
                "ciphertext": encrypted,
            }))?;
            AtomicFileStore::new(self.backup_dir.join(name))
                .sensitive(true)
                .write_bytes_without_backup(&protected_backup)?;
        }
        self.manifest.files.push(StagedFile {
            name: name.to_string(),
            staged_name: name.to_string(),
            sha256: sha256(candidate),
            original_sha256: original.map(sha256),
            original_present: Some(original.is_some()),
            migration_generation,
            sensitive,
            install_mode,
            expected_revision,
            transaction_base_sha256: None,
            touched_credential_refs: Vec::new(),
            required_credential_refs: Vec::new(),
            touched_env_names: Vec::new(),
        });
        Ok(self.manifest.files.last_mut().expect("file just staged"))
    }

    pub(super) fn credentials(
        &mut self,
        candidate: &[u8],
        original: Option<&[u8]>,
    ) -> ConfigStoreResult<()> {
        self.add(
            CREDENTIALS_FILE,
            candidate,
            original,
            true,
            None,
            InstallMode::Migration,
            None,
        )?;
        Ok(())
    }

    pub(super) fn seal(self) -> ConfigStoreResult<MigrationManifest> {
        restrict_directory_files_to_owner(&self.stage_dir)?;
        restrict_directory_files_to_owner(&self.backup_dir)?;
        sync_dir(&self.stage_dir)?;
        sync_dir(&self.backup_dir)?;

        Ok(self.manifest)
    }
}

/// Ordinary migrations install credentials first, followed by each planned
/// section in the caller's order. Keep the original revisions with their bytes.
pub(super) fn install_sections(
    data_dir: &Path,
    credentials: &[u8],
    original: Option<&[u8]>,
    sections: impl IntoIterator<Item = PlannedSection>,
    scope: Option<MigrationScope>,
    #[cfg(test)] fault: Option<MigrationFault>,
) -> ConfigStoreResult<()> {
    let mut staging = Staging::create(data_dir)?;
    staging.credentials(credentials, original)?;
    for section in sections {
        staging.add(
            section.name,
            &section.bytes,
            Some(&section.original),
            false,
            Some(section.migration_generation),
            InstallMode::Migration,
            None,
        )?;
    }
    let mut pending = staging.seal()?;
    pending.migration_scope = scope;
    install_migration(
        data_dir,
        pending,
        #[cfg(test)]
        fault,
    )
}

/// Exact edits must check for concurrent writes after journaling. Only
/// migration paths may go directly from the journal to the commit marker.
pub(super) fn install_migration(
    data_dir: &Path,
    mut manifest: MigrationManifest,
    #[cfg(test)] fault: Option<MigrationFault>,
) -> ConfigStoreResult<()> {
    #[cfg(test)]
    if fault == Some(MigrationFault::AfterStaging) {
        return Err(injected_fault());
    }
    write_manifest(data_dir.join(JOURNAL_FILE), &manifest)?;
    #[cfg(test)]
    if fault == Some(MigrationFault::AfterJournal) {
        return Err(injected_fault());
    }
    write_manifest(data_dir.join(MANIFEST_FILE), &manifest)?;
    #[cfg(test)]
    if manifest.migration_scope == Some(MigrationScope::FacadeCompound) {
        run_facade_compound_after_manifest_test_hook(data_dir);
    }
    #[cfg(test)]
    if fault == Some(MigrationFault::AfterManifest) {
        return Err(injected_fault());
    }
    install_pending(
        data_dir,
        &mut manifest,
        None,
        #[cfg(test)]
        fault,
    )?;
    finish_transaction(data_dir, manifest)
}
