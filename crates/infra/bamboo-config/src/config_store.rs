//! Durable, revisioned JSON persistence and immutable live section snapshots.
//!
//! This module is intentionally independent from the compatibility [`crate::Config`]
//! facade. A section owns its file, validation, revision and last-known-good
//! snapshot; callers only publish a new snapshot after the durable commit succeeds.

pub(crate) mod editable;
#[cfg(any(target_os = "macos", all(test, unix)))]
mod macos;
mod recovery;
#[cfg(test)]
mod recovery_tests;

use std::collections::{BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use notify::Event;
#[cfg(not(target_os = "macos"))]
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

const DEFAULT_BACKUP_GENERATIONS: usize = 3;

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AtomicWriteFault {
    DiskFullDuringWrite,
    FileSync,
    Rename,
    DirectorySync,
}

#[derive(Debug, Error)]
pub enum ConfigStoreError {
    #[error("configuration I/O failed")]
    Io(#[from] std::io::Error),
    #[error("configuration document is invalid")]
    Json(#[from] serde_json::Error),
    #[error("configuration revision conflict: expected {expected}, actual {actual}")]
    Conflict { expected: u64, actual: u64 },
    #[error("configuration validation failed: {0}")]
    Validation(String),
    #[error(transparent)]
    LegacyCredential(#[from] crate::config_crypto::LegacyCredentialError),
    /// The caller cannot prove whether the durable commit point won. Callers
    /// that own an external side effect must retain it until recovery resolves
    /// the transaction instead of compensating as if commit definitely failed.
    #[error("configuration commit outcome is indeterminate: {0}")]
    CommitIndeterminate(String),
    #[error("configuration watch failed")]
    Watch(#[from] notify::Error),
}

pub type ConfigStoreResult<T> = Result<T, ConfigStoreError>;

fn read_diagnostic(error: &ConfigStoreError) -> String {
    if let ConfigStoreError::Json(json) = error {
        if json.line() > 0 {
            return format!(
                "invalid JSON at line {}, column {}",
                json.line(),
                json.column()
            );
        }
    }
    "section could not be parsed or read".into()
}

pub(crate) fn repairable_live_lkg_error(error: &ConfigStoreError) -> bool {
    match error {
        ConfigStoreError::Json(_) => true,
        ConfigStoreError::Validation(message) => {
            message != "document schema is newer than this runtime"
                && message != recovery::WRONG_FORMAT
        }
        ConfigStoreError::Io(_)
        | ConfigStoreError::Conflict { .. }
        | ConfigStoreError::LegacyCredential(_)
        | ConfigStoreError::CommitIndeterminate(_)
        | ConfigStoreError::Watch(_) => false,
    }
}

/// Low-level atomic file writer shared by versioned stores and legacy JSON
/// sidecars. It serializes writers across processes with an advisory lock.
#[derive(Debug, Clone)]
pub struct AtomicFileStore {
    path: PathBuf,
    sensitive: bool,
    backup_generations: usize,
    #[cfg(test)]
    test_fault: Option<AtomicWriteFault>,
}

impl AtomicFileStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            sensitive: false,
            backup_generations: DEFAULT_BACKUP_GENERATIONS,
            #[cfg(test)]
            test_fault: None,
        }
    }

    pub fn sensitive(mut self, sensitive: bool) -> Self {
        self.sensitive = sensitive;
        self
    }

    pub fn backup_generations(mut self, generations: usize) -> Self {
        self.backup_generations = generations;
        self
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn write_json<T>(&self, value: &T) -> ConfigStoreResult<()>
    where
        T: Serialize + DeserializeOwned,
    {
        let bytes = serde_json::to_vec_pretty(value)?;
        let _lock = self.lock()?;
        self.commit_bytes_locked(&bytes, |previous| {
            let parsed: T = serde_json::from_slice(previous)?;
            Ok(serde_json::to_vec_pretty(&parsed)?)
        })
    }

    pub fn write_bytes_without_backup(&self, bytes: &[u8]) -> ConfigStoreResult<()> {
        let _lock = self.lock()?;
        self.install_bytes(bytes)
    }

    /// Install bytes only when the current file still matches the caller's
    /// staged base. The comparison and atomic replacement share the file's
    /// advisory lock, serializing Bamboo/API/CLI writers. Raw editors do not
    /// participate in that lock; callers that import editor writes must also
    /// use watcher/snapshot conflict handling.
    pub fn write_bytes_if_hash(
        &self,
        expected_sha256: &str,
        bytes: &[u8],
    ) -> ConfigStoreResult<bool> {
        let _lock = self.lock()?;
        let current = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        if hex::encode(Sha256::digest(&current)) != expected_sha256 {
            return Ok(false);
        }
        self.install_bytes(bytes)?;
        Ok(true)
    }

    /// Presence-aware CAS used by the facade compound migration. `None`
    /// means the target must still be absent; `Some(hash)` means it must be a
    /// regular file with exactly that content hash. Unlike the legacy hash
    /// helper, an absent file is never equivalent to an existing empty file.
    /// The guarantee is bounded by the advisory-lock protocol: an unrelated
    /// writer that ignores the lock is observed only if it wins before this
    /// comparison or writes after the atomic replacement.
    pub(crate) fn write_bytes_if_state(
        &self,
        expected_sha256: Option<&str>,
        bytes: &[u8],
    ) -> ConfigStoreResult<bool> {
        let _lock = self.lock()?;
        self.write_bytes_if_state_locked(expected_sha256, bytes)
    }

    fn write_bytes_if_state_locked(
        &self,
        expected_sha256: Option<&str>,
        bytes: &[u8],
    ) -> ConfigStoreResult<bool> {
        let current = match std::fs::read(&self.path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        let matches = match (expected_sha256, current.as_deref()) {
            (None, None) => true,
            (Some(expected), Some(current)) => hex::encode(Sha256::digest(current)) == expected,
            (None, Some(_)) | (Some(_), None) => false,
        };
        if !matches {
            return Ok(false);
        }
        self.install_bytes(bytes)?;
        Ok(true)
    }

    /// Remove the target only when it still matches the caller's expected
    /// contents. Used by transaction rollback so an external edit can never be
    /// deleted between validation and cleanup.
    pub(crate) fn remove_if_hash(&self, expected_sha256: &str) -> ConfigStoreResult<bool> {
        let _lock = self.lock()?;
        let current = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(error.into()),
        };
        if hex::encode(Sha256::digest(&current)) != expected_sha256 {
            return Ok(false);
        }
        std::fs::remove_file(&self.path)?;
        sync_parent(self.path.parent().unwrap_or_else(|| Path::new(".")))?;
        Ok(true)
    }

    /// Hash-CAS install that also preserves the ordinary last-known-good
    /// backup generations. Transaction replay remains idempotent because the
    /// caller skips this method once the target already matches its candidate.
    pub fn write_bytes_if_hash_with_backup(
        &self,
        expected_sha256: &str,
        bytes: &[u8],
    ) -> ConfigStoreResult<bool> {
        let _lock = self.lock()?;
        let current = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        if hex::encode(Sha256::digest(&current)) != expected_sha256 {
            return Ok(false);
        }
        self.commit_bytes_locked(bytes, |previous| {
            editable::backup_bytes(&self.path, previous)
        })?;
        Ok(true)
    }

    fn lock(&self) -> ConfigStoreResult<FileLock> {
        let lock = self.lock_unchecked()?;
        // A writer may have passed its outer transaction guard before a
        // share commit, then waited here. Recheck under the file lock so a
        // crashed pending share cannot be overwritten by that queued writer.
        crate::credential_migration::share_transaction::ensure_no_pending_share_member(&self.path)?;
        Ok(lock)
    }

    /// The share coordinator already owns the migration lock and obtains all
    /// participating file locks in one fixed order before taking its snapshot.
    /// The returned handle installs without re-locking the same descriptor.
    pub(crate) fn lock_for_share_transaction(self) -> ConfigStoreResult<LockedShareFileStore> {
        let lock = FileLock(crate::credential_migration::share_transaction::lock_member(
            &self.path,
        )?);
        Ok(LockedShareFileStore {
            store: self,
            _lock: lock,
        })
    }

    fn lock_unchecked(&self) -> ConfigStoreResult<FileLock> {
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        create_dir(parent, self.sensitive)?;
        let lock_path = sibling_suffix(&self.path, "lock");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        #[cfg(windows)]
        if self.sensitive {
            if set_sensitive_windows_acl(&lock_path).is_err() {
                tracing::warn!("failed to harden a sensitive configuration lock ACL");
            }
        }
        file.lock()?;
        Ok(FileLock(file))
    }

    fn commit_bytes_locked<F>(&self, bytes: &[u8], sanitize_previous: F) -> ConfigStoreResult<()>
    where
        F: FnOnce(&[u8]) -> ConfigStoreResult<Vec<u8>>,
    {
        if self.path.exists() {
            let previous = std::fs::read(&self.path)?;
            if let Ok(sanitized) = sanitize_previous(&previous) {
                self.rotate_backups()?;
                self.install_at_with_mode(
                    &self.backup_path(0),
                    &sanitized,
                    existing_file_mode(&self.path),
                )?;
            }
        }
        self.install_bytes(bytes)
    }

    fn install_bytes(&self, bytes: &[u8]) -> ConfigStoreResult<()> {
        self.install_at(&self.path, bytes)
    }

    fn install_at(&self, target: &Path, bytes: &[u8]) -> ConfigStoreResult<()> {
        self.install_at_with_mode(target, bytes, None)
    }

    fn install_at_with_mode(
        &self,
        target: &Path,
        bytes: &[u8],
        inherited_mode: Option<u32>,
    ) -> ConfigStoreResult<()> {
        self.install_checked(target, bytes, inherited_mode, || Ok(()))
    }

    fn install_checked(
        &self,
        target: &Path,
        bytes: &[u8],
        inherited_mode: Option<u32>,
        check: impl FnOnce() -> ConfigStoreResult<()>,
    ) -> ConfigStoreResult<()> {
        let parent = target.parent().unwrap_or_else(|| Path::new("."));
        create_dir(parent, self.sensitive)?;
        #[cfg(unix)]
        let preserved_mode = if self.sensitive {
            None
        } else {
            match (existing_file_mode(target), inherited_mode) {
                (Some(existing), Some(inherited)) => Some(existing & inherited),
                (Some(existing), None) => Some(existing),
                (None, inherited) => inherited,
            }
        };
        #[cfg(not(unix))]
        let _ = inherited_mode;
        let file_name = target
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("config.json");
        let temp_path = parent.join(format!(".{file_name}.tmp.{}", Uuid::new_v4()));
        let mut cleanup = TempCleanup(Some(temp_path.clone()));

        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // 0666 lets the process umask choose permissions for a new ordinary
            // file. Sensitive files are always owner-only.
            options.mode(if self.sensitive { 0o600 } else { 0o666 });
        }
        let mut file = options.open(&temp_path)?;
        #[cfg(test)]
        if self.test_fault == Some(AtomicWriteFault::DiskFullDuringWrite) {
            return Err(std::io::Error::other("injected disk-full write failure").into());
        }
        file.write_all(bytes)?;
        #[cfg(test)]
        if self.test_fault == Some(AtomicWriteFault::FileSync) {
            return Err(std::io::Error::other("injected file fsync failure").into());
        }
        file.sync_all()?;
        drop(file);

        #[cfg(unix)]
        set_file_mode(&temp_path, self.sensitive, preserved_mode)?;
        #[cfg(windows)]
        if self.sensitive && set_sensitive_windows_acl(&temp_path).is_err() {
            tracing::warn!("failed to harden a sensitive configuration file ACL");
        }

        #[cfg(test)]
        if self.test_fault == Some(AtomicWriteFault::Rename) {
            return Err(std::io::Error::other("injected rename failure").into());
        }
        #[cfg(test)]
        if self.test_fault == Some(AtomicWriteFault::DirectorySync) {
            return Err(std::io::Error::other("injected parent-directory fsync failure").into());
        }
        // Preflight the platform's parent-directory durability operation before
        // crossing the visible rename commit point. The post-rename sync below
        // then persists that directory entry.
        sync_parent(parent)?;
        check()?;
        replace_path(&temp_path, target)?;
        cleanup.0 = None;
        sync_parent(parent)?;
        Ok(())
    }

    fn rotate_backups(&self) -> ConfigStoreResult<()> {
        if self.backup_generations == 0 {
            return Ok(());
        }
        for generation in (1..self.backup_generations).rev() {
            let from = self.backup_path(generation - 1);
            let to = self.backup_path(generation);
            if from.exists() {
                replace_path(&from, &to)?;
            }
        }
        Ok(())
    }

    fn backup_path(&self, generation: usize) -> PathBuf {
        if generation == 0 {
            sibling_suffix(&self.path, "bak")
        } else {
            sibling_suffix(&self.path, &format!("bak.{generation}"))
        }
    }

    fn quarantine_primary_locked(
        &self,
        primary: &[u8],
        error: &serde_json::Error,
    ) -> ConfigStoreResult<PathBuf> {
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        let file_name = self
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("config.json");
        let prefix = format!("{file_name}.corrupt.");
        for entry in std::fs::read_dir(parent)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(&prefix))
                && std::fs::read(entry.path()).ok().as_deref() == Some(primary)
            {
                return Ok(entry.path());
            }
        }
        let quarantine = sibling_suffix(&self.path, &format!("corrupt.{}", Uuid::new_v4()));
        self.install_at_with_mode(&quarantine, primary, existing_file_mode(&self.path))?;
        recovery::quarantined(self, &quarantine, primary, error);
        Ok(quarantine)
    }
}

pub(crate) struct LockedShareFileStore {
    store: AtomicFileStore,
    _lock: FileLock,
}

impl LockedShareFileStore {
    pub(crate) fn write_bytes_if_state(
        &self,
        expected_sha256: Option<&str>,
        bytes: &[u8],
    ) -> ConfigStoreResult<bool> {
        self.store
            .write_bytes_if_state_locked(expected_sha256, bytes)
    }
}

struct FileLock(File);

impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

struct TempCleanup(Option<PathBuf>);

impl Drop for TempCleanup {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RevisionedDocument<T> {
    schema_version: u32,
    revision: u64,
    data: T,
}

fn structurally_observed_revision(bytes: &[u8]) -> Option<u64> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let object = value.as_object()?;
    if !object.contains_key("schema_version")
        || !object.contains_key("revision")
        || !object.contains_key("data")
    {
        return None;
    }
    let schema_version = object.get("schema_version")?.as_u64()?;
    u32::try_from(schema_version).ok()?;
    object.get("revision")?.as_u64()
}

#[derive(Debug, Clone)]
pub struct StoredValue<T> {
    pub data: T,
    pub revision: u64,
    /// The exact primary or backup file that supplied `data`.
    pub source_path: PathBuf,
    pub recovered_from_backup: bool,
    pub quarantine_path: Option<PathBuf>,
    /// True when an external edit reused/went behind the live revision and the
    /// store durably rewrote it with a fresh monotonic revision.
    pub normalized_external_revision: bool,
}

type RawValidatorFn = dyn Fn(&serde_json::Value) -> Result<(), String> + Send + Sync;

#[derive(Clone)]
struct RawDataValidator(Arc<RawValidatorFn>);

impl std::fmt::Debug for RawDataValidator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RawDataValidator(..)")
    }
}

enum DocumentDecodeError {
    Store(ConfigStoreError),
    RawValidation(String),
}

impl DocumentDecodeError {
    fn into_store_error(self) -> ConfigStoreError {
        match self {
            Self::Store(error) => error,
            Self::RawValidation(message) => ConfigStoreError::Validation(message),
        }
    }
}

/// A versioned JSON store with compare-and-swap writes.
#[derive(Debug, Clone)]
pub struct AtomicJsonStore<T> {
    file: AtomicFileStore,
    schema_version: u32,
    raw_validator: Option<RawDataValidator>,
    editable: bool,
    _marker: std::marker::PhantomData<T>,
}

enum CommitAuthority<'a, T> {
    RevisionOnly,
    LiveSnapshot(&'a T),
    LiveLkg(u64),
    RetainedLiveSnapshot { revision: u64, data: &'a T },
}

impl<T> CommitAuthority<'_, T> {
    fn repair_revision(&self) -> Option<u64> {
        match self {
            Self::LiveLkg(revision) | Self::RetainedLiveSnapshot { revision, .. } => {
                Some(*revision)
            }
            Self::RevisionOnly | Self::LiveSnapshot(_) => None,
        }
    }

    fn retained_data(&self) -> Option<&T> {
        match self {
            Self::RetainedLiveSnapshot { data, .. } => Some(data),
            _ => None,
        }
    }
}

impl<T> AtomicJsonStore<T>
where
    T: Clone + Serialize + DeserializeOwned,
{
    pub fn new(path: impl Into<PathBuf>, schema_version: u32) -> Self {
        Self {
            file: AtomicFileStore::new(path),
            schema_version,
            raw_validator: None,
            editable: false,
            _marker: std::marker::PhantomData,
        }
    }

    pub fn sensitive(mut self, sensitive: bool) -> Self {
        self.file = self.file.sensitive(sensitive);
        self
    }

    /// Validate the exact serialized `data` value before it is materialized as
    /// `T` or committed. The validator runs while the store's file lock is held.
    pub fn with_raw_validator<F>(mut self, validate: F) -> Self
    where
        F: Fn(&serde_json::Value) -> Result<(), String> + Send + Sync + 'static,
    {
        self.raw_validator = Some(RawDataValidator(Arc::new(validate)));
        self
    }

    pub(crate) fn editable(mut self) -> Self {
        self.editable = true;
        self
    }

    pub fn path(&self) -> &Path {
        self.file.path()
    }

    pub fn load(&self) -> ConfigStoreResult<Option<StoredValue<T>>> {
        self.load_validated(|_| Ok(()))
    }

    pub fn load_validated<F>(&self, validate: F) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        let _lock = self.file.lock()?;
        self.load_validated_locked(&validate)
    }

    /// Load a revisioned document while accepting the pre-section-store raw
    /// `T` shape as revision zero. This is intentionally opt-in: callers use
    /// it only while migrating a legacy sidecar in place.
    pub fn load_validated_allowing_unversioned<F>(
        &self,
        validate: F,
    ) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        let _lock = self.file.lock()?;
        self.load_validated_compatible_locked(&validate)
    }

    fn load_validated_compatible_locked<F>(
        &self,
        validate: &F,
    ) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.load_locked(validate, true)
    }

    fn load_validated_locked<F>(&self, validate: &F) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.load_locked(validate, self.editable)
    }

    fn load_locked<F>(
        &self,
        validate: &F,
        compatible: bool,
    ) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        // A legacy reader must never infer revision zero or authorize a
        // backup repair once the section belongs to the editable facade.
        let read_only = !self.editable && recovery::managed(self.path())?;
        let Some(primary) =
            crate::credential_migration::read_section_attestation_target(self.path())?
        else {
            return Ok(None);
        };
        let decode = |bytes: &[u8]| {
            if compatible || read_only {
                self.decode_compatible_document_bytes(bytes)
            } else {
                self.decode_document_bytes(bytes)
            }
        };
        match decode(&primary).and_then(|document| {
            validate(&document.data)
                .map_err(|message| {
                    DocumentDecodeError::Store(ConfigStoreError::Validation(message))
                })
                .map(|_| document)
        }) {
            Ok(document) => Ok(Some(StoredValue {
                data: document.data,
                revision: if self.editable {
                    editable::observe_bytes(self.path(), &primary, document.revision)?
                } else if read_only {
                    editable::matching_revision(self.path(), &primary)?
                } else {
                    document.revision
                },
                source_path: self.path().to_path_buf(),
                recovered_from_backup: false,
                quarantine_path: None,
                normalized_external_revision: false,
            })),
            Err(DocumentDecodeError::RawValidation(message)) => {
                Err(ConfigStoreError::Validation(message))
            }
            Err(DocumentDecodeError::Store(primary_error)) => {
                // Type/schema failures and rejected edits are not evidence of
                // malformed bytes. Never replace valid settings with a backup.
                if read_only {
                    return Err(primary_error);
                }
                let quarantine_path = match &primary_error {
                    ConfigStoreError::Json(error) if error.is_syntax() || error.is_eof() => {
                        Some(self.file.quarantine_primary_locked(&primary, error)?)
                    }
                    _ if self.editable
                        || (recovery::plain_section(self.path())
                            && structurally_observed_revision(&primary).is_none()) =>
                    {
                        return Err(primary_error)
                    }
                    _ => None,
                };
                for generation in 0..self.file.backup_generations {
                    let backup = self.file.backup_path(generation);
                    if let Ok(document) = std::fs::read(&backup)
                        .map_err(|error| DocumentDecodeError::Store(ConfigStoreError::Io(error)))
                        .and_then(|bytes| decode(&bytes))
                        .and_then(|document| {
                            validate(&document.data)
                                .map_err(|message| {
                                    DocumentDecodeError::Store(ConfigStoreError::Validation(
                                        message,
                                    ))
                                })
                                .map(|_| document)
                        })
                    {
                        tracing::warn!(
                            file = ?self.path().file_name(), generation, revision = document.revision,
                            actor = std::process::id(), quarantined = quarantine_path.is_some(),
                            "configuration backup selected after primary rejection"
                        );
                        return Ok(Some(StoredValue {
                            data: document.data,
                            revision: document.revision,
                            source_path: backup,
                            recovered_from_backup: true,
                            quarantine_path,
                            normalized_external_revision: false,
                        }));
                    }
                }
                Err(primary_error)
            }
        }
    }

    /// Reload plain settings without modifying the source. Only transaction
    /// documents still normalize external revisions in their envelope.
    pub fn load_validated_for_reload<F>(
        &self,
        current_revision: u64,
        current_data: &T,
        validate: F,
    ) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.reload_locked_candidate(current_revision, current_data, validate, self.editable)
    }

    /// Legacy-compatible counterpart of [`Self::load_validated_for_reload`].
    /// A changed raw sidecar is upgraded durably to the revisioned envelope
    /// before it can become the next live snapshot.
    pub fn load_validated_for_reload_allowing_unversioned<F>(
        &self,
        current_revision: u64,
        current_data: &T,
        validate: F,
    ) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.reload_locked_candidate(current_revision, current_data, validate, true)
    }

    fn reload_locked_candidate<F>(
        &self,
        current_revision: u64,
        current_data: &T,
        validate: F,
        compatible: bool,
    ) -> ConfigStoreResult<Option<StoredValue<T>>>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        let _lock = self.file.lock()?;
        let Some(mut stored) = self.load_locked(&validate, compatible)? else {
            return Ok(None);
        };
        if stored.recovered_from_backup {
            return Ok(Some(stored));
        }

        let before = serde_json::to_value(current_data)?;
        let after = serde_json::to_value(&stored.data)?;
        let content_changed = before != after;
        if stored.revision < current_revision
            || (stored.revision == current_revision && content_changed)
        {
            let revision = current_revision.checked_add(1).ok_or_else(|| {
                ConfigStoreError::Validation("revision counter exhausted".to_string())
            })?;
            if self.editable {
                tracing::warn!(file = ?self.path().file_name(), current_revision,
                    observed_revision = stored.revision, actor = std::process::id(),
                    "configuration revision went backwards or was reused, retaining the live snapshot");
                return Err(ConfigStoreError::Conflict {
                    expected: current_revision,
                    actual: stored.revision,
                });
            }
            self.commit_document_locked(revision, stored.data.clone(), compatible)?;
            stored.revision = revision;
            stored.normalized_external_revision = true;
        }
        if self.editable && content_changed {
            recovery::report_removals(self.path(), &before, &after, stored.revision, "reload");
        }
        Ok(Some(stored))
    }

    pub fn commit<F>(
        &self,
        expected_revision: u64,
        candidate: T,
        validate: F,
    ) -> ConfigStoreResult<u64>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.commit_validated(
            expected_revision,
            candidate,
            validate,
            false,
            CommitAuthority::RevisionOnly,
        )
    }

    /// CAS commit that treats an existing pre-envelope raw `T` document as
    /// revision zero and upgrades it atomically on the first successful write.
    pub fn commit_allowing_unversioned<F>(
        &self,
        expected_revision: u64,
        candidate: T,
        validate: F,
    ) -> ConfigStoreResult<u64>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.commit_validated(
            expected_revision,
            candidate,
            validate,
            true,
            CommitAuthority::RevisionOnly,
        )
    }

    /// CAS commit for a live section. In addition to the public revision token,
    /// the durable primary must still contain the immutable data snapshot from
    /// which the caller derived `candidate`. This closes the watcher race where
    /// an external editor reuses a revision with different content.
    pub(crate) fn commit_from_live_snapshot<F>(
        &self,
        expected_revision: u64,
        expected_data: &T,
        candidate: T,
        validate: F,
    ) -> ConfigStoreResult<u64>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.commit_validated(
            expected_revision,
            candidate,
            validate,
            false,
            CommitAuthority::LiveSnapshot(expected_data),
        )
    }

    /// Repair a missing or invalid primary from a caller-owned in-memory LKG.
    /// The caller must hold its publication lock and prove that
    /// `expected_revision` is still the currently published trusted snapshot.
    /// A valid primary always remains authoritative; missing/invalid durable
    /// state may be replaced only above both the live and observed floors.
    pub(crate) fn commit_from_live_lkg<F>(
        &self,
        expected_revision: u64,
        candidate: T,
        validate: F,
    ) -> ConfigStoreResult<u64>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.commit_validated(
            expected_revision,
            candidate,
            validate,
            false,
            CommitAuthority::LiveLkg(expected_revision),
        )
    }

    /// Repair a missing or invalid primary from a process-local immutable
    /// snapshot that was previously loaded from a validated durable document.
    /// The caller serializes publication and decides whether the snapshot still
    /// carries explicit repair authority.
    fn commit_from_retained_live_snapshot<F>(
        &self,
        expected_revision: u64,
        expected_data: &T,
        candidate: T,
        validate: F,
    ) -> ConfigStoreResult<u64>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        self.commit_validated(
            expected_revision,
            candidate,
            validate,
            false,
            CommitAuthority::RetainedLiveSnapshot {
                revision: expected_revision,
                data: expected_data,
            },
        )
    }

    fn commit_validated<F>(
        &self,
        expected_revision: u64,
        candidate: T,
        validate: F,
        allow_unversioned: bool,
        authority: CommitAuthority<'_, T>,
    ) -> ConfigStoreResult<u64>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        validate(&candidate).map_err(ConfigStoreError::Validation)?;
        if let Some(retained_data) = authority.retained_data() {
            // Force the immutable repair base through the same serializable
            // representation used for content-authority comparisons. The
            // private API is intentionally unavailable without this snapshot.
            serde_json::to_value(retained_data)?;
        }
        let _lock = self.file.lock()?;
        self.commit_validated_locked(
            expected_revision,
            candidate,
            validate,
            allow_unversioned,
            authority,
            0,
        )
    }

    /// The caller owns this store's file lock and has validated the candidate.
    fn commit_validated_locked<F>(
        &self,
        expected_revision: u64,
        candidate: T,
        validate: F,
        allow_unversioned: bool,
        authority: CommitAuthority<'_, T>,
        minimum_revision: u64,
    ) -> ConfigStoreResult<u64>
    where
        F: Fn(&T) -> Result<(), String>,
    {
        let candidate_data = serde_json::to_value(&candidate)?;
        self.validate_raw_data(&candidate_data)
            .map_err(ConfigStoreError::Validation)?;
        // Capture structurally issued revisions before the recovery loader may
        // quarantine an invalid primary. The result matters only when recovery
        // actually selects a backup; a healthy primary remains the sole CAS
        // authority and is not blocked by an unrelated unreadable backup.
        let repair_revision = authority.repair_revision();
        let observed_revision_floor = if repair_revision.is_some() {
            Ok(self.observed_revision_floor_locked()?)
        } else {
            self.observed_revision_floor_locked()
        };
        let expected_bytes = if self.editable {
            crate::credential_migration::read_section_attestation_target(self.path())?
        } else {
            None
        };
        let loaded = if allow_unversioned {
            self.load_validated_compatible_locked(&validate)
        } else {
            self.load_validated_locked(&validate)
        };
        let stored = match loaded {
            Ok(stored) => stored,
            Err(error) if repair_revision.is_some() && repairable_live_lkg_error(&error) => None,
            Err(error) => return Err(error),
        };
        let durable_revision = stored.as_ref().map_or(0, |stored| stored.revision);
        if repair_revision.is_some()
            && stored
                .as_ref()
                .is_some_and(|stored| !stored.recovered_from_backup)
        {
            return Err(ConfigStoreError::Conflict {
                expected: expected_revision,
                actual: durable_revision,
            });
        }
        if let (CommitAuthority::LiveSnapshot(expected_data), Some(stored)) =
            (&authority, stored.as_ref())
        {
            if !stored.recovered_from_backup
                && stored.revision == expected_revision
                && serde_json::to_value(&stored.data)? != serde_json::to_value(expected_data)?
            {
                return Err(ConfigStoreError::Conflict {
                    expected: expected_revision,
                    actual: durable_revision,
                });
            }
        }
        let actual = match (stored.as_ref(), repair_revision) {
            (Some(stored), Some(live_revision))
                if stored.recovered_from_backup && durable_revision <= live_revision =>
            {
                live_revision
            }
            (None, Some(live_revision)) => live_revision,
            _ => durable_revision,
        };
        if actual != expected_revision {
            return Err(ConfigStoreError::Conflict {
                expected: expected_revision,
                actual,
            });
        }
        // A recovered backup is necessarily older than every unusable
        // generation in front of it. Keep accepting the revision that reads
        // reported to the caller for CAS, but allocate above those already
        // issued generations so a stale client can never match a repaired
        // document through revision ABA.
        let revision_floor = match stored.as_ref() {
            Some(stored) if stored.recovered_from_backup => {
                self.revision_floor(stored)?.max(observed_revision_floor?)
            }
            Some(stored) => stored.revision,
            None if self.editable || repair_revision.is_some() => observed_revision_floor?,
            None => 0,
        }
        .max(actual)
        .max(minimum_revision);
        let revision = revision_floor.checked_add(1).ok_or_else(|| {
            ConfigStoreError::Validation("revision counter exhausted".to_string())
        })?;
        if self.editable {
            let mut output = candidate_data;
            if let (Some(old), Some(bytes)) = (
                stored.as_ref().filter(|value| !value.recovered_from_backup),
                expected_bytes.as_deref(),
            ) {
                let raw = editable::contents(bytes)?;
                let typed = serde_json::to_value(&old.data)?;
                editable::keep_unmodeled(&mut output, &typed, &raw);
                self.validate_raw_data(&output)
                    .map_err(ConfigStoreError::Validation)?;
                if serde_json::to_value(serde_json::from_value::<T>(output.clone())?)?
                    != serde_json::to_value(&candidate)?
                {
                    return Err(ConfigStoreError::Validation(
                        "edit conflicts with a legacy field".into(),
                    ));
                }
                if self.file.backup_generations != 0 {
                    let backup = serde_json::to_vec_pretty(&RevisionedDocument {
                        schema_version: self.schema_version,
                        revision: old.revision,
                        data: raw,
                    })?;
                    self.file.rotate_backups()?;
                    self.file.install_at_with_mode(
                        &self.file.backup_path(0),
                        &backup,
                        existing_file_mode(self.path()),
                    )?;
                }
            }
            let repairing = repair_revision.is_some()
                || stored
                    .as_ref()
                    .is_some_and(|value| value.recovered_from_backup);
            let before = if repairing {
                // The selected backup can be older than the retained live
                // configuration. Compare against what the user last saw.
                let live = match authority {
                    CommitAuthority::LiveSnapshot(value) => Some(value),
                    _ => authority.retained_data(),
                };
                live.or_else(|| stored.as_ref().map(|s| &s.data))
                    .map(serde_json::to_value)
                    .transpose()?
            } else {
                expected_bytes
                    .as_deref()
                    .map(editable::contents)
                    .transpose()?
            };
            editable::install(&self.file, &output, revision, expected_bytes.as_deref())?;
            if repairing {
                tracing::warn!(file = ?self.path().file_name(), actor = std::process::id(),
                    expected_revision, revision, compared = before.is_some(), "configuration repair committed");
            }
            if let Some(before) = before {
                let operation = if repairing { "repair" } else { "commit" };
                recovery::report_removals(self.path(), &before, &output, revision, operation);
            }
        } else {
            self.commit_document_value_locked(revision, candidate_data, allow_unversioned)?;
        }
        Ok(revision)
    }

    fn revision_floor(&self, stored: &StoredValue<T>) -> ConfigStoreResult<u64> {
        if !stored.recovered_from_backup {
            return Ok(stored.revision);
        }
        let generation = (0..self.file.backup_generations)
            .find(|generation| self.file.backup_path(*generation) == stored.source_path)
            .ok_or_else(|| {
                ConfigStoreError::Validation(
                    "recovered configuration source is not a managed backup".to_string(),
                )
            })?;
        let unusable_generations = u64::try_from(generation)
            .ok()
            .and_then(|generation| generation.checked_add(1))
            .ok_or_else(|| {
                ConfigStoreError::Validation("revision counter exhausted".to_string())
            })?;
        stored
            .revision
            .checked_add(unusable_generations)
            .ok_or_else(|| ConfigStoreError::Validation("revision counter exhausted".to_string()))
    }

    /// Return the greatest revision carried by a complete revision envelope in
    /// the primary or a managed backup. This deliberately inspects only the
    /// envelope shape: a document whose typed data or semantic validation is
    /// invalid may still contain a revision already observed by a client.
    ///
    /// The caller holds the store lock. Partial marker objects and malformed
    /// JSON are ignored so arbitrary garbage cannot manufacture a revision
    /// floor during backup recovery.
    fn observed_revision_floor_locked(&self) -> ConfigStoreResult<u64> {
        Ok(self.observed_section_revision_locked()?.unwrap_or(0))
    }

    fn observed_section_revision_locked(&self) -> ConfigStoreResult<Option<u64>> {
        // A damaged plain primary no longer carries its revision. The
        // observation may be many offline edits ahead of every backup.
        let mut floor = if self.editable {
            editable::last_revision(self.path())?
        } else {
            None
        };
        for path in std::iter::once(self.path().to_path_buf()).chain(
            (0..self.file.backup_generations).map(|generation| self.file.backup_path(generation)),
        ) {
            let bytes = match std::fs::read(path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            floor = floor.max(structurally_observed_revision(&bytes));
        }
        Ok(floor)
    }

    fn commit_document_locked(
        &self,
        revision: u64,
        candidate: T,
        allow_unversioned_backup: bool,
    ) -> ConfigStoreResult<()> {
        let candidate_data = serde_json::to_value(candidate)?;
        self.validate_raw_data(&candidate_data)
            .map_err(ConfigStoreError::Validation)?;
        self.commit_document_value_locked(revision, candidate_data, allow_unversioned_backup)
    }

    fn commit_document_value_locked(
        &self,
        revision: u64,
        candidate_data: serde_json::Value,
        allow_unversioned_backup: bool,
    ) -> ConfigStoreResult<()> {
        recovery::guard_legacy_write(self.path())?;
        let document = RevisionedDocument {
            schema_version: self.schema_version,
            revision,
            data: candidate_data,
        };
        let bytes = serde_json::to_vec_pretty(&document)?;
        self.file.commit_bytes_locked(&bytes, |previous| {
            let parsed = if allow_unversioned_backup {
                self.read_compatible_document_bytes(previous)?
            } else {
                self.read_document_bytes(previous)?
            };
            Ok(serde_json::to_vec_pretty(&parsed)?)
        })?;
        Ok(())
    }

    #[cfg(test)]
    fn read_document(&self, path: &Path) -> ConfigStoreResult<RevisionedDocument<T>> {
        let bytes = std::fs::read(path)?;
        self.read_document_bytes(&bytes)
    }

    fn read_document_bytes(&self, bytes: &[u8]) -> ConfigStoreResult<RevisionedDocument<T>> {
        self.decode_document_bytes(bytes)
            .map_err(DocumentDecodeError::into_store_error)
    }

    fn decode_document_bytes(
        &self,
        bytes: &[u8],
    ) -> Result<RevisionedDocument<T>, DocumentDecodeError> {
        let value = serde_json::from_slice(bytes)
            .map_err(ConfigStoreError::Json)
            .map_err(DocumentDecodeError::Store)?;
        self.decode_document_value(value)
    }

    fn decode_document_value(
        &self,
        value: serde_json::Value,
    ) -> Result<RevisionedDocument<T>, DocumentDecodeError> {
        let document: RevisionedDocument<serde_json::Value> = serde_json::from_value(value)
            .map_err(ConfigStoreError::Json)
            .map_err(DocumentDecodeError::Store)?;
        self.validate_raw_data(&document.data)
            .map_err(DocumentDecodeError::RawValidation)?;
        if document.schema_version > self.schema_version {
            return Err(DocumentDecodeError::Store(ConfigStoreError::Validation(
                "document schema is newer than this runtime".to_string(),
            )));
        }
        let data = serde_json::from_value(document.data)
            .map_err(ConfigStoreError::Json)
            .map_err(DocumentDecodeError::Store)?;
        Ok(RevisionedDocument {
            schema_version: document.schema_version,
            revision: document.revision,
            data,
        })
    }

    fn read_compatible_document_bytes(
        &self,
        bytes: &[u8],
    ) -> ConfigStoreResult<RevisionedDocument<T>> {
        self.decode_compatible_document_bytes(bytes)
            .map_err(DocumentDecodeError::into_store_error)
    }

    fn decode_compatible_document_bytes(
        &self,
        bytes: &[u8],
    ) -> Result<RevisionedDocument<T>, DocumentDecodeError> {
        let shape: serde_json::Value = serde_json::from_slice(bytes)
            .map_err(ConfigStoreError::Json)
            .map_err(DocumentDecodeError::Store)?;
        let has_envelope_marker = shape.as_object().is_some_and(|object| {
            object.contains_key("schema_version")
                || object.contains_key("revision")
                || object.contains_key("data")
        });
        if has_envelope_marker {
            self.decode_document_value(shape)
        } else {
            self.validate_raw_data(&shape)
                .map_err(DocumentDecodeError::RawValidation)?;
            Ok(RevisionedDocument {
                schema_version: self.schema_version,
                revision: 0,
                data: serde_json::from_value(shape)
                    .map_err(ConfigStoreError::Json)
                    .map_err(DocumentDecodeError::Store)?,
            })
        }
    }

    fn validate_raw_data(&self, value: &serde_json::Value) -> Result<(), String> {
        match &self.raw_validator {
            Some(validate) => (validate.0)(value),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SectionStatus {
    Healthy,
    Missing,
    Degraded,
    Invalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SectionSourceKind {
    File,
    Backup,
    Default,
}

#[derive(Debug, Clone)]
pub struct SectionSnapshot<T> {
    pub data: Arc<T>,
    pub revision: u64,
    pub loaded_at: DateTime<Utc>,
    pub source_path: PathBuf,
    pub source_kind: SectionSourceKind,
    pub status: SectionStatus,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SectionEnvelope<T> {
    pub data: T,
    pub revision: u64,
    pub loaded_at: DateTime<Utc>,
    pub source_path: PathBuf,
    pub source_kind: SectionSourceKind,
    pub status: SectionStatus,
    pub last_error: Option<String>,
}

impl<T: Clone> SectionSnapshot<T> {
    pub fn envelope(&self) -> SectionEnvelope<T> {
        SectionEnvelope {
            data: self.data.as_ref().clone(),
            revision: self.revision,
            loaded_at: self.loaded_at,
            source_path: self.source_path.clone(),
            source_kind: self.source_kind,
            status: self.status,
            last_error: self.last_error.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConfigSectionEvent {
    #[serde(rename = "config.changed")]
    Changed { section: String, revision: u64 },
    #[serde(rename = "config.invalid")]
    Invalid { section: String, revision: u64 },
    #[serde(rename = "config.recovered")]
    Recovered { section: String, revision: u64 },
}

type Validator<T> = Arc<dyn Fn(&T) -> Result<(), String> + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LiveRepairAuthority {
    None,
    DegradedBackup,
    MissingAfterGood,
    InvalidAfterGood,
}

impl LiveRepairAuthority {
    fn can_repair(self) -> bool {
        self != Self::None
    }
}

/// A section's immutable, last-known-good process snapshot.
pub struct LiveSection<T> {
    name: String,
    store: AtomicJsonStore<T>,
    operation_lock: Mutex<()>,
    snapshot: RwLock<Arc<SectionSnapshot<T>>>,
    repair_authority: RwLock<LiveRepairAuthority>,
    validate: Validator<T>,
}

impl<T> LiveSection<T>
where
    T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
{
    pub fn open<F>(
        name: impl Into<String>,
        store: AtomicJsonStore<T>,
        default: T,
        validate: F,
    ) -> ConfigStoreResult<Self>
    where
        F: Fn(&T) -> Result<(), String> + Send + Sync + 'static,
    {
        Self::open_configured(name, store, default, validate)
    }

    /// Open a live section whose persisted JSON must pass a raw-data policy
    /// before unknown fields can be discarded by typed deserialization.
    pub fn open_with_raw_validator<F, R>(
        name: impl Into<String>,
        store: AtomicJsonStore<T>,
        default: T,
        validate: F,
        validate_raw: R,
    ) -> ConfigStoreResult<Self>
    where
        F: Fn(&T) -> Result<(), String> + Send + Sync + 'static,
        R: Fn(&serde_json::Value) -> Result<(), String> + Send + Sync + 'static,
    {
        Self::open_configured(
            name,
            store.with_raw_validator(validate_raw),
            default,
            validate,
        )
    }

    fn open_configured<F>(
        name: impl Into<String>,
        store: AtomicJsonStore<T>,
        default: T,
        validate: F,
    ) -> ConfigStoreResult<Self>
    where
        F: Fn(&T) -> Result<(), String> + Send + Sync + 'static,
    {
        let validate: Validator<T> = Arc::new(validate);
        let (data, revision, source_kind, status, last_error, repair_authority) =
            match store.load_validated(|value| validate(value)) {
                Ok(Some(stored)) => {
                    let kind = if stored.recovered_from_backup {
                        SectionSourceKind::Backup
                    } else {
                        SectionSourceKind::File
                    };
                    let status = if stored.recovered_from_backup {
                        SectionStatus::Degraded
                    } else {
                        SectionStatus::Healthy
                    };
                    let error = stored.recovered_from_backup.then(|| {
                        "primary document invalid; using last-known-good backup".to_string()
                    });
                    let repair_authority = if stored.recovered_from_backup {
                        LiveRepairAuthority::DegradedBackup
                    } else {
                        LiveRepairAuthority::None
                    };
                    (
                        stored.data,
                        stored.revision,
                        kind,
                        status,
                        error,
                        repair_authority,
                    )
                }
                Ok(None) => (
                    default,
                    0,
                    SectionSourceKind::Default,
                    SectionStatus::Missing,
                    None,
                    LiveRepairAuthority::None,
                ),
                Err(error) => (
                    default,
                    0,
                    SectionSourceKind::Default,
                    SectionStatus::Invalid,
                    Some(read_diagnostic(&error)),
                    LiveRepairAuthority::None,
                ),
            };
        let snapshot = SectionSnapshot {
            data: Arc::new(data),
            revision,
            loaded_at: Utc::now(),
            source_path: store.path().to_path_buf(),
            source_kind,
            status,
            last_error,
        };
        Ok(Self {
            name: name.into(),
            store,
            operation_lock: Mutex::new(()),
            snapshot: RwLock::new(Arc::new(snapshot)),
            repair_authority: RwLock::new(repair_authority),
            validate,
        })
    }

    pub fn snapshot(&self) -> Arc<SectionSnapshot<T>> {
        self.snapshot
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Check a retained snapshot against the current primary, without
    /// publishing a revision, quarantining files or consulting backups.
    pub fn matches_primary(&self, snapshot: &SectionSnapshot<T>) -> ConfigStoreResult<bool>
    where
        T: PartialEq,
    {
        let path = self.store.path();
        if snapshot.source_kind != SectionSourceKind::File || snapshot.source_path != path {
            return Ok(false);
        }
        let Some(bytes) = crate::credential_migration::read_section_attestation_target(path)?
        else {
            return Ok(false);
        };
        let document = if self.store.editable {
            self.store.read_compatible_document_bytes(&bytes)?
        } else {
            self.store.read_document_bytes(&bytes)?
        };
        (self.validate)(&document.data).map_err(ConfigStoreError::Validation)?;
        let revision = if self.store.editable {
            editable::preview_revision(path, &editable::contents(&bytes)?, document.revision)?
        } else {
            document.revision
        };
        Ok(snapshot.revision == revision && *snapshot.data == document.data)
    }

    pub fn commit(
        &self,
        expected_revision: u64,
        candidate: T,
    ) -> ConfigStoreResult<ConfigSectionEvent> {
        self.commit_inner(expected_revision, candidate, || {})
    }

    /// Commit and return the immutable envelope published by this exact
    /// operation while the section operation lock still excludes reloads.
    pub fn commit_with_envelope(
        &self,
        expected_revision: u64,
        candidate: T,
    ) -> ConfigStoreResult<(ConfigSectionEvent, SectionEnvelope<T>)> {
        self.commit_inner_with_envelope(expected_revision, candidate, || {})
    }

    /// Compatibility replacement has no caller-supplied revision. Read its
    /// exact durable base, compare and commit under the existing file lock,
    /// then publish without exposing an intermediate external generation.
    pub(crate) fn replace_from_durable(
        &self,
        candidate: T,
    ) -> ConfigStoreResult<Option<ConfigSectionEvent>> {
        let _operation = self
            .operation_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        (self.validate)(&candidate).map_err(ConfigStoreError::Validation)?;
        let candidate_value = serde_json::to_value(&candidate)?;
        self.store
            .validate_raw_data(&candidate_value)
            .map_err(ConfigStoreError::Validation)?;
        let _file = self.store.file.lock()?;
        // Compatibility replacement cannot claim authority over a primary
        // written by a newer runtime, even if the recovery loader could find
        // an older valid backup or raw-data validation would fail first.
        match std::fs::read(self.store.path()) {
            Ok(bytes) => {
                if serde_json::from_slice::<serde_json::Value>(&bytes)
                    .ok()
                    .and_then(|value| value.get("schema_version").and_then(|v| v.as_u64()))
                    .is_some_and(|version| version > u64::from(self.store.schema_version))
                {
                    return Err(ConfigStoreError::Validation(
                        "document schema is newer than this runtime".to_string(),
                    ));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let current = self.snapshot();
        let current_value = serde_json::to_value(current.data.as_ref())?;
        let trusted =
            current.status == SectionStatus::Healthy || self.repair_authority().can_repair();
        let loaded = self
            .store
            .load_validated_locked(&|value| (self.validate)(value));
        let stored = match loaded {
            Ok(stored) => stored,
            Err(error) if trusted && repairable_live_lkg_error(&error) => None,
            Err(error) => return Err(error),
        };
        let stored_value = stored
            .as_ref()
            .map(|stored| serde_json::to_value(&stored.data))
            .transpose()?;
        let durable_noop = stored.as_ref().is_some_and(|stored| {
            !stored.recovered_from_backup
                && stored_value.as_ref() == Some(&candidate_value)
                && (stored.revision > current.revision
                    || (stored.revision == current.revision && candidate_value == current_value))
        });
        let revision = if durable_noop {
            stored
                .as_ref()
                .expect("durable no-op has a primary")
                .revision
        } else {
            let (expected, authority) = match stored.as_ref() {
                Some(stored) if !stored.recovered_from_backup => {
                    (stored.revision, CommitAuthority::LiveSnapshot(&stored.data))
                }
                Some(stored) if stored.revision > current.revision => (
                    stored.revision,
                    CommitAuthority::RetainedLiveSnapshot {
                        revision: stored.revision,
                        data: &stored.data,
                    },
                ),
                _ if trusted => (
                    current.revision,
                    CommitAuthority::RetainedLiveSnapshot {
                        revision: current.revision,
                        data: current.data.as_ref(),
                    },
                ),
                Some(stored) => (
                    stored.revision,
                    CommitAuthority::RetainedLiveSnapshot {
                        revision: stored.revision,
                        data: &stored.data,
                    },
                ),
                None => (
                    current.revision,
                    CommitAuthority::LiveSnapshot(current.data.as_ref()),
                ),
            };
            self.store.commit_validated_locked(
                expected,
                candidate.clone(),
                |value| (self.validate)(value),
                false,
                authority,
                current.revision,
            )?
        };
        if durable_noop && revision == current.revision && current.status == SectionStatus::Healthy
        {
            return Ok(None);
        }
        self.publish(
            SectionSnapshot {
                data: Arc::new(candidate),
                revision,
                loaded_at: Utc::now(),
                source_path: self.store.path().to_path_buf(),
                source_kind: SectionSourceKind::File,
                status: SectionStatus::Healthy,
                last_error: None,
            },
            LiveRepairAuthority::None,
        );
        Ok(Some(
            if durable_noop && current.status != SectionStatus::Healthy {
                ConfigSectionEvent::Recovered {
                    section: self.name.clone(),
                    revision,
                }
            } else {
                ConfigSectionEvent::Changed {
                    section: self.name.clone(),
                    revision,
                }
            },
        ))
    }

    /// Commit against an exact healthy durable base while permitting this
    /// process's immutable snapshot to lag behind that base.
    ///
    /// The caller must hold any wider transaction lock needed by the section
    /// and supply the exact durable value loaded for `expected_revision`.
    /// Keeping the section operation lock across the content-aware file CAS
    /// and publication means a successful stale-local write can jump directly
    /// from rN to rN+K, while a failed write neither consumes nor publishes an
    /// intermediate durable generation.
    pub(crate) fn commit_from_durable_base_with_envelope(
        &self,
        expected_revision: u64,
        expected_data: &T,
        candidate: T,
    ) -> ConfigStoreResult<(ConfigSectionEvent, SectionEnvelope<T>)> {
        let _operation = self
            .operation_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.snapshot();
        if current.revision > expected_revision {
            return Err(ConfigStoreError::Validation(format!(
                "process-local {} revision {} is ahead of durable mutation base {expected_revision}",
                self.name, current.revision
            )));
        }
        let revision = self.store.commit_from_live_snapshot(
            expected_revision,
            expected_data,
            candidate.clone(),
            |value| (self.validate)(value),
        )?;
        let committed = SectionSnapshot {
            data: Arc::new(candidate),
            revision,
            loaded_at: Utc::now(),
            source_path: self.store.path().to_path_buf(),
            source_kind: SectionSourceKind::File,
            status: SectionStatus::Healthy,
            last_error: None,
        };
        let envelope = committed.envelope();
        self.publish(committed, LiveRepairAuthority::None);
        Ok((
            ConfigSectionEvent::Changed {
                section: self.name.clone(),
                revision,
            },
            envelope,
        ))
    }

    /// Adopt a snapshot that was durably installed by a compound transaction
    /// while that transaction still owns its cross-process commit lock.
    ///
    /// This deliberately performs no filesystem write. The caller must supply
    /// the exact immutable candidate installed by the transaction and invoke
    /// this method before releasing the transaction's external serialization
    /// lock. Keeping the ordinary live-section operation lock around the
    /// validation and publication prevents a watcher reload from interleaving
    /// with the known commit.
    #[allow(dead_code)]
    pub(crate) fn adopt_committed(
        &self,
        expected_revision: u64,
        committed_revision: u64,
        candidate: T,
    ) -> ConfigStoreResult<ConfigSectionEvent> {
        let _operation = self
            .operation_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.snapshot();
        if current.revision != expected_revision {
            return Err(ConfigStoreError::Conflict {
                expected: expected_revision,
                actual: current.revision,
            });
        }
        let next_revision = expected_revision.checked_add(1).ok_or_else(|| {
            ConfigStoreError::Validation("section revision counter exhausted".to_string())
        })?;
        if committed_revision != next_revision {
            return Err(ConfigStoreError::Validation(format!(
                "committed section revision {committed_revision} does not follow expected revision {expected_revision}"
            )));
        }
        (self.validate)(&candidate).map_err(ConfigStoreError::Validation)?;
        self.publish(
            SectionSnapshot {
                data: Arc::new(candidate),
                revision: committed_revision,
                loaded_at: Utc::now(),
                source_path: self.store.path().to_path_buf(),
                source_kind: SectionSourceKind::File,
                status: SectionStatus::Healthy,
                last_error: None,
            },
            LiveRepairAuthority::None,
        );
        Ok(ConfigSectionEvent::Changed {
            section: self.name.clone(),
            revision: committed_revision,
        })
    }

    /// Adopt a compound commit whose durable base revision was validated by
    /// the caller while it still owns the cross-process transaction lock.
    ///
    /// Unlike [`Self::adopt_committed`], this permits a process-local snapshot
    /// to lag behind `expected_revision`. The caller's durable CAS is the
    /// authority for the skipped local generations; a local snapshot ahead of
    /// that validated base is still rejected and is never republished at an
    /// already-observed revision.
    pub(crate) fn adopt_committed_from_durable_base(
        &self,
        expected_revision: u64,
        committed_revision: u64,
        candidate: T,
    ) -> ConfigStoreResult<ConfigSectionEvent> {
        let _operation = self
            .operation_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.snapshot();
        let next_revision = expected_revision.checked_add(1).ok_or_else(|| {
            ConfigStoreError::Validation("section revision counter exhausted".to_string())
        })?;
        if committed_revision != next_revision {
            return Err(ConfigStoreError::Validation(format!(
                "committed section revision {committed_revision} does not follow expected revision {expected_revision}"
            )));
        }
        if current.revision > expected_revision {
            return Err(ConfigStoreError::Conflict {
                expected: expected_revision,
                actual: current.revision,
            });
        }
        (self.validate)(&candidate).map_err(ConfigStoreError::Validation)?;
        self.publish(
            SectionSnapshot {
                data: Arc::new(candidate),
                revision: committed_revision,
                loaded_at: Utc::now(),
                source_path: self.store.path().to_path_buf(),
                source_kind: SectionSourceKind::File,
                status: SectionStatus::Healthy,
                last_error: None,
            },
            LiveRepairAuthority::None,
        );
        Ok(ConfigSectionEvent::Changed {
            section: self.name.clone(),
            revision: committed_revision,
        })
    }

    fn commit_inner<F>(
        &self,
        expected_revision: u64,
        candidate: T,
        before_publish: F,
    ) -> ConfigStoreResult<ConfigSectionEvent>
    where
        F: FnOnce(),
    {
        self.commit_inner_with_envelope(expected_revision, candidate, before_publish)
            .map(|(event, _)| event)
    }

    fn commit_inner_with_envelope<F>(
        &self,
        expected_revision: u64,
        candidate: T,
        before_publish: F,
    ) -> ConfigStoreResult<(ConfigSectionEvent, SectionEnvelope<T>)>
    where
        F: FnOnce(),
    {
        let _operation = self
            .operation_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.snapshot();
        let repair_authority = self.repair_authority();
        let revision = if repair_authority.can_repair() {
            if current.revision != expected_revision {
                return Err(ConfigStoreError::Conflict {
                    expected: expected_revision,
                    actual: current.revision,
                });
            }
            self.store.commit_from_retained_live_snapshot(
                expected_revision,
                current.data.as_ref(),
                candidate.clone(),
                |value| (self.validate)(value),
            )?
        } else {
            self.store.commit_from_live_snapshot(
                expected_revision,
                current.data.as_ref(),
                candidate.clone(),
                |value| (self.validate)(value),
            )?
        };
        before_publish();
        let committed = SectionSnapshot {
            data: Arc::new(candidate),
            revision,
            loaded_at: Utc::now(),
            source_path: self.store.path().to_path_buf(),
            source_kind: SectionSourceKind::File,
            status: SectionStatus::Healthy,
            last_error: None,
        };
        let envelope = committed.envelope();
        self.publish(committed, LiveRepairAuthority::None);
        Ok((
            ConfigSectionEvent::Changed {
                section: self.name.clone(),
                revision,
            },
            envelope,
        ))
    }

    pub fn reload(&self) -> ConfigSectionEvent {
        let _operation = self
            .operation_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.snapshot();
        let current_authority = self.repair_authority();
        let has_trusted_lkg =
            current.status == SectionStatus::Healthy || current_authority.can_repair();
        let loaded = self.store.load_validated_for_reload(
            current.revision,
            current.data.as_ref(),
            |value| (self.validate)(value),
        );
        match loaded {
            Ok(Some(stored)) => {
                if stored.recovered_from_backup {
                    let revision = if has_trusted_lkg {
                        self.publish_error(
                            SectionStatus::Degraded,
                            "primary document invalid; retaining last-known-good snapshot",
                            LiveRepairAuthority::DegradedBackup,
                        );
                        current.revision
                    } else {
                        let revision = stored.revision;
                        self.publish(
                            SectionSnapshot {
                                data: Arc::new(stored.data),
                                revision,
                                loaded_at: Utc::now(),
                                source_path: stored.source_path,
                                source_kind: SectionSourceKind::Backup,
                                status: SectionStatus::Degraded,
                                last_error: Some(
                                    "primary document invalid; using last-known-good backup"
                                        .to_string(),
                                ),
                            },
                            LiveRepairAuthority::DegradedBackup,
                        );
                        revision
                    };
                    return ConfigSectionEvent::Invalid {
                        section: self.name.clone(),
                        revision,
                    };
                }
                let recovered = current.status != SectionStatus::Healthy;
                let status = SectionStatus::Healthy;
                let source_kind = SectionSourceKind::File;
                self.publish(
                    SectionSnapshot {
                        data: Arc::new(stored.data),
                        revision: stored.revision,
                        loaded_at: Utc::now(),
                        source_path: self.store.path().to_path_buf(),
                        source_kind,
                        status,
                        last_error: None,
                    },
                    LiveRepairAuthority::None,
                );
                if recovered && status == SectionStatus::Healthy {
                    ConfigSectionEvent::Recovered {
                        section: self.name.clone(),
                        revision: stored.revision,
                    }
                } else {
                    ConfigSectionEvent::Changed {
                        section: self.name.clone(),
                        revision: stored.revision,
                    }
                }
            }
            Ok(None) => {
                let repair_authority = if has_trusted_lkg {
                    LiveRepairAuthority::MissingAfterGood
                } else {
                    LiveRepairAuthority::None
                };
                self.publish_error(
                    SectionStatus::Missing,
                    "section file is missing",
                    repair_authority,
                );
                ConfigSectionEvent::Invalid {
                    section: self.name.clone(),
                    revision: current.revision,
                }
            }
            Err(error) => {
                let repair_authority = if has_trusted_lkg && repairable_live_lkg_error(&error) {
                    LiveRepairAuthority::InvalidAfterGood
                } else {
                    LiveRepairAuthority::None
                };
                self.publish_error(
                    SectionStatus::Invalid,
                    &read_diagnostic(&error),
                    repair_authority,
                );
                ConfigSectionEvent::Invalid {
                    section: self.name.clone(),
                    revision: current.revision,
                }
            }
        }
    }

    /// Mark a structurally valid snapshot degraded when its runtime change
    /// hook cannot initialize. The immutable data/revision remain the durable
    /// candidate, while callers keep serving the previous runtime instance.
    /// A later valid file revision is reported as `config.recovered` by
    /// [`Self::reload`].
    pub fn mark_runtime_degraded(&self, message: impl Into<String>) -> ConfigSectionEvent {
        let _operation = self
            .operation_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.snapshot();
        self.publish(
            SectionSnapshot {
                data: current.data.clone(),
                revision: current.revision,
                loaded_at: Utc::now(),
                source_path: current.source_path.clone(),
                source_kind: current.source_kind,
                status: SectionStatus::Degraded,
                last_error: Some(message.into()),
            },
            LiveRepairAuthority::None,
        );
        ConfigSectionEvent::Invalid {
            section: self.name.clone(),
            revision: current.revision,
        }
    }

    fn repair_authority(&self) -> LiveRepairAuthority {
        *self
            .repair_authority
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn publish_error(
        &self,
        status: SectionStatus,
        message: &str,
        repair_authority: LiveRepairAuthority,
    ) {
        let current = self.snapshot();
        self.publish(
            SectionSnapshot {
                data: current.data.clone(),
                revision: current.revision,
                loaded_at: Utc::now(),
                source_path: current.source_path.clone(),
                source_kind: current.source_kind,
                status,
                last_error: Some(message.to_string()),
            },
            repair_authority,
        );
    }

    fn publish(&self, snapshot: SectionSnapshot<T>, repair_authority: LiveRepairAuthority) {
        *self
            .snapshot
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Arc::new(snapshot);
        *self
            .repair_authority
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = repair_authority;
    }
}

#[cfg(target_os = "macos")]
type DirectoryWatch = Arc<macos::NativeWatch>;
#[cfg(not(target_os = "macos"))]
type DirectoryWatch = RecommendedWatcher;

/// Debounced parent-directory watcher. Temp, lock, backup and quarantine files
/// are filtered; callers map the returned canonical paths to section reloads.
pub struct ConfigDirectoryWatcher {
    _watcher: DirectoryWatch,
    changes: mpsc::Receiver<Vec<PathBuf>>,
    self_writes: SelfWriteMarkers,
    stop: ConfigWatcherStop,
}

/// Interrupt a blocking receiver on shutdown without extending the
/// filesystem worker's lifetime or delivering a synthetic config edit.
#[derive(Clone, Default)]
pub struct ConfigWatcherStop {
    stopped: Arc<AtomicBool>,
    wake: Weak<mpsc::Sender<Vec<PathBuf>>>,
}

impl ConfigWatcherStop {
    pub fn stop(&self) {
        if !self.stopped.swap(true, Ordering::AcqRel) {
            if let Some(tx) = self.wake.upgrade() {
                // The receiver checks stopped before inspecting the batch.
                let _ = tx.send(Vec::new());
            }
        }
    }
}

/// Cloneable marker used by async section applicators after an internal
/// normalization write. Suppression remains content-exact, so a later external
/// edit of the same path is never hidden.
#[derive(Clone)]
pub struct ConfigSelfWriteMarker {
    self_writes: SelfWriteMarkers,
}

impl ConfigSelfWriteMarker {
    pub fn mark_self_write(&self, path: impl Into<PathBuf>) {
        mark_self_write(&self.self_writes, path.into());
    }
}

type SelfWriteMarker = (Instant, Option<Vec<u8>>);
type SelfWriteMarkers = Arc<Mutex<HashMap<PathBuf, SelfWriteMarker>>>;

impl ConfigDirectoryWatcher {
    pub fn watch(directory: impl AsRef<Path>, debounce: Duration) -> ConfigStoreResult<Self> {
        #[cfg(target_os = "macos")]
        let register = macos::NativeWatch::start;
        #[cfg(not(target_os = "macos"))]
        let register = |directory: &Path, raw_tx: mpsc::Sender<notify::Result<Event>>| {
            let mut watcher = notify::recommended_watcher(move |event| {
                let _ = raw_tx.send(event);
            })?;
            watcher.watch(directory, RecursiveMode::NonRecursive)?;
            Ok(watcher)
        };
        Self::watch_with(directory.as_ref(), debounce, register)
    }

    fn watch_with(
        directory: &Path,
        debounce: Duration,
        register: impl FnOnce(
            &Path,
            mpsc::Sender<notify::Result<Event>>,
        ) -> ConfigStoreResult<DirectoryWatch>,
    ) -> ConfigStoreResult<Self> {
        #[cfg(target_os = "macos")]
        let mut reconciliation = macos::Reconciliation::new(directory);
        let (raw_tx, raw_rx) = mpsc::channel();
        let watcher = register(directory, raw_tx)?;

        let (changes_tx, changes) = mpsc::channel();
        let changes_tx = Arc::new(changes_tx);
        let stop = ConfigWatcherStop {
            wake: Arc::downgrade(&changes_tx),
            ..Default::default()
        };
        let self_writes: SelfWriteMarkers = Arc::new(Mutex::new(HashMap::new()));
        std::thread::spawn(move || loop {
            #[cfg(target_os = "macos")]
            let Some(mut paths) = reconciliation.wait(&raw_rx) else {
                return;
            };
            #[cfg(not(target_os = "macos"))]
            let mut paths = {
                let Ok(first) = raw_rx.recv() else { return };
                let mut paths = BTreeSet::new();
                collect_event_paths(first, &mut paths);
                paths
            };
            let until = Instant::now() + debounce;
            while let Some(remaining) = until.checked_duration_since(Instant::now()) {
                match raw_rx.recv_timeout(remaining) {
                    Ok(event) => collect_event_paths(event, &mut paths),
                    Err(mpsc::RecvTimeoutError::Timeout) => break,
                    Err(mpsc::RecvTimeoutError::Disconnected) => return,
                }
            }
            paths.retain(|path| !is_internal_store_path(path));
            #[cfg(target_os = "macos")]
            reconciliation.record(&paths);
            paths = paths.into_iter().map(normalize_path).collect();
            if !paths.is_empty() && changes_tx.send(paths.into_iter().collect()).is_err() {
                return;
            }
        });

        Ok(Self {
            _watcher: watcher,
            changes,
            self_writes,
            stop,
        })
    }

    pub fn stop_handle(&self) -> ConfigWatcherStop {
        self.stop.clone()
    }

    pub fn mark_self_write(&self, path: impl Into<PathBuf>) {
        mark_self_write(&self.self_writes, path.into());
    }

    pub fn self_write_marker(&self) -> ConfigSelfWriteMarker {
        ConfigSelfWriteMarker {
            self_writes: Arc::clone(&self.self_writes),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<Vec<PathBuf>, mpsc::RecvTimeoutError> {
        // A batch can already be queued when the writer registers its echo.
        // Filter at delivery and share the original deadline across skipped batches.
        let start = Instant::now();
        loop {
            if self.stop.stopped.load(Ordering::Acquire) {
                return Err(mpsc::RecvTimeoutError::Disconnected);
            }
            let mut paths = self
                .changes
                .recv_timeout(timeout.saturating_sub(start.elapsed()))?;
            if self.stop.stopped.load(Ordering::Acquire) {
                return Err(mpsc::RecvTimeoutError::Disconnected);
            }
            let mut markers = self.self_writes.lock().unwrap_or_else(|e| e.into_inner());
            markers.retain(|_, (marked, _)| marked.elapsed() < Duration::from_secs(2));
            paths.retain(|path| {
                let Some((_, fingerprint)) = markers.get(path) else {
                    return true;
                };
                let matches =
                    self_write_fingerprint(path).is_ok_and(|actual| &actual == fingerprint);
                if !matches {
                    // A later revert to the original bytes is an external edit too.
                    markers.remove(path);
                }
                !matches
            });
            if !paths.is_empty() {
                return Ok(paths);
            }
            if start.elapsed() >= timeout {
                return Err(mpsc::RecvTimeoutError::Timeout);
            }
        }
    }
}

fn mark_self_write(markers: &SelfWriteMarkers, path: PathBuf) {
    let path = normalize_path(path);
    let mut markers = markers.lock().unwrap_or_else(|e| e.into_inner());
    if let Ok(fingerprint) = self_write_fingerprint(&path) {
        markers.insert(path, (Instant::now(), fingerprint));
    } else {
        markers.remove(&path);
    }
}

// Only an absent file represents a deletion. Other read failures cannot
// establish an exact match. Avoid opening non-regular paths on the receiver.
fn self_write_fingerprint(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => std::fs::read(path).map(Some),
        Ok(_) => Err(std::io::ErrorKind::InvalidInput.into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn collect_event_paths(event: notify::Result<Event>, paths: &mut BTreeSet<PathBuf>) {
    use notify::event::{AccessKind, AccessMode, EventKind};
    if let Ok(event) = event {
        // Linux reports an open even for our own fingerprint reads. Keep
        // close-after-write as a change signal, even without a modify event.
        match event.kind {
            EventKind::Access(AccessKind::Close(AccessMode::Write)) => {}
            EventKind::Access(_) => return,
            _ => {}
        }
        paths.extend(event.paths);
    }
}

const LEGACY_ROOT_FILES: [&str; 4] = [
    "config.json",
    "config.json.bak",
    "config.json.bak.1",
    "config.json.bak.2",
];

fn is_internal_store_path(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    if LEGACY_ROOT_FILES.contains(&name) {
        return false;
    }
    name.starts_with('.')
        || name.contains(".tmp.")
        || name.ends_with(".lock")
        || name.contains(".bak")
        || name.contains(".corrupt.")
}

fn normalize_path(path: PathBuf) -> PathBuf {
    path.canonicalize().unwrap_or(path)
}

fn sibling_suffix(path: &Path, suffix: &str) -> PathBuf {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("config.json");
    path.with_file_name(format!("{name}.{suffix}"))
}

fn create_dir(path: &Path, sensitive: bool) -> std::io::Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    if sensitive {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(windows)]
    if sensitive && set_sensitive_windows_acl(path).is_err() {
        tracing::warn!("failed to harden a sensitive configuration directory ACL");
    }
    #[cfg(not(any(unix, windows)))]
    let _ = sensitive;
    Ok(())
}

/// Best-effort Windows equivalent of owner-only Unix permissions. The DACL is
/// protected from inherited broad grants and permits full control only to the
/// object owner and LocalSystem. Some non-NTFS filesystems do not support
/// persistent ACLs, so callers warn and continue as documented by the ADR.
#[cfg(windows)]
fn set_sensitive_windows_acl(path: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Authorization::{
        ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
    };
    use windows_sys::Win32::Security::{
        SetFileSecurityW, DACL_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION,
    };

    let path = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect::<Vec<_>>();
    // OI/CI lets a sensitive directory pass the same owner/System-only DACL
    // to its transaction, backup and quarantine children.
    let sddl = "D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)"
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect::<Vec<_>>();
    let mut descriptor = std::ptr::null_mut();
    let converted = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            std::ptr::null_mut(),
        )
    };
    if converted == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let applied = unsafe {
        SetFileSecurityW(
            path.as_ptr(),
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            descriptor,
        )
    };
    unsafe {
        LocalFree(descriptor);
    }
    if applied == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn existing_file_mode(path: &Path) -> Option<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path)
            .ok()
            .map(|metadata| metadata.permissions().mode() & 0o7777)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

#[cfg(unix)]
fn set_file_mode(path: &Path, sensitive: bool, preserved_mode: Option<u32>) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if sensitive || preserved_mode.is_some() {
        let mode = if sensitive {
            0o600
        } else {
            preserved_mode.expect("checked above")
        };
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    }
    Ok(())
}

fn replace_path(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        // Same-filesystem rename atomically replaces the destination on Unix.
        std::fs::rename(from, to)
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };

        let from = from
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect::<Vec<_>>();
        let to = to
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect::<Vec<_>>();
        // SAFETY: both buffers are stable, NUL-terminated UTF-16 strings for
        // the duration of the call. MoveFileExW does not retain their pointers.
        let result = unsafe {
            MoveFileExW(
                from.as_ptr(),
                to.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if result == 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        std::fs::rename(from, to)
    }
}

fn sync_parent(parent: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = parent;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::TryLockError;
    use tempfile::TempDir;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Example {
        value: String,
    }

    #[test]
    fn atomic_store_lock_excludes_independent_handles_until_guard_drop() {
        let dir = TempDir::new().unwrap();
        let store = AtomicFileStore::new(dir.path().join("example.json"));
        let held = store.lock().unwrap();
        let competitor = OpenOptions::new()
            .read(true)
            .write(true)
            .open(sibling_suffix(store.path(), "lock"))
            .unwrap();

        assert!(matches!(
            competitor.try_lock(),
            Err(TryLockError::WouldBlock)
        ));
        drop(held);
        competitor.try_lock().unwrap();
        competitor.unlock().unwrap();
    }

    #[test]
    fn atomic_store_lock_excludes_other_processes_until_guard_drop() {
        let dir = TempDir::new().unwrap();
        let store = AtomicFileStore::new(dir.path().join("example.json"));
        let held = store.lock().unwrap();
        let lock_path = sibling_suffix(store.path(), "lock");
        let probe = |expected| {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "config_store::tests::file_lock_process_probe",
                    "--nocapture",
                ])
                .env("BAMBOO_CONFIG_LOCK_TEST_PATH", &lock_path)
                .env("BAMBOO_CONFIG_LOCK_TEST_EXPECTED", expected)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "lock probe failed: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout)
                .contains(&format!("file-lock-probe: {expected}")));
        };

        probe("blocked");
        drop(held);
        probe("released");
        store.write_bytes_without_backup(b"next writer").unwrap();
        assert_eq!(std::fs::read(store.path()).unwrap(), b"next writer");
    }

    #[test]
    fn file_lock_process_probe() {
        let Some(path) = std::env::var_os("BAMBOO_CONFIG_LOCK_TEST_PATH") else {
            return;
        };
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let expected = std::env::var("BAMBOO_CONFIG_LOCK_TEST_EXPECTED").unwrap();
        match expected.as_str() {
            "blocked" => assert!(matches!(file.try_lock(), Err(TryLockError::WouldBlock))),
            "released" => {
                file.try_lock().unwrap();
                file.unlock().unwrap();
            }
            other => panic!("unknown lock probe expectation: {other}"),
        }
        println!("file-lock-probe: {expected}");
    }

    #[test]
    fn watcher_only_exposes_the_fixed_legacy_root_backup_family() {
        for name in [
            "config.json",
            "config.json.bak",
            "config.json.bak.1",
            "config.json.bak.2",
        ] {
            assert!(!is_internal_store_path(Path::new(name)), "{name}");
        }
        for name in [
            "config.json.bak.3",
            "providers.json.bak",
            "config.json.corrupt.1",
            ".config.json.tmp",
        ] {
            assert!(is_internal_store_path(Path::new(name)), "{name}");
        }
    }

    fn store_with_two_revisions(dir: &TempDir) -> (PathBuf, AtomicJsonStore<Example>) {
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        store
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .commit(
                1,
                Example {
                    value: "two".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        (path, store)
    }

    fn open_example_live_section(path: &Path, backup_generations: usize) -> LiveSection<Example> {
        let mut store = AtomicJsonStore::new(path, 1);
        store.file.backup_generations = backup_generations;
        LiveSection::open(
            "example",
            store,
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap()
    }

    fn commit_two_live_revisions(section: &LiveSection<Example>) {
        section
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
            )
            .unwrap();
        section
            .commit(
                1,
                Example {
                    value: "two".into(),
                },
            )
            .unwrap();
    }

    fn reject_test_secrets(value: &serde_json::Value) -> Result<(), String> {
        fn walk(value: &serde_json::Value) -> Result<(), String> {
            match value {
                serde_json::Value::Object(object) => {
                    for (key, value) in object {
                        if matches!(key.as_str(), "password" | "token")
                            && !value.is_null()
                            && value.as_str().is_none_or(|value| !value.is_empty())
                        {
                            return Err(format!("raw secret in {key}"));
                        }
                        walk(value)?;
                    }
                    Ok(())
                }
                serde_json::Value::Array(values) => values.iter().try_for_each(walk),
                serde_json::Value::String(value) if crate::patch::is_masked_api_key(value) => {
                    Err("raw masked placeholder".to_string())
                }
                _ => Ok(()),
            }
        }

        walk(value)
    }

    fn has_example_quarantine(dir: &Path) -> bool {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .any(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with("example.json.corrupt."))
            })
    }

    #[test]
    fn cas_prevents_lost_updates() {
        let dir = TempDir::new().unwrap();
        let store = AtomicJsonStore::new(dir.path().join("example.json"), 1);
        assert_eq!(
            store
                .commit(
                    0,
                    Example {
                        value: "one".into()
                    },
                    |_| Ok(())
                )
                .unwrap(),
            1
        );
        let error = store
            .commit(
                0,
                Example {
                    value: "stale".into(),
                },
                |_| Ok(()),
            )
            .unwrap_err();
        assert!(matches!(
            error,
            ConfigStoreError::Conflict {
                expected: 0,
                actual: 1
            }
        ));
        assert_eq!(store.load().unwrap().unwrap().data.value, "one");
    }

    #[test]
    fn commit_repairs_corrupt_primary_from_reported_backup_revision() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        store
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .commit(
                1,
                Example {
                    value: "two".into(),
                },
                |_| Ok(()),
            )
            .unwrap();

        let corrupt = b"{broken primary";
        std::fs::write(&path, corrupt).unwrap();
        let recovered = store.load().unwrap().unwrap();
        assert!(recovered.recovered_from_backup);
        assert_eq!(recovered.revision, 1);
        assert_eq!(recovered.data.value, "one");
        let quarantine = recovered.quarantine_path.unwrap();

        assert_eq!(
            store
                .commit(
                    recovered.revision,
                    Example {
                        value: "repaired".into(),
                    },
                    |_| Ok(()),
                )
                .unwrap(),
            3
        );
        let repaired = store.load().unwrap().unwrap();
        assert!(!repaired.recovered_from_backup);
        assert_eq!(repaired.revision, 3);
        assert_eq!(repaired.data.value, "repaired");
        assert_eq!(std::fs::read(quarantine).unwrap(), corrupt);
        assert!(matches!(
            store.commit(
                2,
                Example {
                    value: "stale".into(),
                },
                |_| Ok(()),
            ),
            Err(ConfigStoreError::Conflict {
                expected: 2,
                actual: 3
            })
        ));
        assert_eq!(store.load().unwrap().unwrap().data.value, "repaired");
    }

    #[test]
    fn compatible_commit_repairs_corrupt_primary_from_reported_backup_revision() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        std::fs::write(&path, br#"{"value":"legacy"}"#).unwrap();
        store
            .commit_allowing_unversioned(
                0,
                Example {
                    value: "one".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .commit_allowing_unversioned(
                1,
                Example {
                    value: "two".into(),
                },
                |_| Ok(()),
            )
            .unwrap();

        std::fs::write(&path, b"{broken primary").unwrap();
        let recovered = store
            .load_validated_allowing_unversioned(|_| Ok(()))
            .unwrap()
            .unwrap();
        assert!(recovered.recovered_from_backup);
        assert_eq!(recovered.revision, 1);
        assert_eq!(recovered.data.value, "one");
        assert_eq!(
            store
                .commit_allowing_unversioned(
                    recovered.revision,
                    Example {
                        value: "repaired".into(),
                    },
                    |_| Ok(()),
                )
                .unwrap(),
            3
        );
        let repaired = store
            .load_validated_allowing_unversioned(|_| Ok(()))
            .unwrap()
            .unwrap();
        assert!(!repaired.recovered_from_backup);
        assert_eq!(repaired.revision, 3);
        assert_eq!(repaired.data.value, "repaired");
        assert!(matches!(
            store.commit_allowing_unversioned(
                2,
                Example {
                    value: "stale".into(),
                },
                |_| Ok(()),
            ),
            Err(ConfigStoreError::Conflict {
                expected: 2,
                actual: 3
            })
        ));
        assert_eq!(
            store
                .load_validated_allowing_unversioned(|_| Ok(()))
                .unwrap()
                .unwrap()
                .data
                .value,
            "repaired"
        );
    }

    #[test]
    fn live_lkg_repair_allocates_above_validation_invalid_primary_revision() {
        fn reject_invalid(value: &Example) -> Result<(), String> {
            if value.value == "invalid" {
                Err("invalid test value".to_string())
            } else {
                Ok(())
            }
        }

        let dir = TempDir::new().unwrap();
        let (path, store) = store_with_two_revisions(&dir);
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 1,
                "revision": 100,
                "data": {"value": "invalid"}
            }))
            .unwrap(),
        )
        .unwrap();

        let recovered = store.load_validated(reject_invalid).unwrap().unwrap();
        assert!(recovered.recovered_from_backup);
        assert_eq!(recovered.revision, 1);
        assert_eq!(recovered.data.value, "one");
        assert_eq!(
            store
                .commit_from_live_lkg(
                    2,
                    Example {
                        value: "repaired".into(),
                    },
                    reject_invalid,
                )
                .unwrap(),
            101
        );

        for expected in [1, 2, 3, 100] {
            assert!(matches!(
                store.commit(
                    expected,
                    Example {
                        value: format!("stale-{expected}"),
                    },
                    reject_invalid,
                ),
                Err(ConfigStoreError::Conflict {
                    expected: conflict_expected,
                    actual: 101,
                }) if conflict_expected == expected
            ));
        }
        assert_eq!(store.load().unwrap().unwrap().revision, 101);
    }

    #[test]
    fn compatible_repair_counts_complete_envelope_with_wrong_typed_data() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        std::fs::write(&path, br#"{"value":"legacy"}"#).unwrap();
        store
            .commit_allowing_unversioned(
                0,
                Example {
                    value: "one".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .commit_allowing_unversioned(
                1,
                Example {
                    value: "two".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 1,
                "revision": 100,
                "data": {"value": 42}
            }))
            .unwrap(),
        )
        .unwrap();

        let recovered = store
            .load_validated_allowing_unversioned(|_| Ok(()))
            .unwrap()
            .unwrap();
        assert!(recovered.recovered_from_backup);
        assert_eq!(recovered.revision, 1);
        assert_eq!(
            store
                .commit_allowing_unversioned(
                    recovered.revision,
                    Example {
                        value: "repaired".into(),
                    },
                    |_| Ok(()),
                )
                .unwrap(),
            101
        );
    }

    #[test]
    fn complete_envelope_revision_overflow_fails_without_repair_write() {
        fn reject_invalid(value: &Example) -> Result<(), String> {
            if value.value == "invalid" {
                Err("invalid test value".to_string())
            } else {
                Ok(())
            }
        }

        let dir = TempDir::new().unwrap();
        let (path, store) = store_with_two_revisions(&dir);
        let invalid = serde_json::to_vec_pretty(&serde_json::json!({
            "schema_version": 1,
            "revision": u64::MAX,
            "data": {"value": "invalid"}
        }))
        .unwrap();
        std::fs::write(&path, &invalid).unwrap();

        assert!(matches!(
            store.commit_from_live_lkg(
                2,
                Example {
                    value: "must-not-persist".into(),
                },
                reject_invalid,
            ),
            Err(ConfigStoreError::Validation(message)) if message == "revision counter exhausted"
        ));
        assert_eq!(std::fs::read(path).unwrap(), invalid);
    }

    #[test]
    fn garbage_and_partial_envelopes_cannot_forge_repair_revision_floor() {
        let invalid_primaries = [
            br#"{"garbage":"revision=18446744073709551615"}"#.to_vec(),
            serde_json::to_vec_pretty(&serde_json::json!({
                "revision": u64::MAX,
                "data": {"value": "partial"}
            }))
            .unwrap(),
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 1,
                "revision": u64::MAX
            }))
            .unwrap(),
        ];

        for invalid in invalid_primaries {
            let dir = TempDir::new().unwrap();
            let (path, store) = store_with_two_revisions(&dir);
            std::fs::write(&path, invalid).unwrap();
            assert_eq!(
                store
                    .commit_from_live_lkg(
                        2,
                        Example {
                            value: "repaired".into(),
                        },
                        |_| Ok(()),
                    )
                    .unwrap(),
                3
            );
        }
    }

    #[test]
    fn valid_primary_remains_authoritative_over_higher_backup_revision() {
        let dir = TempDir::new().unwrap();
        let (_path, store) = store_with_two_revisions(&dir);
        std::fs::write(
            store.file.backup_path(0),
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 1,
                "revision": 100,
                "data": {"value": 42}
            }))
            .unwrap(),
        )
        .unwrap();

        assert_eq!(
            store
                .commit(
                    2,
                    Example {
                        value: "three".into(),
                    },
                    |_| Ok(()),
                )
                .unwrap(),
            3
        );
    }

    #[test]
    fn legacy_revision_zero_has_exactly_one_concurrent_cas_winner() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        std::fs::write(&path, br#"{"value":"legacy"}"#).unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let mut joins = Vec::new();
        for value in ["one", "two"] {
            let store = AtomicJsonStore::new(&path, 1);
            let barrier = barrier.clone();
            joins.push(std::thread::spawn(move || {
                barrier.wait();
                store.commit_allowing_unversioned(
                    0,
                    Example {
                        value: value.to_string(),
                    },
                    |_| Ok(()),
                )
            }));
        }
        barrier.wait();
        let results = joins
            .into_iter()
            .map(|join| join.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(
                    result,
                    Err(ConfigStoreError::Conflict {
                        expected: 0,
                        actual: 1
                    })
                ))
                .count(),
            1
        );
    }

    #[test]
    fn compatible_load_never_downgrades_envelope_errors_to_legacy() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store: AtomicJsonStore<Example> = AtomicJsonStore::new(&path, 1);

        std::fs::write(
            &path,
            br#"{"schema_version":99,"revision":7,"data":{"value":"future"}}"#,
        )
        .unwrap();
        assert!(matches!(
            store.load_validated_allowing_unversioned(|_| Ok(())),
            Err(ConfigStoreError::Validation(message))
                if message == "document schema is newer than this runtime"
        ));

        std::fs::write(
            &path,
            br#"{"schema_version":1,"data":{"value":"missing-revision"}}"#,
        )
        .unwrap();
        assert!(matches!(
            store.load_validated_allowing_unversioned(|_| Ok(())),
            Err(ConfigStoreError::Json(_))
        ));
    }

    #[test]
    fn raw_validator_rejects_primary_without_typed_materialization_or_quarantine() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        store
            .commit(
                0,
                Example {
                    value: "backup".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .commit(
                1,
                Example {
                    value: "previous-primary".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let raw_invalid = serde_json::to_vec_pretty(&serde_json::json!({
            "schema_version": 1,
            "revision": 3,
            "data": {
                "value": "typed-fields-are-valid",
                "future": {"password": "must-not-enter-the-snapshot"}
            }
        }))
        .unwrap();
        std::fs::write(&path, &raw_invalid).unwrap();

        let section = LiveSection::open_with_raw_validator(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
            reject_test_secrets,
        )
        .unwrap();

        let snapshot = section.snapshot();
        assert_eq!(snapshot.status, SectionStatus::Invalid);
        assert_eq!(snapshot.revision, 0);
        assert_eq!(snapshot.data.value, "default");
        assert_eq!(std::fs::read(&path).unwrap(), raw_invalid);
        assert!(!has_example_quarantine(dir.path()));
    }

    #[test]
    fn raw_validator_reload_retains_lkg_as_invalid_without_backup_fallback() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open_with_raw_validator(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
            reject_test_secrets,
        )
        .unwrap();
        commit_two_live_revisions(&section);
        let raw_invalid = serde_json::to_vec_pretty(&serde_json::json!({
            "schema_version": 1,
            "revision": 3,
            "data": {
                "value": "typed-fields-are-valid",
                "future": {"token": "must-not-enter-the-snapshot"}
            }
        }))
        .unwrap();
        std::fs::write(&path, &raw_invalid).unwrap();

        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Invalid { revision: 2, .. }
        ));
        let snapshot = section.snapshot();
        assert_eq!(snapshot.status, SectionStatus::Invalid);
        assert_eq!(snapshot.revision, 2);
        assert_eq!(snapshot.data.value, "two");
        assert_eq!(
            section.repair_authority(),
            LiveRepairAuthority::InvalidAfterGood
        );
        assert_eq!(std::fs::read(&path).unwrap(), raw_invalid);
        assert!(!has_example_quarantine(dir.path()));

        assert!(matches!(
            section
                .commit(
                    2,
                    Example {
                        value: "repaired".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed { revision: 4, .. }
        ));
        assert_eq!(section.snapshot().status, SectionStatus::Healthy);
        assert_eq!(section.snapshot().data.value, "repaired");
        assert!(!has_example_quarantine(dir.path()));
    }

    #[test]
    fn raw_validator_rejects_serialized_commit_candidate_without_publication() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open_with_raw_validator(
            "example",
            AtomicJsonStore::new(&path, 1),
            serde_json::json!({"value": "default"}),
            |_| Ok(()),
            reject_test_secrets,
        )
        .unwrap();
        section
            .commit(0, serde_json::json!({"value": "published"}))
            .unwrap();
        let durable_before = std::fs::read(&path).unwrap();

        assert!(matches!(
            section.commit(
                1,
                serde_json::json!({
                    "value": "candidate",
                    "display": "********"
                })
            ),
            Err(ConfigStoreError::Validation(message)) if message == "raw masked placeholder"
        ));
        let snapshot = section.snapshot();
        assert_eq!(snapshot.status, SectionStatus::Healthy);
        assert_eq!(snapshot.revision, 1);
        assert_eq!(snapshot.data["value"], "published");
        assert_eq!(std::fs::read(&path).unwrap(), durable_before);
        assert!(!has_example_quarantine(dir.path()));
    }

    #[test]
    fn raw_validator_scans_legacy_compatible_data_from_the_same_read() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let raw_invalid =
            br#"{"value":"typed-fields-are-valid","future":{"token":"legacy-secret"}}"#;
        std::fs::write(&path, raw_invalid).unwrap();
        let store: AtomicJsonStore<Example> =
            AtomicJsonStore::new(&path, 1).with_raw_validator(reject_test_secrets);

        assert!(matches!(
            store.load_validated_allowing_unversioned(|_| Ok(())),
            Err(ConfigStoreError::Validation(message)) if message == "raw secret in token"
        ));
        assert_eq!(std::fs::read(&path).unwrap(), raw_invalid);
        assert!(!has_example_quarantine(dir.path()));
    }

    #[test]
    fn invalid_candidate_never_changes_disk_or_snapshot() {
        let dir = TempDir::new().unwrap();
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(dir.path().join("example.json"), 1),
            Example {
                value: "default".into(),
            },
            |value| {
                if value.value.is_empty() {
                    Err("empty".to_string())
                } else {
                    Ok(())
                }
            },
        )
        .unwrap();
        section
            .commit(
                0,
                Example {
                    value: "good".into(),
                },
            )
            .unwrap();
        let before = section.snapshot();
        assert!(section
            .commit(
                1,
                Example {
                    value: String::new()
                }
            )
            .is_err());
        let after = section.snapshot();
        assert_eq!(after.revision, before.revision);
        assert_eq!(after.data.value, "good");
    }

    #[test]
    fn compatibility_replace_uses_latest_durable_base_and_adopts_exact_noop_revision() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 0);
        let external = AtomicJsonStore::new(&path, 1);
        let value = |value: &str| Example {
            value: value.into(),
        };
        section.commit(0, value("local")).unwrap();
        external.commit(1, value("external"), |_| Ok(())).unwrap();

        // Matching the stale process snapshot must not skip the durable write.
        section.replace_from_durable(value("local")).unwrap();
        assert_eq!(section.snapshot().revision, 3);
        assert_eq!(external.load().unwrap().unwrap().data, value("local"));

        external.commit(3, value("external"), |_| Ok(())).unwrap();
        section.replace_from_durable(value("replacement")).unwrap();
        assert_eq!(section.snapshot().revision, 5);
        assert_eq!(section.snapshot().data.as_ref(), &value("replacement"));

        external
            .commit(5, value("replacement"), |_| Ok(()))
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(matches!(
            section.replace_from_durable(value("replacement")).unwrap(),
            Some(ConfigSectionEvent::Changed { revision: 6, .. })
        ));
        assert_eq!(section.snapshot().revision, 6);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(section
            .replace_from_durable(value("replacement"))
            .unwrap()
            .is_none());
    }

    #[test]
    fn compatibility_replace_failure_does_not_publish_external_or_candidate_data() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let mut section = open_example_live_section(&path, 0);
        section
            .commit(
                0,
                Example {
                    value: "local".into(),
                },
            )
            .unwrap();
        let external = AtomicJsonStore::new(&path, 1);
        external
            .commit(
                1,
                Example {
                    value: "external".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        section.store.file.test_fault = Some(AtomicWriteFault::Rename);

        assert!(matches!(
            section.replace_from_durable(Example {
                value: "candidate".into()
            }),
            Err(ConfigStoreError::Io(_))
        ));
        assert_eq!(section.snapshot().revision, 1);
        assert_eq!(section.snapshot().data.value, "local");
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn compatibility_replace_repairs_trusted_lkg_but_rejects_future_schema() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 0);
        let value = |value: &str| Example {
            value: value.into(),
        };
        section.commit(0, value("trusted")).unwrap();
        std::fs::write(&path, br#"{"schema_version":1,"revision":40,"data":{}}"#).unwrap();
        section.replace_from_durable(value("repaired")).unwrap();
        assert_eq!(section.snapshot().revision, 41);

        std::fs::remove_file(&path).unwrap();
        section.replace_from_durable(value("restored")).unwrap();
        assert_eq!(section.snapshot().revision, 42);
        assert_eq!(section.snapshot().data.as_ref(), &value("restored"));

        let future = br#"{"schema_version":2,"revision":90,"data":{"value":"future"}}"#;
        std::fs::write(&path, future).unwrap();
        assert!(matches!(
            section.replace_from_durable(value("unsupported")),
            Err(ConfigStoreError::Validation(message)) if message == "document schema is newer than this runtime"
        ));
        assert_eq!(section.snapshot().revision, 42);
        assert_eq!(section.snapshot().data.as_ref(), &value("restored"));
        assert_eq!(std::fs::read(&path).unwrap(), future);
    }

    #[test]
    fn compatibility_replace_repairs_backup_ahead_of_process_above_observed_floor() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 3);
        let value = |value: &str| Example {
            value: value.into(),
        };
        section.commit(0, value("local")).unwrap();
        let external = AtomicJsonStore::new(&path, 1);
        external
            .commit(1, value("external backup"), |_| Ok(()))
            .unwrap();
        external
            .commit(2, value("external primary"), |_| Ok(()))
            .unwrap();
        std::fs::write(&path, br#"{"schema_version":1,"revision":40,"data":{}}"#).unwrap();

        section.replace_from_durable(value("replacement")).unwrap();
        assert_eq!(section.snapshot().revision, 41);
        assert_eq!(section.snapshot().data.as_ref(), &value("replacement"));
        assert_eq!(external.load().unwrap().unwrap().revision, 41);
    }

    #[test]
    fn compatibility_replace_rejects_future_primary_even_with_valid_backup() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let mut section = open_example_live_section(&path, 3);
        commit_two_live_revisions(&section);
        section.store = section.store.with_raw_validator(reject_test_secrets);
        let before = section.snapshot();

        for data in [
            serde_json::json!({"value": "future"}),
            serde_json::json!({"value": "future", "token": "legacy-secret"}),
        ] {
            let future = serde_json::to_vec(&serde_json::json!({
                "schema_version": 2, "revision": 90, "data": data
            }))
            .unwrap();
            std::fs::write(&path, &future).unwrap();
            assert!(matches!(
                section.replace_from_durable(Example { value: "candidate".into() }),
                Err(ConfigStoreError::Validation(message)) if message == "document schema is newer than this runtime"
            ));
            assert_eq!(section.snapshot().revision, before.revision);
            assert_eq!(section.snapshot().data.as_ref(), before.data.as_ref());
            assert_eq!(std::fs::read(&path).unwrap(), future);
            assert!(!has_example_quarantine(dir.path()));
        }
    }

    #[test]
    fn atomic_write_faults_leave_snapshot_and_primary_unchanged_and_clean_temp() {
        for fault in [
            AtomicWriteFault::DiskFullDuringWrite,
            AtomicWriteFault::FileSync,
            AtomicWriteFault::Rename,
            AtomicWriteFault::DirectorySync,
        ] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("example.json");
            let mut section = open_example_live_section(&path, 0);
            section.store.file.test_fault = Some(fault);
            let before = section.snapshot();

            let error = section
                .commit(
                    before.revision,
                    Example {
                        value: "candidate".to_string(),
                    },
                )
                .unwrap_err();
            assert!(matches!(error, ConfigStoreError::Io(_)), "{fault:?}");
            let next_writer = OpenOptions::new()
                .read(true)
                .write(true)
                .open(sibling_suffix(&path, "lock"))
                .unwrap();
            next_writer.try_lock().unwrap();
            next_writer.unlock().unwrap();
            assert!(!path.exists(), "{fault:?}");
            let after = section.snapshot();
            assert_eq!(after.revision, before.revision, "{fault:?}");
            assert_eq!(after.data.as_ref(), before.data.as_ref(), "{fault:?}");
            assert!(
                std::fs::read_dir(dir.path())
                    .unwrap()
                    .map(Result::unwrap)
                    .all(|entry| !entry.file_name().to_string_lossy().contains(".tmp.")),
                "{fault:?}"
            );
        }
    }

    #[test]
    fn raw_replacement_faults_preserve_existing_bytes_and_clean_staging() {
        for fault in [
            AtomicWriteFault::DiskFullDuringWrite,
            AtomicWriteFault::FileSync,
            AtomicWriteFault::Rename,
            AtomicWriteFault::DirectorySync,
        ] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("raw.json");
            let existing = br#"["existing"]"#;
            std::fs::write(&path, existing).unwrap();
            let mut store = AtomicFileStore::new(&path);
            store.test_fault = Some(fault);

            let error = store
                .write_bytes_without_backup(br#"["candidate"]"#)
                .unwrap_err();

            assert!(matches!(error, ConfigStoreError::Io(_)), "{fault:?}");
            assert_eq!(std::fs::read(&path).unwrap(), existing, "{fault:?}");
            let mut names: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();
            assert_eq!(names, ["raw.json", "raw.json.lock"], "{fault:?}");
        }
    }

    #[test]
    fn io_failure_never_publishes_candidate() {
        let dir = TempDir::new().unwrap();
        let blocked_parent = dir.path().join("blocked");
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(blocked_parent.join("example.json"), 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        std::fs::remove_file(sibling_suffix(section.store.path(), "lock")).unwrap();
        std::fs::remove_dir(&blocked_parent).unwrap();
        std::fs::write(&blocked_parent, b"not a directory").unwrap();
        assert!(section
            .commit(
                0,
                Example {
                    value: "candidate".into(),
                },
            )
            .is_err());
        let snapshot = section.snapshot();
        assert_eq!(snapshot.revision, 0);
        assert_eq!(snapshot.data.value, "default");
    }

    #[test]
    fn envelope_and_event_have_typed_public_contract() {
        let dir = TempDir::new().unwrap();
        let section = LiveSection::open(
            "providers",
            AtomicJsonStore::new(dir.path().join("providers.json"), 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        let event = section
            .commit(
                0,
                Example {
                    value: "configured".into(),
                },
            )
            .unwrap();
        let event_json = serde_json::to_value(event).unwrap();
        assert_eq!(event_json["type"], "config.changed");
        let envelope = serde_json::to_value(section.snapshot().envelope()).unwrap();
        assert_eq!(envelope["revision"], 1);
        assert_eq!(envelope["status"], "healthy");
        assert_eq!(envelope["data"]["value"], "configured");
    }

    #[test]
    fn corrupt_primary_keeps_last_known_good_and_recovers_after_repair() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        section
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
            )
            .unwrap();
        section
            .commit(
                1,
                Example {
                    value: "two".into(),
                },
            )
            .unwrap();
        std::fs::write(&path, b"{broken").unwrap();
        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Invalid { revision: 2, .. }
        ));
        let degraded = section.snapshot();
        assert_eq!(degraded.status, SectionStatus::Degraded);
        assert_eq!(degraded.revision, 2);
        assert_eq!(degraded.data.value, "two");
        section
            .store
            .file
            .write_bytes_without_backup(
                &serde_json::to_vec_pretty(&RevisionedDocument {
                    schema_version: 1,
                    revision: 3,
                    data: Example {
                        value: "fixed".into(),
                    },
                })
                .unwrap(),
            )
            .unwrap();
        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Recovered { revision: 3, .. }
        ));
        assert_eq!(section.snapshot().data.value, "fixed");
    }

    #[test]
    fn degraded_live_section_repairs_from_its_published_lkg_revision() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        section
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
            )
            .unwrap();
        section
            .commit(
                1,
                Example {
                    value: "two".into(),
                },
            )
            .unwrap();

        std::fs::write(&path, b"{broken primary").unwrap();
        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Invalid { revision: 2, .. }
        ));
        let degraded = section.snapshot();
        assert_eq!(degraded.status, SectionStatus::Degraded);
        assert_eq!(degraded.revision, 2);
        assert_eq!(degraded.data.value, "two");

        assert!(matches!(
            section
                .commit(
                    2,
                    Example {
                        value: "repaired".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed { revision: 3, .. }
        ));
        let repaired = section.snapshot();
        assert_eq!(repaired.status, SectionStatus::Healthy);
        assert_eq!(repaired.revision, 3);
        assert_eq!(repaired.data.value, "repaired");
        let durable = section.store.load().unwrap().unwrap();
        assert_eq!(durable.revision, 3);
        assert_eq!(durable.data.value, "repaired");
        assert!(matches!(
            section.commit(
                2,
                Example {
                    value: "stale".into(),
                },
            ),
            Err(ConfigStoreError::Conflict {
                expected: 2,
                actual: 3
            })
        ));
    }

    #[test]
    fn retained_live_snapshot_repairs_deleted_primary_above_live_revision() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 3);
        commit_two_live_revisions(&section);

        std::fs::remove_file(&path).unwrap();
        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Invalid { revision: 2, .. }
        ));
        let missing = section.snapshot();
        assert_eq!(missing.status, SectionStatus::Missing);
        assert_eq!(missing.revision, 2);
        assert_eq!(missing.data.value, "two");
        assert_eq!(
            section.repair_authority(),
            LiveRepairAuthority::MissingAfterGood
        );

        assert!(matches!(
            section
                .commit(
                    2,
                    Example {
                        value: "repaired".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed { revision: 3, .. }
        ));
        let durable = section.store.load().unwrap().unwrap();
        assert_eq!(durable.revision, 3);
        assert_eq!(durable.data.value, "repaired");
        assert_eq!(section.repair_authority(), LiveRepairAuthority::None);
    }

    #[test]
    fn retained_live_snapshot_repairs_typed_invalid_primary_without_backup() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 0);
        commit_two_live_revisions(&section);
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 1,
                "revision": 2,
                "data": {"value": 42}
            }))
            .unwrap(),
        )
        .unwrap();

        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Invalid { revision: 2, .. }
        ));
        assert_eq!(section.snapshot().status, SectionStatus::Invalid);
        assert_eq!(
            section.repair_authority(),
            LiveRepairAuthority::InvalidAfterGood
        );
        assert!(matches!(
            section
                .commit(
                    2,
                    Example {
                        value: "repaired".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed { revision: 3, .. }
        ));
        let durable = section.store.load().unwrap().unwrap();
        assert_eq!(durable.revision, 3);
        assert_eq!(durable.data.value, "repaired");
    }

    #[test]
    fn retained_live_snapshot_repairs_semantically_invalid_primary_without_backup() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let mut store = AtomicJsonStore::new(&path, 1);
        store.file.backup_generations = 0;
        let section = LiveSection::open(
            "example",
            store,
            Example {
                value: "default".into(),
            },
            |value| {
                if value.value == "invalid" {
                    Err("invalid test value".to_string())
                } else {
                    Ok(())
                }
            },
        )
        .unwrap();
        commit_two_live_revisions(&section);
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&RevisionedDocument {
                schema_version: 1,
                revision: 2,
                data: Example {
                    value: "invalid".into(),
                },
            })
            .unwrap(),
        )
        .unwrap();

        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Invalid { revision: 2, .. }
        ));
        assert_eq!(
            section.repair_authority(),
            LiveRepairAuthority::InvalidAfterGood
        );
        assert!(matches!(
            section
                .commit(
                    2,
                    Example {
                        value: "repaired".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed { revision: 3, .. }
        ));
    }

    #[test]
    fn retained_live_repair_rejects_valid_primary_that_appears_before_commit() {
        for (durable_revision, durable_value) in [(1, "rollback"), (2, "same-revision-edit")] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("example.json");
            let section = open_example_live_section(&path, 0);
            commit_two_live_revisions(&section);
            std::fs::remove_file(&path).unwrap();
            section.reload();
            assert_eq!(
                section.repair_authority(),
                LiveRepairAuthority::MissingAfterGood
            );
            std::fs::write(
                &path,
                serde_json::to_vec_pretty(&RevisionedDocument {
                    schema_version: 1,
                    revision: durable_revision,
                    data: Example {
                        value: durable_value.into(),
                    },
                })
                .unwrap(),
            )
            .unwrap();

            assert!(matches!(
                section.commit(
                    2,
                    Example {
                        value: "must-not-overwrite".into(),
                    },
                ),
                Err(ConfigStoreError::Conflict {
                    expected: 2,
                    actual,
                }) if actual == durable_revision
            ));
            let durable = section.store.load().unwrap().unwrap();
            assert_eq!(durable.revision, durable_revision);
            assert_eq!(durable.data.value, durable_value);
        }
    }

    #[test]
    fn retained_live_repair_overflow_does_not_partially_write() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 0);
        commit_two_live_revisions(&section);
        let invalid = serde_json::to_vec_pretty(&serde_json::json!({
            "schema_version": 1,
            "revision": u64::MAX,
            "data": {"value": 42}
        }))
        .unwrap();
        std::fs::write(&path, &invalid).unwrap();
        section.reload();
        assert_eq!(
            section.repair_authority(),
            LiveRepairAuthority::InvalidAfterGood
        );

        assert!(matches!(
            section.commit(
                2,
                Example {
                    value: "must-not-persist".into(),
                },
            ),
            Err(ConfigStoreError::Validation(message)) if message == "revision counter exhausted"
        ));
        assert_eq!(std::fs::read(&path).unwrap(), invalid);
        let snapshot = section.snapshot();
        assert_eq!(snapshot.status, SectionStatus::Invalid);
        assert_eq!(snapshot.revision, 2);
        assert_eq!(snapshot.data.value, "two");
    }

    #[test]
    fn initial_invalid_default_has_no_live_repair_authority() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let invalid = b"{initially invalid".to_vec();
        std::fs::write(&path, &invalid).unwrap();
        let section = open_example_live_section(&path, 0);
        assert_eq!(section.snapshot().status, SectionStatus::Invalid);
        assert_eq!(section.snapshot().revision, 0);
        assert_eq!(section.repair_authority(), LiveRepairAuthority::None);

        assert!(section
            .commit(
                0,
                Example {
                    value: "must-not-persist".into(),
                },
            )
            .is_err());
        assert_eq!(std::fs::read(path).unwrap(), invalid);
    }

    #[test]
    fn newer_schema_does_not_gain_live_repair_authority() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 0);
        commit_two_live_revisions(&section);
        let newer = serde_json::to_vec_pretty(&RevisionedDocument {
            schema_version: 2,
            revision: 3,
            data: Example {
                value: "future".into(),
            },
        })
        .unwrap();
        std::fs::write(&path, &newer).unwrap();

        section.reload();
        assert_eq!(section.snapshot().status, SectionStatus::Invalid);
        assert_eq!(section.repair_authority(), LiveRepairAuthority::None);
        assert!(section
            .commit(
                2,
                Example {
                    value: "must-not-persist".into(),
                },
            )
            .is_err());
        assert_eq!(std::fs::read(path).unwrap(), newer);
    }

    #[cfg(unix)]
    #[test]
    fn io_invalidated_snapshot_does_not_gain_repair_authority() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = open_example_live_section(&path, 3);
        commit_two_live_revisions(&section);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let event = section.reload();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();

        assert!(matches!(
            event,
            ConfigSectionEvent::Invalid { revision: 2, .. }
        ));
        assert_eq!(section.snapshot().status, SectionStatus::Invalid);
        assert_eq!(section.repair_authority(), LiveRepairAuthority::None);
        std::fs::remove_file(&path).unwrap();
        assert!(matches!(
            section.commit(
                2,
                Example {
                    value: "must-not-persist".into(),
                },
            ),
            Err(ConfigStoreError::Conflict {
                expected: 2,
                actual: 0,
            })
        ));
        assert!(!path.exists());
    }

    #[test]
    fn healthy_live_commit_rejects_same_revision_external_content() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        section
            .commit(
                0,
                Example {
                    value: "published".into(),
                },
            )
            .unwrap();
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&RevisionedDocument {
                schema_version: 1,
                revision: 1,
                data: Example {
                    value: "external".into(),
                },
            })
            .unwrap(),
        )
        .unwrap();

        assert!(matches!(
            section.commit(
                1,
                Example {
                    value: "candidate".into(),
                },
            ),
            Err(ConfigStoreError::Conflict {
                expected: 1,
                actual: 1,
            })
        ));
        assert_eq!(section.snapshot().data.value, "published");
        let durable = section.store.load().unwrap().unwrap();
        assert_eq!(durable.revision, 1);
        assert_eq!(durable.data.value, "external");
    }

    #[test]
    fn adopt_committed_validates_and_never_writes_the_durable_document() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "default".into(),
            },
            |candidate: &Example| {
                (candidate.value != "invalid")
                    .then_some(())
                    .ok_or_else(|| "invalid candidate".to_string())
            },
        )
        .unwrap();
        let durable = serde_json::to_vec_pretty(&RevisionedDocument {
            schema_version: 1,
            revision: 1,
            data: Example {
                value: "committed".into(),
            },
        })
        .unwrap();
        std::fs::write(&path, &durable).unwrap();

        assert!(matches!(
            section.adopt_committed(
                1,
                2,
                Example {
                    value: "wrong-base".into(),
                },
            ),
            Err(ConfigStoreError::Conflict {
                expected: 1,
                actual: 0
            })
        ));
        assert!(matches!(
            section.adopt_committed(
                0,
                2,
                Example {
                    value: "skipped-revision".into(),
                },
            ),
            Err(ConfigStoreError::Validation(_))
        ));
        assert!(matches!(
            section.adopt_committed(
                0,
                1,
                Example {
                    value: "invalid".into(),
                },
            ),
            Err(ConfigStoreError::Validation(_))
        ));
        assert_eq!(
            std::fs::read(&path).unwrap(),
            durable,
            "rejected adoptions must never rewrite the compound transaction"
        );

        assert_eq!(
            section
                .adopt_committed(
                    0,
                    1,
                    Example {
                        value: "committed".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed {
                section: "example".to_string(),
                revision: 1,
            }
        );
        assert_eq!(section.snapshot().revision, 1);
        assert_eq!(section.snapshot().data.value, "committed");
        assert_eq!(
            std::fs::read(&path).unwrap(),
            durable,
            "successful adoption is process-local and must not touch disk"
        );
    }

    #[test]
    fn durable_base_adoption_catches_up_only_a_snapshot_not_ahead_of_expected() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "local-r0".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        let durable = serde_json::to_vec_pretty(&RevisionedDocument {
            schema_version: 1,
            revision: 2,
            data: Example {
                value: "durable-r2".into(),
            },
        })
        .unwrap();
        std::fs::write(&path, &durable).unwrap();

        assert_eq!(
            section
                .adopt_committed_from_durable_base(
                    1,
                    2,
                    Example {
                        value: "durable-r2".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed {
                section: "example".to_string(),
                revision: 2,
            }
        );
        assert_eq!(section.snapshot().revision, 2);
        assert_eq!(section.snapshot().data.value, "durable-r2");
        assert!(matches!(
            section.adopt_committed_from_durable_base(
                1,
                2,
                Example {
                    value: "same-revision-divergence".into(),
                },
            ),
            Err(ConfigStoreError::Conflict {
                expected: 1,
                actual: 2
            })
        ));
        assert_eq!(section.snapshot().data.value, "durable-r2");
        assert_eq!(std::fs::read(path).unwrap(), durable);
    }

    #[test]
    fn failed_durable_base_commit_leaves_intermediate_revision_for_reload() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&RevisionedDocument {
                schema_version: 1,
                revision: 0,
                data: Example {
                    value: "local-r0".into(),
                },
            })
            .unwrap(),
        )
        .unwrap();
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "local-r0".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        let external = AtomicJsonStore::new(&path, 1);
        external
            .commit(
                0,
                Example {
                    value: "durable-r1".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let captured_base = Example {
            value: "durable-r1".into(),
        };

        // An out-of-contract editor reuses r1 with different content after
        // the exact base was captured. The content-aware durable CAS must
        // reject it without advancing or publishing the stale local snapshot.
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&RevisionedDocument {
                schema_version: 1,
                revision: 1,
                data: Example {
                    value: "rewritten-r1".into(),
                },
            })
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            section.commit_from_durable_base_with_envelope(
                1,
                &captured_base,
                Example {
                    value: "candidate-r2".into(),
                },
            ),
            Err(ConfigStoreError::Conflict {
                expected: 1,
                actual: 1
            })
        ));
        assert_eq!(section.snapshot().revision, 0);
        assert_eq!(section.snapshot().data.value, "local-r0");

        assert_eq!(
            section.reload(),
            ConfigSectionEvent::Changed {
                section: "example".to_string(),
                revision: 1,
            }
        );
        assert_eq!(section.snapshot().revision, 1);
        assert_eq!(section.snapshot().data.value, "rewritten-r1");
    }

    #[test]
    fn degraded_live_repair_rejects_any_reappeared_valid_primary() {
        for reappeared_value in ["external", "published"] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("example.json");
            let section = LiveSection::open(
                "example",
                AtomicJsonStore::new(&path, 1),
                Example {
                    value: "default".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
            section
                .commit(
                    0,
                    Example {
                        value: "first".into(),
                    },
                )
                .unwrap();
            section
                .commit(
                    1,
                    Example {
                        value: "published".into(),
                    },
                )
                .unwrap();
            std::fs::write(&path, b"{broken primary").unwrap();
            assert!(matches!(
                section.reload(),
                ConfigSectionEvent::Invalid { revision: 2, .. }
            ));
            assert_eq!(section.snapshot().status, SectionStatus::Degraded);
            std::fs::write(
                &path,
                serde_json::to_vec_pretty(&RevisionedDocument {
                    schema_version: 1,
                    revision: 2,
                    data: Example {
                        value: reappeared_value.into(),
                    },
                })
                .unwrap(),
            )
            .unwrap();

            assert!(matches!(
                section.commit(
                    2,
                    Example {
                        value: "candidate".into(),
                    },
                ),
                Err(ConfigStoreError::Conflict {
                    expected: 2,
                    actual: 2,
                })
            ));
            let snapshot = section.snapshot();
            assert_eq!(snapshot.status, SectionStatus::Degraded);
            assert_eq!(snapshot.revision, 2);
            assert_eq!(snapshot.data.value, "published");
            let durable = section.store.load().unwrap().unwrap();
            assert_eq!(durable.revision, 2);
            assert_eq!(durable.data.value, reappeared_value);
        }
    }

    #[test]
    fn healthy_live_commit_accepts_same_revision_same_content() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = LiveSection::open(
            "example",
            AtomicJsonStore::new(&path, 1),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        section
            .commit(
                0,
                Example {
                    value: "published".into(),
                },
            )
            .unwrap();
        // Deliberately rewrite equivalent content with a different byte layout.
        std::fs::write(
            &path,
            serde_json::to_vec(&RevisionedDocument {
                schema_version: 1,
                revision: 1,
                data: Example {
                    value: "published".into(),
                },
            })
            .unwrap(),
        )
        .unwrap();

        assert!(matches!(
            section
                .commit(
                    1,
                    Example {
                        value: "candidate".into(),
                    },
                )
                .unwrap(),
            ConfigSectionEvent::Changed { revision: 2, .. }
        ));
        assert_eq!(section.snapshot().data.value, "candidate");
        assert_eq!(section.store.load().unwrap().unwrap().revision, 2);
    }

    #[cfg(windows)]
    #[test]
    fn windows_replace_existing_is_atomic_without_displaced_artifact() {
        let dir = TempDir::new().unwrap();
        let target = dir.path().join("example.json");
        let staging = dir.path().join(".example.json.tmp.test");
        std::fs::write(&target, b"old").unwrap();
        std::fs::write(&staging, b"new").unwrap();

        replace_path(&staging, &target).unwrap();

        assert_eq!(std::fs::read(&target).unwrap(), b"new");
        assert!(!staging.exists());
        assert!(std::fs::read_dir(dir.path()).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains(".replace-old.")
        }));
    }

    #[test]
    fn repeated_invalid_load_reuses_content_identical_quarantine() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        store
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .commit(
                1,
                Example {
                    value: "two".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        std::fs::write(&path, b"{same broken bytes").unwrap();

        let first = store.load().unwrap().unwrap().quarantine_path.unwrap();
        let second = store.load().unwrap().unwrap().quarantine_path.unwrap();
        assert_eq!(first, second);
        let count = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with("example.json.corrupt."))
            })
            .count();
        assert_eq!(count, 1);
        assert_eq!(std::fs::read(first).unwrap(), b"{same broken bytes");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(second).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn validated_load_waits_for_the_store_lock() {
        let dir = TempDir::new().unwrap();
        let store = AtomicJsonStore::new(dir.path().join("example.json"), 1);
        store
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let held = store.file.lock().unwrap();
        let reader = store.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let join = std::thread::spawn(move || {
            tx.send(reader.load().map(|value| value.unwrap().revision))
                .unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
        drop(held);
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap(), 1);
        join.join().unwrap();
    }

    #[test]
    fn schema_invalid_primary_recovers_from_validated_backup_on_startup() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        store
            .commit(
                0,
                Example {
                    value: "last-known-good".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .commit(
                1,
                Example {
                    value: "newer".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store
            .file
            .write_bytes_without_backup(
                &serde_json::to_vec_pretty(&RevisionedDocument {
                    schema_version: 1,
                    revision: 3,
                    data: Example {
                        value: String::new(),
                    },
                })
                .unwrap(),
            )
            .unwrap();

        let section = LiveSection::open(
            "example",
            store,
            Example {
                value: "default".into(),
            },
            |value| {
                if value.value.is_empty() {
                    Err("empty".to_string())
                } else {
                    Ok(())
                }
            },
        )
        .unwrap();
        let snapshot = section.snapshot();
        assert_eq!(snapshot.status, SectionStatus::Degraded);
        assert_eq!(snapshot.revision, 1);
        assert_eq!(snapshot.data.value, "last-known-good");
    }

    #[test]
    fn concurrent_writers_have_one_winner() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        store
            .commit(
                0,
                Example {
                    value: "base".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let first = store.clone();
        let second = store.clone();
        let a =
            std::thread::spawn(move || first.commit(1, Example { value: "a".into() }, |_| Ok(())));
        let b =
            std::thread::spawn(move || second.commit(1, Example { value: "b".into() }, |_| Ok(())));
        let results = [a.join().unwrap(), b.join().unwrap()];
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(results.iter().filter(|result| result.is_err()).count(), 1);
    }

    #[test]
    fn backup_rotation_replaces_existing_oldest_generation() {
        let dir = TempDir::new().unwrap();
        let store = AtomicJsonStore::new(dir.path().join("example.json"), 1);
        for expected in 0..5 {
            store
                .commit(
                    expected,
                    Example {
                        value: format!("value-{}", expected + 1),
                    },
                    |_| Ok(()),
                )
                .unwrap();
        }
        assert_eq!(
            store
                .read_document(&store.file.backup_path(0))
                .unwrap()
                .revision,
            4
        );
        assert_eq!(
            store
                .read_document(&store.file.backup_path(1))
                .unwrap()
                .revision,
            3
        );
        assert_eq!(
            store
                .read_document(&store.file.backup_path(2))
                .unwrap()
                .revision,
            2
        );
    }

    #[test]
    fn external_content_edit_gets_new_durable_revision_and_stales_old_cas() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let store = AtomicJsonStore::new(&path, 1);
        let section = LiveSection::open(
            "example",
            store.clone(),
            Example {
                value: "default".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
        section
            .commit(
                0,
                Example {
                    value: "api".into(),
                },
            )
            .unwrap();
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&RevisionedDocument {
                schema_version: 1,
                revision: 1,
                data: Example {
                    value: "external".into(),
                },
            })
            .unwrap(),
        )
        .unwrap();

        assert!(matches!(
            section.reload(),
            ConfigSectionEvent::Changed { revision: 2, .. }
        ));
        assert_eq!(section.snapshot().data.value, "external");
        assert_eq!(store.load().unwrap().unwrap().revision, 2);
        assert!(matches!(
            section.commit(
                1,
                Example {
                    value: "stale".into(),
                }
            ),
            Err(ConfigStoreError::Conflict {
                expected: 1,
                actual: 2
            })
        ));
    }

    #[test]
    fn reload_cannot_overtake_commit_between_durable_write_and_publish() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let section = Arc::new(
            LiveSection::open(
                "example",
                AtomicJsonStore::new(&path, 1),
                Example {
                    value: "default".into(),
                },
                |_| Ok(()),
            )
            .unwrap(),
        );
        section
            .commit(
                0,
                Example {
                    value: "initial".into(),
                },
            )
            .unwrap();

        let (durable_tx, durable_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let committing = Arc::clone(&section);
        let commit = std::thread::spawn(move || {
            committing.commit_inner(
                1,
                Example {
                    value: "commit".into(),
                },
                || {
                    durable_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                },
            )
        });
        durable_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        // Simulate an editor write after commit's durable store operation but
        // before its in-memory publication.
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&RevisionedDocument {
                schema_version: 1,
                revision: 2,
                data: Example {
                    value: "external".into(),
                },
            })
            .unwrap(),
        )
        .unwrap();
        let (reload_tx, reload_rx) = std::sync::mpsc::channel();
        let reloading = Arc::clone(&section);
        let reload = std::thread::spawn(move || {
            reload_tx.send(reloading.reload()).unwrap();
        });
        assert!(
            reload_rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "reload must wait until commit has published"
        );

        release_tx.send(()).unwrap();
        assert!(matches!(
            commit.join().unwrap().unwrap(),
            ConfigSectionEvent::Changed { revision: 2, .. }
        ));
        assert!(matches!(
            reload_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            ConfigSectionEvent::Changed { revision: 3, .. }
        ));
        reload.join().unwrap();

        let snapshot = section.snapshot();
        let disk = section.store.load().unwrap().unwrap();
        assert_eq!(snapshot.revision, 3);
        assert_eq!(snapshot.revision, disk.revision);
        assert_eq!(snapshot.data.value, "external");
        assert_eq!(snapshot.data.as_ref(), &disk.data);
    }

    #[test]
    fn concurrent_live_commits_publish_only_the_cas_winner() {
        let dir = TempDir::new().unwrap();
        let section = Arc::new(
            LiveSection::open(
                "example",
                AtomicJsonStore::new(dir.path().join("example.json"), 1),
                Example {
                    value: "default".into(),
                },
                |_| Ok(()),
            )
            .unwrap(),
        );
        section
            .commit(
                0,
                Example {
                    value: "initial".into(),
                },
            )
            .unwrap();

        let barrier = Arc::new(std::sync::Barrier::new(3));
        let spawn = |value: &'static str| {
            let section = Arc::clone(&section);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                (
                    value,
                    section.commit(
                        1,
                        Example {
                            value: value.into(),
                        },
                    ),
                )
            })
        };
        let first = spawn("first");
        let second = spawn("second");
        barrier.wait();
        let results = [first.join().unwrap(), second.join().unwrap()];
        let winner = results
            .iter()
            .find_map(|(value, result)| result.as_ref().ok().map(|_| *value))
            .unwrap();
        assert_eq!(
            results.iter().filter(|(_, result)| result.is_ok()).count(),
            1
        );
        assert_eq!(
            results.iter().filter(|(_, result)| result.is_err()).count(),
            1
        );

        let snapshot = section.snapshot();
        let disk = section.store.load().unwrap().unwrap();
        assert_eq!(snapshot.revision, 2);
        assert_eq!(snapshot.revision, disk.revision);
        assert_eq!(snapshot.data.value, winner);
        assert_eq!(snapshot.data.as_ref(), &disk.data);
    }

    #[test]
    fn watcher_stop_wakes_receiver_and_never_fabricates_paths() {
        let dir = tempfile::tempdir().unwrap();
        let watcher = ConfigDirectoryWatcher::watch(dir.path(), Duration::from_millis(10)).unwrap();
        let stop = watcher.stop_handle();
        let (ready, waiting) = mpsc::channel();
        let (done, exited) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            ready.send(()).unwrap();
            for _ in 0..2 {
                assert_eq!(
                    watcher.recv_timeout(Duration::from_secs(60)),
                    Err(mpsc::RecvTimeoutError::Disconnected),
                );
            }
            done.send(()).unwrap();
        });
        waiting.recv().unwrap();
        stop.stop();
        stop.stop();
        exited.recv_timeout(Duration::from_secs(5)).unwrap();
        worker.join().unwrap();
        let other = ConfigDirectoryWatcher::watch(dir.path(), Duration::from_millis(10)).unwrap();
        let interrupt = other.stop_handle();
        interrupt
            .wake
            .upgrade()
            .unwrap()
            .send(vec![dir.path().join("queued.json")])
            .unwrap();
        interrupt.stop();
        assert_eq!(
            other.recv_timeout(Duration::ZERO),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn watcher_checks_already_queued_batches_against_the_latest_marker() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().canonicalize().unwrap().join("example.json");
        let other = path.with_file_name("other.json");
        let mut watcher =
            ConfigDirectoryWatcher::watch(dir.path(), Duration::from_millis(50)).unwrap();
        // Force the worker to finish batching before the writer can register.
        // A mixed batch must still deliver the independent path.
        let (tx, rx) = mpsc::channel();
        watcher.changes = rx;
        std::fs::write(&path, b"self").unwrap();
        tx.send(vec![path.clone()]).unwrap();
        tx.send(vec![path.clone(), other.clone()]).unwrap();
        watcher.self_write_marker().mark_self_write(&path);
        let receive = || watcher.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(receive(), vec![other]);

        // An external edit invalidates the marker, including for a later revert.
        for value in ["external", "self"] {
            std::fs::write(&path, value).unwrap();
            tx.send(vec![path.clone()]).unwrap();
            assert_eq!(receive(), vec![path.clone()]);
        }

        std::fs::remove_file(&path).unwrap();
        watcher.mark_self_write(&path);
        tx.send(vec![path.clone()]).unwrap();
        assert_eq!(
            watcher.recv_timeout(Duration::ZERO),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        std::fs::write(&path, b"recreated").unwrap();
        tx.send(vec![path.clone()]).unwrap();
        assert_eq!(receive(), vec![path]);
    }

    #[test]
    fn watcher_ignores_read_notifications_but_keeps_close_after_write() {
        use notify::event::{AccessKind, AccessMode, EventKind};
        let mut paths = BTreeSet::new();
        let mut collect = |kind| {
            let event = Event::new(EventKind::Access(kind)).add_path("example.json".into());
            collect_event_paths(Ok(event), &mut paths);
            std::mem::take(&mut paths)
        };
        assert!(collect(AccessKind::Open(AccessMode::Any)).is_empty());
        assert!(collect(AccessKind::Read).is_empty());
        assert!(collect(AccessKind::Close(AccessMode::Read)).is_empty());
        assert_eq!(
            collect(AccessKind::Close(AccessMode::Write)),
            BTreeSet::from([PathBuf::from("example.json")])
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn watcher_reconciles_config_while_native_notifications_are_silent() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("providers.json");
        std::fs::write(&path, b"old").unwrap();
        let watcher =
            ConfigDirectoryWatcher::watch_with(&root, Duration::from_millis(50), |_, events| {
                Ok(macos::NativeWatch::silent(events))
            })
            .unwrap();
        let receive = || watcher.recv_timeout(Duration::from_secs(2)).unwrap();

        let temp = root.join(".provider.tmp");
        std::fs::write(&temp, b"new").unwrap();
        std::fs::rename(temp, &path).unwrap();
        assert_eq!(receive(), vec![path.clone()]);

        std::fs::write(&path, b"own").unwrap();
        watcher.mark_self_write(&path);
        std::fs::write(root.join("unrelated.json"), b"ignored").unwrap();
        assert_eq!(
            watcher.recv_timeout(Duration::from_millis(900)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        std::fs::write(&path, b"ext").unwrap();
        assert_eq!(receive(), vec![path.clone()]);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(receive(), vec![path]);
        let backup = root.join("config.json.bak.2");
        std::fs::write(&backup, b"{}").unwrap();
        assert_eq!(receive(), vec![backup]);
    }

    #[test]
    fn watcher_coalesces_atomic_rename_and_ignores_self_write() {
        let dir = TempDir::new().unwrap();
        // Exercise a real section so the same coalescing contract applies
        // when macOS delivers the edit via periodic reconciliation.
        let path = dir.path().join("tools-skills.json");
        let watcher = ConfigDirectoryWatcher::watch(dir.path(), Duration::from_millis(50)).unwrap();
        let temp = dir.path().join(".tools-skills.json.editor-tmp");
        std::fs::write(&temp, b"{}\n").unwrap();
        std::fs::rename(temp, &path).unwrap();
        let changed = watcher.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(changed, vec![path.canonicalize().unwrap()]);

        std::fs::write(&path, b"{\"self\":true}\n").unwrap();
        watcher.mark_self_write(&path);
        assert_eq!(
            watcher.recv_timeout(Duration::from_millis(250)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        std::fs::write(&path, b"external").unwrap();
        assert_eq!(
            watcher.recv_timeout(Duration::from_secs(2)).unwrap(),
            vec![path.canonicalize().unwrap()]
        );
    }

    #[cfg(unix)]
    #[test]
    fn sensitive_store_enforces_directory_and_file_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let root = TempDir::new().unwrap();
        let dir = root.path().join("private");
        let path = dir.join("credentials.json");
        let store = AtomicJsonStore::new(&path, 1).sensitive(true);
        store
            .commit(
                0,
                Example {
                    value: "secret".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    #[test]
    fn ordinary_replace_preserves_stricter_existing_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("example.json");
        let mut store = AtomicJsonStore::new(&path, 1);
        store.file.backup_generations = 1;
        store
            .commit(
                0,
                Example {
                    value: "one".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        store
            .commit(
                1,
                Example {
                    value: "two".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(store.file.backup_path(0))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        std::fs::set_permissions(
            store.file.backup_path(0),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        store
            .commit(
                2,
                Example {
                    value: "three".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        assert_eq!(
            std::fs::metadata(store.file.backup_path(0))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    #[test]
    fn ordinary_new_file_respects_process_umask() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("umask.json");
        let status = std::process::Command::new("sh")
            .arg("-c")
            .arg(
                "umask 077; exec \"$BAMBOO_CONFIG_TEST_BIN\" --exact \
                 config_store::tests::ordinary_new_file_umask_child",
            )
            .env("BAMBOO_CONFIG_TEST_BIN", std::env::current_exe().unwrap())
            .env("BAMBOO_CONFIG_UMASK_TEST_PATH", &path)
            .status()
            .unwrap();
        assert!(status.success());
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    #[test]
    fn ordinary_new_file_umask_child() {
        let Some(path) = std::env::var_os("BAMBOO_CONFIG_UMASK_TEST_PATH") else {
            return;
        };
        AtomicJsonStore::new(PathBuf::from(path), 1)
            .commit(
                0,
                Example {
                    value: "child".into(),
                },
                |_| Ok(()),
            )
            .unwrap();
    }
}
