//! Isolated encrypted credential persistence.
//!
//! Status APIs expose metadata. Runtime resolution through
//! [`CredentialStore::resolve`] or [`CredentialStore::resolve_with_resolver`]
//! wraps plaintext in a type whose `Debug` implementation is always redacted.

use crate::config_store::{invalid_config, invalid_if, next_revision, RequiredConfig};
use bamboo_domain::mcp_config::{McpConfig, TransportConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(crate) mod share;

use crate::config_crypto::{legacy_crypto_store_error, LegacyCredentialError};
use crate::config_store::{
    AtomicJsonStore, CommitAuthority, ConfigStoreError, ConfigStoreResult, SectionSourceKind,
    SectionStatus,
};
use crate::encryption::{
    legacy_ciphertext_key, CiphertextKeyRequest, CiphertextReadError, ParsedCiphertext,
};
use crate::master_key::{MasterKey, MasterKeyError};

const CREDENTIAL_SCHEMA_VERSION: u32 = 1;
const ENCRYPTION_KEY_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct CredentialRef(String);

impl<'de> Deserialize<'de> for CredentialRef {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(value).map_err(serde::de::Error::custom)
    }
}

impl CredentialRef {
    pub fn parse(value: impl Into<String>) -> ConfigStoreResult<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 160
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
        invalid_if(!valid, "credential reference has an invalid format")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialSource {
    User,
    Migrated,
    Environment,
    ExternalStore,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CredentialStatus {
    pub credential_ref: CredentialRef,
    pub configured: bool,
    pub source: CredentialSource,
    pub updated_at: Option<DateTime<Utc>>,
}

/// Truthful health metadata for a credential document read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CredentialStoreHealth {
    pub revision: u64,
    pub status: SectionStatus,
    pub source: SectionSourceKind,
    pub last_error: Option<String>,
}

impl CredentialStoreHealth {
    pub fn committed(revision: u64) -> Self {
        Self {
            revision,
            status: SectionStatus::Healthy,
            source: SectionSourceKind::File,
            last_error: None,
        }
    }
}

pub struct SecretValue(String);

impl SecretValue {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretValue([REDACTED])")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CredentialEntry {
    ciphertext: String,
    source: CredentialSource,
    updated_at: DateTime<Utc>,
    key_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_id: Option<String>,
    /// Monotonic source-section revision for migrated records. User-written
    /// entries keep this absent and always outrank migration replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    migration_generation: Option<u64>,
}

impl CredentialEntry {
    fn resolve(&self) -> ConfigStoreResult<SecretValue> {
        self.resolve_with_resolver(None, legacy_ciphertext_key)
    }

    fn resolve_with_resolver(
        &self,
        data_dir_id: Option<Uuid>,
        resolve_key: impl FnOnce(CiphertextKeyRequest) -> Result<MasterKey, MasterKeyError>,
    ) -> ConfigStoreResult<SecretValue> {
        self.decrypt_with_resolver(data_dir_id, resolve_key)
            .map(SecretValue)
            .map_err(|error| {
                legacy_crypto_store_error(error.into_legacy_error(), || {
                    "credential decryption failed".to_string()
                })
            })
    }

    fn decrypt_with_resolver(
        &self,
        data_dir_id: Option<Uuid>,
        resolve_key: impl FnOnce(CiphertextKeyRequest) -> Result<MasterKey, MasterKeyError>,
    ) -> Result<String, CiphertextReadError> {
        ParsedCiphertext::for_credential(
            &self.ciphertext,
            self.key_version,
            self.key_id.as_deref(),
        )?
        .decrypt(data_dir_id, resolve_key)
    }

    fn decrypt(&self) -> Result<String, CiphertextReadError> {
        self.decrypt_with_resolver(None, legacy_ciphertext_key)
    }

    fn validates(&self, validate: impl FnOnce(&str) -> bool) -> ConfigStoreResult<bool> {
        match self.decrypt() {
            Ok(value) => Ok(validate(&value)),
            Err(CiphertextReadError::MasterKey(error)) => {
                Err(LegacyCredentialError::from(error).into())
            }
            Err(_) => Ok(false),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct CredentialDocument {
    #[serde(default)]
    entries: BTreeMap<CredentialRef, CredentialEntry>,
}

#[derive(Debug)]
pub(crate) struct PreparedCredentialMigration {
    pub bytes: Vec<u8>,
    pub added: usize,
}

#[derive(Debug)]
pub(crate) struct PreparedProviderCredentialUpdate {
    pub bytes: Vec<u8>,
    pub expected_revision: u64,
    pub revision: u64,
    pub touched_refs: Vec<CredentialRef>,
    pub required_refs: Vec<CredentialRef>,
}

pub(crate) type PersistedConnectCredentialRefs =
    BTreeMap<String, (Option<CredentialRef>, Option<CredentialRef>)>;

#[derive(Debug, Clone, Default)]
pub(crate) struct PersistedAccessCredentialRefs {
    pub password: Option<CredentialRef>,
    pub devices: BTreeMap<String, CredentialRef>,
}

impl PreparedProviderCredentialUpdate {
    pub(crate) fn advance_revision_for_domain_change(&mut self) -> ConfigStoreResult<()> {
        if self.revision != self.expected_revision {
            return Ok(());
        }
        self.revision = next_revision(self.revision)?;
        let mut envelope: Value = serde_json::from_slice(&self.bytes)?;
        envelope["revision"] = Value::from(self.revision);
        self.bytes = serde_json::to_vec_pretty(&envelope)?;
        Ok(())
    }

    /// Validate the active owned references against the exact credential
    /// candidate that would be staged. This keeps metadata/keep mutations
    /// from retaining a decryptable-but-semantic mask or empty value, while
    /// still allowing an explicit replace or clear to repair that record.
    pub(crate) fn validate_active_values(
        &self,
        active_refs: &BTreeSet<CredentialRef>,
        validate: impl Fn(&CredentialRef, &str) -> bool,
    ) -> ConfigStoreResult<()> {
        let envelope: PreparedCredentialEnvelope = serde_json::from_slice(&self.bytes)?;
        invalid_if(
            envelope.schema_version != CREDENTIAL_SCHEMA_VERSION
                || envelope.revision != self.revision,
            "prepared credential envelope metadata is invalid",
        )?;
        let lkg = CredentialDocumentLkg {
            revision: envelope.revision,
            document: envelope.data,
        };
        let statuses = lkg.statuses_with_validation(active_refs, validate)?;
        ensure_active_credential_statuses(active_refs, &statuses)
    }
}

/// The snapshot projects its BTreeMap in reference order, with one status per entry.
pub(crate) fn credential_is_configured(
    statuses: &[CredentialStatus],
    reference: &CredentialRef,
) -> bool {
    statuses
        .binary_search_by(|status| status.credential_ref.cmp(reference))
        .is_ok_and(|i| statuses[i].configured)
}

pub(crate) fn ensure_active_credential_statuses(
    active_refs: &BTreeSet<CredentialRef>,
    statuses: &[CredentialStatus],
) -> ConfigStoreResult<()> {
    if let Some(reference) = active_refs
        .iter()
        .find(|reference| !credential_is_configured(statuses, reference))
    {
        return Err(invalid_config(format!(
            "active credential '{}' is invalid; explicitly replace or clear it",
            reference.as_str()
        )));
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct PreparedCredentialEnvelope {
    schema_version: u32,
    revision: u64,
    data: CredentialDocument,
}

#[derive(Debug, Clone)]
pub struct CredentialStore {
    store: AtomicJsonStore<CredentialDocument>,
}

/// Immutable encrypted document retained by the section facade as its
/// last-known-good mutation base. The document is deliberately opaque outside
/// this module so neither ciphertext nor plaintext can escape through section
/// APIs.
#[derive(Clone)]
pub(crate) struct CredentialDocumentLkg {
    revision: u64,
    document: CredentialDocument,
}

impl CredentialDocumentLkg {
    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn resolve(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<Option<SecretValue>> {
        self.document
            .entries
            .get(credential_ref)
            .map(CredentialEntry::resolve)
            .transpose()
    }

    /// Project secret-free status metadata while cryptographically validating
    /// only the references owned by the requested active section generation.
    ///
    /// Decrypted values are dropped inside this authority and never returned
    /// to GET/status callers. Invalid ciphertext projects as unavailable for
    /// the field. A failed key lookup returns its typed error and leaves the
    /// durable configured state intact.
    pub(crate) fn statuses_with_crypto_validation(
        &self,
        active_refs: &BTreeSet<CredentialRef>,
    ) -> ConfigStoreResult<Vec<CredentialStatus>> {
        self.statuses_with_validation(active_refs, |_, _| true)
    }

    /// Project statuses while decrypting and semantically validating only the
    /// references owned by one active section generation.
    pub(crate) fn statuses_with_validation(
        &self,
        active_refs: &BTreeSet<CredentialRef>,
        validate: impl Fn(&CredentialRef, &str) -> bool,
    ) -> ConfigStoreResult<Vec<CredentialStatus>> {
        self.document
            .entries
            .iter()
            // Recovery payloads are server-owned quarantine records, not
            // runtime credentials. Do not disclose their fixed slots through
            // status/list APIs; AccessControl exposes only repair_required.
            .filter(|(credential_ref, _)| !credential_ref.as_str().starts_with("access_repair."))
            .map(|(credential_ref, entry)| {
                let configured = if active_refs.contains(credential_ref) {
                    entry.validates(|value| validate(credential_ref, value))?
                } else {
                    true
                };
                Ok(CredentialStatus {
                    credential_ref: credential_ref.clone(),
                    configured,
                    source: entry.source,
                    updated_at: Some(entry.updated_at),
                })
            })
            .collect()
    }
}

pub(crate) struct CredentialMutation {
    pub revision: u64,
    pub status: CredentialStatus,
    pub statuses: Vec<CredentialStatus>,
    pub lkg: CredentialDocumentLkg,
}

/// Live callers have already compared both the published revision and the
/// retained document under the operation lock. Use that document's revision
/// throughout the CAS so it cannot diverge from the selected generation.
pub(crate) enum CredentialCommitAuthority<'a> {
    RevisionOnly(u64),
    LiveSnapshot(&'a CredentialDocumentLkg),
    RepairLkg(&'a CredentialDocumentLkg),
}

impl<'a> CredentialCommitAuthority<'a> {
    fn begin(
        self,
        store: &CredentialStore,
    ) -> ConfigStoreResult<(CredentialDocument, CommitAuthority<'a, CredentialDocument>)> {
        Ok(match self {
            Self::RevisionOnly(revision) => (
                store.load_document()?,
                CommitAuthority::RevisionOnly(revision),
            ),
            Self::LiveSnapshot(lkg) => (
                lkg.document.clone(),
                CommitAuthority::LiveSnapshot(lkg.revision, &lkg.document),
            ),
            Self::RepairLkg(lkg) => (lkg.document.clone(), CommitAuthority::LiveLkg(lkg.revision)),
        })
    }
}

struct CredentialEdit {
    document: CredentialDocument,
    expected_revision: u64,
    changed: bool,
}

impl CredentialEdit {
    fn contains(&self, reference: &CredentialRef) -> bool {
        self.document.entries.contains_key(reference)
    }

    fn remove(&mut self, reference: &CredentialRef) {
        self.changed |= self.document.entries.remove(reference).is_some();
    }

    fn replace(&mut self, reference: &CredentialRef, secret: &str) -> ConfigStoreResult<()> {
        let ciphertext = encrypt_credential(secret)?;
        self.document.entries.insert(
            reference.clone(),
            CredentialEntry {
                ciphertext,
                source: CredentialSource::User,
                updated_at: Utc::now(),
                key_version: ENCRYPTION_KEY_VERSION,
                key_id: None,
                migration_generation: None,
            },
        );
        self.changed = true;
        Ok(())
    }

    /// Access verifiers and cluster values preserve the original entry on
    /// exact matches. Explicit replacements elsewhere always write a new entry.
    fn replace_if_different(
        &mut self,
        reference: &CredentialRef,
        secret: &str,
    ) -> ConfigStoreResult<()> {
        if let Some(entry) = self.document.entries.get(reference) {
            if entry.validates(|current| current == secret)? {
                return Ok(());
            }
        }
        self.replace(reference, secret)
    }

    fn stage(
        self,
        touched_refs: Vec<CredentialRef>,
        required_refs: Vec<CredentialRef>,
    ) -> ConfigStoreResult<PreparedProviderCredentialUpdate> {
        validate_document(&self.document).map_err(ConfigStoreError::Validation)?;
        ensure_required_entries(&self.document, &required_refs)?;
        let revision = candidate_revision(self.expected_revision, self.changed)?;
        let bytes = self.document.envelope_bytes(revision)?;
        Ok(PreparedProviderCredentialUpdate {
            bytes,
            expected_revision: self.expected_revision,
            revision,
            touched_refs,
            required_refs,
        })
    }

    /// Validate *all* retained consumers first. The transaction only owns
    /// the intersection with this domain's sorted set of touched references.
    fn stage_touched(
        self,
        touched: BTreeSet<CredentialRef>,
        required: BTreeSet<CredentialRef>,
    ) -> ConfigStoreResult<PreparedProviderCredentialUpdate> {
        let mut update = self.stage(
            touched.into_iter().collect(),
            required.into_iter().collect(),
        )?;
        update
            .required_refs
            .retain(|reference| update.touched_refs.binary_search(reference).is_ok());
        Ok(update)
    }
}

impl PreparedCredentialEnvelope {
    /// Apply only edits whose expected entry still owns the reference.
    /// Rollback is the same operation with the before and after images reversed.
    fn reconcile(
        &mut self,
        before: &CredentialDocument,
        mut after: CredentialDocument,
        mut touched: Vec<CredentialRef>,
        required: &mut BTreeSet<CredentialRef>,
    ) -> ConfigStoreResult<bool> {
        // Compare each key once, against the unmodified entry. Replaying a
        // duplicate clear must not turn it into a concurrent clear.
        touched.sort_unstable();
        touched.dedup();
        let entries = &mut self.data.entries;
        let mut changed = false;
        for reference in touched {
            let current = entries.get(&reference);
            if current != before.entries.get(&reference) {
                // A later clear wins. Metadata may retain the stable reference
                // and degrade at runtime instead of blocking recovery forever.
                if current.is_none() {
                    required.remove(&reference);
                }
                continue;
            }
            match after.entries.remove(&reference) {
                Some(entry) if current != Some(&entry) => {
                    entries.insert(reference, entry);
                    changed = true;
                }
                None => changed |= entries.remove(&reference).is_some(),
                Some(_) => {}
            }
        }
        validate_document(&self.data).map_err(ConfigStoreError::Validation)?;
        Ok(changed)
    }

    fn transaction_bytes(&self, current: &[u8], changed: bool) -> ConfigStoreResult<Vec<u8>> {
        if changed {
            self.data.envelope_bytes(next_revision(self.revision)?)
        } else {
            Ok(current.to_vec())
        }
    }
}

impl CredentialDocument {
    fn envelope_bytes(&self, revision: u64) -> ConfigStoreResult<Vec<u8>> {
        Ok(serde_json::to_vec_pretty(&serde_json::json!({
            "schema_version": CREDENTIAL_SCHEMA_VERSION,
            "revision": revision,
            "data": self,
        }))?)
    }
}

fn candidate_revision(current: u64, changed: bool) -> ConfigStoreResult<u64> {
    if changed {
        next_revision(current)
    } else {
        Ok(current)
    }
}

impl CredentialStore {
    fn edit(&self, unavailable: &'static str) -> ConfigStoreResult<CredentialEdit> {
        let (document, health) = self.load_document_with_health()?;
        if health.status == SectionStatus::Degraded {
            return Err(ConfigStoreError::Validation(unavailable.to_string()));
        }
        Ok(CredentialEdit {
            document,
            expected_revision: health.revision,
            changed: false,
        })
    }

    /// Prepare an unchanged credential document so a provider-metadata-only
    /// exact transaction can still use the provider section revision as its
    /// CAS authority. The transaction layer advances this revision only when
    /// the provider domain itself changes.
    pub(crate) fn prepare_provider_metadata_update(
        &self,
    ) -> ConfigStoreResult<PreparedProviderCredentialUpdate> {
        let (document, health) = self.load_document_with_health()?;
        invalid_if(
            health.status == SectionStatus::Degraded,
            "credential document is unavailable for provider update",
        )?;
        let bytes = document.envelope_bytes(health.revision)?;
        Ok(PreparedProviderCredentialUpdate {
            bytes,
            expected_revision: health.revision,
            revision: health.revision,
            touched_refs: Vec::new(),
            required_refs: Vec::new(),
        })
    }

    pub fn open(data_dir: impl AsRef<Path>) -> Self {
        Self {
            store: AtomicJsonStore::new(
                data_dir.as_ref().join("credentials.json"),
                CREDENTIAL_SCHEMA_VERSION,
            )
            .sensitive(true),
        }
    }

    pub fn path(&self) -> &Path {
        self.store.path()
    }

    pub fn revision(&self) -> ConfigStoreResult<u64> {
        self.with_transaction_lock(|| self.revision_unchecked())
    }

    pub(crate) fn revision_unchecked(&self) -> ConfigStoreResult<u64> {
        Ok(self.store.load()?.map_or(0, |stored| stored.revision))
    }

    pub fn status(&self, credential_ref: &CredentialRef) -> ConfigStoreResult<CredentialStatus> {
        self.status_with_revision(credential_ref)
            .map(|(_, status)| status)
    }

    pub fn status_with_revision(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        let (status, health) = self.status_with_health(credential_ref)?;
        Ok((health.revision, status))
    }

    /// Return secret-free status while proving that an active credential can
    /// be decrypted with the current runtime key.
    ///
    /// Ordinary status/list APIs intentionally describe durable metadata and
    /// therefore report a present entry as configured without decrypting it.
    /// Runtime-facing provider projections need a stronger contract: a stale
    /// ciphertext left by a machine/key change must not be advertised as a
    /// usable credential. Decryption happens under the same document lock and
    /// the plaintext is dropped before this method returns.
    pub fn status_with_crypto_validation(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<CredentialStatus> {
        reject_internal_recovery_ref(credential_ref)?;
        self.with_transaction_lock(|| {
            let document = self.load_document()?;
            Ok(match document.entries.get(credential_ref) {
                Some(entry) => CredentialStatus {
                    credential_ref: credential_ref.clone(),
                    configured: entry.validates(|_| true)?,
                    source: entry.source,
                    updated_at: Some(entry.updated_at),
                },
                None => CredentialStatus {
                    credential_ref: credential_ref.clone(),
                    configured: false,
                    source: CredentialSource::User,
                    updated_at: None,
                },
            })
        })
    }

    pub fn status_with_health(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<(CredentialStatus, CredentialStoreHealth)> {
        reject_internal_recovery_ref(credential_ref)?;
        self.with_transaction_lock(|| self.status_with_health_unchecked(credential_ref))
    }

    pub(crate) fn status_unchecked(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<CredentialStatus> {
        self.status_with_health_unchecked(credential_ref)
            .map(|(status, _)| status)
    }

    fn status_with_health_unchecked(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<(CredentialStatus, CredentialStoreHealth)> {
        let (document, health) = self.load_document_with_health()?;
        let status = match document.entries.get(credential_ref) {
            Some(entry) => CredentialStatus {
                credential_ref: credential_ref.clone(),
                configured: true,
                source: entry.source,
                updated_at: Some(entry.updated_at),
            },
            None => CredentialStatus {
                credential_ref: credential_ref.clone(),
                configured: false,
                source: CredentialSource::User,
                updated_at: None,
            },
        };
        Ok((status, health))
    }

    pub fn statuses(&self) -> ConfigStoreResult<Vec<CredentialStatus>> {
        self.statuses_with_revision().map(|(_, statuses)| statuses)
    }

    pub fn statuses_with_revision(&self) -> ConfigStoreResult<(u64, Vec<CredentialStatus>)> {
        let (statuses, health) = self.statuses_with_health()?;
        Ok((health.revision, statuses))
    }

    pub fn statuses_with_health(
        &self,
    ) -> ConfigStoreResult<(Vec<CredentialStatus>, CredentialStoreHealth)> {
        self.with_transaction_lock(|| {
            let (document, health) = self.load_document_with_health()?;
            let statuses = credential_statuses(&document);
            Ok((statuses, health))
        })
    }

    pub(crate) fn snapshot_with_health(
        &self,
    ) -> ConfigStoreResult<(
        CredentialDocumentLkg,
        Vec<CredentialStatus>,
        CredentialStoreHealth,
    )> {
        self.with_transaction_lock(|| self.snapshot_with_health_unchecked())
    }

    /// Snapshot variant for callers that already hold the shared credential
    /// migration lock. Keeping this separate avoids recursively acquiring the
    /// process-wide transaction lock while a facade establishes its stable
    /// open barrier.
    pub(crate) fn snapshot_with_health_unchecked(
        &self,
    ) -> ConfigStoreResult<(
        CredentialDocumentLkg,
        Vec<CredentialStatus>,
        CredentialStoreHealth,
    )> {
        let (document, health) = self.load_document_with_health()?;
        let statuses = credential_statuses(&document);
        let lkg = CredentialDocumentLkg {
            revision: health.revision,
            document,
        };
        Ok((lkg, statuses, health))
    }

    pub fn replace(
        &self,
        credential_ref: CredentialRef,
        secret: &str,
        source: CredentialSource,
        expected_revision: u64,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.with_transaction_lock(|| {
            self.replace_unchecked(credential_ref, secret, source, expected_revision)
        })
    }

    /// Replace an orphan credential through the standalone credential API.
    ///
    /// The durable config ownership check and credential CAS execute under the
    /// same cross-process migration lock. A stale process-local config snapshot
    /// can therefore never mutate a reference that a newer owned section has
    /// already claimed.
    pub fn replace_unreferenced(
        &self,
        credential_ref: CredentialRef,
        secret: &str,
        source: CredentialSource,
        expected_revision: u64,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.with_transaction_lock(|| {
            self.ensure_unreferenced_under_lock(&credential_ref)?;
            self.replace_unchecked(credential_ref, secret, source, expected_revision)
        })
    }

    /// Replace an internally managed rotating credential at the latest durable
    /// revision. This is not an HTTP/client mutation primitive: external
    /// callers must continue to use [`Self::replace`] with explicit CAS. The
    /// migration lock makes the revision read and write one cross-process
    /// operation for caches such as Copilot OAuth.
    pub fn replace_system_managed(
        &self,
        credential_ref: CredentialRef,
        secret: &str,
        source: CredentialSource,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.with_transaction_lock(|| {
            let revision = self.revision_unchecked()?;
            self.replace_unchecked(credential_ref, secret, source, revision)
        })
    }

    pub(crate) fn replace_unchecked(
        &self,
        credential_ref: CredentialRef,
        secret: &str,
        source: CredentialSource,
        expected_revision: u64,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.replace_with_commit(
            credential_ref,
            secret,
            source,
            CredentialCommitAuthority::RevisionOnly(expected_revision),
        )
        .map(|mutation| (mutation.revision, mutation.status))
    }

    fn commit_change(
        &self,
        authority: CommitAuthority<'_, CredentialDocument>,
        document: CredentialDocument,
        status: CredentialStatus,
    ) -> ConfigStoreResult<CredentialMutation> {
        let revision = self
            .store
            .commit_validated(authority, &document, validate_document)?;
        Ok(CredentialMutation {
            revision,
            status,
            statuses: credential_statuses(&document),
            lkg: CredentialDocumentLkg { revision, document },
        })
    }

    pub(crate) fn replace_with_commit(
        &self,
        credential_ref: CredentialRef,
        secret: &str,
        source: CredentialSource,
        authority: CredentialCommitAuthority<'_>,
    ) -> ConfigStoreResult<CredentialMutation> {
        reject_internal_recovery_ref(&credential_ref)?;
        invalid_if(
            secret.trim().is_empty() || crate::patch::is_masked_api_key(secret),
            "credential value must not be empty or a mask; use clear instead",
        )?;
        let (mut document, authority) = authority.begin(self)?;
        let updated_at = Utc::now();
        let ciphertext = encrypt_credential(secret)?;
        document.entries.insert(
            credential_ref.clone(),
            CredentialEntry {
                ciphertext,
                source,
                updated_at,
                key_version: ENCRYPTION_KEY_VERSION,
                key_id: None,
                migration_generation: None,
            },
        );
        self.commit_change(
            authority,
            document,
            CredentialStatus {
                credential_ref,
                configured: true,
                source,
                updated_at: Some(updated_at),
            },
        )
    }

    pub fn clear(
        &self,
        credential_ref: &CredentialRef,
        expected_revision: u64,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.with_transaction_lock(|| self.clear_unchecked(credential_ref, expected_revision))
    }

    /// Clear an orphan credential through the standalone credential API.
    ///
    /// See [`Self::replace_unreferenced`]: durable ownership and the credential
    /// CAS share one cross-process critical section.
    pub fn clear_unreferenced(
        &self,
        credential_ref: &CredentialRef,
        expected_revision: u64,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.with_transaction_lock(|| {
            self.ensure_unreferenced_under_lock(credential_ref)?;
            self.clear_unchecked(credential_ref, expected_revision)
        })
    }

    fn ensure_unreferenced_under_lock(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<()> {
        let durable = crate::section_facade::load_durable_effective_config_under_migration_lock(
            self.data_dir(),
        )?;
        invalid_if(
            config_credential_ref_counts(&durable)?.contains_key(credential_ref),
            "credential reference is managed by configuration and must be changed through its \
                 owning section",
        )
    }

    /// Clear the standalone credential document in one CAS commit, but only
    /// after every config-owned reference has been removed through its owning
    /// domain transaction. This is the final step of a section-by-section
    /// reset; it must never detach a live config reference from its secret.
    ///
    /// `config` is retained for API compatibility only. It is deliberately not
    /// an ownership authority: another process may have committed a newer
    /// section generation than this process-local runtime has observed.
    pub fn clear_all_unreferenced(
        &self,
        _config: &crate::Config,
        expected_revision: u64,
    ) -> ConfigStoreResult<(u64, Vec<CredentialStatus>)> {
        self.with_transaction_lock(|| {
            let durable =
                crate::section_facade::load_durable_effective_config_under_migration_lock(
                    self.data_dir(),
                )?;
            let referenced = config_credential_ref_counts(&durable)?;
            invalid_if(!referenced.is_empty(), "credentials still referenced by configuration must be reset through their owning sections")?;
            let (mut document, _) = self.load_document_with_health()?;
            document
                .entries
                .retain(|reference, _| is_internal_recovery_ref(reference));
            let revision = self.store.commit(
                expected_revision,
                document,
                validate_document,
            )?;
            Ok((revision, Vec::new()))
        })
    }

    pub(crate) fn prepare_clear_owned_references(
        &self,
        config: &crate::Config,
        references: &BTreeSet<CredentialRef>,
    ) -> ConfigStoreResult<PreparedProviderCredentialUpdate> {
        let candidate_counts = config_credential_ref_counts(config)?;
        let mut edit = self.edit("credential document is unavailable for section reset")?;
        let mut required_refs = Vec::new();
        for reference in references {
            if candidate_counts.get(reference).copied().unwrap_or(0) == 0 {
                edit.remove(reference);
            } else {
                required_refs.push(reference.clone());
            }
        }
        edit.stage(references.iter().cloned().collect(), required_refs)
    }

    /// Clear an internally managed rotating credential at the latest durable
    /// revision. Client-facing clears remain explicit-CAS via [`Self::clear`].
    pub fn clear_system_managed(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.with_transaction_lock(|| {
            let revision = self.revision_unchecked()?;
            self.clear_unchecked(credential_ref, revision)
        })
    }

    pub(crate) fn clear_unchecked(
        &self,
        credential_ref: &CredentialRef,
        expected_revision: u64,
    ) -> ConfigStoreResult<(u64, CredentialStatus)> {
        self.clear_with_commit(
            credential_ref,
            CredentialCommitAuthority::RevisionOnly(expected_revision),
        )
        .map(|mutation| (mutation.revision, mutation.status))
    }

    pub(crate) fn clear_with_commit(
        &self,
        credential_ref: &CredentialRef,
        authority: CredentialCommitAuthority<'_>,
    ) -> ConfigStoreResult<CredentialMutation> {
        reject_internal_recovery_ref(credential_ref)?;
        let (mut document, authority) = authority.begin(self)?;
        document.entries.remove(credential_ref);
        self.commit_change(
            authority,
            document,
            CredentialStatus {
                credential_ref: credential_ref.clone(),
                configured: false,
                source: CredentialSource::User,
                updated_at: None,
            },
        )
    }

    /// Atomically route explicitly updated built-in provider API keys into the
    /// credential document and replace their legacy ciphertext with stable
    /// references in the runtime config.
    ///
    /// Providers absent from `intents` are never inspected or rewritten. This
    /// is important for compatibility PATCH endpoints: an ordinary metadata
    /// update must preserve the existing credential reference exactly.
    pub(crate) fn prepare_provider_api_key_intents(
        &self,
        config: &mut crate::Config,
        provider_intents: &BTreeSet<String>,
        persisted_provider_refs: &BTreeMap<String, CredentialRef>,
        provider_instance_intents: &BTreeSet<String>,
        persisted_instance_refs: &BTreeMap<String, CredentialRef>,
    ) -> ConfigStoreResult<Option<PreparedProviderCredentialUpdate>> {
        if provider_intents.contains("__proxy_auth") {
            invalid_if(
                provider_intents.len() != 1 || !provider_instance_intents.is_empty(),
                "proxy auth must be updated in its own credential transaction",
            )?;
            return self.prepare_proxy_auth_intent(config).map(Some);
        }
        struct PlannedUpdate {
            target: PlannedProviderTarget,
            reference: CredentialRef,
            secret: Option<String>,
            removes_candidate_consumer: bool,
        }

        enum PlannedProviderTarget {
            BuiltIn(&'static str),
            Instance(String),
        }

        let mut updates = Vec::new();
        for (name, key) in config.providers.builtin_key_slots() {
            if !provider_intents.contains(name) {
                continue;
            }
            let current = key.as_ref().and_then(|key| key.reference.as_ref());
            let reference = current
                .cloned()
                .or_else(|| persisted_provider_refs.get(name).cloned())
                .unwrap_or(credential_ref("provider", name, "api_key")?);
            let secret = key
                .as_ref()
                .filter(|key| !key.from_env)
                .and_then(|key| bamboo_domain::trim_nonempty_owned(key.plaintext));
            updates.push(PlannedUpdate {
                target: PlannedProviderTarget::BuiltIn(name),
                removes_candidate_consumer: current == Some(&reference),
                reference,
                secret,
            });
        }
        for instance_id in provider_instance_intents {
            let instance = config.provider_instances.get(instance_id);
            let reference = instance
                .and_then(|instance| instance.credential_ref.clone())
                .or_else(|| persisted_instance_refs.get(instance_id).cloned())
                .unwrap_or(credential_ref("provider_instance", instance_id, "api_key")?);
            let secret = instance
                .filter(|instance| !instance.api_key.trim().is_empty())
                .map(|instance| instance.api_key.trim().to_string());
            updates.push(PlannedUpdate {
                target: PlannedProviderTarget::Instance(instance_id.clone()),
                removes_candidate_consumer: instance
                    .and_then(|instance| instance.credential_ref.as_ref())
                    == Some(&reference),
                reference,
                secret,
            });
        }

        if updates.is_empty() {
            return Ok(None);
        }

        let candidate_ref_counts = config_credential_ref_counts(config)?;
        let mut removed_consumer_counts = BTreeMap::<CredentialRef, usize>::new();
        let mut secrets_by_ref = BTreeMap::<CredentialRef, String>::new();
        for update in &updates {
            if let Some(secret) = update.secret.as_ref() {
                match secrets_by_ref.get(&update.reference) {
                    Some(existing) if existing != secret => {
                        return Err(invalid_config("provider updates assign conflicting values to one credential reference"));
                    }
                    Some(_) => {}
                    None => {
                        secrets_by_ref.insert(update.reference.clone(), secret.clone());
                    }
                }
            } else if update.removes_candidate_consumer {
                *removed_consumer_counts
                    .entry(update.reference.clone())
                    .or_default() += 1;
            }
        }
        let touched_refs = updates
            .iter()
            .map(|update| update.reference.clone())
            .collect::<BTreeSet<_>>();
        let retained_after_update = |reference: &CredentialRef| {
            candidate_ref_counts.get(reference).copied().unwrap_or(0)
                > removed_consumer_counts.get(reference).copied().unwrap_or(0)
        };
        let required_refs = touched_refs
            .iter()
            .filter(|reference| {
                secrets_by_ref.contains_key(*reference) || retained_after_update(reference)
            })
            .cloned()
            .collect::<Vec<_>>();

        let mut edit = self.edit("credential document is unavailable for provider update")?;
        for reference in &touched_refs {
            match secrets_by_ref.get(reference).map(String::as_str) {
                Some(secret) => {
                    edit.replace(reference, secret)?;
                }
                None if !retained_after_update(reference) => {
                    edit.remove(reference);
                }
                None => {}
            }
        }
        for (name, key) in config.providers.builtin_key_slots() {
            let Some(key) = key else { continue };
            if let Some(update) = updates.iter().find(|update| {
                matches!(&update.target, PlannedProviderTarget::BuiltIn(target) if *target == name)
            }) {
                *key.reference = update.secret.as_ref().map(|_| update.reference.clone());
                *key.ciphertext = None;
            }
        }
        for update in &updates {
            let PlannedProviderTarget::Instance(instance_id) = &update.target else {
                continue;
            };
            if let Some(instance) = config.provider_instances.get_mut(instance_id) {
                instance.credential_ref = update.secret.as_ref().map(|_| update.reference.clone());
                instance.api_key_encrypted = None;
            }
        }
        edit.stage(touched_refs.into_iter().collect(), required_refs)
            .map(Some)
    }

    /// Prepare explicitly touched MCP environment/header secrets without
    /// publishing either the credential document or MCP metadata. The exact
    /// transaction owner stages both documents together after this returns.
    pub(crate) fn prepare_mcp_intents(
        &self,
        config: &mut crate::Config,
        intents: &BTreeSet<CredentialRef>,
        persisted_refs: &BTreeSet<CredentialRef>,
    ) -> ConfigStoreResult<Option<PreparedProviderCredentialUpdate>> {
        if intents.is_empty() {
            return Ok(None);
        }

        let candidate_ref_counts = config_credential_ref_counts(config)?;
        let secrets_by_ref = mcp_replacements(&config.mcp, intents).map_err(invalid_config)?;

        for reference in intents {
            invalid_if(
                !persisted_refs.contains(reference)
                    && !candidate_ref_counts.contains_key(reference)
                    && !secrets_by_ref.contains_key(reference.as_str()),
                "MCP credential intent does not belong to the MCP section",
            )?;
        }

        let required_refs = intents
            .iter()
            .filter(|reference| {
                secrets_by_ref.contains_key(reference.as_str())
                    || candidate_ref_counts.get(*reference).copied().unwrap_or(0) > 0
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut edit = self.edit("credential document is unavailable for MCP update")?;

        for reference in intents {
            if let Some(secret) = secrets_by_ref.get(reference.as_str()) {
                edit.replace(reference, secret)?;
            } else if candidate_ref_counts.get(reference).copied().unwrap_or(0) == 0 {
                edit.remove(reference);
            }
        }

        // Runtime candidates carry plaintext just long enough to stage the
        // replacement runtime. The durable MCP document contains references
        // only, including for untouched credentials copied from live state.
        for server in &mut config.mcp.servers {
            match &mut server.transport {
                TransportConfig::Stdio(stdio) => {
                    stdio.env_encrypted.clear();
                    for name in stdio.env_credential_refs.keys() {
                        stdio.env.remove(name);
                    }
                }
                TransportConfig::StreamableHttp(http) => {
                    clear_mcp_header_plaintext(&mut http.headers)
                }
            }
        }

        edit.stage(intents.iter().cloned().collect(), required_refs)
            .map(Some)
    }

    /// Prepare the fixed proxy-auth credential update without publishing it.
    /// The caller commits these bytes together with root metadata through the
    /// recoverable exact transaction manifest.
    pub(crate) fn prepare_proxy_auth_intent(
        &self,
        config: &mut crate::Config,
    ) -> ConfigStoreResult<PreparedProviderCredentialUpdate> {
        let canonical = credential_ref("proxy", "default", "auth")?;
        let current_reference = config
            .proxy_auth_credential_ref
            .clone()
            .unwrap_or_else(|| canonical.clone());
        let secret = config
            .proxy_auth
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let counts = config_credential_ref_counts(config)?;
        let non_proxy_consumers = |reference: &CredentialRef| {
            counts.get(reference).copied().unwrap_or(0)
                - usize::from(config.proxy_auth_credential_ref.as_ref() == Some(reference))
        };
        let reference = if non_proxy_consumers(&current_reference) > 0 {
            invalid_if(
                non_proxy_consumers(&canonical) > 0,
                "proxy auth credential reference is shared and the canonical reference is occupied",
            )?;
            canonical
        } else {
            current_reference
        };
        let mut edit = self.edit("credential document is unavailable for proxy auth update")?;
        if let Some(secret) = secret.as_deref() {
            edit.replace(&reference, secret)?;
        } else {
            edit.remove(&reference);
        }
        config.proxy_auth_credential_ref = Some(reference.clone());
        config.proxy_auth_encrypted = None;
        let required_refs = if secret.is_some() {
            vec![reference.clone()]
        } else {
            Vec::new()
        };
        edit.stage(vec![reference], required_refs)
    }

    /// Prepare an exact env credential update. `env_intents` is the complete
    /// set of names explicitly upserted, replaced, converted, or deleted by
    /// the caller; untouched entries and their custom legacy references are
    /// never rewritten.
    pub(crate) fn prepare_env_var_intents(
        &self,
        config: &mut crate::Config,
        env_intents: &BTreeSet<String>,
        persisted_refs: &BTreeMap<String, CredentialRef>,
    ) -> ConfigStoreResult<Option<PreparedProviderCredentialUpdate>> {
        if env_intents.is_empty() {
            return Ok(None);
        }
        let mut seen = BTreeSet::new();
        invalid_if(
            config
                .env_vars
                .iter()
                .any(|entry| !seen.insert(entry.name.clone())),
            "environment variable names must be unique",
        )?;
        let candidate_counts = config_credential_ref_counts(config)?;
        let mut edit = self.edit("credential document is unavailable for env update")?;
        let mut touched_refs = BTreeSet::new();
        let mut required_refs = BTreeSet::new();
        for name in env_intents {
            let existing_ref = persisted_refs.get(name).cloned();
            let canonical = crate::credential_ref("env", name, "value")?;
            let entry_index = config.env_vars.iter().position(|entry| &entry.name == name);
            let candidate_ref =
                entry_index.and_then(|index| config.env_vars[index].credential_ref.clone());
            if let Some(candidate_ref) = candidate_ref.as_ref() {
                invalid_if(
                    Some(candidate_ref) != existing_ref.as_ref(),
                    "env credential reference is server-managed",
                )?;
            }
            let reference = existing_ref.clone().unwrap_or(canonical);
            touched_refs.insert(reference.clone());

            let self_consumer = usize::from(candidate_ref.as_ref() == Some(&reference));
            let retained_consumers = candidate_counts
                .get(&reference)
                .copied()
                .unwrap_or(0)
                .saturating_sub(self_consumer);
            let secret = entry_index
                .filter(|index| config.env_vars[*index].secret)
                .map(|index| config.env_vars[index].value.clone())
                .filter(|value| !value.is_empty());
            let keep_existing = entry_index.is_some_and(|index| {
                let entry = &config.env_vars[index];
                entry.secret && entry.configured && entry.value.is_empty()
            });
            invalid_if(
                existing_ref.is_none() && (edit.contains(&reference) || retained_consumers > 0),
                "canonical env credential reference is already in use",
            )?;
            if keep_existing {
                invalid_if(
                    !edit.contains(&reference),
                    "configured env credential is unavailable",
                )?;
                required_refs.insert(reference.clone());
            } else if let Some(secret) = secret.as_deref() {
                invalid_if(
                    crate::patch::is_masked_api_key(secret),
                    "env credential value must not be a mask",
                )?;
                edit.replace(&reference, secret)?;
                required_refs.insert(reference.clone());
            } else if retained_consumers == 0 {
                edit.remove(&reference);
            }

            if let Some(index) = entry_index {
                let entry = &mut config.env_vars[index];
                entry.value_encrypted = None;
                if entry.secret {
                    entry.credential_ref = Some(reference.clone());
                    entry.configured = keep_existing || secret.is_some();
                } else {
                    entry.credential_ref = None;
                    entry.configured = !entry.value.is_empty();
                }
            }
        }
        edit.stage(
            touched_refs.into_iter().collect(),
            required_refs.into_iter().collect(),
        )
        .map(Some)
    }

    /// Prepare an exact notification update. Metadata for both channels is
    /// committed with the credential document; only channels named in
    /// `secret_intents` may replace or clear credential material.
    pub(crate) fn prepare_notification_intents(
        &self,
        config: &mut crate::Config,
        secret_intents: &BTreeSet<String>,
        persisted_refs: &BTreeMap<String, CredentialRef>,
        reset_domain: bool,
    ) -> ConfigStoreResult<Option<PreparedProviderCredentialUpdate>> {
        invalid_if(
            !secret_intents
                .iter()
                .all(|channel| matches!(channel.as_str(), "ntfy" | "bark")),
            "notification credential intent is invalid",
        )?;
        let candidate_counts = config_credential_ref_counts(config)?;
        let mut edit = self.edit("credential document is unavailable for notification update")?;
        let mut touched_refs = BTreeSet::new();
        let mut required_refs = BTreeSet::new();
        for (channel, field) in config.notifications.credentials_mut() {
            let existing = persisted_refs.get(channel);
            let canonical = credential_ref("notification", channel, field.key)?;
            invalid_if(
                field.reference.is_some() && field.reference.as_ref() != existing,
                "notification credential reference is server-managed",
            )?;
            let intent = secret_intents.contains(channel);
            if existing.is_none() && !intent && !*field.configured {
                *field.ciphertext = None;
                continue;
            }
            let reference = existing.unwrap_or(&canonical);
            let consumers = candidate_counts.get(reference).copied().unwrap_or(0);
            invalid_if(
                existing.is_none() && (edit.contains(reference) || consumers > 0),
                "canonical notification credential reference is already in use",
            )?;
            if intent {
                touched_refs.insert(reference.clone());
                if let Some(value) = field.value() {
                    invalid_if(
                        crate::patch::is_masked_api_key(value),
                        "notification credential value must not be a mask",
                    )?;
                    edit.replace(reference, value)?;
                    *field.configured = true;
                } else if !*field.configured
                    && consumers <= usize::from(field.reference.as_ref() == Some(reference))
                {
                    edit.remove(reference);
                }
            }
            if *field.configured {
                required_refs.insert(reference.clone());
            }
            *field.reference = (!reset_domain).then(|| reference.clone());
            *field.ciphertext = None;
        }
        edit.stage_touched(touched_refs, required_refs).map(Some)
    }

    /// Prepare a complete connect metadata replacement plus the explicitly
    /// touched token/app-secret values. Platform ids are the durable identity;
    /// storage refs/configured flags are server-owned and are reconstructed
    /// from the committed connect section rather than trusted from a client.
    pub(crate) fn prepare_connect_intents(
        &self,
        config: &mut crate::Config,
        secret_intents: &crate::patch::ConnectSecretIntents,
        persisted_refs: &PersistedConnectCredentialRefs,
    ) -> ConfigStoreResult<Option<PreparedProviderCredentialUpdate>> {
        let mut ids = BTreeSet::new();
        invalid_if(
            config.connect.platforms.iter().any(|platform| {
                platform
                    .id
                    .as_deref()
                    .is_none_or(|id| id.trim().is_empty() || !ids.insert(id.to_string()))
            }),
            "connect platform ids must be nonempty and unique",
        )?;
        invalid_if(
            secret_intents
                .token
                .iter()
                .chain(secret_intents.app_secret.iter())
                .any(|index| *index >= config.connect.platforms.len()),
            "connect credential intent is invalid",
        )?;

        let candidate_counts = config_credential_ref_counts(config)?;
        let mut edit = self.edit("credential document is unavailable for connect update")?;
        let mut touched_refs = BTreeSet::new();
        let mut required_refs = BTreeSet::new();

        // A full-array connect replacement deletes any platform id absent from
        // the candidate. Clear its credentials unless another durable consumer
        // still references the same (legacy/shared) ref.
        for (id, (token_ref, app_secret_ref)) in persisted_refs {
            if ids.contains(id) {
                continue;
            }
            for reference in token_ref.iter().chain(app_secret_ref.iter()) {
                touched_refs.insert(reference.clone());
                if candidate_counts.get(reference).copied().unwrap_or(0) == 0 {
                    edit.remove(reference);
                }
            }
        }

        for (index, platform) in config.connect.platforms.iter_mut().enumerate() {
            let id = platform
                .id
                .as_deref()
                .expect("validated connect platform id")
                .to_string();
            let persisted = persisted_refs.get(&id);
            let (_, [token, app_secret]) = platform.credentials_mut();
            let canonical_token = credential_ref("connect", &id, token.key)?;
            let canonical_app_secret = credential_ref("connect", &id, app_secret.key)?;
            let fields = [
                (
                    secret_intents.token.contains(&index),
                    token,
                    persisted.and_then(|pair| pair.0.as_ref()),
                    canonical_token,
                ),
                (
                    secret_intents.app_secret.contains(&index),
                    app_secret,
                    persisted.and_then(|pair| pair.1.as_ref()),
                    canonical_app_secret,
                ),
            ];
            invalid_if(
                fields.iter().any(|(_, field, existing, _)| {
                    field.reference.is_some() && field.reference.as_ref() != *existing
                }),
                "connect credential references are server-managed",
            )?;
            for (intent, field, existing_ref, canonical) in fields {
                let reference = existing_ref.unwrap_or(&canonical);
                let other_consumers = candidate_counts.get(reference).copied().unwrap_or(0)
                    > usize::from(field.reference.as_ref() == Some(reference));
                invalid_if(
                    existing_ref.is_none()
                        && intent
                        && (edit.contains(reference) || other_consumers),
                    "canonical connect credential reference is already in use",
                )?;

                let keep = if intent {
                    touched_refs.insert(reference.clone());
                    if let Some(secret) = field.value() {
                        invalid_if(
                            crate::patch::is_masked_api_key(secret),
                            "connect credential value must not be a mask",
                        )?;
                        edit.replace(reference, secret)?;
                        true
                    } else {
                        if !other_consumers {
                            edit.remove(reference);
                        }
                        false
                    }
                } else {
                    invalid_if(
                        existing_ref.is_some() && !edit.contains(reference),
                        "configured connect credential is unavailable",
                    )?;
                    existing_ref.is_some()
                };
                if keep {
                    required_refs.insert(reference.clone());
                }
                *field.reference = keep.then(|| reference.clone());
                *field.configured = keep;
                field.clear_values();
            }
        }

        edit.stage_touched(touched_refs, required_refs).map(Some)
    }

    /// Prepare access-control password/device verifier mutations. Verifiers are
    /// encoded records in the encrypted store; ordinary access-control config
    /// retains only canonical references and configured metadata.
    pub(crate) fn prepare_access_control_intents(
        &self,
        config: &mut crate::Config,
        password_intent: bool,
        device_intents: &BTreeSet<String>,
        persisted: &PersistedAccessCredentialRefs,
    ) -> ConfigStoreResult<Option<PreparedProviderCredentialUpdate>> {
        let candidate_counts = config_credential_ref_counts(config)?;
        let reset_domain = config.access_control.is_none();
        let access = config.access_control.get_or_insert_with(Default::default);
        let mut device_ids = BTreeSet::new();
        invalid_if(
            access.devices.iter().any(|device| {
                device.device_id.trim().is_empty() || !device_ids.insert(device.device_id.clone())
            }),
            "access-control device ids must be nonempty and unique",
        )?;
        invalid_if(
            device_intents
                .iter()
                .any(|id| !device_ids.contains(id) && !persisted.devices.contains_key(id)),
            "access-control credential intent is invalid",
        )?;
        let mut edit = self.edit("credential document is unavailable for access-control update")?;
        let mut touched_refs = BTreeSet::new();
        let mut required_refs = BTreeSet::new();

        let password_ref = persisted
            .password
            .clone()
            .unwrap_or(crate::config_crypto::access_password_credential_ref()?);
        invalid_if(
            access.password_credential_ref.is_some()
                && access.password_credential_ref.as_ref() != persisted.password.as_ref(),
            "access-control password credential reference is server-managed",
        )?;
        let password_intent = password_intent
            || (persisted.password.is_none()
                && access.password_hash.is_some()
                && access.password_salt.is_some());
        if password_intent {
            touched_refs.insert(password_ref.clone());
            match (&access.password_hash, &access.password_salt) {
                (Some(hash), Some(salt)) => {
                    let encoded = crate::config_crypto::encode_access_verifier(hash, salt)?;
                    edit.replace_if_different(&password_ref, &encoded)?;
                    access.password_credential_ref = Some(password_ref.clone());
                    access.password_configured = true;
                    required_refs.insert(password_ref.clone());
                }
                (None, None) if !access.password_enabled => {
                    let self_consumers =
                        usize::from(access.password_credential_ref.as_ref() == Some(&password_ref));
                    if candidate_counts
                        .get(&password_ref)
                        .copied()
                        .unwrap_or(0)
                        .saturating_sub(self_consumers)
                        == 0
                    {
                        edit.remove(&password_ref);
                    }
                    access.password_credential_ref = None;
                    access.password_configured = false;
                }
                _ => {
                    return Err(invalid_config(
                        "access-control password verifier is incomplete",
                    ));
                }
            }
        } else if let Some(reference) = persisted.password.as_ref() {
            invalid_if(
                !edit.contains(reference),
                "configured access-control password verifier is unavailable",
            )?;
            access.password_credential_ref = Some(reference.clone());
            access.password_configured = true;
            required_refs.insert(reference.clone());
        } else {
            access.password_credential_ref = None;
            access.password_configured = false;
        }
        access.password_hash = None;
        access.password_salt = None;

        for removed_id in persisted
            .devices
            .keys()
            .filter(|id| !device_ids.contains(*id))
        {
            let reference = persisted.devices.get(removed_id).expect("known access ref");
            touched_refs.insert(reference.clone());
            if candidate_counts.get(reference).copied().unwrap_or(0) == 0 {
                edit.remove(reference);
            }
        }
        for device in &mut access.devices {
            let existing = persisted.devices.get(&device.device_id).cloned();
            invalid_if(
                device.token_credential_ref.is_some()
                    && device.token_credential_ref.as_ref() != existing.as_ref(),
                "access-control device credential reference is server-managed",
            )?;
            let reference =
                existing
                    .clone()
                    .unwrap_or(crate::config_crypto::access_device_credential_ref(
                        &device.device_id,
                    )?);
            let verifier_intent = device_intents.contains(&device.device_id)
                || (existing.is_none()
                    && !device.token_hash.is_empty()
                    && !device.token_salt.is_empty());
            if verifier_intent {
                touched_refs.insert(reference.clone());
                invalid_if(
                    device.token_hash.is_empty() || device.token_salt.is_empty(),
                    "access-control device verifier is incomplete",
                )?;
                invalid_if(
                    existing.is_none()
                        && (edit.contains(&reference)
                            || candidate_counts.get(&reference).copied().unwrap_or(0) > 0),
                    "canonical access-control credential reference is already in use",
                )?;
                let encoded = crate::config_crypto::encode_access_verifier(
                    &device.token_hash,
                    &device.token_salt,
                )?;
                edit.replace_if_different(&reference, &encoded)?;
            } else if !edit.contains(&reference) {
                return Err(invalid_config(
                    "configured access-control device verifier is unavailable",
                ));
            }
            device.token_credential_ref = Some(reference.clone());
            device.token_configured = true;
            device.token_hash.clear();
            device.token_salt.clear();
            required_refs.insert(reference);
        }

        let prepared = edit.stage_touched(touched_refs, required_refs)?;
        if reset_domain {
            config.access_control = None;
        }
        Ok(Some(prepared))
    }

    /// Prepare one or more node credential mutations without publishing them.
    /// The caller commits the returned credential envelope together with the
    /// narrowed `cluster_fabric` section through the exact transaction
    /// manifest. Secret values arrive only through explicit request-only
    /// actions; ordinary node placement metadata must remain secret-free.
    pub(crate) fn prepare_cluster_node_intents(
        &self,
        config: &mut crate::Config,
        node_intents: &BTreeMap<String, crate::ClusterNodeCredentialIntents>,
        persisted_refs: &BTreeMap<String, crate::ClusterNodeCredentialRefs>,
    ) -> ConfigStoreResult<Option<PreparedProviderCredentialUpdate>> {
        use crate::{
            ClusterCredentialAction::{Clear, Keep, Replace},
            NodePlacement, SshAuth,
        };

        if node_intents.is_empty() {
            return Ok(None);
        }
        let mut node_ids = BTreeSet::new();
        invalid_if(
            config
                .cluster_fabric
                .nodes
                .iter()
                .any(|node| node.id.trim().is_empty() || !node_ids.insert(node.id.clone())),
            "cluster node ids must be nonempty and unique",
        )?;
        let mut edit = self.edit("credential document is unavailable for cluster update")?;
        let mut touched_refs = BTreeSet::new();
        let mut required_refs = BTreeSet::new();

        for (node_id, intents) in node_intents {
            let password_ref = crate::cluster_password_credential_ref(node_id)?;
            let private_key_ref = crate::cluster_private_key_credential_ref(node_id)?;
            let passphrase_ref = crate::cluster_passphrase_credential_ref(node_id)?;
            let persisted = persisted_refs.get(node_id).cloned().unwrap_or_default();
            for (actual, canonical) in [
                (persisted.password_credential_ref.as_ref(), &password_ref),
                (
                    persisted.private_key_credential_ref.as_ref(),
                    &private_key_ref,
                ),
                (
                    persisted.passphrase_credential_ref.as_ref(),
                    &passphrase_ref,
                ),
            ] {
                invalid_if(
                    actual.is_some_and(|actual| actual != canonical),
                    "cluster credential reference is not canonical",
                )?;
            }
            if let Some(candidate) = config.cluster_fabric.credential_refs.get(node_id) {
                invalid_if(
                    candidate != &persisted,
                    "cluster credential references are server-managed",
                )?;
            }

            let crate::ClusterNodeCredentialIntents {
                password,
                private_key,
                passphrase,
            } = intents;
            let auth = config
                .cluster_fabric
                .node(node_id)
                .and_then(|node| match &node.placement {
                    NodePlacement::Ssh(target) => Some(&target.auth),
                    NodePlacement::Local => None,
                });
            invalid_if(
                auth.is_some_and(|auth| auth.contains_credentials(|v| !v.is_empty())),
                "SSH placement metadata must not contain credentials",
            )?;
            match auth {
                Some(SshAuth::Password { .. }) => invalid_if(
                    matches!(password, Clear),
                    "password authentication requires keep or replace",
                )?,
                Some(SshAuth::PrivateKey {
                    private_key_path, ..
                }) => {
                    if private_key_path
                        .as_deref()
                        .is_some_and(|path| !path.trim().is_empty())
                    {
                        invalid_if(
                            !matches!(private_key, Clear),
                            "private-key-path authentication requires clearing the inline private key",
                        )?;
                    } else {
                        invalid_if(
                            matches!(private_key, Clear),
                            "private-key authentication requires an inline key or key path",
                        )?;
                    }
                }
                Some(SshAuth::SystemSshConfig) | None => {}
            }
            invalid_if(
                !matches!(auth, Some(SshAuth::Password { .. })) && !matches!(password, Clear),
                "password credential must be cleared for this authentication method",
            )?;
            invalid_if(
                !matches!(auth, Some(SshAuth::PrivateKey { .. }))
                    && (!matches!(private_key, Clear) || !matches!(passphrase, Clear)),
                "private-key credentials must be cleared for this authentication method",
            )?;

            for action in [password, private_key, passphrase] {
                if let Replace(value) = action {
                    invalid_if(
                        value.is_empty() || crate::patch::is_masked_api_key(value),
                        "credential replacement must be nonempty and must not use a mask sentinel",
                    )?;
                }
            }

            let mut metadata = crate::ClusterNodeCredentialRefs::default();
            for (action, canonical, existing, was_configured, reference_slot, configured_slot) in [
                (
                    password,
                    password_ref,
                    persisted.password_credential_ref,
                    persisted.password_configured,
                    &mut metadata.password_credential_ref,
                    &mut metadata.password_configured,
                ),
                (
                    private_key,
                    private_key_ref,
                    persisted.private_key_credential_ref,
                    persisted.private_key_configured,
                    &mut metadata.private_key_credential_ref,
                    &mut metadata.private_key_configured,
                ),
                (
                    passphrase,
                    passphrase_ref,
                    persisted.passphrase_credential_ref,
                    persisted.passphrase_configured,
                    &mut metadata.passphrase_credential_ref,
                    &mut metadata.passphrase_configured,
                ),
            ] {
                // Existing references were checked against the canonical address
                // above. Keep and replace publish the same server-owned metadata.
                match action {
                    Keep => invalid_if(
                        !was_configured || !edit.contains(&canonical),
                        "configured cluster credential is unavailable",
                    )?,
                    Replace(value) => {
                        invalid_if(
                            existing.is_none() && edit.contains(&canonical),
                            "canonical cluster credential reference is already in use",
                        )?;
                        edit.replace_if_different(&canonical, value)?;
                    }
                    Clear => {
                        if let Some(reference) = existing {
                            edit.remove(&reference);
                            touched_refs.insert(reference);
                        }
                        continue;
                    }
                }
                touched_refs.insert(canonical.clone());
                required_refs.insert(canonical.clone());
                *reference_slot = Some(canonical);
                *configured_slot = true;
            }
            if metadata.is_empty() {
                config.cluster_fabric.credential_refs.remove(node_id);
            } else {
                config
                    .cluster_fabric
                    .credential_refs
                    .insert(node_id.clone(), metadata);
            }
        }

        edit.stage_touched(touched_refs, required_refs).map(Some)
    }

    pub fn resolve(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<Option<SecretValue>> {
        self.with_transaction_lock(|| self.resolve_unchecked(credential_ref))
    }

    /// Resolve an existing credential with an explicitly opened directory/key
    /// context. Both generations enforce agreement with the stored selector.
    /// Use the already-open key context in `resolve_key`, which runs under
    /// the credential transaction lock.
    pub fn resolve_with_resolver(
        &self,
        credential_ref: &CredentialRef,
        data_dir_id: Uuid,
        resolve_key: impl FnOnce(CiphertextKeyRequest) -> Result<MasterKey, MasterKeyError>,
    ) -> ConfigStoreResult<Option<SecretValue>> {
        self.with_transaction_lock(|| {
            self.resolve_entry(credential_ref, |entry| {
                entry.resolve_with_resolver(Some(data_dir_id), resolve_key)
            })
        })
    }

    pub(crate) fn resolve_unchecked(
        &self,
        credential_ref: &CredentialRef,
    ) -> ConfigStoreResult<Option<SecretValue>> {
        self.resolve_entry(credential_ref, CredentialEntry::resolve)
    }

    fn resolve_entry(
        &self,
        credential_ref: &CredentialRef,
        read: impl FnOnce(&CredentialEntry) -> ConfigStoreResult<SecretValue>,
    ) -> ConfigStoreResult<Option<SecretValue>> {
        let document = self.load_document()?;
        document.entries.get(credential_ref).map(read).transpose()
    }

    /// Build, but do not install, a credential document for a cross-file
    /// migration. Installation must go through [`Self::commit_migration`] so a
    /// user update racing a staged transaction cannot be overwritten.
    pub(crate) fn prepare_migration(
        &self,
        secrets: Vec<(CredentialRef, String, u64)>,
    ) -> ConfigStoreResult<PreparedCredentialMigration> {
        let (document, health) = self.load_document_with_health()?;
        Self::prepare_migration_from_document(secrets, document, health)
    }

    /// Build the same migration candidate from already-captured durable bytes
    /// without opening AtomicJsonStore's lock file. Facade security preflights
    /// use this to remain byte-for-byte zero-write.
    pub(crate) fn prepare_migration_from_snapshot(
        primary: Option<&[u8]>,
        backup: Option<&[u8]>,
        secrets: Vec<(CredentialRef, String, u64)>,
    ) -> ConfigStoreResult<PreparedCredentialMigration> {
        let (document, health) = Self::migration_document_from_snapshot(primary, backup)?;
        Self::prepare_migration_from_document(secrets, document, health)
    }

    pub(crate) fn migration_sources_from_snapshot(
        primary: Option<&[u8]>,
        backup: Option<&[u8]>,
    ) -> ConfigStoreResult<BTreeMap<CredentialRef, CredentialSource>> {
        let (document, health) = Self::migration_document_from_snapshot(primary, backup)?;
        invalid_if(
            health.status == SectionStatus::Degraded,
            "credential document is unavailable for migration",
        )?;
        Ok(document
            .entries
            .into_iter()
            .map(|(reference, entry)| (reference, entry.source))
            .collect())
    }

    fn migration_document_from_snapshot(
        primary: Option<&[u8]>,
        backup: Option<&[u8]>,
    ) -> ConfigStoreResult<(CredentialDocument, CredentialStoreHealth)> {
        if let Some(primary) = primary {
            match Self::parse_transaction_document(primary, false) {
                Ok(envelope) => {
                    return Ok((
                        envelope.data,
                        CredentialStoreHealth::committed(envelope.revision),
                    ));
                }
                Err(primary_error) => {
                    invalid_if(
                        backup.is_some_and(|backup| {
                            Self::parse_transaction_document(backup, false).is_ok()
                        }),
                        "credential document is unavailable for migration",
                    )?;
                    return Err(primary_error);
                }
            }
        }
        // AtomicJsonStore treats a missing primary as an empty store and does
        // not resurrect a backup on its own. Match that exact authority rule;
        // backups are consulted only when a present primary is invalid.
        let _ = backup;
        Ok((
            CredentialDocument::default(),
            CredentialStoreHealth {
                revision: 0,
                status: SectionStatus::Missing,
                source: SectionSourceKind::Default,
                last_error: None,
            },
        ))
    }

    fn prepare_migration_from_document(
        secrets: Vec<(CredentialRef, String, u64)>,
        mut document: CredentialDocument,
        health: CredentialStoreHealth,
    ) -> ConfigStoreResult<PreparedCredentialMigration> {
        let mut unique_secrets = BTreeMap::<CredentialRef, (String, u64)>::new();
        for (credential_ref, secret, input_generation) in secrets {
            invalid_if(
                secret.trim().is_empty() || crate::patch::is_masked_api_key(&secret),
                "legacy credential value is invalid",
            )?;
            match unique_secrets.get_mut(&credential_ref) {
                Some((existing, generation)) if existing == &secret => {
                    *generation = (*generation).max(input_generation);
                }
                Some(_) => {
                    return Err(invalid_config(
                        "conflicting legacy credentials share a credential reference",
                    ));
                }
                None => {
                    unique_secrets.insert(credential_ref, (secret, input_generation));
                }
            }
        }
        invalid_if(
            health.status == SectionStatus::Degraded,
            "credential document is unavailable for migration",
        )?;
        let mut added = 0;
        let mut changed = false;
        for (credential_ref, (secret, input_generation)) in unique_secrets {
            // An old binary can rewrite an already-migrated sidecar in the
            // unversioned shape. Its nominal generation is one again, so the
            // secret value itself decides whether this is a no-op or a newer
            // migration. User-managed records remain authoritative.
            let migration_generation = match document.entries.get(&credential_ref) {
                Some(entry) if entry.source != CredentialSource::Migrated => continue,
                Some(entry) => {
                    let existing = entry.decrypt().map_err(|error| {
                        legacy_crypto_store_error(error.into_legacy_error(), || {
                            "existing migrated credential is unavailable".to_string()
                        })
                    })?;
                    if existing == secret {
                        continue;
                    }
                    let next_generation = entry
                        .migration_generation
                        .unwrap_or(0)
                        .checked_add(1)
                        .required("credential migration generation counter exhausted")?;
                    input_generation.max(next_generation)
                }
                None => input_generation,
            };
            let ciphertext = encrypt_credential(&secret)?;
            let was_new = document
                .entries
                .insert(
                    credential_ref,
                    CredentialEntry {
                        ciphertext,
                        source: CredentialSource::Migrated,
                        updated_at: Utc::now(),
                        key_version: ENCRYPTION_KEY_VERSION,
                        key_id: None,
                        migration_generation: Some(migration_generation),
                    },
                )
                .is_none();
            added += usize::from(was_new);
            changed = true;
        }
        validate_document(&document).map_err(ConfigStoreError::Validation)?;
        let revision = candidate_revision(health.revision, changed)?;
        let bytes = document.envelope_bytes(revision)?;
        Ok(PreparedCredentialMigration { bytes, added })
    }

    /// Merge a durable staged migration candidate under the credential store's
    /// revision CAS. User records always win; a migrated record may be rebased
    /// by a newer legacy section write. Replaying the same committed candidate
    /// is a no-op.
    pub(crate) fn commit_migration(&self, staged: &[u8]) -> ConfigStoreResult<()> {
        let prepared: PreparedCredentialEnvelope = serde_json::from_slice(staged)?;
        invalid_if(
            prepared.schema_version != CREDENTIAL_SCHEMA_VERSION,
            "staged credential document has an unsupported schema",
        )?;
        validate_document(&prepared.data).map_err(ConfigStoreError::Validation)?;
        for _ in 0..16 {
            let (mut current, health) = self.load_document_with_health()?;
            invalid_if(
                health.status == SectionStatus::Degraded,
                "credential document is unavailable for migration",
            )?;
            let mut changed = false;
            for (credential_ref, entry) in &prepared.data.entries {
                match current.entries.get(credential_ref) {
                    None => {
                        current
                            .entries
                            .insert(credential_ref.clone(), entry.clone());
                        changed = true;
                    }
                    Some(existing)
                        if existing.source == CredentialSource::Migrated
                            && entry.source == CredentialSource::Migrated
                            && existing.migration_generation.unwrap_or(0)
                                < entry.migration_generation.unwrap_or(0) =>
                    {
                        current
                            .entries
                            .insert(credential_ref.clone(), entry.clone());
                        changed = true;
                    }
                    Some(_) => {}
                }
            }
            if !changed {
                return Ok(());
            }
            match self
                .store
                .commit(health.revision, current, validate_document)
            {
                Ok(_) => return Ok(()),
                Err(ConfigStoreError::Conflict { .. }) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(invalid_config(
            "credential migration could not obtain a stable revision",
        ))
    }

    /// Materialize the empty credential section when a full modular-layout
    /// transaction needs every section to have a durable document. The caller
    /// holds the shared credential migration lock; ordinary status reads keep
    /// treating an absent store as the revision-zero default.
    pub(crate) fn ensure_initialized_for_section_layout(&self) -> ConfigStoreResult<()> {
        let (document, health) = self.load_document_with_health()?;
        if health.status != SectionStatus::Missing {
            return Ok(());
        }
        validate_document(&document).map_err(ConfigStoreError::Validation)?;
        let bytes = document.envelope_bytes(0)?;
        crate::config_store::AtomicFileStore::new(self.path())
            .sensitive(true)
            .write_bytes_if_state(None, &bytes)?;
        Ok(())
    }

    pub(crate) fn merge_exact_transaction_documents(
        original: &[u8],
        staged: &[u8],
        current: &[u8],
        touched_refs: &[String],
        required_refs: &[String],
        preserve_staged_revision_bump: bool,
    ) -> ConfigStoreResult<(Vec<u8>, u64, Vec<String>)> {
        let original = Self::parse_transaction_document(original, true)?;
        let staged = Self::parse_transaction_document(staged, false)?;
        let mut current_document = Self::parse_transaction_document(current, false)?;
        let expected_revision = current_document.revision;
        let touched_refs = parse_credential_ref_list(touched_refs)?;
        let mut required_refs = parse_credential_ref_list(required_refs)?
            .into_iter()
            .collect::<BTreeSet<_>>();
        let bump = preserve_staged_revision_bump && staged.revision > original.revision;
        let changed = current_document.reconcile(
            &original.data,
            staged.data,
            touched_refs,
            &mut required_refs,
        )?;
        let required_refs = required_refs.into_iter().collect::<Vec<_>>();
        ensure_required_entries(&current_document.data, &required_refs)?;
        let remaining_required = required_refs
            .into_iter()
            .map(|reference| reference.0)
            .collect();
        let bytes = current_document.transaction_bytes(current, changed || bump)?;
        Ok((bytes, expected_revision, remaining_required))
    }

    pub(crate) fn rollback_exact_transaction_documents(
        original: &[u8],
        initial_staged: &[u8],
        current: &[u8],
        touched_refs: &[String],
    ) -> ConfigStoreResult<(Vec<u8>, u64, bool)> {
        let original = Self::parse_transaction_document(original, true)?;
        let initial_staged = Self::parse_transaction_document(initial_staged, false)?;
        let mut current_document = Self::parse_transaction_document(current, false)?;
        let expected_revision = current_document.revision;
        let touched_refs = parse_credential_ref_list(touched_refs)?;
        let changed = current_document.reconcile(
            &initial_staged.data,
            original.data,
            touched_refs,
            &mut BTreeSet::new(),
        )?;
        let bytes = current_document.transaction_bytes(current, changed)?;
        Ok((bytes, expected_revision, changed))
    }

    pub(crate) fn changed_refs_between_documents(
        original: &[u8],
        staged: &[u8],
    ) -> ConfigStoreResult<Vec<String>> {
        let original = Self::parse_transaction_document(original, true)?;
        let staged = Self::parse_transaction_document(staged, false)?;
        let refs = original
            .data
            .entries
            .keys()
            .chain(staged.data.entries.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        Ok(refs
            .into_iter()
            .filter(|reference| {
                original.data.entries.get(reference) != staged.data.entries.get(reference)
            })
            .map(|reference| reference.as_str().to_string())
            .collect())
    }

    /// An import may replace only referenced provider/env entries and may
    /// never clear an existing credential through omission.
    pub(crate) fn validate_share_document_change(
        original: &[u8],
        candidate: &[u8],
        allowed_refs: &BTreeSet<CredentialRef>,
    ) -> ConfigStoreResult<u64> {
        let original = Self::parse_transaction_document(original, true)?;
        let candidate = Self::parse_transaction_document(candidate, false)?;
        invalid_if(
            original
                .data
                .entries
                .keys()
                .any(|reference| !candidate.data.entries.contains_key(reference))
                || candidate.data.entries.iter().any(|(reference, entry)| {
                    original.data.entries.get(reference) != Some(entry)
                        && (!allowed_refs.contains(reference)
                            || is_internal_recovery_ref(reference))
                }),
            "share import cannot clear or modify unrelated credentials",
        )?;
        let changed = original.data != candidate.data;
        let expected = candidate_revision(original.revision, changed)?;
        invalid_if(
            candidate.revision != expected,
            "share credential candidate has an invalid revision",
        )?;
        Ok(candidate.revision)
    }

    /// Presence check for already-prepared encrypted share candidates. The
    /// import planner separately validates plaintext using an initialized key;
    /// journal recovery must never initialize keys or invoke discovery.
    pub(crate) fn ensure_share_refs_present(
        bytes: &[u8],
        references: &BTreeSet<CredentialRef>,
    ) -> ConfigStoreResult<()> {
        let document = Self::parse_transaction_document(bytes, false)?;
        invalid_if(
            references.iter().any(|reference| {
                is_internal_recovery_ref(reference)
                    || !document.data.entries.contains_key(reference)
            }),
            "share credential reference is unavailable",
        )
    }

    pub(crate) fn ensure_required_refs_in_bytes(
        bytes: &[u8],
        required_refs: &[String],
    ) -> ConfigStoreResult<()> {
        let document = Self::parse_transaction_document(bytes, false)?;
        let required_refs = parse_credential_ref_list(required_refs)?;
        ensure_required_entries(&document.data, &required_refs)
    }

    /// Validate the durable credential-section envelope used by the modular
    /// layout completion attestation and return its monotonic revision.
    pub(crate) fn validate_section_document_revision(bytes: &[u8]) -> ConfigStoreResult<u64> {
        Ok(Self::parse_transaction_document(bytes, false)?.revision)
    }

    fn parse_transaction_document(
        bytes: &[u8],
        allow_empty: bool,
    ) -> ConfigStoreResult<PreparedCredentialEnvelope> {
        if bytes.is_empty() && allow_empty {
            return Ok(PreparedCredentialEnvelope {
                schema_version: CREDENTIAL_SCHEMA_VERSION,
                revision: 0,
                data: CredentialDocument::default(),
            });
        }
        let document: PreparedCredentialEnvelope = serde_json::from_slice(bytes)?;
        invalid_if(
            document.schema_version != CREDENTIAL_SCHEMA_VERSION,
            "credential document has an unsupported schema",
        )?;
        validate_document(&document.data).map_err(ConfigStoreError::Validation)?;
        Ok(document)
    }

    fn load_document(&self) -> ConfigStoreResult<CredentialDocument> {
        self.load_document_with_health()
            .map(|(document, _)| document)
    }

    fn ensure_transaction_ready(&self) -> ConfigStoreResult<()> {
        crate::ensure_provider_mcp_migration_ready(self.data_dir())
    }

    fn data_dir(&self) -> &Path {
        self.path()
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
    }

    pub(crate) fn with_transaction_lock<T>(
        &self,
        operation: impl FnOnce() -> ConfigStoreResult<T>,
    ) -> ConfigStoreResult<T> {
        crate::with_provider_mcp_migration_lock(self.data_dir(), || {
            self.ensure_transaction_ready()?;
            operation()
        })
    }

    fn load_document_with_health(
        &self,
    ) -> ConfigStoreResult<(CredentialDocument, CredentialStoreHealth)> {
        Ok(match self.store.load_validated(validate_document)? {
            Some(stored) if stored.recovered_from_backup => (
                stored.data,
                CredentialStoreHealth {
                    revision: stored.revision,
                    status: SectionStatus::Degraded,
                    source: SectionSourceKind::Backup,
                    last_error: Some(
                        "primary credential document invalid; using last-known-good backup"
                            .to_string(),
                    ),
                },
            ),
            Some(stored) => (
                stored.data,
                CredentialStoreHealth::committed(stored.revision),
            ),
            None => (
                CredentialDocument::default(),
                CredentialStoreHealth {
                    revision: 0,
                    status: SectionStatus::Missing,
                    source: SectionSourceKind::Default,
                    last_error: None,
                },
            ),
        })
    }
}

fn is_internal_recovery_ref(credential_ref: &CredentialRef) -> bool {
    credential_ref.as_str().starts_with("access_repair.")
}

fn reject_internal_recovery_ref(credential_ref: &CredentialRef) -> ConfigStoreResult<()> {
    invalid_if(
        is_internal_recovery_ref(credential_ref),
        "credential reference is reserved for internal recovery",
    )
}

fn credential_statuses(document: &CredentialDocument) -> Vec<CredentialStatus> {
    document
        .entries
        .iter()
        .filter(|(credential_ref, _)| !is_internal_recovery_ref(credential_ref))
        .map(|(credential_ref, entry)| CredentialStatus {
            credential_ref: credential_ref.clone(),
            configured: true,
            source: entry.source,
            updated_at: Some(entry.updated_at),
        })
        .collect()
}

pub(crate) fn config_credential_ref_counts(
    config: &crate::Config,
) -> ConfigStoreResult<BTreeMap<CredentialRef, usize>> {
    let mut counts = BTreeMap::<CredentialRef, usize>::new();
    let mut add = |reference: Option<&CredentialRef>| {
        if let Some(reference) = reference {
            *counts.entry(reference.clone()).or_default() += 1;
        }
    };
    for (_, provider) in config.providers.builtins() {
        add(provider.credential_ref);
    }
    add(config.proxy_auth_credential_ref.as_ref());
    for instance in config.provider_instances.values() {
        add(instance.credential_ref.as_ref());
    }
    for entry in &config.env_vars {
        add(entry.credential_ref.as_ref());
    }
    add(config.notifications.ntfy.credential_ref.as_ref());
    add(config.notifications.bark.credential_ref.as_ref());
    for platform in &config.connect.platforms {
        add(platform.token_credential_ref.as_ref());
        add(platform.app_secret_credential_ref.as_ref());
    }
    if let Some(access) = config.access_control.as_ref() {
        add(access.password_credential_ref.as_ref());
        for device in &access.devices {
            add(device.token_credential_ref.as_ref());
        }
    }
    for metadata in config.cluster_fabric.credential_refs.values() {
        for reference in metadata.references() {
            add(Some(reference));
        }
    }
    add(config
        .subagents()
        .broker
        .as_ref()
        .and_then(|broker| broker.credential_ref.as_ref()));
    visit_mcp_bindings(&config.mcp, |raw, _| {
        *counts.entry(CredentialRef::parse(raw)?).or_default() += 1;
        Ok::<_, ConfigStoreError>(())
    })?;
    Ok(counts)
}

// Keep each occurrence. A reference shared by multiple fields must be counted
// once per consumer, even when a field contains no replacement value.
fn visit_mcp_bindings<E>(
    config: &McpConfig,
    mut visit: impl FnMut(&str, Option<&str>) -> Result<(), E>,
) -> Result<(), E> {
    for server in &config.servers {
        match &server.transport {
            TransportConfig::Stdio(stdio) => {
                for (name, reference) in &stdio.env_credential_refs {
                    visit(reference, stdio.env.get(name).map(String::as_str))?;
                }
            }
            TransportConfig::StreamableHttp(http) => {
                for header in &http.headers {
                    if let Some(reference) = &header.credential_ref {
                        visit(reference, Some(&header.value))?;
                    }
                }
            }
        }
    }
    Ok(())
}

pub fn mcp_credential_refs(config: &McpConfig) -> ConfigStoreResult<BTreeSet<CredentialRef>> {
    let mut refs = BTreeSet::new();
    visit_mcp_bindings(config, |raw, _| {
        refs.insert(CredentialRef::parse(raw)?);
        Ok::<_, ConfigStoreError>(())
    })?;
    Ok(refs)
}

// Validate every reference before any mutation. Only a nonempty value on a
// touched reference is a replacement. Multiple writers must agree byte for byte.
fn mcp_replacements(
    config: &McpConfig,
    touched: &BTreeSet<CredentialRef>,
) -> Result<BTreeMap<String, String>, &'static str> {
    let mut replacements = BTreeMap::new();
    visit_mcp_bindings(config, |raw, value| {
        let reference =
            CredentialRef::parse(raw).map_err(|_| "MCP credential reference is invalid")?;
        if let Some(value) = value.filter(|v| !v.is_empty() && touched.contains(&reference)) {
            let stored = replacements
                .entry(reference.0)
                .or_insert_with(|| value.to_owned());
            if stored != value {
                return Err("MCP updates assign conflicting values to one credential reference");
            }
        }
        Ok(())
    })?;
    Ok(replacements)
}

/// Apply each validated replacement to all of its Stdio and HTTP consumers.
pub fn materialize_mcp_touched_replacements(
    candidate: &mut McpConfig,
    touched: &BTreeSet<CredentialRef>,
) -> Result<(), String> {
    let replacements = mcp_replacements(candidate, touched)?;
    if replacements.is_empty() {
        return Ok(());
    }
    for server in &mut candidate.servers {
        match &mut server.transport {
            TransportConfig::Stdio(stdio) => {
                for (name, raw) in &stdio.env_credential_refs {
                    if let Some(value) = replacements.get(raw) {
                        stdio.env.insert(name.clone(), value.clone());
                    }
                }
            }
            TransportConfig::StreamableHttp(http) => {
                for header in &mut http.headers {
                    if let Some(value) = header
                        .credential_ref
                        .as_ref()
                        .and_then(|raw| replacements.get(raw))
                    {
                        header.value.clone_from(value);
                    }
                }
            }
        }
    }
    Ok(())
}

fn clear_mcp_header_plaintext(headers: &mut [bamboo_domain::mcp_config::HeaderConfig]) {
    for header in headers {
        if header.credential_ref.is_some() {
            header.value.clear();
        }
        header.value_encrypted = None;
    }
}

fn parse_credential_ref_list(values: &[String]) -> ConfigStoreResult<Vec<CredentialRef>> {
    values
        .iter()
        .map(|value| CredentialRef::parse(value.clone()))
        .collect()
}

fn encrypt_credential(plaintext: &str) -> ConfigStoreResult<String> {
    crate::encryption::encrypt(plaintext).map_err(|error| {
        legacy_crypto_store_error(error, || "credential encryption failed".to_string())
    })
}

fn ensure_required_entries(
    document: &CredentialDocument,
    required_refs: &[CredentialRef],
) -> ConfigStoreResult<()> {
    for reference in required_refs {
        let entry = document
            .entries
            .get(reference)
            .required("provider transaction credential is unavailable")?;
        entry.decrypt().map_err(|error| {
            legacy_crypto_store_error(error.into_legacy_error(), || {
                "provider transaction credential is unavailable".to_string()
            })
        })?;
    }
    Ok(())
}

fn validate_document(document: &CredentialDocument) -> Result<(), String> {
    // Key and ciphertext agreement is checked when reading an entry.
    // A structurally sound document remains available for per-entry repair.
    if document
        .entries
        .values()
        .any(|entry| entry.ciphertext.is_empty())
    {
        return Err("credential ciphertext must not be empty".to_string());
    }
    Ok(())
}

/// Stable credential reference convention used by migrations and section DTOs.
pub fn credential_ref(domain: &str, owner: &str, field: &str) -> ConfigStoreResult<CredentialRef> {
    CredentialRef::parse(format!(
        "{}.{}.{}",
        credential_ref_component(domain),
        credential_ref_component(owner),
        credential_ref_component(field)
    ))
}

/// Encode an arbitrary external identifier into one reference component.
/// Common ASCII identifiers retain the documented readable convention. The
/// reserved `x_` prefix plus hex encoding makes unsafe names injective (for
/// example `a.b`, `a/b`, and the literal `x_612e62` cannot collide).
fn credential_ref_component(value: &str) -> String {
    let readable = !value.is_empty()
        && value.len() <= 43
        && !value.starts_with("x_")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
    if readable {
        return value.to_string();
    }
    if value.len() <= 20 {
        return format!("x_{}", hex::encode(value.as_bytes()));
    }
    let digest = Sha256::digest(value.as_bytes());
    format!("x_h{}", hex::encode(&digest[..20]))
}

pub fn credentials_path(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("credentials.json")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;
    use std::sync::mpsc;
    use std::time::Duration;
    use tempfile::TempDir;

    #[test]
    fn staged_reset_keeps_noop_bytes_and_rejects_revision_overflow_before_writing() {
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let missing = CredentialRef::parse("unused").unwrap();
        let file = credentials_path(dir.path());
        let document = serde_json::json!({
            "schema_version": CREDENTIAL_SCHEMA_VERSION,
            "revision": u64::MAX,
            "data": { "entries": {} }
        });
        let original = serde_json::to_vec_pretty(&document).unwrap();
        std::fs::write(&file, &original).unwrap();
        let config = crate::Config::default();
        let candidate = store
            .prepare_clear_owned_references(&config, &BTreeSet::from([missing.clone()]))
            .unwrap();
        assert_eq!(candidate.expected_revision, u64::MAX);
        assert_eq!(candidate.revision, u64::MAX);
        assert_eq!(candidate.bytes, original);
        assert_eq!(candidate.touched_refs, vec![missing.clone()]);
        assert!(candidate.required_refs.is_empty());

        let _key = crate::encryption::set_test_encryption_key([0x37; 32]);
        let mut config = config;
        config.notifications.ntfy.token = Some("local-test-token".into());
        let result = store.prepare_notification_intents(
            &mut config,
            &BTreeSet::from(["ntfy".into()]),
            &BTreeMap::new(),
            false,
        );
        assert!(
            matches!(result, Err(ConfigStoreError::Validation(ref message)) if message == "configuration revision counter exhausted")
        );
        assert_eq!(std::fs::read(file).unwrap(), original);
    }

    #[test]
    fn notification_staging_validates_untouched_consumers_before_narrowing_the_receipt() {
        let _key = crate::encryption::set_test_encryption_key([0x43; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let kept = CredentialRef::parse("shared.ntfy.token").unwrap();
        let persisted = BTreeMap::from([("ntfy".into(), kept.clone())]);
        let intents = BTreeSet::from(["bark".into()]);
        let mut config = crate::Config::default();
        config.notifications.ntfy.credential_ref = Some(kept.clone());
        config.notifications.ntfy.configured = true;
        config.notifications.bark.device_key = Some("test-notification-key".into());

        let result =
            store.prepare_notification_intents(&mut config.clone(), &intents, &persisted, false);
        assert!(
            matches!(result, Err(ConfigStoreError::Validation(ref message)) if message == "provider transaction credential is unavailable")
        );

        let (revision, _) = store
            .replace(
                kept.clone(),
                "retained-test-token",
                CredentialSource::User,
                0,
            )
            .unwrap();
        let original = std::fs::read(credentials_path(dir.path())).unwrap();
        let candidate = store
            .prepare_notification_intents(&mut config, &intents, &persisted, false)
            .unwrap()
            .unwrap();
        assert_eq!(candidate.expected_revision, revision);
        assert_eq!(candidate.revision, revision + 1);
        assert_eq!(
            candidate.touched_refs,
            vec![config.notifications.bark.credential_ref.clone().unwrap()]
        );
        assert_eq!(candidate.required_refs, candidate.touched_refs);
        let staged: Value = serde_json::from_slice(&candidate.bytes).unwrap();
        let prior: Value = serde_json::from_slice(&original).unwrap();
        assert!(staged["data"]["entries"][kept.as_str()].is_object());
        assert_eq!(
            staged["data"]["entries"][kept.as_str()],
            prior["data"]["entries"][kept.as_str()]
        );
        assert_eq!(
            std::fs::read(credentials_path(dir.path())).unwrap(),
            original
        );
    }

    #[test]
    fn owned_reset_only_removes_references_without_a_surviving_consumer() {
        let _key = crate::encryption::set_test_encryption_key([0x58; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let kept = CredentialRef::parse("retained.in.config").unwrap();
        let removed = CredentialRef::parse("removed.from.config").unwrap();
        let (revision, _) = store
            .replace(
                kept.clone(),
                "retained-test-token",
                CredentialSource::User,
                0,
            )
            .unwrap();
        let (revision, _) = store
            .replace(
                removed.clone(),
                "removed-test-token",
                CredentialSource::User,
                revision,
            )
            .unwrap();
        let mut config = crate::Config::default();
        config.notifications.ntfy.credential_ref = Some(kept.clone());
        config.notifications.ntfy.configured = true;
        let original = std::fs::read(credentials_path(dir.path())).unwrap();
        let candidate = store
            .prepare_clear_owned_references(
                &config,
                &BTreeSet::from([kept.clone(), removed.clone()]),
            )
            .unwrap();
        assert_eq!(candidate.expected_revision, revision);
        assert_eq!(candidate.revision, revision + 1);
        assert_eq!(candidate.required_refs, vec![kept.clone()]);
        let staged: Value = serde_json::from_slice(&candidate.bytes).unwrap();
        let entries = staged["data"]["entries"].as_object().unwrap();
        assert!(entries.contains_key(kept.as_str()));
        assert!(!entries.contains_key(removed.as_str()));
        assert_eq!(
            std::fs::read(credentials_path(dir.path())).unwrap(),
            original
        );
    }

    #[test]
    fn pure_migration_snapshot_matches_primary_and_backup_authority_matrix() {
        let valid = serde_json::to_vec(&serde_json::json!({
            "schema_version": CREDENTIAL_SCHEMA_VERSION,
            "revision": 1,
            "data": {"entries": {}}
        }))
        .unwrap();
        let empty = b"".as_slice();
        let invalid = b"{ invalid".as_slice();

        for backup in [None, Some(empty), Some(valid.as_slice())] {
            assert!(CredentialStore::migration_sources_from_snapshot(None, backup).is_ok());
        }
        for backup in [None, Some(empty), Some(valid.as_slice())] {
            assert!(CredentialStore::migration_sources_from_snapshot(Some(empty), backup).is_err());
            assert!(
                CredentialStore::migration_sources_from_snapshot(Some(invalid), backup).is_err()
            );
            assert!(CredentialStore::migration_sources_from_snapshot(
                Some(valid.as_slice()),
                backup
            )
            .is_ok());
        }
        assert!(CredentialStore::prepare_migration_from_snapshot(
            None,
            Some(valid.as_slice()),
            Vec::new(),
        )
        .is_ok());
    }

    #[test]
    fn replace_resolve_status_and_clear_never_expose_secret_metadata() {
        let _key = crate::encryption::set_test_encryption_key([0x31; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("provider", "openai", "api_key").unwrap();
        let (revision, status) = store
            .replace(
                reference.clone(),
                "sk-super-secret",
                CredentialSource::User,
                0,
            )
            .unwrap();
        assert_eq!(revision, 1);
        assert!(status.configured);
        assert!(!serde_json::to_string(&status)
            .unwrap()
            .contains("sk-super-secret"));
        let persisted = std::fs::read_to_string(store.path()).unwrap();
        assert!(!persisted.contains("sk-super-secret"));
        let resolved = store.resolve(&reference).unwrap().unwrap();
        assert_eq!(resolved.expose(), "sk-super-secret");
        assert_eq!(format!("{resolved:?}"), "SecretValue([REDACTED])");

        let (revision, status) = store.clear(&reference, 1).unwrap();
        assert_eq!(revision, 2);
        assert!(!status.configured);
        assert!(store.resolve(&reference).unwrap().is_none());
    }

    #[test]
    fn crypto_validated_status_rejects_missing_and_undecryptable_entries() {
        let key = crate::encryption::set_test_encryption_key([0x7a; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let configured = credential_ref("provider_instance", "work", "api_key").unwrap();
        let missing = credential_ref("provider_instance", "missing", "api_key").unwrap();
        store
            .replace(
                configured.clone(),
                "sk-runtime-valid",
                CredentialSource::Migrated,
                0,
            )
            .unwrap();

        let status = store.status_with_crypto_validation(&configured).unwrap();
        assert!(status.configured);
        assert_eq!(status.source, CredentialSource::Migrated);
        assert!(
            !store
                .status_with_crypto_validation(&missing)
                .unwrap()
                .configured
        );

        drop(key);
        let _wrong_key = crate::encryption::set_test_encryption_key([0x7b; 32]);
        let status = store.status_with_crypto_validation(&configured).unwrap();
        assert!(!status.configured);
        assert_eq!(status.source, CredentialSource::Migrated);
    }

    #[test]
    fn snapshot_lookup_keeps_reference_order_and_detects_filtered_entries() {
        let _key = crate::encryption::set_test_encryption_key([0x61; 32]);
        let mut edit = CredentialEdit {
            document: CredentialDocument::default(),
            expected_revision: 0,
            changed: false,
        };
        let mut active = BTreeSet::new();
        for name in ["z", "access_repair.hidden", "middle", "a"] {
            let reference = CredentialRef::parse(name).unwrap();
            edit.replace(&reference, name).unwrap();
            active.insert(reference);
        }
        let snapshot = CredentialDocumentLkg {
            revision: 1,
            document: edit.document,
        };
        let statuses = snapshot
            .statuses_with_validation(&active, |_, value| value != "middle")
            .unwrap();
        for reference in &active {
            assert_eq!(
                credential_is_configured(&statuses, reference),
                matches!(reference.as_str(), "a" | "z")
            );
        }
        let err = ensure_active_credential_statuses(&active, &statuses).unwrap_err();
        assert!(err.to_string().contains("'access_repair.hidden'"));
    }

    #[test]
    fn credential_metadata_version_must_match_the_ciphertext() {
        let _key = crate::encryption::set_test_encryption_key([0x73; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("provider_instance", "fixture", "api_key").unwrap();
        store
            .replace(
                reference.clone(),
                "fixture-token",
                CredentialSource::User,
                0,
            )
            .unwrap();

        let mut document: Value =
            serde_json::from_slice(&std::fs::read(store.path()).unwrap()).unwrap();
        let entry = &mut document["data"]["entries"][reference.as_str()];
        assert_eq!(entry.get("key_version"), Some(&Value::from(1)));
        assert!(entry.get("key_id").is_none());
        entry["key_version"] = Value::from(2);
        let saved = serde_json::to_vec_pretty(&document).unwrap();
        std::fs::write(store.path(), &saved).unwrap();

        assert!(
            !store
                .status_with_crypto_validation(&reference)
                .unwrap()
                .configured
        );
        assert!(matches!(
            store.resolve(&reference),
            Err(ConfigStoreError::Validation(_))
        ));
        assert!(std::fs::read(store.path()).unwrap() == saved);
    }

    #[test]
    fn versioned_credential_requires_matching_metadata_and_explicit_resolver() {
        use crate::encryption::{
            set_test_encryption_key,
            tests::{FIXTURE_DATA_DIR, FIXTURE_KEY, FIXTURE_KEY_ID, FIXTURE_V2},
        };

        let _key = set_test_encryption_key(FIXTURE_KEY);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("provider_instance", "fixture", "api_key").unwrap();
        store
            .replace(
                reference.clone(),
                "fixture-token",
                CredentialSource::User,
                0,
            )
            .unwrap();

        let mut document: Value =
            serde_json::from_slice(&std::fs::read(store.path()).unwrap()).unwrap();
        let entry = &mut document["data"]["entries"][reference.as_str()];
        entry["ciphertext"] = Value::from(FIXTURE_V2);
        entry["key_version"] = Value::from(2);
        entry["key_id"] = Value::from(FIXTURE_KEY_ID.to_string());
        let saved = serde_json::to_vec_pretty(&document).unwrap();
        std::fs::write(store.path(), &saved).unwrap();

        let resolved = store
            .resolve_with_resolver(&reference, FIXTURE_DATA_DIR, |request| {
                assert_eq!(
                    request,
                    CiphertextKeyRequest::Versioned {
                        data_dir_id: FIXTURE_DATA_DIR,
                        key_id: FIXTURE_KEY_ID,
                    }
                );
                Ok(MasterKey::from_bytes(FIXTURE_KEY))
            })
            .unwrap()
            .unwrap();
        assert_eq!(resolved.expose(), "fixture-token");
        assert!(matches!(
            store.resolve(&reference),
            Err(ConfigStoreError::LegacyCredential(
                LegacyCredentialError::MasterKey(MasterKeyError::KeyUnavailable)
            ))
        ));
        assert!(std::fs::read(store.path()).unwrap() == saved);

        document["data"]["entries"][reference.as_str()]["key_id"] =
            Value::from(Uuid::from_u128(42).to_string());
        let mismatched = serde_json::to_vec_pretty(&document).unwrap();
        std::fs::write(store.path(), &mismatched).unwrap();
        assert!(matches!(
            store.resolve_with_resolver(&reference, FIXTURE_DATA_DIR, |_| {
                panic!("a mismatched selector must fail before key lookup")
            }),
            Err(ConfigStoreError::Validation(_))
        ));
        assert!(std::fs::read(store.path()).unwrap() == mismatched);
    }

    #[test]
    fn key_source_failure_does_not_report_a_stored_credential_as_cleared() {
        use crate::master_key::MasterKeyError;

        let _key = crate::encryption::set_test_encryption_key([0x7c; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("provider_instance", "work", "api_key").unwrap();
        store
            .replace(
                reference.clone(),
                "fixture-token",
                CredentialSource::User,
                0,
            )
            .unwrap();
        let before = std::fs::read(store.path()).unwrap();

        for error in [
            MasterKeyError::KeyLocked,
            MasterKeyError::KeyMissing,
            MasterKeyError::KeyUnavailable,
        ] {
            let _key = crate::encryption::set_test_encryption_key_error(error);
            assert!(store.status(&reference).unwrap().configured);
            for result in [
                store.status_with_crypto_validation(&reference).map(|_| ()),
                store.resolve(&reference).map(|_| ()),
                store
                    .replace(reference.clone(), "replacement", CredentialSource::User, 1)
                    .map(|_| ()),
            ] {
                assert!(matches!(
                    result,
                    Err(ConfigStoreError::LegacyCredential(LegacyCredentialError::MasterKey(got)))
                        if got == error
                ));
            }
            assert!(std::fs::read(store.path()).unwrap() == before);
        }

        assert_eq!(
            store.resolve(&reference).unwrap().unwrap().expose(),
            "fixture-token"
        );
    }

    #[test]
    fn generic_reset_uses_durable_cluster_owners_not_stale_runtime() {
        let _key = crate::encryption::set_test_encryption_key([0x32; 32]);
        let dir = TempDir::new().unwrap();
        let facade = crate::ConfigFacade::open_or_migrate(dir.path()).unwrap();
        let mut candidate = facade.effective_config();
        candidate
            .cluster_fabric
            .nodes
            .push(crate::Node::trusted_for_test(
                "durable-owner".to_string(),
                "durable-owner".to_string(),
                crate::NodePlacement::Ssh(crate::SshTarget {
                    host: "durable.example.test".to_string(),
                    port: 22,
                    username: "operator".to_string(),
                    auth: crate::SshAuth::Password {
                        password: String::new(),
                        password_encrypted: None,
                    },
                    host_key_fingerprint: None,
                }),
            ));
        let password_ref = crate::cluster_password_credential_ref("durable-owner").unwrap();
        let durable_secret = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            crate::persist_cluster_fabric_credential_transaction_at_revision(
                dir.path(),
                &mut candidate,
                &BTreeMap::from([(
                    "durable-owner".to_string(),
                    crate::ClusterNodeCredentialIntents {
                        password: crate::ClusterCredentialAction::Replace(durable_secret.clone(),),
                        private_key: crate::ClusterCredentialAction::Clear,
                        passphrase: crate::ClusterCredentialAction::Clear,
                    },
                )]),
                0,
            )
            .unwrap(),
            1
        );

        let store = CredentialStore::open(dir.path());
        let stale_runtime = crate::Config::default();
        let error = store.clear_all_unreferenced(&stale_runtime, 1).unwrap_err();
        assert!(
            matches!(error, ConfigStoreError::Validation(_)),
            "a durable owner must reject generic reset"
        );
        assert_eq!(store.revision().unwrap(), 1);
        assert_eq!(
            store.resolve(&password_ref).unwrap().unwrap().expose(),
            durable_secret.as_str()
        );
    }

    #[test]
    fn standalone_mutations_use_durable_owner_not_stale_facade() {
        let _key = crate::encryption::set_test_encryption_key([0x35; 32]);
        let dir = TempDir::new().unwrap();
        let stale_facade = crate::ConfigFacade::open_or_migrate(dir.path()).unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = CredentialRef::parse("custom.managed.token").unwrap();
        let original_secret = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            store
                .replace(
                    reference.clone(),
                    &original_secret,
                    CredentialSource::User,
                    0,
                )
                .unwrap()
                .0,
            1
        );

        let external_facade = crate::ConfigFacade::open(dir.path()).unwrap();
        external_facade
            .registry()
            .env
            .commit(
                0,
                crate::EnvSection(vec![crate::EnvVarEntry {
                    name: "CUSTOM_TOKEN".to_string(),
                    value: String::new(),
                    secret: true,
                    value_encrypted: None,
                    credential_ref: Some(reference.clone()),
                    configured: true,
                    description: Some("claimed by a newer process".to_string()),
                }]),
            )
            .unwrap();
        assert_eq!(
            stale_facade.registry().env.snapshot().revision,
            0,
            "the first process must remain stale for this regression"
        );
        assert_eq!(
            crate::ConfigFacade::open(dir.path())
                .unwrap()
                .registry()
                .env
                .snapshot()
                .revision,
            1
        );
        let before = std::fs::read(store.path()).unwrap();

        for error in [
            store
                .replace_unreferenced(
                    reference.clone(),
                    "stale-process-replacement",
                    CredentialSource::User,
                    1,
                )
                .unwrap_err(),
            store.clear_unreferenced(&reference, 1).unwrap_err(),
        ] {
            assert!(
                matches!(
                    error,
                    ConfigStoreError::Validation(ref message)
                        if message.starts_with(
                            "credential reference is managed by configuration"
                        )
                ),
                "{error}"
            );
        }
        assert_eq!(std::fs::read(store.path()).unwrap(), before);
        assert_eq!(store.revision().unwrap(), 1);
        assert_eq!(
            store.resolve(&reference).unwrap().unwrap().expose(),
            original_secret
        );
    }

    #[test]
    fn generic_reset_uses_durable_broker_owner_not_stale_runtime() {
        let _key = crate::encryption::set_test_encryption_key([0x34; 32]);
        let dir = TempDir::new().unwrap();
        let broker_secret = uuid::Uuid::new_v4().to_string();
        std::fs::write(dir.path().join("config.json"), b"{}").unwrap();
        std::fs::write(
            dir.path().join("broker.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "endpoint": "wss://broker.example.test/ws",
                "token": broker_secret.clone()
            }))
            .unwrap(),
        )
        .unwrap();
        let facade = crate::ConfigFacade::open_or_migrate(dir.path()).unwrap();
        let reference = facade
            .registry()
            .subagents
            .snapshot()
            .data
            .external_broker
            .as_ref()
            .and_then(|broker| broker.credential_ref.clone())
            .expect("durable broker must own its migrated credential");

        let store = CredentialStore::open(dir.path());
        let revision = store.revision().unwrap();
        let stale_runtime = crate::Config::default();
        let error = store
            .clear_all_unreferenced(&stale_runtime, revision)
            .unwrap_err();
        assert!(
            matches!(error, ConfigStoreError::Validation(_)),
            "a durable broker owner must reject generic reset"
        );
        assert_eq!(store.revision().unwrap(), revision);
        assert_eq!(
            store.resolve(&reference).unwrap().unwrap().expose(),
            broker_secret.as_str()
        );
    }

    #[test]
    fn public_resolve_and_status_wait_out_the_manifest_commit_window() {
        let _key = crate::encryption::set_test_encryption_key([0x33; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("provider", "openai", "api_key").unwrap();
        store
            .replace(
                reference.clone(),
                "old-consistent-secret",
                CredentialSource::User,
                0,
            )
            .unwrap();

        let migration_lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.path().join(".config-credential-migration.lock"))
            .unwrap();
        migration_lock.lock().unwrap();
        store
            .replace_unchecked(
                reference.clone(),
                "new-transaction-secret",
                CredentialSource::User,
                1,
            )
            .unwrap();
        // Model the pending window after its credential member is installed.
        // Ordinary member access also validates manifests, so a non-JSON
        // sentinel cannot represent a transaction that reached this point.
        let transaction_id = uuid::Uuid::new_v4();
        let stage_dir = format!(".config-credential-stage-v1-{transaction_id}");
        let staged_credentials = std::fs::read(store.path()).unwrap();
        std::fs::create_dir(dir.path().join(&stage_dir)).unwrap();
        std::fs::write(
            dir.path().join(&stage_dir).join("credentials.json"),
            &staged_credentials,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("config-credential-migration.json"),
            serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "transaction_id": transaction_id,
                "stage_dir": stage_dir,
                "state": "pending",
                "files": [{
                    "name": "credentials.json",
                    "staged_name": "credentials.json",
                    "sha256": hex::encode(Sha256::digest(&staged_credentials)),
                    "sensitive": true
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(crate::ensure_provider_mcp_migration_ready(dir.path()).is_err());
        assert!(!String::from_utf8(staged_credentials)
            .unwrap()
            .contains("new-transaction-secret"));

        let (started_tx, started_rx) = mpsc::channel();
        let (resolve_result_tx, resolve_result_rx) = mpsc::channel();
        let (status_result_tx, status_result_rx) = mpsc::channel();
        let resolve_store = store.clone();
        let resolve_ref = reference.clone();
        let resolve_started = started_tx.clone();
        let resolve_thread = std::thread::spawn(move || {
            let _key = crate::encryption::set_test_encryption_key([0x33; 32]);
            resolve_started.send(()).unwrap();
            let result = resolve_store
                .resolve(&resolve_ref)
                .map(|value| value.map(|secret| secret.expose().to_string()));
            resolve_result_tx.send(result).unwrap();
        });
        let status_store = store.clone();
        let status_ref = reference.clone();
        let status_thread = std::thread::spawn(move || {
            let _key = crate::encryption::set_test_encryption_key([0x33; 32]);
            started_tx.send(()).unwrap();
            let result = status_store
                .status_with_revision(&status_ref)
                .map(|(revision, status)| (revision, status.configured));
            status_result_tx.send(result).unwrap();
        });
        started_rx.recv().unwrap();
        started_rx.recv().unwrap();
        assert!(
            resolve_result_rx
                .recv_timeout(Duration::from_millis(100))
                .is_err(),
            "resolve must not observe a transaction member while the manifest lock is held"
        );
        assert!(
            status_result_rx
                .recv_timeout(Duration::from_millis(100))
                .is_err(),
            "status must not observe a transaction member while the manifest lock is held"
        );

        std::fs::remove_file(dir.path().join("config-credential-migration.json")).unwrap();
        migration_lock.unlock().unwrap();
        assert_eq!(
            resolve_result_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap()
                .unwrap(),
            "new-transaction-secret",
            "resolve must read only after the commit window closes"
        );
        assert_eq!(
            status_result_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap(),
            (2, true),
            "status must pair the post-transaction revision and state"
        );
        resolve_thread.join().unwrap();
        status_thread.join().unwrap();
    }

    #[test]
    fn empty_credential_parent_normalizes_to_current_directory() {
        let store = CredentialStore::open(Path::new(""));
        assert_eq!(store.data_dir(), Path::new("."));
    }

    #[test]
    fn provider_intents_commit_once_and_publish_only_stable_refs() {
        let _key = crate::encryption::set_test_encryption_key([0x32; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let mut config = crate::Config::default();
        config.providers.openai = Some(crate::OpenAIConfig {
            api_key: "sk-openai-secret".to_string(),
            ..Default::default()
        });
        config.providers.anthropic = Some(crate::AnthropicConfig {
            api_key: "sk-anthropic-secret".to_string(),
            ..Default::default()
        });
        let intents = BTreeSet::from(["anthropic".to_string(), "openai".to_string()]);

        crate::persist_provider_credential_transaction(dir.path(), &mut config, &intents).unwrap();
        let revision = store.revision().unwrap();
        assert_eq!(revision, 1, "both secrets must use one CAS commit");

        let openai = config.providers.openai.as_ref().unwrap();
        assert_eq!(
            openai.credential_ref.as_ref().map(CredentialRef::as_str),
            Some("provider.openai.api_key")
        );
        assert!(openai.api_key_encrypted.is_none());
        let anthropic = config.providers.anthropic.as_ref().unwrap();
        assert_eq!(
            anthropic.credential_ref.as_ref().map(CredentialRef::as_str),
            Some("provider.anthropic.api_key")
        );
        assert!(anthropic.api_key_encrypted.is_none());

        assert_eq!(
            store
                .resolve(openai.credential_ref.as_ref().unwrap())
                .unwrap()
                .unwrap()
                .expose(),
            "sk-openai-secret"
        );
        assert_eq!(
            store
                .resolve(anthropic.credential_ref.as_ref().unwrap())
                .unwrap()
                .unwrap()
                .expose(),
            "sk-anthropic-secret"
        );
        let raw = std::fs::read_to_string(store.path()).unwrap();
        assert!(!raw.contains("sk-openai-secret"));
        assert!(!raw.contains("sk-anthropic-secret"));

        let no_intents = BTreeSet::new();
        crate::persist_provider_credential_transaction(dir.path(), &mut config, &no_intents)
            .unwrap();
        assert_eq!(store.revision().unwrap(), revision);
        assert_eq!(
            config
                .providers
                .openai
                .as_ref()
                .unwrap()
                .credential_ref
                .as_ref()
                .unwrap()
                .as_str(),
            "provider.openai.api_key"
        );
    }

    #[test]
    fn stale_replace_is_rejected_without_overwriting_newer_secret() {
        let _key = crate::encryption::set_test_encryption_key([0x32; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("mcp", "github", "token").unwrap();
        store
            .replace(reference.clone(), "newest", CredentialSource::User, 0)
            .unwrap();
        assert!(matches!(
            store.replace(reference.clone(), "stale", CredentialSource::User, 0),
            Err(ConfigStoreError::Conflict {
                expected: 0,
                actual: 1
            })
        ));
        assert_eq!(
            store.resolve(&reference).unwrap().unwrap().expose(),
            "newest"
        );
    }

    #[test]
    fn credential_reference_rejects_paths_and_unbounded_values() {
        assert!(CredentialRef::parse("provider.openai.api_key").is_ok());
        assert!(CredentialRef::parse("../credentials").is_err());
        assert!(CredentialRef::parse("x".repeat(161)).is_err());
        assert!(serde_json::from_str::<CredentialRef>(r#""../credentials""#).is_err());
        assert!(
            serde_json::from_value::<CredentialRef>(serde_json::json!("x".repeat(161))).is_err()
        );
        assert!(
            serde_json::from_value::<crate::OpenAIConfig>(serde_json::json!({
                "credential_ref": "../credentials"
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<crate::ProviderInstanceConfig>(serde_json::json!({
                "provider_type": "openai",
                "credential_ref": "x".repeat(161)
            }))
            .is_err()
        );
    }

    #[test]
    fn external_names_map_to_valid_non_colliding_references() {
        let values = ["a.b", "a/b", "x_612e62", "a b", "你好"];
        let references = values
            .iter()
            .map(|name| credential_ref("mcp", name, "header_Authorization").unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(references.len(), values.len());
        assert!(references
            .iter()
            .all(|reference| CredentialRef::parse(reference.as_str()).is_ok()));
        assert_eq!(
            credential_ref("provider", "openai", "api_key")
                .unwrap()
                .as_str(),
            "provider.openai.api_key"
        );
        let long = credential_ref(
            "mcp",
            &format!("server/{}", "界".repeat(40)),
            &format!("header/{}", "x".repeat(100)),
        )
        .unwrap();
        assert!(long.as_str().len() <= 160);
        assert!(CredentialRef::parse(long.as_str()).is_ok());
    }

    #[test]
    fn replace_rejects_whitespace_and_ui_masks_without_writing() {
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("provider", "openai", "api_key").unwrap();
        for invalid in ["   ", "********", "****...****", "  ****...****  "] {
            assert!(matches!(
                store.replace(reference.clone(), invalid, CredentialSource::User, 0),
                Err(ConfigStoreError::Validation(_))
            ));
        }
        assert!(!store.path().exists());
        assert_eq!(store.revision().unwrap(), 0);
    }

    #[test]
    fn read_health_distinguishes_missing_file_and_backup_recovery() {
        let _key = crate::encryption::set_test_encryption_key([0x33; 32]);
        let dir = TempDir::new().unwrap();
        let store = CredentialStore::open(dir.path());
        let reference = credential_ref("provider", "openai", "api_key").unwrap();
        let (_, missing) = store.status_with_health(&reference).unwrap();
        assert_eq!(missing.revision, 0);
        assert_eq!(missing.status, SectionStatus::Missing);
        assert_eq!(missing.source, SectionSourceKind::Default);

        store
            .replace(reference.clone(), "first", CredentialSource::User, 0)
            .unwrap();
        store
            .replace(reference.clone(), "second", CredentialSource::User, 1)
            .unwrap();
        std::fs::write(store.path(), b"{corrupt").unwrap();
        let (status, recovered) = store.status_with_health(&reference).unwrap();
        assert!(status.configured);
        assert_eq!(recovered.revision, 1);
        assert_eq!(recovered.status, SectionStatus::Degraded);
        assert_eq!(recovered.source, SectionSourceKind::Backup);
        assert_eq!(
            recovered.last_error.as_deref(),
            Some("primary credential document invalid; using last-known-good backup")
        );
    }

    #[test]
    fn degraded_backup_revision_can_repair_replace_and_clear() {
        let _key = crate::encryption::set_test_encryption_key([0x34; 32]);
        let reference = credential_ref("provider", "openai", "api_key").unwrap();

        let replace_dir = TempDir::new().unwrap();
        let replace_store = CredentialStore::open(replace_dir.path());
        replace_store
            .replace(reference.clone(), "first", CredentialSource::User, 0)
            .unwrap();
        replace_store
            .replace(reference.clone(), "second", CredentialSource::User, 1)
            .unwrap();
        std::fs::write(replace_store.path(), b"{corrupt").unwrap();
        let (_, health) = replace_store.status_with_health(&reference).unwrap();
        assert_eq!(health.status, SectionStatus::Degraded);
        assert_eq!(health.revision, 1);
        let (revision, _) = replace_store
            .replace(
                reference.clone(),
                "repaired",
                CredentialSource::User,
                health.revision,
            )
            .unwrap();
        assert_eq!(revision, 3);
        assert_eq!(
            replace_store.resolve(&reference).unwrap().unwrap().expose(),
            "repaired"
        );
        assert!(matches!(
            replace_store.replace(reference.clone(), "stale", CredentialSource::User, 2,),
            Err(ConfigStoreError::Conflict {
                expected: 2,
                actual: 3
            })
        ));
        assert_eq!(
            replace_store.resolve(&reference).unwrap().unwrap().expose(),
            "repaired"
        );

        let clear_dir = TempDir::new().unwrap();
        let clear_store = CredentialStore::open(clear_dir.path());
        clear_store
            .replace(reference.clone(), "first", CredentialSource::User, 0)
            .unwrap();
        clear_store
            .replace(reference.clone(), "second", CredentialSource::User, 1)
            .unwrap();
        std::fs::write(clear_store.path(), b"{corrupt").unwrap();
        let (_, health) = clear_store.status_with_health(&reference).unwrap();
        assert_eq!(health.status, SectionStatus::Degraded);
        assert_eq!(health.revision, 1);
        let (revision, status) = clear_store.clear(&reference, health.revision).unwrap();
        assert_eq!(revision, 3);
        assert!(!status.configured);
        assert!(clear_store.resolve(&reference).unwrap().is_none());
        assert!(matches!(
            clear_store.replace(reference.clone(), "stale", CredentialSource::User, 2,),
            Err(ConfigStoreError::Conflict {
                expected: 2,
                actual: 3
            })
        ));
        assert!(clear_store.resolve(&reference).unwrap().is_none());
    }
}
