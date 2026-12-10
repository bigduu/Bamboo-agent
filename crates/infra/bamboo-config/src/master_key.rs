use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;
use zeroize::Zeroizing;

#[cfg(target_os = "linux")]
mod linux_secret_service;
#[cfg(all(test, target_os = "macos"))]
mod macos_keychain_probe;
#[cfg(any(target_os = "linux", windows, test))]
mod native_record;
#[cfg(any(windows, test))]
pub mod windows_credential_manager;

pub const MASTER_KEY_SELECTION_FILE: &str = "config-master-key.json";
pub const MASTER_KEY_SELECTION_VERSION: u32 = 1;
pub(crate) const KEY_ENV_VAR: &str = "BAMBOO_CONFIG_ENCRYPTION_KEY";
const MAX_SELECTION_BYTES: usize = 16 * 1024;
const CONFIRMATION_PURPOSE: &[u8] = b"io.github.bigduu.bamboo.config-master-key.confirmation.v1";
const CONFIRMATION_VALUE: &[u8] = b"Bamboo configuration master key";

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum MasterKeyError {
    #[error("configuration key is unavailable")]
    KeyUnavailable,
    #[error("configuration key is locked")]
    KeyLocked,
    #[error("access to the configuration key was denied")]
    KeyAccessDenied,
    #[error("the selected configuration key collection is missing")]
    CollectionMissing,
    #[error("configuration key is missing")]
    KeyMissing,
    #[error("the selected configuration key has multiple matching records")]
    AmbiguousKey,
    #[error("configuration key has an invalid encoding")]
    InvalidKey,
    #[error("configuration key selection is invalid")]
    InvalidSelection,
    #[error("configuration key does not match the selected generation")]
    KeyMismatch,
}

impl MasterKeyError {
    pub fn code(self) -> &'static str {
        match self {
            Self::KeyUnavailable => "key_source_unavailable",
            Self::KeyLocked => "key_source_locked",
            Self::KeyAccessDenied => "key_access_denied",
            Self::CollectionMissing => "key_collection_not_found",
            Self::KeyMissing => "key_not_found",
            Self::AmbiguousKey => "ambiguous_key",
            Self::InvalidKey => "invalid_key",
            Self::InvalidSelection => "invalid_key_selection",
            Self::KeyMismatch => "key_mismatch",
        }
    }
}

#[derive(Clone)]
pub struct MasterKey(Zeroizing<[u8; 32]>);

impl MasterKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    pub(crate) fn from_hex(encoded: &str) -> Result<Self, MasterKeyError> {
        let mut key = Self::from_bytes([0; 32]);
        hex::decode_to_slice(encoded, &mut key.0[..]).map_err(|_| MasterKeyError::InvalidKey)?;
        Ok(key)
    }
}

impl AsRef<[u8]> for MasterKey {
    fn as_ref(&self) -> &[u8] {
        &self.0[..]
    }
}

impl fmt::Debug for MasterKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MasterKey([REDACTED])")
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MasterKeySource {
    Environment,
    MacosKeychain,
    WindowsCredentialManager,
    LinuxSecretService { collection: String },
}

/// Persisted selection metadata. The active generation becomes usable after its
/// source key authenticates the confirmation for this directory and generation.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MasterKeySelection {
    pub schema_version: u32,
    pub data_dir_id: Uuid,
    pub source: MasterKeySource,
    pub active_key: Option<MasterKeyGeneration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_key_id: Option<Uuid>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MasterKeyGeneration {
    pub key_id: Uuid,
    pub confirmation: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MasterKeyIdentity {
    pub data_dir_id: Uuid,
    pub key_id: Uuid,
    pub source: MasterKeySource,
}

/// An opened directory's resolved key. A runtime holds this value for its
/// selected generation and opens a new one when it explicitly changes source.
#[derive(Debug)]
pub struct MasterKeyResolver {
    identity: MasterKeyIdentity,
    key: MasterKey,
}

impl MasterKeyResolver {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, MasterKeyError> {
        Self::open_with_native_source(data_dir, |identity| {
            #[cfg(windows)]
            if identity.source == MasterKeySource::WindowsCredentialManager {
                return windows_credential_manager::read(identity);
            }
            #[cfg(target_os = "linux")]
            if let MasterKeySource::LinuxSecretService { collection } = &identity.source {
                return linux_secret_service::read(collection, identity);
            }
            let _ = identity;
            Err(MasterKeyError::KeyUnavailable)
        })
    }

    /// Native adapters must resolve the supplied identity from its named store.
    /// The resolver verifies the returned key before retaining it.
    pub fn open_with_native_source(
        data_dir: impl AsRef<Path>,
        read_native: impl FnOnce(&MasterKeyIdentity) -> Result<MasterKey, MasterKeyError>,
    ) -> Result<Self, MasterKeyError> {
        let selection = read_selection(data_dir.as_ref())?;
        let active = selection.active_key.ok_or(MasterKeyError::KeyMissing)?;
        let identity = MasterKeyIdentity {
            data_dir_id: selection.data_dir_id,
            key_id: active.key_id,
            source: selection.source,
        };
        let key = match identity.source {
            MasterKeySource::Environment => {
                read_environment_key()?.ok_or(MasterKeyError::KeyMissing)?
            }
            _ => read_native(&identity)?,
        };
        verify_confirmation(&identity, &key, &active.confirmation)?;
        Ok(Self { identity, key })
    }

    pub fn identity(&self) -> &MasterKeyIdentity {
        &self.identity
    }

    pub fn key(&self) -> &MasterKey {
        &self.key
    }
}

pub(crate) fn read_environment_key() -> Result<Option<MasterKey>, MasterKeyError> {
    std::env::var_os(KEY_ENV_VAR)
        .map(|raw| {
            let encoded =
                Zeroizing::new(raw.into_string().map_err(|_| MasterKeyError::InvalidKey)?);
            MasterKey::from_hex(&encoded)
        })
        .transpose()
}

fn read_selection(data_dir: &Path) -> Result<MasterKeySelection, MasterKeyError> {
    let file = File::open(data_dir.join(MASTER_KEY_SELECTION_FILE)).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            MasterKeyError::KeyMissing
        } else {
            MasterKeyError::KeyUnavailable
        }
    })?;
    let mut bytes = Vec::new();
    file.take((MAX_SELECTION_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| MasterKeyError::KeyUnavailable)?;
    if bytes.len() > MAX_SELECTION_BYTES {
        return Err(MasterKeyError::InvalidSelection);
    }
    let selection: MasterKeySelection =
        serde_json::from_slice(&bytes).map_err(|_| MasterKeyError::InvalidSelection)?;
    if selection.schema_version != MASTER_KEY_SELECTION_VERSION
        || selection.data_dir_id.is_nil()
        || selection
            .active_key
            .as_ref()
            .is_some_and(|active| active.key_id.is_nil())
        || selection
            .pending_key_id
            .is_some_and(|key_id| key_id.is_nil())
        || matches!(&selection.source, MasterKeySource::LinuxSecretService { collection } if collection.trim().is_empty())
    {
        return Err(MasterKeyError::InvalidSelection);
    }
    Ok(selection)
}

fn confirmation_aad(identity: &MasterKeyIdentity) -> Vec<u8> {
    let mut aad = Vec::from(CONFIRMATION_PURPOSE);
    aad.extend_from_slice(identity.data_dir_id.as_bytes());
    aad.extend_from_slice(identity.key_id.as_bytes());
    aad
}

fn verify_confirmation(
    identity: &MasterKeyIdentity,
    key: &MasterKey,
    confirmation: &str,
) -> Result<(), MasterKeyError> {
    let (nonce, ciphertext) = confirmation
        .split_once(':')
        .ok_or(MasterKeyError::InvalidSelection)?;
    let mut nonce_bytes = [0; 12];
    let mut ciphertext_bytes = [0; CONFIRMATION_VALUE.len() + 16];
    hex::decode_to_slice(nonce, &mut nonce_bytes).map_err(|_| MasterKeyError::InvalidSelection)?;
    hex::decode_to_slice(ciphertext, &mut ciphertext_bytes)
        .map_err(|_| MasterKeyError::InvalidSelection)?;
    let cipher = Aes256Gcm::new_from_slice(key.as_ref()).map_err(|_| MasterKeyError::InvalidKey)?;
    let payload = Payload {
        msg: &ciphertext_bytes,
        aad: &confirmation_aad(identity),
    };
    let plaintext = cipher
        .decrypt(&Nonce::from(nonce_bytes), payload)
        .map_err(|_| MasterKeyError::KeyMismatch)?;
    if plaintext == CONFIRMATION_VALUE {
        Ok(())
    } else {
        Err(MasterKeyError::KeyMismatch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::RngExt;
    use std::ffi::OsString;

    struct RestoreEnvironmentKey(Option<OsString>);

    impl Drop for RestoreEnvironmentKey {
        fn drop(&mut self) {
            match self.0.take() {
                Some(value) => std::env::set_var(KEY_ENV_VAR, value),
                None => std::env::remove_var(KEY_ENV_VAR),
            }
        }
    }

    fn write_selection(data_dir: &Path, selection: &MasterKeySelection) {
        std::fs::write(
            data_dir.join(MASTER_KEY_SELECTION_FILE),
            serde_json::to_vec(selection).unwrap(),
        )
        .unwrap();
    }

    pub(super) fn selected_directory(
        source: MasterKeySource,
        key: &MasterKey,
    ) -> (tempfile::TempDir, MasterKeyIdentity) {
        let data_dir = tempfile::tempdir().unwrap();
        let identity = MasterKeyIdentity {
            data_dir_id: Uuid::new_v4(),
            key_id: Uuid::new_v4(),
            source,
        };
        write_confirmed_selection(data_dir.path(), &identity, key);
        (data_dir, identity)
    }

    pub(super) fn write_confirmed_selection(
        data_dir: &Path,
        identity: &MasterKeyIdentity,
        key: &MasterKey,
    ) {
        let mut nonce = [0; 12];
        rand::rng().fill(&mut nonce);
        let cipher = Aes256Gcm::new_from_slice(key.as_ref()).unwrap();
        let ciphertext = cipher
            .encrypt(
                &Nonce::from(nonce),
                Payload {
                    msg: CONFIRMATION_VALUE,
                    aad: &confirmation_aad(identity),
                },
            )
            .unwrap();
        write_selection(
            data_dir,
            &MasterKeySelection {
                schema_version: MASTER_KEY_SELECTION_VERSION,
                data_dir_id: identity.data_dir_id,
                source: identity.source.clone(),
                active_key: Some(MasterKeyGeneration {
                    key_id: identity.key_id,
                    confirmation: format!("{}:{}", hex::encode(nonce), hex::encode(ciphertext)),
                }),
                pending_key_id: None,
            },
        );
    }

    #[test]
    fn environment_resolver_retains_the_verified_key_and_reopen_checks_it() {
        let _env_lock = crate::test_support::env_cache_lock_acquire();
        let _restore_environment = RestoreEnvironmentKey(std::env::var_os(KEY_ENV_VAR));
        let key = MasterKey::from_bytes([31; 32]);
        let (directory, identity) = selected_directory(MasterKeySource::Environment, &key);
        let original_descriptor =
            std::fs::read(directory.path().join(MASTER_KEY_SELECTION_FILE)).unwrap();
        std::env::set_var(KEY_ENV_VAR, hex::encode(key.as_ref()));
        let opened = MasterKeyResolver::open(directory.path()).unwrap();
        assert_eq!(opened.identity(), &identity);
        assert_eq!(format!("{:?}", opened.key()), "MasterKey([REDACTED])");

        std::env::set_var(KEY_ENV_VAR, hex::encode([72; 32]));
        assert!(opened.key().as_ref() == key.as_ref());
        assert_eq!(
            MasterKeyResolver::open(directory.path()).unwrap_err(),
            MasterKeyError::KeyMismatch
        );

        std::env::set_var(KEY_ENV_VAR, "invalid-synthetic-key");
        assert_eq!(
            MasterKeyResolver::open(directory.path()).unwrap_err(),
            MasterKeyError::InvalidKey
        );
        std::env::remove_var(KEY_ENV_VAR);
        assert_eq!(
            MasterKeyResolver::open(directory.path()).unwrap_err(),
            MasterKeyError::KeyMissing
        );

        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
        assert_eq!(
            std::fs::read(directory.path().join(MASTER_KEY_SELECTION_FILE)).unwrap(),
            original_descriptor
        );
    }

    #[test]
    fn native_sources_receive_only_the_saved_identity_and_preserve_error_categories() {
        let source = MasterKeySource::LinuxSecretService {
            collection: "fixture".into(),
        };
        let first_key = MasterKey::from_bytes([14; 32]);
        let second_key = MasterKey::from_bytes([26; 32]);
        let (first, first_identity) = selected_directory(source.clone(), &first_key);
        let (second, second_identity) = selected_directory(source, &second_key);

        let first = MasterKeyResolver::open_with_native_source(first.path(), |identity| {
            assert_eq!(identity, &first_identity);
            Ok(first_key.clone())
        })
        .unwrap();
        let second_opened = MasterKeyResolver::open_with_native_source(second.path(), |identity| {
            assert_eq!(identity, &second_identity);
            Ok(second_key.clone())
        })
        .unwrap();
        assert!(first.key().as_ref() == first_key.as_ref());
        assert!(second_opened.key().as_ref() == second_key.as_ref());
        assert_ne!(first.identity(), second_opened.identity());

        for expected in [
            MasterKeyError::KeyLocked,
            MasterKeyError::KeyAccessDenied,
            MasterKeyError::CollectionMissing,
            MasterKeyError::KeyMissing,
            MasterKeyError::AmbiguousKey,
            MasterKeyError::KeyUnavailable,
        ] {
            let error = MasterKeyResolver::open_with_native_source(second.path(), |identity| {
                assert_eq!(identity, &second_identity);
                Err(expected)
            })
            .unwrap_err();
            assert_eq!(error, expected);
        }
        #[cfg(not(target_os = "linux"))]
        assert_eq!(
            MasterKeyResolver::open(second.path()).unwrap_err(),
            MasterKeyError::KeyUnavailable
        );
        assert_eq!(std::fs::read_dir(second.path()).unwrap().count(), 1);
    }

    #[test]
    fn selected_key_confirmation_binds_directory_and_generation() {
        let key = MasterKey::from_bytes([53; 32]);
        let (directory, original) = selected_directory(MasterKeySource::MacosKeychain, &key);
        let mut selection = read_selection(directory.path()).unwrap();
        selection.data_dir_id = Uuid::new_v4();
        write_selection(directory.path(), &selection);
        assert_eq!(
            MasterKeyResolver::open_with_native_source(directory.path(), |_| Ok(key.clone()))
                .unwrap_err(),
            MasterKeyError::KeyMismatch,
        );
        selection.data_dir_id = original.data_dir_id;
        selection.active_key.as_mut().unwrap().key_id = Uuid::new_v4();
        write_selection(directory.path(), &selection);
        assert_eq!(
            MasterKeyResolver::open_with_native_source(directory.path(), |_| Ok(key.clone()))
                .unwrap_err(),
            MasterKeyError::KeyMismatch,
        );

        selection.active_key = None;
        selection.pending_key_id = Some(original.key_id);
        write_selection(directory.path(), &selection);
        assert_eq!(
            MasterKeyResolver::open_with_native_source(directory.path(), |_| panic!(
                "pending selection requested a key"
            ))
            .unwrap_err(),
            MasterKeyError::KeyMissing,
        );
    }
}
