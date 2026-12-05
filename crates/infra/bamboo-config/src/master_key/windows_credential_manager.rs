//! Read the selected Windows generic credential and provision reserved keys.

use std::path::Path;

use base64::{engine::general_purpose::STANDARD, Engine};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{read_selection, MasterKey, MasterKeyError, MasterKeyIdentity, MasterKeySource};

#[cfg(windows)]
use keyring_core::{api::CredentialStoreApi, Entry, Error as NativeError};
#[cfg(windows)]
use std::{collections::HashMap, sync::Mutex};
#[cfg(windows)]
use windows_native_keyring_store::Store;

const SERVICE: &str = "io.github.bigduu.bamboo.config-master-key.v1";
const RECORD_PREFIX: &str = "v1:";
const RECORD_BYTES: usize = RECORD_PREFIX.len() + 36 + 1 + 36 + 1 + 44;

#[cfg(windows)]
static NATIVE_OPERATIONS: Mutex<()> = Mutex::new(());

#[cfg(windows)]
pub(super) fn read(identity: &MasterKeyIdentity) -> Result<MasterKey, MasterKeyError> {
    with_entry(identity, |entry, target| {
        read_entry(entry, target, identity)
    })
}

/// Store an explicitly supplied key for a generation already reserved in the
/// directory's pending selection. The configuration transaction lock protects
/// the reservation and the readback. Repeat provisioning with the same key is
/// idempotent.
#[cfg(windows)]
pub fn provision_pending(
    data_dir: impl AsRef<Path>,
    identity: &MasterKeyIdentity,
    key: &MasterKey,
) -> Result<(), MasterKeyError> {
    let data_dir = data_dir.as_ref();
    verify_pending(data_dir, identity)?;
    crate::credential_migration::with_migration_lock(data_dir, || {
        Ok(verify_pending(data_dir, identity).and_then(|()| {
            with_entry(identity, |entry, target| {
                provision_entry(
                    || read_entry(entry, target, identity),
                    || {
                        let record = encode_record(identity, key);
                        entry
                            .set_secret(record.as_bytes())
                            .map_err(map_native_error)
                    },
                    key,
                )
            })
        }))
    })
    .map_err(|_| MasterKeyError::KeyUnavailable)?
}

#[cfg(windows)]
fn with_entry<T>(
    identity: &MasterKeyIdentity,
    operation: impl FnOnce(&Entry, &str) -> Result<T, MasterKeyError>,
) -> Result<T, MasterKeyError> {
    let target = target_name(identity)?;
    let _guard = NATIVE_OPERATIONS
        .lock()
        .map_err(|_| MasterKeyError::KeyUnavailable)?;
    let account = format!("{}/{}", identity.data_dir_id, identity.key_id);
    let modifiers = HashMap::from([("target", target.as_str()), ("persistence", "Local")]);
    let entry = Store::new()
        .and_then(|store| store.build(SERVICE, &account, Some(&modifiers)))
        .map_err(map_native_error)?;
    operation(&entry, &target)
}

#[cfg(windows)]
fn read_entry(
    entry: &Entry,
    target: &str,
    identity: &MasterKeyIdentity,
) -> Result<MasterKey, MasterKeyError> {
    let attributes = entry.get_attributes().map_err(map_native_error)?;
    if attributes.get("target_name").map(String::as_str) != Some(target)
        || attributes.get("persistence").map(String::as_str) != Some("Local")
    {
        return Err(MasterKeyError::InvalidSelection);
    }
    let record = Zeroizing::new(entry.get_secret().map_err(map_native_error)?);
    decode_record(identity, &record)
}

#[cfg(windows)]
fn map_native_error(error: NativeError) -> MasterKeyError {
    use zeroize::Zeroize;

    match error {
        NativeError::NoEntry => MasterKeyError::KeyMissing,
        NativeError::Invalid(..) | NativeError::TooLong(..) | NativeError::Ambiguous(..) => {
            MasterKeyError::InvalidSelection
        }
        NativeError::BadEncoding(mut bytes) | NativeError::BadDataFormat(mut bytes, _) => {
            bytes.zeroize();
            MasterKeyError::InvalidKey
        }
        _ => MasterKeyError::KeyUnavailable,
    }
}

fn verify_pending(data_dir: &Path, identity: &MasterKeyIdentity) -> Result<(), MasterKeyError> {
    let selection = read_selection(data_dir)?;
    if identity.source != MasterKeySource::WindowsCredentialManager
        || selection.source != identity.source
        || selection.data_dir_id != identity.data_dir_id
        || selection.pending_key_id != Some(identity.key_id)
        || selection
            .active_key
            .is_some_and(|active| active.key_id == identity.key_id)
    {
        return Err(MasterKeyError::InvalidSelection);
    }
    Ok(())
}

fn target_name(identity: &MasterKeyIdentity) -> Result<String, MasterKeyError> {
    if identity.source != MasterKeySource::WindowsCredentialManager
        || identity.data_dir_id.is_nil()
        || identity.key_id.is_nil()
    {
        return Err(MasterKeyError::InvalidSelection);
    }
    Ok(format!(
        "{SERVICE}/{}/{}",
        identity.data_dir_id, identity.key_id
    ))
}

fn encode_record(identity: &MasterKeyIdentity, key: &MasterKey) -> Zeroizing<String> {
    let encoded = Zeroizing::new(STANDARD.encode(key.as_ref()));
    Zeroizing::new(format!(
        "{RECORD_PREFIX}{}:{}:{}",
        identity.data_dir_id,
        identity.key_id,
        encoded.as_str()
    ))
}

fn decode_record(identity: &MasterKeyIdentity, record: &[u8]) -> Result<MasterKey, MasterKeyError> {
    if record.len() != RECORD_BYTES {
        return Err(MasterKeyError::InvalidKey);
    }
    let (data_dir_id, tail) = std::str::from_utf8(record)
        .ok()
        .and_then(|value| value.strip_prefix(RECORD_PREFIX))
        .and_then(|value| value.split_once(':'))
        .ok_or(MasterKeyError::InvalidKey)?;
    let (key_id, encoded) = tail.split_once(':').ok_or(MasterKeyError::InvalidKey)?;
    if parse_id(data_dir_id)? != identity.data_dir_id || parse_id(key_id)? != identity.key_id {
        return Err(MasterKeyError::KeyMismatch);
    }
    let mut key = MasterKey::from_bytes([0; 32]);
    let decoded = STANDARD
        .decode_slice(encoded, &mut key.0[..])
        .map_err(|_| MasterKeyError::InvalidKey)?;
    if decoded != key.as_ref().len() {
        return Err(MasterKeyError::InvalidKey);
    }
    Ok(key)
}

fn parse_id(value: &str) -> Result<Uuid, MasterKeyError> {
    let id = Uuid::parse_str(value).map_err(|_| MasterKeyError::InvalidKey)?;
    if id.is_nil() || id.hyphenated().to_string() != value {
        return Err(MasterKeyError::InvalidKey);
    }
    Ok(id)
}

fn provision_entry(
    read: impl Fn() -> Result<MasterKey, MasterKeyError>,
    write: impl FnOnce() -> Result<(), MasterKeyError>,
    key: &MasterKey,
) -> Result<(), MasterKeyError> {
    let verify = |stored: MasterKey| {
        if stored.as_ref() == key.as_ref() {
            Ok(())
        } else {
            Err(MasterKeyError::KeyMismatch)
        }
    };
    match read() {
        Ok(stored) => return verify(stored),
        Err(MasterKeyError::KeyMissing) => {}
        Err(error) => return Err(error),
    }
    let write_result = write();
    match read() {
        Ok(stored) => verify(stored),
        Err(MasterKeyError::KeyMissing) => {
            write_result?;
            Err(MasterKeyError::KeyMissing)
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master_key::{
        MasterKeyGeneration, MasterKeySelection, MASTER_KEY_SELECTION_FILE,
        MASTER_KEY_SELECTION_VERSION,
    };
    use std::cell::RefCell;

    fn identity() -> MasterKeyIdentity {
        MasterKeyIdentity {
            data_dir_id: Uuid::from_u128(0x20262026_9d7e_4090_a1f3_92e6afa2e28b),
            key_id: Uuid::from_u128(0x01e64882_975f_4ce9_9ac0_743ef9f89a1e),
            source: MasterKeySource::WindowsCredentialManager,
        }
    }

    #[test]
    fn windows_target_names_bind_directory_and_generation() {
        let selected = identity();
        let target = target_name(&selected).unwrap();
        assert_eq!(
            target,
            concat!(
                "io.github.bigduu.bamboo.config-master-key.v1/",
                "20262026-9d7e-4090-a1f3-92e6afa2e28b/01e64882-975f-4ce9-9ac0-743ef9f89a1e"
            )
        );
        for changed in [
            MasterKeyIdentity {
                data_dir_id: Uuid::from_u128(42),
                ..selected.clone()
            },
            MasterKeyIdentity {
                key_id: Uuid::from_u128(42),
                ..selected.clone()
            },
        ] {
            assert_ne!(target_name(&changed).unwrap(), target);
        }
        let wrong_source = MasterKeyIdentity {
            source: MasterKeySource::Environment,
            ..selected
        };
        assert_eq!(
            target_name(&wrong_source),
            Err(MasterKeyError::InvalidSelection)
        );
    }

    #[test]
    fn native_record_rejects_malformed_or_foreign_generation_data() {
        let selected = identity();
        let key = MasterKey::from_bytes([0xff; 32]);
        let valid = encode_record(&selected, &key);
        assert_eq!(valid.len(), RECORD_BYTES);
        assert!(valid.ends_with("//////////////////////////////////////////8="));
        let decoded = decode_record(&selected, valid.as_bytes()).unwrap();
        assert!(decoded.as_ref() == key.as_ref());

        let changed_directory = MasterKeyIdentity {
            data_dir_id: Uuid::from_u128(42),
            ..selected.clone()
        };
        let changed_generation = MasterKeyIdentity {
            key_id: Uuid::from_u128(42),
            ..selected.clone()
        };
        for changed in [changed_directory, changed_generation] {
            assert_eq!(
                decode_record(&changed, valid.as_bytes()).unwrap_err(),
                MasterKeyError::KeyMismatch
            );
        }
        let invalid_version = valid.replacen("v1:", "v2:", 1);
        let uppercase_id = valid.replacen("9d7e", "9D7E", 1);
        let bad_base64 = valid.replacen('/', "_", 1);
        for invalid in [
            invalid_version.as_bytes(),
            uppercase_id.as_bytes(),
            bad_base64.as_bytes(),
            &valid.as_bytes()[..RECORD_BYTES - 1],
            &[0xff; RECORD_BYTES],
        ] {
            assert_eq!(
                decode_record(&selected, invalid).unwrap_err(),
                MasterKeyError::InvalidKey
            );
        }
    }

    #[test]
    fn windows_provisioning_requires_the_exact_pending_generation() {
        let selected = identity();
        let dir = tempfile::tempdir().unwrap();
        let descriptor = dir.path().join(MASTER_KEY_SELECTION_FILE);
        let mut selection = MasterKeySelection {
            schema_version: MASTER_KEY_SELECTION_VERSION,
            source: selected.source.clone(),
            data_dir_id: selected.data_dir_id,
            pending_key_id: Some(selected.key_id),
            active_key: None,
        };
        let write = |selection: &MasterKeySelection| {
            std::fs::write(&descriptor, serde_json::to_vec(selection).unwrap()).unwrap();
        };
        write(&selection);
        assert_eq!(verify_pending(dir.path(), &selected), Ok(()));

        selection.pending_key_id = Some(Uuid::from_u128(42));
        write(&selection);
        assert_eq!(
            verify_pending(dir.path(), &selected),
            Err(MasterKeyError::InvalidSelection)
        );

        selection.pending_key_id = Some(selected.key_id);
        selection.active_key = Some(MasterKeyGeneration {
            key_id: selected.key_id,
            confirmation: String::from("synthetic-active-generation"),
        });
        write(&selection);
        assert_eq!(
            verify_pending(dir.path(), &selected),
            Err(MasterKeyError::InvalidSelection)
        );
    }

    #[test]
    fn windows_provisioning_resolves_an_uncertain_write_by_readback() {
        let expected = MasterKey::from_bytes([0x61; 32]);
        let original = RefCell::new(None::<MasterKey>);
        let read = || original.borrow().clone().ok_or(MasterKeyError::KeyMissing);
        assert_eq!(
            provision_entry(
                read,
                || {
                    original.replace(Some(expected.clone()));
                    Err(MasterKeyError::KeyUnavailable)
                },
                &expected,
            ),
            Ok(())
        );
        assert_eq!(
            provision_entry(
                read,
                || panic!("an existing key must be retained"),
                &expected
            ),
            Ok(())
        );
        assert_eq!(
            provision_entry(
                read,
                || panic!("an existing generation must not be replaced"),
                &MasterKey::from_bytes([0x62; 32]),
            ),
            Err(MasterKeyError::KeyMismatch)
        );
        assert_eq!(
            provision_entry(
                || Err(MasterKeyError::KeyUnavailable),
                || panic!("a profile failure must not trigger a write"),
                &expected,
            ),
            Err(MasterKeyError::KeyUnavailable)
        );
        assert_eq!(
            provision_entry(
                || Err(MasterKeyError::KeyMissing),
                || Err(MasterKeyError::KeyUnavailable),
                &expected,
            ),
            Err(MasterKeyError::KeyUnavailable)
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_native_failures_expose_only_closed_categories() {
        assert_eq!(
            map_native_error(NativeError::NoEntry),
            MasterKeyError::KeyMissing
        );
        assert_eq!(
            map_native_error(NativeError::NoStorageAccess(Box::new(
                std::io::Error::other("synthetic profile failure"),
            ))),
            MasterKeyError::KeyUnavailable
        );
        assert_eq!(
            map_native_error(NativeError::BadEncoding(vec![0xff; 32])),
            MasterKeyError::InvalidKey
        );
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "requires the Windows diagnostic's disposable logon and credential identity"]
    fn native_disposable_windows_credential_probe() {
        use crate::master_key::MasterKeyResolver;

        let phase = std::env::var("BAMBOO_WINDOWS_KEY_PROBE").unwrap();
        let identity = MasterKeyIdentity {
            data_dir_id: std::env::var("BAMBOO_WINDOWS_KEY_PROBE_DIRECTORY")
                .unwrap()
                .parse()
                .unwrap(),
            key_id: std::env::var("BAMBOO_WINDOWS_KEY_PROBE_GENERATION")
                .unwrap()
                .parse()
                .unwrap(),
            source: MasterKeySource::WindowsCredentialManager,
        };
        assert_eq!(identity.data_dir_id.get_version_num(), 4);
        assert_eq!(identity.key_id.get_version_num(), 4);
        let key = MasterKey::from_bytes([0x5d; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        let descriptor = data_dir.join(MASTER_KEY_SELECTION_FILE);
        write_probe_selection(data_dir, &identity, &key, false);

        match phase.as_str() {
            "install" => {
                assert_eq!(
                    MasterKeyResolver::open(data_dir).unwrap_err(),
                    MasterKeyError::KeyMissing
                );
                assert_eq!(
                    provision_pending(data_dir, &identity, &key),
                    Err(MasterKeyError::InvalidSelection)
                );
                write_probe_selection(data_dir, &identity, &key, true);
                std::thread::scope(|scope| {
                    let writes: Vec<_> = (0..4)
                        .map(|_| scope.spawn(|| provision_pending(data_dir, &identity, &key)))
                        .collect();
                    for write in writes {
                        assert_eq!(write.join().unwrap(), Ok(()));
                    }
                });
                assert_eq!(
                    provision_pending(data_dir, &identity, &MasterKey::from_bytes([0x5e; 32])),
                    Err(MasterKeyError::KeyMismatch)
                );
                write_probe_selection(data_dir, &identity, &key, false);
                let opened = MasterKeyResolver::open(data_dir).unwrap();
                assert_eq!(opened.identity(), &identity);
                assert!(opened.key().as_ref() == key.as_ref());
                verify_session_entry_is_rejected(data_dir, &identity, &key);
            }
            "read" => {
                let opened = MasterKeyResolver::open(data_dir).unwrap();
                assert_eq!(opened.identity(), &identity);
                assert!(opened.key().as_ref() == key.as_ref());
            }
            "missing" => {
                let original = std::fs::read(&descriptor).unwrap();
                assert_eq!(
                    MasterKeyResolver::open(data_dir).unwrap_err(),
                    MasterKeyError::KeyMissing
                );
                assert_eq!(std::fs::read(&descriptor).unwrap(), original);
            }
            "delete" => {
                with_entry(&identity, |entry, target| {
                    match read_entry(entry, target, &identity) {
                        Ok(stored) if stored.as_ref() == key.as_ref() => {
                            entry.delete_credential().map_err(map_native_error)
                        }
                        Ok(_) => Err(MasterKeyError::KeyMismatch),
                        Err(MasterKeyError::KeyMissing) => Ok(()),
                        Err(error) => Err(error),
                    }
                })
                .unwrap();
                assert_eq!(read(&identity).unwrap_err(), MasterKeyError::KeyMissing);
            }
            _ => panic!("unknown Windows credential probe phase"),
        }
        println!("Windows master-key probe {phase} passed");
    }

    #[cfg(windows)]
    fn verify_session_entry_is_rejected(
        data_dir: &Path,
        selected: &MasterKeyIdentity,
        key: &MasterKey,
    ) {
        let identity = MasterKeyIdentity {
            key_id: Uuid::new_v4(),
            ..selected.clone()
        };
        let target = target_name(&identity).unwrap();
        let modifiers = HashMap::from([("target", target.as_str()), ("persistence", "Session")]);
        let entry = Store::new()
            .and_then(|store| store.build(SERVICE, "disposable-session-control", Some(&modifiers)))
            .unwrap();
        assert!(matches!(entry.get_attributes(), Err(NativeError::NoEntry)));
        entry
            .set_secret(encode_record(&identity, key).as_bytes())
            .unwrap();
        let read_result = read(&identity);
        write_probe_selection(data_dir, &identity, key, true);
        let provision_result = provision_pending(data_dir, &identity, key);
        let persisted = entry.get_attributes();
        entry.delete_credential().unwrap();

        assert_eq!(read_result.unwrap_err(), MasterKeyError::InvalidSelection);
        assert_eq!(provision_result, Err(MasterKeyError::InvalidSelection));
        assert_eq!(persisted.unwrap()["persistence"], "Session");
    }

    #[cfg(windows)]
    fn write_probe_selection(
        data_dir: &Path,
        identity: &MasterKeyIdentity,
        key: &MasterKey,
        pending: bool,
    ) {
        use super::super::{confirmation_aad, CONFIRMATION_VALUE};
        use aes_gcm::{
            aead::{Aead, KeyInit, Payload},
            Aes256Gcm, Nonce,
        };
        use rand::RngExt;

        let active_key = (!pending).then(|| {
            let mut nonce = [0; 12];
            rand::rng().fill(&mut nonce);
            let cipher = Aes256Gcm::new_from_slice(key.as_ref()).unwrap();
            let sealed = cipher
                .encrypt(
                    &Nonce::from(nonce),
                    Payload {
                        msg: CONFIRMATION_VALUE,
                        aad: &confirmation_aad(identity),
                    },
                )
                .unwrap();
            MasterKeyGeneration {
                key_id: identity.key_id,
                confirmation: format!("{}:{}", hex::encode(nonce), hex::encode(sealed)),
            }
        });
        let selection = MasterKeySelection {
            schema_version: MASTER_KEY_SELECTION_VERSION,
            data_dir_id: identity.data_dir_id,
            source: identity.source.clone(),
            active_key,
            pending_key_id: pending.then_some(identity.key_id),
        };
        std::fs::write(
            data_dir.join(MASTER_KEY_SELECTION_FILE),
            serde_json::to_vec(&selection).unwrap(),
        )
        .unwrap();
    }
}
