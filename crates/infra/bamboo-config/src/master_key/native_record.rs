use base64::{engine::general_purpose::STANDARD, Engine};
use uuid::Uuid;
#[cfg(any(windows, test))]
use zeroize::Zeroizing;

use super::{MasterKey, MasterKeyError, MasterKeyIdentity};

pub(super) const SERVICE: &str = "io.github.bigduu.bamboo.config-master-key.v1";
const RECORD_PREFIX: &str = "v1:";
pub(super) const RECORD_BYTES: usize = RECORD_PREFIX.len() + 36 + 1 + 36 + 1 + 44;

pub(super) fn account(identity: &MasterKeyIdentity) -> String {
    format!("{}/{}", identity.data_dir_id, identity.key_id)
}

#[cfg(any(windows, test))]
pub(super) fn encode(identity: &MasterKeyIdentity, key: &MasterKey) -> Zeroizing<String> {
    let encoded = Zeroizing::new(STANDARD.encode(key.as_ref()));
    Zeroizing::new(format!(
        "{RECORD_PREFIX}{}:{}:{}",
        identity.data_dir_id,
        identity.key_id,
        encoded.as_str()
    ))
}

pub(super) fn decode(
    identity: &MasterKeyIdentity,
    record: &[u8],
) -> Result<MasterKey, MasterKeyError> {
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
