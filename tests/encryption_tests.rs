//! Comprehensive tests for encryption module
//!
//! Tests cover:
//! - Encryption/decryption round trips
//! - Key derivation
//! - Error handling
//! - Edge cases (empty strings, unicode, large data)

use bamboo_config::encryption;
use bamboo_config::master_key::MasterKeyError;
use std::ffi::OsString;
use std::sync::{Mutex, OnceLock};
use tempfile::TempDir;

struct EnvVarGuard {
    key: &'static str,
    previous: Option<OsString>,
}

impl EnvVarGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let previous = std::env::var_os(key);
        std::env::set_var(key, value);
        Self { key, previous }
    }

    fn unset(key: &'static str) -> Self {
        let previous = std::env::var_os(key);
        std::env::remove_var(key);
        Self { key, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => std::env::set_var(self.key, value),
            None => std::env::remove_var(self.key),
        }
    }
}

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

#[test]
fn text_round_trips() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");
    for (case, plaintext) in [
        ("simple_string", "Hello, World!"),
        ("empty_string", ""),
        ("unicode", "你好世界 🌍 مرحبا العالم"),
        ("special_characters", "Special chars: \n\t\r\\\"'@#$%^&*()"),
        (
            "multiline",
            r#"Line 1
Line 2
Line 3

Line 5 with blank line above"#,
        ),
        (
            "json_data",
            r#"{"name":"test","value":123,"nested":{"key":"value"}}"#,
        ),
        (
            "base64_data",
            "SGVsbG8gV29ybGQhIFRoaXMgaXMgYSBiYXNlNjQgZW5jb2RlZCBzdHJpbmcu",
        ),
    ] {
        let encrypted = encryption::encrypt(plaintext).unwrap();
        assert_eq!(
            encryption::decrypt(&encrypted).unwrap(),
            plaintext,
            "{case}"
        );
    }
}

#[test]
fn test_encrypt_decrypt_large_data() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    // 1MB of data
    let plaintext = "x".repeat(1024 * 1024);
    let encrypted = encryption::encrypt(&plaintext).unwrap();
    let decrypted = encryption::decrypt(&encrypted).unwrap();

    assert_eq!(plaintext, decrypted);
}

#[test]
fn invalid_envelope_rejects_wrong_part_count() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");
    for input in ["invalidhexstring", "part1:part2:part3"] {
        let error = encryption::decrypt(input).unwrap_err();
        assert!(
            error.to_string().contains("Invalid encrypted format"),
            "{input}"
        );
    }
}

#[test]
fn test_decrypt_invalid_nonce_hex() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    let result = encryption::decrypt("invalid_hex:validhex1234567890");
    assert!(result.is_err());
}

#[test]
fn test_decrypt_invalid_ciphertext_hex() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    let result = encryption::decrypt("0123456789abcdef0123456789abcdef:invalid_hex");
    assert!(result.is_err());
}

#[test]
fn test_decrypt_wrong_nonce_length() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    // Nonce should be 12 bytes (24 hex chars), this is only 10 bytes
    let result = encryption::decrypt("0123456789abcdef0123:0123456789abcdef");
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("Invalid nonce length"));
}

#[test]
fn test_encrypt_produces_different_ciphertext() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    let plaintext = "Same plaintext";
    let encrypted1 = encryption::encrypt(plaintext).unwrap();
    let encrypted2 = encryption::encrypt(plaintext).unwrap();

    // Different nonces should produce different ciphertext
    assert_ne!(encrypted1, encrypted2);

    // But both should decrypt to the same plaintext
    assert_eq!(plaintext, encryption::decrypt(&encrypted1).unwrap());
    assert_eq!(plaintext, encryption::decrypt(&encrypted2).unwrap());
}

#[test]
fn test_encryption_format_structure() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    let plaintext = "Test";
    let encrypted = encryption::encrypt(plaintext).unwrap();

    // Should have format: nonce_hex:ciphertext_hex
    let parts: Vec<&str> = encrypted.split(':').collect();
    assert_eq!(parts.len(), 2);

    // Nonce should be 12 bytes = 24 hex characters
    assert_eq!(parts[0].len(), 24);

    // Ciphertext length varies, but should be non-empty
    assert!(!parts[1].is_empty());
}

#[test]
fn invalid_environment_key_is_rejected() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    for value in [
        "abcd",
        "not_valid_hex_12345678901234567890123456789012",
        &"z".repeat(64),
    ] {
        let _key = EnvVarGuard::set("BAMBOO_CONFIG_ENCRYPTION_KEY", value);
        assert_eq!(
            encryption::get_encryption_key().unwrap_err(),
            MasterKeyError::InvalidKey
        );
    }
}

#[test]
fn test_encryption_key_caching() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    // A test key represents the runtime's already resolved key.
    let initial_key = [17u8; 32];
    let guard = encryption::set_test_encryption_key(initial_key);
    let key1 = encryption::get_encryption_key().unwrap();

    let _override = EnvVarGuard::set(
        "BAMBOO_CONFIG_ENCRYPTION_KEY",
        "2222222222222222222222222222222222222222222222222222222222222222",
    );
    let key2 = encryption::get_encryption_key().unwrap();

    assert!(key1.as_ref() == key2.as_ref());
    assert!(key1.as_ref() == initial_key);
    drop(guard);
}

#[test]
fn test_key_persistence_in_temp_dir() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env_key = EnvVarGuard::unset("BAMBOO_CONFIG_ENCRYPTION_KEY");

    let dir = TempDir::new().expect("tempdir");
    let _data_dir = EnvVarGuard::set("BAMBOO_DATA_DIR", dir.path().to_str().unwrap());

    // First call creates the key
    let key1 = encryption::get_encryption_key().unwrap();
    assert_eq!(key1.as_ref().len(), 32);

    assert!(dir.path().join(".bamboo_encryption_key").is_file());

    // Second call should load from file
    let key2 = encryption::get_encryption_key().unwrap();
    assert!(key1.as_ref() == key2.as_ref());
}
