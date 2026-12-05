use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes256Gcm, Nonce,
};
use anyhow::{anyhow, Result};
use rand::RngExt;
use sha2::{Digest, Sha256};
use std::io::ErrorKind;
use std::path::Path;
use std::process::Command;
use zeroize::Zeroizing;

use crate::config_store::AtomicFileStore;
use crate::master_key::{read_environment_key, MasterKey, MasterKeyError};

#[cfg(test)]
use crate::master_key::KEY_ENV_VAR;
#[cfg(not(any(test, feature = "test-utils")))]
use std::{collections::BTreeMap, path::PathBuf, sync::Mutex};

/// Hide console window on Windows. No-op on non-Windows.
fn hide_window_for_std_command(command: &mut Command) {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x08000000); // CREATE_NO_WINDOW
    }
    let _ = command;
}

/// Trace a command invocation. No-op in this crate.
fn trace_windows_command<S: AsRef<str>, I: IntoIterator<Item = S>>(
    _scope: &str,
    _program: &str,
    _args: I,
) {
    // No-op
}

const KEY_DERIVATION_CONTEXT: &[u8] = b"bamboo-config-encryption-v1";
const KEY_FILE_NAME: &str = ".bamboo_encryption_key";

#[cfg(any(test, feature = "test-utils"))]
use std::cell::RefCell;

#[cfg(not(any(test, feature = "test-utils")))]
static LEGACY_KEYS: Mutex<BTreeMap<PathBuf, MasterKey>> = Mutex::new(BTreeMap::new());

// Test-only override to avoid mutating process-wide environment variables (which
// is not thread-safe under concurrent test execution). Thread-local to prevent
// cross-test interference under `cargo test` parallelism.
#[cfg(any(test, feature = "test-utils"))]
thread_local! {
    static TEST_KEY_OVERRIDE: RefCell<Option<Result<MasterKey, MasterKeyError>>> = const { RefCell::new(None) };
}

/// Get the key for the existing ciphertext format in the active data directory.
/// An explicit environment key or existing key file must decode successfully.
/// Unconfigured installations use the legacy bootstrap and persist its result.
pub fn get_encryption_key() -> Result<MasterKey, MasterKeyError> {
    let data_dir = crate::paths::bamboo_dir();
    #[cfg(not(any(test, feature = "test-utils")))]
    {
        let directory = legacy_cache_path(&data_dir);
        let mut keys = LEGACY_KEYS
            .lock()
            .map_err(|_| MasterKeyError::KeyUnavailable)?;
        if let Some(key) = keys.get(&directory) {
            return Ok(key.clone());
        }
        let key = resolve_legacy_key(&directory)?;
        keys.insert(legacy_cache_path(&directory), key.clone());
        Ok(key)
    }

    #[cfg(any(test, feature = "test-utils"))]
    {
        if let Some(result) = TEST_KEY_OVERRIDE.with(|cell| cell.borrow().clone()) {
            return result;
        }
        resolve_legacy_key(&data_dir)
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
fn legacy_cache_path(directory: &Path) -> PathBuf {
    directory
        .canonicalize()
        .or_else(|_| std::path::absolute(directory))
        .unwrap_or_else(|_| directory.to_path_buf())
}

fn resolve_legacy_key(data_dir: &Path) -> Result<MasterKey, MasterKeyError> {
    if let Some(key) = read_environment_key()? {
        return Ok(key);
    }

    let key_path = data_dir.join(KEY_FILE_NAME);
    if let Some(key) = read_key_file(&key_path)? {
        return Ok(key);
    }

    let key = machine_identifier().map_or_else(
        || {
            let mut bytes = Zeroizing::new([0; 32]);
            rand::rng().fill(&mut bytes[..]);
            MasterKey::from_bytes(*bytes)
        },
        |machine_id| derive_key(machine_id.as_bytes()),
    );
    let encoded = Zeroizing::new(hex::encode(key.as_ref()));
    // Use the existing sensitive writer. Another process may have published a
    // key since the first read; in that case, resolve the winning key.
    let installed = AtomicFileStore::new(&key_path)
        .sensitive(true)
        .write_bytes_if_state(None, encoded.as_bytes())
        .map_err(|_| MasterKeyError::KeyUnavailable)?;
    if installed {
        Ok(key)
    } else {
        read_key_file(&key_path)?.ok_or(MasterKeyError::KeyMissing)
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub struct TestKeyGuard {
    previous: Option<Result<MasterKey, MasterKeyError>>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for TestKeyGuard {
    fn drop(&mut self) {
        TEST_KEY_OVERRIDE.with(|cell| {
            *cell.borrow_mut() = self.previous.take();
        });
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn set_test_encryption_key(key: [u8; 32]) -> TestKeyGuard {
    set_test_encryption_key_result(Ok(MasterKey::from_bytes(key)))
}

#[cfg(any(test, feature = "test-utils"))]
pub fn set_test_encryption_key_error(error: MasterKeyError) -> TestKeyGuard {
    set_test_encryption_key_result(Err(error))
}

#[cfg(any(test, feature = "test-utils"))]
fn set_test_encryption_key_result(result: Result<MasterKey, MasterKeyError>) -> TestKeyGuard {
    let previous = TEST_KEY_OVERRIDE.with(|cell| cell.replace(Some(result)));
    TestKeyGuard { previous }
}

fn derive_key(material: &[u8]) -> MasterKey {
    let mut hasher = Sha256::new();
    hasher.update(KEY_DERIVATION_CONTEXT);
    hasher.update(material);
    MasterKey::from_bytes(hasher.finalize().into())
}

fn read_key_file(path: &Path) -> Result<Option<MasterKey>, MasterKeyError> {
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => Zeroizing::new(raw),
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) if error.kind() == ErrorKind::InvalidData => {
            return Err(MasterKeyError::InvalidKey)
        }
        Err(_) => return Err(MasterKeyError::KeyUnavailable),
    };
    MasterKey::from_hex(raw.trim()).map(Some)
}

fn machine_identifier() -> Option<String> {
    read_machine_id().or_else(derived_fallback_identifier)
}

fn read_machine_id() -> Option<String> {
    for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
        if let Some(machine_id) = read_trimmed_file(path) {
            return Some(machine_id);
        }
    }

    #[cfg(target_os = "windows")]
    {
        if let Some(machine_id) = read_windows_machine_guid() {
            return Some(machine_id);
        }
    }

    #[cfg(target_os = "macos")]
    {
        if let Some(machine_id) = read_macos_platform_uuid() {
            return Some(machine_id);
        }
    }

    None
}

fn command_with_hidden_window(program: &str) -> Command {
    let mut command = Command::new(program);
    hide_window_for_std_command(&mut command);
    command
}

#[cfg(target_os = "windows")]
fn read_windows_machine_guid() -> Option<String> {
    // Prefer a stable host identifier on Windows so secrets can be decrypted across
    // restarts/builds. Falling back to derived identifiers (like current_exe()) can
    // break decryption when paths change (e.g. Tauri dev builds).
    //
    // Registry: HKLM\SOFTWARE\Microsoft\Cryptography\MachineGuid
    trace_windows_command(
        "core.encryption.read_windows_machine_guid",
        "reg",
        [
            "query",
            r"HKLM\SOFTWARE\Microsoft\Cryptography",
            "/v",
            "MachineGuid",
        ],
    );
    let output = command_with_hidden_window("reg")
        .args([
            "query",
            r"HKLM\SOFTWARE\Microsoft\Cryptography",
            "/v",
            "MachineGuid",
        ])
        .output()
        .ok()?;

    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8(output.stdout).ok()?;
    for line in stdout.lines() {
        // Example:
        // MachineGuid    REG_SZ    01234567-89ab-cdef-0123-456789abcdef
        if !line.to_ascii_lowercase().contains("machineguid") {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        let guid = parts.last()?.trim();
        if guid.is_empty() {
            continue;
        }
        return Some(guid.to_string());
    }

    None
}

fn derived_fallback_identifier() -> Option<String> {
    let mut parts = vec![
        format!("os={}", std::env::consts::OS),
        format!("arch={}", std::env::consts::ARCH),
    ];

    if let Some(hostname) = system_hostname() {
        parts.push(format!("host={hostname}"));
    }
    if let Some(username) = read_first_env_var(&["USER", "USERNAME"]) {
        parts.push(format!("user={username}"));
    }
    if let Some(home) = read_first_env_path(&["HOME", "USERPROFILE"]) {
        parts.push(format!("home={home}"));
    }
    if let Ok(exe_path) = std::env::current_exe() {
        parts.push(format!("exe={}", exe_path.display()));
    }

    (parts.len() > 2).then(|| parts.join("|"))
}

/// The backend machine's hostname, detected once and cached for the process.
/// Falls back to `"localhost"` when detection fails. Used to label which machine
/// a session runs on (the "local" placement host shown in the UI).
pub fn local_hostname() -> &'static str {
    use std::sync::OnceLock;
    static HOST: OnceLock<String> = OnceLock::new();
    HOST.get_or_init(|| system_hostname().unwrap_or_else(|| "localhost".to_string()))
}

fn system_hostname() -> Option<String> {
    if let Some(hostname) = read_first_env_var(&["HOSTNAME", "COMPUTERNAME"]) {
        return Some(hostname);
    }

    if let Some(hostname) = read_trimmed_file("/etc/hostname") {
        return Some(hostname);
    }

    #[cfg(target_os = "macos")]
    {
        if let Some(hostname) = run_command_first_line("scutil", &["--get", "ComputerName"]) {
            return Some(hostname);
        }
        if let Some(hostname) = run_command_first_line("scutil", &["--get", "LocalHostName"]) {
            return Some(hostname);
        }
    }

    run_command_first_line("hostname", &[])
}

fn read_first_env_var(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        let value = std::env::var(key).ok()?;
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    })
}

fn read_first_env_path(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        let value = std::env::var_os(key)?;
        let value = value.to_string_lossy();
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    })
}

fn read_trimmed_file(path: &str) -> Option<String> {
    let value = std::fs::read_to_string(path).ok()?;
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn run_command_first_line(program: &str, args: &[&str]) -> Option<String> {
    trace_windows_command(
        "core.encryption.run_command_first_line",
        program,
        args.iter().copied(),
    );
    let output = command_with_hidden_window(program)
        .args(args)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8(output.stdout).ok()?;
    let line = stdout.lines().next()?.trim();
    (!line.is_empty()).then(|| line.to_string())
}

#[cfg(target_os = "macos")]
fn read_macos_platform_uuid() -> Option<String> {
    let output = command_with_hidden_window("ioreg")
        .args(["-rd1", "-c", "IOPlatformExpertDevice"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8(output.stdout).ok()?;
    extract_quoted_property(&stdout, "IOPlatformUUID")
}

#[cfg(target_os = "macos")]
fn extract_quoted_property(content: &str, key: &str) -> Option<String> {
    content.lines().find_map(|line| {
        if !line.contains(key) {
            return None;
        }

        let mut quoted = line.split('"').skip(1).step_by(2);
        let found_key = quoted.next()?;
        let value = quoted.next()?;
        (found_key == key).then(|| value.trim().to_string())
    })
}

/// Encrypt data.
/// Returns: nonce(12 bytes) + ciphertext.
pub fn encrypt(plaintext: &str) -> Result<String> {
    let key = get_encryption_key()?;
    encrypt_with_key(plaintext, key.as_ref())
}

fn encrypt_with_key(plaintext: &str, key: &[u8]) -> Result<String> {
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|e| anyhow!("Failed to create cipher: {e}"))?;

    let mut nonce_bytes = [0u8; 12];
    rand::rng().fill(&mut nonce_bytes);
    let nonce = Nonce::from(nonce_bytes);

    let ciphertext = cipher
        .encrypt(&nonce, plaintext.as_bytes())
        .map_err(|e| anyhow!("Encryption failed: {e}"))?;

    // Format: hex(nonce) + ":" + hex(ciphertext)
    let result = format!("{}:{}", hex::encode(nonce_bytes), hex::encode(ciphertext));
    Ok(result)
}

/// Decrypt data.
pub fn decrypt(encrypted: &str) -> Result<String> {
    let (nonce, ciphertext) = parse_encrypted(encrypted)?;
    let key = get_encryption_key()?;
    decrypt_ciphertext(nonce, &ciphertext, key.as_ref())
}

fn parse_encrypted(encrypted: &str) -> Result<([u8; 12], Vec<u8>)> {
    let parts: Vec<&str> = encrypted.split(':').collect();
    if parts.len() != 2 {
        return Err(anyhow!("Invalid encrypted format"));
    }

    let nonce_bytes = hex::decode(parts[0]).map_err(|e| anyhow!("Invalid nonce: {e}"))?;
    let ciphertext = hex::decode(parts[1]).map_err(|e| anyhow!("Invalid ciphertext: {e}"))?;

    if nonce_bytes.len() != 12 {
        return Err(anyhow!(
            "Invalid nonce length: expected 12, got {}",
            nonce_bytes.len()
        ));
    }

    let nonce_array: [u8; 12] = nonce_bytes.as_slice().try_into().map_err(|_| {
        anyhow!(
            "Invalid nonce length: expected 12, got {}",
            nonce_bytes.len()
        )
    })?;
    Ok((nonce_array, ciphertext))
}

fn decrypt_with_key(encrypted: &str, key: &[u8]) -> Result<String> {
    let (nonce, ciphertext) = parse_encrypted(encrypted)?;
    decrypt_ciphertext(nonce, &ciphertext, key)
}

fn decrypt_ciphertext(nonce_array: [u8; 12], ciphertext: &[u8], key: &[u8]) -> Result<String> {
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|e| anyhow!("Failed to create cipher: {e}"))?;
    let nonce = Nonce::from(nonce_array);
    let plaintext = cipher
        .decrypt(&nonce, ciphertext)
        .map_err(|e| anyhow!("Decryption failed: {e}"))?;

    String::from_utf8(plaintext).map_err(|e| anyhow!("Invalid UTF-8: {e}"))
}

/// Share operations may use an already initialized runtime key, but must never
/// trigger machine-identity discovery, process execution, or key creation.
/// Keep the key inside this module; the sharing API cannot obtain its bytes.
fn with_initialized_key<T>(operation: impl FnOnce(&[u8]) -> Result<T>) -> Result<T> {
    #[cfg(any(test, feature = "test-utils"))]
    let key = TEST_KEY_OVERRIDE
        .with(|slot| slot.borrow().clone())
        .transpose()?;
    #[cfg(not(any(test, feature = "test-utils")))]
    let key = LEGACY_KEYS
        .lock()
        .map_err(|_| MasterKeyError::KeyUnavailable)?
        .get(&legacy_cache_path(&crate::paths::bamboo_dir()))
        .cloned();
    let key = key.ok_or(MasterKeyError::KeyMissing)?;
    operation(key.as_ref())
}

pub(crate) fn encrypt_initialized(plaintext: &str) -> Result<String> {
    with_initialized_key(|key| encrypt_with_key(plaintext, key))
}

pub(crate) fn decrypt_initialized(encrypted: &str) -> Result<String> {
    with_initialized_key(|key| decrypt_with_key(encrypted, key))
}

pub(crate) fn require_initialized_key() -> Result<()> {
    with_initialized_key(|_| Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::sync::Mutex;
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

    // Delegate to the single crate-wide test lock (see `config::tests::env_lock`)
    // so encryption tests serialize with all other env-mutating tests.
    fn env_lock() -> &'static Mutex<()> {
        crate::test_support::env_cache_lock()
    }

    struct EnvPathGuard {
        key: &'static str,
        previous: Option<OsString>,
    }

    impl EnvPathGuard {
        fn set(key: &'static str, value: &std::path::Path) -> Self {
            let previous = std::env::var_os(key);
            std::env::set_var(key, value);
            Self { key, previous }
        }
    }

    impl Drop for EnvPathGuard {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }

    #[test]
    fn test_encrypt_decrypt() {
        let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let _key = EnvVarGuard::unset(KEY_ENV_VAR);
        let plaintext = "my_secret_password";
        let encrypted = encrypt(plaintext).unwrap();
        let decrypted = decrypt(&encrypted).unwrap();
        assert_eq!(plaintext, decrypted);
    }

    #[test]
    fn test_get_encryption_key_prefers_valid_env_key() {
        let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let expected = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
        let _key = EnvVarGuard::set(KEY_ENV_VAR, expected);

        assert!(get_encryption_key().unwrap().as_ref() == hex::decode(expected).unwrap());
    }

    #[test]
    fn test_get_encryption_key_is_stable_without_env_var() {
        let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let _key = EnvVarGuard::unset(KEY_ENV_VAR);

        let first = get_encryption_key().unwrap();
        let second = get_encryption_key().unwrap();

        assert_eq!(first.as_ref().len(), 32);
        assert!(first.as_ref() == second.as_ref());
    }

    #[test]
    fn test_get_encryption_key_rejects_invalid_env_key() {
        let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let _key = EnvVarGuard::set(KEY_ENV_VAR, "abcd");
        assert_eq!(
            get_encryption_key().unwrap_err(),
            MasterKeyError::InvalidKey
        );
    }

    #[test]
    fn test_get_encryption_key_persists_key_file_under_bamboo_data_dir() {
        let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let _env_key = EnvVarGuard::unset(KEY_ENV_VAR);

        let dir = TempDir::new().expect("tempdir");
        let _data_dir = EnvPathGuard::set("BAMBOO_DATA_DIR", dir.path());

        // First call should create the key file (either derived or random).
        let first = get_encryption_key().unwrap();
        assert_eq!(first.as_ref().len(), 32);

        let key_path = crate::paths::bamboo_dir().join(KEY_FILE_NAME);
        assert!(key_path.exists(), "expected key file to exist");

        // Subsequent calls must be stable and load the same key.
        let second = get_encryption_key().unwrap();
        assert!(first.as_ref() == second.as_ref());
    }

    #[cfg(unix)]
    #[test]
    fn key_file_is_written_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let _env_key = EnvVarGuard::unset(KEY_ENV_VAR);
        let dir = TempDir::new().expect("tempdir");
        let _data_dir = EnvPathGuard::set("BAMBOO_DATA_DIR", dir.path());

        // Creating the key writes the master key file.
        get_encryption_key().unwrap();
        let key_path = crate::paths::bamboo_dir().join(KEY_FILE_NAME);
        assert!(key_path.exists(), "expected key file to exist");

        // It must be owner-only (0600) — never world/group readable (#31).
        let mode = std::fs::metadata(&key_path)
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "key file must be 0600, got {:o}",
            mode & 0o777
        );
    }
}
