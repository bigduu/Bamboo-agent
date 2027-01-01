#[path = "frontend_archive.rs"]
mod frontend_archive;

#[cfg(windows)]
pub(crate) use frontend_archive::is_windows_reserved_name;
use frontend_archive::{validate_archive_path, ArchiveEntryKind, ArchivePaths};
use std::fs::File;
use std::io::{self, Cursor, Read};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zip::ZipArchive;

use bamboo_config::paths::bamboo_dir;

include!(concat!(env!("OUT_DIR"), "/frontend_package_embedded.rs"));

pub const DUPLICATE_FRONTEND_DIR_NAME: &str = "frontend";
pub const DUPLICATE_FRONTEND_MANIFEST_NAME: &str = ".frontend-manifest.json";
pub const FRONTEND_PACKAGE_ENV: &str = "BAMBOO_FRONTEND_PACKAGE";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrontendPackageManifest {
    pub schema_version: u32,
    pub frontend_name: String,
    pub frontend_version: String,
    pub bundle_hash: String,
    pub built_at: DateTime<Utc>,
    pub entry: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontendPackageStatus {
    pub package_path: Option<PathBuf>,
    pub frontend_dir: PathBuf,
    pub local_manifest_path: PathBuf,
    pub bundled_manifest: FrontendPackageManifest,
    pub local_manifest: Option<FrontendPackageManifest>,
    pub refreshed: bool,
}

pub fn duplicate_frontend_dir_in(bamboo_home_dir: &Path) -> PathBuf {
    bamboo_home_dir.join(DUPLICATE_FRONTEND_DIR_NAME)
}

pub fn duplicate_frontend_dir() -> PathBuf {
    duplicate_frontend_dir_in(&bamboo_dir())
}

pub fn duplicate_frontend_manifest_path_in(bamboo_home_dir: &Path) -> PathBuf {
    duplicate_frontend_dir_in(bamboo_home_dir).join(DUPLICATE_FRONTEND_MANIFEST_NAME)
}

pub fn duplicate_frontend_manifest_path() -> PathBuf {
    duplicate_frontend_manifest_path_in(&bamboo_dir())
}

pub fn has_embedded_frontend_package() -> bool {
    DUPLICATE_FRONTEND_PACKAGE_ZIP.is_some() && DUPLICATE_FRONTEND_PACKAGE_MANIFEST.is_some()
}

fn frontend_package_candidates_under(base_dir: &Path) -> Vec<PathBuf> {
    vec![
        base_dir.join("frontend_package/lotus-frontend.zip"),
        base_dir.join(".frontend-package/lotus-frontend.zip"),
        base_dir.join("bodhi/.frontend-package/lotus-frontend.zip"),
        base_dir.join("../frontend_package/lotus-frontend.zip"),
        base_dir.join("../.frontend-package/lotus-frontend.zip"),
        base_dir.join("../bodhi/.frontend-package/lotus-frontend.zip"),
    ]
}

pub fn frontend_package_env_is_configured() -> bool {
    std::env::var_os(FRONTEND_PACKAGE_ENV).is_some()
}

fn resolve_discovered_frontend_package_path() -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Ok(dir) = std::env::current_dir() {
        candidates.extend(frontend_package_candidates_under(&dir));
    }

    if let Ok(current_exe) = std::env::current_exe() {
        if let Some(exe_dir) = current_exe.parent() {
            candidates.extend(frontend_package_candidates_under(exe_dir));
            candidates.push(exe_dir.join("../Resources/frontend_package/lotus-frontend.zip"));
            candidates.push(exe_dir.join("../Resources/.frontend-package/lotus-frontend.zip"));
        }
    }

    candidates.into_iter().find(|path| path.is_file())
}

fn resolve_configured_frontend_package_path(
    explicit_path: Option<&Path>,
) -> Result<Option<PathBuf>, FrontendPackageError> {
    let path = if let Some(path) = explicit_path {
        path.to_path_buf()
    } else {
        let raw = match std::env::var(FRONTEND_PACKAGE_ENV) {
            Ok(raw) => raw,
            Err(std::env::VarError::NotPresent) => return Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(FrontendPackageError::InvalidConfiguredPackagePath(format!(
                    "{FRONTEND_PACKAGE_ENV} must be valid UTF-8"
                )));
            }
        };
        let path = raw.trim();
        if path.is_empty() {
            return Err(FrontendPackageError::InvalidConfiguredPackagePath(format!(
                "{FRONTEND_PACKAGE_ENV} is empty"
            )));
        }
        PathBuf::from(path)
    };

    if path.is_file() {
        Ok(Some(path))
    } else {
        Err(FrontendPackageError::ConfiguredPackageNotFound(path))
    }
}

pub fn resolve_frontend_package_path(explicit_path: Option<&Path>) -> Option<PathBuf> {
    match resolve_configured_frontend_package_path(explicit_path) {
        Ok(Some(path)) => Some(path),
        Err(_) if explicit_path.is_some() => None,
        _ => resolve_discovered_frontend_package_path(),
    }
}

pub fn read_bundled_manifest(
    package_path: Option<&Path>,
) -> Result<FrontendPackageManifest, FrontendPackageError> {
    if let Some(package_path) = package_path {
        let embedded_manifest = read_bundled_manifest_bytes_from_zip(package_path)?;
        let sidecar_manifest = package_path.with_file_name("frontend-manifest.json");
        if sidecar_manifest.exists() {
            let sidecar_bytes = std::fs::read(sidecar_manifest)?;
            if sidecar_bytes != embedded_manifest {
                return Err(FrontendPackageError::ManifestMismatch);
            }
        }
        let manifest = parse_frontend_package_manifest(&embedded_manifest)?;
        validate_external_frontend_archive(package_path, &manifest)?;
        return Ok(manifest);
    }

    if let Some(bytes) = DUPLICATE_FRONTEND_PACKAGE_MANIFEST {
        return parse_frontend_package_manifest(bytes);
    }

    Err(FrontendPackageError::PackageNotFound)
}

pub fn read_bundled_manifest_from_zip(
    package_path: &Path,
) -> Result<FrontendPackageManifest, FrontendPackageError> {
    let bytes = read_bundled_manifest_bytes_from_zip(package_path)?;
    let manifest = parse_frontend_package_manifest(&bytes)?;
    validate_external_frontend_archive(package_path, &manifest)?;
    Ok(manifest)
}

fn parse_frontend_package_manifest(
    bytes: &[u8],
) -> Result<FrontendPackageManifest, FrontendPackageError> {
    let manifest: FrontendPackageManifest = serde_json::from_slice(bytes)?;
    if manifest.schema_version != 1 {
        return Err(FrontendPackageError::InvalidManifest(format!(
            "unsupported schema_version {}; expected 1",
            manifest.schema_version
        )));
    }
    if manifest.frontend_name.trim().is_empty() || manifest.frontend_version.trim().is_empty() {
        return Err(FrontendPackageError::InvalidManifest(
            "frontend name and version must be non-empty".to_string(),
        ));
    }
    if manifest.entry != "index.html" {
        return Err(FrontendPackageError::InvalidManifest(format!(
            "entry must be index.html, got {:?}",
            manifest.entry
        )));
    }
    let Some(hash) = manifest.bundle_hash.strip_prefix("sha256:") else {
        return Err(FrontendPackageError::InvalidManifest(
            "bundle_hash must use sha256:<hex>".to_string(),
        ));
    };
    if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(FrontendPackageError::InvalidManifest(
            "bundle_hash must contain exactly 64 hexadecimal digits".to_string(),
        ));
    }
    Ok(manifest)
}

fn read_bundled_manifest_bytes_from_zip(
    package_path: &Path,
) -> Result<Vec<u8>, FrontendPackageError> {
    let file = File::open(package_path)?;
    let mut archive = ZipArchive::new(file)?;
    let mut manifest_file = archive.by_name("frontend-manifest.json")?;
    let mut bytes = Vec::new();
    manifest_file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[derive(Debug)]
struct ExternalArchiveFile {
    index: usize,
    path: String,
}

fn validate_external_archive_path(
    raw_name: &str,
    kind: ArchiveEntryKind,
) -> Result<String, FrontendPackageError> {
    let invalid = || FrontendPackageError::InvalidArchivePath(raw_name.to_owned());
    let path = match kind {
        ArchiveEntryKind::Directory => raw_name.strip_suffix('/').ok_or_else(invalid)?,
        ArchiveEntryKind::File => raw_name,
    };
    // External archives additionally reject non-ASCII control characters and DEL.
    if path.chars().any(char::is_control) || validate_archive_path(path).is_err() {
        return Err(invalid());
    }
    Ok(path.to_owned())
}

fn register_external_archive_path(
    path: &str,
    kind: ArchiveEntryKind,
    entries: &mut ArchivePaths,
) -> Result<(), FrontendPackageError> {
    entries
        .register(path, kind)
        .map_err(|_| FrontendPackageError::InvalidArchivePath(path.to_owned()))
}

fn validate_external_frontend_archive(
    package_path: &Path,
    manifest: &FrontendPackageManifest,
) -> Result<(), FrontendPackageError> {
    let file = File::open(package_path)?;
    let mut archive = ZipArchive::new(file)?;
    let mut contains_entry = false;
    let mut entries = ArchivePaths::default();
    let mut content_files = Vec::new();

    for index in 0..archive.len() {
        let entry = archive.by_index(index)?;
        let kind = if entry.is_dir() {
            ArchiveEntryKind::Directory
        } else {
            ArchiveEntryKind::File
        };
        let raw_name = entry.name()?.into_owned();
        let normalized = validate_external_archive_path(&raw_name, kind)?;
        let enclosed = entry
            .enclosed_name()
            .map(|path| path.to_path_buf())
            .ok_or_else(|| FrontendPackageError::InvalidArchivePath(raw_name.clone()))?;
        let enclosed_portable = enclosed
            .iter()
            .map(|component| component.to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        if enclosed_portable != normalized {
            return Err(FrontendPackageError::InvalidArchivePath(raw_name));
        }
        register_external_archive_path(&normalized, kind, &mut entries)?;

        if kind == ArchiveEntryKind::File && normalized == manifest.entry {
            contains_entry = true;
        }
        if kind == ArchiveEntryKind::File && normalized != "frontend-manifest.json" {
            content_files.push(ExternalArchiveFile {
                index,
                path: normalized,
            });
        }
    }

    if !contains_entry {
        return Err(FrontendPackageError::MissingEntry(
            package_path.with_file_name(&manifest.entry),
        ));
    }

    content_files.sort_by(|left, right| left.path.as_bytes().cmp(right.path.as_bytes()));
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 16 * 1024];
    for content_file in content_files {
        hasher.update(content_file.path.as_bytes());
        hasher.update([0]);
        let mut entry = archive.by_index(content_file.index)?;
        loop {
            let read = entry.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        hasher.update([0]);
    }
    let actual_hash = format!("sha256:{}", hex::encode(hasher.finalize()));
    if actual_hash != manifest.bundle_hash {
        return Err(FrontendPackageError::BundleHashMismatch {
            expected: manifest.bundle_hash.clone(),
            actual: actual_hash,
        });
    }
    Ok(())
}

pub fn read_local_manifest(
    manifest_path: &Path,
) -> Result<Option<FrontendPackageManifest>, FrontendPackageError> {
    if !manifest_path.exists() {
        return Ok(None);
    }
    let file = File::open(manifest_path)?;
    let manifest = serde_json::from_reader(file)?;
    Ok(Some(manifest))
}

pub fn should_refresh_frontend(
    bundled: &FrontendPackageManifest,
    local: Option<&FrontendPackageManifest>,
    frontend_dir: &Path,
) -> bool {
    let Some(local) = local else {
        return true;
    };

    bundled.schema_version != local.schema_version
        || bundled.frontend_version != local.frontend_version
        || bundled.bundle_hash != local.bundle_hash
        || !frontend_dir.join(&bundled.entry).is_file()
}

pub fn ensure_current_frontend_dir_in(
    bamboo_home_dir: &Path,
    explicit_package_path: Option<&Path>,
) -> Result<FrontendPackageStatus, FrontendPackageError> {
    let configured_package_path = resolve_configured_frontend_package_path(explicit_package_path)?;
    let package_path = if configured_package_path.is_some() {
        configured_package_path
    } else if has_embedded_frontend_package() {
        None
    } else {
        Some(
            resolve_discovered_frontend_package_path()
                .ok_or(FrontendPackageError::PackageNotFound)?,
        )
    };

    let bundled_manifest = read_bundled_manifest(package_path.as_deref())?;
    let frontend_dir = duplicate_frontend_dir_in(bamboo_home_dir);
    let local_manifest_path = duplicate_frontend_manifest_path_in(bamboo_home_dir);
    let local_manifest = read_local_manifest(&local_manifest_path)?;

    let refresh_needed =
        should_refresh_frontend(&bundled_manifest, local_manifest.as_ref(), &frontend_dir);

    if refresh_needed {
        refresh_frontend_dir(package_path.as_deref(), &bundled_manifest, &frontend_dir)?;
    }

    Ok(FrontendPackageStatus {
        package_path,
        frontend_dir,
        local_manifest_path,
        bundled_manifest,
        local_manifest,
        refreshed: refresh_needed,
    })
}

pub fn ensure_current_frontend_dir(
    explicit_package_path: Option<&Path>,
) -> Result<FrontendPackageStatus, FrontendPackageError> {
    ensure_current_frontend_dir_in(&bamboo_dir(), explicit_package_path)
}

fn refresh_frontend_dir(
    package_path: Option<&Path>,
    bundled_manifest: &FrontendPackageManifest,
    frontend_dir: &Path,
) -> Result<(), FrontendPackageError> {
    let parent = frontend_dir
        .parent()
        .ok_or_else(|| FrontendPackageError::InvalidTarget(frontend_dir.to_path_buf()))?;
    std::fs::create_dir_all(parent)?;

    let temp_dir = parent.join(format!(
        ".{}-tmp-{}",
        DUPLICATE_FRONTEND_DIR_NAME,
        bundled_manifest.frontend_version.replace('/', "-")
    ));
    if temp_dir.exists() {
        std::fs::remove_dir_all(&temp_dir)?;
    }
    std::fs::create_dir_all(&temp_dir)?;

    if let Some(package_path) = package_path {
        let file = File::open(package_path)?;
        extract_frontend_zip(file, &temp_dir)?;
    } else if let Some(bytes) = DUPLICATE_FRONTEND_PACKAGE_ZIP {
        extract_frontend_zip(Cursor::new(bytes), &temp_dir)?;
    } else {
        return Err(FrontendPackageError::PackageNotFound);
    }

    let extracted_entry = temp_dir.join(&bundled_manifest.entry);
    if !extracted_entry.is_file() {
        return Err(FrontendPackageError::MissingEntry(extracted_entry));
    }

    let manifest_path = temp_dir.join(DUPLICATE_FRONTEND_MANIFEST_NAME);
    let manifest_file = File::create(&manifest_path)?;
    serde_json::to_writer_pretty(manifest_file, bundled_manifest)?;

    let old_dir = parent.join(format!("{}.old", DUPLICATE_FRONTEND_DIR_NAME));
    if old_dir.exists() {
        std::fs::remove_dir_all(&old_dir)?;
    }
    if frontend_dir.exists() {
        std::fs::rename(frontend_dir, &old_dir)?;
    }
    std::fs::rename(&temp_dir, frontend_dir)?;
    if old_dir.exists() {
        std::fs::remove_dir_all(&old_dir)?;
    }

    Ok(())
}

fn extract_frontend_zip(
    reader: impl Read + io::Seek,
    target_dir: &Path,
) -> Result<(), FrontendPackageError> {
    let mut archive = ZipArchive::new(reader)?;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let raw_name = entry.name()?.into_owned();
        let enclosed = entry
            .enclosed_name()
            .filter(|_| {
                !raw_name.starts_with(['/', '\\'])
                    && !raw_name
                        .split(['/', '\\'])
                        .any(|part| part.as_bytes().get(1) == Some(&b':'))
            })
            .map(|path| path.to_path_buf())
            .ok_or_else(|| FrontendPackageError::InvalidArchivePath(raw_name.clone()))?;
        let out_path = target_dir.join(enclosed);

        if entry.is_dir() {
            std::fs::create_dir_all(&out_path)?;
            continue;
        }

        if let Some(parent) = out_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let mut out_file = File::create(&out_path)?;
        io::copy(&mut entry, &mut out_file)?;
    }

    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum FrontendPackageError {
    #[error("duplicate frontend package not found")]
    PackageNotFound,
    #[error("configured duplicate frontend package does not exist or is not a file: {}", .0.display())]
    ConfiguredPackageNotFound(PathBuf),
    #[error("invalid duplicate frontend package configuration: {0}")]
    InvalidConfiguredPackagePath(String),
    #[error("frontend sidecar manifest does not match frontend-manifest.json in the archive byte-for-byte")]
    ManifestMismatch,
    #[error("invalid duplicate frontend manifest: {0}")]
    InvalidManifest(String),
    #[error("frontend archive bundle hash {actual} does not match manifest value {expected}")]
    BundleHashMismatch { expected: String, actual: String },
    #[error("invalid duplicate frontend target path: {}", .0.display())]
    InvalidTarget(PathBuf),
    #[error("missing extracted frontend entry: {}", .0.display())]
    MissingEntry(PathBuf),
    #[error("invalid archive path: {0}")]
    InvalidArchivePath(String),
    #[error("i/o error: {0}")]
    Io(io::Error),
    #[error("json error: {0}")]
    Json(serde_json::Error),
    #[error("zip error: {0}")]
    Zip(zip::result::ZipError),
}

impl From<io::Error> for FrontendPackageError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for FrontendPackageError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

impl From<zip::result::ZipError> for FrontendPackageError {
    fn from(error: zip::result::ZipError) -> Self {
        Self::Zip(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::io::Write;
    use std::sync::Mutex;
    use tempfile::tempdir;

    static FRONTEND_PACKAGE_ENV_LOCK: Mutex<()> = Mutex::new(());
    const TEST_INDEX_HTML: &[u8] = b"<html><body>ok</body></html>";

    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/zip_test_fixture.rs"
    ));

    struct ScopedFrontendPackageEnv {
        previous: Option<OsString>,
    }

    impl ScopedFrontendPackageEnv {
        fn set(path: &Path) -> Self {
            let previous = std::env::var_os(FRONTEND_PACKAGE_ENV);
            std::env::set_var(FRONTEND_PACKAGE_ENV, path);
            Self { previous }
        }
    }

    impl Drop for ScopedFrontendPackageEnv {
        fn drop(&mut self) {
            if let Some(previous) = &self.previous {
                std::env::set_var(FRONTEND_PACKAGE_ENV, previous);
            } else {
                std::env::remove_var(FRONTEND_PACKAGE_ENV);
            }
        }
    }

    fn manifest_fixture() -> FrontendPackageManifest {
        let mut hasher = Sha256::new();
        hasher.update(b"index.html");
        hasher.update([0]);
        hasher.update(TEST_INDEX_HTML);
        hasher.update([0]);
        FrontendPackageManifest {
            schema_version: 1,
            frontend_name: "lotus".to_string(),
            frontend_version: "1.0.0".to_string(),
            bundle_hash: format!("sha256:{}", hex::encode(hasher.finalize())),
            built_at: Utc::now(),
            entry: "index.html".to_string(),
        }
    }

    fn write_test_zip(path: &Path, manifest: &FrontendPackageManifest) {
        let file = File::create(path).expect("zip file should be created");
        let mut writer = zip::ZipWriter::new(file);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);

        writer
            .start_file("index.html", options)
            .expect("index.html entry should start");
        writer
            .write_all(TEST_INDEX_HTML)
            .expect("index.html should write");

        writer
            .start_file("frontend-manifest.json", options)
            .expect("manifest entry should start");
        writer
            .write_all(serde_json::to_string_pretty(manifest).unwrap().as_bytes())
            .expect("manifest should write");

        writer.finish().expect("zip should finish");
    }

    #[test]
    fn refresh_is_required_when_local_manifest_missing() {
        let bundled = manifest_fixture();
        let temp = tempdir().unwrap();
        assert!(should_refresh_frontend(&bundled, None, temp.path()));
    }

    #[test]
    fn extracts_legacy_cp437_zip_names() {
        let fixture = tempdir().unwrap();
        let path = fixture.path().join("frontend.zip");
        write_test_zip(&path, &manifest_fixture());
        let bytes = zip_with_cp437_name(std::fs::read(path).unwrap(), "index.html");
        let target = tempdir().unwrap();
        extract_frontend_zip(Cursor::new(bytes), target.path()).unwrap();
        assert_eq!(
            std::fs::read(target.path().join("éndex.html")).unwrap(),
            TEST_INDEX_HTML
        );
        assert!(!target.path().join("index.html").exists());
    }

    #[test]
    fn rejects_rooted_zip_names_before_extraction() {
        for name in [
            "/evil.txt",
            r"\evil.txt",
            r"C:\evil.txt",
            r"C:evil.txt",
            r"./C:\evil.txt",
            r".\C:\evil.txt",
            r"nested\C:\evil.txt",
            r"\\host\share\evil.txt",
        ] {
            let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
            writer
                .start_file(name, zip::write::SimpleFileOptions::default())
                .unwrap();
            writer.write_all(b"payload").unwrap();
            let bytes = writer.finish().unwrap().into_inner();
            let target = tempdir().unwrap();
            let error = extract_frontend_zip(Cursor::new(bytes), target.path()).unwrap_err();
            assert!(
                matches!(error, FrontendPackageError::InvalidArchivePath(_)),
                "{name}: {error}"
            );
            assert!(std::fs::read_dir(target.path()).unwrap().next().is_none());
        }
    }

    #[test]
    fn compiled_default_is_the_locked_clean_lotus_next_artifact() {
        if !has_embedded_frontend_package() {
            // The explicit API-only build contract intentionally omits these bytes.
            return;
        }
        let manifest = read_bundled_manifest(None).expect("embedded manifest should be valid");
        assert_eq!(manifest.frontend_name, "lotus-next");
        assert_eq!(manifest.frontend_version, "2026.12.42");

        let package_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("frontend_package/lotus-frontend.zip");
        let externally_validated = read_bundled_manifest(Some(&package_path))
            .expect("committed bytes should pass the runtime rollback verifier");
        assert_eq!(externally_validated, manifest);

        let bytes = DUPLICATE_FRONTEND_PACKAGE_ZIP.expect("embedded zip should exist");
        let mut archive = ZipArchive::new(Cursor::new(bytes)).expect("embedded zip should open");
        let universal: serde_json::Value = serde_json::from_reader(
            archive
                .by_name("lotus-next-manifest.json")
                .expect("universal manifest should be embedded"),
        )
        .expect("universal manifest should parse");
        assert_eq!(universal["packageVersion"], manifest.frontend_version);
        assert_eq!(universal["entrypoint"], manifest.entry);
        assert_eq!(
            universal["sourceRevision"],
            "6e2c3b130ed2358848f2b6e3b6b4b47b9236762c"
        );
        assert_eq!(universal["sourceDirty"], false);
        assert_eq!(
            universal["resourcesSha256"],
            "4647fa4e0af53e61c8636ce5a28312de0a212ff55450094d6b77e0188b619a17"
        );
        assert_eq!(universal["resources"].as_array().unwrap().len(), 860);
    }

    #[test]
    fn resolve_frontend_package_path_finds_bodhi_frontend_package_layout() {
        let _environment_lock = FRONTEND_PACKAGE_ENV_LOCK.lock().unwrap();
        let temp = tempdir().unwrap();
        let bodhi_package_dir = temp.path().join("bodhi/.frontend-package");
        std::fs::create_dir_all(&bodhi_package_dir).unwrap();
        let package_path = bodhi_package_dir.join("lotus-frontend.zip");
        std::fs::write(&package_path, b"zip-bytes").unwrap();

        let original_dir = std::env::current_dir().unwrap();
        std::env::set_current_dir(temp.path()).unwrap();

        let resolved = resolve_frontend_package_path(None);
        let missing = temp.path().join("missing.zip");
        let _environment = ScopedFrontendPackageEnv::set(&missing);
        let discovered = resolve_frontend_package_path(None);
        let explicit = resolve_frontend_package_path(Some(&missing));
        let configured = ensure_current_frontend_dir_in(temp.path(), None);

        std::env::set_current_dir(original_dir).unwrap();

        assert_eq!(discovered, resolved);
        assert_eq!(explicit, None);
        assert!(
            matches!(configured, Err(FrontendPackageError::ConfiguredPackageNotFound(p)) if p == missing)
        );
        let resolved = resolved.expect("frontend package path should resolve");
        let resolved_canonical = resolved.canonicalize().unwrap();
        let expected_canonical = package_path.canonicalize().unwrap();
        assert_eq!(resolved_canonical, expected_canonical);
    }

    #[test]
    fn refresh_not_required_when_manifest_matches_and_entry_exists() {
        let bundled = manifest_fixture();
        let temp = tempdir().unwrap();
        std::fs::write(temp.path().join("index.html"), "ok").unwrap();
        assert!(!should_refresh_frontend(
            &bundled,
            Some(&bundled),
            temp.path()
        ));
    }

    #[test]
    fn ensure_current_frontend_dir_extracts_bundle_into_bamboo_frontend() {
        let package_temp = tempdir().unwrap();
        let package_path = package_temp.path().join("lotus-frontend.zip");
        let manifest = manifest_fixture();
        write_test_zip(&package_path, &manifest);

        let data_temp = tempdir().unwrap();
        let install =
            || ensure_current_frontend_dir_in(data_temp.path(), Some(&package_path)).unwrap();
        let status = install();
        let entry = status.frontend_dir.join(&manifest.entry);
        assert!(status.refreshed);
        assert_eq!(status.package_path.as_deref(), Some(package_path.as_path()));
        assert_eq!(status.bundled_manifest, manifest);
        assert_eq!(std::fs::read(&entry).unwrap(), TEST_INDEX_HTML);
        assert!(status
            .frontend_dir
            .join(DUPLICATE_FRONTEND_MANIFEST_NAME)
            .is_file());
        assert_eq!(
            read_local_manifest(&status.local_manifest_path).unwrap(),
            Some(manifest)
        );

        assert!(!install().refreshed);
        std::fs::remove_file(&entry).unwrap();
        assert!(install().refreshed);
        assert_eq!(std::fs::read(entry).unwrap(), TEST_INDEX_HTML);
    }

    #[test]
    fn configured_package_path_fails_closed_when_missing_even_with_embedded_bytes() {
        let package_temp = tempdir().unwrap();
        let missing_path = package_temp.path().join("missing-frontend.zip");
        let data_temp = tempdir().unwrap();

        let error = ensure_current_frontend_dir_in(data_temp.path(), Some(&missing_path))
            .expect_err("a missing configured package must not fall back to embedded bytes");

        assert!(matches!(
            error,
            FrontendPackageError::ConfiguredPackageNotFound(path) if path == missing_path
        ));
    }

    #[test]
    fn configured_environment_package_overrides_embedded_bytes() {
        let _environment_lock = FRONTEND_PACKAGE_ENV_LOCK.lock().unwrap();
        let package_temp = tempdir().unwrap();
        let package_path = package_temp.path().join("lotus-frontend.zip");
        let mut manifest = manifest_fixture();
        manifest.frontend_name = "environment-override".to_string();
        manifest.frontend_version = "3.0.0".to_string();
        write_test_zip(&package_path, &manifest);
        let _environment = ScopedFrontendPackageEnv::set(&package_path);
        let data_temp = tempdir().unwrap();

        let status = ensure_current_frontend_dir_in(data_temp.path(), None)
            .expect("the configured environment package should be used");

        assert_eq!(status.package_path.as_deref(), Some(package_path.as_path()));
        assert_eq!(status.bundled_manifest, manifest);
        assert_eq!(
            std::fs::read_to_string(status.frontend_dir.join("index.html")).unwrap(),
            "<html><body>ok</body></html>"
        );
    }

    #[test]
    fn configured_package_rejects_a_mismatched_adjacent_sidecar() {
        let package_temp = tempdir().unwrap();
        let package_path = package_temp.path().join("lotus-frontend.zip");
        let manifest = manifest_fixture();
        write_test_zip(&package_path, &manifest);

        let mut mismatched = manifest.clone();
        mismatched.frontend_version = "2.0.0".to_string();
        std::fs::write(
            package_temp.path().join("frontend-manifest.json"),
            serde_json::to_vec_pretty(&mismatched).unwrap(),
        )
        .unwrap();

        let error = read_bundled_manifest(Some(&package_path))
            .expect_err("a mismatched sidecar must not be trusted");
        assert!(matches!(error, FrontendPackageError::ManifestMismatch));
    }

    #[test]
    fn external_archive_paths_reject_nonportable_and_case_colliding_layouts() {
        for path in ["../escape.js", "/absolute.js", "assets\\app.js", "CON"] {
            assert!(validate_external_archive_path(path, ArchiveEntryKind::File).is_err());
        }

        use ArchiveEntryKind::{Directory, File};

        for ((first, first_kind), (second, second_kind)) in [
            (("Assets/app.js", File), ("assets/other.js", File)),
            (("assets/app.js", File), ("Assets", Directory)),
            (("assets/app.js", File), ("assets", File)),
            (("assets", File), ("assets/app.js", File)),
            (("app.js", File), ("app.js", File)),
        ] {
            let mut entries = ArchivePaths::default();
            register_external_archive_path(first, first_kind, &mut entries).unwrap();
            let error =
                register_external_archive_path(second, second_kind, &mut entries).unwrap_err();
            assert!(matches!(error, FrontendPackageError::InvalidArchivePath(p) if p == second));
        }

        let mut entries = ArchivePaths::default();
        for (path, kind) in [
            ("assets", Directory),
            ("assets/app.js", File),
            ("assets", Directory),
        ] {
            register_external_archive_path(path, kind, &mut entries).unwrap();
        }
    }

    #[test]
    fn configured_package_rejects_invalid_manifest_hashes_and_corrupt_payloads() {
        let invalid_temp = tempdir().unwrap();
        let invalid_path = invalid_temp.path().join("lotus-frontend.zip");
        let mut invalid_manifest = manifest_fixture();
        invalid_manifest.entry = "../index.html".to_string();
        write_test_zip(&invalid_path, &invalid_manifest);

        let error = read_bundled_manifest(Some(&invalid_path))
            .expect_err("an invalid explicit manifest must fail closed");
        assert!(matches!(error, FrontendPackageError::InvalidManifest(_)));

        let hash_mismatch_temp = tempdir().unwrap();
        let hash_mismatch_path = hash_mismatch_temp.path().join("lotus-frontend.zip");
        let mut hash_mismatch_manifest = manifest_fixture();
        hash_mismatch_manifest.bundle_hash = format!("sha256:{}", "b".repeat(64));
        write_test_zip(&hash_mismatch_path, &hash_mismatch_manifest);

        let error = read_bundled_manifest(Some(&hash_mismatch_path))
            .expect_err("a false explicit bundle hash must fail closed");
        assert!(matches!(
            error,
            FrontendPackageError::BundleHashMismatch { .. }
        ));

        let corrupt_temp = tempdir().unwrap();
        let corrupt_path = corrupt_temp.path().join("lotus-frontend.zip");
        write_test_zip(&corrupt_path, &manifest_fixture());
        let mut bytes = std::fs::read(&corrupt_path).unwrap();
        let needle = b"<html><body>ok</body></html>";
        let offset = bytes
            .windows(needle.len())
            .position(|window| window == needle)
            .expect("stored frontend bytes should be present");
        bytes[offset] ^= 0xff;
        std::fs::write(&corrupt_path, bytes).unwrap();

        read_bundled_manifest(Some(&corrupt_path))
            .expect_err("a corrupt explicit frontend payload must fail closed");
    }
}
