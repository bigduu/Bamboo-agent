//! The installer and the runtime must accept exactly the same executable.
use bamboo_plugin::InstalledPlugin;
use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use tokio::fs;

#[derive(Clone, Deserialize, Serialize)]
pub struct Release {
    pub version: String,
    pub manifest_url: String,
    pub sha256: String,
    #[serde(skip_serializing)]
    pub manifest_sha256: String,
    #[serde(skip_serializing)]
    pub executable_sha256: BTreeMap<String, String>,
}

impl Release {
    pub fn signed(entry: &InstalledPlugin) -> Option<Self> {
        if entry.id != "jiandu" {
            return None;
        }
        let signed = bamboo_plugin::release::installed(entry)?;
        Some(Self {
            manifest_url: bamboo_config::PluginTrustConfig::official_npm_url(
                "jiandu",
                &signed.version,
            ),
            version: signed.version,
            sha256: signed.sha256,
            manifest_sha256: signed.manifest_sha256,
            executable_sha256: signed.executable_sha256,
        })
    }

    /// Only a previously recorded URL installation uses the legacy policy.
    pub fn source_trusted(
        &self,
        policy: &bamboo_config::PluginTrustConfig,
        legacy_url: bool,
    ) -> bool {
        if legacy_url {
            policy.is_host_trusted(&self.manifest_url)
        } else {
            policy.trusts_official_npm("jiandu", &self.version)
        }
    }
}

pub fn valid_provenance(entry: &InstalledPlugin, release: &Release) -> bool {
    entry.version == release.version
        && entry.registered.is_empty()
        && entry
            .source
            .official_digest("jiandu", &release.version, &release.manifest_url)
            .is_some_and(|hash| hash.eq_ignore_ascii_case(&release.sha256))
}

pub(super) fn plain(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    !metadata.file_type().is_symlink()
}

/// The installed files or their provenance do not match the pinned release.
#[derive(Debug)]
pub struct InvalidInstallation;

pub(super) async fn regular_hash(
    path: &Path,
    expected: &str,
    max: u64,
) -> Result<(), InvalidInstallation> {
    // Keep the bounded stream and hashing on one blocking worker. A cold
    // plugin can otherwise require thousands of runtime handoffs per file.
    let path = path.to_owned();
    let expected = expected.to_owned();
    tokio::task::spawn_blocking(move || hash_file(&path, &expected, max))
        .await
        .map_err(|_| InvalidInstallation)?
}

fn hash_file(path: &Path, expected: &str, max: u64) -> Result<(), InvalidInstallation> {
    let metadata = std::fs::symlink_metadata(path).map_err(|_| InvalidInstallation)?;
    if !plain(&metadata) || !metadata.is_file() || metadata.len() == 0 || metadata.len() > max {
        return Err(InvalidInstallation);
    }
    let mut reader = std::fs::File::open(path)
        .map_err(|_| InvalidInstallation)?
        .take(max + 1);
    // Verify the entire file on every cold connection. Use the same
    // streaming SHA-256 backend as storage, including in unoptimized CLIs.
    let mut hasher = Context::new(&SHA256);
    let mut buffer = [0u8; 16384];
    let mut total = 0;
    loop {
        let read = reader.read(&mut buffer).map_err(|_| InvalidInstallation)?;
        if read == 0 {
            break;
        }
        total += read as u64;
        if total > max {
            return Err(InvalidInstallation);
        }
        hasher.update(&buffer[..read]);
    }
    if total != metadata.len()
        || !hex::encode(hasher.finish().as_ref()).eq_ignore_ascii_case(expected)
    {
        return Err(InvalidInstallation);
    }
    Ok(())
}

pub async fn validated_executable(
    home: &Path,
    entry: &InstalledPlugin,
    release: &Release,
    os: &str,
) -> Result<PathBuf, InvalidInstallation> {
    if !valid_provenance(entry, release) {
        return Err(InvalidInstallation);
    }
    let digest = release
        .executable_sha256
        .get(os)
        .ok_or(InvalidInstallation)?;
    let root = tokio::fs::canonicalize(home)
        .await
        .map_err(|_| InvalidInstallation)?;
    let mut directory = root.clone();
    for component in ["plugins", "jiandu", "bin", os] {
        directory.push(component);
        let metadata = tokio::fs::symlink_metadata(&directory)
            .await
            .map_err(|_| InvalidInstallation)?;
        if !plain(&metadata) || !metadata.is_dir() {
            return Err(InvalidInstallation);
        }
    }
    let expected_dir = home.join("plugins/jiandu");
    if entry.plugin_dir != expected_dir
        || tokio::fs::canonicalize(&entry.plugin_dir)
            .await
            .map_err(|_| InvalidInstallation)?
            != root.join("plugins/jiandu")
    {
        return Err(InvalidInstallation);
    }
    regular_hash(
        &root.join("plugins/jiandu/plugin.json"),
        &release.manifest_sha256,
        64 * 1024,
    )
    .await?;
    let executable = directory.join(if os == "windows" {
        "jiandu.exe"
    } else {
        "jiandu"
    });
    regular_hash(&executable, digest, 128 * 1024 * 1024).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if tokio::fs::metadata(&executable)
            .await
            .map_err(|_| InvalidInstallation)?
            .permissions()
            .mode()
            & 0o111
            == 0
        {
            return Err(InvalidInstallation);
        }
    }
    Ok(executable)
}

/// Keep memory outside replaceable plugin files, even before the first write.
pub async fn memory_path_reason(root: &Path, plugin_dir: &Path) -> Option<&'static str> {
    let memory = canonical_future_directory(root).await;
    let plugin = canonical_future_directory(plugin_dir).await;
    match (memory, plugin) {
        (Ok(memory), Ok(plugin)) if resolved_directory_contains(&plugin, &memory) => {
            Some("memory_root_overlaps_plugin")
        }
        (Ok(_), Ok(_)) => None,
        _ => Some("memory_root_unavailable"),
    }
}

/// Canonicalize the nearest existing directory, then append only normal
/// missing components. A fresh store/connector need not exist yet; dangling
/// aliases, non-directories, relative paths and other IO uncertainty fail closed.
#[derive(Debug, PartialEq, Eq)]
struct ResolvedDirectory {
    path: PathBuf,
    existing_components: usize,
}

async fn canonical_future_directory(path: &Path) -> std::io::Result<ResolvedDirectory> {
    use std::path::Component;

    if !path.is_absolute() {
        return Err(std::io::Error::other("directory must be absolute"));
    }
    let mut ancestor = path.to_path_buf();
    let mut missing = Vec::new();
    loop {
        match fs::symlink_metadata(&ancestor).await {
            Ok(_) => {
                let mut resolved = fs::canonicalize(&ancestor).await?;
                if !fs::metadata(&resolved).await?.is_dir() {
                    return Err(std::io::Error::other("path is not a directory"));
                }
                let existing_components = resolved.components().count();
                for component in missing.into_iter().rev() {
                    resolved.push(component);
                }
                return Ok(ResolvedDirectory {
                    path: resolved,
                    existing_components,
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let Some(Component::Normal(component)) = ancestor.components().next_back() else {
                    return Err(error);
                };
                missing.push(component.to_os_string());
                ancestor.pop();
            }
            Err(error) => return Err(error),
        }
    }
}

fn resolved_directory_contains(directory: &ResolvedDirectory, path: &ResolvedDirectory) -> bool {
    if directory_contains(&directory.path, &path.path) {
        return true;
    }
    // Missing ASCII tails cannot establish case-sensitive independence on
    // macOS. Existing canonical prefixes still establish distinct directories
    // on a case-sensitive volume, even if a later child is missing.
    cfg!(target_os = "macos") && {
        let mut parts = path.path.components();
        directory
            .path
            .components()
            .enumerate()
            .all(|(index, component)| {
                parts.next().is_some_and(|part| {
                    part == component
                        || ((index >= directory.existing_components
                            || index >= path.existing_components)
                            && part
                                .as_os_str()
                                .as_encoded_bytes()
                                .eq_ignore_ascii_case(component.as_os_str().as_encoded_bytes()))
                })
            })
    }
}

#[cfg(windows)]
fn ascii_directory_contains(directory: &Path, path: &Path) -> bool {
    let mut parts = path.components();
    directory.components().all(|component| {
        parts.next().is_some_and(|part| {
            part.as_os_str()
                .as_encoded_bytes()
                .eq_ignore_ascii_case(component.as_os_str().as_encoded_bytes())
        })
    })
}

fn directory_contains(directory: &Path, path: &Path) -> bool {
    #[cfg(windows)]
    {
        // Canonical existing prefixes have resolved spelling. Missing suffixes
        // include our ASCII managed names, which remain case-insensitive on Windows.
        ascii_directory_contains(directory, path)
    }
    #[cfg(not(windows))]
    path.starts_with(directory)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn receipt_stream_matches_pinned_sha256_and_rechecks_replacements() {
        use sha2::{Digest, Sha256};

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("plugin");
        for len in [1, 16_383, 16_384, 16_385, 65_537] {
            let mut bytes = vec![0x82; len];
            let expected = format!("{:x}", Sha256::digest(&bytes));
            std::fs::write(&file, &bytes).unwrap();
            let limit = len as u64;
            hash_file(&file, &expected.to_uppercase(), limit).unwrap();
            assert!(hash_file(&file, &expected, limit - 1).is_err());
            bytes[len - 1] ^= 1;
            std::fs::write(&file, bytes).unwrap();
            assert!(hash_file(&file, &expected, limit).is_err());
        }
        std::fs::write(&file, []).unwrap();
        assert!(hash_file(&file, &format!("{:x}", Sha256::digest([])), 1).is_err());
    }

    #[tokio::test]
    async fn jiandu_memory_paths_allow_missing_siblings_and_ancestors_but_not_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let plugin = dir.path().join("plugins/jiandu");
        let resolved_plugin = super::canonical_future_directory(&plugin).await.unwrap();
        for (memory, overlap) in [
            (plugin.clone(), true),
            (plugin.join("nested/store"), true),
            (dir.path().join("plugins/jiandu-other"), false),
            (dir.path().join("plugins"), false),
            (dir.path().to_owned(), false),
            (dir.path().join("independent-store"), false),
        ] {
            let resolved_memory = super::canonical_future_directory(&memory).await.unwrap();
            assert_eq!(
                super::resolved_directory_contains(&resolved_plugin, &resolved_memory),
                overlap,
                "{memory:?}"
            );
        }
        assert!(
            !plugin.exists(),
            "path inspection must not create a directory"
        );
        assert!(
            super::canonical_future_directory(Path::new("relative/memory"))
                .await
                .is_err()
        );
        let file = dir.path().join("file");
        tokio::fs::write(&file, b"not a directory").await.unwrap();
        assert!(super::canonical_future_directory(&file.join("child"))
            .await
            .is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn jiandu_memory_path_aliases_resolve_and_dangling_aliases_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let plugin = dir.path().join("actual-connector");
        tokio::fs::create_dir(&plugin).await.unwrap();
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(&plugin, &alias).unwrap();
        let resolved_plugin = super::canonical_future_directory(&plugin).await.unwrap();
        let resolved_alias = super::canonical_future_directory(&alias).await.unwrap();
        assert_eq!(resolved_plugin, resolved_alias);
        let nested = super::canonical_future_directory(&alias.join("future/store"))
            .await
            .unwrap();
        assert!(super::resolved_directory_contains(
            &resolved_plugin,
            &nested
        ));
        let dangling = dir.path().join("dangling");
        std::os::unix::fs::symlink(dir.path().join("absent"), &dangling).unwrap();
        assert!(super::canonical_future_directory(&dangling.join("child"))
            .await
            .is_err());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn jiandu_future_case_aliases_are_refused_before_directory_activation() {
        let dir = tempfile::tempdir().unwrap();
        let plugin = dir.path().join("plugins/jiandu");
        let memory = dir.path().join("PLUGINS/JIANDU/future-store");
        let resolved_plugin = super::canonical_future_directory(&plugin).await.unwrap();
        let resolved_memory = super::canonical_future_directory(&memory).await.unwrap();
        assert!(super::resolved_directory_contains(
            &resolved_plugin,
            &resolved_memory
        ));
        assert!(!plugin.exists() && !memory.exists());
        // A missing child must not erase an already established distinction
        // between existing prefixes on a case-sensitive volume.
        let plugin = super::ResolvedDirectory {
            path: PathBuf::from("/owned/Case/jiandu"),
            existing_components: Path::new("/owned/Case/jiandu").components().count(),
        };
        let separate = super::ResolvedDirectory {
            path: PathBuf::from("/owned/CASE/jiandu/future-store"),
            existing_components: Path::new("/owned/CASE/jiandu").components().count(),
        };
        assert!(!super::resolved_directory_contains(&plugin, &separate));
    }

    #[cfg(windows)]
    #[test]
    fn jiandu_missing_managed_path_suffixes_are_case_insensitive() {
        assert!(super::directory_contains(
            Path::new(r"C:\owned\plugins\jiandu"),
            Path::new(r"C:\owned\PLUGINS\JIANDU\memory")
        ));
        assert!(!super::directory_contains(
            Path::new(r"C:\owned\plugins\jiandu"),
            Path::new(r"C:\owned\plugins\jiandu-other")
        ));
    }
}
