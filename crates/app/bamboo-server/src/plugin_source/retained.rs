//! Read-only inspection of plugin transaction directories.
//!
//! A generated name describes a possible transaction. It cannot establish
//! ownership, successful commit, or whether recovery still needs these bytes.

use super::{bundle_handle_identity, BundleIdentity};
use cap_fs_ext::DirExt;
use cap_std::{ambient_authority, fs::Dir};
use serde::Serialize;
use std::{ffi::OsStr, io, path::Path};

const MAX_ROOT_ENTRIES: usize = 4096;
const MAX_BUNDLES: usize = 512;
const MAX_DESCENDANTS: usize = 65_536;
const MAX_DEPTH: usize = 32;

/// One offline observation. Only complete rows contribute to logical_bytes.
#[derive(Debug, Serialize)]
pub struct Report {
    pub complete: bool,
    pub logical_bytes: u64,
    pub unrecognized_names: usize,
    pub entries: Vec<Entry>,
}

/// Only names matching the installer's restricted ID and UUID grammar are shown.
#[derive(Debug, Serialize)]
pub struct Entry {
    pub name: String,
    pub kind: &'static str,
    pub plugin_hint: Option<String>,
    pub logical_bytes: Option<u64>,
    pub status: Status,
}

/// Measurement status only. No status authorizes deletion.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Measured,
    Unverified,
    Changed,
    Limit,
}

impl Report {
    fn empty() -> Self {
        Self {
            complete: true,
            logical_bytes: 0,
            unrecognized_names: 0,
            entries: vec![],
        }
    }
}

fn classify(name: &OsStr) -> Result<Option<Entry>, ()> {
    let bytes = name.as_encoded_bytes();
    for (prefix, kind, has_id) in [
        (".rejected-staging-", "rejected_staging", false),
        (".staging-", "staging", false),
        (".candidate-", "candidate", true),
        (".rollback-", "rollback", true),
        (".retired-", "retired", true),
        (".backup-", "backup", true),
    ] {
        if !bytes.starts_with(prefix.as_bytes()) {
            continue;
        }
        let name = name.to_str().ok_or(())?;
        let rest = &name[prefix.len()..];
        let (plugin_hint, suffix) = if has_id {
            let boundary = rest.len().checked_sub(36).ok_or(())?;
            let (left, suffix) = rest.split_at_checked(boundary).ok_or(())?;
            let id = left.strip_suffix('-').ok_or(())?;
            if !bamboo_plugin::manifest::is_valid_plugin_id(id) {
                return Err(());
            }
            (Some(id.to_owned()), suffix)
        } else {
            (None, rest)
        };
        let uuid = uuid::Uuid::parse_str(suffix).map_err(|_| ())?;
        if uuid.get_version_num() != 4
            || uuid.get_variant() != uuid::Variant::RFC4122
            || uuid.hyphenated().to_string() != suffix
        {
            return Err(());
        }
        return Ok(Some(Entry {
            name: name.to_owned(),
            kind,
            plugin_hint,
            logical_bytes: None,
            status: Status::Unverified,
        }));
    }
    Ok(None)
}

// All descendants are opened relative to an already pinned directory. Use
// the transaction's full identity check, including Windows FILE_ID_INFO.
fn child(parent: &Dir, name: &OsStr) -> io::Result<(Dir, BundleIdentity)> {
    let handle = parent.open_dir_nofollow(name)?.into_std_file();
    let identity = bundle_handle_identity(&handle)?;
    Ok((Dir::from_std_file(handle), identity))
}

fn checked_directory(
    parent: &Dir,
    name: &OsStr,
    volume: u64,
    remaining: &mut usize,
    depth: usize,
) -> Result<u64, Status> {
    if depth > MAX_DEPTH {
        return Err(Status::Limit);
    }
    let (dir, identity) = child(parent, name).map_err(|_| Status::Unverified)?;
    if identity.volume != volume {
        return Err(Status::Unverified);
    }
    let mut bytes = 0u64;
    for entry in dir.entries().map_err(|_| Status::Unverified)? {
        *remaining = remaining.checked_sub(1).ok_or(Status::Limit)?;
        let entry = entry.map_err(|_| Status::Unverified)?;
        let metadata = entry.metadata().map_err(|_| Status::Unverified)?;
        #[cfg(windows)]
        {
            use cap_std::fs::MetadataExt;
            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(Status::Unverified);
            }
        }
        let size = if metadata.is_file() {
            metadata.len()
        } else if metadata.is_dir() {
            checked_directory(&dir, &entry.file_name(), volume, remaining, depth + 1)?
        } else {
            return Err(Status::Unverified);
        };
        bytes = bytes.checked_add(size).ok_or(Status::Limit)?;
    }
    // Compare while the original handle is still held so its identity cannot
    // be recycled between opens. Never return a replacement's apparent size.
    verify_name(parent, name, identity)?;
    Ok(bytes)
}

fn verify_name(parent: &Dir, name: &OsStr, expected: BundleIdentity) -> Result<(), Status> {
    match child(parent, name) {
        Ok((_, observed)) if observed == expected => Ok(()),
        _ => Err(Status::Changed),
    }
}

/// Inspect the operator-selected data directory without reading any file
/// contents, creating directories, loading config, or contacting the Host.
pub fn inspect(data_dir: &Path) -> io::Result<Report> {
    let data = Dir::open_ambient_dir(data_dir, ambient_authority())?;
    let plugins = OsStr::new("plugins");
    let (root, identity) = match child(&data, plugins) {
        Ok(pair) => pair,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Report::empty()),
        Err(e) => return Err(e),
    };
    let report = inspect_root(
        &root,
        identity.volume,
        MAX_ROOT_ENTRIES,
        MAX_BUNDLES,
        MAX_DESCENDANTS,
    )?;
    if verify_name(&data, plugins, identity).is_err() {
        return Err(io::Error::other(
            "plugin directory changed during inspection",
        ));
    }
    Ok(report)
}

fn inspect_root(
    root: &Dir,
    volume: u64,
    root_limit: usize,
    row_limit: usize,
    mut remaining: usize,
) -> io::Result<Report> {
    let mut report = Report::empty();
    for (index, entry) in root.entries()?.enumerate() {
        if index >= root_limit {
            report.complete = false;
            break;
        }
        match classify(&entry?.file_name()) {
            Ok(Some(row)) => report.entries.push(row),
            Ok(None) => (),
            Err(()) => {
                report.unrecognized_names += 1;
                report.complete = false;
            }
        }
    }
    report.entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    if report.entries.len() > row_limit {
        report.entries.truncate(row_limit);
        report.complete = false;
    }
    for row in &mut report.entries {
        let result = checked_directory(root, row.name.as_ref(), volume, &mut remaining, 0);
        match result {
            Ok(bytes) => {
                if let Some(total) = report.logical_bytes.checked_add(bytes) {
                    report.logical_bytes = total;
                    row.logical_bytes = Some(bytes);
                    row.status = Status::Measured;
                } else {
                    report.complete = false;
                    row.status = Status::Limit;
                }
            }
            Err(status) => {
                report.complete = false;
                row.status = status;
            }
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    const ID: &str = "569ba7f9-678c-4290-a940-5abe138feec9";

    #[test]
    fn reports_only_transaction_names_and_measures_metadata_on_restart() {
        let home = tempfile::tempdir().unwrap();
        let plugins = home.path().join("plugins");
        assert!(inspect(home.path()).unwrap().entries.is_empty());
        assert!(!plugins.exists());
        fs::create_dir(&plugins).unwrap();
        for name in ["installed.json", ".private", "hello-plugin"] {
            fs::write(plugins.join(name), "private").unwrap();
        }
        let names = [
            "backup-my-plugin",
            "candidate-my-plugin",
            "rejected-staging",
            "retired-my-plugin",
            "rollback-my-plugin",
            "staging",
        ];
        for name in names {
            let nested = plugins.join(format!(".{name}-{ID}")).join("private");
            fs::create_dir_all(&nested).unwrap();
            fs::write(nested.join("private"), b"private").unwrap();
        }
        let check = || {
            let report = inspect(home.path()).unwrap();
            assert!(report.complete);
            assert_eq!(report.entries.len(), 6);
            assert_eq!(report.logical_bytes, 42);
            for (row, name) in report.entries.iter().zip(names) {
                assert_eq!(row.name, format!(".{name}-{ID}"));
                assert_eq!(row.logical_bytes, Some(7));
                assert_eq!(row.status, Status::Measured);
                assert_eq!(
                    row.plugin_hint.as_deref(),
                    name.ends_with("my-plugin").then_some("my-plugin")
                );
            }
            let json = serde_json::to_string(&report).unwrap();
            assert!(!json.contains("private"));
            json
        };
        assert_eq!(check(), check());
    }

    #[test]
    fn malformed_names_and_non_directories_are_never_measured() {
        let home = tempfile::tempdir().unwrap();
        let plugins = home.path().join("plugins");
        fs::create_dir(&plugins).unwrap();
        for name in [
            ".retired-private".to_string(),
            format!(".backup-PRIVATE-{ID}"),
            format!(".staging-private-{ID}"),
            format!(".candidate-ä{ID}"),
        ] {
            fs::create_dir(plugins.join(name)).unwrap();
        }
        fs::write(plugins.join(format!(".staging-{ID}")), "private").unwrap();
        let report = inspect(home.path()).unwrap();
        assert!(!report.complete);
        assert_eq!(report.unrecognized_names, 4);
        assert_eq!(report.entries.len(), 1);
        assert_eq!(report.entries[0].status, Status::Unverified);
        assert_eq!(report.entries[0].logical_bytes, None);
        assert!(!serde_json::to_string(&report)
            .unwrap()
            .to_lowercase()
            .contains("private"));
    }

    #[test]
    fn limits_report_incomplete_totals_and_never_count_partial_bundles() {
        let root = tempfile::tempdir().unwrap();
        let dir = Dir::open_ambient_dir(root.path(), ambient_authority()).unwrap();
        let volume = bundle_handle_identity(&dir.try_clone().unwrap().into_std_file())
            .unwrap()
            .volume;
        for prefix in ["retired-demo", "candidate-demo"] {
            let path = root.path().join(format!(".{prefix}-{ID}"));
            fs::create_dir(&path).unwrap();
            fs::write(path.join("one"), b"123").unwrap();
            fs::write(path.join("two"), b"123").unwrap();
        }
        assert!(!inspect_root(&dir, volume, 1, 5, 10).unwrap().complete);
        let rows = inspect_root(&dir, volume, 2, 1, 10).unwrap();
        assert!(!rows.complete);
        assert_eq!(rows.entries.len(), 1);
        assert_eq!(rows.entries[0].kind, "candidate");
        let part = inspect_root(&dir, volume, 2, 2, 3).unwrap();
        assert!(!part.complete);
        assert_eq!(part.logical_bytes, 6);
        assert_eq!(part.entries[1].status, Status::Limit);
        assert_eq!(part.entries[1].logical_bytes, None);
        let deep = root
            .path()
            .join(&rows.entries[0].name)
            .join("d/".repeat(MAX_DEPTH + 1));
        fs::create_dir_all(deep).unwrap();
        assert_eq!(
            inspect_root(&dir, volume, 2, 2, 100).unwrap().entries[0].status,
            Status::Limit
        );
    }

    #[test]
    fn replaced_directory_is_preserved_and_fails_identity_check() {
        let root = tempfile::tempdir().unwrap();
        let dir = Dir::open_ambient_dir(root.path(), ambient_authority()).unwrap();
        let name = OsStr::new("candidate");
        let path = root.path().join(name);
        fs::create_dir(&path).unwrap();
        let (_held, id) = child(&dir, name).unwrap();
        // Windows pins the directory against rename while open. Keep the
        // displaced directory alive for the identity comparison on all hosts.
        #[cfg(windows)]
        drop(_held);
        let original = root.path().join("old");
        fs::rename(&path, &original).unwrap();
        fs::create_dir(&path).unwrap();
        fs::write(path.join("replacement"), b"private").unwrap();
        assert_eq!(verify_name(&dir, name, id), Err(Status::Changed));
        assert!(original.is_dir() && path.join("replacement").exists());
    }

    #[cfg(unix)]
    #[test]
    fn never_follows_symlinks_at_any_level() {
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("secret"), b"secret").unwrap();
        let plugins = home.path().join("plugins");
        symlink(outside.path(), &plugins).unwrap();
        assert!(inspect(home.path()).is_err());
        fs::remove_file(&plugins).unwrap();
        fs::create_dir(&plugins).unwrap();
        symlink(outside.path(), plugins.join(format!(".backup-demo-{ID}"))).unwrap();
        let nested = plugins.join(format!(".candidate-demo-{ID}"));
        fs::create_dir(&nested).unwrap();
        symlink(outside.path(), nested.join("linked")).unwrap();
        let other = plugins.join(format!(".rollback-demo-{ID}"));
        fs::create_dir(&other).unwrap();
        symlink(outside.path().join("secret"), other.join("file")).unwrap();
        let report = inspect(home.path()).unwrap();
        assert!(!report.complete);
        assert_eq!(report.logical_bytes, 0);
        assert_eq!(report.entries.len(), 3);
        assert!(report
            .entries
            .iter()
            .all(|e| e.status == Status::Unverified));
    }
}
