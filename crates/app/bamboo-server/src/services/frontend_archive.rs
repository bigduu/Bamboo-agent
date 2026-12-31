//! Portable ZIP paths, shared by the build script and external package loader.
use std::collections::{hash_map::Entry, HashMap};
use std::io;

pub(super) fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(crate) fn is_windows_reserved_name(component: &str) -> bool {
    let stem = component
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    let numbered_device = stem
        .strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"));

    matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) || matches!(
        numbered_device,
        Some("1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³")
    )
}

pub(super) fn validate_archive_path(path: &str) -> io::Result<()> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains(['\\', ':', '\0'])
    {
        return Err(invalid_data(format!(
            "frontend archive contains a non-portable path: {path:?}"
        )));
    }

    for component in path.split('/') {
        if component.is_empty()
            || component == "."
            || component == ".."
            || component.ends_with(['.', ' '])
            || component
                .bytes()
                .any(|byte| byte < b' ' || matches!(byte, b'<' | b'>' | b'"' | b'|' | b'?' | b'*'))
            || is_windows_reserved_name(component)
        {
            return Err(invalid_data(format!(
                "frontend archive contains an unsafe path: {path:?}"
            )));
        }
    }

    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ArchiveEntryKind {
    File,
    Directory,
}

struct RegisteredPath {
    spelling: String,
    kind: ArchiveEntryKind,
    // Also implied by a descendant, even when an explicit directory exists.
    required: bool,
}

#[derive(Default)]
pub(super) struct ArchivePaths(HashMap<String, RegisteredPath>);

impl ArchivePaths {
    pub(super) fn register(&mut self, path: &str, kind: ArchiveEntryKind) -> io::Result<()> {
        use ArchiveEntryKind::{Directory, File};
        let parents = path
            .match_indices('/')
            .map(|(end, _)| (&path[..end], Directory, true));
        for (name, kind, parent) in parents.chain([(path, kind, false)]) {
            let previous = match self.0.entry(name.to_lowercase()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(RegisteredPath {
                        spelling: name.to_owned(),
                        kind,
                        required: parent,
                    });
                    continue;
                }
            };
            let existing = &previous.spelling;
            if parent && previous.kind == File || previous.required && kind == File {
                let (file, directory) = if parent {
                    (existing.as_str(), name)
                } else {
                    (name, existing.as_str())
                };
                return Err(invalid_data(format!(
                    "frontend archive file {file:?} conflicts with required directory {directory:?}"
                )));
            }
            if existing != name {
                let subject = if parent || previous.required {
                    "directories"
                } else {
                    "paths"
                };
                return Err(invalid_data(format!(
                    "frontend archive {subject} {existing:?} and {name:?} collide on case-insensitive filesystems"
                )));
            }
            if previous.kind != kind {
                return Err(invalid_data(format!(
                    "frontend archive path {path:?} is both a file and a directory"
                )));
            }
            if kind == File {
                return Err(invalid_data(format!(
                    "frontend archive contains duplicate path {path:?}"
                )));
            }
            previous.required |= parent;
        }
        Ok(())
    }
}
