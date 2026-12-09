use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use bamboo_agent_core::workspace_state::WorkspaceResolver;

use crate::error::AppError;

pub(super) const DEFAULT_MAX_DEPTH: usize = 6;
pub(super) const DEFAULT_MAX_ENTRIES: usize = 2000;
pub(super) const MAX_ALLOWED_ENTRIES: usize = 10000;

const IGNORED_DIRS: [&str; 10] = [
    ".git",
    "node_modules",
    "target",
    "dist",
    "build",
    ".next",
    ".turbo",
    ".cache",
    ".idea",
    ".vscode",
];

/// Validates and canonicalizes a workspace path to prevent directory traversal attacks.
pub(super) fn validate_workspace_path(input_path: &str) -> Result<PathBuf, AppError> {
    let trimmed = input_path.trim();

    if trimmed.is_empty() {
        return Err(AppError::BadRequest("Path cannot be empty".to_string()));
    }

    // Basic path traversal check before canonicalization.
    if trimmed.contains("..") {
        return Err(AppError::BadRequest(
            "Path cannot contain '..' sequences".to_string(),
        ));
    }

    let path = PathBuf::from(trimmed);
    let canonical = path.canonicalize().map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            AppError::NotFound(format!("Path does not exist: {trimmed}"))
        } else {
            AppError::BadRequest(format!("Invalid path: {error}"))
        }
    })?;

    Ok(canonical)
}

pub(super) fn confined_folder_root(
    resolver: &WorkspaceResolver,
) -> Result<Option<PathBuf>, AppError> {
    resolver
        .workspace_root_config()
        .filter(|config| config.confine)
        .map(|config| config.root.canonicalize().map_err(scoped_folder_error))
        .transpose()
}

pub(super) fn resolve_workspace_folder(
    path: &Path,
    root: Option<&Path>,
) -> Result<PathBuf, AppError> {
    if !path.is_absolute() {
        return Err(AppError::BadRequest(
            "Select an existing absolute directory".to_string(),
        ));
    }
    let path = path.canonicalize().map_err(scoped_folder_error)?;
    if root.is_some_and(|root| !path.starts_with(root)) {
        return Err(AppError::Forbidden(
            "This directory is outside the configured workspace root".to_string(),
        ));
    }
    Ok(path)
}

pub(super) fn scoped_folder_error(error: io::Error) -> AppError {
    match error.kind() {
        ErrorKind::NotFound | ErrorKind::NotADirectory => AppError::NotFound("Folder".to_string()),
        ErrorKind::PermissionDenied => AppError::Forbidden("Cannot open this folder".to_string()),
        _ => error.into(),
    }
}

pub(super) fn home_dir() -> Result<PathBuf, AppError> {
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .ok_or_else(|| AppError::InternalError(anyhow::anyhow!("HOME not set")))?;
    Ok(PathBuf::from(home))
}

pub(super) fn should_skip_entry(name: &str, is_dir: bool, include_hidden: bool) -> bool {
    if !include_hidden && name.starts_with('.') {
        return true;
    }
    if is_dir && IGNORED_DIRS.iter().any(|ignored| ignored == &name) {
        return true;
    }
    false
}

pub(super) fn to_display_name(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .to_string()
}
