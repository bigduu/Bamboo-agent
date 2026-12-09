use actix_web::{web, HttpResponse};
use std::path::Path;

use crate::app_state::AppState;
use crate::error::AppError;

use super::super::path::{
    confined_folder_root, home_dir, resolve_workspace_folder, scoped_folder_error,
    should_skip_entry, to_display_name, validate_workspace_path, DEFAULT_MAX_DEPTH,
    DEFAULT_MAX_ENTRIES, MAX_ALLOWED_ENTRIES,
};
use super::super::types::{
    BrowseFolderRequest, BrowseFolderResponse, FolderItem, WorkspaceFileEntry,
    WorkspaceFilesRequest,
};

pub async fn browse_folder(
    app_state: web::Data<AppState>,
    payload: web::Json<BrowseFolderRequest>,
) -> Result<HttpResponse, AppError> {
    let scoped = payload.scope.is_some();
    let root = if scoped {
        confined_folder_root(&app_state.workspace_resolver)?
    } else {
        None
    };
    let target_path = match payload
        .path
        .as_deref()
        .filter(|path| !path.trim().is_empty())
    {
        Some(path) if scoped => resolve_workspace_folder(Path::new(path), root.as_deref())?,
        Some(path) => validate_workspace_path(path)?,
        None => match &root {
            Some(root) => root.clone(),
            None if scoped => resolve_workspace_folder(&home_dir()?, None)?,
            None => home_dir()?,
        },
    };
    let display = |path: &Path| {
        if scoped {
            bamboo_config::paths::path_to_display_string(path)
        } else {
            path_to_string(path)
        }
    };

    let folder_error = |error| {
        if scoped {
            scoped_folder_error(error)
        } else {
            error.into()
        }
    };
    let metadata = tokio::fs::metadata(&target_path)
        .await
        .map_err(folder_error)?;
    if !metadata.is_dir() {
        return Err(AppError::NotFound("Folder".to_string()));
    }

    let mut entries = tokio::fs::read_dir(&target_path)
        .await
        .map_err(folder_error)?;
    let mut folders = Vec::new();
    while let Some(entry) = entries.next_entry().await.map_err(folder_error)? {
        let file_type = entry.file_type().await.map_err(folder_error)?;
        if !file_type.is_dir() {
            continue;
        }
        let path = entry.path();
        let name = path
            .file_name()
            .and_then(|segment| segment.to_str())
            .unwrap_or_default()
            .to_string();
        folders.push(FolderItem {
            name,
            path: display(&path),
        });
    }
    folders.sort_by_key(|f| f.name.to_lowercase());

    let within_root = |path: &Path| root.as_ref().is_none_or(|root| path.starts_with(root));
    let parent_path = target_path
        .parent()
        .filter(|path| within_root(path))
        .map(display);
    let breadcrumbs = if scoped {
        let mut breadcrumbs: Vec<_> = target_path
            .ancestors()
            .take_while(|path| within_root(path))
            .map(|path| FolderItem {
                name: path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .map(str::to_owned)
                    .unwrap_or_else(|| display(path)),
                path: display(path),
            })
            .collect();
        breadcrumbs.reverse();
        breadcrumbs
    } else {
        Vec::new()
    };
    Ok(HttpResponse::Ok().json(BrowseFolderResponse {
        current_path: display(&target_path),
        parent_path,
        folders,
        breadcrumbs,
    }))
}

pub async fn list_workspace_files(
    _app_state: web::Data<AppState>,
    payload: web::Json<WorkspaceFilesRequest>,
) -> Result<HttpResponse, AppError> {
    let root_path = validate_workspace_path(&payload.path)?;

    let metadata = match tokio::fs::metadata(&root_path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(AppError::NotFound("Workspace".to_string()));
        }
        Err(error) => return Err(AppError::StorageError(error)),
    };
    if !metadata.is_dir() {
        return Err(AppError::NotFound("Workspace".to_string()));
    }

    let max_depth = payload.max_depth.unwrap_or(DEFAULT_MAX_DEPTH);
    let mut max_entries = payload.max_entries.unwrap_or(DEFAULT_MAX_ENTRIES);
    if max_entries > MAX_ALLOWED_ENTRIES {
        max_entries = MAX_ALLOWED_ENTRIES;
    }
    let include_hidden = payload.include_hidden.unwrap_or(false);

    let mut files = Vec::new();
    let mut stack = vec![(root_path.clone(), 0_usize)];
    while let Some((current_path, depth)) = stack.pop() {
        let mut entries = tokio::fs::read_dir(&current_path).await?;
        while let Some(entry) = entries.next_entry().await? {
            let file_type = entry.file_type().await?;
            if file_type.is_symlink() {
                continue;
            }

            let name = entry.file_name().to_string_lossy().to_string();
            let is_dir = file_type.is_dir();
            if should_skip_entry(&name, is_dir, include_hidden) {
                continue;
            }

            let path = entry.path();
            if is_dir {
                if depth < max_depth {
                    stack.push((path, depth + 1));
                }
                continue;
            }

            files.push(WorkspaceFileEntry {
                name: to_display_name(&root_path, &path),
                path: path.to_string_lossy().to_string(),
                is_directory: false,
            });

            if files.len() >= max_entries {
                return Ok(HttpResponse::Ok().json(files));
            }
        }
    }

    Ok(HttpResponse::Ok().json(files))
}

fn path_to_string(path: &Path) -> String {
    path.to_string_lossy().to_string()
}
