//! A user-requested file read in the selected Session's persisted workspace.
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use actix_web::{
    http::{header, StatusCode},
    web, HttpRequest, HttpResponse,
};
use bamboo_config::paths::path_to_display_string;
use bamboo_domain::{ProjectId, ProjectStatus, SessionKind};
use bamboo_engine::project_context::{ProjectContextResolver, SessionProjectIdentity};
use bamboo_projects::ProjectStore;
use bamboo_storage::local_chat::DELEGATION_LINEAGE_ORIGIN;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use crate::{
    app_state::AppState,
    workspace_read::{open_regular_file, open_workspace},
};

const MAX_TEXT: u64 = 2 * 1024 * 1024;
const MAX_BINARY: u64 = 12 * 1024 * 1024;
const WORD_MAIN: &str =
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    expected_created_at: DateTime<Utc>,
    expected_workspace: String,
    expected_project_id: Option<ProjectId>,
    path: String,
}

pub(crate) fn resource() -> actix_web::Resource {
    web::resource("/sessions/{session_id}/file-preview")
        .app_data(web::JsonConfig::default().limit(24 * 1024))
        .route(web::post().to(handler))
}

async fn handler(
    state: web::Data<AppState>,
    req: HttpRequest,
    session_id: web::Path<String>,
    request: web::Json<Request>,
) -> HttpResponse {
    if !crate::handlers::agent::actor_snapshot::host_owner_authorized(&state, &req).await {
        return HttpResponse::Unauthorized().finish();
    }
    let mut reply = match preview(&state, &session_id, request.into_inner()).await {
        Ok((mime, bytes)) => HttpResponse::Ok()
            .content_type(mime)
            .insert_header(("Content-Disposition", "attachment"))
            .insert_header(("X-Content-Type-Options", "nosniff"))
            .insert_header(("Content-Security-Policy", "sandbox; default-src 'none'"))
            .body(bytes),
        Err(status) => HttpResponse::build(status).finish(),
    };
    reply.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    reply
}

type Preview = Result<(&'static str, Vec<u8>), StatusCode>;

async fn preview(state: &web::Data<AppState>, id: &str, request: Request) -> Preview {
    let guard = state.persistence.acquire_lock(id).await;
    let entry = state
        .session_store
        .get_index_entry(id)
        .await
        .ok_or(StatusCode::CONFLICT)?;
    if entry.session_origin.as_deref() == Some(DELEGATION_LINEAGE_ORIGIN) {
        return Err(StatusCode::FORBIDDEN);
    }
    if entry.kind != SessionKind::Root {
        let root = state
            .session_store
            .get_index_entry(&entry.root_session_id)
            .await
            .ok_or(StatusCode::FORBIDDEN)?;
        if root.kind != SessionKind::Root
            || root.session_origin.as_deref() == Some(DELEGATION_LINEAGE_ORIGIN)
        {
            return Err(StatusCode::FORBIDDEN);
        }
    }

    // Serialize against the same Session workspace switch as PATCH. Never
    // substitute the active Project, a fallback path, or the runtime cache.
    let session = state
        .storage
        .load_session_status(id)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .ok_or(StatusCode::CONFLICT)?;
    let project = match ProjectContextResolver::session_project_identity(&session) {
        SessionProjectIdentity::Invalid { .. } => return Err(StatusCode::FORBIDDEN),
        SessionProjectIdentity::Unassigned => None,
        SessionProjectIdentity::Assigned(id) => Some(id),
    };
    let workspace = session.workspace_path_meta().ok_or(StatusCode::CONFLICT)?;
    if session.id != id
        || session.created_at != entry.created_at
        || session.created_at != request.expected_created_at
        || session.kind != entry.kind
        || session.root_session_id != entry.root_session_id
        || session
            .metadata
            .get("session.origin.v1")
            .is_some_and(|v| v == DELEGATION_LINEAGE_ORIGIN)
        || project != request.expected_project_id
        || workspace != request.expected_workspace
    {
        return Err(StatusCode::CONFLICT);
    }

    let state = state.clone();
    web::block(move || {
        let root = Path::new(&workspace);
        if !root.is_absolute()
            || root.parent().is_none()
            || path_to_display_string(
                &state
                    .workspace_resolver
                    .preview_workspace_path(root.to_owned()),
            ) != workspace
        {
            return Err(StatusCode::FORBIDDEN);
        }
        let path = relative_path(root, &request.path)?;
        let file = root.join(&path);
        // A broadly selected parent folder must not make Host state previewable.
        let data = state
            .app_data_dir
            .canonicalize()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let data = PathBuf::from(path_to_display_string(&data));
        if file.starts_with(&data) && !root.starts_with(data.join("workspaces")) {
            return Err(StatusCode::FORBIDDEN);
        }
        check_ownership(&state.project_store, project.as_ref(), root, &file)?;
        let (mime, handle) = open_preview(root, &path)?;
        // A case-insensitive filesystem may resolve a different spelling of
        // a nested Project or Host directory. Require the registered spelling.
        #[cfg(any(target_os = "macos", windows))]
        if Path::new(&path_to_display_string(
            &file.canonicalize().map_err(|_| StatusCode::CONFLICT)?,
        )) != file
        {
            return Err(StatusCode::FORBIDDEN);
        }
        // The handle is fixed. Do not hold up a Session save during the read.
        drop(guard);
        read_preview(mime, handle)
    })
    .await
    .unwrap_or(Err(StatusCode::SERVICE_UNAVAILABLE))
}

// Validate both ends. An unassigned workspace may contain a registered
// Project further down the tree. Never repair or create a manifest on read.
fn check_ownership(
    store: &ProjectStore,
    project: Option<&ProjectId>,
    root: &Path,
    file: &Path,
) -> Result<(), StatusCode> {
    let index = store.index().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let manifests = index
        .projects
        .keys()
        .map(|id| store.get_read_only(id))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    for candidate in [root, file] {
        let owners = ProjectStore::workspace_owners_in_registry(&manifests, candidate)
            .map_err(|_| StatusCode::FORBIDDEN)?;
        match project {
            None if owners.is_empty() => {}
            Some(id)
                if owners
                    .iter()
                    .any(|p| p.id == *id && p.status == ProjectStatus::Active) => {}
            _ => return Err(StatusCode::FORBIDDEN),
        }
    }
    Ok(())
}

fn relative_path(root: &Path, raw: &str) -> Result<PathBuf, StatusCode> {
    if raw.is_empty() || raw.chars().any(char::is_control) || raw.starts_with("//") {
        return Err(StatusCode::FORBIDDEN);
    }
    let input = Path::new(raw);
    let relative = if input.is_absolute() {
        input
            .strip_prefix(root)
            .map_err(|_| StatusCode::FORBIDDEN)?
    } else {
        input
    };
    let mut path = PathBuf::new();
    for component in relative.components() {
        match component {
            Component::CurDir => continue,
            Component::Normal(name) => {
                let text = name.to_str().ok_or(StatusCode::FORBIDDEN)?;
                if text.starts_with('.') || text.contains([':', '\\']) || text.ends_with(['.', ' '])
                {
                    return Err(StatusCode::FORBIDDEN);
                }
                #[cfg(windows)]
                if crate::services::frontend_package::is_windows_reserved_name(text) {
                    return Err(StatusCode::FORBIDDEN);
                }
                path.push(name);
            }
            _ => return Err(StatusCode::FORBIDDEN),
        }
    }
    if path.as_os_str().is_empty() {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(path)
}

fn open_preview(root: &Path, path: &Path) -> Result<(&'static str, cap_std::fs::File), StatusCode> {
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let mime = match ext.as_str() {
        "docx" => WORD_MAIN,
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "txt" | "md" | "mdx" | "markdown" | "rst" | "log" | "csv" | "tsv" | "json" | "jsonl"
        | "toml" | "yaml" | "yml" | "xml" | "sql" | "rs" | "py" | "ts" | "tsx" | "js" | "jsx"
        | "mjs" | "cjs" | "css" | "scss" | "go" | "swift" | "sh" | "bash" | "zsh" | "fish"
        | "c" | "h" | "cpp" | "hpp" | "cs" | "java" | "kt" | "rb" | "php" | "lua" | "vue"
        | "svelte" | "dart" | "diff" | "patch" => "text/plain",
        _ => return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE),
    };
    let dir = open_workspace(root).map_err(|_| StatusCode::CONFLICT)?;
    let (file, _) =
        open_regular_file(dir, path.to_str().ok_or(StatusCode::FORBIDDEN)?).map_err(|error| {
            #[cfg(unix)]
            if error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error()) {
                return StatusCode::FORBIDDEN;
            }
            match error.kind() {
                io::ErrorKind::NotFound => StatusCode::NOT_FOUND,
                io::ErrorKind::PermissionDenied | io::ErrorKind::NotADirectory => {
                    StatusCode::FORBIDDEN
                }
                _ => StatusCode::SERVICE_UNAVAILABLE,
            }
        })?;
    Ok((mime, file))
}

fn read_preview(mime: &'static str, file: cap_std::fs::File) -> Preview {
    let max = if mime == "text/plain" {
        MAX_TEXT
    } else {
        MAX_BINARY
    };
    if file
        .metadata()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .len()
        > max
    {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let mut bytes = Vec::new();
    file.take(max + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if bytes.len() as u64 > max {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let valid = match mime {
        WORD_MAIN => return word_document(bytes),
        "application/pdf" => bytes.starts_with(b"%PDF-"),
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(b"\xff\xd8\xff"),
        "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
        _ => !bytes.contains(&0) && std::str::from_utf8(&bytes).is_ok(),
    };
    if !valid {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    Ok((mime, bytes))
}

// Decode one fixed OPC member in memory. Relationships, macros, media, and
// other parts never leave the Host. The viewer parses the document as inert XML.
fn word_document(package: Vec<u8>) -> Preview {
    const INVALID: StatusCode = StatusCode::UNSUPPORTED_MEDIA_TYPE;
    let mut zip = zip::ZipArchive::new(io::Cursor::new(package)).map_err(|_| INVALID)?;
    if zip.index_for_name("[Content_Types].xml").is_none() {
        return Err(INVALID);
    }
    let entry = zip.by_name("word/document.xml").map_err(|_| INVALID)?;
    if !entry.is_file() || entry.encrypted() || entry.name_raw() != b"word/document.xml" {
        return Err(INVALID);
    }
    let size = entry.size();
    if size > MAX_TEXT {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let mut xml = String::new();
    entry
        .take(MAX_TEXT + 1)
        .read_to_string(&mut xml)
        .map_err(|_| INVALID)?;
    if xml.len() as u64 > MAX_TEXT {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    if xml.len() as u64 != size
        || xml.contains('\0')
        || xml.contains("<!DOCTYPE")
        || xml.contains("<!ENTITY")
        || !(xml.contains("http://schemas.openxmlformats.org/wordprocessingml/2006/main")
            || xml.contains("http://purl.oclc.org/ooxml/wordprocessingml/main"))
    {
        return Err(INVALID);
    }
    Ok((WORD_MAIN, xml.into_bytes()))
}

#[cfg(test)]
mod tests;
