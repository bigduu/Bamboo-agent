//! During a stable running Root, the runtime sidecar can name the control
//! projection of Main. One durable Main publication then commits both planes.
//! Installation is legal only when the old projection already equals the
//! entire old sidecar. A standalone runtime write replaces the reference.
use super::{
    compact_main::{self, CompactMainAuthority},
    history_log, runtime_sidecar_snapshot, SessionControlPlane, RUNTIME_SIDECAR_FILE,
};
use bamboo_domain::{AgentStatusState, Session, SessionKind};
use std::{
    io::{self, Read},
    path::Path,
};

const MAGIC: &[u8] = b"\0BRT1";
const LIMIT: usize = 4 * 1024 * 1024;
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Main runtime reference")
}

pub(super) fn linked(bytes: &[u8]) -> bool {
    // Reserve the NUL namespace. A torn or unknown reference must reach
    // strict identity/projection validation, never legacy JSON recovery.
    bytes.first() == Some(&0)
}

pub(super) fn reference(session: &Session) -> io::Result<Option<Vec<u8>>> {
    let Some(run) = session.agent_runtime_state.as_ref() else {
        return Ok(None);
    };
    if session.kind != SessionKind::Root
        || !session.authority_identity.is_ordinary()
        || run.status != AgentStatusState::Running
        || session.pending_question.is_some()
        || session
            .runtime_metadata
            .as_ref()
            .is_some_and(|m| m.managed_task_blocker.is_some())
    {
        return Ok(None);
    }
    let mut bytes = MAGIC.to_vec();
    serde_json::to_writer(
        &mut bytes,
        &(
            CompactMainAuthority::from_session(session)?,
            &run.run_id,
            &run.execution_id,
        ),
    )?;
    Ok(Some(bytes))
}

/// Compact identity readers must stay within their existing byte budget.
pub(super) fn identity(bytes: &[u8]) -> io::Result<Session> {
    let (authority, _, _): (CompactMainAuthority, String, Option<String>) =
        serde_json::from_slice(bytes.strip_prefix(MAGIC).ok_or_else(invalid)?)?;
    let session = authority.into_snapshot_session();
    if session.kind != SessionKind::Root || !session.authority_identity.is_ordinary() {
        return Err(invalid());
    }
    Ok(session)
}

pub(super) fn project(main: &Session, marker: &[u8]) -> io::Result<Session> {
    if reference(main)?.as_deref() != Some(marker) {
        return Err(invalid());
    }
    Ok(runtime_sidecar_snapshot(main))
}

fn control(bytes: &[u8]) -> io::Result<Session> {
    compact_main::validate_full_main(bytes)?.ok_or_else(invalid)?;
    Ok(serde_json::from_slice::<SessionControlPlane>(bytes)?.session)
}

fn read_main(side: &Path, proof: Option<&super::control_main::ProofCache>) -> io::Result<Session> {
    let path = side.with_file_name("session.json");
    let mut bytes = Vec::new();
    history_log::open(&path, false)?
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > LIMIT {
        return Err(invalid());
    }
    if let Some(fields) = proof.and_then(|p| p.linked_fields(&path, &bytes, LIMIT)) {
        tracing::debug!(target:"bamboo.session_persistence",phase="tool_control_generation_reused",
            "Validated current Main for the linked tool boundary");
        return Ok(fields);
    }
    control(&super::cold_main::decode_bounded(bytes, LIMIT)?)
}

pub(super) fn canonical(runtime: &Session) -> io::Result<Vec<u8>> {
    // Actor revalidation compares the projected bytes, including map order.
    let mut value = serde_json::to_value(runtime)?;
    value.sort_all_objects();
    Ok(serde_json::to_vec(&value)?)
}

/// The projection worker already owns the decoded manifest, and will
/// recheck both physical files under the writer before replacing either.
pub(super) fn resolve_manifest(manifest: &[u8], marker: &[u8]) -> io::Result<Vec<u8>> {
    canonical(&project(&control(manifest)?, marker)?)
}

pub(super) fn resolve(path: &Path, bytes: Vec<u8>) -> io::Result<Vec<u8>> {
    if !linked(&bytes) {
        return Ok(bytes);
    }
    let main = read_main(path, None)?;
    canonical(&project(&main, &bytes)?)
}

/// The linked representation already decoded a typed Main. Keep failures
/// resolving the reference distinct from recoverable legacy JSON errors.
pub(super) async fn projected(
    path: &Path,
    marker: Vec<u8>,
    proof: Option<super::control_main::ProofCache>,
) -> io::Result<Box<Session>> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        project(&read_main(&path, proof.as_ref())?, &marker).map(Box::new)
    })
    .await?
}

pub(super) async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let path = path.as_ref();
    let bytes = tokio::fs::read(path).await?;
    if !linked(&bytes) {
        return Ok(bytes);
    }
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || resolve(&path, bytes)).await?
}

pub(super) fn is_side(path: &Path) -> bool {
    path.file_name() == Some(std::ffi::OsStr::new(RUNTIME_SIDECAR_FILE))
}

pub(super) enum Publication {
    Separate,
    Install(Vec<u8>),
    Reuse,
}

pub(super) async fn plan(
    path: &Path,
    session: &Session,
    runtime: &Session,
    manifest_len: usize,
) -> io::Result<Publication> {
    if manifest_len > 1024 * 1024
        || runtime
            .runtime_metadata
            .as_ref()
            .is_some_and(|m| m.managed_task_blocker.is_some())
    {
        return Ok(Publication::Separate);
    }
    let Some(marker) = reference(session)? else {
        return Ok(Publication::Separate);
    };
    let raw = tokio::fs::read(path).await?;
    if raw == marker {
        return Ok(Publication::Reuse);
    }
    if linked(&raw) {
        return Ok(Publication::Separate);
    }
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let Ok(main) = read_main(&path, None) else {
            return Ok(Publication::Separate);
        };
        if reference(&main)?.as_deref() != Some(&marker)
            || serde_json::to_value(runtime_sidecar_snapshot(&main))?
                != serde_json::from_slice::<serde_json::Value>(&raw)?
        {
            return Ok(Publication::Separate);
        }
        Ok(Publication::Install(marker))
    })
    .await?
}
