//! During a stable running Root, the runtime sidecar can name the control
//! projection of Main. One durable Main publication then commits both planes.
//! Installation is legal only when the old projection already equals the
//! entire old sidecar. A standalone runtime write replaces the reference.
use super::{
    compact_main::{self, CompactMainAuthority},
    history_log, runtime_sidecar_snapshot, SessionControlPlane, RUNTIME_SIDECAR_FILE,
};
use bamboo_domain::{AgentStatusState, ResultContext, Session};
use std::{
    io::{self, Read},
    path::Path,
};

const MAGIC: &[u8] = b"\0BRT1";
const LIMIT: usize = 4 * 1024 * 1024;
fn invalid() -> io::Error {
    crate::invalid_data("invalid Main runtime reference")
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
    if !session.has_ordinary_root_authority()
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
    if !session.has_ordinary_root_authority() {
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

// Main may be atomically replaced while its file is being opened. Only a
// changed directory entry can justify retrying this current-view read.
#[cfg(unix)]
fn open_current_main(
    path: &Path,
    mut open: impl FnMut(&Path) -> io::Result<std::fs::File>,
) -> io::Result<std::fs::File> {
    use std::os::unix::fs::MetadataExt;

    let generation = || {
        let meta = std::fs::symlink_metadata(path).ok()?;
        meta.is_file().then(|| (meta.dev(), meta.ino()))
    };
    let mut before = generation();
    for _ in 0..=history_log::MAX_REPLACEMENTS {
        let error = match open(path) {
            Err(e) if e.kind() == io::ErrorKind::InvalidData => e,
            result => return result,
        };
        let current = generation();
        if before.is_none() || current.is_none() || before == current {
            return Err(error);
        }
        before = current;
    }
    // load_session can now wait behind the writer and restart the whole read.
    Err(io::Error::new(
        io::ErrorKind::WouldBlock,
        history_log::HistoryReplaced,
    ))
}

fn read_bounded(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    #[cfg(unix)]
    let file = open_current_main(path, |path| history_log::open(path, false))?;
    #[cfg(not(unix))]
    let file = history_log::open(path, false)?;
    file.take((LIMIT + 1) as u64).read_to_end(&mut bytes)?;
    if bytes.len() > LIMIT {
        return Err(invalid());
    }
    Ok(bytes)
}

/// Local to one full read. Only the bounded manifest is compared. Hydration
/// already validated the history referenced by those bytes.
pub(super) struct FullRead {
    manifest: Option<Vec<u8>>,
    framed: bool,
}

impl FullRead {
    pub(super) async fn load(path: &Path) -> io::Result<(Session, Self)> {
        tracing::trace!(target: "bamboo_storage::v2::cold_main", "Reading complete Session Main");
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let bytes = super::cold_main::read_plain(&path, usize::MAX)?;
            let hydrated = history_log::hydrate_snapshot(&path, bytes, usize::MAX)?;
            let framed = compact_main::validate_full_main(&hydrated.bytes)?.is_some();
            let raw = std::str::from_utf8(&hydrated.bytes).map_err(crate::invalid_data)?;
            let session = serde_json::from_str(raw)
                .map_err_context("invalid session.json", io::Error::other)?;
            // Move the original buffer for this one comparison. Keep only
            // bounded Main bytes, never the expanded JSONL transcript.
            let manifest = hydrated.manifest.unwrap_or(hydrated.bytes);
            let manifest = (manifest.len() <= LIMIT).then_some(manifest);
            Ok((session, Self { manifest, framed }))
        })
        .await?
    }

    /// The marker can remain identical across many checkpoints. Reopen with
    /// the normal link and size checks, then require the same decoded Main
    /// before using the already validated control fields. On replacement,
    /// load_session repeats both halves under its existing writer guard.
    pub(super) async fn project(
        self,
        side: &Path,
        main: &Session,
        marker: &[u8],
    ) -> io::Result<Box<Session>> {
        let path = side.with_file_name("session.json");
        tokio::task::spawn_blocking(move || {
            let bytes = super::cold_main::decode_bounded(read_bounded(&path)?, LIMIT)?;
            if self.manifest.as_deref() != Some(bytes.as_slice()) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    history_log::HistoryReplaced,
                ));
            }
            if !self.framed {
                return Err(invalid());
            }
            Ok(())
        })
        .await??;
        project(main, marker).map(Box::new)
    }
}

pub(super) fn read_main(
    side: &Path,
    proof: Option<&super::control_main::ProofCache>,
) -> io::Result<Session> {
    let path = side.with_file_name("session.json");
    let bytes = read_bounded(&path)?;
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
pub(super) async fn projected(path: &Path, marker: Vec<u8>) -> io::Result<Box<Session>> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || project(&read_main(&path, None)?, &marker).map(Box::new))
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[tokio::test]
    async fn full_read_requires_a_bounded_framed_main_and_the_exact_marker() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let side = home.path().join(RUNTIME_SIDECAR_FILE);
        let path = home.path().join("session.json");
        let mut root = Session::new("linked-inline", "model");
        let mut run = bamboo_domain::AgentRuntimeState::new("same-run");
        run.status = AgentStatusState::Running;
        root.agent_runtime_state = Some(run);
        let marker = reference(&root)?.unwrap();
        let bytes = compact_main::serialize_main(&root)?;
        for stored in [super::super::cold_main::encode(&bytes)?, bytes] {
            fs::write(&path, stored)?;
            let (session, read) = FullRead::load(&path).await?;
            let projected = read.project(&side, &session, &marker).await?;
            assert_eq!(
                canonical(&projected)?,
                canonical(&project(&read_main(&side, None)?, &marker)?)?
            );
            let (_, read) = FullRead::load(&path).await?;
            let mut changed = marker.clone();
            changed.push(b' ');
            assert_eq!(
                read.project(&side, &session, &changed)
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        let legacy = serde_json::to_vec(&root)?;
        root.add_message(bamboo_domain::Message::user("x".repeat(LIMIT)));
        let large = compact_main::serialize_main(&root)?;
        for stored in [legacy, super::super::cold_main::encode(&large)?, large] {
            fs::write(&path, stored)?;
            let (session, read) = FullRead::load(&path).await?;
            assert_eq!(
                read.project(&side, &session, &marker)
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn main_open_follows_replacement_but_preserves_stable_errors() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let main = home.path().join("session.json");
        let next = home.path().join("next");
        fs::write(&main, b"old")?;
        fs::write(&next, b"new")?;
        let mut attempts = 0;
        let mut file = open_current_main(&main, |path| {
            attempts += 1;
            if attempts == 1 {
                // The descriptor belongs to the retired Main by the time
                // the opener reports its error.
                let _old = fs::File::open(path)?;
                fs::rename(&next, path)?;
                return Err(io::ErrorKind::InvalidData.into());
            }
            history_log::open(path, false)
        })?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        assert_eq!(bytes, b"new");
        assert_eq!(attempts, 2);

        let mut attempts = 0;
        let error = open_current_main(&main, |_| {
            attempts += 1;
            Err(io::ErrorKind::InvalidData.into())
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(attempts, 1);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn continuous_main_replacement_requests_a_stable_read() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let main = home.path().join("session.json");
        let next = home.path().join("next");
        fs::write(&main, b"first")?;
        let mut attempts = 0;
        let error = open_current_main(&main, |path| {
            attempts += 1;
            fs::write(&next, b"new")?;
            fs::rename(&next, path)?;
            Err(io::ErrorKind::InvalidData.into())
        })
        .unwrap_err();
        assert!(history_log::history_was_replaced(&error));
        assert_eq!(attempts, history_log::MAX_REPLACEMENTS + 1);
        Ok(())
    }
}
