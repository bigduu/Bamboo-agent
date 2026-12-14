//! Bounded Host-only Assignment file port. No ambient Worker file executor.
use crate::{
    canonical_bytes, content_hash,
    service::{active_permit, validate_authority, validate_snapshot},
    *,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Component, Path},
};
mod proposal;
mod read_page;
pub use proposal::PatchSource;
pub use read_page::{ReadPageInfo, READ_SOURCE_BYTES_LIMIT};

pub const FILE_BYTES_LIMIT: usize = 16384;
// Includes the HostBridge's result envelope and JSON escaping. A raw file
// within FILE_BYTES_LIMIT can still exceed the existing SubAgent reply budget.
const FILE_REPLY_BYTES_LIMIT: usize = 16384;
const WRITE_PROGRESS_AT_MS: &str = "workspace_write_progress_at_ms";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "tool", deny_unknown_fields)]
pub enum FileOperation {
    Read {
        file_path: String,
    },
    ReadPage {
        file_path: String,
        offset_bytes: u64,
        max_bytes: usize,
        expected_sha256: Option<String>,
    },
    Write {
        file_path: String,
        content: String,
        expected_sha256: Option<String>,
    },
}
impl FileOperation {
    pub fn tool(&self) -> &'static str {
        match self {
            Self::Read { .. } | Self::ReadPage { .. } => "Read",
            Self::Write { .. } => "Write",
        }
    }
    fn path(&self) -> &str {
        match self {
            Self::Read { file_path }
            | Self::ReadPage { file_path, .. }
            | Self::Write { file_path, .. } => file_path,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileReply {
    pub content: Option<String>,
    pub sha256: String,
    pub artifact: Option<Artifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<ReadPageInfo>,
}

struct FileContents {
    bytes: Vec<u8>,
}

impl Snapshot {
    /// Sequence and physical completion time of the latest qualifying write
    /// for a current Assignment, bounded by the live Task's observation window.
    pub fn latest_workspace_write_progress(
        &self,
        assignment_id: &str,
        started_at_ms: u64,
        cutoff_ms: u64,
    ) -> Option<(u64, u64)> {
        let assignment = self.assignments.get(assignment_id)?;
        active_permit(self, assignment).ok()?;
        assignment
            .effects
            .iter()
            .filter_map(|(id, effect)| {
                let intent = effect.file_intent.as_ref()?;
                let artifact = effect.artifact.as_ref()?;
                let receipt = self.receipts.get(id)?;
                let at_ms = receipt.ids.get(WRITE_PROGRESS_AT_MS)?.parse::<u64>().ok()?;
                let confirmed_hash = effect
                    .provider_receipt
                    .as_deref()?
                    .strip_prefix("local-file:")?;
                (effect.state == EffectState::Succeeded
                    && confirmed_hash == artifact.sha256
                    && receipt.operation_id == *id
                    && receipt.principal == intent.principal
                    && receipt.request_hash == effect.action_fingerprint
                    && receipt.canonical_request == intent.canonical_request
                    && receipt.ids.get("artifact") == Some(&artifact.uri)
                    && receipt.ids.get("sha256") == Some(&artifact.sha256)
                    && (1..=assignment.updated_seq).contains(&receipt.committed_seq)
                    && at_ms > 0
                    && (started_at_ms..=cutoff_ms).contains(&at_ms))
                .then_some((receipt.committed_seq, at_ms))
            })
            .max_by_key(|(sequence, _)| *sequence)
    }
}

impl TicketService {
    /// Read-only Host preflight for a declared input. Use the Assignment Read
    /// path and file limits without collecting any source bytes or granting tools.
    pub fn verify_work_input(&self, workspace: &ExecutionWorkspace, relative: &str) -> Result<()> {
        if !valid_relative_input(relative) {
            return Err(Error::ScopeDenied("invalid worktree-relative input".into()));
        }
        let path = Path::new(&workspace.worktree).join(relative);
        let (dir, name) = {
            let store = self.inner.lock().expect("store mutex");
            let root = file_root(&store, workspace, &path)?;
            physical::parent(root, &path)?
        };
        physical::verify_read_source(&dir, &name)
    }

    /// Identity and tools come from a creation-fenced Host Run. Callers must
    /// preserve the native permission gate before this Rust-only port.
    pub fn workspace_file(
        &self,
        authority: &Authority,
        call_id: &str,
        op: &FileOperation,
    ) -> Result<FileReply> {
        self.workspace_file_inner(authority, call_id, op, None)
    }

    /// The source is verified under the same ledger lock as the create-only
    /// output. Only the resulting patch is journaled, never an in-place edit.
    pub fn workspace_patch(
        &self,
        authority: &Authority,
        call_id: &str,
        op: &FileOperation,
        source: &PatchSource,
    ) -> Result<FileReply> {
        self.workspace_file_inner(authority, call_id, op, Some(source))
    }

    fn workspace_file_inner(
        &self,
        authority: &Authority,
        call_id: &str,
        op: &FileOperation,
        source: Option<&PatchSource>,
    ) -> Result<FileReply> {
        let mut store = self.inner.lock().expect("store mutex");
        let snapshot = &store
            .published
            .as_ref()
            .ok_or_else(|| Error::AuthorityUnavailable("no verified snapshot".into()))?
            .1;
        validate_authority(authority, snapshot)?;
        let Principal::Worker { assignment_id, .. } = &authority.principal else {
            return Err(Error::ScopeDenied("Worker file capability required".into()));
        };
        let assignment = &snapshot.assignments[assignment_id];
        authority.worker(assignment)?;
        if call_id.is_empty() || call_id.len() > 128 || canonical_bytes(op)?.len() > 32768 {
            return Err(Error::InvalidTransition(
                "file callback budget exceeded".into(),
            ));
        }
        // Rendered bytes are the physical write intent. Keep the original
        // request identity separately so replay never depends on current files.
        let proposal_sha256 = if let Some(source) = source {
            let request = canonical_bytes(&(op, source))?;
            if request.len() > 32768 {
                return Err(Error::ContextBudgetExceeded);
            }
            Some(content_hash(&request))
        } else {
            None
        };
        let operation_id = format!(
            "worker-file/{}",
            content_hash(format!("{}:{call_id}", authority.identity()).as_bytes())
        );
        if let Some(receipt) = snapshot.receipts.get(&operation_id) {
            if receipt.principal != authority.identity() {
                return Err(Error::ScopeDenied("file receipt subject".into()));
            }
            let saved = assignment
                .effects
                .get(&operation_id)
                .and_then(|effect| effect.file_intent.as_ref())
                .and_then(|intent| intent.proposal_sha256.as_deref());
            if saved != proposal_sha256.as_deref()
                || (saved.is_none() && receipt.request_hash != content_hash(&canonical_bytes(op)?))
            {
                return Err(Error::IdempotencyConflict);
            }
            return Ok(FileReply {
                content: None,
                sha256: receipt.ids["sha256"].clone(),
                artifact: Some(Artifact {
                    uri: receipt.ids["artifact"].clone(),
                    sha256: receipt.ids["sha256"].clone(),
                }),
                page: None,
            });
        }
        if store.health != Health::Writable {
            return Err(Error::AuthorityUnavailable(format!("{:?}", store.health)));
        }
        active_permit(snapshot, assignment)?;
        let patch;
        let op = if let Some(source) = source {
            patch = proposal::render(&store, snapshot, assignment, op, source)?;
            &patch
        } else {
            op
        };
        let request_hash = content_hash(&canonical_bytes(op)?);
        if !assignment.allowed_tools.contains(op.tool()) {
            return Err(Error::ScopeDenied("file tool outside contract".into()));
        }
        if assignment.effects.contains_key(&operation_id) {
            return Err(Error::ResourceBlocked(
                "file effect outcome requires reconciliation; no automatic retry".into(),
            ));
        }
        let workspace = assignment.workspace.as_ref().ok_or_else(|| {
            Error::ScopeDenied("file capability has no isolated workspace".into())
        })?;
        let path = Path::new(op.path());
        let root = file_root(&store, workspace, path)?;
        let required_new_files = &snapshot.tickets[&assignment.work_id].required_new_files;
        if matches!(op, FileOperation::Write { .. })
            && !required_new_files.is_empty()
            && !path
                .strip_prefix(&workspace.worktree)
                .ok()
                .and_then(Path::to_str)
                .is_some_and(|relative| required_new_files.contains(relative))
        {
            return Err(Error::ScopeDenied(
                "Write target is outside the Work's declared new files".into(),
            ));
        }
        if matches!(op, FileOperation::Write { .. })
            && assignment.effects.values().any(|effect| {
                matches!(
                    effect.state,
                    EffectState::Started | EffectState::OutcomeUnknown
                )
            })
        {
            return Err(Error::ResourceBlocked(
                "unresolved Assignment effect; no new file writes".into(),
            ));
        }
        let (dir, name) = physical::parent(root, path)?;
        if let FileOperation::ReadPage {
            offset_bytes,
            max_bytes,
            expected_sha256,
            ..
        } = op
        {
            read_page::validate(*offset_bytes, *max_bytes, expected_sha256.as_deref())?;
            let source = physical::read_source(&dir, &name)?
                .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))?;
            return read_page::reply(
                source.bytes,
                *offset_bytes,
                *max_bytes,
                expected_sha256.as_deref(),
            );
        }
        let prior = physical::read(&dir, &name)?;
        if let FileOperation::Read { .. } = op {
            let bytes = prior
                .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))?
                .bytes;
            let sha256 = content_hash(&bytes);
            let content = String::from_utf8(bytes)
                .map_err(|_| Error::InvalidTransition("file is not UTF-8".into()))?;
            let reply = FileReply {
                content: Some(content),
                sha256,
                artifact: None,
                page: None,
            };
            if canonical_bytes(&serde_json::json!({"result": &reply}))?.len()
                > FILE_REPLY_BYTES_LIMIT
            {
                return Err(Error::ContextBudgetExceeded);
            }
            return Ok(reply);
        }
        let FileOperation::Write {
            content,
            expected_sha256,
            ..
        } = op
        else {
            unreachable!()
        };
        if content.len() > FILE_BYTES_LIMIT {
            return Err(Error::ContextBudgetExceeded);
        }
        if prior.as_ref().map(|file| content_hash(&file.bytes)) != *expected_sha256 {
            return Err(Error::RevisionConflict);
        }
        if prior.is_some() {
            return Err(Error::ScopeDenied(
                "existing-file replacement requires atomic content CAS and is unsupported; create a new file instead".into(),
            ));
        }
        let artifact = store.store_artifact(content.as_bytes())?;
        let mut started = snapshot.clone();
        started.seq += 1;
        started.schema = started.schema.max(4);
        let a = started
            .assignments
            .get_mut(assignment_id)
            .expect("verified Assignment");
        a.record_revision += 1;
        a.updated_seq = started.seq;
        a.effects.insert(
            operation_id.clone(),
            Effect {
                action_fingerprint: request_hash.clone(),
                state: EffectState::Started,
                provider_receipt: None,
                artifact: Some(artifact.clone()),
                file_intent: Some(FileWriteIntent {
                    proposal_sha256,
                    principal: authority.identity(),
                    canonical_request: String::from_utf8(canonical_bytes(op)?).expect("JSON UTF-8"),
                }),
            },
        );
        // Commit intent and complete immutable content before any physical write.
        validate_snapshot(&started)?;
        store.publish(started)?;
        // IO can fail after installation. Retain Started and the resource claim until
        // an actual stopped Run and explicit reconciliation are confirmed.
        physical::create_absent(&dir, &name, content.as_bytes())?;
        let observed_at_ms = chrono::Utc::now().timestamp_millis();
        let mut next = store.published.as_ref().expect("published start").1.clone();
        next.seq += 1;
        let a = next
            .assignments
            .get_mut(assignment_id)
            .expect("verified Assignment");
        a.record_revision += 1;
        a.updated_seq = next.seq;
        // A second path with identical bytes adds no new managed Artifact.
        let already_produced = a.effects.values().any(|effect| {
            effect.file_intent.is_some()
                && effect.state == EffectState::Succeeded
                && effect.artifact.as_ref() == Some(&artifact)
        });
        let effect = a.effects.get_mut(&operation_id).expect("durable intent");
        effect.state = EffectState::Succeeded;
        effect.provider_receipt = Some(format!("local-file:{}", artifact.sha256));
        let mut ids = BTreeMap::from([
            ("sha256".into(), artifact.sha256.clone()),
            ("artifact".into(), artifact.uri.clone()),
        ]);
        if !already_produced && observed_at_ms > 0 {
            ids.insert(WRITE_PROGRESS_AT_MS.into(), observed_at_ms.to_string());
        }
        let receipt = OperationReceipt {
            operation_id: operation_id.clone(),
            principal: authority.identity(),
            request_hash,
            canonical_request: String::from_utf8(canonical_bytes(op)?).expect("JSON UTF-8"),
            committed_seq: next.seq,
            ids,
        };
        next.receipts.insert(operation_id.clone(), receipt);
        validate_snapshot(&next)?;
        #[cfg(feature = "test-utils")]
        store.publish_operation(next, &operation_id)?;
        #[cfg(not(feature = "test-utils"))]
        store.publish(next)?;
        Ok(FileReply {
            content: None,
            sha256: artifact.sha256.clone(),
            artifact: Some(artifact),
            page: None,
        })
    }
}

pub(crate) fn valid_relative_input(path: &str) -> bool {
    path.len() <= 256
        && !path.contains(['\\', ':'])
        && !path.chars().any(char::is_control)
        && path.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && !part.eq_ignore_ascii_case(".git")
                && !part.eq_ignore_ascii_case(".bamboo")
        })
}

fn file_root<'a>(
    store: &store::FileStore,
    workspace: &'a ExecutionWorkspace,
    path: &Path,
) -> Result<&'a Path> {
    let worktree = Path::new(&workspace.worktree);
    let relative = path
        .strip_prefix(worktree)
        .map_err(|_| Error::ScopeDenied("file outside Assignment worktree".into()))?;
    let is_control_name = |name: &std::ffi::OsStr| {
        name.to_str().is_some_and(|name| {
            name.eq_ignore_ascii_case(".git") || name.eq_ignore_ascii_case(".bamboo")
        })
    };
    if !path.is_absolute()
        || path
            .components()
            .any(|c| !matches!(c, Component::RootDir | Component::Normal(_)))
        // The frozen worktree may live under the Host's .bamboo/worktrees.
        // Protect controls relative to that worktree, not the narrower write
        // root: declaring a nested control directory must not authorize it.
        || worktree.file_name().is_some_and(is_control_name)
        || relative
            .components()
            .any(|c| matches!(c, Component::Normal(name) if is_control_name(name)))
        || path.components().any(|c| {
            matches!(c, Component::Normal(n) if n.to_str().is_some_and(|name|
                name.eq_ignore_ascii_case(".git")))
        })
    {
        return Err(Error::ScopeDenied(
            "file path must be absolute without traversal, .git or workspace .bamboo controls"
                .into(),
        ));
    }
    let root = workspace
        .write_roots
        .iter()
        .map(Path::new)
        .find(|root| path.starts_with(root))
        .ok_or_else(|| Error::ScopeDenied("file outside Assignment write roots".into()))?;
    if store.root().starts_with(root) || root.starts_with(store.root()) {
        return Err(Error::ScopeDenied(
            "TicketStore cannot be a Worker file root".into(),
        ));
    }
    Ok(root)
}

pub(crate) fn observed_hash(
    store: &store::FileStore,
    workspace: &ExecutionWorkspace,
    file_path: &str,
) -> Result<Option<String>> {
    let path = Path::new(file_path);
    let root = file_root(store, workspace, path)?;
    let (dir, name) = physical::parent(root, path)?;
    Ok(physical::read(&dir, &name)?.map(|file| content_hash(&file.bytes)))
}

/// Read-only preflight. The physical Write still uses atomic no-replace.
pub(crate) fn verify_new_output(
    store: &store::FileStore,
    workspace: &ExecutionWorkspace,
    relative: &str,
) -> Result<()> {
    if !valid_relative_input(relative) {
        return Err(Error::ScopeDenied(
            "invalid worktree-relative output".into(),
        ));
    }
    let path = Path::new(&workspace.worktree).join(relative);
    let root = file_root(store, workspace, &path)?;
    let (dir, name) = physical::parent(root, &path).map_err(|error| {
        if matches!(&error, Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound) {
            Error::ResourceBlocked(format!(
                "Prepare the parent directory for new Work file {relative}"
            ))
        } else {
            error
        }
    })?;
    if physical::exists(&dir, &name)? {
        return Err(Error::ResourceBlocked(format!(
            "Required new Work file {relative} already exists in the assigned worktree"
        )));
    }
    Ok(())
}

#[cfg(unix)]
mod physical {
    use super::*;
    use std::{
        ffi::CString,
        fs::{File, Permissions},
        io::{Read, Write},
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::{
                ffi::OsStrExt,
                fs::{MetadataExt, PermissionsExt},
            },
        },
    };
    fn name(value: &std::ffi::OsStr) -> Result<CString> {
        CString::new(value.as_bytes()).map_err(|_| Error::ScopeDenied("NUL in file path".into()))
    }
    fn open(parent: &File, name: &CString, flags: i32) -> Result<File> {
        // The parent owns a live directory FD; the returned FD is exclusively
        // owned by File. No symlink is followed at any path component.
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0o600,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }
    pub fn parent(root: &Path, path: &Path) -> Result<(File, CString)> {
        let mut dir = File::open("/")?;
        for component in root.components() {
            match component {
                Component::RootDir => {}
                Component::Normal(part) => {
                    dir = open(&dir, &name(part)?, libc::O_RDONLY | libc::O_DIRECTORY)?;
                }
                _ => return Err(Error::ScopeDenied("invalid write root".into())),
            }
        }
        let relative = path
            .strip_prefix(root)
            .map_err(|_| Error::ScopeDenied("outside root".into()))?;
        let mut parts = relative.components().peekable();
        while let Some(part) = parts.next() {
            let Component::Normal(part) = part else {
                return Err(Error::ScopeDenied("invalid file path".into()));
            };
            let part = name(part)?;
            if parts.peek().is_none() {
                return Ok((dir, part));
            }
            dir = open(&dir, &part, libc::O_RDONLY | libc::O_DIRECTORY)?;
        }
        Err(Error::ScopeDenied("file path is a write root".into()))
    }
    pub(super) fn read(dir: &File, name: &CString) -> Result<Option<FileContents>> {
        read_bounded(dir, name, FILE_BYTES_LIMIT, false)
    }
    pub(super) fn read_source(dir: &File, name: &CString) -> Result<Option<FileContents>> {
        read_bounded(dir, name, READ_SOURCE_BYTES_LIMIT, true)
    }
    pub(super) fn verify_read_source(dir: &File, name: &CString) -> Result<()> {
        open_bounded(dir, name, READ_SOURCE_BYTES_LIMIT)?
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound).into())
            .map(|_| ())
    }
    pub(super) fn exists(dir: &File, name: &CString) -> Result<bool> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        // Inspect the directory entry without following a symlink or opening
        // a potentially special file. The result is only an admission check.
        if unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } == 0
        {
            return Ok(true);
        }
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::NotFound {
            Ok(false)
        } else {
            Err(error.into())
        }
    }
    fn open_bounded(
        dir: &File,
        name: &CString,
        limit: usize,
    ) -> Result<Option<(File, std::fs::Metadata)>> {
        let file = match open(dir, name, libc::O_RDONLY | libc::O_NONBLOCK) {
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            other => other?,
        };
        let meta = file.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 {
            return Err(Error::ScopeDenied(
                "only regular unlinked files are supported".into(),
            ));
        }
        if meta.len() > limit as u64 {
            return Err(Error::ContextBudgetExceeded);
        }
        Ok(Some((file, meta)))
    }
    fn read_bounded(
        dir: &File,
        name: &CString,
        limit: usize,
        stable: bool,
    ) -> Result<Option<FileContents>> {
        let Some((file, meta)) = open_bounded(dir, name, limit)? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        (&file).take((limit + 1) as u64).read_to_end(&mut bytes)?;
        if bytes.len() > limit {
            return Err(Error::ContextBudgetExceeded);
        }
        if stable {
            let after = file.metadata()?;
            if !after.is_file()
                || after.nlink() != 1
                || after.len() != bytes.len() as u64
                || (
                    meta.len(),
                    meta.mtime(),
                    meta.mtime_nsec(),
                    meta.ctime(),
                    meta.ctime_nsec(),
                ) != (
                    after.len(),
                    after.mtime(),
                    after.mtime_nsec(),
                    after.ctime(),
                    after.ctime_nsec(),
                )
            {
                return Err(Error::RevisionConflict);
            }
        }
        Ok(Some(FileContents { bytes }))
    }
    pub fn create_absent(dir: &File, name: &CString, bytes: &[u8]) -> Result<()> {
        let staging = CString::new(format!(".ticket-file-{}", uuid::Uuid::new_v4())).expect("UUID");
        let result = (|| {
            let mut file = open(dir, &staging, libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL)?;
            file.write_all(bytes)?;
            file.set_permissions(Permissions::from_mode(0o600))?;
            file.sync_all()?;
            // Atomic no-replace covers a non-cooperating creator after the
            // initial absence check; an existing path is never overwritten.
            install_absent(dir, &staging, name)?;
            dir.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            unsafe {
                libc::unlinkat(dir.as_raw_fd(), staging.as_ptr(), 0);
            }
        }
        result
    }
    fn install_absent(dir: &File, staging: &CString, name: &CString) -> Result<()> {
        if unsafe {
            libc::linkat(
                dir.as_raw_fd(),
                staging.as_ptr(),
                dir.as_raw_fd(),
                name.as_ptr(),
                0,
            )
        } != 0
        {
            let error = std::io::Error::last_os_error();
            return if error.kind() == std::io::ErrorKind::AlreadyExists {
                Err(Error::RevisionConflict)
            } else {
                Err(error.into())
            };
        }
        if unsafe { libc::unlinkat(dir.as_raw_fd(), staging.as_ptr(), 0) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn no_replace_preserves_external_creator_after_final_absence_check() {
            let temp = tempfile::tempdir().unwrap();
            let dir = File::open(temp.path()).unwrap();
            let destination = CString::new("target").unwrap();
            let staging = CString::new("staging").unwrap();
            std::fs::write(temp.path().join("staging"), "Worker result").unwrap();
            assert!(read(&dir, &destination).unwrap().is_none());
            let status = std::process::Command::new("sh")
                .args(["-c", r#"printf '%s' 'external creator' > "$1""#, "editor"])
                .arg(temp.path().join("target"))
                .status()
                .unwrap();
            assert!(status.success());
            assert!(matches!(
                install_absent(&dir, &staging, &destination),
                Err(Error::RevisionConflict)
            ));
            assert_eq!(
                std::fs::read(temp.path().join("target")).unwrap(),
                b"external creator"
            );
            assert_eq!(
                std::fs::read(temp.path().join("staging")).unwrap(),
                b"Worker result"
            );
        }
    }
}

#[cfg(not(unix))]
mod physical {
    use super::*;
    fn unavailable() -> Error {
        Error::AuthorityUnavailable(
            "Ticket file tools require the tested Unix directory capability".into(),
        )
    }
    pub fn parent(_: &Path, _: &Path) -> Result<((), ())> {
        Err(unavailable())
    }
    pub(super) fn read(_: &(), _: &()) -> Result<Option<FileContents>> {
        Err(unavailable())
    }
    pub(super) fn read_source(_: &(), _: &()) -> Result<Option<FileContents>> {
        Err(unavailable())
    }
    pub(super) fn verify_read_source(_: &(), _: &()) -> Result<()> {
        Err(unavailable())
    }
    pub(super) fn exists(_: &(), _: &()) -> Result<bool> {
        Err(unavailable())
    }
    pub fn create_absent(_: &(), _: &(), _: &[u8]) -> Result<()> {
        Err(unavailable())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn unsupported_platform_file_operations_fail_closed_without_mutation() {
            let temp = tempfile::tempdir().unwrap();
            let existing = temp.path().join("existing");
            let absent = temp.path().join("absent");
            std::fs::write(&existing, b"external content").unwrap();

            for path in [&existing, &absent] {
                assert!(matches!(
                    parent(temp.path(), path),
                    Err(Error::AuthorityUnavailable(_))
                ));
            }
            assert!(matches!(
                read(&(), &()),
                Err(Error::AuthorityUnavailable(_))
            ));
            assert!(matches!(
                read_source(&(), &()),
                Err(Error::AuthorityUnavailable(_))
            ));
            assert!(matches!(
                create_absent(&(), &(), b"Worker result"),
                Err(Error::AuthorityUnavailable(_))
            ));

            assert_eq!(std::fs::read(existing).unwrap(), b"external content");
            assert!(!absent.exists());
            assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
        }
    }
}
