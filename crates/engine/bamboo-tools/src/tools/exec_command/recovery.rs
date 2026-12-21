//! Private checkpoints for output files produced by a single headless invocation.
//! Only explicitly authorized, dedicated roots are scanned. Never restore drafts automatically.
mod acceptance;
mod consumer;
mod criteria;
mod history;
mod inventory;
mod population;
mod profile;
mod reference;
mod selection;
pub(super) use history::Frame;
pub(super) use profile::Profile;
pub(super) use selection::Selection;

#[cfg(test)]
pub(super) fn sample_frame() -> Frame {
    let mut history = history::History::default();
    history.admit(1, None, b"example");
    history.frame()
}
mod redirects;
#[cfg(test)]
mod tests;

use std::{
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};

use cap_fs_ext::{DirExt, FollowSymlinks, MetadataExt, OpenOptionsFollowExt};
use cap_std::fs::{Dir, DirBuilder, OpenOptions};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::ExecCommandScope;

const FILE_LIMIT: usize = 4 * 1024 * 1024;
const BYTE_LIMIT: usize = 16 * 1024 * 1024;
const RECORD_LIMIT: usize = 64;
const MANIFEST: &str = "manifest.json";

// Fixed, content-free explanations for a non-authoritative inventory.
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Gap {
    BusyOrInterrupted,
    Scan,
    TimeLimit,
    ReadBudget,
    JournalLimit,
    Storage,
    CandidateUnavailable,
    EmptyFile,
    FileLimit,
    Excluded,
}

#[derive(Serialize)]
struct Revision {
    source: PathBuf,
    file: String,
    sha256: String,
    bytes: usize,
    origin: &'static str,
}

struct Journal {
    session: String,
    output: Dir,
    revisions: Vec<Revision>,
    history: history::History,
    examples: Option<reference::Reference>,
    bytes: usize,
    skipped: usize,
    storage_failed: bool,
}

/// Configured by the host, never via a model tool parameter. Use only with
/// private roots dedicated to this invocation, including the scratch root.
pub struct OutputRecovery {
    roots: Vec<(PathBuf, Dir)>,
    excluded: Vec<PathBuf>,
    inputs: inventory::Inputs,
    // Admission of a user reference outlives lock contention and teardown.
    pub(super) has_user_reference: bool,
    pub(super) criteria: criteria::Criteria,
    ordinary_shell: AtomicBool,
    journal: Mutex<Option<Journal>>,
    // This lock protects bounded metadata only. Never hold it across I/O.
    retained: Mutex<history::Retained>,
}

impl OutputRecovery {
    pub fn begin(
        destination: &Path,
        roots: &[PathBuf],
        excluded: &[&Path],
        protected_workspace: Option<&Path>,
        session: &str,
    ) -> io::Result<Arc<Self>> {
        Self::begin_for_request(
            destination,
            roots,
            excluded,
            protected_workspace,
            session,
            "",
        )
    }

    /// Select inert examples once from the original user request. Their
    /// target is a filter on checkpoints, never permission to read a path.
    pub fn begin_for_request(
        destination: &Path,
        roots: &[PathBuf],
        excluded: &[&Path],
        protected_workspace: Option<&Path>,
        session: &str,
        request: &str,
    ) -> io::Result<Arc<Self>> {
        if roots.is_empty() || roots.len() > 16 {
            return Err(io::Error::other("supply 1 to 16 recovery roots"));
        }
        let mut opened = Vec::new();
        for root in roots {
            let dir = open_root(root)?;
            if within(root, destination) || within(destination, root) {
                return Err(io::Error::other(
                    "recovery directory must be separate from input roots",
                ));
            }
            opened.push((root.clone(), dir));
        }
        let base = open_root(destination)?;
        // The journal must never be part of an input snapshot. The workspace
        // itself can still be an authorized source of newly created outputs.
        if let Some(workspace) = protected_workspace {
            let workspace = workspace.canonicalize()?;
            let vault = destination.canonicalize()?;
            if within(&vault, &workspace) || within(&workspace, &vault) {
                return Err(io::Error::other(
                    "keep the recovery directory separate from the protected workspace",
                ));
            }
        }
        let mut private = Vec::new();
        for path in excluded {
            let path = std::path::absolute(path)?;
            if let Ok(canonical) = path.canonicalize() {
                private.push(canonical);
            }
            private.push(path);
        }
        if private.iter().any(|p| within(destination, p)) {
            return Err(io::Error::other(
                "use a separate recovery destination outside host data",
            ));
        }
        let inputs = inventory::Inputs::collect(&opened, &private)?;
        let name = uuid::Uuid::new_v4().to_string();
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        {
            use cap_std::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        base.create_dir_with(&name, &builder)?;
        let output = base.open_dir_nofollow(name)?;
        let plan = criteria::Criteria::discover(request);
        let examples = reference::Reference::discover(request).or_else(|| {
            plan.has_check()
                .then(|| reference::Reference::Constraint(plan.clone()))
        });
        let journal = Journal {
            session: session.to_owned(),
            output,
            revisions: Vec::new(),
            history: history::History::default(),
            examples,
            bytes: 0,
            skipped: 0,
            storage_failed: false,
        };
        if let Err(error) = journal.publish("running") {
            let _ = journal.output.remove_open_dir();
            return Err(error);
        }
        Ok(Arc::new(Self {
            roots: opened,
            excluded: private,
            inputs,
            ordinary_shell: AtomicBool::new(false),
            has_user_reference: journal.examples.is_some(),
            criteria: plan,
            journal: Mutex::new(Some(journal)),
            retained: Mutex::default(),
        }))
    }

    /// Close admission before final publication, even if an executor is late.
    pub fn finish(&self, status: &'static str) -> io::Result<()> {
        let Some(mut journal) = self
            .journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        else {
            return Ok(());
        };
        if status == "finished" {
            for revision in journal.revisions {
                journal.output.remove_file(revision.file)?;
            }
            journal.output.remove_file(MANIFEST)?;
            journal.output.remove_open_dir()
        } else {
            if self.ordinary_shell.load(Ordering::Acquire) {
                self.sweep(&mut journal, &[], None);
            }
            journal.publish(status)
        }
    }

    // Interrupted recovery may still perform a final scan when sealing.
    // Neither that scan nor a busy journal can establish a current binding.
    pub(super) fn snapshot(&self, interrupted: bool) -> Option<(Frame, serde_json::Value)> {
        if !interrupted {
            if let Ok(guard) = self.journal.try_lock() {
                let h = &guard.as_ref()?.history;
                return Some((h.frame(), h.summary()));
            }
        }
        Some(
            self.retained
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .snapshot(),
        )
    }

    fn retain(&self, journal: &Journal) {
        self.retained
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .update(&journal.history);
    }

    pub(super) fn has_candidate(&self, id: usize) -> bool {
        self.journal
            .try_lock()
            .ok()
            .and_then(|g| g.as_ref()?.history.profile(id))
            .is_some()
    }

    // The live view must never reconstruct current evidence from the retained
    // journal. Return unavailable on contention, cancellation or shutdown.
    pub(super) fn verification_view(&self) -> Option<(Frame, serde_json::Value)> {
        Some(
            self.journal
                .try_lock()
                .ok()?
                .as_ref()?
                .history
                .verification_view(),
        )
    }

    pub(super) fn frame(&self) -> Option<Frame> {
        Some(self.journal.try_lock().ok()?.as_ref()?.history.frame())
    }

    fn parent(&self, path: &Path) -> Option<Dir> {
        let text = path.to_str()?;
        if text.len() > 4096
            || text.chars().any(char::is_control)
            || self.inputs.existing_path(path)
            || self.excluded.iter().any(|p| within(path, p))
        {
            return None;
        }
        let (root, dir) = self.roots.iter().find(|(root, _)| path.starts_with(root))?;
        let relative = path.strip_prefix(root).ok()?;
        if relative.components().any(|part| {
            !matches!(part, Component::Normal(_)) || sensitive(&part.as_os_str().to_string_lossy())
        }) {
            return None;
        }
        let device = dir.dir_metadata().ok()?.dev();
        let mut parent = dir.try_clone().ok()?;
        for component in relative.parent()?.components() {
            let name = component.as_os_str();
            let meta = parent.symlink_metadata(name).ok()?;
            if !meta.is_dir() || meta.dev() != device || self.inputs.existing_file(&meta) {
                return None;
            }
            parent = parent.open_dir_nofollow(name).ok()?;
            let pinned = parent.dir_metadata().ok()?;
            if pinned.dev() != device || pinned.ino() != meta.ino() {
                return None;
            }
        }
        Some(parent)
    }

    fn may_create(&self, path: &Path) -> bool {
        let Some(parent) = self.parent(path) else {
            return false;
        };
        let Some(name) = path.file_name() else {
            return false;
        };
        match parent.symlink_metadata(name) {
            Err(e) => e.kind() == io::ErrorKind::NotFound,
            Ok(meta) if meta.is_file() && meta.nlink() == 1 => self
                .journal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_some_and(|j| j.owns(path)),
            _ => false,
        }
    }

    fn capture(&self, path: &Path, origin: &'static str) {
        let mut guard = self.journal.lock().unwrap_or_else(|e| e.into_inner());
        let Some(journal) = guard.as_mut() else {
            return;
        };
        if let Err(reason) = self.capture_into(journal, path, origin, &mut (FILE_LIMIT + 1), None) {
            journal.skipped += 1;
            journal.history.invalidate(reason);
        }
        self.retain(journal);
    }

    fn capture_into(
        &self,
        journal: &mut Journal,
        path: &Path,
        origin: &'static str,
        remaining: &mut usize,
        selection: Option<&Selection>,
    ) -> Result<(), Gap> {
        if journal.storage_failed {
            return Err(Gap::Storage);
        }
        let parent = self.parent(path).ok_or(Gap::CandidateUnavailable)?;
        let bytes = read_candidate(&parent, path, &self.inputs, remaining)?;
        if bytes.is_empty() {
            return Err(Gap::EmptyFile);
        }
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        let previous = journal.revisions.iter().rposition(|r| r.source == path);
        // Re-read and hash under the same file checks. Identical admitted
        // contents need no fresh storage, credential scan or consumer pass.
        if let Some(i) = previous {
            if journal.revisions[i].sha256 == sha256 && journal.history.current(i + 1) {
                // Only compare bytes we already read and verified against
                // the active checkpoint. A newly written output is ineligible.
                if let Some(selection) = selection {
                    selection.measure(i + 1, &bytes);
                }
                journal.history.touch(i + 1);
                return Ok(());
            }
        }
        if journal.revisions.len() >= RECORD_LIMIT || bytes.len() > BYTE_LIMIT - journal.bytes {
            return Err(Gap::JournalLimit);
        }
        if contains_credentials(&bytes) {
            return Err(Gap::Excluded);
        }
        journal
            .checkpoint(path, &bytes, origin, sha256, previous)
            .map_err(|_| {
                journal.storage_failed = true;
                tracing::warn!("could not checkpoint a local output candidate");
                Gap::Storage
            })
    }

    // Hold the journal lock across discovery and publication. Parallel command
    // completions cannot publish stale observations after a newer checkpoint.
    fn sweep(&self, journal: &mut Journal, priority: &[PathBuf], command: Option<u64>) {
        self.sweep_for(journal, priority, command, None);
    }

    fn sweep_for(
        &self,
        journal: &mut Journal,
        priority: &[PathBuf],
        command: Option<u64>,
        selection: Option<&Selection>,
    ) {
        journal.history.begin_scan(command);
        let reason = self.scan(journal, priority, selection);
        journal.history.end_scan(reason);
    }

    fn scan(
        &self,
        journal: &mut Journal,
        priority: &[PathBuf],
        selection: Option<&Selection>,
    ) -> Option<Gap> {
        let expires = Instant::now() + Duration::from_secs(1);
        let mut remaining = BYTE_LIMIT * 2;
        let mut gap = journal.storage_failed.then_some(Gap::Storage);
        for path in priority {
            if Instant::now() >= expires {
                journal.skipped += 1;
                return Some(Gap::TimeLimit);
            }
            if let Err(reason) =
                self.capture_into(journal, path, "shell_redirect", &mut remaining, selection)
            {
                journal.skipped += 1;
                gap.get_or_insert(reason);
            }
        }
        let result = inventory::walk(
            &self.roots,
            &self.excluded,
            expires,
            |path, meta, eligible| {
                if !eligible || self.inputs.existing_file(meta) {
                    return Ok(false);
                }
                if journal.storage_failed || remaining == 0 {
                    gap.get_or_insert(if journal.storage_failed {
                        Gap::Storage
                    } else {
                        Gap::ReadBudget
                    });
                    return Err(io::Error::other("checkpoint scan unavailable"));
                }
                if meta.is_file()
                    && !self.inputs.existing_path(path)
                    && !priority.iter().any(|p| p == path)
                {
                    if let Err(reason) =
                        self.capture_into(journal, path, "output_root", &mut remaining, selection)
                    {
                        journal.skipped += 1;
                        gap.get_or_insert(reason);
                    }
                }
                Ok(true)
            },
        );
        if result.is_err() {
            journal.skipped += 1;
            gap.get_or_insert(if Instant::now() >= expires {
                Gap::TimeLimit
            } else {
                Gap::Scan
            });
            tracing::warn!("recovery root scan incomplete");
        }
        gap
    }

    /// A structured write may create a new file or update one we saw created.
    pub(in crate::tools) async fn committed(path: &Path, created: bool) {
        let Some(recovery) = ExecCommandScope::recovery() else {
            return;
        };
        let path = path.to_owned();
        // A concurrent checkpoint can hold the journal while syncing a
        // revision. Keep even the ownership lookup off the async worker.
        let _ = tokio::task::spawn_blocking(move || {
            if !created
                && !recovery
                    .journal
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    .is_some_and(|j| j.owns(&path))
            {
                return;
            }
            recovery.capture(&path, "file_write");
        })
        .await;
    }
}

/// The shell completion task runs outside the calling task-local scope.
pub(super) struct CommandOutputs {
    recovery: Arc<OutputRecovery>,
    priority: Vec<PathBuf>,
    command: Option<u64>,
    start: Option<Frame>,
    completed: OnceLock<Frame>,
    selection: Option<Arc<Selection>>,
}

impl std::fmt::Debug for CommandOutputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CommandOutputs")
    }
}

impl CommandOutputs {
    pub(super) async fn prepare(
        command: &str,
        cwd: &Path,
        id: Option<u64>,
        selection: Option<Arc<Selection>>,
    ) -> Option<Self> {
        let recovery = ExecCommandScope::recovery()?;
        recovery.ordinary_shell.store(true, Ordering::Release);
        let mut prepared = Self {
            start: recovery.frame(),
            recovery: recovery.clone(),
            priority: Vec::new(),
            selection: selection.filter(|plan| id.is_some() && plan.belongs_to(&recovery)),
            command: id,
            completed: OnceLock::new(),
        };
        if !command.contains('>') {
            return Some(prepared);
        }
        let (command, cwd) = (command.to_owned(), cwd.to_owned());
        tokio::task::spawn_blocking(move || {
            let mut paths = redirects::outputs(&command, &cwd);
            paths.retain(|path| recovery.may_create(path));
            prepared.priority = paths;
            prepared
        })
        .await
        .ok()
    }

    pub(super) async fn checkpoint(&self) {
        let selection = self.selection.clone();
        let (recovery, paths, command) =
            (self.recovery.clone(), self.priority.clone(), self.command);
        if let Ok(Some(done)) = tokio::task::spawn_blocking(move || {
            let mut guard = recovery.journal.lock().unwrap_or_else(|e| e.into_inner());
            let journal = guard.as_mut()?;
            recovery.sweep_for(journal, &paths, command, selection.as_deref());
            recovery.retain(journal);
            Some(journal.history.frame())
        })
        .await
        {
            let _ = self.completed.set(done);
        }
    }

    pub(super) fn current_frame(&self) -> Option<Frame> {
        self.command?;
        if !Arc::ptr_eq(&self.recovery, &ExecCommandScope::recovery()?) {
            return None;
        }
        self.recovery.frame()
    }

    // A complete pre-output inventory limits attribution. This does not
    // establish where a command obtained the observed value.
    pub(super) fn before_outputs(&self, id: u64, owner: &Arc<OutputRecovery>) -> bool {
        Arc::ptr_eq(&self.recovery, owner)
            && self.command == Some(id)
            && self.start.as_ref().is_some_and(Frame::before_outputs)
            && self.completed.get().is_some_and(Frame::before_outputs)
            && owner.frame().is_some_and(|f| f.before_outputs())
    }

    pub(super) fn binding(&self) -> Option<Frame> {
        self.command?;
        self.start.as_ref()?.bind(self.completed.get()?)
    }

    /// Read only a pinned, unchanged frame. Busy, superseded, deleted and
    /// partially scanned candidates cannot substantiate a forecast.
    pub(super) fn measure(&self, id: usize) -> Option<Profile> {
        self.command?;
        if !Arc::ptr_eq(&self.recovery, &ExecCommandScope::recovery()?) {
            return None;
        }
        let before = self.binding()?;
        let guard = self.recovery.journal.try_lock().ok()?;
        let history = &guard.as_ref()?.history;
        before.bind(&history.frame())?;
        history.profile(id)
    }

    pub(super) fn take_notice(&self, result: &mut super::ExecSessionResult) -> Option<()> {
        self.command?;
        if !Arc::ptr_eq(&self.recovery, &ExecCommandScope::recovery()?) {
            return None;
        }
        let mut guard = self.recovery.journal.try_lock().ok()?;
        let history = &mut guard.as_mut()?.history;
        result.host_measurements = history.take_measurements();
        result.candidate_update = history.take_notice();
        Some(())
    }
}

// Treat exclusions conservatively on both case-sensitive and case-folding
// filesystems. Positive grants, by contrast, require an exact path prefix.
fn within(path: &Path, root: &Path) -> bool {
    let mut parts = path.components();
    root.components().all(|part| {
        parts
            .next()
            .is_some_and(|candidate| part.as_os_str().eq_ignore_ascii_case(candidate.as_os_str()))
    })
}

fn open_root(path: &Path) -> io::Result<Dir> {
    if !path.is_absolute() || path.parent().is_none() {
        return Err(io::Error::other(
            "expected an existing absolute directory, not a filesystem root",
        ));
    }
    let anchor = path
        .ancestors()
        .last()
        .ok_or_else(|| io::Error::other("no filesystem root"))?;
    let mut dir = Dir::open_ambient_dir(anchor, cap_std::ambient_authority())?;
    for part in path.components() {
        match part {
            Component::Normal(name) => dir = dir.open_dir_nofollow(name)?,
            Component::RootDir | Component::Prefix(_) => (),
            _ => {
                return Err(io::Error::other(
                    "use a canonical path without parent traversal",
                ))
            }
        }
    }
    Ok(dir)
}

fn sensitive(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with('.')
        || lower.contains(':')
        || [
            "password",
            "credential",
            "secret",
            "token",
            "id_rsa",
            "id_ed25519",
            "api_key",
            "apikey",
            "private_key",
        ]
        .iter()
        .any(|word| lower.contains(word))
        || [".pem", ".key", ".pfx", ".p12", ".env", ".kdbx"]
            .iter()
            .any(|ext| lower.ends_with(ext))
}

fn contains_credentials(bytes: &[u8]) -> bool {
    static MARKERS: OnceLock<regex::bytes::Regex> = OnceLock::new();
    MARKERS.get_or_init(|| regex::bytes::Regex::new(
        r#"(?i)-----BEGIN [^-\r\n]*PRIVATE KEY-----|bearer\s+\S+|(?:password|token|api[_-]?key|secret)["']?\s*[:=]|(?:gh[pors]_|github_pat_|sk-)[\w-]{16,}"#
    ).expect("valid credential pattern")).is_match(bytes)
}

fn read_candidate(
    parent: &Dir,
    path: &Path,
    inputs: &inventory::Inputs,
    remaining: &mut usize,
) -> Result<Vec<u8>, Gap> {
    let name = path.file_name().ok_or(Gap::CandidateUnavailable)?;
    let meta = parent
        .symlink_metadata(name)
        .map_err(|_| Gap::CandidateUnavailable)?;
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.dev()
            != parent
                .dir_metadata()
                .map_err(|_| Gap::CandidateUnavailable)?
                .dev()
        || inputs.existing_file(&meta)
    {
        return Err(Gap::CandidateUnavailable);
    }
    if meta.len() > FILE_LIMIT as u64 {
        return Err(Gap::FileLimit);
    }
    let mut options = OpenOptions::new();
    options.read(true).follow(FollowSymlinks::No);
    #[cfg(unix)]
    {
        use cap_std::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = parent
        .open_with(name, &options)
        .map_err(|_| Gap::CandidateUnavailable)?;
    let opened = file.metadata().map_err(|_| Gap::CandidateUnavailable)?;
    if !opened.is_file()
        || opened.nlink() != 1
        || (meta.dev(), meta.ino()) != (opened.dev(), opened.ino())
    {
        return Err(Gap::CandidateUnavailable);
    }
    let mut data = Vec::new();
    if opened.len() > *remaining as u64 {
        return Err(Gap::ReadBudget);
    }
    let result = (&file)
        .take((*remaining).min(FILE_LIMIT + 1) as u64)
        .read_to_end(&mut data);
    *remaining -= data.len();
    result.map_err(|_| Gap::CandidateUnavailable)?;
    let after = file.metadata().map_err(|_| Gap::CandidateUnavailable)?;
    (data.len() <= FILE_LIMIT
        && after.nlink() == 1
        && after.len() == opened.len()
        && after.len() as usize == data.len()
        && after.modified().map_err(|_| Gap::CandidateUnavailable)?
            == opened.modified().map_err(|_| Gap::CandidateUnavailable)?)
    .then_some(data)
    .ok_or(Gap::CandidateUnavailable)
}

impl Journal {
    fn owns(&self, path: &Path) -> bool {
        self.revisions.iter().any(|r| r.source == path)
    }

    fn checkpoint(
        &mut self,
        path: &Path,
        data: &[u8],
        origin: &'static str,
        sha256: String,
        previous: Option<usize>,
    ) -> io::Result<()> {
        let file = uuid::Uuid::new_v4().to_string();
        let plan = acceptance::Plan::for_path(path);
        self.write_new(&file, data, true)?;
        self.bytes += data.len();
        self.revisions.push(Revision {
            source: path.to_path_buf(),
            file,
            sha256,
            bytes: data.len(),
            origin,
        });
        self.publish("running")?;
        self.history.admit_checked(
            self.revisions.len(),
            previous.map(|i| i + 1),
            data,
            plan,
            self.examples.as_ref().and_then(|e| e.for_path(path)),
        );
        Ok(())
    }

    fn write_new(&self, name: &str, bytes: &[u8], verify: bool) -> io::Result<()> {
        let mut options = OpenOptions::new();
        options
            .write(true)
            .read(verify)
            .create_new(true)
            .follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = self.output.open_with(name, &options)?;
        let result = file
            .write_all(bytes)
            .and_then(|()| file.sync_all())
            .and_then(|()| {
                if verify {
                    acceptance::verify_copy(&mut file, bytes)
                } else {
                    Ok(())
                }
            });
        drop(file);
        if result.is_err() {
            // Only remove a file for which our own create_new succeeded.
            let _ = self.output.remove_file(name);
        }
        result
    }

    fn publish(&self, status: &str) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(&serde_json::json!({
            "version": 1, "session": self.session, "status": status, "verified": false,
            "revisions": self.revisions, "skipped": self.skipped, "storage_failed": self.storage_failed
        }))?;
        let tmp = uuid::Uuid::new_v4().to_string();
        self.write_new(&tmp, &bytes, false)?;
        let result = self.output.rename(&tmp, &self.output, MANIFEST);
        if result.is_err() {
            let _ = self.output.remove_file(&tmp);
        }
        result
    }
}
