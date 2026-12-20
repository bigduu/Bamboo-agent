//! Explicit, per-prompt input preservation. A retained copy stays separate
//! from the expendable probe directory, even if shell commands run as root.
mod budget;

use std::ffi::OsStr;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use cap_fs_ext::{DirExt, FollowSymlinks, MetadataExt, OpenOptionsFollowExt};
use cap_std::fs::{Dir, DirBuilder, OpenOptions};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::{HeadlessArgs, RunDeadline, Session, StreamResult};
use budget::Budget;
pub(super) use budget::CaptureReport;

const MAX_BYTES: u64 = 128 << 20;
const MAX_ENTRIES: usize = 8192;
const MAX_DEPTH: usize = 24;

pub(super) async fn prepare(
    args: &HeadlessArgs,
    session: &Session,
    cancellation: &CancellationToken,
    deadline: Option<RunDeadline>,
    terminal: &mut StreamResult,
) -> Result<Option<Snapshot>, String> {
    let Some(grant) = args.protect_workspace_originals.clone() else {
        return Ok(None);
    };
    let workspace = session
        .workspace
        .clone()
        .or_else(|| session.workspace_path_meta());
    let data_dir = args.data_dir.clone();
    let artifacts = args.artifacts_dir.clone();
    let (mut report, result) = Budget::new(cancellation, deadline)
        .run(move |budget| {
            let workspace = workspace
                .ok_or_else(|| io::Error::other("input protection requires a session workspace"))?;
            capture(
                &grant,
                Path::new(&workspace),
                &data_dir,
                artifacts.as_deref(),
                budget,
            )
        })
        .await;
    let result = result.and_then(|(snapshot, staging)| staging.publish(snapshot));
    if result.is_err() {
        report.publication_failed();
    }
    terminal.termination = report.termination();
    if let Some(artifacts) = terminal.artifacts.as_mut() {
        artifacts.record_input_capture(report);
    }
    result
        .map(Some)
        .map_err(|e| format!("workspace input protection failed before execution: {e}"))
}

pub(super) struct Snapshot {
    id: String,
    pub(super) input_copy: PathBuf,
    _scratch: Temporary,
    counts: Counts,
}

impl Snapshot {
    pub(super) fn receipt(&self) -> Value {
        json!({"id": self.id, "files":self.counts.files, "bytes":self.counts.bytes,
               "excluded_entries":self.counts.skipped})
    }
}

#[derive(Default)]
struct Temporary {
    dir: Option<Dir>,
    path: PathBuf,
}

impl Temporary {
    fn create(&mut self, parent: &Dir, path: PathBuf) -> io::Result<Dir> {
        if self.dir.is_some() {
            return Err(io::Error::other("input directory already claimed"));
        }
        let name = path
            .file_name()
            .ok_or_else(|| io::Error::other("invalid input directory"))?;
        let dir = self.dir.insert(private_dir(parent, name)?);
        self.path = path;
        dir.try_clone()
    }

    fn verify(&self) -> io::Result<&Dir> {
        let dir = self
            .dir
            .as_ref()
            .ok_or_else(|| io::Error::other("missing input directory"))?;
        let expected = dir.dir_metadata()?;
        let actual = directory(&self.path)?.dir_metadata()?;
        if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
            return Err(io::Error::other("input directory changed during capture"));
        }
        Ok(dir)
    }

    fn remove(&mut self) -> io::Result<()> {
        if let Some(dir) = self.dir.take() {
            // Never re-open a generated path for deletion. It might have
            // been renamed, or replaced by an unrelated directory or link.
            dir.remove_open_dir_all()?;
        }
        Ok(())
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if let Err(error) = self.remove() {
            tracing::warn!(kind=?error.kind(), "could not remove temporary input copy");
        }
    }
}

// The waiter owns these guards. The worker only borrows cloned directory
// capabilities and cannot publish a completed receipt.
#[derive(Default)]
struct Staging {
    backup: Temporary,
    probe: Temporary,
}

impl Staging {
    fn cleanup(mut self) -> io::Result<()> {
        let probe = self.probe.remove();
        let backup = self.backup.remove();
        probe.and(backup)
    }

    fn publish(mut self, mut snapshot: Snapshot) -> io::Result<Snapshot> {
        let backup = self.backup.verify()?;
        self.probe.verify()?;
        backup.rename("receipt.pending", backup, "receipt.json")?;
        self.backup.dir.take();
        snapshot._scratch = self.probe;
        Ok(snapshot)
    }
}

fn private_dir(parent: &Dir, name: &OsStr) -> io::Result<Dir> {
    let options = DirBuilder::new();
    #[cfg(unix)]
    let options = {
        use cap_std::fs::DirBuilderExt;
        let mut options = options;
        options.mode(0o700);
        options
    };
    parent.create_dir_with(name, &options)?;
    parent.open_dir_nofollow(name)
}

fn private_file(parent: &Dir, name: &OsStr, writable: bool) -> io::Result<cap_std::fs::File> {
    let mut options = OpenOptions::new();
    options
        .write(true)
        .create_new(true)
        .follow(FollowSymlinks::No);
    #[cfg(unix)]
    {
        use cap_std::fs::OpenOptionsExt;
        options.mode(if writable { 0o600 } else { 0o400 });
    }
    #[cfg(not(unix))]
    let _ = writable;
    parent.open_with(name, &options)
}

// Open canonical directories component-by-component. A path swapped for a
// symlink after admission cannot redirect any child reads or writes.
fn directory(path: &Path) -> io::Result<Dir> {
    let root = path
        .ancestors()
        .last()
        .ok_or_else(|| io::Error::other("missing root"))?;
    let mut dir = Dir::open_ambient_dir(root, cap_std::ambient_authority())?;
    for part in path.strip_prefix(root).expect("ancestor").components() {
        dir = dir.open_dir_nofollow(part.as_os_str())?;
    }
    Ok(dir)
}

pub(super) fn validate_layout(
    grant: &Path,
    data: &Path,
    artifacts: Option<&Path>,
) -> io::Result<()> {
    let canonical = grant.canonicalize()?;
    if !grant.is_absolute()
        || canonical.parent().is_none()
        || (canonical != grant
            && Path::new(&bamboo_config::paths::path_to_display_string(&canonical)) != grant)
    {
        return Err(io::Error::other(
            "supply the exact canonical absolute workspace directory, excluding a filesystem root",
        ));
    }
    let grant = &canonical;
    let overlaps = |a: &Path, b: &Path| a.starts_with(b) || b.starts_with(a);
    if overlaps(grant, data)
        || artifacts
            .map(Path::canonicalize)
            .transpose()?
            .is_some_and(|a| overlaps(grant, &a) || overlaps(data, &a))
    {
        return Err(io::Error::other(
            "use separate workspace, private data and artifact export directories",
        ));
    }
    Ok(())
}

fn capture(
    grant: &Path,
    workspace: &Path,
    data_dir: &Path,
    artifacts: Option<&Path>,
    budget: &Budget,
) -> io::Result<Snapshot> {
    budget.check()?;
    let data = data_dir.canonicalize()?;
    validate_layout(grant, &data, artifacts)?;
    if !workspace.is_absolute() || workspace.canonicalize()? != grant.canonicalize()? {
        return Err(io::Error::other(
            "session workspace differs from the authorized input directory",
        ));
    }
    let source = directory(grant)?;
    let storage = directory(&data)?;
    let id = uuid::Uuid::new_v4().to_string();
    let name = format!("originals-{id}");
    let probe_name = format!("probe-{}", uuid::Uuid::new_v4());
    // A worker can mount this dedicated directory without access to retained originals.
    let probe_base = if bamboo_tools::tools::exec_command::evaluation::enabled() {
        data.join("evaluation-probes")
    } else {
        data.clone()
    };
    let probes = directory(&probe_base)?;
    let (backup, saved, probe) = budget.create(|roots| {
        let backup = roots.backup.create(&storage, data.join(name))?;
        let saved = private_dir(&backup, "files".as_ref())?;
        let probe = roots.probe.create(&probes, probe_base.join(&probe_name))?;
        Ok((backup, saved, probe))
    })?;
    let mut counts = Counts::default();
    let mut copier = Copier {
        counts: &mut counts,
        device: source.dir_metadata()?.dev(),
        budget,
        buffer: vec![0; 64 * 1024],
    };
    copier.copy_directory(&source, &saved, &probe, 0)?;
    budget.check()?;
    let snapshot = Snapshot {
        id,
        input_copy: probe_base.join(probe_name),
        _scratch: Temporary::default(),
        counts,
    };
    let mut marker = budget.create(|_| private_file(&backup, "receipt.pending".as_ref(), false))?;
    serde_json::to_writer(&mut marker, &snapshot.receipt())?;
    marker.sync_all()?;
    budget.check()?;
    Ok(snapshot)
}

#[derive(Default)]
struct Counts {
    entries: usize,
    skipped: usize,
    files: usize,
    bytes: u64,
}

struct Copier<'a> {
    counts: &'a mut Counts,
    device: u64,
    budget: &'a Budget,
    buffer: Vec<u8>,
}

fn excluded(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return true;
    };
    let name = name.to_ascii_lowercase();
    name.starts_with('.')
        || name.starts_with("id_")
        || [
            "secret",
            "credential",
            "password",
            "token",
            "private_key",
            "api_key",
        ]
        .iter()
        .any(|word| name.contains(word))
        || [".pem", ".key", ".p12", ".pfx", ".jks", ".env", ".kdbx"]
            .iter()
            .any(|ext| name.ends_with(ext))
}

impl Copier<'_> {
    fn copy_directory(
        &mut self,
        source: &Dir,
        saved: &Dir,
        probe: &Dir,
        depth: usize,
    ) -> io::Result<()> {
        for entry in source.entries()? {
            self.budget.check()?;
            self.counts.entries += 1;
            if self.counts.entries > MAX_ENTRIES || depth >= MAX_DEPTH {
                return Err(io::Error::other(
                    "workspace exceeds 8192 entries or 24 levels",
                ));
            }
            let name = entry?.file_name();
            if excluded(&name) {
                self.counts.skipped += 1;
                continue;
            }
            let meta = source.symlink_metadata(&name)?;
            if meta.is_dir() {
                let child = source.open_dir_nofollow(&name)?;
                if child.dir_metadata()?.dev() != self.device {
                    self.counts.skipped += 1;
                    continue;
                }
                let (saved, probe) = self
                    .budget
                    .create(|_| Ok((private_dir(saved, &name)?, private_dir(probe, &name)?)))?;
                self.copy_directory(&child, &saved, &probe, depth + 1)?;
            } else if meta.is_file() {
                self.copy_file(source, saved, probe, &name)?;
            } else {
                self.counts.skipped += 1;
            }
        }
        Ok(())
    }

    fn copy_file(
        &mut self,
        source: &Dir,
        saved: &Dir,
        probe: &Dir,
        name: &OsStr,
    ) -> io::Result<()> {
        let mut options = OpenOptions::new();
        options.read(true).follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NONBLOCK);
        }
        let mut input = source.open_with(name, &options)?;
        let before = input.metadata()?;
        if !before.is_file() || before.nlink() != 1 || before.dev() != self.device {
            self.counts.skipped += 1;
            return Ok(());
        }
        if before.len() > MAX_BYTES - self.counts.bytes {
            return Err(io::Error::other(
                "workspace exceeds the 128 MiB input budget",
            ));
        }
        let (mut original, mut working) = self.budget.create(|_| {
            Ok((
                private_file(saved, name, false)?,
                private_file(probe, name, true)?,
            ))
        })?;
        let mut size = 0;
        loop {
            self.budget.check()?;
            let count = input.read(&mut self.buffer)?;
            if count == 0 {
                break;
            }
            size += count as u64;
            if size > before.len() {
                return Err(io::Error::other("input changed during capture"));
            }
            self.budget.check()?;
            original.write_all(&self.buffer[..count])?;
            working.write_all(&self.buffer[..count])?;
            self.budget.copied(count)?;
        }
        let after = input.metadata()?;
        if size != before.len()
            || after.len() != size
            || after.nlink() != 1
            || before.modified()? != after.modified()?
        {
            return Err(io::Error::other("input changed during capture"));
        }
        self.budget.sync_file(|| original.sync_data())?;
        self.counts.bytes += size;
        self.counts.files += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn capture(
        grant: &Path,
        workspace: &Path,
        data_dir: &Path,
        artifacts: Option<&Path>,
        cancellation: &CancellationToken,
    ) -> io::Result<Snapshot> {
        let budget = Budget::new(cancellation, None);
        let snapshot = super::capture(grant, workspace, data_dir, artifacts, &budget)?;
        budget.take_staging().publish(snapshot)
    }

    fn roots() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let input = root.join("workspace");
        let data = root.join("data");
        fs::create_dir(&input).unwrap();
        fs::create_dir(&data).unwrap();
        (dir, input, data)
    }

    #[tokio::test]
    async fn unclaimed_success_rolls_back_both_copies_and_reports_only_counters() {
        let (_dir, input, data) = roots();
        let payload = b"private payload";
        fs::write(input.join("unique-name"), payload).unwrap();
        fs::write(input.join("empty"), []).unwrap();
        let out = data.clone();
        let (report, pending) = Budget::new(&CancellationToken::new(), None)
            .run(move |clock| super::capture(&input, &input, &out, None, clock))
            .await;
        let (snapshot, staging) = pending.unwrap();
        assert!(snapshot.input_copy.exists());
        let backup = data.join(format!("originals-{}", snapshot.id));
        assert!(backup.join("receipt.pending").exists());
        assert!(!backup.join("receipt.json").exists());
        assert_eq!(fs::read_dir(&data).unwrap().count(), 2);
        drop(staging);
        assert_eq!(fs::read_dir(&data).unwrap().count(), 0);
        let status = serde_json::to_value(report).unwrap();
        assert_eq!(status["outcome"], "captured");
        assert_eq!(status["files"], 2);
        assert_eq!(status["bytes"], payload.len());
        assert_eq!(status["cleanup_pending"], false);
        assert!(status["sync_ms"].is_u64());
        assert!(!status.to_string().contains("unique-name"));
        assert!(!status.to_string().contains("private payload"));
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_follows_open_directories_and_revokes_new_creation() {
        let (_dir, input, data) = roots();
        fs::write(input.join("source"), b"payload").unwrap();
        let budget = Budget::new(&CancellationToken::new(), None);
        let snapshot = super::capture(&input, &input, &data, None, &budget).unwrap();
        let backup = data.join(format!("originals-{}", snapshot.id));
        let probe = snapshot.input_copy;
        for (path, moved) in [(&backup, "moved-backup"), (&probe, "moved-probe")] {
            fs::rename(path, data.join(moved)).unwrap();
            fs::create_dir(path).unwrap();
            fs::write(path.join("keep"), b"unrelated").unwrap();
        }
        let staging = budget.take_staging();
        assert!(budget.create(|_| Ok(())).is_err());
        staging.cleanup().unwrap();
        assert!(!data.join("moved-backup").exists());
        assert!(!data.join("moved-probe").exists());
        for path in [backup, probe] {
            assert_eq!(fs::read(path.join("keep")).unwrap(), b"unrelated");
        }
    }

    #[cfg(unix)]
    #[test]
    fn changed_capture_directory_cannot_publish_a_receipt() {
        for swap_backup in [true, false] {
            let (_dir, input, data) = roots();
            let budget = Budget::new(&CancellationToken::new(), None);
            let snapshot = super::capture(&input, &input, &data, None, &budget).unwrap();
            let changed = if swap_backup {
                data.join(format!("originals-{}", snapshot.id))
            } else {
                snapshot.input_copy.clone()
            };
            fs::rename(&changed, data.join("moved")).unwrap();
            fs::create_dir(&changed).unwrap();
            assert!(budget.take_staging().publish(snapshot).is_err());
            assert_eq!(fs::read_dir(data).unwrap().count(), 1);
            assert_eq!(fs::read_dir(changed).unwrap().count(), 0);
        }
    }

    #[cfg(unix)]
    #[test]
    fn cli_process_exit_during_blocked_sync_leaves_no_private_copies() {
        use std::time::{Duration, Instant};
        const CHILD: &str = "BAMBOO_TEST_INPUT_CAPTURE_IMMEDIATE_EXIT";
        if let Some(base) = std::env::var_os(CHILD) {
            let base = PathBuf::from(base);
            let input = base.join("workspace");
            let data = base.join("data");
            let cancel = CancellationToken::new();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            let (report, result) =
                runtime.block_on(Budget::new(&cancel, None).run(move |budget| {
                    let snapshot = super::capture(&input, &input, &data, None, budget)?;
                    let backup = data.join(format!("originals-{}", snapshot.id));
                    let file = fs::File::open(backup.join("files/source"))?;
                    let probe = fs::File::open(snapshot.input_copy.join("source"))?;
                    // Model a kernel call retaining both descriptors until after
                    // the CLI has returned from admission and called process::exit.
                    budget.sync_file(|| {
                        cancel.cancel();
                        std::thread::sleep(Duration::from_secs(10));
                        drop((file, probe));
                        Ok(())
                    })?;
                    Ok(snapshot)
                }));
            assert!(result.is_err());
            let report = serde_json::to_value(report).unwrap();
            assert_eq!(report["outcome"], "cancelled");
            assert_eq!(report["worker_pending"], true);
            assert_eq!(report["cleanup_pending"], false);
            std::process::exit(17);
        }

        let (dir, input, data) = roots();
        fs::write(input.join("source"), b"payload").unwrap();
        let test = concat!(
            module_path!(),
            "::cli_process_exit_during_blocked_sync_leaves_no_private_copies"
        );
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(test.split_once("::").unwrap().1)
            .env(CHILD, dir.path().canonicalize().unwrap())
            .spawn()
            .unwrap();
        let stop = Instant::now() + Duration::from_secs(8);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= stop {
                let _ = child.kill();
                let _ = child.wait();
                panic!("blocked worker held the CLI open");
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(status.code(), Some(17));
        assert_eq!(fs::read_dir(data).unwrap().count(), 0);
        assert_eq!(fs::read(input.join("source")).unwrap(), b"payload");
    }

    #[tokio::test]
    async fn capture_failure_is_exported_before_prompt_admission_without_input_details() {
        use crate::headless::{RunArtifacts, RunStage, RunStatus};
        let (dir, input, data) = roots();
        fs::File::create(input.join("sensitive-filename"))
            .unwrap()
            .set_len(MAX_BYTES + 1)
            .unwrap();
        let artifacts = dir.path().join("artifacts");
        let args = HeadlessArgs {
            prompt: "sensitive-prompt".into(),
            session: None,
            model: None,
            workspace: None,
            project_id: None,
            data_dir: data.clone(),
            permission_mode: None,
            stream_json: false,
            reasoning_effort: None,
            skill_mode: None,
            provider: None,
            timeout_secs: Some(60),
            protect_workspace_originals: Some(input.clone()),
            artifacts_dir: Some(artifacts.clone()),
            recovery_dir: None,
            recovery_roots: Vec::new(),
        };
        let mut session = Session::new("local", "synthetic");
        session.workspace = Some(input.to_string_lossy().into_owned());
        let mut terminal = StreamResult {
            artifacts: Some(RunArtifacts::begin(&artifacts).unwrap()),
            ..Default::default()
        };
        terminal.enter(RunStage::PromptAdmission);
        let deadline = RunDeadline::new(std::time::Duration::from_secs(60));
        let result = prepare(
            &args,
            &session,
            &CancellationToken::new(),
            Some(deadline),
            &mut terminal,
        )
        .await;
        assert!(matches!(&result, Err(message) if message.contains("128 MiB")));
        assert_eq!(fs::read_dir(&data).unwrap().count(), 0);
        terminal
            .artifacts
            .unwrap()
            .finish(None, RunStatus::Error, None, result.err().as_deref())
            .unwrap();
        let report = fs::read_to_string(artifacts.join("run.json")).unwrap();
        assert!(!report.contains("sensitive-"));
        assert!(!report.contains(input.to_str().unwrap()));
        let report: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(report["input_capture"]["outcome"], "failed");
        assert!(report["input_capture"]["budget_ms"].as_u64().unwrap() <= 15_000);
        assert_eq!(report["failure"]["kind"], "input_capture_error");
        assert_eq!(report["stage"], "prompt_admission");
        assert!(report["first_model_activity"].is_null());
        assert!(report["settings"].is_null());
        assert!(!artifacts.join("trajectory.json").exists());
    }

    #[test]
    fn retained_inputs_survive_probe_damage_new_prompts_and_workspace_deletion() {
        let (_dir, input, data) = roots();
        let token = CancellationToken::new();
        fs::create_dir(input.join("set")).unwrap();
        let original = input.join("set/input");
        fs::write(&original, [0, 1, 0xff]).unwrap();
        fs::write(input.join("set/input.side"), [2]).unwrap();
        let run = capture(&input, &input, &data, None, &token).unwrap();
        assert_eq!(run.counts.files, 2);
        assert_eq!(run.counts.bytes, 4);
        let copy = run.input_copy.clone();
        let saved = data.join(format!("originals-{}", run.id));
        let receipt: Value =
            serde_json::from_slice(&fs::read(saved.join("receipt.json")).unwrap()).unwrap();
        assert_eq!(receipt, run.receipt());
        assert!(!receipt.to_string().contains("set/input"));
        fs::remove_file(copy.join("set/input.side")).unwrap();
        fs::write(copy.join("set/input"), [3]).unwrap();
        assert_eq!(fs::read(&original).unwrap(), [0, 1, 0xff]);
        drop(run);
        assert!(!copy.exists());
        fs::write(&original, [9]).unwrap();
        let next = capture(&input, &input, &data, None, &token).unwrap();
        assert_eq!(fs::read(next.input_copy.join("set/input")).unwrap(), [9]);
        fs::remove_dir_all(input).unwrap();
        assert_eq!(
            fs::read(saved.join("files/set/input")).unwrap(),
            [0, 1, 0xff]
        );
        assert_eq!(fs::read(saved.join("files/set/input.side")).unwrap(), [2]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&saved).unwrap().permissions().mode() & 0o077,
                0
            );
            assert_eq!(
                fs::metadata(saved.join("files/set/input"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o400
            );
        }
    }

    #[test]
    fn exclude_sensitive_hidden_and_linked_entries_in_both_copies() {
        let (_dir, input, data) = roots();
        fs::write(input.join("ok"), "ok").unwrap();
        for name in [".env", "client.pem", "credentials.json"] {
            fs::write(input.join(name), "private").unwrap();
        }
        let outside = data.join("other");
        fs::write(&outside, "private").unwrap();
        fs::hard_link(&outside, input.join("link")).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&data, input.join("dir-link")).unwrap();
            std::os::unix::fs::symlink(&outside, input.join("file-link")).unwrap();
        }
        let run = capture(&input, &input, &data, None, &CancellationToken::new()).unwrap();
        assert_eq!(run.counts.files, 1);
        assert!(run.counts.skipped >= 4);
        for path in [
            run.input_copy.clone(),
            data.join(format!("originals-{}/files", run.id)),
        ] {
            assert_eq!(fs::read_dir(&path).unwrap().count(), 1);
            assert_eq!(fs::read_to_string(path.join("ok")).unwrap(), "ok");
        }
    }

    #[test]
    fn refuse_unapproved_overlapping_and_oversized_inputs_before_execution() {
        let (dir, input, data) = roots();
        let token = CancellationToken::new();
        assert!(capture(&input, &data, &data, None, &token).is_err());
        assert!(capture(Path::new("."), &input, &data, None, &token).is_err());
        assert!(capture(&input, &input, &input, None, &token).is_err());
        assert!(capture(&input, &input, &data, Some(dir.path()), &token).is_err());
        assert!(capture(&input, &input, &data, Some(&input), &token).is_err());
        fs::File::create(input.join("large"))
            .unwrap()
            .set_len(MAX_BYTES + 1)
            .unwrap();
        assert!(capture(&input, &input, &data, None, &token).is_err());
        assert_eq!(fs::read_dir(&data).unwrap().count(), 0);
        token.cancel();
        assert!(capture(&input, &input, &data, None, &token).is_err());
        assert_eq!(fs::read_dir(&data).unwrap().count(), 0);
    }
}
