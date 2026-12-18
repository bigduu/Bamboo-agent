//! Explicit, per-prompt input preservation. A retained copy stays separate
//! from the expendable probe directory, even if shell commands run as root.
use std::ffi::OsStr;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cap_fs_ext::{DirExt, FollowSymlinks, MetadataExt, OpenOptionsFollowExt};
use cap_std::fs::{Dir, DirBuilder, OpenOptions};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::{HeadlessArgs, Session};

const MAX_BYTES: u64 = 128 << 20;
const MAX_ENTRIES: usize = 8192;
const MAX_DEPTH: usize = 24;

pub(super) async fn prepare(
    args: &HeadlessArgs,
    session: &Session,
    cancellation: &CancellationToken,
) -> Result<Option<Snapshot>, String> {
    let Some(grant) = args.protect_workspace_originals.clone() else {
        return Ok(None);
    };
    let workspace = session
        .workspace
        .clone()
        .or_else(|| session.workspace_path_meta())
        .ok_or("input protection requires a session workspace")?;
    let data_dir = args.data_dir.clone();
    let artifacts = args.artifacts_dir.clone();
    let token = cancellation.clone();
    tokio::task::spawn_blocking(move || {
        capture(
            &grant,
            Path::new(&workspace),
            &data_dir,
            artifacts.as_deref(),
            &token,
        )
    })
    .await
    .map_err(|_| "workspace input protection worker failed".to_string())?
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

struct Temporary(Option<Dir>);

impl Drop for Temporary {
    fn drop(&mut self) {
        if let Some(dir) = self.0.take() {
            if let Err(error) = dir.remove_open_dir_all() {
                tracing::warn!(kind=?error.kind(), "could not remove temporary input copy");
            }
        }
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
    cancellation: &CancellationToken,
) -> io::Result<Snapshot> {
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
    let mut pending = Temporary(Some(private_dir(&storage, name.as_ref())?));
    let backup = pending.0.as_ref().expect("new directory");
    let saved = private_dir(backup, "files".as_ref())?;
    let probe_name = format!("probe-{}", uuid::Uuid::new_v4());
    // A worker can mount this dedicated directory without access to retained originals.
    let probe_base = if bamboo_tools::tools::exec_command::evaluation::enabled() {
        data.join("evaluation-probes")
    } else {
        data.clone()
    };
    let scratch = Temporary(Some(private_dir(
        &directory(&probe_base)?,
        probe_name.as_ref(),
    )?));
    let probe = scratch.0.as_ref().expect("new directory");
    let mut counts = Counts::default();
    let mut copier = Copier {
        counts: &mut counts,
        device: source.dir_metadata()?.dev(),
        cancellation,
        expires: Instant::now() + Duration::from_secs(15),
        buffer: vec![0; 64 * 1024],
    };
    copier.copy_directory(&source, &saved, probe, 0)?;
    copier.check()?;
    let snapshot = Snapshot {
        id,
        input_copy: probe_base.join(probe_name),
        _scratch: scratch,
        counts,
    };
    // This final marker distinguishes complete captures from interrupted ones.
    let mut marker = private_file(backup, "receipt.json".as_ref(), false)?;
    serde_json::to_writer(&mut marker, &snapshot.receipt())?;
    marker.sync_all()?;
    pending.0.take();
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
    cancellation: &'a CancellationToken,
    expires: Instant,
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
    fn check(&self) -> io::Result<()> {
        if self.cancellation.is_cancelled() || Instant::now() >= self.expires {
            return Err(io::Error::other(
                "input capture cancelled or exceeded 15 seconds",
            ));
        }
        Ok(())
    }

    fn copy_directory(
        &mut self,
        source: &Dir,
        saved: &Dir,
        probe: &Dir,
        depth: usize,
    ) -> io::Result<()> {
        for entry in source.entries()? {
            self.check()?;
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
                self.copy_directory(
                    &child,
                    &private_dir(saved, &name)?,
                    &private_dir(probe, &name)?,
                    depth + 1,
                )?;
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
        let mut original = private_file(saved, name, false)?;
        let mut working = private_file(probe, name, true)?;
        let mut size = 0;
        loop {
            self.check()?;
            let count = input.read(&mut self.buffer)?;
            if count == 0 {
                break;
            }
            size += count as u64;
            if size > before.len() {
                return Err(io::Error::other("input changed during capture"));
            }
            original.write_all(&self.buffer[..count])?;
            working.write_all(&self.buffer[..count])?;
        }
        let after = input.metadata()?;
        if size != before.len()
            || after.len() != size
            || after.nlink() != 1
            || before.modified()? != after.modified()?
        {
            return Err(io::Error::other("input changed during capture"));
        }
        original.sync_data()?;
        self.counts.bytes += size;
        self.counts.files += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn roots() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let input = root.join("workspace");
        let data = root.join("data");
        fs::create_dir(&input).unwrap();
        fs::create_dir(&data).unwrap();
        (dir, input, data)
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
