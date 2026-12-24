//! Optional local object cache for a scoped broker worker. The cache is
//! never a tool workspace. Only a validated detached checkout reaches a run.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use bamboo_subagent::environment::{sanitize_git_environment, EnvironmentLease};
use bamboo_subagent::proto::RunSpec;
use std::fs::{self, File};
use std::io::{Read, Seek, Write};
#[cfg(test)]
use tempfile::TempDir;

use super::BambooRuntimeExecutor;

const UNAVAILABLE: &str = "remote_environment_workspace_unavailable";
const UNSUPPORTED: &str = "remote_environment_checkout_unsupported";

pub(super) struct RemoteWorkspace {
    pub(super) path: String,
    _checkout: Option<Checkout>,
}

impl BambooRuntimeExecutor {
    pub(super) async fn remote_workspace(
        &self,
        run: &RunSpec,
    ) -> Result<Option<RemoteWorkspace>, &'static str> {
        let Some((context, lease)) = run.permission_policy.as_ref().and_then(|context| {
            context
                .environment_lease
                .as_ref()
                .map(|lease| (context, lease))
        }) else {
            return if self.checkout_cache.is_some() {
                Err("remote_environment_lease_missing_or_host_path_present")
            } else {
                Ok(None)
            };
        };
        if context.workspace_path.is_some()
            || context.inherit_session_grants
            || context.session_id != lease.actor_id
        {
            return Err("remote_environment_host_path_or_grants_rejected");
        }
        if let Some(cache) = self.checkout_cache.as_ref() {
            if let (Some(id), Some(parent)) = (
                &run.project_id,
                std::env::var_os("BAMBOO_PROJECT_CACHE_DIR"),
            ) {
                let parent = PathBuf::from(parent);
                let project = parent.join(id.as_str());
                if !parent.is_absolute()
                    || tokio::fs::canonicalize(&project)
                        .await
                        .map_err(|_| UNAVAILABLE)?
                        != project
                {
                    return Err(UNAVAILABLE);
                }
                let reader = cache_reader(project.clone()).await?;
                return RemoteWorkspace::prepare_locked(
                    &project,
                    lease,
                    run,
                    &self.checkout_slots,
                    Some(reader),
                )
                .await
                .map(Some);
            }
            return RemoteWorkspace::prepare_locked(cache, lease, run, &self.checkout_slots, None)
                .await
                .map(Some);
        }
        let workspace = self
            .workspace
            .as_deref()
            .ok_or("remote_environment_worker_workspace_missing")?;
        let path = lease.validate(workspace, run).await?;
        Ok(Some(RemoteWorkspace {
            path: path.to_string_lossy().into_owned(),
            _checkout: None,
        }))
    }
}

// The receiver reclaims objects with an exclusive flock. A private index
// using alternates must keep its shared lock until the checkout is removed.
async fn cache_reader(project: PathBuf) -> Result<std::fs::File, &'static str> {
    tokio::task::spawn_blocking(move || {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(project.join(".bamboo-cache.lock"))
            .map_err(|_| UNAVAILABLE)?;
        file.lock_shared().map_err(|_| UNAVAILABLE)?;
        Ok(file)
    })
    .await
    .map_err(|_| UNAVAILABLE)?
}

impl RemoteWorkspace {
    async fn prepare_locked(
        cache: &Path,
        lease: &EnvironmentLease,
        run: &RunSpec,
        slots: &Path,
        reader: Option<File>,
    ) -> Result<Self, &'static str> {
        lease.validate_cached_tree(cache, run).await?;
        let cache = cache.to_owned();
        let commit = lease.git_commit.clone();
        let slots = slots.to_owned();
        // If the broker aborts preparation, the blocking job still owns its
        // directory through Git's exit and drops the unclaimed guard itself.
        let checkout =
            tokio::task::spawn_blocking(move || Checkout::add(&cache, &commit, &slots, reader))
                .await
                .map_err(|_| UNAVAILABLE)??;
        let workspace = checkout.root.join(&lease.workspace_relpath);
        let canonical = tokio::fs::canonicalize(&workspace)
            .await
            .map_err(|_| UNAVAILABLE)?;
        if canonical != workspace || !canonical.starts_with(&checkout.root) {
            return Err("remote_environment_path_unsupported");
        }
        let path = canonical
            .to_str()
            .ok_or("remote_environment_path_unsupported")?;
        if lease.validate(path, run).await? != canonical {
            return Err("remote_environment_snapshot_changed");
        }
        Ok(Self {
            path: path.to_owned(),
            _checkout: Some(checkout),
        })
    }
}

// Bound checkout storage across concurrent processes sharing the Worker home.
// The tree inspector enforces the byte and file limits before materialization.
const CHECKOUT_SLOTS: usize = 4;

struct Checkout {
    root: PathBuf,
    _slot: File,
    // Git alternates borrow objects from the receiver for the entire run.
    _reader: Option<File>,
}

fn local_git(cache: &Path) -> Command {
    let mut git = Command::new("git");
    git.env_clear();
    for key in ["PATH", "SystemRoot", "TEMP", "TMP", "TMPDIR"] {
        if let Some(value) = std::env::var_os(key) {
            git.env(key, value);
        }
    }
    sanitize_git_environment(&mut git);
    git.env("GIT_CONFIG_NOSYSTEM", "1")
        .env(
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        )
        .env("GIT_LFS_SKIP_SMUDGE", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .arg("-C")
        .arg(cache)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "submodule.recurse=false",
        ]);
    git
}

fn owned_directory(path: &Path) -> Result<(), &'static str> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => Ok(()),
        Err(e)
            if e.kind() == std::io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(path).is_ok_and(|m| m.is_dir()) =>
        {
            Ok(())
        }
        _ => Err(UNAVAILABLE),
    }
}

impl Checkout {
    fn claim(slots: &Path, reader: Option<File>) -> Result<Self, &'static str> {
        owned_directory(slots)?;
        let slots = slots.canonicalize().map_err(|_| UNAVAILABLE)?;
        for index in 0..CHECKOUT_SLOTS {
            let path = slots.join(format!("{index}.lock"));
            let mut options = File::options();
            options.read(true).write(true).create(true).truncate(false);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                    .mode(0o600);
            }
            let mut slot = options.open(&path).map_err(|_| UNAVAILABLE)?;
            match slot.try_lock() {
                Ok(()) => {}
                Err(fs::TryLockError::WouldBlock) => continue,
                Err(_) => return Err(UNAVAILABLE),
            }
            let metadata = slot.metadata().map_err(|_| UNAVAILABLE)?;
            if !metadata.is_file() || metadata.len() > 32 {
                continue;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if metadata.nlink() != 1 {
                    continue;
                }
            }
            let mut previous = String::new();
            (&slot)
                .take(34)
                .read_to_string(&mut previous)
                .map_err(|_| UNAVAILABLE)?;
            // Never scan or prune siblings. Recover only this slot's exact
            // private checkout after another process relinquished its lock.
            if !previous.is_empty() {
                let Ok(id) = uuid::Uuid::parse_str(&previous) else {
                    continue;
                };
                if previous != id.simple().to_string() {
                    continue;
                }
                let stale = slots.join(format!("{index}-{previous}"));
                match fs::symlink_metadata(&stale) {
                    Ok(meta) if meta.is_dir() => {
                        let marker = stale.join(".owner");
                        if !fs::symlink_metadata(&marker)
                            .is_ok_and(|m| m.is_file() && m.len() == 32)
                            || fs::read_to_string(marker).ok().as_ref() != Some(&previous)
                        {
                            continue;
                        }
                        fs::remove_dir_all(&stale).map_err(|_| UNAVAILABLE)?;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    _ => continue,
                }
            }
            let id = uuid::Uuid::new_v4().simple().to_string();
            slot.rewind().map_err(|_| UNAVAILABLE)?;
            slot.write_all(id.as_bytes()).map_err(|_| UNAVAILABLE)?;
            slot.sync_data().map_err(|_| UNAVAILABLE)?;
            let container = slots.join(format!("{index}-{id}"));
            fs::create_dir(&container).map_err(|_| UNAVAILABLE)?;
            let checkout = Self {
                root: container.join("work"),
                _slot: slot,
                _reader: reader,
            };
            fs::write(container.join(".owner"), id).map_err(|_| UNAVAILABLE)?;
            fs::create_dir(&checkout.root).map_err(|_| UNAVAILABLE)?;
            return Ok(checkout);
        }
        Err("remote_environment_checkout_capacity")
    }

    fn add(
        cache: &Path,
        commit: &str,
        slots: &Path,
        reader: Option<File>,
    ) -> Result<Self, &'static str> {
        let output = local_git(cache)
            .args([
                "rev-parse",
                "--path-format=absolute",
                "--git-path",
                "objects",
            ])
            .stdout(Stdio::piped())
            .output()
            .map_err(|_| "remote_environment_git_unavailable")?;
        if !output.status.success() {
            return Err(UNSUPPORTED);
        }
        let line = std::str::from_utf8(&output.stdout).map_err(|_| UNSUPPORTED)?;
        let objects = line.strip_suffix('\n').ok_or(UNSUPPORTED)?;
        if !Path::new(objects).is_absolute() || objects.contains(['\r', '\n']) {
            return Err(UNSUPPORTED);
        }
        let checkout = Self::claim(slots, reader)?;
        let run = |args: &[&str]| {
            if local_git(&checkout.root)
                .args(args)
                .status()
                .map_err(|_| "remote_environment_git_unavailable")?
                .success()
            {
                Ok(())
            } else {
                Err(UNSUPPORTED)
            }
        };
        let format = if commit.len() == 64 {
            "--object-format=sha256"
        } else {
            "--object-format=sha1"
        };
        run(&["init", "--quiet", "--template=", format])?;
        let git = checkout.root.join(".git");
        fs::write(git.join("objects/info/alternates"), format!("{objects}\n"))
            .map_err(|_| UNAVAILABLE)?;
        fs::create_dir_all(git.join("info")).map_err(|_| UNAVAILABLE)?;
        // Keep materialized bytes within the validated blob budget, even
        // when the tracked .gitattributes would normally rewrite them.
        fs::write(
            git.join("info/attributes"),
            "* -text -ident -filter -working-tree-encoding !eol\n",
        )
        .map_err(|_| UNAVAILABLE)?;
        run(&["update-ref", "--no-deref", "HEAD", commit])?;
        run(&["read-tree", "--reset", "-u", "HEAD"])?;
        Ok(checkout)
    }
}

impl Drop for Checkout {
    fn drop(&mut self) {
        if let Some(container) = self.root.parent() {
            if fs::remove_dir_all(container).is_err() {
                tracing::warn!("private checkout cleanup deferred until the next slot claim");
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::protocol_run;
    use super::*;
    use std::fs;

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = local_git(repo)
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
            ])
            .args(args)
            .stdout(Stdio::piped())
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    pub(in crate::subagent_worker) async fn fixture() -> (TempDir, EnvironmentLease, RunSpec) {
        let cache = tempfile::tempdir().unwrap();
        let repo = cache.path();
        git(repo, &["init", "-q"]);
        fs::create_dir(repo.join("src")).unwrap();
        fs::write(repo.join("src/file"), "old").unwrap();
        fs::write(repo.join(".gitignore"), "*.out\n").unwrap();
        git(repo, &["add", "."]);
        git(repo, &["commit", "-qm", "old"]);
        fs::write(repo.join("src/file"), "requested").unwrap();
        git(repo, &["commit", "-qam", "requested"]);
        let lease =
            EnvironmentLease::capture(repo.join("src").to_str().unwrap(), "child", "run", 1)
                .await
                .unwrap();
        (cache, lease, protocol_run("child", "run", vec![]))
    }

    #[test]
    fn full_slots_recover_only_an_owned_inactive_checkout() {
        let slots = tempfile::tempdir().unwrap();
        let claim = || Checkout::claim(slots.path(), None);
        let mut active: Vec<_> = (0..CHECKOUT_SLOTS).map(|_| claim().unwrap()).collect();
        assert_eq!(claim().err(), Some("remote_environment_checkout_capacity"));
        let abandoned = active.pop().unwrap();
        let stale = abandoned.root.clone();
        // Recreate the on-disk state left by an interrupted owner.
        let marker = stale.parent().unwrap().join(".owner");
        let owner = fs::read(&marker).unwrap();
        drop(abandoned);
        fs::create_dir_all(&stale).unwrap();
        fs::write(marker, owner).unwrap();
        let recovered = claim().unwrap();
        assert_ne!(recovered.root, stale);
        assert!(!stale.exists());
        assert!(active.iter().all(|c| c.root.exists()));
        let unrelated = recovered.root.clone();
        drop(recovered);
        fs::create_dir_all(&unrelated).unwrap();
        fs::write(unrelated.parent().unwrap().join(".owner"), "foreign").unwrap();
        assert_eq!(claim().err(), Some("remote_environment_checkout_capacity"));
        assert!(unrelated.exists());
    }

    #[tokio::test]
    async fn private_index_preserves_blobs_and_pins_cache_until_checkout_release() {
        let (cache, _, run) = fixture().await;
        let repo = cache.path();
        let slots = tempfile::tempdir().unwrap();
        fs::write(repo.join("src/file"), "$Id$\n").unwrap();
        fs::write(repo.join(".gitattributes"), "src/file ident\n").unwrap();
        git(repo, &["add", "."]);
        git(repo, &["commit", "-qm", "ident"]);
        let lease =
            EnvironmentLease::capture(repo.join("src").to_str().unwrap(), "child", "run", 1)
                .await
                .unwrap();
        let guard = cache_reader(repo.to_owned()).await.unwrap();
        let checkout =
            RemoteWorkspace::prepare_locked(repo, &lease, &run, slots.path(), Some(guard))
                .await
                .unwrap();
        assert_eq!(
            fs::read_to_string(Path::new(&checkout.path).join("file")).unwrap(),
            "$Id$\n"
        );
        let collector = File::options()
            .read(true)
            .write(true)
            .open(repo.join(".bamboo-cache.lock"))
            .unwrap();
        assert!(matches!(
            collector.try_lock(),
            Err(fs::TryLockError::WouldBlock)
        ));
        drop(checkout);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                match collector.try_lock() {
                    Ok(()) => break,
                    Err(fs::TryLockError::WouldBlock) => {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await
                    }
                    Err(e) => panic!("unexpected cache lock failure: {e}"),
                }
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn active_cache_readers_exclude_reclamation() {
        let root = tempfile::tempdir().unwrap();
        let first = cache_reader(root.path().into()).await.unwrap();
        let second = cache_reader(root.path().into()).await.unwrap();
        let collector = fs::OpenOptions::new()
            .write(true)
            .open(root.path().join(".bamboo-cache.lock"))
            .unwrap();
        drop(first);
        assert!(matches!(
            collector.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(second);
        // A Git subprocess starting in parallel can briefly inherit the open
        // description until exec. The next collection attempt must succeed.
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                match collector.try_lock() {
                    Ok(()) => break,
                    Err(std::fs::TryLockError::WouldBlock) => {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    Err(e) => panic!("unexpected lock error: {e}"),
                }
            }
        })
        .await
        .expect("reader lock was not released");
    }

    #[tokio::test]
    async fn isolated_checkout_uses_cached_commit_without_touching_stale_dirty_or_active_trees() {
        let (cache, lease, run) = fixture().await;
        let slots = tempfile::tempdir().unwrap();
        let repo = cache.path();
        git(repo, &["checkout", "--detach", "-q", "HEAD~1"]);
        let original = git(repo, &["worktree", "list", "--porcelain"]);
        fs::write(repo.join("src/file"), "local edits").unwrap();
        fs::write(repo.join("ignored.out"), "local output").unwrap();
        let (first, second) = tokio::join!(
            RemoteWorkspace::prepare_locked(repo, &lease, &run, slots.path(), None),
            RemoteWorkspace::prepare_locked(repo, &lease, &run, slots.path(), None)
        );
        let first = first.unwrap();
        let second = second.unwrap();
        let a = PathBuf::from(&first.path);
        let b = PathBuf::from(&second.path);
        assert_ne!(a, b);
        assert!(a.ends_with("src"));
        assert_eq!(fs::read_to_string(a.join("file")).unwrap(), "requested");
        fs::write(a.join("build.out"), "ignored").unwrap();
        assert_eq!(
            lease.validate(&first.path, &run).await.unwrap_err(),
            "remote_environment_checkout_not_clean"
        );
        drop(first);
        assert!(!a.exists());
        assert_eq!(lease.validate(&second.path, &run).await.unwrap(), b);
        drop(second);
        assert!(!b.exists());
        assert_eq!(git(repo, &["worktree", "list", "--porcelain"]), original);
        assert_eq!(
            fs::read_to_string(repo.join("src/file")).unwrap(),
            "local edits"
        );
        assert_eq!(
            fs::read_to_string(repo.join("ignored.out")).unwrap(),
            "local output"
        );
    }

    #[tokio::test]
    async fn isolated_checkout_rejects_wrong_path_missing_commit_stale_lease_and_wrong_bytes() {
        let (cache, lease, run) = fixture().await;
        let repo = cache.path();
        let slots = tempfile::tempdir().unwrap();
        let original = git(repo, &["worktree", "list", "--porcelain"]);
        for (case, error) in [
            ("path", "remote_environment_snapshot_mismatch"),
            ("missing", "remote_environment_git_commit_unavailable"),
            ("stale", "remote_environment_lease_invalid"),
            ("traversal", "remote_environment_lease_invalid"),
            ("ref", "remote_environment_lease_invalid"),
            ("bytes", "remote_environment_snapshot_mismatch"),
        ] {
            let mut rejected = lease.clone();
            match case {
                "path" => rejected.workspace_relpath = ".".into(),
                "missing" => rejected.git_commit = "1".repeat(40),
                "stale" => rejected.execution_epoch += 1,
                "traversal" => rejected.workspace_relpath = "../src".into(),
                "ref" => rejected.git_commit = "HEAD".into(),
                _ => rejected.content_sha256 = "0".repeat(64),
            }
            assert_eq!(
                RemoteWorkspace::prepare_locked(
                    &repo.join("src"),
                    &rejected,
                    &run,
                    slots.path(),
                    None
                )
                .await
                .err(),
                Some(error),
                "{case}"
            );
            assert_eq!(git(repo, &["worktree", "list", "--porcelain"]), original);
        }
    }
}
