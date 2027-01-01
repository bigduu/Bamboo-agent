//! Host-pinned directory handles for opt-in, invocation-scoped native Read.
use super::{
    read_tracker, render_directory_entries, render_read, ReadArgs, ReadTool, MAX_TRACKED_FILE_SIZE,
};
use bamboo_agent_core::{ToolCtx, ToolError, ToolOutcome};
use cap_fs_ext::{DirExt, FollowSymlinks, MetadataExt, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use std::{
    io::{self, Read},
    path::{Component, Path, PathBuf},
    sync::Arc,
};

#[derive(Clone)]
pub struct ReadRoot {
    path: PathBuf,
    dir: Arc<Dir>,
    identity: (u64, u64),
}

fn denied() -> ToolError {
    ToolError::execution(
        "Read requires a current, authorized session directory and a plain file or directory",
    )
}

impl ReadRoot {
    pub fn open(path: &Path) -> io::Result<Self> {
        let canonical = path.canonicalize()?;
        if !path.is_absolute() || canonical.parent().is_none() || canonical.to_str().is_none() {
            return Err(io::Error::other("expected an absolute workspace directory"));
        }
        let dir = Dir::open_ambient_dir(&canonical, cap_std::ambient_authority())?;
        let meta = dir.dir_metadata()?;
        Ok(Self {
            path: canonical,
            dir: Arc::new(dir),
            identity: (meta.dev(), meta.ino()),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn identity(&self) -> (u64, u64) {
        self.identity
    }

    pub fn current(&self) -> bool {
        Self::open(&self.path)
            .is_ok_and(|now| now.path == self.path && now.identity == self.identity)
    }

    // Walk from the original handle. A renamed ancestor or a newly inserted
    // symlink must not redirect a later open to a different tree.
    fn capture(&self, path: &Path) -> io::Result<Capture> {
        let relative = path.strip_prefix(&self.path).map_err(io::Error::other)?;
        let mut dir = self.dir.try_clone()?;
        let mut components = relative.components().peekable();
        while let Some(component) = components.next() {
            let Component::Normal(name) = component else {
                return Err(io::Error::other("invalid component"));
            };
            if components.peek().is_some() {
                dir = dir.open_dir_nofollow(name)?;
                continue;
            }
            let meta = dir.symlink_metadata(name)?;
            if meta.is_dir() {
                dir = dir.open_dir_nofollow(name)?;
                break;
            }
            if !meta.is_file() || meta.len() > MAX_TRACKED_FILE_SIZE {
                return Err(io::Error::other("not a bounded file"));
            }
            let mut options = OpenOptions::new();
            options.read(true).follow(FollowSymlinks::No);
            #[cfg(unix)]
            {
                use cap_std::fs::OpenOptionsExt;
                options.custom_flags(libc::O_NONBLOCK);
            }
            let file = dir.open_with(name, &options)?.into_std();
            let before = file.metadata()?;
            if !before.is_file() || before.len() > MAX_TRACKED_FILE_SIZE {
                return Err(io::Error::other("not a bounded file"));
            }
            let mut bytes = Vec::with_capacity(before.len() as usize);
            file.take(MAX_TRACKED_FILE_SIZE + 1)
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 != before.len() {
                return Err(io::Error::other("file changed"));
            }
            return Ok(Capture::File(before, bytes));
        }
        let mut entries = Vec::new();
        for entry in dir.entries()? {
            let entry = entry?;
            let mut name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type()?.is_dir() {
                name.push('/');
            }
            entries.push(name);
        }
        entries.sort();
        Ok(Capture::Directory(entries))
    }
}

enum Capture {
    File(std::fs::Metadata, Vec<u8>),
    Directory(Vec<String>),
}

pub struct ReadScope {
    roots: Vec<ReadRoot>,
    authorized: Box<dyn Fn(&Path) -> bool + Send + Sync>,
}

impl ReadScope {
    pub fn new(
        roots: Vec<ReadRoot>,
        authorized: impl Fn(&Path) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            roots,
            authorized: Box::new(authorized),
        }
    }

    fn capture(&self, path: &Path) -> Result<Capture, ToolError> {
        let mut matches = self
            .roots
            .iter()
            .filter(|root| path.starts_with(root.path()));
        let root = matches.next().ok_or_else(denied)?;
        if matches.next().is_some()
            || ReadTool::is_blocked_device_path(path)
            || path
                .components()
                .any(|component| component == Component::ParentDir)
        {
            return Err(denied());
        }
        let valid = || root.current() && (self.authorized)(path);
        if !valid() {
            return Err(denied());
        }
        let capture = root.capture(path).map_err(|_| denied())?;
        if let Capture::File(meta, bytes) = &capture {
            let Capture::File(next, repeat) = root.capture(path).map_err(|_| denied())? else {
                return Err(denied());
            };
            if !read_tracker::metadata_matches(meta, &next) || *bytes != repeat {
                return Err(denied());
            }
        }
        valid().then_some(capture).ok_or_else(denied)
    }

    pub(crate) async fn invoke(
        self: Arc<Self>,
        args: serde_json::Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        let parsed: ReadArgs = serde_json::from_value(args).map_err(|_| denied())?;
        let target = PathBuf::from(parsed.file_path.trim());
        #[cfg(windows)]
        let target = {
            let resolved = target.canonicalize().map_err(|_| denied())?;
            if target != resolved
                && target != Path::new(&bamboo_config::paths::path_to_display_string(&resolved))
            {
                return Err(denied());
            }
            resolved
        };
        let result = tokio::task::spawn_blocking(move || self.capture(&target))
            .await
            .map_err(|_| denied())??;
        match result {
            Capture::Directory(entries) => Ok(ToolOutcome::text_with_display(
                true,
                render_directory_entries(&entries, parsed.offset.unwrap_or(0), parsed.limit),
                "Collapsible",
            )),
            Capture::File(meta, bytes) => {
                let stable = read_tracker::StableFileRead::from_bytes(&meta, bytes);
                read_tracker::mark_stable_read(
                    ctx.session_id().ok_or_else(denied)?,
                    parsed.file_path.trim(),
                    &stable,
                )
                .await;
                Ok(ToolOutcome::Completed(render_read(&parsed, stable.bytes())))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn no_capture_after_revocation_or_root_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().canonicalize().unwrap().join("root");
        fs::create_dir(&path).unwrap();
        let root = ReadRoot::open(&path).unwrap();
        let file = path.join("sample.txt");
        fs::write(&file, "hello").unwrap();
        let stop = tokio_util::sync::CancellationToken::new();
        let cancel = stop.clone();
        let scope = ReadScope::new(vec![root.clone()], move |_| {
            // Withdraw access between capture and release.
            let active = !cancel.is_cancelled();
            cancel.cancel();
            active
        });
        assert!(scope.capture(&file).is_err());
        assert!(stop.is_cancelled());
        assert!(scope.capture(&path).is_err());
        let live = ReadScope::new(vec![root], |_| true);
        assert!(live.capture(&file).is_ok());
        assert!(live.capture(&path).is_ok());
        assert!(live.capture(&path.join("../root/sample.txt")).is_err());
        #[cfg(unix)]
        {
            fs::rename(&path, path.with_extension("old")).unwrap();
            fs::create_dir(&path).unwrap();
            fs::write(&file, "new").unwrap();
            assert!(live.capture(&file).is_err());
            assert!(live.capture(&path).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn directory_and_file_symlinks_are_not_read_grants() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().canonicalize().unwrap();
        let path = parent.join("root");
        fs::create_dir(&path).unwrap();
        fs::write(parent.join("sample"), "neighbor").unwrap();
        symlink(&parent, path.join("linked")).unwrap();
        symlink(parent.join("sample"), path.join("file")).unwrap();
        let scope = ReadScope::new(vec![ReadRoot::open(&path).unwrap()], |_| true);
        for target in ["linked", "linked/sample", "file"] {
            assert!(scope.capture(&path.join(target)).is_err());
        }
    }
}
