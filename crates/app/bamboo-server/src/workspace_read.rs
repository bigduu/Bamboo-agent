//! Handle-relative read primitives for validated workspaces. Callers own
//! authorization, file selection and byte limits.
use cap_std::{
    ambient_authority,
    fs::{Dir, File, Metadata},
};
use serde::{Deserialize, Serialize};
use std::{
    io,
    path::{Component, Path, PathBuf},
};

fn denied(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FileIdentity {
    device: u64,
    inode: u64,
}

#[cfg(any(unix, windows))]
pub(crate) fn file_metadata(metadata: &Metadata) -> io::Result<(FileIdentity, u64)> {
    #[cfg(windows)]
    use cap_fs_ext::MetadataExt;
    #[cfg(unix)]
    use cap_std::fs::MetadataExt;
    Ok((
        FileIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        },
        metadata.nlink(),
    ))
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn file_metadata(_: &Metadata) -> io::Result<(FileIdentity, u64)> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Workspace file identity is unavailable",
    ))
}

#[cfg(unix)]
fn open_child_directory(parent: &Dir, name: &Path) -> io::Result<Dir> {
    use rustix::fs::{openat, Mode, OFlags};
    use std::os::fd::AsFd;
    let fd = openat(
        parent.as_fd(),
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    Ok(Dir::from_std_file(fd.into()))
}

#[cfg(windows)]
fn open_child_directory(parent: &Dir, name: &Path) -> io::Result<Dir> {
    use cap_fs_ext::DirExt;
    parent.open_dir_nofollow(name)
}

#[cfg(not(any(unix, windows)))]
fn open_child_directory(_: &Dir, _: &Path) -> io::Result<Dir> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "No-follow file reads are unavailable",
    ))
}

pub(crate) fn open_workspace(path: &Path) -> io::Result<Dir> {
    let mut parts = path.components().peekable();
    let mut anchor = PathBuf::new();
    if let Some(Component::Prefix(prefix)) = parts.peek() {
        anchor.push(prefix.as_os_str());
        parts.next();
    }
    if parts.next() != Some(Component::RootDir) {
        return Err(denied(
            "Workspace read requires an absolute Project workspace",
        ));
    }
    anchor.push(std::path::MAIN_SEPARATOR_STR);
    let mut dir = Dir::open_ambient_dir(&anchor, ambient_authority())?;
    for part in parts {
        let Component::Normal(part) = part else {
            return Err(denied("Invalid Project workspace component"));
        };
        dir = open_child_directory(&dir, Path::new(part))?;
    }
    Ok(dir)
}

pub(crate) fn open_regular_file(
    workspace: Dir,
    relative_path: &str,
) -> io::Result<(File, FileIdentity)> {
    if !Path::new(relative_path)
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(denied("Invalid workspace file component"));
    }
    let mut parent = workspace;
    let mut parts = Path::new(relative_path).components().peekable();
    while let Some(Component::Normal(part)) = parts.next() {
        let name = Path::new(part);
        if parts.peek().is_some() {
            parent = open_child_directory(&parent, name)?;
            continue;
        }
        let named = parent.symlink_metadata(name)?;
        let (identity, links) = file_metadata(&named)?;
        if !named.is_file() || links != 1 {
            return Err(denied(
                "Workspace read requires a regular file with one link",
            ));
        }
        let file = open_leaf(&parent, name)?;
        let opened = file.metadata()?;
        if !opened.is_file() || file_metadata(&opened)? != (identity, 1) {
            return Err(denied("File changed while opening"));
        }
        return Ok((file, identity));
    }
    Err(denied("File path must be relative to the workspace"))
}

fn open_leaf(parent: &Dir, name: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        use rustix::fs::{openat, Mode, OFlags};
        use std::os::fd::AsFd;
        let fd = openat(
            parent.as_fd(),
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        Ok(File::from_std(fd.into()))
    }
    #[cfg(windows)]
    {
        use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
        parent.open_with(
            name,
            cap_std::fs::OpenOptions::new()
                .read(true)
                .follow(FollowSymlinks::No),
        )
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (parent, name);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "No-follow file reads are unavailable",
        ))
    }
}
