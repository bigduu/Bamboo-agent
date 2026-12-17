//! Resolve every destination relative to a retained directory capability.
//! No final mutation reopens a parent from an ambient absolute path.
use super::{destination, Result, CONFLICT, FAILED, LIMIT, MAX_BYTES, UNSAFE};
use cap_fs_ext::{DirExt, FollowSymlinks, MetadataExt, OpenOptionsFollowExt};
use cap_std::fs::{Dir, Metadata, OpenOptions, Permissions};
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
};

type Identity = (u64, u64);

fn identity(metadata: &Metadata) -> Identity {
    (metadata.dev(), metadata.ino())
}

fn open_parent(root: &Path, path: &Path) -> Result<Dir> {
    destination(root, path)?;
    let mut parent =
        Dir::open_ambient_dir(root, cap_std::ambient_authority()).map_err(|_| UNSAFE)?;
    let relative = path
        .parent()
        .ok_or(UNSAFE)?
        .strip_prefix(root)
        .map_err(|_| UNSAFE)?;
    for component in relative.components() {
        parent = parent
            .open_dir_nofollow(component.as_os_str())
            .map_err(|_| UNSAFE)?;
    }
    Ok(parent)
}

pub(super) struct Target {
    parent: Dir,
    name: PathBuf,
    permissions: Option<Permissions>,
    pub(super) identity: Option<Identity>,
    pub(super) parent_id: Identity,
    published: std::cell::Cell<Option<Identity>>,
}

impl Target {
    pub(super) fn capture(root: &Path, path: &Path) -> Result<Self> {
        let parent = open_parent(root, path)?;
        let name = PathBuf::from(path.file_name().ok_or(UNSAFE)?);
        let mut target = Self {
            parent_id: identity(&parent.dir_metadata().map_err(|_| UNSAFE)?),
            published: std::cell::Cell::new(None),
            parent,
            name,
            permissions: None,
            identity: None,
        };
        if let Some(file) = target.file()? {
            let meta = file.metadata().map_err(|_| UNSAFE)?;
            target.identity = Some(identity(&meta));
            target.permissions = Some(meta.permissions());
        }
        Ok(target)
    }

    fn file(&self) -> Result<Option<cap_std::fs::File>> {
        let mut opts = OpenOptions::new();
        opts.read(true).follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            opts.custom_flags(libc::O_NONBLOCK);
        }
        match self.parent.open_with(&self.name, &opts) {
            Ok(file) => {
                let meta = file.metadata().map_err(|_| UNSAFE)?;
                if !meta.is_file() || meta.nlink() != 1 {
                    return Err(UNSAFE);
                }
                Ok(Some(file))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(UNSAFE),
        }
    }

    fn verify(
        &self,
        root: &Path,
        path: &Path,
        expected: Option<&[u8]>,
        reverse: bool,
    ) -> Result<()> {
        let reopened = open_parent(root, path)?;
        if identity(&reopened.dir_metadata().map_err(|_| UNSAFE)?)
            != identity(&self.parent.dir_metadata().map_err(|_| UNSAFE)?)
        {
            return Err(CONFLICT);
        }
        let file = self.file()?;
        let (file, expected) = match (file, expected) {
            (None, None) => return Ok(()),
            (Some(file), Some(expected)) => (file, expected),
            _ => return Err(CONFLICT),
        };
        let meta = file.metadata().map_err(|_| CONFLICT)?;
        let expected_id = if reverse {
            self.published.get()
        } else {
            self.identity
        };
        if Some(identity(&meta)) != expected_id {
            return Err(CONFLICT);
        }
        if meta.len() > MAX_BYTES {
            return Err(LIMIT);
        }
        let mut bytes = Vec::new();
        file.take(expected.len() as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| CONFLICT)?;
        if bytes != expected {
            return Err(CONFLICT);
        }
        Ok(())
    }

    pub(super) fn replace(
        &self,
        root: &Path,
        path: &Path,
        expected: Option<&[u8]>,
        wanted: Option<&[u8]>,
        reverse: bool,
    ) -> Result<()> {
        self.verify(root, path, expected, reverse)?;
        let Some(bytes) = wanted else {
            return self.parent.remove_file(&self.name).map_err(|_| FAILED);
        };
        let temp = format!(".bamboo-{}.tmp", uuid::Uuid::new_v4());
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = self.parent.open_with(&temp, &options).map_err(|_| FAILED)?;
        let result = (|| {
            file.write_all(bytes).map_err(|_| FAILED)?;
            if let Some(perms) = &self.permissions {
                file.set_permissions(perms.clone()).map_err(|_| FAILED)?;
            }
            file.sync_all().map_err(|_| FAILED)?;
            let staged = identity(&file.metadata().map_err(|_| FAILED)?);
            drop(file);
            self.verify(root, path, expected, reverse)?;
            let mut opts = OpenOptions::new();
            opts.read(true).follow(FollowSymlinks::No);
            let meta = self
                .parent
                .open_with(&temp, &opts)
                .and_then(|f| f.metadata())
                .map_err(|_| CONFLICT)?;
            if identity(&meta) != staged || meta.nlink() != 1 {
                return Err(CONFLICT);
            }
            let replaced = if expected.is_some() {
                self.parent
                    .rename(&temp, &self.parent, &self.name)
                    .map_err(|_| FAILED)
            } else {
                self.parent
                    .hard_link(&temp, &self.parent, &self.name)
                    .map_err(|_| FAILED)
            };
            replaced?;
            if !reverse {
                self.published.set(Some(staged));
            }
            Ok(())
        })();
        if result.is_err() || expected.is_none() {
            let _ = self.parent.remove_file(&temp);
        }
        result
    }
}
