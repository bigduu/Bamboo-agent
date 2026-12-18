//! Metadata only. Missing an input would turn it into an apparent new output,
//! so an incomplete baseline must fail before launching the prompt.
use super::{sensitive, within};
use cap_fs_ext::{DirExt, MetadataExt};
use cap_std::fs::{Dir, Metadata};
use std::{
    collections::HashSet,
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const ENTRY_LIMIT: usize = 8192;
const DEPTH_LIMIT: usize = 24;
const PATH_BUDGET: usize = 4 * 1024 * 1024;

#[derive(Default)]
pub(super) struct Inputs {
    paths: HashSet<PathBuf>,
    ids: HashSet<(u64, u64, Option<cap_std::time::SystemTime>)>,
}

impl Inputs {
    pub(super) fn collect(roots: &[(PathBuf, Dir)], excluded: &[PathBuf]) -> io::Result<Self> {
        let mut inputs = Self::default();
        walk(
            roots,
            excluded,
            Instant::now() + Duration::from_secs(5),
            |path, meta, eligible| {
                inputs
                    .paths
                    .insert(PathBuf::from(path.as_os_str().to_ascii_lowercase()));
                // Renaming a pre-existing file must not make it eligible.
                if !eligible || !meta.is_dir() {
                    inputs
                        .ids
                        .insert((meta.dev(), meta.ino(), meta.created().ok()));
                }
                Ok(true)
            },
        )?;
        Ok(inputs)
    }

    pub(super) fn existing_path(&self, path: &Path) -> bool {
        // Match the conservative exclusions used by within() even if a
        // replacement changes spelling on a case-folding volume.
        self.paths
            .contains(Path::new(&path.as_os_str().to_ascii_lowercase()))
    }

    pub(super) fn existing_file(&self, meta: &Metadata) -> bool {
        // Inodes may be recycled within a single command. Use the same metadata
        // source at both boundaries including birth time where available.
        self.ids
            .contains(&(meta.dev(), meta.ino(), meta.created().ok()))
    }
}

pub(super) fn walk(
    roots: &[(PathBuf, Dir)],
    excluded: &[PathBuf],
    expires: Instant,
    mut visit: impl FnMut(&Path, &Metadata, bool) -> io::Result<bool>,
) -> io::Result<()> {
    let mut scan = Scan {
        excluded,
        expires,
        entries: ENTRY_LIMIT,
        names: PATH_BUDGET,
    };
    for (root, dir) in roots {
        if !excluded.iter().any(|p| within(root, p)) {
            scan.directory(dir, root, 0, &mut visit)?;
        }
    }
    Ok(())
}

struct Scan<'a> {
    excluded: &'a [PathBuf],
    expires: Instant,
    entries: usize,
    names: usize,
}

impl Scan<'_> {
    fn directory(
        &mut self,
        dir: &Dir,
        path: &Path,
        depth: usize,
        visit: &mut impl FnMut(&Path, &Metadata, bool) -> io::Result<bool>,
    ) -> io::Result<()> {
        let device = dir.dir_metadata()?.dev();
        for entry in dir.entries()? {
            if self.entries == 0 || depth >= DEPTH_LIMIT || Instant::now() >= self.expires {
                return Err(io::Error::other("recovery root scan limit exceeded"));
            }
            self.entries -= 1;
            let name = entry?.file_name();
            let child = path.join(&name);
            let eligible = child.as_os_str().len() <= 4096
                && child
                    .to_str()
                    .is_some_and(|s| !s.chars().any(char::is_control))
                && !sensitive(&name.to_string_lossy())
                && !self.excluded.iter().any(|p| within(&child, p));
            self.names = self
                .names
                .checked_sub(child.as_os_str().len())
                .ok_or_else(|| io::Error::other("recovery path budget exceeded"))?;
            let meta = dir.symlink_metadata(&name)?;
            let descend = visit(&child, &meta, eligible)?;
            if descend && eligible && meta.is_dir() && meta.dev() == device {
                let opened = dir.open_dir_nofollow(&name)?;
                let pinned = opened.dir_metadata()?;
                if pinned.dev() != device || pinned.ino() != meta.ino() {
                    return Err(io::Error::other("recovery directory changed during scan"));
                }
                self.directory(&opened, &child, depth + 1, visit)?;
            }
        }
        Ok(())
    }
}
