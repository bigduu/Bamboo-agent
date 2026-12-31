use bamboo_domain::unix_path::{self, visit_names};
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::os::unix::ffi::OsStringExt;
use std::path::Path;

use super::{Directory, Error, ReadBudget};

impl Directory {
    pub fn open_absolute(path: &Path) -> Result<Self, Error> {
        unix_path::open_absolute_directory(path)
            .map(Self)
            .map_err(|error| match error.raw_os_error() {
                Some(libc::ENOENT) => Error::NotFound,
                Some(libc::ELOOP | libc::ENOTDIR | libc::EINVAL) => Error::UnsupportedAuthority,
                _ => Error::StorageUnavailable,
            })
    }
    pub fn entries(&self, budget: &mut ReadBudget) -> Result<Vec<OsString>, Error> {
        let mut entries = Vec::new();
        visit_names(&self.0, Error::StorageUnavailable, |name| {
            budget.entries += 1;
            if budget.entries > budget.limits.directory_entries {
                return Err(Error::BudgetExceeded);
            }
            entries.push(OsString::from_vec(name.to_vec()));
            Ok(())
        })?;

        entries.sort();
        Ok(entries)
    }
}

pub(super) fn open_relative(
    parent: &File,
    name: &OsStr,
    directory: bool,
) -> Result<Option<File>, Error> {
    match unix_path::open_relative(parent, name, directory) {
        Ok(file) => Ok(Some(file)),
        Err(error) => match error.raw_os_error() {
            Some(libc::ENOENT) => Ok(None),
            Some(libc::ELOOP | libc::ENOTDIR | libc::EINVAL) => Err(Error::InconsistentAuthority),
            _ => Err(Error::StorageUnavailable),
        },
    }
}
