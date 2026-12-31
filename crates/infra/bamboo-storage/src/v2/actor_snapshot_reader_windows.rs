//! Windows snapshot reader. Every descendant is opened relative to a retained
//! directory handle; reparse points are opened as objects and then rejected.
//! Snapshot reads never resolve an ancestor again through a path string.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Component, Path, PathBuf, Prefix};

use bamboo_domain::windows_path::{
    check_disk_entry, literal_component, DiskEntryError, RelativeOpen, RelativeOpenError,
};
use windows_sys::Wdk::Storage::FileSystem::FILE_OPEN;
use windows_sys::Win32::Foundation::{
    ERROR_NO_MORE_FILES, HANDLE, INVALID_HANDLE_VALUE, OBJ_DONT_REPARSE,
    STATUS_FILE_IS_A_DIRECTORY, STATUS_NOT_A_DIRECTORY, STATUS_REPARSE_POINT_ENCOUNTERED,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FileIdBothDirectoryInfo, FileIdBothDirectoryRestartInfo,
    GetFileInformationByHandleEx, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_ID_BOTH_DIR_INFO, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, FILE_READ_DATA,
    FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING, SYNCHRONIZE,
};

use super::{Directory, Error, ReadBudget};

impl Directory {
    pub fn open_absolute(path: &Path) -> Result<Self, Error> {
        if !path.is_absolute() {
            return Err(Error::UnsupportedAuthority);
        }
        let mut components = path.components();
        let Some(Component::Prefix(prefix)) = components.next() else {
            return Err(Error::UnsupportedAuthority);
        };
        // A drive root is the only initial pathname. UNC, device and volume
        // namespaces need a separate trusted root acquisition contract.
        if !matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_))
            || !matches!(components.next(), Some(Component::RootDir))
        {
            return Err(Error::UnsupportedAuthority);
        }
        let mut volume = PathBuf::from(prefix.as_os_str());
        volume.push(r"\");
        let mut directory = open_volume_root(&volume)?;
        for component in components {
            let Component::Normal(name) = component else {
                return Err(Error::UnsupportedAuthority);
            };
            directory = directory
                .child(name)
                .map_err(|error| match error {
                    Error::InconsistentAuthority => Error::UnsupportedAuthority,
                    other => other,
                })?
                .ok_or(Error::NotFound)?;
        }
        Ok(directory)
    }

    pub fn entries(&self, budget: &mut ReadBudget) -> Result<Vec<OsString>, Error> {
        // GetFileInformationByHandleEx advances the enumeration cursor on this
        // retained directory handle. A 64 KiB batch exceeds a maximal NTFS
        // filename, and the node/scan budget is checked for every returned row.
        const WORDS: usize = 8192;
        let mut buffer = [0u64; WORDS];
        let capacity = std::mem::size_of_val(&buffer);
        let name_offset = std::mem::offset_of!(FILE_ID_BOTH_DIR_INFO, FileName);
        let length_offset = std::mem::offset_of!(FILE_ID_BOTH_DIR_INFO, FileNameLength);
        let next_offset = std::mem::offset_of!(FILE_ID_BOTH_DIR_INFO, NextEntryOffset);
        let mut restart = true;
        let mut entries = Vec::new();
        loop {
            buffer.fill(0);
            let class = if restart {
                FileIdBothDirectoryRestartInfo
            } else {
                FileIdBothDirectoryInfo
            };
            let ok = unsafe {
                GetFileInformationByHandleEx(
                    self.0.as_raw_handle() as HANDLE,
                    class,
                    buffer.as_mut_ptr().cast(),
                    capacity as u32,
                )
            };
            if ok == 0 {
                return match io::Error::last_os_error().raw_os_error() {
                    Some(code) if code == ERROR_NO_MORE_FILES as i32 => Ok(sorted(entries)),
                    _ => Err(Error::StorageUnavailable),
                };
            }
            restart = false;
            let base = buffer.as_ptr().cast::<u8>();
            let mut offset = 0usize;
            loop {
                if offset
                    .checked_add(name_offset)
                    .is_none_or(|end| end > capacity)
                {
                    return Err(Error::InconsistentAuthority);
                }
                let next = unsafe {
                    base.add(offset + next_offset)
                        .cast::<u32>()
                        .read_unaligned()
                } as usize;
                let name_bytes = unsafe {
                    base.add(offset + length_offset)
                        .cast::<u32>()
                        .read_unaligned()
                } as usize;
                let end = offset
                    .checked_add(name_offset)
                    .and_then(|start| start.checked_add(name_bytes))
                    .ok_or(Error::InconsistentAuthority)?;
                if name_bytes == 0
                    || !name_bytes.is_multiple_of(2)
                    || end > capacity
                    || (next != 0 && offset.checked_add(next).is_none_or(|bound| end > bound))
                {
                    return Err(Error::InconsistentAuthority);
                }
                let mut units = Vec::with_capacity(name_bytes / 2);
                for index in 0..name_bytes / 2 {
                    units.push(unsafe {
                        base.add(offset + name_offset + index * 2)
                            .cast::<u16>()
                            .read_unaligned()
                    });
                }
                if units != [b'.' as u16] && units != [b'.' as u16, b'.' as u16] {
                    budget.entries += 1;
                    if budget.entries > budget.limits.directory_entries {
                        return Err(Error::BudgetExceeded);
                    }
                    entries.push(OsString::from_wide(&units));
                }
                if next == 0 {
                    break;
                }
                if next < name_offset || offset.checked_add(next).is_none_or(|end| end >= capacity)
                {
                    return Err(Error::InconsistentAuthority);
                }
                offset += next;
            }
        }
    }
}

fn sorted(mut entries: Vec<OsString>) -> Vec<OsString> {
    entries.sort();
    entries
}

fn open_volume_root(path: &Path) -> Result<Directory, Error> {
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            std::ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(Error::StorageUnavailable);
    }
    let file = unsafe { File::from_raw_handle(handle.cast()) };
    validate_handle(&file, true)?;
    Ok(Directory(file))
}

pub(super) fn open_relative(
    parent: &File,
    name: &OsStr,
    directory: bool,
) -> Result<Option<File>, Error> {
    let units = literal_component(name).ok_or(Error::InconsistentAuthority)?;
    let options = RelativeOpen {
        access: (if directory {
            FILE_LIST_DIRECTORY
        } else {
            FILE_READ_DATA
        }) | FILE_READ_ATTRIBUTES
            | SYNCHRONIZE,
        disposition: FILE_OPEN,
        sharing: FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        object_flags: OBJ_DONT_REPARSE,
        file_attributes: 0,
        backup_intent: true,
    };
    let file = match options.open(parent, units, directory) {
        Ok(file) => file,
        Err(err) if err.is_missing() => return Ok(None),
        Err(
            RelativeOpenError::InvalidName
            | RelativeOpenError::Status(
                STATUS_REPARSE_POINT_ENCOUNTERED
                | STATUS_NOT_A_DIRECTORY
                | STATUS_FILE_IS_A_DIRECTORY,
            ),
        ) => return Err(Error::InconsistentAuthority),
        Err(_) => return Err(Error::StorageUnavailable),
    };
    validate_handle(&file, directory)?;
    Ok(Some(file))
}

fn validate_handle(file: &File, directory: bool) -> Result<(), Error> {
    check_disk_entry(file, directory).map_err(|err| match err {
        DiskEntryError::Query(_) => Error::StorageUnavailable,
        _ => Error::InconsistentAuthority,
    })
}
