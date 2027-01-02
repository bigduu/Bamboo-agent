//! Handle-relative Windows opens and same-volume staged file publication.

use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle};
use std::path::Path;
use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows_sys::Wdk::Storage::FileSystem::{
    FileRenameInformation, FileRenameInformationEx, NtCreateFile, NtSetInformationFile,
    FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN_FOR_BACKUP_INTENT,
    FILE_OPEN_REPARSE_POINT, FILE_RENAME_INFORMATION, FILE_SYNCHRONOUS_IO_NONALERT,
};
use windows_sys::Win32::Foundation::{
    RtlNtStatusToDosError, INVALID_HANDLE_VALUE, STATUS_NO_SUCH_FILE, STATUS_OBJECT_NAME_NOT_FOUND,
    STATUS_OBJECT_PATH_NOT_FOUND, UNICODE_STRING,
};
use windows_sys::Win32::Storage::FileSystem::{
    FileAttributeTagInfo, FileIdInfo, FileStandardInfo, GetFileInformationByHandleEx, GetFileType,
    MoveFileExW, FILE_ATTRIBUTE_DEVICE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_ATTRIBUTE_TAG_INFO, FILE_ID_INFO, FILE_INFO_BY_HANDLE_CLASS, FILE_STANDARD_INFO,
    FILE_TYPE_DISK, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
};
use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

/// Accept a single literal name without separators, stream syntax or dot traversal.
pub fn literal_component(name: &OsStr) -> Option<Vec<u16>> {
    let units: Vec<u16> = name.encode_wide().collect();
    if units.is_empty()
        || units == [u16::from(b'.')]
        || units == [u16::from(b'.'); 2]
        || units
            .iter()
            .any(|&unit| matches!(unit, 0 | 0x2f | 0x3a | 0x5c))
    {
        return None;
    }
    Some(units)
}

#[derive(Debug)]
pub enum RelativeOpenError {
    InvalidName,
    Status(i32),
    InvalidHandle,
}

impl RelativeOpenError {
    pub fn is_missing(&self) -> bool {
        matches!(
            self,
            Self::Status(
                STATUS_OBJECT_NAME_NOT_FOUND | STATUS_OBJECT_PATH_NOT_FOUND | STATUS_NO_SUCH_FILE
            )
        )
    }
}

fn nt_error(status: i32) -> io::Error {
    // SAFETY: the conversion takes just the returned NTSTATUS value.
    io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) as i32 })
}

impl From<RelativeOpenError> for io::Error {
    fn from(error: RelativeOpenError) -> Self {
        match error {
            RelativeOpenError::InvalidName => io::ErrorKind::InvalidInput.into(),
            RelativeOpenError::InvalidHandle => io::ErrorKind::InvalidData.into(),
            RelativeOpenError::Status(status) => nt_error(status),
        }
    }
}

/// The access, creation and sharing policies differ between the stores.
pub struct RelativeOpen {
    pub access: u32,
    pub disposition: u32,
    pub sharing: u32,
    pub object_flags: u32,
    pub file_attributes: u32,
    pub backup_intent: bool,
}

impl RelativeOpen {
    /// Open the reparse point itself. Callers must authorize the name (typically
    /// with `literal_component`), then validate type, attributes and identity on the
    /// returned handle before using it.
    pub fn open(
        self,
        parent: &impl AsHandle,
        mut name: Vec<u16>,
        directory: bool,
    ) -> Result<File, RelativeOpenError> {
        if name.is_empty() || name.contains(&0) {
            return Err(RelativeOpenError::InvalidName);
        }
        let bytes = u16::try_from(std::mem::size_of_val(name.as_slice()))
            .map_err(|_| RelativeOpenError::InvalidName)?;
        let unicode = UNICODE_STRING {
            Length: bytes,
            MaximumLength: bytes,
            Buffer: name.as_mut_ptr(),
        };
        let attributes = OBJECT_ATTRIBUTES {
            Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
            RootDirectory: parent.as_handle().as_raw_handle(),
            ObjectName: &unicode,
            Attributes: self.object_flags,
            SecurityDescriptor: std::ptr::null(),
            SecurityQualityOfService: std::ptr::null(),
        };
        let kind = if directory {
            FILE_DIRECTORY_FILE
        } else {
            FILE_NON_DIRECTORY_FILE
        };
        let backup = if self.backup_intent {
            FILE_OPEN_FOR_BACKUP_INTENT
        } else {
            0
        };
        let mut status_block = IO_STATUS_BLOCK::default();
        let mut handle = std::ptr::null_mut();
        // SAFETY: the parent, name buffer and all in/out structures outlive
        // this synchronous operation. The UTF-16 length is checked in bytes.
        let status = unsafe {
            NtCreateFile(
                &mut handle,
                self.access,
                &attributes,
                &mut status_block,
                std::ptr::null(),
                self.file_attributes,
                self.sharing,
                self.disposition,
                FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT | kind | backup,
                std::ptr::null(),
                0,
            )
        };
        if status < 0 {
            return Err(RelativeOpenError::Status(status));
        }
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return Err(RelativeOpenError::InvalidHandle);
        }
        // SAFETY: a successful NtCreateFile transfers this new handle to us.
        Ok(unsafe { File::from_raw_handle(handle) })
    }
}

/// The class must identify the exact, fixed-size Windows output struct T.
unsafe fn file_info<T: Default>(file: &File, class: FILE_INFO_BY_HANDLE_CLASS) -> io::Result<T> {
    let mut output = T::default();
    // SAFETY: the caller pairs class and T. The live handle and initialized
    // buffer are borrowed for just this call, with its exact byte length.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            class,
            (&mut output as *mut T).cast(),
            std::mem::size_of::<T>() as u32,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(output)
}

pub fn file_id_info(file: &File) -> io::Result<FILE_ID_INFO> {
    // SAFETY: FileIdInfo returns FILE_ID_INFO.
    unsafe { file_info(file, FileIdInfo) }
}

pub fn standard_info(file: &File) -> io::Result<FILE_STANDARD_INFO> {
    // SAFETY: FileStandardInfo returns FILE_STANDARD_INFO.
    unsafe { file_info(file, FileStandardInfo) }
}

#[derive(Debug)]
pub enum DiskEntryError {
    NotDisk,
    NotPlain,
    Query(io::Error),
}

/// Require a disk object of the requested kind, never a device or a reparse
/// point. The caller still owns link count, volume and identity checks.
pub fn check_disk_entry(file: &File, directory: bool) -> Result<(), DiskEntryError> {
    // SAFETY: file retains ownership of the handle for this query.
    if unsafe { GetFileType(file.as_raw_handle()) } != FILE_TYPE_DISK {
        return Err(DiskEntryError::NotDisk);
    }
    // SAFETY: FileAttributeTagInfo returns FILE_ATTRIBUTE_TAG_INFO.
    let attrs = unsafe { file_info::<FILE_ATTRIBUTE_TAG_INFO>(file, FileAttributeTagInfo) }
        .map_err(DiskEntryError::Query)?;
    let flags = attrs.FileAttributes;
    if flags & (FILE_ATTRIBUTE_DEVICE | FILE_ATTRIBUTE_REPARSE_POINT) != 0
        || (flags & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
    {
        return Err(DiskEntryError::NotPlain);
    }
    Ok(())
}

pub enum RenameMode {
    Replace,
    CreateOnly,
}

/// Rename the retained object within the destination handle. Callers must
/// authorize the name and check the opened source's identity first.
pub fn rename_relative(
    source: &File,
    parent: &impl AsHandle,
    name: &[u16],
    mode: RenameMode,
) -> io::Result<()> {
    use std::mem::{align_of, offset_of, size_of, size_of_val};
    if name.is_empty() || name.contains(&0) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    const OFFSET: usize = offset_of!(FILE_RENAME_INFORMATION, FileName);
    // Keep each native information class and the original request lengths.
    let (class, replace, header) = match mode {
        RenameMode::Replace => (FileRenameInformation, 1, OFFSET),
        RenameMode::CreateOnly => (
            FileRenameInformationEx,
            0,
            size_of::<FILE_RENAME_INFORMATION>() - size_of::<u16>(),
        ),
    };
    let bytes = size_of_val(name);
    let size = header
        .checked_add(bytes)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or(io::ErrorKind::InvalidInput)?;
    const _: () = assert!(align_of::<usize>() >= align_of::<FILE_RENAME_INFORMATION>());
    let mut buffer = vec![0_usize; (size as usize).div_ceil(size_of::<usize>())];
    let request = buffer.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
    let mut status_block = IO_STATUS_BLOCK::default();
    // SAFETY: the aligned, zeroed allocation holds the header and entire
    // UTF-16 name. The handles and allocation outlive the synchronous call.
    let status = unsafe {
        (*request).Anonymous.ReplaceIfExists = replace;
        (*request).RootDirectory = parent.as_handle().as_raw_handle();
        (*request).FileNameLength = bytes as u32;
        let target = buffer.as_mut_ptr().cast::<u8>().add(OFFSET).cast::<u16>();
        std::ptr::copy_nonoverlapping(name.as_ptr(), target, name.len());
        NtSetInformationFile(
            source.as_raw_handle(),
            &mut status_block,
            buffer.as_ptr().cast(),
            size,
            class,
        )
    };
    if status < 0 {
        return Err(nt_error(status));
    }
    Ok(())
}

/// Publish the caller's prepared file without a delete-first gap. Callers own
/// path authority, durability of staged bytes, synchronization and cleanup.
/// Never use this for create-only publication.
pub fn replace_path(from: &Path, to: &Path) -> io::Result<()> {
    fn wide(path: &Path) -> io::Result<Vec<u16>> {
        let mut units: Vec<u16> = path.as_os_str().encode_wide().collect();
        if units.contains(&0) {
            return Err(crate::io_error::invalid_input(
                "NUL in file replacement path",
            ));
        }
        units.push(0);
        Ok(units)
    }

    let from = wide(from)?;
    let to = wide(to)?;
    // SAFETY: both vectors are NUL-terminated and remain valid for this
    // synchronous call. MoveFileExW does not retain either pointer.
    let result = unsafe {
        MoveFileExW(
            from.as_ptr(),
            to.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[test]
fn never_publish_a_truncated_windows_path() {
    let plain = Path::new("staged");
    let truncated = Path::new("staged\0suffix");
    for (from, to) in [(plain, truncated), (truncated, plain)] {
        assert_eq!(
            replace_path(from, to).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[test]
fn reject_non_literal_components_without_requiring_utf8() {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;
    for name in ["", ".", "..", "a/b", "a\\b", "a:b", "a\0b"] {
        assert!(literal_component(OsStr::new(name)).is_none());
    }
    for name in [vec![0xd800], vec![0xd83d, 0xde00], vec![46, 46, 46]] {
        assert_eq!(literal_component(&OsString::from_wide(&name)), Some(name));
    }
}

#[test]
fn rename_requires_explicit_replacement() -> io::Result<()> {
    use std::fs;
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Wdk::Storage::FileSystem::FILE_OPEN;
    use windows_sys::Win32::Foundation::OBJ_DONT_REPARSE;
    use windows_sys::Win32::Storage::FileSystem::{
        DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE, SYNCHRONIZE,
    };

    let path = std::env::temp_dir().join(format!("bamboo-rename-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&path)?;
    let root = File::options()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(&path)?;
    fs::write(path.join("source"), b"new")?;
    fs::write(path.join("target"), b"old")?;
    let source = RelativeOpen {
        access: DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
        disposition: FILE_OPEN,
        sharing: FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        object_flags: OBJ_DONT_REPARSE,
        file_attributes: 0,
        backup_intent: true,
    }
    .open(
        &root,
        literal_component(OsStr::new("source")).unwrap(),
        false,
    )?;
    check_disk_entry(&source, false).unwrap();
    let name = literal_component(OsStr::new("target")).unwrap();
    assert!(rename_relative(&source, &root, &name, RenameMode::CreateOnly).is_err());
    assert_eq!(fs::read(path.join("target"))?, b"old");
    rename_relative(&source, &root, &name, RenameMode::Replace)?;
    drop(source);
    drop(root);
    assert_eq!(fs::read(path.join("target"))?, b"new");
    assert!(!path.join("source").try_exists()?);
    fs::remove_dir_all(path)
}
