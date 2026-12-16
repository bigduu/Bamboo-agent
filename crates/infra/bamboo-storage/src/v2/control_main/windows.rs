//! Keep a directory notification, never a cached handle to session.json.
//! Even a sibling change is a miss. Never rearm a notification in place.
use std::ffi::OsString;
use std::fs::File;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::io::AsRawHandle;
use std::path::{Component, PathBuf, Prefix};
use windows_sys::Win32::Foundation::{INVALID_HANDLE_VALUE, WAIT_TIMEOUT};
use windows_sys::Win32::Storage::FileSystem::{
    FindCloseChangeNotification, FindFirstChangeNotificationW, GetDriveTypeW,
    GetFileInformationByHandle, GetFinalPathNameByHandleW, GetVolumeInformationByHandleW,
    BY_HANDLE_FILE_INFORMATION, FILE_NOTIFY_CHANGE_ATTRIBUTES, FILE_NOTIFY_CHANGE_CREATION,
    FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SECURITY,
    FILE_NOTIFY_CHANGE_SIZE,
};
use windows_sys::Win32::System::Threading::WaitForSingleObject;
use windows_sys::Win32::System::WindowsProgramming::DRIVE_FIXED;

// FindCloseChangeNotification is required instead of CloseHandle.
pub(super) struct ChangeWatch(isize);

impl ChangeWatch {
    pub(super) fn start(file: &File) -> Option<Self> {
        let handle = file.as_raw_handle();
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: file stays open and info is a writable output.
        if unsafe { GetFileInformationByHandle(handle, &mut info) } == 0 || info.nNumberOfLinks != 1
        {
            return None;
        }
        let mut fs = [0u16; 32];
        // SAFETY: optional outputs are null, and fs has capacity in UTF-16 units.
        let ok = unsafe {
            GetVolumeInformationByHandleW(
                handle,
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                fs.as_mut_ptr(),
                fs.len() as u32,
            )
        };
        if ok == 0 || !fs.starts_with(&[78, 84, 70, 83, 0]) {
            // NTFS
            return None;
        }
        let mut name = [0u16; 1024];
        // SAFETY: the length matches the live UTF-16 output buffer.
        let len =
            unsafe { GetFinalPathNameByHandleW(handle, name.as_mut_ptr(), name.len() as u32, 0) }
                as usize;
        if len == 0 || len >= name.len() {
            return None;
        }
        let path = PathBuf::from(OsString::from_wide(&name[..len]));
        let Component::Prefix(prefix) = path.components().next()? else {
            return None;
        };
        let Prefix::VerbatimDisk(letter) = prefix.kind() else {
            return None;
        };
        let drive = [letter as u16, b':' as u16, b'\\' as u16, 0];
        // SAFETY: drive is a terminated absolute drive root.
        if unsafe { GetDriveTypeW(drive.as_ptr()) } != DRIVE_FIXED {
            return None;
        }
        let directory: Vec<_> = path
            .parent()?
            .as_os_str()
            .encode_wide()
            .chain([0])
            .collect();
        let mask = FILE_NOTIFY_CHANGE_FILE_NAME
            | FILE_NOTIFY_CHANGE_SIZE
            | FILE_NOTIFY_CHANGE_LAST_WRITE
            | FILE_NOTIFY_CHANGE_ATTRIBUTES
            | FILE_NOTIFY_CHANGE_CREATION
            | FILE_NOTIFY_CHANGE_SECURITY;
        // SAFETY: directory is a terminated absolute path, valid for the call.
        let event = unsafe { FindFirstChangeNotificationW(directory.as_ptr(), 0, mask) };
        if event == INVALID_HANDLE_VALUE || event.is_null() {
            return None;
        }
        Some(Self(event as isize))
    }

    pub(super) fn unchanged(&self) -> bool {
        // SAFETY: the notification is live until the last shared entry drops.
        unsafe { WaitForSingleObject(self.0 as _, 0) == WAIT_TIMEOUT }
    }
}

impl Drop for ChangeWatch {
    fn drop(&mut self) {
        // SAFETY: this is the sole owner of a successful FindFirst call.
        unsafe {
            FindCloseChangeNotification(self.0 as _);
        }
    }
}
