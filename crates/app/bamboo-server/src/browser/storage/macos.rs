//! Read-only APFS inspection for the packaged native host. The existing
//! preparation/reset owners retain their locks, pinned descriptors and journals
//! and still validate the receipt before authorizing any mutation.

mod plist;

use super::{prepare, profile, unavailable, BrowserError, IMAGE_BYTES};
use serde_json::{json, Value};
use std::{fs::File, os::unix::fs::MetadataExt, path::Path};

const QUOTA_BYTES: u64 = 402_653_184;
const HDIUTIL: &str = "/usr/bin/hdiutil";
const DISKUTIL: &str = "/usr/sbin/diskutil";

fn failed() -> BrowserError {
    unavailable("browser_storage_inspection_failed")
}

fn require(valid: bool) -> Result<(), BrowserError> {
    valid.then_some(()).ok_or_else(failed)
}

fn identity(file: &File) -> Result<(u64, u64), BrowserError> {
    let stat = file.metadata().map_err(|_| failed())?;
    require(stat.dev() != 0 && stat.ino() != 0)?;
    Ok((stat.dev(), stat.ino()))
}

fn disk_partition(name: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit());
    name.strip_prefix("disk")
        .and_then(|s| s.split_once('s'))
        .is_some_and(|(disk, volume)| digits(disk) && digits(volume))
}

fn validate_image(info: &Value, image: &str) -> Result<(), BrowserError> {
    require(
        info["Format"] == "UDRW"
            && info["Segments"] == json!([image])
            && info["Size Information"]["Total Bytes"] == IMAGE_BYTES,
    )
}

/// None denotes a genuinely detached image. An attached image without a mount
/// is a separate failure, never permission to attach again.
fn attachment<'a>(
    info: &'a Value,
    image: &str,
    mount: &str,
) -> Result<Option<&'a str>, BrowserError> {
    let mut matches = info["images"]
        .as_array()
        .ok_or_else(failed)?
        .iter()
        .filter(|entry| entry["image-path"] == image);
    let Some(entry) = matches.next() else {
        return Ok(None);
    };
    require(matches.next().is_none())?;
    let mut mounted = entry["system-entities"]
        .as_array()
        .ok_or_else(failed)?
        .iter()
        .filter(|entity| {
            entity
                .get("mount-point")
                .is_some_and(|path| !path.is_null() && path != "")
        });
    let volume = mounted
        .next()
        .ok_or_else(|| unavailable("browser_storage_backing_attached_without_mount"))?;
    require(mounted.next().is_none() && volume["mount-point"] == mount)?;
    let disk = volume["dev-entry"]
        .as_str()
        .and_then(|path| path.strip_prefix("/dev/"))
        .ok_or_else(failed)?;
    require(disk_partition(disk))?;
    Ok(Some(disk))
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Purpose {
    Backing,
    Preparation,
    Launch,
    Reset,
}

fn volume_uuid(
    info: &Value,
    apfs: &Value,
    mount: &str,
    partition: &str,
    purpose: Purpose,
) -> Result<uuid::Uuid, BrowserError> {
    require(
        info["MountPoint"] == mount
            && info["APFSSnapshot"] == false
            && info["FilesystemType"] == "apfs"
            && info["WritableVolume"] == true
            && info["DeviceIdentifier"] == partition,
    )?;
    let container = info["APFSContainerReference"].as_str().ok_or_else(failed)?;
    require(!container.is_empty())?;
    let mut matches = apfs["Containers"]
        .as_array()
        .ok_or_else(failed)?
        .iter()
        .filter(|item| item["ContainerReference"] == container);
    let target = matches.next().ok_or_else(failed)?;
    require(matches.next().is_none())?;
    let [volume] = target["Volumes"].as_array().ok_or_else(failed)?.as_slice() else {
        return Err(failed());
    };
    let used = volume["CapacityInUse"].as_u64().ok_or_else(failed)?;
    let raw = info["VolumeUUID"].as_str().ok_or_else(failed)?;
    let uuid = uuid::Uuid::parse_str(raw).map_err(|_| failed())?;
    require(
        !uuid.is_nil()
            && uuid.to_string().eq_ignore_ascii_case(raw)
            && volume["APFSVolumeUUID"] == raw
            && volume["DeviceIdentifier"] == partition
            && volume["CapacityQuota"] == QUOTA_BYTES
            && if purpose == Purpose::Launch {
                used < QUOTA_BYTES
            } else {
                used <= IMAGE_BYTES
            },
    )?;
    Ok(uuid)
}

#[derive(Eq, PartialEq)]
struct Layout {
    mount: (u64, u64),
    mode: u32,
    directories: Vec<(u64, u64)>,
}

fn layout(mount: &Path, preparing: bool) -> Result<Layout, BrowserError> {
    let directory = prepare::open_directory(mount, !preparing)?;
    let mode = directory.metadata().map_err(|_| failed())?.mode() & 0o777;
    require(matches!(mode, 0o700 | 0o755))?;
    let pinned = identity(&directory)?;
    let mut directories = Vec::new();
    for path in [
        mount.join("profiles"),
        mount.join("profiles").join(profile::shared_key()),
        mount.join("home"),
        mount.join("cache"),
        mount.join("config"),
        mount.join("data"),
        mount.join("tmp"),
        mount.join("downloads"),
    ] {
        if preparing
            && path
                .symlink_metadata()
                .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
        {
            continue;
        }
        let dir = identity(&prepare::open_directory(&path, true)?)?;
        require(dir.0 == pinned.0)?;
        directories.push(dir);
    }
    // Both partial initialization and missing roles on restart fail closed.
    require(directories.len() == 8 || (preparing && directories.is_empty()))?;
    Ok(Layout {
        mount: pinned,
        mode,
        directories,
    })
}

pub(super) fn observe(data_root: &Path, argument: &str) -> Result<Value, BrowserError> {
    let (purpose, kind) = match argument {
        "--storage-backing-inspect-v1" => (
            Purpose::Backing,
            "validated_mac_storage_backing_observation_v1",
        ),
        "--storage-prepare-inspect-v1" => (
            Purpose::Preparation,
            "validated_mac_storage_preparation_observation_v1",
        ),
        "--storage-inspect-v1" => (Purpose::Launch, "validated_mac_storage_observation_v1"),
        "--storage-reset-inspect-v1" => {
            (Purpose::Reset, "validated_mac_storage_reset_observation_v1")
        }
        _ => return Err(failed()),
    };
    let backing = purpose == Purpose::Backing;
    let preparing = purpose == Purpose::Preparation;
    let root = data_root.join("browser-storage-v1");
    let image = root.join("account.dmg");
    let mount = root.join("mounted");
    let image_path = image.to_str().ok_or_else(failed)?;
    let mount_path = mount.to_str().ok_or_else(failed)?;
    let _data = prepare::open_directory(data_root, false)?;
    let _root = prepare::open_directory(&root, true)?;
    let pin = prepare::open_image(&image, false)?;
    let (device, inode) = identity(&pin)?;
    let before = if backing {
        None
    } else {
        Some(layout(&mount, preparing)?)
    };
    let details = plist::read(
        HDIUTIL,
        &["imageinfo".as_ref(), "-plist".as_ref(), image.as_os_str()],
        backing,
    )?;
    validate_image(&details, image_path)?;
    let volumes = if !backing {
        Some((
            plist::read(
                DISKUTIL,
                &["info".as_ref(), "-plist".as_ref(), mount.as_os_str()],
                false,
            )?,
            plist::read(
                DISKUTIL,
                &["apfs".as_ref(), "list".as_ref(), "-plist".as_ref()],
                false,
            )?,
        ))
    } else {
        None
    };
    let images = plist::read(HDIUTIL, &["info".as_ref(), "-plist".as_ref()], backing)?;
    let disk = attachment(&images, image_path, mount_path)?;
    require(identity(&prepare::open_image(&image, false)?)? == (device, inode))?;
    if backing {
        return Ok(json!({
           "kind":kind,"imageBytes":IMAGE_BYTES,"imageInode":inode,
           "imageDevice":device,"attached":disk.is_some(),
        }));
    }
    let (info, apfs) = volumes.ok_or_else(failed)?;
    let uuid = volume_uuid(&info, &apfs, mount_path, disk.ok_or_else(failed)?, purpose)?;
    let current = layout(&mount, preparing)?;
    require(before.as_ref() == Some(&current) && current.mount.0 != device)?;
    let mut receipt = json!({
        "kind":kind,"imageBytes":IMAGE_BYTES,"imageDevice":device,
        "quotaBytes":QUOTA_BYTES,"volumeUuid":uuid,"mountDevice":current.mount.0,
    });
    if preparing {
        receipt["mountMode"] = json!(current.mode);
        receipt["pathsComplete"] = json!(current.directories.len() == 8);
        receipt["pathsAbsent"] = json!(current.directories.is_empty());
    }
    Ok(receipt)
}

#[cfg(test)]
mod tests;
