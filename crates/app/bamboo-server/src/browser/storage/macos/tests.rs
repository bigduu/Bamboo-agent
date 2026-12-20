use super::*;
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};

const UUID: &str = "12345678-1234-5678-9ABC-123456789ABC";

fn apfs() -> (Value, Value) {
    (
        json!({
            "MountPoint":"/mounted","APFSSnapshot":false,"FilesystemType":"apfs",
            "WritableVolume":true,"DeviceIdentifier":"disk8s1","APFSContainerReference":"disk8",
            "VolumeUUID":UUID,
        }),
        json!({"Containers":[{"ContainerReference":"disk8","Volumes":[{
            "DeviceIdentifier":"disk8s1","APFSVolumeUUID":UUID,
            "CapacityInUse":QUOTA_BYTES-1,"CapacityQuota":QUOTA_BYTES,
        }]}]}),
    )
}

fn can_launch(info: &Value, container: &Value) -> bool {
    volume_uuid(info, container, "/mounted", "disk8s1", Purpose::Launch).is_ok()
}

#[test]
fn full_quota_is_not_a_launch_grant_and_reset_rechecks_identity() {
    let (info, mut list) = apfs();
    assert!(can_launch(&info, &list));
    list["Containers"][0]["Volumes"][0]["CapacityInUse"] = json!(QUOTA_BYTES);
    assert!(!can_launch(&info, &list));
    for purpose in [Purpose::Reset, Purpose::Preparation] {
        assert_eq!(
            volume_uuid(&info, &list, "/mounted", "disk8s1", purpose).unwrap(),
            uuid::Uuid::parse_str(UUID).unwrap()
        );
        let mut changed = list.clone();
        changed["Containers"][0]["Volumes"][0]["CapacityInUse"] = json!(IMAGE_BYTES + 1);
        assert!(volume_uuid(&info, &changed, "/mounted", "disk8s1", purpose).is_err());
        assert!(volume_uuid(&info, &list, "/mounted", "disk9s1", purpose).is_err());
    }
}

#[test]
fn ambiguous_or_unbounded_volumes_fail_closed() {
    let (info, list) = apfs();
    for (key, bad) in [
        ("APFSSnapshot", json!(true)),
        ("WritableVolume", json!(false)),
        ("FilesystemType", json!("hfs")),
        ("VolumeUUID", json!("00000000-0000-0000-0000-000000000000")),
        ("APFSContainerReference", json!("disk2")),
        ("MountPoint", json!("/wrong")),
        ("DeviceIdentifier", json!("disk9s2")),
    ] {
        let mut changed = info.clone();
        changed[key] = bad;
        assert!(!can_launch(&changed, &list));
    }
    for (key, bad) in [
        ("CapacityQuota", json!(0)),
        ("CapacityQuota", json!(QUOTA_BYTES + 1)),
        ("CapacityInUse", json!(-1)),
        (
            "APFSVolumeUUID",
            json!("abcdefab-1111-2222-3333-123456789abc"),
        ),
        ("DeviceIdentifier", json!("disk9s2")),
    ] {
        let mut changed = list.clone();
        changed["Containers"][0]["Volumes"][0][key] = bad;
        assert!(!can_launch(&info, &changed));
    }
    let mut changed = list.clone();
    changed["Containers"]
        .as_array_mut()
        .unwrap()
        .push(list["Containers"][0].clone());
    assert!(!can_launch(&info, &changed));
    let mut changed = list.clone();
    changed["Containers"][0]["Volumes"]
        .as_array_mut()
        .unwrap()
        .push(json!({}));
    assert!(!can_launch(&info, &changed));
}

#[test]
fn image_and_attachment_must_identify_a_single_fixed_backing_and_partition() {
    let image = json!({"Format":"UDRW","Segments":["/account.dmg"],"Size Information":{"Total Bytes":IMAGE_BYTES}});
    assert!(validate_image(&image, "/account.dmg").is_ok());
    for (key, wrong) in [
        ("Format", json!("UDSP")),
        ("Segments", json!(["/account.dmg", "/extra"])),
        ("Size Information", json!({"Total Bytes":IMAGE_BYTES-1})),
    ] {
        let mut bad = image.clone();
        bad[key] = wrong;
        assert!(validate_image(&bad, "/account.dmg").is_err());
    }
    let disk = json!({"image-path":"/account.dmg","system-entities":[{"dev-entry":"/dev/disk8s1","mount-point":"/mounted"}]});
    let attached = json!({"images":[disk]});
    assert_eq!(
        attachment(&attached, "/account.dmg", "/mounted").unwrap(),
        Some("disk8s1")
    );
    assert_eq!(
        attachment(&json!({"images":[]}), "/account.dmg", "/mounted").unwrap(),
        None
    );
    let unmounted = json!({"images":[{"image-path":"/account.dmg","system-entities":[]}]});
    assert!(matches!(attachment(&unmounted,"/account.dmg","/mounted"),
        Err(BrowserError::Unavailable(code)) if code=="browser_storage_backing_attached_without_mount"
    ));
    assert!(attachment(&json!({"images":[disk,disk]}), "/account.dmg", "/mounted").is_err());
    assert!(attachment(&attached, "/account.dmg", "/elsewhere").is_err());
    for invalid in [
        "/dev/disk",
        "/dev/disk8",
        "/dev/disk8s1s2",
        "disk8s1",
        "/dev/disk-s7",
    ] {
        let mut bad = attached.clone();
        bad["images"][0]["system-entities"][0]["dev-entry"] = json!(invalid);
        assert!(attachment(&bad, "/account.dmg", "/mounted").is_err());
    }
}

#[test]
fn preparation_is_the_only_mode_that_accepts_a_fresh_empty_layout() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(layout(&root, true).unwrap().directories.is_empty());
    assert!(layout(&root, false).is_err());
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    for role in [
        "profiles",
        "home",
        "cache",
        "config",
        "data",
        "tmp",
        "downloads",
    ] {
        let path = root.join(role);
        fs::create_dir(&path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    assert!(layout(&root, true).is_err());
    let profile = root.join("profiles").join(profile::shared_key());
    symlink(root.join("home"), &profile).unwrap();
    assert!(layout(&root, false).is_err());
    fs::remove_file(&profile).unwrap();
    fs::create_dir(&profile).unwrap();
    fs::set_permissions(&profile, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(layout(&root, false).is_ok());
    fs::set_permissions(&profile, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(layout(&root, false).is_err());
}

#[test]
fn native_observations_use_system_property_lists_without_node() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>Quota</key><integer>402653184</integer></dict></plist>"#;
    let receipt = plist::read("/usr/bin/printf", &["%s".as_ref(), xml.as_ref()], false).unwrap();
    assert_eq!(receipt, json!({"Quota":QUOTA_BYTES}));
    assert!(plist::read("/usr/bin/printf", &["not a plist".as_ref()], false).is_err());
}
