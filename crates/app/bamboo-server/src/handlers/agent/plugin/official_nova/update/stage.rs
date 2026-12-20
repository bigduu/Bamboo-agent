//! Prepare a local ad-hoc update without executing any downloaded code.
use super::super::{read_bounded, AppArtifact, MAX_ARCHIVE};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions, Permissions};
use std::io::{self, Cursor, Read};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;

const MAIN: &str = "Nova.app/Contents/MacOS/nova";
const PLIST: &str = "Nova.app/Contents/Info.plist";
const CODESIGN: &str = "/usr/bin/codesign";
const LIPO: &str = "/usr/bin/lipo";
const INVALID: &str = "invalid_app_archive";
// This is the single-executable development release layout. No archive
// names, extended attributes, or links are forwarded to a native extractor.
const MEMBERS: [&str; 10] = [
    "Nova.app/",
    "Nova.app/Contents/",
    "Nova.app/Contents/MacOS/",
    "Nova.app/Contents/Resources/",
    "Nova.app/Contents/_CodeSignature/",
    PLIST,
    MAIN,
    "Nova.app/Contents/Resources/LICENSE",
    "Nova.app/Contents/Resources/Nova.icns",
    "Nova.app/Contents/_CodeSignature/CodeResources",
];

fn unpack(bytes: Vec<u8>, root: &Path) -> Result<(), &'static str> {
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes)).map_err(|_| INVALID)?;
    if zip.len() != MEMBERS.len() || zip.has_overlapping_files().map_err(|_| INVALID)? {
        return Err(INVALID);
    }
    let mut remaining = 256 * 1024 * 1024_u64;
    for name in MEMBERS {
        let entry = zip.by_name(name).map_err(|_| INVALID)?;
        let dir = name.ends_with('/');
        let mode = if dir {
            0o040755
        } else if name == MAIN {
            0o100755
        } else {
            0o100644
        };
        if entry.name_raw() != name.as_bytes()
            || entry.encrypted()
            || entry.unix_mode() != Some(mode)
        {
            return Err(INVALID);
        }
        let size = entry.size();
        let path = root.join(name);
        if dir {
            if size != 0 {
                return Err(INVALID);
            }
            fs::create_dir(path).map_err(|_| "stage_failed")?;
            continue;
        }
        remaining = remaining.checked_sub(size).ok_or(INVALID)?;
        if size == 0 || (name == PLIST && size > 64 * 1024) {
            return Err(INVALID);
        }
        let mut out = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode & 0o777)
            .open(path)
            .map_err(|_| "stage_failed")?;
        if io::copy(&mut entry.take(size + 1), &mut out).map_err(|_| INVALID)? != size {
            return Err(INVALID);
        }
        out.sync_all().map_err(|_| "stage_failed")?;
    }
    Ok(())
}

async fn native(program: &str, args: &[&str], path: &Path) -> Result<Vec<u8>, &'static str> {
    let mut command = tokio::process::Command::new(program);
    if program == LIPO {
        command.arg(path).args(args);
    } else {
        command.args(args).arg(path);
    }
    let mut child = command
        .env_clear()
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| "stage_failed")?;
    let stdout = child.stdout.take().ok_or("stage_failed")?;
    let stderr = child.stderr.take().ok_or("stage_failed")?;
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(child.wait(), read_bounded(stdout), read_bounded(stderr))
    })
    .await;
    match result {
        Ok(Ok((status, out, err))) if status.success() => {
            Ok(if program == CODESIGN { err } else { out })
        }
        _ => Err("stage_verification_failed"),
    }
}

async fn verify(root: &Path, version: &str) -> Result<(), &'static str> {
    let plist = native(
        "/usr/bin/plutil",
        &["-convert", "json", "-o", "-"],
        &root.join(PLIST),
    )
    .await?;
    let info: serde_json::Value = serde_json::from_slice(&plist).map_err(|_| INVALID)?;
    if info["CFBundleIdentifier"] != "com.zenith.nova"
        || info["CFBundleExecutable"] != "nova"
        || info["CFBundlePackageType"] != "APPL"
        || info["LSUIElement"] != true
        || info["NovaReleaseVersion"] != version
        || info["CFBundleVersion"] != version
        || info["CFBundleShortVersionString"] != version
    {
        return Err("invalid_app_identity");
    }
    let app = root.join("Nova.app");
    native(CODESIGN, &["--verify", "--deep", "--strict"], &app).await?;
    let signature = native(CODESIGN, &["--display", "--verbose=4"], &app).await?;
    let signature = String::from_utf8_lossy(&signature);
    if !signature.lines().any(|s| s == "Identifier=com.zenith.nova")
        || !signature.lines().any(|s| s == "Signature=adhoc")
    {
        return Err("invalid_app_signature");
    }
    Ok(())
}

pub(super) async fn prepare(
    archive: &Path,
    artifact: &AppArtifact,
    applications: &Path,
) -> Result<TempDir, &'static str> {
    let archive = archive.to_owned();
    let applications = applications.to_owned();
    let expected = artifact.sha256.clone();
    let stage = tokio::task::spawn_blocking(move || {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(archive)
            .map_err(|_| INVALID)?;
        let meta = file.metadata().map_err(|_| INVALID)?;
        if !meta.is_file() || meta.len() > MAX_ARCHIVE {
            return Err(INVALID);
        }
        // Hash exactly the immutable bytes the ZIP reader will consume.
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        file.take(MAX_ARCHIVE + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| INVALID)?;
        if bytes.len() as u64 != meta.len()
            || !hex::encode(Sha256::digest(&bytes)).eq_ignore_ascii_case(&expected)
        {
            return Err("archive_checksum_mismatch");
        }
        let stage = tempfile::Builder::new()
            .prefix(".bamboo-nova-update-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in(applications)
            .map_err(|_| "stage_failed")?;
        unpack(bytes, stage.path())?;
        Ok(stage)
    })
    .await
    .map_err(|_| "stage_failed")??;
    let root = stage.path();
    for arch in ["arm64", "x86_64"] {
        native(LIPO, &["-verify_arch", arch], &root.join(MAIN)).await?;
    }
    verify(root, &artifact.version).await?;
    for path in [root.join(MAIN), root.join("Nova.app")] {
        native(
            CODESIGN,
            &[
                "--force",
                "--timestamp=none",
                "--identifier",
                "com.zenith.nova",
                "--sign",
                "-",
            ],
            &path,
        )
        .await?;
        if path.ends_with(MAIN) {
            native(CODESIGN, &["--verify", "--strict"], &path).await?;
        }
    }
    verify(root, &artifact.version).await?;
    Ok(stage)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use zip::write::SimpleFileOptions;

    fn fixture(replace: &str, mode: u32) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for name in MEMBERS {
            let options = SimpleFileOptions::default();
            if name.ends_with('/') {
                zip.add_directory(name, options.unix_permissions(0o755))
                    .unwrap();
            } else {
                let (name, perms) = if name == MAIN {
                    (replace, mode)
                } else {
                    (name, 0o644)
                };
                zip.start_file(name, options.unix_permissions(perms))
                    .unwrap();
                zip.write_all(b"fixture").unwrap();
            }
        }
        zip.finish().unwrap().into_inner()
    }

    #[test]
    fn only_materializes_the_reviewed_single_executable_layout() {
        let dir = tempfile::tempdir().unwrap();
        unpack(fixture(MAIN, 0o755), dir.path()).unwrap();
        assert_eq!(fs::read(dir.path().join(MAIN)).unwrap(), b"fixture");
        for bytes in [fixture("../nova", 0o755), fixture(MAIN, 0o777)] {
            let stage = tempfile::tempdir_in(dir.path()).unwrap();
            assert_eq!(unpack(bytes, stage.path()), Err(INVALID));
            assert!(!dir.path().join("nova").exists());
        }
    }

    fn artifact(version: String, sha256: String) -> AppArtifact {
        AppArtifact {
            artifact_id: String::new(),
            url: String::new(),
            version,
            sha256,
            signing: "ad_hoc".into(),
            install_mode: "local_ad_hoc".into(),
            development: true,
        }
    }

    #[tokio::test]
    async fn checksum_change_fails_before_staging() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.zip");
        fs::write(&path, fixture(MAIN, 0o755)).unwrap();
        let target = artifact("0.3.6".into(), "0".repeat(64));
        assert_eq!(
            prepare(&path, &target, dir.path()).await.unwrap_err(),
            "archive_checksum_mismatch"
        );
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    #[ignore = "requires the reviewed macOS release archive and digest"]
    async fn stage_real_nova_archive() {
        let dir = tempfile::tempdir().unwrap();
        let archive = std::env::var("NOVA_APP_ARCHIVE").unwrap();
        let target = artifact(
            std::env::var("NOVA_APP_VERSION").unwrap(),
            std::env::var("NOVA_APP_SHA256").unwrap(),
        );
        let stage = prepare(Path::new(&archive), &target, dir.path())
            .await
            .unwrap();
        assert!(stage.path().join(MAIN).is_file());
        assert!(!dir.path().join("Nova.app").exists());
    }
}
