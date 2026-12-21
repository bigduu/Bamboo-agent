//! Inspect and stage the two reviewed macOS layouts without running their code.
use super::{read_bounded, AppArtifact, Product, MAX_ARCHIVE};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions, Permissions};
use std::io::{self, Cursor, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;

const NOVA_MAIN: &str = "Contents/MacOS/nova";
const JIANDU_MAIN: &str = "Contents/MacOS/Jiandu";
const HELPER: &str = "Contents/Helpers/jiandu";
const PLIST: &str = "Contents/Info.plist";
const CODESIGN: &str = "/usr/bin/codesign";
const SIGN_FAILED: &str = "local_sign_failed";
const INVALID: &str = "invalid_app_archive";
const UNMANAGED: &str = "app_not_managed";
const DIR: u32 = 0o040755;
const BIN: u32 = 0o100755;
const FILE: u32 = 0o100644;

// Parent directories precede their children. Only these literal paths can
// be created. Archive links, extra executables and xattrs are never copied.
fn members(product: Product) -> Vec<(&'static str, u32)> {
    let mut paths = vec![
        ("", DIR),
        ("Contents/", DIR),
        ("Contents/MacOS/", DIR),
        ("Contents/Resources/", DIR),
        ("Contents/_CodeSignature/", DIR),
        (PLIST, FILE),
        ("Contents/Resources/LICENSE", FILE),
        ("Contents/_CodeSignature/CodeResources", FILE),
    ];
    match product {
        Product::Nova => paths.extend([(NOVA_MAIN, BIN), ("Contents/Resources/Nova.icns", FILE)]),
        Product::Jiandu => paths.extend([
            (JIANDU_MAIN, BIN),
            ("Contents/Resources/Jiandu.icns", FILE),
            ("Contents/Helpers/", DIR),
            (HELPER, BIN),
        ]),
    }
    paths
}

fn unpack(product: Product, bytes: Vec<u8>, root: &Path) -> Result<(), &'static str> {
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes)).map_err(|_| INVALID)?;
    let paths = members(product);
    if zip.len() != paths.len() || zip.has_overlapping_files().map_err(|_| INVALID)? {
        return Err(INVALID);
    }
    let mut remaining = 256 * 1024 * 1024_u64;
    for (relative, mode) in paths {
        let name = format!("{}/{relative}", product.bundle());
        let entry = zip.by_name(&name).map_err(|_| INVALID)?;
        if entry.name_raw() != name.as_bytes()
            || entry.encrypted()
            || entry.unix_mode() != Some(mode)
        {
            return Err(INVALID);
        }
        let size = entry.size();
        let path = root.join(name);
        if mode == DIR {
            if size != 0 {
                return Err(INVALID);
            }
            fs::create_dir(path).map_err(|_| "stage_failed")?;
            continue;
        }
        remaining = remaining.checked_sub(size).ok_or(INVALID)?;
        if size == 0 || (relative == PLIST && size > 64 * 1024) {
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
    command.args(args).arg(path);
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

async fn signature(path: &Path, identifier: Option<&str>) -> Result<(), &'static str> {
    native(
        CODESIGN,
        &["--verify", "--deep", "--strict", "--all-architectures"],
        path,
    )
    .await?;
    // System codesign can inspect both slices without prompting to install
    // Xcode Command Line Tools on machines that only run desktop apps.
    for arch in ["arm64", "x86_64"] {
        let display = native(
            CODESIGN,
            &["--display", "--verbose=4", "--arch", arch],
            path,
        )
        .await?;
        let display = String::from_utf8_lossy(&display);
        let id = display.lines().find_map(|s| s.strip_prefix("Identifier="));
        let valid = match identifier {
            Some(expected) => id == Some(expected),
            // The Jiandu CLI is signed separately with a linker-derived suffix.
            None => id
                .and_then(|s| s.strip_prefix("jiandu-"))
                .is_some_and(|s| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())),
        };
        if !valid || !display.lines().any(|s| s == "Signature=adhoc") {
            return Err("invalid_app_signature");
        }
    }
    Ok(())
}

async fn verify(product: Product, app: &Path) -> Result<String, &'static str> {
    let plist = native(
        "/usr/bin/plutil",
        &["-convert", "json", "-o", "-"],
        &app.join(PLIST),
    )
    .await?;
    let info: serde_json::Value = serde_json::from_slice(&plist).map_err(|_| INVALID)?;
    let version = info["CFBundleVersion"]
        .as_str()
        .ok_or("invalid_app_identity")?;
    let (identifier, executable) = match product {
        Product::Nova => ("com.zenith.nova", "nova"),
        Product::Jiandu => ("io.github.bigduu.Jiandu", "Jiandu"),
    };
    if info["CFBundleIdentifier"] != identifier
        || info["CFBundleExecutable"] != executable
        || info["CFBundlePackageType"] != "APPL"
        || bamboo_plugin::release::stable(version).is_none()
        || info["CFBundleShortVersionString"] != version
        || (product == Product::Nova
            && (info["LSUIElement"] != true || info["NovaReleaseVersion"] != version))
        || (product == Product::Jiandu
            && (info["CFBundleName"] != "Jiandu" || info["CFBundleIconFile"] != "Jiandu.icns"))
    {
        return Err("invalid_app_identity");
    }
    signature(app, Some(identifier)).await?;
    if product == Product::Jiandu {
        signature(&app.join(HELPER), None).await?;
    }
    Ok(version.to_owned())
}

// Check directories themselves before visiting any children. A trailing
// slash on symlink_metadata would silently follow a directory symlink.
fn installed_layout(product: Product, app: &Path) -> Result<(), &'static str> {
    if app.file_name().is_none_or(|s| s != product.bundle()) {
        return Err(UNMANAGED);
    }
    let paths = members(product);
    let mut remaining = 256 * 1024 * 1024_u64;
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    for &(relative, mode) in &paths {
        let path = if relative.is_empty() {
            app.with_file_name(product.bundle())
        } else {
            app.join(relative.trim_end_matches('/'))
        };
        let meta = path.symlink_metadata().map_err(|_| UNMANAGED)?;
        if meta.uid() != uid || meta.mode() & 0o7022 != 0 {
            return Err(UNMANAGED);
        }
        if mode == DIR {
            if !meta.is_dir() {
                return Err(UNMANAGED);
            }
            for item in fs::read_dir(path).map_err(|_| UNMANAGED)? {
                let name = item.map_err(|_| UNMANAGED)?.file_name();
                let child = format!("{relative}{}", name.to_str().ok_or(UNMANAGED)?);
                if !paths
                    .iter()
                    .any(|(expected, _)| expected.trim_end_matches('/') == child)
                {
                    return Err(UNMANAGED);
                }
            }
        } else {
            if !meta.is_file()
                || meta.nlink() != 1
                || meta.len() == 0
                || (mode == BIN && meta.mode() & 0o100 == 0)
                || (mode == FILE && meta.mode() & 0o111 != 0)
                || (relative == PLIST && meta.len() > 64 * 1024)
            {
                return Err(UNMANAGED);
            }
            remaining = remaining.checked_sub(meta.len()).ok_or(UNMANAGED)?;
        }
    }
    Ok(())
}

pub(in super::super) async fn inspect_jiandu(app: &Path) -> Result<String, &'static str> {
    inspect_installed(Product::Jiandu, app).await
}

pub(super) async fn inspect_installed(
    product: Product,
    app: &Path,
) -> Result<String, &'static str> {
    let path = app.to_owned();
    tokio::task::spawn_blocking(move || installed_layout(product, &path))
        .await
        .map_err(|_| UNMANAGED)??;
    verify(product, app).await.map_err(|_| UNMANAGED)
}

pub(in super::super) async fn prepare(
    product: Product,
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
            .prefix(".bamboo-desktop-update-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in(applications)
            .map_err(|_| "stage_failed")?;
        unpack(product, bytes, stage.path())?;
        Ok(stage)
    })
    .await
    .map_err(|_| "stage_failed")??;
    let app = stage.path().join(product.bundle());
    if verify(product, &app).await? != artifact.version {
        return Err("invalid_app_identity");
    }
    sign_stage(product, &app, sign_code).await?;
    if verify(product, &app).await.map_err(|_| SIGN_FAILED)? != artifact.version {
        return Err(SIGN_FAILED);
    }
    Ok(stage)
}

// Only called on a private, hash-checked and signature-verified release.
// Seal nested code before the outer bundle so its resource seal stays valid.
async fn sign_stage(
    product: Product,
    app: &Path,
    mut sign: impl AsyncFnMut(&Path) -> Result<(), &'static str>,
) -> Result<(), &'static str> {
    let inner = match product {
        Product::Nova => NOVA_MAIN,
        Product::Jiandu => HELPER,
    };
    sign(&app.join(inner)).await.map_err(|_| SIGN_FAILED)?;
    sign(app).await.map_err(|_| SIGN_FAILED)
}

async fn sign_code(path: &Path) -> Result<(), &'static str> {
    native(
        CODESIGN,
        &[
            "--force",
            "--timestamp=none",
            "--preserve-metadata=identifier",
            "--sign",
            "-",
        ],
        path,
    )
    .await?;
    native(
        CODESIGN,
        &["--verify", "--strict", "--all-architectures"],
        path,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use zip::write::SimpleFileOptions;

    fn fixture(product: Product, replace: &str, mode: u32) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (relative, kind) in members(product) {
            let name = format!("{}/{relative}", product.bundle());
            let options = SimpleFileOptions::default();
            if kind == DIR {
                zip.add_directory(name, options.unix_permissions(0o755))
                    .unwrap();
            } else {
                let (name, perms) = if matches!(relative, NOVA_MAIN | HELPER) {
                    (replace.to_owned(), mode)
                } else {
                    (name, kind & 0o777)
                };
                zip.start_file(name, options.unix_permissions(perms))
                    .unwrap();
                zip.write_all(b"fixture").unwrap();
            }
        }
        zip.finish().unwrap().into_inner()
    }

    #[test]
    fn only_materializes_the_reviewed_product_layouts() {
        let dir = tempfile::tempdir().unwrap();
        for (product, binary) in [(Product::Nova, NOVA_MAIN), (Product::Jiandu, HELPER)] {
            let name = format!("{}/{binary}", product.bundle());
            unpack(product, fixture(product, &name, 0o755), dir.path()).unwrap();
            assert_eq!(fs::read(dir.path().join(&name)).unwrap(), b"fixture");
            for bytes in [
                fixture(product, "../nova", 0o755),
                fixture(product, &name, 0o777),
            ] {
                let stage = tempfile::tempdir_in(dir.path()).unwrap();
                assert_eq!(unpack(product, bytes, stage.path()), Err(INVALID));
                assert!(!dir.path().join("nova").exists());
            }
        }
    }

    #[tokio::test]
    async fn jiandu_rejects_extra_files_substituted_helpers_and_unverified_code() {
        let dir = tempfile::tempdir().unwrap();
        let product = Product::Jiandu;
        unpack(
            product,
            fixture(product, "Jiandu.app/Contents/Helpers/jiandu", 0o755),
            dir.path(),
        )
        .unwrap();
        let app = dir.path().join(product.bundle());
        installed_layout(Product::Jiandu, &app).unwrap();
        assert_eq!(inspect_jiandu(&app).await, Err(UNMANAGED));
        let extra = app.join("Contents/Helpers/other");
        fs::write(&extra, b"unknown").unwrap();
        assert_eq!(installed_layout(Product::Jiandu, &app), Err(UNMANAGED));
        fs::remove_file(extra).unwrap();
        let helpers = app.join("Contents/Helpers");
        let moved = dir.path().join("original");
        fs::rename(&helpers, &moved).unwrap();
        std::os::unix::fs::symlink(&moved, &helpers).unwrap();
        assert_eq!(installed_layout(Product::Jiandu, &app), Err(UNMANAGED));
    }

    #[tokio::test]
    async fn both_apps_sign_inside_out_and_stop_at_the_first_failure() {
        for (product, inner) in [(Product::Nova, NOVA_MAIN), (Product::Jiandu, HELPER)] {
            let app = Path::new(product.bundle());
            for failure in [Some(1), Some(2), None] {
                let mut calls = Vec::new();
                let result = sign_stage(product, app, async |path| {
                    calls.push(path.to_owned());
                    if Some(calls.len()) == failure {
                        return Err("stage_verification_failed");
                    }
                    Ok(())
                })
                .await;
                let expected = [app.join(inner), app.to_owned()];
                assert_eq!(calls, expected[..failure.unwrap_or(2)]);
                assert_eq!(result, failure.map_or(Ok(()), |_| Err(SIGN_FAILED)));
            }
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
        fs::write(
            &path,
            fixture(Product::Nova, "Nova.app/Contents/MacOS/nova", 0o755),
        )
        .unwrap();
        let target = artifact("0.3.6".into(), "0".repeat(64));
        assert_eq!(
            prepare(Product::Nova, &path, &target, dir.path())
                .await
                .unwrap_err(),
            "archive_checksum_mismatch"
        );
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    async fn smoke(product: Product, prefix: &str) {
        let dir = tempfile::tempdir().unwrap();
        let env = |name| std::env::var(format!("{prefix}_APP_{name}")).unwrap();
        let archive = env("ARCHIVE");
        let target = artifact(env("VERSION"), env("SHA256"));
        let stage = prepare(product, Path::new(&archive), &target, dir.path())
            .await
            .unwrap();
        let app = stage.path().join(product.bundle());
        if product == Product::Jiandu {
            assert_eq!(inspect_jiandu(&app).await.unwrap(), target.version);
            fs::write(app.join(HELPER), b"changed").unwrap();
            assert_eq!(inspect_jiandu(&app).await, Err(UNMANAGED));
        } else {
            assert_eq!(
                inspect_installed(product, &app).await.unwrap(),
                target.version
            );
            fs::write(app.join(NOVA_MAIN), b"changed").unwrap();
            assert_eq!(inspect_installed(product, &app).await, Err(UNMANAGED));
        }
        assert!(!dir.path().join(product.bundle()).exists());
    }

    #[tokio::test]
    #[ignore = "requires the reviewed macOS release archive and digest"]
    async fn stage_real_nova_archive() {
        smoke(Product::Nova, "NOVA").await;
    }

    #[tokio::test]
    #[ignore = "requires the reviewed macOS release archive and digest"]
    async fn stage_real_jiandu_archive() {
        smoke(Product::Jiandu, "JIANDU").await;
    }
}
