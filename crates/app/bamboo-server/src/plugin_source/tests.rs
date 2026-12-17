use std::path::{Path, PathBuf};

use actix_web::web;
use async_trait::async_trait;
use bamboo_config::{PluginTrustConfig, PluginTrustEnforcement, TrustedKey};
use bamboo_plugin::{
    EventSinkPermissionGrants, InstallDisposition, InstalledPlugin, InstalledPlugins,
    ObservationPermissionId, PluginError, PluginInstallStatus, PluginInstaller, PluginManifest,
    PluginResult, PluginSource,
};
use bamboo_plugin_protocol::{
    FILE_CHANGED_SUBSCRIPTION_ID_V1, TOOL_EVENT_PROTOCOL_NAME, TOOL_EVENT_V1_SCHEMA_VERSION,
};
use chrono::{DateTime, Utc};
use ed25519_dalek::{Signer, SigningKey};

use super::*;
use crate::app_state::AppState;

include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/zip_test_fixture.rs"
));

fn hello_manifest_json(id: &str) -> String {
    serde_json::json!({
        "id": id,
        "name": "Hello",
        "version": "0.1.0",
        "provides": {
            "skills": ["hello-world"],
        }
    })
    .to_string()
}

async fn write_hello_plugin_dir(dir: &Path, id: &str) {
    tokio::fs::create_dir_all(dir.join("skills").join("hello-world"))
        .await
        .unwrap();
    tokio::fs::write(dir.join("plugin.json"), hello_manifest_json(id))
        .await
        .unwrap();
    tokio::fs::write(
        dir.join("skills").join("hello-world").join("SKILL.md"),
        "---\nname: hello-world\ndescription: demo\n---\nHi\n",
    )
    .await
    .unwrap();
}

async fn assert_single_rejected_staging(plugins_root: &Path, context: &str) {
    let names = plugin_root_entry_names(plugins_root).await;
    assert_eq!(names.len(), 1, "{context}: {names:?}");
    assert!(
        names[0].starts_with(".rejected-staging-"),
        "{context}: {names:?}"
    );
}

// ---------------------------------------------------------------------
// LocalDir
// ---------------------------------------------------------------------

#[tokio::test]
async fn stages_local_dir_and_parses_manifest() {
    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("source");
    write_hello_plugin_dir(&source_dir, "hello-plugin").await;

    let plugins_root = root.path().join("plugins");
    let staged = stage_plugin_source(
        PluginSourceInput::LocalDir(source_dir.clone()),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("stage local dir");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(staged.plugin_dir, plugins_root.join("hello-plugin"));
    assert!(staged.plugin_dir.join("plugin.json").exists());
    assert!(staged
        .plugin_dir
        .join("skills")
        .join("hello-world")
        .join("SKILL.md")
        .exists());
    assert_eq!(staged.source, PluginSource::LocalDir { path: source_dir });
    staged.commit().await;
}

#[tokio::test]
async fn stages_local_dir_rejects_invalid_manifest_before_touching_plugins_root() {
    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("source");
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    tokio::fs::write(
        source_dir.join("plugin.json"),
        serde_json::json!({"id": "Bad Id!", "name": "Bad", "version": "1.0.0"}).to_string(),
    )
    .await
    .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("invalid manifest should fail staging");
    assert!(matches!(error, PluginError::InvalidManifest(_)));
    assert!(
        !plugins_root.join("Bad Id!").exists(),
        "an invalid manifest must never be committed to plugins_root"
    );
}

#[tokio::test]
async fn stages_local_dir_rejects_a_manifest_that_requires_a_newer_host() {
    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("source");
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    tokio::fs::write(
        source_dir.join("plugin.json"),
        serde_json::json!({
            "id": "future-plugin",
            "name": "Future",
            "version": "1.0.0",
            "bamboo_min_version": "9999.0.0"
        })
        .to_string(),
    )
    .await
    .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a manifest requiring a newer host must fail staging");
    assert!(
        matches!(error, PluginError::IncompatibleHost { .. }),
        "{error}"
    );
    assert!(!plugins_root.join("future-plugin").exists());
    assert_single_rejected_staging(&plugins_root, "incompatible host").await;
}

#[tokio::test]
async fn incompatible_upgrade_keeps_the_installed_version_and_its_service_running() {
    let root = tempfile::tempdir().unwrap();
    let (state, installer, plugins_root, _live_dir, source_dir) =
        server_upgrade_fixture(root.path()).await;

    let mut manifest: serde_json::Value = serde_json::from_str(
        &tokio::fs::read_to_string(source_dir.join("plugin.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    manifest["bamboo_min_version"] = serde_json::Value::String("2026.12.14".to_string());
    tokio::fs::write(source_dir.join("plugin.json"), manifest.to_string())
        .await
        .unwrap();

    let error = install_server_plugin_from_source_with_fault(
        &installer,
        PluginSourceInput::LocalDir(source_dir.clone()),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
        Some("svc-plugin"),
        ServerSourceFault::None,
    )
    .await
    .expect_err("an upgrade requiring a newer host must be refused");
    assert!(
        matches!(error, PluginError::IncompatibleHost { .. }),
        "{error}"
    );
    assert!(
        state.service_manager.is_running("svc"),
        "the prior version must keep running when the upgrade is refused"
    );
    let installed = installer.list().await.unwrap();
    assert_eq!(installed.len(), 1);
    assert_eq!(installed[0].version, "1.0.0");

    // A host below the installed minimum keeps the plugin inactive and
    // reports both versions; a compatible host starts the service again.
    let manifest = PluginManifest::parse_str(
        &tokio::fs::read_to_string(plugins_root.join("svc-plugin").join("plugin.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    let mut gated = manifest;
    gated.bamboo_min_version = Some("2026.12.14".to_string());
    let candidate = |host: &str| bamboo_plugin::PluginBootCandidate {
        installed: installed[0].clone(),
        manifest: Some(gated.clone()),
        host_version: Some(host.to_string()),
    };
    let stale = bamboo_plugin::reconcile_plugin_boot(
        &[candidate("2026.11.1")],
        Some(bamboo_plugin::Platform::Linux),
    );
    assert_eq!(
        stale[0].issues,
        vec![bamboo_plugin::PluginBootIssue::IncompatibleHost {
            required: "2026.12.14".to_string(),
            host: "2026.11.1".to_string(),
        }]
    );
    assert!(stale[0].service_ids_to_start.is_empty());
    let current = bamboo_plugin::reconcile_plugin_boot(
        &[candidate("2026.12.14")],
        Some(bamboo_plugin::Platform::Linux),
    );
    assert!(current[0].issues.is_empty(), "{:?}", current[0].issues);
    assert_eq!(current[0].service_ids_to_start, ["svc"]);
}

// ---------------------------------------------------------------------
// LocalArchive
// ---------------------------------------------------------------------

pub(super) fn build_targz(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        for (name, content) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, name, *content).unwrap();
        }
        builder.finish().unwrap();
    }
    let mut gz_bytes = Vec::new();
    {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;
        let mut encoder = GzEncoder::new(&mut gz_bytes, Compression::default());
        encoder.write_all(&tar_bytes).unwrap();
        encoder.finish().unwrap();
    }
    gz_bytes
}

fn build_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    use std::io::{Cursor, Write};
    let mut buffer = Vec::new();
    {
        let mut writer = zip::ZipWriter::new(Cursor::new(&mut buffer));
        let options: zip::write::SimpleFileOptions = zip::write::FileOptions::default();
        for (name, content) in entries {
            writer.start_file(*name, options).unwrap();
            writer.write_all(content).unwrap();
        }
        writer.finish().unwrap();
    }
    buffer
}

#[tokio::test]
async fn legacy_cp437_names_preserve_plugin_and_artifact_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let bytes = zip_with_cp437_name(build_zip(&[("bamboo", b"payload")]), "bamboo");
    let plugin = root.path().join("plugin");
    std::fs::create_dir(&plugin).unwrap();
    extract_zip_sync(&bytes, &plugin, 1024).unwrap();
    assert_eq!(std::fs::read(plugin.join("éamboo")).unwrap(), b"payload");
    assert!(!plugin.join("bamboo").exists());

    let allowed = root.path().join("allowed-artifact");
    extract_artifact_archive(
        bytes.clone(),
        ArchiveKind::Zip,
        allowed.clone(),
        "éamboo".into(),
        1024,
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(allowed.join("éamboo")).unwrap(), b"payload");

    let artifact = root.path().join("artifact");
    let error = extract_artifact_archive(
        bytes,
        ArchiveKind::Zip,
        artifact.clone(),
        "bamboo".into(),
        1024,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, PluginError::InvalidManifest(_)));
    assert!(std::fs::read_dir(&artifact).unwrap().next().is_none());
}

#[tokio::test]
async fn stages_local_targz_archive_with_nested_top_level_dir() {
    let root = tempfile::tempdir().unwrap();
    let manifest = hello_manifest_json("hello-plugin");
    let archive_bytes = build_targz(&[
        ("hello-plugin/plugin.json", manifest.as_bytes()),
        (
            "hello-plugin/skills/hello-world/SKILL.md",
            b"---\nname: hello-world\ndescription: demo\n---\nHi\n",
        ),
    ]);
    let archive_path = root.path().join("bundle.tar.gz");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let staged = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path.clone()),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("stage tar.gz archive");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert!(staged.plugin_dir.join("plugin.json").exists());
    assert!(staged
        .plugin_dir
        .join("skills")
        .join("hello-world")
        .join("SKILL.md")
        .exists());
    staged.commit().await;
}

#[tokio::test]
async fn stages_local_zip_archive_at_root() {
    let root = tempfile::tempdir().unwrap();
    let manifest = hello_manifest_json("hello-plugin");
    let archive_bytes = build_zip(&[
        ("plugin.json", manifest.as_bytes()),
        (
            "skills/hello-world/SKILL.md",
            b"---\nname: hello-world\ndescription: demo\n---\nHi\n",
        ),
    ]);
    let archive_path = root.path().join("bundle.zip");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let staged = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path.clone()),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("stage zip archive");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert!(staged.plugin_dir.join("plugin.json").exists());
    staged.commit().await;
}

/// `tar::Builder::append_data` validates paths itself (rejects `..`) — a
/// real malicious archive wouldn't go through that safe API, so this builds
/// the header's raw name bytes directly to simulate a genuinely crafted
/// archive, then uses the unchecked `Builder::append`.
fn build_malicious_targz(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        for (name, content) in entries {
            let mut header = tar::Header::new_gnu();
            if let Some(gnu) = header.as_gnu_mut() {
                let name_bytes = name.as_bytes();
                gnu.name[..name_bytes.len()].copy_from_slice(name_bytes);
            }
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append(&header, *content).unwrap();
        }
        builder.finish().unwrap();
    }
    let mut gz_bytes = Vec::new();
    {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;
        let mut encoder = GzEncoder::new(&mut gz_bytes, Compression::default());
        encoder.write_all(&tar_bytes).unwrap();
        encoder.finish().unwrap();
    }
    gz_bytes
}

#[tokio::test]
async fn tar_archive_with_traversal_entry_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let archive_bytes = build_malicious_targz(&[
        (
            "plugin.json",
            hello_manifest_json("hello-plugin").as_bytes(),
        ),
        ("../../evil.txt", b"pwned"),
    ]);
    let archive_path = root.path().join("evil.tar.gz");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("traversal entry must be rejected");
    assert!(matches!(error, PluginError::InvalidManifest(_)));

    // The traversal target must never have been written, regardless of
    // where extraction happened to stop.
    let escaped = plugins_root
        .parent()
        .unwrap()
        .parent()
        .map(|p| p.join("evil.txt"));
    if let Some(escaped) = escaped {
        assert!(!escaped.exists());
    }
}

#[tokio::test]
async fn zip_archive_with_traversal_entry_is_rejected() {
    use std::io::{Cursor, Write};

    let root = tempfile::tempdir().unwrap();
    let mut buffer = Vec::new();
    {
        // The `zip` crate does not sanitize entry NAMES on write, only on
        // READ via `enclosed_name()` — which is exactly the guard under
        // test — so we can write a genuinely malicious raw entry name here.
        let mut writer = zip::ZipWriter::new(Cursor::new(&mut buffer));
        let options: zip::write::SimpleFileOptions = zip::write::FileOptions::default();
        writer.start_file("plugin.json", options).unwrap();
        writer
            .write_all(hello_manifest_json("hello-plugin").as_bytes())
            .unwrap();
        writer.start_file("../../evil.txt", options).unwrap();
        writer.write_all(b"pwned").unwrap();
        writer.finish().unwrap();
    }
    let archive_path = root.path().join("evil.zip");
    tokio::fs::write(&archive_path, &buffer).await.unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("traversal entry must be rejected");
    assert!(matches!(error, PluginError::InvalidManifest(_)));

    let escaped = plugins_root
        .parent()
        .unwrap()
        .parent()
        .map(|p| p.join("evil.txt"));
    if let Some(escaped) = escaped {
        assert!(!escaped.exists());
    }
}

#[test]
fn zip_archive_rejects_rooted_names_before_writing() {
    for name in [
        "/evil.txt",
        r"\evil.txt",
        r"C:\evil.txt",
        r"C:evil.txt",
        r"./C:\evil.txt",
        r".\C:\evil.txt",
        r"nested\C:\evil.txt",
        r"\\host\share\evil.txt",
    ] {
        let root = tempfile::tempdir().unwrap();
        let bytes = build_zip(&[(name, b"payload")]);
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(&bytes)).unwrap();
        assert_eq!(archive.by_index(0).unwrap().name().unwrap().as_ref(), name);
        let error = extract_zip_sync(&bytes, root.path(), 1024).unwrap_err();
        assert!(
            matches!(error, PluginError::InvalidManifest(_)),
            "{name}: {error}"
        );
        assert!(std::fs::read_dir(root.path()).unwrap().next().is_none());
    }
}

// ---------------------------------------------------------------------
// Symlink / hardlink escape (BLOCKER) — a tar link entry's target is
// attacker-controlled; extraction must reject any link entry outright.
// ---------------------------------------------------------------------

/// Build a `.tar.gz` with some regular entries plus one link (symlink or
/// hardlink) entry whose target the caller controls. Uses the raw
/// `Builder::append_link` — the crafted-archive equivalent of a malicious
/// bundle (real archives never legitimately ship a link into a plugin).
fn build_targz_with_link(
    regular: &[(&str, &[u8])],
    link_type: tar::EntryType,
    link_name: &str,
    link_target: &str,
) -> Vec<u8> {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        for (name, content) in regular {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Regular);
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, name, *content).unwrap();
        }
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(link_type);
        header.set_size(0);
        header.set_mode(0o777);
        builder
            .append_link(&mut header, link_name, link_target)
            .unwrap();
        builder.finish().unwrap();
    }
    let mut gz_bytes = Vec::new();
    {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;
        let mut encoder = GzEncoder::new(&mut gz_bytes, Compression::default());
        encoder.write_all(&tar_bytes).unwrap();
        encoder.finish().unwrap();
    }
    gz_bytes
}

#[tokio::test]
async fn tar_symlink_workflow_entry_is_rejected_no_exfiltration() {
    // Exfiltration chain: a plugin declares workflows/evil.md but ships it as
    // a symlink to a victim secret. If extraction created the symlink,
    // register_workflows' fs::read_to_string would follow it and copy the
    // victim's real content into a plugin-visible location. Extraction must
    // reject the archive before any symlink is written.
    let root = tempfile::tempdir().unwrap();
    let secret = root.path().join("victim-secret.txt");
    tokio::fs::write(&secret, "TOP SECRET").await.unwrap();

    let archive_bytes = build_targz_with_link(
        &[(
            "plugin.json",
            hello_manifest_json("hello-plugin").as_bytes(),
        )],
        tar::EntryType::Symlink,
        "workflows/evil.md",
        secret.to_str().unwrap(),
    );
    let archive_path = root.path().join("evil-symlink.tar.gz");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a symlink entry must be rejected");
    assert!(matches!(error, PluginError::InvalidManifest(_)));
    assert!(error.to_string().contains("symlink"));

    // Nothing committed; the secret untouched; no symlink materialized.
    assert!(!plugins_root.join("hello-plugin").exists());
    assert_eq!(
        tokio::fs::read_to_string(&secret).await.unwrap(),
        "TOP SECRET"
    );
}

#[tokio::test]
async fn tar_symlink_top_level_dir_entry_is_rejected_no_destruction() {
    // Destruction chain: a single top-level entry that is a symlink to a real
    // directory. If extraction created it, flatten_if_single_subdir (were it
    // to follow the link) would rename the victim dir's real children out and
    // then the failed remove could cascade into deletion. Extraction must
    // reject the archive first.
    let root = tempfile::tempdir().unwrap();
    let victim_dir = root.path().join("victim-dir");
    tokio::fs::create_dir_all(&victim_dir).await.unwrap();
    tokio::fs::write(victim_dir.join("keep.txt"), "precious")
        .await
        .unwrap();

    // Only a single top-level symlink entry (no plugin.json at root), pointing
    // at the victim dir.
    let archive_bytes = build_targz_with_link(
        &[],
        tar::EntryType::Symlink,
        "bundle",
        victim_dir.to_str().unwrap(),
    );
    let archive_path = root.path().join("evil-dirlink.tar.gz");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a symlink-to-dir entry must be rejected");
    assert!(matches!(error, PluginError::InvalidManifest(_)));

    // The victim dir and its contents are fully intact.
    assert!(victim_dir.join("keep.txt").exists());
    assert_eq!(
        tokio::fs::read_to_string(victim_dir.join("keep.txt"))
            .await
            .unwrap(),
        "precious"
    );
    assert!(!plugins_root.join("hello-plugin").exists());
}

#[tokio::test]
async fn tar_hardlink_entry_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let archive_bytes = build_targz_with_link(
        &[(
            "plugin.json",
            hello_manifest_json("hello-plugin").as_bytes(),
        )],
        tar::EntryType::Link,
        "workflows/evil.md",
        "/etc/hosts",
    );
    let archive_path = root.path().join("evil-hardlink.tar.gz");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a hardlink entry must be rejected");
    assert!(matches!(error, PluginError::InvalidManifest(_)));
    assert!(error.to_string().contains("hardlink"));
}

#[tokio::test]
async fn zip_symlink_mode_entry_lands_inert_as_a_regular_file() {
    // Zip is NOT affected by the tar link problem: extract_zip_sync writes
    // every entry as a fresh regular file via io::copy, so an entry with
    // symlink unix mode lands as a plain file (the target path as its literal
    // bytes), never a live symlink. Confirm that invariant holds — the zip
    // path deliberately does not need the tar-style link rejection.
    use std::io::{Cursor, Write};

    let root = tempfile::tempdir().unwrap();
    let mut buffer = Vec::new();
    {
        let mut writer = zip::ZipWriter::new(Cursor::new(&mut buffer));
        let options: zip::write::SimpleFileOptions = zip::write::FileOptions::default();
        writer.start_file("plugin.json", options).unwrap();
        writer
            .write_all(hello_manifest_json("hello-plugin").as_bytes())
            .unwrap();
        // S_IFLNK (0o120000) | 0777 — a "symlink" mode, content = a target path.
        let link_options: zip::write::SimpleFileOptions =
            zip::write::FileOptions::default().unix_permissions(0o120777);
        writer.start_file("notes.txt", link_options).unwrap();
        writer.write_all(b"/etc/passwd").unwrap();
        writer.finish().unwrap();
    }
    let archive_path = root.path().join("zip-with-symlink-mode.zip");
    tokio::fs::write(&archive_path, &buffer).await.unwrap();

    let plugins_root = root.path().join("plugins");
    let staged = stage_plugin_source(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("a zip with a symlink-mode entry stages fine (entry lands inert)");

    let landed = staged.plugin_dir.join("notes.txt");
    let meta = tokio::fs::symlink_metadata(&landed).await.unwrap();
    assert!(
        !meta.file_type().is_symlink(),
        "the zip entry must land as a regular file, never a live symlink"
    );
    assert_eq!(
        tokio::fs::read_to_string(&landed).await.unwrap(),
        "/etc/passwd",
        "it holds the target path as inert literal bytes"
    );
    staged.commit().await;
}

// ---------------------------------------------------------------------
// Url
// ---------------------------------------------------------------------
//
// Checksum-layer policy under test throughout THIS section (see
// `plugin_source.rs`'s module docs and `fetch_manifest_bundle`):
//   - a correct bundle sha256 -> verified, install proceeds, the VERIFIED
//     hash (not the caller's literal input) is recorded in provenance.
//   - a WRONG bundle sha256 -> `BundleVerificationFailed`, nothing staged.
//   - no sha256 and `allow_unverified: false` (the default) -> refused
//     with `ChecksumRequired`.
//   - no sha256 and `allow_unverified: true` -> proceeds (explicit opt-out).
//
// These tests isolate the CHECKSUM layer specifically, so `url_input` below
// bypasses the other two trust layers (host allowlist, signature) via
// `allow_untrusted_host: true, allow_unsigned: true` — every wiremock server
// here is plain `http://127.0.0.1:<port>` (never `https`, never in
// `trusted_hosts`) and never mounts a `.sig` route, so without the bypass
// every one of these tests would be refused by an EARLIER layer before ever
// reaching the checksum check under test. The host-allowlist and signature
// layers get their own dedicated test sections further down using
// `url_input_full` (which does NOT bypass them).

fn sha256_hex_of(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Checksum-layer-only test helper — see the section docs above for why
/// `allow_untrusted_host`/`allow_unsigned` are hardcoded `true` here.
fn url_input(url: &str, sha256: Option<&str>, allow_unverified: bool) -> PluginSourceInput {
    url_input_full(url, sha256, allow_unverified, true, true)
}

/// Full constructor for `PluginSourceInput::Url` exercising the four
/// per-layer fields — used directly by the host-allowlist/signature test
/// sections, which need per-test control over
/// `allow_untrusted_host`/`allow_unsigned`. Never sets `insecure` (that
/// aggregate gets its own dedicated section/helper further down).
fn url_input_full(
    url: &str,
    sha256: Option<&str>,
    allow_unverified: bool,
    allow_untrusted_host: bool,
    allow_unsigned: bool,
) -> PluginSourceInput {
    PluginSourceInput::Url {
        url: url.to_string(),
        sha256: sha256.map(|s| s.to_string()),
        allow_unverified,
        allow_untrusted_host,
        allow_unsigned,
        insecure: false,
    }
}

/// `--insecure` aggregate test helper: every per-layer flag left `false`,
/// only `insecure` set — proves the AGGREGATE alone (not any individual
/// `allow_*`) is what waives all three layers.
fn url_input_insecure(url: &str, sha256: Option<&str>) -> PluginSourceInput {
    PluginSourceInput::Url {
        url: url.to_string(),
        sha256: sha256.map(|s| s.to_string()),
        allow_unverified: false,
        allow_untrusted_host: false,
        allow_unsigned: false,
        insecure: true,
    }
}

#[tokio::test]
async fn stages_bare_manifest_from_url_with_correct_bundle_sha256() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    let bundle_sha256 = sha256_hex_of(manifest_body.as_bytes());
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());
    let staged = stage_plugin_source(
        url_input(&url, Some(&bundle_sha256), false),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("a correct bundle sha256 must verify and stage successfully");

    assert_eq!(staged.manifest.id, "hello-plugin");
    // The VERIFIED bundle sha256 is what's recorded — this is the
    // provenance/audit trail a re-install or `plugin list` can trust,
    // distinct from any per-platform binary artifact hash.
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: Some(bundle_sha256),
            allow_unverified: false,
            // `url_input` bypasses the host/signature layers for this
            // checksum-focused test — see the section docs above.
            allow_untrusted_host: true,
            allow_unsigned: true,
            signed_by: None,
            insecure: false,
        }
    );
    // No skill files were bundled with a bare manifest fetch.
    assert!(!staged.plugin_dir.join("skills").exists());
    staged.commit().await;
}

#[tokio::test]
async fn url_install_with_wrong_bundle_sha256_is_rejected_before_unpacking() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());
    let wrong_sha256 = "b".repeat(64);
    let error = stage_plugin_source(
        url_input(&url, Some(&wrong_sha256), false),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a bundle sha256 mismatch must be rejected");
    assert!(
        matches!(error, PluginError::BundleVerificationFailed(_)),
        "expected BundleVerificationFailed, got {error:?}"
    );
    assert!(error.to_string().contains(&url));

    // Nothing is committed. The rejected staging entry is retained under an
    // inert quarantine name instead of recursively deleted by path.
    assert!(!plugins_root.join("hello-plugin").exists());
    assert_single_rejected_staging(
        &plugins_root,
        "a rejected bundle checksum mismatch must retain only inert staging",
    )
    .await;
}

#[tokio::test]
async fn url_install_without_checksum_or_allow_unverified_is_refused_after_host_and_signature_layers_pass(
) {
    // This test isolates the CHECKSUM layer (see the section docs above):
    // `url_input` bypasses the host + signature layers, so the bundle fetch
    // and the (absent) `.sig` fetch both happen normally, and the install is
    // refused ONLY at the checksum gate. Unlike the pre-source-trust
    // behavior, the checksum check can no longer run before ANY network
    // access: to know whether a valid signature supersedes it (see
    // `fetch_manifest_bundle`), the bundle must already be downloaded and its
    // `.sig` already checked. The HOST-ALLOWLIST layer is the one that keeps
    // a genuine pre-fetch "zero requests" guarantee now — see
    // `untrusted_host_is_refused_before_any_fetch` below.
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    // Deliberately no `.sig` route mounted — the bundle is genuinely unsigned.

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    let error = stage_plugin_source(
        url_input(&url, None, false),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("no sha256, no allow_unverified, and unsigned must be refused");
    assert!(
        matches!(error, PluginError::ChecksumRequired(_)),
        "expected ChecksumRequired, got {error:?}"
    );
    let message = error.to_string();
    assert!(message.contains("sha256"), "{message}");
    assert!(
        message.contains("allow_unverified") || message.contains("allow-unverified"),
        "{message}"
    );

    // The bundle AND its `.sig` sidecar were both fetched before the checksum
    // gate refused — exactly 2 requests, none of them extraction/install.
    let received = server.received_requests().await.unwrap_or_default();
    assert_eq!(
        received.len(),
        2,
        "expected exactly the bundle GET + the .sig GET attempt, got {received:?}"
    );

    // Nothing is committed; rejected staging is retained inertly.
    assert!(!plugins_root.join("hello-plugin").exists());
    assert_single_rejected_staging(
        &plugins_root,
        "a refused unverified install must retain only inert staging",
    )
    .await;
}

#[tokio::test]
async fn url_install_with_allow_unverified_and_no_sha256_succeeds() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());
    let staged = stage_plugin_source(
        url_input(&url, None, true),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("allow_unverified must let an unpinned URL install through");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: true,
            allow_untrusted_host: true,
            allow_unsigned: true,
            signed_by: None,
            insecure: false,
        },
        "an allow_unverified install has no bundle sha256 to record"
    );
    staged.commit().await;
}

fn manifest_with_artifact(id: &str, platform: &str, sha256: &str, url: &str) -> String {
    serde_json::json!({
        "id": id,
        "name": "Hello",
        "version": "0.1.0",
        // Narrow the platform gate to just the one platform under test, so
        // manifest validation's artifacts/platform cross-check (every
        // *supported* platform needs an artifact when `${platform_bin}` is
        // used) doesn't demand macos/windows/linux artifacts we didn't stub.
        "platforms": [platform],
        "provides": {
            "mcp_servers": [
                {"id": "srv", "transport": {"type": "stdio", "command": "${platform_bin}"}}
            ]
        },
        "artifacts": {
            platform: {"url": url, "sha256": sha256}
        }
    })
    .to_string()
}

fn current_platform_key() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else {
        "linux"
    }
}

async fn assert_url_manifest_rejected_before_artifact_fetch(
    absolute_id: bool,
    archive_bundle: bool,
) {
    let server = wiremock::MockServer::start().await;
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let existing_dir = plugins_root.join("hello-plugin");
    write_hello_plugin_dir(&existing_dir, "hello-plugin").await;
    let registry_path = plugins_root.join("installed.json");
    InstalledPlugins {
        removed_official: Default::default(),
        plugins: vec![InstalledPlugin {
            id: "hello-plugin".to_string(),
            version: "0.1.0".to_string(),
            source: PluginSource::LocalDir {
                path: existing_dir.clone(),
            },
            plugin_dir: existing_dir.clone(),
            installed_at: Utc::now(),
            status: PluginInstallStatus::Installed,
            registered: Default::default(),
        }],
    }
    .save(&registry_path)
    .await
    .unwrap();
    let protected_paths = [
        registry_path,
        existing_dir.join("plugin.json"),
        existing_dir.join("skills/hello-world/SKILL.md"),
    ];
    let mut protected_bytes = Vec::new();
    for path in &protected_paths {
        protected_bytes.push(tokio::fs::read(path).await.unwrap());
    }

    // Only this fixture-owned file is outside plugins_root. With an absolute
    // id, the old artifact path joins select this same file as source and
    // destination, then chmod it before the late manifest validation fails.
    let sentinel_id = root.path().join("outside-victim");
    let sentinel = if cfg!(target_os = "windows") {
        PathBuf::from(format!("{}.exe", sentinel_id.display()))
    } else {
        sentinel_id.clone()
    };
    let sentinel_bytes = b"existing file outside the plugin installation";
    tokio::fs::write(&sentinel, sentinel_bytes).await.unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&sentinel, std::fs::Permissions::from_mode(0o600))
            .await
            .unwrap();
    }
    let invalid_id = if absolute_id {
        sentinel_id.to_str().unwrap().to_string()
    } else {
        "../outside-victim".to_string()
    };
    let artifact_bytes = build_targz(&[]);
    let manifest_body = manifest_with_artifact(
        &invalid_id,
        current_platform_key(),
        &sha256_hex_of(&artifact_bytes),
        &format!("{}/artifact.tar.gz", server.uri()),
    );
    let (bundle_path, bundle_bytes) = if archive_bundle {
        (
            "/bundle.tar.gz",
            build_targz(&[("plugin.json", manifest_body.as_bytes())]),
        )
    } else {
        ("/plugin.json", manifest_body.into_bytes())
    };
    let bundle_sha256 = sha256_hex_of(&bundle_bytes);
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(bundle_path))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(bundle_bytes))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/artifact.tar.gz"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(artifact_bytes))
        .mount(&server)
        .await;

    let error = stage_plugin_source(
        url_input(
            &format!("{}{bundle_path}", server.uri()),
            Some(&bundle_sha256),
            false,
        ),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("an invalid plugin id must be refused");
    assert!(
        matches!(error, PluginError::InvalidManifest(_)),
        "{error:?}"
    );
    let received = server.received_requests().await.unwrap();
    let artifact_requests = received
        .iter()
        .filter(|request| request.url.path() == "/artifact.tar.gz")
        .count();
    assert_eq!(tokio::fs::read(&sentinel).await.unwrap(), sentinel_bytes);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            tokio::fs::metadata(&sentinel)
                .await
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "invalid id changed an external file's mode; artifact requests: {artifact_requests}, error: {error}"
        );
    }
    assert_eq!(
        artifact_requests, 0,
        "invalid manifest downloaded an artifact"
    );
    assert!(
        matches!(&error, PluginError::InvalidManifest(message) if message.contains("invalid plugin id")),
        "expected plugin ID validation, got: {error}"
    );
    for (path, expected) in protected_paths.iter().zip(protected_bytes) {
        assert_eq!(tokio::fs::read(path).await.unwrap(), expected);
    }
    let names = plugin_root_entry_names(&plugins_root).await;
    assert_eq!(names.len(), 3, "only inert staging may be added: {names:?}");
    assert!(names
        .iter()
        .any(|name| name.starts_with(".rejected-staging-")));
}

#[tokio::test]
async fn url_manifest_with_absolute_id_is_rejected_before_artifact_fetch() {
    for archive_bundle in [false, true] {
        assert_url_manifest_rejected_before_artifact_fetch(true, archive_bundle).await;
    }
}

#[tokio::test]
async fn url_manifest_with_traversal_id_is_rejected_before_artifact_fetch() {
    for archive_bundle in [false, true] {
        assert_url_manifest_rejected_before_artifact_fetch(false, archive_bundle).await;
    }
}

#[tokio::test]
async fn fetches_verifies_and_places_platform_artifact_binary() {
    let server = wiremock::MockServer::start().await;

    let binary_name = if cfg!(target_os = "windows") {
        "hello-plugin.exe"
    } else {
        "hello-plugin"
    };
    let archive_bytes = build_targz(&[(binary_name, b"#!/bin/sh\necho hi\n")]);
    let artifact_sha256 = sha256_hex_of(&archive_bytes);

    let manifest_body = manifest_with_artifact(
        "hello-plugin",
        current_platform_key(),
        &artifact_sha256,
        &format!("{}/hello-plugin.tar.gz", server.uri()),
    );
    // The BUNDLE (this manifest.json response) is verified independently of
    // the binary artifact's own sha256 declared inside it — pin it here so
    // this test exercises both checks staying in force together.
    let bundle_sha256 = sha256_hex_of(manifest_body.as_bytes());

    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/hello-plugin.tar.gz"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(archive_bytes))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());
    let staged = stage_plugin_source(
        url_input(&url, Some(&bundle_sha256), false),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("stage manifest + artifact");

    let expected_bin = staged
        .plugin_dir
        .join("bin")
        .join(current_platform_key())
        .join(binary_name);
    assert!(
        expected_bin.exists(),
        "binary should be placed at {:?}",
        expected_bin
    );
    assert_eq!(
        tokio::fs::read(&expected_bin).await.unwrap(),
        b"#!/bin/sh\necho hi\n"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&expected_bin)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o755,
            "binary should have executable permissions"
        );
    }

    // Provenance records the verified BUNDLE sha256, not the binary
    // artifact's — they're deliberately different hashes here, so this
    // also confirms the two checks aren't accidentally conflated.
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: Some(bundle_sha256),
            allow_unverified: false,
            allow_untrusted_host: true,
            allow_unsigned: true,
            signed_by: None,
            insecure: false,
        }
    );
    staged.commit().await;
}

#[tokio::test]
async fn artifact_preserves_optional_root_license_tar() {
    assert_artifact_preserves_optional_root_license(ArchiveKind::TarGz).await;
}

#[tokio::test]
async fn artifact_preserves_optional_root_license_zip() {
    assert_artifact_preserves_optional_root_license(ArchiveKind::Zip).await;
}

async fn assert_artifact_preserves_optional_root_license(kind: ArchiveKind) {
    let server = wiremock::MockServer::start().await;
    let binary_name = if cfg!(target_os = "windows") {
        "hello-plugin.exe"
    } else {
        "hello-plugin"
    };
    let binary = b"test executable bytes";
    let notice = b"MIT notice\r\nraw bytes stay unchanged\r\n";
    let entries = [
        (binary_name, binary.as_slice()),
        ("LICENSE", notice.as_slice()),
    ];
    let (archive_bytes, extension) = match kind {
        ArchiveKind::TarGz => (build_targz(&entries), "tar.gz"),
        ArchiveKind::Zip => (build_zip(&entries), "zip"),
    };
    let artifact_path = format!("/artifact.{extension}");
    let manifest = manifest_with_artifact(
        "hello-plugin",
        current_platform_key(),
        &sha256_hex_of(&archive_bytes),
        &format!("{}{artifact_path}", server.uri()),
    );
    let outer_notice = b"independent bundle notice\n";
    let bundle = build_targz(&[
        ("plugin.json", manifest.as_bytes()),
        ("LICENSE", outer_notice),
    ]);
    let bundle_sha = sha256_hex_of(&bundle);
    wiremock::Mock::given(wiremock::matchers::path("/bundle.tar.gz"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(bundle))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::path(artifact_path))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(archive_bytes))
        .mount(&server)
        .await;
    let root = tempfile::tempdir().unwrap();
    let staged = stage_plugin_source(
        url_input(
            &format!("{}/bundle.tar.gz", server.uri()),
            Some(&bundle_sha),
            false,
        ),
        &root.path().join("plugins"),
        &PluginTrustConfig::default(),
    )
    .await
    .expect("regular root executable plus LICENSE should stage");
    let platform_dir = staged.plugin_dir.join("bin").join(current_platform_key());
    assert_eq!(
        std::fs::read(platform_dir.join(binary_name)).unwrap(),
        binary
    );
    assert_eq!(std::fs::read(platform_dir.join("LICENSE")).unwrap(), notice);
    assert_eq!(
        std::fs::read(staged.plugin_dir.join("LICENSE")).unwrap(),
        outer_notice
    );
    assert!(!staged
        .plugin_dir
        .join(format!(".artifact-scratch-{}", current_platform_key()))
        .exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(platform_dir.join(binary_name))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o755
        );
        assert_eq!(
            std::fs::metadata(platform_dir.join("LICENSE"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o644
        );
    }
    staged.commit().await;
}

fn artifact_zip_with_duplicate(name: &str) -> Vec<u8> {
    // ZipWriter itself rejects duplicate names, whereas hostile ZIP bytes do not.
    // Replace an equal-length placeholder in both local and central headers.
    let replacement = format!("{}X", &name[..name.len() - 1]);
    let mut entries = vec![
        (name, b"first".as_slice()),
        (replacement.as_str(), b"second".as_slice()),
    ];
    if name == "LICENSE" {
        entries.insert(0, ("tool", b"binary"));
    }
    let mut bytes = build_zip(&entries);
    for offset in 0..=bytes.len() - replacement.len() {
        if &bytes[offset..offset + replacement.len()] == replacement.as_bytes() {
            bytes[offset..offset + replacement.len()].copy_from_slice(name.as_bytes());
        }
    }
    assert_eq!(
        zip::ZipArchive::new(std::io::Cursor::new(&bytes))
            .unwrap()
            .len(),
        if name == "LICENSE" { 2 } else { 1 },
        "zip2 de-duplicates raw central names; the artifact guard must still reject them"
    );
    bytes
}

#[tokio::test]
async fn artifact_rejects_raw_duplicate_executable_tar() {
    assert_artifact_rejects_raw_duplicate_executable(ArchiveKind::TarGz).await;
}

#[tokio::test]
async fn artifact_rejects_raw_duplicate_executable_zip() {
    assert_artifact_rejects_raw_duplicate_executable(ArchiveKind::Zip).await;
}

async fn assert_artifact_rejects_raw_duplicate_executable(kind: ArchiveKind) {
    let binary_name = if cfg!(target_os = "windows") {
        "hello-plugin.exe"
    } else {
        "hello-plugin"
    };
    let (artifact, extension) = match kind {
        ArchiveKind::TarGz => (
            build_targz(&[(binary_name, b"first"), (binary_name, b"second")]),
            "tar.gz",
        ),
        ArchiveKind::Zip => (artifact_zip_with_duplicate(binary_name), "zip"),
    };
    let server = wiremock::MockServer::start().await;
    let path = format!("/artifact.{extension}");
    let manifest: PluginManifest = serde_json::from_str(&manifest_with_artifact(
        "hello-plugin",
        current_platform_key(),
        &sha256_hex_of(&artifact),
        &format!("{}{path}", server.uri()),
    ))
    .unwrap();
    wiremock::Mock::given(wiremock::matchers::path(path))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(artifact))
        .mount(&server)
        .await;
    let root = tempfile::tempdir().unwrap();
    fetch_and_place_artifact(&manifest, root.path(), 1024)
        .await
        .expect_err("raw duplicate executable must fail");
    assert!(!root
        .path()
        .join("bin")
        .join(current_platform_key())
        .join(binary_name)
        .exists());
}

// Artifact fixtures use the real archive readers. These helpers deliberately encode
// metadata the general bundle extractor tolerates, so the narrower artifact policy
// cannot accidentally be inferred from the regular files left on disk.
fn artifact_targz_with_type(name: &str, entry_type: tar::EntryType) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut bytes);
        let mut header = tar::Header::new_gnu();
        header.set_path(name).unwrap();
        header.set_entry_type(entry_type);
        header.set_size(0);
        header.set_mode(0o777);
        header.set_cksum();
        builder.append(&header, std::io::empty()).unwrap();
        builder.finish().unwrap();
    }
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&bytes).unwrap();
    encoder.finish().unwrap()
}

fn artifact_zip_with_mode(name: &str, mode: Option<u32>) -> Vec<u8> {
    let mut bytes = build_zip(&[(name, b"payload")]);
    let archive = zip::ZipArchive::new(std::io::Cursor::new(&bytes)).unwrap();
    let offset = archive.clone().by_index(0).unwrap().central_header_start() as usize;
    // Test-only central metadata: Unix types cannot be supplied through the
    // writer's regular-file permissions API. None mirrors Windows Compress-Archive.
    bytes[offset + 5] = if mode.is_some() { 3 } else { 0 };
    bytes[offset + 38..offset + 42].copy_from_slice(&(mode.unwrap_or(0) << 16).to_le_bytes());
    bytes
}

#[tokio::test]
async fn artifact_rejects_extra_nested_unsafe_and_duplicate_members() {
    for kind in [ArchiveKind::TarGz, ArchiveKind::Zip] {
        let cases: &[&[(&str, &[u8])]] = &[
            &[],
            &[("LICENSE", b"missing executable")],
            &[("tool", b"binary"), ("README", b"extra")],
            &[("tool", b"binary"), ("NOTICE", b"extra")],
            &[("tool", b"binary"), ("nested/LICENSE", b"nested")],
            &[("tool", b"binary"), ("directory/", b"")],
            &[("tool", b"binary"), ("../LICENSE", b"unsafe")],
            &[("tool", b"binary"), ("/LICENSE", b"unsafe")],
            &[("tool", b"binary"), (r"\LICENSE", b"unsafe")],
            &[("tool", b"binary"), (r"C:\LICENSE", b"unsafe")],
            &[("tool", b"binary"), (r"C:LICENSE", b"unsafe")],
            &[("tool", b"binary"), (r"./C:\LICENSE", b"unsafe")],
            &[("tool", b"binary"), (r".\C:\LICENSE", b"unsafe")],
            &[("tool", b"binary"), (r"\\host\share\LICENSE", b"unsafe")],
            &[("tool", b"binary"), (r"nested\..\LICENSE", b"unsafe")],
            &[("tool", b"binary"), ("nested/../LICENSE", b"unsafe")],
            &[
                ("tool", b"binary"),
                ("LICENSE", b"one"),
                ("./LICENSE", b"two"),
            ],
            &[("tool", b"one"), ("./tool", b"two")],
        ];
        for entries in cases {
            let bytes = match kind {
                ArchiveKind::TarGz => build_malicious_targz(entries),
                ArchiveKind::Zip => build_zip(entries),
            };
            let root = tempfile::tempdir().unwrap();
            let error = extract_artifact_archive(
                bytes,
                kind,
                root.path().join("scratch"),
                "tool".into(),
                1024,
            )
            .await
            .expect_err(&format!("{kind:?} must reject {entries:?}"));
            assert!(
                matches!(error, PluginError::InvalidManifest(_)),
                "{error:?}"
            );
            assert!(
                !root.path().join("LICENSE").exists(),
                "unsafe member must not escape scratch"
            );
        }
        for name in ["tool", "LICENSE"] {
            let bytes = match kind {
                ArchiveKind::TarGz if name == "LICENSE" => {
                    build_targz(&[("tool", b"binary"), (name, b"one"), (name, b"two")])
                }
                ArchiveKind::TarGz => build_targz(&[(name, b"one"), (name, b"two")]),
                ArchiveKind::Zip => artifact_zip_with_duplicate(name),
            };
            let root = tempfile::tempdir().unwrap();
            extract_artifact_archive(
                bytes,
                kind,
                root.path().join("scratch"),
                "tool".into(),
                1024,
            )
            .await
            .expect_err("raw duplicate must be rejected");
        }
    }
}

#[tokio::test]
async fn artifact_rejects_tar_non_regular_types_before_writing() {
    for entry_type in [
        tar::EntryType::Directory,
        tar::EntryType::Symlink,
        tar::EntryType::Link,
        tar::EntryType::Fifo,
        tar::EntryType::Char,
        tar::EntryType::Block,
        tar::EntryType::GNULongName,
        tar::EntryType::XHeader,
    ] {
        for name in ["tool", "LICENSE"] {
            let root = tempfile::tempdir().unwrap();
            let scratch = root.path().join("scratch");
            extract_artifact_archive(
                artifact_targz_with_type(name, entry_type),
                ArchiveKind::TarGz,
                scratch.clone(),
                "tool".into(),
                1024,
            )
            .await
            .expect_err("artifact member must be regular");
            assert!(!scratch.join(name).exists());
        }
    }
}

#[tokio::test]
async fn artifact_rejects_zip_non_regular_types_but_accepts_dos_files() {
    for mode in [0o040755, 0o120777, 0o010644, 0o020644, 0o060644, 0o140644] {
        for name in ["tool", "LICENSE"] {
            let root = tempfile::tempdir().unwrap();
            let scratch = root.path().join("scratch");
            extract_artifact_archive(
                artifact_zip_with_mode(name, Some(mode)),
                ArchiveKind::Zip,
                scratch.clone(),
                "tool".into(),
                1024,
            )
            .await
            .expect_err("encoded special ZIP type must fail");
            assert!(!scratch.join(name).exists());
        }
    }
    let root = tempfile::tempdir().unwrap();
    let scratch = root.path().join("scratch");
    extract_artifact_archive(
        artifact_zip_with_mode("tool", None),
        ArchiveKind::Zip,
        scratch.clone(),
        "tool".into(),
        1024,
    )
    .await
    .expect("DOS file without Unix mode remains compatible");
    assert_eq!(std::fs::read(scratch.join("tool")).unwrap(), b"payload");
}

#[tokio::test]
async fn artifact_decompression_cap_includes_license_and_accepts_exact_total() {
    for kind in [ArchiveKind::TarGz, ArchiveKind::Zip] {
        let entries = [
            ("tool", b"1234".as_slice()),
            ("LICENSE", b"5678".as_slice()),
        ];
        let bytes = match kind {
            ArchiveKind::TarGz => build_targz(&entries),
            ArchiveKind::Zip => build_zip(&entries),
        };
        let root = tempfile::tempdir().unwrap();
        let error = extract_artifact_archive(
            bytes.clone(),
            kind,
            root.path().join("too-small"),
            "tool".into(),
            7,
        )
        .await
        .expect_err("cumulative binary + LICENSE exceeds cap");
        assert!(error.to_string().contains("decompressed size cap"));
        extract_artifact_archive(bytes, kind, root.path().join("exact"), "tool".into(), 8)
            .await
            .expect("exact total fits cap");
    }
}

#[tokio::test]
async fn artifact_accepts_bare_and_safe_root_aliases_for_both_formats() {
    for kind in [ArchiveKind::TarGz, ArchiveKind::Zip] {
        for entries in [
            &[("tool", b"binary".as_slice())][..],
            &[
                ("./tool", b"binary".as_slice()),
                ("./LICENSE", b"notice".as_slice()),
            ][..],
        ] {
            let bytes = match kind {
                ArchiveKind::TarGz => build_malicious_targz(entries),
                ArchiveKind::Zip => build_zip(entries),
            };
            let root = tempfile::tempdir().unwrap();
            let scratch = root.path().join("scratch");
            extract_artifact_archive(bytes, kind, scratch.clone(), "tool".into(), 1024)
                .await
                .expect("bare executable and safe root ./ aliases remain supported");
            assert_eq!(std::fs::read(scratch.join("tool")).unwrap(), b"binary");
        }
    }
}

#[tokio::test]
async fn artifact_case_aliases_never_overwrite_each_other() {
    let root = tempfile::tempdir().unwrap();
    let insensitive_probe = root.path().join("case-probe");
    std::fs::write(&insensitive_probe, b"probe").unwrap();
    let insensitive = root.path().join("CASE-PROBE").exists();
    for kind in [ArchiveKind::TarGz, ArchiveKind::Zip] {
        let bare_entries = [("license", b"bare binary".as_slice())];
        let bare = match kind {
            ArchiveKind::TarGz => build_targz(&bare_entries),
            ArchiveKind::Zip => build_zip(&bare_entries),
        };
        let bare_scratch = root.path().join(format!("bare-{kind:?}"));
        let has_license =
            extract_artifact_archive(bare, kind, bare_scratch.clone(), "license".into(), 1024)
                .await
                .expect("bare lowercase license executable remains supported");
        assert!(
            !has_license,
            "filesystem case alias must not invent an optional companion"
        );
        assert_eq!(
            std::fs::read(bare_scratch.join("license")).unwrap(),
            b"bare binary"
        );
        let entries = [
            ("license", b"binary".as_slice()),
            ("LICENSE", b"notice".as_slice()),
        ];
        let bytes = match kind {
            ArchiveKind::TarGz => build_targz(&entries),
            ArchiveKind::Zip => build_zip(&entries),
        };
        let scratch = root.path().join(format!("{kind:?}"));
        let result =
            extract_artifact_archive(bytes, kind, scratch.clone(), "license".into(), 1024).await;
        if insensitive {
            result.expect_err("case-insensitive collision must reject, never overwrite executable");
        } else {
            result.expect("distinct regular files are allowed on case-sensitive filesystems");
            assert_eq!(std::fs::read(scratch.join("LICENSE")).unwrap(), b"notice");
        }
        assert_eq!(std::fs::read(scratch.join("license")).unwrap(), b"binary");
    }
}

#[tokio::test]
async fn artifact_destination_collision_preserves_previous_installation() {
    for destination_name in ["LICENSE", "hello-plugin"] {
        let server = wiremock::MockServer::start().await;
        let binary_name = if cfg!(target_os = "windows") {
            "hello-plugin.exe"
        } else {
            "hello-plugin"
        };
        let collision_name = if destination_name == "LICENSE" {
            "LICENSE"
        } else {
            binary_name
        };
        let artifact = build_targz(&[
            (binary_name, b"candidate binary"),
            ("LICENSE", b"candidate notice"),
        ]);
        let manifest = manifest_with_artifact(
            "hello-plugin",
            current_platform_key(),
            &sha256_hex_of(&artifact),
            &format!("{}/artifact.tar.gz", server.uri()),
        );
        let collision_path = format!("bin/{}/{collision_name}", current_platform_key());
        let bundle = build_targz(&[
            ("plugin.json", manifest.as_bytes()),
            (&collision_path, b"signed bundle member"),
        ]);
        let bundle_sha = sha256_hex_of(&bundle);
        wiremock::Mock::given(wiremock::matchers::path("/bundle.tar.gz"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(bundle))
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::path("/artifact.tar.gz"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(artifact))
            .mount(&server)
            .await;
        let root = tempfile::tempdir().unwrap();
        let plugins_root = root.path().join("plugins");
        let previous = plugins_root.join("hello-plugin");
        write_hello_plugin_dir(&previous, "hello-plugin").await;
        std::fs::write(previous.join("MARKER"), b"previous install").unwrap();
        stage_plugin_source(
            url_input(
                &format!("{}/bundle.tar.gz", server.uri()),
                Some(&bundle_sha),
                false,
            ),
            &plugins_root,
            &PluginTrustConfig::default(),
        )
        .await
        .expect_err("artifact cannot replace bundled destination");
        assert_eq!(
            std::fs::read(previous.join("MARKER")).unwrap(),
            b"previous install"
        );
        let names = plugin_root_entry_names(&plugins_root).await;
        assert_eq!(
            names.len(),
            2,
            "only previous install and inert rejected staging remain"
        );
        let quarantine = plugins_root.join(
            names
                .iter()
                .find(|name| name.starts_with(".rejected-staging-"))
                .unwrap(),
        );
        assert_eq!(
            std::fs::read(quarantine.join(collision_path)).unwrap(),
            b"signed bundle member"
        );
        // Both destination checks precede either move.
        if collision_name == "LICENSE" {
            assert!(!quarantine
                .join("bin")
                .join(current_platform_key())
                .join(binary_name)
                .exists());
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn artifact_move_refuses_existing_files_and_broken_symlinks() {
    use std::os::unix::fs::symlink;
    for broken_link in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let destination = root.path().join("LICENSE");
        std::fs::write(&source, b"new notice").unwrap();
        if broken_link {
            symlink(root.path().join("missing-target"), &destination).unwrap();
        } else {
            std::fs::write(&destination, b"existing notice").unwrap();
        }
        move_artifact_file(&source, &destination, 0o644)
            .await
            .expect_err("create_new must refuse collision");
        assert_eq!(std::fs::read(&source).unwrap(), b"new notice");
        if broken_link {
            assert!(std::fs::symlink_metadata(&destination)
                .unwrap()
                .file_type()
                .is_symlink());
        } else {
            assert_eq!(std::fs::read(&destination).unwrap(), b"existing notice");
        }
    }
}
#[tokio::test]
async fn artifact_sha256_mismatch_is_rejected_before_unpacking() {
    let server = wiremock::MockServer::start().await;

    let archive_bytes = build_targz(&[("hello-plugin", b"whatever")]);
    let wrong_artifact_sha256 = "a".repeat(64);

    let manifest_body = manifest_with_artifact(
        "hello-plugin",
        current_platform_key(),
        &wrong_artifact_sha256,
        &format!("{}/hello-plugin.tar.gz", server.uri()),
    );
    // Pin the BUNDLE correctly so this test isolates the artifact-level
    // check (the bundle-level check is exercised separately above).
    let bundle_sha256 = sha256_hex_of(manifest_body.as_bytes());

    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/hello-plugin.tar.gz"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(archive_bytes))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());
    let error = stage_plugin_source(
        url_input(&url, Some(&bundle_sha256), false),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("artifact sha256 mismatch must be rejected");
    assert!(matches!(error, PluginError::ArtifactVerificationFailed(_)));
    assert!(
        !plugins_root.join("hello-plugin").exists(),
        "a verification failure must never commit anything to plugins_root"
    );
}

// ---------------------------------------------------------------------
// Source-TRUST layer: host allowlist (layer 1 of 3 — see plugin_source.rs's
// module docs). `PluginTrustConfig::default()`'s `trusted_hosts` is
// `["github.com/bigduu/"]`, so every `wiremock` server here (always plain
// `http://127.0.0.1:<port>`) is untrusted BOTH by host and by scheme.
// ---------------------------------------------------------------------

#[tokio::test]
async fn untrusted_host_is_refused_before_any_fetch() {
    // No mock is mounted at all — if the refusal did NOT happen before the
    // fetch, this test would need a working mock to avoid an error/hang.
    let server = wiremock::MockServer::start().await;
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    let error = stage_plugin_source(
        url_input_full(&url, None, false, false, false),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a host outside trusted_hosts must be refused");
    assert!(
        matches!(error, PluginError::UntrustedHost(_)),
        "expected UntrustedHost, got {error:?}"
    );
    let message = error.to_string();
    assert!(message.contains("trusted_hosts"), "{message}");
    assert!(message.contains("allow-untrusted-host") || message.contains("allow_untrusted_host"));

    // The core assertion (mirrors the checksum-layer "no fetch" test above):
    // confirm the server genuinely never received a request for it.
    let received = server.received_requests().await;
    assert_eq!(
        received.map(|requests| requests.len()),
        Some(0),
        "refusing an untrusted-host URL install must happen BEFORE the URL is ever fetched"
    );

    assert!(!plugins_root.join("hello-plugin").exists());
    assert_single_rejected_staging(
        &plugins_root,
        "a refused untrusted-host install must retain only inert staging",
    )
    .await;
}

#[tokio::test]
async fn allow_untrusted_host_bypasses_the_host_allowlist() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    // allow_untrusted_host bypasses layer 1; allow_unverified + allow_unsigned
    // bypass layers 3/2 too so this test isolates the host-allowlist bypass
    // specifically (its own layers are covered by their dedicated sections).
    let staged = stage_plugin_source(
        url_input_full(&url, None, true, true, true),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("allow_untrusted_host must let an untrusted-host URL install through");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: true,
            allow_untrusted_host: true,
            allow_unsigned: true,
            signed_by: None,
            insecure: false,
        }
    );
    staged.commit().await;
}

// ---------------------------------------------------------------------
// Source-TRUST layer: ed25519 publisher signature (layer 2 of 3). Test
// keypairs use `SigningKey::from_bytes` (a fixed 32-byte "secret") rather
// than a CSPRNG — deterministic and sufficient for exercising the verify
// path; nova's REAL signing key is never used or needed here.
// ---------------------------------------------------------------------

fn test_signing_key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn trusted_key_for(label: &str, signing_key: &SigningKey) -> TrustedKey {
    TrustedKey {
        label: label.to_string(),
        algorithm: "ed25519".to_string(),
        public_key: hex::encode(signing_key.verifying_key().to_bytes()),
    }
}

#[tokio::test]
async fn valid_signature_from_a_trusted_key_verifies_and_supersedes_the_checksum_requirement() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    let signing_key = test_signing_key(7);
    let signature = signing_key.sign(manifest_body.as_bytes());
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body.clone()))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json.sig"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_string(hex::encode(signature.to_bytes())),
        )
        .mount(&server)
        .await;

    let trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: Vec::new(),
        trusted_keys: vec![trusted_key_for("test-key", &signing_key)],
        enforcement: PluginTrustEnforcement::Strict,
    };
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    // No `sha256` AND `allow_unverified: false` — a signed+verified bundle
    // must NOT also require a pasted checksum (the precedence rule).
    let staged = stage_plugin_source(
        url_input_full(&url, None, false, true, false),
        &plugins_root,
        &trust,
    )
    .await
    .expect("a valid signature from a trusted key must satisfy the checksum requirement too");

    // A captured revoked identity overrides a duplicate key, including a
    // publisher no longer present in this application's current catalog.
    let mut revoked = trust.clone();
    revoked.revoked_publishers.insert(
        "retired-fixture".into(),
        [bamboo_config::publisher_key_id(&trust.trusted_keys[0])]
            .into_iter()
            .collect(),
    );
    for mode in [
        bamboo_config::PublisherMode::Explicit,
        bamboo_config::PublisherMode::FollowDefaults,
    ] {
        revoked.publisher_mode = mode;
        let error = stage_plugin_source(
            url_input_full(&url, None, false, true, false),
            &plugins_root,
            &revoked,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            PluginError::UnsignedOrUntrustedSignature(_)
        ));
    }

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: false,
            allow_untrusted_host: true,
            allow_unsigned: false,
            signed_by: Some("test-key".to_string()),
            insecure: false,
        },
        "a verified signature is recorded in provenance and needs no bundle sha256"
    );
    staged.commit().await;
}

// A pooled HTTP connection is driven by the runtime that created it, even
// when a request using that connection is polled by a different runtime.
fn assert_signed_staging_survives_another_runtime_shutdown(allow_unsigned: bool) {
    use std::sync::{mpsc, Arc, Condvar, Mutex};
    use std::time::Duration;

    // These bounds guard deadlocks; channel/gate events establish ordering.
    const GUARD: Duration = Duration::from_secs(30);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let manifest_body = hello_manifest_json("hello-plugin");
    let signing_key = test_signing_key(7);
    let signature = hex::encode(signing_key.sign(manifest_body.as_bytes()).to_bytes());
    let trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: Vec::new(),
        trusted_keys: vec![trusted_key_for("test-key", &signing_key)],
        enforcement: PluginTrustEnforcement::Strict,
    };
    let (signature_received_tx, signature_received_rx) = mpsc::channel();
    let response_gate = Arc::new((Mutex::new(false), Condvar::new()));
    let responder_gate = Arc::clone(&response_gate);
    // Keep a dedicated server alive throughout both client runtimes. Its
    // own runtime cannot disappear or be recycled when runtime A exits.
    let server = runtime.block_on(async {
        let server = wiremock::MockServer::builder().start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/plugin.json"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_string(manifest_body.clone()),
            )
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/plugin.json.sig"))
            .respond_with(move |_: &wiremock::Request| {
                let _ = signature_received_tx.send(());
                let (lock, ready) = &*responder_gate;
                let (released, _) = ready
                    .wait_timeout_while(lock.lock().unwrap(), GUARD, |released| !*released)
                    .unwrap();
                if *released {
                    wiremock::ResponseTemplate::new(200).set_body_string(signature.clone())
                } else {
                    wiremock::ResponseTemplate::new(503)
                }
            })
            .mount(&server)
            .await;
        server
    });
    let url = format!("{}/plugin.json", server.uri());
    let warm_url = url.clone();
    let (warm_tx, warm_rx) = mpsc::channel();
    let (stop_a_tx, stop_a_rx) = tokio::sync::oneshot::channel();
    let runtime_a = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let client = if allow_unsigned {
                http_client_no_redirects()
            } else {
                http_client_following_redirects()
            };
            let warm = tokio::time::timeout(
                GUARD,
                download_bytes(&client, &warm_url, MAX_DOWNLOAD_BYTES),
            )
            .await;
            let warmed = matches!(warm, Ok(Ok(ref bytes)) if bytes == manifest_body.as_bytes());
            let _ = warm_tx.send(warmed);
            if warmed {
                let _ = stop_a_rx.await;
            }
        });
        // Returning drops the runtime, including its connection driver.
    });
    let warmed = warm_rx.recv_timeout(GUARD);
    if !matches!(warmed, Ok(true)) {
        let _ = stop_a_tx.send(());
        let stopped = runtime_a.join();
        assert!(stopped.is_ok(), "warm-up runtime panicked");
        panic!("manifest warm-up failed: {warmed:?}");
    }

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let stage_url = url.clone();
    let runtime_b = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(
                GUARD,
                stage_plugin_source(
                    url_input_full(&stage_url, None, allow_unsigned, true, allow_unsigned),
                    &plugins_root,
                    &trust,
                ),
            )
            .await
        })
    });
    let signature_received = signature_received_rx.recv_timeout(GUARD);
    let _ = stop_a_tx.send(());
    let stopped_a = runtime_a.join();
    // Release even on a worker failure, before joining B or asserting.
    let (lock, ready) = &*response_gate;
    *lock.lock().unwrap() = true;
    ready.notify_all();
    let staged = runtime_b.join();

    assert!(stopped_a.is_ok(), "runtime A panicked");
    assert!(
        signature_received.is_ok(),
        "staging must reach the signature request before runtime A exits"
    );
    let staged = staged
        .expect("staging runtime panicked")
        .expect("staging exceeded the deadlock guard")
        .expect("a trusted signature must survive another runtime shutting down");
    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: allow_unsigned,
            allow_untrusted_host: true,
            allow_unsigned,
            signed_by: Some("test-key".to_string()),
            insecure: false,
        }
    );
    let requests = runtime.block_on(server.received_requests()).unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.url.path())
            .collect::<Vec<_>>(),
        ["/plugin.json", "/plugin.json", "/plugin.json.sig"],
        "warm-up and staging must make exactly the intended requests"
    );
    runtime.block_on(staged.commit());
}

#[test]
fn signed_staging_survives_another_runtime_shutdown_with_redirects() {
    assert_signed_staging_survives_another_runtime_shutdown(false);
}

#[test]
fn signed_staging_survives_another_runtime_shutdown_without_redirects() {
    assert_signed_staging_survives_another_runtime_shutdown(true);
}

#[tokio::test]
async fn malformed_tampered_and_oversized_signatures_are_refused() {
    let manifest_body = hello_manifest_json("hello-plugin");
    let signing_key = test_signing_key(7);
    let valid_signature = hex::encode(signing_key.sign(manifest_body.as_bytes()).to_bytes());
    let oversized_signature = format!(
        "{valid_signature}{}",
        " ".repeat(MAX_SIGNATURE_DOWNLOAD_BYTES as usize)
    );
    assert_eq!(oversized_signature.trim(), valid_signature);
    assert!(oversized_signature.len() > MAX_SIGNATURE_DOWNLOAD_BYTES as usize);
    let cases = [
        ("invalid UTF-8", vec![0xff]),
        ("non-hex", b"not a hex signature".to_vec()),
        ("wrong length", hex::encode([0_u8; 63]).into_bytes()),
        (
            "tampered manifest",
            hex::encode(signing_key.sign(b"tampered manifest").to_bytes()).into_bytes(),
        ),
        (
            "valid signature exceeding the cap",
            oversized_signature.into_bytes(),
        ),
    ];
    let trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: Vec::new(),
        trusted_keys: vec![trusted_key_for("test-key", &signing_key)],
        enforcement: PluginTrustEnforcement::Strict,
    };
    for (case, signature) in cases {
        let server = wiremock::MockServer::builder().start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/plugin.json"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_string(manifest_body.clone()),
            )
            .expect(1)
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/plugin.json.sig"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(signature))
            .expect(1)
            .mount(&server)
            .await;
        let root = tempfile::tempdir().unwrap();
        let plugins_root = root.path().join("plugins");
        let url = format!("{}/plugin.json", server.uri());
        let error = stage_plugin_source(
            url_input_full(&url, None, false, true, false),
            &plugins_root,
            &trust,
        )
        .await
        .expect_err(case);
        assert!(
            matches!(error, PluginError::UnsignedOrUntrustedSignature(_)),
            "{case}: expected UnsignedOrUntrustedSignature, got {error:?}"
        );
        assert!(!plugins_root.join("hello-plugin").exists(), "{case}");
        assert_single_rejected_staging(&plugins_root, case).await;
    }
}

#[tokio::test]
async fn absent_signature_is_refused_with_unsigned_or_untrusted_signature() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    // Deliberately no `.sig` route mounted.

    let signing_key = test_signing_key(9);
    let trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: Vec::new(),
        trusted_keys: vec![trusted_key_for("test-key", &signing_key)],
        enforcement: PluginTrustEnforcement::Strict,
    };
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    let error = stage_plugin_source(
        url_input_full(&url, None, true, true, false),
        &plugins_root,
        &trust,
    )
    .await
    .expect_err("an absent .sig must be refused unless allow_unsigned");
    assert!(
        matches!(error, PluginError::UnsignedOrUntrustedSignature(_)),
        "expected UnsignedOrUntrustedSignature, got {error:?}"
    );
    assert!(
        error.to_string().contains("allow-unsigned")
            || error.to_string().contains("allow_unsigned")
    );
    assert!(!plugins_root.join("hello-plugin").exists());
}

#[tokio::test]
async fn signature_from_a_non_trusted_key_is_refused() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    let signing_key = test_signing_key(11);
    let other_key = test_signing_key(12);
    let signature = signing_key.sign(manifest_body.as_bytes());
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body.clone()))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json.sig"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_string(hex::encode(signature.to_bytes())),
        )
        .mount(&server)
        .await;

    // `trusted_keys` only has `other_key`'s pubkey — the bundle was signed by
    // `signing_key`, a DIFFERENT (non-trusted) key.
    let trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: Vec::new(),
        trusted_keys: vec![trusted_key_for("other-key", &other_key)],
        enforcement: PluginTrustEnforcement::Strict,
    };
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    let error = stage_plugin_source(
        url_input_full(&url, None, true, true, false),
        &plugins_root,
        &trust,
    )
    .await
    .expect_err("a signature from a non-trusted key must be refused");
    assert!(
        matches!(error, PluginError::UnsignedOrUntrustedSignature(_)),
        "expected UnsignedOrUntrustedSignature, got {error:?}"
    );
    assert!(!plugins_root.join("hello-plugin").exists());
}

#[tokio::test]
async fn allow_unsigned_bypasses_the_signature_check_but_not_the_checksum_layer() {
    // Precedence check: `allow_unsigned` only waives the SIGNATURE layer's
    // own refusal. It grants no credit toward the checksum layer the way a
    // genuinely verified signature does (see the "supersedes" test above) —
    // an unsigned install still needs its own `sha256`/`allow_unverified`.
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    // allow_unsigned: true, but neither sha256 nor allow_unverified given.
    let error = stage_plugin_source(
        url_input_full(&url, None, false, true, true),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("allow_unsigned alone must not also waive the checksum requirement");
    assert!(
        matches!(error, PluginError::ChecksumRequired(_)),
        "expected ChecksumRequired (not UnsignedOrUntrustedSignature), got {error:?}"
    );

    // Now also give allow_unverified: true — fully unsigned AND unverified,
    // both explicitly accepted, must succeed with `signed_by: None`.
    let staged = stage_plugin_source(
        url_input_full(&url, None, true, true, true),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("allow_unsigned + allow_unverified together must let the install through");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: true,
            allow_untrusted_host: true,
            allow_unsigned: true,
            signed_by: None,
            insecure: false,
        }
    );
    staged.commit().await;
}

// ---------------------------------------------------------------------
// Issue #479 §4 / open question 6: a `provides.services`-declaring manifest
// is NEVER installable from a URL source unless its bundle is
// signature-verified — `allow_unsigned`/`--insecure`/
// `plugin_trust.enforcement: off` are all NOT honoured for this artifact
// kind (unlike every other capability). See `stage_into`'s services check.
// ---------------------------------------------------------------------

fn service_manifest_json(id: &str) -> String {
    serde_json::json!({
        "id": id,
        "name": "Service Plugin",
        "version": "0.1.0",
        "provides": {
            "services": [
                {"id": "svc", "command": "${platform_bin}"}
            ]
        }
    })
    .to_string()
}

#[tokio::test]
async fn services_manifest_with_allow_unsigned_is_refused_even_with_every_other_bypass() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = service_manifest_json("svc-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    // Deliberately no `.sig` route mounted — this bundle is unsigned.

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    // Every per-layer bypass set AND allow_unverified — proves the refusal
    // is specific to `provides.services`, not just a re-run of the ordinary
    // signature-required check (which `allow_unsigned` alone would satisfy).
    let error = stage_plugin_source(
        url_input_full(&url, None, true, true, true),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a services-declaring manifest must refuse an unsigned URL install");
    assert!(
        matches!(error, PluginError::UnsignedOrUntrustedSignature(_)),
        "expected UnsignedOrUntrustedSignature, got {error:?}"
    );
    assert!(error.to_string().contains("provides.services"));
    assert!(!plugins_root.join("svc-plugin").exists());
}

#[tokio::test]
async fn services_manifest_with_insecure_aggregate_is_refused() {
    // Same as above but via the `--insecure` aggregate rather than the
    // individual `allow_unsigned` flag — the issue calls out BOTH must be
    // refused for a services-declaring manifest.
    let server = wiremock::MockServer::start().await;
    let manifest_body = service_manifest_json("svc-plugin-2");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    let error = stage_plugin_source(
        url_input_insecure(&url, None),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("a services-declaring manifest must refuse `--insecure` too");
    assert!(matches!(
        error,
        PluginError::UnsignedOrUntrustedSignature(_)
    ));
}

#[tokio::test]
async fn services_manifest_with_a_valid_trusted_signature_is_accepted() {
    // The refusal is specifically about being UNSIGNED — a genuinely
    // signature-verified services bundle must install normally.
    let server = wiremock::MockServer::start().await;
    let manifest_body = service_manifest_json("svc-plugin-signed");
    let signing_key = test_signing_key(42);
    let signature = signing_key.sign(manifest_body.as_bytes());
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body.clone()))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json.sig"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_string(hex::encode(signature.to_bytes())),
        )
        .mount(&server)
        .await;

    let trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: Vec::new(),
        trusted_keys: vec![trusted_key_for("test-key", &signing_key)],
        enforcement: PluginTrustEnforcement::Strict,
    };
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    let staged = stage_plugin_source(
        url_input_full(&url, None, false, true, false),
        &plugins_root,
        &trust,
    )
    .await
    .expect("a signature-verified services manifest must install normally");
    assert_eq!(staged.manifest.id, "svc-plugin-signed");
    staged.commit().await;
}

// ---------------------------------------------------------------------
// Redirect policy (BLOCKER 1 fix): the host allowlist only vets the FIRST
// hop's `<host><path>`. Whether it's safe to transparently follow an HTTP
// redirect to a DIFFERENT host depends on whether the downloaded bytes will
// be cryptographically authenticated afterward (signature and/or checksum).
// See `http_client_following_redirects` / `http_client_no_redirects` /
// `download_bytes` in `plugin_source.rs`.
// ---------------------------------------------------------------------

#[tokio::test]
async fn host_only_trust_install_refuses_a_redirect_instead_of_following_it() {
    // allow_unsigned + allow_unverified, no sha256: NEITHER crypto layer will
    // authenticate the downloaded bytes, so the host allowlist would be the
    // SOLE control on where they actually come from — which a transparent
    // redirect defeats. `allow_untrusted_host: true` here isolates the
    // REDIRECT-POLICY behavior specifically from the host-allowlist layer's
    // own check, exactly like the checksum/signature sections above isolate
    // theirs (this wiremock server is plain http, never in `trusted_hosts`
    // anyway, so it needs the bypass just to reach the fetch at all).
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(
            wiremock::ResponseTemplate::new(302)
                .insert_header("Location", format!("{}/elsewhere.json", server.uri())),
        )
        .mount(&server)
        .await;
    // Deliberately NOT mounting `/elsewhere.json` — if the redirect were
    // followed despite the no-redirect policy, wiremock itself would 404
    // rather than this specific refusal firing; either way the install must
    // not succeed, but asserting the exact error keeps this test honest
    // about which failure mode it's covering.

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    let error = stage_plugin_source(
        url_input_full(&url, None, true, true, true),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err(
        "a redirect must be refused when neither a signature nor a checksum will authenticate \
         the downloaded bytes",
    );
    // A clean, dedicated trust refusal (maps to a 403, see the HTTP error
    // status map) — NOT a generic `Registration` (500 "internal error"),
    // which would make a security-policy refusal look like a server bug. A
    // regression back to `Registration`/500 fails here.
    assert!(
        matches!(error, PluginError::RedirectRefused(_)),
        "expected a RedirectRefused trust refusal for the un-followed redirect, got {error:?}"
    );
    // The message must be actionable: it names the redirect target and tells
    // the user the three ways forward (canonical URL, signature/sha256, or
    // trusting the target host).
    let message = error.to_string();
    assert!(message.contains("/elsewhere.json"), "{message}");
    assert!(
        message.contains("--sha256") || message.contains("sha256"),
        "{message}"
    );
    assert!(message.contains("trusted_hosts"), "{message}");
    assert!(!plugins_root.join("hello-plugin").exists());
}

#[tokio::test]
async fn checksummed_install_still_follows_a_redirect() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    let bundle_sha256 = sha256_hex_of(manifest_body.as_bytes());

    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(
            wiremock::ResponseTemplate::new(302)
                .insert_header("Location", format!("{}/actual-bundle.json", server.uri())),
        )
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/actual-bundle.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body.clone()))
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    // `url_input` bypasses the host/signature layers (see the checksum
    // section's docs above) so this test isolates: a sha256 pin means the
    // bytes are authenticated regardless of which host actually served them,
    // so the redirect is followed and the install still succeeds.
    let staged = stage_plugin_source(
        url_input(&url, Some(&bundle_sha256), false),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("a checksum-pinned install must still follow a redirect to the real bytes");

    assert_eq!(staged.manifest.id, "hello-plugin");
    staged.commit().await;
}

#[tokio::test]
async fn signed_install_still_follows_a_redirect() {
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    let signing_key = test_signing_key(11);
    let signature = signing_key.sign(manifest_body.as_bytes());
    let trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: PluginTrustConfig::default().trusted_hosts,
        trusted_keys: vec![trusted_key_for("test key", &signing_key)],
        enforcement: PluginTrustEnforcement::Strict,
    };

    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(
            wiremock::ResponseTemplate::new(302)
                .insert_header("Location", format!("{}/actual-bundle.json", server.uri())),
        )
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/actual-bundle.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body.clone()))
        .mount(&server)
        .await;
    // The `.sig` sidecar is derived from the ORIGINAL (pre-redirect) url, not
    // the redirect target — see `fetch_and_verify_signature`'s doc comment —
    // and is signed over the bytes actually downloaded (the redirected-to
    // `manifest_body`).
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json.sig"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_string(hex::encode(signature.to_bytes())),
        )
        .mount(&server)
        .await;

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let url = format!("{}/plugin.json", server.uri());

    // allow_untrusted_host: true isolates the redirect-policy behavior from
    // the host-allowlist layer (same convention as the other sections);
    // allow_unsigned: false so the signature is actually REQUIRED here.
    let staged = stage_plugin_source(
        url_input_full(&url, None, true, true, false),
        &plugins_root,
        &trust,
    )
    .await
    .expect("a signature-verified install must still follow a redirect to the real bytes");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: true,
            allow_untrusted_host: true,
            allow_unsigned: false,
            signed_by: Some("test key".to_string()),
            insecure: false,
        }
    );
    staged.commit().await;
}

// ---------------------------------------------------------------------
// `--insecure` / `plugin_trust.enforcement`: the convenience aggregate that
// waives all three trust layers at once, per-install (`PluginSourceInput::
// Url::insecure`) or persistently (`PluginTrustConfig::enforcement ==
// PluginTrustEnforcement::Off`). A supplied `sha256` is still verified in
// either case — the aggregate only turns OFF checks the caller didn't
// otherwise opt into.
// ---------------------------------------------------------------------

#[tokio::test]
async fn insecure_flag_bypasses_untrusted_host_unsigned_and_no_checksum_all_at_once() {
    // An install that would be refused on ALL THREE layers under Strict
    // (untrusted host, no `.sig` mounted, no `sha256`/`allow_unverified`)
    // must succeed once `insecure: true` is set — proving the aggregate
    // really does waive all three, not just one.
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    let url = format!("{}/plugin.json", server.uri());

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let staged = stage_plugin_source(
        url_input_insecure(&url, None),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("--insecure must waive the host/signature/checksum layers together");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: false,
            allow_untrusted_host: false,
            allow_unsigned: false,
            signed_by: None,
            // The AGGREGATE is what gets recorded, distinguishing this from
            // an install where the three `allow_*` flags happened to be set
            // individually (those stay `false` here — only `insecure` was
            // ever set).
            insecure: true,
        }
    );
    staged.commit().await;
}

#[tokio::test]
async fn insecure_flag_still_honors_an_explicit_wrong_sha256() {
    // Precedence check: `--insecure` never downgrades a checksum the caller
    // actually supplied — a WRONG `sha256` must still refuse the install,
    // exactly as it would without `--insecure`.
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    let url = format!("{}/plugin.json", server.uri());
    let wrong_sha256 = "c".repeat(64);

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source(
        url_input_insecure(&url, Some(&wrong_sha256)),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect_err("--insecure must not waive a caller-supplied, mismatched sha256");
    assert!(
        matches!(error, PluginError::BundleVerificationFailed(_)),
        "{error:?}"
    );

    // Nothing was left under plugins_root.
    assert!(!plugins_root.join("hello-plugin").exists());
}

#[tokio::test]
async fn insecure_flag_still_verifies_a_correct_explicit_sha256() {
    // The mirror image of the above: a CORRECT `sha256` alongside `--insecure`
    // is honored too (not merely tolerated) — it's still what gets recorded
    // in provenance.
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    let bundle_sha256 = sha256_hex_of(manifest_body.as_bytes());
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    let url = format!("{}/plugin.json", server.uri());

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let staged = stage_plugin_source(
        url_input_insecure(&url, Some(&bundle_sha256)),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("a correct sha256 alongside --insecure must still verify and stage");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: Some(bundle_sha256),
            allow_unverified: false,
            allow_untrusted_host: false,
            allow_unsigned: false,
            signed_by: None,
            insecure: true,
        }
    );
    staged.commit().await;
}

#[tokio::test]
async fn enforcement_off_bypasses_all_layers_with_no_per_install_flags() {
    // The PERSISTENT, config-level form: `plugin_trust.enforcement: off`
    // must waive all three layers for a request that sets NONE of the
    // per-install flags (not even `insecure`) — proving the config alone
    // drives the aggregate, no per-call opt-in required.
    let server = wiremock::MockServer::start().await;
    let manifest_body = hello_manifest_json("hello-plugin");
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/plugin.json"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(manifest_body))
        .mount(&server)
        .await;
    let url = format!("{}/plugin.json", server.uri());

    let trust = PluginTrustConfig {
        enforcement: PluginTrustEnforcement::Off,
        ..PluginTrustConfig::default()
    };

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    // Every trust flag left at its default (false) — no `--insecure` either.
    let input = PluginSourceInput::Url {
        url: url.clone(),
        sha256: None,
        allow_unverified: false,
        allow_untrusted_host: false,
        allow_unsigned: false,
        insecure: false,
    };
    let staged = stage_plugin_source(input, &plugins_root, &trust)
        .await
        .expect("plugin_trust.enforcement: off must waive all layers with no per-call flags");

    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(
        staged.source,
        PluginSource::Url {
            url,
            sha256: None,
            allow_unverified: false,
            allow_untrusted_host: false,
            allow_unsigned: false,
            signed_by: None,
            // Recorded true even though NEITHER the request's `insecure` flag
            // NOR any individual `allow_*` was set — the config drove it.
            insecure: true,
        }
    );
    staged.commit().await;
}

#[tokio::test]
async fn enforcement_strict_is_the_default_and_still_refuses_an_untrusted_host() {
    // Regression guard: `PluginTrustConfig::default()` (what a fresh/absent
    // `plugin_trust` config section deserializes to) must remain Strict — an
    // untrusted-host URL with no flags at all is refused exactly as before
    // this feature existed.
    assert_eq!(
        PluginTrustConfig::default().enforcement,
        PluginTrustEnforcement::Strict
    );
    assert!(!PluginTrustConfig::default().enforcement_is_off());

    let server = wiremock::MockServer::start().await;
    let url = format!("{}/plugin.json", server.uri());

    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let input = PluginSourceInput::Url {
        url,
        sha256: None,
        allow_unverified: false,
        allow_untrusted_host: false,
        allow_unsigned: false,
        insecure: false,
    };
    let error = stage_plugin_source(input, &plugins_root, &PluginTrustConfig::default())
        .await
        .expect_err("Strict (the default) must still refuse an untrusted host with no flags");
    assert!(matches!(error, PluginError::UntrustedHost(_)));

    // The refusal happened before the URL was ever fetched.
    let received = server.received_requests().await;
    assert_eq!(received.map(|r| r.len()), Some(0));
}

// ---------------------------------------------------------------------
// Local sources are UNAFFECTED by the host-allowlist/signature layers — those
// layers are about remote fetch; a local path is already the user's own file.
// ---------------------------------------------------------------------

#[tokio::test]
async fn local_dir_install_ignores_a_hostile_trust_config() {
    // An intentionally empty allowlist/keyset (the most restrictive possible
    // `PluginTrustConfig`) must have ZERO effect on a local install — proves
    // `stage_into`'s LocalDir arm never consults `trust` at all.
    let hostile_trust = PluginTrustConfig {
        publisher_mode: bamboo_config::PublisherMode::Explicit,
        revoked_publishers: Default::default(),
        npm_source: Default::default(),
        trusted_hosts: Vec::new(),
        trusted_keys: Vec::new(),
        enforcement: PluginTrustEnforcement::Strict,
    };
    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("source");
    write_hello_plugin_dir(&source_dir, "hello-plugin").await;
    let plugins_root = root.path().join("plugins");

    let staged = stage_plugin_source(
        PluginSourceInput::LocalDir(source_dir.clone()),
        &plugins_root,
        &hostile_trust,
    )
    .await
    .expect("a local install must never consult the host/signature trust config");
    assert_eq!(staged.manifest.id, "hello-plugin");
    assert_eq!(staged.source, PluginSource::LocalDir { path: source_dir });
    staged.commit().await;
}

// ---------------------------------------------------------------------
// Prepared bundle activation is a rename-only sibling transaction. A failed
// candidate publication must never merge-copy into, delete, or overwrite a
// destination that appeared after preflight.
// ---------------------------------------------------------------------

async fn prepared_upgrade_fixture(root: &Path) -> (PreparedPlugin, PathBuf, PathBuf, PathBuf) {
    let plugins_root = root.join("plugins");
    let live_dir = plugins_root.join("hello-plugin");
    write_hello_plugin_dir(&live_dir, "hello-plugin").await;
    tokio::fs::write(live_dir.join("OLD_MARKER"), b"old-bundle")
        .await
        .unwrap();

    let source_dir = root.join("new-source");
    write_hello_plugin_dir(&source_dir, "hello-plugin").await;
    tokio::fs::write(source_dir.join("NEW_MARKER"), b"new-bundle")
        .await
        .unwrap();
    let prepared = prepare_plugin_source(
        PluginSourceInput::LocalDir(source_dir.clone()),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .expect("prepare candidate");
    (prepared, plugins_root, live_dir, source_dir)
}

async fn plugin_root_entry_names(plugins_root: &Path) -> Vec<String> {
    let mut entries = tokio::fs::read_dir(plugins_root).await.unwrap();
    let mut names = Vec::new();
    while let Some(entry) = entries.next_entry().await.unwrap() {
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    names
}

fn service_plugin_manifest_json(version: &str) -> String {
    serde_json::json!({
        "id": "svc-plugin",
        "name": "Service Plugin",
        "version": version,
        "provides": {
            "services": [{"id": "svc", "command": "${platform_bin}"}]
        }
    })
    .to_string()
}

fn event_sink_service_plugin_manifest_json(version: &str, sink_id: &str) -> String {
    serde_json::json!({
        "id": "svc-plugin",
        "name": "Service Event Sink Plugin",
        "version": version,
        "provides": {
            "services": [{
                "id": "svc",
                "command": "${platform_bin}",
                "input_protocol": "ndjson_v1"
            }],
            "event_sinks": [{
                "id": sink_id,
                "service_id": "svc",
                "protocol": {
                    "name": TOOL_EVENT_PROTOCOL_NAME,
                    "version": TOOL_EVENT_V1_SCHEMA_VERSION
                },
                "subscriptions": [{"id": FILE_CHANGED_SUBSCRIPTION_ID_V1}],
                "requested_permissions": ["metadata", "paths"]
            }]
        }
    })
    .to_string()
}

async fn server_upgrade_fixture(
    root: &Path,
) -> (
    web::Data<AppState>,
    ServerPluginInstaller,
    PathBuf,
    PathBuf,
    PathBuf,
) {
    let data_dir = root.join("bamboo-home");
    let state = AppState::new(data_dir.clone())
        .await
        .expect("app state should initialize");
    state.wait_for_boot_reconcile_services().await;
    let state = web::Data::new(state);
    let installer = ServerPluginInstaller::new(state.clone());
    let plugins_root = data_dir.join("plugins");
    let live_dir = plugins_root.join("svc-plugin");
    tokio::fs::create_dir_all(&live_dir).await.unwrap();
    let old_manifest_json = service_plugin_manifest_json("1.0.0");
    tokio::fs::write(live_dir.join("plugin.json"), &old_manifest_json)
        .await
        .unwrap();
    tokio::fs::write(live_dir.join("OLD_MARKER"), b"old-bundle")
        .await
        .unwrap();
    let old_manifest = PluginManifest::parse_str(&old_manifest_json).unwrap();
    installer
        .install(
            &old_manifest,
            &live_dir,
            PluginSource::LocalDir {
                path: live_dir.clone(),
            },
            InstallDisposition::FailIfInstalled,
            Utc::now(),
        )
        .await
        .expect("install old service plugin");
    assert!(state.service_manager.is_running("svc"));

    let source_dir = root.join("new-source");
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    tokio::fs::write(
        source_dir.join("plugin.json"),
        service_plugin_manifest_json("2.0.0"),
    )
    .await
    .unwrap();
    tokio::fs::write(source_dir.join("NEW_MARKER"), b"new-bundle")
        .await
        .unwrap();

    (state, installer, plugins_root, live_dir, source_dir)
}

async fn server_final_commit_upgrade_fixture(
    root: &Path,
) -> (
    web::Data<AppState>,
    ServerPluginInstaller,
    PathBuf,
    PathBuf,
    PathBuf,
    InstalledPlugin,
) {
    let data_dir = root.join("bamboo-home");
    let state = AppState::new(data_dir.clone())
        .await
        .expect("app state should initialize");
    state.wait_for_boot_reconcile_services().await;
    let state = web::Data::new(state);
    let installer = ServerPluginInstaller::new(state.clone());
    let plugins_root = data_dir.join("plugins");
    let live_dir = plugins_root.join("svc-plugin");
    tokio::fs::create_dir_all(&live_dir).await.unwrap();
    let old_manifest_json = event_sink_service_plugin_manifest_json("1.0.0", "old-sink");
    tokio::fs::write(live_dir.join("plugin.json"), &old_manifest_json)
        .await
        .unwrap();
    tokio::fs::write(live_dir.join("OLD_MARKER"), b"old-bundle")
        .await
        .unwrap();
    let old_manifest = PluginManifest::parse_str(&old_manifest_json).unwrap();
    let old_grants = EventSinkPermissionGrants::from([(
        "old-sink".to_string(),
        vec![
            ObservationPermissionId::new("metadata"),
            ObservationPermissionId::new("paths"),
        ],
    )]);
    let guard = installer.begin_mutation().await.unwrap();
    installer
        .install_with_operation_and_event_sink_grants(
            &old_manifest,
            &live_dir,
            PluginSource::LocalDir {
                path: live_dir.clone(),
            },
            InstallDisposition::FailIfInstalled,
            Utc::now(),
            &old_grants,
            &guard,
        )
        .await
        .expect("install old event-sink service plugin");
    drop(guard);
    assert!(state.service_manager.is_running("svc"));
    let previous = InstalledPlugins::load(&plugins_root.join("installed.json"))
        .await
        .unwrap()
        .get_unique("svc-plugin")
        .unwrap()
        .unwrap()
        .clone();

    let source_dir = root.join("new-source");
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    tokio::fs::write(
        source_dir.join("plugin.json"),
        event_sink_service_plugin_manifest_json("2.0.0", "new-sink"),
    )
    .await
    .unwrap();
    tokio::fs::write(source_dir.join("NEW_MARKER"), b"new-bundle")
        .await
        .unwrap();

    (
        state,
        installer,
        plugins_root,
        live_dir,
        source_dir,
        previous,
    )
}

#[tokio::test]
async fn discard_preserves_an_unknown_staging_replacement() {
    let root = tempfile::tempdir().unwrap();
    let (prepared, plugins_root, live_dir, _) = prepared_upgrade_fixture(root.path()).await;
    let prepared_dir = prepared.prepared_dir.clone();
    let displaced_candidate = plugins_root.join(format!(
        ".fault-displaced-prepared-{}",
        uuid::Uuid::new_v4()
    ));
    rename_noreplace(&prepared_dir, &displaced_candidate).unwrap();
    std::fs::create_dir(&prepared_dir).unwrap();
    std::fs::write(prepared_dir.join("UNKNOWN_MARKER"), b"unknown-owned").unwrap();

    prepared.discard().await;

    assert_eq!(
        tokio::fs::read_to_string(prepared_dir.join("UNKNOWN_MARKER"))
            .await
            .unwrap(),
        "unknown-owned",
        "discard must put an unknown replacement back without deleting it"
    );
    assert!(displaced_candidate.join("NEW_MARKER").exists());
    assert!(live_dir.join("OLD_MARKER").exists());
}

#[tokio::test]
async fn activation_cleanup_preserves_an_unknown_candidate_replacement() {
    let root = tempfile::tempdir().unwrap();
    let (prepared, plugins_root, live_dir, _) = prepared_upgrade_fixture(root.path()).await;
    let prepared_dir = prepared.prepared_dir.clone();
    let displaced_candidate = plugins_root.join(format!(
        ".fault-displaced-prepared-{}",
        uuid::Uuid::new_v4()
    ));
    rename_noreplace(&prepared_dir, &displaced_candidate).unwrap();
    std::fs::create_dir(&prepared_dir).unwrap();
    std::fs::write(prepared_dir.join("UNKNOWN_MARKER"), b"unknown-owned").unwrap();

    let error = prepared
        .activate()
        .await
        .expect_err("candidate identity replacement must fail activation");
    assert!(error
        .into_plugin_error()
        .to_string()
        .contains("manual bundle recovery is required"));
    assert_eq!(
        tokio::fs::read_to_string(prepared_dir.join("UNKNOWN_MARKER"))
            .await
            .unwrap(),
        "unknown-owned"
    );
    assert!(displaced_candidate.join("NEW_MARKER").exists());
    assert!(live_dir.join("OLD_MARKER").exists());
    let names = plugin_root_entry_names(&plugins_root).await;
    assert!(
        names
            .iter()
            .all(|name| !name.starts_with(".backup-hello-plugin-")),
        "candidate identity must be checked before moving the old live bundle: {names:?}"
    );
}

#[tokio::test]
async fn fresh_activation_rejects_a_destination_that_appears_after_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");
    let source_dir = root.path().join("source");
    write_hello_plugin_dir(&source_dir, "hello-plugin").await;
    let prepared = prepare_plugin_source(
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
    )
    .await
    .unwrap();

    let error = prepared
        .activate_with_fault(ActivationFault::CreateDestinationDirectory)
        .await
        .expect_err("fresh activation must fail closed when its destination appears");
    assert!(error
        .into_plugin_error()
        .to_string()
        .contains("manual bundle recovery is required"));
    assert_eq!(
        tokio::fs::read_to_string(plugins_root.join("hello-plugin").join("RACE_MARKER"))
            .await
            .unwrap(),
        "race-owned"
    );
    let names = plugin_root_entry_names(&plugins_root).await;
    let candidate = names
        .iter()
        .find(|name| name.starts_with(".candidate-hello-plugin-"))
        .expect("fresh candidate must be retained rather than deleted");
    assert!(plugins_root.join(candidate).join("plugin.json").exists());
}

#[tokio::test]
async fn commit_retirement_preserves_an_unknown_backup_replacement() {
    let root = tempfile::tempdir().unwrap();
    let (prepared, plugins_root, live_dir, _) = prepared_upgrade_fixture(root.path()).await;
    let expected_live = prepared.capture_expected_live().unwrap();
    let staged = prepared
        .activate_inner(expected_live, ActivationFault::None)
        .await
        .expect("activate prepared upgrade");
    let backup_path = staged.backup.as_ref().unwrap().path.clone();
    let displaced_backup =
        plugins_root.join(format!(".fault-displaced-retired-{}", uuid::Uuid::new_v4()));
    rename_noreplace(&backup_path, &displaced_backup).unwrap();
    std::fs::create_dir(&backup_path).unwrap();
    std::fs::write(backup_path.join("UNKNOWN_MARKER"), b"unknown-owned").unwrap();

    staged.commit().await;

    assert_eq!(
        tokio::fs::read_to_string(backup_path.join("UNKNOWN_MARKER"))
            .await
            .unwrap(),
        "unknown-owned",
        "commit retirement must preserve an unknown replacement"
    );
    assert!(displaced_backup.join("OLD_MARKER").exists());
    assert!(live_dir.join("NEW_MARKER").exists());
}

#[tokio::test]
async fn activation_second_rename_failure_restores_old_bundle_without_copying_candidate() {
    let root = tempfile::tempdir().unwrap();
    let (prepared, plugins_root, live_dir, _) = prepared_upgrade_fixture(root.path()).await;

    let error = prepared
        .activate_with_fault(ActivationFault::FailCandidateRename)
        .await
        .expect_err("injected candidate rename must fail");
    assert!(
        error.recovery.is_reconciled(),
        "the previous bundle must be identity-verified at the live path"
    );
    assert_eq!(
        tokio::fs::read_to_string(live_dir.join("OLD_MARKER"))
            .await
            .unwrap(),
        "old-bundle"
    );
    assert!(
        !live_dir.join("NEW_MARKER").exists(),
        "candidate bytes must never be merge-copied into the restored bundle"
    );
    let names = plugin_root_entry_names(&plugins_root).await;
    assert!(names.iter().any(|name| name == "hello-plugin"));
    let candidate = names
        .iter()
        .find(|name| name.starts_with(".candidate-hello-plugin-"))
        .expect("failed candidate must be retained instead of recursively deleted");
    assert!(plugins_root.join(candidate).join("NEW_MARKER").exists());
}

#[tokio::test]
async fn activation_destination_race_is_preserved_and_old_bundle_stays_in_backup() {
    let root = tempfile::tempdir().unwrap();
    let (prepared, plugins_root, live_dir, _) = prepared_upgrade_fixture(root.path()).await;

    let error = prepared
        .activate_with_fault(ActivationFault::CreateDestinationDirectory)
        .await
        .expect_err("race-created destination must make no-replace publication fail");
    assert!(!error.recovery.is_reconciled());
    assert!(error
        .into_plugin_error()
        .to_string()
        .contains("manual bundle recovery is required"));
    assert_eq!(
        tokio::fs::read_to_string(live_dir.join("RACE_MARKER"))
            .await
            .unwrap(),
        "race-owned",
        "activation must not delete or overwrite the unexpected destination"
    );
    assert!(!live_dir.join("NEW_MARKER").exists());

    let names = plugin_root_entry_names(&plugins_root).await;
    assert!(
        names.iter().all(|name| !name.starts_with(".staging-")),
        "the internal UUID candidate must be cleaned: {names:?}"
    );
    let backups: Vec<_> = names
        .iter()
        .filter(|name| name.starts_with(".backup-hello-plugin-"))
        .collect();
    assert_eq!(backups.len(), 1, "old bundle must remain recoverable");
    assert_eq!(
        tokio::fs::read_to_string(plugins_root.join(backups[0]).join("OLD_MARKER"))
            .await
            .unwrap(),
        "old-bundle"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn activation_symlink_race_never_touches_external_target() {
    let root = tempfile::tempdir().unwrap();
    let (prepared, plugins_root, live_dir, _) = prepared_upgrade_fixture(root.path()).await;
    let external = root.path().join("external-target");
    tokio::fs::create_dir(&external).await.unwrap();
    tokio::fs::write(external.join("SENTINEL"), b"external-owned")
        .await
        .unwrap();

    let error = prepared
        .activate_with_fault(ActivationFault::CreateDestinationSymlink(external.clone()))
        .await
        .expect_err("symlink destination must make no-replace publication fail");
    assert!(!error.recovery.is_reconciled());
    assert!(error
        .into_plugin_error()
        .to_string()
        .contains("manual bundle recovery is required"));
    assert!(
        tokio::fs::symlink_metadata(&live_dir)
            .await
            .unwrap()
            .file_type()
            .is_symlink(),
        "the race-created symlink itself must remain untouched"
    );
    assert_eq!(
        tokio::fs::read_to_string(external.join("SENTINEL"))
            .await
            .unwrap(),
        "external-owned"
    );
    assert!(
        !external.join("plugin.json").exists() && !external.join("NEW_MARKER").exists(),
        "candidate bytes must never be written through the symlink"
    );

    let names = plugin_root_entry_names(&plugins_root).await;
    assert!(names.iter().all(|name| !name.starts_with(".staging-")));
    let backup = names
        .iter()
        .find(|name| name.starts_with(".backup-hello-plugin-"))
        .expect("old bundle backup");
    assert_eq!(
        tokio::fs::read_to_string(plugins_root.join(backup).join("OLD_MARKER"))
            .await
            .unwrap(),
        "old-bundle"
    );
}

#[tokio::test]
async fn server_source_transaction_never_restarts_after_verified_activation_restore() {
    let root = tempfile::tempdir().unwrap();
    let (state, installer, plugins_root, live_dir, source_dir) =
        server_upgrade_fixture(root.path()).await;

    let error = install_server_plugin_from_source_with_fault(
        &installer,
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
        Some("svc-plugin"),
        ServerSourceFault::ActivationRenameFailure,
    )
    .await
    .expect_err("injected candidate publication must fail");
    assert!(matches!(error, PluginError::Registration(_)));
    assert!(error
        .to_string()
        .contains("remain stopped pending manual recovery"));
    assert!(
        !state.service_manager.is_running("svc"),
        "a failed upgrade must never restart executable code automatically"
    );
    assert_eq!(
        tokio::fs::read_to_string(live_dir.join("OLD_MARKER"))
            .await
            .unwrap(),
        "old-bundle"
    );
    assert!(!live_dir.join("NEW_MARKER").exists());
}

#[tokio::test]
async fn final_provenance_commit_failure_aborts_registration_and_restores_exact_upgrade_state() {
    let root = tempfile::tempdir().unwrap();
    let (state, installer, plugins_root, live_dir, source_dir, previous) =
        server_final_commit_upgrade_fixture(root.path()).await;
    let old_identity = bundle_directory_identity(&live_dir).unwrap();
    assert_eq!(previous.status, PluginInstallStatus::Installed);
    assert_eq!(previous.version, "1.0.0");
    assert_eq!(previous.plugin_dir, live_dir);
    assert_eq!(
        previous.source,
        PluginSource::LocalDir {
            path: live_dir.clone()
        }
    );
    assert_eq!(previous.registered.service_ids, vec!["svc".to_string()]);
    assert_eq!(
        previous.registered.event_sink_ids,
        vec!["old-sink".to_string()]
    );
    assert_eq!(
        previous.registered.event_sink_grants["old-sink"]
            .iter()
            .map(|permission| permission.as_str())
            .collect::<Vec<_>>(),
        vec!["metadata", "paths"]
    );

    let error = install_server_plugin_from_source_with_fault(
        &installer,
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
        Some("svc-plugin"),
        ServerSourceFault::FinalProvenanceCommitFailure,
    )
    .await
    .expect_err("the injected final Installed provenance commit must fail");
    let message = error.to_string();
    assert!(
        message.contains("injected final Installed provenance commit failure"),
        "{message}"
    );
    assert!(message.contains("service(s) [svc]"), "{message}");
    assert!(
        message.contains("remain stopped pending manual recovery"),
        "{message}"
    );

    assert!(
        !state.service_manager.is_running("svc"),
        "abort_install must stop the service started from the new bundle, and the old service must remain stopped"
    );
    assert_eq!(bundle_directory_identity(&live_dir).unwrap(), old_identity);
    assert_eq!(
        tokio::fs::read_to_string(live_dir.join("OLD_MARKER"))
            .await
            .unwrap(),
        "old-bundle"
    );
    assert!(
        !live_dir.join("NEW_MARKER").exists(),
        "the new bundle must not remain at the live path"
    );

    let restored = InstalledPlugins::load(&plugins_root.join("installed.json"))
        .await
        .unwrap()
        .get_unique("svc-plugin")
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(
        restored, previous,
        "abort_install must restore the previous Installed row byte-for-byte at the model level"
    );
    assert_eq!(restored.status, PluginInstallStatus::Installed);
    assert_eq!(restored.version, "1.0.0");
    assert_eq!(restored.plugin_dir, live_dir);
    assert_eq!(restored.registered.service_ids, vec!["svc".to_string()]);
    assert_eq!(
        restored.registered.event_sink_ids,
        vec!["old-sink".to_string()]
    );
    assert_eq!(
        restored.registered.event_sink_grants, previous.registered.event_sink_grants,
        "rollback must restore exact host grant authority"
    );
}

#[tokio::test]
async fn server_source_transaction_rejects_live_replacement_after_service_stop() {
    let root = tempfile::tempdir().unwrap();
    let (state, installer, plugins_root, live_dir, source_dir) =
        server_upgrade_fixture(root.path()).await;

    let error = install_server_plugin_from_source_with_fault(
        &installer,
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
        Some("svc-plugin"),
        ServerSourceFault::ReplaceLiveAfterStop,
    )
    .await
    .expect_err("a post-stop replacement must not be accepted as the previous bundle");
    let message = error.to_string();
    assert!(message.contains("exact pre-stop snapshot"), "{message}");
    assert!(
        message.contains("remain stopped pending manual recovery"),
        "{message}"
    );
    assert!(!state.service_manager.is_running("svc"));
    assert_eq!(
        tokio::fs::read_to_string(live_dir.join("RACE_MARKER"))
            .await
            .unwrap(),
        "race-owned"
    );
    assert!(!live_dir.join("OLD_MARKER").exists());
    assert!(!live_dir.join("NEW_MARKER").exists());

    let names = plugin_root_entry_names(&plugins_root).await;
    let displaced_old = names
        .iter()
        .find(|name| name.starts_with(".fault-displaced-live-"))
        .expect("the pre-stop bundle must remain preserved under its displaced path");
    assert!(plugins_root.join(displaced_old).join("OLD_MARKER").exists());
    let retained_candidate = names
        .iter()
        .find(|name| name.starts_with(".candidate-svc-plugin-"))
        .expect("the prepared candidate must be retained without recursive deletion");
    assert!(plugins_root
        .join(retained_candidate)
        .join("NEW_MARKER")
        .exists());
}

#[tokio::test]
async fn server_upgrade_rejects_a_missing_live_bundle_before_stopping_services() {
    let root = tempfile::tempdir().unwrap();
    let (state, installer, plugins_root, live_dir, source_dir) =
        server_upgrade_fixture(root.path()).await;
    let displaced_old = plugins_root.join(format!(
        ".fault-displaced-before-snapshot-{}",
        uuid::Uuid::new_v4()
    ));
    rename_noreplace(&live_dir, &displaced_old).unwrap();

    let error = install_server_plugin_from_source_with_fault(
        &installer,
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
        Some("svc-plugin"),
        ServerSourceFault::None,
    )
    .await
    .expect_err("an upgrade requires its exact old live bundle before shutdown");
    assert!(error.to_string().contains("requires an exact live bundle"));
    assert!(
        state.service_manager.is_running("svc"),
        "the upgrade must fail before stop_services_for_upgrade"
    );
    assert!(displaced_old.join("OLD_MARKER").exists());
}

#[test]
fn failed_upgrade_with_no_stopped_services_preserves_the_underlying_error() {
    let error = PluginError::Registration("ordinary failure".to_string());
    let expected = error.to_string();
    let actual = stopped_upgrade_failure(error, &[]).to_string();
    assert_eq!(actual, expected);
    assert!(!actual.contains("restart"));
    assert!(!actual.contains("remain stopped"));
}

#[cfg(windows)]
#[test]
fn windows_bundle_identity_is_stable_across_a_sibling_rename() {
    let root = tempfile::tempdir().unwrap();
    let original = root.path().join("original");
    let moved = root.path().join("moved");
    let distinct = root.path().join("distinct");
    std::fs::create_dir(&original).unwrap();
    std::fs::create_dir(&distinct).unwrap();

    let (_, before) = capture_bundle_directory(&original).unwrap();
    rename_noreplace(&original, &moved).unwrap();
    let (_, after) = capture_bundle_directory(&moved).unwrap();
    let (_, other) = capture_bundle_directory(&distinct).unwrap();

    assert_eq!(before, after);
    assert_eq!(before.volume, after.volume);
    assert_ne!(before.file_id, other.file_id);
}

#[tokio::test]
async fn server_source_transaction_keeps_service_stopped_when_activation_restore_is_blocked() {
    let root = tempfile::tempdir().unwrap();
    let (state, installer, plugins_root, live_dir, source_dir) =
        server_upgrade_fixture(root.path()).await;

    let error = install_server_plugin_from_source_with_fault(
        &installer,
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
        Some("svc-plugin"),
        ServerSourceFault::ActivationDestinationDirectory,
    )
    .await
    .expect_err("race-created destination must block activation and restore");
    assert!(error
        .to_string()
        .contains("manual bundle recovery is required"));
    assert!(
        !state.service_manager.is_running("svc"),
        "the old service must stay stopped while live and backup paths are ambiguous"
    );
    assert_eq!(
        tokio::fs::read_to_string(live_dir.join("RACE_MARKER"))
            .await
            .unwrap(),
        "race-owned"
    );
    assert!(!live_dir.join("NEW_MARKER").exists());
    let names = plugin_root_entry_names(&plugins_root).await;
    let backup = names
        .iter()
        .find(|name| name.starts_with(".backup-svc-plugin-"))
        .expect("old bundle backup must remain recoverable");
    assert_eq!(
        tokio::fs::read_to_string(plugins_root.join(backup).join("OLD_MARKER"))
            .await
            .unwrap(),
        "old-bundle"
    );
}

#[tokio::test]
async fn server_source_transaction_preserves_rollback_race_and_does_not_restart() {
    let root = tempfile::tempdir().unwrap();
    let (state, installer, plugins_root, live_dir, source_dir) =
        server_upgrade_fixture(root.path()).await;

    let error = install_server_plugin_from_source_with_fault(
        &installer,
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
        Some("svc-plugin"),
        ServerSourceFault::RollbackDestinationDirectory,
    )
    .await
    .expect_err("injected install failure must enter rollback");
    assert!(error
        .to_string()
        .contains("manual bundle recovery is required"));
    assert!(
        !state.service_manager.is_running("svc"),
        "rollback ambiguity must leave the previously-stopped service stopped"
    );
    assert_eq!(
        tokio::fs::read_to_string(live_dir.join("RACE_MARKER"))
            .await
            .unwrap(),
        "race-owned",
        "rollback must put the unexpected destination back without modifying it"
    );
    assert!(!live_dir.join("NEW_MARKER").exists());

    let names = plugin_root_entry_names(&plugins_root).await;
    let backup = names
        .iter()
        .find(|name| name.starts_with(".backup-svc-plugin-"))
        .expect("old bundle backup must stay preserved");
    assert_eq!(
        tokio::fs::read_to_string(plugins_root.join(backup).join("OLD_MARKER"))
            .await
            .unwrap(),
        "old-bundle"
    );
    let displaced = names
        .iter()
        .find(|name| name.starts_with(".fault-displaced-candidate-"))
        .expect("the known new candidate must also remain preserved");
    assert_eq!(
        tokio::fs::read_to_string(plugins_root.join(displaced).join("NEW_MARKER"))
            .await
            .unwrap(),
        "new-bundle"
    );
    assert!(names.iter().all(|name| !name.starts_with(".rollback-")));
}

// ---------------------------------------------------------------------
// install_plugin_from_source: commit/rollback around a real install() call
// ---------------------------------------------------------------------

/// A trivial installer whose `install()` always fails after the (real)
/// staging step, so tests can assert `install_plugin_from_source` rolls the
/// staged bundle back correctly. `uninstall`/`list` are unused by these tests.
struct AlwaysFailInstaller;

#[async_trait]
impl PluginInstaller for AlwaysFailInstaller {
    async fn install(
        &self,
        manifest: &PluginManifest,
        _plugin_dir: &Path,
        _source: PluginSource,
        _disposition: InstallDisposition,
        _installed_at: DateTime<Utc>,
    ) -> PluginResult<InstalledPlugin> {
        Err(PluginError::Registration(format!(
            "forced failure for {}",
            manifest.id
        )))
    }

    async fn uninstall(&self, _id: &str) -> PluginResult<()> {
        unimplemented!("not exercised by these tests")
    }

    async fn list(&self) -> PluginResult<Vec<InstalledPlugin>> {
        unimplemented!("not exercised by these tests")
    }
}

#[tokio::test]
async fn install_plugin_from_source_rolls_back_new_bundle_on_install_failure() {
    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("source");
    write_hello_plugin_dir(&source_dir, "hello-plugin").await;
    let plugins_root = root.path().join("plugins");

    let error = install_plugin_from_source(
        &AlwaysFailInstaller,
        PluginSourceInput::LocalDir(source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::FailIfInstalled,
    )
    .await
    .expect_err("install always fails in this test");
    assert!(matches!(error, PluginError::Registration(_)));

    assert!(
        !plugins_root.join("hello-plugin").exists(),
        "a failed install must not leave a half-installed bundle behind"
    );
    let names = plugin_root_entry_names(&plugins_root).await;
    assert_eq!(names.len(), 1);
    assert!(
        names[0].starts_with(".rollback-hello-plugin-"),
        "the failed candidate is retained only at its inert quarantine path: {names:?}"
    );
}

#[tokio::test]
async fn install_plugin_from_source_restores_previous_bundle_on_upgrade_failure() {
    let root = tempfile::tempdir().unwrap();
    let plugins_root = root.path().join("plugins");

    // Simulate a pre-existing install at plugins_root/hello-plugin/ with a
    // marker file that must survive a failed "upgrade".
    let existing_dir = plugins_root.join("hello-plugin");
    write_hello_plugin_dir(&existing_dir, "hello-plugin").await;
    tokio::fs::write(existing_dir.join("MARKER"), b"original")
        .await
        .unwrap();

    let new_source_dir = root.path().join("new-source");
    write_hello_plugin_dir(&new_source_dir, "hello-plugin").await;

    let error = install_plugin_from_source(
        &AlwaysFailInstaller,
        PluginSourceInput::LocalDir(new_source_dir),
        &plugins_root,
        &PluginTrustConfig::default(),
        InstallDisposition::Upgrade,
    )
    .await
    .expect_err("install always fails in this test");
    assert!(matches!(error, PluginError::Registration(_)));

    assert!(
        existing_dir.join("MARKER").exists(),
        "a failed upgrade must restore the pre-upgrade bundle"
    );
    let names = plugin_root_entry_names(&plugins_root).await;
    assert!(names.iter().any(|name| name == "hello-plugin"));
    assert!(
        names
            .iter()
            .any(|name| name.starts_with(".rollback-hello-plugin-")),
        "the old bundle must be live and the failed candidate retained only in quarantine: {names:?}"
    );
}

#[allow(dead_code)]
fn _use_pathbuf(_p: PathBuf) {}

// ---------------------------------------------------------------------
// Decompression bomb guard: MAX_DOWNLOAD_BYTES only caps the COMPRESSED
// bytes fetched over the wire; a small, highly-compressible archive must
// still be rejected once its DECOMPRESSED output would exceed the
// (separately capped) ceiling — see `MAX_DECOMPRESSED_BYTES` / `copy_capped`.
// ---------------------------------------------------------------------

#[tokio::test]
async fn targz_exceeding_decompressed_cap_is_rejected_and_retained_inertly() {
    let root = tempfile::tempdir().unwrap();

    // A valid, small plugin.json plus one wildly compressible "skill" file
    // (16 KiB of zeros compresses to a handful of bytes) — with the cap
    // injected at 1 KiB, extraction must abort partway through that second
    // entry, well before actually writing 16 KiB to disk.
    let manifest = hello_manifest_json("hello-plugin");
    let oversized_content = vec![0u8; 16 * 1024];
    let archive_bytes = build_targz(&[
        ("plugin.json", manifest.as_bytes()),
        ("skills/hello-world/SKILL.md", &oversized_content),
    ]);
    let archive_path = root.path().join("bomb.tar.gz");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source_with_decompressed_cap(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
        1024,
    )
    .await
    .expect_err("an archive expanding past the injected decompressed cap must be rejected");
    assert!(matches!(error, PluginError::InvalidManifest(_)));
    assert!(error.to_string().contains("decompress"));

    // Nothing is committed under the live id. Partial extraction remains
    // inert under a rejected-staging quarantine for operator cleanup.
    assert!(!plugins_root.join("hello-plugin").exists());
    assert_single_rejected_staging(
        &plugins_root,
        "a rejected decompression bomb must retain only inert staging",
    )
    .await;
}

#[tokio::test]
async fn zip_exceeding_decompressed_cap_is_rejected_and_retained_inertly() {
    let root = tempfile::tempdir().unwrap();

    let manifest = hello_manifest_json("hello-plugin");
    let oversized_content = vec![0u8; 16 * 1024];
    let archive_bytes = build_zip(&[
        ("plugin.json", manifest.as_bytes()),
        ("skills/hello-world/SKILL.md", &oversized_content),
    ]);
    let archive_path = root.path().join("bomb.zip");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let error = stage_plugin_source_with_decompressed_cap(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
        1024,
    )
    .await
    .expect_err("an archive expanding past the injected decompressed cap must be rejected");
    assert!(matches!(error, PluginError::InvalidManifest(_)));
    assert!(error.to_string().contains("decompress"));

    assert!(!plugins_root.join("hello-plugin").exists());
    assert_single_rejected_staging(
        &plugins_root,
        "a rejected decompression bomb must retain only inert staging",
    )
    .await;
}

#[tokio::test]
async fn archive_within_decompressed_cap_still_stages_normally() {
    // Sanity check the cap doesn't false-positive on an ordinary small
    // archive comfortably under it.
    let root = tempfile::tempdir().unwrap();
    let manifest = hello_manifest_json("hello-plugin");
    let archive_bytes = build_targz(&[
        ("plugin.json", manifest.as_bytes()),
        (
            "skills/hello-world/SKILL.md",
            b"---\nname: hello-world\ndescription: demo\n---\nHi\n",
        ),
    ]);
    let archive_path = root.path().join("fine.tar.gz");
    tokio::fs::write(&archive_path, &archive_bytes)
        .await
        .unwrap();

    let plugins_root = root.path().join("plugins");
    let staged = stage_plugin_source_with_decompressed_cap(
        PluginSourceInput::LocalArchive(archive_path),
        &plugins_root,
        &PluginTrustConfig::default(),
        1024 * 1024,
    )
    .await
    .expect("an archive well under the cap must still stage normally");
    assert_eq!(staged.manifest.id, "hello-plugin");
    staged.commit().await;
}

// ---------------------------------------------------------------------
// Npm source
// ---------------------------------------------------------------------

/// A stand-in `npm` program: `install` writes the requested fake package
/// (scoped, fixed id) plus the project files; `ci` is a no-op.
#[cfg(unix)]
fn write_fake_npm(path: &Path, version: &str) {
    use std::os::unix::fs::PermissionsExt;
    let script = format!(
        r#"#!/bin/sh
set -eu
prefix=""
mode="install"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --prefix) prefix="$2"; shift 2 ;;
    ci) mode="ci"; shift ;;
    install) mode="install"; shift ;;
    --*) shift ;;
    *) shift ;;
  esac
done
if [ "$mode" = "ci" ]; then exit 0; fi
mkdir -p "$prefix/node_modules/@scope/fake-plugin"
printf '%s\n' '{{"name":"@scope/fake-plugin","version":"{version}"}}' > "$prefix/node_modules/@scope/fake-plugin/package.json"
printf '%s\n' '{{"id":"fake-plugin","name":"Fake Plugin","version":"{version}"}}' > "$prefix/node_modules/@scope/fake-plugin/plugin.json"
printf '%s\n' '{{"name":"bamboo-plugins","private":true,"dependencies":{{"@scope/fake-plugin":"{version}"}}}}' > "$prefix/package.json"
printf '%s\n' '{{"lockfileVersion":3,"packages":{{"node_modules/@scope/fake-plugin":{{"version":"{version}"}}}}}}' > "$prefix/package-lock.json"
"#
    );
    std::fs::write(path, script).unwrap();
    let mut permissions = std::fs::metadata(path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(path, permissions).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn npm_source_installs_and_upgrades_a_package() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("bamboo-home");
    let state = AppState::new(data_dir.clone())
        .await
        .expect("app state should initialize");
    state.wait_for_boot_reconcile_services().await;
    let state = web::Data::new(state);
    let installer = ServerPluginInstaller::new(state.clone());
    let plugins_root = data_dir.join("plugins");

    let npm_program_path = root.path().join("fake-npm");
    write_fake_npm(&npm_program_path, "1.2.3");
    let npm_program = npm_program_path.to_string_lossy().into_owned();

    let installed = super::npm::install_server_npm_plugin(
        &installer,
        "@scope/fake-plugin",
        "1.2.3",
        &plugins_root,
        InstallDisposition::FailIfInstalled,
        None,
        None,
        &npm_program,
    )
    .await
    .expect("npm install should succeed");
    assert_eq!(installed.id, "fake-plugin");
    assert_eq!(installed.version, "1.2.3");
    assert_eq!(
        installed.source,
        PluginSource::Npm {
            package: "@scope/fake-plugin".to_string(),
            version: "1.2.3".to_string(),
            bundle: None,
        }
    );
    let plugin_dir = plugins_root
        .join("node_modules")
        .join("@scope")
        .join("fake-plugin");
    assert_eq!(installed.plugin_dir, plugin_dir);
    assert!(plugin_dir.join("plugin.json").exists());
    let project = tokio::fs::read_to_string(plugins_root.join("package.json"))
        .await
        .unwrap();
    assert!(project.contains("@scope/fake-plugin"), "{project}");
    assert!(project.contains("1.2.3"), "{project}");
    let lock = tokio::fs::read_to_string(plugins_root.join("package-lock.json"))
        .await
        .unwrap();
    assert!(lock.contains("1.2.3"), "{lock}");

    write_fake_npm(&npm_program_path, "1.3.0");
    let upgraded = super::npm::install_server_npm_plugin(
        &installer,
        "@scope/fake-plugin",
        "1.3.0",
        &plugins_root,
        InstallDisposition::Upgrade,
        Some("fake-plugin"),
        None,
        &npm_program,
    )
    .await
    .expect("npm upgrade should succeed");
    assert_eq!(upgraded.version, "1.3.0");
    let lock = tokio::fs::read_to_string(plugins_root.join("package-lock.json"))
        .await
        .unwrap();
    assert!(lock.contains("1.3.0"), "{lock}");
}

#[cfg(unix)]
#[tokio::test]
async fn npm_uninstall_survives_another_install_and_restart() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let root_path = root.path().canonicalize().unwrap();
    let data_dir = root_path.join("bamboo-home");
    let plugins = data_dir.join("plugins");
    let state = web::Data::new(AppState::new(data_dir.clone()).await.unwrap());
    state.wait_for_boot_reconcile_services().await;
    let installer = ServerPluginInstaller::new(state.clone());

    // Only substitute local tarballs for the registry specs. Real npm owns
    // both lockfiles, the shared prefix and subsequent dependency restoration.
    let shim = root_path.join("offline-npm");
    std::fs::write(
        &shim,
        r#"#!/bin/sh
set -eu
dir=$(dirname "$0")
for arg do
    shift
    case "$arg" in
        *@1.0.0) arg="$dir/${arg%@1.0.0}.tgz" ;;
    esac
    set -- "$@" "$arg"
done
exec npm --offline --cache "$dir/cache" "$@"
"#,
    )
    .unwrap();
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();

    let install = |package: &'static str, id: &'static str| {
        let mut package_json = serde_json::json!({
            "name": package, "version": "1.0.0",
            "scripts": {"postinstall":"exit 73","uninstall":"exit 74"}
        });
        if package == "package-dependent" {
            package_json["dependencies"] = serde_json::json!({"@scope/package-a": "1.0.0"});
        }
        let manifest = serde_json::json!({
            "id":id, "name":id, "version":"1.0.0", "provides":{"skills":[id]}
        });
        let skill = format!("---\nname: {id}\ndescription: {id} skill\n---\nHello\n");
        let bundle = build_targz(&[
            ("package/package.json", package_json.to_string().as_bytes()),
            ("package/plugin.json", manifest.to_string().as_bytes()),
            (&format!("package/skills/{id}/SKILL.md"), skill.as_bytes()),
        ]);
        let archive = root_path.join(format!("{package}.tgz"));
        std::fs::create_dir_all(archive.parent().unwrap()).unwrap();
        std::fs::write(archive, bundle).unwrap();
        super::npm::install_server_npm_plugin(
            &installer,
            package,
            "1.0.0",
            &plugins,
            InstallDisposition::FailIfInstalled,
            Some(id),
            None,
            shim.to_str().unwrap(),
        )
    };
    let a = "@scope/package-a";
    let removed = install(a, "skill-a").await.unwrap();
    let kept = install("package-keep", "skill-keep").await.unwrap();
    assert!(removed.plugin_dir.join("plugin.json").is_file());
    let project_path = plugins.join("package.json");
    let provenance = plugins.join("installed.json");
    let dependent = install("package-dependent", "skill-dependent")
        .await
        .unwrap();
    let snapshot = || {
        ["package.json", "package-lock.json", "installed.json"]
            .map(|file| std::fs::read(plugins.join(file)).unwrap())
    };
    let shared = snapshot();
    assert!(matches!(
        installer.uninstall(&removed.id).await,
        Err(PluginError::Npm(_))
    ));
    assert!(
        snapshot() == shared,
        "refused uninstall changed shared project or provenance"
    );
    assert!(removed.plugin_dir.join("plugin.json").is_file());
    installer.uninstall(&dependent.id).await.unwrap();
    let project = std::fs::read(&project_path).unwrap();
    let before = std::fs::read(&provenance).unwrap();

    // A partial manifest must not let npm prune another installed plugin.
    std::fs::write(&project_path, b"{}").unwrap();
    assert!(matches!(
        installer.uninstall(&removed.id).await,
        Err(PluginError::Npm(_))
    ));
    assert_eq!(std::fs::read(&provenance).unwrap(), before);
    assert!(kept.plugin_dir.join("plugin.json").is_file());
    assert!(removed.plugin_dir.join("plugin.json").is_file());
    std::fs::write(&project_path, project).unwrap();

    installer.uninstall(&removed.id).await.unwrap();
    assert!(!removed.plugin_dir.exists());
    assert_eq!(installer.list().await.unwrap().len(), 1);

    let assert_project = |b_installed: bool| {
        let read = |name: &str| {
            serde_json::from_slice::<serde_json::Value>(&std::fs::read(plugins.join(name)).unwrap())
                .unwrap()
        };
        let manifest = read("package.json");
        let lock = read("package-lock.json");
        for deps in [
            &manifest["dependencies"],
            &lock["packages"][""]["dependencies"],
        ] {
            assert!(deps.get(a).is_none());
            assert!(deps["package-keep"].is_string());
            assert_eq!(deps["package-b"].is_string(), b_installed);
        }
        assert!(lock["packages"]
            .get("node_modules/@scope/package-a")
            .is_none());
    };
    assert_project(false);

    // Simulate interruption after npm returned but before the final row save.
    std::fs::write(&provenance, before).unwrap();
    installer.uninstall(&removed.id).await.unwrap();
    assert_eq!(installer.list().await.unwrap().len(), 1);
    let b = install("package-b", "skill-b").await.unwrap();
    assert!(!removed.plugin_dir.exists(), "installing B restored A");
    drop(installer);
    drop(state);

    let restarted = web::Data::new(AppState::new(data_dir).await.unwrap());
    restarted.wait_for_boot_reconcile_services().await;
    let entries = ServerPluginInstaller::new(restarted.clone())
        .list()
        .await
        .unwrap();
    assert_eq!(entries.len(), 2);
    assert!(!entries.iter().any(|entry| entry.id == removed.id));
    assert!(restarted
        .skill_manager
        .store()
        .get_skill(&removed.id)
        .await
        .is_err());
    assert_project(true);
    for retained in [kept, b] {
        assert!(entries.iter().any(|entry| entry.id == retained.id));
        assert!(retained.plugin_dir.join("plugin.json").is_file());
        assert_eq!(
            restarted
                .skill_manager
                .store()
                .get_skill(&retained.id)
                .await
                .unwrap()
                .description,
            format!("{} skill", retained.id)
        );
    }
}
