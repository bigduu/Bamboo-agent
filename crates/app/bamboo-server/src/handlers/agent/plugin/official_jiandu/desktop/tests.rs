use super::release::artifact;
use super::*;
use std::path::PathBuf;

fn install() -> Action {
    Action::Install(InstallRequest {
        artifact_id: artifact().artifact_id,
    })
}

fn update(version: &str) -> Action {
    Action::Update(UpdateRequest {
        artifact_id: artifact().artifact_id,
        app_version: version.into(),
    })
}

#[test]
fn explicit_action_matches_both_versions_and_never_downgrades() {
    let path = PathBuf::from("/fixture/Applications/Jiandu.app");
    let missing = report(Ok(App::Missing { path: path.clone() }), artifact());
    assert!(serde_json::to_value(&missing)
        .unwrap()
        .get("launch_result")
        .is_none());
    assert!(install().check(&missing).is_ok());
    assert_eq!(update("0.10.1").check(&missing), Err("app_not_installed"));
    let stale = Action::Install(InstallRequest {
        artifact_id: "nova".into(),
    });
    assert_eq!(stale.check(&missing), Err("artifact_changed"));
    for (version, older) in [
        ("0.9.9", true),
        ("0.10.1", true),
        ("0.10.2", false),
        ("0.11.0", false),
        ("0.10.0-rc", false),
    ] {
        let existing = report(
            Ok(App::Installed {
                path: path.clone(),
                version: version.into(),
                signing: "ad_hoc",
                development: true,
            }),
            artifact(),
        );
        assert_eq!(install().check(&existing), Err("app_not_missing"));
        assert_eq!(update(version).check(&existing).is_ok(), older);
        if older {
            assert_eq!(update("0.1.0").check(&existing), Err("app_changed"));
        } else {
            assert_eq!(existing.update.reason, Some("app_not_older"));
        }
    }
}

#[test]
fn requires_trusted_desktop_origin_and_publisher_even_without_a_connector() {
    let host = Host::for_platform("macos", "aarch64", None);
    let mut trust = PluginTrustConfig::default();
    assert_eq!(policy(&host, &trust, &artifact()), Ok(()));
    trust.trusted_hosts = vec!["registry.npmjs.org/@bigduu/jiandu-plugin/-/".into()];
    assert_eq!(
        policy(&host, &trust, &artifact()),
        Err("source_not_trusted")
    );
    trust.publisher_mode = bamboo_config::PublisherMode::Explicit;
    assert_eq!(
        policy(&host, &trust, &artifact()),
        Err("publisher_not_trusted")
    );
}

#[cfg(target_os = "macos")]
#[test]
fn status_does_not_create_directories_or_shadow_system_or_linked_copies() {
    use std::fs;
    let root = tempfile::tempdir().unwrap();
    let loc = macos::Locations::isolated(root.path());
    let (app, dest) = loc.locate(Product::Jiandu, false).unwrap();
    assert!(dest.is_none());
    assert!(!app.parent().unwrap().exists());
    fs::create_dir_all(root.path().join("System/Jiandu.app")).unwrap();
    assert!(loc.locate(Product::Jiandu, true).is_err());
    assert!(!app.parent().unwrap().exists());
    fs::remove_dir(root.path().join("System/Jiandu.app")).unwrap();
    std::os::unix::fs::symlink(root.path().join("System"), app.parent().unwrap()).unwrap();
    assert!(loc.locate(Product::Jiandu, true).is_err());
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn first_publish_never_overwrites_a_racing_installation() {
    let root = tempfile::tempdir().unwrap();
    let loc = macos::Locations::isolated(root.path());
    let (path, absent) = loc.locate(Product::Jiandu, true).unwrap();
    assert_eq!(install().check_destination(absent.as_ref()), Ok(()));
    assert_eq!(
        update("0.10.1").check_destination(absent.as_ref()),
        Err("app_changed")
    );
    std::fs::create_dir(&path).unwrap();
    let (_, racing) = loc.locate(Product::Jiandu, false).unwrap();
    assert_eq!(
        install().check_destination(racing.as_ref()),
        Err("app_changed")
    );
    let stage = tempfile::tempdir_in(root.path()).unwrap();
    std::fs::create_dir(stage.path().join("Jiandu.app")).unwrap();
    let app = root.path().join("Jiandu.app");
    std::fs::create_dir(&app).unwrap();
    std::fs::write(app.join("sentinel"), b"original").unwrap();
    assert!(macos::install(Product::Jiandu, root.path(), stage).is_err());
    assert_eq!(std::fs::read(app.join("sentinel")).unwrap(), b"original");
}

#[cfg(target_os = "macos")]
#[tokio::test]
#[ignore = "requires a Jiandu 0.10.1 development ZIP and the official 0.10.2 ZIP"]
async fn real_jiandu_install_rollback_and_update() {
    use std::path::Path;
    let root = tempfile::tempdir().unwrap();
    let loc = macos::Locations::isolated(root.path());
    let (app, original) = loc.locate(Product::Jiandu, true).unwrap();
    let dir = app.parent().unwrap();
    let old = AppArtifact {
        version: "0.10.1".into(),
        sha256: std::env::var("JIANDU_PREVIOUS_SHA256").unwrap(),
        ..artifact()
    };
    let zip = std::env::var("JIANDU_PREVIOUS_ARCHIVE").unwrap();
    let first = stage::prepare(Product::Jiandu, Path::new(&zip), &old, dir)
        .await
        .unwrap();
    let empty = report(Ok(inspect(&loc, false).await.unwrap().0), old);
    validate_original(&loc, &empty, original.as_ref())
        .await
        .unwrap();
    macos::install(Product::Jiandu, dir, first).unwrap();
    let (installed, dest) = inspect(&loc, false).await.unwrap();
    let desktop = report(Ok(installed), artifact());
    update("0.10.1").check(&desktop).unwrap();
    let dest = dest.unwrap();
    dest.check_quit().unwrap();
    let zip = std::env::var("JIANDU_APP_ARCHIVE").unwrap();
    let target = artifact();
    let candidate = || stage::prepare(Product::Jiandu, Path::new(&zip), &target, dir);
    let rollback = dest
        .replace(candidate().await.unwrap(), async |_| {
            assert_eq!(stage::inspect_jiandu(&app).await.unwrap(), "0.10.2");
            Err::<(), _>("update_unconfirmed")
        })
        .await;
    assert_eq!(rollback, Err("update_unconfirmed"));
    assert_eq!(stage::inspect_jiandu(&app).await.unwrap(), "0.10.1");
    validate_original(&loc, &desktop, Some(&dest))
        .await
        .unwrap();
    dest.replace(candidate().await.unwrap(), async |_| {
        assert_eq!(stage::inspect_jiandu(&app).await.unwrap(), "0.10.2");
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(stage::inspect_jiandu(&app).await.unwrap(), "0.10.2");
    assert_eq!(std::fs::read_dir(dir).unwrap().count(), 1);
}
