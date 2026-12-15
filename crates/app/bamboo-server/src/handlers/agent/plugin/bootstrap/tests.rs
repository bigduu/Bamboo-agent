use super::*;

fn release(id: &'static str) -> Release {
    Release {
        id,
        version: "1.0.0".into(),
        manifest_sha256: "b".repeat(64),
        executable_sha256: "c".repeat(64),
        url: format!("https://github.com/bigduu/{id}/releases/download/test/plugin.tar.gz"),
        sha256: "a".repeat(64),
    }
}

#[test]
fn strict_install_is_pinned_to_one_allowed_publisher_even_in_manual_off_mode() {
    for id in ["nova", "jiandu"] {
        let mut policy = PluginTrustConfig {
            enforcement: PluginTrustEnforcement::Off,
            ..Default::default()
        };
        let release = release(id);
        let strict = release.strict_policy(&policy).unwrap();
        assert!(!strict.enforcement_is_off());
        let keys = strict.effective_trusted_keys();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].label, format!("{id} (bigduu official)"));
        assert!(matches!(release.url_input(), PluginSourceInput::Url {
            sha256: Some(sha), allow_unverified: false, allow_unsigned: false,
            allow_untrusted_host: false, insecure: false, ..
        } if sha == release.sha256));
        policy.revoke_official_publisher(id);
        assert!(release.strict_policy(&policy).is_none());
        let mut explicit = PluginTrustConfig {
            publisher_mode: PublisherMode::Explicit,
            ..Default::default()
        };
        assert!(release.strict_policy(&explicit).is_none());
        explicit.trusted_keys = keys;
        explicit.trusted_hosts.clear();
        assert!(release.strict_policy(&explicit).is_none());
    }
}

async fn isolated_state(root: &std::path::Path) -> web::Data<AppState> {
    let mut state = AppState::new(root.join("home")).await.unwrap();
    state.wait_for_boot_reconcile_services().await;
    state.stop_config_watcher_for_test();
    web::Data::new(state)
}

#[actix_web::test]
async fn installs_absent_connectors_once_and_preserves_unmanaged_installs() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let plugins = state.app_data_dir.join("plugins");
    for id in ["jiandu", "nova"] {
        // Exercise the real staging and activation transaction without fetching
        // artifacts or invoking an external service in unit tests.
        let source = dir.path().join(id);
        tokio::fs::create_dir_all(&source).await.unwrap();
        tokio::fs::write(
            source.join("plugin.json"),
            serde_json::json!({
                "id": id, "name": id, "version": "1.0.0", "provides": {}
            })
            .to_string(),
        )
        .await
        .unwrap();
        let release = release(id);
        let input = PluginSourceInput::LocalDir(source.clone());
        release.ensure(&state, input.clone()).await.unwrap();
        assert!(plugins.join(id).join("plugin.json").is_file());
        let before = tokio::fs::read(plugins.join("installed.json"))
            .await
            .unwrap();
        tokio::fs::remove_file(source.join("plugin.json"))
            .await
            .unwrap();
        release.ensure(&state, input).await.unwrap();
        assert_eq!(
            tokio::fs::read(plugins.join("installed.json"))
                .await
                .unwrap(),
            before
        );
    }
    assert_eq!(
        InstalledPlugins::load(&plugins.join("installed.json"))
            .await
            .unwrap()
            .plugins
            .len(),
        2
    );
    state.shutdown().await;
}

#[actix_web::test]
async fn disabled_mcp_untracked_directory_and_shutdown_skip_before_download() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let plugins = state.app_data_dir.join("plugins");
    let unavailable = PluginSourceInput::LocalDir(dir.path().join("missing-source"));
    state.config.write().await.mcp.servers.push(
        serde_json::from_value(serde_json::json!({
            "id":"nova-chrome-devtools", "enabled":false,
            "transport":{"type":"stdio", "command":"never-start"}
        }))
        .unwrap(),
    );
    release("nova")
        .ensure(&state, unavailable.clone())
        .await
        .unwrap();
    tokio::fs::create_dir_all(plugins.join("jiandu"))
        .await
        .unwrap();
    release("jiandu")
        .ensure(&state, unavailable.clone())
        .await
        .unwrap();
    state.config.write().await.mcp.servers.clear();
    state.mcp_proxy_shutdown.cancel();
    release("nova").ensure(&state, unavailable).await.unwrap();
    assert!(!plugins.join("installed.json").exists());
    assert!(!plugins.join("nova").exists());
    state.shutdown().await;
}

#[actix_web::test]
async fn bounded_wait_preserves_the_boot_task_for_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let (finish, pending) = tokio::sync::oneshot::channel();
    *state.boot_reconcile_services_handle.lock().await = Some(tokio::spawn(async move {
        let _ = pending.await;
    }));
    assert!(tokio::time::timeout(
        Duration::from_millis(5),
        state.wait_for_boot_reconcile_services()
    )
    .await
    .is_err());
    assert!(state.boot_reconcile_services_handle.lock().await.is_some());
    finish.send(()).unwrap();
    state.shutdown().await;
    assert!(state.boot_reconcile_services_handle.lock().await.is_none());
}

#[actix_web::test]
async fn revoked_nova_publisher_at_mcp_commit_rolls_back_the_bundle_and_journal() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let plugins = state.app_data_dir.join("plugins");
    let source = dir.path().join("fixture");
    tokio::fs::create_dir_all(&source).await.unwrap();
    tokio::fs::write(
        source.join("plugin.json"),
        serde_json::json!({
            "id":"nova", "name":"Nova fixture", "version":"1.0.0",
            "provides":{"mcp_servers":[{
                "id":"nova", "enabled":false,
                "transport":{"type":"stdio", "command":"never-run"}
            }]}
        })
        .to_string(),
    )
    .await
    .unwrap();
    let release = release("nova");
    let installer = ServerPluginInstaller::for_official(state.clone(), &release);
    let policy = release
        .strict_policy(&state.config.read().await.plugin_trust)
        .unwrap();
    let candidate = prepare_plugin_source(PluginSourceInput::LocalDir(source), &plugins, &policy)
        .await
        .unwrap();
    let guard = installer.begin_mutation().await.unwrap();
    let (disposition, _) = release
        .plan(&state, &installer, &guard)
        .await
        .unwrap()
        .unwrap();
    // A settings edit takes the config lock independently of plugin operations.
    // Revoke after the last preflight, before the config transaction.
    {
        let _io = state.config_io_lock.lock().await;
        state
            .config
            .write()
            .await
            .plugin_trust
            .revoke_official_publisher("nova");
    }
    let err = candidate
        .install_official(&installer, disposition, "nova", guard)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("official plugin authorization changed"),
        "{err}"
    );
    assert!(!state
        .config
        .read()
        .await
        .mcp
        .servers
        .iter()
        .any(|s| s.id == "nova"));
    assert!(!plugins.join("nova").exists());
    assert!(InstalledPlugins::load(&plugins.join("installed.json"))
        .await
        .unwrap()
        .get_unique("nova")
        .unwrap()
        .is_none());
    state.shutdown().await;
}
