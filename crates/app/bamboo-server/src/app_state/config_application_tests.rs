use super::*;

#[test]
fn keyword_masking_relative_file_reference_uses_saved_revision_after_reopen() {
    with_application_runtime(async {
        use actix_web::{
            http::{header, StatusCode},
            test, web,
        };
        let (dir, state) = application_state().await;
        let mut section = application_section(&state, SectionId::ModelPolicy);
        let stale = section.data.clone();
        section.data["keyword_masking"] = json!({"entries": [], "presets_v2":{
            "actions":{"path":"mask"}, "folder_names":["Demo Space"]
        }});
        let saved = state
            .put_ordinary_section(SectionId::ModelPolicy, section.revision, section.data)
            .await
            .unwrap();
        assert_ne!(saved.revision, section.revision);
        assert!(state
            .put_ordinary_section(SectionId::ModelPolicy, section.revision, stale)
            .await
            .is_err());

        let check = async |state: AppState| {
            assert_eq!(
                application_section(&state, SectionId::ModelPolicy).revision,
                saved.revision
            );
            let app =
                crate::test_http::app(web::Data::new(state), crate::routes::configure_routes).await;
            let request = |body: Value| {
                test::TestRequest::post()
                    .uri("/api/v1/bamboo/keyword-masking/preview")
                    .peer_addr("127.0.0.1:1234".parse().unwrap())
                    .insert_header((header::HOST, "localhost:9562"))
                    .set_json(body)
                    .to_request()
            };
            let text = "Check @Demo Space/资料/note.md";
            let legacy = test::call_service(&app, request(json!({"text":text}))).await;
            assert_eq!(legacy.status(), StatusCode::CONFLICT);
            let result: Value =
                test::call_and_read_body_json(&app, request(json!({"version":2, "text":text})))
                    .await;
            assert_eq!(result["source"], "published");
            assert_eq!(result["matches_published"], true);
            assert_eq!(result["provider_runtime"]["state"], "applied");
            for field in ["applied_revision", "published_revision"] {
                assert_eq!(result["provider_runtime"][field], saved.revision);
            }
            assert_eq!(result["categories"]["path"]["count"], 1);
            assert_eq!(result["replacements"], 1);
            let masked = result["text"].as_str().unwrap();
            assert!(masked.starts_with("Check @[PATH_") && masked.ends_with("]/资料/note.md"));
            assert!(!result.to_string().contains("Demo Space"));
        };
        check(state).await;
        check(AppState::for_test(dir.path()).await).await;
    });
}

#[test]
fn masking_runtime_tracks_publication_and_never_reports_unapplied_rules() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let status = async || {
            let _io = state.config_io_lock.lock().await;
            let live = state.config.read().await;
            state
                .config_application
                .read()
                .unwrap()
                .masking_runtime(&live)
        };
        let before = status().await;
        assert_eq!(before["state"], "applied");
        let mut policy = application_section(&state, SectionId::ModelPolicy);
        policy.data["keyword_masking"] = json!({"entries":[{"pattern":"synthetic-private-rule"}]});
        let updated = state
            .put_ordinary_section(SectionId::ModelPolicy, policy.revision, policy.data)
            .await
            .unwrap();
        let after = status().await;
        assert_eq!(after["state"], "applied");
        assert_eq!(after["published_revision"], updated.revision);
        assert_eq!(after["applied_revision"], updated.revision);
        assert_ne!(before["applied_revision"], after["applied_revision"]);
        assert!(!after.to_string().contains("synthetic-private-rule"));
        let original = state.config.read().await.clone();
        state.config.write().await.keyword_masking.entries.clear();
        assert_eq!(status().await["state"], "pending");
        state.config.write().await.default_provider_instance = Some("missing-instance".into());
        assert!(state.reload_provider().await.is_err());
        let failed = status().await;
        assert_eq!(failed["state"], "failed");
        assert_eq!(failed["applied_revision"], updated.revision);
        *state.config.write().await = original;
        state.reload_provider().await.unwrap();
        assert_eq!(status().await["state"], "applied");
        state
            .config_application
            .write()
            .unwrap()
            .forget_applied(ConfigConsumer::ProviderRuntime);
        assert_eq!(status().await["state"], "unknown");
    });
}

fn consumer<'a>(report: &'a Value, id: &str) -> &'a Value {
    report["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|consumer| consumer["id"] == id)
        .unwrap()
}

#[test]
fn user_named_instances_servers_and_environment_fields_remain_runtime_inputs() {
    let mut config = Config::default();
    config.provider_instances = serde_json::from_value(
        json!({"team-encrypted": {"provider_type":"openai", "api_key":"old-key"}}),
    )
    .unwrap();
    config.mcp = serde_json::from_value(
        json!({"svc-encrypted": {"command":"true", "env":{"TOKEN_encrypted":"old-value"}}}),
    )
    .unwrap();
    let before_provider = input_digest(ConfigConsumer::ProviderRuntime, &config);
    let before_mcp = input_digest(ConfigConsumer::McpRuntime, &config);
    config
        .provider_instances
        .get_mut("team-encrypted")
        .unwrap()
        .api_key = "new-key".into();
    if let bamboo_mcp::TransportConfig::Stdio(stdio) = &mut config.mcp.servers[0].transport {
        stdio
            .env
            .insert("TOKEN_encrypted".into(), "new-value".into());
    }
    assert!(before_provider != input_digest(ConfigConsumer::ProviderRuntime, &config));
    assert!(before_mcp != input_digest(ConfigConsumer::McpRuntime, &config));
}

#[test]
fn mcp_credential_proof_excludes_topology_but_tracks_referenced_values() {
    let mut config = Config::default();
    let empty_credentials = credential_digest(ConfigConsumer::McpRuntime, &config);
    let empty_inputs = input_digest(ConfigConsumer::McpRuntime, &config);
    config.mcp = serde_json::from_value(json!({
        "stdio": {"command": "true", "enabled": false, "env": {"EMPTY": ""}},
        "http": {"url": "http://127.0.0.1:19879/mcp", "enabled": false,
            "headers": {"X-Optional": ""}}
    }))
    .unwrap();
    assert!(credential_digest(ConfigConsumer::McpRuntime, &config) == empty_credentials);
    assert!(input_digest(ConfigConsumer::McpRuntime, &config) != empty_inputs);

    for server in &mut config.mcp.servers {
        match &mut server.transport {
            bamboo_mcp::TransportConfig::Stdio(stdio) => {
                stdio
                    .env
                    .insert("TOKEN".into(), "stdio-old-sentinel".into());
                stdio
                    .env_credential_refs
                    .insert("TOKEN".into(), "mcp.stdio.token".into());
            }
            bamboo_mcp::TransportConfig::StreamableHttp(http) => {
                http.headers[0].credential_ref = Some("mcp.http.header".into());
                http.headers[0].value = "http-old-sentinel".into();
            }
        }
    }
    assert!(credential_digest(ConfigConsumer::McpRuntime, &config) != empty_credentials);
    for index in 0..config.mcp.servers.len() {
        let before = credential_digest(ConfigConsumer::McpRuntime, &config);
        match &mut config.mcp.servers[index].transport {
            bamboo_mcp::TransportConfig::Stdio(stdio) => {
                stdio
                    .env
                    .insert("TOKEN".into(), "stdio-new-sentinel".into());
            }
            bamboo_mcp::TransportConfig::StreamableHttp(http) => {
                http.headers[0].value = "http-new-sentinel".into();
            }
        }
        assert!(credential_digest(ConfigConsumer::McpRuntime, &config) != before);
    }
}

#[test]
fn legacy_and_uncaptured_consumers_do_not_claim_application() {
    let config = Config::default();
    let state = ConfigApplicationState::default();
    let report =
        serde_json::to_value(state.diagnostics(None, &config, &config, &BTreeSet::new())).unwrap();
    for status in report["consumers"].as_array().unwrap() {
        assert_eq!(status["state"], "unknown");
        assert_eq!(status["applied_dependencies"], Value::Null);
    }
}

#[test]
fn object_order_does_not_change_private_input_comparison() {
    let left = json!({"b": [1, 2], "a": {"x": true, "y": "text"}});
    let right: Value = serde_json::from_str(r#"{"a":{"y":"text","x":true},"b":[1,2]}"#).unwrap();
    let mut left_hash = Sha256::new();
    let mut right_hash = Sha256::new();
    hash_value(&mut left_hash, &left);
    hash_value(&mut right_hash, &right);
    assert_eq!(left_hash.finalize(), right_hash.finalize());
}

thread_local! {
    static APPLICATION_THREAD_KEY: std::cell::RefCell<Option<bamboo_config::encryption::TestKeyGuard>> =
        const { std::cell::RefCell::new(None) };
}

// Exact transactions decrypt in spawn_blocking. Give this test's owned pool
// the same synthetic thread-local key as its async driver, without touching
// process environment or the user's encryption key.
fn with_application_runtime(test: impl std::future::Future<Output = ()>) {
    let _key = bamboo_config::encryption::set_test_encryption_key([0x71; 32]);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(|| {
            APPLICATION_THREAD_KEY.with(|key| {
                *key.borrow_mut() = Some(bamboo_config::encryption::set_test_encryption_key(
                    [0x71; 32],
                ));
            });
        })
        .on_thread_stop(|| {
            APPLICATION_THREAD_KEY.with(|key| {
                key.borrow_mut().take();
            });
        })
        .build()
        .unwrap()
        .block_on(test);
}

async fn application_state() -> (tempfile::TempDir, AppState) {
    application_state_with_core(json!({"provider":"openai"})).await
}

async fn application_state_with_core(document: Value) -> (tempfile::TempDir, AppState) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config.json"),
        serde_json::to_vec(&document).unwrap(),
    )
    .unwrap();
    std::fs::write(dir.path().join("providers.json"), serde_json::to_vec(&json!({"openai": {
        "api_key_encrypted": bamboo_config::encryption::encrypt("application-secret-sentinel").unwrap(),
        "base_url": "http://127.0.0.1:9876/v1", "model": "old-model"
    }})).unwrap()).unwrap();
    let mut state = AppState::for_test(dir.path()).await;
    state.stop_config_watcher_for_test();
    let mcp = application_section(&state, SectionId::Mcp);
    state
        .put_mcp_section(mcp.revision, bamboo_mcp::McpConfig::default())
        .await
        .unwrap();
    (dir, state)
}

fn application_section(state: &AppState, id: SectionId) -> bamboo_config::SectionEnvelope<Value> {
    state
        .config_facade
        .as_ref()
        .unwrap()
        .registry()
        .envelope_value(id)
        .unwrap()
}

async fn application_report(state: &AppState) -> Value {
    let _io = state.config_io_lock.lock().await;
    serde_json::to_value(state.config_application_diagnostics_locked().await).unwrap()
}

#[test]
fn environment_backed_inputs_remain_available_without_hiding_other_missing_credentials() {
    with_application_runtime(async {
        let _provider =
            bamboo_config::test_support::override_runtime_env_var("BAMBOO_PROVIDER", None);
        let _openai = bamboo_config::test_support::override_runtime_env_var(
            "BAMBOO_OPENAI_API_KEY",
            Some("application-environment-secret-sentinel"),
        );
        let _anthropic =
            bamboo_config::test_support::override_runtime_env_var("BAMBOO_ANTHROPIC_API_KEY", None);
        let _gemini =
            bamboo_config::test_support::override_runtime_env_var("BAMBOO_GEMINI_API_KEY", None);

        for stored_proxy in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut document = json!({
                "provider": "openai",
                "default_provider_instance": "env-backed",
                "provider_instances": {"env-backed": {
                    "provider_type": "openai",
                    "base_url": "http://127.0.0.1:9876/v1",
                    "credential_ref": "provider.missing.env-fallback",
                    "api_key_from_env": true
                }}
            });
            if stored_proxy {
                let reference =
                    bamboo_config::CredentialRef::parse("proxy.application.auth").unwrap();
                bamboo_config::CredentialStore::open(dir.path())
                    .replace(
                        reference.clone(),
                        &serde_json::to_string(&bamboo_config::ProxyAuth {
                            username: "application-proxy-user".into(),
                            password: "application-proxy-secret-sentinel".into(),
                        })
                        .unwrap(),
                        bamboo_config::CredentialSource::User,
                        0,
                    )
                    .unwrap();
                document["http_proxy"] = json!("http://127.0.0.1:19877");
                document["proxy_auth_credential_ref"] = json!(reference);
            }
            std::fs::write(
                dir.path().join("config.json"),
                serde_json::to_vec(&document).unwrap(),
            )
            .unwrap();
            let mut state = AppState::for_test(dir.path()).await;
            state.stop_config_watcher_for_test();
            let report = application_report(&state).await;
            let provider = consumer(&report, "provider-runtime");
            assert_eq!(provider["state"], "in_sync");
            assert_eq!(provider["last_apply_error"], Value::Null);
            assert_eq!(
                provider["credential_source"]["status"],
                if stored_proxy {
                    "observed_inputs"
                } else {
                    "not_required"
                }
            );
            let serialized = serde_json::to_string(&report).unwrap();
            assert!(!serialized.contains("application-environment-secret-sentinel"));
            assert!(!serialized.contains("application-proxy-secret-sentinel"));

            if stored_proxy {
                // A sibling credential writer rotates Core's proxy secret.
                // MCP's owned transaction adopts that document but leaves the
                // running proxy inputs unchanged, so it cannot prove a source.
                let store = bamboo_config::CredentialStore::open(dir.path());
                store
                    .replace(
                        bamboo_config::CredentialRef::parse("proxy.application.auth").unwrap(),
                        &serde_json::to_string(&bamboo_config::ProxyAuth {
                            username: "application-proxy-user".into(),
                            password: "application-proxy-rotated-sentinel".into(),
                        })
                        .unwrap(),
                        bamboo_config::CredentialSource::User,
                        store.revision().unwrap(),
                    )
                    .unwrap();
                let candidate = serde_json::from_value(json!({"proof-only": {
                    "command": "true", "enabled": false,
                    "env": {"TOKEN": "application-mcp-secret-sentinel"}
                }}))
                .unwrap();
                state
                    .update_legacy_mcp_config(BTreeSet::new(), move |mcp| {
                        *mcp = candidate;
                        Ok(())
                    })
                    .await
                    .unwrap();
                assert_eq!(
                    state
                        .config
                        .read()
                        .await
                        .proxy_auth
                        .as_ref()
                        .unwrap()
                        .password,
                    "application-proxy-secret-sentinel"
                );
                let adopted = application_report(&state).await;
                let mcp = consumer(&adopted, "mcp-runtime");
                assert_eq!(mcp["credential_source"]["status"], "unknown");
                assert_eq!(mcp["applied_dependencies"]["credentials"], Value::Null);
                assert_eq!(
                    mcp["applied_dependencies"]["mcp"],
                    application_section(&state, SectionId::Mcp).revision
                );
                assert_eq!(
                    adopted["sections"]["credentials"]["revision"],
                    store.revision().unwrap()
                );
                let serialized = serde_json::to_string(&adopted).unwrap();
                for secret in [
                    "application-proxy-secret-sentinel",
                    "application-proxy-rotated-sentinel",
                    "application-mcp-secret-sentinel",
                ] {
                    assert!(!serialized.contains(secret));
                }
            }

            let facade = state.config_facade.as_ref().unwrap();
            let mut providers = application_section(&state, SectionId::Providers);
            providers.data["provider_instances"]["still-missing"] = json!({
                "provider_type": "anthropic",
                "credential_ref": "provider.missing.anthropic",
                "api_key_from_env": true
            });
            facade
                .registry()
                .providers
                .commit(
                    providers.revision,
                    serde_json::from_value(providers.data).unwrap(),
                )
                .unwrap();
            let unavailable = application_report(&state).await;
            assert_eq!(
                consumer(&unavailable, "provider-runtime")["state"],
                "failed"
            );
            assert_eq!(
                consumer(&unavailable, "provider-runtime")["last_apply_error"]["code"],
                "runtime_input_unavailable"
            );
            assert_eq!(
                consumer(&unavailable, "provider-runtime")["applied_dependencies"],
                provider["applied_dependencies"]
            );
        }
    });
}

#[test]
fn actual_provider_and_mcp_publications_preserve_unrelated_receipts() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let before = application_report(&state).await;
        assert_eq!(consumer(&before, "provider-runtime")["state"], "in_sync");
        assert_eq!(consumer(&before, "mcp-runtime")["state"], "in_sync");
        let mut core = application_section(&state, SectionId::Core);
        core.data["server"]["port"] = json!(19876);
        state
            .put_ordinary_section(SectionId::Core, core.revision, core.data)
            .await
            .unwrap();
        let after = application_report(&state).await;
        for id in ["provider-runtime", "mcp-runtime"] {
            assert_eq!(consumer(&after, id)["state"], "in_sync");
            assert_eq!(
                consumer(&after, id)["applied_dependencies"],
                consumer(&before, id)["applied_dependencies"]
            );
            assert_eq!(
                consumer(&after, id)["last_applied_at"],
                consumer(&before, id)["last_applied_at"]
            );
        }
        let rev = application_section(&state, SectionId::Providers).revision;
        state
            .put_provider_settings_with_unbound(rev, false, |_old, candidate| {
                candidate
                    .provider_instances
                    .values_mut()
                    .next()
                    .unwrap()
                    .model = Some("next-model".into());
                candidate.provider_instances.insert(
                    "disabled-peer".into(),
                    serde_json::from_value(json!({"provider_type":"openai", "enabled":false}))
                        .unwrap(),
                );
                Ok((BTreeSet::new(), BTreeSet::new()))
            })
            .await
            .unwrap();
        // Legal receipt metadata may contain the synthetic endpoint's digits.
        // Pin that collision so the disclosure assertion cannot pass by chance.
        let applied_at = chrono::DateTime::parse_from_rfc3339("2026-10-26T02:54:49.987600Z")
            .unwrap()
            .with_timezone(&Utc);
        {
            let mut application = state.config_application.write().unwrap();
            for id in [ConfigConsumer::ProviderRuntime, ConfigConsumer::McpRuntime] {
                application
                    .receipts
                    .get_mut(&id)
                    .unwrap()
                    .applied
                    .as_mut()
                    .unwrap()
                    .applied_at = applied_at;
            }
        }
        let defaults = application_report(&state).await;
        assert_eq!(consumer(&defaults, "provider-runtime")["state"], "in_sync");
        for id in ["provider-runtime", "mcp-runtime"] {
            assert_eq!(
                consumer(&defaults, id)["last_applied_at"],
                json!(applied_at)
            );
        }
        assert_eq!(consumer(&defaults, "connect-manager")["state"], "in_sync");
        for id in [
            "agent-loop-defaults",
            "live-tool-filters",
            "auxiliary-models",
            "notification-sinks",
        ] {
            let reader = consumer(&defaults, id);
            assert_eq!(reader["state"], "ready_for_next_use", "{id}");
            assert!(reader["published_dependencies"].is_object());
            assert_eq!(reader["applied_dependencies"], Value::Null);
            assert_eq!(reader["last_applied_at"], Value::Null);
        }
        for id in [
            "listener",
            "memory-background-cadence",
            "broker-and-cluster",
        ] {
            assert_eq!(consumer(&defaults, id)["state"], "unknown");
            assert_eq!(consumer(&defaults, id)["applied_dependencies"], Value::Null);
        }
        let serialized = serde_json::to_string(&defaults).unwrap();
        assert!(
            serialized.contains("9876"),
            "exercise the timestamp collision"
        );
        // Only port digits can overlap valid diagnostic timestamps. Keep the
        // complete report for every secret, model and private-field check.
        let mut endpoint_report = defaults.clone();
        let clear_timestamp = |value: &mut Value| {
            if !value.is_null() {
                chrono::DateTime::parse_from_rfc3339(value.as_str().unwrap()).unwrap();
                *value = Value::Null;
            }
        };
        assert!(endpoint_report["observed_at"].is_string());
        clear_timestamp(&mut endpoint_report["observed_at"]);
        for consumer in endpoint_report["consumers"].as_array_mut().unwrap() {
            clear_timestamp(&mut consumer["last_applied_at"]);
        }
        let endpoint_serialized = serde_json::to_string(&endpoint_report).unwrap();
        for (fixture_marker, forbidden) in [
            ("provider-secret", "application-secret-sentinel"),
            ("previous-model", "old-model"),
            ("updated-model", "next-model"),
            ("credential-reference-field", "credential_ref"),
            ("private-digest-field", "digest"),
            ("provider-endpoint-port", "9876"),
        ] {
            let scanned = if fixture_marker == "provider-endpoint-port" {
                &endpoint_serialized
            } else {
                &serialized
            };
            assert!(
                !scanned.contains(forbidden),
                "application diagnostics contain forbidden fixture marker: {fixture_marker}"
            );
        }
    });
}

#[test]
fn credential_free_mcp_topology_preserves_proxy_proof_without_claiming_rotation() {
    with_application_runtime(async {
        for typed in [true, false] {
            let (dir, state) = application_state_with_core(json!({
                "provider": "openai", "http_proxy": "http://127.0.0.1:19877",
                "proxy_auth": {"username": "proxy-user", "password": "topology-proxy-original-sentinel"}
            }))
            .await;
            let store = bamboo_config::CredentialStore::open(dir.path());
            let credentials = store.revision().unwrap();
            let provider_before =
                consumer(&application_report(&state).await, "provider-runtime").clone();
            let stdio = json!({"credential-free-stdio": {"command": "true", "enabled": false}});
            // An empty, unreferenced header is metadata, not a credential input.
            let http = json!({"credential-free-http": {
                "url": "http://127.0.0.1:19879/mcp", "enabled": false,
                "headers": {"X-Optional": ""}
            }});
            for document in [stdio.clone(), json!({}), http, json!({})] {
                let candidate: bamboo_mcp::McpConfig = serde_json::from_value(document).unwrap();
                let expected = serde_json::to_value(&candidate).unwrap();
                let previous = application_section(&state, SectionId::Mcp).revision;
                if typed {
                    state.put_mcp_section(previous, candidate).await.unwrap();
                } else {
                    state
                        .update_legacy_mcp_config(BTreeSet::new(), move |mcp| {
                            *mcp = candidate;
                            Ok(())
                        })
                        .await
                        .unwrap();
                }
                let revision = application_section(&state, SectionId::Mcp).revision;
                assert!(revision > previous);
                assert_eq!(
                    serde_json::to_value(&state.config.read().await.mcp).unwrap(),
                    expected
                );
                assert_eq!(store.revision().unwrap(), credentials);
                let report = application_report(&state).await;
                let mcp = consumer(&report, "mcp-runtime");
                assert_eq!(mcp["state"], "in_sync");
                assert_eq!(mcp["credential_source"]["status"], "observed_inputs");
                assert_eq!(mcp["credential_source"]["revision"], credentials);
                assert_eq!(mcp["applied_dependencies"]["mcp"], revision);
                assert_eq!(mcp["applied_dependencies"]["credentials"], credentials);
                assert_eq!(mcp["last_apply_error"], Value::Null);
                assert_eq!(consumer(&report, "provider-runtime"), &provider_before);
                assert_eq!(
                    consumer(&application_report(&state).await, "mcp-runtime"),
                    mcp
                );
                assert!(!serde_json::to_string(&report)
                    .unwrap()
                    .contains("topology-proxy-original-sentinel"));
            }

            // Observe a sibling writer's new credential document without
            // replacing the already-running Core proxy inputs.
            let reference = state
                .config
                .read()
                .await
                .proxy_auth_credential_ref
                .clone()
                .unwrap();
            store.replace(reference,
                &json!({"username": "proxy-user", "password": "topology-proxy-rotated-sentinel"}).to_string(),
                bamboo_config::CredentialSource::User, credentials).unwrap();
            state
                .config_facade
                .as_ref()
                .unwrap()
                .registry()
                .credentials
                .reload()
                .unwrap();
            let candidate = serde_json::from_value(stdio).unwrap();
            if typed {
                state
                    .put_mcp_section(
                        application_section(&state, SectionId::Mcp).revision,
                        candidate,
                    )
                    .await
                    .unwrap();
            } else {
                state
                    .update_legacy_mcp_config(BTreeSet::new(), move |mcp| {
                        *mcp = candidate;
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            assert_eq!(
                state
                    .config
                    .read()
                    .await
                    .proxy_auth
                    .as_ref()
                    .unwrap()
                    .password,
                "topology-proxy-original-sentinel"
            );
            let report = application_report(&state).await;
            let mcp = consumer(&report, "mcp-runtime");
            assert_eq!(mcp["state"], "unknown");
            assert_eq!(mcp["credential_source"]["status"], "unknown");
            assert_eq!(mcp["applied_dependencies"]["credentials"], Value::Null);
            assert_eq!(
                mcp["applied_dependencies"]["mcp"],
                application_section(&state, SectionId::Mcp).revision
            );
            assert_eq!(
                report["sections"]["credentials"]["revision"],
                store.revision().unwrap()
            );
            assert_eq!(
                consumer(&application_report(&state).await, "mcp-runtime"),
                mcp
            );
            let serialized = serde_json::to_string(&report).unwrap();
            for secret in [
                "topology-proxy-original-sentinel",
                "topology-proxy-rotated-sentinel",
            ] {
                assert!(!serialized.contains(secret));
            }
        }
    });
}

#[test]
fn mcp_reset_binds_committed_credentials_without_claiming_rotated_core_proxy() {
    with_application_runtime(async {
        for rotate_proxy in [false, true] {
            let (dir, state) = application_state_with_core(json!({
                "provider": "openai", "http_proxy": "http://127.0.0.1:19877",
                "proxy_auth": {"username": "proxy-user", "password": "reset-proxy-original-sentinel"}
            }))
            .await;
            let candidate = serde_json::from_value(json!({"reset-proof": {
                "command": "true", "enabled": false,
                "env": {"TOKEN": "reset-mcp-secret-sentinel"}
            }}))
            .unwrap();
            state
                .update_legacy_mcp_config(BTreeSet::new(), move |mcp| {
                    *mcp = candidate;
                    Ok(())
                })
                .await
                .unwrap();
            let before = application_report(&state).await;
            assert_eq!(consumer(&before, "mcp-runtime")["state"], "in_sync");
            assert!(!state.config.read().await.mcp.servers.is_empty());

            let store = bamboo_config::CredentialStore::open(dir.path());
            if rotate_proxy {
                let reference = state
                    .config
                    .read()
                    .await
                    .proxy_auth_credential_ref
                    .clone()
                    .unwrap();
                store
                    .replace(
                        reference,
                        &json!({"username": "proxy-user", "password": "reset-proxy-rotated-sentinel"})
                            .to_string(),
                        bamboo_config::CredentialSource::User,
                        store.revision().unwrap(),
                    )
                    .unwrap();
            }

            let revision = state
                .reset_mcp_section(application_section(&state, SectionId::Mcp).revision)
                .await
                .unwrap();
            assert!(state.config.read().await.mcp.servers.is_empty());
            assert!(state.mcp_manager.list_servers().is_empty());
            assert!(state.mcp_manager.tool_index().all_aliases().is_empty());
            assert_eq!(
                state
                    .config
                    .read()
                    .await
                    .proxy_auth
                    .as_ref()
                    .unwrap()
                    .password,
                "reset-proxy-original-sentinel"
            );
            let reset = application_report(&state).await;
            let mcp = consumer(&reset, "mcp-runtime");
            assert_eq!(mcp["applied_dependencies"]["mcp"], revision);
            assert_eq!(mcp["last_apply_error"], Value::Null);
            if rotate_proxy {
                assert_eq!(mcp["state"], "unknown");
                assert_eq!(mcp["credential_source"]["status"], "unknown");
                assert_eq!(mcp["applied_dependencies"]["credentials"], Value::Null);
            } else {
                assert_eq!(mcp["state"], "in_sync");
                assert_eq!(mcp["credential_source"]["status"], "observed_inputs");
                assert_eq!(
                    mcp["credential_source"]["revision"],
                    store.revision().unwrap()
                );
                assert_eq!(
                    mcp["applied_dependencies"]["credentials"],
                    reset["sections"]["credentials"]["revision"]
                );
            }
            let repeated = application_report(&state).await;
            assert_eq!(consumer(&repeated, "mcp-runtime"), mcp);
            for secret in [
                "reset-proxy-original-sentinel",
                "reset-proxy-rotated-sentinel",
                "reset-mcp-secret-sentinel",
            ] {
                assert!(!serde_json::to_string(&repeated).unwrap().contains(secret));
            }
        }
    });
}

#[test]
fn actual_typed_provider_failure_keeps_receipt_and_repair_converges() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let before = application_report(&state).await;
        let rev = application_section(&state, SectionId::Providers).revision;
        assert!(state
            .put_provider_settings_with_unbound(rev, false, |_old, candidate| {
                candidate.provider = "unavailable-provider".into();
                candidate.default_provider_instance = Some("unavailable-instance".into());
                Ok((BTreeSet::new(), BTreeSet::new()))
            })
            .await
            .is_err());
        let failed = application_report(&state).await;
        let provider = consumer(&failed, "provider-runtime");
        assert_eq!(
            provider["applied_dependencies"],
            consumer(&before, "provider-runtime")["applied_dependencies"]
        );
        // The rejected attempt did not change desired storage or its active runtime.
        assert_eq!(provider["state"], "in_sync");
        assert_eq!(
            provider["last_apply_error"]["code"],
            "provider_initialization_failed"
        );
        let mut core = application_section(&state, SectionId::Core);
        core.data["server"]["port"] = json!(19878);
        state
            .put_ordinary_section(SectionId::Core, core.revision, core.data)
            .await
            .unwrap();
        assert_eq!(
            consumer(&application_report(&state).await, "provider-runtime")["last_apply_error"]
                ["code"],
            "provider_initialization_failed"
        );
        let revision = state
            .put_provider_settings_with_unbound(rev, false, |_old, candidate| {
                candidate
                    .provider_instances
                    .values_mut()
                    .next()
                    .unwrap()
                    .model = Some("repaired-model".into());
                Ok((BTreeSet::new(), BTreeSet::new()))
            })
            .await
            .unwrap();
        let repaired = application_report(&state).await;
        assert_eq!(consumer(&repaired, "provider-runtime")["state"], "in_sync");
        assert_eq!(
            consumer(&repaired, "provider-runtime")["last_apply_error"],
            Value::Null
        );
        assert_eq!(
            consumer(&repaired, "provider-runtime")["applied_dependencies"]["providers"],
            revision
        );
        assert_eq!(
            consumer(&repaired, "mcp-runtime")["applied_dependencies"],
            consumer(&before, "mcp-runtime")["applied_dependencies"]
        );
    });
}

#[test]
fn provider_owned_publication_cannot_attribute_old_core_proxy_to_new_credentials() {
    with_application_runtime(async {
        let (dir, state) = application_state_with_core(json!({
            "provider": "openai", "http_proxy": "http://127.0.0.1:19877",
            "proxy_auth": {"username": "proxy-user", "password": "proxy-original-sentinel"}
        }))
        .await;
        let store = bamboo_config::CredentialStore::open(dir.path());
        let before = application_report(&state).await;
        let old_revision = store.revision().unwrap();
        assert_eq!(
            consumer(&before, "provider-runtime")["credential_source"]["revision"],
            old_revision
        );
        let reference = state
            .config
            .read()
            .await
            .proxy_auth_credential_ref
            .clone()
            .unwrap();
        store
            .replace(
                reference,
                &json!({"username":"proxy-user", "password":"proxy-rotated-sentinel"}).to_string(),
                bamboo_config::CredentialSource::User,
                old_revision,
            )
            .unwrap();
        assert!(store.revision().unwrap() > old_revision);
        let observed = application_report(&state).await;
        assert_eq!(
            consumer(&observed, "provider-runtime")["applied_dependencies"],
            consumer(&before, "provider-runtime")["applied_dependencies"]
        );

        // Provider owns only its metadata/keys. Adopting the rotated credential
        // document cannot update or prove the running sibling Core proxy.
        let revision = state
            .put_provider_settings_with_unbound(
                application_section(&state, SectionId::Providers).revision,
                false,
                |_old, candidate| {
                    candidate
                        .provider_instances
                        .values_mut()
                        .next()
                        .unwrap()
                        .model = Some("rotated-provider-model".into());
                    Ok((BTreeSet::new(), BTreeSet::new()))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            state
                .config
                .read()
                .await
                .proxy_auth
                .as_ref()
                .unwrap()
                .password,
            "proxy-original-sentinel"
        );
        let adopted = application_report(&state).await;
        let provider = consumer(&adopted, "provider-runtime");
        assert_eq!(
            adopted["sections"]["credentials"]["revision"],
            store.revision().unwrap()
        );
        assert_eq!(provider["applied_dependencies"]["providers"], revision);
        assert_eq!(provider["credential_source"]["status"], "unknown");
        assert_eq!(provider["applied_dependencies"]["credentials"], Value::Null);
        let repeated = application_report(&state).await;
        assert_eq!(
            consumer(&repeated, "provider-runtime")["applied_dependencies"],
            provider["applied_dependencies"]
        );
        assert_eq!(
            consumer(&repeated, "provider-runtime")["credential_source"]["status"],
            "unknown"
        );
        for secret in [
            "proxy-original-sentinel",
            "proxy-rotated-sentinel",
            "application-secret-sentinel",
        ] {
            assert!(!serde_json::to_string(&repeated).unwrap().contains(secret));
        }
    });
}

#[test]
fn actual_direct_provider_reload_failure_retains_receipt_and_reports_error() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let before = application_report(&state).await;
        let original = state.config.read().await.clone();
        state.config.write().await.default_provider_instance =
            Some("unavailable-default-instance".into());
        assert!(state.reload_provider().await.is_err());
        let failed = application_report(&state).await;
        let provider = consumer(&failed, "provider-runtime");
        assert_eq!(
            provider["applied_dependencies"],
            consumer(&before, "provider-runtime")["applied_dependencies"]
        );
        assert_eq!(
            provider["last_applied_at"],
            consumer(&before, "provider-runtime")["last_applied_at"]
        );
        assert_eq!(
            provider["last_apply_error"]["code"],
            "provider_initialization_failed"
        );
        *state.config.write().await = original;
        state.reload_provider().await.unwrap();
        let repaired = application_report(&state).await;
        assert_eq!(consumer(&repaired, "provider-runtime")["state"], "in_sync");
        assert_eq!(
            consumer(&repaired, "provider-runtime")["last_apply_error"],
            Value::Null
        );
    });
}

#[test]
fn actual_dependent_publication_retains_unapplied_policy_source() {
    with_application_runtime(async {
        let (dir, state) = application_state().await;
        let before = application_report(&state).await;
        let policy = application_section(&state, SectionId::ModelPolicy);
        let mut document: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("model-policy.json")).unwrap())
                .unwrap();
        document["keyword_masking"] =
            json!({"entries":[{"pattern":"secret-pattern", "match_type":"exact", "enabled":true}]});
        std::fs::write(
            dir.path().join("model-policy.json"),
            serde_json::to_vec(&document).unwrap(),
        )
        .unwrap();
        state
            .config_facade
            .as_ref()
            .unwrap()
            .registry()
            .reload_if_changed(SectionId::ModelPolicy)
            .unwrap();
        let mut core = application_section(&state, SectionId::Core);
        core.data["http_proxy"] = json!("http://127.0.0.1:19877");
        let core = state
            .put_ordinary_section(SectionId::Core, core.revision, core.data)
            .await
            .unwrap();
        let staged = application_report(&state).await;
        let provider = consumer(&staged, "provider-runtime");
        assert_eq!(provider["applied_dependencies"]["core"], core.revision);
        assert_eq!(
            provider["applied_dependencies"]["model-policy"],
            policy.revision
        );
        assert_ne!(
            provider["desired_dependencies"]["model-policy"],
            policy.revision
        );
        assert_eq!(provider["state"], "pending_apply");
        // Publishing the remaining policy adopts its own revision and the live Core.
        let policy = application_section(&state, SectionId::ModelPolicy);
        state
            .put_ordinary_section(SectionId::ModelPolicy, policy.revision, policy.data)
            .await
            .unwrap();
        let repaired = application_report(&state).await;
        assert_eq!(consumer(&repaired, "provider-runtime")["state"], "in_sync");
        assert_eq!(
            consumer(&repaired, "provider-runtime")["applied_dependencies"]["core"],
            core.revision
        );
        assert_ne!(
            consumer(&repaired, "provider-runtime")["applied_dependencies"],
            consumer(&before, "provider-runtime")["applied_dependencies"]
        );
    });
}

#[test]
fn safe_observed_receipts_exclude_digests_and_credential_bindings() {
    let mut state = ConfigApplicationState::default();
    state.receipts.insert(
        ConfigConsumer::ProviderRuntime,
        ConsumerReceipt {
            applied: Some(AppliedReceipt {
                revisions: BTreeMap::from([(SectionId::Providers, 7)]),
                digest: InputDigest([123; 32]),
                applied_at: Utc::now(),
                credentials: CredentialBinding::Observed(987654321),
            }),
            last_error: Some(ConfigApplyError::ProviderInitializationFailed),
            failed_section: Some(SectionId::Providers),
        },
    );
    let report = state.safe_observed_receipts();
    let text = report.to_string();
    assert!(!text.contains("987654321"));
    assert!(!text.contains("digest"));
    assert!(!text.contains("credentials"));
    assert_eq!(report["desired_vs_applied"], "not_evaluated");
    let provider = report["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["consumer"] == "provider-runtime")
        .unwrap();
    assert_eq!(provider["receipt_status"], "recorded");
    assert_eq!(provider["applied_revisions"]["providers"], 7);
    assert_eq!(
        provider["last_error_code"],
        "provider_initialization_failed"
    );
    assert_eq!(report, state.safe_observed_receipts());
}

#[test]
fn changed_connect_platform_requires_restart_while_defaults_are_ready_for_the_next_run() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        use actix_web::{test, web};
        let state = web::Data::new(state);
        let app = crate::test_http::app(state.clone(), crate::routes::configure_routes).await;
        let request = || {
            test::TestRequest::get()
                .uri("/api/v1/bamboo/config/live-health")
                .peer_addr("127.0.0.1:54321".parse().unwrap())
                .to_request()
        };
        let before: Value = test::call_and_read_body_json(&app, request()).await;
        let mut connect = application_section(&state, SectionId::Connect);
        connect.data["platforms"] = json!([{"type":"telegram"}]);
        let saved = state
            .put_ordinary_section(SectionId::Connect, connect.revision, connect.data)
            .await
            .expect("commit the changed Connect startup configuration");
        let after: Value = test::call_and_read_body_json(&app, request()).await;
        let boot = consumer(&before["application"], "connect-manager");
        let pending = consumer(&after["application"], "connect-manager");
        let defaults = consumer(&after["application"], "agent-loop-defaults");
        assert_eq!(
            (&boot["state"], &pending["state"], &defaults["state"]),
            (
                &json!("in_sync"),
                &json!("pending_restart"),
                &json!("ready_for_next_use")
            ),
            "observed states before and after a committed platform change at revision {}",
            saved.revision
        );
        assert_eq!(
            pending["applied_dependencies"],
            boot["applied_dependencies"]
        );
        assert_ne!(
            pending["desired_dependencies"],
            boot["applied_dependencies"]
        );
        assert!(defaults["published_dependencies"].is_object());
        assert_eq!(defaults["applied_dependencies"], Value::Null);
    });
}

#[test]
fn next_run_waits_for_live_config_publication_without_recording_a_run() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let _io = state.config_io_lock.lock().await;
        let facade = state.config_facade.as_ref().unwrap();
        let mut core = application_section(&state, SectionId::Core);
        core.data["run_budget"]["max_total_tokens"] = json!(314_159);
        facade
            .registry()
            .core
            .commit(core.revision, serde_json::from_value(core.data).unwrap())
            .expect("commit the next run budget while live publication is held");
        assert_ne!(
            state.config.read().await.run_budget.max_total_tokens,
            Some(314_159)
        );
        let report =
            serde_json::to_value(state.config_application_diagnostics_locked().await).unwrap();
        let next = consumer(&report, "agent-loop-defaults");
        assert_eq!(next["state"], "pending_apply");
        assert_eq!(
            next["desired_dependencies"]["core"],
            json!(core.revision + 1)
        );
        assert_eq!(next["published_dependencies"], Value::Null);
        assert_eq!(next["applied_dependencies"], Value::Null);
        assert_eq!(next["last_applied_at"], Value::Null);
        assert_eq!(
            consumer(&report, "live-tool-filters")["state"],
            "ready_for_next_use"
        );
        assert_eq!(consumer(&report, "connect-manager")["state"], "in_sync");
        drop(_io);

        // Publish the same budget through a real Core write. The unrelated port
        // lets the normal transaction advance the section's revision as well.
        let mut next = application_section(&state, SectionId::Core);
        next.data["server"]["port"] = json!(19877);
        let published = state
            .put_ordinary_section(SectionId::Core, next.revision, next.data)
            .await
            .unwrap();
        assert_eq!(
            state.config.read().await.run_budget.max_total_tokens,
            Some(314_159)
        );
        let report = application_report(&state).await;
        let next = consumer(&report, "agent-loop-defaults");
        assert_eq!(next["state"], "ready_for_next_use");
        assert_eq!(
            next["published_dependencies"]["core"],
            json!(published.revision)
        );
        assert_eq!(next["applied_dependencies"], Value::Null);
        assert_eq!(next["last_applied_at"], Value::Null);
    });
}

#[test]
fn connect_startup_projection_tracks_project_assignment_and_excludes_storage_entry_ids() {
    let mut config = Config::default();
    config
        .connect
        .platforms
        .push(serde_json::from_value(json!({"type":"telegram"})).unwrap());
    config.connect.platforms[0].token = Some("fixture-token".into());
    let original = input_digest(ConfigConsumer::ConnectManager, &config);
    assert!(original.is_some());
    config.connect.platforms[0].id = Some("fixture-entry-id".into());
    config.connect.platforms[0].app_id = Some("unused-for-telegram".into());
    assert!(input_digest(ConfigConsumer::ConnectManager, &config) == original);
    let mut duplicate = config.connect.platforms[0].clone();
    duplicate.project_id = Some(bamboo_domain::ProjectId::new());
    config.connect.platforms.push(duplicate);
    assert!(input_digest(ConfigConsumer::ConnectManager, &config) == original);
    config.connect.platforms[0].project_id = Some(bamboo_domain::ProjectId::new());
    assert!(input_digest(ConfigConsumer::ConnectManager, &config) != original);
}

#[test]
fn unavailable_credentials_only_affect_readers_with_credential_inputs() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let config = state.config.read().await.clone();
        let application = state.config_application.read().unwrap();
        let report = |value: &Config| {
            serde_json::to_value(application.diagnostics(
                state.config_facade.as_deref(),
                value,
                value,
                &BTreeSet::from([
                    SectionId::Core,
                    SectionId::Providers,
                    SectionId::Connect,
                    SectionId::Notifications,
                ]),
            ))
            .unwrap()
        };
        let ordinary = report(&config);
        assert_eq!(consumer(&ordinary, "connect-manager")["state"], "in_sync");
        for id in [
            "agent-loop-defaults",
            "auxiliary-models",
            "live-tool-filters",
            "notification-sinks",
        ] {
            assert_eq!(
                consumer(&ordinary, id)["state"],
                "ready_for_next_use",
                "{id}"
            );
        }
        let mut protected = config;
        protected.notifications.ntfy.enabled = true;
        protected.notifications.ntfy.configured = true;
        assert_eq!(
            consumer(&report(&protected), "notification-sinks")["state"],
            "failed"
        );
    });
}

#[test]
fn next_round_waits_for_the_committed_provider_model_list_to_reach_live_config() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let provider = state
            .config
            .read()
            .await
            .effective_default_provider()
            .to_owned();
        let revision = application_section(&state, SectionId::Providers).revision;
        let route = provider.clone();
        state
            .put_provider_settings_with_unbound(revision, false, move |_, config| {
                config.features.provider_model_ref = true;
                config.defaults = Some(
                    serde_json::from_value(json!({
                        "chat":{"provider":route,"model":"old-model"},
                        "fast":{"provider":route,"model":"old-model"}
                    }))
                    .unwrap(),
                );
                config
                    .provider_instances
                    .get_mut(&route)
                    .unwrap()
                    .extra
                    .insert(
                        bamboo_config::RUNTIME_MODELS_CONFIG_KEY.into(),
                        json!(["old-model", "other-model"]),
                    );
                Ok((BTreeSet::new(), BTreeSet::new()))
            })
            .await
            .unwrap();

        let _io = state.config_io_lock.lock().await;
        let facade = state.config_facade.as_ref().unwrap();
        let mut providers = application_section(&state, SectionId::Providers);
        // Keep the assigned chat and fast model valid while removing a selectable alternative.
        providers.data["provider_instances"][&provider]["runtime_models"] = json!(["old-model"]);
        facade
            .registry()
            .providers
            .commit(
                providers.revision,
                serde_json::from_value(providers.data).unwrap(),
            )
            .unwrap();
        let live = state.config.read().await;
        let desired = facade.effective_config();
        assert!(
            bamboo_config::explicit_runtime_models(&live.provider_instances[&provider])
                .unwrap()
                .unwrap()
                .contains(&"other-model".to_owned())
        );
        assert!(
            !bamboo_config::explicit_runtime_models(&desired.provider_instances[&provider])
                .unwrap()
                .unwrap()
                .contains(&"other-model".to_owned())
        );
        drop(live);
        let report =
            serde_json::to_value(state.config_application_diagnostics_locked().await).unwrap();
        let models = consumer(&report, "auxiliary-models");
        assert_eq!(
            models["state"], "pending_apply",
            "the next round still sees the previous model list"
        );
        assert_eq!(models["published_dependencies"], Value::Null);
        assert_eq!(models["applied_dependencies"], Value::Null);
    });
}

#[test]
fn model_readiness_tracks_legacy_fast_selection_and_enabled_accounts() {
    let mut settings = json!({
        "provider": "openai",
        "providers": {"openai": {"model": "chat"}, "anthropic": {"model": "peer", "fast_model": "fast-a"}},
        "provider_instances": {"team": {"provider_type": "openai", "model": "team-model", "enabled": true}}
    });
    let digest = |settings: &Value| {
        let config: Config = serde_json::from_value(settings.clone()).unwrap();
        input_digest(ConfigConsumer::AuxiliaryModels, &config)
    };
    let initial = digest(&settings);
    settings["providers"]["anthropic"]["fast_model"] = json!("fast-b");
    assert!(digest(&settings) != initial);
    let changed = digest(&settings);
    settings["provider_instances"]["team"]["label"] = json!("display name");
    assert!(digest(&settings) == changed);
    settings["provider_instances"]["team"]["enabled"] = json!(false);
    assert!(digest(&settings) != changed);
}

#[test]
fn next_round_requires_publication_of_the_account_local_vision_model() {
    with_application_runtime(async {
        let (_dir, state) = application_state().await;
        let provider = state
            .config
            .read()
            .await
            .effective_default_provider()
            .to_owned();
        let revision = application_section(&state, SectionId::Providers).revision;
        let id = provider.clone();
        state
            .put_provider_settings_with_unbound(revision, false, move |_, config| {
                config.defaults = Some(
                    serde_json::from_value(json!({
                        "chat":{"provider":id, "model":"chat-model"}
                    }))
                    .unwrap(),
                );
                let instance = config.provider_instances.get_mut(&id).unwrap();
                instance.model = Some("chat-model".into());
                instance.vision_model = Some("gpt-4o".into());
                instance.extra.insert(
                    bamboo_config::RUNTIME_MODELS_CONFIG_KEY.into(),
                    json!(["chat-model", "gpt-4o", "gpt-4.1"]),
                );
                Ok((BTreeSet::new(), BTreeSet::new()))
            })
            .await
            .unwrap();

        let guard = state.config_io_lock.lock().await;
        let facade = state.config_facade.as_ref().unwrap();
        let mut saved = application_section(&state, SectionId::Providers);
        saved.data["provider_instances"][&provider]["vision_model"] = json!("gpt-4.1");
        facade
            .registry()
            .providers
            .commit(saved.revision, serde_json::from_value(saved.data).unwrap())
            .unwrap();
        assert_eq!(
            state.config.read().await.provider_instances[&provider]
                .vision_model
                .as_deref(),
            Some("gpt-4o")
        );
        assert_eq!(
            facade.effective_config().provider_instances[&provider]
                .vision_model
                .as_deref(),
            Some("gpt-4.1")
        );
        let report =
            serde_json::to_value(state.config_application_diagnostics_locked().await).unwrap();
        let reader = consumer(&report, "auxiliary-models");
        assert_eq!(
            reader["state"], "pending_apply",
            "a new Vision selector is still waiting for publication"
        );
        assert_eq!(reader["published_dependencies"], Value::Null);
        assert_eq!(reader["applied_dependencies"], Value::Null);
        let committed_revision = application_section(&state, SectionId::Providers).revision;
        drop(guard);

        state.reload_config_and_runtime().await.unwrap();
        assert_eq!(
            state.config.read().await.provider_instances[&provider]
                .vision_model
                .as_deref(),
            Some("gpt-4.1")
        );
        let report = application_report(&state).await;
        let reader = consumer(&report, "auxiliary-models");
        assert_eq!(reader["state"], "ready_for_next_use");
        assert_eq!(
            reader["published_dependencies"]["providers"],
            committed_revision
        );
        assert_eq!(reader["applied_dependencies"], Value::Null);
        assert_eq!(reader["last_applied_at"], Value::Null);
    });
}

#[test]
fn vision_readiness_uses_the_legacy_account_until_a_global_role_is_selected() {
    let mut settings = json!({
        "provider":"openai",
        "providers":{"openai":{"model":"chat-model","vision_model":"gpt-4o","reasoning_effort":"low"}}
    });
    let digest = |json: &Value| {
        let config: Config = serde_json::from_value(json.clone()).unwrap();
        input_digest(ConfigConsumer::AuxiliaryModels, &config)
    };
    let first = digest(&settings);
    settings["providers"]["openai"]["vision_model"] = json!("gpt-4.1");
    assert!(digest(&settings) != first);
    let selected = digest(&settings);
    settings["providers"]["openai"]["reasoning_effort"] = json!("high");
    assert!(digest(&settings) != selected);
    settings["defaults"] = json!({
        "chat":{"provider":"openai","model":"chat-model"},
        "vision":{"provider":"openai","model":"gpt-4o"}
    });
    let global = digest(&settings);
    settings["providers"]["openai"]["vision_model"] = json!("other");
    settings["providers"]["openai"]["reasoning_effort"] = json!("low");
    assert!(digest(&settings) == global);
}
