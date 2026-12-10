use std::collections::{BTreeMap, HashMap};

use serde_json::json;

use bamboo_config::{OpenAIConfig, ProviderConfigs};
use bamboo_llm::Config;
use bamboo_mcp::{McpServerConfig, StdioConfig, TransportConfig};

macro_rules! test_config {
    (@assign $config:ident, providers, $value:expr) => { *$config.providers_mut() = $value; };
    (@assign $config:ident, memory, $value:expr) => { *$config.memory_mut() = $value; };
    (@assign $config:ident, subagents, $value:expr) => { *$config.subagents_mut() = $value; };
    (@assign $config:ident, $field:ident, $value:expr) => { $config.$field = $value; };
    ($($field:ident: $value:expr),* $(,)?) => {{
        let mut config = Config::default();
        $(test_config!(@assign config, $field, $value);)*
        config
    }};
}

use super::{redact_config_for_api, redact_providers_for_api};

fn config_with_openai_key() -> Config {
    test_config! {
        providers: ProviderConfigs {
            openai: Some(OpenAIConfig {
                api_key: "fixture-runtime-key".to_string(),
                api_key_from_env: false,
                api_key_encrypted: Some("enc-key".to_string()),
                credential_ref: None,
                base_url: None,
                model: None,
                fast_model: None,
                vision_model: None,
                reasoning_effort: None,
                responses_only_models: vec![],
                request_overrides: None,
                extra: BTreeMap::new(),
            }),
            ..ProviderConfigs::default()
        },
    }
}

#[test]
fn redact_config_masks_configured_provider_and_removes_proxy_encrypted_keys() {
    let config = config_with_openai_key();
    let input = json!({
        "proxy_auth_encrypted": "encrypted",
        "http_proxy_auth_encrypted": "legacy-http",
        "https_proxy_auth_encrypted": "legacy-https",
        "providers": {
            "openai": {
                "api_key": "sk-test",
                "api_key_encrypted": "enc-key"
            }
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert!(redacted.get("proxy_auth_encrypted").is_none());
    assert!(redacted.get("http_proxy_auth_encrypted").is_none());
    assert!(redacted.get("https_proxy_auth_encrypted").is_none());
    assert_eq!(redacted["providers"]["openai"]["api_key"], "****...****");
    assert!(redacted["providers"]["openai"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("api_key_encrypted")));
}

#[test]
fn redact_config_removes_all_cluster_fabric_secret_representations() {
    let config = Config::default();
    let input = json!({
        "cluster_fabric": {
            "credential_refs": {
                "password-node": {
                    "password_credential_ref": "cluster.password-node.password",
                    "password_configured": true
                },
                "key-node": {
                    "private_key_credential_ref": "cluster.key-node.private_key",
                    "private_key_configured": true,
                    "passphrase_credential_ref": "cluster.key-node.passphrase",
                    "passphrase_configured": true
                }
            },
            "nodes": [
                {
                    "id": "password-node",
                    "placement": {
                        "type": "ssh",
                        "auth": {
                            "type": "password",
                            "password": "plain-password",
                            "password_encrypted": "encrypted-password"
                        }
                    }
                },
                {
                    "id": "key-node",
                    "placement": {
                        "type": "ssh",
                        "auth": {
                            "type": "private_key",
                            "private_key": "plain-private-key",
                            "private_key_encrypted": "encrypted-private-key",
                            "passphrase": "plain-passphrase",
                            "passphrase_encrypted": "encrypted-passphrase"
                        }
                    }
                }
            ]
        }
    });

    let redacted = redact_config_for_api(input, &config);
    assert!(
        redacted["cluster_fabric"].get("credential_refs").is_none(),
        "legacy root responses must not expose cluster credential references"
    );
    let nodes = redacted["cluster_fabric"]["nodes"]
        .as_array()
        .expect("cluster nodes should remain visible");

    for node in nodes {
        let auth = node["placement"]["auth"]
            .as_object()
            .expect("safe auth metadata should remain visible");
        for field in [
            "password",
            "password_encrypted",
            "private_key",
            "private_key_encrypted",
            "passphrase",
            "passphrase_encrypted",
        ] {
            assert!(!auth.contains_key(field), "{field} must not be returned");
        }
    }

    let serialized = serde_json::to_string(&redacted).expect("redacted config should serialize");
    for forbidden in [
        "plain-password",
        "encrypted-password",
        "plain-private-key",
        "encrypted-private-key",
        "plain-passphrase",
        "encrypted-passphrase",
        "cluster.password-node.password",
        "cluster.key-node.private_key",
        "cluster.key-node.passphrase",
        "****...****",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "redacted config leaked {forbidden}"
        );
    }
}

#[test]
fn redact_config_removes_all_access_control_verifiers_but_keeps_safe_device_metadata() {
    let config = Config::default();
    let input = json!({
        "access_control": {
            "password_enabled": true,
            "password_hash": "password-verifier",
            "password_salt": "password-salt",
            "updated_at": "2026-07-21T00:00:00Z",
            "devices": [
                {
                    "device_id": "bamboo_first",
                    "label": "Phone",
                    "token_hash": "first-device-verifier",
                    "token_salt": "first-device-salt",
                    "created_at": "2026-07-20T00:00:00Z",
                    "last_used_at": "2026-07-21T00:00:00Z",
                    "revoked": false
                },
                {
                    "device_id": "bamboo_second",
                    "label": "Laptop",
                    "token_hash": "second-device-verifier",
                    "token_salt": "second-device-salt",
                    "created_at": "2026-07-19T00:00:00Z",
                    "revoked": true
                }
            ]
        }
    });

    let redacted = redact_config_for_api(input, &config);
    let access = redacted["access_control"]
        .as_object()
        .expect("access-control metadata should remain visible");
    assert!(!access.contains_key("password_hash"));
    assert!(!access.contains_key("password_salt"));
    assert_eq!(access["password_enabled"], true);
    assert_eq!(access["updated_at"], "2026-07-21T00:00:00Z");

    let devices = access["devices"]
        .as_array()
        .expect("safe device metadata should remain visible");
    assert_eq!(devices.len(), 2);
    for device in devices {
        let device = device.as_object().expect("device should remain an object");
        assert!(!device.contains_key("token_hash"));
        assert!(!device.contains_key("token_salt"));
    }
    assert_eq!(devices[0]["device_id"], "bamboo_first");
    assert_eq!(devices[0]["label"], "Phone");
    assert_eq!(devices[0]["created_at"], "2026-07-20T00:00:00Z");
    assert_eq!(devices[0]["last_used_at"], "2026-07-21T00:00:00Z");
    assert_eq!(devices[0]["revoked"], false);
    assert_eq!(devices[1]["device_id"], "bamboo_second");
    assert_eq!(devices[1]["revoked"], true);
}

#[test]
fn redact_providers_removes_unconfigured_api_key_fields() {
    let config = test_config! {
        providers: ProviderConfigs::default(),
    };
    let input = json!({
        "openai": {
            "api_key": "sk-test",
            "api_key_encrypted": "enc-key"
        }
    });

    let redacted = redact_providers_for_api(input, &config);
    assert!(redacted["openai"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("api_key")));
    assert!(redacted["openai"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("api_key_encrypted")));
}

#[test]
fn redact_config_masks_mcp_servers_map_secrets() {
    let config = Config::default();
    let input = json!({
        "mcpServers": {
            "stdio-server": {
                "command": "node",
                "env": { "TOKEN": "super-secret" },
                "env_encrypted": { "TOKEN": "enc-value" }
            },
            "sse-server": {
                "url": "http://localhost:1234/sse",
                "headers": { "Authorization": "Bearer super-secret" }
            }
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert_eq!(
        redacted["mcpServers"]["stdio-server"]["env"]["TOKEN"],
        "****...****"
    );
    assert!(redacted["mcpServers"]["stdio-server"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("env_encrypted")));
    assert_eq!(
        redacted["mcpServers"]["sse-server"]["headers"]["Authorization"],
        "****...****"
    );
}

#[test]
fn redact_config_populates_env_from_encrypted_keys_when_env_missing() {
    let config = Config::default();
    let input = json!({
        "mcpServers": {
            "stdio-server": {
                "command": "node",
                "env_encrypted": {
                    "TOKEN": "enc-value",
                    "API_KEY": "enc-value-2"
                }
            }
        }
    });

    let redacted = redact_config_for_api(input, &config);
    let env = redacted["mcpServers"]["stdio-server"]["env"]
        .as_object()
        .expect("env should exist");
    assert_eq!(env["TOKEN"], "****...****");
    assert_eq!(env["API_KEY"], "****...****");
}

#[test]
fn redact_config_redacts_legacy_mcp_and_falls_back_to_runtime_env_keys() {
    let mut config = Config::default();
    config.mcp.servers.push(McpServerConfig {
        id: "legacy-stdio".to_string(),
        name: None,
        enabled: true,
        transport: TransportConfig::Stdio(StdioConfig {
            command: "echo".to_string(),
            args: vec!["hello".to_string()],
            cwd: None,
            env: HashMap::from([("TOKEN".to_string(), "runtime-secret".to_string())]),
            env_encrypted: HashMap::new(),
            env_credential_refs: std::collections::HashMap::new(),
            startup_timeout_ms: 5_000,
        }),
        request_timeout_ms: 5_000,
        healthcheck_interval_ms: 1_000,
        reconnect: Default::default(),
        allowed_tools: vec![],
        denied_tools: vec![],
        task_tools: Vec::new(),
    });

    let input = json!({
        "mcp": {
            "servers": [
                {
                    "id": "legacy-stdio",
                    "transport": {
                        "type": "stdio"
                    }
                },
                {
                    "id": "legacy-sse",
                    "transport": {
                        "type": "streamable_http",
                        "headers": [
                            {
                                "name": "Authorization",
                                "value": "Bearer test",
                                "value_encrypted": "enc-value"
                            }
                        ]
                    }
                },
                {
                    "id": "legacy-http",
                    "transport": {
                        "type": "streamable_http",
                        "url": "https://mcp.example/rpc",
                        "headers": [
                            {
                                "name": "Authorization",
                                "value": "Bearer legacy-http-secret",
                                "value_encrypted": "legacy-http-ciphertext"
                            }
                        ]
                    }
                }
            ]
        }
    });

    let redacted = redact_config_for_api(input, &config);
    let servers = redacted["mcp"]["servers"]
        .as_array()
        .expect("legacy servers should be array");

    let stdio_transport = servers[0]["transport"]
        .as_object()
        .expect("stdio transport should be object");
    assert_eq!(stdio_transport["env"]["TOKEN"], "****...****");
    assert!(!stdio_transport.contains_key("env_encrypted"));

    let sse_header = servers[1]["transport"]["headers"][0]
        .as_object()
        .expect("header should be object");
    assert_eq!(sse_header["value"], "****...****");
    assert!(!sse_header.contains_key("value_encrypted"));

    let http_header = servers[2]["transport"]["headers"][0]
        .as_object()
        .expect("streamable HTTP header should be object");
    assert_eq!(http_header["value"], "****...****");
    assert!(!http_header.contains_key("value_encrypted"));
}

// ── Env vars redaction tests ──────────────────────────────

#[test]
fn redact_config_masks_secret_env_var_values() {
    let config = Config::default();
    let input = json!({
        "env_vars": [
            {
                "name": "PLAIN",
                "value": "visible-value",
                "secret": false,
                "value_encrypted": null,
                "description": "A plain var"
            },
            {
                "name": "TOKEN",
                "value": "super-secret",
                "secret": true,
                "value_encrypted": "enc123",
                "description": null
            }
        ]
    });

    let redacted = redact_config_for_api(input, &config);
    let env_vars = redacted["env_vars"].as_array().unwrap();

    // Plain var: value visible, no encrypted field
    assert_eq!(env_vars[0]["name"], "PLAIN");
    assert_eq!(env_vars[0]["value"], "visible-value");
    assert!(env_vars[0].get("value_encrypted").is_none());

    // Secret var: value masked, encrypted removed
    assert_eq!(env_vars[1]["name"], "TOKEN");
    assert_eq!(env_vars[1]["value"], "****...****");
    assert!(env_vars[1].get("value_encrypted").is_none());
}

#[test]
fn redact_config_removes_value_encrypted_from_non_secret_entries() {
    let config = Config::default();
    let input = json!({
        "env_vars": [
            {
                "name": "X",
                "value": "hello",
                "secret": false,
                "value_encrypted": "should-be-removed"
            }
        ]
    });

    let redacted = redact_config_for_api(input, &config);
    let env_vars = redacted["env_vars"].as_array().unwrap();
    assert_eq!(env_vars[0]["value"], "hello");
    assert!(env_vars[0].get("value_encrypted").is_none());
}

#[test]
fn redact_config_handles_missing_env_vars() {
    let config = Config::default();
    let input = json!({
        "some_field": "value"
    });

    // Should not panic
    let redacted = redact_config_for_api(input.clone(), &config);
    assert_eq!(redacted["some_field"], "value");
}

#[test]
fn redact_config_handles_empty_env_vars() {
    let config = Config::default();
    let input = json!({
        "env_vars": []
    });

    let redacted = redact_config_for_api(input, &config);
    let env_vars = redacted["env_vars"].as_array().unwrap();
    assert!(env_vars.is_empty());
}

// ── Notification-channel secret redaction tests ──────────────────────

#[test]
fn redact_config_masks_configured_notification_secrets() {
    let mut config = Config::default();
    config.notifications.ntfy.token_encrypted = Some("enc-ntfy".to_string());
    config.notifications.bark.device_key_encrypted = Some("enc-bark".to_string());

    let input = json!({
        "notifications": {
            "ntfy": { "enabled": true, "base_url": "https://ntfy.sh", "topic": "alerts" },
            "bark": { "enabled": true, "base_url": "https://api.day.app" }
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert_eq!(redacted["notifications"]["ntfy"]["token"], "****...****");
    assert!(redacted["notifications"]["ntfy"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("token_encrypted")));
    assert_eq!(
        redacted["notifications"]["bark"]["device_key"],
        "****...****"
    );
    assert!(redacted["notifications"]["bark"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("device_key_encrypted")));
}

#[test]
fn redact_config_omits_unconfigured_notification_secret_fields() {
    let config = Config::default();
    let input = json!({
        "notifications": {
            "ntfy": { "enabled": false, "base_url": "https://ntfy.sh", "topic": "" },
            "bark": { "enabled": false, "base_url": "https://api.day.app" }
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert!(redacted["notifications"]["ntfy"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("token")));
    assert!(redacted["notifications"]["bark"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("device_key")));
}

#[test]
fn redact_config_never_leaks_notification_ciphertext_even_when_client_supplied() {
    // A client should never be able to smuggle ciphertext through the response
    // path; this also guards against a future accidental re-serialization.
    let config = Config::default();
    let input = json!({
        "notifications": {
            "ntfy": { "token_encrypted": "sneaky-cipher" },
            "bark": { "device_key_encrypted": "sneaky-cipher" }
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert!(redacted["notifications"]["ntfy"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("token_encrypted")));
    assert!(redacted["notifications"]["bark"]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("device_key_encrypted")));
}

// ── bamboo-connect platform token redaction tests ────────────────────

#[test]
fn redact_config_masks_configured_connect_platform_token() {
    let mut config = Config::default();
    config.connect.platforms = vec![bamboo_config::ConnectPlatformConfig {
        id: None,
        project_id: None,
        platform_type: "telegram".to_string(),
        token: None,
        token_encrypted: Some("enc-telegram".to_string()),
        token_credential_ref: None,
        token_configured: false,
        app_id: None,
        app_secret: None,
        app_secret_encrypted: None,
        app_secret_credential_ref: None,
        app_secret_configured: false,
        domain: None,
        allow_from: vec!["123".to_string()],
        admin_from: Vec::new(),
    }];

    let input = json!({
        "connect": {
            "platforms": [
                { "type": "telegram", "allow_from": ["123"] }
            ]
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert_eq!(redacted["connect"]["platforms"][0]["token"], "****...****");
    assert!(redacted["connect"]["platforms"][0]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("token_encrypted")));
}

#[test]
fn redact_config_omits_unconfigured_connect_platform_token() {
    let mut config = Config::default();
    config.connect.platforms = vec![bamboo_config::ConnectPlatformConfig {
        id: None,
        project_id: None,
        platform_type: "telegram".to_string(),
        token: None,
        token_encrypted: None,
        token_credential_ref: None,
        token_configured: false,
        app_id: None,
        app_secret: None,
        app_secret_encrypted: None,
        app_secret_credential_ref: None,
        app_secret_configured: false,
        domain: None,
        allow_from: Vec::new(),
        admin_from: Vec::new(),
    }];

    let input = json!({
        "connect": { "platforms": [ { "type": "telegram" } ] }
    });

    let redacted = redact_config_for_api(input, &config);

    assert!(redacted["connect"]["platforms"][0]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("token")));
}

#[test]
fn redact_config_never_leaks_connect_platform_ciphertext_even_when_client_supplied() {
    let config = Config::default();
    let input = json!({
        "connect": {
            "platforms": [
                { "type": "telegram", "token_encrypted": "sneaky-cipher" }
            ]
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert!(redacted["connect"]["platforms"][0]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("token_encrypted")));
}

// ── Feishu app_secret redaction tests (epic #447 phase 3) ────────────

#[test]
fn redact_config_masks_configured_connect_platform_app_secret_but_not_app_id_or_domain() {
    let mut config = Config::default();
    config.connect.platforms = vec![bamboo_config::ConnectPlatformConfig {
        id: None,
        project_id: None,
        platform_type: "feishu".to_string(),
        token: None,
        token_encrypted: None,
        token_credential_ref: None,
        token_configured: false,
        app_id: Some("cli_x".to_string()),
        app_secret: None,
        app_secret_encrypted: Some("enc-feishu".to_string()),
        app_secret_credential_ref: None,
        app_secret_configured: false,
        domain: Some("lark".to_string()),
        allow_from: vec!["ou_1".to_string()],
        admin_from: Vec::new(),
    }];

    let input = json!({
        "connect": {
            "platforms": [
                { "type": "feishu", "app_id": "cli_x", "domain": "lark", "allow_from": ["ou_1"] }
            ]
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert_eq!(
        redacted["connect"]["platforms"][0]["app_secret"],
        "****...****"
    );
    assert!(redacted["connect"]["platforms"][0]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("app_secret_encrypted")));
    // Not secrets — left visible.
    assert_eq!(redacted["connect"]["platforms"][0]["app_id"], "cli_x");
    assert_eq!(redacted["connect"]["platforms"][0]["domain"], "lark");
}

#[test]
fn redact_config_omits_unconfigured_connect_platform_app_secret() {
    let mut config = Config::default();
    config.connect.platforms = vec![bamboo_config::ConnectPlatformConfig {
        id: None,
        project_id: None,
        platform_type: "feishu".to_string(),
        token: None,
        token_encrypted: None,
        token_credential_ref: None,
        token_configured: false,
        app_id: Some("cli_x".to_string()),
        app_secret: None,
        app_secret_encrypted: None,
        app_secret_credential_ref: None,
        app_secret_configured: false,
        domain: None,
        allow_from: Vec::new(),
        admin_from: Vec::new(),
    }];

    let input = json!({
        "connect": { "platforms": [ { "type": "feishu", "app_id": "cli_x" } ] }
    });

    let redacted = redact_config_for_api(input, &config);

    assert!(redacted["connect"]["platforms"][0]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("app_secret")));
}

#[test]
fn redact_config_never_leaks_connect_platform_app_secret_ciphertext_even_when_client_supplied() {
    let config = Config::default();
    let input = json!({
        "connect": {
            "platforms": [
                { "type": "feishu", "app_secret_encrypted": "sneaky-cipher" }
            ]
        }
    });

    let redacted = redact_config_for_api(input, &config);

    assert!(redacted["connect"]["platforms"][0]
        .as_object()
        .is_some_and(|obj| !obj.contains_key("app_secret_encrypted")));
}

#[test]
fn redact_config_defaults_secret_false_when_missing() {
    let config = Config::default();
    // Entry without explicit "secret" field should be treated as non-secret
    let input = json!({
        "env_vars": [
            {
                "name": "MISSING_SECRET_FIELD",
                "value": "plaintext",
                "value_encrypted": "enc"
            }
        ]
    });

    let redacted = redact_config_for_api(input, &config);
    let env_vars = redacted["env_vars"].as_array().unwrap();
    // Without secret=true, value stays as-is, but encrypted is still removed
    assert_eq!(env_vars[0]["value"], "plaintext");
    assert!(env_vars[0].get("value_encrypted").is_none());
}
