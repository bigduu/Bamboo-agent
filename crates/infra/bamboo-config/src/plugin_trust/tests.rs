use super::*;
use crate::{dot_path::apply_dot_path_set, Config, ConfigFacade, SectionId};
use serde_json::json;

fn custom() -> TrustedKey {
    TrustedKey {
        label: "custom".into(),
        algorithm: "ed25519".into(),
        public_key: "11".repeat(32),
    }
}

#[test]
fn absent_policy_follows_defaults_but_every_legacy_list_is_explicit() {
    for value in [json!({}), json!({"enforcement":"strict"})] {
        let policy: PluginTrustConfig = serde_json::from_value(value).unwrap();
        assert_eq!(policy.publisher_mode, PublisherMode::FollowDefaults);
        assert!(policy.trusted_keys.is_empty());
        assert_eq!(policy.effective_trusted_keys().len(), 3);
        let saved = serde_json::to_value(&policy).unwrap();
        assert_eq!(saved["trusted_keys"], json!([]));
        assert_eq!(
            serde_json::from_value::<PluginTrustConfig>(saved).unwrap(),
            policy
        );
    }
    for keys in [
        json!([]),
        json!([custom()]),
        json!(official_plugin_publishers()
            .into_iter()
            .map(|(_, key)| key)
            .collect::<Vec<_>>()),
    ] {
        let policy: PluginTrustConfig =
            serde_json::from_value(json!({"trusted_keys":keys})).unwrap();
        assert_eq!(policy.publisher_mode, PublisherMode::Explicit);
        assert_eq!(
            serde_json::to_value(policy.effective_trusted_keys()).unwrap(),
            keys
        );
    }
    for invalid in [
        json!({"trusted_keys":null}),
        json!({"publisher_mode":null}),
        json!({"publisher_mode":"unknown"}),
        json!({"revoked_publishers":null}),
    ] {
        assert!(serde_json::from_value::<PluginTrustConfig>(invalid).is_err());
    }
}

#[test]
fn revocation_survives_duplicate_keys_rotation_retirement_modes_and_round_trips() {
    let mut policy = PluginTrustConfig::default();
    let catalog = official_plugin_publishers();
    let mut duplicate = catalog[0].1.clone();
    duplicate.label = "different label".into();
    duplicate.public_key = duplicate.public_key.to_uppercase();
    policy.trusted_keys.extend([custom(), duplicate.clone()]);
    assert_eq!(policy.effective_trusted_keys().len(), 4);
    assert!(policy.revoke_official_publisher("jiandu"));
    policy.trusted_keys.push(duplicate);
    let denied = publisher_key_id(&catalog[0].1);
    let rotated = vec![(
        "jiandu",
        TrustedKey {
            public_key: "22".repeat(32),
            ..catalog[0].1.clone()
        },
    )];
    for mode in [PublisherMode::Explicit, PublisherMode::FollowDefaults] {
        policy.set_publisher_mode(mode);
        let loaded: PluginTrustConfig =
            serde_json::from_value(serde_json::to_value(&policy).unwrap()).unwrap();
        for keys in [
            loaded.effective_trusted_keys(),
            loaded.resolve_with_catalog(&rotated),
            loaded.resolve_with_catalog(&[]),
        ] {
            assert!(!keys
                .iter()
                .any(|key| publisher_key_id(key) == denied || key.public_key == "22".repeat(32)));
            assert!(keys.contains(&custom()));
        }
        assert!(loaded.revoked_publishers.contains_key("jiandu"));
    }
    assert!(policy.trust_official_publisher("jiandu"));
    assert_eq!(policy.effective_trusted_keys().len(), 4);
    assert!(!policy.trust_official_publisher("not-a-publisher"));
}

#[test]
fn mode_switch_freezes_effective_keys_and_keeps_custom_additions_without_copying_defaults() {
    let mut policy = PluginTrustConfig::default();
    policy.trusted_keys.push(custom());
    policy.revoke_official_publisher("jiandu");
    let effective = policy.effective_trusted_keys();
    policy.set_publisher_mode(PublisherMode::Explicit);
    assert_eq!(policy.trusted_keys, effective);
    policy.set_publisher_mode(PublisherMode::FollowDefaults);
    assert_eq!(policy.trusted_keys, vec![custom()]);
    assert_eq!(policy.effective_trusted_keys(), effective);
}

#[test]
fn reviewed_restoration_never_revives_a_retired_key_copied_into_custom_keys() {
    for mode in [PublisherMode::Explicit, PublisherMode::FollowDefaults] {
        let mut policy = PluginTrustConfig::default();
        policy.set_publisher_mode(mode);
        let retired = TrustedKey {
            public_key: "22".repeat(32),
            ..custom()
        };
        policy.revoked_publishers.insert(
            "jiandu".into(),
            [publisher_key_id(&retired).to_uppercase()]
                .into_iter()
                .collect(),
        );
        policy.trusted_keys.extend([custom(), retired.clone()]);
        assert!(policy.trust_official_publisher("jiandu"));
        let effective = policy.effective_trusted_keys();
        assert!(!effective
            .iter()
            .any(|key| publisher_key_id(key) == publisher_key_id(&retired)));
        assert!(effective.contains(&custom()));
        assert!(effective
            .iter()
            .any(|key| key.public_key == JIANDU_PLUGIN_PUBLIC_KEY));
        assert!(!policy.trusted_keys.contains(&retired));
        assert_eq!(policy.publisher_mode, mode);
    }
}

#[test]
fn compatibility_and_cli_updates_preserve_denials_and_explicit_empty_lists() {
    let mut config = Config::default();
    config.plugin_trust.revoke_official_publisher("jiandu");
    config.plugin_trust.trusted_keys.push(custom());
    for invalid in [
        json!({"publiser_mode":"follow_defaults"}),
        json!({"trusted_keys":[{"label":"custom", "algorithm":"ed25519", "public_key":"11".repeat(32), "typo":true}]}),
    ] {
        assert!(
            apply_dot_path_set(&config, "plugin_trust", invalid).is_err(),
            "policy compatibility must preserve the CLI's unknown-field guard"
        );
    }
    for value in [
        json!({"trusted_keys":[]}),
        json!({"trusted_keys":[custom()]}),
    ] {
        let result = apply_dot_path_set(&config, "plugin_trust", value)
            .unwrap()
            .config;
        assert_eq!(result.plugin_trust.publisher_mode, PublisherMode::Explicit);
        assert_eq!(
            result.plugin_trust.revoked_publishers,
            config.plugin_trust.revoked_publishers
        );
    }
    let result = apply_dot_path_set(&config, "plugin_trust.trusted_keys", json!([]))
        .unwrap()
        .config;
    assert!(result.plugin_trust.effective_trusted_keys().is_empty());
    let result = apply_dot_path_set(&config, "plugin_trust.publisher_mode", json!("explicit"))
        .unwrap()
        .config;
    assert_eq!(
        result.plugin_trust.trusted_keys,
        config.plugin_trust.effective_trusted_keys()
    );
    assert_eq!(
        result.plugin_trust.revoked_publishers,
        config.plugin_trust.revoked_publishers
    );
}

#[test]
fn typed_section_legacy_writes_and_unrelated_reset_preserve_policy_under_cas() {
    let dir = tempfile::tempdir().unwrap();
    let facade = ConfigFacade::open_or_migrate(dir.path()).unwrap();
    let registry = facade.registry();
    let initial_revision = registry.tools_skills.snapshot().revision;
    let mut value = serde_json::to_value(registry.tools_skills.snapshot().data.as_ref()).unwrap();
    let mut policy = PluginTrustConfig::default();
    policy.revoke_official_publisher("jiandu");
    value["plugin_trust"] = serde_json::to_value(&policy).unwrap();
    registry
        .commit_value(SectionId::ToolsSkills, initial_revision, value)
        .unwrap();
    registry
        .commit_value(
            SectionId::ToolsSkills,
            initial_revision + 1,
            json!({"plugin_trust":{"trusted_keys":[]}}),
        )
        .unwrap();
    let snapshot = registry.tools_skills.snapshot();
    assert_eq!(
        snapshot.data.plugin_trust.publisher_mode,
        PublisherMode::Explicit
    );
    assert!(snapshot
        .data
        .plugin_trust
        .effective_trusted_keys()
        .is_empty());
    assert_eq!(
        snapshot.data.plugin_trust.revoked_publishers,
        policy.revoked_publishers
    );
    registry
        .commit_value(SectionId::ToolsSkills, initial_revision + 2, json!({}))
        .unwrap();
    assert_eq!(
        registry.tools_skills.snapshot().data.plugin_trust,
        snapshot.data.plugin_trust
    );
    assert!(registry
        .commit_value(
            SectionId::ToolsSkills,
            initial_revision + 2,
            json!({"plugin_trust":{"publisher_mode":"follow_defaults"}})
        )
        .is_err());
    let reopened = ConfigFacade::open(dir.path()).unwrap();
    assert_eq!(
        reopened
            .registry()
            .tools_skills
            .snapshot()
            .data
            .plugin_trust,
        snapshot.data.plugin_trust
    );
}

#[test]
fn aliyun_and_npmmirror_share_one_registry_and_one_automatic_probe() {
    let automatic = PluginTrustConfig::default().npm_routes("jiandu", "0.9.0");
    let expected = (
        "npmmirror",
        "https://registry.npmmirror.com/@bigduu/jiandu-plugin/-/jiandu-plugin-0.9.0.tgz".to_owned(),
    );
    assert_eq!(
        automatic
            .iter()
            .filter(|route| route.1 == expected.1)
            .count(),
        1
    );
    for name in ["aliyun", "npmmirror"] {
        let policy: PluginTrustConfig = serde_json::from_value(json!({
            "npm_source": {"source": name}
        }))
        .unwrap();
        assert_eq!(
            policy.npm_routes("jiandu", "0.9.0").as_slice(),
            std::slice::from_ref(&expected)
        );
        assert_eq!(
            serde_json::to_value(&policy.npm_source).unwrap(),
            json!({"source":"npmmirror"})
        );
    }
}

#[test]
fn nova_rename_preserves_historical_receipts_and_exact_shipped_host_defaults() {
    let prior = PluginTrustConfig {
        trusted_hosts: vec![
            "github.com/bigduu/".into(),
            "registry.npmjs.org/@bigduu/jiandu-plugin/-/".into(),
            "registry.npmjs.org/@bigduu/nova-plugin/-/".into(),
        ],
        ..Default::default()
    };
    for policy in [PluginTrustConfig::default(), prior.clone()] {
        for (version, name) in [
            ("0.3.3", "nova-plugin"),
            ("0.3.7", "nova-plugin"),
            ("0.3.8", "nova"),
            ("0.3.10", "nova"),
            ("0.10.0", "nova"),
        ] {
            let expected = format!("/@bigduu/{name}/-/{name}-{version}.tgz");
            assert!(policy.trusts_official_npm("nova", version));
            let routes = policy.npm_routes("nova", version);
            assert_eq!(routes.len(), 3);
            assert!(routes.iter().all(|(_, url)| url.ends_with(&expected)));
        }
    }
    let mut custom = prior;
    custom.trusted_hosts.push("example.org/".into());
    assert!(custom.trusts_official_npm("nova", "0.3.7"));
    assert!(custom.npm_routes("nova", "0.3.8").is_empty());
    custom.trusted_hosts = vec!["registry.npmjs.org/@bigduu/nova/-/".into()];
    assert!(!custom.trusts_official_npm("nova", "0.3.7"));
    assert_eq!(custom.npm_routes("nova", "0.3.8").len(), 1);
}
