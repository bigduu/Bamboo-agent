use super::*;
use actix_web::test::TestRequest;

#[test]
fn pairing_requires_a_local_owner_even_on_protected_or_repairing_hosts() {
    let mut config = bamboo_config::Config::default();
    let local = || {
        TestRequest::default()
            .peer_addr("127.0.0.1:4532".parse().unwrap())
            .insert_header((header::HOST, "127.0.0.1:9562"))
    };
    assert!(allowed(&config, &local().to_http_request()));
    assert!(!allowed(
        &config,
        &local()
            .insert_header((header::ORIGIN, "https://other.example"))
            .to_http_request()
    ));
    assert!(!allowed(
        &config,
        &local()
            .insert_header((header::AUTHORIZATION, "Bearer bcx1_fixture"))
            .to_http_request()
    ));
    assert!(!allowed(
        &config,
        &local()
            .peer_addr("192.168.1.2:4532".parse().unwrap())
            .to_http_request()
    ));
    config.access_control = Some(bamboo_config::AccessControlConfig {
        password_enabled: true,
        password_configured: true,
        ..Default::default()
    });
    assert!(!allowed(&config, &local().to_http_request()));
    config.access_control = Some(bamboo_config::AccessControlConfig {
        repair_required: true,
        ..Default::default()
    });
    assert!(!allowed(&config, &local().to_http_request()));
}

#[test]
fn guest_cannot_select_its_own_capabilities_or_supply_a_shell() {
    let mut hello = json!({"label":"工作机 1","mode":"plan"});
    assert!(serde_json::from_value::<Hello>(hello.clone())
        .unwrap()
        .valid());
    hello["max_slots"] = json!(5);
    assert!(serde_json::from_value::<Hello>(hello).is_err());
    for label in ["", "a\nb", "../host", " node", "abc@abc"] {
        assert!(!Hello {
            label: label.into(),
            mode: PermissionMode::Plan
        }
        .valid());
    }
    let action =
        json!({"join":{"label":"Book","workspace":"/dedicated","mode":"plan","link":"example"}});
    assert!(serde_json::from_value::<Action>(action.clone()).is_ok());
    let mut bad = action;
    bad["join"]["command"] = json!("ignored");
    assert!(serde_json::from_value::<Action>(bad).is_err());
    assert!(serde_json::from_value::<Action>(json!({"cancel":{}})).is_ok());
    assert!(serde_json::from_value::<Action>(json!({"stop":{"extra":1}})).is_err());
}

#[test]
fn worker_requires_exact_mode_and_a_scoped_broker_grant() {
    let mut grant = Grant {
        cluster: "my-macs".into(),
        mailbox: "paired-abc-0".into(),
        mode: PermissionMode::Plan,
        certificate: "-----BEGIN CERTIFICATE-----\nfixture\n-----END CERTIFICATE-----".into(),
        token: "a".repeat(64),
        port: 23000,
    };
    assert!(worker::accepts(&grant, PermissionMode::Plan));
    assert!(!worker::accepts(&grant, PermissionMode::Default));
    grant.mailbox = "paired-../../host".into();
    assert!(!worker::accepts(&grant, PermissionMode::Plan));
    grant.mailbox = "paired-abc-0".into();
    grant.token.push('\n');
    assert!(!worker::accepts(&grant, PermissionMode::Plan));
}

#[tokio::test]
async fn host_broker_accepts_four_parents_without_installing_routes() {
    let host = Host::new(
        Ipv4Addr::LOCALHOST,
        "macs".to_owned(),
        std::sync::Weak::new(),
    )
    .await
    .unwrap();
    let value = host.status().await;
    assert_eq!(value["members"], json!([]));
    assert_eq!(
        value["roles"],
        json!(["swarm-01", "swarm-02", "swarm-03", "swarm-04"])
    );
    for private in ["token", "credential", "mailbox", "certificate", "pem"] {
        assert!(!value.to_string().contains(private));
    }
}
