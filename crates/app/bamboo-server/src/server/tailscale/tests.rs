use actix_web::test::TestRequest;
use serde_json::json;
use tempfile::tempdir;

use super::{status::ServeConfig, *};

const HOST: &str = "bamboo.example.ts.net";
const TARGET: &str = "http://127.0.0.1:54321";

fn share() -> Share {
    serde_json::from_value(json!({"node_id":"node1","dns_name":HOST,"port":8443})).unwrap()
}

#[test]
fn only_the_exact_private_foreground_route_can_be_adopted() {
    let rule = json!({
        "TCP": {"8443": {"HTTPS": true}},
        "Web": {"bamboo.example.ts.net:8443": {"Handlers": {"/": {"Proxy": TARGET}}}}
    });
    let check = |value| {
        serde_json::from_value::<ServeConfig>(value)
            .unwrap()
            .port_use(&share(), TARGET)
    };
    assert_eq!(check(json!({})), PortUse::Free);
    assert_eq!(check(rule.clone()), PortUse::Busy);
    assert_eq!(
        check(json!({"Foreground": {"one": rule.clone()}})),
        PortUse::Owned
    );
    assert_eq!(
        check(json!({"Foreground": {"one": rule.clone(), "two": rule.clone()}})),
        PortUse::Busy
    );
    assert_eq!(
        check(json!({
            "AllowFunnel": {"bamboo.example.ts.net:8443": true},
            "Foreground": {"one": rule.clone()}
        })),
        PortUse::Busy
    );
    let wrong_target = check(json!({"Foreground": {"one": {
        "TCP": {"8443": {"HTTPS": true}},
        "Web": {"bamboo.example.ts.net:8443": {"Handlers": {"/": {"Proxy": "http://127.0.0.1:9562"}}}}
    }}}));
    assert_eq!(wrong_target, PortUse::Busy);
}

#[test]
fn login_urls_must_belong_to_the_official_tailscale_login_flow() {
    for url in [
        "https://login.tailscale.com.evil/a/123",
        "https://login.tailscale.com@evil.test/a/123",
        "http://login.tailscale.com/a/123",
        "https://login.tailscale.com/admin/dns",
    ] {
        let status: ClientStatus =
            serde_json::from_value(json!({"BackendState":"NeedsLogin","AuthURL":url})).unwrap();
        assert_eq!(status.auth_url(), None);
    }
    let url = "https://login.tailscale.com/a/123";
    let status: ClientStatus =
        serde_json::from_value(json!({"BackendState":"NeedsLogin","AuthURL":url})).unwrap();
    assert_eq!(status.auth_url(), Some(url));
}

#[actix_web::test]
async fn password_cookie_managed_ingress_stays_secure_with_contradictory_scheme_label() {
    use actix_web::{middleware::from_fn, App};
    let home = tempdir().unwrap();
    let (listener, access) = TailscaleAccess::bind(home.path()).await.unwrap();
    access.publish(Some(share()));
    let port = listener.local_addr().unwrap().port();
    let state = web::Data::new(AppState::new(home.path().to_owned()).await.unwrap());
    state.config.write().await.access_control = Some(bamboo_config::AccessControlConfig {
        password_enabled: true,
        password_hash: Some(
            "a65192f8d645bc4d19765b8ea61bfbb896dc999cb88a4be419518c5493f92c9d".into(),
        ),
        password_salt: Some("01010101010101010101010101010101".into()),
        ..Default::default()
    });
    let app_state = state.clone();
    let app_access = access.clone();
    let server = super::super::h1::build_h1_server(
        move || {
            App::new()
                .app_data(app_state.clone())
                .app_data(app_access.clone())
                .wrap(from_fn(restrict_ingress))
                .configure(crate::configure_routes)
        },
        vec![listener],
        1,
        None,
        None,
    )
    .unwrap();
    let handle = server.handle();
    let join = tokio::spawn(server);
    let response = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{port}/api/v1/bamboo/access/verify"
        ))
        .header("host", "bamboo.example.ts.net:8443")
        .header("x-forwarded-host", "bamboo.example.ts.net:8443")
        .header("x-forwarded-proto", "https")
        .header("tailscale-user-login", "owner@example.net")
        .header("forwarded", "proto=http")
        .json(&json!({"password":"secret"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let cookie = cookie::Cookie::parse(
        response
            .headers()
            .get("set-cookie")
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    eprintln!(
        "1800 admitted managed ingress with Forwarded:proto=http: secure={:?}",
        cookie.secure()
    );
    assert_eq!(cookie.secure(), Some(true));
    drop(response);
    access.publish(None);
    handle.stop(true).await;
    join.await.unwrap().unwrap();
    state.shutdown().await;
}

#[actix_web::test]
async fn ingress_requires_private_serve_identity_and_the_pinned_https_origin() {
    let home = tempdir().unwrap();
    let (_, access) = TailscaleAccess::bind(home.path()).await.unwrap();
    access.publish(Some(share()));
    let proxied = || {
        TestRequest::default()
            .peer_addr("127.0.0.1:22222".parse().unwrap())
            .insert_header(("host", "bamboo.example.ts.net:8443"))
            .insert_header(("x-forwarded-host", "bamboo.example.ts.net:8443"))
            .insert_header(("x-forwarded-proto", "https"))
    };
    let private = || proxied().insert_header(("tailscale-user-login", "owner@example.net"));
    assert!(access.accept(&private().to_http_request()).is_some());
    assert!(access.accept(&proxied().to_http_request()).is_none());
    assert!(access
        .accept(
            &private()
                .insert_header(("tailscale-funnel-request", "?1"))
                .to_http_request()
        )
        .is_none());
    assert!(access
        .accept(
            &private()
                .insert_header(("origin", "https://other.example.org"))
                .to_http_request()
        )
        .is_none());
    assert!(access
        .accept(
            &private()
                .insert_header(("x-forwarded-host", "other.example.ts.net:8443"))
                .to_http_request()
        )
        .is_none());
    access.publish(None);
    assert!(access.accept(&private().to_http_request()).is_none());
}
