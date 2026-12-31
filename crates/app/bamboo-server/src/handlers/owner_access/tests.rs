use super::*;
use crate::app_state::supervisor_owner_authorization::test_support::write_work_disabled_profile;
use crate::handlers::settings::issue_device_token;
use actix_web::{http::header, test};
use bamboo_config::AccessControlConfig;
use bamboo_domain::{Session, DEFAULT_SUPERVISOR_SESSION_ID};
use serde_json::{json, Value};

fn remote() -> test::TestRequest {
    test::TestRequest::get()
        .peer_addr("192.0.2.1:5700".parse().unwrap())
        .insert_header((header::HOST, "bamboo.example.com"))
}

#[actix_web::test]
async fn owner_access_accepts_verified_requests_and_keeps_workers_scoped() {
    let home = tempfile::tempdir().unwrap();
    write_work_disabled_profile(home.path());
    let state = AppState::test_data(home.path()).await;
    let local = test::TestRequest::get()
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .to_http_request();
    require_owner(&state, &local).await.unwrap();
    let (device, token) = issue_device_token("owner access fixture");
    let authenticated = remote()
        .insert_header((header::AUTHORIZATION, format!("Bearer {token}")))
        .insert_header(("x-device-id", device.device_id.as_str()))
        .to_http_request();
    state.config.write().await.access_control = Some(AccessControlConfig {
        devices: vec![device],
        ..Default::default()
    });
    require_owner(&state, &authenticated).await.unwrap();
    for request in [local, authenticated] {
        request.extensions_mut().insert(CodexRunAuthContext {
            session_id: "worker".into(),
        });
        let error = require_owner(&state, &request).await.unwrap_err();
        assert_eq!(error.status_code(), StatusCode::FORBIDDEN);
    }
    state.shutdown().await;
}

#[actix_web::test]
async fn supervisor_owner_uses_canonical_identity_and_preserves_http_errors_without_work() {
    let home = tempfile::tempdir().unwrap();
    write_work_disabled_profile(home.path());
    let state = AppState::test_data(home.path()).await;
    let supervisor = DEFAULT_SUPERVISOR_SESSION_ID;
    let request = remote().to_http_request();
    require_supervisor_owner(&state, &request, supervisor)
        .await
        .unwrap();
    state
        .storage
        .save_session(&Session::new("ordinary", "model"))
        .await
        .unwrap();
    let first = state
        .storage
        .get_or_create_default_supervisor("model")
        .await
        .unwrap();
    require_supervisor_owner(&state, &request, "ordinary")
        .await
        .unwrap();

    // A missing session is not a permanent exemption for that ID.
    assert!(matches!(
        require_supervisor_owner(&state, &request, supervisor).await,
        Err(OwnerAccessError::Denied(_))
    ));
    assert!(state.storage.delete_session(supervisor).await.unwrap());
    require_supervisor_owner(&state, &request, supervisor)
        .await
        .unwrap();
    let replacement = state
        .storage
        .get_or_create_default_supervisor("replacement")
        .await
        .unwrap();
    assert_ne!(first.incarnation_id, replacement.incarnation_id);
    assert!(matches!(
        require_supervisor_owner(&state, &request, supervisor).await,
        Err(OwnerAccessError::Denied(_))
    ));

    let app = crate::test_http::app(state.clone(), crate::routes::configure_routes).await;
    let output = format!("/api/v1/sessions/{supervisor}/runs/attempt/output");
    let denied = "scope_denied: verified owner access required";
    for (uri, message, cache) in [
        (output.as_str(), denied, Some("no-store")),
        ("/api/v1/tickets/scope", denied, None),
        (
            "/api/v1/ledger/todos",
            "verified owner access required",
            None,
        ),
        (
            "/api/v1/personal/followups",
            "Proactive checks require current owner access",
            Some("private, no-store"),
        ),
    ] {
        let response = test::call_service(&app, remote().uri(uri).to_request()).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
        if let Some(value) = cache {
            assert_eq!(
                response.headers().get(header::CACHE_CONTROL).unwrap(),
                value,
                "{uri}"
            );
        }
        assert_eq!(
            test::read_body_json::<Value, _>(response).await,
            json!({"error":{"type":"api_error","message":message}}),
            "{uri}"
        );
    }

    // An unreadable authority must never look like an ordinary or absent Session.
    let runtime = state
        .session_store
        .sessions_root_dir()
        .join(supervisor)
        .join("runtime.json");
    assert!(runtime.is_file());
    std::fs::write(&runtime, b"{invalid fixture").unwrap();
    let response = test::call_service(&app, remote().uri(&output).to_request()).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(body["error"]["type"], "api_error");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .starts_with("authority_unavailable: "));
    assert!(!home.path().join("tickets").exists());
    state.shutdown().await;
}
