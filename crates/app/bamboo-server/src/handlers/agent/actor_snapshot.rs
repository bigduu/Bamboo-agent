//! Authenticated host-owner view. Root/subtree IDs are data selectors only.

use actix_web::{http::header, web, HttpRequest, HttpResponse};
use bamboo_domain::{
    ActorSnapshotError, ActorSnapshotLimits, ActorSnapshotPort, ActorSnapshotPrincipal,
    ACTOR_SNAPSHOT_SCHEMA_VERSION, ACTOR_SNAPSHOT_V2_MEDIA_TYPE, ACTOR_SNAPSHOT_V2_SCHEMA_VERSION,
};
use serde::Deserialize;

use crate::app_state::AppState;
use crate::handlers::settings::{bootstrap_access_snapshot, BootstrapRequestState};

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    subtree_id: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Version {
    V1,
    V2,
    V2Inspector,
}

impl Version {
    fn schema(self) -> u32 {
        match self {
            Self::V1 => ACTOR_SNAPSHOT_SCHEMA_VERSION,
            Self::V2 | Self::V2Inspector => ACTOR_SNAPSHOT_V2_SCHEMA_VERSION,
        }
    }

    fn limits(self) -> ActorSnapshotLimits {
        match self {
            Self::V1 | Self::V2 => ActorSnapshotLimits::default(),
            Self::V2Inspector => ActorSnapshotLimits::host_inspector(),
        }
    }

    fn media_type(self) -> &'static str {
        match self {
            Self::V1 => "application/json",
            Self::V2 | Self::V2Inspector => ACTOR_SNAPSHOT_V2_MEDIA_TYPE,
        }
    }
}

fn accepted_range(range: &str) -> Option<(f32, Version)> {
    let mut parts = range.split(';');
    let media_type = parts.next()?.trim();
    let mut version = if media_type.eq_ignore_ascii_case(ACTOR_SNAPSHOT_V2_MEDIA_TYPE) {
        Version::V2
    } else if media_type.eq_ignore_ascii_case("application/json") {
        Version::V1
    } else {
        return None;
    };
    let mut quality = None;
    for parameter in parts {
        let (key, value) = parameter.split_once('=')?;
        if key.trim().eq_ignore_ascii_case("q") && quality.is_none() {
            let q = value.trim().parse::<f32>().ok()?;
            if !(q > 0.0 && q <= 1.0) {
                return None;
            }
            quality = Some(q);
        } else if version == Version::V2
            && quality.is_none()
            && key.trim().eq_ignore_ascii_case("profile")
            && value.trim() == "inspector"
        {
            version = Version::V2Inspector;
        } else {
            return None;
        }
    }
    Some((quality.unwrap_or(1.0), version))
}

fn negotiated_version(req: &HttpRequest) -> Version {
    let mut v1 = 0.0_f32;
    let mut v2 = 0.0_f32;
    let mut inspector = 0.0_f32;
    for value in req.headers().get_all(header::ACCEPT) {
        let Ok(value) = value.to_str() else { continue };
        for (quality, version) in value.split(',').filter_map(accepted_range) {
            match version {
                Version::V1 => v1 = v1.max(quality),
                Version::V2 => v2 = v2.max(quality),
                Version::V2Inspector => inspector = inspector.max(quality),
            }
        }
    }
    if inspector > 0.0 && inspector >= v2.max(v1) {
        Version::V2Inspector
    } else if v2 > 0.0 && v2 >= v1 {
        Version::V2
    } else {
        Version::V1
    }
}

fn failure(error: ActorSnapshotError, version: Version) -> HttpResponse {
    use actix_web::http::StatusCode;
    let status = match error {
        ActorSnapshotError::InvalidSelector => StatusCode::BAD_REQUEST,
        ActorSnapshotError::NotFound => StatusCode::NOT_FOUND,
        ActorSnapshotError::UnauthorizedScope => StatusCode::FORBIDDEN,
        ActorSnapshotError::BudgetExceeded => StatusCode::PAYLOAD_TOO_LARGE,
        ActorSnapshotError::UnsupportedAuthority => StatusCode::NOT_IMPLEMENTED,
        ActorSnapshotError::StorageUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::CONFLICT,
    };
    HttpResponse::build(status)
        .insert_header((header::VARY, "Accept"))
        .content_type(version.media_type())
        .json(serde_json::json!({
            "schema_version": version.schema(),
            "error": crate::error::error_value(error.to_string())
        }))
}

/// The same HostOwner gate is used by snapshot REST and lazy Actor WS channels.
/// Open-policy access and Codex run tokens do not confer subtree visibility.
pub(crate) async fn host_owner_authorized(state: &web::Data<AppState>, req: &HttpRequest) -> bool {
    let config = state.config.read().await;
    host_owner_for_config(&config, req)
}

/// Check ownership against the very same generation as a protected read.
pub(crate) fn host_owner_for_config(config: &bamboo_config::Config, req: &HttpRequest) -> bool {
    let codex_token = crate::handlers::settings::presented_bearer_token(req)
        .is_some_and(|token| token.starts_with("bcx1_"));
    if codex_token {
        return false;
    }
    matches!(
        bootstrap_access_snapshot(config, req).request_state,
        BootstrapRequestState::LocalBypass | BootstrapRequestState::Authenticated
    )
}

pub async fn handler(
    state: web::Data<AppState>,
    path: web::Path<String>,
    req: HttpRequest,
) -> HttpResponse {
    let version = negotiated_version(&req);
    // The existing middleware limits bcx credentials to Responses/models.
    // Retain that restriction even when this handler is mounted independently.
    if !host_owner_authorized(&state, &req).await {
        return HttpResponse::Unauthorized()
            .insert_header((header::VARY, "Accept"))
            .content_type(version.media_type())
            .json(serde_json::json!({
                "schema_version": version.schema(),
                "error": crate::error::error_value("host_authentication_required")
            }));
    }
    let query = match web::Query::<Query>::from_query(req.query_string()) {
        Ok(query) => query.into_inner(),
        Err(_) => return failure(ActorSnapshotError::InvalidSelector, version),
    };
    let root = path.into_inner();
    let subtree = query.subtree_id.as_deref().unwrap_or(&root);
    if version != Version::V1 {
        return match state
            .session_store
            .actor_subtree_snapshot_v2(
                ActorSnapshotPrincipal::host_owner(),
                &root,
                subtree,
                version.limits(),
            )
            .await
        {
            Ok(snapshot) => {
                let mut response =
                    snapshot_response(&req, &snapshot.snapshot_id, &snapshot, version);
                if let Some(unavailable) = snapshot
                    .nodes
                    .iter()
                    .find_map(|node| node.runtime_unavailable.as_ref())
                {
                    runtime_unavailable_headers(&mut response, unavailable);
                }
                response
            }
            Err(error) => failure(error, version),
        };
    }
    match state
        .session_store
        .actor_subtree_snapshot(
            ActorSnapshotPrincipal::host_owner(),
            &root,
            subtree,
            version.limits(),
        )
        .await
    {
        Ok(snapshot) => snapshot_response(&req, &snapshot.snapshot_id, &snapshot, version),
        Err(error) => failure(error, version),
    }
}

fn runtime_unavailable_headers(
    response: &mut HttpResponse,
    unavailable: &bamboo_domain::PublicActorRuntimeUnavailable,
) {
    // One Root source, at most 256 UTF-8 bytes. Encode it before using a header;
    // these fixed-count diagnostics also apply to conditional 304 responses.
    let source = url::form_urlencoded::byte_serialize(unavailable.source_actor_id.as_bytes())
        .collect::<String>();
    let reason = match unavailable.reason {
        bamboo_domain::PublicActorRuntimeUnavailableReason::SourceFileLimit => "source_file_limit",
    };
    for (name, value) in [
        ("bamboo-actor-runtime-status", "unavailable".to_string()),
        ("bamboo-actor-runtime-reason", reason.to_string()),
        ("bamboo-actor-runtime-source", source),
        (
            "bamboo-actor-runtime-file-limit",
            unavailable.limit_bytes.to_string(),
        ),
        (
            "bamboo-actor-runtime-observed-bytes",
            unavailable.observed_bytes.to_string(),
        ),
    ] {
        response.headers_mut().insert(
            header::HeaderName::from_static(name),
            header::HeaderValue::from_str(&value).expect("bounded ASCII diagnostic"),
        );
    }
}

fn snapshot_response(
    req: &HttpRequest,
    snapshot_id: &str,
    snapshot: &impl serde::Serialize,
    version: Version,
) -> HttpResponse {
    let etag = format!("\"{snapshot_id}\"");
    if req
        .headers()
        .get(header::IF_NONE_MATCH)
        .and_then(|h| h.to_str().ok())
        == Some(etag.as_str())
    {
        return HttpResponse::NotModified()
            .insert_header((header::ETAG, etag))
            .insert_header((header::CACHE_CONTROL, "private, no-cache"))
            .insert_header((header::VARY, "Accept"))
            .content_type(version.media_type())
            .finish();
    }
    HttpResponse::Ok()
        .insert_header((header::ETAG, etag))
        .insert_header((header::CACHE_CONTROL, "private, no-cache"))
        .insert_header((header::VARY, "Accept"))
        .content_type(version.media_type())
        .json(snapshot)
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
mod tests {
    use super::*;
    use crate::handlers::settings::issue_device_token;
    use actix_web::{http::StatusCode, test, App};
    use bamboo_config::AccessControlConfig;
    use bamboo_domain::{ActorActivationClaim, ActorDirectoryPort, Session, Storage};
    use bamboo_engine::external_agents::actor_adapter::CodexRunTokenAuthority;

    #[actix_web::test]
    async fn canonical_gateway_requires_trusted_host_owner_and_keeps_codex_response_scope() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x37; 32]);
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let state = web::Data::new(AppState::new(home.clone()).await.unwrap());
        let root = Session::new("public-root", "model");
        let child = Session::new_child_of("public-child", &root, "model", "Child");
        state.session_store.save_session(&root).await.unwrap();
        state.session_store.save_session(&child).await.unwrap();
        // A live WS replay window is not a durable coordinate for this
        // independent REST snapshot, including when both are in one process.
        let _live_actor = state.actor_event_hub.subscribe(&child.id, None).unwrap();
        let source_path = home.join("sessions/public-root/session.json");
        let source_before = tokio::fs::read(&source_path).await.unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::agent_routes),
        )
        .await;
        let uri = "/api/v1/actors/public-root/snapshot?subtree_id=public-child";
        let local = test::TestRequest::get()
            .uri(uri)
            .peer_addr("127.0.0.1:1234".parse().unwrap())
            .insert_header((header::HOST, "localhost"));
        let response = test::call_service(&app, local.to_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let etag = response
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let body: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(body["nodes"].as_array().unwrap().len(), 1);
        assert!(body["stream_cursor"]
            .as_str()
            .is_some_and(|cursor| cursor.starts_with("at1-")));
        assert_eq!(body["nodes"][0]["actor_id"], child.id);
        assert_eq!(body["nodes"][0]["logical_state"], serde_json::Value::Null);
        assert_eq!(tokio::fs::read(source_path).await.unwrap(), source_before);
        assert!(!home
            .join("sessions/public-root/actor-authority.json")
            .exists());
        assert!(!home
            .join("sessions/public-root/children/public-child/actor-authority.json")
            .exists());

        let refresh = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .peer_addr("127.0.0.1:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
                .insert_header((header::IF_NONE_MATCH, etag))
                .to_request(),
        )
        .await;
        assert_eq!(refresh.status(), StatusCode::NOT_MODIFIED);
        let remote = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .peer_addr("203.0.113.9:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
                .insert_header(("x-forwarded-for", "127.0.0.1"))
                .to_request(),
        )
        .await;
        assert_eq!(remote.status(), StatusCode::UNAUTHORIZED); // Open policy is not HostOwner.

        let (device, token) = issue_device_token("snapshot-device");
        let device_id = device.device_id.clone();
        state.config.write().await.access_control = Some(AccessControlConfig {
            devices: vec![device],
            ..Default::default()
        });
        let authorized = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .peer_addr("203.0.113.9:1234".parse().unwrap())
                .insert_header((header::HOST, "bamboo.example.com"))
                .insert_header((header::AUTHORIZATION, format!("Bearer {token}")))
                .insert_header(("x-device-id", device_id.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(authorized.status(), StatusCode::OK);
        let invalid = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .peer_addr("203.0.113.9:1234".parse().unwrap())
                .insert_header((header::HOST, "bamboo.example.com"))
                .insert_header((header::AUTHORIZATION, "Bearer invalid"))
                .insert_header(("x-device-id", device_id.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(invalid.status(), StatusCode::UNAUTHORIZED);
        let codex = state.codex_run_tokens.issue(&child.id).unwrap();
        // Independently mounted handler must preserve the same restriction as
        // the canonical middleware, including lowercase and token whitespace.
        let direct = test::init_service(
            App::new()
                .app_data(state.clone())
                .route("/api/v1/actors/{root_id}/snapshot", web::get().to(handler)),
        )
        .await;
        for prefix in ["Bearer ", "bearer ", "Bearer   ", "BEARER "] {
            let request = || {
                test::TestRequest::get()
                    .uri(uri)
                    .peer_addr("127.0.0.1:1234".parse().unwrap())
                    .insert_header((header::HOST, "localhost"))
                    .insert_header((header::AUTHORIZATION, format!("{prefix}{}", codex.token)))
                    .to_request()
            };
            let denied = test::call_service(&direct, request()).await;
            assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
            let denied_body: serde_json::Value = test::read_body_json(denied).await;
            assert_eq!(
                denied_body,
                serde_json::json!({
                    "schema_version": ACTOR_SNAPSHOT_SCHEMA_VERSION,
                    "error": crate::error::error_value("host_authentication_required")
                })
            );
            let canonical = test::call_service(&app, request()).await;
            assert_eq!(canonical.status(), StatusCode::UNAUTHORIZED);
        }
        let forged = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/actors/public-root/snapshot?requesterId=public-root")
                .peer_addr("127.0.0.1:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
                .to_request(),
        )
        .await;
        assert_eq!(forged.status(), StatusCode::BAD_REQUEST);
        let forged_body: serde_json::Value = test::read_body_json(forged).await;
        assert_eq!(
            forged_body,
            serde_json::json!({
                "schema_version": ACTOR_SNAPSHOT_SCHEMA_VERSION,
                "error": crate::error::error_value("invalid_selector")
            })
        );
    }

    #[actix_web::test]
    async fn host_v2_snapshot_keeps_topology_with_explicit_unavailable_root_runtime() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x37; 32]);
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let state = web::Data::new(AppState::new(home.clone()).await.unwrap());
        let mut root = Session::new("sidecar-boundary-root", "model");
        let child = Session::new_child_of("small-child", &root, "model", "Child");
        state.session_store.save_session(&root).await.unwrap();
        state.session_store.save_session(&child).await.unwrap();
        for id in [&root.id, &child.id] {
            let now = chrono::Utc::now();
            let activation = state
                .session_store
                .claim_activation(&ActorActivationClaim {
                    actor_id: id.clone(),
                    run_id: format!("private-fixture-run-{id}"),
                    lease_owner: "private-fixture-host".into(),
                    lease_expires_at: now + chrono::Duration::minutes(5),
                    inbox_generation: 0,
                    placement_ref: None,
                    now,
                })
                .await
                .unwrap();
            state
                .session_store
                .start_activation(&activation.fence(), now)
                .await
                .unwrap();
        }
        let child_runtime = home
            .join("sessions")
            .join(&root.id)
            .join("children")
            .join(&child.id)
            .join("runtime.json");
        let child_before = std::fs::read(&child_runtime).unwrap();
        assert!(child_before.len() < 64 * 1024);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::agent_routes),
        )
        .await;
        let limits = ActorSnapshotLimits::default();
        for (private_bytes, oversized) in [
            (limits.file_bytes - 64 * 1024, false),
            (limits.file_bytes + 64 * 1024, true),
            (32 * 1024 * 1024, true),
            (limits.file_bytes - 64 * 1024, false),
        ] {
            root.metadata
                .insert("test-private-context".into(), "x".repeat(private_bytes));
            state.session_store.save_session(&root).await.unwrap();
            let runtime_path = home.join("sessions").join(&root.id).join("runtime.json");
            let runtime = std::fs::read(&runtime_path).unwrap();
            // A real saved Session sidecar, not padding, truncated JSON or a
            // lowered test-only ceiling. No other source is oversized.
            let _: serde_json::Value = serde_json::from_slice(&runtime).unwrap();
            assert_eq!(runtime.len() > limits.file_bytes, oversized);
            for subtree in [&root.id, &child.id] {
                let uri = format!("/api/v1/actors/{}/snapshot?subtree_id={subtree}", root.id);
                let response = test::call_service(
                    &app,
                    test::TestRequest::get()
                        .uri(&uri)
                        .peer_addr("127.0.0.1:1234".parse().unwrap())
                        .insert_header((header::HOST, "localhost"))
                        .insert_header((header::ACCEPT, ACTOR_SNAPSHOT_V2_MEDIA_TYPE))
                        .to_request(),
                )
                .await;
                let status = response.status();
                let diagnostic_headers = response.headers().clone();
                let body: serde_json::Value = test::read_body_json(response).await;
                eprintln!(
                    "4495 runtime_bytes={} file_bytes={} subtree={} status={} body={body}",
                    runtime.len(),
                    limits.file_bytes,
                    subtree,
                    status
                );
                assert_eq!(status, StatusCode::OK);
                let nodes = body["nodes"].as_array().unwrap();
                assert_eq!(nodes.len(), if subtree == &root.id { 2 } else { 1 });
                if oversized {
                    assert_eq!(
                        diagnostic_headers
                            .get("bamboo-actor-runtime-status")
                            .unwrap(),
                        "unavailable"
                    );
                    assert_eq!(
                        diagnostic_headers
                            .get("bamboo-actor-runtime-reason")
                            .unwrap(),
                        "source_file_limit"
                    );
                    assert_eq!(
                        diagnostic_headers
                            .get("bamboo-actor-runtime-source")
                            .unwrap()
                            .to_str()
                            .unwrap(),
                        root.id.as_str()
                    );
                    assert_eq!(
                        diagnostic_headers
                            .get("bamboo-actor-runtime-file-limit")
                            .unwrap()
                            .to_str()
                            .unwrap(),
                        limits.file_bytes.to_string()
                    );
                    assert_eq!(
                        diagnostic_headers
                            .get("bamboo-actor-runtime-observed-bytes")
                            .unwrap()
                            .to_str()
                            .unwrap(),
                        runtime.len().to_string()
                    );
                } else {
                    assert!(!diagnostic_headers.contains_key("bamboo-actor-runtime-status"));
                }
                let expected_top = [
                    "schema_version",
                    "root_actor_id",
                    "subtree_actor_id",
                    "snapshot_id",
                    "stream_cursor",
                    "refresh_after_ms",
                    "nodes",
                ];
                assert_eq!(body.as_object().unwrap().len(), expected_top.len());
                assert!(expected_top.iter().all(|key| body.get(*key).is_some()));
                for node in nodes {
                    if oversized {
                        for field in [
                            "logical_state",
                            "placement_class",
                            "activation",
                            "local_task",
                        ] {
                            assert!(node[field].is_null(), "{node}");
                        }
                    } else {
                        assert_eq!(node["logical_state"], "active", "{node}");
                        assert_eq!(node["activation"]["status"], "running", "{node}");
                    }
                    // The actual embedded client rejects ANY extra v2 key.
                    let expected = [
                        "actor_id",
                        "parent_actor_id",
                        "root_actor_id",
                        "depth",
                        "title",
                        "role",
                        "logical_state",
                        "placement_class",
                        "revision",
                        "activation",
                        "local_task",
                    ];
                    assert_eq!(node.as_object().unwrap().len(), expected.len());
                    assert!(expected.iter().all(|key| node.get(*key).is_some()));
                }
                let refresh = test::call_service(
                    &app,
                    test::TestRequest::get()
                        .uri(&uri)
                        .peer_addr("127.0.0.1:1234".parse().unwrap())
                        .insert_header((header::HOST, "localhost"))
                        .insert_header((header::ACCEPT, ACTOR_SNAPSHOT_V2_MEDIA_TYPE))
                        .insert_header((
                            header::IF_NONE_MATCH,
                            diagnostic_headers.get(header::ETAG).unwrap().clone(),
                        ))
                        .to_request(),
                )
                .await;
                assert_eq!(refresh.status(), StatusCode::NOT_MODIFIED);
                assert_eq!(
                    refresh.headers().get("bamboo-actor-runtime-status"),
                    diagnostic_headers.get("bamboo-actor-runtime-status")
                );
                assert_eq!(
                    refresh.headers().get("bamboo-actor-runtime-observed-bytes"),
                    diagnostic_headers.get("bamboo-actor-runtime-observed-bytes")
                );
                let legacy = test::call_service(
                    &app,
                    test::TestRequest::get()
                        .uri(&uri)
                        .peer_addr("127.0.0.1:1234".parse().unwrap())
                        .insert_header((header::HOST, "localhost"))
                        .insert_header((header::ACCEPT, "application/json"))
                        .to_request(),
                )
                .await;
                assert_eq!(
                    legacy.status(),
                    if oversized {
                        StatusCode::PAYLOAD_TOO_LARGE
                    } else {
                        StatusCode::OK
                    }
                );
            }
            assert_eq!(std::fs::read(&runtime_path).unwrap(), runtime);
            assert_eq!(std::fs::read(&child_runtime).unwrap(), child_before);
        }
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn v1_runtime_budget_and_v2_unavailable_diagnostics_remain_distinct() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x37; 32]);
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let state = web::Data::new(AppState::new(home.clone()).await.unwrap());
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::agent_routes),
        )
        .await;
        for (actor_id, bytes, expected_status) in [
            ("large-runtime", 768 * 1024, StatusCode::OK),
            (
                "over-budget-runtime",
                1024 * 1024,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
        ] {
            let mut root = Session::new(actor_id, "model");
            root.metadata.insert(
                "test-private-context".into(),
                format!("PRIVATE-RUNTIME-CONTEXT{}", "x".repeat(bytes)),
            );
            state.session_store.save_session(&root).await.unwrap();
            let runtime = home.join("sessions").join(actor_id).join("runtime.json");
            let persisted = std::fs::read(&runtime).unwrap();
            assert!(persisted.len() > 512 * 1024);
            assert_eq!(
                persisted.len() <= 1024 * 1024,
                expected_status == StatusCode::OK
            );
            let uri = format!("/api/v1/actors/{actor_id}/snapshot");
            for version in [Version::V1, Version::V2] {
                let expected_status = if version == Version::V2 {
                    StatusCode::OK
                } else {
                    expected_status
                };
                let response = test::call_service(
                    &app,
                    test::TestRequest::get()
                        .uri(&uri)
                        .peer_addr("127.0.0.1:1234".parse().unwrap())
                        .insert_header((header::HOST, "localhost"))
                        .insert_header((header::ACCEPT, version.media_type()))
                        .to_request(),
                )
                .await;
                let status = response.status();
                let body = test::read_body(response).await;
                assert_eq!(
                    status,
                    expected_status,
                    "snapshot with {} persisted runtime bytes: {}",
                    persisted.len(),
                    String::from_utf8_lossy(&body)
                );
                assert!(!std::str::from_utf8(&body)
                    .unwrap()
                    .contains("PRIVATE-RUNTIME-CONTEXT"));
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["schema_version"], version.schema());
                if status == StatusCode::OK {
                    assert_eq!(body["nodes"].as_array().unwrap().len(), 1);
                    assert_eq!(body["nodes"][0]["actor_id"], actor_id);
                } else {
                    assert_eq!(body["error"], crate::error::error_value("budget_exceeded"));
                }
            }
            assert_eq!(std::fs::read(runtime).unwrap(), persisted);
        }
    }

    #[actix_web::test]
    async fn corrupt_and_unsupported_authority_return_private_typed_errors_without_writes() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x37; 32]);
        let bootstrap = tempfile::tempdir().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let mut state = AppState::new(bootstrap.path().canonicalize().unwrap())
            .await
            .unwrap();
        // Startup FTS maintenance retains its original empty store. Give the
        // real gateway a separate real store so it cannot race this witness.
        let store = std::sync::Arc::new(
            bamboo_storage::SessionStoreV2::new(home.clone())
                .await
                .unwrap(),
        );
        state.storage = store.clone();
        state.session_store = store;
        let state = web::Data::new(state);
        let root = Session::new("private-error-root", "PRIVATE-MODEL");
        state.session_store.save_session(&root).await.unwrap();
        state.session_store.flush_search_index().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::agent_routes),
        )
        .await;
        let request = || {
            test::TestRequest::get()
                .uri("/api/v1/actors/private-error-root/snapshot")
                .peer_addr("127.0.0.1:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
                .to_request()
        };
        let healthy = test::call_service(&app, request()).await;
        assert_eq!(healthy.status(), StatusCode::OK);
        let source = home.join("sessions/private-error-root/session.json");
        let runtime = home.join("sessions/private-error-root/runtime.json");
        let main_before = std::fs::read(&source).unwrap();
        let runtime_before = std::fs::read(&runtime).unwrap();
        for (path, replacement, expected_status, expected_code) in [
            (
                &runtime,
                b"{\"lease_owner\":\"PRIVATE-HOST\",\"endpoint\":\"PRIVATE-ENDPOINT\",".to_vec(),
                StatusCode::CONFLICT,
                "inconsistent_authority",
            ),
            (
                &source,
                serde_json::to_vec(&root).unwrap(), // Unsupported unframed legacy Main.
                StatusCode::NOT_IMPLEMENTED,
                "unsupported_authority",
            ),
        ] {
            std::fs::write(&source, &main_before).unwrap();
            std::fs::write(&runtime, &runtime_before).unwrap();
            std::fs::write(path, replacement).unwrap();
            let before = snapshot_durable_files(&home);
            let response = test::call_service(&app, request()).await;
            assert_eq!(response.status(), expected_status);
            assert!(response.headers().get(header::ETAG).is_none());
            let bytes = test::read_body(response).await;
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                body,
                serde_json::json!({
                    "schema_version": ACTOR_SNAPSHOT_SCHEMA_VERSION,
                    "error": crate::error::error_value(expected_code)
                })
            );
            let text = std::str::from_utf8(&bytes).unwrap();
            for private in ["PRIVATE", root.id.as_str(), home.to_str().unwrap()] {
                assert!(!text.contains(private));
            }
            state.session_store.flush_search_index().await;
            assert_eq!(snapshot_durable_files(&home), before);
        }
        std::fs::write(&source, main_before).unwrap();
        std::fs::write(&runtime, runtime_before).unwrap();
        let restored = test::call_service(&app, request()).await;
        assert_eq!(restored.status(), StatusCode::OK);
    }

    #[actix_web::test]
    async fn only_explicit_preferred_inspector_ranges_admit_large_host_snapshots() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x37; 32]);
        let temp = tempfile::tempdir().unwrap();
        let state = web::Data::new(
            AppState::new(temp.path().canonicalize().unwrap())
                .await
                .unwrap(),
        );
        let root = Session::new("inspector", "model");
        state.session_store.save_session(&root).await.unwrap();
        for n in 0..256 {
            let child = Session::new_child_of(format!("child-{n}"), &root, "model", "Child");
            state.session_store.save_session(&child).await.unwrap();
        }
        let app = test::init_service(
            App::new()
                .app_data(state)
                .route("/api/v1/actors/{root_id}/snapshot", web::get().to(handler)),
        )
        .await;
        let v2 = ACTOR_SNAPSHOT_V2_MEDIA_TYPE;
        let inspector = format!("{v2};profile=inspector");
        let too_large = StatusCode::PAYLOAD_TOO_LARGE;
        for (accept, expected, schema) in [
            ("application/json".to_owned(), too_large, 1),
            (v2.to_owned(), too_large, 2),
            (format!("{inspector};q=0, {v2}"), too_large, 2),
            (format!("{inspector};q=0.5, {v2}"), too_large, 2),
            (format!("{v2};profile=other, {v2}"), too_large, 2),
            (
                format!("{inspector}, {v2}, application/json;q=0.9"),
                StatusCode::OK,
                2,
            ),
        ] {
            let req = test::TestRequest::get()
                .uri("/api/v1/actors/inspector/snapshot")
                .peer_addr("127.0.0.1:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
                .insert_header((header::ACCEPT, accept))
                .to_request();
            let response = test::call_service(&app, req).await;
            assert_eq!(response.status(), expected);
            if schema == 2 {
                assert_eq!(response.headers().get(header::CONTENT_TYPE).unwrap(), v2);
            }
            let body: serde_json::Value = test::read_body_json(response).await;
            assert_eq!(body["schema_version"], schema);
            if expected == StatusCode::OK {
                assert_eq!(body["nodes"].as_array().unwrap().len(), 257);
            } else {
                assert!(body.get("nodes").is_none());
            }
        }
    }

    #[actix_web::test]
    async fn snapshot_v2_negotiation_is_opt_in_with_isolated_etags_and_native_none_placement() {
        use bamboo_domain::{
            ActorActivationClaim, ActorControlPlaneBinding, ActorDirectoryPort,
            ActorPlacementIntent, ChildActorRuntimeSave, ChildActorRuntimeWrite,
        };
        let _key = bamboo_config::encryption::set_test_encryption_key([0x37; 32]);
        let temp = tempfile::tempdir().unwrap();
        let state = web::Data::new(
            AppState::new(temp.path().canonicalize().unwrap())
                .await
                .unwrap(),
        );
        let root = Session::new("negotiation-root", "PRIVATE-MODEL");
        let mut child =
            Session::new_child_of("negotiation-child", &root, "PRIVATE-MODEL", "Native Child");
        state.session_store.save_session(&root).await.unwrap();
        state.session_store.save_session(&child).await.unwrap();
        state.session_store.ensure_actor(&child.id).await.unwrap();
        state
            .session_store
            .bind_control_plane(
                &child.id,
                ActorControlPlaneBinding {
                    policy_revision: None,
                    placement_intent: Some(ActorPlacementIntent::Local),
                },
            )
            .await
            .unwrap();
        let now = chrono::Utc::now();
        let activation = state
            .session_store
            .claim_activation(&ActorActivationClaim {
                actor_id: child.id.clone(),
                run_id: "PRIVATE-RUN".into(),
                lease_owner: "PRIVATE-HOST".into(),
                lease_expires_at: now + chrono::Duration::minutes(5),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        state
            .session_store
            .start_activation(&activation.fence(), chrono::Utc::now())
            .await
            .unwrap();
        for (key, value) in [
            ("runtime.local_task.state", "running".to_string()),
            ("runtime.local_task.run_id", activation.run_id.clone()),
            (
                "runtime.local_task.child_birth",
                child.created_at.to_rfc3339(),
            ),
            (
                "runtime.local_task.observed_at",
                chrono::Utc::now().to_rfc3339(),
            ),
            ("runtime.kind", "external".into()),
            ("external.protocol", "actor".into()),
            ("external.agent_id", "local-actor".into()),
        ] {
            child.metadata.insert(key.into(), value);
        }
        let owner = ChildActorRuntimeWrite::from_session(activation.fence(), &child).unwrap();
        state
            .session_store
            .save_child_actor_runtime(ChildActorRuntimeSave {
                owner: &owner,
                session: &mut child,
                runtime_only: true,
                inherited: None,
                finalized_wait: None,
                input: None,
                publish: std::sync::Arc::new(|_| {}),
            })
            .await
            .unwrap();
        let expected = state
            .session_store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &root.id,
                &child.id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap();
        let expected_bytes = serde_json::to_vec(&expected).unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .route("/api/v1/actors/{root_id}/snapshot", web::get().to(handler)),
        )
        .await;
        let uri = "/api/v1/actors/negotiation-root/snapshot?subtree_id=negotiation-child";
        let request = || {
            test::TestRequest::get()
                .uri(uri)
                .peer_addr("127.0.0.1:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
        };
        let response = test::call_service(&app, request().to_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(header::VARY).unwrap(), "Accept");
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        let v1_etag = response
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            test::read_body(response).await.as_ref(),
            expected_bytes.as_slice()
        );
        assert!(v1_etag.starts_with("\"as1-"));
        for accept in [
            "application/json",
            "*/*",
            "application/vnd.bamboo.actor-snapshot.v3+json",
            "application/vnd.bamboo.actor-snapshot.v2+json;q=0",
            "application/vnd.bamboo.actor-snapshot.v2+json;q=0.5, application/json;q=0.9",
            "application/vnd.bamboo.actor-snapshot.v2+json;q=NaN",
        ] {
            let response = test::call_service(
                &app,
                request()
                    .insert_header((header::ACCEPT, accept))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers().get(header::ETAG).unwrap(),
                v1_etag.as_str()
            );
            assert_eq!(
                test::read_body(response).await.as_ref(),
                expected_bytes.as_slice()
            );
        }
        let accept = "application/vnd.bamboo.actor-snapshot.v2+json, application/json;q=0.9";
        let response = test::call_service(
            &app,
            request()
                .insert_header((header::ACCEPT, accept))
                .insert_header((header::IF_NONE_MATCH, v1_etag.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(header::VARY).unwrap(), "Accept");
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            ACTOR_SNAPSHOT_V2_MEDIA_TYPE
        );
        let v2_etag = response
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        assert!(v2_etag.starts_with("\"as2-"));
        let body: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(body["schema_version"], 2);
        assert_eq!(body["nodes"][0]["placement_class"], serde_json::Value::Null);
        assert_eq!(body["nodes"][0]["local_task"]["state"], "running");
        assert_eq!(
            body["nodes"][0]["local_task"]["reason"],
            serde_json::Value::Null
        );
        assert_eq!(body["nodes"][0]["activation"]["status"], "running");
        assert_eq!(
            body["stream_cursor"],
            serde_json::json!(expected.stream_cursor)
        );
        assert!((30001..=300000).contains(&body["refresh_after_ms"].as_u64().unwrap()));
        assert!(!body.to_string().contains("PRIVATE"));
        for (media, tag, content_type) in [
            ("application/json", &v1_etag, "application/json"),
            (accept, &v2_etag, ACTOR_SNAPSHOT_V2_MEDIA_TYPE),
        ] {
            let response = test::call_service(
                &app,
                request()
                    .insert_header((header::ACCEPT, media))
                    .insert_header((header::IF_NONE_MATCH, tag.as_str()))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
            assert_eq!(response.headers().get(header::ETAG).unwrap(), tag.as_str());
            assert_eq!(response.headers().get(header::VARY).unwrap(), "Accept");
            assert_eq!(
                response.headers().get(header::CONTENT_TYPE).unwrap(),
                content_type
            );
            assert!(test::read_body(response).await.is_empty());
        }
        let cross_version = test::call_service(
            &app,
            request()
                .insert_header((header::IF_NONE_MATCH, v2_etag))
                .to_request(),
        )
        .await;
        assert_eq!(cross_version.status(), StatusCode::OK);
        let invalid = test::call_service(
            &app,
            request()
                .uri("/api/v1/actors/negotiation-root/snapshot?schema_version=2")
                .insert_header((header::ACCEPT, accept))
                .to_request(),
        )
        .await;
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            test::read_body_json::<serde_json::Value, _>(invalid).await["schema_version"],
            2
        );
        let denied = test::call_service(
            &app,
            request()
                .peer_addr("203.0.113.9:1234".parse().unwrap())
                .insert_header((header::ACCEPT, accept))
                .to_request(),
        )
        .await;
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(denied.headers().get(header::VARY).unwrap(), "Accept");
    }

    fn snapshot_durable_files(
        home: &std::path::Path,
    ) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
        fn walk(
            directory: &std::path::Path,
            files: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
        ) {
            for entry in std::fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                if entry.file_type().unwrap().is_dir() {
                    files.insert(path.clone(), vec![]);
                    walk(&path, files);
                } else {
                    assert!(entry.file_type().unwrap().is_file());
                    files.insert(path.clone(), std::fs::read(&path).unwrap());
                }
            }
        }
        let mut files = Default::default();
        walk(home, &mut files);
        files
    }
}
