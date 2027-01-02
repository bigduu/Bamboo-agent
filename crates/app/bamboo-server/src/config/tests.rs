use super::*;
use actix_web::{http::StatusCode, HttpResponse};

#[test]
fn rate_limiter_config_clamps_degenerate_values() {
    let _ = rate_limiter_config(0, 0, None, false);
    let _ = rate_limiter_config(1000, 1, None, true);
}

#[test]
fn only_loopback_binds_can_skip_the_rate_limiter() {
    for (bind, loopback) in [
        ("127.0.0.1", true),
        ("localhost", true),
        ("::1", true),
        ("127.0.0.2", true),
        ("127.255.255.255", true),
        ("[::1]", true),
        ("LOCALHOST", true),
        (" [localhost] ", true),
        ("0.0.0.0", false),
        ("192.168.1.10", false),
        ("::", false),
        ("127.0.0.1:9562", false),
    ] {
        assert_eq!(is_loopback_bind(bind), loopback, "{bind}");
        assert_eq!(
            require_limiter_for_nonloopback(bind, false).is_ok(),
            loopback,
            "{bind}"
        );
        assert!(
            require_limiter_for_nonloopback(bind, true).is_ok(),
            "{bind}"
        );
    }
}

#[actix_web::test]
async fn immutable_cache_headers_follow_the_asset_path_prefix() {
    use actix_web::test;

    let app = test::init_service(
        App::new()
            .wrap(actix_web::middleware::from_fn(add_asset_cache_headers))
            .default_service(web::to(HttpResponse::Ok)),
    )
    .await;

    let immutable = Some("public, max-age=31536000, immutable");
    for (path, expected) in [
        ("/assets/main-abc123.css", immutable),
        ("/assets/plain.css", immutable),
        ("/assets", None),
        ("/index.html", None),
        ("/api/v1/assets/icon.svg", None),
    ] {
        let req = crate::test_http::get(path);
        let res = test::call_service(&app, req).await;
        assert_eq!(
            res.headers()
                .get(header::CACHE_CONTROL)
                .map(|value| value.to_str().unwrap()),
            expected,
            "{path}"
        );
    }
}

#[actix_web::test]
async fn rate_limiter_throttles_with_429_after_burst() {
    use actix_web::test;

    let conf = rate_limiter_config(1, 2, None, false);
    let app = test::init_service(
        App::new()
            .wrap(RateLimit::new(&conf))
            .route("/", web::get().to(HttpResponse::Ok)),
    )
    .await;

    let client = ([203, 0, 113, 7], 9999).into();
    let other = ([198, 51, 100, 9], 8888).into();
    for (peer, expected) in [
        (client, StatusCode::OK),
        (client, StatusCode::OK),
        (client, StatusCode::TOO_MANY_REQUESTS),
        (other, StatusCode::OK),
    ] {
        let req = test::TestRequest::get().peer_addr(peer).to_request();
        assert_eq!(
            test::call_service(&app, req).await.status(),
            expected,
            "{peer}"
        );
    }
}

#[actix_web::test]
async fn client_ip_uses_the_trusted_entry_or_falls_back_to_the_peer() {
    use actix_web::test;
    use std::net::{Ipv4Addr, SocketAddr};

    let direct = Ipv4Addr::new(203, 0, 113, 7);
    let proxy = Ipv4Addr::new(10, 0, 0, 1);
    let client = Ipv4Addr::new(2, 2, 2, 2);
    for (hops, peer, lines, expected) in [
        (0, direct, &["1.2.3.4"][..], direct),
        (1, proxy, &["1.1.1.1, 2.2.2.2"], client),
        (2, proxy, &["1.1.1.1, 2.2.2.2, 3.3.3.3"], client),
        (2, proxy, &["9.9.9.9"], proxy),
        (2, proxy, &["1.1.1.1, invalid, 2.2.2.2"], proxy),
        (2, proxy, &[], proxy),
        (1, proxy, &["1.1.1.1", "2.2.2.2"], client),
        (2, proxy, &["1.1.1.1, 2.2.2.2,", " ,3.3.3.3"], client),
    ] {
        let extractor = ClientIpKeyExtractor {
            trusted_hops: NonZeroUsize::new(hops),
        };
        let mut request = test::TestRequest::get().peer_addr(SocketAddr::from((peer, 5000)));
        for line in lines {
            request = request.append_header(("x-forwarded-for", *line));
        }
        let key = extractor.extract(&request.to_srv_request()).unwrap();
        assert_eq!(key, expected, "trusted hops {hops}, XFF {lines:?}");
    }
}

#[test]
fn parse_forwarded_ip_handles_bare_port_and_bracketed_forms() {
    use std::net::{Ipv4Addr, Ipv6Addr};

    assert_eq!(
        parse_forwarded_ip("1.2.3.4"),
        Some(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)))
    );
    assert_eq!(
        parse_forwarded_ip("1.2.3.4:5678"),
        Some(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)))
    );
    assert_eq!(
        parse_forwarded_ip("[::1]:9000"),
        Some(IpAddr::V6(Ipv6Addr::LOCALHOST))
    );
    assert_eq!(
        parse_forwarded_ip("[::1]"),
        Some(IpAddr::V6(Ipv6Addr::LOCALHOST))
    );
    assert_eq!(parse_forwarded_ip("[1.2.3.4:5678]"), None);
    assert_eq!(parse_forwarded_ip("not-an-ip"), None);
}

#[test]
fn rate_limit_keys_preserve_ipv4_and_the_first_56_bits_of_ipv6() {
    let v4 = IpAddr::from([1, 2, 3, 4]);
    assert_eq!(mask_ipv6_to_56_bits(v4), v4);
    let v6 = "2001:db8:1:ab02:3:4:5:6".parse().unwrap();
    let prefix: IpAddr = "2001:db8:1:ab00::".parse().unwrap();
    assert_eq!(mask_ipv6_to_56_bits(v6), prefix);
}

#[actix_web::test]
async fn cors_exposes_session_etag_for_every_bind_mode() {
    use crate::routes::configure_routes;
    use crate::AppState;
    use actix_web::http::{header, Method, StatusCode};
    use actix_web::{test, App};
    use bamboo_agent_core::Session;
    use tempfile::tempdir;

    let temp_dir = tempdir().expect("tempdir");
    bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
    let state = AppState::test_data(temp_dir.path()).await;
    const CHAT_HEADERS: &str = concat!(
        "content-type, idempotency-key, bamboo-input-id, ",
        "bamboo-ingress-seq, bamboo-session-created-at"
    );
    let session_id = "cors-etag-session";
    let session_path = format!("/api/v1/sessions/{session_id}");
    let stop_path = format!("{session_path}/stop");
    let mut session = Session::new(session_id, "model");
    state.save_and_cache_session(&mut session).await;

    for (bind_addr, origin) in [
        ("127.0.0.1", "http://127.0.0.1:1420"),
        ("0.0.0.0", "http://127.0.0.1:1420"),
        ("localhost", "tauri://localhost"),
        ("0.0.0.0", "https://tauri.localhost"),
        ("192.0.2.10", "http://192.0.2.10:1420"),
    ] {
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .wrap(build_cors(bind_addr, 9562))
                .configure(configure_routes),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&session_path)
                .insert_header((header::ORIGIN, origin))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK, "bind {bind_addr}");
        assert_eq!(
            response
                .headers()
                .get(header::ETAG)
                .and_then(|value| value.to_str().ok()),
            Some("\"0\""),
            "the real session response must still carry its CAS token for bind {bind_addr}"
        );

        let exposed = response
            .headers()
            .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .collect::<Vec<_>>();
        let expected = [
            "etag",
            "x-frame-seq",
            "x-tab-id",
            "x-page-epoch",
            "x-viewport-width",
            "x-viewport-height",
            "bamboo-input-id",
            "bamboo-ingress-seq",
            "bamboo-session-created-at",
            "bamboo-output-scope",
            "bamboo-run-id",
        ];
        assert_eq!(
            exposed.len(),
            expected.len(),
            "only the expected response headers are exposed for bind {bind_addr}; exposed={exposed:?}"
        );
        for name in expected {
            assert!(
                exposed.iter().any(|value| value.eq_ignore_ascii_case(name)),
                "{name} must be browser-readable for bind {bind_addr}; exposed={exposed:?}"
            );
        }

        for (method, path, requested) in [
            ("PATCH", session_path.as_str(), "content-type, if-match"),
            ("POST", "/api/v1/chat", CHAT_HEADERS),
            ("POST", stop_path.as_str(), "bamboo-run-id"),
        ] {
            let preflight = test::call_service(
                &app,
                test::TestRequest::default()
                    .method(Method::OPTIONS)
                    .uri(path)
                    .insert_header((header::ORIGIN, origin))
                    .insert_header((header::ACCESS_CONTROL_REQUEST_METHOD, method))
                    .insert_header((header::ACCESS_CONTROL_REQUEST_HEADERS, requested))
                    .to_request(),
            )
            .await;
            assert_eq!(
                preflight.status(),
                StatusCode::OK,
                "{bind_addr} {method} {path}"
            );
            let allowed = preflight
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
                .unwrap()
                .to_str()
                .unwrap();
            for name in requested.split(',').map(str::trim) {
                assert!(
                    allowed
                        .split(',')
                        .any(|value| value.trim().eq_ignore_ascii_case(name)),
                    "{bind_addr} {method} {path} must allow {name}, got {allowed}"
                );
            }
        }
    }

    state.shutdown().await;
}

async fn probe_cors_and_preflight<B>(
    app: &impl actix_web::dev::Service<
        actix_http::Request,
        Response = ServiceResponse<B>,
        Error = actix_web::Error,
    >,
) -> (bool, StatusCode) {
    use actix_web::test;

    let request = || {
        test::TestRequest::default()
            .peer_addr(([203, 0, 113, 7], 9999).into())
            .insert_header((header::ORIGIN, "http://localhost:5173"))
    };
    let first = test::call_service(app, request().to_request()).await;
    assert_eq!(first.status(), StatusCode::OK);
    let throttled = test::call_service(app, request().to_request()).await;
    assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
    let readable = throttled
        .headers()
        .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN);

    let preflight = request()
        .method(actix_web::http::Method::OPTIONS)
        .insert_header((header::ACCESS_CONTROL_REQUEST_METHOD, "GET"))
        .to_request();
    (readable, test::call_service(app, preflight).await.status())
}

#[actix_web::test]
async fn governor_inside_cors_makes_429_cors_readable_and_exempts_preflight() {
    let conf = rate_limiter_config(1, 1, None, false);
    let app = actix_web::test::init_service(
        wrap_governor_and_cors(App::new(), &conf, true, "0.0.0.0", 9562)
            .route("/", web::get().to(HttpResponse::Ok)),
    )
    .await;
    let (readable, preflight) = probe_cors_and_preflight(&app).await;
    assert!(readable);
    assert_eq!(preflight, StatusCode::OK);
}

#[actix_web::test]
async fn governor_outside_cors_regression_drops_cors_and_throttles_preflight() {
    let conf = rate_limiter_config(1, 1, None, false);
    let app = actix_web::test::init_service(
        App::new()
            .wrap(build_cors("0.0.0.0", 9562))
            .wrap(RateLimit::new(&conf))
            .route("/", web::get().to(HttpResponse::Ok)),
    )
    .await;
    let (readable, preflight) = probe_cors_and_preflight(&app).await;
    assert!(!readable);
    assert_eq!(preflight, StatusCode::TOO_MANY_REQUESTS);
}

#[test]
fn default_csp_allows_browser_frames_without_relaxing_scripts() {
    let csp = default_csp(&[]);
    assert!(csp.contains("frame-src 'self' http://127.0.0.1:4317 http://localhost:4317;"));
    assert!(csp.contains("frame-ancestors 'none';"));
    assert!(csp.contains("script-src 'self'"));
    assert!(csp.contains("style-src 'self' 'unsafe-inline'"));
    assert!(csp.contains("img-src 'self' data: blob: https:;"));
    assert!(csp.contains("media-src 'self' blob:;"));
    assert!(!csp.contains("unsafe-eval"));
}

#[test]
fn connect_src_append_normalizes_explicit_origins() {
    let sources = parse_csp_connect_src_append(
        "https://bodhi.bigduu.com:9562, http://bodhi.bigduu.com:9562/, https://[::ffff:7f00:1]:443",
    );
    assert_eq!(
        sources,
        vec![
            "https://bodhi.bigduu.com:9562".to_string(),
            "http://bodhi.bigduu.com:9562".to_string(),
            "https://[::ffff:127.0.0.1]".to_string(),
        ]
    );
}

#[test]
fn append_connect_src_sources_extends_default_csp() {
    let csp = default_csp(&[
        "https://one.example".to_string(),
        "https://bodhi.bigduu.com:9562".to_string(),
        "http://bodhi.bigduu.com:9562".to_string(),
        "https://one.example".to_string(),
        "https://two.example".to_string(),
    ]);

    assert_eq!(
        csp,
        default_csp(&[]).replace(
            "; form-action",
            " https://one.example https://two.example; form-action"
        )
    );
}

#[test]
fn csp_prefers_the_override_then_the_extended_policy_then_the_builtin_policy() {
    let invalid = "default-src 'self'\nscript-src 'self'";
    let extra = "https://extra.example";
    let policy = resolve_csp_header_value(Some("default-src 'none'"), extra);
    assert_eq!(policy, "default-src 'none'");

    let extended = resolve_csp_header_value(Some(invalid), extra);
    assert_eq!(extended, default_csp(&[extra.to_owned()]));

    let fallback = resolve_csp_header_value(Some(invalid), "bad\0source");
    assert_eq!(fallback, default_csp(&[]));
    let rendered = fallback.to_str().unwrap();
    assert!(rendered.contains("connect-src 'self' ws: wss:"));
    assert!(rendered.contains("http://127.0.0.1:*"));
    assert!(rendered.contains("http://localhost:*"));
    assert!(rendered.contains("http://bodhi.bigduu.com:9562"));
    assert!(rendered.contains("https://bodhi.bigduu.com:9562"));
    assert!(rendered.contains("style-src 'self' 'unsafe-inline'"));
}

#[test]
fn cors_allowlist_matches_origins_hosts_and_subdomains_alongside_the_bind() {
    let allow = CorsAllowlist::for_bind(
        "internal.example",
        "https://APP.example.com/, app2.example.com, *.example.net , http://localhost:5173",
    );
    for origin in [
        "https://app.example.com",
        "https://app.example.com:443",
        "http://app2.example.com:5173",
        "https://x.example.net",
        "http://localhost:5173",
        "https://internal.example:8443",
    ] {
        assert!(allow.allows(origin), "{origin}");
    }
    for origin in [
        "http://app.example.com",
        "https://example.net",
        "https://notexample.net",
        "https://evil.com",
        "http://localhost:5174",
    ] {
        assert!(!allow.allows(origin), "{origin}");
    }
}

#[test]
fn local_cors_defaults_depend_on_the_literal_bind() {
    for bind in ["127.0.0.1", "localhost", "::1", "0.0.0.0"] {
        let allow = CorsAllowlist::for_bind(bind, "https://extra.example");
        assert!(allow.allows("tauri://localhost"), "{bind}");
        assert!(allow.allows("https://extra.example"), "{bind}");
    }
    for bind in ["127.0.0.2", "[::1]", "LOCALHOST"] {
        let allow = CorsAllowlist::for_bind(bind, "");
        assert!(is_loopback_bind(bind), "{bind}");
        assert!(!allow.allows("https://tauri.localhost"), "{bind}");
        assert!(allow.allows(&format!("http://{bind}:1234")), "{bind}");
    }
}

#[test]
fn local_dev_origin_allows_mac_local_and_bodhi_domain() {
    assert!(is_local_dev_origin("http://mac.local:1420"));
    assert!(is_local_dev_origin("https://mac.local:1420"));
    assert!(is_local_dev_origin("http://bodhi.bigduu.com:9562"));
    assert!(is_local_dev_origin("https://bodhi.bigduu.com:9562"));
    assert!(!is_local_dev_origin("http://evil.com:1420"));
}
