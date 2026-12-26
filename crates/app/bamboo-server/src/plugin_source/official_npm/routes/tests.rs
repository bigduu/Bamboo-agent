use super::*;
use wiremock::{
    matchers::{header, path},
    Mock, MockServer, ResponseTemplate,
};

// Do not initialize a warning callsite on another runtime while the
// thread-local subscriber below is capturing the same transfer failure.
static LOGGED_TRANSFERS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[test]
fn only_two_decisive_consistent_wins_switch_sources() {
    let ms = |n| Some(Duration::from_millis(n));
    let fast = [ms(300), ms(180), ms(240)];
    assert_eq!(choose(fast, fast), 1);
    for inconclusive in [
        [ms(230), ms(160), None],
        [ms(500), ms(395), None],
        [ms(300), ms(180), ms(190)],
        [ms(300), ms(240), ms(180)],
        [None, ms(180), None],
        [None; 3],
    ] {
        assert_eq!(choose(fast, inconclusive), OFFICIAL);
    }
    let offline = [None, None, ms(200)];
    assert_eq!(choose(offline, offline), 2);
}

fn route(server: &MockServer, source: &'static str) -> Route {
    Route {
        client: Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
        url: format!("{}/{source}", server.uri()),
        source,
        cdn: None,
    }
}

#[tokio::test]
async fn faster_mirror_is_probed_twice_and_bad_hash_falls_back_to_npm() {
    let _capture = LOGGED_TRANSFERS.lock().await;
    let server = MockServer::start().await;
    let body = vec![31u8, 139, 8, 0];
    let hash = sha256_hex(&body);
    let pin = Archive {
        total: 4,
        integrity: &hash,
    };
    for (source, latency) in [("npm", 180), ("tencent", 0)] {
        Mock::given(path(format!("/{source}")))
            .and(header("Range", "bytes=0-3"))
            .respond_with(
                ResponseTemplate::new(206)
                    .insert_header("Content-Range", "bytes 0-3/4")
                    .set_body_bytes(body.clone())
                    .set_delay(Duration::from_millis(latency)),
            )
            .expect(2)
            .mount(&server)
            .await;
        let payload = if source == "npm" {
            body.clone()
        } else {
            vec![0u8; 4]
        };
        Mock::given(path(format!("/{source}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(payload))
            .expect(1)
            .mount(&server)
            .await;
    }
    let result = transfer(vec![route(&server, "npm"), route(&server, "tencent")], &pin)
        .await
        .unwrap();
    assert_eq!(result, (body, "npm"));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests[4].url.path(), "/tencent");
}

#[tokio::test]
async fn fixed_source_never_probes_or_follows_unrelated_redirects() {
    let _capture = LOGGED_TRANSFERS.lock().await;
    let server = MockServer::start().await;
    let mut fixed = route(&server, "npmmirror");
    fixed.cdn = Some(format!("{}/correct", server.uri()));
    Mock::given(path("/npmmirror"))
        .respond_with(
            ResponseTemplate::new(302).insert_header("Location", format!("{}/wrong", server.uri())),
        )
        .mount(&server)
        .await;
    assert!(transfer(
        vec![fixed],
        &Archive {
            total: 4,
            integrity: "invalid"
        }
    )
    .await
    .is_err());
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].headers.contains_key(RANGE));
}

#[tokio::test]
async fn future_archives_require_matching_npm_integrity_without_a_compiled_length() {
    let server = MockServer::start().await;
    let data = b"fixture package";
    Mock::given(path("/npm"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(data.to_vec()))
        .mount(&server)
        .await;
    let npm = route(&server, "npm");
    let hash = format!("sha512-{}", STANDARD.encode(Sha512::digest(data)));
    assert_eq!(
        npm.fetch(&Archive {
            total: 0,
            integrity: &hash
        })
        .await
        .unwrap(),
        data
    );
    assert_eq!(
        npm.fetch(&Archive {
            total: 0,
            integrity: "sha512-wrong"
        })
        .await,
        Err(FetchError::Integrity(hash))
    );
}

#[tokio::test]
async fn transfer_reports_the_rejection_for_each_source_without_logging_untrusted_text() {
    use std::io::{Read, Seek};

    let _capture = LOGGED_TRANSFERS.lock().await;
    let server = MockServer::start().await;
    let data = b"private-response";
    let expected = format!("sha512-{}", STANDARD.encode(Sha512::digest(b"expected")));
    let actual = format!("sha512-{}", STANDARD.encode(Sha512::digest(data)));
    let pin = Archive {
        total: 0,
        integrity: &expected,
    };
    let mut routes = Vec::new();
    for (source, response) in [
        (
            "npm",
            ResponseTemplate::new(503).set_body_string("private-status"),
        ),
        (
            "tencent",
            ResponseTemplate::new(302)
                .insert_header("Location", "https://example.invalid/private-redirect"),
        ),
        (
            "npmmirror",
            ResponseTemplate::new(200).set_body_bytes(data.to_vec()),
        ),
    ] {
        Mock::given(path(format!("/{source}")))
            .respond_with(response)
            .mount(&server)
            .await;
        let mut candidate = route(&server, source);
        candidate.url.push_str("?token=private-query");
        routes.push(candidate);
    }
    let mut log = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(log.try_clone().unwrap()))
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let error = transfer(routes, &pin).await.unwrap_err().to_string();
    assert!(error.contains("npm, tencent, npmmirror"));
    log.rewind().unwrap();
    let mut output = String::new();
    log.read_to_string(&mut output).unwrap();
    assert!(!output.contains("private-"));
    let warnings: Vec<_> = output
        .lines()
        .filter(|line| line.contains("source="))
        .collect();
    assert_eq!(warnings.len(), 3, "{output}");
    assert!(
        warnings[0].contains("source=\"npm\"")
            && warnings[0].contains("stage=\"http_status\"")
            && warnings[0].contains("status=503"),
        "{output}"
    );
    assert!(
        warnings[1].contains("source=\"tencent\"") && warnings[1].contains("stage=\"redirect\"")
    );
    assert!(
        warnings[2].contains("source=\"npmmirror\"") && warnings[2].contains("stage=\"integrity\"")
    );
    assert!(warnings[2].contains(&format!("expected={expected}")));
    assert!(warnings[2].contains(&format!("actual={actual}")));
}

#[tokio::test]
async fn legacy_archive_rejects_wrong_length_before_comparing_sha256() {
    let server = MockServer::start().await;
    let hash = sha256_hex(b"good");
    let pin = Archive {
        total: 4,
        integrity: &hash,
    };
    for (source, body, expected) in [
        ("short", "bad", FetchError::Download("content_length")),
        ("wrong", "oops", FetchError::Integrity(sha256_hex(b"oops"))),
    ] {
        Mock::given(path(format!("/{source}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(body.as_bytes().to_vec()))
            .mount(&server)
            .await;
        assert_eq!(
            route(&server, source).fetch(&pin).await.unwrap_err(),
            expected
        );
    }
}

#[tokio::test]
async fn cold_peers_make_one_full_download_then_revalidate_each_hit_without_probing() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let data = b"archive";
    let hash = format!("sha512-{}", STANDARD.encode(Sha512::digest(data)));
    let pin = Archive {
        total: 0,
        integrity: &hash,
    };
    Mock::given(path("/tencent"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(120))
                .set_body_bytes(data.to_vec()),
        )
        .expect(2)
        .mount(&server)
        .await;
    let download = || {
        cache::download(
            vec![
                route(&server, "npm"),
                route(&server, "tencent"),
                route(&server, "npmmirror"),
            ],
            &pin,
            "nova",
            Some(dir.path().into()),
            Some("tencent"),
        )
    };
    let (first, peer) = tokio::join!(download(), download());
    for result in [first, peer, download().await] {
        assert_eq!(result.unwrap(), (data.to_vec(), "tencent"));
    }
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].headers.contains_key(RANGE));
    let file = dir.path().join("nova/tencent.tgz");
    std::fs::write(&file, b"damaged").unwrap();
    assert_eq!(download().await.unwrap().0, data);
    assert_eq!(std::fs::read(file).unwrap(), data);
}

#[tokio::test]
async fn preferred_mirror_falls_back_without_probes_or_caching_rejected_bytes() {
    let _capture = LOGGED_TRANSFERS.lock().await;
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let hash = sha256_hex(b"good");
    let pin = Archive {
        total: 4,
        integrity: &hash,
    };
    for (source, body) in [("npm", "good"), ("tencent", "bad!"), ("npmmirror", "bad!")] {
        Mock::given(path(format!("/{source}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(body.as_bytes()))
            .expect(1)
            .mount(&server)
            .await;
    }
    let got = cache::download(
        vec![
            route(&server, "npm"),
            route(&server, "tencent"),
            route(&server, "npmmirror"),
        ],
        &pin,
        "jiandu",
        Some(dir.path().into()),
        Some("npmmirror"),
    )
    .await
    .unwrap();
    assert_eq!(got, (b"good".to_vec(), "npm"));
    let requests = server.received_requests().await.unwrap();
    assert!(requests.iter().all(|r| !r.headers.contains_key(RANGE)));
    assert_eq!(
        requests.iter().map(|r| r.url.path()).collect::<Vec<_>>(),
        ["/npmmirror", "/tencent", "/npm"]
    );
    assert!(!dir.path().join("jiandu/tencent.tgz").exists());
    assert!(!dir.path().join("jiandu/npmmirror.tgz").exists());
}

#[tokio::test]
async fn fixed_custom_and_denied_routes_never_borrow_an_unapproved_archive() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let hash = sha256_hex(b"good");
    let pin = Archive {
        total: 4,
        integrity: &hash,
    };
    let get = |routes| {
        cache::download(
            routes,
            &pin,
            "jiandu",
            Some(dir.path().into()),
            Some("tencent"),
        )
    };
    for (source, count) in [("npm", 1), ("tencent", 1), ("custom", 2)] {
        Mock::given(path(format!("/{source}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"good"))
            .expect(count)
            .mount(&server)
            .await;
        for _ in 0..2 {
            let result = get(vec![route(&server, source)]).await.unwrap();
            assert_eq!(result.1, source);
        }
    }
    assert!(get(vec![]).await.is_err());
    assert!(!dir.path().join("jiandu/custom.tgz").exists());
    assert!(server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .all(|r| !r.headers.contains_key(RANGE)));
}

#[tokio::test]
async fn changed_pin_replaces_the_slot_and_unavailable_storage_is_optional() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let slot = dir.path().join("jiandu/npm.tgz");
    std::fs::create_dir(slot.parent().unwrap()).unwrap();
    std::fs::write(&slot, b"old!").unwrap();
    let hash = sha256_hex(b"new!");
    let pin = Archive {
        total: 4,
        integrity: &hash,
    };
    Mock::given(path("/npm"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"new!"))
        .expect(3)
        .mount(&server)
        .await;
    for root in [Some(dir.path().into()), Some(slot.clone()), None] {
        let result = cache::download(vec![route(&server, "npm")], &pin, "jiandu", root, None)
            .await
            .unwrap();
        assert_eq!(result.0, b"new!");
    }
    assert_eq!(std::fs::read(slot).unwrap(), b"new!");
}

#[tokio::test]
async fn warm_readers_do_not_queue_behind_a_writer_or_probe_through_auto() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let slot = dir.path().join("nova");
    std::fs::create_dir(&slot).unwrap();
    let held = std::fs::File::create(slot.join("download.lock")).unwrap();
    held.try_lock().unwrap();
    std::fs::write(slot.join("tencent.tgz"), b"warm").unwrap();
    let hash = sha256_hex(b"warm");
    let pin = Archive {
        total: 4,
        integrity: &hash,
    };
    let result = timeout(
        Duration::from_secs(3),
        cache::download(
            vec![route(&server, "npm"), route(&server, "tencent")],
            &pin,
            "nova",
            Some(dir.path().into()),
            None,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result, (b"warm".to_vec(), "tencent"));
    assert!(server.received_requests().await.unwrap().is_empty());
}
