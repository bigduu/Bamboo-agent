use super::*;
use wiremock::{
    matchers::{header, path},
    Mock, MockServer, ResponseTemplate,
};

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
