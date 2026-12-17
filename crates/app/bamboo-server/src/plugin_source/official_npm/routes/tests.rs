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
    assert!(npm
        .fetch(&Archive {
            total: 0,
            integrity: "sha512-wrong"
        })
        .await
        .is_none());
}
