use super::*;
use serde_json::{json, Value};
use std::io::Write;

#[actix_web::test]
async fn compression_sweep_uses_the_metrics_route_and_coalesces_overlapping_reads() {
    let home = tempdir().unwrap();
    let state = web::Data::new(AppState::new(home.path().to_owned()).await.unwrap());
    let dir = home.path().join("sessions/root");
    std::fs::create_dir_all(&dir).unwrap();
    let mut file = std::fs::File::create(dir.join("token-usage.jsonl")).unwrap();
    for epoch in 0..4 {
        for round in 0..10 {
            let row = json!({"ts":format!("2026-12-01T00:{epoch:02}:{round:02}Z"),
                "session_id":"root","model":"m","provider":"p","max_context_tokens":100000,
                "model_context_epoch":epoch,"model_context_reset_reason":"compression",
                "input_tokens":18000+round*1000,"summary_tokens":1000});
            writeln!(file, "{row}").unwrap();
        }
    }
    writeln!(file, r#"{{"ts":"2026-12-01T11:00:00Z"}}"#).unwrap();
    writeln!(file, r#"{{"ts":"2026-12-01T11:00:00Z","session_id":"root","model":"m","provider":"p","model_context_epoch":4}}"#).unwrap();
    writeln!(file, r#"{{"ts":"2026-12-01T23:30:00-02:00","session_id":"root","model":"thin","provider":"p","model_context_epoch":0,"max_context_tokens":100000,"total_tokens":14000}}"#).unwrap();
    write!(file, "{{unfinished").unwrap();
    drop(file);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let base = "/api/v1/agent/metrics/compression-threshold-sweep";
    let query = format!("{base}?startDate=2026-12-01&endDate=2026-12-01&candidates=0.8,0.55");
    let first = test::TestRequest::get().uri(&query).to_request();
    let concurrent = test::TestRequest::get().uri(&query).to_request();
    let (a, b): (Value, Value) = tokio::join!(
        test::call_and_read_body_json(&app, first),
        test::call_and_read_body_json(&app, concurrent)
    );
    assert_ne!(a["cached"], b["cached"]);
    assert_eq!(a["scannedAt"], b["scannedAt"]);
    assert!(a["scannedAt"]
        .as_str()
        .unwrap()
        .parse::<chrono::DateTime<chrono::Utc>>()
        .is_ok());
    assert_eq!(a["assumptions"]["timeAxis"], "unavailable");
    assert_eq!(
        a["range"],
        json!({"startDate":"2026-12-01","endDate":"2026-12-01"})
    );
    assert_eq!(a["excluded"]["callsWithoutEpoch"], 1);
    assert_eq!(a["excluded"]["rowsWithoutWindow"], 1);
    let group = &a["groups"][0];
    assert_eq!(group["rounds"], 40);
    assert_eq!(group["recommendation"]["kind"], "band");
    assert_eq!(group["candidates"][0]["triggerRatio"], 0.55);
    assert_eq!(group["candidates"][1]["deltaVsCurrentPercent"], 0.0);

    state
        .config
        .write()
        .await
        .context_management
        .trigger_usage_ratio = 0.7;
    let changed: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(&query).to_request())
            .await;
    assert_eq!(changed["cached"], false);
    assert_eq!(changed["groups"][0]["currentTriggerRatio"], 0.7);
    for (day, expected_len) in [("02", 1), ("03", 0)] {
        let uri = format!("{base}?startDate=2026-12-{day}&endDate=2026-12-{day}");
        let data: Value =
            test::call_and_read_body_json(&app, test::TestRequest::get().uri(&uri).to_request())
                .await;
        assert_eq!(data["groups"].as_array().unwrap().len(), expected_len);
        if expected_len == 1 {
            assert_eq!(
                data["groups"][0]["recommendation"]["kind"],
                "insufficient_sample"
            );
            assert!(data["groups"][0]["recommendation"]
                .get("bestRatio")
                .is_none());
        }
    }
    for invalid in [
        "startDate=2026-12-02&endDate=2026-12-01".to_string(),
        "candidates=NaN".into(),
        format!("candidates={}", ["0.5"; 21].join(",")),
    ] {
        let req = test::TestRequest::get()
            .uri(&format!("{base}?{invalid}"))
            .to_request();
        assert_eq!(
            test::call_service(&app, req).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
}
