use super::validation::{validate_schedule_name, validate_schedule_trigger};

#[test]
fn validate_schedule_name_trims_and_accepts_non_empty_values() {
    let name = validate_schedule_name("  every-hour  ").expect("name should be valid");
    assert_eq!(name, "every-hour");
}

#[test]
fn validate_schedule_name_rejects_empty_values() {
    let response = validate_schedule_name("   ").expect_err("name should be invalid");
    assert_eq!(response.status(), actix_web::http::StatusCode::BAD_REQUEST);
}

#[test]
fn validate_interval_trigger_rejects_zero() {
    let response = validate_schedule_trigger(&crate::schedule_app::ScheduleTrigger::Interval {
        every_seconds: 0,
        anchor_at: None,
    })
    .expect_err("interval should reject zero value");
    assert_eq!(response.status(), actix_web::http::StatusCode::BAD_REQUEST);
}

#[test]
fn validate_interval_trigger_accepts_positive_values() {
    validate_schedule_trigger(&crate::schedule_app::ScheduleTrigger::Interval {
        every_seconds: 1,
        anchor_at: None,
    })
    .expect("interval should accept positive value");
}

#[actix_web::test]
async fn schedule_preview_matches_create_without_claiming_disabled_runs() {
    use actix_web::{http::StatusCode, test, web, App};
    use chrono::{Duration, Timelike, Utc};
    use serde_json::{json, Value};

    let profile = tempfile::tempdir().unwrap();
    let state = web::Data::new(
        crate::AppState::new_for_managed_update(profile.path().to_path_buf())
            .await
            .unwrap(),
    );
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let post = |path: &str, body: &Value| {
        test::TestRequest::post()
            .uri(path)
            .peer_addr(([127, 0, 0, 1], 43210).into())
            .set_json(body)
            .to_request()
    };

    let next_local = (Utc::now() + Duration::hours(4))
        .with_timezone(&chrono_tz::Asia::Shanghai)
        .with_second(0)
        .unwrap()
        .with_nanosecond(0)
        .unwrap();
    let next_fire_at = next_local.with_timezone(&Utc);
    let timing = json!({
        "trigger": {"type": "daily", "hour": next_local.hour(), "minute": next_local.minute(), "second": 0},
        "timezone": "Asia/Shanghai",
    });
    let preview: Value =
        test::call_and_read_body_json(&app, post("/api/v1/schedules/preview", &timing)).await;
    assert_eq!(
        preview,
        json!({"next_fire_at": next_fire_at, "timezone": "Asia/Shanghai"})
    );

    let mut no_occurrence = timing.clone();
    no_occurrence["end_at"] = json!(next_fire_at - Duration::minutes(30));
    let preview: Value =
        test::call_and_read_body_json(&app, post("/api/v1/schedules/preview", &no_occurrence))
            .await;
    assert_eq!(
        preview,
        json!({"next_fire_at": null, "timezone": "Asia/Shanghai"})
    );

    let mut invalid = timing.clone();
    invalid["timezone"] = json!("Not/A_Timezone");
    let failure = test::call_service(&app, post("/api/v1/schedules/preview", &invalid)).await;
    assert_eq!(failure.status(), StatusCode::BAD_REQUEST);
    assert!(state.schedule_store.list_schedules().await.is_empty());

    let opening = next_fire_at + Duration::days(3) + Duration::minutes(15);
    let mut create = timing;
    create["start_at"] = json!(opening);
    let preview: Value =
        test::call_and_read_body_json(&app, post("/api/v1/schedules/preview", &create)).await;
    assert_eq!(preview["next_fire_at"], json!(opening));

    create["name"] = json!("Disabled draft");
    create["enabled"] = json!(false);
    create["run_config"] = json!({"auto_execute": true, "task_message": "Review the report.", "model": "fixture-model"});
    let saved: Value =
        test::call_and_read_body_json(&app, post("/api/v1/schedules", &create)).await;
    assert_eq!(saved["enabled"], false);
    assert_eq!(saved["state"]["next_fire_at"], preview["next_fire_at"]);
    assert!(state
        .schedule_store
        .claim_due_runs(opening + Duration::seconds(1))
        .await
        .unwrap()
        .is_empty());
    let id = saved["id"].as_str().unwrap();
    assert!(state
        .schedule_store
        .list_run_records_for_schedule(id)
        .await
        .is_empty());
}

#[test]
fn workflow_schedule_target_requires_explicit_once_and_no_task() {
    use crate::schedule_app::{ScheduleRunConfig, ScheduleTrigger};
    let config: ScheduleRunConfig = serde_json::from_value(serde_json::json!({
        "auto_execute":true,"workflow_target":{"workflow_id":"read-once","revision":7,"args":{}}
    }))
    .unwrap();
    let once = ScheduleTrigger::Once {
        at: chrono::Utc::now() + chrono::Duration::hours(1),
    };
    super::validation::validate_workflow_target(&once, &config).unwrap();
    for (trigger, config) in [
        (
            ScheduleTrigger::Interval {
                every_seconds: 60,
                anchor_at: None,
            },
            config.clone(),
        ),
        (
            once.clone(),
            ScheduleRunConfig {
                auto_execute: false,
                ..config.clone()
            },
        ),
        (
            once,
            ScheduleRunConfig {
                task_message: Some(String::new()),
                ..config
            },
        ),
    ] {
        assert_eq!(
            super::validation::validate_workflow_target(&trigger, &config)
                .unwrap_err()
                .status(),
            actix_web::http::StatusCode::BAD_REQUEST
        );
    }
}
