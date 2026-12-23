//! Field-level updates from editors. The client sends the values it actually
//! saw, not a generation number. A full replacement still uses PUT.
use super::sections::{map_mutation_error, section_id};
use crate::{app_state::AppState, error::AppError};
use actix_web::{web, HttpResponse};
use bamboo_config::SectionStatus;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SectionEdit {
    base: Value,
    changes: Value,
}

// Objects are sparse edits. Arrays and scalars are single fields. A JSON null
// resets an optional field; it is distinct from an omitted edit.
fn apply(current: &mut Value, base: &Value, changes: &Value) -> Result<(), ()> {
    if current == changes {
        return Ok(());
    }
    if let Value::Object(fields) = changes {
        if current.is_null() && base.is_null() {
            *current = json!({});
        }
        if !current.is_object() || !(base.is_object() || base.is_null()) {
            return Err(());
        }
        for (key, next) in fields {
            apply(&mut current[key], &base[key], next)?;
        }
    } else if current == base {
        *current = changes.clone();
    } else {
        return Err(());
    }
    Ok(())
}

pub async fn patch_typed_section(
    req: actix_web::HttpRequest,
    state: web::Data<AppState>,
    path: web::Path<String>,
    edit: web::Json<SectionEdit>,
) -> Result<HttpResponse, AppError> {
    let id = section_id(&path)?;
    super::sections::require_policy_owner(&state, &req, id).await?;
    if !id.allows_generic_edit() {
        return Err(AppError::BadRequest(
            "use the dedicated settings endpoint".into(),
        ));
    }
    let current = state
        .refresh_for_edit(id)
        .await
        .map_err(map_mutation_error)?;
    super::sections::require_policy_owner(&state, &req, id).await?;
    if current.status != SectionStatus::Healthy {
        return Err(AppError::BadRequest(
            "repair the settings file before editing".into(),
        ));
    }
    let mut candidate = current.data.clone();
    if apply(&mut candidate, &edit.base, &edit.changes).is_err() {
        return Err(AppError::ConfigFieldConflict);
    }
    if candidate == current.data {
        return Ok(HttpResponse::Ok().json(current));
    }
    // The typed writer compares the disk contents again under its file lock,
    // including edits made before the watcher has delivered a change event.
    let committed =
        super::sections::commit_ordinary_section(&state, &req, id, current.revision, candidate)
            .await?;
    Ok(HttpResponse::Ok().json(committed))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_fields_merge_and_same_field_requires_review() {
        let base = json!({"memory":{"enabled":true,"seconds":1800}});
        let mut now = json!({"memory":{"enabled":true,"seconds":3600},"other":[1,2]});
        apply(&mut now, &base, &json!({"memory":{"enabled":false}})).unwrap();
        assert_eq!(
            now,
            json!({"memory":{"enabled":false,"seconds":3600},"other":[1,2]})
        );
        assert!(apply(&mut now, &base, &json!({"memory":{"seconds":600}})).is_err());
        assert!(apply(&mut now, &base, &json!({"memory":{"seconds":3600}})).is_ok());
        assert!(apply(&mut now, &base, &json!({"other":[]})).is_err());
    }

    #[actix_web::test]
    async fn semantic_recovery_core_edit_enables_and_resets_live_and_disk() {
        use actix_web::{test, App};
        let _key = bamboo_config::encryption::set_test_encryption_key([0x44; 32]);
        let dir = tempfile::tempdir().unwrap();
        let state = web::Data::new(AppState::new(dir.path().into()).await.unwrap());
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .route("/config", web::get().to(super::super::get_bamboo_config))
                .route("/sections/{section}", web::patch().to(patch_typed_section)),
        )
        .await;
        let mut base: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get().uri("/config").to_request(),
        )
        .await;
        assert_eq!(base["context_management"]["strategy"], "retrieval_window");
        for enabled in [true, false] {
            let rounds = enabled.then_some(3u16);
            let changes = json!({"context_management":{
                "strategy":"retrieval_window",
                "retrieval_window":{"adaptive_remaining_rounds":rounds,"semantic_recovery":enabled}
            }});
            let response: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::patch()
                    .uri("/sections/core")
                    .set_json(json!({"base":base,"changes":changes}))
                    .to_request(),
            )
            .await;
            base = response["data"].clone();
            let disk: Value =
                serde_json::from_slice(&std::fs::read(dir.path().join("core.json")).unwrap())
                    .unwrap();
            let readback: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get().uri("/config").to_request(),
            )
            .await;
            for data in [&base, &disk, &readback] {
                assert_eq!(data["context_management"]["strategy"], "retrieval_window");
                let window = &data["context_management"]["retrieval_window"];
                assert_eq!(window["adaptive_remaining_rounds"], json!(rounds));
                assert_eq!(
                    window.get("semantic_recovery"),
                    enabled.then_some(&json!(true))
                );
            }
            let live = &state
                .config
                .read()
                .await
                .context_management
                .retrieval_window;
            assert_eq!(live.adaptive_remaining_rounds.map(|n| n.get()), rounds);
            assert_eq!(live.semantic_recovery, enabled);
        }
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn patch_reconciles_disk_before_the_watcher_and_never_reverts_unrelated_fields() {
        use actix_web::{test, App};
        let _key = bamboo_config::encryption::set_test_encryption_key([0x44; 32]);
        let dir = tempfile::tempdir().unwrap();
        let mut state = AppState::new(dir.path().into()).await.unwrap();
        state.stop_config_watcher_for_test();
        let state = web::Data::new(state);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .route("/sections/{section}", web::patch().to(patch_typed_section)),
        )
        .await;
        let path = dir.path().join("memory.json");
        std::fs::write(
            &path,
            br#"{"auto_dream_enabled":true,"auto_dream_interval_secs":3600}"#,
        )
        .unwrap();
        let request = |section: &str, base: Value, changes: Value| {
            test::TestRequest::patch()
                .uri(&format!("/sections/{section}"))
                .set_json(json!({"base":base,"changes":changes}))
                .to_request()
        };
        let response = test::call_service(
            &app,
            request(
                "memory",
                json!({"auto_dream_enabled":true}),
                json!({"auto_dream_enabled":false}),
            ),
        )
        .await;
        assert_eq!(response.status(), 200);
        let disk = std::fs::read(&path).unwrap();
        let settings: Value = serde_json::from_slice(&disk).unwrap();
        assert_eq!(settings["auto_dream_enabled"], false);
        assert_eq!(settings["auto_dream_interval_secs"], 3600);
        assert!(settings.get("revision").is_none());
        let stale = test::call_service(
            &app,
            request(
                "memory",
                json!({"auto_dream_interval_secs":1800}),
                json!({"auto_dream_interval_secs":7200}),
            ),
        )
        .await;
        assert_eq!(stale.status(), 409);
        assert_eq!(std::fs::read(&path).unwrap(), disk);
        assert_eq!(
            test::call_service(&app, request("credentials", json!({}), json!({})))
                .await
                .status(),
            400
        );
        // Exercise a dependent section, an omitted default and a whole list.
        let limits = json!([{"model_pattern":"gpt-5","max_context_tokens":400000,
            "max_output_tokens":128000,"safety_margin":1000}]);
        for (section, file, base, changes) in [
            (
                "core",
                "core.json",
                json!({"context_management":{"strategy":"retrieval_window"}}),
                json!({"context_management":{"strategy":"message_summary"}}),
            ),
            (
                "tools-skills",
                "tools-skills.json",
                json!({"tools":{"disabled":null}}),
                json!({"tools":{"disabled":["fetch"]}}),
            ),
            (
                "model-limits",
                "model_limits.json",
                json!([]),
                limits.clone(),
            ),
        ] {
            let result = test::call_service(&app, request(section, base, changes)).await;
            let status = result.status();
            let body = test::read_body(result).await;
            assert_eq!(status, 200, "{section} {body:?}");
            let data: Value =
                serde_json::from_slice(&std::fs::read(dir.path().join(file)).unwrap()).unwrap();
            assert!(data.get("revision").is_none());
            if section == "model-limits" {
                assert_eq!(data, limits);
            } else if section == "core" {
                assert_eq!(data["context_management"]["strategy"], "message_summary");
            } else {
                assert_eq!(data["tools"]["disabled"], json!(["fetch"]));
            }
        }
        std::fs::write(&path, b"{").unwrap();
        assert_eq!(
            test::call_service(&app, request("memory", json!({}), json!({})))
                .await
                .status(),
            400
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"{");
        state.shutdown().await;
    }
}
