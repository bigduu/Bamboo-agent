use actix_web::{
    http::{header, StatusCode},
    test, web, App,
};
use bamboo_config::SectionId;
use bamboo_server::{configure_routes, AppState};
use serde_json::{json, Value};

const PREVIEW: &str = "/api/v1/skills/import/preview";
const INSTALL: &str = "/api/v1/skills/import";
const MARKDOWN: &str = r#"---
name: Local review
description: Review a local change.
allowed-tools: ["Read", "mcp__docs__lookup"]
metadata:
  lotus_mcp_server: "docs"
---
Review the diff.
"#;

fn post(uri: &str, body: Value) -> test::TestRequest {
    test::TestRequest::post()
        .uri(uri)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .insert_header((header::HOST, "localhost"))
        .set_json(body)
}

fn policy(state: &AppState) -> bamboo_config::SectionEnvelope<Value> {
    state
        .config_facade
        .as_ref()
        .unwrap()
        .registry()
        .envelope_value(SectionId::ToolsSkills)
        .unwrap()
}

#[actix_web::test]
async fn preview_is_read_only_and_import_defaults_to_persistently_disabled() {
    let home = tempfile::tempdir().unwrap();
    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let body = json!({"id":"local-review","markdown":MARKDOWN});
    let destination = home.path().join("skills/local-review/SKILL.md");
    let before = policy(&state);
    let preview: Value =
        test::call_and_read_body_json(&app, post(PREVIEW, body.clone()).to_request()).await;
    assert_eq!(preview["skill"]["id"], "local-review");
    assert_eq!(preview["skill"]["name"], "Local review");
    assert_eq!(preview["skill"]["prompt"], "Review the diff.");
    assert_eq!(preview["skill"]["metadata"]["lotus_mcp_server"], "docs");
    assert_eq!(preview["skill"]["tool_refs"].as_array().unwrap().len(), 2);
    assert!(!destination.exists());
    assert_eq!(policy(&state).revision, before.revision);

    let installed: Value =
        test::call_and_read_body_json(&app, post(INSTALL, body).to_request()).await;
    assert_eq!(installed, preview);
    assert_eq!(std::fs::read_to_string(destination).unwrap(), MARKDOWN);
    assert_eq!(
        policy(&state).data["skills"]["disabled"],
        json!(["local-review"])
    );
    for (suffix, count) in [("", 0), ("&include_disabled=true", 1)] {
        let req = test::TestRequest::get()
            .uri(&format!("/api/v1/skills?search=local%20review{suffix}"))
            .peer_addr("127.0.0.1:1234".parse().unwrap())
            .insert_header((header::HOST, "localhost"))
            .to_request();
        let listed: Value = test::call_and_read_body_json(&app, req).await;
        assert_eq!(listed["total"], count);
    }
    let restarted = AppState::new(home.path().into()).await.unwrap();
    assert!(restarted
        .config
        .read()
        .await
        .disabled_skill_ids()
        .contains("local-review"));
}

#[actix_web::test]
async fn imports_leave_legacy_workflows_untouched_and_respect_their_declared_ids() {
    use bamboo_skills::{SkillManager, SkillStoreConfig};
    use std::{fs, sync::Arc};

    let home = tempfile::tempdir().unwrap();
    let mut state = AppState::new(home.path().join("host")).await.unwrap();
    // Keep the profile outside the host watcher's roots. Only the import
    // endpoints should be able to trigger a scan of these legacy definitions.
    let skills = home.path().join("profile/skills");
    let workflows = home.path().join("profile/workflows");
    let existing = skills.join("other");
    fs::create_dir_all(&existing).unwrap();
    fs::create_dir_all(&workflows).unwrap();
    fs::write(existing.join("SKILL.md"), MARKDOWN).unwrap();
    state.skill_manager = Arc::new(SkillManager::with_config(SkillStoreConfig {
        skills_dir: skills.clone(),
        ..Default::default()
    }));
    let state = web::Data::new(state);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let before = policy(&state);
    for (file, id) in [("a.yaml", "other"), ("b.yml", "reserved")] {
        fs::write(
            workflows.join(file),
            format!("id: {id}\nname: Legacy\ndescription: Existing workflow\nversion: '1'\ncomposition:\n  type: call\n  tool: read_file\n  args: {{}}\n"),
        )
        .unwrap();
    }
    let body = json!({"id":"local-review","markdown":MARKDOWN});
    let preview = test::call_service(&app, post(PREVIEW, body.clone()).to_request()).await;
    assert_eq!(preview.status(), StatusCode::OK);
    assert!(!existing.join("workflow.yaml").exists());
    for uri in [PREVIEW, INSTALL] {
        let req = post(uri, json!({"id":"reserved","markdown":MARKDOWN}));
        let rejected = test::call_service(&app, req.to_request()).await;
        assert_eq!(rejected.status(), StatusCode::CONFLICT, "{uri}");
        assert!(!skills.join("reserved").exists());
        assert_eq!(policy(&state).revision, before.revision);
    }
    let installed = test::call_service(&app, post(INSTALL, body).to_request()).await;
    assert_eq!(installed.status(), StatusCode::OK);
    assert!(!existing.join("workflow.yaml").exists());
    assert_eq!(
        fs::read_to_string(skills.join("local-review/SKILL.md")).unwrap(),
        MARKDOWN
    );
}

#[actix_web::test]
async fn explicit_enable_removes_only_the_imported_id_and_duplicates_cannot_change_it() {
    let home = tempfile::tempdir().unwrap();
    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let mut before = policy(&state);
    before.data["skills"]["disabled"] = json!(["other", "local-review"]);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let update = test::TestRequest::put()
        .uri("/api/v1/bamboo/config/sections/tools-skills")
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .insert_header((header::HOST, "localhost"))
        .set_json(json!({"expected_revision": before.revision,"data": before.data}));
    assert_eq!(
        test::call_service(&app, update.to_request()).await.status(),
        StatusCode::OK
    );
    let body = json!({"id":"local-review","markdown":MARKDOWN,"enabled":true});
    let installed = test::call_service(&app, post(INSTALL, body).to_request()).await;
    assert_eq!(installed.status(), StatusCode::OK);
    let after = policy(&state);
    assert_eq!(after.data["skills"]["disabled"], json!(["other"]));
    assert!(!state
        .config
        .read()
        .await
        .disabled_skill_ids()
        .contains("local-review"));
    std::fs::create_dir(home.path().join("skills/occupied")).unwrap();
    std::fs::write(home.path().join("skills/.pending.clone-v1.json"), "partial").unwrap();
    for id in ["local-review", "bamboo-manual", "occupied", "pending"] {
        for uri in [PREVIEW, INSTALL] {
            let req = post(
                uri,
                json!({"id":id,"markdown":MARKDOWN.replace("Review the diff.","Replaced.")}),
            );
            assert_eq!(
                test::call_service(&app, req.to_request()).await.status(),
                StatusCode::CONFLICT,
                "{uri} {id}"
            );
        }
    }
    assert_eq!(policy(&state).revision, after.revision);
    assert_eq!(
        std::fs::read_to_string(home.path().join("skills/local-review/SKILL.md")).unwrap(),
        MARKDOWN
    );
}

#[actix_web::test]
async fn import_preserves_external_settings_edits() {
    let home = tempfile::tempdir().unwrap();
    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let mut before = policy(&state);
    before.data["skills"]["disabled"] = json!(["other"]);
    let external = bamboo_config::ConfigFacade::open(home.path()).unwrap();
    external
        .registry()
        .commit_value_with_envelope(SectionId::ToolsSkills, before.revision, before.data)
        .unwrap();
    let req = post(
        INSTALL,
        json!({"id":"local-review","markdown":MARKDOWN,"enabled":false}),
    );
    assert_eq!(
        test::call_service(&app, req.to_request()).await.status(),
        StatusCode::OK
    );
    let disabled = state.config.read().await.disabled_skill_ids();
    assert!(disabled.contains("other") && disabled.contains("local-review"));
}

#[actix_web::test]
async fn import_does_not_recreate_a_missing_settings_file() {
    let home = tempfile::tempdir().unwrap();
    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let file = policy(&state).source_path;
    std::fs::remove_file(&file).unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let req = post(INSTALL, json!({"id":"local-review","markdown":MARKDOWN}));
    assert_eq!(
        test::call_service(&app, req.to_request()).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(!file.exists());
    assert!(!home.path().join("skills/local-review").exists());
}

#[actix_web::test]
async fn concurrent_imports_publish_only_the_winners_content_and_policy() {
    let home = tempfile::tempdir().unwrap();
    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let second = MARKDOWN.replace("Review the diff.", "Review the tests.");
    let first_request = post(INSTALL, json!({"id":"local-review","markdown":MARKDOWN}));
    let second_request = post(
        INSTALL,
        json!({"id":"local-review","markdown":second,"enabled":true}),
    );
    let (a, b) = tokio::join!(
        test::call_service(&app, first_request.to_request()),
        test::call_service(&app, second_request.to_request())
    );
    let first_won = match (a.status(), b.status()) {
        (StatusCode::OK, StatusCode::CONFLICT) => true,
        (StatusCode::CONFLICT, StatusCode::OK) => false,
        statuses => panic!("expected one import and one conflict, got {statuses:?}"),
    };
    let text = std::fs::read_to_string(home.path().join("skills/local-review/SKILL.md")).unwrap();
    assert_eq!(text, if first_won { MARKDOWN } else { &second });
    assert_eq!(
        state
            .config
            .read()
            .await
            .disabled_skill_ids()
            .contains("local-review"),
        first_won
    );
}

#[actix_web::test]
async fn import_rejects_non_owners_paths_and_invalid_instructions_without_writes() {
    let home = tempfile::tempdir().unwrap();
    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let before = policy(&state);
    for uri in [PREVIEW, INSTALL] {
        let body = json!({"id":"local-review","markdown":MARKDOWN});
        let remote = test::TestRequest::post()
            .uri(uri)
            .peer_addr("203.0.113.9:1234".parse().unwrap())
            .insert_header((header::HOST, "bamboo.example.com"))
            .set_json(&body);
        assert_eq!(
            test::call_service(&app, remote.to_request()).await.status(),
            StatusCode::UNAUTHORIZED
        );
        let blocked = post(uri, body).insert_header((header::AUTHORIZATION, "Bearer bcx1_invalid"));
        assert_eq!(
            test::call_service(&app, blocked.to_request())
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
        for invalid in [
            json!({"id":"../escape","markdown":MARKDOWN}),
            json!({"id":"local-review","markdown":MARKDOWN,"path":"/private/file"}),
            json!({"id":"local-review","markdown":"no header"}),
            json!({"id":"local-review","markdown":"---\ndescription: demo\n---\nBody"}),
            json!({"id":"local-review","markdown":"---\nname: demo\n---\nBody"}),
            json!({"id":"local-review","markdown":"---\nname: x\ndescription: demo\n---\n  "}),
            json!({"id":"local-review","markdown":MARKDOWN.replace("name:", "metadata: {legacy_import: true}\nname:")}),
            json!({"id":"local-review","markdown":MARKDOWN.to_owned()+&"x".repeat(512*1024)}),
        ] {
            let response = test::call_service(&app, post(uri, invalid).to_request()).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = String::from_utf8(test::read_body(response).await.to_vec()).unwrap();
            assert!(!body.contains("/private/") && !body.contains("Review the diff."));
        }
    }
    assert_eq!(policy(&state).revision, before.revision);
    assert!(!home.path().join("skills/local-review").exists());
    assert!(!home.path().join("escape").exists());
}
