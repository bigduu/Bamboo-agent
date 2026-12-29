use bamboo_config::AccessControlConfig;
use bamboo_domain::{FunctionCall, Message, ProviderModelRef, Session, ToolCall};
use bamboo_storage::local_chat::{self, Input, Store, Transcript, DELEGATION_LINEAGE_ORIGIN};
use reqwest::{header, StatusCode};
use serde_json::{json, Value};

use super::{build_h1_server, configure_routes, stop_server, test_listener, App, AppState};

const MATCH: &str = "秋季预算";

async fn response_json(request: reqwest::RequestBuilder) -> Value {
    request
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

fn save_local(store: &Store, user: Message) -> String {
    let id = local_chat::session_id(user.id.parse().unwrap());
    let mut log = Transcript::default();
    let mut writer = store.open_writer(&id, log.position()).unwrap();
    let accepted = log
        .accept(
            &id,
            Input {
                user,
                receipt_digest: "fixture".into(),
                model_ref: ProviderModelRef::new("fixture", "model"),
                reasoning_effort: None,
                system_prompt: String::new(),
                enhance_prompt: String::new(),
            },
        )
        .unwrap();
    writer.append(&accepted).unwrap();
    id
}

#[actix_web::test]
async fn session_content_search_navigates_committed_matches_within_scope() {
    let home = tempfile::tempdir().unwrap();
    let store = Store::new(home.path());
    let user = Message::user(format!("普通对话 {MATCH}"));
    let local_message_id = user.id.clone();
    let local_id = save_local(&store, user);
    let other_local_id = save_local(&store, Message::user(MATCH));
    store.flush_index().unwrap();
    store.flush_search_index().unwrap();

    let state = AppState::new(home.path().to_path_buf())
        .await
        .unwrap()
        .into_http_data();
    let project = state.project_store.create("Planning", None).unwrap().id;
    let other_project = state.project_store.create("Operations", None).unwrap().id;
    let mut actor = Session::new("search-actor", "fixture");
    actor.title = "Planning notes".into();
    actor.set_project_id_meta(project.as_str());
    let visible = Message::assistant(
        format!("请核对{MATCH}"),
        Some(vec![ToolCall {
            id: "history-call".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "session_history".into(),
                arguments: json!({"action":"read_current"}).to_string(),
            },
        }]),
    );
    let actor_message_id = visible.id.clone();
    actor.add_message(visible);
    let mut hidden = Message::user(format!("{MATCH} internal fixture"));
    hidden.metadata = Some(json!({"hidden_from_ui":true}));
    actor.add_message(hidden);
    actor.add_message(Message::system(format!("{MATCH} system fixture")));
    state.storage.save_session(&actor).await.unwrap();

    let mut foreign = Session::new("search-foreign", "fixture");
    foreign.set_project_id_meta(other_project.as_str());
    foreign.add_message(Message::user(MATCH));
    state.storage.save_session(&foreign).await.unwrap();

    let mut lineage = Session::new("search-lineage", "fixture");
    lineage.set_project_id_meta(project.as_str());
    lineage
        .metadata
        .insert("session.origin.v1".into(), DELEGATION_LINEAGE_ORIGIN.into());
    lineage.add_message(Message::user(MATCH));
    state.storage.save_session(&lineage).await.unwrap();
    state.session_store.flush_search_index().await;

    let (device, token) = crate::handlers::settings::issue_device_token("search test");
    let device_id = device.device_id.clone();
    state.config.write().await.access_control = Some(AccessControlConfig {
        devices: vec![device],
        ..AccessControlConfig::default()
    });

    let (listener, port) = test_listener();
    let server_state = state.clone();
    let server = build_h1_server(
        move || {
            App::new()
                .app_data(server_state.clone())
                .configure(configure_routes)
        },
        vec![listener],
        1,
        None,
        None,
    )
    .unwrap();
    let handle = server.handle();
    let join = tokio::spawn(server);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .unwrap();
    let base = format!("http://127.0.0.1:{port}/api/v1");
    let request = |method, path: &str| {
        client
            .request(method, format!("{base}{path}"))
            .header(header::HOST, "bamboo.example.com")
    };
    let authenticated = |method, path: &str| {
        request(method, path)
            .bearer_auth(&token)
            .header("X-Device-Id", &device_id)
    };
    let endpoint = "/sessions/content/search";
    let search = |body| authenticated(reqwest::Method::POST, endpoint).json(&body);

    let bootstrap = response_json(request(reqwest::Method::GET, "/bootstrap")).await;
    assert!(bootstrap["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("sessions.content_search.v1")));
    let denied = request(reqwest::Method::POST, endpoint)
        .json(&json!({"query":MATCH}))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

    let scoped = response_json(search(json!({"query":MATCH,"project_id":project}))).await;
    let results = scoped["matches"].as_array().unwrap();
    assert_eq!(results.len(), 1);
    let hit = &results[0];
    assert_eq!(hit["session_id"], actor.id);
    assert_eq!(hit["root_session_id"], actor.id);
    assert_eq!(hit["session_title"], "Planning notes");
    assert_eq!(hit["project_id"], json!(project));
    assert_eq!(hit["message_id"], actor_message_id);
    assert_eq!(hit["role"], "assistant");
    assert!(hit["content_preview"].as_str().unwrap().contains(MATCH));

    let history_path = format!("/sessions/{}/history?limit=10", actor.id);
    let history = response_json(authenticated(reqwest::Method::GET, &history_path)).await;
    assert!(history["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| message["id"] == actor_message_id));

    let all = response_json(search(json!({"query":MATCH}))).await;
    let mut found: Vec<_> = all["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["session_id"].as_str().unwrap())
        .collect();
    let mut expected = [
        actor.id.as_str(),
        foreign.id.as_str(),
        &local_id,
        &other_local_id,
    ];
    found.sort_unstable();
    expected.sort_unstable();
    assert_eq!(found, expected);

    let local = response_json(search(
        json!({"query":MATCH,"session_id":local_id,"limit":1}),
    ))
    .await;
    assert_eq!(local["matches"].as_array().unwrap().len(), 1);
    assert_eq!(local["matches"][0]["session_id"], local_id);
    assert_eq!(local["matches"][0]["message_id"], local_message_id);
    assert!(local["matches"][0]["project_id"].is_null());

    for body in [
        json!({"query":MATCH,"session_id":actor.id,"project_id":other_project}),
        json!({"query":MATCH,"session_id":local_id,"project_id":project}),
        json!({"query":MATCH,"session_id":lineage.id}),
    ] {
        assert_eq!(
            search(body).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
    }
    for body in [
        json!({"query":" "}),
        json!({"query":"界".repeat(257)}),
        json!({"query":MATCH,"limit":0}),
        json!({"query":MATCH,"limit":51}),
    ] {
        assert_eq!(
            search(body).send().await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }

    // Replace the visible text under the same ID, and pause the real writer
    // after Main has changed but before it can publish the index revision.
    const UPDATED: &str = "approved planning ledger";
    let old_revision = state
        .session_store
        .search_source_revision(&actor.id)
        .await
        .unwrap();
    assert!(old_revision.is_some());
    let (reached, release) = state
        .session_store
        .pause_full_save_at_main_for_test(&actor.id, true);
    let mut replacement = actor.clone();
    replacement.messages[0].content = UPDATED.into();
    let storage = state.storage.clone();
    let writer = tokio::spawn(async move { storage.save_session(&replacement).await });
    tokio::time::timeout(std::time::Duration::from_secs(10), reached.wait())
        .await
        .unwrap();
    let during_save = search(json!({"query":MATCH,"session_id":actor.id}))
        .send()
        .await;
    let revision_during_save = state.session_store.search_source_revision(&actor.id).await;
    release.wait().await;
    writer.await.unwrap().unwrap();
    assert_eq!(revision_during_save.unwrap(), old_revision);
    let during_save: Value = during_save
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(during_save["matches"], json!([]));
    state.session_store.flush_search_index().await;
    let updated = response_json(search(json!({"query":UPDATED,"project_id":project}))).await;
    assert_eq!(updated["matches"][0]["message_id"], actor_message_id);

    let actor_path = format!("/sessions/{}", actor.id);
    assert!(authenticated(reqwest::Method::DELETE, &actor_path)
        .send()
        .await
        .unwrap()
        .status()
        .is_success());
    let deleted = response_json(search(json!({"query":UPDATED,"project_id":project}))).await;
    assert_eq!(deleted["matches"], json!([]));
    assert_eq!(
        search(json!({"query":MATCH,"session_id":actor.id}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    assert!(
        authenticated(reqwest::Method::DELETE, &format!("/sessions/{local_id}"))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let remaining = response_json(search(json!({"query":MATCH}))).await;
    assert_eq!(remaining["matches"].as_array().unwrap().len(), 2);
    assert!(remaining["matches"]
        .as_array()
        .unwrap()
        .iter()
        .all(|hit| hit["session_id"] != local_id));
    stop_server(handle, join).await;
}
