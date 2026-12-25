//! Exercise the owner route against the real session and project stores.
use super::super::tests::{exchange, fixture};
use super::*;
use actix_web::{test, App};
use bamboo_domain::Session;
use bamboo_memory::memory_store::MemoryStore;
use serde_json::{json, Value};

mod attempts;

const ASK: &str = "Return JSON only.";
const FENCE: &str = "```json\n{\"private_record\":42}\n```";
const RAW: &str = r#"{"private_record":42}"#;

fn peer(anchor: &Session, name: &str) -> Session {
    let mut session = Session::new(name, "test");
    session.set_project_id_meta(anchor.project_id_meta().unwrap());
    session.set_workspace_path_meta(anchor.workspace_path_meta().unwrap());
    session
}

fn append(session: &mut Session, at: DateTime<Utc>, ask: &str, reply: &str) {
    let mut request = Message::user(ask);
    request.created_at = at;
    let mut answer = Message::assistant(reply, None);
    answer.created_at = at;
    answer.metadata = Some(json!({"turn_stats":{"completed_at":at,"total_tokens":12}}));
    session.add_message(request);
    session.add_message(answer);
}

fn post(body: Value) -> test::TestRequest {
    test::TestRequest::post()
        .uri("/api/v1/sessions/format-review/correction-recurrence")
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .set_json(body)
}

#[actix_web::test]
async fn compares_independent_attempts_and_never_returns_transcript_content() {
    let root = tempfile::tempdir().unwrap();
    let (state, session) = fixture(root.path(), MemoryStore::new(root.path().join("data"))).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let get = || {
        test::TestRequest::get()
            .uri("/api/v1/sessions/format-review/correction-shadow")
            .peer_addr("127.0.0.1:1234".parse().unwrap())
            .to_request()
    };
    let view: Value = test::call_and_read_body_json(&app, get()).await;
    let at = session.messages[2].created_at;
    let mut mixed = peer(&session, "private-history");
    let mut single = peer(&session, "private-single");
    let mut empty = peer(&session, "private-empty");
    append(&mut single, at - chrono::Duration::days(2), ASK, FENCE);
    append(&mut mixed, at - chrono::Duration::days(1), ASK, RAW);
    append(&mut mixed, at, ASK, FENCE);
    for (i, (ask, reply)) in [
        (ASK, FENCE),
        ("只返回 JSON，不要代码块。", RAW),
        (ASK, RAW),
        (ASK, RAW),
        (ASK, "{"),
        (ASK, "2"),
        ("Explain", "OK"),
    ]
    .into_iter()
    .enumerate()
    {
        append(
            &mut mixed,
            at + chrono::Duration::days(1 + i as i64),
            ask,
            reply,
        );
    }
    append(&mut empty, at, ASK, RAW);
    for s in [&mixed, &single, &empty] {
        state.storage.save_session(s).await.unwrap();
    }
    let compare =
        |peers: Value| post(json!({"revision":view["revision"],"sessions":peers})).to_request();
    let response = test::call_service(&app, compare(json!([single.id, mixed.id]))).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    let body: Value = test::read_body_json(response).await;
    assert_eq!(
        body,
        json!({
            "sessions":2, "corrections":1, "training_turns":2, "overlapping":1,
            "before":{"evaluated":2,"fenced":1,"malformed":0,"abstained":0,"fence_rate":0.5},
            "after":{"evaluated":3,"fenced":0,"malformed":1,"abstained":2,"fence_rate":0.0}
        })
    );
    let zero: Value = test::call_and_read_body_json(&app, compare(json!([empty.id]))).await;
    for period in ["before", "after"] {
        assert_eq!(zero[period]["evaluated"], 0);
        assert_eq!(zero[period].get("fence_rate"), Some(&Value::Null));
    }
    let unchanged: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(unchanged, view);
}

#[actix_web::test]
async fn rejects_non_owner_stale_foreign_or_duplicated_selections() {
    let root = tempfile::tempdir().unwrap();
    let (state, mut session) =
        fixture(root.path(), MemoryStore::new(root.path().join("data"))).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let revision = saved_preview(&resolve(&state, &session.id).await.unwrap())
        .unwrap()
        .revision;
    let mut local = peer(&session, "local");
    append(&mut local, session.messages[0].created_at, ASK, FENCE);
    let mut copied = peer(&session, "copied");
    copied.messages = local.messages.clone();
    let mut foreign = peer(&session, "foreign");
    let workspace = root.path().join("other");
    std::fs::create_dir(&workspace).unwrap();
    let project = state
        .project_store
        .create_with_project_path("Other", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    foreign.set_project_id_meta(project.id.to_string());
    foreign.set_workspace_path_meta(workspace.to_string_lossy());
    append(&mut foreign, session.messages[0].created_at, ASK, RAW);
    for s in [&local, &copied, &foreign] {
        state.storage.save_session(s).await.unwrap();
    }
    let run = |ids: Value| post(json!({"revision":revision,"sessions":ids}));
    let valid = || run(json!(["local"]));
    let worker = valid().insert_header(("Authorization", "Bearer bcx1_worker"));
    assert_eq!(
        test::call_service(&app, worker.to_request()).await.status(),
        StatusCode::UNAUTHORIZED
    );
    let forged = post(json!({"revision":revision,"sessions":["local"],"text":RAW}));
    assert_eq!(
        test::call_service(&app, forged.to_request()).await.status(),
        StatusCode::BAD_REQUEST
    );
    for ids in [
        json!([]),
        json!([session.id]),
        json!(["../local"]),
        json!(["local", "local"]),
        json!(["local", "copied"]),
        json!(["local", "foreign"]),
        json!(["a", "b", "c", "d", "e", "f", "g", "h", "i"]),
    ] {
        assert_eq!(
            test::call_service(&app, run(ids).to_request())
                .await
                .status(),
            StatusCode::CONFLICT
        );
    }
    assert_eq!(
        test::call_service(&app, valid().to_request())
            .await
            .status(),
        StatusCode::OK
    );
    exchange(&mut session, ASK, RAW);
    state.storage.save_session(&session).await.unwrap();
    assert_eq!(
        test::call_service(&app, valid().to_request())
            .await
            .status(),
        StatusCode::CONFLICT
    );
}

#[actix_web::test]
async fn preview_expires_on_a_registered_workspace_switch_in_the_same_project() {
    let root = tempfile::tempdir().unwrap();
    let (state, mut session) =
        fixture(root.path(), MemoryStore::new(root.path().join("data"))).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let workspace = root.path().join("second");
    std::fs::create_dir(&workspace).unwrap();
    let id = session.project_id_meta().unwrap().parse().unwrap();
    let project = state.project_store.get(&id).unwrap();
    state
        .project_store
        .bind_workspace(
            &id,
            project.revision,
            bamboo_domain::WorkspaceBinding {
                path: workspace.to_string_lossy().into_owned(),
                label: None,
                git_common_dir: None,
            },
        )
        .unwrap();
    let old = saved_preview(&resolve(&state, &session.id).await.unwrap())
        .unwrap()
        .revision;
    session.set_workspace_path_meta(workspace.to_string_lossy());
    let mut other = peer(&session, "second-peer");
    append(&mut other, session.messages[0].created_at, ASK, RAW);
    state.storage.save_session(&other).await.unwrap();
    let compare =
        |revision: &str| post(json!({"revision":revision,"sessions":[other.id]})).to_request();
    assert_eq!(
        test::call_service(&app, compare(&old)).await.status(),
        StatusCode::CONFLICT
    );
    state.storage.save_session(&session).await.unwrap();
    let new = saved_preview(&resolve(&state, &session.id).await.unwrap())
        .unwrap()
        .revision;
    assert_ne!(old, new);
    assert_eq!(
        test::call_service(&app, compare(&old)).await.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        test::call_service(&app, compare(&new)).await.status(),
        StatusCode::OK
    );
}

#[actix_web::test]
async fn queued_repairs_and_inconsistent_completion_times_cannot_change_the_denominator() {
    let root = tempfile::tempdir().unwrap();
    let (state, session) = fixture(root.path(), MemoryStore::new(root.path().join("data"))).await;
    let anchor = resolve(&state, &session.id).await.unwrap();
    let revision = saved_preview(&anchor).unwrap().revision;
    let at = session.messages[2].created_at + chrono::Duration::days(1);
    for (name, delta) in [("impossible", -1), ("tie", 1), ("queued", 2)] {
        let mut other = peer(&session, name);
        append(&mut other, at, ASK, FENCE);
        other.messages[1].metadata.as_mut().unwrap()["turn_stats"]["completed_at"] =
            json!(at + chrono::Duration::seconds(delta));
        append(
            &mut other,
            at + chrono::Duration::seconds(1),
            "Return raw JSON only.",
            RAW,
        );
        state.storage.save_session(&other).await.unwrap();
        let selection = Selection {
            metric: Metric::JsonFence,
            revision: revision.clone(),
            sessions: vec![name.to_string()],
        };
        assert!(
            matches!(
                measure::<JsonFence>(&state, &session.id, &selection).await,
                Err(CorrectionError::Stale)
            ),
            "{name}"
        );
    }
}

#[actix_web::test]
async fn an_anchor_correction_must_follow_the_original_completion() {
    let root = tempfile::tempdir().unwrap();
    let (state, session) = fixture(root.path(), MemoryStore::new(root.path().join("data"))).await;
    let mut anchor = resolve(&state, &session.id).await.unwrap();
    let at = anchor.session.messages[4].created_at;
    anchor.session.messages[3].metadata.as_mut().unwrap()["turn_stats"]["completed_at"] = json!(at);
    let selection = Selection {
        metric: Metric::JsonFence,
        revision: saved_preview(&anchor).unwrap().revision,
        sessions: vec!["local".into()],
    };
    assert!(Interval::anchor(&anchor, &selection).is_none());
}
