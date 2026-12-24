use super::*;

const SERVERS: &str = "/api/v1/mcp/servers";

async fn save_and_read_back(update: bool) {
    let state = create_test_app().await;
    let id = "test-server";
    let path = format!("{SERVERS}/{id}");
    let mut payload =
        json!({"name":"test-server","command":"test-command","args":[],"env":{},"disabled":true});
    let req = || {
        if update {
            test::TestRequest::put().uri(&path)
        } else {
            test::TestRequest::post().uri(SERVERS)
        }
    };
    // A missing ID must be rejected before any mutation.
    let invalid = request_body(
        state.clone(),
        req().set_json(&payload),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(std::str::from_utf8(&invalid)
        .unwrap()
        .contains("ServerRequest"));
    let empty = request_json(
        state.clone(),
        test::TestRequest::get().uri(SERVERS),
        StatusCode::OK,
    )
    .await;
    assert_eq!(empty["servers"], json!([]));
    payload["id"] = json!(id);
    let created = request_json(
        state.clone(),
        test::TestRequest::post().uri(SERVERS).set_json(&payload),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(created["server_id"], id);
    if update {
        payload["name"] = json!("updated-server");
        payload["command"] = json!("updated-command");
        let result = request_json(state.clone(), req().set_json(&payload), StatusCode::OK).await;
        assert_eq!(result["server_id"], id);
    }
    let stored = request_json(state, test::TestRequest::get().uri(&path), StatusCode::OK).await;
    assert_eq!(stored["id"], id);
    assert_eq!(stored["name"], payload["name"]);
    assert_eq!(stored["enabled"], false);
    assert_eq!(stored["config"]["transport"]["command"], payload["command"]);
}

#[actix_web::test]
async fn test_mcp_list_servers() {
    let body = request_json(
        create_test_app().await,
        test::TestRequest::get().uri(SERVERS),
        StatusCode::OK,
    )
    .await;
    assert_eq!(body["servers"], json!([]));
}

#[actix_web::test]
async fn test_mcp_add_server() {
    save_and_read_back(false).await;
}

#[actix_web::test]
async fn test_mcp_get_server() {
    let id = uuid::Uuid::new_v4().to_string();
    assert_unknown_server(
        test::TestRequest::get().uri(&format!("{SERVERS}/{id}")),
        &id,
    )
    .await;
}

#[actix_web::test]
async fn test_mcp_update_server() {
    save_and_read_back(true).await;
}

#[actix_web::test]
async fn test_mcp_delete_server() {
    let state = create_test_app().await;
    let id = "removed-server";
    let path = format!("{SERVERS}/{id}");
    let req = || test::TestRequest::delete().uri(&path);
    let body = request_json(state.clone(), req(), StatusCode::OK).await;
    assert_eq!(body["server_id"], id);
    let config = json!({"id":id,"disabled":true,"command":"test-command"});
    request_json(
        state.clone(),
        test::TestRequest::post().uri(SERVERS).set_json(config),
        StatusCode::CREATED,
    )
    .await;
    let body = request_json(state.clone(), req(), StatusCode::OK).await;
    assert_eq!(body["server_id"], id);
    let missing = request_json(
        state,
        test::TestRequest::get().uri(&path),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(
        missing["error"]["message"],
        format!("Server '{id}' not found")
    );
}
