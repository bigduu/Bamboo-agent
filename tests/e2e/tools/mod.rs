//! E2E tests for `/v1/tools/execute` endpoint.

use crate::e2e::common::{create_test_app, request_body, request_json};
use actix_web::http::StatusCode;
use actix_web::{test, web, App};
use bamboo_agent::server::handlers::tools;
use serde_json::{json, Value};

mod archive;
mod basic;
mod compact;
mod edit_flow;
mod filesystem;

const EXECUTE: &str = "/v1/tools/execute";

async fn successful_tool(payload: Value) -> Value {
    let body = request_json(
        create_test_app().await,
        test::TestRequest::post().uri(EXECUTE).set_json(&payload),
        StatusCode::OK,
    )
    .await;
    let inner: Value = serde_json::from_str(body["result"].as_str().unwrap()).unwrap();
    assert_eq!(inner["tool_name"], payload["tool_name"]);
    assert_eq!(inner["success"], true);
    assert!(inner["result"].is_string());
    inner
}
async fn reject_bad_parameters(payload: Value) {
    let body = request_body(
        create_test_app().await,
        test::TestRequest::post().uri(EXECUTE).set_json(payload),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("expected a sequence"));
}
