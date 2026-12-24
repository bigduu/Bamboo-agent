//! E2E tests for /api/v1/mcp/* endpoints.

use crate::e2e::common::{create_test_app, request_body, request_json};
use actix_web::http::StatusCode;
use actix_web::{test, web, App};
use bamboo_agent::server::handlers;
use serde_json::json;

mod connections;
mod servers;
mod tools;

async fn assert_unknown_server(req: test::TestRequest, id: &str) {
    let body = request_json(create_test_app().await, req, StatusCode::NOT_FOUND).await;
    assert_eq!(body["error"]["message"], format!("Server '{id}' not found"));
}
