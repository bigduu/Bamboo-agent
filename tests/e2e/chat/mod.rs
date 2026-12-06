//! Ordinary Chat requests run against the same route table as the Host.

use actix_web::{test, web, App, HttpResponse, HttpServer};
use bamboo_agent::server::{agent_routes, AppState};
use serde_json::json;

mod payloads;
mod sessions;

async fn reply(body: web::Json<serde_json::Value>) -> HttpResponse {
    let content = if body["tools"]
        .as_array()
        .is_some_and(|tools| !tools.is_empty())
    {
        "fixture reply"
    } else {
        r#"{"title":"Chat fixture","candidates":[]}"#
    };
    let frame = json!({
        "id":"chat-fixture","choices":[{
            "index":0,"delta":{"role":"assistant","content":content},"finish_reason":"stop"
        }]
    });
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {frame}\n\ndata: [DONE]\n\n"))
}

pub(super) async fn chat_state() -> (tempfile::TempDir, web::Data<AppState>) {
    let data = tempfile::tempdir().unwrap();
    let provider =
        HttpServer::new(|| App::new().route("/v1/chat/completions", web::post().to(reply)))
            .workers(1)
            .bind(("127.0.0.1", 0))
            .unwrap();
    let base_url = format!("http://{}/v1", provider.addrs()[0]);
    actix_web::rt::spawn(provider.run());
    // Initial HTTP startup and the background successor share the registry
    // created by AppState. Both must see the same deterministic provider.
    let config = json!({
        "default_provider_instance": "openai",
        "provider_instances": {"openai": {
            "provider_type":"openai", "enabled":true, "api_key":"fixture-only",
            "base_url":base_url, "model":"seed-model",
            "runtime_models":["seed-model","patched-model"]
        }},
        "defaults":{"chat":{"provider":"openai","model":"seed-model"}}
    });
    std::fs::write(data.path().join("config.json"), config.to_string()).unwrap();
    let state = AppState::new(data.path().into()).await.unwrap();
    (data, web::Data::new(state))
}
