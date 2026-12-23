//! Common utilities and helpers for e2e tests

use bamboo_agent::server::app_state::MemoryStore;
use bamboo_agent::server::AppState;
use std::path::PathBuf;
use std::sync::OnceLock;

static TEST_HOME_DIR: OnceLock<PathBuf> = OnceLock::new();
static CLAUDE_FS_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

/// Ensure test process has a writable HOME directory.
///
/// Some endpoints (Claude Code integration) use `dirs::home_dir()` and write to `~/.claude`.
/// In our sandboxed test environment the real home directory may not be writable, so we
/// redirect HOME to a temp directory once per test process.
pub fn ensure_test_home_dir() -> PathBuf {
    TEST_HOME_DIR
        .get_or_init(|| {
            let dir = tempfile::tempdir()
                .expect("Failed to create test HOME temp dir")
                .keep();
            std::env::set_var("HOME", &dir);
            dir
        })
        .clone()
}

/// Serialize tests that touch `~/.claude/*` (which is shared process-wide).
pub fn claude_fs_lock() -> std::sync::MutexGuard<'static, ()> {
    CLAUDE_FS_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("claude fs lock poisoned")
}

/// Serialize tests that mutate shared agent data directories.
pub fn data_dir_lock() -> std::sync::MutexGuard<'static, ()> {
    claude_fs_lock()
}

/// Create a test app with AppState
pub async fn create_test_app() -> actix_web::web::Data<AppState> {
    create_test_app_inner(false).await
}

/// Prepare an empty Workflow root before AppState registers its filesystem watcher.
/// Workflow command tests still create their source files after AppState starts.
pub async fn create_test_app_with_workflows() -> actix_web::web::Data<AppState> {
    create_test_app_inner(true).await
}

async fn create_test_app_inner(prepare_workflows: bool) -> actix_web::web::Data<AppState> {
    ensure_test_home_dir();
    let temp_dir = tempfile::tempdir()
        .expect("Failed to create temp dir")
        .keep();
    if prepare_workflows {
        tokio::fs::create_dir_all(temp_dir.join("workflows"))
            .await
            .expect("Failed to create workflows dir before AppState starts");
    }

    actix_web::web::Data::new(
        AppState::new_with_memory_store(
            temp_dir.clone(),
            MemoryStore::new(temp_dir.join("jiandu")),
        )
        .await
        .expect("Failed to create AppState for e2e test"),
    )
}

// Record the actual dispatch without contacting an external provider.
use async_trait::async_trait;
use bamboo_agent::agent::Message;
use bamboo_agent_core::tools::ToolSchema;
use bamboo_llm::{LLMChunk, LLMProvider, LLMStream};
use futures::stream;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub(crate) struct RecordedChatCall {
    pub(crate) tools: Vec<String>,
    pub(crate) messages: Vec<Message>,
    pub(crate) model: String,
    pub(crate) max_output_tokens: Option<u32>,
}

#[derive(Clone)]
pub(crate) struct RecordingProvider {
    listed_model: &'static str,
    pub(crate) reply: LLMChunk,
    calls: Arc<Mutex<Vec<RecordedChatCall>>>,
}

impl RecordingProvider {
    pub(crate) fn new(listed_model: &'static str) -> Self {
        Self {
            listed_model,
            reply: LLMChunk::Token("ok".to_string()),
            calls: Default::default(),
        }
    }

    pub(crate) fn calls(&self) -> Vec<RecordedChatCall> {
        self.calls
            .lock()
            .expect("recording provider lock poisoned")
            .clone()
    }
}

#[async_trait]
impl LLMProvider for RecordingProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        self.calls
            .lock()
            .expect("recording provider lock poisoned")
            .push(RecordedChatCall {
                messages: messages.to_vec(),
                tools: tools.iter().map(|t| t.function.name.clone()).collect(),
                model: model.to_string(),
                max_output_tokens,
            });

        Ok(Box::pin(stream::iter(vec![
            Ok(self.reply.clone()),
            Ok(LLMChunk::Done),
        ])))
    }

    async fn list_models(&self) -> bamboo_llm::provider::Result<Vec<String>> {
        Ok(vec![self.listed_model.to_string()])
    }
}

/// Submit to the production router. An unregistered path must never pass as a
/// domain error just because both happen to return the same status.
pub(crate) async fn request_body(
    state: actix_web::web::Data<AppState>,
    req: actix_web::test::TestRequest,
    expected: actix_web::http::StatusCode,
) -> actix_web::web::Bytes {
    use actix_web::{test, App};
    let app = test::init_service(
        App::new()
            .app_data(state)
            .configure(bamboo_agent::server::configure_routes),
    )
    .await;
    let resp = test::call_service(&app, req.to_request()).await;
    let status = resp.status();
    let body = test::read_body(resp).await;
    assert_eq!(status, expected, "{}", String::from_utf8_lossy(&body));
    body
}

pub(crate) async fn request_json(
    state: actix_web::web::Data<AppState>,
    req: actix_web::test::TestRequest,
    expected: actix_web::http::StatusCode,
) -> serde_json::Value {
    let body = request_body(state, req, expected).await;
    serde_json::from_slice(&body).expect("expected a JSON response")
}

pub(crate) async fn provider_response(
    state: actix_web::web::Data<AppState>,
    req: actix_web::test::TestRequest,
    streaming: bool,
) -> Vec<serde_json::Value> {
    use actix_web::{
        http::{header::CONTENT_TYPE, StatusCode},
        test, App,
    };
    let app = test::init_service(
        App::new()
            .app_data(state)
            .configure(bamboo_agent::server::configure_routes),
    )
    .await;
    let resp = test::call_service(&app, req.to_request()).await;
    assert_eq!(resp.status(), StatusCode::OK);
    if !streaming {
        return vec![test::read_body_json(resp).await];
    }
    assert!(resp
        .headers()
        .get(CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("text/event-stream"));
    let bytes = test::read_body(resp).await;
    let mut frames = vec![];
    for line in std::str::from_utf8(&bytes).unwrap().lines() {
        if let Some(data) = line.strip_prefix("data: ") {
            if data == "[DONE]" {
                continue;
            }
            let frame: serde_json::Value = serde_json::from_str(data).unwrap();
            assert!(frame.get("error").is_none(), "{frame}");
            frames.push(frame);
        }
    }
    assert!(!frames.is_empty());
    frames
}

pub(crate) async fn expect_missing_session(
    state: actix_web::web::Data<AppState>,
    req: actix_web::test::TestRequest,
) -> serde_json::Value {
    let body = request_json(state, req, actix_web::http::StatusCode::NOT_FOUND).await;
    assert_eq!(body["error"]["message"], "Session not found");
    body
}
