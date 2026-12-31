//! HTTP API handlers for the Bamboo agent server.
//!
//! This module contains all HTTP request handlers for the Bamboo API,
//! providing unified endpoint handling for all API types.
//!
//! # Handler Organization
//!
//! - **agent/** - Core agent API handlers (chat, execute, events, etc.)
//! - **command.rs** - Command execution endpoints
//! - **openai/** - OpenAI-compatible API endpoints
//! - **anthropic/** - Anthropic Claude API endpoints
//! - **gemini.rs** - Google Gemini API endpoints
//! - **settings/** - Configuration management
//! - **skill.rs** - Skill management endpoints
//! - **tools.rs** - Tool execution endpoints
//! - **workspace.rs** - Workspace management
//! - **copilot_auth/** - GitHub Copilot authentication
//!
//! # API Architecture
//!
//! `POST /api/v1/chat` accepts a message and starts or queues the turn.
//! The same endpoint resumes existing work with `action: "resume"`.
//! Clients receive output through the returned stream and can read session history.

mod direct_loopback;
pub(crate) mod minilm;
pub(crate) mod owner_access;

// Agent API handlers (core functionality)
pub mod agent;

// Re-export core agent handlers at the top level for backward compatibility.
// Historically these lived at `crate::handlers::{chat, execute, ...}`.
pub use agent::{
    chat, delete, events, execute, health, history, mcp, metrics, respond, stop, task,
};

// Multi-provider API handlers
pub mod anthropic;
pub mod command;
pub mod gemini;
pub(crate) mod llm_compat;
pub mod openai;
pub mod settings;
pub mod skill;
pub mod tools;
pub mod workflow_runs;
pub mod workspace;

fn deserialize_present<'de, D, T>(input: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    T::deserialize(input).map(Some)
}

/// Successful JSON replies containing live state must not be cached.
pub(crate) fn no_store_json(body: impl serde::Serialize) -> actix_web::HttpResponse {
    actix_web::HttpResponse::Ok()
        .insert_header((actix_web::http::header::CACHE_CONTROL, "no-store"))
        .json(body)
}

pub(crate) fn no_store(mut response: actix_web::HttpResponse) -> actix_web::HttpResponse {
    use actix_web::http::header;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}
