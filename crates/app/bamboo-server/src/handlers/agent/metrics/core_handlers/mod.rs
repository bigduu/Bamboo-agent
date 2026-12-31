use actix_web::HttpResponse;
use serde::Serialize;

mod chat;
pub(super) mod filters;
mod forward;
pub(crate) mod memory;
mod persistence;
mod usage;

#[cfg(test)]
mod tests;

pub use chat::{by_model, daily, session_detail, sessions, summary};
pub use forward::{forward_by_endpoint, forward_requests, forward_summary};
pub use memory::{memory_summary, memory_timeline};
pub use persistence::persistence;
pub use usage::usage_breakdown;

fn metrics_response<T: Serialize>(result: Result<T, impl std::fmt::Display>) -> HttpResponse {
    match result {
        Ok(data) => HttpResponse::Ok().json(data),
        Err(error) => super::internal_error(error),
    }
}
