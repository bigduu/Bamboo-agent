//! Unified route configuration for all API endpoints
//!
//! This module provides explicit route registration for all API endpoints,
//! with no macro-based routing for consistency and clarity.

use actix_web::{dev::HttpServiceFactory, middleware::from_fn, web};

use crate::handlers::settings::enforce_access_password_middleware;

mod agent;
mod bamboo_v1;
mod provider;

pub use agent::agent_routes;
#[cfg(test)]
pub(crate) use agent::plugin_scope;
pub use bamboo_v1::bamboo_v1_routes;
pub use provider::{anthropic_routes, gemini_routes, openai_prefixed_routes};

/// Share only the path prefix. Register each method directly on the same
/// config so path precedence and fallthrough stay unchanged.
fn routes_under<'a>(
    cfg: &'a mut web::ServiceConfig,
    prefix: &'static str,
) -> impl FnMut(&str, actix_web::Route) + 'a {
    let mut path = prefix.to_owned();
    move |suffix, route| {
        path.truncate(prefix.len());
        path.push_str(suffix);
        cfg.route(&path, route);
    }
}

fn native_scope(prefix: &str, routes: fn(&mut web::ServiceConfig)) -> impl HttpServiceFactory {
    web::scope(prefix)
        .wrap(from_fn(enforce_access_password_middleware))
        .configure(routes)
}

/// Register the shared API routes. The server applies rate limiting at the App level.
pub fn configure_routes(cfg: &mut web::ServiceConfig) {
    cfg.configure(agent_routes)
        .configure(bamboo_v1_routes)
        .configure(openai_prefixed_routes)
        .configure(anthropic_routes)
        .configure(gemini_routes)
        .configure(crate::discussions::http::guest_routes);
}

pub use configure_routes as configure_routes_with_rate_limiting;

#[cfg(test)]
mod tests;
