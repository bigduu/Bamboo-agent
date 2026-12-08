use std::net::IpAddr;

use actix_web::{
    http::{header, uri::Authority},
    web, HttpRequest, HttpResponse,
};
use serde::Serialize;

use crate::{app_state::AppState, error::AppError};

#[derive(Serialize)]
struct LocalInstallTarget<'a> {
    schema_version: u8,
    skills_dir: &'a str,
    linked_bundles: &'static str,
}

pub(crate) async fn get_local_install_target(
    req: HttpRequest,
    app: web::Data<AppState>,
) -> Result<HttpResponse, AppError> {
    if !is_local_install_request(&req) {
        return Err(AppError::Forbidden(
            "Skill install discovery requires a direct loopback connection".into(),
        ));
    }

    // Read the live global store, not defaults or the client's environment.
    let store = app.skill_manager.store();
    let path = std::path::absolute(store.skills_dir())?;
    let linked_bundles = if store.linked_bundles_enabled() {
        let manager = app.skill_manager.clone();
        if tokio::task::spawn_blocking(move || manager.store().linked_library_available())
            .await
            .map_err(|error| AppError::InternalError(error.into()))?
        {
            "trusted_roots"
        } else {
            "unavailable"
        }
    } else {
        "unsupported"
    };
    let skills_dir = path.to_str().ok_or_else(|| {
        AppError::InternalError(anyhow::anyhow!(
            "Skill install directory is not valid UTF-8"
        ))
    })?;
    Ok(HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(LocalInstallTarget {
            schema_version: 1,
            skills_dir,
            linked_bundles,
        }))
}

fn is_local_install_request(req: &HttpRequest) -> bool {
    if crate::server::tailscale::is_ingress(req)
        || !req
            .peer_addr()
            .is_some_and(|peer| peer.ip().to_canonical().is_loopback())
        || [
            "origin",
            "forwarded",
            "x-forwarded-for",
            "x-forwarded-host",
            "x-forwarded-port",
            "x-forwarded-proto",
            "x-forwarded-prefix",
            "x-real-ip",
            "x-original-host",
            "tailscale-user-login",
            "tailscale-funnel-request",
        ]
        .into_iter()
        .any(|name| req.headers().contains_key(name))
    {
        return false;
    }

    req.headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Authority>().ok())
        .is_some_and(|authority| {
            let host = authority.host().trim_matches(['[', ']']);
            host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.to_canonical().is_loopback())
        })
}
