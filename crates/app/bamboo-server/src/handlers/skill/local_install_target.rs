use actix_web::{http::header, web, HttpRequest, HttpResponse};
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
    if !crate::handlers::direct_loopback::is_direct_loopback(&req) {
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
