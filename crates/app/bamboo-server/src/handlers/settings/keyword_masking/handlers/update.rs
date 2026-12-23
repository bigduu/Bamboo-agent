use crate::{
    app_state::{AppState, ConfigUpdateEffects},
    error::AppError,
};
use actix_web::{web, HttpResponse};
use bamboo_config::keyword_masking::KeywordEntry;

use super::super::{types::KeywordMaskingResponse, validation::build_validated_config};

/// Updates keyword masking configuration.
pub async fn update_keyword_masking_config(
    req: actix_web::HttpRequest,
    app_state: web::Data<AppState>,
    payload: web::Json<Vec<KeywordEntry>>,
) -> Result<HttpResponse, AppError> {
    if !crate::handlers::agent::actor_snapshot::host_owner_authorized(&app_state, &req).await {
        return Err(AppError::Unauthorized(
            "host_authentication_required".into(),
        ));
    }
    let config = build_validated_config(payload.into_inner())?;

    app_state
        .update_config(
            |current| {
                if !crate::handlers::agent::actor_snapshot::host_owner_for_config(current, &req) {
                    return Err(AppError::Unauthorized(
                        "host_authentication_required".into(),
                    ));
                }
                // Legacy clients only edit custom rules.
                current.keyword_masking.entries.clone_from(&config.entries);
                Ok(())
            },
            ConfigUpdateEffects {
                // Best-effort: keyword masking is a UX feature and should remain configurable
                // even when the provider is not yet configured.
                reload_provider: bamboo_config::patch::ReloadMode::BestEffort,
                reconcile_mcp: bamboo_config::patch::ReloadMode::None,
            },
        )
        .await?;

    Ok(HttpResponse::Ok().json(KeywordMaskingResponse::new(config.entries)))
}
