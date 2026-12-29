use actix_web::web;

use super::{
    get_available_tools, get_available_workflows, get_filtered_tools,
    get_reuse_draft_candidate_preview, get_skill, list_reuse_draft_candidates, list_skills,
};

/// Configure skill routes
pub fn config(cfg: &mut web::ServiceConfig) {
    cfg.route("/skills", web::get().to(list_skills))
        .route(
            "/skills/reuse-drafts/candidates",
            web::get().to(list_reuse_draft_candidates),
        )
        .route(
            "/skills/reuse-drafts/candidates/{id}",
            web::get().to(get_reuse_draft_candidate_preview),
        )
        .route(
            "/skills/import/preview",
            web::post().to(super::import::preview),
        )
        .route("/skills/import", web::post().to(super::import::install))
        .route(
            "/skills/available-tools",
            web::get().to(get_available_tools),
        )
        .route("/skills/filtered-tools", web::get().to(get_filtered_tools))
        .route(
            "/skills/available-workflows",
            web::get().to(get_available_workflows),
        )
        .route("/skills/{id}", web::get().to(get_skill));
}
