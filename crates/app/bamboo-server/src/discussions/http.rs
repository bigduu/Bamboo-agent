use actix_web::body::MessageBody;
use actix_web::dev::{HttpServiceFactory, ServiceRequest, ServiceResponse};
use actix_web::middleware::{self, Next};
use actix_web::{error, http::header, web, HttpResponse};
use serde::Deserialize;
use uuid::Uuid;

use super::{AuthorKind, Post, Result, Settings};
use crate::handlers::agent::actor_snapshot::host_owner_authorized;
use crate::AppState;

pub(crate) fn local_scope() -> impl HttpServiceFactory {
    web::scope("/discussions")
        .wrap(middleware::from_fn(require_owner))
        .app_data(web::JsonConfig::default().limit(64 * 1024))
        .route("", web::get().to(list))
        .route("", web::post().to(create))
        .route("/{id}", web::get().to(read))
        .route("/{id}/members", web::post().to(add_member))
        .route(
            "/{id}/members/{member_id}",
            web::patch().to(update_member_role),
        )
        .route("/{id}/members/{member_id}", web::delete().to(remove_member))
        .route("/{id}/messages", web::post().to(post))
}

async fn require_owner(
    request: ServiceRequest,
    next: Next<impl MessageBody>,
) -> actix_web::Result<ServiceResponse<impl MessageBody>> {
    let state = request
        .app_data::<web::Data<AppState>>()
        .ok_or_else(|| error::ErrorInternalServerError("Discussion state is unavailable"))?;
    if !host_owner_authorized(state, request.request()).await {
        return Err(error::ErrorUnauthorized("Host owner access required"));
    }
    next.call(request).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    operation_id: Uuid,
    title: String,
    settings: Settings,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleUpdate {
    role: String,
}

#[derive(Deserialize)]
struct ReadQuery {
    after: Option<u64>,
}

fn private_json(body: impl serde::Serialize) -> HttpResponse {
    HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(body)
}

async fn list(state: web::Data<AppState>) -> Result<HttpResponse> {
    Ok(private_json(state.discussions.summaries().await?))
}

async fn create(state: web::Data<AppState>, request: web::Json<Create>) -> Result<HttpResponse> {
    let request = request.into_inner();
    let binding = state
        .discussions
        .create(request.operation_id, request.title, request.settings)
        .await?;
    Ok(private_json(binding))
}

async fn add_member(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    request: web::Json<Settings>,
) -> Result<HttpResponse> {
    let summary = state
        .discussions
        .add_member(id.into_inner(), request.into_inner())
        .await?;
    Ok(private_json(summary))
}

async fn update_member_role(
    state: web::Data<AppState>,
    path: web::Path<(Uuid, Uuid)>,
    request: web::Json<RoleUpdate>,
) -> Result<HttpResponse> {
    let (id, member_id) = path.into_inner();
    let summary = state
        .discussions
        .update_member_role(id, member_id, request.into_inner().role)
        .await?;
    Ok(private_json(summary))
}

async fn remove_member(
    state: web::Data<AppState>,
    path: web::Path<(Uuid, Uuid)>,
) -> Result<HttpResponse> {
    let (id, member_id) = path.into_inner();
    Ok(private_json(
        state.discussions.remove_member(id, member_id).await?,
    ))
}

async fn read(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    query: web::Query<ReadQuery>,
) -> Result<HttpResponse> {
    let binding = state.discussions.binding(id.into_inner()).await?;
    Ok(private_json(
        state.discussions.view(&binding, query.after).await?,
    ))
}

async fn post(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    request: web::Json<Post>,
) -> Result<HttpResponse> {
    let binding = state.discussions.binding(id.into_inner()).await?;
    Ok(private_json(
        state
            .discussions
            .publish(&binding, AuthorKind::Human, request.into_inner())
            .await?,
    ))
}
