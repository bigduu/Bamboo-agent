use actix_web::body::MessageBody;
use actix_web::dev::{HttpServiceFactory, ServiceRequest, ServiceResponse};
use actix_web::middleware::DefaultHeaders;
use actix_web::middleware::{self, Next};
use actix_web::{error, guard, http::header, web, HttpRequest, HttpResponse};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::guests::{EditGuest, InviteLink, Permissions, Redeem, TOKEN_PREFIX};
use super::{AuthorKind, Post, Result, Settings};
use crate::error::AppError;
use crate::handlers::agent::actor_snapshot::host_owner_authorized;
use crate::handlers::settings::{
    has_usable_access_password, presented_bearer_token, RequireAccessPassword,
};
use crate::server::tailscale;
use crate::AppState;

pub(crate) fn local_scope() -> impl HttpServiceFactory {
    web::scope("/discussions")
        .wrap(middleware::from_fn(require_owner))
        .app_data(web::JsonConfig::default().limit(64 * 1024))
        .route("", web::get().to(list))
        .route("", web::post().to(create))
        .route("/activity", web::get().to(activity))
        .route("/archived", web::get().to(archived))
        .route("/{id}/manage", web::post().to(manage))
        .route("/{id}", web::get().to(read))
        .route("/{id}/members", web::post().to(add_member))
        .route("/{id}/members/{member_id}", web::patch().to(update_member))
        .route("/{id}/members/{member_id}", web::delete().to(remove_member))
        .route("/{id}/messages", web::post().to(post))
        .route("/{id}/guest-invites", web::post().to(create_invite))
        .route("/{id}/guests", web::get().to(guest_roster))
        .service(
            web::resource("/{id}/guests/{member_id}")
                .route(web::patch().to(edit_guest))
                .route(web::delete().to(remove_guest)),
        )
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
struct MemberUpdate {
    role: String,
    auto_participate: Option<bool>,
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

async fn activity(state: web::Data<AppState>) -> Result<HttpResponse> {
    Ok(private_json(state.discussions.activity().await?))
}

async fn archived(state: web::Data<AppState>) -> Result<HttpResponse> {
    Ok(private_json(super::management::archives(&state).await?))
}

async fn manage(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    change: web::Json<super::management::Change>,
) -> Result<HttpResponse> {
    Ok(private_json(
        super::management::change(&state, id.into_inner(), change.into_inner()).await?,
    ))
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

async fn update_member(
    state: web::Data<AppState>,
    path: web::Path<(Uuid, Uuid)>,
    request: web::Json<MemberUpdate>,
) -> Result<HttpResponse> {
    let (id, member_id) = path.into_inner();
    let request = request.into_inner();
    let summary = state
        .discussions
        .update_member(id, member_id, request.role, request.auto_participate)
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

fn usable_guest_transport(req: &HttpRequest) -> bool {
    tailscale::is_ingress(req)
        || (req.app_data::<RequireAccessPassword>().is_some()
            && (req.app_config().secure() || req.app_config().local_addr().ip().is_loopback()))
}

async fn require_guest_transport(
    request: ServiceRequest,
    next: Next<impl MessageBody>,
) -> actix_web::Result<ServiceResponse<impl MessageBody>> {
    let state = request
        .app_data::<web::Data<AppState>>()
        .ok_or_else(|| error::ErrorInternalServerError("Discussion state is unavailable"))?;
    let ready = usable_guest_transport(request.request())
        && has_usable_access_password(&*state.config.read().await);
    if !ready {
        return Err(error::ErrorForbidden(
            "Discussion guest access is unavailable",
        ));
    }
    next.call(request).await
}

pub(crate) fn guest_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(
        web::scope("/api/guest/v1/discussions")
            .wrap(middleware::from_fn(require_guest_transport))
            .wrap(DefaultHeaders::new().add((header::CACHE_CONTROL, "no-store")))
            .app_data(web::JsonConfig::default().limit(16 * 1024))
            .route("/guide", web::get().to(super::guide::response))
            .route("/{id}/join", web::post().to(redeem))
            .route("/{id}/membership", web::get().to(guest_membership))
            .route("/{id}/messages", web::post().to(guest_post))
            .route("/{id}/invites", web::post().to(delegate))
            .route("/{id}", web::get().to(guest_read)),
    )
    .service(
        web::resource("/")
            .guard(guard::Get())
            .guard(guard::fn_guard(|context| {
                let head = context.head();
                head.uri
                    .query()
                    .is_some_and(|query| query.split('&').any(|pair| pair == "discussion=guest"))
                    && head
                        .headers
                        .get(header::ACCEPT)
                        .and_then(|value| value.to_str().ok())
                        .is_some_and(|value| {
                            value
                                .split(',')
                                .any(|part| part.trim().split(';').next() == Some("text/markdown"))
                        })
            }))
            .wrap(middleware::from_fn(require_guest_transport))
            .route(web::get().to(super::guide::response)),
    );
}

async fn create_invite(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    form: web::Json<InviteRequest>,
    req: HttpRequest,
) -> Result<HttpResponse> {
    let origin = tailscale::active_origin(&req);
    if !(origin.is_some() || usable_guest_transport(&req))
        || !has_usable_access_password(&*state.config.read().await)
    {
        return Err(AppError::Forbidden(
            "Enable password-protected remote access to invite guests".into(),
        ));
    }
    let invitation = state
        .discussions
        .invite_guest(id.into_inner(), form.permissions, None)
        .await?;
    Ok(private_json(OwnerInvitation { invitation, origin }))
}

async fn guest_roster(state: web::Data<AppState>, id: web::Path<Uuid>) -> Result<HttpResponse> {
    Ok(private_json(
        state.discussions.guest_roster(id.into_inner()).await?,
    ))
}

async fn edit_guest(
    state: web::Data<AppState>,
    id: web::Path<(Uuid, Uuid)>,
    form: web::Json<EditGuest>,
) -> Result<HttpResponse> {
    let (group, guest) = id.into_inner();
    Ok(private_json(
        state
            .discussions
            .edit_guest(group, guest, form.into_inner())
            .await?,
    ))
}

async fn remove_guest(
    state: web::Data<AppState>,
    id: web::Path<(Uuid, Uuid)>,
) -> Result<HttpResponse> {
    let (group, guest) = id.into_inner();
    state.discussions.remove_guest(group, guest).await?;
    Ok(HttpResponse::NoContent().finish())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InviteRequest {
    permissions: Permissions,
}

#[derive(Serialize)]
struct OwnerInvitation {
    #[serde(flatten)]
    invitation: InviteLink,
    origin: Option<String>,
}

fn guest_token(req: &HttpRequest) -> Result<String> {
    presented_bearer_token(req)
        .filter(|value| {
            value.strip_prefix(TOKEN_PREFIX).is_some_and(|secret| {
                secret.len() == 64 && secret.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        })
        .map(str::to_owned)
        .ok_or_else(|| AppError::Unauthorized("Discussion guest access required".into()))
}

async fn redeem(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    form: web::Json<Redeem>,
) -> Result<HttpResponse> {
    let result = state
        .discussions
        .redeem_guest(id.into_inner(), form.into_inner())
        .await?;
    Ok(HttpResponse::Created().json(result))
}

async fn guest_membership(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    req: HttpRequest,
) -> Result<HttpResponse> {
    Ok(private_json(
        state
            .discussions
            .guest_membership(id.into_inner(), guest_token(&req)?)
            .await?,
    ))
}

async fn guest_read(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    query: web::Query<ReadQuery>,
    req: HttpRequest,
) -> Result<HttpResponse> {
    Ok(private_json(
        state
            .discussions
            .guest_view(id.into_inner(), guest_token(&req)?, query.after)
            .await?,
    ))
}

async fn guest_post(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    form: web::Json<Post>,
    req: HttpRequest,
) -> Result<HttpResponse> {
    Ok(private_json(
        state
            .discussions
            .guest_post(id.into_inner(), guest_token(&req)?, form.into_inner())
            .await?,
    ))
}

async fn delegate(
    state: web::Data<AppState>,
    id: web::Path<Uuid>,
    form: web::Json<InviteRequest>,
    req: HttpRequest,
) -> Result<HttpResponse> {
    let invitation = state
        .discussions
        .invite_guest(id.into_inner(), form.permissions, Some(guest_token(&req)?))
        .await?;
    Ok(HttpResponse::Created().json(invitation))
}
