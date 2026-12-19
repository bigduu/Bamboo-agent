//! A local review can bind chat once or also authorize future selections
//! from this exact Magpie gateway. Reading the preview never commits a change.
use super::*;
mod follow;
use crate::handlers::settings::access_control::{
    manual_local_integration_grant, ManualLocalIntegrationGrant,
};
pub(crate) use follow::spawn_magpie_follow;
pub(super) use follow::FollowPolicy;
use std::{
    fs::OpenOptions,
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
    time::Duration,
};

const MAX_HANDOFF: u64 = 16 * 1024;
const MAX_HELLO: usize = 4096;
const LOCAL_ONLY: &str = "Magpie setup requires authorized direct local Bamboo settings";
const INVALID_HANDOFF: &str =
    "Magpie's local selection is invalid; select the model again in Magpie";

#[derive(Deserialize)]
struct SelectionFile {
    model: Option<String>,
    handoff: Option<RawHandoff>,
}

#[derive(Deserialize)]
struct RawHandoff {
    version: Option<u32>,
    gateway: Option<String>,
    native_endpoints: Option<Vec<String>>,
    output_tokens: Option<u32>,
}

struct Selection {
    model: String,
    gateway: String,
    native_protocols: Vec<Protocol>,
    output_cap: Option<u32>,
    digest: String,
}

fn invalid_handoff() -> AppError {
    AppError::BadRequest(INVALID_HANDOFF.into())
}

#[cfg(test)]
struct TestHandoffPath(PathBuf);

fn handoff_path(_req: &HttpRequest) -> Option<PathBuf> {
    #[cfg(test)]
    if let Some(path) = _req.app_data::<web::Data<TestHandoffPath>>() {
        return Some(path.0.clone());
    }
    local_selection_path()
}

fn local_selection_path() -> Option<PathBuf> {
    // Match the plugin's literal ~/.config path rather than the Bamboo data dir.
    std::env::home_dir()
        .filter(|home| home.is_absolute())
        .map(|home| home.join(".config/magpie-bamboo/selection.json"))
}

fn read_selection(path: &Path) -> Result<Option<Selection>, AppError> {
    let metadata = match path.symlink_metadata() {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(invalid_handoff()),
    };
    if !metadata.is_file() || metadata.len() > MAX_HANDOFF {
        return Err(invalid_handoff());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(|_| invalid_handoff())?;
    if !file.metadata().is_ok_and(|meta| meta.is_file()) {
        return Err(invalid_handoff());
    }
    let mut bytes = Vec::new();
    file.take(MAX_HANDOFF + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid_handoff())?;
    if bytes.len() as u64 > MAX_HANDOFF {
        return Err(invalid_handoff());
    }

    let raw: SelectionFile = serde_json::from_slice(&bytes).map_err(|_| invalid_handoff())?;
    let Some(raw_handoff) = raw.handoff else {
        return Ok(None);
    };
    if raw_handoff.version.is_none()
        && raw_handoff.gateway.is_none()
        && raw_handoff.native_endpoints.is_none()
        && raw_handoff.output_tokens.is_none()
    {
        // Magpie restores/removes the owned dotted keys on its Off action.
        return Ok(None);
    }
    let model = raw
        .model
        .filter(|model| valid_model(model))
        .ok_or_else(invalid_handoff)?;
    let endpoints = raw_handoff.native_endpoints.ok_or_else(invalid_handoff)?;
    if raw_handoff.version != Some(1)
        || raw_handoff.output_tokens == Some(0)
        || endpoints.len() > 64
        || endpoints.iter().any(|endpoint| endpoint.len() > 512)
    {
        return Err(invalid_handoff());
    }
    let gateway = validate_gateway(&raw_handoff.gateway.ok_or_else(invalid_handoff)?)
        .map_err(|_| invalid_handoff())?;
    let native_protocols = [
        (Protocol::Chat, "/v1/chat/completions"),
        (Protocol::Responses, "/v1/responses"),
        (Protocol::Anthropic, "/v1/messages"),
        (
            Protocol::Gemini,
            "/v1beta/models/{model}:streamGenerateContent",
        ),
    ]
    .into_iter()
    .filter_map(|(protocol, route)| {
        endpoints
            .iter()
            .any(|endpoint| endpoint == route)
            .then_some(protocol)
    })
    .collect();
    Ok(Some(Selection {
        model,
        gateway,
        native_protocols,
        output_cap: raw_handoff.output_tokens,
        digest: hex::encode(&Sha256::digest(bytes)[..]),
    }))
}

pub(crate) fn magpie_handoff_available(http: &HttpRequest, config: &Config) -> bool {
    authorize(http, config).is_ok()
}

fn authorize(http: &HttpRequest, config: &Config) -> Result<ManualLocalIntegrationGrant, AppError> {
    require_local(http, config)?;
    if http
        .headers()
        .keys()
        .any(|name| name.as_str().starts_with("x-forwarded-"))
        || http.headers().contains_key("x-real-ip")
        || http
            .headers()
            .get("sec-fetch-site")
            .is_some_and(|site| site != "same-origin" && site != "none")
    {
        return Err(AppError::Forbidden(LOCAL_ONLY.into()));
    }
    manual_local_integration_grant(http, config)
        .ok_or_else(|| AppError::Forbidden(LOCAL_ONLY.into()))
}

fn still_authorized(
    grant: &ManualLocalIntegrationGrant,
    config: &Config,
) -> Result<(), MutationError> {
    if grant.still_authorized(config) {
        Ok(())
    } else {
        Err(MutationError::Forbidden(LOCAL_ONLY.into()))
    }
}

fn check_incarnation(state: &AppState, incarnation: uuid::Uuid) -> Result<(), AppError> {
    if incarnation == state.magpie_host_incarnation {
        Ok(())
    } else {
        Err(AppError::MagpieHostChanged)
    }
}

pub async fn get_magpie_handoff(
    http: HttpRequest,
    state: web::Data<AppState>,
) -> Result<HttpResponse, AppError> {
    let _io = state.config_io_lock.lock().await;
    let config = state.config.read().await;
    authorize(&http, &config)?;
    let revision = state
        .config_facade
        .as_ref()
        .ok_or_else(|| AppError::BadRequest("Provider settings are unavailable".into()))?
        .registry()
        .providers
        .snapshot()
        .revision;
    let active_id = config.provider_instances.iter().find_map(|(id, instance)| {
        if !id.starts_with(PREFIX) {
            return None;
        }
        let lease = ownership(instance).ok().flatten()?.chat?;
        (lease.applied.provider == *id).then_some(id)
    });
    let selection = match handoff_path(&http) {
        Some(path) => read_selection(&path),
        None => Ok(None),
    };
    let binding = follow::active(&config);
    let mut response = json!({
        "available": matches!(&selection, Ok(Some(_))),
        "host_incarnation": state.magpie_host_incarnation,
        "provider_revision": revision,
        "follow_supported": true,
        "following": binding.is_some(),
        "follow_pending": false,
    });
    if let Some(id) = active_id {
        response["active_provider_instance_id"] = json!(id);
    }
    if selection.is_err() {
        response["handoff_error"] = json!(INVALID_HANDOFF);
    }
    if let Ok(Some(selection)) = selection {
        let reviewed = if let Some(binding) = binding {
            let pending = binding.next(&config, &selection, revision).is_some()
                && follow::healthy_revision(&state) == Some(revision);
            response["follow_pending"] = json!(pending);
            binding.digest == selection.digest
        } else {
            config.provider_instances.iter().any(|(id, instance)| {
                id.starts_with(PREFIX)
                    && instance.enabled
                    && ownership(instance)
                        .ok()
                        .flatten()
                        .and_then(|record| record.reviewed_handoff)
                        .as_ref()
                        == Some(&selection.digest)
            })
        };
        response["reviewed"] = json!(reviewed);
        response["model"] = json!(selection.model);
        response["gateway"] = json!(selection.gateway);
        response["native_protocols"] = json!(selection.native_protocols);
        if let Some(cap) = selection.output_cap {
            response["output_cap"] = json!(cap);
        }
        response["handoff_digest"] = json!(selection.digest);
    }
    Ok(HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(response))
}

// Probe a known route without sending a key/cookie or following a redirect.
// This checks the local service's identification, not model access.
async fn gateway_is_magpie(origin: &str) -> bool {
    async fn hello(origin: &str) -> Option<bool> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .ok()?;
        let mut response = client
            .get(format!("{origin}/api/hello"))
            .send()
            .await
            .ok()?;
        if response.status() != reqwest::StatusCode::OK {
            return Some(false);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if bytes.len().saturating_add(chunk.len()) > MAX_HELLO {
                return Some(false);
            }
            bytes.extend_from_slice(&chunk);
        }
        #[derive(Deserialize)]
        struct Hello {
            name: String,
            version: String,
        }
        let hello: Hello = serde_json::from_slice(&bytes).ok()?;
        Some(hello.name == "magpie" && !hello.version.trim().is_empty())
    }
    hello(origin).await.unwrap_or(false)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplyHandoff {
    handoff_digest: String,
    protocol: Protocol,
    max_output_tokens: Option<u32>,
    allow_translation: bool,
    use_for_chat: bool,
    #[serde(default)]
    follow_model: bool,
    host_incarnation: uuid::Uuid,
    expected_revision: u64,
    gateway_key: Option<String>,
}

pub async fn apply_magpie_handoff(
    http: HttpRequest,
    state: web::Data<AppState>,
    request: web::Json<ApplyHandoff>,
) -> Result<HttpResponse, AppError> {
    let grant = authorize(&http, &*state.config.read().await)?;
    let request = request.into_inner();
    check_incarnation(&state, request.host_incarnation)?;
    if request.follow_model && !request.use_for_chat {
        return Err(AppError::BadRequest(
            "Following Magpie requires making it the chat default".into(),
        ));
    }
    let path = handoff_path(&http).ok_or(AppError::MagpieHandoffChanged)?;
    let selection = read_selection(&path)
        .ok()
        .flatten()
        .filter(|selection| selection.digest == request.handoff_digest)
        .ok_or(AppError::MagpieHandoffChanged)?;
    let routing = if selection.native_protocols.contains(&request.protocol) {
        Routing::ReportedNative
    } else if request.allow_translation {
        Routing::AllowGatewayTranslation
    } else {
        return Err(AppError::BadRequest("This protocol was not reported as native; explicitly allow Magpie translation to use it".into()));
    };
    if let (Some(limit), Some(chosen)) = (selection.output_cap, request.max_output_tokens) {
        if chosen > limit {
            return Err(AppError::BadRequest(
                "Output cap cannot exceed Magpie's reported maximum".into(),
            ));
        }
    }
    let review = ReviewedHandoff {
        digest: selection.digest,
        follow: request.follow_model.then(|| FollowPolicy {
            origin: selection.gateway.clone(),
            preferred: request.protocol,
            max_output_tokens: request.max_output_tokens,
        }),
    };
    let connect = ConnectMagpieRequest {
        expected_revision: request.expected_revision,
        gateway_origin: selection.gateway,
        model: selection.model,
        protocol: request.protocol,
        routing,
        max_output_tokens: request.max_output_tokens.or_else(|| {
            (request.protocol == Protocol::Anthropic)
                .then_some(selection.output_cap)
                .flatten()
        }),
        gateway_key: request.gateway_key,
        use_for_chat: request.use_for_chat,
    };
    plan(&connect).map_err(map_mutation_error)?;
    if !gateway_is_magpie(&connect.gateway_origin).await {
        return Err(AppError::BadRequest(
            "The selected loopback gateway did not identify itself as Magpie".into(),
        ));
    }
    connect_magpie_guarded(state, connect, Some(review), move |current| {
        still_authorized(&grant, current)?;
        verify_selection(&path, &request.handoff_digest)
    })
    .await
    .map(|receipt| HttpResponse::Ok().json(receipt))
}

fn verify_selection(path: &Path, digest: &str) -> Result<(), MutationError> {
    if read_selection(path)
        .ok()
        .flatten()
        .is_some_and(|file| file.digest == digest)
    {
        Ok(())
    } else {
        Err(MutationError::MagpieHandoffChanged)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisconnectHandoff {
    host_incarnation: uuid::Uuid,
    expected_revision: u64,
    provider_instance_id: String,
}

pub async fn disconnect_magpie_handoff(
    http: HttpRequest,
    state: web::Data<AppState>,
    request: web::Json<DisconnectHandoff>,
) -> Result<HttpResponse, AppError> {
    let grant = authorize(&http, &*state.config.read().await)?;
    let request = request.into_inner();
    check_incarnation(&state, request.host_incarnation)?;
    disconnect_magpie_guarded(
        state,
        DisconnectMagpieRequest {
            expected_revision: request.expected_revision,
            provider_instance_id: request.provider_instance_id,
        },
        true,
        move |current| still_authorized(&grant, current),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{http::StatusCode, test as actix_test, App, HttpServer};
    use serde_json::Value;

    fn selection_fixture(origin: &str) -> Value {
        json!({
            "model": "gateway/exact",
            "handoff": {
                "version": 1,
                "gateway": origin,
                "native_endpoints": ["/v1/chat/completions", "/v1/responses", "/v1/messages",
                    "/v1beta/models/{model}:streamGenerateContent"],
                "output_tokens": 4096
            }
        })
    }

    fn write_selection(path: &Path, value: &Value) {
        std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
    }

    #[test]
    fn selection_is_bounded_read_only_and_allows_magpies_null_and_off() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("selection.json");
        assert!(read_selection(&path).unwrap().is_none());
        let mut fixture = selection_fixture("http://127.0.0.1:3425");
        fixture["handoff"]["output_tokens"] = Value::Null;
        write_selection(&path, &fixture);
        let selection = read_selection(&path).unwrap().unwrap();
        assert_eq!(selection.model, "gateway/exact");
        assert_eq!(selection.output_cap, None);
        assert_eq!(selection.native_protocols.len(), 4);
        let before = std::fs::read(&path).unwrap();
        assert_eq!(selection.digest, hex::encode(&Sha256::digest(&before)[..]));
        assert_eq!(std::fs::read(&path).unwrap(), before);

        for bad in [
            "http://localhost:3425",
            "http://192.0.2.1:3425",
            "http://127.0.0.1:3425/path",
        ] {
            fixture["handoff"]["gateway"] = json!(bad);
            write_selection(&path, &fixture);
            assert!(read_selection(&path).is_err());
        }
        write_selection(&path, &json!({"model":"restored/model","handoff":{}}));
        assert!(read_selection(&path).unwrap().is_none());
        std::fs::write(&path, vec![b' '; MAX_HANDOFF as usize + 1]).unwrap();
        assert!(read_selection(&path).is_err());
        #[cfg(unix)]
        {
            let link = tmp.path().join("linked.json");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            assert!(read_selection(&link).is_err());
        }
    }

    #[actix_web::test]
    async fn identity_probe_rejects_redirect_even_to_a_magpie_response() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let followed = Arc::new(AtomicBool::new(false));
        let observed = followed.clone();
        let server = HttpServer::new(move || {
            let observed = observed.clone();
            App::new()
                .route(
                    "/api/hello",
                    web::get().to(|| async {
                        HttpResponse::Found()
                            .insert_header((header::LOCATION, "/other"))
                            .finish()
                    }),
                )
                .route(
                    "/other",
                    web::get().to(move || {
                        let observed = observed.clone();
                        async move {
                            observed.store(true, Ordering::Relaxed);
                            HttpResponse::Ok().json(json!({"name":"magpie","version":"fixture"}))
                        }
                    }),
                )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        assert!(!gateway_is_magpie(&origin).await);
        assert!(!followed.load(Ordering::Relaxed));
        handle.stop(true).await;
    }

    async fn gateway() -> (String, actix_web::dev::ServerHandle) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = HttpServer::new(|| {
            App::new().route(
                "/api/hello",
                web::get().to(|request: HttpRequest| async move {
                    assert!(!request.headers().contains_key(header::AUTHORIZATION));
                    assert!(!request.headers().contains_key(header::COOKIE));
                    HttpResponse::Ok().json(json!({"name":"magpie","version":"fixture"}))
                }),
            )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let server_handle = server.handle();
        actix_web::rt::spawn(server);
        (origin, server_handle)
    }

    async fn host() -> (tempfile::TempDir, web::Data<AppState>) {
        let home = tempfile::tempdir().unwrap();
        let config_path = home.path().join("config.json");
        let mut config = serde_json::to_value(super::super::tests::fixture()).unwrap();
        config["provider_instances"]["user-provider"]["api_key"] = json!("existing-fixture-key");
        write_selection(&config_path, &config);
        let mut state = AppState::new(home.path().to_path_buf()).await.unwrap();
        state.stop_config_watcher_for_test();
        (home, web::Data::new(state))
    }

    #[actix_web::test]
    async fn local_settings_review_then_apply_is_revisioned_and_disconnect_is_scoped() {
        let (origin, server_handle) = gateway().await;
        let (home, state) = host().await;
        let config_path = home.path().join("config.json");
        let path = home.path().join("selection.json");
        let mut fixture = selection_fixture(&origin);
        fixture["handoff"]["native_endpoints"] = json!(["/v1/chat/completions"]);
        write_selection(&path, &fixture);
        let app = actix_test::init_service(
            App::new()
                .app_data(state.clone())
                .app_data(web::Data::new(TestHandoffPath(path.clone())))
                .route("/handoff", web::get().to(get_magpie_handoff))
                .route("/apply", web::post().to(apply_magpie_handoff))
                .route("/disconnect", web::post().to(disconnect_magpie_handoff)),
        )
        .await;
        let local = |method, uri: &str| {
            actix_test::TestRequest::default()
                .method(method)
                .uri(uri)
                .peer_addr("127.0.0.1:39933".parse().unwrap())
                .insert_header((header::HOST, "127.0.0.1:9562"))
        };
        let get = || local(actix_web::http::Method::GET, "/handoff");
        let post = |uri| local(actix_web::http::Method::POST, uri);
        let response = actix_test::call_service(
            &app,
            get()
                .insert_header((header::ORIGIN, "https://example.com"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let response = actix_test::call_service(&app, get().to_request()).await;
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        let preview: Value = actix_test::read_body_json(response).await;
        assert_eq!(preview["follow_supported"], true);
        assert_eq!(preview["following"], false);
        assert_eq!(preview["available"], true);
        assert_eq!(preview["reviewed"], false);
        assert_eq!(preview["native_protocols"], json!(["chat"]));
        assert!(!preview.to_string().contains("existing-fixture-key"));
        assert!(!preview.to_string().contains("magpie-bamboo"));
        let before = std::fs::read(&config_path).unwrap();
        let apply = json!({
            "handoff_digest": preview["handoff_digest"], "protocol":"chat",
            "allow_translation":false,"use_for_chat":true,
            "host_incarnation":preview["host_incarnation"],"expected_revision":preview["provider_revision"]
        });
        for (key, value, status) in [
            (
                "host_incarnation",
                json!(uuid::Uuid::nil()),
                StatusCode::CONFLICT,
            ),
            ("handoff_digest", json!("changed"), StatusCode::CONFLICT),
            ("expected_revision", json!(u64::MAX), StatusCode::CONFLICT),
            ("protocol", json!("responses"), StatusCode::BAD_REQUEST),
        ] {
            let mut invalid = apply.clone();
            invalid[key] = value;
            let response =
                actix_test::call_service(&app, post("/apply").set_json(&invalid).to_request())
                    .await;
            assert_eq!(
                response.status(),
                status,
                "{:?}",
                actix_test::read_body(response).await
            );
        }
        fixture["model"] = json!("gateway/reselected");
        write_selection(&path, &fixture);
        let response =
            actix_test::call_service(&app, post("/apply").set_json(&apply).to_request()).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(std::fs::read(&config_path).unwrap(), before);
        fixture["model"] = json!("gateway/exact");
        write_selection(&path, &fixture);

        let response =
            actix_test::call_service(&app, post("/apply").set_json(&apply).to_request()).await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{:?}",
            actix_test::read_body(response).await
        );
        let receipt: Value = actix_test::read_body_json(response).await;
        assert_eq!(receipt["chat_binding"], "bound");
        assert!(!receipt.to_string().contains("magpie-bamboo"));
        let applied: Value = actix_test::call_and_read_body_json(&app, get().to_request()).await;
        assert_eq!(applied["reviewed"], true);
        assert_eq!(applied["following"], false);
        let mut another = fixture.clone();
        another["model"] = json!("gateway/another");
        write_selection(&path, &another);
        assert!(!follow::reconcile(&state.clone().into_inner(), &path)
            .await
            .unwrap());
        std::fs::write(&path, "{truncated").unwrap();
        let invalid: Value = actix_test::call_and_read_body_json(&app, get().to_request()).await;
        assert_eq!(invalid["available"], false);
        assert_eq!(invalid["handoff_error"], INVALID_HANDOFF);
        assert_eq!(
            invalid["active_provider_instance_id"],
            receipt["provider_instance_id"]
        );
        std::fs::remove_file(&path).unwrap();
        let after: Value = actix_test::call_and_read_body_json(&app, get().to_request()).await;
        assert_eq!(after["available"], false);
        assert_eq!(
            after["active_provider_instance_id"],
            receipt["provider_instance_id"]
        );
        let disconnect = json!({
            "host_incarnation":preview["host_incarnation"], "expected_revision":receipt["revision"],
            "provider_instance_id":receipt["provider_instance_id"]
        });
        let response =
            actix_test::call_service(&app, post("/disconnect").set_json(&disconnect).to_request())
                .await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{:?}",
            actix_test::read_body(response).await
        );
        let receipt: Value = actix_test::read_body_json(response).await;
        assert_eq!(receipt["chat_binding"], "restored");
        assert_eq!(receipt["provider_retained"], true);
        assert_eq!(receipt["credential_action"], "unchanged");
        assert_eq!(
            state
                .config
                .read()
                .await
                .defaults
                .as_ref()
                .unwrap()
                .chat
                .provider,
            "user-provider"
        );
        write_selection(&path, &fixture);
        let reselected: Value = actix_test::call_and_read_body_json(&app, get().to_request()).await;
        assert_eq!(reselected["handoff_digest"], preview["handoff_digest"]);
        assert_eq!(reselected["reviewed"], false);
        server_handle.stop(true).await;
    }

    #[actix_web::test]
    async fn manual_chat_changes_retire_following_even_if_the_same_model_is_chosen_again() {
        use super::super::super::{sections, set_bamboo_config};
        use crate::handlers::settings::provider_instances::set_default_provider_instance;
        for route in ["/config", "/settings", "/default"] {
            let (_home, state) = host().await;
            let app = actix_test::init_service(
                App::new()
                    .app_data(state.clone())
                    .route(
                        "/settings",
                        web::get().to(sections::get_provider_settings_section),
                    )
                    .route(
                        "/settings",
                        web::put().to(sections::put_provider_settings_section),
                    )
                    .route("/config", web::post().to(set_bamboo_config))
                    .route("/default", web::post().to(set_default_provider_instance)),
            )
            .await;
            let get = || actix_test::TestRequest::get().uri("/settings").to_request();
            let before: Value = actix_test::call_and_read_body_json(&app, get()).await;
            let origin = "http://127.0.0.1:3425";
            let receipt = connect_magpie_guarded(
                state.clone(),
                ConnectMagpieRequest {
                    expected_revision: before["revision"].as_u64().unwrap(),
                    gateway_origin: origin.into(),
                    model: "gateway/original".into(),
                    protocol: Protocol::Chat,
                    routing: Routing::ReportedNative,
                    max_output_tokens: None,
                    gateway_key: None,
                    use_for_chat: true,
                },
                Some(ReviewedHandoff {
                    digest: "fixture".into(),
                    follow: Some(FollowPolicy {
                        origin: origin.into(),
                        preferred: Protocol::Chat,
                        max_output_tokens: None,
                    }),
                }),
                |_| Ok(()),
            )
            .await
            .unwrap();
            let id = receipt["provider_instance_id"].as_str().unwrap();
            let bound: Value = actix_test::call_and_read_body_json(&app, get()).await;
            assert!(follow::active(&*state.config.read().await).is_some());
            for selection in [&before, &bound] {
                let chat = &selection["data"]["defaults"]["chat"];
                let req = if route == "/default" {
                    actix_test::TestRequest::post().uri(route).set_json(json!({
                        "default_provider_instance_id": chat["provider"]
                    }))
                } else if route == "/settings" {
                    let mut current: Value = actix_test::call_and_read_body_json(&app, get()).await;
                    current["data"]["defaults"]["chat"] = chat.clone();
                    actix_test::TestRequest::put()
                        .uri("/settings")
                        .set_json(json!({
                            "expected_revision": current["revision"], "data": current["data"]
                        }))
                } else {
                    actix_test::TestRequest::post().uri("/config").set_json(json!({
                        "defaults": { "chat": chat }, "default_provider_instance": chat["provider"]
                    }))
                };
                let response = actix_test::call_service(&app, req.to_request()).await;
                assert_eq!(
                    response.status(),
                    StatusCode::OK,
                    "{:?}",
                    actix_test::read_body(response).await
                );
                let live = state.config.read().await;
                if route == "/default" {
                    assert_eq!(json!(live.default_provider_instance), chat["provider"]);
                } else {
                    assert_eq!(json!(live.defaults.as_ref().unwrap().chat), *chat);
                }
                assert!(ownership(&live.provider_instances[id])
                    .unwrap()
                    .unwrap()
                    .chat
                    .is_none());
                assert!(follow::active(&live).is_none());
            }
        }
    }

    #[actix_web::test]
    async fn one_local_confirmation_follows_native_changes_and_releases_the_original_default() {
        let (origin, server_handle) = gateway().await;
        let (home, state) = host().await;
        let host = state.clone().into_inner();
        let path = home.path().join("selection.json");
        let first = selection_fixture(&origin);
        write_selection(&path, &first);
        let local = || {
            actix_test::TestRequest::default()
                .peer_addr("127.0.0.1:39933".parse().unwrap())
                .insert_header((header::HOST, "127.0.0.1:9562"))
                .app_data(web::Data::new(TestHandoffPath(path.clone())))
                .to_http_request()
        };
        let preview = || async {
            let response = get_magpie_handoff(local(), state.clone()).await.unwrap();
            let bytes = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            serde_json::from_slice::<Value>(&bytes).unwrap()
        };
        let initial = preview().await;
        let apply = |use_for_chat| {
            web::Json(ApplyHandoff {
                host_incarnation: host.magpie_host_incarnation,
                expected_revision: initial["provider_revision"].as_u64().unwrap(),
                handoff_digest: initial["handoff_digest"].as_str().unwrap().to_owned(),
                protocol: Protocol::Responses,
                allow_translation: false,
                max_output_tokens: None,
                use_for_chat,
                follow_model: true,
                gateway_key: Some("private-gateway-fixture".to_owned()),
            })
        };
        assert!(matches!(
            apply_magpie_handoff(local(), state.clone(), apply(false)).await,
            Err(AppError::BadRequest(_))
        ));
        apply_magpie_handoff(local(), state.clone(), apply(true))
            .await
            .unwrap();
        let bound = preview().await;
        assert_eq!(bound["following"], true);
        assert_eq!(bound["follow_pending"], false);
        assert!(!bound.to_string().contains("private-gateway-fixture"));
        let prior_chat = host
            .config
            .read()
            .await
            .defaults
            .as_ref()
            .unwrap()
            .chat
            .clone();
        host.provider_registry
            .provider_for_configured_model(&*host.config.read().await, &prior_chat)
            .unwrap();
        assert!(!follow::reconcile(&host, &path).await.unwrap());

        let mut second = first.clone();
        second["model"] = json!("gateway/other");
        second["handoff"]["native_endpoints"] = json!(["/v1/chat/completions"]);
        write_selection(&path, &second);
        let pending = preview().await;
        assert_eq!(pending["follow_pending"], true);
        assert_eq!(pending["provider_revision"], bound["provider_revision"]);
        assert!(follow::reconcile(&host, &path).await.unwrap());
        let switched = preview().await;
        assert_eq!(switched["reviewed"], true);
        assert_eq!(switched["following"], true);
        assert_eq!(switched["follow_pending"], false);
        {
            let config = host.config.read().await;
            let defaults = config.defaults.as_ref().unwrap();
            assert_eq!(defaults.chat.model, "gateway/other");
            // Bodhi sends explicit provider/model pairs. Both the new default
            // and the account an existing session used must remain routable.
            host.provider_registry
                .provider_for_configured_model(&config, &defaults.chat)
                .unwrap();
            host.provider_registry
                .provider_for_configured_model(&config, &prior_chat)
                .unwrap();
            assert_eq!(
                config.default_provider_instance.as_ref(),
                Some(&defaults.chat.provider)
            );
            assert_eq!(defaults.fast.as_ref().unwrap().model, "fast-manual");
            let instance = &config.provider_instances[&defaults.chat.provider];
            assert_eq!(instance.api_key, "private-gateway-fixture");
            assert!(ownership(instance).unwrap().unwrap().protocol == Protocol::Chat);
            let mut edited = config.clone();
            edited.defaults.as_mut().unwrap().chat.model = "manual".to_owned();
            assert!(follow::active(&edited).is_none());
            let mut edited = config.clone();
            edited
                .provider_instances
                .get_mut(&defaults.chat.provider)
                .unwrap()
                .enabled = false;
            assert!(follow::active(&edited).is_none());
        }
        for blocked in [
            selection_fixture("https://127.0.0.1:9443"),
            json!({"model":"only/translated","handoff":{"version":1,"gateway":origin,"native_endpoints":[]}}),
            json!({"model":"missing/cap","handoff":{"version":1,"gateway":origin,"native_endpoints":["/v1/messages"]}}),
            json!({"handoff":{}}),
        ] {
            write_selection(&path, &blocked);
            assert!(!follow::reconcile(&host, &path).await.unwrap());
            assert_eq!(
                preview().await["provider_revision"],
                switched["provider_revision"]
            );
        }
        write_selection(&path, &first);
        assert!(verify_selection(&path, pending["handoff_digest"].as_str().unwrap()).is_err());
        let original_id = bound["active_provider_instance_id"].as_str().unwrap();
        let rename = |name: &str| {
            host.config
                .try_write()
                .unwrap()
                .provider_instances
                .get_mut(original_id)
                .unwrap()
                .label = Some(name.to_owned());
        };
        rename("User edit");
        let blocked = preview().await;
        assert_eq!(blocked["follow_pending"], false);
        assert_eq!(blocked["reviewed"], false);
        assert!(!follow::reconcile(&host, &path).await.unwrap());
        rename("Magpie");
        let returning = preview().await;
        assert_eq!(returning["follow_pending"], true);
        assert_eq!(returning["reviewed"], false);
        assert!(follow::reconcile(&host, &path).await.unwrap());
        let restored = preview().await;
        assert_eq!(
            restored["active_provider_instance_id"],
            bound["active_provider_instance_id"]
        );
        assert!(!follow::reconcile(&host, &path).await.unwrap());
        disconnect_magpie_handoff(
            local(),
            state.clone(),
            web::Json(DisconnectHandoff {
                host_incarnation: host.magpie_host_incarnation,
                expected_revision: restored["provider_revision"].as_u64().unwrap(),
                provider_instance_id: restored["active_provider_instance_id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            }),
        )
        .await
        .unwrap();
        write_selection(&path, &second);
        assert!(!follow::reconcile(&host, &path).await.unwrap());
        assert_eq!(preview().await["following"], false);
        assert_eq!(
            host.config
                .read()
                .await
                .default_provider_instance
                .as_deref(),
            Some("user-provider")
        );
        assert_eq!(
            host.config
                .read()
                .await
                .defaults
                .as_ref()
                .unwrap()
                .chat
                .provider,
            "user-provider"
        );
        server_handle.stop(true).await;
    }
}
