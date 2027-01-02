//! Authenticated workbench API over the same page used by the agent tool.

use actix_web::{http::StatusCode, web, HttpResponse};
use bamboo_domain::JsonFields;
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::app_state::AppState;
use crate::browser::{BrowserError, BrowserManager, BrowserProfileMode, MAX_VIEWPORT_AXIS};

fn error_response(error: BrowserError) -> HttpResponse {
    let (status, code) = match &error {
        BrowserError::Unavailable(_) => (StatusCode::SERVICE_UNAVAILABLE, "browser_unavailable"),
        BrowserError::NotOpen => (StatusCode::NOT_FOUND, "browser_not_open"),
        BrowserError::ProfileModeConflict => {
            (StatusCode::CONFLICT, "browser_profile_mode_conflict")
        }
        BrowserError::Busy => (StatusCode::SERVICE_UNAVAILABLE, "browser_busy"),
        BrowserError::StaleEpoch => (StatusCode::CONFLICT, "stale_epoch"),
        BrowserError::StaleDialog => (StatusCode::CONFLICT, "stale_dialog"),
        BrowserError::DialogPending => (StatusCode::CONFLICT, "dialog_pending"),
        BrowserError::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid_browser_request"),
        BrowserError::Failed(_) => (StatusCode::BAD_GATEWAY, "browser_action_failed"),
    };
    HttpResponse::build(status)
        .json(json!({"error":{"message":error.to_string(),"type":"browser_error","code":code}}))
}

// Check existence before command-specific validation, including open request parsing.
async fn with_session(
    state: &AppState,
    path: web::Path<String>,
    run: impl AsyncFnOnce(&BrowserManager, &str) -> Result<HttpResponse, BrowserError>,
) -> HttpResponse {
    let id = path.into_inner();
    if state.session_store.get_index_entry(&id).await.is_none() {
        return HttpResponse::NotFound().json(json!({"error":{"message":"Session not found","type":"not_found","code":"session_not_found"}}));
    }
    run(&state.browser, &id)
        .await
        .unwrap_or_else(error_response)
}

fn ok_json(value: Value) -> HttpResponse {
    HttpResponse::Ok().json(value)
}

async fn command(
    state: web::Data<AppState>,
    path: web::Path<String>,
    action: &str,
    arguments: impl FnOnce() -> Result<Value, BrowserError>,
) -> HttpResponse {
    with_session(&state, path, async |browser, id| {
        browser.command(id, action, arguments()?).await.map(ok_json)
    })
    .await
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserOpenRequest {
    // Missing means preserve/default. Explicit null is an invalid mode.
    #[serde(default, deserialize_with = "crate::handlers::deserialize_present")]
    profile_mode: Option<BrowserProfileMode>,
}

fn parse_open_request(body: &[u8]) -> Result<BrowserOpenRequest, BrowserError> {
    if body.is_empty() {
        return Ok(BrowserOpenRequest::default());
    }
    if body.len() > 256 {
        return Err(BrowserError::Invalid(
            "browser open request too large".into(),
        ));
    }
    // Derived struct decoding also accepts sequences such as [] with default
    // fields. The HTTP contract allows only an object (or no body at all).
    if body
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
        != Some(b'{')
    {
        return Err(BrowserError::Invalid(
            "browser open request must be an object".into(),
        ));
    }
    serde_json::from_slice(body)
        .map_err(|_| BrowserError::Invalid("profile_mode must be shared or clean".into()))
}

pub async fn open(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> HttpResponse {
    let epoch = state.browser.open_epoch();
    with_session(&state, path, async |browser, id| {
        let request = parse_open_request(&body)?;
        browser
            .open_with_mode_in_epoch(id, epoch, request.profile_mode)
            .await
            .map(ok_json)
    })
    .await
}

#[cfg(test)]
mod profile_contract_tests {
    use super::*;

    #[test]
    fn open_accepts_only_empty_or_strict_optional_profile_mode() {
        for bytes in [b"".as_slice(), b"{}", b" \n{}\r\n"] {
            assert_eq!(parse_open_request(bytes).unwrap().profile_mode, None);
        }
        assert_eq!(
            parse_open_request(br#"{"profile_mode":"shared"}"#)
                .unwrap()
                .profile_mode,
            Some(BrowserProfileMode::Shared)
        );
        assert_eq!(
            parse_open_request(br#"{"profile_mode":"clean"}"#)
                .unwrap()
                .profile_mode,
            Some(BrowserProfileMode::Clean)
        );
        for bytes in [
            b"null".as_slice(),
            b"[]",
            br#"["clean"]"#,
            b"[null]",
            br#"[{"profile_mode":"clean"}]"#,
            b" ",
            b"true",
            br#"{"profile_mode":null}"#,
            br#"{"profile_mode":"unknown"}"#,
            br#"{"profile_mode":"clean","session_id":"other"}"#,
            br#"{"profile_mode":"shared","profile_mode":"clean"}"#,
        ] {
            assert!(
                matches!(parse_open_request(bytes), Err(BrowserError::Invalid(_))),
                "unexpectedly accepted request: {}",
                String::from_utf8_lossy(bytes)
            );
        }
    }

    #[test]
    fn mode_conflict_keeps_the_existing_409_error_envelope() {
        let response = error_response(BrowserError::ProfileModeConflict);
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            error_response(BrowserError::NotOpen).status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            error_response(BrowserError::Busy).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}

pub async fn state(state: web::Data<AppState>, path: web::Path<String>) -> HttpResponse {
    with_session(&state, path, async |browser, id| {
        browser.state(id).await.map(ok_json)
    })
    .await
}

pub async fn close(state: web::Data<AppState>, path: web::Path<String>) -> HttpResponse {
    with_session(&state, path, async |browser, id| {
        browser.close(id).await?;
        Ok(HttpResponse::NoContent().finish())
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TabCreateRequest {
    expected_epoch: u64,
    url: Option<String>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct TabTargetRequest {
    tab_id: String,
    expected_epoch: u64,
}

impl TabTargetRequest {
    fn arguments(&self) -> Result<Value, BrowserError> {
        if !crate::browser::valid_handle(&self.tab_id) {
            return Err(BrowserError::Invalid(
                "tab_id must be a 24-character lowercase hex ID".into(),
            ));
        }
        Ok(json!(self))
    }
}

pub async fn tab_create(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<TabCreateRequest>,
) -> HttpResponse {
    command(state, path, "tab_create", || {
        let mut args = json!({"expected_epoch":body.expected_epoch});
        if let Some(raw_url) = &body.url {
            args["url"] = json!(http_browser_url(raw_url)?.as_str());
        }
        Ok(args)
    })
    .await
}

pub async fn tab_activate(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<TabTargetRequest>,
) -> HttpResponse {
    command(state, path, "tab_activate", || body.arguments()).await
}

pub async fn tab_close(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<TabTargetRequest>,
) -> HttpResponse {
    command(state, path, "tab_close", || body.arguments()).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NavigateRequest {
    url: String,
    expected_epoch: u64,
}

fn http_browser_url(raw: &str) -> Result<url::Url, BrowserError> {
    match url::Url::parse(raw) {
        Ok(url)
            if matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none() =>
        {
            Ok(url)
        }
        _ => Err(BrowserError::Invalid(
            "navigation requires an http(s) URL without credentials".into(),
        )),
    }
}

pub async fn navigate(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<NavigateRequest>,
) -> HttpResponse {
    command(state, path, "navigate", || {
        let url = http_browser_url(&body.url)?;
        Ok(json!({"url":url.as_str(),"expected_epoch":body.expected_epoch}))
    })
    .await
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryRequest {
    direction: String,
    expected_epoch: u64,
}

pub async fn history(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<HistoryRequest>,
) -> HttpResponse {
    command(state, path, "history", || {
        if !matches!(body.direction.as_str(), "back" | "forward" | "reload") {
            return Err(BrowserError::Invalid(
                "direction must be back, forward, or reload".into(),
            ));
        }
        Ok(json!(body.into_inner()))
    })
    .await
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ViewportRequest {
    width: u32,
    height: u32,
    #[serde(default = "default_device_scale_factor")]
    device_scale_factor: f64,
    expected_epoch: u64,
}

fn default_device_scale_factor() -> f64 {
    1.0
}

pub async fn viewport(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<ViewportRequest>,
) -> HttpResponse {
    command(state, path, "viewport", || {
        if !(320..=MAX_VIEWPORT_AXIS).contains(&body.width)
            || !(240..=MAX_VIEWPORT_AXIS).contains(&body.height)
            || !(1.0..=2.0).contains(&body.device_scale_factor)
        {
            return Err(BrowserError::Invalid(format!(
                "expected viewport 320..{MAX_VIEWPORT_AXIS} by 240..{MAX_VIEWPORT_AXIS} at 1..2x"
            )));
        }
        Ok(json!(body.into_inner()))
    })
    .await
}

#[derive(Deserialize, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InputRequest {
    Click {
        x: f64,
        y: f64,
        button: Option<String>,
        expected_epoch: u64,
    },
    Scroll {
        x: f64,
        y: f64,
        delta_x: f64,
        delta_y: f64,
        expected_epoch: u64,
    },
    Type {
        text: String,
        expected_epoch: u64,
    },
    Key {
        key: String,
        expected_epoch: u64,
    },
}

pub async fn input(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<InputRequest>,
) -> HttpResponse {
    command(state, path, "input", || {
        if matches!(
            &*body,
            InputRequest::Click { button: Some(button), .. }
                if !matches!(button.as_str(), "left" | "right" | "middle")
        ) {
            return Err(BrowserError::Invalid("invalid mouse button".into()));
        }
        Ok(json!(body.into_inner()))
    })
    .await
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct DialogResponseRequest {
    dialog_id: String,
    accept: bool,
    text: Option<String>,
    expected_epoch: u64,
}

pub async fn dialog_respond(
    state: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<DialogResponseRequest>,
) -> HttpResponse {
    command(state, path, "dialog_respond", || {
        if !crate::browser::valid_handle(&body.dialog_id)
            || body
                .text
                .as_ref()
                .is_some_and(|text| text.encode_utf16().count() > 4096)
            || (!body.accept && body.text.is_some())
        {
            return Err(BrowserError::Invalid("invalid dialog response".into()));
        }
        Ok(json!(body.into_inner()))
    })
    .await
}

pub async fn dom(state: web::Data<AppState>, path: web::Path<String>) -> HttpResponse {
    with_session(&state, path, async |browser, id| {
        browser
            .command(id, "dom", json!({}))
            .await
            .map(crate::handlers::no_store_json)
    })
    .await
}

#[derive(Deserialize)]
pub struct FrameQuery {
    after: Option<u64>,
    wait_ms: Option<u64>,
}

pub async fn frame(
    state: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<FrameQuery>,
) -> HttpResponse {
    with_session(&state, path, async |browser, id| {
        let Some(frame) = browser
            .frame(id, query.after.unwrap_or(0), query.wait_ms.unwrap_or(0))
            .await?
        else {
            return Ok(HttpResponse::NoContent()
                .insert_header(("Cache-Control", "no-store"))
                .finish());
        };
        Ok(jpeg_response(
            &frame.tab_id,
            frame.page_epoch,
            frame.viewport_width,
            frame.viewport_height,
        )
        .insert_header(("X-Frame-Seq", frame.frame_seq.to_string()))
        .body(web::Bytes::from_owner(frame.jpeg.clone())))
    })
    .await
}

fn jpeg_response(
    tab_id: &str,
    epoch: impl ToString,
    width: impl ToString,
    height: impl ToString,
) -> actix_web::HttpResponseBuilder {
    let mut response = HttpResponse::Ok();
    response
        .insert_header(("Content-Type", "image/jpeg"))
        .insert_header(("Cache-Control", "no-store"))
        .insert_header(("X-Tab-Id", tab_id))
        .insert_header(("X-Page-Epoch", epoch.to_string()))
        .insert_header(("X-Viewport-Width", width.to_string()))
        .insert_header(("X-Viewport-Height", height.to_string()));
    response
}

pub async fn screenshot(state: web::Data<AppState>, path: web::Path<String>) -> HttpResponse {
    with_session(&state, path, async |browser, id| {
        let value = browser.command(id, "screenshot", json!({})).await?;
        let data = value
            .str_field("data")
            .ok_or_else(|| BrowserError::Failed("screenshot data missing".into()))?;
        let tab_id = value
            .str_field("active_tab_id")
            .ok_or_else(|| BrowserError::Failed("screenshot tab missing".into()))?;
        let jpeg = base64::engine::general_purpose::STANDARD
            .decode(data)
            .map_err(|_| BrowserError::Failed("screenshot data invalid".into()))?;
        Ok(jpeg_response(
            tab_id,
            &value["page_epoch"],
            &value["viewport"]["width"],
            &value["viewport"]["height"],
        )
        .body(jpeg))
    })
    .await
}
