//! Server error types and HTTP response handling
//!
//! This module provides a unified error handling system for the Actix-web server.
//! All errors are converted to HTTP responses with appropriate status codes.
//!
//! # Error Types
//!
//! - `BadRequest`: Client errors (400)
//! - `ToolNotFound`: Tool not available (404)
//! - `ToolExecutionError`: Tool execution failed (400)
//! - `ToolApprovalRequired`: Tool needs user approval (403)
//! - `NotFound`: Resource not found (404)
//! - `ProxyAuthRequired`: Proxy authentication needed (428)
//! - `InternalError`: Server errors (500)
//! - `StorageError`: File system errors (500)
//! - `SerializationError`: JSON serialization errors (500)

use actix_web::{http::StatusCode, HttpResponse, ResponseError};
use serde::Serialize;
use thiserror::Error;

/// Result type alias for server operations
pub type Result<T, E = AppError> = std::result::Result<T, E>;

/// Internal validation or preparation that already has its exact HTTP response.
///
/// Keep the error branch small even when Actix adds fields to `HttpResponse`.
/// Unlike `AppError`, this boundary owns the existing response and moves it back
/// to the handler without rebuilding its body, headers, or extensions.
pub(crate) type ResponseResult<T> = std::result::Result<T, Box<HttpResponse>>;

/// Application error enum with HTTP status code mapping
#[derive(Debug, Error)]
pub enum AppError {
    #[error("Bad request: {0}")]
    BadRequest(String),

    #[error("Unauthorized: {0}")]
    Unauthorized(String),

    #[error("Forbidden: {0}")]
    Forbidden(String),

    #[error("Too many requests: {0}")]
    RateLimited(String),

    #[error("Tool '{0}' not found")]
    ToolNotFound(String),

    #[error("Tool execution failed: {0}")]
    ToolExecutionError(String),

    #[error("Tool requires approval: {0}")]
    ToolApprovalRequired(String),

    #[error("{0} not found")]
    NotFound(String),

    #[error("Proxy authentication required")]
    ProxyAuthRequired,

    /// config.json was recovered from a corrupt file (#153) and the recovery
    /// hasn't been confirmed yet — writes are refused until the caller
    /// confirms (or rejects) via the recovery-confirm API.
    #[error("Config recovery pending confirmation: {0}")]
    ConfigRecoveryPending(String),

    #[error("Discussion or Project changed. Refresh before trying again.")]
    DiscussionChanged,

    #[error("The setting changed elsewhere. Reload and review your edit.")]
    ConfigFieldConflict,

    #[error("Configuration revision conflict: expected {expected}, actual {actual}")]
    ConfigConflict { expected: u64, actual: u64 },

    #[error("The selected Bamboo Host changed; stop and explicitly select a Host again")]
    MagpieHostChanged,

    #[error("The Magpie selection changed; review the current selection before applying")]
    MagpieHandoffChanged,

    #[error("Provider instance is still referenced by model defaults")]
    ProviderInstanceInUse { reference_paths: Vec<String> },

    #[error("Provider create operation already belongs to a different request")]
    ProviderCreateOperationConflict,

    #[error("The provider created by this operation has been removed")]
    ProviderCreateOperationGone,

    #[error(transparent)]
    LegacyCredential(#[from] bamboo_config::config_crypto::LegacyCredentialError),

    #[error("Internal server error: {0}")]
    InternalError(#[from] anyhow::Error),

    #[error("Storage error: {0}")]
    StorageError(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    SerializationError(#[from] serde_json::Error),
}

#[derive(Serialize)]
struct JsonError {
    message: String,
    r#type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<String>,
}

#[derive(Serialize)]
struct JsonErrorWrapper {
    error: JsonError,
}

/// The value of the `"error"` key in bamboo's canonical error envelope
/// (`{"error": {"message", "type", "code"}}`, matching [`AppError`]'s
/// [`ResponseError::error_response`] body) — for the minority of handlers
/// that are not (yet) modeled as an `AppError` variant but still need to
/// return extra sibling fields alongside the error (e.g. `session_id`,
/// `message_id`) that a bare `AppError` has no place for.
///
/// Prefer returning `Result<_, AppError>` directly when there are no extra
/// sibling fields — this helper exists only to converge the remaining
/// hand-written `HttpResponse::X().json(json!({"error": "<flat string>", ...}))`
/// call sites (#251 finding 2) onto the SAME envelope shape as `AppError`,
/// without forcing every one of them through a full `AppError` variant.
///
/// # Example
/// ```ignore
/// HttpResponse::NotFound().json(serde_json::json!({
///     "error": error_value("Session not found"),
///     "session_id": session_id,
/// }))
/// ```
pub fn error_value(message: impl Into<String>) -> serde_json::Value {
    serde_json::json!({ "message": message.into(), "type": "api_error" })
}

/// Build bamboo's canonical JSON error response for code paths that cannot
/// return an [`AppError`] directly (most notably middleware and handlers that
/// must preserve extra response headers).
pub fn json_error(status: StatusCode, message: impl Into<String>) -> HttpResponse {
    json_error_with_code(status, message.into(), None)
}

/// Preserve an existing `actix_web::Result` signature while ensuring the
/// framework error is rendered with bamboo's canonical JSON envelope instead
/// of Actix's default `text/plain` convenience-error body.
pub fn json_internal_server_error(message: impl Into<String>) -> actix_web::Error {
    let message = message.into();
    let response = json_error(StatusCode::INTERNAL_SERVER_ERROR, message.clone());
    actix_web::error::InternalError::from_response(message, response).into()
}

pub(crate) fn json_error_with_code(
    status: StatusCode,
    message: String,
    code: Option<&str>,
) -> HttpResponse {
    HttpResponse::build(status).json(JsonErrorWrapper {
        error: JsonError {
            message,
            r#type: "api_error".to_string(),
            code: code.map(str::to_string),
        },
    })
}

impl ResponseError for AppError {
    fn status_code(&self) -> StatusCode {
        match self {
            AppError::BadRequest(_) => StatusCode::BAD_REQUEST,
            AppError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            AppError::Forbidden(_) => StatusCode::FORBIDDEN,
            AppError::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
            AppError::ToolNotFound(_) => StatusCode::NOT_FOUND,
            AppError::ToolExecutionError(_) => StatusCode::BAD_REQUEST,
            AppError::ToolApprovalRequired(_) => StatusCode::FORBIDDEN,
            AppError::NotFound(_) => StatusCode::NOT_FOUND,
            AppError::ProxyAuthRequired => StatusCode::PRECONDITION_REQUIRED,
            AppError::ConfigRecoveryPending(_) => StatusCode::CONFLICT,
            AppError::DiscussionChanged
            | AppError::ConfigFieldConflict
            | AppError::ConfigConflict { .. }
            | AppError::MagpieHostChanged
            | AppError::MagpieHandoffChanged => StatusCode::CONFLICT,
            AppError::ProviderInstanceInUse { .. } => StatusCode::CONFLICT,
            AppError::ProviderCreateOperationConflict => StatusCode::CONFLICT,
            AppError::ProviderCreateOperationGone => StatusCode::GONE,
            AppError::LegacyCredential(_) => StatusCode::SERVICE_UNAVAILABLE,
            AppError::InternalError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            AppError::StorageError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            AppError::SerializationError(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse {
        let status_code = self.status_code();
        let code = match self {
            AppError::ProxyAuthRequired => Some("proxy_auth_required"),
            AppError::ConfigRecoveryPending(_) => Some("config_recovery_pending"),
            AppError::DiscussionChanged => Some("discussion_revision_conflict"),
            AppError::ConfigFieldConflict => Some("config_field_conflict"),
            AppError::ConfigConflict { .. } => Some("config_revision_conflict"),
            AppError::MagpieHostChanged => Some("magpie_host_changed"),
            AppError::MagpieHandoffChanged => Some("magpie_handoff_changed"),
            AppError::ProviderCreateOperationConflict => Some("provider_create_operation_conflict"),
            AppError::ProviderCreateOperationGone => Some("provider_create_operation_gone"),
            AppError::LegacyCredential(error) => Some(error.code()),
            AppError::ProviderInstanceInUse { reference_paths } => {
                return HttpResponse::Conflict().json(serde_json::json!({
                    "error": {
                        "message": self.to_string(),
                        "type": "api_error",
                        "code": "provider_instance_in_use",
                    },
                    "reference_paths": reference_paths,
                }));
            }
            _ => None,
        };
        json_error_with_code(status_code, self.to_string(), code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[actix_web::test]
    async fn prepared_response_error_preserves_original_http_contract() {
        fn reject(response: HttpResponse) -> ResponseResult<()> {
            Err(response.into())
        }

        let body = serde_json::json!({
            "error": {"type": "api_error", "code": "project_workspace_conflict"},
            "workspace": "/project/workspace",
            "owner_project_id": "owner",
        })
        .to_string();
        let chunks = [
            actix_web::web::Bytes::copy_from_slice(&body.as_bytes()[..7]),
            actix_web::web::Bytes::copy_from_slice(&body.as_bytes()[7..]),
        ];
        let mut response = HttpResponse::Conflict()
            .insert_header(("content-type", "application/json"))
            .insert_header(("retry-after", "2"))
            .append_header(("x-error-detail", "first"))
            .append_header(("x-error-detail", "second"))
            .streaming(futures::stream::iter(
                chunks.into_iter().map(Ok::<_, std::io::Error>),
            ));
        let extension = std::rc::Rc::new("retained response extension".to_owned());
        response.extensions_mut().insert(extension.clone());

        let restored = *reject(response).unwrap_err();

        assert_eq!(restored.status(), StatusCode::CONFLICT);
        assert_eq!(
            restored.headers().get("content-type").unwrap(),
            "application/json"
        );
        assert_eq!(restored.headers().get("retry-after").unwrap(), "2");
        let details: Vec<_> = restored
            .headers()
            .get_all("x-error-detail")
            .map(|value| value.to_str().unwrap())
            .collect();
        assert_eq!(details, ["first", "second"]);
        assert!(std::rc::Rc::ptr_eq(
            restored.extensions().get::<std::rc::Rc<String>>().unwrap(),
            &extension,
        ));
        let restored_body = actix_web::body::to_bytes(restored.into_body())
            .await
            .unwrap();
        assert_eq!(restored_body.as_ref(), body.as_bytes());
    }

    #[actix_web::test]
    async fn app_error_http_contract() {
        use bamboo_config::config_crypto::LegacyCredentialError;
        use AppError::*;

        let json_error = serde_json::from_str::<i32>("invalid").unwrap_err();
        let json_message = format!("Serialization error: {json_error}");
        let cases = [
            (
                BadRequest("Invalid input".into()),
                400,
                "Bad request: Invalid input",
                None,
            ),
            (
                Unauthorized("login".into()),
                401,
                "Unauthorized: login",
                None,
            ),
            (Forbidden("denied".into()), 403, "Forbidden: denied", None),
            (
                RateLimited("quota".into()),
                429,
                "Too many requests: quota",
                None,
            ),
            (
                ToolNotFound("bash".into()),
                404,
                "Tool 'bash' not found",
                None,
            ),
            (
                ToolExecutionError("Command failed".into()),
                400,
                "Tool execution failed: Command failed",
                None,
            ),
            (
                ToolApprovalRequired("dangerous_tool".into()),
                403,
                "Tool requires approval: dangerous_tool",
                None,
            ),
            (NotFound("Session".into()), 404, "Session not found", None),
            (
                ProxyAuthRequired,
                428,
                "Proxy authentication required",
                Some("proxy_auth_required"),
            ),
            (
                ConfigRecoveryPending("config".into()),
                409,
                "Config recovery pending confirmation: config",
                Some("config_recovery_pending"),
            ),
            (
                DiscussionChanged,
                409,
                "Discussion or Project changed. Refresh before trying again.",
                Some("discussion_revision_conflict"),
            ),
            (
                ConfigFieldConflict,
                409,
                "The setting changed elsewhere. Reload and review your edit.",
                Some("config_field_conflict"),
            ),
            (
                ConfigConflict {
                    expected: 3,
                    actual: 5,
                },
                409,
                "Configuration revision conflict: expected 3, actual 5",
                Some("config_revision_conflict"),
            ),
            (
                MagpieHostChanged,
                409,
                "The selected Bamboo Host changed; stop and explicitly select a Host again",
                Some("magpie_host_changed"),
            ),
            (
                MagpieHandoffChanged,
                409,
                "The Magpie selection changed; review the current selection before applying",
                Some("magpie_handoff_changed"),
            ),
            (
                ProviderInstanceInUse {
                    reference_paths: vec!["models.default".into()],
                },
                409,
                "Provider instance is still referenced by model defaults",
                Some("provider_instance_in_use"),
            ),
            (
                ProviderCreateOperationConflict,
                409,
                "Provider create operation already belongs to a different request",
                Some("provider_create_operation_conflict"),
            ),
            (
                ProviderCreateOperationGone,
                410,
                "The provider created by this operation has been removed",
                Some("provider_create_operation_gone"),
            ),
            (
                LegacyCredentialError::InvalidProxyAuth.into(),
                503,
                "legacy proxy authentication is invalid",
                Some("invalid_legacy_proxy_auth"),
            ),
            (
                InternalError(anyhow::anyhow!("Something went wrong")),
                500,
                "Internal server error: Something went wrong",
                None,
            ),
            (
                StorageError(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "file not found",
                )),
                500,
                "Storage error: file not found",
                None,
            ),
            (
                SerializationError(json_error),
                500,
                json_message.as_str(),
                None,
            ),
        ];
        for (error, status, message, code) in cases {
            assert_eq!(error.to_string(), message);
            assert_eq!(error.status_code().as_u16(), status, "{error:?}");
            let response = error.error_response();
            assert_eq!(response.status(), error.status_code());
            assert_eq!(
                response.headers().get("content-type").unwrap(),
                "application/json"
            );
            let mut expected =
                serde_json::json!({"error": {"message": message, "type": "api_error"}});
            if let Some(code) = code {
                expected["error"]["code"] = code.into();
            }
            if matches!(error, ProviderInstanceInUse { .. }) {
                expected["reference_paths"] = serde_json::json!(["models.default"]);
            }
            let bytes = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                expected,
                "{error:?}"
            );
        }
    }

    #[test]
    fn test_internal_error_from_anyhow() {
        let anyhow_err = anyhow::anyhow!("Test error");
        let app_error: AppError = anyhow_err.into();
        assert!(matches!(app_error, AppError::InternalError(_)));
    }

    #[test]
    fn test_storage_error_from_io() {
        let io_err = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "access denied");
        let app_error: AppError = io_err.into();
        assert!(matches!(app_error, AppError::StorageError(_)));
    }

    #[test]
    fn test_serialization_error_from_serde_json() {
        let json_err = serde_json::from_str::<bool>("not a bool").unwrap_err();
        let app_error: AppError = json_err.into();
        assert!(matches!(app_error, AppError::SerializationError(_)));
    }

    /// The canonical envelope is a nested `{"error": {"message", "type"}}` —
    /// `AppError::error_response` and [`error_value`] must agree on the same
    /// shape (modulo the extra sibling fields `error_value` callers add
    /// alongside `"error"`). #251 (finding 2).
    #[actix_web::test]
    async fn app_error_and_error_value_agree_on_envelope_shape() {
        let resp = AppError::NotFound("Session".to_string()).error_response();
        let bytes = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let app_err_body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(app_err_body["error"]["type"], "api_error");
        assert!(app_err_body["error"]["message"].is_string());

        let helper_error = error_value("Session not found");
        assert_eq!(helper_error["type"], "api_error");
        assert_eq!(helper_error["message"], "Session not found");

        // Same "type" tag on both shapes.
        assert_eq!(
            app_err_body["error"]["type"], helper_error["type"],
            "AppError and error_value must use the same error \"type\" tag"
        );
    }

    #[actix_web::test]
    async fn shared_json_error_helpers_use_the_canonical_envelope() {
        let response = json_error(StatusCode::TOO_MANY_REQUESTS, "slow down");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let bytes = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["message"], "slow down");
        assert_eq!(body["error"]["type"], "api_error");

        let error = json_internal_server_error("storage failed");
        let response = error.error_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let bytes = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["message"], "storage failed");
        assert_eq!(body["error"]["type"], "api_error");
    }

    /// Source-level tripwire for Bamboo's native HTTP surface. Vendor-compat
    /// handlers and the native WS frame protocol intentionally own different
    /// wire contracts, but native REST handlers and middleware must not
    /// reintroduce either a flat `error` value or Actix's text/plain
    /// convenience errors.
    #[test]
    fn native_http_error_sources_use_the_canonical_envelope() {
        let source_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let flat_error = regex::Regex::new(r#""error"\s*:\s*([^,}\n]+)"#).unwrap();
        let actix_convenience_error = regex::Regex::new(
            r"\bError(?:BadRequest|Unauthorized|Forbidden|NotFound|MethodNotAllowed|NotAcceptable|RequestTimeout|Conflict|Gone|PreconditionFailed|ExpectationFailed|PayloadTooLarge|UnsupportedMediaType|UnprocessableEntity|TooManyRequests|InternalServerError|NotImplemented|BadGateway|ServiceUnavailable|GatewayTimeout)\s*\(",
        )
        .unwrap();
        let mut violations = Vec::new();

        for entry in walkdir::WalkDir::new(source_root.join("handlers"))
            .into_iter()
            .filter_map(Result::ok)
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "rs"))
        {
            let relative = entry.path().strip_prefix(&source_root).unwrap();
            let relative = relative.to_string_lossy().replace('\\', "/");
            if relative.starts_with("handlers/openai/")
                || relative.starts_with("handlers/anthropic/")
                || relative.starts_with("handlers/gemini/")
                || relative.starts_with("handlers/agent/ws_v2/")
            {
                continue;
            }
            inspect_native_error_source(
                entry.path(),
                &relative,
                &flat_error,
                &actix_convenience_error,
                &mut violations,
            );
        }
        inspect_native_error_source(
            &source_root.join("rate_limit.rs"),
            "rate_limit.rs",
            &flat_error,
            &actix_convenience_error,
            &mut violations,
        );

        assert!(
            violations.is_empty(),
            "native HTTP errors must use AppError/error_value/json_error; vendor SSE and WS frames are excluded:\n{}",
            violations.join("\n")
        );
    }

    fn inspect_native_error_source(
        path: &std::path::Path,
        relative: &str,
        flat_error: &regex::Regex,
        actix_convenience_error: &regex::Regex,
        violations: &mut Vec<String>,
    ) {
        let source = std::fs::read_to_string(path).unwrap();
        for capture in flat_error.captures_iter(&source) {
            let matched = capture.get(0).unwrap();
            let line_number = source[..matched.start()]
                .bytes()
                .filter(|byte| *byte == b'\n')
                .count()
                + 1;
            let line_start = source[..matched.start()]
                .rfind('\n')
                .map_or(0, |position| position + 1);
            let line_end = source[matched.start()..]
                .find('\n')
                .map_or(source.len(), |position| matched.start() + position);
            if source[line_start..line_end].trim_start().starts_with("//") {
                continue;
            }
            let value = capture.get(1).unwrap().as_str().trim_start();
            if !value.starts_with("crate::error::error_value(")
                && !value.starts_with("error_value(")
                && !value.starts_with('{')
            {
                violations.push(format!(
                    "{relative}:{line_number}: flat error value starts with `{value}`"
                ));
            }
        }
        for matched in actix_convenience_error.find_iter(&source) {
            let line_number = source[..matched.start()]
                .bytes()
                .filter(|byte| *byte == b'\n')
                .count()
                + 1;
            violations.push(format!(
                "{relative}:{line_number}: Actix convenience error renders text/plain"
            ));
        }
    }
}
