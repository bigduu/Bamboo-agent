//! Native HTTP errors use a nested `error` object with a message, type and optional code.
//! [`AppError`] selects the status and code for application failures. Handlers with
//! extra response fields can embed [`error_value`] alongside those fields.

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

/// Evaluate once and return the original validation response with its status,
/// body and headers. Use the direct form when the handler returns HttpResponse
/// itself. Actix result handlers wrap the same response in Ok.
macro_rules! or_respond {
    (direct: $result:expr $(,)?) => {
        $crate::error::or_respond!(@unwrap $result, ::std::convert::identity)
    };
    ($result:expr $(,)?) => {
        $crate::error::or_respond!(@unwrap $result, Ok)
    };
    (@unwrap $result:expr, $wrap:path) => {
        match $result {
            Ok(value) => value,
            Err(response) => return $wrap(*response),
        }
    };
}
pub(crate) use or_respond;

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

    #[error("Internal server error: MCP runtime initialization failed before commit; retaining last-known-good generation")]
    McpInitializationFailed,

    #[error("Internal server error: {0}")]
    InternalError(#[from] anyhow::Error),

    #[error("Storage error: {0}")]
    StorageError(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    SerializationError(#[from] serde_json::Error),
}

#[derive(Serialize)]
struct JsonError<'a> {
    message: &'a str,
    r#type: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<&'a str>,
}

impl<'a> JsonError<'a> {
    fn new(message: &'a str, code: Option<&'a str>) -> Self {
        Self {
            message,
            r#type: "api_error",
            code,
        }
    }

    fn response(self, status: StatusCode) -> HttpResponse {
        #[derive(Serialize)]
        struct Envelope<'a> {
            error: JsonError<'a>,
        }

        HttpResponse::build(status).json(Envelope { error: self })
    }
}

/// Legacy coded responses serialize type, code and message in that order.
/// Keep endpoint-specific fields as siblings of the error, preserving their
/// names, types and order without rebuilding the response or its headers.
macro_rules! api_error_body {
    ($code:expr, $message:expr $(, $key:literal : $value:expr)* $(,)?) => {
        serde_json::json!({
            "error": {"type": "api_error", "code": $code, "message": $message},
            $($key: $value),*
        })
    };
}
pub(crate) use api_error_body;

pub(crate) fn session_error_body(
    message: impl Into<String>,
    session_id: &str,
) -> serde_json::Value {
    serde_json::json!({"error":error_value(message),"session_id":session_id})
}

/// Build the nested `error` value for responses with sibling fields such as `session_id`.
pub fn error_value(message: impl Into<String>) -> serde_json::Value {
    serde_json::json!(JsonError::new(&message.into(), None))
}

/// Return the standard JSON error for a handler or middleware that supplies the status.
pub fn json_error(status: StatusCode, message: impl Into<String>) -> HttpResponse {
    JsonError::new(&message.into(), None).response(status)
}

pub(crate) fn no_store_error(status: StatusCode, message: &str) -> HttpResponse {
    crate::handlers::no_store(JsonError::new(message, None).response(status))
}

/// Preserve the message as the Actix error cause and return a JSON 500 response.
pub fn json_internal_server_error(message: impl Into<String>) -> actix_web::Error {
    request_error(StatusCode::INTERNAL_SERVER_ERROR, message)
}

pub(crate) fn request_error(status: StatusCode, message: impl Into<String>) -> actix_web::Error {
    let message = message.into();
    let response = JsonError::new(&message, None).response(status);
    actix_web::error::InternalError::from_response(message, response).into()
}

pub(crate) fn json_error_with_code(status: StatusCode, code: &str, message: &str) -> HttpResponse {
    JsonError::new(message, Some(code)).response(status)
}

impl AppError {
    /// Validate a request without constructing an HTTP error on success.
    pub(crate) fn bad_request_if(condition: bool, message: &'static str) -> Result<()> {
        if condition {
            Err(Self::bad_request(message))
        } else {
            Ok(())
        }
    }

    pub(crate) fn bad_request(message: impl Into<String>) -> Self {
        Self::BadRequest(message.into())
    }

    fn status_and_code(&self) -> (StatusCode, Option<&'static str>) {
        match self {
            Self::BadRequest(_) | Self::ToolExecutionError(_) => (StatusCode::BAD_REQUEST, None),
            Self::Unauthorized(_) => (StatusCode::UNAUTHORIZED, None),
            Self::Forbidden(_) | Self::ToolApprovalRequired(_) => (StatusCode::FORBIDDEN, None),
            Self::RateLimited(_) => (StatusCode::TOO_MANY_REQUESTS, None),
            Self::NotFound(_) | Self::ToolNotFound(_) => (StatusCode::NOT_FOUND, None),
            Self::ProxyAuthRequired => (
                StatusCode::PRECONDITION_REQUIRED,
                Some("proxy_auth_required"),
            ),
            Self::ConfigRecoveryPending(_) => {
                (StatusCode::CONFLICT, Some("config_recovery_pending"))
            }
            Self::DiscussionChanged => (StatusCode::CONFLICT, Some("discussion_revision_conflict")),
            Self::ConfigFieldConflict => (StatusCode::CONFLICT, Some("config_field_conflict")),
            Self::ConfigConflict { .. } => (StatusCode::CONFLICT, Some("config_revision_conflict")),
            Self::MagpieHostChanged => (StatusCode::CONFLICT, Some("magpie_host_changed")),
            Self::MagpieHandoffChanged => (StatusCode::CONFLICT, Some("magpie_handoff_changed")),
            Self::ProviderInstanceInUse { .. } => {
                (StatusCode::CONFLICT, Some("provider_instance_in_use"))
            }
            Self::ProviderCreateOperationConflict => (
                StatusCode::CONFLICT,
                Some("provider_create_operation_conflict"),
            ),
            Self::ProviderCreateOperationGone => {
                (StatusCode::GONE, Some("provider_create_operation_gone"))
            }
            Self::LegacyCredential(error) => (StatusCode::SERVICE_UNAVAILABLE, Some(error.code())),
            Self::McpInitializationFailed => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Some("mcp_initialization_failed"),
            ),
            Self::InternalError(_) | Self::StorageError(_) | Self::SerializationError(_) => {
                (StatusCode::INTERNAL_SERVER_ERROR, None)
            }
        }
    }
}

impl ResponseError for AppError {
    fn status_code(&self) -> StatusCode {
        self.status_and_code().0
    }

    fn error_response(&self) -> HttpResponse {
        let (status, code) = self.status_and_code();
        let message = self.to_string();
        let error = JsonError::new(&message, code);
        if let Self::ProviderInstanceInUse { reference_paths } = self {
            return HttpResponse::build(status).json(serde_json::json!({
                "error": error,
                "reference_paths": reference_paths,
            }));
        }
        error.response(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coded_response_body_preserves_order_and_typed_details() {
        let id = String::from("s");
        let value = api_error_body!(
            "changed",
            format!("{id} moved"),
            "session_id": id,
            "retryable": false,
            "revision": 3,
        );
        let legacy = serde_json::json!({
            "error":{"type":"api_error","code":"changed","message":"s moved"},
            "session_id":"s","retryable":false,"revision":3
        });
        assert_eq!(value.to_string(), legacy.to_string());
        let simple = serde_json::json!({"error":error_value("missing"),"session_id":"s"});
        assert_eq!(
            session_error_body("missing", &id).to_string(),
            simple.to_string()
        );
    }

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
                McpInitializationFailed,
                500,
                "Internal server error: MCP runtime initialization failed before commit; retaining last-known-good generation",
                Some("mcp_initialization_failed"),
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

    #[actix_web::test]
    async fn shared_json_error_helpers_use_the_canonical_envelope() {
        let message = "Session not found";
        let expected = serde_json::json!({"message": message, "type": "api_error"});
        assert_eq!(error_value(message), expected);

        let missing = request_error(StatusCode::NOT_FOUND, message);
        let internal = json_internal_server_error(message);
        assert_eq!(missing.to_string(), message);
        assert_eq!(internal.to_string(), message);

        let uncached = no_store_error(StatusCode::GONE, message);
        assert_eq!(uncached.headers().get("cache-control").unwrap(), "no-store");
        let cases = [
            (AppError::NotFound("Session".into()).error_response(), 404),
            (json_error(StatusCode::TOO_MANY_REQUESTS, message), 429),
            (missing.error_response(), 404),
            (internal.error_response(), 500),
            (uncached, 410),
        ];
        for (response, status) in cases {
            assert_eq!(response.status().as_u16(), status);
            assert_eq!(
                response.headers().get("content-type").unwrap(),
                "application/json"
            );
            let bytes = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            assert_eq!(
                bytes.as_ref(),
                br#"{"error":{"message":"Session not found","type":"api_error"}}"#
            );
        }
    }

    #[actix_web::test]
    async fn coded_error_preserves_the_handler_message_and_code() {
        let response =
            json_error_with_code(StatusCode::BAD_REQUEST, "invalid_name", "Name is required");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "application/json"
        );
        let bytes = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        assert_eq!(
            bytes.as_ref(),
            br#"{"error":{"message":"Name is required","type":"api_error","code":"invalid_name"}}"#
        );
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

        let sources = walkdir::WalkDir::new(source_root.join("handlers"))
            .into_iter()
            .filter_map(Result::ok)
            .map(walkdir::DirEntry::into_path)
            .chain(std::iter::once(source_root.join("rate_limit.rs")))
            .filter(|path| path.extension().is_some_and(|ext| ext == "rs"));

        for path in sources {
            let relative = path
                .strip_prefix(&source_root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if [
                "handlers/openai/",
                "handlers/anthropic/",
                "handlers/gemini/",
                "handlers/agent/ws_v2/",
            ]
            .iter()
            .any(|prefix| relative.starts_with(prefix))
            {
                continue;
            }

            let source = std::fs::read_to_string(path).unwrap();
            let location = |start: usize| {
                let line = source[..start].matches('\n').count() + 1;
                format!("{relative}:{line}")
            };
            for capture in flat_error.captures_iter(&source) {
                let start = capture.get(0).unwrap().start();
                let prefix = source[..start].rsplit('\n').next().unwrap();
                let value = capture[1].trim_start();
                if prefix.trim_start().starts_with("//")
                    || value.starts_with("crate::error::error_value(")
                    || value.starts_with("error_value(")
                    || value.starts_with('{')
                {
                    continue;
                }
                violations.push(format!(
                    "{}: flat error value starts with `{value}`",
                    location(start)
                ));
            }
            for matched in actix_convenience_error.find_iter(&source) {
                violations.push(format!(
                    "{}: Actix convenience error renders text/plain",
                    location(matched.start())
                ));
            }
        }

        assert!(
            violations.is_empty(),
            "native HTTP errors must use AppError/error_value/json_error; vendor SSE and WS frames are excluded:\n{}",
            violations.join("\n")
        );
    }
}
