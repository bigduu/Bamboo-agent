//! Initialization diagnostics derived from typed failures, never remote text.
//!
//! Keep the original public error separate from the allowlisted operational
//! explanation. URLs, command arguments, authentication challenges and JSON-RPC
//! messages/data are not safe log fields, even after truncation.

use std::error::Error;

use rmcp::service::ClientInitializeError;
use rmcp::transport::streamable_http_client::{AuthRequiredError, InsufficientScopeError};

use crate::error::McpError;

#[derive(Clone, Copy, Debug)]
pub(crate) struct InitializationDiagnostic {
    pub reason: &'static str,
    pub summary: &'static str,
    pub http_status: Option<u16>,
    pub rpc_code: Option<i32>,
    pub legacy_fallback: bool,
}

impl InitializationDiagnostic {
    fn new(reason: &'static str, summary: &'static str) -> Self {
        Self {
            reason,
            summary,
            http_status: None,
            rpc_code: None,
            legacy_fallback: false,
        }
    }

    fn timeout() -> Self {
        Self::new(
            "initialization_timeout",
            "MCP initialization timed out; check server startup and transport availability",
        )
    }

    fn closed() -> Self {
        Self::new(
            "connection_closed",
            "MCP connection closed during initialization; check server startup and transport availability",
        )
    }

    fn remote_rejection() -> Self {
        Self::new(
            "remote_rejection",
            "MCP server rejected initialization; check protocol support and server authorization",
        )
    }

    fn transport(error: &(dyn Error + 'static)) -> Self {
        let mut diagnostic = Self::new(
            "transport_failure",
            "MCP initialization transport failed; check the server and transport configuration",
        );
        let mut source = Some(error);
        // Error implementations are external code and may form source cycles.
        // Bound inspection and never call Display/Debug on any source.
        for _ in 0..8 {
            let Some(error) = source else {
                break;
            };
            if error.is::<AuthRequiredError>() {
                return Self::new(
                    "authorization_required",
                    "MCP initialization requires authorization; review the server credentials",
                );
            }
            if error.is::<InsufficientScopeError>() {
                return Self::new(
                    "insufficient_scope",
                    "MCP initialization authorization has insufficient scope; review the server permissions",
                );
            }
            if let Some(error) = error.downcast_ref::<reqwest::Error>() {
                if let Some(status) = error.status() {
                    diagnostic = Self::new(
                        "http_status",
                        "MCP initialization received an HTTP failure; review the status and server configuration",
                    );
                    diagnostic.http_status = Some(status.as_u16());
                    return diagnostic;
                }
                if error.is_timeout() {
                    return Self::timeout();
                }
                if error.is_connect() {
                    diagnostic = Self::new(
                        "connection_failed",
                        "MCP initialization could not connect; check server availability and network configuration",
                    );
                }
            }
            if let Some(error) = error.downcast_ref::<std::io::Error>() {
                match error.kind() {
                    std::io::ErrorKind::ConnectionRefused => {
                        return Self::new(
                            "connection_refused",
                            "MCP initialization connection was refused; check that the server is listening",
                        );
                    }
                    std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof => return Self::closed(),
                    std::io::ErrorKind::TimedOut => return Self::timeout(),
                    _ => {}
                }
            }
            source = error.source();
        }
        diagnostic
    }

    fn sdk(error: &ClientInitializeError, depth: usize) -> Self {
        if depth >= 4 {
            return Self::new(
                "initialization_failure",
                "MCP initialization failed; check server startup and protocol compatibility",
            );
        }
        match error {
            ClientInitializeError::ConnectionClosed(_) => Self::closed(),
            ClientInitializeError::TransportError { error, .. } => {
                Self::transport(error.error.as_ref())
            }
            ClientInitializeError::JsonRpcError(error) => {
                let mut diagnostic = Self::remote_rejection();
                diagnostic.rpc_code = Some(error.code.0);
                diagnostic
            }
            ClientInitializeError::LegacyFallbackFailed { fallback, .. } => {
                let mut diagnostic = Self::sdk(fallback, depth + 1);
                diagnostic.legacy_fallback = true;
                diagnostic
            }
            ClientInitializeError::ExpectedInitResponse(_)
            | ClientInitializeError::ExpectedInitResult(_) => Self::new(
                "unexpected_response",
                "MCP initialization received an unexpected response; check protocol compatibility",
            ),
            ClientInitializeError::ConflictInitResponseId(..)
            | ClientInitializeError::UncorrelatedErrorResponse { .. } => Self::new(
                "response_id_mismatch",
                "MCP initialization received a mismatched response ID; check the server implementation",
            ),
            ClientInitializeError::NoCompatibleProtocolVersion { .. } => Self::new(
                "incompatible_protocol",
                "MCP initialization has no compatible protocol version; update the client or server",
            ),
            ClientInitializeError::NoPreferredProtocolVersion => Self::new(
                "invalid_client_configuration",
                "MCP initialization has no preferred protocol version configured",
            ),
            ClientInitializeError::Cancelled => Self::new(
                "initialization_cancelled",
                "MCP initialization was cancelled before completion",
            ),
            _ => Self::new(
                "initialization_failure",
                "MCP initialization failed; check server startup and protocol compatibility",
            ),
        }
    }
}

/// Internal adapter only: public callers still receive the original McpError.
/// Operational logs must select diagnostic fields, not format this whole value.
#[derive(Debug)]
pub(crate) struct InitializationFailure {
    pub error: McpError,
    pub diagnostic: Box<InitializationDiagnostic>,
}

pub(crate) type InitializationResult<T> = std::result::Result<T, InitializationFailure>;

impl InitializationFailure {
    pub fn sdk(error: ClientInitializeError) -> Self {
        Self {
            diagnostic: Box::new(InitializationDiagnostic::sdk(&error, 0)),
            error: McpError::Connection(error.to_string()),
        }
    }

    pub fn process(error: std::io::Error) -> Self {
        let diagnostic = match error.kind() {
            std::io::ErrorKind::NotFound => InitializationDiagnostic::new(
                "process_path_not_found",
                "MCP process could not start because a required path was not found; check the executable, interpreter and working directory",
            ),
            std::io::ErrorKind::PermissionDenied => InitializationDiagnostic::new(
                "process_permission_denied",
                "MCP process could not start because access was denied; check executable and directory permissions",
            ),
            _ => InitializationDiagnostic::new(
                "process_start_failed",
                "MCP process could not start; check the executable and working directory",
            ),
        };
        Self {
            error: McpError::from(error),
            diagnostic: Box::new(diagnostic),
        }
    }

    pub fn http(error: reqwest::Error) -> Self {
        Self {
            diagnostic: Box::new(InitializationDiagnostic::transport(&error)),
            error: McpError::from(error),
        }
    }

    pub fn tool_discovery(error: McpError) -> Self {
        let mut failure = Self::from(error);
        failure.diagnostic.reason = "tool_discovery_failed";
        failure.diagnostic.summary =
            "MCP tools/list failed; check tool-discovery support, authorization and transport availability";
        failure
    }
}

impl From<McpError> for InitializationFailure {
    fn from(error: McpError) -> Self {
        let diagnostic = match &error {
            McpError::Timeout(_) => InitializationDiagnostic::timeout(),
            McpError::Disconnected => InitializationDiagnostic::closed(),
            McpError::HttpStatus { status, .. } => {
                let mut diagnostic = InitializationDiagnostic::new(
                    "http_status",
                    "MCP initialization received an HTTP failure; review the status and server configuration",
                );
                diagnostic.http_status = Some(*status);
                diagnostic
            }
            McpError::HttpProtocol { status, code, .. } => {
                let mut diagnostic = InitializationDiagnostic::remote_rejection();
                diagnostic.http_status = Some(*status);
                diagnostic.rpc_code = Some(*code);
                diagnostic
            }
            McpError::RemoteProtocol { code, .. } => {
                let mut diagnostic = InitializationDiagnostic::remote_rejection();
                diagnostic.rpc_code = Some(*code);
                diagnostic
            }
            McpError::InvalidConfig(_) => InitializationDiagnostic::new(
                "invalid_configuration",
                "MCP initialization configuration is invalid; review the transport settings",
            ),
            _ => InitializationDiagnostic::new(
                "initialization_failure",
                "MCP initialization failed; check server startup and protocol compatibility",
            ),
        };
        Self {
            error,
            diagnostic: Box::new(diagnostic),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRIVATE: &str = "private-token-4230";

    #[test]
    fn legacy_fallback_keeps_safe_cause_and_original_runtime_error() {
        let error = ClientInitializeError::LegacyFallbackFailed {
            discover: Box::new(ClientInitializeError::ConnectionClosed(PRIVATE.into())),
            fallback: Box::new(ClientInitializeError::JsonRpcError(rmcp::ErrorData::new(
                rmcp::model::ErrorCode::METHOD_NOT_FOUND,
                PRIVATE,
                Some(serde_json::json!({"credential":PRIVATE})),
            ))),
        };
        let original = error.to_string();
        let failure = InitializationFailure::sdk(error);
        assert_eq!(
            failure.error.to_string(),
            format!("Connection error: {original}")
        );
        assert_eq!(failure.diagnostic.reason, "remote_rejection");
        assert_eq!(failure.diagnostic.rpc_code, Some(-32601));
        assert!(failure.diagnostic.legacy_fallback);
        assert!(!format!("{:?}", failure.diagnostic).contains(PRIVATE));
    }

    #[test]
    fn auth_challenges_and_process_errors_never_enter_diagnostics() {
        let auth = AuthRequiredError::new(format!("Bearer realm=\"{PRIVATE}\""));
        let scope = InsufficientScopeError::new(PRIVATE.into(), Some(PRIVATE.into()));
        for error in [&auth as &(dyn Error + 'static), &scope] {
            let diagnostic = InitializationDiagnostic::transport(error);
            assert!(!format!("{diagnostic:?}").contains(PRIVATE));
            assert!(matches!(
                diagnostic.reason,
                "authorization_required" | "insufficient_scope"
            ));
        }
        for (kind, reason) in [
            (std::io::ErrorKind::NotFound, "process_path_not_found"),
            (
                std::io::ErrorKind::PermissionDenied,
                "process_permission_denied",
            ),
            (std::io::ErrorKind::Other, "process_start_failed"),
        ] {
            let failure = InitializationFailure::process(std::io::Error::new(kind, PRIVATE));
            assert_eq!(failure.diagnostic.reason, reason);
            assert!(!format!("{:?}", failure.diagnostic).contains(PRIVATE));
            assert!(failure.error.to_string().contains(PRIVATE));
        }
    }

    #[test]
    fn opaque_error_source_inspection_is_bounded_and_never_formats_payloads() {
        #[derive(Debug)]
        struct Cycle(std::sync::atomic::AtomicUsize);
        impl std::fmt::Display for Cycle {
            fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("an operational diagnostic must not format the source");
            }
        }
        impl Error for Cycle {
            fn source(&self) -> Option<&(dyn Error + 'static)> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Some(self)
            }
        }
        let error = Cycle(std::sync::atomic::AtomicUsize::new(0));
        let diagnostic = InitializationDiagnostic::transport(&error);
        assert_eq!(diagnostic.reason, "transport_failure");
        assert_eq!(error.0.load(std::sync::atomic::Ordering::Relaxed), 8);
    }

    #[test]
    fn protocol_status_metadata_does_not_format_response_bodies() {
        let error = McpError::HttpProtocol {
            status: 403,
            code: -32000,
            message: PRIVATE.into(),
            data: Some(serde_json::json!({"credential":PRIVATE})),
        };
        let original = error.to_string();
        let failure = InitializationFailure::from(error);
        assert_eq!(failure.error.to_string(), original);
        assert_eq!(failure.diagnostic.http_status, Some(403));
        assert_eq!(failure.diagnostic.rpc_code, Some(-32000));
        assert!(!format!("{:?}", failure.diagnostic).contains(PRIVATE));
    }

    #[test]
    fn tool_discovery_keeps_original_error_and_private_metadata_separate() {
        let error = McpError::RemoteProtocol {
            code: -32000,
            message: PRIVATE.into(),
            data: Some(serde_json::json!({"credential":PRIVATE})),
        };
        let original = error.to_string();
        let failure = InitializationFailure::tool_discovery(error);
        assert_eq!(failure.error.to_string(), original);
        assert_eq!(failure.diagnostic.reason, "tool_discovery_failed");
        assert_eq!(failure.diagnostic.rpc_code, Some(-32000));
        assert!(failure.diagnostic.summary.contains("tools/list"));
        assert!(!format!("{:?}", failure.diagnostic).contains(PRIVATE));
    }
}
