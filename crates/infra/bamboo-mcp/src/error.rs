use thiserror::Error;

/// Typed failures produced while validating or publishing one MCP tool catalog.
///
/// These diagnostics deliberately identify positions, bounded counts, and
/// provider-visible hashed aliases instead of echoing remote server/tool labels,
/// which may contain sensitive or attacker-controlled text.
#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum ToolRegistrationError {
    #[error("MCP tool catalog has an empty server identity")]
    EmptyServerIdentity,

    #[error("MCP tool catalog has an empty tool identity at position {position}")]
    EmptyToolIdentity { position: usize },

    #[error(
        "MCP tool catalog has a duplicate tool identity at positions {first_position} and {duplicate_position}"
    )]
    DuplicateToolIdentity {
        first_position: usize,
        duplicate_position: usize,
    },

    #[error("MCP catalog update contains duplicate plans for one server")]
    DuplicateServerPlan,

    #[error("MCP catalog update both replaces and removes one server")]
    ConflictingServerChange,

    #[error("MCP canonical tool alias collision for '{alias}'")]
    AliasCollision { alias: String },

    #[error(
        "MCP ownership ledger capacity exceeded: attempted {attempted} relationships with limit {limit}"
    )]
    OwnershipLedgerCapacityExceeded { limit: usize, attempted: usize },

    #[error("MCP publication revision exhausted")]
    PublicationRevisionExhausted,

    #[error("MCP provider schema is unavailable for a published catalog entry")]
    ProviderSchemaUnavailable,
}

#[derive(Error, Debug, Clone)]
pub enum McpError {
    #[error("Transport error: {0}")]
    Transport(String),

    #[error("HTTP request failed with status {status}: {body}")]
    HttpStatus { status: u16, body: String },

    #[error("HTTP {status} returned protocol error {code}: {message}")]
    HttpProtocol {
        status: u16,
        code: i32,
        message: String,
        data: Option<serde_json::Value>,
    },

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Remote protocol error {code}: {message}")]
    RemoteProtocol {
        code: i32,
        message: String,
        data: Option<serde_json::Value>,
    },

    #[error("Connection error: {0}")]
    Connection(String),

    #[error("Timeout error: {0}")]
    Timeout(String),

    #[error("Tool execution error: {0}")]
    ToolExecution(String),

    #[error("Server not found: {0}")]
    ServerNotFound(String),

    #[error("Tool not found: {0}")]
    ToolNotFound(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),

    #[error(transparent)]
    ToolRegistration(#[from] ToolRegistrationError),

    #[error("Server disconnected")]
    Disconnected,

    #[error("Server already running: {0}")]
    AlreadyRunning(String),

    #[error("Server not running: {0}")]
    NotRunning(String),

    #[error("MCP publication is stale (publication_id={publication_id}, runtime_id={runtime_id})")]
    StalePublication {
        publication_id: u64,
        runtime_id: u64,
    },

    #[error("MCP resolved call belongs to a different runtime authority")]
    ForeignRuntimeAuthority,

    #[error("MCP publication identity space exhausted")]
    PublicationIdentityExhausted,

    #[error("MCP runtime identity space exhausted")]
    RuntimeIdentityExhausted,
}

impl From<serde_json::Error> for McpError {
    fn from(e: serde_json::Error) -> Self {
        McpError::Serialization(e.to_string())
    }
}

impl From<std::io::Error> for McpError {
    fn from(e: std::io::Error) -> Self {
        McpError::Transport(e.to_string())
    }
}

impl From<reqwest::Error> for McpError {
    fn from(e: reqwest::Error) -> Self {
        McpError::Transport(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, McpError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display_remote_protocol() {
        let error = McpError::RemoteProtocol {
            code: -32022,
            message: "Unsupported protocol version".to_string(),
            data: Some(serde_json::json!({"debug":"private"})),
        };
        assert_eq!(
            format!("{}", error),
            "Remote protocol error -32022: Unsupported protocol version"
        );
    }

    #[test]
    fn test_from_serde_json_error() {
        let json_err = serde_json::from_str::<serde_json::Value>("invalid json");
        let mcp_error = McpError::from(json_err.unwrap_err());
        match mcp_error {
            McpError::Serialization(_) => {}
            _ => panic!("Expected Serialization error"),
        }
    }

    #[test]
    fn test_from_io_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "file not found");
        let mcp_error = McpError::from(io_err);
        match mcp_error {
            McpError::Transport(_) => {}
            _ => panic!("Expected Transport error"),
        }
    }
}
