use serde::de;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::HashMap;

/// Root MCP configuration
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpConfig {
    pub version: u32,
    pub servers: Vec<McpServerConfig>,
}

fn default_version() -> u32 {
    1
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            version: 1,
            servers: Vec::new(),
        }
    }
}

// -----------------------------------------------------------------------------
// On-disk format compatibility
// -----------------------------------------------------------------------------
//
// The MCP ecosystem "mainstream" config format (e.g. Claude Desktop) uses:
//
//   "mcpServers": {
//     "filesystem": { "command": "...", "args": [...], "env": {...} }
//   }
//
// Our internal runtime format historically used:
//
//   { "version": 1, "servers": [ { "id": "...", "transport": {...} } ] }
//
// We support reading BOTH formats, and we serialize to the mainstream map format
// (the Config layer maps this struct under the `mcpServers` key).

#[derive(Debug, Clone, Deserialize)]
struct McpConfigLegacyDisk {
    #[serde(default = "default_version")]
    version: u32,
    #[serde(default)]
    servers: Vec<McpServerConfig>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct McpServerConfigFlatDisk {
    name: Option<String>,
    enabled: Option<bool>,
    disabled: bool,

    // stdio (mainstream) shape
    command: Option<String>,
    args: Vec<String>,
    cwd: Option<String>,
    env: HashMap<String, String>,
    env_encrypted: HashMap<String, String>,
    env_credential_refs: HashMap<String, String>,
    startup_timeout_ms: Option<u64>,

    // remote HTTP shape
    url: Option<String>,
    #[serde(deserialize_with = "deserialize_headers")]
    headers: Vec<HeaderConfig>,
    headers_encrypted: HashMap<String, String>,
    header_credential_refs: HashMap<String, String>,
    connect_timeout_ms: Option<u64>,
    transport_kind: Option<String>,

    // Bamboo extras (optional)
    request_timeout_ms: Option<u64>,
    healthcheck_interval_ms: Option<u64>,
    reconnect: Option<ReconnectConfig>,
    allowed_tools: Vec<String>,
    denied_tools: Vec<String>,
    task_tools: Vec<String>,
}

/// Strict flat input for a single server. Only disk documents accept maps
/// for HTTP headers and the separate credential-reference fields.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MainstreamServerRequest {
    /// Server id (required for POST; ignored for PUT where path param wins)
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,

    /// Mainstream config often uses `disabled`; we also accept `enabled`.
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub disabled: bool,

    // stdio transport
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub env_encrypted: HashMap<String, String>,
    #[serde(default)]
    pub startup_timeout_ms: Option<u64>,

    // Streamable HTTP transport
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub headers: Vec<HeaderConfig>,
    #[serde(default)]
    pub connect_timeout_ms: Option<u64>,

    #[serde(default)]
    pub transport_kind: Option<String>,

    // Bamboo extras
    #[serde(default)]
    pub request_timeout_ms: Option<u64>,
    #[serde(default)]
    pub healthcheck_interval_ms: Option<u64>,
    #[serde(default)]
    pub reconnect: Option<ReconnectConfig>,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub denied_tools: Vec<String>,
    #[serde(default)]
    pub task_tools: Vec<String>,
}

impl MainstreamServerRequest {
    pub fn into_internal(self, id_override: Option<String>) -> Result<McpServerConfig, String> {
        McpServerConfigFlatDisk {
            name: self.name,
            enabled: self.enabled,
            disabled: self.disabled,
            command: self.command,
            args: self.args,
            cwd: self.cwd,
            env: self.env,
            env_encrypted: self.env_encrypted,
            env_credential_refs: HashMap::new(),
            startup_timeout_ms: self.startup_timeout_ms,
            url: self.url,
            headers: self.headers,
            headers_encrypted: HashMap::new(),
            header_credential_refs: HashMap::new(),
            connect_timeout_ms: self.connect_timeout_ms,
            transport_kind: self.transport_kind,
            request_timeout_ms: self.request_timeout_ms,
            healthcheck_interval_ms: self.healthcheck_interval_ms,
            reconnect: self.reconnect,
            allowed_tools: self.allowed_tools,
            denied_tools: self.denied_tools,
            task_tools: self.task_tools,
        }
        .into_internal(id_override.unwrap_or(self.id))
    }
}

fn deserialize_headers<'de, D>(deserializer: D) -> Result<Vec<HeaderConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;

    if value.is_null() {
        return Ok(Vec::new());
    }

    // Mainstream/Claude Desktop style: "headers": { "Authorization": "Bearer ..." }
    if let Some(map) = value.as_object() {
        let mut headers = Vec::with_capacity(map.len());
        for (name, raw) in map.iter() {
            let value = raw.as_str().unwrap_or("").to_string();
            headers.push(HeaderConfig {
                name: name.clone(),
                value,
                value_encrypted: None,
                credential_ref: None,
            });
        }
        return Ok(headers);
    }

    // Alternate style: "headers": [{ "name": "...", "value": "..." }, ...]
    if value.is_array() {
        return serde_json::from_value::<Vec<HeaderConfig>>(value).map_err(de::Error::custom);
    }

    Err(de::Error::custom(
        "MCP HTTP headers must be an object map or an array",
    ))
}

impl McpServerConfigFlatDisk {
    fn into_internal(self, id: String) -> Result<McpServerConfig, String> {
        if self
            .transport_kind
            .as_deref()
            .is_some_and(|kind| kind != "streamable_http")
            || (self.command.is_some() && self.transport_kind.is_some())
        {
            return Err("Unsupported MCP transport_kind".to_string());
        }
        let enabled = self.enabled.unwrap_or(!self.disabled);

        let request_timeout_ms = self
            .request_timeout_ms
            .unwrap_or_else(default_request_timeout);
        let healthcheck_interval_ms = self
            .healthcheck_interval_ms
            .unwrap_or_else(default_healthcheck_interval);
        let reconnect = self.reconnect.unwrap_or_default();

        let transport = match (self.command, self.url) {
            (Some(command), None) => TransportConfig::Stdio(StdioConfig {
                command,
                args: self.args,
                cwd: self.cwd,
                env: self.env,
                env_encrypted: self.env_encrypted,
                env_credential_refs: self.env_credential_refs,
                startup_timeout_ms: self
                    .startup_timeout_ms
                    .unwrap_or_else(default_startup_timeout),
            }),
            (None, Some(url)) => {
                let headers = merge_header_secrets(
                    self.headers,
                    self.headers_encrypted,
                    self.header_credential_refs,
                );
                let connect_timeout_ms = self
                    .connect_timeout_ms
                    .unwrap_or_else(default_connect_timeout);
                TransportConfig::StreamableHttp(StreamableHttpConfig {
                    url,
                    headers,
                    connect_timeout_ms,
                })
            }
            (Some(_), Some(_)) => {
                return Err("MCP server config cannot contain both 'command' and 'url'".to_string())
            }
            (None, None) => {
                return Err(
                    "MCP server config must contain either 'command' (stdio) or 'url' (streamable_http)"
                        .to_string(),
                )
            }
        };

        Ok(McpServerConfig {
            id,
            name: self.name,
            enabled,
            transport,
            request_timeout_ms,
            healthcheck_interval_ms,
            reconnect,
            allowed_tools: self.allowed_tools,
            denied_tools: self.denied_tools,
            task_tools: self.task_tools,
        })
    }
}

fn merge_header_secrets(
    mut headers: Vec<HeaderConfig>,
    encrypted: HashMap<String, String>,
    credential_refs: HashMap<String, String>,
) -> Vec<HeaderConfig> {
    // Match the first occurrence, preserving caller order and duplicate names.
    fn header(headers: &mut Vec<HeaderConfig>, name: String) -> &mut HeaderConfig {
        if let Some(index) = headers.iter().position(|h| h.name == name) {
            return &mut headers[index];
        }
        let index = headers.len();
        headers.push(HeaderConfig {
            name,
            value: String::new(),
            value_encrypted: None,
            credential_ref: None,
        });
        &mut headers[index]
    }
    for (name, value) in encrypted {
        header(&mut headers, name).value_encrypted = Some(value);
    }
    for (name, reference) in credential_refs {
        header(&mut headers, name).credential_ref = Some(reference);
    }
    headers
}

#[derive(Default, Serialize)]
struct McpServerDiskOut {
    // Claude Desktop / mainstream MCP config convention:
    // - The server id is the map key under `mcpServers`.
    // - A server is disabled by setting `"disabled": true`.
    #[serde(default, skip_serializing_if = "is_false")]
    disabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,

    // stdio transport shape
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cwd: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    env: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    env_encrypted: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    env_credential_refs: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    startup_timeout_ms: Option<u64>,

    // remote HTTP transport shape
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    headers: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    headers_encrypted: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    header_credential_refs: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transport_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connect_timeout_ms: Option<u64>,

    request_timeout_ms: u64,
    healthcheck_interval_ms: u64,
    reconnect: ReconnectConfig,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    allowed_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    denied_tools: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    task_tools: Vec<String>,
    // Supported transports are serialized inline (command/url) for mainstream MCP configurations.
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl From<&McpServerConfig> for McpServerDiskOut {
    fn from(server: &McpServerConfig) -> Self {
        let mut out = Self {
            disabled: !server.enabled,
            name: server.name.clone(),
            request_timeout_ms: server.request_timeout_ms,
            healthcheck_interval_ms: server.healthcheck_interval_ms,
            reconnect: server.reconnect.clone(),
            allowed_tools: server.allowed_tools.clone(),
            denied_tools: server.denied_tools.clone(),
            task_tools: server.task_tools.clone(),
            ..Self::default()
        };

        match &server.transport {
            TransportConfig::Stdio(stdio) => {
                out.command = Some(stdio.command.clone());
                out.args = stdio.args.clone();
                out.cwd = stdio.cwd.clone();
                out.env = stdio
                    .env
                    .iter()
                    .filter(|(name, value)| {
                        !stdio.env_encrypted.contains_key(*name) || !value.is_empty()
                    })
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect();
                out.env_encrypted = stdio.env_encrypted.clone();
                out.env_credential_refs = stdio.env_credential_refs.clone();
                out.startup_timeout_ms = Some(stdio.startup_timeout_ms);
            }
            TransportConfig::StreamableHttp(config) => {
                out.url = Some(config.url.clone());
                for header in &config.headers {
                    if !header.name.trim().is_empty()
                        && (header.value_encrypted.is_none() || !header.value.is_empty())
                    {
                        out.headers
                            .insert(header.name.clone(), header.value.clone());
                    }
                    if let Some(value) = &header.value_encrypted {
                        out.headers_encrypted
                            .insert(header.name.clone(), value.clone());
                    }
                    if let Some(reference) = &header.credential_ref {
                        out.header_credential_refs
                            .insert(header.name.clone(), reference.clone());
                    }
                }
                out.transport_kind = Some("streamable_http".to_string());
                out.connect_timeout_ms = Some(config.connect_timeout_ms);
            }
        }

        out
    }
}

impl Serialize for McpConfig {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(self.servers.len()))?;
        for server in &self.servers {
            let entry = McpServerDiskOut::from(server);
            map.serialize_entry(&server.id, &entry)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for McpConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;

        // Legacy format: { "version": 1, "servers": [ ... ] }
        if value.get("servers").is_some() {
            let legacy: McpConfigLegacyDisk =
                serde_json::from_value(value).map_err(de::Error::custom)?;
            return Ok(Self {
                version: legacy.version,
                servers: legacy.servers,
            });
        }

        // Mainstream map format: { "<server_id>": { ... }, ... }
        let Value::Object(obj) = value else {
            return Err(de::Error::custom(
                "MCP config must be an object (legacy {version,servers} or a server map)",
            ));
        };

        let mut servers = Vec::with_capacity(obj.len());
        for (id, mut entry) in obj {
            let entry_obj = entry
                .as_object_mut()
                .ok_or_else(|| de::Error::custom("MCP server entry must be an object"))?;
            // The map key is authoritative for both disk formats. Only the
            // old nested transport needs the ID inside its JSON object.
            if entry_obj.contains_key("transport") {
                entry_obj.insert("id".to_owned(), Value::String(id));
                servers.push(
                    serde_json::from_value::<McpServerConfig>(entry).map_err(de::Error::custom)?,
                );
                continue;
            }

            let flat: McpServerConfigFlatDisk =
                serde_json::from_value(entry).map_err(de::Error::custom)?;
            let server = flat.into_internal(id).map_err(de::Error::custom)?;
            servers.push(server);
        }

        Ok(Self {
            version: default_version(),
            servers,
        })
    }
}

/// Single MCP server configuration
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerConfig {
    /// Unique identifier for this server
    pub id: String,
    /// Human-readable name
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Whether this server is enabled
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Transport configuration
    pub transport: TransportConfig,
    /// Request timeout in milliseconds
    #[serde(default = "default_request_timeout")]
    pub request_timeout_ms: u64,
    /// Health check interval in milliseconds
    #[serde(default = "default_healthcheck_interval")]
    pub healthcheck_interval_ms: u64,
    /// Reconnection configuration
    #[serde(default)]
    pub reconnect: ReconnectConfig,
    /// List of allowed tools (empty = all allowed)
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// List of denied tools
    #[serde(default)]
    pub denied_tools: Vec<String>,
    /// Exact original names of non-interactive tools eligible for MCP Tasks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub task_tools: Vec<String>,
}

fn default_true() -> bool {
    true
}

pub fn default_request_timeout() -> u64 {
    60000 // 60 seconds
}

pub fn default_healthcheck_interval() -> u64 {
    30000 // 30 seconds
}

/// Transport configuration variants
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum TransportConfig {
    Stdio(StdioConfig),
    #[serde(rename = "streamable_http")]
    StreamableHttp(StreamableHttpConfig),
}

/// Stdio transport configuration
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StdioConfig {
    /// Command to execute
    pub command: String,
    /// Arguments for the command
    #[serde(default)]
    pub args: Vec<String>,
    /// Working directory
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Environment variables (plaintext, in-memory only).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
    /// Encrypted environment variables values (nonce:ciphertext), keyed by env var name.
    ///
    /// Compatibility bridge while #597 migrates MCP secrets to credential refs.
    /// Revisioned MCP documents persist only this ciphertext metadata (never
    /// the paired plaintext); a later migration moves it to the credential store.
    #[serde(default, skip_serializing)]
    pub env_encrypted: HashMap<String, String>,
    /// Stable references for secret environment values stored in the isolated
    /// credential store. The map key remains visible configuration metadata.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env_credential_refs: HashMap<String, String>,
    /// Startup timeout in milliseconds
    #[serde(default = "default_startup_timeout")]
    pub startup_timeout_ms: u64,
}

pub fn default_startup_timeout() -> u64 {
    20000 // 20 seconds
}

pub fn default_connect_timeout() -> u64 {
    10000 // 10 seconds
}

/// MCP Streamable HTTP transport configuration.
///
/// Uses a single HTTP endpoint for both sending and receiving JSON-RPC messages.
/// The server URL should point to the MCP endpoint (e.g. `http://localhost:3000/mcp`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamableHttpConfig {
    /// MCP endpoint URL
    pub url: String,
    /// Additional headers
    #[serde(default)]
    pub headers: Vec<HeaderConfig>,
    /// Connection timeout in milliseconds
    #[serde(default = "default_connect_timeout")]
    pub connect_timeout_ms: u64,
}

/// HTTP header configuration
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderConfig {
    pub name: String,
    /// Header value (plaintext).
    #[serde(default)]
    pub value: String,
    /// Encrypted header value (nonce:ciphertext).
    ///
    /// Compatibility bridge while #597 migrates MCP secrets to credential refs.
    /// Revisioned MCP documents persist only this ciphertext metadata (never
    /// the paired plaintext); a later migration moves it to the credential store.
    #[serde(default, skip_serializing)]
    pub value_encrypted: Option<String>,
    /// Stable reference to the isolated credential store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_ref: Option<String>,
}

/// Reconnection configuration
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ReconnectConfig {
    pub enabled: bool,
    /// Initial backoff in milliseconds
    pub initial_backoff_ms: u64,
    /// Maximum backoff in milliseconds
    pub max_backoff_ms: u64,
    /// Maximum reconnection attempts (0 = unlimited)
    pub max_attempts: u32,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            initial_backoff_ms: 1000,
            max_backoff_ms: 30000,
            max_attempts: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mcp_config_default() {
        let config = McpConfig::default();
        assert_eq!(config.version, 1);
        assert!(config.servers.is_empty());
    }

    #[test]
    fn test_mcp_config_deserialization() {
        let json = r#"{"version": 2, "servers": []}"#;
        let config: McpConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.version, 2);
        assert!(config.servers.is_empty());
    }

    #[test]
    fn test_mcp_config_default_version() {
        let json = r#"{"servers": []}"#;
        let config: McpConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.version, 1);
    }

    #[test]
    fn test_mcp_server_config_minimal() {
        let json = r#"{
            "id": "test-server",
            "transport": {
                "type": "stdio",
                "command": "node"
            }
        }"#;
        let config: McpServerConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.id, "test-server");
        assert!(config.enabled); // default
        assert_eq!(config.request_timeout_ms, 60000); // default
        assert_eq!(config.healthcheck_interval_ms, 30000); // default
        assert!(config.reconnect.enabled); // default
        assert!(config.allowed_tools.is_empty());
        assert!(config.denied_tools.is_empty());
        assert!(config.task_tools.is_empty());
    }

    #[test]
    fn test_mcp_server_config_full() {
        let json = r#"{
            "id": "test-server",
            "name": "Test Server",
            "enabled": false,
            "transport": {
                "type": "stdio",
                "command": "node",
                "args": ["server.js"],
                "cwd": "/app",
                "env": {"NODE_ENV": "production"},
                "startup_timeout_ms": 30000
            },
            "request_timeout_ms": 120000,
            "healthcheck_interval_ms": 60000,
            "reconnect": {
                "enabled": true,
                "initial_backoff_ms": 2000,
                "max_backoff_ms": 60000,
                "max_attempts": 5
            },
            "allowed_tools": ["tool1", "tool2"],
            "denied_tools": ["tool3"],
            "task_tools": ["tool1"]
        }"#;
        let config: McpServerConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.id, "test-server");
        assert_eq!(config.name, Some("Test Server".to_string()));
        assert!(!config.enabled);
        assert_eq!(config.request_timeout_ms, 120000);
        assert_eq!(config.healthcheck_interval_ms, 60000);
        assert!(config.reconnect.enabled);
        assert_eq!(config.reconnect.initial_backoff_ms, 2000);
        assert_eq!(config.reconnect.max_backoff_ms, 60000);
        assert_eq!(config.reconnect.max_attempts, 5);
        assert_eq!(config.allowed_tools, vec!["tool1", "tool2"]);
        assert_eq!(config.denied_tools, vec!["tool3"]);
        assert_eq!(config.task_tools, vec!["tool1"]);
    }

    #[test]
    fn test_stdio_config() {
        let json = r#"{
            "type": "stdio",
            "command": "python",
            "args": ["-m", "server"],
            "cwd": "/home/user",
            "env": {"DEBUG": "1"},
            "startup_timeout_ms": 15000
        }"#;
        let config: TransportConfig = serde_json::from_str(json).unwrap();
        match config {
            TransportConfig::Stdio(stdio) => {
                assert_eq!(stdio.command, "python");
                assert_eq!(stdio.args, vec!["-m", "server"]);
                assert_eq!(stdio.cwd, Some("/home/user".to_string()));
                assert_eq!(stdio.env.get("DEBUG"), Some(&"1".to_string()));
                assert_eq!(stdio.startup_timeout_ms, 15000);
            }
            _ => panic!("Expected Stdio transport"),
        }
    }

    #[test]
    fn test_stdio_config_minimal() {
        let json = r#"{
            "type": "stdio",
            "command": "node"
        }"#;
        let config: TransportConfig = serde_json::from_str(json).unwrap();
        match config {
            TransportConfig::Stdio(stdio) => {
                assert_eq!(stdio.command, "node");
                assert!(stdio.args.is_empty());
                assert!(stdio.cwd.is_none());
                assert!(stdio.env.is_empty());
                assert_eq!(stdio.startup_timeout_ms, 20000); // default
            }
            _ => panic!("Expected Stdio transport"),
        }
    }

    #[test]
    fn retired_sse_is_rejected_in_every_config_shape() {
        let transport = serde_json::json!({"type": "sse", "url": "https://example.test/sse"});
        assert!(serde_json::from_value::<TransportConfig>(transport.clone()).is_err());
        for entry in [
            serde_json::json!({"transport": transport}),
            serde_json::json!({"transport": transport, "url": "https://example.test/mcp"}),
            serde_json::json!({"url": "https://example.test/sse", "transport_kind": "sse"}),
        ] {
            assert!(
                serde_json::from_value::<McpConfig>(serde_json::json!({"remote": entry})).is_err()
            );
        }
    }

    #[test]
    fn url_only_config_defaults_to_streamable_http() {
        let config: McpConfig = serde_json::from_value(
            serde_json::json!({"remote": {"url": "https://example.test/mcp"}}),
        )
        .unwrap();
        assert!(
            matches!(&config.servers[0].transport, TransportConfig::StreamableHttp(http) if http.url == "https://example.test/mcp")
        );
    }

    #[test]
    fn test_streamable_http_config() {
        let json = r#"{
            "type": "streamable_http",
            "url": "http://localhost:3000/mcp",
            "headers": [
                {"name": "Authorization", "value": "Bearer token123"}
            ],
            "connect_timeout_ms": 5000
        }"#;
        let config: TransportConfig = serde_json::from_str(json).unwrap();
        match config {
            TransportConfig::StreamableHttp(cfg) => {
                assert_eq!(cfg.url, "http://localhost:3000/mcp");
                assert_eq!(cfg.headers.len(), 1);
                assert_eq!(cfg.headers[0].name, "Authorization");
                assert_eq!(cfg.connect_timeout_ms, 5000);
            }
            _ => panic!("Expected StreamableHttp transport"),
        }
    }

    #[test]
    fn test_streamable_http_config_minimal() {
        let json = r#"{
            "type": "streamable_http",
            "url": "http://localhost:3000/mcp"
        }"#;
        let config: TransportConfig = serde_json::from_str(json).unwrap();
        match config {
            TransportConfig::StreamableHttp(cfg) => {
                assert_eq!(cfg.url, "http://localhost:3000/mcp");
                assert!(cfg.headers.is_empty());
                assert_eq!(cfg.connect_timeout_ms, 10000); // default
            }
            _ => panic!("Expected StreamableHttp transport"),
        }
    }

    #[test]
    fn test_streamable_http_round_trip() {
        let cfg = McpConfig {
            version: 1,
            servers: vec![McpServerConfig {
                id: "test-sh".to_string(),
                name: None,
                enabled: true,
                transport: TransportConfig::StreamableHttp(StreamableHttpConfig {
                    url: "http://localhost:3000/mcp".to_string(),
                    headers: vec![HeaderConfig {
                        name: "Authorization".to_string(),
                        value: "Bearer token".to_string(),
                        value_encrypted: None,
                        credential_ref: None,
                    }],
                    connect_timeout_ms: 5000,
                }),
                request_timeout_ms: default_request_timeout(),
                healthcheck_interval_ms: default_healthcheck_interval(),
                reconnect: ReconnectConfig::default(),
                allowed_tools: vec![],
                denied_tools: vec![],
                task_tools: Vec::new(),
            }],
        };

        let json = serde_json::to_string(&cfg).unwrap();
        let parsed: McpConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.servers.len(), 1);
        match &parsed.servers[0].transport {
            TransportConfig::StreamableHttp(sh) => {
                assert_eq!(sh.url, "http://localhost:3000/mcp");
                assert_eq!(sh.connect_timeout_ms, 5000);
            }
            _ => panic!("Expected StreamableHttp transport"),
        }
    }

    #[test]
    fn test_reconnect_config_default() {
        let config = ReconnectConfig::default();
        assert!(config.enabled);
        assert_eq!(config.initial_backoff_ms, 1000);
        assert_eq!(config.max_backoff_ms, 30000);
        assert_eq!(config.max_attempts, 0); // unlimited
    }

    #[test]
    fn test_reconnect_config_unlimited_attempts() {
        let json = r#"{
            "enabled": true,
            "initial_backoff_ms": 500,
            "max_backoff_ms": 10000
        }"#;
        let config: ReconnectConfig = serde_json::from_str(json).unwrap();
        assert!(config.enabled);
        assert_eq!(config.initial_backoff_ms, 500);
        assert_eq!(config.max_backoff_ms, 10000);
        assert_eq!(config.max_attempts, 0);
    }

    #[test]
    fn test_reconnect_config_disabled() {
        let json = r#"{"enabled": false}"#;
        let config: ReconnectConfig = serde_json::from_str(json).unwrap();
        assert!(!config.enabled);
    }

    #[test]
    fn test_full_mcp_config() {
        let json = r#"{
            "version": 1,
            "servers": [
                {
                    "id": "fs-server",
                    "transport": {
                        "type": "stdio",
                        "command": "mcp-server-filesystem"
                    }
                },
                {
                    "id": "web-server",
                    "transport": {
                        "type": "streamable_http",
                        "url": "http://localhost:3000/http"
                    }
                }
            ]
        }"#;
        let config: McpConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.servers.len(), 2);
        assert_eq!(config.servers[0].id, "fs-server");
        assert_eq!(config.servers[1].id, "web-server");
    }

    #[test]
    fn test_mcp_config_deserialization_mainstream_map_stdio() {
        let json = r#"{
            "filesystem": {
                "command": "node",
                "args": ["server.js"],
                "env": {"MCP_ROOT": "/tmp"}
            }
        }"#;

        let config: McpConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.version, 1);
        assert_eq!(config.servers.len(), 1);
        assert_eq!(config.servers[0].id, "filesystem");

        match &config.servers[0].transport {
            TransportConfig::Stdio(stdio) => {
                assert_eq!(stdio.command, "node");
                assert_eq!(stdio.args, vec!["server.js"]);
                assert_eq!(stdio.env.get("MCP_ROOT").map(|s| s.as_str()), Some("/tmp"));
            }
            _ => panic!("Expected stdio transport"),
        }
    }

    #[test]
    fn test_mcp_config_serialization_is_map() {
        let mut env_encrypted = HashMap::new();
        env_encrypted.insert("TOKEN".to_string(), "nonce:ciphertext".to_string());

        let cfg = McpConfig {
            version: 1,
            servers: vec![McpServerConfig {
                id: "demo".to_string(),
                name: Some("Demo".to_string()),
                enabled: true,
                transport: TransportConfig::Stdio(StdioConfig {
                    command: "node".to_string(),
                    args: vec!["server.js".to_string()],
                    cwd: None,
                    env: HashMap::new(),
                    env_encrypted,
                    env_credential_refs: HashMap::new(),
                    startup_timeout_ms: default_startup_timeout(),
                }),
                request_timeout_ms: default_request_timeout(),
                healthcheck_interval_ms: default_healthcheck_interval(),
                reconnect: ReconnectConfig::default(),
                allowed_tools: vec![],
                denied_tools: vec![],
                task_tools: vec!["lookup".into()],
            }],
        };

        let value = serde_json::to_value(&cfg).unwrap();
        assert!(value.get("servers").is_none());
        assert_eq!(value["demo"]["task_tools"], serde_json::json!(["lookup"]));
        let restored: McpConfig = serde_json::from_value(value).unwrap();
        assert_eq!(restored.servers[0].task_tools, vec!["lookup"]);
    }

    #[test]
    fn public_serde_retains_plaintext_alongside_ciphertext() {
        let server = |id: &str, transport| McpServerConfig {
            id: id.to_string(),
            name: None,
            enabled: true,
            transport,
            request_timeout_ms: default_request_timeout(),
            healthcheck_interval_ms: default_healthcheck_interval(),
            reconnect: ReconnectConfig::default(),
            allowed_tools: vec![],
            denied_tools: vec![],
            task_tools: Vec::new(),
        };
        let cfg = McpConfig {
            version: 1,
            servers: vec![
                server(
                    "stdio",
                    TransportConfig::Stdio(StdioConfig {
                        command: "node".to_string(),
                        args: vec![],
                        cwd: None,
                        env: HashMap::from([("TOKEN".to_string(), "stdio-secret".to_string())]),
                        env_encrypted: HashMap::from([(
                            "TOKEN".to_string(),
                            "stdio-ciphertext".to_string(),
                        )]),
                        env_credential_refs: HashMap::new(),
                        startup_timeout_ms: default_startup_timeout(),
                    }),
                ),
                server(
                    "http",
                    TransportConfig::StreamableHttp(StreamableHttpConfig {
                        url: "https://example.test/mcp".to_string(),
                        headers: vec![HeaderConfig {
                            name: "Authorization".to_string(),
                            value: "http-secret".to_string(),
                            value_encrypted: Some("http-ciphertext".to_string()),
                            credential_ref: None,
                        }],
                        connect_timeout_ms: default_connect_timeout(),
                    }),
                ),
            ],
        };

        let value = serde_json::to_value(&cfg).unwrap();
        assert_eq!(value["stdio"]["env"]["TOKEN"], "stdio-secret");
        assert_eq!(value["stdio"]["env_encrypted"]["TOKEN"], "stdio-ciphertext");
        assert_eq!(value["http"]["headers"]["Authorization"], "http-secret");
        assert_eq!(
            value["http"]["headers_encrypted"]["Authorization"],
            "http-ciphertext"
        );

        let round_trip: McpConfig = serde_json::from_value(value).unwrap();
        let stdio_server = round_trip
            .servers
            .iter()
            .find(|server| server.id == "stdio")
            .unwrap();
        let TransportConfig::Stdio(stdio) = &stdio_server.transport else {
            panic!("expected stdio transport");
        };
        assert_eq!(stdio.env["TOKEN"], "stdio-secret");
        assert_eq!(stdio.env_encrypted["TOKEN"], "stdio-ciphertext");
        let http_server = round_trip
            .servers
            .iter()
            .find(|server| server.id == "http")
            .unwrap();
        let TransportConfig::StreamableHttp(http) = &http_server.transport else {
            panic!("expected streamable HTTP transport");
        };
        assert_eq!(http.headers[0].value, "http-secret");
        assert_eq!(
            http.headers[0].value_encrypted.as_deref(),
            Some("http-ciphertext")
        );
    }

    #[test]
    fn test_server_config_disabled() {
        let json = r#"{
            "id": "disabled-server",
            "enabled": false,
            "transport": {"type": "stdio", "command": "node"}
        }"#;
        let config: McpServerConfig = serde_json::from_str(json).unwrap();
        assert!(!config.enabled);
    }
}
