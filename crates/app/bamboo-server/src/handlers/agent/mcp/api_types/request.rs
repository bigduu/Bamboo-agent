use serde::Deserialize;
use std::collections::HashMap;

use crate::error::AppError;
use crate::handlers::settings::credential_action::CredentialAction;
use bamboo_mcp::{McpServerConfig, TransportConfig};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerCredentials {
    #[serde(default)]
    env: HashMap<String, CredentialAction>,
    #[serde(default)]
    headers: HashMap<String, CredentialAction>,
}

impl ServerCredentials {
    // Resolve keep only under the config lock and only for the same server,
    // transport, destination and name. Omitted fields must not delete secrets.
    pub fn apply(
        self,
        target: &mut McpServerConfig,
        previous: Option<&McpServerConfig>,
    ) -> Result<(), AppError> {
        let invalid =
            || AppError::BadRequest("Invalid or incomplete MCP credential changes".into());
        let old = previous.map(|p| &p.transport);
        let mut env = HashMap::new();
        let mut headers = HashMap::new();
        let same_destination = match (old, &target.transport) {
            (Some(TransportConfig::Stdio(prev)), next) => {
                env.clone_from(&prev.env);
                matches!(next,TransportConfig::Stdio(next) if next.command == prev.command && next.args == prev.args && next.cwd == prev.cwd)
            }
            (Some(TransportConfig::StreamableHttp(prev)), next) => {
                for h in &prev.headers {
                    headers.insert(h.name.clone(), h.value.clone());
                }
                matches!(next,TransportConfig::StreamableHttp(next) if bamboo_config::same_provider_origin(Some(&prev.url),Some(&next.url)))
            }
            _ => false,
        };
        let resolve = |mut old: HashMap<String, String>,
                       changes: HashMap<String, CredentialAction>| {
            let mut result = HashMap::new();
            for (name, action) in changes {
                action.validate("MCP credential")?;
                let current = old.remove(&name);
                let value = match action {
                    CredentialAction::Keep if same_destination => current.ok_or_else(invalid)?,
                    CredentialAction::Keep => return Err(invalid()),
                    CredentialAction::Clear => continue,
                    CredentialAction::Replace { value } => value,
                };
                result.insert(name, value);
            }
            if !old.is_empty() {
                return Err(invalid());
            }
            Ok(result)
        };
        let env = resolve(env, self.env)?;
        let mut headers = resolve(headers, self.headers)?;
        match &mut target.transport {
            TransportConfig::Stdio(t)
                if t.env.is_empty()
                    && t.env_credential_refs.is_empty()
                    && t.env_encrypted.is_empty()
                    && headers.is_empty() =>
            {
                t.env = env
            }
            TransportConfig::StreamableHttp(t) if env.is_empty() => {
                for h in &mut t.headers {
                    if h.credential_ref.is_some()
                        || h.value_encrypted.is_some()
                        || !h.value.is_empty()
                    {
                        return Err(invalid());
                    }
                    h.value = headers.remove(&h.name).ok_or_else(invalid)?;
                }
                if !headers.is_empty() {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

/// Add/update request body: accept both "Bamboo internal" and "mainstream" MCP shapes.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum ServerRequest {
    Managed {
        config: bamboo_mcp::McpServerConfig,
        credential_changes: ServerCredentials,
    },
    Internal(bamboo_mcp::McpServerConfig),
    Mainstream(MainstreamServerRequest),
}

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
    pub headers: Vec<bamboo_mcp::HeaderConfig>,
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
    pub reconnect: Option<bamboo_mcp::ReconnectConfig>,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub denied_tools: Vec<String>,
    #[serde(default)]
    pub task_tools: Vec<String>,
}

impl MainstreamServerRequest {
    pub fn into_internal(
        mut self,
        id_override: Option<String>,
    ) -> Result<bamboo_mcp::McpServerConfig, String> {
        if let Some(id) = id_override {
            self.id = id;
        }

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
            .unwrap_or(bamboo_mcp::config::default_request_timeout());
        let healthcheck_interval_ms = self
            .healthcheck_interval_ms
            .unwrap_or(bamboo_mcp::config::default_healthcheck_interval());
        let reconnect = self.reconnect.unwrap_or_default();

        let transport = match (self.command, self.url) {
            (Some(command), None) => bamboo_mcp::TransportConfig::Stdio(bamboo_mcp::StdioConfig {
                command,
                args: self.args,
                cwd: self.cwd,
                env: self.env,
                env_encrypted: self.env_encrypted,
                env_credential_refs: std::collections::HashMap::new(),
                startup_timeout_ms: self
                    .startup_timeout_ms
                    .unwrap_or(bamboo_mcp::config::default_startup_timeout()),
            }),
            (None, Some(url)) => {
                bamboo_mcp::TransportConfig::StreamableHttp(bamboo_mcp::StreamableHttpConfig {
                    url,
                    headers: self.headers,
                    connect_timeout_ms: self
                        .connect_timeout_ms
                        .unwrap_or(bamboo_mcp::config::default_connect_timeout()),
                })
            }
            (Some(_), Some(_)) => {
                return Err("MCP server config cannot contain both 'command' and 'url'".to_string());
            }
            (None, None) => {
                return Err(
                    "MCP server config must contain either 'command' (stdio) or 'url' (streamable_http)"
                        .to_string(),
                );
            }
        };

        Ok(bamboo_mcp::McpServerConfig {
            id: self.id,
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

#[derive(Debug, Deserialize)]
pub struct ImportServersRequest {
    #[serde(rename = "mcpServers")]
    pub mcp_servers: bamboo_mcp::config::McpConfig,
    /// Import mode: "merge" (default) or "replace"
    #[serde(default)]
    pub mode: Option<String>,
}
