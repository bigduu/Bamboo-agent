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
        let invalid = || AppError::bad_request("Invalid or incomplete MCP credential changes");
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

pub use bamboo_domain::mcp_config::MainstreamServerRequest;

#[derive(Debug, Deserialize)]
pub struct ImportServersRequest {
    #[serde(rename = "mcpServers")]
    pub mcp_servers: bamboo_mcp::config::McpConfig,
    /// Import mode: "merge" (default) or "replace"
    #[serde(default)]
    pub mode: Option<String>,
}
