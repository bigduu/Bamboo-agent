//! Host-wide extension management belongs only on the Root overlay. Never
//! delegate it to Child, scheduled work or the generic HTTP tool executor.
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bamboo_agent_core::tools::{
    Tool, ToolClass, ToolCtx, ToolError, ToolExecutor, ToolOutcome, ToolResult,
};
use bamboo_mcp::TransportConfig;
use bamboo_skills::SkillManager;
use serde_json::{json, Value};

use crate::app_state::McpEditor;
use crate::error::AppError;
use crate::handlers::agent::mcp::MainstreamServerRequest;

pub(crate) mod skills;
#[cfg(test)]
mod tests;

pub(crate) fn overlay(
    tools: Arc<dyn ToolExecutor>,
    editor: Arc<OnceLock<McpEditor>>,
    skills: Arc<SkillManager>,
) -> Arc<dyn ToolExecutor> {
    let tools = Arc::new(super::OverlayToolExecutor::new(
        tools,
        Arc::new(ManageMcp(editor.clone())),
    ));
    Arc::new(super::OverlayToolExecutor::new(
        tools,
        Arc::new(skills::ManageSkills {
            manager: skills,
            editor,
            writes: tokio::sync::Mutex::new(()),
        }),
    ))
}

fn invalid(message: &str) -> ToolError {
    ToolError::InvalidArguments(message.into())
}

fn failed(message: &str) -> ToolError {
    ToolError::Execution(message.into())
}

fn classify(args: &Value) -> ToolClass {
    match args["action"].as_str() {
        Some("list" | "status") => ToolClass::READONLY_PARALLEL,
        _ => ToolClass::MUTATING_SERIAL,
    }
}

fn check_request<'a>(args: &'a Value, ctx: &ToolCtx) -> Result<(&'a str, &'a str), ToolError> {
    if ctx.session_id().is_none() || ctx.plan_read_only {
        return Err(failed(
            "Extension management requires a writable Root session",
        ));
    }
    let action = args["action"]
        .as_str()
        .ok_or_else(|| invalid("Missing action"))?;
    let id = args["id"].as_str().unwrap_or_default();
    if action != "list"
        && (id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)))
    {
        return Err(invalid("Expected a server or Skill id, not a path"));
    }
    Ok((action, id))
}

fn completed(value: Value) -> ToolOutcome {
    ToolOutcome::Completed(ToolResult::text(true, value.to_string()))
}

struct ManageMcp(Arc<OnceLock<McpEditor>>);

#[async_trait]
impl Tool for ManageMcp {
    fn name(&self) -> &str {
        "manage_mcp"
    }
    fn description(&self) -> &str {
        "Manage this Bamboo Host's MCP servers on explicit user request. For Nova desktop (nova_desktop), connect id=nova to install the missing official connector on demand, then use published aliases. Add/import one server by id with command and args (stdio) or url (streamable HTTP). Check status for published tools. Never pass secrets. For 添加 MCP, npm, GitHub, JSON or authentication see bamboo-manual references/extensions.md."
    }
    fn parameters_schema(&self) -> Value {
        json!({"type":"object","additionalProperties":false,"required":["action"],"properties":{
            "action":{"type":"string","enum":["list","status","add","update","connect","disconnect","refresh","remove"]},
            "id":{"type":"string","description":"Required except for list"},
            "command":{"type":"string","description":"Executable, not a shell command"},
            "args":{"type":"array","items":{"type":"string"}},
            "url":{"type":"string","description":"Streamable HTTP endpoint without credentials"},
            "enabled":{"type":"boolean","description":"Defaults to true on add. Update preserves the current setting."}
        }})
    }
    fn classify(&self, args: &Value) -> ToolClass {
        classify(args)
    }

    async fn invoke(&self, args: Value, ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
        let (action, id) = check_request(&args, &ctx)?;
        let editor = self
            .0
            .get()
            .ok_or_else(|| failed("MCP editor unavailable"))?;
        let mut payload = args
            .as_object()
            .cloned()
            .ok_or_else(|| invalid("Expected object"))?;
        payload.remove("action");
        if action == "list" {
            if !payload.is_empty() {
                return Err(invalid("list takes no other fields"));
            }
            let config = editor.config.read().await;
            let snapshot = editor.mcp_manager.snapshot();
            let servers: Vec<_> = config.mcp.servers.iter().map(|server| {
                let info = snapshot.server_info(&server.id).unwrap_or_default();
                json!({"id":server.id,"enabled":server.enabled,"status":info.status.to_string(),"tool_count":info.tool_count})
            }).collect();
            return Ok(completed(json!({"servers":servers})));
        }

        let replacement = if matches!(action, "add" | "update") {
            if payload
                .keys()
                .any(|key| !matches!(key.as_str(), "id" | "command" | "args" | "url" | "enabled"))
            {
                return Err(invalid(
                    "Unsupported fields. Use Settings for credentials or advanced policy",
                ));
            }
            let request: MainstreamServerRequest =
                serde_json::from_value(Value::Object(payload))
                    .map_err(|_| invalid("Invalid MCP server fields"))?;
            if let Some(raw) = &request.url {
                let url = url::Url::parse(raw).map_err(|_| invalid("Invalid HTTP endpoint"))?;
                if !matches!(url.scheme(), "http" | "https")
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || !request.args.is_empty()
                {
                    return Err(invalid(
                        "Use an HTTP(S) URL without userinfo, query, fragment or args",
                    ));
                }
            }
            Some(
                request
                    .into_internal(None)
                    .map_err(|_| invalid("Provide either command or url"))?,
            )
        } else {
            if payload.len() != 1 {
                return Err(invalid("Only action and id are accepted here"));
            }
            None
        };

        match action {
            "status" => {}
            "refresh" => editor
                .mcp_manager
                .refresh_tools(id)
                .await
                .map_err(|_| failed("Tool refresh failed. Check connection status"))?,
            "connect" => editor.connect(id).await.map_err(|error| match error {
                AppError::NotFound(_) if id == "nova" => {
                    failed("Nova is not configured. Check Settings → Plugins before retrying")
                }
                AppError::NotFound(_) => invalid("Check server id"),
                _ => failed("MCP connection failed. Check status and Settings before retrying"),
            })?,
            "add" | "update" | "remove" | "disconnect" => {
                let force = [id.to_owned()].into_iter().collect();
                let set_enabled = args.get("enabled").is_some();
                editor
                    .update(force, |mcp| change_server(mcp, action, id, replacement, set_enabled))
                    .await
                    .map_err(|error| match error {
                        // Do not expose raw runtime errors or configuration values.
                        AppError::BadRequest(_) => invalid(
                            "Check server id, add vs update, transport and credential settings",
                        ),
                        _ => failed(
                            "MCP change failed. Check status before retrying and inspect Settings for startup errors",
                        ),
                    })?;
            }
            _ => return Err(invalid("Unknown MCP action")),
        }
        let config = editor.config.read().await;
        let Some(server) = config.mcp.servers.iter().find(|s| s.id == id) else {
            return Ok(completed(json!({"id":id,"configured":false})));
        };
        let snapshot = editor.mcp_manager.snapshot();
        let info = snapshot.server_info(id).unwrap_or_default();
        let tools: Vec<_> = snapshot
            .aliases()
            .into_iter()
            .filter(|a| a.server_id == id)
            .map(|a| a.alias)
            .collect();
        Ok(completed(
            json!({"id":id,"configured":true,"enabled":server.enabled,"status":info.status.to_string(),"tools":tools,"tool_count":tools.len()}),
        ))
    }
}

fn change_server(
    mcp: &mut bamboo_mcp::McpConfig,
    action: &str,
    id: &str,
    replacement: Option<bamboo_mcp::McpServerConfig>,
    set_enabled: bool,
) -> Result<(), AppError> {
    let index = mcp.servers.iter().position(|s| s.id == id);
    let conflict = || AppError::BadRequest("Server exists, missing or needs Settings".into());
    if action == "add" {
        if index.is_some() {
            return Err(conflict());
        }
        mcp.servers.push(replacement.ok_or_else(conflict)?);
        return Ok(());
    }
    let index = index.ok_or_else(conflict)?;
    let current = &mut mcp.servers[index];
    match action {
        "update" => {
            // Never forward old credentials to a new destination.
            let protected = match &current.transport {
                TransportConfig::Stdio(s) => {
                    !s.env.is_empty()
                        || !s.env_credential_refs.is_empty()
                        || !s.env_encrypted.is_empty()
                        || s.cwd.is_some()
                }
                TransportConfig::StreamableHttp(s) => !s.headers.is_empty(),
            };
            if protected {
                return Err(conflict());
            }
            let next = replacement.ok_or_else(conflict)?;
            current.transport = next.transport;
            if set_enabled {
                current.enabled = next.enabled;
            }
        }
        "disconnect" => current.enabled = false,
        "remove" => {
            mcp.servers.remove(index);
        }
        _ => unreachable!(),
    }
    Ok(())
}
