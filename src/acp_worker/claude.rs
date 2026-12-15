//! Translate provisioned Claude policy to the qualified ACP adapter.
use super::*;
use async_trait::async_trait;
use bamboo_subagent::executor::ChildExecutor;
use std::collections::BTreeSet;

const ENV_ALLOWLIST: &[&str] = &[
    "HOME", "PATH", "SHELL", "TERM", "LANG", "TMPDIR", "USER", "LOGNAME",
];
const READ_ONLY_CLAUDE_TOOLS: &[&str] = &["Read", "Glob", "Grep"];

/// Defense-in-depth denies for every Claude execution/mutation/delegation
/// surface known to overlap Bamboo's typed read-only policy. The positive
/// [`READ_ONLY_CLAUDE_TOOLS`] surface remains authoritative for built-ins; the
/// MCP wildcard closes the separate external-tool namespace.
const READ_ONLY_CLAUDE_DENY_RULES: &[&str] = &[
    "Agent",
    "Bash",
    "Edit",
    "NotebookEdit",
    "Skill",
    "Task",
    "WebFetch",
    "WebSearch",
    "Write",
    "mcp__*",
];

pub fn resolve_claude_code_state_dir(storage_dir: &Option<String>, child_id: &str) -> PathBuf {
    // #217: the persistent data-dir subagents home, not `env::temp_dir()`.
    storage_dir
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| bamboo_config::paths::subagents_dir().join(child_id))
}

enum ClaudePermissionActivationError {
    Invalid(String),
    ExplicitDeny {
        message: String,
        resolution: bamboo_domain::PermissionModeResolution,
        policy_revision: u64,
    },
}

pub struct ClaudeProfile {
    binary: Option<String>,
    model: Option<String>,
    permission_mode: Option<String>,
    provisioned_permission: bamboo_domain::PermissionModeResolution,
    workspace: Option<String>,
    state_dir: Option<PathBuf>,
    inherit_user_config: bool,
    forward_env: Vec<String>,
    disallowed_tools: Vec<String>,
    read_only_tool_surface: bool,
}

impl ClaudeProfile {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        binary: Option<String>,
        model: Option<String>,
        permission_mode: Option<String>,
        workspace: Option<String>,
        state_dir: Option<PathBuf>,
        inherit_user_config: bool,
        forward_env: Vec<String>,
    ) -> Self {
        Self {
            binary,
            model,
            permission_mode,
            provisioned_permission: bamboo_domain::resolve_permission_mode(
                bamboo_domain::SessionPermissionMode::Default,
                bamboo_domain::PermissionMode::Default,
            ),
            workspace,
            state_dir,
            inherit_user_config,
            forward_env,
            disallowed_tools: Vec::new(),
            read_only_tool_surface: false,
        }
    }

    /// Apply the host-provisioned tool policy to Claude Code's own tool
    /// surface. `ProvisionSpec.disabled_tools` contains exact schema names,
    /// not arbitrary Claude permission expressions, so only bare rules are
    /// forwarded. Typed read-only additionally uses a positive built-in
    /// allow-surface and denies every MCP tool.
    pub fn with_provisioned_tool_policy(
        mut self,
        disabled_tools: impl IntoIterator<Item = String>,
        read_only: bool,
    ) -> Self {
        let mut rules = disabled_tools
            .into_iter()
            .filter_map(|name| {
                let name = name.trim();
                if name.is_empty()
                    || name.starts_with('-')
                    || name
                        .chars()
                        .any(|ch| ch.is_whitespace() || matches!(ch, '(' | ')' | ','))
                {
                    None
                } else {
                    Some(name.to_string())
                }
            })
            .collect::<BTreeSet<_>>();

        // Bamboo's native names predate Claude's Agent/Skill names. Preserve
        // exact caller denies while adding the corresponding Claude built-ins.
        if rules.contains("SubAgent") || rules.contains("Task") {
            rules.insert("Agent".to_string());
            rules.insert("Task".to_string());
        }
        if rules.contains("SlashCommand") || rules.contains("load_skill") {
            rules.insert("Skill".to_string());
        }
        if read_only {
            rules.extend(
                READ_ONLY_CLAUDE_DENY_RULES
                    .iter()
                    .map(|rule| rule.to_string()),
            );
        }

        self.disallowed_tools = rules.into_iter().collect();
        self.read_only_tool_surface = read_only;
        self
    }

    pub fn with_provisioned_permission_context(
        mut self,
        bypass_permissions: bool,
        auto_approve_permissions: bool,
    ) -> Self {
        // Legacy payload normalization: Auto is a separate no-prompt posture
        // and must never inherit Bypass authorization semantics.
        let requested = if auto_approve_permissions {
            bamboo_domain::SessionPermissionMode::Auto
        } else if bypass_permissions {
            bamboo_domain::SessionPermissionMode::Bypass
        } else {
            bamboo_domain::SessionPermissionMode::Default
        };
        self.provisioned_permission = bamboo_domain::resolve_permission_mode(
            requested,
            bamboo_domain::PermissionMode::Default,
        );
        self
    }

    pub fn with_provisioned_permission_resolution(
        mut self,
        resolution: bamboo_domain::PermissionModeResolution,
    ) -> Self {
        self.provisioned_permission = resolution;
        self
    }

    fn activation_permission(
        &self,
        spec: &RunSpec,
    ) -> Result<(bamboo_domain::PermissionModeResolution, u64), ClaudePermissionActivationError>
    {
        let Some(context) = spec.permission_policy.as_ref() else {
            return Ok((self.provisioned_permission, 0));
        };
        let (requested, effective) = context
            .resolved_modes()
            .map_err(ClaudePermissionActivationError::Invalid)?;
        let resolution = bamboo_domain::PermissionModeResolution {
            requested,
            effective,
        };
        let policy =
            serde_json::from_value::<bamboo_tools::permission::SerializablePermissionConfig>(
                context.policy.clone(),
            )
            .map_err(|error| {
                ClaudePermissionActivationError::Invalid(format!(
                    "decode Claude permission policy: {error}"
                ))
            })?;
        if let Some(reason) = bamboo_tools::permission::explicit_deny_policy_reason(&policy) {
            return Err(ClaudePermissionActivationError::ExplicitDeny {
                message: format!(
                    "Claude executor cannot safely enforce Bamboo explicit-deny policy: {reason}"
                ),
                resolution,
                policy_revision: context.revision,
            });
        }
        Ok((resolution, context.revision))
    }

    fn mapped_permission_mode(&self, resolution: bamboo_domain::PermissionModeResolution) -> &str {
        match resolution.effective {
            bamboo_domain::PermissionMode::Plan => "plan",
            bamboo_domain::PermissionMode::Auto => "bypassPermissions",
            bamboo_domain::PermissionMode::AcceptEdits => "acceptEdits",
            bamboo_domain::PermissionMode::DontAsk => "dontAsk",
            bamboo_domain::PermissionMode::Default
            | bamboo_domain::PermissionMode::BypassPermissions => {
                self.permission_mode.as_deref().unwrap_or("default")
            }
        }
    }

    fn activation(&self, mode: &str, mut cmd: Command) -> Result<Activation, String> {
        let cwd = match &self.workspace {
            Some(path) => std::fs::canonicalize(path),
            None => std::env::current_dir(),
        }
        .map_err(|_| "invalid Claude workspace")?;
        cmd.env_clear().current_dir(&cwd);
        for (key, value) in std::env::vars_os() {
            if key.to_str().is_some_and(|name| {
                ENV_ALLOWLIST.contains(&name)
                    || name.starts_with("LC_")
                    || self.forward_env.iter().any(|v| v == name)
            }) {
                cmd.env(key, value);
            }
        }
        bamboo_server::acp_runtime::set_adapter_path(&mut cmd);
        cmd.env_remove("CLAUDECODE")
            .env_remove("CLAUDE_CODE_EXECUTABLE");
        if let Some(binary) = &self.binary {
            cmd.env("CLAUDE_CODE_EXECUTABLE", binary);
        }
        let read_only = self.read_only_tool_surface || mode == "plan";
        let mut options = json!({
            "strictMcpConfig":read_only || !self.inherit_user_config,
            "disallowedTools":self.disallowed_tools,
            "allowDangerouslySkipPermissions": !read_only && mode=="bypassPermissions"
        });
        if read_only {
            cmd.env("ENABLE_TOOL_SEARCH", "false");
            options["tools"] = json!(READ_ONLY_CLAUDE_TOOLS);
            options["settingSources"] = json!([]);
            let mut denied = self.disallowed_tools.clone();
            denied.extend(READ_ONLY_CLAUDE_DENY_RULES.iter().map(|s| s.to_string()));
            options["disallowedTools"] = json!(denied);
        } else if !self.inherit_user_config {
            options["settingSources"] = json!(["project"]);
        }
        if let Some(model) = &self.model {
            options["model"] = json!(model);
        }
        let selected = if read_only {
            "plan"
        } else if mode == "dontAsk" {
            "default"
        } else {
            mode
        };
        if !matches!(
            selected,
            "plan" | "default" | "auto" | "acceptEdits" | "bypassPermissions"
        ) {
            return Err("unsupported Claude permission mode".into());
        }
        let params = json!({"cwd":cwd,"mcpServers":[],"_meta":{"claudeCode":{"options":options}}});
        Ok(Activation {
            command: cmd,
            name: Adapter::Claude.package(),
            version: Adapter::Claude.version(),
            mode: selected.to_owned(),
            params,
            binding: json!([
                self.binary,
                self.model,
                self.inherit_user_config,
                self.forward_env,
                std::env::var_os("HOME"),
                std::env::var_os("ANTHROPIC_BASE_URL")
            ]),
            state: self.state_dir.clone(),
            relay: !read_only && !matches!(mode, "dontAsk" | "bypassPermissions" | "auto"),
        })
    }
}

#[async_trait]
impl ChildExecutor for ClaudeProfile {
    async fn run(
        &self,
        spec: RunSpec,
        events: EventSink,
        steer: SteerInbox,
        cancel: CancellationToken,
    ) -> ChildOutcome {
        let logical_session_id = spec
            .permission_policy
            .as_ref()
            .map(|context| context.session_id.trim())
            .filter(|session_id| !session_id.is_empty())
            .or_else(|| {
                spec.logical_session
                    .as_ref()
                    .map(|identity| identity.session_id.trim())
                    .filter(|session_id| !session_id.is_empty())
            })
            .unwrap_or("claude_code")
            .to_string();
        let (permission, policy_revision) = match self.activation_permission(&spec) {
            Ok(permission) => permission,
            Err(ClaudePermissionActivationError::Invalid(message)) => {
                events
                    .emit(json!(AgentEvent::Error {
                        message: message.clone(),
                    }))
                    .await;
                return ChildOutcome::error(message);
            }
            Err(ClaudePermissionActivationError::ExplicitDeny {
                message,
                resolution,
                policy_revision,
            }) => {
                events
                    .emit(json!(AgentEvent::PermissionPostureActivated {
                        session_id: logical_session_id,
                        policy_revision,
                        requested_mode: resolution.requested.as_str().to_string(),
                        effective_mode: resolution.effective.as_str().to_string(),
                        executor_mapping: "claude_code:blocked_explicit_deny".to_string(),
                    }))
                    .await;
                events
                    .emit(json!(AgentEvent::Error {
                        message: message.clone(),
                    }))
                    .await;
                return ChildOutcome::error(message);
            }
        };
        let mapped_permission_mode = if self.read_only_tool_surface {
            "plan"
        } else {
            self.mapped_permission_mode(permission)
        };
        let executor_mapping = format!("claude_code:permission_mode={mapped_permission_mode}");
        events
            .emit(json!(AgentEvent::PermissionPostureActivated {
                session_id: logical_session_id.clone(),
                policy_revision,
                requested_mode: permission.requested.as_str().to_string(),
                effective_mode: permission.effective.as_str().to_string(),
                executor_mapping: executor_mapping.clone(),
            }))
            .await;

        let adapter = tokio::select! {biased;
            _=cancel.cancelled()=>return ChildOutcome::cancelled(),
            value=runtime(Adapter::Claude,&events,&logical_session_id,false)=>value.and_then(|s|s.command()),
        };
        let result = match adapter.and_then(|cmd| self.activation(mapped_permission_mode, cmd)) {
            Ok(activation) => {
                run(
                    activation,
                    &logical_session_id,
                    spec,
                    &events,
                    steer,
                    cancel,
                )
                .await
            }
            Err(e) => Err(e),
        };
        match result {
            Ok(outcome) => outcome,
            Err(message) => {
                events
                    .emit(json!(AgentEvent::Error {
                        message: message.clone()
                    }))
                    .await;
                ChildOutcome::error(message)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn profile() -> ClaudeProfile {
        ClaudeProfile::new(None, None, None, None, None, true, vec![])
    }
    #[test]
    fn readonly_overrides_every_permission_and_user_setting() {
        let activation = profile()
            .with_provisioned_tool_policy(
                ["SubAgent".to_string(), "SlashCommand".to_string()],
                true,
            )
            .activation("bypassPermissions", Command::new("fixture"))
            .unwrap();
        assert_eq!(activation.mode, "plan");
        assert!(!activation.relay);
        let options = &activation.params["_meta"]["claudeCode"]["options"];
        assert_eq!(options["tools"], json!(["Read", "Glob", "Grep"]));
        assert_eq!(options["settingSources"], json!([]));
        assert_eq!(options["allowDangerouslySkipPermissions"], false);
        assert_eq!(options["strictMcpConfig"], true);
        for tool in ["Bash", "Write", "mcp__*", "Agent", "Skill"] {
            assert!(options["disallowedTools"]
                .as_array()
                .unwrap()
                .contains(&json!(tool)));
        }
    }

    #[test]
    fn disabled_tools_and_approval_modes_are_explicit() {
        let profile = profile()
            .with_provisioned_tool_policy(["load_skill".to_owned(), "Task".to_owned()], false);
        let activation = profile
            .activation("dontAsk", Command::new("fixture"))
            .unwrap();
        assert_eq!(activation.mode, "default");
        assert!(!activation.relay);
        assert!(profile
            .activation("unknown", Command::new("fixture"))
            .is_err());
        let rules = &activation.params["_meta"]["claudeCode"]["options"]["disallowedTools"];
        assert_eq!(rules, &json!(["Agent", "Skill", "Task", "load_skill"]));
        assert!(
            profile
                .activation("default", Command::new("fixture"))
                .unwrap()
                .relay
        );
        assert!(
            !profile
                .activation("bypassPermissions", Command::new("fixture"))
                .unwrap()
                .relay
        );
        let automatic = profile.with_provisioned_permission_context(false, true);
        assert_eq!(
            automatic.mapped_permission_mode(automatic.provisioned_permission),
            "bypassPermissions"
        );
    }
}
