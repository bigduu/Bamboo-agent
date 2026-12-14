//! Compatibility mapping for the two existing actor configuration surfaces.
//! Protocol routing and worker launch do not interpret vendor-specific fields.

use super::config::ExternalAgentProfile;
use bamboo_config::{Config, SubagentsConfig};
use bamboo_subagent::provision::ExecutorSpec;

/// Convert the durable typed `subagents` section into the exact worker
/// provisioning executor. This is deliberately independent of actor launch so
/// the settings-to-spawn contract can be tested directly.
pub(super) fn for_default(config: &Config) -> Result<ExecutorSpec, String> {
    build(config, config.subagents(), None)
}

pub(super) fn for_profile(
    config: &Config,
    profile: &ExternalAgentProfile,
) -> Result<ExecutorSpec, String> {
    // Named profiles never inherit authentication or permissions from the default worker.
    let settings = SubagentsConfig {
        executor: profile.executor.clone(),
        claude_code_binary: profile.claude_code_binary.clone(),
        claude_code_model: profile.claude_code_model.clone(),
        claude_code_permission_mode: profile.claude_code_permission_mode.clone(),
        claude_code_inherit_user_config: profile.claude_code_inherit_user_config,
        claude_code_forward_env: profile.claude_code_forward_env.clone(),
        codex_binary: profile.codex_binary.clone(),
        codex_model: profile.codex_model.clone(),
        codex_mode: profile.codex_mode,
        codex_sandbox: profile.codex_sandbox,
        codex_auth_mode: profile.codex_auth_mode,
        codex_base_url: profile.codex_base_url.clone(),
        codex_wire_api: profile.codex_wire_api,
        codex_provider_key_ref: profile.codex_provider_key_ref.clone(),
        codex_forward_env: profile.codex_forward_env.clone(),
        codex_approval_policy: profile.codex_approval_policy,
        codex_network_access: profile.codex_network_access,
        codex_allow_danger_bypass: profile.codex_allow_danger_bypass,
        ..Default::default()
    };
    build(config, &settings, Some(profile.permission_profile.clone()))
}

fn build(
    config: &Config,
    sub: &SubagentsConfig,
    permission_profile: Option<String>,
) -> Result<ExecutorSpec, String> {
    Ok(match sub.executor.as_deref() {
        Some("echo") => ExecutorSpec::Echo,
        Some("bamboo_runtime") | None => ExecutorSpec::BambooRuntime,
        Some("claude_code") => ExecutorSpec::ClaudeCode {
            binary: sub.claude_code_binary.clone(),
            model: sub.claude_code_model.clone(),
            permission_mode: sub.claude_code_permission_mode.clone(),
            inherit_user_config: sub.claude_code_inherit_user_config,
            forward_env: sub.claude_code_forward_env.clone(),
        },
        Some("codex") => ExecutorSpec::Codex {
            binary: sub.codex_binary.clone(),
            model: sub.codex_model.clone(),
            mode: sub.codex_mode.map(codex_mode_name),
            sandbox: sub.codex_sandbox.map(codex_sandbox_name),
            inherit_user_config: None,
            auth_mode: Some(codex_auth_mode_name(
                sub.codex_auth_mode.unwrap_or_default(),
            )),
            base_url: codex_base_url(
                config,
                sub.codex_auth_mode.unwrap_or_default(),
                sub.codex_base_url.clone(),
            ),
            wire_api: sub.codex_wire_api.map(codex_wire_api_name),
            provider_key_ref: sub
                .codex_provider_key_ref
                .as_ref()
                .map(|reference| reference.as_str().to_string()),
            forward_env: sub.codex_forward_env.clone(),
            approval_policy: sub.codex_approval_policy.map(codex_approval_policy_name),
            network_access: sub.codex_network_access,
            allow_danger_bypass: sub.codex_allow_danger_bypass,
            permission_profile,
            workspace_owned: None,
        },
        Some(other) => return Err(format!("unknown subagents.executor '{other}'")),
    })
}

fn codex_auth_mode_name(mode: bamboo_config::CodexAuthMode) -> String {
    match mode {
        bamboo_config::CodexAuthMode::Inherit => "inherit",
        bamboo_config::CodexAuthMode::ApiKey => "api_key",
        bamboo_config::CodexAuthMode::Custom => "custom",
        bamboo_config::CodexAuthMode::Bamboo => "bamboo",
    }
    .to_string()
}

fn codex_wire_api_name(wire_api: bamboo_config::CodexWireApi) -> String {
    match wire_api {
        bamboo_config::CodexWireApi::Responses => "responses",
    }
    .to_string()
}

fn codex_mode_name(mode: bamboo_config::CodexMode) -> String {
    match mode {
        bamboo_config::CodexMode::Exec => "exec",
        bamboo_config::CodexMode::AppServer => "app_server",
    }
    .to_string()
}

fn codex_sandbox_name(sandbox: bamboo_config::CodexSandbox) -> String {
    match sandbox {
        bamboo_config::CodexSandbox::ReadOnly => "read-only",
        bamboo_config::CodexSandbox::WorkspaceWrite => "workspace-write",
        bamboo_config::CodexSandbox::DangerFullAccess => "danger-full-access",
    }
    .to_string()
}

fn codex_approval_policy_name(policy: bamboo_config::CodexApprovalPolicy) -> String {
    match policy {
        bamboo_config::CodexApprovalPolicy::Never => "never",
        bamboo_config::CodexApprovalPolicy::OnFailure => "on-failure",
        bamboo_config::CodexApprovalPolicy::OnRequest => "on-request",
    }
    .to_string()
}

fn codex_base_url(
    config: &Config,
    mode: bamboo_config::CodexAuthMode,
    custom: Option<String>,
) -> Option<String> {
    match mode {
        bamboo_config::CodexAuthMode::Custom => custom,
        bamboo_config::CodexAuthMode::Bamboo => {
            let scheme = if config.server.tls.is_some() {
                "https"
            } else {
                "http"
            };
            Some(format!(
                "{scheme}://127.0.0.1:{}/openai/v1",
                config.server.port
            ))
        }
        bamboo_config::CodexAuthMode::Inherit | bamboo_config::CodexAuthMode::ApiKey => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        codex_approval_policy_name, codex_auth_mode_name, codex_base_url, codex_mode_name,
        codex_sandbox_name, codex_wire_api_name, for_default,
    };
    use bamboo_config::{
        CodexApprovalPolicy, CodexAuthMode, CodexMode, CodexSandbox, CodexWireApi, CredentialRef,
    };
    use bamboo_llm::Config;
    use bamboo_subagent::provision::ExecutorSpec;

    #[test]
    fn codex_runtime_mapping_keeps_parent_loopback_and_custom_url_unambiguous() {
        let mut config = Config::default();
        config.server.port = 5700;

        assert_eq!(codex_auth_mode_name(CodexAuthMode::Bamboo), "bamboo");
        assert_eq!(codex_mode_name(CodexMode::AppServer), "app_server");
        assert_eq!(codex_wire_api_name(CodexWireApi::Responses), "responses");
        assert_eq!(codex_sandbox_name(CodexSandbox::ReadOnly), "read-only");
        assert_eq!(
            codex_sandbox_name(CodexSandbox::WorkspaceWrite),
            "workspace-write"
        );
        assert_eq!(
            codex_approval_policy_name(CodexApprovalPolicy::OnFailure),
            "on-failure"
        );
        assert_eq!(
            codex_base_url(&config, CodexAuthMode::Bamboo, None).as_deref(),
            Some("http://127.0.0.1:5700/openai/v1")
        );
        assert_eq!(
            codex_base_url(
                &config,
                CodexAuthMode::Custom,
                Some("https://provider.example/v1".to_string()),
            )
            .as_deref(),
            Some("https://provider.example/v1")
        );
        assert_eq!(codex_base_url(&config, CodexAuthMode::Inherit, None), None);
        assert_eq!(codex_base_url(&config, CodexAuthMode::ApiKey, None), None);
    }

    #[test]
    fn durable_codex_fields_map_without_loss_to_worker_spawn_spec() {
        let mut config = Config::default();
        let subagents = config.subagents_mut();
        subagents.executor = Some("codex".to_string());
        subagents.codex_binary = Some("/opt/codex/bin/codex".to_string());
        subagents.codex_model = Some("gpt-5.4".to_string());
        subagents.codex_mode = Some(CodexMode::AppServer);
        subagents.codex_auth_mode = Some(CodexAuthMode::Custom);
        subagents.codex_base_url = Some("https://provider.example/v1".to_string());
        subagents.codex_wire_api = Some(CodexWireApi::Responses);
        subagents.codex_provider_key_ref = Some(
            CredentialRef::parse("provider.codex-work.api_key").expect("valid credential ref"),
        );
        subagents.codex_forward_env = Some(vec!["HTTPS_PROXY".to_string()]);
        subagents.codex_sandbox = Some(CodexSandbox::WorkspaceWrite);
        subagents.codex_approval_policy = Some(CodexApprovalPolicy::OnRequest);
        subagents.codex_network_access = Some(true);
        subagents.codex_allow_danger_bypass = Some(false);

        let spec = for_default(&config).expect("Codex config maps to executor spec");
        let ExecutorSpec::Codex {
            binary,
            model,
            mode,
            sandbox,
            auth_mode,
            base_url,
            wire_api,
            provider_key_ref,
            forward_env,
            approval_policy,
            network_access,
            allow_danger_bypass,
            ..
        } = spec
        else {
            panic!("expected Codex executor spec");
        };
        assert_eq!(binary.as_deref(), Some("/opt/codex/bin/codex"));
        assert_eq!(model.as_deref(), Some("gpt-5.4"));
        assert_eq!(mode.as_deref(), Some("app_server"));
        assert_eq!(sandbox.as_deref(), Some("workspace-write"));
        assert_eq!(auth_mode.as_deref(), Some("custom"));
        assert_eq!(base_url.as_deref(), Some("https://provider.example/v1"));
        assert_eq!(wire_api.as_deref(), Some("responses"));
        assert_eq!(
            provider_key_ref.as_deref(),
            Some("provider.codex-work.api_key")
        );
        assert_eq!(forward_env, Some(vec!["HTTPS_PROXY".to_string()]));
        assert_eq!(approval_policy.as_deref(), Some("on-request"));
        assert_eq!(network_access, Some(true));
        assert_eq!(allow_danger_bypass, Some(false));
    }

    #[test]
    fn named_and_default_executors_share_mapping_and_isolate_permissions() {
        for settings in [
            serde_json::json!({"executor":"claude_code","claude_code_binary":"custom",
              "claude_code_model":"m","claude_code_permission_mode":"plan",
              "claude_code_inherit_user_config":false,"claude_code_forward_env":["X"]}),
            serde_json::json!({"executor":"codex","codex_binary":"custom","codex_model":"m",
              "codex_mode":"app_server","codex_sandbox":"workspace-write",
              "codex_auth_mode":"custom","codex_base_url":"https://example.com",
              "codex_provider_key_ref":"provider.codex-work.api_key","codex_wire_api":"responses",
              "codex_forward_env":["X"],"codex_approval_policy":"on-request",
              "codex_network_access":false,"codex_allow_danger_bypass":false}),
            serde_json::json!({"executor":"codex"}),
            serde_json::json!({"executor":"echo"}),
            serde_json::json!({}),
            serde_json::json!({"executor":"invalid"}),
        ] {
            let mut config = Config::default();
            *config.subagents_mut() = serde_json::from_value(settings.clone()).unwrap();
            let mut expected = for_default(&config);
            if let Ok(ExecutorSpec::Codex {
                permission_profile, ..
            }) = &mut expected
            {
                assert!(permission_profile.is_none());
                *permission_profile = Some("limited".into());
            }
            let mut profile = settings;
            profile["agent_id"] = "named".into();
            profile["permission_profile"] = "limited".into();
            profile["protocol"] = "actor".into();
            let profile = serde_json::from_value(profile).unwrap();
            config.subagents_mut().codex_auth_mode = Some(CodexAuthMode::Inherit);
            config.subagents_mut().claude_code_model = Some("unrelated".into());
            config.subagents_mut().executor = Some("unrelated".into());
            let actual = super::for_profile(&config, &profile);
            if profile.executor.as_deref() == Some("invalid") {
                assert!(actual.is_err());
            }
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn router_delegates_actor_executor_construction() {
        let router = include_str!("runtime.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        for token in [
            "ExecutorSpec::ClaudeCode",
            "ExecutorSpec::Codex",
            ".claude_code_",
            ".codex_auth_mode",
        ] {
            assert!(
                !router.contains(token),
                "actor mapping belongs in actor_executor: {token}"
            );
        }
    }
}
