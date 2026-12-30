//! A paired worker accepts one locally selected mode. Reload its local policy
//! for each activation, before the runtime can publish the Host's snapshot.
use super::{BambooRuntimeExecutor, ProvisionSpec};
use bamboo_config::SectionStatus;
use bamboo_domain::PermissionMode;
use bamboo_subagent::{ChildExecutor, ChildOutcome, EventSink, RunSpec, SteerInbox};
use bamboo_tools::permission::{
    PermissionRuleEffect, PermissionSection, RiskLevel, SerializablePermissionConfig as Policy,
};
use std::path::{Path, PathBuf};
use tokio_util::sync::CancellationToken;

const REJECTED: &str = "paired_worker_policy_unavailable_or_incompatible";

pub(super) async fn build(
    mut spec: ProvisionSpec,
    mode: PermissionMode,
) -> Result<impl ChildExecutor, String> {
    let root = std::env::var_os("BAMBOO_PAIRED_ROOT")
        .map(PathBuf::from)
        .ok_or("missing paired worker root")?;
    isolate(&mut spec, mode, &root)?;
    let data = bamboo_config::paths::bamboo_dir();
    local_policy(data.clone(), mode).await?;
    Ok(Paired {
        worker: BambooRuntimeExecutor::build(&spec)
            .await?
            .with_paired_permissions(),
        mode,
        data,
    })
}

fn isolate(
    spec: &mut ProvisionSpec,
    mode: PermissionMode,
    root: &Path,
) -> Result<(), &'static str> {
    if !root.is_absolute() || !root.is_dir() || root.parent().is_none() {
        return Err("invalid paired worker root");
    }
    let path = |name: &str| {
        root.join(name)
            .into_os_string()
            .into_string()
            .map_err(|_| "invalid paired worker root")
    };
    spec.fabric_dir = path("fabric")?;
    spec.storage_dir = Some(path("storage")?);
    if mode == PermissionMode::Plan {
        // The scheduler's mode match alone does not remove shell tools.
        spec.capabilities.read_only = true;
        spec.disabled_tools
            .get_or_insert_with(Default::default)
            .extend(bamboo_engine::runtime::guardian_state::read_only_child_disabled_tools());
    }
    Ok(())
}

async fn local_policy(data: PathBuf, mode: PermissionMode) -> Result<Policy, &'static str> {
    tokio::task::spawn_blocking(move || {
        let snapshot = PermissionSection::open(data)
            .map_err(|_| REJECTED)?
            .snapshot();
        if !matches!(
            snapshot.status,
            SectionStatus::Healthy | SectionStatus::Missing
        ) {
            return Err(REJECTED);
        }
        compatible(&snapshot.data, mode)?;
        Ok(snapshot.data.as_ref().clone())
    })
    .await
    .map_err(|_| REJECTED)?
}

fn compatible(policy: &Policy, mode: PermissionMode) -> Result<(), &'static str> {
    // A per-session opt-in cannot override a read-only or explicit refusal
    // policy. Ordinary local defaults are superseded by the owner's choice.
    if policy.mode == Some(PermissionMode::DontAsk)
        || (policy.mode == Some(PermissionMode::Plan) && mode != PermissionMode::Plan)
        || matches!(mode, PermissionMode::DontAsk | PermissionMode::Auto)
    {
        return Err(REJECTED);
    }
    Ok(())
}

fn restrict(mut host: Policy, local: Policy, mode: PermissionMode) -> Result<Policy, &'static str> {
    compatible(&host, mode)?;
    // Neither side's remembered allows are portable. Combine restrictions
    // only, using disjoint IDs so a Host rule cannot replace a Worker deny.
    host.whitelist.extend(local.whitelist);
    host.whitelist.retain(|r| !r.allowed && !r.is_expired());
    for rule in &mut host.whitelist {
        // Legacy rules key on (type, pattern). Keep any live denial for
        // this activation, even if another matching rule expires sooner.
        rule.expires_at = None;
    }
    let mut durable = Vec::new();
    for (source, rules) in [
        ("host", host.durable_rules),
        ("worker", local.durable_rules),
    ] {
        for mut rule in rules {
            if rule.effect != PermissionRuleEffect::Allow {
                rule.validate().map_err(|_| REJECTED)?;
                rule.id = format!("{source}:{}", rule.id);
                durable.push(rule);
            }
        }
    }
    host.durable_rules = durable;
    host.ask_rules.extend(local.ask_rules);
    host.confirm_threshold = Some(
        host.confirm_threshold
            .unwrap_or(RiskLevel::Low)
            .min(local.confirm_threshold.unwrap_or(RiskLevel::Low)),
    );
    host.mode = Some(mode);
    host.enabled = true;
    host.default_session_permission_mode = None;
    host.supervisor_approval_handoff_since = None;
    Ok(host)
}

struct Paired {
    worker: BambooRuntimeExecutor,
    mode: PermissionMode,
    data: PathBuf,
}

#[async_trait::async_trait]
impl ChildExecutor for Paired {
    fn supports_environment_lease_v1(&self) -> bool {
        self.worker.supports_environment_lease_v1()
    }
    fn requires_contiguous_events(&self) -> bool {
        self.worker.requires_contiguous_events()
    }
    async fn run(
        &self,
        mut run: RunSpec,
        events: EventSink,
        steer: SteerInbox,
        cancel: CancellationToken,
    ) -> ChildOutcome {
        let Some(context) = run.permission_policy.as_mut() else {
            return ChildOutcome::error(REJECTED);
        };
        if context.auto_approve_permissions
            || !context
                .resolved_modes()
                .is_ok_and(|(_, effective)| effective == self.mode)
        {
            return ChildOutcome::error(REJECTED);
        }
        let Ok(host) = serde_json::from_value(std::mem::take(&mut context.policy)) else {
            return ChildOutcome::error(REJECTED);
        };
        let policy = local_policy(self.data.clone(), self.mode)
            .await
            .and_then(|local| restrict(host, local, self.mode))
            .and_then(|p| serde_json::to_value(p).map_err(|_| REJECTED));
        let Ok(policy) = policy else {
            return ChildOutcome::error(REJECTED);
        };
        // Keep the Host revision for correlated interactive approvals. The
        // authenticated mode and workspace lease remain independently checked.
        context.policy = policy;
        self.worker.run(run, events, steer, cancel).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_subagent::provision::{ChildIdentity, ExecutorSpec};
    use bamboo_tools::permission::{
        DurablePermissionRule, PermissionConfig, PermissionEvaluation, PermissionMatcher,
        PermissionMatcherKind, PermissionOutcome, PermissionRule, PermissionRuleScope,
        PermissionRuleSource, PermissionType::ExecuteCommand,
    };

    fn rule(effect: PermissionRuleEffect, command: &str) -> DurablePermissionRule {
        DurablePermissionRule {
            id: "same-id".into(),
            permission_type: ExecuteCommand,
            effect,
            scope: PermissionRuleScope::Global,
            workspace_path: None,
            matcher: PermissionMatcher {
                id: "exact".into(),
                kind: PermissionMatcherKind::ExactResource,
                value: command.into(),
            },
            source: PermissionRuleSource::User,
            expires_at: None,
        }
    }

    fn evaluate(config: &PermissionConfig, command: &str) -> PermissionOutcome {
        config.evaluate(PermissionEvaluation {
            request_id: "operation".into(),
            session_id: "child".into(),
            workspace_path: None,
            tool_name: "Bash".into(),
            tool_args: serde_json::json!({"command": command}),
            permission_type: ExecuteCommand,
            resource: command.into(),
            operation_summary: "test".into(),
            risk_level: RiskLevel::High,
            bypass_requested: config.mode() == PermissionMode::BypassPermissions,
            auto_approve_requested: false,
            platform_hard_deny: None,
            consume_once: false,
            supported_decisions: vec![],
        })
    }

    #[test]
    fn paired_host_cannot_disable_local_checks_or_grant_permissions() {
        let host = Policy {
            enabled: false,
            confirm_threshold: Some(RiskLevel::High),
            mode: Some(PermissionMode::BypassPermissions),
            whitelist: vec![PermissionRule::new(ExecuteCommand, "*", true)],
            durable_rules: vec![rule(PermissionRuleEffect::Allow, "cargo build")],
            ..Policy::default()
        };
        let local = Policy {
            confirm_threshold: Some(RiskLevel::Medium),
            whitelist: vec![PermissionRule::new(ExecuteCommand, "cargo install", false)],
            ..Policy::default()
        };
        let merged = restrict(host, local, PermissionMode::Default).unwrap();
        assert!(merged.enabled && merged.durable_rules.is_empty());
        assert_eq!(merged.confirm_threshold, Some(RiskLevel::Medium));
        let config = PermissionConfig::from_serializable(merged);
        assert!(matches!(
            evaluate(&config, "cargo build"),
            PermissionOutcome::Ask(_)
        ));
        assert!(matches!(
            evaluate(&config, "cargo install"),
            PermissionOutcome::Deny { .. }
        ));
    }

    #[test]
    fn paired_bypass_keeps_both_denials_and_forced_confirmation() {
        let host = Policy {
            ask_rules: vec!["Bash(cargo publish *)".into()],
            durable_rules: vec![rule(PermissionRuleEffect::Deny, "cargo build")],
            ..Policy::default()
        };
        let local = Policy {
            ask_rules: vec!["Bash(cargo install *)".into()],
            durable_rules: vec![rule(PermissionRuleEffect::Deny, "cargo test")],
            ..Policy::default()
        };
        let merged = restrict(host, local, PermissionMode::BypassPermissions).unwrap();
        let config = PermissionConfig::from_serializable(merged);
        for denied in ["cargo build", "cargo test"] {
            assert!(matches!(
                evaluate(&config, denied),
                PermissionOutcome::Deny { .. }
            ));
        }
        for forced in ["cargo install example", "cargo publish example"] {
            assert!(matches!(
                evaluate(&config, forced),
                PermissionOutcome::Ask(_)
            ));
        }
        assert!(matches!(
            evaluate(&config, "cargo check"),
            PermissionOutcome::Allow { .. }
        ));
    }

    #[tokio::test]
    async fn paired_worker_rechecks_local_plan_on_next_activation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let section = PermissionSection::open(&path).unwrap();
        assert!(
            local_policy(path.clone(), PermissionMode::BypassPermissions)
                .await
                .is_ok()
        );
        let policy = Policy {
            mode: Some(PermissionMode::Plan),
            ..Policy::default()
        };
        section.commit(section.snapshot().revision, policy).unwrap();
        assert!(
            local_policy(path.clone(), PermissionMode::BypassPermissions)
                .await
                .is_err()
        );
        assert!(local_policy(path, PermissionMode::Plan).await.is_ok());
    }

    #[test]
    fn paired_storage_and_plan_tools_are_isolated_before_build() {
        let identity = ChildIdentity {
            child_id: "worker".into(),
            parent_id: None,
            project_key: None,
            role: "swarm-paired".into(),
            depth: 1,
        };
        let mut spec =
            ProvisionSpec::new(identity, ExecutorSpec::BambooRuntime, "persistent".into());
        let root = tempfile::tempdir().unwrap();
        assert!(isolate(&mut spec, PermissionMode::Plan, Path::new("relative")).is_err());
        isolate(&mut spec, PermissionMode::Plan, root.path()).unwrap();
        assert_eq!(Path::new(&spec.fabric_dir), root.path().join("fabric"));
        assert_eq!(
            Path::new(spec.storage_dir.as_ref().unwrap()),
            root.path().join("storage")
        );
        assert!(spec.capabilities.read_only_enforced());
        assert!(spec
            .disabled_tools
            .unwrap()
            .iter()
            .any(|t| t == "exec_command"));
    }
}
