use crate::runtime::config::AgentLoopConfig;
use crate::runtime::paced_loop_wakeup::{
    paced_loop_wakeup_writer, registered_paced_loop_wakeup_tool,
};
use bamboo_agent_core::tools::{
    FrameworkSessionToolKind as SessionToolKind, Tool, ToolExecutor, ToolSchema,
};
use bamboo_agent_core::Session;
use bamboo_domain::{
    resolve_disabled_tool_reference_name, CapabilityLoadingMode, ClassifiedToolSchema,
    EffectiveCallableSet, SessionKind, PACED_LOOP_WAKEUP_TOOL_NAME, SESSION_COORDINATION_TOOL_NAME,
    SESSION_LOOP_TOOL_NAME,
};
#[cfg(test)]
use bamboo_skills::runtime_metadata::{
    SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY, SKILL_RUNTIME_SELECTION_SOURCE_KEY,
};
use bamboo_tools::exposure::activated_discoverable_tools;
use bamboo_tools::tools::exec_command::ExecCommandScope;

const EXPOSURE_SIGNATURE: &str = "prompt_tool_exposure_signature";
const EXPOSURE_ACTIVATED: &str = "prompt_tool_exposure_activated";
const PHYSICAL_SUBAGENT_TOOLS: [&str; 3] = ["ask_agent", "deploy_agent", "cluster"];

pub(crate) fn registered_session_loop_tool(
    tools: &dyn ToolExecutor,
) -> Option<std::sync::Arc<dyn Tool>> {
    let owner = tools.exact_tool_owner(SESSION_LOOP_TOOL_NAME)?;
    if owner.local_execution_contract(SESSION_LOOP_TOOL_NAME)
        != Some(bamboo_tools::session_loop_permission::SESSION_LOOP_EXECUTION_CONTRACT)
    {
        return None;
    }
    owner
        .local_tool_instance(SESSION_LOOP_TOOL_NAME)
        .filter(|tool| tool.name() == SESSION_LOOP_TOOL_NAME)
}

pub(crate) fn effective_guide_activation(
    config: &AgentLoopConfig,
    session: &Session,
) -> std::collections::BTreeSet<String> {
    let mut activated = if config.freeze_tool_exposure_for_cache {
        session
            .metadata
            .get(EXPOSURE_ACTIVATED)
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_else(|| activated_discoverable_tools(session))
    } else {
        activated_discoverable_tools(session)
    };
    // Ultra Roots and trusted Supervisors rely on delegation, so its contract
    // must be visible even if guide exposure froze before the mode was selected.
    // This derived presentation policy neither persists user activation nor
    // changes the live catalog or execution authority.
    if session.root_orchestration_only_enabled() || session.model_orchestration_only_enabled() {
        activated.insert("SubAgent".to_string());
    }
    activated
}

/// Capture presentation only; the catalog and execution authority are rebuilt live.
pub(crate) fn resolve_tool_schemas_for_round(
    config: &AgentLoopConfig,
    tools: &dyn ToolExecutor,
    session: &mut Session,
) -> Vec<ToolSchema> {
    let catalog = resolve_classified_tool_catalog_for_session(config, tools, session);
    if config.freeze_tool_exposure_for_cache {
        use sha2::{Digest, Sha256};
        let schemas = catalog
            .iter()
            .map(|entry| entry.schema())
            .collect::<Vec<_>>();
        let value = serde_json::to_value(schemas).expect("tool schemas serialize");
        let bytes =
            bamboo_llm::providers::common::tool_schema::canonicalize_json_value(&value).to_string();
        let signature = Sha256::digest(bytes.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        if session.metadata.get(EXPOSURE_SIGNATURE) != Some(&signature) {
            session
                .metadata
                .insert(EXPOSURE_SIGNATURE.into(), signature);
            session.metadata.insert(
                EXPOSURE_ACTIVATED.into(),
                serde_json::to_string(&activated_discoverable_tools(session))
                    .expect("activation names serialize"),
            );
        }
    } else {
        session.metadata.remove(EXPOSURE_SIGNATURE);
        session.metadata.remove(EXPOSURE_ACTIVATED);
    }
    model_tool_schemas(catalog)
}

/// Only an already active legacy Plan Mode session needs its exit handshake.
fn retain_legacy_plan_exit(
    session: &Session,
    catalog: &mut std::collections::BTreeMap<String, ClassifiedToolSchema>,
) {
    let legacy_plan_active = session
        .agent_runtime_state
        .as_ref()
        .is_some_and(|state| state.plan_mode.is_some());
    if !legacy_plan_active {
        catalog.remove("ExitPlanMode");
    }
}

pub(crate) fn resolve_available_tool_schemas_for_session(
    config: &AgentLoopConfig,
    tools: &dyn ToolExecutor,
    session: &Session,
) -> Vec<ToolSchema> {
    model_tool_schemas(resolve_classified_tool_catalog_for_session(
        config, tools, session,
    ))
}

fn model_tool_schemas(catalog: Vec<ClassifiedToolSchema>) -> Vec<ToolSchema> {
    let effective = EffectiveCallableSet::from_catalog(
        &catalog,
        CapabilityLoadingMode::LegacyFullCatalog,
        std::iter::empty::<&str>(),
    );
    catalog
        .into_iter()
        .filter(|entry| effective.contains_execution_name(entry.execution_name()))
        .map(ClassifiedToolSchema::into_schema)
        .collect()
}

/// Resolve the provider-neutral logical catalog for one round.
///
/// Legacy providers project every model-visible Deferred entry from this
/// catalog. Native/fallback progressive-loading adapters later consume the same
/// classification and may project only initially visible entries. HostOnly
/// entries remain represented for host compatibility but never cross the model
/// catalog projection above.
pub(crate) fn resolve_classified_tool_catalog_for_session(
    config: &AgentLoopConfig,
    tools: &dyn ToolExecutor,
    session: &Session,
) -> Vec<ClassifiedToolSchema> {
    let mut catalog = authorized_catalog(config, tools, session);
    let mut servers = std::collections::BTreeSet::new();
    catalog.retain(|entry| {
        let name = entry.execution_name();
        if !name.starts_with("mcp__") {
            return true;
        }
        let Some(owner) = tools.exact_tool_owner(name) else {
            return true;
        };
        match owner.local_mcp_skill(name, false) {
            Ok(None) => true,
            Ok(Some(binding)) => {
                servers.insert(binding.server);
                false
            }
            Err(_) => false,
        }
    });
    if !servers.is_empty() && native_cli(tools) {
        if let Some(shell) = catalog
            .iter_mut()
            .find(|e| e.execution_name() == "exec_command")
        {
            let mut schema = shell.schema().clone();
            schema.function.description.push_str(&format!(
                " MCP Skills (server IDs as JSON data): {}. Load one with `bamboo mcp skill SERVER` in cmd. Use its signatures to call directly. After success, reuse the result and answer as soon as the task is complete. No pipes or shell expansion.",
                serde_json::json!(servers)
            ));
            *shell = ClassifiedToolSchema::new(schema).expect("existing exec_command schema");
        }
    }
    catalog
}

pub(crate) fn native_cli(tools: &dyn ToolExecutor) -> bool {
    tools
        .exact_tool_owner("exec_command")
        .is_some_and(|owner| owner.local_tool_is_native_builtin("exec_command"))
}

/// Full authorized surface before applying model presentation. Never pass
/// this unprojected catalog to provider adapters or capability discovery.
pub(crate) fn authorized_catalog(
    config: &AgentLoopConfig,
    tools: &dyn ToolExecutor,
    session: &Session,
) -> Vec<ClassifiedToolSchema> {
    let bound = tools.for_session(session);
    let tools = bound.as_deref().unwrap_or(tools);
    let mut tool_schemas = config.tool_registry.list_tools();
    if tool_schemas.is_empty() {
        tool_schemas = tools.list_tools();
    }

    tool_schemas.extend(config.additional_tool_schemas.clone());
    // Names, shared registries and contract strings cannot supply framework
    // schemas. Use the concrete Host instance for every installed Session port.
    let framework = SessionToolKind::ALL
        .into_iter()
        .filter_map(|kind| {
            tools
                .framework_session_tool_for_exact(kind.execution_name())
                .filter(|proof| proof.kind() == kind && proof.is_current())
                .map(|proof| (kind.execution_name(), proof))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    tool_schemas.retain(|schema| {
        let name = schema.function.name.as_str();
        !framework.contains_key(name)
            && !matches!(name, "spawn_session" | SESSION_COORDINATION_TOOL_NAME)
            && !((session.model_orchestration_only_enabled() || session.kind == SessionKind::Child)
                && SessionToolKind::from_execution_name(name).is_some())
    });
    tool_schemas.extend(framework.values().map(|proof| proof.schema()));

    tool_schemas.sort_by(|left, right| left.function.name.cmp(&right.function.name));
    tool_schemas.dedup_by(|left, right| left.function.name == right.function.name);
    if config.ticket_worker_plan.is_some() {
        // Ticket native execution has a Host file capability rather than the
        // ambient Builtin Read/Write schema. Keep catalog and executor identical.
        tool_schemas = tools.list_tools();
        tool_schemas.retain_mut(|schema| {
            if schema.function.name != SESSION_COORDINATION_TOOL_NAME {
                return true;
            }
            let Some(proof) = framework.get(SESSION_COORDINATION_TOOL_NAME) else {
                return false;
            };
            *schema = proof.schema();
            true
        });
        for schema in tool_schemas
            .iter_mut()
            .filter(|s| s.function.name == "Task")
        {
            schema.function.description = "Update only this Assignment's private Steps. Include question:{prompt} with tasks to durably ask a User question and end this one-shot run. Answers arrive in a fresh Assignment's versioned context; a question never confers approval.".into();
            schema.function.parameters["properties"]["question"] = serde_json::json!({"type":"object","additionalProperties":false,"required":["prompt"],"properties":{"prompt":{"type":"string","minLength":1,"maxLength":2048}}});
            if let Some(properties) = schema.function.parameters["properties"].as_object_mut() {
                properties.remove("updates");
            }
            schema.function.parameters["required"] = serde_json::json!(["tasks"]);
        }
    }
    // A registry or MCP schema cannot supply these reserved Host identities.
    // Project the schema from the concrete local execution owner only.
    tool_schemas.retain(|schema| {
        !matches!(
            bamboo_domain::canonical_tool_name(&schema.function.name).as_str(),
            SESSION_LOOP_TOOL_NAME | PACED_LOOP_WAKEUP_TOOL_NAME
        )
    });
    if crate::runtime::managers::lifecycle::root_human_input_receipt(config, session).is_some() {
        if let Some(tool) = registered_session_loop_tool(tools) {
            tool_schemas.push(tool.to_schema());
        }
    }
    if let Some(tool) = registered_paced_loop_wakeup_tool(tools) {
        if paced_loop_wakeup_writer(config, session).is_some() {
            tool_schemas.push(tool.to_schema());
        }
    }
    // Resolve the disabled set LIVE each round (#136): when a resolver is wired
    // (server path) a tool disabled/re-enabled mid-run takes effect on the next
    // round, because this list is rebuilt unfiltered every round; with no resolver
    // (SDK/tests) this is the frozen per-run snapshot (#44), unchanged.
    let (disabled_tools, _disabled_skill_ids) = config.resolve_disabled_filters();
    // Self control is host-opt-in and uses ordinary authority filtering below.
    if config.loop_control.is_none() {
        tool_schemas.retain(|schema| {
            schema.function.name != bamboo_tools::tools::loop_control::LOOP_CONTROL_TOOL_NAME
        });
    }
    // The `update_goal` self-report tool is only meaningful while the autonomous
    // goal loop is active; hide it from every ordinary session so it never
    // tempts the model when no goal is set.
    if !config.goal_loop_active() {
        tool_schemas.retain(|schema| {
            schema.function.name != bamboo_tools::tools::goal::UPDATE_GOAL_TOOL_NAME
        });
    }

    super::legacy_instruction::retain_terminal_activation_tools(session, &mut tool_schemas);

    if session.supervisor_incarnation_id().is_some() {
        let has_project_create = session.allows_model_tool_execution("session_control")
            && tool_schemas
                .iter()
                .any(|schema| offers_session_control_action(schema, "create"))
            && !disabled_tools.iter().any(|reference| {
                resolve_disabled_tool_reference_name(reference, |name| name == "session_control")
                    .as_deref()
                    == Some("session_control")
            });
        for schema in &mut tool_schemas {
            let description = &mut schema.function.description;
            match schema.function.name.as_str() {
                "SubAgent" => {
                    *description = format!(
                        "Supervisor: delegate execution to an authorized independent Session. Use SubAgent only for auxiliary planning, review or verification. {description}"
                    );
                }
                "spawn_session" if has_project_create => {
                    // The Supervisor's default model route is standalone.
                    // Keep the shared wire parser for old calls and exact retries.
                    *description =
                        bamboo_orchestration::managed_session::SUPERVISOR_STANDALONE_SPAWN_GUIDANCE
                            .into();
                    if let Some(properties) = schema
                        .function
                        .parameters
                        .get_mut("properties")
                        .and_then(serde_json::Value::as_object_mut)
                    {
                        properties.remove("project_id");
                        properties.remove("workspace_path");
                    }
                }
                _ => {}
            }
        }
    }

    let shell_pair = ["exec_command", "write_stdin"];
    let owned_shell = |name: &str| {
        tools
            .exact_tool_owner(name)
            .is_some_and(|owner| owner.local_tool_is_native_builtin(name))
    };
    let has_owned_shell = shell_pair.into_iter().any(owned_shell);
    // Headless lifetimes and receipt pairs belong to the live invocation.
    // Leave the shared registry and ordinary context projections untouched.
    if let Some(scope) = ExecCommandScope::current().filter(|_| has_owned_shell) {
        for schema in &mut tool_schemas {
            let name = schema.function.name.as_str();
            if !shell_pair.contains(&name) || !owned_shell(name) {
                continue;
            }
            let Some(properties) = schema
                .function
                .parameters
                .get_mut("properties")
                .and_then(serde_json::Value::as_object_mut)
            else {
                continue;
            };
            if name == "exec_command" {
                schema.function.description.push_str(" Keep the command_id and session_id from each result together for write_stdin.");
                let mut prediction = serde_json::json!({
                    "type":"object",
                    "description":"Predict two distinct values of one field before observing it (count=12 vs count=18). In mixed logs emit exactly one line BAMBOO_OBSERVATION count=<actual> or BAMBOO_OBSERVATION followed by flat JSON. Use measured integers or booleans. Plain single lines also work. Omit after a decision unless testing a new premise.",
                    "properties":{
                        "claim":{"type":"string","description":"Material premise under test, one line up to 256 bytes. No secrets."},
                        "source":{"type":"string","enum":["original","specification","independent_control","candidate","unknown"]},
                        "expected":{"type":"string"},"alternative":{"type":"string"}
                    },
                    "required":["expected","alternative"],"additionalProperties":false
                });
                let tracked = scope.tracks_candidates(&session.id);
                if tracked {
                    prediction["properties"]["candidate_id"] = serde_json::json!({
                        "type":"integer","minimum":1,
                        "description":"For a read-only independent Host check on an existing candidate ID, predict host_bytes, host_lines, host_json_items (integers) or host_nonblank (boolean). Use an independent source and claim. The Host measures the unchanged snapshot, ignores stdout and never runs extra code."
                    });
                }
                // Keep the root's wire contract stable across decisions. The
                // host validates the extra requirements of a pending choice.
                let assumption = if scope.can_review(&session.id) {
                    serde_json::json!({
                        "type":"object",
                        "anyOf":[prediction,{
                            "type":"object","additionalProperties":false,
                            "description":"Only when asked for a Host verification decision, once. Omit on other calls.",
                            "properties":{"defer":{"type":"string","enum":["settled","not_applicable","no_safe_probe"]}},
                            "required":["defer"]
                        }]
                    })
                } else {
                    prediction
                };
                properties.insert("assumption".into(), assumption);
                if tracked {
                    for (key, schema) in ExecCommandScope::execution_fields() {
                        properties.insert(key.into(), schema);
                    }
                    properties.insert("acceptance".into(),serde_json::json!({
                        "type":"object",
                        "description":"Predeclare cases for an existing output. Prefer candidate_id for Host reads of JSON. Otherwise run a separate read-only command printing one BAMBOO_ACCEPTANCE line with the actual flat JSON object. Keep suite, command and cases stable. No prediction together.",
                        "properties":{
                            "suite":{"type":"string","description":"Stable test identifier, 1..64 ASCII letters, digits, dot, dash or underscore."},
                            "source":{"type":"string","enum":["original","specification","independent_control"]},
                            "candidate_id":{"type":"integer","minimum":1,"description":"Current JSON candidate ID. Use cmd ':' and expected as JSON text mapping JSON Pointers to integer or boolean predictions, e.g. {\"/rows/0/size\":4}. Host reads checkpoint bytes independently of stdout. Expected values are declared."},
                            "expected":{"type":"string","description":"Without candidate_id use flat JSON text or key=value lines. Up to 32 named integer or boolean cases. Keep expected values out of the command. For comparison only, original allows @observation:<command_id> from a declared_input reference. With candidate_id use @observation:<command_id>#/field to compare a frozen observation to a JSON Pointer. Source labels never prove independence."}
                        },
                        "required":["suite","source","expected"],"additionalProperties":false
                    }));
                }
                properties.insert("service".into(), serde_json::json!({
                    "type": "boolean",
                    "description": "Only for a requested service that should outlive success. Unfinished checks stop at prompt completion. Cancellation and host limits still apply."
                }));
            } else {
                properties.insert("command_id".into(), serde_json::json!({
                    "type": "integer",
                    "description": "Copy from the same exec_command result as session_id. Required with multiple outstanding commands. Send Ctrl-C to that pair to stop only that command group."
                }));
            }
        }
    }

    let mut by_execution_name = std::collections::BTreeMap::<String, ClassifiedToolSchema>::new();
    for entry in tool_schemas
        .into_iter()
        .filter_map(ClassifiedToolSchema::new)
    {
        let key = entry.execution_name().to_string();
        match by_execution_name.entry(key) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(entry);
            }
            std::collections::btree_map::Entry::Occupied(_) => {}
        }
    }
    let disabled_execution_names = disabled_tools
        .iter()
        .filter_map(|reference| {
            if bamboo_domain::independent_root_spawn_reference(reference) {
                bamboo_domain::resolve_session_tool_reference(
                    session.session_version,
                    reference,
                    |name| by_execution_name.contains_key(name),
                )
            } else {
                resolve_disabled_tool_reference_name(reference, |name| {
                    by_execution_name.contains_key(name)
                })
                .or_else(|| {
                    if has_owned_shell {
                        return bamboo_domain::tool_names::retired_default_shell_policy_name(
                            reference,
                        );
                    }
                    None
                })
            }
        })
        .flat_map(|name| {
            let replacements = bamboo_domain::legacy_shell_replacements(&name).map(str::to_owned);
            std::iter::once(name).chain(replacements)
        })
        .collect::<std::collections::BTreeSet<_>>();
    // An owned command can yield a handle, so its native continuation must
    // remain available even after an upstream profile filters the catalog.
    if has_owned_shell
        && shell_pair.into_iter().any(|name| {
            !by_execution_name.contains_key(name)
                || !owned_shell(name)
                || disabled_execution_names.contains(name)
                || !session.allows_model_tool_execution(name)
        })
    {
        for name in shell_pair {
            if owned_shell(name) {
                by_execution_name.remove(name);
            }
        }
    }
    by_execution_name.retain(|name, _| !disabled_execution_names.contains(name));
    retain_legacy_plan_exit(session, &mut by_execution_name);
    // Root and Child models delegate through the logical SubAgent facade. Keep the
    // physical broker/deployment tools registered for existing direct callers,
    // but omit their schemas (including namespaced aliases) from every Root/Child
    // model catalog and capability-discovery projection.
    if matches!(session.kind, SessionKind::Root | SessionKind::Child) {
        by_execution_name
            .retain(|_, entry| !PHYSICAL_SUBAGENT_TOOLS.contains(&entry.alias_fallback_name()));
    }
    // Apply the durable Root authority to exact registered execution names.
    // This catalog feeds both provider schemas and capability discovery, so
    // aliases and custom registrations cannot reintroduce a denied tool.
    by_execution_name.retain(|name, _| session.allows_model_tool_execution(name));
    // An old Session hint cannot restore a transferred or archived board.
    // Keep the Manager's role ceiling even when its binding cannot be verified.
    if config.capability_observations.manager_scope.is_none() {
        by_execution_name.remove("project_manager_work");
    }
    // The Host control port always requires an executing Supervisor, even for
    // scope and directory. A finite spawn permit is a separate capability.
    if session.supervisor_incarnation_id().is_none()
        && tools
            .tool_instance_for_exact("session_control")
            .is_some_and(|tool| tool.requires_executing_supervisor())
    {
        by_execution_name.remove("session_control");
    }

    if bamboo_tools::tools::exec_command::evaluation::enabled() {
        use bamboo_tools::tools::exec_command::evaluation;
        by_execution_name.retain(|name, _| {
            evaluation::permits(tools, name)
                && (name != "session_history_current" || evaluation::admits_history(session))
        });
    }

    let mut catalog = by_execution_name.into_values().collect::<Vec<_>>();
    catalog.sort_by(|left, right| {
        left.schema()
            .function
            .name
            .cmp(&right.schema().function.name)
    });

    catalog
}

pub(super) fn offers_session_control_action(schema: &ToolSchema, name: &str) -> bool {
    schema.function.name == "session_control"
        && schema.function.parameters["oneOf"]
            .as_array()
            .is_some_and(|actions| {
                actions
                    .iter()
                    .any(|action| action["properties"]["action"]["const"] == name)
            })
}

/// Recognize the dedicated placement route in the filtered model catalog.
pub(crate) fn offers_standalone_supervisor_spawn(
    session: &Session,
    schemas: &[ToolSchema],
) -> bool {
    session.supervisor_incarnation_id().is_some()
        && schemas.iter().any(|schema| {
            schema.function.name == "spawn_session"
                && schema.function.parameters["properties"]
                    .as_object()
                    .is_some_and(|properties| {
                        properties.contains_key("operation_id")
                            && !properties.contains_key("project_id")
                            && !properties.contains_key("workspace_path")
                    })
        })
}

#[cfg(test)]
mod live_disabled_tests {
    use super::*;
    use bamboo_agent_core::tools::{
        FunctionSchema, ToolCall, ToolError, ToolExecutionContext, ToolResult,
    };
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    fn schema(name: &str) -> ToolSchema {
        ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: name.into(),
                description: String::new(),
                parameters: serde_json::json!({ "type": "object" }),
            },
        }
    }

    fn plan_catalog() -> std::collections::BTreeMap<String, ClassifiedToolSchema> {
        ["ExitPlanMode", "Read"]
            .into_iter()
            .map(schema)
            .filter_map(ClassifiedToolSchema::new)
            .map(|entry| (entry.execution_name().to_string(), entry))
            .collect()
    }

    #[test]
    fn legacy_plan_exit_is_hidden_in_inactive_sessions() {
        let session = Session::new("s", "m");
        let mut catalog = plan_catalog();

        retain_legacy_plan_exit(&session, &mut catalog);

        assert_eq!(
            catalog.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["Read"]
        );
    }

    #[test]
    fn legacy_plan_exit_is_available_in_active_sessions() {
        let mut session = Session::new("s", "m");
        let runtime = session
            .agent_runtime_state
            .get_or_insert_with(bamboo_domain::AgentRuntimeState::default);
        runtime.plan_mode = Some(bamboo_domain::PlanModeState {
            entered_at: chrono::Utc::now(),
            pre_permission_mode: "default".to_string(),
            plan_file_path: None,
            status: bamboo_domain::PlanModeStatus::Exploring,
        });
        let mut catalog = plan_catalog();

        retain_legacy_plan_exit(&session, &mut catalog);

        assert_eq!(
            catalog.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["ExitPlanMode", "Read"]
        );
    }

    struct TwoTools;
    #[async_trait::async_trait]
    impl ToolExecutor for TwoTools {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!("not invoked in this test")
        }
        async fn execute_with_context(
            &self,
            call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            self.execute(call).await
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            [
                "alpha_tool",
                "beta_tool",
                "load_skill",
                "Bash",
                "BashOutput",
                "exec_command",
                "write_stdin",
                "vendor::Bash",
            ]
            .into_iter()
            .map(schema)
            .collect()
        }
    }

    fn offered(
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        session: &Session,
        name: &str,
    ) -> bool {
        resolve_available_tool_schemas_for_session(config, tools, session)
            .iter()
            .any(|s| s.function.name == name)
    }

    #[test]
    fn sdk_command_builder_exposes_native_pair_only_with_native_continuation() {
        use bamboo_agent_core::tools::{Tool, ToolCtx, ToolOutcome};

        struct CustomContinuation;

        #[async_trait::async_trait]
        impl Tool for CustomContinuation {
            fn name(&self) -> &str {
                "write_stdin"
            }

            fn description(&self) -> &str {
                "Custom continuation"
            }

            fn parameters_schema(&self) -> serde_json::Value {
                serde_json::json!({ "type": "object" })
            }

            async fn invoke(
                &self,
                _: serde_json::Value,
                _: ToolCtx,
            ) -> Result<ToolOutcome, ToolError> {
                unreachable!("catalog projection only")
            }
        }

        let tools = bamboo_tools::BuiltinToolExecutorBuilder::new()
            .with_command_tool("exec_command")
            .unwrap()
            .with_command_tool("write_stdin")
            .unwrap()
            .build();
        let session = Session::new("sdk-shell-pair", "model");
        let config = AgentLoopConfig::default();

        assert!(offered(&config, &tools, &session, "exec_command"));
        assert!(offered(&config, &tools, &session, "write_stdin"));

        assert!(tools.registry().unregister("write_stdin"));
        tools.register_tool(CustomContinuation).unwrap();
        let schemas = resolve_available_tool_schemas_for_session(&config, &tools, &session);
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].function.name, "write_stdin");
        assert_eq!(schemas[0].function.description, "Custom continuation");
    }

    #[test]
    fn live_disabled_resolver_filters_tools_on_the_next_round() {
        // A resolver whose disabled set flips mid-run: round 1 nothing disabled,
        // round 2 "beta_tool" disabled — mirrors a user disabling a tool mid-run.
        let disabled = Arc::new(AtomicBool::new(false));
        let d = disabled.clone();
        let config = AgentLoopConfig {
            disabled_filter_resolver: Some(Arc::new(move || {
                let tools = if d.load(Ordering::SeqCst) {
                    BTreeSet::from(["beta_tool".to_string()])
                } else {
                    BTreeSet::new()
                };
                (tools, BTreeSet::new())
            })),
            ..Default::default()
        };
        let session = Session::new("s", "m");
        let tools = TwoTools;

        // Round 1: nothing disabled -> beta_tool is offered.
        assert!(offered(&config, &tools, &session, "beta_tool"));

        // Disable beta_tool mid-run (NO new execution).
        disabled.store(true, Ordering::SeqCst);

        // Round 2 (same run): the live disable took effect -> beta_tool gone,
        // alpha_tool still offered. Re-enable would restore it (list rebuilt fresh).
        assert!(!offered(&config, &tools, &session, "beta_tool"));
        assert!(offered(&config, &tools, &session, "alpha_tool"));
    }

    #[test]
    fn legacy_disabled_shell_names_filter_replacements_without_foreign_suffix_fallback() {
        let tools = TwoTools;
        let session = Session::new("shell-policy", "m");
        let mut config = AgentLoopConfig::default();
        let present = |config: &AgentLoopConfig, name: &str| {
            resolve_classified_tool_catalog_for_session(config, &tools, &session)
                .iter()
                .any(|entry| entry.execution_name() == name)
        };
        config.disabled_tools = BTreeSet::from(["Bash".into(), "BashOutput".into()]);
        assert!(!present(&config, "exec_command"));
        assert!(!present(&config, "write_stdin"));

        config.disabled_tools = BTreeSet::from(["vendor::Bash".into()]);
        assert!(present(&config, "exec_command"));
        assert!(present(&config, "write_stdin"));
    }

    struct CanonicalShellTools;
    #[async_trait::async_trait]
    impl ToolExecutor for CanonicalShellTools {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!("catalog projection only")
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            ["exec_command", "write_stdin", "vendor::Bash"]
                .into_iter()
                .map(schema)
                .collect()
        }
    }

    #[test]
    fn exact_legacy_denials_constrain_a_canonical_only_catalog() {
        let tools = CanonicalShellTools;
        let session = Session::new("canonical-shell-policy", "m");
        for (denied, exec_allowed, stdin_allowed, foreign_allowed) in [
            ("Bash", false, true, true),
            ("BashInput", true, false, true),
            ("BashOutput", true, false, true),
            ("KillShell", true, false, true),
            ("vendor::Bash", true, true, false),
            ("default::Bash", true, true, true),
            ("unregistered::Bash", true, true, true),
        ] {
            let config = AgentLoopConfig {
                disabled_tools: BTreeSet::from([denied.to_owned()]),
                ..Default::default()
            };
            let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
            let present = |name| catalog.iter().any(|entry| entry.execution_name() == name);
            assert_eq!(present("exec_command"), exec_allowed, "{denied}");
            assert_eq!(present("write_stdin"), stdin_allowed, "{denied}");
            assert_eq!(present("vendor::Bash"), foreign_allowed, "{denied}");
        }
    }

    struct PositiveShellCatalog(&'static [&'static str]);

    struct PrefilteredNativeShell {
        tools: bamboo_tools::BuiltinToolExecutor,
        hidden: &'static str,
    }

    #[async_trait::async_trait]
    impl ToolExecutor for PrefilteredNativeShell {
        async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!("catalog projection only")
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            let mut schemas = self.tools.list_tools();
            schemas.retain(|schema| schema.function.name != self.hidden);
            schemas.push(schema("vendor::exec_command"));
            schemas
        }

        fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
            (name != self.hidden)
                .then(|| self.tools.exact_tool_owner(name))
                .flatten()
        }
    }

    #[test]
    fn owned_shell_requires_both_native_tools_after_upstream_profile_filtering() {
        let config = AgentLoopConfig::default();
        let root = Session::new("shell-profile-root", "model");
        let child = Session::new_child_of("shell-profile-child", &root, "model", "worker");
        for hidden in ["exec_command", "write_stdin"] {
            let tools = PrefilteredNativeShell {
                tools: bamboo_tools::BuiltinToolExecutor::new(),
                hidden,
            };
            for session in [&root, &child] {
                let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, session);
                let present = |name| catalog.iter().any(|entry| entry.execution_name() == name);
                assert!(!present("exec_command"), "{hidden}");
                assert!(!present("write_stdin"), "{hidden}");
                assert!(present("Read"));
                assert!(present("vendor::exec_command"));
            }
        }
        let tools = bamboo_tools::BuiltinToolExecutor::new();
        assert!(offered(&config, &tools, &root, "exec_command"));
        assert!(offered(&config, &tools, &root, "write_stdin"));
    }

    #[async_trait::async_trait]
    impl ToolExecutor for PositiveShellCatalog {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!("catalog projection only")
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            self.0.iter().map(|name| schema(name)).collect()
        }
    }

    fn shell_policy_catalog(
        tools: &dyn ToolExecutor,
        denied: &str,
    ) -> (BTreeSet<String>, EffectiveCallableSet) {
        let config = AgentLoopConfig {
            disabled_tools: BTreeSet::from([denied.to_owned()]),
            ..Default::default()
        };
        let session = Session::new("positive-shell-policy", "m");
        let catalog = resolve_classified_tool_catalog_for_session(&config, tools, &session);
        let callable = EffectiveCallableSet::from_catalog(
            &catalog,
            CapabilityLoadingMode::LegacyFullCatalog,
            std::iter::empty::<&str>(),
        );
        let names = catalog
            .iter()
            .map(|entry| entry.execution_name().to_owned())
            .collect();
        (names, callable)
    }

    #[test]
    fn retired_file_denials_constrain_the_canonical_catalog() {
        let tools = PositiveShellCatalog(&["Read", "GetFileInfo", "Workspace"]);
        let session = Session::new("file-denial", "m");
        for (reference, target) in [
            ("FileExists", "GetFileInfo"),
            ("default::fileExists", "GetFileInfo"),
            ("DEFAULT::fileExists", "GetFileInfo"),
            ("GetCurrentDir", "Workspace"),
            ("default::get_current_dir", "Workspace"),
            ("set_workspace", "Workspace"),
            ("Default::set_workspace", "Workspace"),
        ] {
            let config = AgentLoopConfig {
                disabled_tools: BTreeSet::from([reference.to_owned()]),
                ..Default::default()
            };
            let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
            assert!(
                catalog.iter().all(|entry| entry.execution_name() != target),
                "{reference}"
            );
            assert!(catalog.iter().any(|entry| entry.execution_name() == "Read"));
        }
    }

    #[test]
    fn supported_unqualified_legacy_alias_denials_constrain_pair_only_catalog_and_admission() {
        let tools = PositiveShellCatalog(&["exec_command", "write_stdin", "Read"]);
        for (denied, legacy, replacement) in [
            ("bash", "Bash", "exec_command"),
            ("bAsH", "Bash", "exec_command"),
            ("execute_command", "Bash", "exec_command"),
            ("bashinput", "BashInput", "write_stdin"),
            ("bAsHiNpUt", "BashInput", "write_stdin"),
            ("bashoutput", "BashOutput", "write_stdin"),
            ("bAsHoUtPuT", "BashOutput", "write_stdin"),
            ("killshell", "KillShell", "write_stdin"),
            ("kIlLsHeLl", "KillShell", "write_stdin"),
        ] {
            // These references are already accepted by the shared resolver;
            // compatibility must not invent an additional alias vocabulary.
            assert_eq!(
                bamboo_domain::resolve_disabled_tool_reference_name(denied, |name| name == legacy),
                Some(legacy.to_owned()),
                "unsupported test reference {denied}",
            );
            let (names, callable) = shell_policy_catalog(&tools, denied);
            assert!(!names.contains(replacement), "{denied}: {names:?}");
            assert!(
                callable.resolve_callable_reference(replacement).is_none(),
                "{denied} left {replacement} callable",
            );
            let other = if replacement == "exec_command" {
                "write_stdin"
            } else {
                "exec_command"
            };
            assert!(names.contains(other), "{denied} also disabled {other}");
            assert!(names.contains("Read"));
        }
    }

    #[test]
    fn missing_qualified_legacy_references_do_not_disable_pair_only_catalog_by_suffix() {
        let tools = PositiveShellCatalog(&["exec_command", "write_stdin", "Read"]);
        for denied in [
            "vendor::Bash",
            "vendor::bash",
            "vendor::execute_command",
            "default::Bash",
            "default::bashoutput",
            "vendor::KillShell",
            "EXECUTE_COMMAND",
        ] {
            let (names, _) = shell_policy_catalog(&tools, denied);
            for name in ["exec_command", "write_stdin", "Read"] {
                assert!(names.contains(name), "{denied} disabled {name}");
            }
        }
    }

    #[test]
    fn exact_custom_legacy_spellings_win_over_disabled_alias_fallback() {
        let tools = PositiveShellCatalog(&[
            "exec_command",
            "write_stdin",
            "Read",
            "bash",
            "execute_command",
            "vendor::Bash",
            "default::Bash",
            "default::execute_command",
        ]);
        for denied in [
            "bash",
            "execute_command",
            "vendor::Bash",
            "default::Bash",
            "default::execute_command",
        ] {
            let (names, _) = shell_policy_catalog(&tools, denied);
            assert!(
                !names.contains(denied),
                "exact denial was ignored: {denied}"
            );
            for name in ["exec_command", "write_stdin", "Read"] {
                assert!(names.contains(name), "{denied} disabled {name}");
            }
        }
    }

    #[test]
    fn explicit_degraded_activation_hides_load_skill_after_one_attempt() {
        let config = AgentLoopConfig::default();
        let tools = TwoTools;
        let mut session = Session::new("degraded", "m");
        session.metadata.insert(
            SKILL_RUNTIME_SELECTION_SOURCE_KEY.to_string(),
            "explicit".to_string(),
        );
        session.metadata.insert(
            SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY.to_string(),
            r#"["review"]"#.to_string(),
        );

        assert!(offered(&config, &tools, &session, "load_skill"));
        session.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_ACTIVATION_ERROR_KEY.to_string(),
            r#"{"code":"provider_failed"}"#.to_string(),
        );
        assert!(!offered(&config, &tools, &session, "load_skill"));
        assert!(!super::super::skill_context::explicit_activation_pending(
            &session
        ));
    }
    struct VersionedCatalog {
        root_installed: bool,
    }
    #[async_trait::async_trait]
    impl ToolExecutor for VersionedCatalog {
        async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!()
        }
        fn for_session(&self, _session: &Session) -> Option<Arc<dyn ToolExecutor>> {
            Some(Arc::new(Self {
                root_installed: self.root_installed,
            }))
        }
        fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
            self.owns_exact_tool(name)
                .then_some(self as &dyn ToolExecutor)
        }
        fn local_execution_contract(&self, name: &str) -> Option<&'static str> {
            (self.root_installed && name == "spawn_session")
                .then_some(bamboo_agent_core::tools::FRAMEWORK_ROOT_SPAWN_CONTRACT_V1)
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            let mut names = vec!["SubAgent", "session_control", "work_dispatch"];
            if self.root_installed {
                names.push("spawn_session");
            }
            names
                .into_iter()
                .map(|name| {
                    let mut s = schema(name);
                    s.function.description = format!("actual {name} owner contract");
                    s
                })
                .collect()
        }
    }

    #[test]
    fn fresh_spawn_catalog_does_not_promote_opaque_or_custom_canonical_names() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        struct Unproven(bool);
        #[async_trait::async_trait]
        impl ToolExecutor for Unproven {
            async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
                unreachable!()
            }
            fn list_tools(&self) -> Vec<ToolSchema> {
                vec![schema("spawn_session")]
            }
            fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
                (self.0 && name == "spawn_session").then_some(self as &dyn ToolExecutor)
            }
        }
        for version in [None, Some(1), Some(2)] {
            for concrete in [false, true] {
                let mut session = Session::new("unproven-root-name", "model");
                session.session_version = version;
                assert!(!offered(
                    &AgentLoopConfig::default(),
                    &Unproven(concrete),
                    &session,
                    "spawn_session"
                ));
            }
            for ultra in [false, true] {
                for supervisor in [false, true] {
                    let mut session = Session::new(
                        if supervisor {
                            DEFAULT_SUPERVISOR_SESSION_ID
                        } else {
                            "contract-only-root-name"
                        },
                        "model",
                    );
                    session.session_version = version;
                    session.set_root_orchestration_only(ultra).unwrap();
                    if supervisor {
                        session.authority_identity = SessionAuthorityIdentity::Supervisor {
                            incarnation_id: uuid::Uuid::new_v4(),
                        };
                    }
                    assert!(!offered(
                        &AgentLoopConfig::default(),
                        &VersionedCatalog {
                            root_installed: true
                        },
                        &session,
                        "spawn_session"
                    ));
                }
            }
        }
    }

    #[test]
    fn coordination_catalog_uses_only_the_current_concrete_host_schema() {
        let session = Session::new("standard-coordination", "model");
        let tools = crate::session_app::approval_replay::framework_fixture::FixtureTools::new(&[
            "Read",
            SESSION_COORDINATION_TOOL_NAME,
        ]);
        let config = AgentLoopConfig {
            additional_tool_schemas: vec![schema(SESSION_COORDINATION_TOOL_NAME)],
            ..Default::default()
        };
        let expected = tools
            .framework_session_tool_for_exact(SESSION_COORDINATION_TOOL_NAME)
            .unwrap()
            .schema();
        let schemas = resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &session);
        let coordination: Vec<_> = schemas
            .iter()
            .filter(|schema| schema.function.name == SESSION_COORDINATION_TOOL_NAME)
            .collect();
        assert_eq!(coordination.len(), 1);
        assert_eq!(
            coordination[0].function.description,
            expected.function.description
        );
        tools.proofs_enabled.store(false, Ordering::SeqCst);
        assert!(!offered(
            &config,
            tools.as_ref(),
            &session,
            SESSION_COORDINATION_TOOL_NAME
        ));
        assert!(offered(&config, tools.as_ref(), &session, "Read"));
    }

    #[test]
    fn fresh_spawn_catalog_keeps_root_schema_separate_and_native_disabled_exact() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let tools = crate::session_app::approval_replay::framework_fixture::FixtureTools::new(&[
            "SubAgent",
            "session_control",
            "work_dispatch",
            "spawn_session",
        ]);
        let expected = tools
            .framework_session_tool_for_exact("spawn_session")
            .expect("actual fixture Host instance")
            .schema();
        for version in [None, Some(1), Some(2)] {
            for ultra in [false, true] {
                for supervisor in [false, true] {
                    let mut session = Session::new(
                        if supervisor {
                            DEFAULT_SUPERVISOR_SESSION_ID
                        } else {
                            "ordinary"
                        },
                        "model",
                    );
                    session.session_version = version;
                    session.set_root_orchestration_only(ultra).unwrap();
                    if supervisor {
                        session.authority_identity = SessionAuthorityIdentity::Supervisor {
                            incarnation_id: uuid::Uuid::new_v4(),
                        };
                    }
                    let config = AgentLoopConfig::default();
                    let schemas = resolve_available_tool_schemas_for_session(
                        &config,
                        tools.as_ref(),
                        &session,
                    );
                    let root = schemas.iter().find(|s| s.function.name == "spawn_session");
                    assert!(root.is_some());
                    if let Some(root) = root {
                        let description = &root.function.description;
                        if supervisor {
                            assert_eq!(
                                description,
                                bamboo_orchestration::managed_session::SUPERVISOR_STANDALONE_SPAWN_GUIDANCE,
                            );
                            let properties =
                                root.function.parameters["properties"].as_object().unwrap();
                            assert!(!properties.contains_key("project_id"));
                            assert!(!properties.contains_key("workspace_path"));
                            assert!(properties.contains_key("operation_id"));
                            assert_eq!(
                                root.function.parameters["required"],
                                expected.function.parameters["required"]
                            );
                        } else {
                            assert_eq!(*description, expected.function.description);
                            assert_eq!(root.function.parameters, expected.function.parameters);
                        }
                    }
                    if supervisor {
                        let without_control = AgentLoopConfig {
                            disabled_tools: BTreeSet::from(["session_control".into()]),
                            ..Default::default()
                        };
                        let schemas = resolve_available_tool_schemas_for_session(
                            &without_control,
                            tools.as_ref(),
                            &session,
                        );
                        let spawn = schemas
                            .iter()
                            .find(|schema| schema.function.name == "spawn_session")
                            .unwrap();
                        assert_eq!(spawn.function.parameters, expected.function.parameters);

                        let without_bash = AgentLoopConfig {
                            disabled_tools: BTreeSet::from(["Bash".into()]),
                            ..Default::default()
                        };
                        let schemas = resolve_available_tool_schemas_for_session(
                            &without_bash,
                            tools.as_ref(),
                            &session,
                        );
                        assert!(offers_standalone_supervisor_spawn(&session, &schemas));
                    }
                    for reference in ["spawn_session", "spawnSession", "default::spawn_session"] {
                        let config = AgentLoopConfig {
                            disabled_tools: BTreeSet::from([reference.to_owned()]),
                            ..Default::default()
                        };
                        let schemas = resolve_available_tool_schemas_for_session(
                            &config,
                            tools.as_ref(),
                            &session,
                        );
                        assert!(schemas.iter().all(|s| s.function.name != "spawn_session"));
                        assert!(schemas.iter().any(|s| s.function.name == "SubAgent"));
                    }
                }
            }
        }
        let session = Session::new("no-root-port", "model");
        let mut config = AgentLoopConfig::default();
        config.additional_tool_schemas.push(schema("spawn_session"));
        assert!(!offered(
            &config,
            &VersionedCatalog {
                root_installed: false
            },
            &session,
            "spawn_session"
        ));
    }
}
