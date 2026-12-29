//! Simplified while(tool_call) pipeline for the agent loop.
//!
//! Replaces the round-based state machine with a flat loop:
//!   loop { call LLM -> if no tool calls break -> execute tools -> repeat }
//!
//! "Round" is kept only as a counter for metrics compatibility.

use super::team_check::TeamCheck;
use bamboo_domain::future::boxed_for_debug;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::guardian_state::{
    ensure_guardian_state, guardian_read_only_disabled_tools, write_guardian_config,
    write_guardian_state, GuardianPhase, GUARDIAN_REVIEW_RUBRIC,
};
use crate::runtime::runner::loop_execution::startup::{
    resolve_auxiliary_models, InFlightTaskEvaluation, LoopRunState, QueuedEvaluation,
};
use crate::runtime::runner::observation::{Observation, ObservationReceipt};
use crate::runtime::runner::round_lifecycle::{
    fallback_tool_is_resident, uses_sticky_fallback, AcceptanceStage, RoundRecoveryPolicy,
    RoundToolDispatch, TaskSplitPrompt, LLM_RETRY_BASE_DELAY_MS,
};
use crate::runtime::runner::session_setup::tool_schemas::resolve_available_tool_schemas_for_session;
#[cfg(test)]
use crate::runtime::runner::session_setup::tool_schemas::resolve_tool_schemas_for_round;
use crate::runtime::stream::handler::{StreamHandlingOutput, VisibleMessageIdentity};
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::{ToolExecutionSessionFlags, ToolExecutor};
use bamboo_agent_core::{AgentError, AgentEvent, Message, Role, Session};
use bamboo_domain::session::runtime_state::{
    AgentRuntimeState, AgentStatusState, ChildWaitPolicy, RoundRuntimeState, SuspensionState,
    WaitingForBashState, WaitingForChildrenState,
};
#[cfg(test)]
use bamboo_domain::ProviderTranscriptAuthor;
use bamboo_domain::{
    AgentHookPoint, CapabilityInvocationTarget, CapabilityLoadingClass, CapabilityLoadingMode,
    CapabilityMatch, CapabilitySource, ClassifiedToolSchema, DiscoverCapabilitiesRequest,
    EffectiveCallableSet, HookPayload, HookResult, ProviderFamily, ProviderProtocol,
    ProviderTranscriptItem, ProviderTranscriptItemKind, ProviderTranscriptOrigin,
    RootFinalMessageCandidate, RootFinalMessageReference, SessionCallerReference, TokenUsage,
    STICKY_DISCOVERY_RUNTIME_KIND, STICKY_DISCOVERY_RUNTIME_VERSION,
};
use bamboo_llm::LLMProvider;
use bamboo_metrics::{
    MetricsCollector, RoundStatus as MetricsRoundStatus, SessionStatus as MetricsSessionStatus,
    TokenUsage as MetricsTokenUsage,
};

use super::super::to_event_token_usage;
use super::delivery_reply::{opening_has_human_input, DeliveryReplies};
use super::gold::{
    apply_completed_gold_evaluation, evaluate_gold_terminal, poll_completed_gold_evaluation,
    select_gold_evaluation_provider, spawn_gold_evaluation_if_needed,
    start_queued_gold_evaluation_if_idle, GoldTerminalDecision,
};
use super::output_limit_split::{SplitRecovery, Stage as SplitStage};
use crate::runtime::runner::state_bridge;
use crate::runtime::runner::tool_execution::discovery_tool_fingerprint;

const MAX_LLM_TURN_ATTEMPTS: usize = 3;
const STICKY_DISCOVERY_RESULT_START: &str = "<loaded_tools>";
const STICKY_DISCOVERY_RESULT_END: &str = "</loaded_tools>";

#[cfg(test)]
const TEST_POST_LLM_RETRY_FAILURES_KEY: &str = "test.pipeline.post_llm_retry_failures";

#[cfg(test)]
fn take_test_post_llm_retry_failure(session: &mut Session) -> Option<AgentError> {
    let remaining = session
        .metadata
        .get(TEST_POST_LLM_RETRY_FAILURES_KEY)?
        .parse::<usize>()
        .ok()?;
    if remaining == 0 {
        return None;
    }
    if remaining == 1 {
        session.metadata.remove(TEST_POST_LLM_RETRY_FAILURES_KEY);
    } else {
        session.metadata.insert(
            TEST_POST_LLM_RETRY_FAILURES_KEY.to_string(),
            (remaining - 1).to_string(),
        );
    }
    Some(AgentError::LLM(
        "transient test-injected post-LLM handler failure".to_string(),
    ))
}

pub(in crate::runtime::runner) fn effective_callable_set_for_round(
    session: &Session,
    tool_schemas: &[bamboo_agent_core::tools::ToolSchema],
    capability_loading_mode: CapabilityLoadingMode,
) -> EffectiveCallableSet {
    effective_callable_set_with_response(session, tool_schemas, capability_loading_mode, None)
}

fn effective_callable_set_with_response(
    session: &Session,
    tool_schemas: &[bamboo_agent_core::tools::ToolSchema],
    capability_loading_mode: CapabilityLoadingMode,
    hosted_response: Option<(&str, &[bamboo_agent_core::tools::ToolSchema])>,
) -> EffectiveCallableSet {
    let catalog = tool_schemas
        .iter()
        .filter_map(|schema| {
            bamboo_domain::ClassifiedToolIdentity::from_schema_name(&schema.function.name)
        })
        .filter(|entry| session.allows_model_tool_execution(entry.execution_name()))
        .collect::<Vec<_>>();
    if capability_loading_mode == CapabilityLoadingMode::LegacyFullCatalog {
        return EffectiveCallableSet::from_identities(
            &catalog,
            capability_loading_mode,
            std::iter::empty::<&str>(),
        );
    }

    let mut loaded_names = if uses_sticky_fallback(capability_loading_mode) {
        validated_sticky_fallback_loaded_tool_names(session, tool_schemas)
    } else {
        let transcript = &session.provider_transcript;
        let family = transcript.active_family();
        let protocol = transcript.active_protocol();
        let groups = match (
            family,
            protocol,
            transcript.active_provider_boundary_sha256(),
        ) {
            (Some(family), Some(protocol), Some(boundary)) => {
                transcript.replayable_groups(family, protocol, boundary)
            }
            _ => Vec::new(),
        };
        match (family, protocol) {
            (
                Some(ProviderFamily::Anthropic),
                Some(ProviderProtocol::AnthropicMessages2023_06_01),
            ) => bamboo_llm::providers::anthropic::validated_anthropic_loaded_tool_names(
                groups.iter().copied(),
                tool_schemas,
            ),
            (Some(ProviderFamily::OpenAi), Some(ProviderProtocol::OpenAiResponsesV1)) => {
                let mut names = bamboo_domain::current_openai_client_tool_names(
                    groups.iter().copied(),
                    tool_schemas,
                    bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json,
                );
                if let (Some((anchor, offered)), Some(group)) = (hosted_response, groups.last()) {
                    if group.anchor_message_id() == anchor {
                        names.extend(hosted_response_names(group, offered, tool_schemas));
                    }
                }
                names
            }
            _ => Vec::new(),
        }
    };
    // Native and fallback history store exact wire identities. A stale name
    // must not load an unrelated registration through alias resolution.
    loaded_names.retain(|name| catalog.iter().any(|entry| entry.execution_name() == name));
    let mode = if uses_sticky_fallback(capability_loading_mode) {
        loaded_names.extend(
            catalog
                .iter()
                .map(bamboo_domain::ClassifiedToolIdentity::execution_name)
                .filter(|name| fallback_tool_is_resident(session, name))
                .map(str::to_owned),
        );
        CapabilityLoadingMode::StickyFallback
    } else {
        capability_loading_mode
    };
    EffectiveCallableSet::from_identities(&catalog, mode, loaded_names.iter().map(String::as_str))
}

// Hosted search can accompany a function call in this response. Check the
// offered definitions against the live catalog before honoring its descriptors.
fn hosted_response_names(
    group: &bamboo_domain::ProviderTranscriptGroup,
    offered: &[bamboo_domain::ToolSchema],
    live: &[bamboo_domain::ToolSchema],
) -> Vec<String> {
    group
        .items()
        .iter()
        .filter(|item| {
            item.kind() == ProviderTranscriptItemKind::OpenAiToolSearchOutput
                && item.origin() == ProviderTranscriptOrigin::Provider
        })
        .flat_map(|item| item.payload()["tools"].as_array().into_iter().flatten())
        .filter(|tool| tool["type"] == "function")
        .filter_map(|tool| {
            let name = tool["name"].as_str()?;
            let original = offered.iter().find(|s| s.function.name == name)?;
            let current = live.iter().find(|s| s.function.name == name)?;
            (original.schema_type == current.schema_type
                && original.function.description == current.function.description
                && original.function.parameters == current.function.parameters)
                .then(|| name.to_string())
        })
        .collect()
}

fn openai_client_tool_search_requests(
    items: &[ProviderTranscriptItem],
) -> Result<Vec<(String, DiscoverCapabilitiesRequest)>, AgentError> {
    items
        .iter()
        .filter(|item| {
            item.family() == ProviderFamily::OpenAi
                && item.protocol() == ProviderProtocol::OpenAiResponsesV1
                && item.kind() == ProviderTranscriptItemKind::OpenAiToolSearchCall
                && item.payload()["execution"].as_str() == Some("client")
        })
        .map(|item| {
            let call_id = item.payload()["call_id"]
                .as_str()
                .expect("validated client tool_search_call has call_id")
                .to_string();
            let request = serde_json::from_value::<DiscoverCapabilitiesRequest>(
                item.payload()["arguments"].clone(),
            )
            .map_err(|error| {
                AgentError::LLM(format!(
                    "OpenAI client tool-search arguments are invalid: {error}"
                ))
            })?;
            Ok((call_id, request))
        })
        .collect()
}

fn capability_source_name(source: CapabilitySource) -> &'static str {
    match source {
        CapabilitySource::Builtin => "builtin",
        CapabilitySource::Server => "server",
        CapabilitySource::Mcp => "mcp",
        CapabilitySource::Custom => "custom",
        CapabilitySource::Project => "project",
        CapabilitySource::Workspace => "workspace",
        CapabilitySource::User => "user",
        CapabilitySource::Plugin => "plugin",
    }
}

/// Keep the real gateway definition while narrowing its catalog identity
/// argument to this bounded discovery result. Revision/source stay descriptive
/// metadata because `load_skill` has no revision argument and multiple workflow
/// IDs can legitimately carry different revisions.
fn scope_discovered_gateway_schema(
    entry: &ClassifiedToolSchema,
    matches: &[&CapabilityMatch],
) -> bamboo_agent_core::tools::ToolSchema {
    let mut schema = entry.schema().clone();
    let (catalog_kind, id_property) = match entry.execution_name() {
        "load_skill" => ("skill", "skill_id"),
        "workflow_run" => ("workflow", "workflow_id"),
        _ => return schema,
    };
    let mut ids = Vec::new();
    let mut workflow_revisions = Vec::new();
    let mut metadata = Vec::new();
    for matched in matches {
        let scoped = match &matched.invocation_target {
            CapabilityInvocationTarget::Skill {
                skill_id,
                source,
                revision,
                ..
            } if catalog_kind == "skill" => Some((skill_id, *source, *revision)),
            CapabilityInvocationTarget::Workflow {
                workflow_id,
                source,
                revision,
                ..
            } if catalog_kind == "workflow" => {
                if !workflow_revisions.contains(revision) {
                    workflow_revisions.push(*revision);
                }
                Some((workflow_id, *source, *revision))
            }
            _ => None,
        };
        let Some((id, source, revision)) = scoped else {
            continue;
        };
        if !ids.contains(id) {
            ids.push(id.clone());
        }
        let detail = format!(
            "{id} — {} — {} [revision={revision}, source={}]",
            matched.display_name,
            matched.summary,
            capability_source_name(source)
        );
        if !metadata.contains(&detail) {
            metadata.push(detail);
        }
    }
    if ids.is_empty() {
        return schema;
    }

    if !schema.function.parameters.is_object() {
        schema.function.parameters = serde_json::json!({"type": "object"});
    }
    let parameters = schema
        .function
        .parameters
        .as_object_mut()
        .expect("gateway parameters were normalized to an object");
    let properties = parameters
        .entry("properties")
        .or_insert_with(|| serde_json::json!({}));
    if !properties.is_object() {
        *properties = serde_json::json!({});
    }
    let properties = properties
        .as_object_mut()
        .expect("scoped gateway properties are an object");
    let id_schema = properties
        .entry(id_property)
        .or_insert_with(|| serde_json::json!({"type": "string"}));
    if !id_schema.is_object() {
        *id_schema = serde_json::json!({"type": "string"});
    }
    id_schema["enum"] = serde_json::json!(ids);
    id_schema["description"] = serde_json::json!(format!(
        "Use only the {id_property} values advertised by this discovery output."
    ));

    if catalog_kind == "workflow" && !workflow_revisions.is_empty() {
        let revision_schema = properties
            .entry("revision")
            .or_insert_with(|| serde_json::json!({"type": "integer", "minimum": 1}));
        if !revision_schema.is_object() {
            *revision_schema = serde_json::json!({"type": "integer", "minimum": 1});
        }
        revision_schema["enum"] = serde_json::json!(workflow_revisions);
    }

    schema.function.description = format!(
        "{}. Scoped {catalog_kind} matches in discovery relevance order: {}.",
        entry.schema().function.description.trim_end_matches('.'),
        metadata.join("; ")
    );
    schema
}

struct CompleteCapabilityDiscovery {
    catalog: Vec<ClassifiedToolSchema>,
    tools: bamboo_tools::tool_search::ToolSearchIndex,
    // Temporary instruction Skill/Workflow adapter, requested explicitly by
    // compatibility callers until their separate migration is complete.
    commands: Option<crate::capability_discovery::CapabilityDiscoveryIndex>,
}

impl CompleteCapabilityDiscovery {
    async fn new(
        session: &Session,
        config: &AgentLoopConfig,
        tool_schemas: &[bamboo_agent_core::tools::ToolSchema],
        include_commands: bool,
    ) -> Result<Self, AgentError> {
        let catalog = tool_schemas
            .iter()
            .cloned()
            .filter_map(ClassifiedToolSchema::new)
            .filter(|entry| session.allows_model_tool_execution(entry.execution_name()))
            .collect::<Vec<_>>();
        let (disabled_tools, _) = config.resolve_disabled_filters();
        let disabled_names = disabled_tools
            .iter()
            .filter_map(|reference| {
                bamboo_domain::resolve_disabled_tool_reference_name(reference, |name| {
                    catalog.iter().any(|entry| entry.execution_name() == name)
                })
            })
            .collect::<BTreeSet<_>>();
        let catalog = catalog
            .into_iter()
            .filter(|entry| !disabled_names.contains(entry.execution_name()))
            .collect::<Vec<_>>();
        let searchable_tool_catalog = catalog
            .iter()
            .filter(|entry| entry.loading_class() == CapabilityLoadingClass::Deferred);
        let tools = bamboo_tools::tool_search::ToolSearchIndex::from_resolved_catalog(
            searchable_tool_catalog,
        );
        if !include_commands || session.model_orchestration_only_enabled() {
            // Tool search does not depend on Skill applicability or its store.
            return Ok(Self {
                catalog,
                tools,
                commands: None,
            });
        }
        let (_, disabled_skill_ids) = config.resolve_disabled_filters();
        let catalog_names = catalog
            .iter()
            .map(|entry| entry.execution_name())
            .collect::<BTreeSet<_>>();
        let eligibility = crate::capability_discovery::CapabilityDiscoveryEligibility {
            disabled_skill_ids: disabled_skill_ids.into_owned(),
            allowed_skill_ids: config
                .selected_skill_ids
                .as_ref()
                .map(|ids| ids.iter().cloned().collect()),
            skill_gateway_available: catalog_names.contains("load_skill"),
            workflow_gateway_available: catalog_names.contains("workflow_run"),
            ..Default::default()
        };
        let (skill_catalog, workflow_catalog) = match crate::runtime::runner::session_setup::skill_context::resolve_skill_store_for_session(
            config, session,
        )
        .await
        .map_err(AgentError::Tool)?
        {
            Some(store) => {
                // The legacy load gateway checks the runner's immutable pin.
                // Use that same public metadata for its discovery results.
                let skills = match store.pinned_activation_catalog(&session.id).await {
                    Some((catalog, descriptor))
                        if instruction_discovery_fingerprint(session).is_some()
                            && bamboo_skills::runtime_metadata::validate_pinned_activation_metadata(
                                &session.metadata,
                                Some(&descriptor),
                                None,
                            ) == Ok(true) =>
                    {
                        catalog
                    }
                    _ => Default::default(),
                };
                (skills, store.executable_workflow_catalog_snapshot().await)
            }
            None => Default::default(),
        };
        let commands = crate::capability_discovery::CapabilityDiscoveryIndex::from_snapshots(
            [],
            &skill_catalog,
            &workflow_catalog,
            &eligibility,
        );
        Ok(Self {
            catalog,
            tools,
            commands: Some(commands),
        })
    }

    fn command_matches(
        &self,
        request: &DiscoverCapabilitiesRequest,
    ) -> Result<Vec<CapabilityMatch>, AgentError> {
        let Some(commands) = self.commands.as_ref() else {
            return Ok(Vec::new());
        };
        let mut command_request = request.clone();
        command_request.kinds = request.kinds.as_ref().map(|kinds| {
            kinds
                .iter()
                .copied()
                .filter(|kind| *kind != bamboo_domain::CapabilityKind::Tool)
                .collect()
        });
        // Keep the legacy lookup bounded independently of new schema slots:
        // even a full Tools result can contain a gateway that needs tightening.
        command_request.limit = Some(bamboo_domain::MAX_DISCOVERY_RESULTS);
        // Scores belong to different algorithms. Tools keep BM25 order, then
        // explicit compatibility command matches keep their own lexical order.
        let result = commands
            .discover(&command_request)
            .map_err(|error| AgentError::LLM(format!("command discovery failed: {error}")))?;
        Ok(result.matches)
    }

    fn discover_complete_schemas(
        &self,
        request: &DiscoverCapabilitiesRequest,
    ) -> Result<Vec<bamboo_agent_core::tools::ToolSchema>, AgentError> {
        if request.kinds.as_ref().is_some_and(|kinds| kinds.len() > 3) {
            return Err(AgentError::LLM(
                "capability discovery accepts at most three kinds".to_string(),
            ));
        }
        let search_tools = request
            .kinds
            .as_ref()
            .is_none_or(|kinds| kinds.contains(&bamboo_domain::CapabilityKind::Tool));
        let mut tools = if search_tools {
            self.tools
                .search(&request.query, request.limit)
                .map_err(|error| AgentError::LLM(format!("tool search failed: {error}")))?
                .into_iter()
                .filter_map(|name| {
                    self.catalog
                        .iter()
                        .find(|entry| entry.execution_name() == name)
                        .map(|entry| entry.schema().clone())
                })
                .collect::<Vec<_>>()
        } else {
            // Validate shared bounds even for an explicitly empty kind list.
            self.tools
                .search(&request.query, request.limit)
                .map_err(|error| AgentError::LLM(format!("tool search failed: {error}")))?;
            Vec::new()
        };
        let limit = request
            .limit
            .unwrap_or(bamboo_domain::MAX_DISCOVERY_RESULTS);
        let matches = self.command_matches(request)?;
        let mut matches_by_function = Vec::<(String, Vec<_>)>::new();
        for matched in &matches {
            let name = match &matched.invocation_target {
                CapabilityInvocationTarget::Tool { name }
                | CapabilityInvocationTarget::Skill { name, .. }
                | CapabilityInvocationTarget::Workflow { name, .. } => name,
            };
            if let Some((_, matches)) = matches_by_function
                .iter_mut()
                .find(|(function, _)| function == name)
            {
                matches.push(matched);
            } else {
                matches_by_function.push((name.clone(), vec![matched]));
            }
        }
        let command_tools = matches_by_function
            .into_iter()
            .filter_map(|(name, matches)| {
                let entry = self
                    .catalog
                    .iter()
                    .find(|entry| entry.execution_name() == name)?;
                if entry.loading_class() != CapabilityLoadingClass::Deferred {
                    return None;
                }
                Some(scope_discovered_gateway_schema(entry, &matches))
            })
            .collect::<Vec<_>>();
        for command in command_tools {
            if let Some(existing) = tools
                .iter_mut()
                .find(|tool| tool.function.name == command.function.name)
            {
                // An explicit legacy command match tightens its generic
                // gateway at the existing Tools-ranked position. Keep the
                // bounded IDs/revision metadata rather than widening the
                // compatibility result to a generic gateway definition.
                *existing = command;
            } else if tools.len() < limit {
                tools.push(command);
            }
        }
        Ok(tools)
    }
}

fn sticky_discovery_call_ids(session: &Session) -> BTreeSet<&str> {
    session
        .messages
        .iter()
        .filter(|message| matches!(message.role, Role::Assistant))
        .filter_map(|message| message.tool_calls.as_ref())
        .flatten()
        .filter(|call| call.function.name == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME)
        .map(|call| call.id.as_str())
        .collect()
}

fn sticky_result_definition_values(message: &Message) -> Option<Vec<serde_json::Value>> {
    let body = message
        .content
        .strip_prefix(STICKY_DISCOVERY_RESULT_START)?
        .strip_suffix(STICKY_DISCOVERY_RESULT_END)?;
    let payload = serde_json::from_str::<serde_json::Value>(body).ok()?;
    payload["tools"].as_array().cloned()
}

fn sticky_definition_name(definition: &serde_json::Value) -> Option<&str> {
    (definition["type"].as_str() == Some("function"))
        .then(|| definition["function"]["name"].as_str())
        .flatten()
}

fn validated_sticky_fallback_results(session: &Session) -> Vec<(&Message, Vec<serde_json::Value>)> {
    let call_ids = sticky_discovery_call_ids(session);
    session
        .messages
        .iter()
        .filter(|message| {
            matches!(message.role, Role::Tool)
                && message.tool_success == Some(true)
                && message
                    .tool_call_id
                    .as_deref()
                    .is_some_and(|call_id| call_ids.contains(call_id))
                && message.metadata.as_ref().is_some_and(|metadata| {
                    metadata["runtime_kind"].as_str() == Some(STICKY_DISCOVERY_RUNTIME_KIND)
                        && metadata["version"].as_u64() == Some(STICKY_DISCOVERY_RUNTIME_VERSION)
                        && metadata["canonical_new_names"].is_array()
                })
        })
        .filter_map(|message| Some((message, sticky_result_definition_values(message)?)))
        .collect()
}

fn legacy_scoped_gateway(name: &str) -> bool {
    matches!(name, "load_skill" | "workflow_run")
}

fn scoped_instruction_definition(definition: &serde_json::Value) -> bool {
    sticky_definition_name(definition) == Some("load_skill")
        && definition["function"]["parameters"]["properties"]["skill_id"]["enum"].is_array()
}

fn instruction_discovery_fingerprint(session: &Session) -> Option<String> {
    use bamboo_skills::runtime_metadata::{
        SKILL_RUNTIME_ACTIVATION_ERROR_KEY, SKILL_RUNTIME_ACTIVATION_GENERATION_KEY,
        SKILL_RUNTIME_SELECTED_CATALOG_KEY, SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY,
    };
    use sha2::{Digest, Sha256};

    // Failed restoration can preserve the previous publication for diagnostics.
    if session
        .metadata
        .contains_key(SKILL_RUNTIME_ACTIVATION_ERROR_KEY)
    {
        return None;
    }
    let publication = [
        session
            .metadata
            .get(SKILL_RUNTIME_ACTIVATION_GENERATION_KEY)?,
        session
            .metadata
            .get(SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY)?,
        session.metadata.get(SKILL_RUNTIME_SELECTED_CATALOG_KEY)?,
    ];
    let identity = serde_json::to_vec(&publication).ok()?;
    Some(hex::encode(Sha256::digest(identity)))
}

fn sticky_definition_is_current(
    session: &Session,
    result: &Message,
    name: &str,
    definition: &serde_json::Value,
    instruction_fingerprint: Option<&str>,
) -> bool {
    if scoped_instruction_definition(definition) {
        return instruction_fingerprint.is_some_and(|expected| {
            result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata["instruction_catalog_fingerprint"].as_str())
                == Some(expected)
        });
    }
    // Compaction already resets native discovery replay. Use the saved event
    // to give compact_context the same boundary for sticky discovery.
    name != "compact_context"
        || session
            .compression_events
            .last()
            .map(|event| event.id.as_str())
            == result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata["context_compression_event_id"].as_str())
}

struct StickyDisclosure<'a> {
    call_id: Option<&'a str>,
    definition: &'a serde_json::Value,
}

fn latest_sticky_fallback_definitions<'a>(
    session: &Session,
    results: &'a [(&Message, Vec<serde_json::Value>)],
) -> BTreeMap<&'a str, StickyDisclosure<'a>> {
    let mut loaded = BTreeMap::new();
    let instruction_fingerprint = instruction_discovery_fingerprint(session);
    for (message, definitions) in results {
        let Some(first_loads) = message
            .metadata
            .as_ref()
            .and_then(|metadata| metadata["canonical_new_names"].as_array())
        else {
            continue;
        };
        for definition in definitions {
            let Some(name) = sticky_definition_name(definition) else {
                continue;
            };
            if !sticky_definition_is_current(
                session,
                message,
                name,
                definition,
                instruction_fingerprint.as_deref(),
            ) {
                continue;
            }
            // Older V1 writers only marked first admission. Accept subsequent
            // refreshes in that history while preferring the latest definition.
            if loaded.contains_key(name)
                || first_loads.iter().any(|value| value.as_str() == Some(name))
            {
                loaded.insert(
                    name,
                    StickyDisclosure {
                        call_id: message.tool_call_id.as_deref(),
                        definition,
                    },
                );
            }
        }
    }
    loaded
}

// A scoped command result can serve matching calls without ever declaring the
// broader gateway. Rebuild its projection from the live, authorized catalog
// and check every sibling because dispatch shares a callable set for the batch.
async fn scope_sticky_dispatch(
    session: &Session,
    config: &AgentLoopConfig,
    tools: &mut [bamboo_domain::ToolSchema],
    calls: &[bamboo_domain::ToolCall],
) {
    let mut batches = BTreeMap::<String, Vec<&str>>::new();
    for call in calls {
        if let Some(name) =
            bamboo_domain::resolve_tool_reference_name(&call.function.name, |name| {
                session.allows_model_tool_execution(name)
                    && tools.iter().any(|tool| tool.function.name == name)
            })
            .filter(|name| legacy_scoped_gateway(name))
        {
            batches
                .entry(name)
                .or_default()
                .push(&call.function.arguments);
        }
    }
    if batches.is_empty() {
        return;
    }
    let history = validated_sticky_fallback_results(session);
    let latest = latest_sticky_fallback_definitions(session, &history);
    for (name, arguments) in batches {
        let Some(stored) = latest.get(name.as_str()) else {
            continue;
        };
        let Some(index) = tools.iter().position(|tool| tool.function.name == name) else {
            continue;
        };
        if serde_json::to_value(&tools[index]).as_ref().ok() == Some(stored.definition) {
            continue;
        }
        let Some(id) = stored.call_id else { continue };
        let Some(request) = session
            .messages
            .iter()
            .rev()
            .filter(|message| matches!(message.role, Role::Assistant))
            .filter_map(|message| message.tool_calls.as_ref())
            .flatten()
            .find(|call| {
                call.id == id
                    && call.function.name == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME
            })
            .and_then(|call| {
                serde_json::from_str::<DiscoverCapabilitiesRequest>(&call.function.arguments).ok()
            })
        else {
            continue;
        };
        let Ok(discovery) = CompleteCapabilityDiscovery::new(session, config, tools, true).await
        else {
            continue;
        };
        let Ok(matches) = discovery.command_matches(&request) else {
            continue;
        };
        let scoped = matches
            .iter()
            .filter(|matched| match &matched.invocation_target {
                CapabilityInvocationTarget::Skill { name: gateway, .. }
                | CapabilityInvocationTarget::Workflow { name: gateway, .. } => gateway == &name,
                _ => false,
            })
            .collect::<Vec<_>>();
        if !arguments
            .iter()
            .all(|args| scoped_command_allows(&scoped, args))
        {
            continue;
        }
        let Some(entry) = discovery
            .catalog
            .iter()
            .find(|entry| entry.execution_name() == name)
        else {
            continue;
        };
        let current = scope_discovered_gateway_schema(entry, &scoped);
        if serde_json::to_value(&current).as_ref().ok() == Some(stored.definition) {
            tools[index] = current;
        }
    }
}

fn scoped_command_allows(matches: &[&CapabilityMatch], arguments: &str) -> bool {
    let Ok(args) = serde_json::from_str::<serde_json::Value>(arguments) else {
        return false;
    };
    matches
        .iter()
        .any(|matched| match &matched.invocation_target {
            CapabilityInvocationTarget::Skill { skill_id, .. } => {
                args["skill_id"].as_str() == Some(skill_id.as_str())
            }
            CapabilityInvocationTarget::Workflow {
                workflow_id,
                revision,
                ..
            } => {
                args["action"] == "start"
                    && args["workflow_id"].as_str() == Some(workflow_id.as_str())
                    && args["revision"].as_u64() == Some(*revision)
            }
            _ => false,
        })
}

pub(in crate::runtime::runner) fn validated_sticky_fallback_loaded_tool_names(
    session: &Session,
    eligible: &[bamboo_agent_core::tools::ToolSchema],
) -> Vec<String> {
    let history = validated_sticky_fallback_results(session);
    let latest = latest_sticky_fallback_definitions(session, &history);
    let desktop = super::super::desktop::preset(session);
    eligible
        .iter()
        .filter_map(|schema| {
            let name = schema.function.name.as_str();
            if desktop.as_deref() == Some(name) && session.allows_model_tool_execution(name) {
                return Some(name.to_owned());
            }
            let definition = latest.get(name)?.definition;
            // Scoped command matches remain visible as historical guidance.
            // Only the full current gateway definition can admit the gateway.
            (serde_json::to_value(schema).as_ref().ok() == Some(definition))
                .then(|| name.to_owned())
        })
        .collect()
}

/// Project validated discovery history against the current request catalog.
/// Keep persisted call/result pairs intact and hide obsolete definitions from
/// the provider. Scoped Skill definitions require the same pinned publication.
/// Scoped Workflow definitions retain the IDs and revisions of their result.
pub(in crate::runtime::runner) fn projected_sticky_fallback_results(
    session: &Session,
    eligible: &[bamboo_agent_core::tools::ToolSchema],
    declared: &[bamboo_agent_core::tools::ToolSchema],
    mode: CapabilityLoadingMode,
) -> BTreeMap<String, (String, String)> {
    let history = validated_sticky_fallback_results(session);
    if history.is_empty() {
        return BTreeMap::new();
    }
    let latest = latest_sticky_fallback_definitions(session, &history);
    let instruction_fingerprint = instruction_discovery_fingerprint(session);
    let eligible_definitions = eligible
        .iter()
        .filter(|tool| {
            let name = tool.function.name.as_str();
            session.allows_model_tool_execution(name)
                && (latest.contains_key(name) || legacy_scoped_gateway(name))
        })
        .filter_map(|tool| {
            serde_json::to_value(tool)
                .ok()
                .map(|definition| (tool.function.name.as_str(), definition))
        })
        .collect::<BTreeMap<_, _>>();
    let declared_definitions = if mode == CapabilityLoadingMode::Progressive {
        BTreeMap::new()
    } else {
        declared
            .iter()
            .filter(|tool| eligible_definitions.contains_key(tool.function.name.as_str()))
            .filter_map(|tool| {
                serde_json::to_value(tool)
                    .ok()
                    .map(|definition| (tool.function.name.as_str(), definition))
            })
            .collect::<BTreeMap<_, _>>()
    };
    history
        .iter()
        .filter_map(|(message, definitions)| {
            let refresh_control = uses_sticky_fallback(mode)
                && session.supervisor_incarnation_id().is_some()
                && !declared_definitions.contains_key("session_control")
                && eligible_definitions
                    .get("session_control")
                    .is_some_and(|current| {
                        definitions.iter().any(|stored| {
                            sticky_definition_name(stored) == Some("session_control")
                                && stored != current
                        })
                    });
            let mut duplicate = false;
            let remaining = definitions
                .iter()
                .filter(|definition| {
                    let Some(name) = sticky_definition_name(definition) else {
                        return false;
                    };
                    if !sticky_definition_is_current(
                        session,
                        message,
                        name,
                        definition,
                        instruction_fingerprint.as_deref(),
                    ) {
                        return false;
                    }
                    let Some(current) = eligible_definitions.get(name) else {
                        return false;
                    };
                    if !legacy_scoped_gateway(name)
                        && (current != *definition
                            || latest.get(name).map(|item| item.definition) != Some(*definition))
                    {
                        return false;
                    }
                    if declared_definitions.get(name) == Some(*definition) {
                        duplicate = true;
                        return false;
                    }
                    true
                })
                .collect::<Vec<_>>();
            if remaining.len() == definitions.len() {
                return None;
            }
            let mut content = if remaining.is_empty() {
                if duplicate
                    && definitions.len() == 1
                    && sticky_definition_name(&definitions[0]) == Some("browser")
                {
                    "Browser loaded. Its complete schema is in the tools for this request.".into()
                } else if duplicate {
                    "Loaded tool definitions are in the tools for this request.".into()
                } else {
                    "The previously discovered tools are unavailable for this request.".into()
                }
            } else {
                let result = serde_json::json!({"tools": remaining});
                format!("{STICKY_DISCOVERY_RESULT_START}{result}{STICKY_DISCOVERY_RESULT_END}")
            };
            if refresh_control {
                content.push_str(concat!(
                    "\nThe previously discovered session_control definition is outdated. ",
                    "Call discover_capabilities by itself with ",
                    r#"{"query":"session_control","kinds":["tool"],"limit":1}"#,
                    " to load the current definition."
                ));
            }
            Some((message.id.clone(), (message.content.clone(), content)))
        })
        .collect()
}

fn sticky_fallback_definition_delta(
    session: &Session,
    schemas: &[bamboo_agent_core::tools::ToolSchema],
) -> Result<Vec<serde_json::Value>, serde_json::Error> {
    let history = validated_sticky_fallback_results(session);
    let latest = latest_sticky_fallback_definitions(session, &history);
    let instruction_fingerprint = instruction_discovery_fingerprint(session);
    let mut definitions = schemas
        .iter()
        .map(serde_json::to_value)
        .collect::<Result<Vec<_>, _>>()?;
    definitions.retain(|definition| {
        let Some(name) = sticky_definition_name(definition) else {
            return true;
        };
        if scoped_instruction_definition(definition)
            || (name == "workflow_run"
                && definition["function"]["parameters"]["properties"]["workflow_id"]["enum"]
                    .is_array())
        {
            return !history.iter().any(|(result, previous)| {
                previous.contains(definition)
                    && sticky_definition_is_current(
                        session,
                        result,
                        name,
                        definition,
                        instruction_fingerprint.as_deref(),
                    )
            });
        }
        latest.get(name).map(|item| item.definition) != Some(definition)
    });
    Ok(definitions)
}

fn sticky_fallback_tool_result(
    tool_call_id: &str,
    content: String,
    success: bool,
    canonical_new_names: &[String],
) -> Message {
    let mut message = Message::tool_result_with_status(tool_call_id, content, success);
    message.never_compress = true;
    message.metadata = Some(serde_json::json!({
        "runtime_kind": STICKY_DISCOVERY_RUNTIME_KIND,
        "version": STICKY_DISCOVERY_RUNTIME_VERSION,
        "canonical_new_names": canonical_new_names,
    }));
    message
}

/// Discovery runs outside normal tool dispatch. Recheck the durable Root
/// policy after the provider response and before returning any definitions or
/// recording a discovery transcript, including when a Root tightened mid-round.
async fn ensure_discovery_allowed(
    session: &mut Session,
    config: &AgentLoopConfig,
) -> Result<(), AgentError> {
    state_bridge::refresh_round_root_tool_authority(session, config.storage.as_ref()).await?;
    // The same exact role rules apply to discovery and execution. The
    // discovery gateway itself is read-only, including for Ultra.
    Ok(())
}

async fn commit_sticky_fallback_discovery_round(
    stream_output: StreamHandlingOutput,
    session: &mut Session,
    config: &AgentLoopConfig,
    tool_schemas: &[bamboo_agent_core::tools::ToolSchema],
) -> Result<Option<[u8; 32]>, AgentError> {
    ensure_discovery_allowed(session, config).await?;
    let reasoning = (!stream_output.reasoning_content.trim().is_empty())
        .then_some(stream_output.reasoning_content);
    let reasoning_signature = reasoning
        .as_ref()
        .and_then(|_| stream_output.reasoning_signature.clone());
    let tool_calls = stream_output.tool_calls;
    let mut assistant = assistant_with_visible_identity(
        Message::assistant_with_reasoning(
            stream_output.content,
            Some(tool_calls.clone()),
            reasoning,
        )
        .with_reasoning_signature(reasoning_signature),
        stream_output.visible_message,
    );
    assistant.never_compress = true;
    assistant.metadata = Some(serde_json::json!({
        "runtime_kind": STICKY_DISCOVERY_RUNTIME_KIND,
        "version": STICKY_DISCOVERY_RUNTIME_VERSION,
    }));
    let mut native_items = Some(stream_output.provider_transcript_items);
    commit_assistant_message(session, assistant, &mut native_items)?;

    if let Some(persistence) = config.persistence.as_ref() {
        persistence
            .save_runtime_session(session)
            .await
            .map_err(|error| {
                AgentError::Tool(format!(
                    "sticky discovery assistant checkpoint could not be persisted: {error}"
                ))
            })?;
    }

    let discovery_is_alone = tool_calls.len() == 1
        && tool_calls[0].function.name == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME;
    let mut fingerprint = None;
    if !discovery_is_alone {
        const ERROR: &str = "No calls in this batch ran. Call discover_capabilities by itself, then make other tool calls in a later round.";
        for call in &tool_calls {
            session.add_message(sticky_fallback_tool_result(
                &call.id,
                ERROR.to_string(),
                false,
                &[],
            ));
        }
    } else {
        let call = &tool_calls[0];
        let discovery_result =
            serde_json::from_str::<DiscoverCapabilitiesRequest>(&call.function.arguments)
                .map_err(|error| format!("invalid discovery arguments: {error}"));
        let definitions = match &discovery_result {
            Ok(request) => {
                let include_commands = request.kinds.as_ref().is_some_and(|kinds| {
                    kinds
                        .iter()
                        .any(|kind| *kind != bamboo_domain::CapabilityKind::Tool)
                });
                match CompleteCapabilityDiscovery::new(
                    session,
                    config,
                    tool_schemas,
                    include_commands,
                )
                .await
                .and_then(|discovery| discovery.discover_complete_schemas(request))
                {
                    Ok(schemas) => {
                        sticky_fallback_definition_delta(session, &schemas).map_err(|error| {
                            format!("discovered tool definitions could not be serialized: {error}")
                        })
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
            Err(error) => Err(error.clone()),
        };
        let mut instruction_fingerprint = None;
        let (content, success, new_names) = match definitions {
            Ok(definitions) => {
                if definitions.iter().any(scoped_instruction_definition) {
                    instruction_fingerprint = instruction_discovery_fingerprint(session);
                }
                let history = validated_sticky_fallback_results(session);
                let already_loaded = latest_sticky_fallback_definitions(session, &history);
                let mut canonical_new_names = Vec::new();
                for definition in &definitions {
                    let Some(name) = sticky_definition_name(definition) else {
                        continue;
                    };
                    if already_loaded.get(name).map(|item| item.definition) != Some(definition)
                        && !canonical_new_names.iter().any(|seen| seen == name)
                    {
                        canonical_new_names.push(name.to_string());
                    }
                }
                let payload = serde_json::to_string(&serde_json::json!({
                    "tools": definitions
                }))
                .map_err(|error| {
                    AgentError::LLM(format!(
                        "sticky discovery result could not be serialized: {error}"
                    ))
                })?;
                (
                    format!(
                        "{STICKY_DISCOVERY_RESULT_START}{payload}{STICKY_DISCOVERY_RESULT_END}"
                    ),
                    true,
                    canonical_new_names,
                )
            }
            Err(error) => (
                format!("capability discovery failed: {error}"),
                false,
                Vec::new(),
            ),
        };
        fingerprint = discovery_result
            .ok()
            .and_then(|request| serde_json::to_value(request).ok())
            .and_then(|arguments| {
                discovery_tool_fingerprint(
                    bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                    &arguments,
                    success,
                    content.as_bytes(),
                )
            });
        let mut result = sticky_fallback_tool_result(&call.id, content, success, &new_names);
        if let (Some(fingerprint), Some(metadata)) =
            (instruction_fingerprint, result.metadata.as_mut())
        {
            metadata["instruction_catalog_fingerprint"] = serde_json::json!(fingerprint);
        }
        if let (Some(event), Some(metadata)) =
            (session.compression_events.last(), result.metadata.as_mut())
        {
            metadata["context_compression_event_id"] = serde_json::json!(event.id);
        }
        session.add_message(result);
    }

    if let Some(persistence) = config.persistence.as_ref() {
        persistence
            .save_runtime_session(session)
            .await
            .map_err(|error| {
                AgentError::Tool(format!(
                    "sticky discovery result checkpoint could not be persisted: {error}"
                ))
            })?;
    }
    Ok(fingerprint)
}

const OPENAI_CLIENT_SEARCH_TOOL_NAME: &str = "tool_search";

#[derive(Debug)]
struct ClientToolSearchOutput {
    item: ProviderTranscriptItem,
    fingerprint: Option<[u8; 32]>,
}

async fn build_openai_client_tool_search_outputs(
    session: &Session,
    config: &AgentLoopConfig,
    tool_schemas: &[bamboo_agent_core::tools::ToolSchema],
    provider_items: &[ProviderTranscriptItem],
) -> Result<Vec<ClientToolSearchOutput>, AgentError> {
    let requests = openai_client_tool_search_requests(provider_items)?;
    let discovery = CompleteCapabilityDiscovery::new(session, config, tool_schemas, false).await?;
    let mut outputs = Vec::with_capacity(requests.len());
    for (call_id, request) in requests {
        if request.kinds.as_ref().is_some_and(|kinds| {
            kinds
                .iter()
                .any(|kind| *kind != bamboo_domain::CapabilityKind::Tool)
        }) {
            return Err(AgentError::LLM(
                "native tool search accepts Tools only".to_string(),
            ));
        }
        let selected = discovery.discover_complete_schemas(&request)?;
        let item = ProviderTranscriptItem::try_from_openai_client_search(
            &call_id,
            &selected,
            bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json,
        )
        .map_err(|error| {
            AgentError::LLM(format!(
                "OpenAI client tool-search output could not be constructed: {error}"
            ))
        })?;
        // Provider call IDs pair the transcript items but never describe
        // progress. Compare the actual returned definitions and search input.
        let fingerprint = serde_json::to_value(request).ok().and_then(|arguments| {
            discovery_tool_fingerprint(
                OPENAI_CLIENT_SEARCH_TOOL_NAME,
                &arguments,
                true,
                item.payload()["tools"].to_string().as_bytes(),
            )
        });
        outputs.push(ClientToolSearchOutput { item, fingerprint });
    }
    Ok(outputs)
}

async fn commit_openai_client_tool_search_round(
    stream_output: StreamHandlingOutput,
    session: &mut Session,
    config: &AgentLoopConfig,
    tool_schemas: &[bamboo_agent_core::tools::ToolSchema],
) -> Result<(Message, Vec<Option<[u8; 32]>>), AgentError> {
    ensure_discovery_allowed(session, config).await?;
    let host_outputs = build_openai_client_tool_search_outputs(
        session,
        config,
        tool_schemas,
        &stream_output.provider_transcript_items,
    )
    .await?;
    let reasoning = (!stream_output.reasoning_content.trim().is_empty())
        .then_some(stream_output.reasoning_content);
    let reasoning_signature = reasoning
        .as_ref()
        .and_then(|_| stream_output.reasoning_signature.clone());
    let message = assistant_with_visible_identity(
        Message::assistant_with_reasoning(stream_output.content, None, reasoning)
            .with_reasoning_signature(reasoning_signature),
        stream_output.visible_message,
    );
    let anchor = message.id.clone();
    let mut provider_items = Some(stream_output.provider_transcript_items);
    commit_assistant_message(session, message.clone(), &mut provider_items)?;
    let mut fingerprints = Vec::with_capacity(host_outputs.len());
    for ClientToolSearchOutput { item, fingerprint } in host_outputs {
        session
            .append_provider_transcript_group(&anchor, None, vec![item])
            .map_err(|error| {
                AgentError::LLM(format!(
                    "OpenAI client tool-search result could not be committed: {error}"
                ))
            })?;
        fingerprints.push(fingerprint);
    }
    if let Some(persistence) = config.persistence.as_ref() {
        persistence
            .save_runtime_session(session)
            .await
            .map_err(|error| {
                AgentError::Tool(format!(
                    "OpenAI client tool-search checkpoint could not be persisted: {error}"
                ))
            })?;
    }
    Ok((message, fingerprints))
}

// ---- Error classification (from rounds.rs) ----

fn should_retry_turn_error(error: &AgentError) -> bool {
    let message = match error {
        AgentError::StreamTimeout(timeout) => return timeout.retry_safe(),
        AgentError::LLM(message) => message,
        _ => return false,
    };
    let message = message.trim().to_ascii_lowercase();
    if message.is_empty() {
        return false;
    }
    let non_retryable_patterns = [
        "authentication error",
        "invalid api key",
        "invalid_request_error",
        "unsupported model",
        "model_name is required",
        "http 400",
        "http 401",
        "http 403",
        "http 404",
    ];
    !non_retryable_patterns
        .iter()
        .any(|pattern| message.contains(pattern))
}

fn is_overflow_recoverable(error: &AgentError) -> bool {
    matches!(error, AgentError::LLMOverflow(_))
}

// ---- Turn outcome (replaces RoundFlowOutcome) ----

struct TurnOutcome {
    should_break: bool,
    sent_complete: bool,
}

// ---- Per-run resource guardrails (issue #221) ----

/// Child-spawning tool owned by `bamboo-server-tools`. Used only for the
/// per-run `max_subagents` budget.
const SUBAGENT_TOOL_NAME: &str = "SubAgent";

/// Count attempts to create a Child in the legacy and compact SubAgent forms.
fn is_child_spawn_call(call: &bamboo_agent_core::tools::ToolCall) -> bool {
    if call.function.name != SUBAGENT_TOOL_NAME {
        return false;
    }
    let Ok(args) = serde_json::from_str::<serde_json::Value>(&call.function.arguments) else {
        return true;
    };
    if let Some(action) = args["action"].as_str() {
        return action == "create";
    }
    match args["intent"].as_str() {
        Some("inspect" | "wait" | "control" | "ask_parent") => false,
        Some("chat") | None => {
            args["target"].as_str().is_none_or(str::is_empty)
                && args["reply_to"].as_str().is_none_or(str::is_empty)
        }
        Some(_) => true,
    }
}

/// A per-run resource guardrail that has just tripped: which budget, its
/// configured limit, and the actual cumulative usage observed.
struct RunBudgetExceeded {
    kind: &'static str,
    limit: u64,
    actual: u64,
}

/// One round's canonical usage + activity, accumulated
/// across the round's retry attempts for the per-run budget guardrails
/// (issue #221).
///
/// ACCUMULATES (`saturating_add`), never overwrites: a successful LLM call
/// whose post-LLM handling then fails retryably re-enters the attempt loop
/// and calls the LLM again, and the earlier attempt's tokens were already
/// billed by the provider. Overwriting per attempt would silently drop that
/// real spend from the budget (fail-open undercount — PR #539 review #1);
/// summing keeps the budget fail-closed. Tool-call/subagent counts follow the
/// same rule: a retried attempt's calls may have partially executed, and
/// counting them errs on the safe (tighter) side.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct RoundActivity {
    prompt_tokens: u64,
    completion_tokens: u64,
    tool_call_count: u32,
    subagent_spawn_count: u32,
}

impl RoundActivity {
    /// Absorb one LLM attempt's billed usage/activity into this round's
    /// totals. Called once per successful `execute_llm_round` return, the
    /// moment `stream_output` becomes available — before it is consumed by
    /// `handle_no_tool_calls`/`handle_tool_calls_path`.
    fn absorb_attempt(
        &mut self,
        stream_output: &StreamHandlingOutput,
        attempt_usage: MetricsTokenUsage,
    ) {
        self.absorb_usage(attempt_usage);
        self.tool_call_count = self
            .tool_call_count
            .saturating_add(stream_output.tool_calls.len() as u32);
        self.subagent_spawn_count = self.subagent_spawn_count.saturating_add(
            stream_output
                .tool_calls
                .iter()
                .filter(|call| is_child_spawn_call(call))
                .count() as u32,
        );
    }

    fn absorb_usage(&mut self, attempt_usage: MetricsTokenUsage) {
        let mut accumulated = self.token_usage();
        accumulated.add_assign_durable(attempt_usage);
        self.prompt_tokens = accumulated.prompt_tokens;
        self.completion_tokens = accumulated.completion_tokens;
    }

    /// The exact token value persisted for this round. Runtime budget totals
    /// consume these same two components via `commit_to_runtime`, making the
    /// canonical policy impossible to fork between the two consumers.
    fn token_usage(&self) -> MetricsTokenUsage {
        MetricsTokenUsage {
            prompt_tokens: self.prompt_tokens,
            completion_tokens: self.completion_tokens,
            total_tokens: self.prompt_tokens.saturating_add(self.completion_tokens),
        }
        .clamped_for_durable_metrics()
    }

    /// Commit a round exactly once, including terminal rounds. A billed stream
    /// followed by validation or post-LLM failure must still affect the runtime
    /// budget just as it affects durable metrics.
    fn commit_to_runtime(&self, runtime_state: &mut AgentRuntimeState) {
        self.apply_to_round(&mut runtime_state.round);
    }

    fn apply_to_round(&self, round: &mut RoundRuntimeState) {
        let mut accumulated = MetricsTokenUsage {
            prompt_tokens: round.total_prompt_tokens,
            completion_tokens: round.total_completion_tokens,
            total_tokens: 0,
        }
        .clamped_for_durable_metrics();
        accumulated.add_assign_durable(self.token_usage());
        round.total_prompt_tokens = accumulated.prompt_tokens;
        round.total_completion_tokens = accumulated.completion_tokens;
        round.total_tool_calls = round.total_tool_calls.saturating_add(self.tool_call_count);
        round.total_subagents_spawned = round
            .total_subagents_spawned
            .saturating_add(self.subagent_spawn_count);
    }
}

fn run_tokens_used(round: &RoundRuntimeState) -> u64 {
    round
        .total_prompt_tokens
        .saturating_add(round.total_completion_tokens)
        .min(bamboo_domain::MAX_DURABLE_TOKEN_COUNT)
}

fn can_extend_ordinary_run(
    session: &Session,
    config: &AgentLoopConfig,
    runtime: &AgentRuntimeState,
    round: u32,
    extra_rounds: u32,
) -> bool {
    // Allow room for corrective work and a final reply. Managed runs have their
    // own completion and recovery gates.
    session.kind == bamboo_domain::SessionKind::Root
        && session.authority_identity.is_ordinary()
        && config.effective_counted_loop().is_none()
        && config.loop_control.is_none()
        && !config.goal_loop_active()
        && !config.guardian_active()
        && !config.features_final_evidence_check
        && config.host_gold_run.is_none()
        && crate::runtime::runner::round_lifecycle::required_tool_for_session(session).is_none()
        && runtime.suspension.is_none()
        && runtime.waiting_for_children.is_none()
        && !runtime.has_background_wait()
        && config
            .run_budget
            .max_rounds
            .is_none_or(|max| round.saturating_add(extra_rounds) < max)
}

/// Checks the run's cumulative activity (already accumulated into `round` —
/// see `RoundRuntimeState::total_*`) against the resolved per-run budget.
/// Checked in a fixed priority order (tokens, then tool calls, then
/// subagents) so exactly one guardrail is reported when several trip in the
/// same round. Mirrors the `max_rounds` exhaustion check in spirit: this is a
/// graceful-stop trigger, not an error.
fn check_run_budget_exceeded(
    round: &RoundRuntimeState,
    budget: &bamboo_config::RunBudgetConfig,
) -> Option<RunBudgetExceeded> {
    let total_tokens = run_tokens_used(round);
    if let Some(limit) = budget.max_total_tokens {
        if total_tokens >= limit {
            return Some(RunBudgetExceeded {
                kind: "max_total_tokens",
                limit,
                actual: total_tokens,
            });
        }
    }
    if let Some(limit) = budget.max_tool_calls {
        if round.total_tool_calls >= limit {
            return Some(RunBudgetExceeded {
                kind: "max_tool_calls",
                limit: limit as u64,
                actual: round.total_tool_calls as u64,
            });
        }
    }
    if let Some(limit) = budget.max_subagents {
        if round.total_subagents_spawned >= limit {
            return Some(RunBudgetExceeded {
                kind: "max_subagents",
                limit: limit as u64,
                actual: round.total_subagents_spawned as u64,
            });
        }
    }
    None
}

/// Terminal child run statuses, as mirrored into the session index.
fn is_terminal_child_status(status: &str) -> bool {
    matches!(
        status,
        "completed" | "error" | "timeout" | "cancelled" | "skipped"
    )
}

/// The tool result may request suspension after a very fast child has already
/// finished. The completion coordinator clears the durable wait and admits a
/// resume while this parent runner is still finishing its round. In that case
/// the persisted control plane wins over the stale tool-result marker: the
/// runner must leave finalization unsuspended so the admitted resume can run.
fn reconcile_child_wait_at_suspend(
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    durable_wait: Option<WaitingForChildrenState>,
) {
    runtime_state.waiting_for_children = durable_wait;
    if runtime_state.waiting_for_children.is_none() {
        session.metadata.remove("runtime.suspend_reason");
        runtime_state.suspension = None;
        if runtime_state.status == AgentStatusState::Suspended {
            runtime_state.status = AgentStatusState::Idle;
        }
    }
}

/// Runner primitive: durably suspend `session` to wait on a known set of child
/// sessions, returning the canonical "stop the turn, do not send complete"
/// outcome.
///
/// Centralizes the suspend transaction so every runner-initiated terminal gate
/// (the orphaned-children safety net, the guardian review gate, ...) registers
/// the wait identically: build the durable [`WaitingForChildrenState`], mirror
/// it into the session via [`state_bridge::write_runtime_state`], stamp the
/// `runtime.suspend_reason` metadata — always `"waiting_for_children"`, the
/// discriminant the suspend-finalization keys on — bump `updated_at`, and
/// persist so the completion coordinator can resume this parent and the suspend
/// finalization merges (rather than clobbers) the durable wait.
///
/// The caller owns child *discovery*; `child_session_ids` is assumed already
/// sorted/deduped where order matters.
async fn suspend_to_wait_for_children(
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    persistence: Option<&Arc<dyn bamboo_domain::RuntimeSessionPersistence>>,
    child_session_ids: Vec<String>,
    wait_for: ChildWaitPolicy,
) -> TurnOutcome {
    let now = Utc::now();
    let count = child_session_ids.len();
    runtime_state.waiting_for_children = Some(crate::session_app::child_wait_policy::runner_wait(
        child_session_ids,
        wait_for,
        now,
    ));
    state_bridge::write_runtime_state(session, runtime_state);
    session.metadata.insert(
        "runtime.suspend_reason".to_string(),
        "waiting_for_children".to_string(),
    );
    session.updated_at = now;

    if let Some(persistence) = persistence {
        if let Err(error) = persistence.save_runtime_session(session).await {
            tracing::warn!(
                "[{}] suspend-to-wait failed to persist parent wait on {} child(ren): {}",
                session.id,
                count,
                error
            );
        }
    }

    TurnOutcome {
        should_break: true,
        sent_complete: false,
    }
}

/// End-of-turn safety net for the spawn/wait model.
///
/// `SubAgent.create` runs children in the background without suspending, and the
/// model is expected to call `SubAgent.wait` when it wants their results. If the
/// model instead finishes its turn (no tool calls) while children are still
/// running and it never registered a wait, we suspend here on its behalf so
/// background results are never silently dropped.
///
/// Returns `Some` suspend outcome (with the durable wait persisted) when it
/// engages, or `None` to let the run complete normally. No-ops when there is no
/// storage or no active children and no inherited wait. Every inherited wait is
/// freshly observed even when its children finished, including an untagged
/// safety-net wait retained after an incremental child-completion wake.
async fn maybe_suspend_for_orphaned_children(
    session: &mut Session,
    config: &AgentLoopConfig,
    runtime_state: &mut AgentRuntimeState,
) -> Result<Option<TurnOutcome>, AgentError> {
    maybe_suspend_for_children(session, config, runtime_state, None).await
}

/// The same completion-serialized wait gate serves both end-of-turn safety and
/// repeated Supervisor observations. An inspection can select only currently
/// active ordinary direct children; it cannot replace an existing wait policy.
async fn maybe_suspend_for_children(
    session: &mut Session,
    config: &AgentLoopConfig,
    runtime_state: &mut AgentRuntimeState,
    inspected_targets: Option<&[String]>,
) -> Result<Option<TurnOutcome>, AgentError> {
    if session
        .metadata
        .get("runtime.canonical_subagent_host")
        .is_some_and(|value| value == "true")
    {
        // Actor Workers share a physical cache of execution replicas. Its
        // child index is not the logical Child's descendant authority; the
        // Host actor terminal gate scans the canonical index and persists the
        // wait before this Run can be reported terminal.
        return Ok(None);
    }
    let inherited_wait = runtime_state.waiting_for_children.is_some();
    let Some(storage) = config.storage.as_ref() else {
        return Ok(None);
    };

    // Completion and orphan-wait registration must observe one another in a
    // single order. A fast child can finish after the index scan but before
    // the wait is saved; its completion handler would then see no wait and
    // never send another wake. The handler uses this same per-parent lock.
    let parent_lock =
        crate::session_app::child_completion_coordinator::session_resume_lock(&session.id);
    let _parent_guard = parent_lock.lock().await;

    // An unreadable index is not proof that this parent has no active children.
    // Fail before changing an inherited wait or publishing terminal completion.
    let mut active: Vec<String> = storage
        .list_child_run_statuses(&session.id)
        .await
        .map_err(|_| {
            AgentError::Tool("child status observation failed; refusing to complete parent".into())
        })?
        .into_iter()
        .filter(|(_, status)| !status.as_deref().is_some_and(is_terminal_child_status))
        .map(|(id, _)| id)
        .collect();
    if !inherited_wait {
        let mut ordinary = Vec::with_capacity(active.len());
        for child_id in active {
            if !crate::ticket_runtime::is_independent_ticket_child(
                storage.as_ref(),
                session,
                &child_id,
            )
            .await
                && !storage
                    .is_supervisor_observer_child(session, &child_id)
                    .await
                    .map_err(|error| {
                        AgentError::Tool(format!("Observer classification unavailable: {error}"))
                    })?
            {
                ordinary.push(child_id);
            }
        }
        active = ordinary;
    }
    if let Some(targets) = inspected_targets {
        active.retain(|id| targets.contains(id));
    }
    if active.is_empty() && !inherited_wait {
        return Ok(None);
    }
    if crate::runtime::loop_control::suspension::active(config) {
        return Err(AgentError::Tool(
            "managed loop cannot establish an asynchronous child wait".into(),
        ));
    }
    active.sort();
    active.dedup();

    // InterruptSpecificWait permits a reasoning turn, not a new wait lease.
    // Startup carries only the wait; observe the current durable value before
    // the orphan gate could replace its policy, deadline or originating call.
    let durable = storage.load_session(&session.id).await.map_err(|_| {
        AgentError::Tool("parent wait observation failed; refusing to replace its wait".into())
    })?;
    if inherited_wait && durable.is_none() {
        return Err(AgentError::Tool(
            "parent wait observation failed; current session is missing".into(),
        ));
    }
    if let Some(durable) = durable {
        if durable.id != session.id || durable.created_at != session.created_at {
            return Err(AgentError::Tool(
                "parent wait observation belongs to a different session lifetime".into(),
            ));
        }
        if let Some(wait) = durable
            .agent_runtime_state
            .and_then(|state| state.waiting_for_children)
        {
            runtime_state.waiting_for_children = Some(wait);
            state_bridge::write_runtime_state(session, runtime_state);
            session.metadata.insert(
                "runtime.suspend_reason".into(),
                "waiting_for_children".into(),
            );
            // No intermediate save: the existing suspend-stage re-observation
            // and finalized merge must still let a concurrent completion win.
            return Ok(Some(TurnOutcome {
                should_break: true,
                sent_complete: false,
            }));
        }
    }

    if inherited_wait {
        // A completed Any/FirstError wait can leave another child active.
        // Its clear is final: do not grant that child a new six-hour wait.
        runtime_state.waiting_for_children = None;
        if session
            .metadata
            .get("runtime.suspend_reason")
            .map(String::as_str)
            == Some("waiting_for_children")
        {
            session.metadata.remove("runtime.suspend_reason");
        }
        if runtime_state
            .suspension
            .as_ref()
            .is_some_and(|s| s.reason == "waiting_for_children")
        {
            runtime_state.suspension = None;
            if runtime_state.status == AgentStatusState::Suspended {
                runtime_state.status = AgentStatusState::Idle;
            }
        }
        state_bridge::write_runtime_state(session, runtime_state);
        return Ok(None);
    }

    tracing::info!(
        "[{}] end-of-turn safety net: suspending to wait for {} orphaned child session(s) the model did not explicitly wait on",
        session.id,
        active.len(),
    );
    if inspected_targets.is_some() {
        let persistence = config.persistence.as_ref().ok_or_else(|| {
            AgentError::Tool("unchanged child inspections require a durable wait owner".into())
        })?;
        // Stage before committing: a failed checkpoint must not claim a
        // durable suspension or overwrite an unrelated wait in the live state.
        let mut candidate = session.clone();
        let mut candidate_runtime = runtime_state.clone();
        let outcome = suspend_to_wait_for_children(
            &mut candidate,
            &mut candidate_runtime,
            None,
            active,
            ChildWaitPolicy::All,
        )
        .await;
        persistence
            .save_runtime_session(&mut candidate)
            .await
            .map_err(|_| {
                AgentError::Tool("unchanged child inspection wait could not be persisted".into())
            })?;
        *session = candidate;
        *runtime_state = candidate_runtime;
        return Ok(Some(outcome));
    }
    Ok(Some(
        suspend_to_wait_for_children(
            session,
            runtime_state,
            config.persistence.as_ref(),
            active,
            ChildWaitPolicy::All,
        )
        .await,
    ))
}

/// Runner primitive: durably suspend `session` to wait on a known set of still
/// running background Bash shells, returning the canonical "stop the turn, do
/// not send complete" outcome (issue #84 Phase 2b).
///
/// A structural peer to [`suspend_to_wait_for_children`]: build the durable
/// [`WaitingForBashState`], mirror it into the session via
/// [`state_bridge::write_runtime_state`], stamp the `runtime.suspend_reason`
/// metadata — always `"waiting_for_bash"`, the discriminant the suspend
/// finalization keys on — bump `updated_at`, and persist so a future resume
/// coordinator (Phase 2c) can resume this session. The wait policy is fixed
/// ("all bash ids must finish"), so, unlike children, no policy enum is taken.
async fn suspend_to_wait_for_bash(
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    persistence: Option<&Arc<dyn bamboo_domain::RuntimeSessionPersistence>>,
    bash_ids: Vec<String>,
) -> TurnOutcome {
    let now = Utc::now();
    let count = bash_ids.len();
    runtime_state.waiting_for_bash = Some(WaitingForBashState::for_bash(bash_ids, now));
    state_bridge::write_runtime_state(session, runtime_state);
    session.metadata.insert(
        "runtime.suspend_reason".to_string(),
        "waiting_for_bash".to_string(),
    );
    session.updated_at = now;

    if let Some(persistence) = persistence {
        if let Err(error) = persistence.save_runtime_session(session).await {
            tracing::warn!(
                "[{}] suspend-to-wait-bash failed to persist bash wait on {} shell(s): {}",
                session.id,
                count,
                error
            );
        }
    }

    TurnOutcome {
        should_break: true,
        sent_complete: false,
    }
}

/// End-of-turn safety net for background Bash shells (issue #84 Phase 2b).
///
/// A background shell (`run_in_background: true`) runs detached from the agent
/// loop, so the model can finish its turn (no tool calls) while the shell is
/// still producing output. To avoid silently dropping that background work, we
/// suspend here on the session's behalf. The opt-in is implicit: only
/// `run_in_background` shells land in the session-aware registry, so the default
/// foreground path never trips this.
///
/// Returns `Some` suspend outcome (with the durable wait persisted AND a
/// self-resume hook arranged) when it engages, or `None` to let the run
/// proceed. No-ops when no background shells are still running, a bash wait is
/// already registered, or durable backing + a resume hook are unavailable
/// (should-fix 1 — mirrors children's durability guard so a session never
/// strands itself without a resume path). This is an independent check from
/// [`maybe_suspend_for_orphaned_children`]; the call site runs the children gate
/// first, so a session already suspending for children never reaches this in the
/// same pass.
async fn maybe_suspend_for_outstanding_bash(
    session: &mut Session,
    config: &AgentLoopConfig,
    runtime_state: &mut AgentRuntimeState,
) -> Option<TurnOutcome> {
    if runtime_state.waiting_for_bash.is_some() {
        return None;
    }

    // Should-fix 1: a suspend without durable backing or a resume hook would
    // strand the session forever — the self-resume task reloads from
    // persistence, and without a wired hook no resume can ever fire.
    config.persistence.as_ref()?;
    let hook = config
        .bash_resume_hook
        .as_ref()
        .filter(|hook| hook.supports_legacy_bash())?;

    let mut bash_ids = bamboo_tools::tools::bash_runtime::running_shells_for_session(&session.id);
    if bash_ids.is_empty() {
        return None;
    }
    bash_ids.sort();
    bash_ids.dedup();

    // Blocker 1: close the snapshot→commit TOCTOU. A shell captured above may
    // finish before we commit the suspend; if ALL did, do not strand the
    // session — let the turn complete normally. The self-resume poll task
    // (arranged below) handles shells that complete AFTER the commit.
    if bamboo_tools::tools::bash_runtime::running_shells_for_session(&session.id).is_empty() {
        tracing::info!(
            "[{}] end-of-turn bash gate: all {} shell(s) finished during the snapshot window; not suspending",
            session.id,
            bash_ids.len(),
        );
        return None;
    }

    tracing::info!(
        "[{}] end-of-turn safety net: suspending to wait for {} background bash shell(s) still running",
        session.id,
        bash_ids.len(),
    );

    // Clone ids for the self-resume hook before moving them into the suspend.
    let hook_ids = bash_ids.clone();
    let outcome = suspend_to_wait_for_bash(
        session,
        runtime_state,
        config.persistence.as_ref(),
        bash_ids,
    )
    .await;

    // Blocker 2: arrange the self-resume safety net so the session is ALWAYS
    // eventually resumed once the captured shells finish. The hook polls the
    // live registry — not the one-shot BashCompleted event — so it is immune to
    // the lost-wakeup: even if a shell completes during the persist above, the
    // poll task's first check will see it as not-running and resume.
    hook.arrange_bash_self_resume(session.id.clone(), hook_ids);

    Some(outcome)
}

/// Build the guardian reviewer's task brief: the static rubric plus the active
/// task's completion criteria, the session goal, and (issue #400) the agent's
/// own final assistant message, when present.
///
/// `final_assistant_content` is READ-ONLY review context: it is folded into
/// the prompt text handed to the spawned reviewer, but the caller must NOT
/// have already persisted it into the session transcript that the reviewer
/// child forks (see [`maybe_spawn_guardian_review`] and
/// `handle_no_tool_calls`'s no-goal-loop deferral) — otherwise the reviewer
/// would see the same content twice. Blank/whitespace-only content is treated
/// as absent so an empty final turn never adds a stray, empty section.
fn build_guardian_review_prompt(
    task_context: &Option<TaskLoopContext>,
    config: &AgentLoopConfig,
    final_assistant_content: Option<&str>,
) -> String {
    let mut prompt = String::from(GUARDIAN_REVIEW_RUBRIC);

    let criteria: Vec<String> = task_context
        .as_ref()
        .and_then(|ctx| {
            ctx.items
                .iter()
                .find(|item| Some(&item.id) == ctx.active_item_id.as_ref())
        })
        .map(|item| item.completion_criteria.clone())
        .unwrap_or_default();
    if !criteria.is_empty() {
        prompt.push_str("\n\n## Completion criteria (verify EACH against real evidence)\n");
        for (idx, criterion) in criteria.iter().enumerate() {
            prompt.push_str(&format!("{}. {}\n", idx + 1, criterion));
        }
    }

    let goal = config.active_goal();
    if let Some(goal) = goal {
        prompt.push_str("\n\n## Session goal\n");
        prompt.push_str(goal);
        prompt.push('\n');
    }

    if criteria.is_empty() && goal.is_none() {
        prompt.push_str(
            "\n\n(No explicit completion criteria or goal were provided; review the diff for correctness, completeness, and obvious bugs.)\n",
        );
    }

    // Issue #400: the agent's own final assistant turn (its summary/handoff)
    // is not always visible in the forked transcript the reviewer child sees
    // — in the no-goal-loop configuration it is intentionally deferred out of
    // the parent session until AFTER the guardian gate, to avoid a resumed
    // turn re-emitting it (see `handle_no_tool_calls`). Fold it in here as
    // plain review context so the reviewer still sees what the agent actually
    // said, without persisting it anywhere.
    if let Some(content) = final_assistant_content {
        let trimmed = content.trim();
        if !trimmed.is_empty() {
            prompt.push_str(
                "\n\n## Agent's final message (context only — not yet part of the session transcript)\n",
            );
            prompt.push_str(trimmed);
            prompt.push('\n');
        }
    }

    prompt
}

/// Terminal gate (peer to [`maybe_suspend_for_orphaned_children`]): before a run
/// completes, spawn a read-only adversarial reviewer child and suspend on its
/// verdict. Returns `Some` suspend outcome when it engages a review, or `None`
/// to let the run complete — guardian inactive, the verdict already accepted the
/// work, the review budget is spent, or a spawn failure that must not strand the
/// run.
///
/// Driven by [`GuardianState`]: `None` → spawn the first review; `Pending` →
/// never double-spawn (a review is in flight, the resume path re-enters with a
/// verdict); `Reviewed` + approve → complete; `Reviewed` + reject → re-review the
/// fix until [`GuardianState::budget_exhausted`]. The budget is the hard bound on
/// the review→fix→review loop, so it always terminates.
///
/// `final_assistant_content` (issue #400) is the agent's own final assistant
/// turn, passed as READ-ONLY review context — folded into the spawned
/// reviewer's prompt via [`build_guardian_review_prompt`] but never appended
/// to `session`'s message transcript here. Callers pass `None` when the
/// content is already present in the transcript the reviewer child forks
/// (e.g. the goal-loop-active case, which adds the message before this gate
/// runs), so the reviewer never sees it twice.
async fn maybe_spawn_guardian_review(
    session: &mut Session,
    config: &AgentLoopConfig,
    task_context: &Option<TaskLoopContext>,
    runtime_state: &mut AgentRuntimeState,
    iteration: u32,
    final_assistant_content: Option<&str>,
) -> Option<TurnOutcome> {
    // Already suspended waiting on a child (orphan gate / explicit wait won).
    if runtime_state.waiting_for_children.is_some() {
        return None;
    }
    if !config.guardian_active() {
        return None;
    }
    let spawner = config.guardian_spawner.as_ref()?;
    let max_reviews = config.guardian_max_reviews();

    let mut guardian_state = ensure_guardian_state(session);
    match guardian_state.phase {
        // A review is in flight (we suspended for it); never double-spawn.
        GuardianPhase::Pending => return None,
        GuardianPhase::Reviewed => {
            if guardian_state.last_approved() {
                // Work accepted — allow completion.
                return None;
            }
            if guardian_state.budget_exhausted(max_reviews) {
                tracing::warn!(
                    "[{}] guardian: review budget ({}) exhausted with unresolved findings; allowing completion",
                    session.id,
                    max_reviews
                );
                return None;
            }
            // Rejected and budget remains → re-review the fix below.
        }
        GuardianPhase::None => {
            if guardian_state.budget_exhausted(max_reviews) {
                return None;
            }
            // First review → spawn below.
        }
    }

    // Persist the guardian config so the resumed run (driven by the completion
    // coordinator, which has no original request) re-injects it and keeps the
    // review → fix → re-review loop active across the suspend/resume boundary.
    if let Some(guardian_config) = config.guardian_config.as_ref() {
        write_guardian_config(session, guardian_config);
    }

    let review_prompt = build_guardian_review_prompt(task_context, config, final_assistant_content);
    let Some(model) = config
        .guardian_model()
        .map(str::to_string)
        .or_else(|| config.model_name.clone())
        .map(|model| model.trim().to_string())
        .filter(|model| !model.is_empty())
    else {
        // No reviewer model resolves — skip the review rather than spawning a
        // child with an empty model id, which would error out and burn the
        // review budget on a reviewer that never actually runs.
        tracing::warn!(
            "[{}] guardian: no reviewer model resolved; skipping review at this terminal",
            session.id
        );
        return None;
    };
    let disabled_tools = Some(guardian_read_only_disabled_tools());

    match spawner
        .spawn_guardian_review(session, review_prompt, model, disabled_tools)
        .await
    {
        Ok(child_id) => {
            guardian_state.record_spawn(&child_id);
            guardian_state.last_reviewed_at_round = iteration;
            let pass = guardian_state.review_count;
            write_guardian_state(session, guardian_state);
            tracing::info!(
                "[{}] guardian: spawned read-only review child {} (pass {}/{}); suspending until verdict",
                session.id,
                child_id,
                pass,
                max_reviews
            );
            Some(
                suspend_to_wait_for_children(
                    session,
                    runtime_state,
                    config.persistence.as_ref(),
                    vec![child_id],
                    ChildWaitPolicy::All,
                )
                .await,
            )
        }
        Err(error) => {
            tracing::warn!(
                "[{}] guardian: failed to spawn review child: {}; allowing completion",
                session.id,
                error
            );
            None
        }
    }
}

// ---- Metrics helpers (from round_error.rs) ----

fn map_turn_error_status(error: &AgentError) -> (MetricsRoundStatus, MetricsSessionStatus) {
    if matches!(error, AgentError::Cancelled) {
        (
            MetricsRoundStatus::Cancelled,
            MetricsSessionStatus::Cancelled,
        )
    } else {
        (MetricsRoundStatus::Error, MetricsSessionStatus::Error)
    }
}

fn record_turn_failure(
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    message_count: u32,
    round_usage: MetricsTokenUsage,
    error: &AgentError,
) {
    let (round_status, session_status) = map_turn_error_status(error);
    crate::runtime::runner::metrics_lifecycle::record_round_and_session_error(
        metrics_collector,
        round_id,
        session_id,
        message_count,
        round_status,
        round_usage,
        Some(error.to_string()),
        session_status,
    );
}

#[allow(clippy::too_many_arguments)]
fn record_task_evaluation_terminal_metrics(
    metrics_collector: Option<&MetricsCollector>,
    metrics_round_id: &str,
    metrics_started: &AtomicBool,
    metrics_terminal: &AtomicBool,
    completed_at: chrono::DateTime<Utc>,
    status: MetricsRoundStatus,
    usage: MetricsTokenUsage,
    error: Option<String>,
) {
    if !metrics_started.load(Ordering::Acquire)
        || metrics_terminal
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
    {
        return;
    }
    if let Some(metrics) = metrics_collector {
        metrics.round_completed(
            metrics_round_id.to_string(),
            completed_at,
            status,
            usage,
            0,
            0,
            error,
        );
    }
}

fn task_evaluation_result_usage(
    result: &crate::runtime::runner::task_lifecycle::AsyncTaskEvaluationResult,
) -> MetricsTokenUsage {
    let prompt_tokens = result.evaluation_result.prompt_tokens;
    let completion_tokens = result.evaluation_result.completion_tokens;
    MetricsTokenUsage {
        prompt_tokens,
        completion_tokens,
        total_tokens: prompt_tokens.saturating_add(completion_tokens),
    }
}

fn record_harvested_task_evaluation_metrics(
    metrics_collector: Option<&MetricsCollector>,
    result: &crate::runtime::runner::task_lifecycle::AsyncTaskEvaluationResult,
) {
    let (status, error) = match result.error.clone() {
        Some(error) => (MetricsRoundStatus::Error, Some(error)),
        None => (MetricsRoundStatus::Success, None),
    };
    record_task_evaluation_terminal_metrics(
        metrics_collector,
        &result.metrics_round_id,
        result.metrics_started.as_ref(),
        result.metrics_terminal.as_ref(),
        result.finished_at,
        status,
        task_evaluation_result_usage(result),
        error,
    );
}

async fn poll_completed_task_evaluation(state: &mut LoopRunState) {
    let finished = state
        .task_evaluation
        .in_flight
        .as_ref()
        .is_some_and(|in_flight| in_flight.join_handle.is_finished());
    if !finished {
        return;
    }

    let Some(in_flight) = state.task_evaluation.in_flight.take() else {
        return;
    };

    match in_flight.join_handle.await {
        Ok(Some(result)) => {
            state.task_evaluation.completed = Some(result);
        }
        Ok(None) => {
            // The run was cancelled while this task evaluation was in flight; the
            // eval future was dropped before completing, so there is no outcome
            // to apply.
            tracing::debug!(
                "[{}] Async task evaluation cancelled for round {}",
                state.session_id,
                in_flight.request.round_number
            );
            record_task_evaluation_terminal_metrics(
                state.metrics_collector.as_ref(),
                &in_flight.request.metrics_round_id,
                in_flight.metrics_started.as_ref(),
                in_flight.metrics_terminal.as_ref(),
                Utc::now(),
                MetricsRoundStatus::Cancelled,
                MetricsTokenUsage::default(),
                Some("task evaluation cancelled".to_string()),
            );
        }
        Err(error) => {
            tracing::warn!(
                "[{}] Async task evaluation join failed for round {}: {}",
                state.session_id,
                in_flight.request.round_number,
                error
            );
            record_task_evaluation_terminal_metrics(
                state.metrics_collector.as_ref(),
                &in_flight.request.metrics_round_id,
                in_flight.metrics_started.as_ref(),
                in_flight.metrics_terminal.as_ref(),
                Utc::now(),
                MetricsRoundStatus::Error,
                MetricsTokenUsage::default(),
                Some(format!("task evaluation join failed: {error}")),
            );
        }
    }
}

async fn apply_completed_task_evaluation(
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    config: &AgentLoopConfig,
    state: &mut LoopRunState,
) {
    let Some(result) = state.task_evaluation.completed.take() else {
        return;
    };

    // Apply into staged clones first. An asynchronous evaluator only publishes
    // its state after the durable Task generation compare-and-patch succeeds;
    // a conflict must not leak stale changes into the live session or its next
    // checkpoint.
    let mut staged_task_context = state.task_context.clone();
    let mut staged_session = session.clone();
    let mut apply_outcome = crate::runtime::runner::task_lifecycle::apply_task_evaluation_result(
        &mut staged_task_context,
        &mut staged_session,
        &state.session_id,
        result.clone(),
    );
    let mut apply_error = None;
    if !apply_outcome.stale && apply_outcome.applied_updates > 0 {
        if let Some(ref ctx) = staged_task_context {
            let task_list_title = result
                .task_list_title
                .clone()
                .or_else(|| {
                    staged_session
                        .task_list
                        .as_ref()
                        .map(|task_list| task_list.title.clone())
                })
                .unwrap_or_else(|| "Agent Tasks".to_string());
            let mut task_list = ctx.to_task_list_with_title(task_list_title);
            task_list.session_id.clone_from(&session.id);
            let new_version = ctx.version.to_string();
            let expected_version = result.based_on_task_context_version.to_string();
            let persisted = if let Err(error) =
                crate::runtime::runner::task_lifecycle::validate_task_progress(&task_list)
            {
                apply_error = Some(error);
                false
            } else if let Some(persistence) = config.persistence.as_ref() {
                match persistence
                    .update_task_list_control_plane_if_version(
                        &state.session_id,
                        &expected_version,
                        &result.based_on_task_list,
                        &task_list,
                        &new_version,
                    )
                    .await
                {
                    Ok(updated) => updated,
                    Err(error) => {
                        tracing::warn!(
                            "[{}] Failed to compare-and-patch evaluated Task state: {}",
                            state.session_id,
                            error
                        );
                        apply_error = Some(error.to_string());
                        false
                    }
                }
            } else {
                true
            };

            if persisted {
                let event_version = new_version.parse::<u64>().ok();
                session.set_task_list_version_meta(new_version);
                session.set_task_list(task_list.clone());
                if let Some(context) = staged_task_context.as_mut() {
                    context.session_id.clone_from(&session.id);
                    context.record_task_plan(session);
                }
                state.task_context = staged_task_context;
                let _ = event_tx
                    .send(AgentEvent::TaskListUpdated {
                        task_list,
                        version: event_version,
                    })
                    .await;
            } else if apply_error.is_none() {
                apply_outcome.stale = true;
                tracing::debug!(
                    "[{}] Dropping evaluated Task update because durable generation {} no longer matches",
                    state.session_id,
                    expected_version
                );
            }
        }
    }

    let (metrics_status, completed_at, metrics_error) = if let Some(error) = result.error.clone() {
        (MetricsRoundStatus::Error, result.finished_at, Some(error))
    } else if let Some(error) = apply_error {
        (MetricsRoundStatus::Error, Utc::now(), Some(error))
    } else if apply_outcome.stale {
        (
            MetricsRoundStatus::Cancelled,
            Utc::now(),
            Some("stale task evaluation result".to_string()),
        )
    } else {
        (MetricsRoundStatus::Success, result.finished_at, None)
    };
    record_task_evaluation_terminal_metrics(
        state.metrics_collector.as_ref(),
        &result.metrics_round_id,
        result.metrics_started.as_ref(),
        result.metrics_terminal.as_ref(),
        completed_at,
        metrics_status,
        apply_outcome.usage,
        metrics_error,
    );
}

fn spawn_task_evaluation_request(
    state: &mut LoopRunState,
    event_tx: &mpsc::Sender<AgentEvent>,
    request: crate::runtime::runner::task_lifecycle::AsyncTaskEvaluationRequest,
    llm: Arc<dyn LLMProvider>,
    cancel_token: CancellationToken,
    configured_limit: usize,
) {
    let task_round = request.round_number;
    let session_id = state.session_id.clone();
    let event_tx = event_tx.clone();
    let request_for_spawn = request.clone();
    let metrics_collector = state.metrics_collector.clone();
    let metrics_started = Arc::new(AtomicBool::new(false));
    let metrics_terminal = Arc::new(AtomicBool::new(false));
    let metrics_started_for_spawn = metrics_started.clone();
    let metrics_terminal_for_spawn = metrics_terminal.clone();
    // Thread the run's cancel token into the detached eval so a cancelled run
    // drops the in-flight LLM request future at the first await point (`None`)
    // instead of running the evaluation — and its late `TaskListUpdated` event —
    // to completion (issue #347). `biased` checks cancellation first.
    let join_handle = bamboo_tools::local_task_resources::spawn_cancellable(async move {
        tokio::select! {
            biased;
            _ = cancel_token.cancelled() => None,
            result = crate::runtime::runner::task_lifecycle::execute_async_task_evaluation(
                request_for_spawn,
                llm,
                event_tx,
                configured_limit,
                metrics_collector,
                metrics_started_for_spawn,
                metrics_terminal_for_spawn,
            ) => Some(result),
        }
    });

    tracing::debug!(
        evaluation_id = %request.evaluation_id,
        "[{}] Spawned async task evaluation for round {}",
        session_id,
        task_round
    );

    state.task_evaluation.in_flight = Some(InFlightTaskEvaluation {
        request,
        metrics_started,
        metrics_terminal,
        join_handle,
    });
}

/// Abort any in-flight async Gold/Task evaluation and clear its slot.
///
/// Called whenever a run stops. Dropping a `JoinHandle` detaches the task, so we
/// must abort unfinished evaluations even on normal completion/suspension. This
/// keeps issue #347's no-detached-request guarantee without making finalization
/// wait for an auxiliary LLM request (issue #593).
async fn abort_in_flight_evaluations(
    state: &mut LoopRunState,
    event_tx: &mpsc::Sender<AgentEvent>,
    reason: &'static str,
) {
    let mut task_was_cancelled = false;
    let mut task_generation = None;
    let mut gold_cancelled_terminal = None;
    if let Some(in_flight) = state.task_evaluation.in_flight.take() {
        task_generation = Some(in_flight.request.based_on_task_context_version);
        let was_finished = in_flight.join_handle.is_finished();
        if !was_finished {
            in_flight.join_handle.abort();
        }
        let metrics_round_id = in_flight.request.metrics_round_id.clone();
        let metrics_started = in_flight.metrics_started.clone();
        let metrics_terminal = in_flight.metrics_terminal.clone();
        // Awaiting a handle that was already finished is an immediate harvest,
        // not a provider drain. For an active handle this wait only lets Tokio
        // observe the abort. In either case the actual join outcome wins the
        // is_finished/abort race: a completed result must never be rewritten as
        // Cancelled or followed by a duplicate cancellation event.
        match in_flight.join_handle.await {
            Ok(Some(result)) => {
                record_harvested_task_evaluation_metrics(state.metrics_collector.as_ref(), &result);
            }
            Ok(None) => {
                task_was_cancelled = true;
                record_task_evaluation_terminal_metrics(
                    state.metrics_collector.as_ref(),
                    &metrics_round_id,
                    metrics_started.as_ref(),
                    metrics_terminal.as_ref(),
                    Utc::now(),
                    MetricsRoundStatus::Cancelled,
                    MetricsTokenUsage::default(),
                    Some(reason.to_string()),
                );
            }
            Err(error) if error.is_cancelled() => {
                task_was_cancelled = true;
                record_task_evaluation_terminal_metrics(
                    state.metrics_collector.as_ref(),
                    &metrics_round_id,
                    metrics_started.as_ref(),
                    metrics_terminal.as_ref(),
                    Utc::now(),
                    MetricsRoundStatus::Cancelled,
                    MetricsTokenUsage::default(),
                    Some(reason.to_string()),
                );
            }
            Err(error) => {
                tracing::warn!(
                    "[{}] Async task evaluation join failed during cleanup for round {}: {}",
                    state.session_id,
                    in_flight.request.round_number,
                    error
                );
                record_task_evaluation_terminal_metrics(
                    state.metrics_collector.as_ref(),
                    &metrics_round_id,
                    metrics_started.as_ref(),
                    metrics_terminal.as_ref(),
                    Utc::now(),
                    MetricsRoundStatus::Error,
                    MetricsTokenUsage::default(),
                    Some(format!("task evaluation join failed: {error}")),
                );
                // A panic/failure is harvested as Error and must not receive a
                // fabricated cancellation lifecycle event.
            }
        }
    }
    if let Some(in_flight) = state.gold_evaluation.in_flight.take() {
        let terminal_claimed = in_flight.terminal_claimed.clone();
        let was_finished = in_flight.join_handle.is_finished();
        if !was_finished {
            in_flight.join_handle.abort();
        }
        // As with Task evaluation, the join result is authoritative when abort
        // races natural completion. A finished Gold evaluator has already
        // emitted GoldEvaluationCompleted and must not receive a contradictory
        // cancellation lifecycle event during run cleanup.
        match in_flight.join_handle.await {
            Ok(Some(Ok(_result))) => {}
            Ok(Some(Err(error))) => {
                tracing::warn!(
                    "[{}] Async Gold evaluation refused during cleanup for round {}: {}",
                    state.session_id,
                    in_flight.request.round_number,
                    error
                );
            }
            Ok(None) => gold_cancelled_terminal = Some(terminal_claimed),
            Err(error) if error.is_cancelled() => gold_cancelled_terminal = Some(terminal_claimed),
            Err(error) => {
                tracing::warn!(
                    "[{}] Async Gold evaluation join failed during cleanup for round {}: {}",
                    state.session_id,
                    in_flight.request.round_number,
                    error
                );
                // A panic/failure is terminal in its own right; its actual join
                // outcome must never be rewritten as cancellation.
            }
        }
    }
    // Queued snapshots belong to this run. A later run rebuilds an evaluation
    // request from the current task-list generation instead of replaying stale
    // work captured before completion/suspension.
    state.task_evaluation.queued_request = None;
    state.gold_evaluation.queued_request = None;

    // A Started event may already be visible to clients. Always close that
    // lifecycle explicitly so a reconnecting/current UI never remains stuck in
    // "evaluating" after the owning run has reached a terminal/suspended state.
    if task_was_cancelled {
        let _ = event_tx
            .send(AgentEvent::TaskEvaluationCancelled {
                session_id: state.session_id.clone(),
                reason: reason.to_string(),
                generation: task_generation,
            })
            .await;
    }
    if let Some(terminal_claimed) = gold_cancelled_terminal {
        crate::runtime::gold_evaluation::emit_gold_cancelled_once(
            event_tx,
            &terminal_claimed,
            &state.session_id,
            reason,
        )
        .await;
    }
}

fn start_queued_task_evaluation_if_idle(
    state: &mut LoopRunState,
    session: &Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    main_provider: Arc<dyn LLMProvider>,
    cancel_token: CancellationToken,
    configured_limit: usize,
) {
    if state.task_evaluation.in_flight.is_some() {
        return;
    }
    let Some(queued) = state.task_evaluation.queued_request.take() else {
        return;
    };
    if !queued
        .request
        .still_current(state.task_context.as_ref(), session)
    {
        tracing::debug!(session_id = %state.session_id, "Skipping stale queued task evaluation");
        return;
    }
    let eval_provider = state
        .auxiliary_models
        .fast_model_provider
        .clone()
        .unwrap_or(main_provider);
    let model_name = state
        .auxiliary_models
        .fast_model_name
        .as_deref()
        .unwrap_or(state.model_name.as_str());
    if queued.current_provider(eval_provider, model_name).is_some() {
        spawn_task_evaluation_request(
            state,
            event_tx,
            queued.request,
            queued.provider,
            cancel_token,
            configured_limit,
        );
    } else {
        tracing::warn!(
            "[{}] Dropped queued task evaluation after its model or provider changed",
            state.session_id
        );
    }
}

fn spawn_task_evaluation_if_needed(
    turn: usize,
    session: &Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    config: &AgentLoopConfig,
    state: &mut LoopRunState,
    llm: Arc<dyn LLMProvider>,
    cancel_token: CancellationToken,
) -> Result<(), AgentError> {
    // Gate: evaluate only when the Task tool structurally rewrote the list this
    // turn. The flag is set in `maybe_handle_taskwrite`, so an evaluation fires
    // once per Task-tool write rather than every round of tool activity (which
    // bumps `TaskLoopContext::version` without changing the plan). A task list
    // that never went through the Task tool is never auto-evaluated.
    if config.ticket_worker_plan.is_some() {
        // The legacy evaluator writes Session/root control planes. New Ticket
        // plans change only through their authority-bound Task port.
        if let Some(ctx) = state.task_context.as_mut() {
            ctx.task_list_dirty = false;
        }
        return Ok(());
    }
    let task_list_dirty = state
        .task_context
        .as_ref()
        .is_some_and(|ctx| ctx.task_list_dirty);
    if !task_list_dirty {
        return Ok(());
    }
    if let Some(ctx) = state.task_context.as_mut() {
        ctx.task_list_dirty = false;
    }

    let eval_model = state
        .auxiliary_models
        .fast_model_name
        .as_deref()
        .or(Some(state.model_name.as_str()));
    let request = crate::runtime::runner::task_lifecycle::build_async_task_evaluation_request(
        &state.task_context,
        session,
        &state.session_id,
        turn + 1,
        eval_model,
        config.reasoning_effort,
        crate::runtime::stream::handler::StreamTimeoutContext::new(
            config.stream_timeout,
            config.provider_name.as_deref(),
            eval_model,
        ),
    )?;
    let Some(request) = request else {
        return Ok(());
    };

    if state.task_evaluation.in_flight.is_some() {
        let model_name = request.model_name.clone();
        state.task_evaluation.queued_request = QueuedEvaluation::new(request, llm, model_name);
        if state.task_evaluation.queued_request.is_some() {
            tracing::debug!(
                "[{}] Queued latest async task evaluation for round {}",
                state.session_id,
                turn + 1
            );
        } else {
            tracing::warn!(
                "[{}] Could not bind the queued task evaluation to a stable provider",
                state.session_id
            );
        }
        return Ok(());
    }

    spawn_task_evaluation_request(
        state,
        event_tx,
        request,
        llm,
        cancel_token,
        config.auxiliary_evaluation_max_concurrency,
    );
    Ok(())
}

pub(super) fn refresh_auxiliary_models_for_round(
    state: &mut LoopRunState,
    config: &AgentLoopConfig,
) {
    state.auxiliary_models = resolve_auxiliary_models(config);
    state.runtime_state.llm.fast_model_name = state.auxiliary_models.fast_model_name.clone();
    state.runtime_state.llm.background_model_name =
        state.auxiliary_models.background_model_name.clone();
}

// ---- No-tool-calls path (from round_flow/no_tool_calls.rs) ----

fn assistant_with_visible_identity(
    message: Message,
    visible_message: Option<VisibleMessageIdentity>,
) -> Message {
    match visible_message {
        Some(identity) => identity.apply_to(message),
        None => message,
    }
}

fn commit_assistant_message(
    session: &mut Session,
    message: Message,
    native_items: &mut Option<Vec<ProviderTranscriptItem>>,
) -> Result<(), AgentError> {
    let anchor = message.id.clone();
    let previous_updated_at = session.updated_at;
    session.add_message(message);
    let Some(items) = native_items.take().filter(|items| !items.is_empty()) else {
        return Ok(());
    };
    if let Err(error) = session.append_provider_transcript_group(&anchor, None, items) {
        if session
            .messages
            .last()
            .is_some_and(|message| message.id == anchor)
        {
            session.messages.pop();
            session.updated_at = previous_updated_at;
        }
        return Err(AgentError::LLM(format!(
            "provider-native transcript group rejected: {error}"
        )));
    }
    Ok(())
}

/// Record failed requests outside the callable tool list at the same durable
/// boundary as their usable siblings. Preserve any provider-native anchor.
fn commit_tool_call_checkpoint(
    session: &mut Session,
    mut assistant: Message,
    native_items: &mut Option<Vec<ProviderTranscriptItem>>,
    rejected: &[&bamboo_domain::ToolCall],
) -> Result<(), AgentError> {
    if rejected.is_empty() {
        return commit_assistant_message(session, assistant, native_items);
    }

    let mut failures = Vec::with_capacity(rejected.len());
    let mut notice = Vec::with_capacity(rejected.len());
    for call in rejected {
        failures.push(serde_json::json!({
            "id": call.id, "name": call.function.name, "reason": "invalid_arguments"
        }));
        let error =
            crate::runtime::runner::tool_execution::invalid_arguments_message(&call.function.name);
        notice.push(format!("{error} (call ID {:?})", call.id));
    }
    let mut failure_message = Message::user(notice.join("\n"));
    failure_message.metadata = Some(serde_json::json!({
        "invalid_tool_calls": failures, "hidden_from_ui": true,
        "runtime_kind": bamboo_domain::INVALID_TOOL_CALLS_RUNTIME_KIND
    }));
    if assistant.tool_calls.as_ref().is_none_or(Vec::is_empty) {
        // Messages treats a trailing assistant as prefill. Without callable
        // results the runtime notice supplies the user turn for the retry.
        if assistant.content.trim().is_empty() {
            // Keep the original assistant ID and reasoning. Its normalized
            // replay also needs content when thinking is disabled or unsigned.
            assistant.content = "The tool arguments in this response could not be parsed.".into();
        }
        commit_assistant_message(session, assistant, native_items)?;
        session.add_message(failure_message);
    } else {
        // Keep usable calls adjacent to their results, including when native
        // replay replaces their assistant. Commit both messages as one unit.
        // Bind the synthetic row from this Assistant. The user row alone
        // must not be able to opt into mixed-checkpoint handling.
        if let Some(metadata) = assistant
            .metadata
            .get_or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
        {
            metadata.insert(
                "invalid_tool_notice_id".into(),
                serde_json::json!(failure_message.id),
            );
        }
        let previous_updated_at = session.updated_at;
        session.add_message(failure_message);
        if let Err(error) = commit_assistant_message(session, assistant, native_items) {
            session.messages.pop();
            session.updated_at = previous_updated_at;
            return Err(error);
        }
    }
    // A stored Responses turn still contains the rejected provider call. The
    // next request must replay the history that this checkpoint actually saved.
    session.metadata.remove("responses.previous_response_id");
    Ok(())
}

/// Record the terminal `Complete` round metrics for a no-tool-calls turn. Shared
/// by the gold-continue and the completion branches of [`handle_no_tool_calls`].
fn record_no_tool_calls_round_completed(
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    session: &Session,
    round_usage: MetricsTokenUsage,
) {
    crate::runtime::runner::metrics_lifecycle::record_round_completed(
        metrics_collector,
        round_id,
        session_id,
        session.messages.len() as u32,
        MetricsRoundStatus::Success,
        round_usage,
        session
            .token_usage
            .as_ref()
            .map(|usage| usage.prompt_cached_tool_outputs)
            .unwrap_or(0)
            .min(u32::MAX as usize) as u32,
        session
            .token_usage
            .as_ref()
            .map(|usage| usage.prompt_cached_tool_tokens_saved)
            .unwrap_or(0),
        None,
    );
}

/// Handle a terminal round where the model emitted NO tool calls.
///
/// Gate ordering (issue #343): the goal-continuation (Gold) gate is evaluated
/// FIRST, before the guardian review gate.
///
/// * When an autonomous goal loop is active and the objective is not yet met, the
///   Gold gate injects a hidden continuation and the run keeps working WITHOUT
///   touching the guardian — so a premature terminal never spends a bounded
///   guardian review (spawn + durable suspend/resume + LLM cost) reviewing an
///   INCOMPLETE state the goal loop already knows is not done.
/// * Only once Gold decides to STOP (the goal is met, or no goal loop is
///   configured) does the guardian review gate run, so the reviewer always sees
///   the genuinely-final state. When the guardian approves (or is inactive / out
///   of budget) the run emits its single terminal `Complete`.
///
/// Preserved cases: with no goal loop configured Gold is a trivial `Stop`, so the
/// guardian runs exactly as before; with no guardian configured the goal loop
/// runs exactly as before.
#[allow(clippy::too_many_arguments)]
async fn handle_no_tool_calls_with_native(
    mut assistant: Message,
    private_delivery: bool,
    prompt_tokens: u64,
    completion_tokens: u64,
    round_usage: MetricsTokenUsage,
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    event_tx: &mpsc::Sender<AgentEvent>,
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    config: &AgentLoopConfig,
    task_context: &Option<TaskLoopContext>,
    eval_model: &str,
    iteration: u32,
    main_llm: Arc<dyn LLMProvider>,
    gold_llm: Arc<dyn LLMProvider>,
    provider_transcript_items: Vec<ProviderTranscriptItem>,
    evidence_llm: Arc<dyn LLMProvider>,
    cancel_token: &CancellationToken,
    mention_continuation: Option<&mut bool>,
    goal_no_progress_limit: bool,
    deferred_usage: Option<&mut Option<TokenUsage>>,
    final_reply_id: &mut Option<String>,
) -> Result<TurnOutcome, AgentError> {
    // The Gold judge reads the recent transcript, so when the goal loop is active
    // the assistant's final turn must be in the session BEFORE the gate runs
    // (matching the pre-#343 add-before-gold order). When no goal loop is active
    // the gate is a trivial `Stop` that reads nothing; in that case defer adding
    // the message until the run actually completes, so a guardian suspend on the
    // Stop path does NOT persist a message the resumed turn re-emits — preserving
    // the exact pre-#343 no-goal guardian behavior (the guardian ran before the
    // assistant message was appended).
    let add_message_before_gold =
        config.goal_loop_active() || config.effective_counted_loop().is_some();
    let answer_id = assistant.id.clone();
    if private_delivery {
        // Keep the provider's pending answer available to existing hooks and
        // terminal gates. Only the run owner projects a visible delivery.
        assistant.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
    }
    let mut deferred_assistant_message = Some(assistant);
    let buffered_candidate =
        (config.features_final_evidence_check && !private_delivery).then(|| {
            deferred_assistant_message
                .as_ref()
                .expect("candidate exists")
                .clone()
        });
    let mut native_items = Some(provider_transcript_items);
    if add_message_before_gold {
        if let Some(message) = deferred_assistant_message.take() {
            commit_assistant_message(session, message, &mut native_items)?;
        }
    }

    // Counted repetition is a peer terminal gate inside this same owner. Gold
    // combinations are rejected at startup; no judge is added by this gate.
    if config.effective_counted_loop().is_some() && cancel_token.is_cancelled() {
        return Err(AgentError::Cancelled);
    }
    let counted_decision =
        crate::runtime::counted_loop::terminal(session, config, cancel_token).await?;
    if config.effective_counted_loop().is_some() && cancel_token.is_cancelled() {
        return Err(AgentError::Cancelled);
    }
    match counted_decision {
        crate::runtime::counted_loop::TerminalDecision::Continue => {
            if let Some(message) = buffered_candidate.as_ref() {
                publish_buffered_message(event_tx, message).await;
            }
            record_no_tool_calls_round_completed(
                metrics_collector,
                round_id,
                session_id,
                session,
                round_usage,
            );
            return Ok(TurnOutcome {
                should_break: false,
                sent_complete: false,
            });
        }
        crate::runtime::counted_loop::TerminalDecision::Stop => {
            if let Some(message) = buffered_candidate.as_ref() {
                publish_buffered_message(event_tx, message).await;
            }
            if !private_delivery {
                *final_reply_id = Some(answer_id);
            }
            record_no_tool_calls_round_completed(
                metrics_collector,
                round_id,
                session_id,
                session,
                round_usage,
            );
            return Ok(TurnOutcome {
                should_break: true,
                sent_complete: false,
            });
        }
        crate::runtime::counted_loop::TerminalDecision::Finalize => {}
    }

    // Terminal goal gate FIRST (issue #343): when an autonomous goal is active,
    // decide whether to keep working toward it INSTEAD of completing. The agent
    // self-reports completion via `update_goal`, and a side-channel Gold
    // double-check verifies the objective before the run actually stops. Running
    // this inside the loop keeps `is_running` accurate and the SSE stream open
    // until the Goal has either been verified or reached a stopping condition.
    let decision = evaluate_gold_terminal(
        session,
        task_context,
        config,
        eval_model,
        config.reasoning_effort,
        session_id,
        iteration,
        goal_no_progress_limit,
        if config.auxiliary_model_resolver.is_some() {
            main_llm.clone()
        } else {
            gold_llm
        },
        event_tx,
    )
    .await;

    if let GoldTerminalDecision::Continue { continuation_count } = decision {
        if let Some(message) = buffered_candidate.as_ref() {
            publish_buffered_message(event_tx, message).await;
        }
        tracing::info!(
            "[{}] Goal terminal gate: continuing toward goal (continuation {})",
            session_id,
            continuation_count
        );
        record_no_tool_calls_round_completed(
            metrics_collector,
            round_id,
            session_id,
            session,
            round_usage,
        );
        return Ok(TurnOutcome {
            should_break: false,
            sent_complete: false,
        });
    }

    // Only a natural, unowned idle transition can be reconsidered. Never
    // override Gold, counted repetition, explicit waits or budget finalization.
    if !add_message_before_gold
        && !private_delivery
        && !goal_no_progress_limit
        && config.paced_loop_turn.is_none()
        && config.run_deadline.is_none()
        && config.run_budget == Default::default()
        && runtime_state.plan_mode.is_none()
        && !session.has_runtime_wait()
        && !session.has_pending_question()
        && !runtime_state.has_background_wait()
        && runtime_state.waiting_for_children.is_none()
        && bamboo_orchestration::autonomy::tracking(session)
    {
        use bamboo_orchestration::autonomy::Decision;
        if let Some(host) = config
            .bash_resume_hook
            .as_ref()
            .filter(|hook| hook.supports_conditions() && config.persistence.is_some())
            .and_then(|hook| hook.condition_host())
        {
            let next = tokio::select! {
                biased;
                _=cancel_token.cancelled()=>return Err(AgentError::Cancelled),
                result=tokio::time::timeout(Duration::from_secs(3),host.objective_decision(session))=>result.unwrap_or(Decision::Stop)
            };
            if !matches!(next, Decision::Stop) {
                if cancel_token.is_cancelled() {
                    return Err(AgentError::Cancelled);
                }
                if let Some(message) = deferred_assistant_message.take() {
                    commit_assistant_message(session, message, &mut native_items)?;
                }
                if let Some(message) = buffered_candidate.as_ref() {
                    publish_buffered_message(event_tx, message).await;
                }
                let waiting = match next {
                    Decision::Reconsider(reason) => {
                        let mut message = Message::user(reason);
                        message.metadata = Some(
                            serde_json::json!({"hidden_from_ui":true,"runtime_kind":"objective_reconsider"}),
                        );
                        session.add_message(message);
                        false
                    }
                    Decision::Await(plan) => {
                        suspend_for_conditions(session, config, runtime_state, plan).await?;
                        true
                    }
                    Decision::Stop => unreachable!(),
                };
                record_no_tool_calls_round_completed(
                    metrics_collector,
                    round_id,
                    session_id,
                    session,
                    round_usage,
                );
                return Ok(TurnOutcome {
                    should_break: waiting,
                    sent_complete: false,
                });
            }
        }
    }

    // Gold has decided to stop. Adversarial guardian review: before
    // completing, spawn a read-only reviewer child to verify the work and suspend
    // until its verdict returns. `maybe_spawn_guardian_review` returns `Some` when
    // it engages a review (spawn + suspend); it is inert unless a guardian config
    // + spawner are wired (`config.guardian_active()`).
    //
    // Issue #400: when the assistant message is still deferred (no goal loop —
    // it was never added to `session` above), hand its content to the guardian
    // as read-only review context so the reviewer sees the agent's own final
    // summary/handoff even though the transcript it forks does not contain it
    // yet. When the message WAS already added (goal loop active), pass `None`
    // — it is already in the forked transcript, so adding it again here would
    // duplicate it in the reviewer's context.
    let final_assistant_content_for_guardian = deferred_assistant_message
        .as_ref()
        .map(|message| message.content.as_str());
    if let Some(review) = maybe_spawn_guardian_review(
        session,
        config,
        task_context,
        runtime_state,
        iteration,
        final_assistant_content_for_guardian,
    )
    .await
    {
        if let Some(message) = buffered_candidate.as_ref() {
            publish_buffered_message(event_tx, message).await;
        }
        // Suspended on the guardian verdict. In the no-goal case the assistant
        // message was intentionally not appended yet (the resumed turn re-emits
        // it), so nothing to roll back here.
        return Ok(review);
    }

    // Guardian approved, inactive, or out of budget → complete the run.
    const MAX_STOP_HOOK_CONTINUATIONS: u8 = 5;

    if config
        .hook_runner
        .has_hooks_for(AgentHookPoint::BeforeFinalize)
    {
        let outcome = config
            .hook_runner
            .run_hooks_with_inputs(
                AgentHookPoint::BeforeFinalize,
                &HookPayload::Finalize {
                    stop_hook_active: runtime_state.stop_hook_forced_continuations > 0,
                },
                session,
                runtime_state,
                Some(event_tx),
                bamboo_hooks::portable::PortableInputs {
                    final_assistant_content: final_assistant_content_for_guardian,
                    ..Default::default()
                },
            )
            .await;
        if let HookResult::Deny { reason } = &outcome.decision {
            if runtime_state.stop_hook_forced_continuations < MAX_STOP_HOOK_CONTINUATIONS {
                runtime_state.stop_hook_forced_continuations += 1;
                if let Some(message) = deferred_assistant_message.take() {
                    commit_assistant_message(session, message, &mut native_items)?;
                }
                if let Some(message) = buffered_candidate.as_ref() {
                    publish_buffered_message(event_tx, message).await;
                }
                let extra_context = outcome
                    .injected_contexts
                    .iter()
                    .map(|context| context.trim())
                    .filter(|context| !context.is_empty())
                    .collect::<Vec<_>>()
                    .join("\n\n");
                let context_suffix = if extra_context.is_empty() {
                    String::new()
                } else {
                    format!("\n\nAdditional hook context:\n{extra_context}")
                };
                let mut continuation = Message::user(format!(
                    "A Stop lifecycle hook requires another work round ({}/{}): {}{}\n\nContinue working and address this feedback before attempting to finish again.",
                    runtime_state.stop_hook_forced_continuations,
                    MAX_STOP_HOOK_CONTINUATIONS,
                    reason.trim(),
                    context_suffix,
                ));
                continuation.metadata = Some(serde_json::json!({
                    "runtime_kind": "stop_hook_continuation"
                }));
                session.add_message(continuation);
                state_bridge::write_runtime_state(session, runtime_state);
                record_no_tool_calls_round_completed(
                    metrics_collector,
                    round_id,
                    session_id,
                    session,
                    round_usage,
                );
                return Ok(TurnOutcome {
                    should_break: false,
                    sent_complete: false,
                });
            }
            tracing::warn!(
                "[{}] Stop hook continuation cap ({}) reached; ignoring further block",
                session_id,
                MAX_STOP_HOOK_CONTINUATIONS
            );
            session.metadata.insert(
                "runtime.completion_reason".to_string(),
                "stop_hook_continuation_cap".to_string(),
            );
        } else {
            let hook_result = crate::runtime::hooks::apply_hook_outcome(
                AgentHookPoint::BeforeFinalize,
                outcome,
                session,
                runtime_state,
            );
            state_bridge::write_runtime_state(session, runtime_state);
            hook_result?;
        }
    }

    let mut complete_usage = MetricsTokenUsage {
        prompt_tokens,
        completion_tokens,
        total_tokens: prompt_tokens.saturating_add(completion_tokens),
    };
    if let Some(mut answer) = buffered_candidate {
        // A live resolver supplies one fresh Fast pair. If its provider is a
        // local rejection sentinel, keep it even when the name is absent.
        // SDK callers without a live resolver retain their supplied pair.
        let (evidence_llm, evidence_model) = if config.auxiliary_model_resolver.is_some() {
            let auxiliary = config.resolve_auxiliary_models();
            (
                auxiliary
                    .fast_model_provider
                    .unwrap_or_else(|| main_llm.clone()),
                auxiliary.fast_model_name.unwrap_or_else(|| {
                    config
                        .model_name
                        .clone()
                        .unwrap_or_else(|| session.model.clone())
                }),
            )
        } else {
            (evidence_llm, eval_model.to_string())
        };
        let check = super::final_answer::check(
            session,
            runtime_state,
            &mut answer,
            config,
            evidence_llm,
            &evidence_model,
            cancel_token,
            metrics_collector,
            round_id,
            round_usage,
        )
        .await;
        let check = match check {
            Ok(check) => check,
            Err(error) => {
                if add_message_before_gold {
                    session.messages.retain(|message| message.id != answer.id);
                    session.updated_at = Utc::now();
                }
                reset_final_answer_context(session);
                return Err(error);
            }
        };
        complete_usage.add_assign_durable(check.usage);
        if check.revised {
            if let Some(message) = deferred_assistant_message.as_mut() {
                *message = answer.clone();
            } else {
                let stored = session
                    .messages
                    .iter_mut()
                    .find(|message| message.id == answer.id)
                    .ok_or_else(|| {
                        AgentError::LLM("final candidate is no longer present".to_string())
                    })?;
                *stored = answer.clone();
                session.updated_at = Utc::now();
            }
            // Provider envelopes and previous_response_id still describe the
            // original answer. Rebuild both context lanes from canonical text.
            native_items = None;
            reset_final_answer_context(session);
        }
        publish_buffered_message(event_tx, &answer).await;
    }
    if let Some(message) = deferred_assistant_message.take() {
        commit_assistant_message(session, message, &mut native_items)?;
    }
    // A wake can arrive during the last provider request. Keep the answer and
    // its native transcript, but let the ordinary next prelude admit the batch
    // before publishing any final candidate or Complete. At most once per run.
    if let Some(available) = mention_continuation {
        if *available && !private_delivery && !add_message_before_gold && !goal_no_progress_limit {
            let ready = tokio::select! {
                biased;
                _ = cancel_token.cancelled() => return Err(AgentError::Cancelled),
                ready = should_continue_for_mention(session, runtime_state, config, iteration) => ready,
            };
            if ready {
                *available = false;
                record_no_tool_calls_round_completed(
                    metrics_collector,
                    round_id,
                    session_id,
                    session,
                    round_usage,
                );
                return Ok(TurnOutcome {
                    should_break: false,
                    sent_complete: false,
                });
            }
        }
    }
    if !private_delivery {
        record_root_final_message_candidate(session, config, &answer_id);
        *final_reply_id = Some(answer_id);
    }
    let usage = to_event_token_usage(
        complete_usage.prompt_tokens,
        complete_usage.completion_tokens,
    );
    // Counted publication belongs to the outer runner, after AfterRound,
    // normal finalization and the terminal LoopState checkpoint all succeed.
    let defer_complete = super::defers_terminal_complete(config);
    if !defer_complete {
        if let Some(pending_usage) = deferred_usage {
            *pending_usage = Some(usage);
        } else {
            let _ = event_tx.send(AgentEvent::Complete { usage }).await;
        }
    }
    record_no_tool_calls_round_completed(
        metrics_collector,
        round_id,
        session_id,
        session,
        round_usage,
    );
    Ok(TurnOutcome {
        should_break: true,
        sent_complete: !defer_complete,
    })
}

async fn should_continue_for_mention(
    session: &Session,
    runtime: &AgentRuntimeState,
    config: &AgentLoopConfig,
    iteration: u32,
) -> bool {
    if config.paced_loop_turn.is_some()
        || config
            .run_budget
            .max_rounds
            .is_some_and(|cap| iteration >= cap)
        || check_run_budget_exceeded(&runtime.round, &config.run_budget).is_some()
        || config
            .run_deadline
            .is_some_and(|d| d.remaining() <= d.delivery_reserve())
        || session.has_runtime_wait()
        || session.has_pending_question()
        || runtime.suspension.is_some()
        || runtime.waiting_for_children.is_some()
        || runtime.has_background_wait()
        || runtime
            .plan_mode
            .as_ref()
            .is_some_and(|plan| plan.status == bamboo_domain::PlanModeStatus::AwaitingApproval)
        || crate::ticket_runtime::is_managed_work_root(session)
    {
        return false;
    }
    let (Some(persistence), Some(storage), Some(inbox)) =
        (&config.persistence, &config.storage, &config.session_inbox)
    else {
        return false;
    };
    let Some(owner) = persistence.root_actor_writer() else {
        return false;
    };
    // An exact-receipt run cannot admit ordinary inputs in its next prelude.
    if persistence.root_inbox_receipt().is_some()
        || config
            .guidance_active_run_id
            .as_deref()
            .is_some_and(|id| id != owner.fence.run_id)
    {
        return false;
    }
    let Ok(bound) = storage.bind_root_actor_inbox(&owner, inbox.clone()) else {
        return false;
    };
    match bound
        .has_ready_discussion_mention(session, crate::SessionRepository::ROOT_INBOX_BATCH)
        .await
    {
        Ok(ready) => ready,
        Err(error) => {
            tracing::debug!(session_id = %session.id, %error, "Deferring discussion Inbox check to normal recovery");
            false
        }
    }
}

fn record_root_final_message_candidate(
    session: &mut Session,
    config: &AgentLoopConfig,
    answer_id: &str,
) {
    if let Some(owner) = config
        .persistence
        .as_ref()
        .and_then(|persistence| persistence.root_actor_writer())
        .filter(|owner| {
            owner.fence.actor_id.as_str() == session.id && owner.created_at == session.created_at
        })
    {
        // Stop/AfterRound hooks can append context. Bind the exact accepted
        // answer, including any revision made by the final evidence check.
        session.root_final_message_candidate = session
            .messages
            .iter()
            .rev()
            .find(|message| message.id == answer_id)
            .and_then(RootFinalMessageReference::capture)
            .map(|message| {
                Box::new(RootFinalMessageCandidate {
                    run_id: owner.fence.run_id,
                    message,
                })
            });
    }
}

fn reset_final_answer_context(session: &mut Session) {
    session.metadata.remove("responses.previous_response_id");
    session.reset_model_context_epoch(
        bamboo_domain::session::model_context::ModelContextResetReason::ExplicitHistoryRewrite,
    );
}

async fn publish_buffered_message(event_tx: &mpsc::Sender<AgentEvent>, message: &Message) {
    crate::runtime::stream::handler::publish_buffered_response(
        event_tx,
        &VisibleMessageIdentity {
            message_id: message.id.clone(),
            created_at: message.created_at,
        },
        &message.content,
        message.reasoning.as_deref(),
    )
    .await;
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn handle_no_tool_calls(
    content: String,
    reasoning: Option<String>,
    reasoning_signature: Option<String>,
    prompt_tokens: u64,
    completion_tokens: u64,
    round_usage: MetricsTokenUsage,
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    event_tx: &mpsc::Sender<AgentEvent>,
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    config: &AgentLoopConfig,
    task_context: &Option<TaskLoopContext>,
    eval_model: &str,
    iteration: u32,
    llm: Arc<dyn LLMProvider>,
) -> Result<TurnOutcome, AgentError> {
    handle_no_tool_calls_with_native(
        Message::assistant_with_reasoning(content, None, reasoning)
            .with_reasoning_signature(reasoning_signature),
        false,
        prompt_tokens,
        completion_tokens,
        round_usage,
        session,
        runtime_state,
        event_tx,
        metrics_collector,
        round_id,
        session_id,
        config,
        task_context,
        eval_model,
        iteration,
        llm.clone(),
        llm.clone(),
        Vec::new(),
        llm,
        &CancellationToken::new(),
        None,
        false,
        None,
        &mut None,
    )
    .await
}

// ---- Tool-calls path (from round_flow/tool_calls.rs) ----

async fn suspend_for_conditions(
    session: &mut Session,
    config: &AgentLoopConfig,
    runtime: &mut AgentRuntimeState,
    plan: bamboo_domain::ConditionWait,
) -> Result<(), AgentError> {
    let Some((hook, store)) = config
        .bash_resume_hook
        .as_ref()
        .filter(|h| h.supports_conditions())
        .zip(config.persistence.as_ref())
    else {
        return Err(AgentError::Tool("No condition monitor".into()));
    };
    if runtime.has_background_wait()
        || runtime.waiting_for_children.is_some()
        || session.has_pending_question()
    {
        return Err(AgentError::Tool(
            "Condition wait conflicted with another suspension".into(),
        ));
    }
    let now = Utc::now();
    let wait = bamboo_domain::ConditionSuspension {
        request: plan,
        registered_at: now,
    };
    let mut state = runtime.clone();
    state.status = AgentStatusState::Suspended;
    state.suspension = Some(SuspensionState {
        reason: "waiting_for_conditions".into(),
        suspended_at: now,
        resumable: true,
        hook_point: Some("AfterToolExecution".into()),
    });
    state.waiting_for_conditions = Some(Box::new(wait.clone()));
    let mut candidate = session.clone();
    if wait.request.delivery_task.is_some() {
        bamboo_orchestration::delivery_targets::register(&mut candidate, &wait.request, now)
            .ok_or_else(|| AgentError::Tool("Delivery task or required checks changed".into()))?;
    }
    state_bridge::write_runtime_state(&mut candidate, &state);
    candidate.metadata.insert(
        "runtime.suspend_reason".into(),
        "waiting_for_conditions".into(),
    );
    candidate.updated_at = now;
    store
        .save_runtime_session(&mut candidate)
        .await
        .map_err(|e| AgentError::Tool(format!("Could not persist condition wait: {e}")))?;
    *session = candidate;
    *runtime = state;
    hook.arrange_condition_wait(session, wait);
    Ok(())
}

struct ToolTurn {
    outcome: TurnOutcome,
    observation: Option<Observation>,
    unloaded: Option<String>,
}

enum DiscoveryCorrection {
    MixedBatch,
    Unloaded(String),
}

// Count only whole rounds refused by the same admission snapshot. An
// unrelated success, a disabled name or a native search must not redirect
// the next request. Multiple calls in one batch still count as one round.
fn unloaded_fallback_batch(
    session: &Session,
    callable: &EffectiveCallableSet,
    calls: &[bamboo_domain::ToolCall],
) -> Option<String> {
    session.supervisor_incarnation_id()?;
    let target = |call: &bamboo_domain::ToolCall| {
        let (name, search) =
            callable.unloaded_deferred_tool(session.session_version, &call.function.name)?;
        (search == bamboo_domain::DeferredToolSearch::Fallback).then_some(name)
    };
    let (first, rest) = calls.split_first()?;
    let name = target(first)?;
    rest.iter()
        .all(|call| target(call).as_ref() == Some(&name))
        .then_some(name)
}

#[allow(clippy::too_many_arguments)]
async fn handle_tool_calls_path(
    frame: &crate::runtime::runner::round_frame::RoundFrame<'_>,
    stream_output: StreamHandlingOutput,
    mut round_usage: MetricsTokenUsage,
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    policy_guard: &mut crate::runtime::runner::tool_execution::ToolPolicyGuard,
    auxiliary_models: &crate::runtime::config::AuxiliaryModelConfig,
    model_name: &str,
    task_context: &mut Option<TaskLoopContext>,
    cancel_token: &CancellationToken,
    output_limit_recovery: bool,
    tool_dispatch: &RoundToolDispatch,
    mut observation: Option<&mut ObservationReceipt>,
) -> Result<ToolTurn, AgentError> {
    use crate::runtime::runner::tool_execution::ToolBoundary;
    // The receipt policy is only about statistics. Decide transcript durability
    // here, against the actual response and the current permission posture.
    let admission =
        if observation.is_some() && Observation::candidate(frame.config, session, &stream_output) {
            let boundary =
                ToolBoundary::before_dispatch(frame, session, runtime_state, cancel_token).await?;
            Observation::admit(frame.config, frame.tools, session, &stream_output)
                .map(|round| (boundary, round))
        } else {
            None
        };
    // A live permission change or transformed response can invalidate the
    // preliminary classification. Rejoin before appending a durable intent.
    if admission.is_none() {
        if let Some(receipt) = observation.as_deref_mut() {
            receipt.settle().await?;
        }
    }
    let reasoning = (!stream_output.reasoning_content.trim().is_empty())
        .then_some(stream_output.reasoning_content);
    // The signature only ever covers the reasoning text, so it rides along only
    // when the reasoning itself is persisted (#520).
    let reasoning_signature = reasoning
        .as_ref()
        .and_then(|_| stream_output.reasoning_signature.clone());
    let mut usable = Vec::with_capacity(stream_output.tool_calls.len());
    let mut rejected = Vec::new();
    for call in &stream_output.tool_calls {
        // Admission already checked the exact argument bytes for every sibling.
        if admission.is_some()
            || crate::runtime::runner::tool_execution::streamed_arguments_are_executable(
                &call.function.arguments,
            )
        {
            usable.push(call.clone());
        } else {
            rejected.push(call);
        }
    }
    let mut native_items = Some(stream_output.provider_transcript_items);
    let mut assistant = assistant_with_visible_identity(
        Message::assistant_with_reasoning(
            stream_output.content,
            (!usable.is_empty()).then_some(usable),
            reasoning,
        )
        .with_reasoning_signature(reasoning_signature),
        stream_output.visible_message,
    );
    if let Some(origin) = tool_dispatch.host_tool_origin {
        assistant.metadata = Some(serde_json::json!({"tool_origin":origin}));
    }
    let hosted_anchor = if native_items.iter().flatten().any(|item| {
        item.kind() == ProviderTranscriptItemKind::OpenAiToolSearchOutput
            && item.origin() == ProviderTranscriptOrigin::Provider
    }) && !frame.llm.uses_client_tool_search().await
    {
        Some(assistant.id.clone())
    } else {
        None
    };
    commit_tool_call_checkpoint(session, assistant, &mut native_items, &rejected)?;

    // Only a fully admitted native read can carry the first window across
    // the in-memory append. A durable write can adopt other control fields.
    let (boundary, recoverable) = if let Some((boundary, round)) = admission {
        tracing::debug!(target:"bamboo.session_persistence",phase="observation_intent_deferred",
            calls=stream_output.tool_calls.len(), "Deferring native observation until paired");
        (boundary, Some(round))
    } else {
        if let Some(persistence) = frame.config.persistence.as_ref() {
            let result = if SessionCallerReference::from(&*session).is_ordinary_root() {
                persistence.checkpoint_runtime_session(session).await
            } else {
                persistence.save_runtime_session(session).await
            };
            result.map_err(|error| {
                AgentError::Tool(format!(
                    "assistant tool-call checkpoint could not be persisted: {error}"
                ))
            })?;
        }
        let boundary =
            ToolBoundary::before_dispatch(frame, session, runtime_state, cancel_token).await?;
        (boundary, None)
    };

    let mut tool_schemas =
        resolve_available_tool_schemas_for_session(frame.config, frame.tools.as_ref(), session);
    tool_schemas.retain(|live| {
        tool_dispatch
            .catalog
            .iter()
            .any(|offered| offered.function.name == live.function.name)
    });
    if uses_sticky_fallback(tool_dispatch.mode) {
        scope_sticky_dispatch(
            session,
            frame.config,
            &mut tool_schemas,
            &stream_output.tool_calls,
        )
        .await;
    }
    let mut effective_callable_set = effective_callable_set_with_response(
        session,
        &tool_schemas,
        tool_dispatch.mode,
        hosted_anchor
            .as_deref()
            .map(|anchor| (anchor, tool_dispatch.catalog.as_slice())),
    );
    if !tool_dispatch.fallback_discovery {
        effective_callable_set.restrict_fallback_discovery();
    }

    let transcript = &session.provider_transcript;
    if let Some(previous_epoch) = policy_guard.observe_history_loading(
        tool_dispatch.mode,
        &effective_callable_set,
        transcript.epoch(),
    ) {
        tracing::info!(
            session_id = %session.id,
            tool_name = "session_history",
            previous_epoch,
            epoch = transcript.epoch(),
            last_reset = ?transcript.last_reset_reason(),
            "Native history tool requires rediscovery after transcript reset"
        );
    }

    // Tool execution can block for a long time (up to parallel_batch_timeout_secs,
    // default 300s, and per_tool_timeout_secs for single tools). The loop only
    // polls cancellation BETWEEN rounds, so without this select! a cancel issued
    // *during* tool execution (e.g. a 120s foreground Bash command) would run to
    // completion and the agent would appear unresponsive to cancel for up to
    // minutes.
    //
    // We mirror the LLM stream's biased-cancel pattern (see
    // `stream/handler/consume.rs`): `biased` checks cancellation first so a
    // ready-but-cancelled batch is dropped. On cancel the in-flight tool futures
    // are dropped (true cancellation — foreground Bash is kill_on_drop, so its
    // child is reaped). The per-batch/per-tool `tokio::time::timeout` *inside*
    // `execute_round_tool_calls` is left untouched — cancel is strictly an
    // additional early-exit, the timeout is preserved. (issue #30)
    use crate::runtime::runner::tool_execution::mcp_tasks::{dispatch_tool_round, McpTaskRound};
    let mcp_round = if stream_output.tool_calls.len() == 1 {
        McpTaskRound::for_root(session, frame.config, cancel_token)
    } else {
        None
    };
    let caller = bamboo_domain::SessionCallerReference::from(&*session);
    let dispatch = crate::runtime::runner::tool_execution::execute_admitted_tool_calls(
        boundary,
        crate::runtime::runner::tool_execution::RoundToolExecution {
            tool_calls: &stream_output.tool_calls,
            frame,
            session,
            runtime_state,
            policy_guard,
            task_context,
            compression_model_name: (!output_limit_recovery).then_some(model_name),
            tool_schemas: &tool_schemas,
            effective_callable_set: &effective_callable_set,
        },
        rejected
            .iter()
            .map(|call| call.function.arguments.clone())
            .collect(),
    );
    let dispatch = bamboo_tools::tools::read::PreparedRead::scope(
        &tool_dispatch.reads,
        &caller,
        &stream_output.tool_calls,
        dispatch,
    );
    let tool_execution = match dispatch_tool_round(mcp_round, cancel_token, dispatch).await {
        Err(error) => {
            if let Some(observation) = recoverable {
                observation.discard_incomplete(session, &stream_output.tool_calls);
            }
            return Err(error);
        }
        Ok(result) => result,
    };

    // Tool results may overlap statistics, but the round cannot report
    // success or hand off to the next model call until the writer succeeds.
    if let Some(receipt) = observation {
        receipt.settle().await?;
    }

    // Track round state for metrics
    let mut awaiting_clarification = false;
    let mut waiting_for_children = false;
    let round_status = tool_execution.round_status;
    let round_error = tool_execution.round_error;
    if tool_execution.awaiting_clarification {
        awaiting_clarification = true;
    }
    if tool_execution.waiting_for_children {
        waiting_for_children = true;
    }

    // A completed two-worker dispatch can register the same durable
    // targeted wait as the end-of-turn gate without another model turn.
    if round_status == MetricsRoundStatus::Success
        && !awaiting_clarification
        && !waiting_for_children
        && !tool_execution.yield_supervisor_wait
        && !cancel_token.is_cancelled()
        && frame.config.persistence.is_some()
        && frame.config.ticket_worker_plan.is_none()
        && frame.config.paced_loop_turn.is_none()
        && frame.config.effective_counted_loop().is_none()
        && !frame.config.goal_loop_active()
        && bamboo_agent_core::tools::suspension_allowed()
        && !crate::runtime::loop_control::suspension::active(frame.config)
        && !session.has_runtime_wait()
        && session.pending_question.is_none()
        && runtime_state.waiting_for_children.is_none()
        && runtime_state.waiting_for_bash.is_none()
    {
        if let Some(targets) = crate::session_app::child_session::team_review::wait_targets(
            session,
            &stream_output.tool_calls,
        ) {
            waiting_for_children =
                maybe_suspend_for_children(session, frame.config, runtime_state, Some(&targets))
                    .await?
                    .is_some();
        }
    }

    let unchanged_targets = policy_guard.unchanged_child_inspection_targets();
    if round_status == MetricsRoundStatus::Success
        && !awaiting_clarification
        && !waiting_for_children
        && session.supervisor_incarnation_id().is_some()
        && !unchanged_targets.is_empty()
    {
        waiting_for_children = maybe_suspend_for_children(
            session,
            frame.config,
            runtime_state,
            Some(&unchanged_targets),
        )
        .await?
        .is_some();
    }

    let ticket_question_yield = frame.config.ticket_worker_plan.is_some()
        && session
            .metadata
            .contains_key(crate::ticket_worker_plan::TICKET_QUESTION_YIELD_KEY);
    if ticket_question_yield
        || awaiting_clarification
        || waiting_for_children
        || tool_execution.yield_supervisor_wait
    {
        crate::runtime::runner::metrics_lifecycle::record_round_completed(
            frame.metrics_collector,
            frame.round_id,
            frame.session_id,
            session.messages.len() as u32,
            round_status,
            round_usage,
            session
                .token_usage
                .as_ref()
                .map(|usage| usage.prompt_cached_tool_outputs)
                .unwrap_or(0)
                .min(u32::MAX as usize) as u32,
            session
                .token_usage
                .as_ref()
                .map(|usage| usage.prompt_cached_tool_tokens_saved)
                .unwrap_or(0),
            round_error,
        );
        if ticket_question_yield {
            session.metadata.insert(
                "runtime.completion_reason".into(),
                "ticket_question_yield".into(),
            );
            if !super::defers_terminal_complete(frame.config) {
                let _ = frame
                    .event_tx
                    .send(AgentEvent::Complete {
                        usage: to_event_token_usage(
                            round_usage.prompt_tokens,
                            round_usage.completion_tokens,
                        ),
                    })
                    .await;
            }
        }
        return Ok(ToolTurn {
            outcome: TurnOutcome {
                should_break: true,
                sent_complete: ticket_question_yield
                    && !super::defers_terminal_complete(frame.config),
            },
            observation: recoverable,
            unloaded: None,
        });
    }

    if frame.debug_enabled {
        tracing::debug!(
            "[{}] round_complete: {}",
            frame.session_id,
            serde_json::json!({
                "round": frame.turn + 1,
                "message_count": session.messages.len(),
            })
        );
    }

    let waiting_for_conditions = tool_execution.condition_wait.is_some();
    if let Some(plan) = tool_execution.condition_wait {
        suspend_for_conditions(session, frame.config, runtime_state, plan).await?;
    }

    // ---- Dynamic model routing: classify task complexity ----
    // When features.dynamic_model_routing is enabled, evaluate task complexity
    // at the end of each round using the fast model. Store the result in session
    // metadata for downstream consumers (subagents, scheduling, etc.).
    let _complexity = if frame.config.features_dynamic_model_routing {
        // Collect tool call names from this round for classification.
        let round_tool_calls = &stream_output.tool_calls;

        // Use the fast model for classification.
        let classifier_model = auxiliary_models
            .fast_model_name
            .as_deref()
            .or(Some(model_name));
        let _classifier_provider = auxiliary_models
            .fast_model_provider
            .clone()
            .unwrap_or_else(|| frame.llm.clone());

        if let Some(_model) = classifier_model {
            // Heuristic-based classification. For full LLM-backed classification,
            // wire MiniLoopExecutor through the runner (see ComplexityClassifier).
            let complexity = heuristic_complexity(round_tool_calls);
            tracing::info!(
                "[{}] Dynamic model routing: round {} complexity={:?}",
                frame.session_id,
                frame.turn + 1,
                complexity
            );
            session.metadata.insert(
                "last_round_complexity".to_string(),
                format!("{:?}", complexity),
            );
            Some(complexity)
        } else {
            None
        }
    } else {
        None
    };
    round_usage.recompute_total();

    crate::runtime::runner::metrics_lifecycle::record_round_completed(
        frame.metrics_collector,
        frame.round_id,
        frame.session_id,
        session.messages.len() as u32,
        round_status,
        round_usage,
        session
            .token_usage
            .as_ref()
            .map(|usage| usage.prompt_cached_tool_outputs)
            .unwrap_or(0)
            .min(u32::MAX as usize) as u32,
        session
            .token_usage
            .as_ref()
            .map(|usage| usage.prompt_cached_tool_tokens_saved)
            .unwrap_or(0),
        round_error,
    );

    let unloaded =
        if rejected.is_empty() && !output_limit_recovery && tool_dispatch.fallback_discovery {
            unloaded_fallback_batch(session, &effective_callable_set, &stream_output.tool_calls)
        } else {
            None
        };
    Ok(ToolTurn {
        outcome: TurnOutcome {
            should_break: waiting_for_conditions,
            sent_complete: false,
        },
        observation: recoverable,
        unloaded,
    })
}

// ---- Core pipeline ----

/// How many consecutive rounds may finish without a single tool call and still
/// request continuation before the run is ended (#2425).
///
/// A round with no tool calls cannot have gathered new evidence, so a short
/// streak is legitimate (goal/task evaluation nudging the model onward) but a
/// long one means the continuation gates disagree and the loop would spin.
/// Exceeding this bound ends the run as completed instead of issuing more
/// provider requests.
pub(super) const MAX_NO_TOOL_CALL_CONTINUATIONS: u32 = 3;

/// Whether a round counts as progress for the no-tool-call guard (#2425).
///
/// A round is progress when it either executed tools, or performed a native
/// OpenAI client-side tool search. The latter carries its search call in the
/// provider transcript rather than `tool_calls`, and it commits discovered
/// tools and requests another round — so treating it as idle would let three
/// consecutive discovery rounds end a run that is actively working.
fn round_counts_as_progress(
    tool_calls: &[bamboo_agent_core::tools::ToolCall],
    provider_transcript_items: &[ProviderTranscriptItem],
) -> bool {
    !tool_calls.is_empty()
        || crate::runtime::runner::round_lifecycle::is_openai_client_tool_search_boundary(
            provider_transcript_items,
        )
}

/// Advance the consecutive no-tool-call continuation streak and report whether
/// the run has exhausted its continuation budget (#2425).
///
/// A round that produced tool calls is progress and resets the streak. A round
/// that produced none cannot have gathered evidence, so each one moves the run
/// closer to stopping; once the budget is spent the caller ends the run instead
/// of dispatching another provider request.
fn advance_no_tool_call_streak(streak: &mut u32, round_had_tool_calls: bool) -> bool {
    if round_had_tool_calls {
        *streak = 0;
        return false;
    }
    *streak = streak.saturating_add(1);
    *streak >= MAX_NO_TOOL_CALL_CONTINUATIONS
}

/// Regression coverage for the bounded progress guard (#2425).
#[cfg(test)]
mod no_tool_call_guard_tests {
    use super::{advance_no_tool_call_streak, MAX_NO_TOOL_CALL_CONTINUATIONS};

    #[test]
    fn rounds_with_tool_calls_never_stop_the_run() {
        let mut streak = 0;
        for _ in 0..50 {
            assert!(
                !advance_no_tool_call_streak(&mut streak, true),
                "a round that used tools is progress and must not end the run"
            );
            assert_eq!(streak, 0, "progress must reset the streak");
        }
    }

    #[test]
    fn empty_rounds_stop_the_run_at_the_budget() {
        let mut streak = 0;
        for round in 1..MAX_NO_TOOL_CALL_CONTINUATIONS {
            assert!(
                !advance_no_tool_call_streak(&mut streak, false),
                "round {round} is within the continuation budget"
            );
        }
        assert!(
            advance_no_tool_call_streak(&mut streak, false),
            "the run must stop once the budget is spent"
        );
    }

    #[test]
    fn a_single_productive_round_clears_an_accumulated_streak() {
        // Nearly out of budget, then one real round: the run must continue and
        // the following empty rounds must again need the full budget.
        let mut streak = 0;
        for _ in 0..(MAX_NO_TOOL_CALL_CONTINUATIONS - 1) {
            advance_no_tool_call_streak(&mut streak, false);
        }
        assert!(!advance_no_tool_call_streak(&mut streak, true));
        assert_eq!(streak, 0, "productive work clears the streak");

        for _ in 0..(MAX_NO_TOOL_CALL_CONTINUATIONS - 1) {
            assert!(!advance_no_tool_call_streak(&mut streak, false));
        }
        assert!(
            advance_no_tool_call_streak(&mut streak, false),
            "the budget applies again after it was reset"
        );
    }

    #[test]
    fn streak_saturates_instead_of_overflowing() {
        let mut streak = u32::MAX - 1;
        assert!(advance_no_tool_call_streak(&mut streak, false));
        assert_eq!(streak, u32::MAX, "streak must saturate, never wrap");
    }

    /// A native OpenAI client tool-search round is productive even though its
    /// `tool_calls` is empty: the search call rides in the provider transcript.
    /// Counting it as idle would end a run that is actively discovering tools.
    #[test]
    fn client_tool_search_counts_as_progress() {
        use bamboo_domain::{
            ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor, ProviderTranscriptItem,
            ProviderTranscriptOrigin,
        };

        let discovery = ProviderTranscriptItem::try_from_payload(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            ProviderTranscriptOrigin::Provider,
            ProviderTranscriptAuthor::Model,
            serde_json::json!({
                "type": "tool_search_call",
                "id": "tsc_1",
                "execution": "client",
                "call_id": "search_1",
                "status": "completed",
                "arguments": {"query": "git status"}
            }),
        )
        .expect("client tool-search item must be constructible");

        assert!(
            super::round_counts_as_progress(&[], &[discovery]),
            "a client tool-search round must count as progress"
        );
        assert!(
            !super::round_counts_as_progress(&[], &[]),
            "a round with neither tool calls nor discovery items is idle"
        );
    }
}

use crate::runtime::runner::session_setup::legacy_instruction::{
    apply_successful_attempt as apply_successful_explicit_activation,
    validate_first_step as validate_explicit_activation_first_step,
};

pub(super) async fn run_pipeline(
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    llm: Arc<dyn LLMProvider>,
    tools: Arc<dyn ToolExecutor>,
    cancel_token: &CancellationToken,
    config: &mut AgentLoopConfig,
    state: &mut LoopRunState,
) -> super::super::Result<bool> {
    state.terminal_usage_after_task = None;
    state.final_reply_id = None;
    let mut delivery = DeliveryReplies::default();
    let mut receipt = ObservationReceipt::default();
    let result = boxed_pipeline_inner(
        session,
        event_tx,
        llm,
        tools,
        cancel_token,
        config,
        state,
        &mut delivery,
        &mut receipt,
    )
    .await;
    receipt.drain_diagnostic().await;
    // Stop/budget checkpoint awaits can race Session cancellation. Until a
    // Complete was actually published, cancellation retains its error path.
    let result = if config.effective_counted_loop().is_some()
        && cancel_token.is_cancelled()
        && matches!(result, Ok(false))
    {
        Err(AgentError::Cancelled)
    } else {
        result
    };
    let completed = result.is_ok()
        && state.runtime_state.suspension.is_none()
        && !session.metadata.contains_key("runtime.suspend_reason");
    let final_delivery = delivery.private_reply && completed;
    if let Some(mut reply) = delivery.into_message() {
        session.metadata.remove("responses.previous_response_id");
        if !final_delivery {
            reply.phase = Some(bamboo_domain::MessagePhase::Commentary);
        }
        session.add_message(reply.clone());
        if final_delivery {
            record_root_final_message_candidate(session, config, &reply.id);
            state.final_reply_id = Some(reply.id.clone());
        }
        // The existing Host save publishes durable history. Until that fence
        // succeeds this reply uses the regular provisional message stream.
        publish_buffered_message(event_tx, &reply).await;
    }

    // The exact accepted reply can precede other messages added by hooks.
    // Bind the completion timestamp and cumulative usage before history is saved.
    let final_reply_id = state.final_reply_id.take();
    if let Some(reply_id) = final_reply_id.filter(|_| completed && !cancel_token.is_cancelled()) {
        record_turn_stats(session, &reply_id, &state.runtime_state.round);
    }

    // This outer lifecycle fence deliberately catches every return from the
    // implementation below, including `?` from prompt refresh and hook paths.
    // The inner explicit calls remain useful for precise UI reasons and make
    // this final pass idempotent.
    let reason = if cancel_token.is_cancelled() {
        "run_cancelled"
    } else if result.is_err() {
        "run_failed"
    } else if session.metadata.contains_key("runtime.suspend_reason") {
        "run_suspended"
    } else {
        "run_completed"
    };
    abort_in_flight_evaluations(state, event_tx, reason).await;
    state.current_inputs = None;
    result
}

fn record_turn_stats(session: &mut Session, reply_id: &str, round: &RoundRuntimeState) {
    let Some(reply) = session.messages.iter_mut().rev().find(|message| {
        message.id == reply_id
            && message.role == Role::Assistant
            && message.phase == Some(bamboo_domain::MessagePhase::FinalAnswer)
            && !message.content.trim().is_empty()
    }) else {
        return;
    };
    let metadata = reply.metadata.get_or_insert_with(|| serde_json::json!({}));
    if let Some(metadata) = metadata.as_object_mut() {
        metadata.insert(
            bamboo_domain::FinalReplyTurnStats::METADATA_KEY.to_string(),
            serde_json::json!(bamboo_domain::FinalReplyTurnStats {
                completed_at: Utc::now(),
                total_tokens: run_tokens_used(round),
            }),
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn boxed_pipeline_inner<'a>(
    session: &'a mut Session,
    event_tx: &'a mpsc::Sender<AgentEvent>,
    llm: Arc<dyn LLMProvider>,
    tools: Arc<dyn ToolExecutor>,
    cancel_token: &'a CancellationToken,
    config: &'a mut AgentLoopConfig,
    state: &'a mut LoopRunState,
    delivery: &'a mut DeliveryReplies,
    receipt: &'a mut ObservationReceipt,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = super::super::Result<bool>> + Send + 'a>> {
    Box::pin(run_pipeline_inner(
        session,
        event_tx,
        llm,
        tools,
        cancel_token,
        config,
        state,
        delivery,
        receipt,
    ))
}

async fn run_pipeline_inner(
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    mut llm: Arc<dyn LLMProvider>,
    tools: Arc<dyn ToolExecutor>,
    cancel_token: &CancellationToken,
    config: &mut AgentLoopConfig,
    state: &mut LoopRunState,
    delivery: &mut DeliveryReplies,
    receipt: &mut ObservationReceipt,
) -> super::super::Result<bool> {
    if config.run_budget.max_rounds == Some(0) {
        return Err(AgentError::Budget(
            "run_budget.max_rounds must be at least 1".to_string(),
        ));
    }

    // A trusted Supervisor may journal one observation reasoning turn while
    // its original work/Planner wait remains armed. A newly discovered or
    // replaced wait must not inherit that intermediate-publication allowance.
    let supervisor_inherited_wait = session
        .supervisor_incarnation_id()
        .and_then(|_| state.runtime_state.waiting_for_children.clone());
    let opening_human_input =
        session.supervisor_incarnation_id().is_some() && opening_has_human_input(session);
    let ordinary_root = SessionCallerReference::from(&*session).is_ordinary_root();
    let mut sent_complete = false;
    let mut turn_counter: u32 = 0;
    config.capability_observations.project_worker = false;
    let mut worker_text_timeout_retried = false;
    let mut acceptance = super::acceptance::AcceptanceReview::new(session);
    let mut review_retried = false;
    let mut report_retry = None;
    let mut retry_read_pair = false;
    let mut repeated_read_receipt = None;
    let mut disconnect_retried = false;
    let mut discovery_correction_used = false;
    let mut discovery_correction_pending = None;
    let mut last_unloaded = None;
    // One-shot sentinel for the max_rounds summary turn (see the guard at the
    // bottom of the loop). Cleared per-run. We also drop any stale
    // `runtime.completion_reason` carried over from a previous run on this
    // session, so a normal completion is never misread as exhaustion (mirrors
    // how `runtime.suspend_reason` is cleared on resume).
    let mut max_rounds_summary_used = false;
    // One-shot sentinel for the run-budget summary turn (issue #221), mirroring
    // `max_rounds_summary_used` above: the first guard hit grants one final
    // summary round; the next hit stops unconditionally.
    let mut budget_summary_used = false;
    session.metadata.remove("runtime.completion_reason");
    session.metadata.remove("runtime.final_evidence_check");
    // Same hygiene for the budget-trip detail key (issue #221): without this,
    // one tripped run would leave `budget_exceeded_kind` on the session
    // forever, misleading clients on every later run that stops for an
    // unrelated reason (or completes normally).
    session.metadata.remove("runtime.budget_exceeded_kind");

    let mut tool_policy_guard = crate::runtime::runner::tool_execution::ToolPolicyGuard::new(
        config.max_tool_calls_per_round,
        config.max_consecutive_failures_per_tool,
    );

    // Consecutive rounds that finished with no tool calls yet asked to keep
    // going. Declared OUTSIDE the round loop: the whole point is to accumulate
    // across rounds, so resetting it per iteration would make the guard unable
    // to ever fire (#2425).
    let mut no_tool_call_continuation_streak: u32 = 0;
    let mut team_schedule = bamboo_orchestration::parent_work::TeamSchedule::default();
    let mut mention_continuation_available = true;
    // One runner-local handoff. No detached saves can outlive this owner.
    let mut pending_observation = None;
    let mut split_recovery: Option<SplitRecovery> = None;
    let recovery_token_limit = config.run_budget.max_total_tokens;

    loop {
        let mut correction = discovery_correction_pending.take();
        crate::runtime::goal_restart::disarm_before_round(session, config).await?;
        if split_recovery.is_none()
            && crate::runtime::planned_update::pause_before_model_round(
                session,
                config,
                cancel_token,
            )
            .await?
        {
            crate::runtime::planned_update::mark_suspended(session, &mut state.runtime_state);
            break;
        }
        if (split_recovery.is_some() || config.effective_counted_loop().is_some())
            && cancel_token.is_cancelled()
        {
            return Err(AgentError::Cancelled);
        }
        // Startup has already admitted this run's input. A runtime-only wakeup
        // cannot spend model calls while the Human progress question is pending,
        // including auxiliary evaluations and prompt-memory work below.
        if crate::session_app::no_progress::resume_after_user_message(
            session,
            &mut state.runtime_state,
        ) {
            tool_policy_guard.reset_observation_progress();
        }
        if crate::session_app::no_progress::retain_pending_pause(session, &mut state.runtime_state)
        {
            break;
        }
        boxed_for_debug(|| {
            crate::runtime::loop_control::scoped::drain(session, config, turn_counter)
        })
        .await?;
        if !boxed_for_debug(|| {
            crate::runtime::counted_loop::before_round(session, config, &state.execution_id)
        })
        .await?
        {
            break;
        }
        if split_recovery.is_some()
            && (check_run_budget_exceeded(&state.runtime_state.round, &config.run_budget).is_some()
                || config
                    .run_budget
                    .max_rounds
                    .is_some_and(|max| turn_counter >= max))
        {
            return Err(AgentError::Budget(
                "output-limit task recovery reached the run budget; confirmed progress is in the session".into(),
            ));
        }
        let split_request = split_recovery
            .as_mut()
            .map(SplitRecovery::next_request)
            .transpose()?;
        if let Some(message) = tool_policy_guard.delegation_failure_message() {
            // The preceding round has already persisted every tool response and
            // accounted for its usage. Stop before another model request rather
            // than recording a phantom round or retrying a terminal tool error.
            let error = if cancel_token.is_cancelled() {
                AgentError::Cancelled
            } else {
                AgentError::Tool(message)
            };
            if let Some(metrics) = state.metrics_collector.as_ref() {
                metrics.session_completed(
                    state.session_id.clone(),
                    map_turn_error_status(&error).1,
                    Utc::now(),
                );
            }
            state_bridge::write_runtime_state(session, &state.runtime_state);
            abort_in_flight_evaluations(state, event_tx, "delegation_failure_limit").await;
            return Err(error);
        }
        if split_request.is_none() {
            refresh_auxiliary_models_for_round(state, config);
            poll_completed_task_evaluation(state).await;
            apply_completed_task_evaluation(session, event_tx, config, state).await;
            start_queued_task_evaluation_if_idle(
                state,
                session,
                event_tx,
                llm.clone(),
                cancel_token.clone(),
                config.auxiliary_evaluation_max_concurrency,
            );
            poll_completed_gold_evaluation(state).await;
            apply_completed_gold_evaluation(session, config, state).await;
            let gold_provider = select_gold_evaluation_provider(
                config,
                &llm,
                state.auxiliary_models.fast_model_provider.as_ref(),
            );
            start_queued_gold_evaluation_if_idle(
                state,
                session,
                event_tx,
                gold_provider,
                config,
                cancel_token.clone(),
                config.auxiliary_evaluation_max_concurrency,
            );
        }

        state.runtime_state.round.current_round = turn_counter;

        let round_id = crate::runtime::runner::round_prelude::build_round_id(
            &state.session_id,
            &state.execution_id,
            turn_counter as usize,
        );
        state.runtime_state.round.last_round_id = Some(round_id.clone());
        if config.effective_counted_loop().is_some() {
            // A prelude may fail before normal round finalization mirrors this
            // snapshot. Keep the Session on this owned round so the outer
            // failure correction retains its exact run/round fence.
            state_bridge::write_runtime_state(session, &state.runtime_state);
        }

        if config
            .hook_runner
            .has_hooks_for(AgentHookPoint::BeforeRound)
        {
            let outcome = config
                .hook_runner
                .run_hooks(
                    AgentHookPoint::BeforeRound,
                    &HookPayload::Round {
                        round: turn_counter + 1,
                    },
                    session,
                    &mut state.runtime_state,
                    Some(event_tx),
                )
                .await;
            let hook_result = crate::runtime::hooks::apply_hook_outcome(
                AgentHookPoint::BeforeRound,
                outcome,
                session,
                &mut state.runtime_state,
            );
            state_bridge::write_runtime_state(session, &state.runtime_state);
            hook_result?;
        }

        // --- Turn-boundary refresh, cancellation, and prompt context ---
        // Admit durable input and refresh the current Project and ledger before
        // provider dispatch. The shared prelude checks cancellation first.
        let (prompt_memory_exposure, observation, admitted_messages) = boxed_for_debug(|| {
            crate::runtime::runner::round_prelude::refresh_round_boundary_with_observation(
                session,
                &mut state.runtime_state,
                config,
                Some(event_tx),
                cancel_token,
                state.metrics_collector.as_ref(),
                &state.execution_id,
                turn_counter > 0
                    || config.initial_untrusted_inputs().is_some()
                    || state.current_inputs.is_some(),
            )
        })
        .await?;
        // Use this boundary's newly admitted inputs, never replayed history or
        // hook-authored User text, to reset the unchanged-observation streak.
        let fresh_human_input = observation.new_inputs().is_some_and(|batch| {
            batch.records().iter().any(|input| {
                (input.source == bamboo_domain::SessionMessageSource::User
                    && input.kind == bamboo_domain::SessionMessageKind::UserInput)
                    || input.wrapper.as_deref() == Some("root_chat_turn_v1")
            })
        });
        let delivery_opening = turn_counter == 0 && !opening_human_input && !fresh_human_input;
        delivery.observe_admission(session, delivery_opening, &admitted_messages);
        if turn_counter == 0 || !admitted_messages.is_empty() {
            let inputs = if turn_counter == 0 {
                &session.messages
            } else {
                &admitted_messages
            };
            config.capability_observations.project_worker =
                super::super::session_setup::capabilities::project_assignment(
                    session, config, inputs,
                )
                .await;
        }
        if split_request.is_some() && fresh_human_input {
            return Err(AgentError::LLMNonRetryable(
                "output-limit task recovery stopped after new user input; confirmed progress is in the session".into(),
            ));
        }
        observation.update_current(
            &mut state.current_inputs,
            &state.session_id,
            &state.execution_id,
        );

        let resumed_progress_question = crate::session_app::no_progress::resume_after_user_message(
            session,
            &mut state.runtime_state,
        );
        if fresh_human_input || resumed_progress_question {
            last_unloaded = None;
            if matches!(correction, Some(DiscoveryCorrection::Unloaded(_))) {
                correction = None;
            }
            acceptance = super::acceptance::AcceptanceReview::new(session);
            review_retried = false;
            report_retry = None;
            retry_read_pair = false;
            repeated_read_receipt = None;
            tool_policy_guard.reset_observation_progress();
        }
        // Any intervening round breaks the streak, even one without tool calls.
        let previous_unloaded = last_unloaded.take();
        let standalone_discovery = correction.is_some();
        // A completion or other new input may have resolved the dependency.
        let child_batch_wait =
            tool_policy_guard.take_child_batch_advice() && admitted_messages.is_empty();
        for message in admitted_messages {
            let Some(handle) =
                tool_policy_guard.observe_background_exec_completion(&session.id, &message)
            else {
                continue;
            };
            if state
                .runtime_state
                .waiting_for_bash
                .as_ref()
                .is_some_and(|wait| matches!(wait.bash_ids.as_slice(), [id] if id == handle))
            {
                if let Some(saved) = session.agent_runtime_state.as_ref() {
                    state
                        .runtime_state
                        .waiting_for_bash
                        .clone_from(&saved.waiting_for_bash);
                }
            }
        }
        // Evaluate feedback after the real tool batch and any newly admitted
        // Human input. Keep quiet-command feedback advisory.
        // Existing waits are reconciled when the run exits.
        let quiet_poll_active = !max_rounds_summary_used
            && crate::runtime::runner::tool_execution::quiet_poll_guard_active(
                session,
                &state.runtime_state,
                config,
            );
        let delivery_eligible = ordinary_root
            && split_request.is_none()
            && !max_rounds_summary_used
            && !budget_summary_used
            && !ToolExecutionSessionFlags::from_session_and_configured_mode(
                session,
                config.permission_mode.unwrap_or_default(),
            )
            .plan_read_only;
        let acceptance_stage = acceptance.stage(
            &session.id,
            config,
            delivery_eligible
                && !delivery.private_reply
                && !delivery.pending()
                && !standalone_discovery
                && session.pending_question.is_none()
                && config.paced_loop_turn.is_none()
                && !cancel_token.is_cancelled()
                && session.allows_model_tool_execution("exec_command")
                && can_extend_ordinary_run(
                    session,
                    config,
                    &state.runtime_state,
                    turn_counter,
                    acceptance.rounds_to_reserve(),
                ),
        );
        // The same provisional-answer path keeps a premature team answer
        // out of both the stream and the provider's continuation history.
        let pending_review = if ordinary_root {
            match crate::session_app::child_session::team_review::Review::current(session) {
                Some(Err(reason)) => return Err(AgentError::Tool(reason.to_owned())),
                Some(Ok(review)) if !review.finished() => {
                    if max_rounds_summary_used || budget_summary_used {
                        return Err(AgentError::Tool(
                            "team_review: budget exhausted before all receipts".into(),
                        ));
                    }
                    (delivery_eligible
                        && !delivery.private_reply
                        && !delivery.pending()
                        && !standalone_discovery
                        && session.pending_question.is_none()
                        && config.paced_loop_turn.is_none())
                    .then_some(review)
                }
                _ => None,
            }
        } else {
            None
        };
        let check_team = split_request.is_none()
            && !max_rounds_summary_used
            && !budget_summary_used
            && !standalone_discovery
            && !delivery.private_reply
            && !delivery.pending()
            && session.pending_question.is_none()
            && config.paced_loop_turn.is_none()
            && acceptance_stage != AcceptanceStage::Review;
        // A fast first member can wake the parent during the second chat.
        // Rejoin through the same serialized gate as the initial dispatch,
        // before an implicit model wait can consume the peer's completion.
        if check_team
            && !fresh_human_input
            && !resumed_progress_question
            && !cancel_token.is_cancelled()
            && config.persistence.is_some()
            && config.ticket_worker_plan.is_none()
            && config.effective_counted_loop().is_none()
            && !config.goal_loop_active()
            && bamboo_agent_core::tools::suspension_allowed()
            && !crate::runtime::loop_control::suspension::active(config)
            && !state.runtime_state.has_background_wait()
            && !config
                .hook_runner
                .has_hooks_for(AgentHookPoint::BeforeRound)
        {
            if let Some(peer) = pending_review.as_ref().and_then(|review| {
                review.pending_peer(session, state.runtime_state.waiting_for_children.as_ref())
            }) {
                receipt.settle().await?;
                let targets = [peer.to_owned()];
                if maybe_suspend_for_children(
                    session,
                    config,
                    &mut state.runtime_state,
                    Some(&targets),
                )
                .await?
                .is_some()
                {
                    break;
                }
            }
        }
        let team_check =
            if check_team && pending_review.is_none() && (!ordinary_root || delivery_eligible) {
                TeamCheck::prepare(session, config, ordinary_root).await
            } else {
                None
            };
        if let Some(check) = team_check.as_ref().filter(|c| c.exhausted(session)) {
            return Err(AgentError::Tool(check.rejection("").into()));
        }
        let acceptance_stage = if pending_review.is_some() || team_check.is_some() {
            AcceptanceStage::Buffer
        } else {
            acceptance_stage
        };
        let buffer_acceptance = acceptance_stage.buffers_reply();
        let reporting_only = acceptance_stage == AcceptanceStage::Review;
        let observation_progress_hint = match &correction {
            Some(DiscoveryCorrection::Unloaded(name)) => Some(format!(
                "Two consecutive rounds requested the same unloaded tool. Call discover_capabilities alone with {}.",
                serde_json::json!({"query": name}),
            )),
            _ => tool_policy_guard.feedback_for_next_round(quiet_poll_active, delivery_eligible),
        };

        let report_hint = if team_check.is_none()
            && !pending_review
                .as_ref()
                .is_some_and(|r| r.supplies_report_hint())
            && delivery_eligible
            && (turn_counter == 0 || retry_read_pair)
            && !standalone_discovery
        {
            crate::session_app::child_session::team_review::dispatch_hint(session).map(|hint| {
                if retry_read_pair {
                    format!("Both calls selected the same assignment. Neither ran. Choose the first message once and the second once. {hint}")
                } else {
                    hint
                }
            })
        } else {
            None
        };
        let protocol_hint = team_check.as_ref().map(|c| {
            c.next_hint(
                session,
                report_retry.as_ref(),
                repeated_read_receipt.as_deref(),
            )
        });
        let observation_progress_hint =
            if pending_review.is_some() || report_hint.is_some() || protocol_hint.is_some() {
                let parts = [
                    protocol_hint,
                    pending_review.as_ref().map(|r| r.dispatch_hint(session)),
                    report_hint,
                    observation_progress_hint,
                ];
                Some(parts.into_iter().flatten().collect::<Vec<_>>().join("\n"))
            } else {
                observation_progress_hint
            };

        // --- Task round state ---
        if let Some(ctx) = state.task_context.as_mut() {
            ctx.current_round = turn_counter;
            ctx.max_rounds = config.run_budget.max_rounds;
        }

        // --- Debug log ---
        if state.debug_logger.enabled {
            tracing::debug!(
                "[{}] round_start: {}",
                state.session_id,
                serde_json::json!({
                    "round": turn_counter + 1,
                    "round_cap": config.run_budget.max_rounds,
                    "message_count": session.messages.len(),
                })
            );
        }

        // --- Runner progress event ---
        let _ = event_tx
            .send(AgentEvent::RunnerProgress {
                session_id: state.session_id.clone(),
                round_count: turn_counter,
            })
            .await;

        super::session_model::refresh(session, state, config, &mut llm).await?;

        // --- Metrics: round started ---
        crate::runtime::runner::metrics_lifecycle::record_round_started(
            state.metrics_collector.as_ref(),
            &round_id,
            &state.session_id,
            &state.model_name,
        );

        // --- LLM call with retry ---
        let mut overflow_recovery_attempted = false;
        let mut output_limit_recovery = split_recovery.as_ref().map(|split| split.retry);
        let mut previous_prompt_tokens = split_recovery
            .as_ref()
            .map_or(0, |split| split.prompt_floor);
        let mut turn_outcome: Option<TurnOutcome> = None;
        // Whether this round produced any tool call. Per-round, so it belongs
        // inside the loop; captured from the provider output rather than
        // inferred from the last session message, because a committed tool
        // *result* carries no `tool_calls` and would otherwise be
        // indistinguishable from a round that did nothing at all.
        let mut round_had_tool_calls = false;
        let mut terminal_error: Option<AgentError> = None;
        let mut hook_suspension: Option<AgentError> = None;
        let interrupted_for_update = AtomicBool::new(false);

        // Canonical usage + activity for THIS round, shared by runtime budget
        // totals and durable metrics. Reset every round; accumulated across
        // the retry attempts below (see
        // `RoundActivity` for why it must sum, never overwrite); an attempt
        // that errors before streaming contributes 0.
        let mut round_activity = RoundActivity::default();

        if let Some(host) = config.sdk_skill_execution_host.as_ref() {
            host.observe_current_inputs(
                &state.session_id,
                &state.execution_id,
                state.current_inputs.as_ref(),
            )?;
        }
        let current_inputs = state.current_inputs.take();
        let (round_result, current_inputs) =
            crate::runtime::managers::lifecycle::scope_input_request_data(current_inputs, boxed_for_debug(|| async {
        config.team_recheck = None;
        // Observe eligible routes before deciding whether a planning receipt
        // has renewed a target, even when the ready rows kept their IDs.
        let mut tool_schemas = super::super::session_setup::capabilities::round_schemas(
            session, config, tools.as_ref(),
        ).await;
        if delivery_eligible && !standalone_discovery && !buffer_acceptance && !reporting_only
            && !delivery.private_reply && !delivery.pending() && session.pending_question.is_none()
        {
            if fresh_human_input {
                team_schedule = Default::default();
            }
            config.team_recheck = super::super::session_setup::capabilities::reconsider_team(
                session, &mut team_schedule, &config.prior_team,
            );
        }
        let direct_dispatch = super::team_check::narrow_catalog(
            session, config, team_check.as_ref(), delivery_eligible && check_team, &mut tool_schemas,
        );

        if let Some(host) = config.sdk_skill_execution_host.as_ref() {
            // Decide after the capability filter. Only an exact built-in
            // dispatch or preset-bound desktop call can omit suggestions.
            // The host still checks the live input, owner and execution.
            let direct = direct_dispatch || (delivery_eligible
                && !buffer_acceptance
                && config.selected_skill_ids.as_ref().is_none_or(Vec::is_empty)
                && !session.metadata.contains_key("selected_skill_ids")
                && !session.metadata.contains_key(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
                && super::super::desktop::eligible(session)
                && super::super::desktop::Launch::immediate(
                    session,
                    &super::super::session_setup::tool_schemas::resolve_available_tool_schemas_for_session(
                        config, tools.as_ref(), session,
                    ),
                ).is_some());
            let context = if direct {
                tracing::debug!(session_id=%session.id, direct_dispatch,"Direct tool prompt");
                host.render_direct_tool_prompt(session, &state.execution_id).await?
            } else {
                host.render_skill_prompt(session, &state.execution_id).await?
            };
            if context.is_empty() {
                session.metadata.remove("skill.context");
            } else {
                session.metadata.insert("skill.context".into(), context);
            }
            super::super::session_setup::refresh_prompt_snapshot(session);
        }

        if config.goal_loop_active() {
            let goal = crate::runtime::goal_state::ensure_goal_state(
                session,
                config.active_goal().expect("active goal"),
            );
            crate::runtime::goal_state::write_goal_state(session, goal);
        }
        let extra_attempts = if config.goal_loop_active() {
            config
                .gold_config
                .as_ref()
                .map_or(0, |gold| gold.recovery.max_attempts.min(10)) as usize
        } else {
            0
        };
        let attempt_limit = if reporting_only || split_request.is_some() || standalone_discovery || max_rounds_summary_used {
            1
        } else {
            MAX_LLM_TURN_ATTEMPTS + extra_attempts
        };
        // At most one private replacement across a verified direct member's
        // opening and reporting rounds. The wire and consumer retain vetoes.
        let disconnect = std::sync::OnceLock::new();
        let may_resume = !disconnect_retried && attempt_limit > 1
            && !budget_summary_used && !config.goal_loop_active()
            && config.loop_control.is_none() && config.effective_counted_loop().is_none()
            && if ordinary_root {
                bamboo_tools::tools::exec_command::ExecCommandScope::current()
                    .is_none_or(|scope| scope.owns_live_root(&session.id))
            } else {
                report_retry.is_none()
                    && team_check.as_ref().is_some_and(|c| c.may_resume_read(session, config, turn_counter))
            };
        for attempt in 1..=attempt_limit {
            if attempt > 1 {
                if let Err(error) = receipt.settle().await {
                    terminal_error = Some(error);
                    break;
                }
            }
            // Keep analytics ordered across attempts without blocking tool completion.
            receipt.drain_diagnostic().await;
            if config.goal_loop_active() && extra_attempts > 0 {
                if let Some(delay_ms) = crate::runtime::goal_recovery::pending_delay(
                    session,
                    Utc::now().timestamp_millis(),
                ) {
                    tokio::select! {
                        _ = cancel_token.cancelled() => {
                            terminal_error = Some(AgentError::Cancelled);
                            break;
                        },
                        _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                    }
                }
            }
            // Retry cleanup may remove only an interrupted record created by
            // THIS attempt.  An older durable interrupted tail can legitimately
            // be the session's starting point and must never be mistaken for a
            // transient record when context preparation/provider dispatch fails
            // before streaming starts.
            let attempt_tail_message_id = session.messages.last().map(|message| message.id.clone());
            let remaining_run_tokens = recovery_token_limit.map(|limit| {
                let mut spent = state.runtime_state.round.clone();
                round_activity.apply_to_round(&mut spent);
                limit.saturating_sub(run_tokens_used(&spent))
            });
            let ordinary = attempt == 1
                && split_request.is_none()
                && output_limit_recovery.is_none()
                && !standalone_discovery
                && !max_rounds_summary_used
                && !delivery.private_reply
                && !reporting_only;
            // Both consumers borrow the turn's policy guard. A foreground
            // launch needs it exclusively to apply normal tool policy.
            let (desktop, observation_tools) = if ordinary
                && pending_observation.is_none()
                && !buffer_acceptance
                && super::super::desktop::eligible(session)
            {
                tracing::debug!(target:"bamboo_engine::runtime::runner::desktop",session_id=%session.id,"Nova round admitted");
                (Some((&tools, &mut tool_policy_guard, turn_counter as usize)), None)
            } else {
                (None, ordinary.then_some(super::super::round_lifecycle::ObservationPlan {
                    tools: &tools,
                    policy: &tool_policy_guard,
                    receipt,
                }))
            };
            let recovery_policy = RoundRecoveryPolicy {
                desktop: None,
                child_batch_wait: child_batch_wait && ordinary && delivery_eligible
                    && !delivery.pending() && session.pending_question.is_none(),
                observation_tools,
                pending_observation,
                acceptance: acceptance_stage,
                disconnect: (may_resume && output_limit_recovery.is_none()
                    && (attempt == 1 || disconnect.get().is_some())).then_some(&disconnect),
                retry: output_limit_recovery,
                remaining_run_tokens,
                previous_prompt_tokens,
                task_split: split_request.as_ref().map(|(stage, advisory)| TaskSplitPrompt {
                    advisory,
                    private_plan: *stage == SplitStage::Plan,
                }),
                standalone_discovery,
                round_cap_summary: max_rounds_summary_used,
                private_delivery_reply: delivery.private_reply,
                immediate_update: (attempt == 1
                    && split_recovery.is_none()
                    && output_limit_recovery.is_none()
                    && !standalone_discovery
                    && !max_rounds_summary_used)
                    .then_some(&interrupted_for_update),
            };
            let split_tools;
            let request_tools = match split_request.as_ref() {
                Some((SplitStage::Plan | SplitStage::Report, _)) => &[],
                Some((SplitStage::Work, _)) => {
                    split_tools = tool_schemas.iter()
                        .filter(|schema| !super::output_limit_split::forbidden_tool(&schema.function.name))
                        .cloned()
                        .collect::<Vec<_>>();
                    split_tools.as_slice()
                }
                None => tool_schemas.as_slice(),
            };
            let llm_output = match boxed_for_debug(|| super::session_model::execute(
                session, state, config, &mut llm, event_tx, cancel_token,
                request_tools,
                (ordinary && pending_observation.is_none()
                    && report_retry.is_none() && !cancel_token.is_cancelled()
                    && ((turn_counter == 0 && matches!(&team_check, Some(TeamCheck::NeedRead { repeat: false })))
                        || (direct_dispatch && pending_review.is_some() && !fresh_human_input
                            && !resumed_progress_question)))
                    .then_some(&tools),
                observation_progress_hint.as_deref(),
                Some(
                    crate::runtime::runner::round_lifecycle::PromptMemoryExposureFrame {
                        round_id: &round_id,
                        provenance: &prompt_memory_exposure,
                    },
                ),
                Some(recovery_policy),
                desktop,
            ))
            .await
            {
                Ok(output) => output,
                Err(AgentError::Cancelled) if interrupted_for_update.load(Ordering::Relaxed) => break,
                Err(error) if reporting_only || output_limit_recovery.is_some() || standalone_discovery || max_rounds_summary_used => {
                    terminal_error = Some(error);
                    break;
                }
                Err(error) => {
                    if let Some(retry) = disconnect.get() {
                        if attempt != 1 {
                            terminal_error = Some(error);
                            break;
                        }
                        let usage = retry.usage;
                        round_activity.absorb_usage(usage);
                        let delay = Duration::from_millis(LLM_RETRY_BASE_DELAY_MS);
                        let remaining = retry.permit.remaining();
                        if remaining <= delay
                            || config.run_deadline.is_some_and(|d| d.remaining() <= delay + d.delivery_reserve()) {
                            let reason = if remaining <= delay { "connector_deadline" } else { "run_deadline" };
                            tracing::warn!(
                                "headless_stream_disconnect: denied reason={} managed_requests=1 connector_remaining_ms={}",
                                reason, remaining.as_millis(),
                            );
                            terminal_error = Some(error);
                            break;
                        }
                        disconnect_retried = true;
                        previous_prompt_tokens = usage.prompt_tokens;
                        tracing::warn!(turn = turn_counter + 1, turn_attempt = attempt, turn_attempt_limit = attempt_limit, retry_delay_ms = LLM_RETRY_BASE_DELAY_MS,
                            trigger = if matches!(error, AgentError::StreamTimeout(_)) { "no_semantic_output" } else { "private_disconnect" },
                            "headless_stream_disconnect: retrying interrupted private inference managed_requests=1 connector_remaining_ms={}", remaining.as_millis());
                        tokio::select! {
                            biased;
                            _ = cancel_token.cancelled() => {
                                terminal_error = Some(AgentError::Cancelled);
                                break;
                            },
                            _ = tokio::time::sleep(delay) => {}
                        }
                        continue;
                    }
                    let worker_timeout_usage =
                        crate::runtime::runner::round_lifecycle::worker_timeout_usage(
                            session, config, attempt_tail_message_id.as_deref(), &error,
                        );
                    if let Some(usage) = worker_timeout_usage {
                        round_activity.absorb_usage(usage);
                    }
                    let recover_worker_timeout = attempt < MAX_LLM_TURN_ATTEMPTS
                        && !worker_text_timeout_retried
                        && worker_timeout_usage.is_some()
                        && {
                            let mut spent = state.runtime_state.round.clone();
                            round_activity.apply_to_round(&mut spent);
                            check_run_budget_exceeded(&spent, &config.run_budget).is_none()
                        };
                    if is_overflow_recoverable(&error) && !overflow_recovery_attempted {
                        overflow_recovery_attempted = true;
                        if !state.overflow_recovery.can_attempt_recovery() {
                            let breaker_error = AgentError::LLMOverflow(format!(
                                "overflow recovery circuit breaker opened after {} consecutive recoveries",
                                state.overflow_recovery.consecutive_recoveries
                            ));
                            tracing::error!(
                                "[{}] Turn {} overflow recovery skipped by circuit breaker: {}",
                                state.session_id,
                                turn_counter + 1,
                                breaker_error,
                            );
                            terminal_error = Some(breaker_error);
                            break;
                        }

                        tracing::warn!(
                            "[{}] Turn {} detected overflow error (attempt {}/{}): {}. Trying forced overflow recovery.",
                            state.session_id,
                            turn_counter + 1,
                            attempt,
                            MAX_LLM_TURN_ATTEMPTS,
                            error,
                        );
                        let recovered =
                            match boxed_for_debug(|| crate::runtime::runner::round_lifecycle::force_overflow_context_recovery(
                                session,
                                config,
                                &state.model_name,
                                &state.session_id,
                                &tool_schemas,
                                &llm,
                                Some(event_tx),
                            ))
                            .await
                            {
                                Ok(recovered) => recovered,
                                Err(error) => {
                                    // Route through the shared terminal path so
                                    // any earlier billed retry attempt is retained
                                    // in both runtime and durable usage.
                                    terminal_error = Some(error);
                                    break;
                                }
                            };
                        if recovered {
                            state
                                .overflow_recovery
                                .record_recovery(turn_counter as usize);
                            tracing::info!(
                                "[{}] Overflow recovery applied: total_recoveries={}, consecutive_recoveries={}, turn={}",
                                state.session_id,
                                state.overflow_recovery.total_recoveries,
                                state.overflow_recovery.consecutive_recoveries,
                                turn_counter + 1,
                            );
                            let tool_schemas_after_recovery =
                                resolve_available_tool_schemas_for_session(
                                    config,
                                    tools.as_ref(),
                                    session,
                                );
                            match boxed_for_debug(|| super::session_model::execute(
                                session, state, config, &mut llm, event_tx, cancel_token,
                                &tool_schemas_after_recovery,
                                None,
                                observation_progress_hint.as_deref(),
                                Some(
                                    crate::runtime::runner::round_lifecycle::PromptMemoryExposureFrame {
                                        round_id: &round_id,
                                        provenance: &prompt_memory_exposure,
                                    },
                                ),
                                (pending_observation.is_some() || delivery.private_reply || buffer_acceptance).then_some(RoundRecoveryPolicy {
                                    pending_observation,
                                    acceptance: acceptance_stage,
                                    private_delivery_reply: delivery.private_reply,
                                    ..Default::default()
                                }),
                                None,
                            ))
                            .await
                            {
                                Ok(output) => output,
                                Err(recovery_error) => {
                                    tracing::error!(
                                        "[{}] Turn {} overflow recovery retry failed: {}",
                                        state.session_id,
                                        turn_counter + 1,
                                        recovery_error,
                                    );
                                    terminal_error = Some(recovery_error);
                                    break;
                                }
                            }
                        } else {
                            tracing::error!(
                                "[{}] Turn {} overflow recovery was attempted but no compression was applied.",
                                state.session_id,
                                turn_counter + 1,
                            );
                            terminal_error = Some(error);
                            break;
                        }
                    } else if attempt < MAX_LLM_TURN_ATTEMPTS
                        && (recover_worker_timeout || should_retry_turn_error(&error))
                    {
                        worker_text_timeout_retried |= recover_worker_timeout;
                        // A failed stream may have materialized already-visible
                        // output as an interrupted transcript record.  Keep it
                        // only when the error becomes terminal; a retry must not
                        // feed the partial assistant turn back into the next
                        // provider request or leave duplicate failed attempts in
                        // the durable transcript.
                        if let Some(message_id) = crate::runtime::runner::round_lifecycle::discard_latest_interrupted_assistant_output(
                            session,
                            attempt_tail_message_id.as_deref(),
                        ) {
                            if event_tx
                                .send(AgentEvent::VisibleMessageDiscard { message_id })
                                .await
                                .is_err()
                            {
                                tracing::warn!(
                                    "[{}] event channel closed; visible retry rollback was not broadcast",
                                    state.session_id,
                                );
                            }
                        }
                        let delay_ms = LLM_RETRY_BASE_DELAY_MS * (1u64 << (attempt - 1));
                        tracing::warn!(
                            turn_attempt = attempt,
                            turn_attempt_limit = attempt_limit,
                            "[{}] Turn {} LLM call failed: {}. Retrying in {}ms",
                            state.session_id,
                            turn_counter + 1,
                            error,
                            delay_ms
                        );
                        tokio::select! {
                            _ = cancel_token.cancelled() => {
                                terminal_error = Some(AgentError::Cancelled);
                                break;
                            },
                            _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                        }
                        continue;
                    } else {
                        let mut recovery_budget_state = state.runtime_state.clone();
                        round_activity.commit_to_runtime(&mut recovery_budget_state);
                        let recovery_delay = if attempt >= MAX_LLM_TURN_ATTEMPTS
                            && config.goal_loop_active()
                            && state.runtime_state.suspension.is_none()
                            && state.runtime_state.waiting_for_children.is_none()
                            && !state.runtime_state.has_background_wait()
                            && check_run_budget_exceeded(
                                &recovery_budget_state.round,
                                &config.run_budget,
                            )
                            .is_none()
                            && config.persistence.is_some()
                        {
                            crate::runtime::goal_recovery::reserve_retry(
                                session,
                                &config
                                    .gold_config
                                    .as_ref()
                                    .expect("active goal config")
                                    .recovery,
                                &error,
                                Utc::now().timestamp_millis(),
                            )
                        } else {
                            None
                        };
                        if let Some(delay_ms) = recovery_delay {
                            // Persist billed activity with the retry reservation. The live
                            // round accumulator is committed once at the terminal boundary.
                            state_bridge::write_runtime_state(session, &recovery_budget_state);
                            config
                                .persistence
                                .as_ref()
                                .expect("checked persistence")
                                .checkpoint_runtime_session(session)
                                .await
                                .map_err(|error| {
                                    AgentError::LLM(format!(
                                        "Goal recovery checkpoint failed: {error}"
                                    ))
                                })?;
                            tokio::select! {
                                _ = cancel_token.cancelled() => {
                                    terminal_error = Some(AgentError::Cancelled);
                                    break;
                                },
                                _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                            }
                            continue;
                        }
                        if matches!(error, AgentError::Cancelled) {
                            // The cancellation source (e.g. the child watchdog) owns the reason.
                            tracing::info!(
                                session_id = %state.session_id,
                                turn = turn_counter + 1,
                                "Turn cancelled during LLM call"
                            );
                        } else {
                            tracing::error!(
                                turn_attempt = attempt,
                                turn_attempt_limit = attempt_limit,
                                "[{}] Turn {} LLM call failed terminally: {}",
                                state.session_id,
                                turn_counter + 1,
                                error,
                            );
                        }
                        terminal_error = Some(error);
                        break;
                    }
                }
            };
            pending_observation = None;

            // --- Handle LLM output ---
            let mut stream_output = llm_output.stream_output;
            // Names alone do not establish ownership. A plugin can shadow Read.
            // Resolve complete arguments before admission, approvals and persistence.
            for call in &mut stream_output.tool_calls {
                let name = &call.function.name;
                if tools
                    .exact_tool_owner(name)
                    .is_some_and(|owner| owner.local_tool_is_native_builtin(name))
                {
                    llm_output.restore.tool_arguments(name, &mut call.function.arguments);
                }
            }
            drop(llm_output.restore);
            // Capture before any field is moved out of `stream_output` below.
            round_had_tool_calls = round_counts_as_progress(
                &stream_output.tool_calls,
                &stream_output.provider_transcript_items,
            );
            // Every successful provider call is billed, including an explicit
            // activation attempt that the fail-closed guard rejects below.
            round_activity.absorb_attempt(&stream_output, llm_output.attempt_usage);
            // Never dispatch or persist a tool action from a reporting-only review,
            // even if a provider ignores the empty catalog.
            if reporting_only {
                if !stream_output.tool_calls.is_empty() {
                    terminal_error = Some(AgentError::Tool(
                        "Tool calls are disabled during final acceptance reporting".into(),
                    ));
                    break;
                }
                if llm_output.terminal_validation_error.is_some() {
                    terminal_error = llm_output.terminal_validation_error;
                    break;
                }
            }
            let private_draft = if delivery.private_reply {
                // Keep the provider's tool calls and native tool transcript.
                // The public reply comes from the admitted Worker report.
                let draft = stream_output.tool_calls.is_empty().then(|| {
                    (
                        std::mem::take(&mut stream_output.content),
                        std::mem::take(&mut stream_output.reasoning_content),
                        stream_output.reasoning_signature.take(),
                    )
                });
                stream_output.content.clear();
                stream_output.reasoning_content.clear();
                stream_output.reasoning_signature = None;
                stream_output.visible_message = None;
                draft
            } else {
                None
            };
            if max_rounds_summary_used {
                // A provider may disregard the empty catalog. Don't persist
                // its tool calls or native items as unpaired transcript actions.
                if !delivery.private_reply {
                    if cancel_token.is_cancelled() {
                        terminal_error = Some(AgentError::Cancelled);
                        break;
                    }
                    let content = if llm_output.terminal_validation_error.is_some()
                        || stream_output.content.trim().is_empty()
                    {
                        "The round limit was reached before a complete progress summary was available. \
                         Work completed so far remains available.".into()
                    } else {
                        stream_output.content
                    };
                    let mut message = Message::assistant(content, None);
                    // Persist the stop reason on this exact answer. A later
                    // run can clear the session-level reason before replay.
                    message.metadata=Some(serde_json::json!({"round_limit_summary":true}));
                    let answer_id = message.id.clone();
                    publish_buffered_message(event_tx, &message).await;
                    session.add_message(message);
                    record_root_final_message_candidate(session, config, &answer_id);
                    state.final_reply_id = Some(answer_id);
                }
                record_no_tool_calls_round_completed(
                    state.metrics_collector.as_ref(), &round_id, &state.session_id,
                    session, round_activity.token_usage(),
                );
                turn_outcome = Some(TurnOutcome { should_break: true, sent_complete: false });
                break;
            }
            if let Some(split) = split_recovery.as_mut() {
                split.prompt_floor = split.prompt_floor.max(llm_output.attempt_usage.prompt_tokens);
            }
            let validation_error = llm_output.terminal_validation_error.or_else(|| {
                output_limit_recovery?;
                let limit = recovery_token_limit?;
                let mut spent = state.runtime_state.round.clone();
                round_activity.apply_to_round(&mut spent);
                (run_tokens_used(&spent) > limit).then(|| AgentError::Budget(
                    "output-limit recovery exceeded its token budget on reported usage".into(),
                ))
            });
            if let Some(error) = validation_error {
                let reasoning_repeated = matches!(error, AgentError::ReasoningRepetition { .. });
                let response_rejected = reasoning_repeated
                    || matches!(error, AgentError::OutputTokenLimit { .. });
                if output_limit_recovery.is_some() || response_rejected || standalone_discovery {
                    if let Some(visible) = stream_output.visible_message {
                        let _ = event_tx
                            .send(AgentEvent::VisibleMessageDiscard {
                                message_id: visible.message_id,
                            })
                            .await;
                    }
                }
                if standalone_discovery {
                    terminal_error = Some(error);
                    break;
                }
                if matches!(split_request.as_ref(), Some((SplitStage::Plan, _)))
                    && llm_output.can_resume_truncated_messages
                {
                    // A truncated plan cannot be corrected as a complete response.
                    // Try one bounded action using the existing checkpoint.
                    split_recovery
                        .as_mut()
                        .expect("planning belongs to an active split")
                        .continue_after_truncated_plan();
                    crate::runtime::runner::metrics_lifecycle::record_round_completed(
                        state.metrics_collector.as_ref(),
                        &round_id,
                        &state.session_id,
                        session.messages.len() as u32,
                        MetricsRoundStatus::Error,
                        round_activity.token_usage(),
                        0,
                        0,
                        Some(error.to_string()),
                    );
                    tracing::info!(session_id = %state.session_id, "Continuing with one action after the recovery plan was interrupted");
                    turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                    break;
                }
                if response_rejected && split_request.is_none() && disconnect.get().is_none() {
                    let reasoning_only = reasoning_repeated
                        || matches!(error, AgentError::OutputTokenLimit { reasoning_only: true, .. });
                    let mut spent = state.runtime_state.round.clone();
                    round_activity.apply_to_round(&mut spent);
                    previous_prompt_tokens = previous_prompt_tokens.max(llm_output.attempt_usage.prompt_tokens);
                    let next = llm_output.output_limit_recovery;
                    let remaining_tokens = recovery_token_limit.map(|limit| limit.saturating_sub(run_tokens_used(&spent)));
                    let split_candidate = next.filter(|candidate| reasoning_repeated || candidate.prefers_task_split())
                        .or_else(|| output_limit_recovery.filter(|attempt| reasoning_only && attempt.is_convergence()))
                        .filter(|candidate| candidate.allows_task_split());
                    if let Some(candidate) = split_candidate {
                        if super::output_limit_split::has_plan_budget(candidate, previous_prompt_tokens, remaining_tokens)
                            && check_run_budget_exceeded(&spent, &config.run_budget).is_none()
                            && can_extend_ordinary_run(session, config, &state.runtime_state, turn_counter, 2)
                        {
                            split_recovery = Some(SplitRecovery::new(
                                candidate.for_task_split(), previous_prompt_tokens,
                            ));
                            crate::runtime::runner::metrics_lifecycle::record_round_completed(
                                state.metrics_collector.as_ref(),
                                &round_id,
                                &state.session_id,
                                session.messages.len() as u32,
                                MetricsRoundStatus::Error,
                                round_activity.token_usage(),
                                0,
                                0,
                                Some(error.to_string()),
                            );
                            abort_in_flight_evaluations(state, event_tx, "output_limit_task_split").await;
                            tracing::info!(session_id = %state.session_id, "Splitting unfinished work after an interrupted response");
                            turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                            break;
                        }
                    }
                    if let Some(recovery) = next.filter(|candidate| {
                        !reasoning_repeated
                            && (reasoning_only || candidate.is_truncated_client_tool_retry())
                            && attempt + usize::from(overflow_recovery_attempted) < MAX_LLM_TURN_ATTEMPTS
                    }) {
                        if remaining_tokens.is_none_or(|remaining| {
                            recovery.output_limit().is_some_and(|output| {
                                previous_prompt_tokens.saturating_add(output) <= remaining
                            })
                        })
                            && check_run_budget_exceeded(&spent, &config.run_budget).is_none()
                        {
                            output_limit_recovery = Some(recovery);
                            tracing::info!(
                                convergence = recovery.is_convergence(),
                                truncated_client_tool = recovery.is_truncated_client_tool_retry(),
                                "Retrying an output-limited response"
                            );
                            continue;
                        }
                    }
                    tracing::warn!(
                        session_id = %state.session_id,
                        ?remaining_tokens,
                        recovery_available = next.is_some() || split_candidate.is_some(),
                        "Recovery could not start under the current request and run limits"
                    );
                }
                terminal_error = Some(error);
                break;
            }
            if let (Some((stage, _)), Some(split)) = (split_request.as_ref(), split_recovery.as_mut()) {
                let max_tools = usize::from(*stage == SplitStage::Work);
                let invalid_tool = stream_output.tool_calls.len() > max_tools
                    || stream_output.tool_calls.iter().any(|call| {
                        super::output_limit_split::forbidden_tool(&call.function.name)
                    })
                    || stream_output.provider_transcript_items.iter().any(|item| {
                        item.kind().is_discovery()
                            || (max_tools == 0 && matches!(item.kind(),
                                ProviderTranscriptItemKind::AnthropicToolUse
                                    | ProviderTranscriptItemKind::OpenAiFunctionCall))
                    });
                if invalid_tool {
                    if let Some(visible) = stream_output.visible_message {
                        let _ = event_tx.send(AgentEvent::VisibleMessageDiscard {
                            message_id: visible.message_id,
                        }).await;
                    }
                    terminal_error = Some(AgentError::LLMNonRetryable(
                        "output-limit task recovery rejected a tool outside the current step".into(),
                    ));
                    break;
                }

                if *stage == SplitStage::Plan {
                    let remaining = recovery_token_limit.map(|limit| {
                        let mut spent = state.runtime_state.round.clone();
                        round_activity.apply_to_round(&mut spent);
                        limit.saturating_sub(run_tokens_used(&spent))
                    });
                    let can_correct = can_extend_ordinary_run(session, config, &state.runtime_state, turn_counter, 2)
                        && super::output_limit_split::has_plan_budget(split.retry, split.prompt_floor, remaining);
                    if let Err(error) = split.accept_plan(&stream_output.content, can_correct) {
                        terminal_error = Some(error);
                        break;
                    }
                    record_no_tool_calls_round_completed(
                        state.metrics_collector.as_ref(), &round_id, &state.session_id,
                        session, round_activity.token_usage(),
                    );
                    turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                    break;
                }

                if *stage == SplitStage::Work && stream_output.tool_calls.is_empty() {
                    let confirmed_checkpoint = stream_output.content.trim()
                        .strip_prefix("CHECKPOINT:")
                        .is_some_and(|evidence| !evidence.trim().is_empty());
                    let reasoning = (!stream_output.reasoning_content.trim().is_empty())
                        .then_some(stream_output.reasoning_content);
                    let mut checkpoint = assistant_with_visible_identity(
                        Message::assistant_with_reasoning(stream_output.content, None, reasoning)
                            .with_reasoning_signature(stream_output.reasoning_signature),
                        stream_output.visible_message,
                    );
                    checkpoint.phase = Some(bamboo_domain::MessagePhase::Commentary);
                    if let Err(error) = commit_assistant_message(
                        session, checkpoint, &mut Some(stream_output.provider_transcript_items),
                    ) {
                        terminal_error = Some(error);
                        break;
                    }
                    split.finish_step(confirmed_checkpoint);
                    record_no_tool_calls_round_completed(
                        state.metrics_collector.as_ref(), &round_id, &state.session_id,
                        session, round_activity.token_usage(),
                    );
                    turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                    break;
                }
            }
            if standalone_discovery && stream_output.tool_calls.is_empty() {
                if let Some(visible) = stream_output.visible_message {
                    let _ = event_tx.send(AgentEvent::VisibleMessageDiscard {
                        message_id: visible.message_id,
                    }).await;
                }
                terminal_error = Some(AgentError::Tool(
                    "Supervisor tool discovery correction returned no tool call".into(),
                ));
                break;
            }
            // A closed two-file assignment is a single batch. Never start
            // either worker on a duplicate proposal or invent a replacement
            // call. Charge the attempt and allow one fresh proposal.
            if retry_read_pair || (direct_dispatch && turn_counter == 0
                && pending_review.is_none() && team_check.is_none()
                && stream_output.tool_calls.len() == 2) {
                let coverage = if direct_dispatch && !llm_output.output_truncated {
                    crate::session_app::child_session::dispatch_schema::opening_coverage(
                        &tool_schemas, &stream_output.tool_calls,
                    )
                } else {
                    None
                };
                if coverage == Some(false) || (retry_read_pair && coverage != Some(true)) {
                    if let Some(visible) = stream_output.visible_message {
                        let _ = event_tx.send(AgentEvent::VisibleMessageDiscard {
                            message_id: visible.message_id,
                        }).await;
                    }
                    record_no_tool_calls_round_completed(
                        state.metrics_collector.as_ref(), &round_id, &state.session_id,
                        session, round_activity.token_usage(),
                    );
                    let room = config.run_budget.max_rounds
                        .is_none_or(|max| turn_counter.saturating_add(1) < max);
                    if cancel_token.is_cancelled() {
                        terminal_error = Some(AgentError::Cancelled);
                    } else if !retry_read_pair && room {
                        retry_read_pair = true;
                        turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                    } else {
                        terminal_error = Some(AgentError::Tool("Both distinct read assignments are required before dispatch".into()));
                    }
                    break;
                }
                retry_read_pair = false;
            }
            if !llm_output.output_truncated && !stream_output.tool_calls.is_empty() {
                if let Some(check) = &team_check {
                    // An interrupted report already has a committed receipt.
                    // Do not let a replacement replay even a single Read.
                    let replay = disconnect.get().is_some() && matches!(check, TeamCheck::Member { local: true, .. });
                    // An unadvertised call on the answer-only path cannot execute,
                    // even if a provider emits it despite the empty catalog.
                    let answer_only = config.compact_read_context && tool_schemas.is_empty()
                        && (direct_dispatch || matches!(check, TeamCheck::Member { local: true, .. }));
                    if answer_only || replay || check.invalid_correction(session, &stream_output.tool_calls)
                        || (stream_output.tool_calls.len() > 1
                        && check.redundant_reads(session, config, &stream_output.tool_calls).await) {
                        // Discard the whole private proposal before dispatch.
                        // Never execute a selected subset of a tool batch.
                        if let Some(visible) = stream_output.visible_message {
                            let _ = event_tx.send(AgentEvent::VisibleMessageDiscard {
                                message_id: visible.message_id,
                            }).await;
                        }
                        record_no_tool_calls_round_completed(
                            state.metrics_collector.as_ref(), &round_id, &state.session_id,
                            session, round_activity.token_usage(),
                        );
                        let room = config.run_budget.max_rounds
                            .is_none_or(|max| turn_counter.saturating_add(1) < max);
                        if cancel_token.is_cancelled() {
                            terminal_error = Some(AgentError::Cancelled);
                        } else if room && (check.reconsider_path(session, config, &stream_output.tool_calls, &mut repeated_read_receipt)
                            || check.retry(session, config, "", &mut report_retry, false).await.is_some()) {
                            turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                        } else {
                            terminal_error = Some(AgentError::Tool(check.rejection("").into()));
                        }
                        break;
                    }
                }
            }
            let activation_attempt =
                match validate_explicit_activation_first_step(session, &stream_output.tool_calls) {
                    Ok(attempt) => attempt,
                    Err(error) => {
                        terminal_error = Some(error);
                        break;
                    }
                };

            // Only a validated, accepted output can authorize its Gold route.
            if let Some(attempt) = llm_output.host_gold_attempt.as_ref() {
                attempt.accept();
            }

            if stream_output.tool_calls.is_empty() {
                if crate::runtime::runner::round_lifecycle::is_openai_client_tool_search_boundary(
                    &stream_output.provider_transcript_items,
                ) {
                    match commit_openai_client_tool_search_round(
                        stream_output,
                        session,
                        config,
                        &llm_output.tool_dispatch.catalog,
                    )
                    .await
                    {
                        Ok((message, fingerprints)) => {
                            tool_policy_guard.begin_repeated_tool_round(turn_counter as usize);
                            for fingerprint in fingerprints {
                                tool_policy_guard.observe_repeated_call(
                                    OPENAI_CLIENT_SEARCH_TOOL_NAME,
                                    fingerprint,
                                );
                            }
                            if config.features_final_evidence_check || buffer_acceptance {
                                publish_buffered_message(event_tx, &message).await;
                            }
                            record_no_tool_calls_round_completed(
                                state.metrics_collector.as_ref(),
                                &round_id,
                                &state.session_id,
                                session,
                                round_activity.token_usage(),
                            );
                            turn_outcome = Some(TurnOutcome {
                                should_break: false,
                                sent_complete: false,
                            });
                        }
                        Err(error) => terminal_error = Some(error),
                    }
                    break;
                }
                // Safety net: if the model is about to finish but left background
                // children running without waiting on them, suspend instead of
                // completing so their results are collected.
                let inherited_untagged_wait = state
                    .runtime_state
                    .waiting_for_children
                    .as_ref()
                    .is_some_and(|wait| wait.registered_by_tool_call_id.is_none());
                match boxed_for_debug(|| maybe_suspend_for_orphaned_children(session, config, &mut state.runtime_state))
                    .await
                {
                    Ok(Some(suspend)) => {
                        let supervisor_reasoning_reply = supervisor_inherited_wait
                            .as_ref()
                            .is_some_and(|wait| {
                                state.runtime_state.waiting_for_children.as_ref() == Some(wait)
                            });
                        if (inherited_untagged_wait || supervisor_reasoning_reply)
                            && pending_review.is_none() && team_check.is_none()
                            && !delivery.private_reply
                        {
                            // This safety-net wait can also survive a real user
                            // input. Keep its answer as an intermediate message
                            // while the remaining children still prevent Complete.
                            // The Supervisor's tagged Planner wait has the same
                            // bounded journal need; ordinary tagged/Guardian
                            // final-message deferral remains unchanged.
                            let reasoning = (!stream_output.reasoning_content.trim().is_empty())
                                .then_some(stream_output.reasoning_content);
                            let reasoning_signature = reasoning
                                .as_ref()
                                .and_then(|_| stream_output.reasoning_signature.clone());
                            let message = assistant_with_visible_identity(
                                Message::assistant_with_reasoning(
                                    stream_output.content,
                                    None,
                                    reasoning,
                                )
                                .with_reasoning_signature(reasoning_signature),
                                stream_output.visible_message,
                            );
                            let buffered_message = (config.features_final_evidence_check || buffer_acceptance)
                                .then(|| message.clone());
                            let mut native_items = Some(stream_output.provider_transcript_items);
                            if let Err(error) =
                                commit_assistant_message(session, message, &mut native_items)
                            {
                                terminal_error = Some(error);
                                break;
                            }
                            if let Some(message) = buffered_message.as_ref() {
                                publish_buffered_message(event_tx, message).await;
                            }
                            record_no_tool_calls_round_completed(
                                state.metrics_collector.as_ref(),
                                &round_id,
                                &state.session_id,
                                session,
                                round_activity.token_usage(),
                            );
                        }
                        turn_outcome = Some(suspend);
                        break;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        terminal_error = Some(error);
                        break;
                    }
                }
                // Safety net (issue #84 Phase 2b): if the model is about to finish
                // but left a `run_in_background` Bash shell still running for this
                // session, suspend instead of completing so background output is not
                // silently dropped. Independent of the children gate; runs only when
                // children did not already suspend this pass.
                if crate::runtime::loop_control::suspension::active(config)
                    && !bamboo_tools::tools::bash_runtime::running_shells_for_session(&session.id).is_empty()
                {
                    terminal_error = Some(AgentError::Tool(
                        "managed loop cannot establish an asynchronous shell wait".into(),
                    ));
                    break;
                }
                if let Some(suspend) =
                    maybe_suspend_for_outstanding_bash(session, config, &mut state.runtime_state)
                        .await
                {
                    turn_outcome = Some(suspend);
                    break;
                }
                if ordinary_root && !delivery.private_reply && cancel_token.is_cancelled() {
                    terminal_error = Some(AgentError::Cancelled);
                    break;
                }
                if let Some(review) = &pending_review {
                    record_no_tool_calls_round_completed(
                        state.metrics_collector.as_ref(), &round_id, &state.session_id,
                        session, round_activity.token_usage(),
                    );
                    if !review_retried && config.run_budget.max_total_tokens.is_none()
                        && can_extend_ordinary_run(session, config, &state.runtime_state, turn_counter, 1)
                    {
                        review_retried = true;
                        turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                    } else {
                        terminal_error = Some(AgentError::Tool(format!("team_review: incomplete. {}", review.hint())));
                    }
                    break;
                }
                if acceptance_stage == AcceptanceStage::Buffer
                    && acceptance.request(session, config)
                {
                    // Account for the draft, but do not publish, commit, run
                    // completion hooks or carry native items into the review.
                    record_no_tool_calls_round_completed(
                        state.metrics_collector.as_ref(),
                        &round_id,
                        &state.session_id,
                        session,
                        round_activity.token_usage(),
                    );
                    turn_outcome = Some(TurnOutcome {
                        should_break: false,
                        sent_complete: false,
                    });
                    break;
                }
                // Account for a rejected draft once. A complete ACK only
                // needs a corrected answer, not another copy of the data.
                let mut team_proof = None;
                if let Some(check) = &team_check {
                    let draft = &stream_output.content;
                    let Some((reply, proof)) = check.validate(draft, llm_output.output_truncated, report_retry.is_some()) else {
                        record_no_tool_calls_round_completed(
                            state.metrics_collector.as_ref(), &round_id, &state.session_id,
                            session, round_activity.token_usage(),
                        );
                        let room = config.run_budget.max_rounds
                            .is_none_or(|max| turn_counter.saturating_add(1) < max);
                        let extend = can_extend_ordinary_run(session, config, &state.runtime_state, turn_counter, 1);
                        if cancel_token.is_cancelled() {
                            terminal_error = Some(AgentError::Cancelled);
                        } else if room && (report_retry.is_none() || !llm_output.output_truncated)
                            && check.retry(session, config, draft, &mut report_retry, extend).await.is_some() {
                            turn_outcome = Some(TurnOutcome { should_break: false, sent_complete: false });
                        } else {
                            terminal_error = Some(AgentError::Tool(check.rejection(draft).into()));
                        }
                        break;
                    };
                    if reply != stream_output.content {
                        stream_output.content = reply;
                        stream_output.provider_transcript_items.clear();
                        stream_output.reasoning_content.clear();
                        stream_output.reasoning_signature = None;
                    }
                    let mut proof = proof;
                    if let (Some(super::team_check::Retry::Parent(state)), Some(delivery)) =
                        (&report_retry, proof.get_mut("team_delivery"))
                    {
                        delivery["first_retry_reason"] = serde_json::json!(state.first_reason());
                        if state.final_pass() {
                            delivery["late_correction"] = serde_json::json!(true);
                        }
                    }
                    team_proof = Some(proof);
                }
                // Terminal handling for a no-tool-calls round. The Gold
                // goal-continuation gate is evaluated FIRST inside
                // `handle_no_tool_calls`; the adversarial guardian review gate
                // only runs once Gold decides to STOP, so a premature terminal
                // (goal not met) loops on a continuation without spending a
                // guardian review on incomplete work (issue #343).
                if let Some((content, reasoning, signature)) = private_draft {
                    stream_output.content = content;
                    stream_output.reasoning_content = reasoning;
                    stream_output.reasoning_signature = signature;
                }
                let reasoning = (!stream_output.reasoning_content.trim().is_empty())
                    .then_some(stream_output.reasoning_content);
                let reasoning_signature = reasoning
                    .as_ref()
                    .and_then(|_| stream_output.reasoning_signature.clone());
                let eval_model = state
                    .auxiliary_models
                    .fast_model_name
                    .clone()
                    .unwrap_or_else(|| state.model_name.clone());
                let gold_provider = select_gold_evaluation_provider(
                    config,
                    &llm,
                    state.auxiliary_models.fast_model_provider.as_ref(),
                );
                let mut assistant = assistant_with_visible_identity(
                    Message::assistant_with_reasoning(stream_output.content, None, reasoning)
                        .with_reasoning_signature(reasoning_signature),
                    stream_output.visible_message,
                );
                if let Some(proof) = team_proof {
                    assistant.metadata = Some(proof);
                }
                // Preserve the provider stop reason on public worker answers too.
                if !delivery.private_reply && llm_output.output_truncated {
                    assistant.metadata = Some(serde_json::json!({"output_truncated": true}));
                }
                if buffer_acceptance {
                    // Completed review, or the draft itself entered the delivery reserve.
                    publish_buffered_message(event_tx, &assistant).await;
                }
                match boxed_for_debug(|| handle_no_tool_calls_with_native(
                    assistant,
                    delivery.private_reply,
                    llm_output.prompt_tokens,
                    llm_output.completion_tokens,
                    round_activity.token_usage(),
                    session,
                    &mut state.runtime_state,
                    event_tx,
                    state.metrics_collector.as_ref(),
                    &round_id,
                    &state.session_id,
                    config,
                    &state.task_context,
                    &eval_model,
                    turn_counter + 1,
                    llm.clone(),
                    gold_provider,
                    stream_output.provider_transcript_items,
                    state
                        .auxiliary_models
                        .fast_model_provider
                        .clone()
                        .unwrap_or_else(|| llm.clone()),
                    cancel_token,
                    (ordinary_root && !budget_summary_used && !delivery.pending() && split_request.is_none())
                        .then_some(&mut mention_continuation_available),
                    no_tool_call_continuation_streak
                        >= MAX_NO_TOOL_CALL_CONTINUATIONS - 1,
                    (delivery.pending() || (ordinary_root && state.task_context.is_some()))
                        .then_some(&mut state.terminal_usage_after_task),
                    &mut state.final_reply_id,
                ))
                .await
                {
                    Ok(outcome) => turn_outcome = Some(outcome),
                    Err(error) if error.is_hook_suspended() => {
                        // Preserve the control-flow contract consumed by the
                        // outer loop finalizer. The provider round itself
                        // completed successfully, so retain its usage without
                        // misclassifying the intentional suspension as Error.
                        record_no_tool_calls_round_completed(
                            state.metrics_collector.as_ref(),
                            &round_id,
                            &state.session_id,
                            session,
                            round_activity.token_usage(),
                        );
                        hook_suspension = Some(error);
                    }
                    Err(error) => terminal_error = Some(error),
                }
                break;
            }

            if llm_output.tool_dispatch.fallback_discovery
                && (standalone_discovery || stream_output.tool_calls.iter().any(|call| {
                    call.function.name == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME
                }))
            {
                let mixed_discovery = stream_output.tool_calls.len() > 1;
                match commit_sticky_fallback_discovery_round(
                    stream_output,
                    session,
                    config,
                    &llm_output.tool_dispatch.catalog,
                )
                .await
                {
                    Ok(fingerprint) => {
                        if standalone_discovery
                            && session.messages.last().and_then(|result| result.tool_success) != Some(true)
                        {
                            terminal_error = Some(AgentError::Tool(
                                "Supervisor tool discovery did not complete in its correction round".into(),
                            ));
                            break;
                        }
                        if let Some(DiscoveryCorrection::Unloaded(name)) = &correction {
                            let current = effective_callable_set_for_round(
                                session,
                                &llm_output.tool_dispatch.catalog,
                                llm_output.tool_dispatch.mode,
                            );
                            if !current.contains_execution_name(name) {
                                terminal_error = Some(AgentError::Tool(
                                    "Supervisor discovery correction did not load the requested tool".into(),
                                ));
                                break;
                            }
                        }
                        if mixed_discovery && session.supervisor_incarnation_id().is_some()
                            && !max_rounds_summary_used && !budget_summary_used
                        {
                            if discovery_correction_used {
                                terminal_error = Some(AgentError::Tool(
                                    "Supervisor tool discovery must run by itself; its correction was already used".into(),
                                ));
                                break;
                            }
                            discovery_correction_used = true;
                            discovery_correction_pending = Some(DiscoveryCorrection::MixedBatch);
                        }
                        tool_policy_guard.begin_repeated_tool_round(turn_counter as usize);
                        tool_policy_guard.observe_repeated_call(
                            bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                            fingerprint,
                        );
                        record_no_tool_calls_round_completed(
                            state.metrics_collector.as_ref(),
                            &round_id,
                            &state.session_id,
                            session,
                            round_activity.token_usage(),
                        );
                        turn_outcome = Some(TurnOutcome {
                            should_break: false,
                            sent_complete: false,
                        });
                    }
                    Err(error) => terminal_error = Some(error),
                }
                break;
            }

            let frame = crate::runtime::runner::round_frame::RoundFrame {
                model_name: &state.model_name,
                session_id: &state.session_id,
                round_id: &round_id,
                turn: turn_counter as usize,
                debug_enabled: state.debug_logger.enabled,
                event_tx,
                metrics_collector: state.metrics_collector.as_ref(),
                config,
                llm: &llm,
                tools: &tools,
            };

            #[cfg(test)]
            let injected_handler_error = take_test_post_llm_retry_failure(session);
            #[cfg(not(test))]
            let injected_handler_error: Option<AgentError> = None;
            let split_tool = split_request.as_ref()
                .and_then(|_| stream_output.tool_calls.first())
                .map(|call| (call.function.name.clone(), call.id.clone()));
            let before_tool = session.messages.len();
            let handler_result = match injected_handler_error {
                Some(error) => Err(error),
                None => {
                    tool_policy_guard.set_supervisor_spawn_route(llm_output.standalone_supervisor_spawn);
                    boxed_for_debug(|| handle_tool_calls_path(
                        &frame,
                        stream_output,
                        round_activity.token_usage(),
                        session,
                        &mut state.runtime_state,
                        &mut tool_policy_guard,
                        &state.auxiliary_models,
                        &state.model_name,
                        &mut state.task_context,
                        cancel_token,
                        output_limit_recovery.is_some(),
                        &llm_output.tool_dispatch,
                        (output_limit_recovery.is_none() && split_request.is_none()).then_some(&mut *receipt),
                    ))
                    .await
                }
            };

            let batch = session.messages.get(before_tool..).unwrap_or_default();
            delivery.observe_tool_batch(batch);
            // A same-named foreign tool can return arbitrary JSON. Only native
            // shell receipts can drive host guidance or a reporting-only turn.
            acceptance.observe_tool_batch(if config.native_exec_guidance { batch } else { &[] });
            match handler_result {
                Ok(ToolTurn { outcome, observation, unloaded }) => {
                    pending_observation = observation;
                    if !outcome.should_break && split_request.is_none()
                        && !max_rounds_summary_used && !budget_summary_used
                    {
                        if let Some(name) = unloaded {
                            if previous_unloaded.as_ref() == Some(&name) {
                                discovery_correction_pending = Some(DiscoveryCorrection::Unloaded(name));
                            } else {
                                last_unloaded = Some(name);
                            }
                        }
                    }
                    if let Some(attempt) = activation_attempt.as_ref() {
                        if !outcome.should_break {
                            if let Err(error) =
                                apply_successful_explicit_activation(session, attempt)
                            {
                                terminal_error = Some(error);
                                break;
                            }
                        }
                    }
                    if let (Some(split), Some((name, id))) = (split_recovery.as_mut(), split_tool) {
                        if !outcome.should_break {
                            let confirmed = session.messages.iter().skip(before_tool).any(|message| {
                                super::output_limit_split::confirms_tool_result(
                                    &name, &id, message,
                                )
                            });
                            split.finish_step(confirmed);
                        }
                    }
                    turn_outcome = Some(outcome);
                    break;
                }
                Err(error) => {
                    if disconnect.get().is_none() && output_limit_recovery.is_none() && should_retry_turn_error(&error) && attempt < MAX_LLM_TURN_ATTEMPTS {
                        if let Some(message_id) = crate::runtime::runner::round_lifecycle::discard_latest_interrupted_assistant_output(
                            session,
                            attempt_tail_message_id.as_deref(),
                        ) {
                            if event_tx
                                .send(AgentEvent::VisibleMessageDiscard { message_id })
                                .await
                                .is_err()
                            {
                                tracing::warn!(
                                    "[{}] event channel closed; visible post-LLM retry rollback was not broadcast",
                                    state.session_id,
                                );
                            }
                        }
                        let delay_ms = LLM_RETRY_BASE_DELAY_MS * (1u64 << (attempt - 1));
                        tracing::warn!(
                            turn_attempt = attempt,
                            turn_attempt_limit = attempt_limit,
                            "[{}] Turn {} post-LLM handling failed: {}. Retrying in {}ms",
                            state.session_id,
                            turn_counter + 1,
                            error,
                            delay_ms
                        );
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        continue;
                    }

                    tracing::error!(
                        turn_attempt = attempt,
                        turn_attempt_limit = attempt_limit,
                        "[{}] Turn {} post-LLM handling failed terminally: {}",
                        state.session_id,
                        turn_counter + 1,
                        error,
                    );
                    terminal_error = Some(error);
                    break;
                }
            }
        }

        Ok::<(), AgentError>(())
        })).await;
        state.current_inputs = current_inputs;
        // No receipt can escape into the next round or race a terminal save.
        if let Err(error) = receipt.settle().await {
            terminal_error = Some(error);
        }
        round_result?;

        // Commit once for every exit from the attempt loop. In particular, a
        // terminal validation/post-LLM failure must retain the same accumulated
        // usage that its durable round record receives below.
        round_activity.commit_to_runtime(&mut state.runtime_state);

        if interrupted_for_update.into_inner() {
            crate::runtime::planned_update::mark_suspended(session, &mut state.runtime_state);
            break;
        }

        if let Some(error) = hook_suspension {
            return Err(error);
        }

        // --- Handle terminal error ---
        if let Some(error) = terminal_error {
            // Terminal activations skip normal finalization, so mirror the
            // just-committed runtime usage onto the Session before the outer
            // execute boundary checkpoints it.
            state_bridge::write_runtime_state(session, &state.runtime_state);
            record_turn_failure(
                state.metrics_collector.as_ref(),
                &round_id,
                &state.session_id,
                session.messages.len() as u32,
                round_activity.token_usage(),
                &error,
            );
            // Early exit before the post-loop drain — abort in-flight evals so a
            // terminal error does not leave an eval detached and spending (#347).
            abort_in_flight_evaluations(state, event_tx, "terminal_error").await;
            return Err(error);
        }

        let Some(outcome) = turn_outcome else {
            let error = AgentError::LLM(format!(
                "[{}] turn {} completed without outcome",
                state.session_id,
                turn_counter + 1
            ));
            state_bridge::write_runtime_state(session, &state.runtime_state);
            record_turn_failure(
                state.metrics_collector.as_ref(),
                &round_id,
                &state.session_id,
                session.messages.len() as u32,
                round_activity.token_usage(),
                &error,
            );
            // Early exit before the post-loop drain — abort in-flight evals (#347).
            abort_in_flight_evaluations(state, event_tx, "run_stopped").await;
            return Err(error);
        };

        // --- Overflow recovery state ---
        if !overflow_recovery_attempted {
            state.overflow_recovery.reset_after_stable_round();
        }

        state.runtime_state.memory.overflow_recovery_total =
            state.overflow_recovery.total_recoveries as u32;
        state.runtime_state.memory.overflow_recovery_consecutive =
            state.overflow_recovery.consecutive_recoveries as u32;

        match session
            .metadata
            .get("runtime.suspend_reason")
            .map(String::as_str)
        {
            Some("awaiting_clarification") => {
                state.runtime_state.status = AgentStatusState::Suspended;
                state.runtime_state.suspension = Some(SuspensionState {
                    reason: "awaiting_clarification".to_string(),
                    suspended_at: Utc::now(),
                    resumable: true,
                    hook_point: Some("AfterToolExecution".to_string()),
                });
            }
            Some("awaiting_parent_approval") => {
                // Phase 2: a CHILD suspended while its gated tool awaits the
                // PARENT's approval. Resumable — the parent's decision sets the
                // re-execute marker and resumes this child via the same path as
                // `awaiting_clarification`.
                state.runtime_state.status = AgentStatusState::Suspended;
                state.runtime_state.suspension = Some(SuspensionState {
                    reason: "awaiting_parent_approval".to_string(),
                    suspended_at: Utc::now(),
                    resumable: true,
                    hook_point: Some("AfterToolExecution".to_string()),
                });
            }
            Some("waiting_for_children") => {
                state.runtime_state.status = AgentStatusState::Suspended;
                state.runtime_state.suspension = Some(SuspensionState {
                    reason: "waiting_for_children".to_string(),
                    suspended_at: Utc::now(),
                    resumable: true,
                    hook_point: Some("AfterToolExecution".to_string()),
                });

                // The SubAgent adapter registers durable wait details against the
                // persisted parent while the runner still owns this local session
                // snapshot. Merge those details before final save so we do not
                // clobber them when this suspended runner tears down.
                if let Some(storage) = config.storage.as_ref() {
                    if let Ok(Some(persisted)) = storage.load_session(&state.session_id).await {
                        if let Some(runtime_state) = persisted.agent_runtime_state {
                            reconcile_child_wait_at_suspend(
                                session,
                                &mut state.runtime_state,
                                runtime_state.waiting_for_children,
                            );
                        }

                        // If a very fast child completed before this suspended
                        // parent runner finished saving, the coordinator may have
                        // already appended a hidden runtime resume message. Preserve
                        // it so finalization does not overwrite the pending resume.
                        let existing_ids: std::collections::HashSet<String> = session
                            .messages
                            .iter()
                            .map(|message| message.id.clone())
                            .collect();
                        let mut appended = 0usize;
                        for message in persisted.messages {
                            let hidden_runtime_resume = message
                                .metadata
                                .as_ref()
                                .and_then(|metadata| metadata.get("runtime_kind"))
                                .and_then(|value| value.as_str())
                                // Preserve BOTH the generic child-completion resume
                                // and the guardian review resume: a fast guardian
                                // child can append its verdict message before this
                                // suspended runner's final (message-overwriting)
                                // save lands, and the verdict/findings must not be
                                // dropped.
                                .is_some_and(|kind| {
                                    matches!(
                                        kind,
                                        "child_completion_resume" | "guardian_review_resume"
                                    )
                                });
                            if hidden_runtime_resume && !existing_ids.contains(message.id.as_str())
                            {
                                session.messages.push(message);
                                appended += 1;
                            }
                        }
                        if appended > 0 {
                            tracing::info!(
                                "[{}] Preserved {} hidden child-completion resume message(s) during parent suspension save",
                                state.session_id,
                                appended
                            );
                        }
                    }
                }
            }
            Some("waiting_for_conditions") => {
                // Already persisted with the exact observation plan. Only the
                // condition coordinator can consume this lease.
                state.runtime_state.status = AgentStatusState::Suspended;
            }
            Some("waiting_for_bash") => {
                state.runtime_state.status = AgentStatusState::Suspended;
                state.runtime_state.suspension = Some(SuspensionState {
                    reason: "waiting_for_bash".to_string(),
                    suspended_at: Utc::now(),
                    resumable: true,
                    hook_point: Some("AfterToolExecution".to_string()),
                });

                // Defensive mirror of the `waiting_for_children` arm: the bash
                // suspend is single-writer (suspend_to_wait_for_bash already set
                // and persisted `waiting_for_bash`), but load the persisted record
                // so a concurrent/external update is never clobbered, and preserve
                // any hidden runtime resume message the Phase 2c bash coordinator
                // may have appended before this suspended runner's final save.
                if let Some(storage) = config.storage.as_ref() {
                    if let Ok(Some(persisted)) = storage.load_session(&state.session_id).await {
                        if let Some(runtime_state) = persisted.agent_runtime_state {
                            // Nit 1: only merge when the persisted record actually
                            // carries a bash wait — a failed earlier persist can
                            // leave a stale `None`, and overwriting the in-memory
                            // `Some` with it would silently drop the wait.
                            if runtime_state.waiting_for_bash.is_some() {
                                state.runtime_state.waiting_for_bash =
                                    runtime_state.waiting_for_bash;
                            }
                        }

                        let existing_ids: std::collections::HashSet<String> = session
                            .messages
                            .iter()
                            .map(|message| message.id.clone())
                            .collect();
                        let mut appended = 0usize;
                        for message in persisted.messages {
                            let hidden_runtime_resume = message
                                .metadata
                                .as_ref()
                                .and_then(|metadata| metadata.get("runtime_kind"))
                                .and_then(|value| value.as_str())
                                .is_some_and(|kind| {
                                    kind == crate::runtime::config::BASH_COMPLETION_RESUME_KIND
                                });
                            if hidden_runtime_resume && !existing_ids.contains(message.id.as_str())
                            {
                                session.messages.push(message);
                                appended += 1;
                            }
                        }
                        if appended > 0 {
                            tracing::info!(
                                "[{}] Preserved {} hidden bash-completion resume message(s) during suspension save",
                                state.session_id,
                                appended
                            );
                        }
                    }
                }
            }
            _ => {}
        }

        if !config.hook_runner.is_empty() {
            crate::runtime::hooks::merge_session_hook_checkpoints(
                session,
                &mut state.runtime_state,
            );
        }

        if config.hook_runner.has_hooks_for(AgentHookPoint::AfterRound) {
            let hook_outcome = config
                .hook_runner
                .run_hooks(
                    AgentHookPoint::AfterRound,
                    &HookPayload::Round {
                        round: turn_counter + 1,
                    },
                    session,
                    &mut state.runtime_state,
                    Some(event_tx),
                )
                .await;
            let hook_result = crate::runtime::hooks::apply_hook_outcome(
                AgentHookPoint::AfterRound,
                hook_outcome,
                session,
                &mut state.runtime_state,
            );
            state_bridge::write_runtime_state(session, &state.runtime_state);
            hook_result?;
        }

        state_bridge::write_runtime_state(session, &state.runtime_state);

        sent_complete = sent_complete || outcome.sent_complete;
        if outcome.should_break {
            break;
        }
        if split_recovery.is_some() {
            turn_counter = turn_counter.saturating_add(1);
            continue;
        }

        // Bounded progress guard (#2425). When a round produced no tool calls,
        // nothing new can have been learned, yet the goal/task continuation gates
        // may still decide to continue. Without a bound, a disagreement between
        // those gates turns one execute into an unbounded stream of provider
        // requests (observed: 85 rounds, 19.8M prompt tokens for 27k output).
        // Count the streak and end the run instead of spinning.
        //
        // Only an UNBUDGETED loop is guarded. A counted loop has an explicit,
        // user-configured round budget and is expected to run its rounds even
        // when some use no tools, so it keeps its existing semantics — and its
        // own completion bookkeeping — untouched.
        if config.effective_counted_loop().is_none()
            && advance_no_tool_call_streak(
                &mut no_tool_call_continuation_streak,
                round_had_tool_calls,
            )
        {
            tracing::warn!(
                session_id = %state.session_id,
                consecutive_rounds = no_tool_call_continuation_streak,
                round = turn_counter + 1,
                "stopping run: consecutive no-tool-call rounds requested continuation \
                 without producing work"
            );
            state.runtime_state.status = AgentStatusState::Completed;
            state_bridge::write_runtime_state(session, &state.runtime_state);
            // Publish the terminal event the ordinary completion path would
            // have published. Breaking out of the loop skips that path, and the
            // caller has nothing to publish on this branch — without this the
            // run ends with an open SSE stream and a client that never sees it
            // finish.
            if !super::defers_terminal_complete(config) {
                let usage = round_activity.token_usage();
                let usage = to_event_token_usage(usage.prompt_tokens, usage.completion_tokens);
                if delivery.pending() || (ordinary_root && state.task_context.is_some()) {
                    state.terminal_usage_after_task = Some(usage);
                } else {
                    let _ = event_tx.send(AgentEvent::Complete { usage }).await;
                }
            }
            sent_complete = true;
            break;
        }

        if let Err(error) = spawn_task_evaluation_if_needed(
            turn_counter as usize,
            session,
            event_tx,
            config,
            state,
            state
                .auxiliary_models
                .fast_model_provider
                .clone()
                .unwrap_or_else(|| llm.clone()),
            cancel_token.clone(),
        ) {
            tracing::warn!(
                "[{}] Failed to spawn async task evaluation after round {}: {}",
                state.session_id,
                turn_counter + 1,
                error
            );
        }
        // A no-tool Goal response already went through its terminal check.
        if round_had_tool_calls || !config.goal_loop_active() {
            let gold_provider = select_gold_evaluation_provider(
                config,
                &llm,
                state.auxiliary_models.fast_model_provider.as_ref(),
            );
            if let Err(error) = spawn_gold_evaluation_if_needed(
                turn_counter as usize,
                session,
                event_tx,
                config,
                state,
                gold_provider,
                cancel_token.clone(),
            ) {
                tracing::warn!(
                    "[{}] Failed to spawn async Gold evaluation after round {}: {}",
                    state.session_id,
                    turn_counter + 1,
                    error
                );
            }
        }

        turn_counter += 1;

        // Counted loops have a hard total-round cap, including finalizer work.
        // Do not grant an additional model summary beyond either host bound.
        if (config.effective_counted_loop().is_some() || config.loop_control.is_some())
            && check_run_budget_exceeded(&state.runtime_state.round, &config.run_budget).is_some()
        {
            crate::runtime::counted_loop::exhaust_budget(session, config).await?;
            break;
        }

        // --- Guard against the per-run resource budget (issue #221) ---
        //
        // Checked BEFORE max_rounds so a budget trip is reported with its own
        // reason even on a run that would also be about to hit max_rounds.
        // Mirrors the max_rounds guard exactly: one graceful summary turn,
        // then an unconditional stop — never a hard error, so the run stays
        // resumable and the session's history reads like a normal completion
        // plus a clear reason.
        if let Some(exceeded) =
            check_run_budget_exceeded(&state.runtime_state.round, &config.run_budget)
        {
            if !budget_summary_used {
                tracing::warn!(
                    "[{}] Run budget exceeded ({} limit={} actual={}) — granting one summary turn before stopping.",
                    state.session_id,
                    exceeded.kind,
                    exceeded.limit,
                    exceeded.actual,
                );
                session.metadata.insert(
                    "runtime.completion_reason".to_string(),
                    "budget_exceeded".to_string(),
                );
                session.metadata.insert(
                    "runtime.budget_exceeded_kind".to_string(),
                    exceeded.kind.to_string(),
                );
                let mut summary = Message::user(format!(
                    "The run's resource budget ({}, limit={}, reached={}) was exceeded; the \
                     task was stopped before completion. Stop working now and summarize your \
                     progress so far and what remains.",
                    exceeded.kind, exceeded.limit, exceeded.actual
                ));
                summary.metadata = Some(serde_json::json!({"runtime_kind": "run_budget_summary"}));
                session.add_message(summary);
                let _ = event_tx
                    .send(AgentEvent::BudgetExceeded {
                        session_id: state.session_id.clone(),
                        kind: exceeded.kind.to_string(),
                        limit: exceeded.limit,
                        actual: exceeded.actual,
                    })
                    .await;
                budget_summary_used = true;
                discovery_correction_pending = None;
                continue;
            }

            tracing::warn!(
                "[{}] Run budget exceeded ({} limit={} actual={}) — stopping the run before completion.",
                state.session_id,
                exceeded.kind,
                exceeded.limit,
                exceeded.actual,
            );
            break;
        }

        // --- Guard against the run's round cap (issue #29) ---
        //
        // The cap is `config.run_budget.max_rounds` — `None` (the default)
        // means UNLIMITED rounds: this guard is skipped entirely and the run
        // ends only when the model stops calling tools, another guardrail
        // trips, or the run is cancelled. The historical hard-coded 200 was
        // removed in favor of this opt-in budget field.
        //
        // When a cap IS configured, hitting it must be DISTINGUISHABLE from a
        // normal completion, not silent. On exhaustion we:
        //   1. stamp `runtime.completion_reason` = "max_rounds_reached"
        //      (mirroring the `runtime.suspend_reason` convention) so the
        //      finalize/Complete path — and the UI reading session metadata —
        //      can tell exhaustion apart from real success;
        //   2. log a tracing::warn!;
        //   3. inject a VISIBLE user-facing notification explaining the stop.
        //
        // Grant one final text-only summary request. The local sentinel selects
        // a tool-free wire request and the terminal response path above.
        if let Some(max_rounds) = config.run_budget.max_rounds {
            if (config.effective_counted_loop().is_some() || config.loop_control.is_some())
                && turn_counter >= max_rounds
            {
                crate::runtime::counted_loop::exhaust_budget(session, config).await?;
                break;
            }
            if turn_counter >= max_rounds {
                tracing::warn!(
                    "[{}] Reached max rounds ({}) — granting one summary turn before stopping.",
                    state.session_id,
                    max_rounds
                );
                session.metadata.insert(
                    "runtime.completion_reason".to_string(),
                    "max_rounds_reached".to_string(),
                );
                // Single visible user turn that both notifies the user WHY the
                // run stopped and prompts the model to summarize. It MUST be one
                // message: two consecutive user messages would violate strict
                // role alternation (Anthropic 400s on it), breaking the summary
                // turn and the next resume. One user turn keeps alternation valid
                // (a preceding Tool message is merged into it by the serializer).
                let mut summary = Message::user(format!(
                    "Reached the maximum of {0} rounds; the task was stopped before \
                     completion. Summarize the progress, verified outputs, and remaining \
                     work in text only. Do not call tools or claim unfinished work is complete.",
                    max_rounds
                ));
                summary.metadata = Some(serde_json::json!({"runtime_kind": "max_rounds_summary"}));
                session.add_message(summary);
                max_rounds_summary_used = true;
                discovery_correction_pending = None;
                continue;
            }
        }
    }

    // Harvest results that are already ready, but never turn run finalization
    // into a barrier on an auxiliary evaluator. Unfinished and queued work is
    // cancelled below; generation checks still reject any completed stale
    // snapshot before it can mutate the task list.
    poll_completed_task_evaluation(state).await;
    apply_completed_task_evaluation(session, event_tx, config, state).await;
    poll_completed_gold_evaluation(state).await;
    apply_completed_gold_evaluation(session, config, state).await;

    // An explicit peer/user SessionInbox delivery may interrupt a specific
    // child/Bash wait for one reasoning turn, but it never transfers or erases
    // ownership of that wait. Re-read the durable control plane at terminal so
    // a completion that cleared the wait during this run wins over the stale
    // live snapshot; otherwise restore the suspended gate for the remaining
    // work.
    if !session.metadata.contains_key("runtime.suspend_reason") {
        if let Some(storage) = config.storage.as_ref() {
            if let Ok(Some(persisted)) = storage.load_session(&state.session_id).await {
                if let Some(persisted_state) = persisted.agent_runtime_state {
                    state.runtime_state.waiting_for_children = persisted_state.waiting_for_children;
                    state.runtime_state.waiting_for_bash = persisted_state.waiting_for_bash;
                    state.runtime_state.waiting_for_conditions =
                        persisted_state.waiting_for_conditions;
                }
            }
        }
        let reason = if state.runtime_state.waiting_for_children.is_some() {
            Some(("waiting_for_children", "ChildCompletion"))
        } else if state.runtime_state.waiting_for_conditions.is_some() {
            Some(("waiting_for_conditions", "ConditionCompletion"))
        } else if state.runtime_state.waiting_for_bash.is_some() {
            Some(("waiting_for_bash", "BashCompletion"))
        } else {
            None
        };
        if let Some((reason, hook_point)) = reason {
            state.runtime_state.status = AgentStatusState::Suspended;
            state.runtime_state.suspension = Some(SuspensionState {
                reason: reason.to_string(),
                suspended_at: Utc::now(),
                resumable: true,
                hook_point: Some(hook_point.to_string()),
            });
            session
                .metadata
                .insert("runtime.suspend_reason".to_string(), reason.to_string());
            state_bridge::write_runtime_state(session, &state.runtime_state);
        }
    }

    let evaluation_stop_reason = if session.metadata.contains_key("runtime.suspend_reason") {
        "run_suspended"
    } else {
        "run_completed"
    };
    abort_in_flight_evaluations(state, event_tx, evaluation_stop_reason).await;

    Ok(sent_complete)
}

/// Heuristic task complexity classification based on tool call names.
///
/// This is used when `features.dynamic_model_routing` is enabled but
/// `MiniLoopExecutor` is not wired through the runner.
fn heuristic_complexity(
    tool_calls: &[bamboo_agent_core::tools::ToolCall],
) -> crate::runtime::complexity_classifier::TaskComplexity {
    use crate::runtime::complexity_classifier::TaskComplexity;

    let simple_tools = [
        "Read",
        "Glob",
        "Grep",
        "Bash",
        "exec_command",
        "write_stdin",
    ];
    let complex_tools = ["Agent", "SubAgent", "TodoWrite"];

    let names: Vec<&str> = tool_calls
        .iter()
        .map(|tc| tc.function.name.as_str())
        .collect();

    if names.iter().any(|n| complex_tools.contains(n)) {
        return TaskComplexity::Complex;
    }

    if names.iter().all(|n| simple_tools.contains(n)) && !names.is_empty() {
        return TaskComplexity::Simple;
    }

    TaskComplexity::Standard
}

#[cfg(test)]
#[tokio::test]
async fn orchestration_only_discovery_is_readonly_and_role_scoped() {
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    let schemas = [
        "Read",
        "SubAgent",
        "exec_command",
        "write_stdin",
        "load_skill",
        "workflow_run",
        "memory",
        "vendor::Read",
    ]
    .into_iter()
    .map(|name| bamboo_agent_core::tools::ToolSchema {
        schema_type: "function".into(),
        function: bamboo_agent_core::tools::FunctionSchema {
            name: name.into(),
            description: name.into(),
            parameters: serde_json::json!({"type":"object"}),
        },
    })
    .collect::<Vec<_>>();
    let config = AgentLoopConfig::default();
    for ultra in [false, true] {
        supervisor.set_root_orchestration_only(ultra).unwrap();
        let before = serde_json::to_value(&supervisor).unwrap();
        ensure_discovery_allowed(&mut supervisor, &config)
            .await
            .unwrap();
        let discovery = CompleteCapabilityDiscovery::new(&supervisor, &config, &schemas, true)
            .await
            .unwrap();
        assert!(
            discovery.commands.is_none(),
            "Supervisor must not open Skill/Workflow discovery"
        );
        assert_eq!(
            discovery
                .catalog
                .iter()
                .map(|entry| entry.execution_name())
                .collect::<Vec<_>>(),
            ["SubAgent"]
        );
        let request = serde_json::from_value(
            serde_json::json!({"query":"SubAgent","kinds":["tool"],"limit":1}),
        )
        .unwrap();
        let found = discovery.discover_complete_schemas(&request).unwrap();
        assert_eq!(
            found
                .iter()
                .map(|schema| schema.function.name.as_str())
                .collect::<Vec<_>>(),
            ["SubAgent"]
        );
        assert_eq!(serde_json::to_value(&supervisor).unwrap(), before);
    }
    let mut ordinary = Session::new("ordinary-ultra", "model");
    ordinary.metadata.insert("role".into(), "supervisor".into());
    ordinary.set_root_orchestration_only(true).unwrap();
    ensure_discovery_allowed(&mut ordinary, &config)
        .await
        .unwrap();
    let discovery = CompleteCapabilityDiscovery::new(&ordinary, &config, &schemas, true)
        .await
        .unwrap();
    assert!(discovery.commands.is_some());
    assert_eq!(
        discovery
            .catalog
            .iter()
            .map(|entry| entry.execution_name())
            .collect::<Vec<_>>(),
        [
            "Read",
            "SubAgent",
            "exec_command",
            "write_stdin",
            "load_skill",
            "workflow_run",
            "memory",
            "vendor::Read"
        ]
    );
    let memory_query =
        serde_json::from_value(serde_json::json!({"query":"memory","kinds":["tool"],"limit":1}))
            .unwrap();
    assert_eq!(
        discovery.discover_complete_schemas(&memory_query).unwrap()[0]
            .function
            .name,
        "memory"
    );
    let request =
        serde_json::from_value(serde_json::json!({"query":"exec_command","kinds":["tool"]}))
            .unwrap();
    assert!(discovery
        .discover_complete_schemas(&request)
        .unwrap()
        .iter()
        .all(|schema| !matches!(
            schema.function.name.as_str(),
            "exec_command" | "write_stdin"
        )));
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn ql_main_pipeline_observes_real_new_then_terminal_or_cancel_drops_owner() {
        for cancelled in [false, true] {
            let home = tempfile::tempdir().unwrap();
            let store = Arc::new(
                bamboo_storage::SessionStoreV2::new(home.path().into())
                    .await
                    .unwrap(),
            );
            let storage: Arc<dyn Storage> = store.clone();
            let persistence: Arc<dyn bamboo_domain::RuntimeSessionPersistence> =
                Arc::new(bamboo_storage::LockedSessionStore::new(storage.clone()));
            let inbox: Arc<dyn SessionInboxPort> = Arc::new(bamboo_storage::FileSessionInbox::new(
                store,
                SessionInboxLimits::default(),
            ));
            let mut session = Session::new_child("ql-main", "parent", "model", "Child");
            session.add_message(Message::system("base system"));
            storage.save_session(&session).await.unwrap();
            let mut expected = Vec::new();
            for text in [
                "first current input",
                "second current input without selection",
            ] {
                let envelope = SessionMessageEnvelope::user_input(&session.id, text);
                expected.push(envelope.id.to_string());
                let receipt = inbox.deliver(&envelope).await.unwrap();
                inbox
                    .mark_activation_eligible(
                        &session.id,
                        receipt.generation,
                        SessionActivationPolicy::InterruptSpecificWait,
                    )
                    .await
                    .unwrap();
            }
            let mut config = AgentLoopConfig {
                storage: Some(storage),
                persistence: Some(persistence),
                session_inbox: Some(inbox.clone()),
                skip_initial_user_message: true,
                model_name: Some("model".into()),
                run_budget: bamboo_config::RunBudgetConfig {
                    max_rounds: Some(2),
                    ..Default::default()
                },
                ..Default::default()
            };
            let provider = Arc::new(ContextProbeProvider::default());
            let tools = Arc::new(bamboo_tools::BuiltinToolExecutorBuilder::new().build());
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut state = e2e_loop_state(&session.id);
            let (tx, _rx) = tokio::sync::mpsc::channel(256);
            // Inspect the actual inner consumer before the outer terminal fence.
            assert!(super::run_pipeline_inner(
                &mut session,
                &tx,
                provider.clone(),
                tools.clone(),
                &cancel,
                &mut config,
                &mut state,
                &mut super::DeliveryReplies::default(),
                &mut super::ObservationReceipt::default(),
            )
            .await
            .unwrap());
            let batch = state
                .current_inputs
                .as_ref()
                .expect("production shared prelude moved real New");
            assert_eq!(
                batch
                    .records()
                    .iter()
                    .map(|r| r.input_id.clone())
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(batch.records().iter().all(|r| r.request.is_none()));
            assert_eq!(batch.execution_id(), state.execution_id);
            assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            if cancelled {
                cancel.cancel();
            }
            let result = super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                tools,
                &cancel,
                &mut config,
                &mut state,
            )
            .await;
            assert!(
                state.current_inputs.is_none(),
                "outer terminal fence drops prior N for every return"
            );
            if cancelled {
                assert!(matches!(result, Err(AgentError::Cancelled)));
            } else {
                assert!(result.unwrap());
            }
            assert_eq!(
                provider.calls.load(std::sync::atomic::Ordering::SeqCst),
                if cancelled { 1 } else { 2 }
            );
            assert_eq!(inbox.inspect(&session.id).await.unwrap().claimed, 0);
        }
    }

    use super::super::startup::{InFlightTaskEvaluation, OverflowRecoveryState};
    use super::{
        apply_successful_explicit_activation, assistant_with_visible_identity,
        build_guardian_review_prompt, build_openai_client_tool_search_outputs,
        check_run_budget_exceeded, commit_assistant_message,
        commit_openai_client_tool_search_round, commit_sticky_fallback_discovery_round,
        effective_callable_set_for_round, is_child_spawn_call, is_overflow_recoverable,
        is_terminal_child_status, map_turn_error_status, maybe_spawn_guardian_review,
        maybe_suspend_for_orphaned_children, maybe_suspend_for_outstanding_bash,
        scope_discovered_gateway_schema, should_retry_turn_error, sticky_fallback_definition_delta,
        sticky_fallback_tool_result, sticky_result_definition_values, suspend_to_wait_for_bash,
        validate_explicit_activation_first_step, validated_sticky_fallback_loaded_tool_names,
    };
    use crate::project_context::{
        ProjectContextError, ProjectContextResolver, ProjectContextSource, ProjectDescriptor,
    };
    use crate::runtime::config::{AgentLoopConfig, GuardianConfig, GuardianSpawner};
    use crate::runtime::goal_state::{
        ensure_goal_state, read_goal_state, write_goal_state, GoalDeclaredStatus, GoalRuntimeStatus,
    };
    use crate::runtime::guardian_state::{
        ensure_guardian_state, read_guardian_state, write_guardian_state, GuardianPhase,
        GuardianVerdict,
    };
    use crate::runtime::runner::state_bridge;
    use bamboo_agent_core::storage::Storage;
    use bamboo_agent_core::{
        AgentError, AgentEvent, AgentHook, Message, Session, StreamTimeoutError, StreamTimeoutPhase,
    };
    use bamboo_domain::session::runtime_state::{
        AgentStatusState, ChildWaitPolicy, WaitingForChildrenState,
    };
    use bamboo_domain::{
        AgentHookPoint, AgentRuntimeState, CapabilityLoadingMode, HookPayload, HookResult,
        ProjectId, ProjectResourceSummary, SessionActivationPolicy, SessionInboxLimits,
        SessionInboxPort, SessionMessageEnvelope,
    };
    use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
    use bamboo_metrics::{
        RoundStatus as MetricsRoundStatus, SessionStatus as MetricsSessionStatus,
        TokenUsage as MetricsTokenUsage,
    };
    use bamboo_skills::{SkillManager, SkillStoreConfig};
    use chrono::Utc;
    use futures::stream;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    #[test]
    fn visible_identity_is_reused_by_persisted_assistant_message() {
        let created_at = chrono::DateTime::parse_from_rfc3339("2026-09-22T19:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let identity = crate::runtime::stream::handler::VisibleMessageIdentity {
            message_id: "stable-visible-message".to_string(),
            created_at,
        };

        let message = assistant_with_visible_identity(
            Message::assistant("visible text", None),
            Some(identity),
        );

        assert_eq!(message.id, "stable-visible-message");
        assert_eq!(message.created_at, created_at);
        assert_eq!(message.content, "visible text");
        assert_eq!(message.role, bamboo_agent_core::Role::Assistant);
    }

    fn pending_explicit_session() -> Session {
        let mut session = Session::new("explicit-gate", "model");
        session.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTION_SOURCE_KEY.to_string(),
            "explicit".to_string(),
        );
        session.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY.to_string(),
            "[\"review\"]".to_string(),
        );
        session
    }

    fn activation_call(id: &str, name: &str, arguments: &str) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: arguments.to_string(),
            },
        }
    }

    fn native_client_search_item_with_arguments(
        call_id: &str,
        arguments: serde_json::Value,
    ) -> bamboo_domain::ProviderTranscriptItem {
        bamboo_domain::ProviderTranscriptItem::try_from_payload(
            bamboo_domain::ProviderFamily::OpenAi,
            bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
            bamboo_domain::ProviderTranscriptOrigin::Provider,
            bamboo_domain::ProviderTranscriptAuthor::Model,
            serde_json::json!({
                "type":"tool_search_call","id":format!("tsc_pipeline_{call_id}"),
                "execution":"client","call_id":call_id,
                "status":"completed","arguments":arguments
            }),
        )
        .unwrap()
    }

    fn native_client_search_item_for(
        call_id: &str,
        query: &str,
    ) -> bamboo_domain::ProviderTranscriptItem {
        native_client_search_item_with_arguments(call_id, serde_json::json!({"query":query}))
    }

    fn native_client_search_item() -> bamboo_domain::ProviderTranscriptItem {
        native_client_search_item_for("search_1", "orders")
    }

    fn loading_test_schema(name: &str) -> bamboo_agent_core::tools::ToolSchema {
        loading_test_schema_with_description(name, "")
    }

    fn loading_test_schema_with_description(
        name: &str,
        description: &str,
    ) -> bamboo_agent_core::tools::ToolSchema {
        bamboo_agent_core::tools::ToolSchema {
            schema_type: "function".to_string(),
            function: bamboo_agent_core::tools::FunctionSchema {
                name: name.to_string(),
                description: description.to_string(),
                parameters: serde_json::json!({"type":"object"}),
            },
        }
    }

    #[test]
    fn discovered_catalog_gateways_are_scoped_to_matching_ids_and_metadata() {
        let skill_gateway =
            bamboo_domain::ClassifiedToolSchema::new(bamboo_agent_core::tools::ToolSchema {
                schema_type: "function".to_string(),
                function: bamboo_agent_core::tools::FunctionSchema {
                    name: "load_skill".to_string(),
                    description: "Load one instruction Skill".to_string(),
                    parameters: serde_json::json!({
                        "type":"object",
                        "properties":{
                            "skill_id":{"type":"string"},
                            "detail":{"type":"string"}
                        },
                        "required":["skill_id"]
                    }),
                },
            })
            .unwrap();
        let skill_match = bamboo_domain::CapabilityMatch {
            capability_ref: "skill:review-helper".to_string(),
            kind: bamboo_domain::CapabilityKind::Skill,
            display_name: "Review Helper".to_string(),
            summary: "Review a change".to_string(),
            source: bamboo_domain::CapabilitySource::User,
            revision: Some(7),
            status: bamboo_domain::CapabilityStatus::Valid,
            invocation_policy: None,
            invocation_target: bamboo_domain::CapabilityInvocationTarget::Skill {
                name: "load_skill".to_string(),
                skill_id: "review-helper".to_string(),
                source: bamboo_domain::CapabilitySource::User,
                revision: 7,
            },
        };
        let second_skill_match = bamboo_domain::CapabilityMatch {
            capability_ref: "skill:lint-helper".to_string(),
            kind: bamboo_domain::CapabilityKind::Skill,
            display_name: "Lint Helper".to_string(),
            summary: "Run focused lint checks".to_string(),
            source: bamboo_domain::CapabilitySource::Project,
            revision: Some(3),
            status: bamboo_domain::CapabilityStatus::Valid,
            invocation_policy: None,
            invocation_target: bamboo_domain::CapabilityInvocationTarget::Skill {
                name: "load_skill".to_string(),
                skill_id: "lint-helper".to_string(),
                source: bamboo_domain::CapabilitySource::Project,
                revision: 3,
            },
        };
        let skill_schema =
            scope_discovered_gateway_schema(&skill_gateway, &[&skill_match, &second_skill_match]);
        let skill = bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json(
            &skill_schema,
        );
        assert_eq!(
            skill["parameters"]["properties"]["skill_id"]["enum"],
            serde_json::json!(["review-helper", "lint-helper"])
        );
        assert!(!skill["parameters"]["properties"]["skill_id"]["enum"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("unmatched-skill")));
        assert_eq!(
            skill["parameters"]["properties"]["detail"]["type"], "string",
            "the rest of the real gateway schema remains complete"
        );
        assert!(skill["description"]
            .as_str()
            .unwrap()
            .contains("revision=7"));
        assert!(skill["description"]
            .as_str()
            .unwrap()
            .contains("source=user"));
        let skill_description = skill["description"].as_str().unwrap();
        let first_skill = skill_description
            .find("review-helper — Review Helper — Review a change [revision=7, source=user]")
            .unwrap();
        let second_skill = skill_description
            .find(
                "lint-helper — Lint Helper — Run focused lint checks [revision=3, source=project]",
            )
            .unwrap();
        assert!(
            first_skill < second_skill,
            "discovery relevance order is kept"
        );

        let workflow_gateway =
            bamboo_domain::ClassifiedToolSchema::new(bamboo_agent_core::tools::ToolSchema {
                schema_type: "function".to_string(),
                function: bamboo_agent_core::tools::FunctionSchema {
                    name: "workflow_run".to_string(),
                    description: "Run a catalog Workflow".to_string(),
                    parameters: serde_json::json!({
                        "type":"object",
                        "properties":{
                            "action":{"type":"string","enum":["start","list"]},
                            "workflow_id":{"type":"string"},
                            "revision":{"type":"integer","minimum":1}
                        },
                        "required":["action"],
                        "additionalProperties":false
                    }),
                },
            })
            .unwrap();
        let workflow_match = bamboo_domain::CapabilityMatch {
            capability_ref: "workflow:review-pipeline".to_string(),
            kind: bamboo_domain::CapabilityKind::Workflow,
            display_name: "Review Pipeline".to_string(),
            summary: "Review a repository".to_string(),
            source: bamboo_domain::CapabilitySource::Workspace,
            revision: Some(9),
            status: bamboo_domain::CapabilityStatus::Valid,
            invocation_policy: None,
            invocation_target: bamboo_domain::CapabilityInvocationTarget::Workflow {
                name: "workflow_run".to_string(),
                workflow_id: "review-pipeline".to_string(),
                source: bamboo_domain::CapabilitySource::Workspace,
                revision: 9,
            },
        };
        let second_workflow_match = bamboo_domain::CapabilityMatch {
            capability_ref: "workflow:lint-pipeline".to_string(),
            kind: bamboo_domain::CapabilityKind::Workflow,
            display_name: "Lint Pipeline".to_string(),
            summary: "Lint the selected package".to_string(),
            source: bamboo_domain::CapabilitySource::Project,
            revision: Some(4),
            status: bamboo_domain::CapabilityStatus::Valid,
            invocation_policy: None,
            invocation_target: bamboo_domain::CapabilityInvocationTarget::Workflow {
                name: "workflow_run".to_string(),
                workflow_id: "lint-pipeline".to_string(),
                source: bamboo_domain::CapabilitySource::Project,
                revision: 4,
            },
        };
        let allowed = |arguments| {
            super::scoped_command_allows(&[&workflow_match, &second_workflow_match], arguments)
        };
        assert!(allowed(
            r#"{"action":"start","workflow_id":"review-pipeline","revision":9}"#
        ));
        assert!(
            !allowed(r#"{"action":"start","workflow_id":"review-pipeline","revision":4}"#),
            "different workflow revisions cannot be combined"
        );
        assert!(!allowed(r#"{"action":"list"}"#));
        assert!(!allowed(r#"{"action":"restart","run_id":"other"}"#));
        assert!(!allowed(
            r#"{"action":"start","workflow_id":"review-pipeline"}"#
        ));
        let workflow_schema = scope_discovered_gateway_schema(
            &workflow_gateway,
            &[&workflow_match, &second_workflow_match],
        );
        let workflow =
            bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json(
                &workflow_schema,
            );
        assert_eq!(
            workflow["parameters"]["properties"]["workflow_id"]["enum"],
            serde_json::json!(["review-pipeline", "lint-pipeline"])
        );
        assert_eq!(
            workflow["parameters"]["properties"]["revision"]["enum"],
            serde_json::json!([9, 4])
        );
        assert!(!workflow["parameters"]["properties"]["workflow_id"]["enum"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("unmatched-workflow")));
        assert_eq!(
            workflow["parameters"]["properties"]["action"]["enum"],
            serde_json::json!(["start", "list"])
        );
        assert!(workflow["description"]
            .as_str()
            .unwrap()
            .contains("revision=9"));
        assert!(workflow["description"]
            .as_str()
            .unwrap()
            .contains("source=workspace"));
        let workflow_description = workflow["description"].as_str().unwrap();
        let first_workflow = workflow_description
            .find(
                "review-pipeline — Review Pipeline — Review a repository [revision=9, source=workspace]",
            )
            .unwrap();
        let second_workflow = workflow_description
            .find(
                "lint-pipeline — Lint Pipeline — Lint the selected package [revision=4, source=project]",
            )
            .unwrap();
        assert!(
            first_workflow < second_workflow,
            "workflow relevance order is kept"
        );
    }

    #[test]
    fn sticky_skill_a_then_b_keeps_each_complete_definition_and_repeats_b_as_empty() {
        use bamboo_skills::runtime_metadata::{
            SKILL_RUNTIME_ACTIVATION_GENERATION_KEY, SKILL_RUNTIME_SELECTED_CATALOG_KEY,
            SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY,
        };

        fn scoped_skill(
            skill_id: &str,
            display_name: &str,
            summary: &str,
            revision: u64,
            source: bamboo_domain::CapabilitySource,
        ) -> bamboo_agent_core::tools::ToolSchema {
            let gateway =
                bamboo_domain::ClassifiedToolSchema::new(bamboo_agent_core::tools::ToolSchema {
                    schema_type: "function".to_string(),
                    function: bamboo_agent_core::tools::FunctionSchema {
                        name: "load_skill".to_string(),
                        description: "Load one instruction Skill".to_string(),
                        parameters: serde_json::json!({
                            "type":"object",
                            "properties":{
                                "skill_id":{"type":"string"},
                                "detail":{"type":"string"}
                            },
                            "required":["skill_id"],
                            "additionalProperties":false
                        }),
                    },
                })
                .unwrap();
            let matched = bamboo_domain::CapabilityMatch {
                capability_ref: format!("skill:{skill_id}"),
                kind: bamboo_domain::CapabilityKind::Skill,
                display_name: display_name.to_string(),
                summary: summary.to_string(),
                source,
                revision: Some(revision),
                status: bamboo_domain::CapabilityStatus::Valid,
                invocation_policy: None,
                invocation_target: bamboo_domain::CapabilityInvocationTarget::Skill {
                    name: "load_skill".to_string(),
                    skill_id: skill_id.to_string(),
                    source,
                    revision,
                },
            };
            scope_discovered_gateway_schema(&gateway, &[&matched])
        }

        fn append_sticky_definition(
            session: &mut Session,
            call_id: &str,
            schema: &bamboo_agent_core::tools::ToolSchema,
            canonical_new_names: &[String],
        ) {
            let mut assistant = Message::assistant(
                "",
                Some(vec![activation_call(
                    call_id,
                    bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                    r#"{"query":"skill"}"#,
                )]),
            );
            assistant.never_compress = true;
            session.add_message(assistant);
            let payload = serde_json::to_string(&serde_json::json!({
                "tools":[serde_json::to_value(schema).unwrap()]
            }))
            .unwrap();
            let mut result = sticky_fallback_tool_result(
                call_id,
                format!("<loaded_tools>{payload}</loaded_tools>"),
                true,
                canonical_new_names,
            );
            result.metadata.as_mut().unwrap()["instruction_catalog_fingerprint"] =
                serde_json::json!(super::instruction_discovery_fingerprint(session).unwrap());
            session.add_message(result);
        }

        let skill_a = scoped_skill(
            "skill-a",
            "Skill A",
            "Review alpha changes",
            3,
            bamboo_domain::CapabilitySource::Project,
        );
        let skill_b = scoped_skill(
            "skill-b",
            "Skill B",
            "Review beta changes",
            5,
            bamboo_domain::CapabilitySource::User,
        );
        let mut session = Session::new("sticky-skill-delta", "chat-model");
        session.metadata.extend([
            (SKILL_RUNTIME_ACTIVATION_GENERATION_KEY.into(), "1".into()),
            (
                SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY.into(),
                r#"{"skill-a":3,"skill-b":5}"#.into(),
            ),
            (
                SKILL_RUNTIME_SELECTED_CATALOG_KEY.into(),
                r#"[{"id":"skill-a","revision":3},{"id":"skill-b","revision":5}]"#.into(),
            ),
        ]);
        append_sticky_definition(
            &mut session,
            "skill-search-a",
            &skill_a,
            &["load_skill".to_string()],
        );

        let delta_b =
            sticky_fallback_definition_delta(&session, std::slice::from_ref(&skill_b)).unwrap();
        assert_eq!(delta_b, vec![serde_json::to_value(&skill_b).unwrap()]);
        assert_eq!(
            delta_b[0]["function"]["parameters"]["properties"]["skill_id"]["enum"],
            serde_json::json!(["skill-b"])
        );
        assert!(delta_b[0]["function"]["description"]
            .as_str()
            .unwrap()
            .contains("skill-b — Skill B — Review beta changes [revision=5, source=user]"));

        append_sticky_definition(&mut session, "skill-search-b", &skill_b, &[]);
        assert!(
            sticky_fallback_definition_delta(&session, std::slice::from_ref(&skill_b))
                .unwrap()
                .is_empty(),
            "repeating the same scoped Skill B definition emits an empty delta"
        );
        assert_eq!(
            super::validated_sticky_fallback_results(&session)
                .into_iter()
                .flat_map(|(_, definitions)| definitions)
                .collect::<Vec<_>>(),
            vec![
                serde_json::to_value(&skill_a).unwrap(),
                serde_json::to_value(&skill_b).unwrap()
            ],
            "different scoped definitions sharing load_skill remain independently visible"
        );
    }

    #[tokio::test]
    async fn client_search_filters_core_before_applying_the_result_limit() {
        let tools = vec![
            loading_test_schema_with_description("Read", "Read repository files"),
            loading_test_schema_with_description("ReadArchive", "Read archived repository files"),
        ];
        let call = native_client_search_item_with_arguments(
            "search_deferred_limit",
            serde_json::json!({"query":"read","kinds":["tool"],"limit":1}),
        );
        let outputs = build_openai_client_tool_search_outputs(
            &Session::new("deferred-before-limit", "gpt-5.6"),
            &AgentLoopConfig::default(),
            &tools,
            &[call],
        )
        .await
        .unwrap();

        assert_eq!(outputs.len(), 1);
        assert_eq!(
            outputs[0].item.payload()["tools"],
            serde_json::json!([{
                "type":"function",
                "name":"ReadArchive",
                "description":"Read archived repository files",
                "parameters":{"type":"object","properties":{}},
                "strict":false,
                "defer_loading":true
            }]),
            "the initially visible Core candidate must not consume limit=1"
        );
    }

    #[tokio::test]
    async fn legacy_browser_discovery_loads_browser_for_the_requesting_ultra_chat() {
        let mut browser = loading_test_schema_with_description(
            "browser",
            "Operate the browser page shared with this chat",
        );
        browser.function.parameters = serde_json::json!({
            "type":"object",
            "properties":{
                "action":{"type":"string","enum":["navigate","snapshot","click","fill","press","scroll","screenshot"]},
                "url":{"type":"string"},
                "selector":{"type":"string"},
                "text":{"type":"string"},
                "expected_epoch":{"type":"integer"}
            },
            "required":["action"],
            "additionalProperties":false
        });
        let tools = vec![
            loading_test_schema_with_description("Read", "Read files"),
            loading_test_schema_with_description("Glob", "Find paths"),
            browser.clone(),
            loading_test_schema_with_description("browser_eval", "Run JavaScript in the browser"),
        ];
        let provider: Arc<dyn LLMProvider> = Arc::new(CodexSearchLoopProvider {
            calls: AtomicUsize::new(0),
        });
        let mut first_chat = Session::new("browser-chat-a", "chat-model");
        first_chat.set_root_orchestration_only(true).unwrap();
        let mut second_chat = Session::new("browser-chat-b", "chat-model");

        let initial = crate::runtime::runner::round_lifecycle::request_tool_schemas_for_session(
            &first_chat,
            &provider,
            "chat-model",
            &tools,
        )
        .await;
        assert!(initial.iter().all(|tool| tool.function.name != "browser"));
        assert!(initial
            .iter()
            .any(|tool| tool.function.name == "discover_capabilities"));
        assert!(initial.iter().all(|tool| tool.function.name != "Glob"));
        let first_before = effective_callable_set_for_round(
            &first_chat,
            &tools,
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        );
        assert!(!first_before.contains_execution_name("Glob"));
        assert!(!first_before.contains_execution_name("browser"));

        commit_sticky_fallback_discovery_round(
            stream_output_with_tool_call(activation_call(
                "browser-search-a",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                r#"{"query":"browser","kinds":["tool"],"limit":1}"#,
            )),
            &mut first_chat,
            &AgentLoopConfig::default(),
            &tools,
        )
        .await
        .unwrap();
        let loaded = first_chat.messages.last().unwrap();
        let definitions = sticky_result_definition_values(loaded).unwrap();
        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0]["function"]["name"], "browser");
        assert_eq!(
            definitions[0]["function"]["parameters"],
            browser.function.parameters
        );
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&first_chat, &tools),
            vec!["browser"]
        );
        let first_after = effective_callable_set_for_round(
            &first_chat,
            &tools,
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        );
        assert!(first_after.contains_execution_name("browser"));
        let resumed: Session =
            serde_json::from_value(serde_json::to_value(&first_chat).unwrap()).unwrap();
        assert!(effective_callable_set_for_round(
            &resumed,
            &tools,
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        )
        .contains_execution_name("browser"));
        let loaded_projection =
            crate::runtime::runner::round_lifecycle::request_tool_schemas_for_session(
                &first_chat,
                &provider,
                "chat-model",
                &tools,
            )
            .await;
        assert_eq!(
            loaded_projection
                .iter()
                .map(|tool| tool.function.name.as_str())
                .collect::<Vec<_>>(),
            ["Read", "browser", "discover_capabilities"]
        );

        let second_before = effective_callable_set_for_round(
            &second_chat,
            &tools,
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        );
        assert!(!second_before.contains_execution_name("browser"));
        let second_projection =
            crate::runtime::runner::round_lifecycle::request_tool_schemas_for_session(
                &second_chat,
                &provider,
                "chat-model",
                &tools,
            )
            .await;
        assert!(second_projection
            .iter()
            .all(|tool| tool.function.name != "browser"));

        commit_sticky_fallback_discovery_round(
            stream_output_with_tool_call(activation_call(
                "unrelated-search-b",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                r#"{"query":"paths","kinds":["tool"],"limit":1}"#,
            )),
            &mut second_chat,
            &AgentLoopConfig::default(),
            &tools,
        )
        .await
        .unwrap();
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&second_chat, &tools),
            vec!["Glob"]
        );

        second_chat.add_message(Message::assistant(
            "",
            Some(vec![activation_call("ordinary-browser", "browser", "{}")]),
        ));
        second_chat.add_message(Message::tool_result_with_status(
            "ordinary-browser",
            format!(
                "<loaded_tools>{}</loaded_tools>",
                serde_json::json!({"tools":[serde_json::to_value(&browser).unwrap()]})
            ),
            true,
        ));
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&second_chat, &tools),
            vec!["Glob"]
        );
        assert!(!effective_callable_set_for_round(
            &second_chat,
            &tools,
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        )
        .contains_execution_name("browser"));
    }

    struct FailingBrowserDiscoveryProjectSource {
        lookups: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ProjectContextSource for FailingBrowserDiscoveryProjectSource {
        async fn find_project(
            &self,
            _project_id: &ProjectId,
        ) -> Result<Option<ProjectDescriptor>, ProjectContextError> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            Err(ProjectContextError::Source(
                "project catalog is unavailable".to_string(),
            ))
        }
    }

    #[tokio::test]
    async fn legacy_browser_discovery_ignores_failing_project_skill_resolver() {
        let directory = tempfile::tempdir().unwrap();
        let source = Arc::new(FailingBrowserDiscoveryProjectSource {
            lookups: AtomicUsize::new(0),
        });
        let config = AgentLoopConfig {
            skill_manager: Some(Arc::new(SkillManager::with_config(SkillStoreConfig {
                skills_dir: directory.path().join("skills"),
                ..Default::default()
            }))),
            project_context_resolver: Some(Arc::new(ProjectContextResolver::new(source.clone()))),
            ..AgentLoopConfig::default()
        };
        let mut session = Session::new("browser-with-broken-skill-store", "chat-model");
        session.set_project_id_meta("browser-discovery-project".to_string());
        let tools = vec![loading_test_schema_with_description(
            "browser",
            "Operate the browser page shared with this chat",
        )];

        commit_sticky_fallback_discovery_round(
            stream_output_with_tool_call(activation_call(
                "browser-search-broken-store",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                r#"{"query":"browser","kinds":["tool"],"limit":1}"#,
            )),
            &mut session,
            &config,
            &tools,
        )
        .await
        .unwrap();
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&session, &tools),
            vec!["browser"]
        );
        assert_eq!(source.lookups.load(Ordering::SeqCst), 0);
        assert!(
            crate::runtime::runner::session_setup::skill_context::resolve_skill_store_for_session(
                &config, &session
            )
            .await
            .is_err()
        );
        assert_eq!(source.lookups.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn codex_native_tool_search_reads_parameters_without_resolving_skill_store() {
        let directory = tempfile::tempdir().unwrap();
        let source = Arc::new(FailingBrowserDiscoveryProjectSource {
            lookups: AtomicUsize::new(0),
        });
        let config = AgentLoopConfig {
            skill_manager: Some(Arc::new(SkillManager::with_config(SkillStoreConfig {
                skills_dir: directory.path().join("skills"),
                ..Default::default()
            }))),
            project_context_resolver: Some(Arc::new(ProjectContextResolver::new(source.clone()))),
            ..Default::default()
        };
        let mut session = Session::new("native-search-with-broken-skills", "gpt-5.6");
        session.set_project_id_meta("browser-discovery-project".to_string());
        let mut tool = loading_test_schema_with_description("lookup", "Search records");
        tool.function.parameters = serde_json::json!({
            "type":"object", "properties":{
                "entries":{"type":"array", "items":{"anyOf":[
                    {"type":"string", "description":"Meteorological forecast"},
                    {"type":"object", "properties":{"timezone":{"type":"string"}}}
                ]}}
            }, "required":["entries"], "additionalProperties":false
        });
        let outputs = build_openai_client_tool_search_outputs(
            &session,
            &config,
            std::slice::from_ref(&tool),
            &[native_client_search_item_for(
                "search_parameters",
                "meteorological!",
            )],
        )
        .await
        .unwrap();
        assert_eq!(
            outputs[0].item.payload()["tools"],
            serde_json::json!([
                bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json(
                    &tool
                )
            ])
        );
        assert_eq!(source.lookups.load(Ordering::SeqCst), 0);
        tool.function.parameters = serde_json::json!({
            "type":"object", "properties":{"postal_code":{"type":"string", "description":"District address"}},
            "required":["postal_code"]
        });
        let refreshed = build_openai_client_tool_search_outputs(
            &session,
            &config,
            std::slice::from_ref(&tool),
            &[native_client_search_item_for(
                "refreshed_parameters",
                "district",
            )],
        )
        .await
        .unwrap();
        assert_eq!(
            refreshed[0].item.payload()["tools"],
            serde_json::json!([
                bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json(
                    &tool
                )
            ])
        );
        let missing = build_openai_client_tool_search_outputs(
            &session,
            &config,
            std::slice::from_ref(&tool),
            &[native_client_search_item_for(
                "old_parameters",
                "meteorological",
            )],
        )
        .await
        .unwrap();
        assert_eq!(missing[0].item.payload()["tools"], serde_json::json!([]));
        let invalid_kind = native_client_search_item_with_arguments(
            "search_skill",
            serde_json::json!({
                "query":"review", "kinds":["skill"]
            }),
        );
        assert!(build_openai_client_tool_search_outputs(
            &session,
            &config,
            &[tool],
            &[invalid_kind]
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("Tools only"));
        assert_eq!(source.lookups.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn codex_search_explicit_legacy_commands_follow_tools_without_score_mixing() {
        use bamboo_skills::{
            WorkflowCatalogEntry, WorkflowCatalogSnapshot, WorkflowKind, WorkflowSource,
            WorkflowStatus,
        };
        let entry = WorkflowCatalogEntry {
            id: "calendar-review".into(),
            name: "Calendar review".into(),
            description: "Review calendar events".into(),
            kind: WorkflowKind::Instruction,
            source: WorkflowSource::User,
            revision: 1,
            content_digest: "digest".into(),
            version: "1".into(),
            invocation_policy: serde_json::json!({"explicit":true,"automatic":true}),
            argument_schema: serde_json::json!({"type":"object"}),
            status: WorkflowStatus::Valid,
            legacy: false,
            migration_status: None,
            last_error: None,
            winner: true,
            shadowed_candidates: Vec::new(),
        };
        let mut skills = WorkflowCatalogSnapshot::default();
        skills.entries.push(entry);
        let tool =
            loading_test_schema_with_description("calendar_lookup", "Look up calendar events");
        let mut gateway = loading_test_schema_with_description("load_skill", "Load instructions");
        gateway.function.parameters = serde_json::json!({"type":"object","properties":{"skill_id":{"type":"string"}},"required":["skill_id"]});
        let catalog = [tool.clone(), gateway]
            .into_iter()
            .filter_map(bamboo_domain::ClassifiedToolSchema::new)
            .collect::<Vec<_>>();
        let discovery = super::CompleteCapabilityDiscovery {
            tools: bamboo_tools::tool_search::ToolSearchIndex::from_resolved_catalog(&catalog),
            commands: Some(
                crate::capability_discovery::CapabilityDiscoveryIndex::from_snapshots(
                    Vec::new(),
                    &skills,
                    &WorkflowCatalogSnapshot::default(),
                    &Default::default(),
                ),
            ),
            catalog,
        };
        let request = bamboo_domain::DiscoverCapabilitiesRequest {
            query: "calendar".into(),
            kinds: Some(vec![
                bamboo_domain::CapabilityKind::Tool,
                bamboo_domain::CapabilityKind::Skill,
            ]),
            limit: Some(2),
        };
        let schemas = discovery.discover_complete_schemas(&request).unwrap();
        assert_eq!(schemas.len(), 2);
        assert_eq!(
            serde_json::to_value(&schemas[0]).unwrap(),
            serde_json::to_value(&tool).unwrap()
        );
        assert_eq!(schemas[1].function.name, "load_skill");
        assert_eq!(
            schemas[1].function.parameters["properties"]["skill_id"]["enum"],
            serde_json::json!(["calendar-review"])
        );
        let bounded = discovery
            .discover_complete_schemas(&bamboo_domain::DiscoverCapabilitiesRequest {
                limit: Some(1),
                ..request.clone()
            })
            .unwrap();
        assert_eq!(
            serde_json::to_value(bounded).unwrap(),
            serde_json::json!([tool])
        );
        let mut overlapping_catalog = discovery.catalog.clone();
        let mut overlapping_gateway = overlapping_catalog[1].schema().clone();
        overlapping_gateway.function.description = "Calendar instructions".into();
        overlapping_catalog[1] =
            bamboo_domain::ClassifiedToolSchema::new(overlapping_gateway).unwrap();
        let overlapping = super::CompleteCapabilityDiscovery {
            tools: bamboo_tools::tool_search::ToolSearchIndex::from_resolved_catalog(
                &overlapping_catalog,
            ),
            commands: discovery.commands.clone(),
            catalog: overlapping_catalog,
        };
        for limit in [1, 2, 3] {
            let tool_request = bamboo_domain::DiscoverCapabilitiesRequest {
                limit: Some(limit),
                kinds: Some(vec![bamboo_domain::CapabilityKind::Tool]),
                ..request.clone()
            };
            let complete_tools = overlapping
                .discover_complete_schemas(&tool_request)
                .unwrap();
            let expected_names = if limit == 1 {
                vec!["calendar_lookup"]
            } else {
                vec!["calendar_lookup", "load_skill"]
            };
            assert_eq!(
                complete_tools
                    .iter()
                    .map(|schema| schema.function.name.as_str())
                    .collect::<Vec<_>>(),
                expected_names,
                "the BM25 winner/order must stay explicit at limit={limit}"
            );
            for schema in &complete_tools {
                let original = overlapping
                    .catalog
                    .iter()
                    .find(|entry| entry.execution_name() == schema.function.name)
                    .unwrap();
                assert_eq!(
                    serde_json::to_value(schema).unwrap(),
                    serde_json::to_value(original.schema()).unwrap(),
                    "Tool-only {name} must keep its complete original definition",
                    name = schema.function.name
                );
            }
            let mixed = overlapping
                .discover_complete_schemas(&bamboo_domain::DiscoverCapabilitiesRequest {
                    limit: Some(limit),
                    ..request.clone()
                })
                .unwrap();
            assert!(mixed.len() <= limit);
            assert_eq!(
                mixed
                    .iter()
                    .map(|schema| schema.function.name.as_str())
                    .collect::<Vec<_>>(),
                expected_names,
                "command replacement must preserve Tools positions at limit={limit}"
            );
            assert_eq!(
                serde_json::to_value(&mixed[0]).unwrap(),
                serde_json::to_value(&complete_tools[0]).unwrap(),
                "limit=1 admits calendar_lookup and cannot add the unrelated gateway"
            );
            if limit >= 2 {
                let gateway = &mixed[1];
                assert_eq!(
                    gateway.function.parameters["properties"]["skill_id"]["enum"],
                    serde_json::json!(["calendar-review"])
                );
                assert!(gateway.function.description.contains("revision=1"));
                assert!(gateway.function.description.contains("source=user"));
                assert_ne!(serde_json::to_value(gateway).unwrap(), serde_json::to_value(&complete_tools[1]).unwrap(),
                    "explicit command must narrow an existing generic gateway even at the full limit=2");
            }
        }
    }

    struct SupervisorLoadingProvider {
        mode: CapabilityLoadingMode,
        calls: AtomicUsize,
        failure: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl LLMProvider for SupervisorLoadingProvider {
        async fn capability_loading_mode(
            &self,
            _: &str,
            required: Option<&str>,
        ) -> CapabilityLoadingMode {
            assert!(
                required.is_none(),
                "delegation must not become a forced named-tool call"
            );
            self.mode
        }

        async fn provider_visible_tool_footprint(
            &self,
            ir: &bamboo_llm::PromptIR,
            tools: &[bamboo_agent_core::tools::ToolSchema],
            _: &str,
            _: Option<&str>,
        ) -> Result<bamboo_llm::ProviderVisibleToolFootprint, LLMError> {
            if self.mode == CapabilityLoadingMode::Progressive {
                bamboo_llm::providers::openai::OpenAIProvider::new("test")
                    .with_responses_only_models(vec!["gpt-5*".into()])
                    .with_tool_search_execution(bamboo_llm::providers::common::openai_responses::ResponsesToolSearchExecution::Client)
                    .provider_visible_tool_footprint(ir, tools, "gpt-5.6", None)
                    .await
            } else {
                let projected =
                    bamboo_llm::providers::common::openai_compat::tools_to_openai_compat_json(
                        tools,
                    );
                Ok(bamboo_llm::ProviderVisibleToolFootprint {
                    segments: vec![bamboo_llm::ProviderVisibleToolSegment {
                        kind: bamboo_llm::ProviderVisibleToolSegmentKind::InitialFullDefinition,
                        serialized: serde_json::to_string(&projected)?,
                    }],
                })
            }
        }

        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            panic!("the controlled provider must receive the real PromptIR");
        }

        async fn chat_stream_ir(
            &self,
            ir: &bamboo_llm::PromptIR,
            tools: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
            options: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            assert!(options
                .and_then(|options| options.required_tool.as_ref())
                .is_none());
            assert!(tools.iter().all(|schema| !matches!(
                schema.function.name.as_str(),
                "exec_command" | "load_skill" | "vendor::SubAgent"
            )));
            let messages = ir.flatten();
            let count = self.calls.fetch_add(1, Ordering::SeqCst);
            let marker = "Current delegation route observation: ";
            let mut observations = messages
                .iter()
                .filter_map(|message| message.content.split_once(marker).map(|(_, facts)| facts));
            let observation = observations
                .next()
                .expect("Supervisor request must report current delegation state");
            assert!(
                observations.next().is_none(),
                "historical route observations must not replay"
            );
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| message
                        .content
                        .contains("Supervisor delegation-first policy"))
                    .count(),
                1,
                "the stable policy appears exactly once across discovery"
            );
            let observation = serde_json::Deserializer::from_str(observation)
                .into_iter::<serde_json::Value>()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(
                observation["auxiliary"]["SubAgent"],
                if count == 0 {
                    "discoverable"
                } else {
                    "callable"
                },
                "validated discovery must be reflected in the next request"
            );
            assert!(observation["main_execution"]
                .as_object()
                .unwrap()
                .values()
                .all(|state| state == "unavailable"));
            if self.mode == CapabilityLoadingMode::StickyFallback {
                assert!(tools.iter().any(|schema| schema.function.name
                    == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME));
                assert_eq!(
                    tools
                        .iter()
                        .any(|schema| schema.function.name == "SubAgent"),
                    count != 0
                );
            } else {
                let response_options = ir.responses_request_options(None);
                let body = bamboo_llm::providers::common::openai_responses::build_responses_body_with_capability_loading(
                    "gpt-5.6", &messages, tools, None, None, Some(&response_options), None, None,
                    CapabilityLoadingMode::Progressive,
                    bamboo_llm::providers::common::openai_responses::ResponsesToolSearchExecution::Client);
                let initial = body["tools"].as_array().unwrap();
                assert!(initial
                    .iter()
                    .any(|tool| tool["type"] == "tool_search" && tool["execution"] == "client"));
                assert!(initial
                    .iter()
                    .all(|tool| tool["name"] != "SubAgent" && tool["name"] != "exec_command"));
            }
            let chunks = match count {
                0 if self.mode == CapabilityLoadingMode::StickyFallback => vec![
                    Ok(LLMChunk::ToolCalls(vec![activation_call(
                        "supervisor-search",
                        bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                        r#"{"query":"SubAgent","kinds":["tool"],"limit":1}"#,
                    )])),
                    Ok(LLMChunk::Done),
                ],
                0 => vec![
                    Ok(LLMChunk::ProviderTranscriptItem(
                        native_client_search_item_for("supervisor-search", "SubAgent"),
                    )),
                    Ok(LLMChunk::Done),
                ],
                1 => {
                    if self.mode == CapabilityLoadingMode::StickyFallback {
                        let result = messages
                            .iter()
                            .find(|message| {
                                message.tool_call_id.as_deref() == Some("supervisor-search")
                            })
                            .unwrap();
                        assert!(result.content.contains("Loaded tool definitions"));
                        assert!(tools
                            .iter()
                            .any(|schema| schema.function.name == "SubAgent"));
                    } else {
                        let result = ir
                            .provider_transcript_groups
                            .iter()
                            .flat_map(|group| group.items())
                            .find(|item| item.payload()["type"] == "tool_search_output")
                            .unwrap();
                        assert_eq!(result.payload()["tools"].as_array().unwrap().len(), 1);
                        assert_eq!(result.payload()["tools"][0]["name"], "SubAgent");
                    }
                    vec![
                        Ok(LLMChunk::ToolCalls(vec![activation_call(
                            "supervisor-delegate",
                            "SubAgent",
                            r#"{"message":"Review the proposed change and report verification evidence."}"#,
                        )])),
                        Ok(LLMChunk::Done),
                    ]
                }
                2 => {
                    let result = messages
                        .iter()
                        .find(|message| {
                            message.tool_call_id.as_deref() == Some("supervisor-delegate")
                        })
                        .unwrap();
                    assert_eq!(result.tool_success, Some(self.failure.is_none()));
                    if let Some(reason) = self.failure {
                        assert!(result.content.contains(reason));
                    }
                    let text = if self.failure.is_some() {
                        "Delegation blocked; owner action is required before a retry."
                    } else {
                        "Delegation admitted; the worker result is still pending."
                    };
                    vec![Ok(LLMChunk::Token(text.into())), Ok(LLMChunk::Done)]
                }
                _ => panic!("unexpected Supervisor request {count}"),
            };
            Ok(Box::pin(stream::iter(chunks)))
        }
    }

    struct SupervisorLoadingExecutor {
        calls: AtomicUsize,
        failure: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for SupervisorLoadingExecutor {
        async fn execute(
            &self,
            call: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<bamboo_agent_core::tools::ToolResult>
        {
            assert_eq!(
                call.function.name, "SubAgent",
                "only delegated work may enter the executor"
            );
            self.calls.fetch_add(1, Ordering::SeqCst);
            match self.failure {
                Some(reason) => Err(bamboo_agent_core::tools::ToolError::Execution(
                    reason.into(),
                )),
                None => Ok(bamboo_agent_core::tools::ToolResult::text(
                    true,
                    "child assignment admitted",
                )),
            }
        }
        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            [
                "Read",
                "SubAgent",
                "exec_command",
                "load_skill",
                "vendor::SubAgent",
            ]
            .into_iter()
            .map(|name| {
                let mut schema = loading_test_schema_with_description(name, name);
                if name == "SubAgent" {
                    schema.function.parameters = serde_json::json!({
                        "type": "object",
                        "properties": {
                            "message": {"type": "string"},
                            "intent": {"type": "string"},
                            "role": {"type": "string"},
                            "target": {"type": "string"},
                            "reply_to": {"type": "string"}
                        },
                        "required": ["message"],
                        "additionalProperties": false
                    });
                }
                schema
            })
            .collect()
        }
    }

    #[tokio::test]
    async fn supervisor_delegation_first_real_runner_loads_only_scoped_delegation_and_reports_worker_blockers(
    ) {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        for ultra in [false, true] {
            for mode in [
                CapabilityLoadingMode::StickyFallback,
                CapabilityLoadingMode::Progressive,
            ] {
                for failure in [
                    None,
                    Some("worker_unavailable: configure an authorized worker"),
                    Some("scope_denied: target is not attached"),
                ] {
                    let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "gpt-5.6");
                    session.authority_identity = SessionAuthorityIdentity::Supervisor {
                        incarnation_id: uuid::Uuid::new_v4(),
                    };
                    session.set_root_orchestration_only(ultra).unwrap();
                    session.add_message(Message::user(
                        "Delegate an auxiliary review and report its admission or blocker.",
                    ));
                    let provider = Arc::new(SupervisorLoadingProvider {
                        mode,
                        calls: AtomicUsize::new(0),
                        failure,
                    });
                    let executor = Arc::new(SupervisorLoadingExecutor {
                        calls: AtomicUsize::new(0),
                        failure,
                    });
                    let mut config = AgentLoopConfig {
                        provider_name: Some("supervisor-loading-test".into()),
                        provider_type: Some("openai".into()),
                        model_name: Some("gpt-5.6".into()),
                        ..delegation_loop_config()
                    };
                    let (tx, _rx) = tokio::sync::mpsc::channel(256);
                    let mut state = e2e_loop_state(&session.id);
                    state.model_name = "gpt-5.6".into();
                    assert!(super::run_pipeline(
                        &mut session,
                        &tx,
                        provider.clone(),
                        executor.clone(),
                        &tokio_util::sync::CancellationToken::new(),
                        &mut config,
                        &mut state
                    )
                    .await
                    .unwrap());
                    assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
                    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
                    let mut restored: Session =
                        serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
                    let current = super::resolve_tool_schemas_for_round(
                        &config,
                        executor.as_ref(),
                        &mut restored,
                    );
                    let callable = effective_callable_set_for_round(&restored, &current, mode);
                    assert!(callable.contains_execution_name("SubAgent"));
                    assert!(!callable.contains_execution_name("exec_command"));
                    assert!(!callable.contains_execution_name("load_skill"));
                    let removed = effective_callable_set_for_round(&restored, &[], mode);
                    assert!(
                        !removed.contains_execution_name("SubAgent"),
                        "a saved loading receipt cannot restore a removed tool"
                    );
                    let observation =
                        crate::runtime::runner::session_setup::capabilities::guidance(
                            &restored,
                            &Default::default(),
                            &[],
                            &[],
                            mode,
                        )
                        .routes
                        .unwrap();
                    assert!(observation.content.contains("\"SubAgent\":\"unavailable\""));
                    let ledger = restored.model_context_state.as_ref().unwrap();
                    assert!(ledger.events.iter().all(|event| !event
                        .rendered_text
                        .contains("Current delegation route observation")));
                    assert_eq!(
                        ledger
                            .events
                            .iter()
                            .filter(|event| {
                                event.block_type
                                    == bamboo_domain::ContextBlockType::RootOrchestration
                            })
                            .count(),
                        1
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn supervisor_delegation_first_repeated_worker_failures_keep_existing_bounded_circuit() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        for ultra in [false, true] {
            let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
            session.authority_identity = SessionAuthorityIdentity::Supervisor {
                incarnation_id: uuid::Uuid::new_v4(),
            };
            session.set_root_orchestration_only(ultra).unwrap();
            session.add_message(Message::user("Delegate scoped work"));
            let provider = Arc::new(DelegationLoopProvider {
                calls: AtomicUsize::new(0),
                finish_after: None,
                calls_per_round: 1,
            });
            let executor = Arc::new(SupervisorLoadingExecutor {
                calls: AtomicUsize::new(0),
                failure: Some("worker_unavailable: owner must configure an authorized worker"),
            });
            let (tx, _rx) = tokio::sync::mpsc::channel(256);
            let mut state = e2e_loop_state(&session.id);
            let error = super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                executor.clone(),
                &tokio_util::sync::CancellationToken::new(),
                &mut delegation_loop_config(),
                &mut state,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(error,AgentError::Tool(ref reason) if reason.contains("3 consecutive execution failures"))
            );
            assert_eq!(executor.calls.load(Ordering::SeqCst), 3);
            assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
            assert!(session
                .messages
                .iter()
                .any(|message| message.tool_success == Some(false)
                    && message.content.contains("worker_unavailable")));
        }
    }

    include!("tool_definition_replay_tests.rs");

    struct CodexSearchLoopProvider {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for CodexSearchLoopProvider {
        async fn capability_loading_mode(
            &self,
            _: &str,
            _: Option<&str>,
        ) -> bamboo_domain::CapabilityLoadingMode {
            bamboo_domain::CapabilityLoadingMode::StickyFallback
        }

        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let count = self.calls.fetch_add(1, Ordering::SeqCst);
            assert!(tools
                .iter()
                .all(|tool| tool.function.name != "hidden_lookup"));
            assert_eq!(
                tools.iter().any(|tool| tool.function.name == "lookup"),
                count > 0,
            );
            assert!(tools
                .iter()
                .any(|tool| tool.function.name
                    == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME));
            let advice = messages
                .iter()
                .find(|message| message.content.starts_with("[Runtime tool advisory]"));
            assert_eq!(advice.is_some(), count == 4);
            let chunks = match count {
                0..=3 => vec![
                    Ok(LLMChunk::ToolCalls(vec![activation_call(
                        &format!("codex-search-{count}"),
                        bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                        r#"{"query":"timezone!","limit":1}"#,
                    )])),
                    Ok(LLMChunk::Done),
                ],
                4 => {
                    assert!(advice.unwrap().content.contains("discover_capabilities"));
                    let discovered = tools
                        .iter()
                        .find(|tool| tool.function.name == "lookup")
                        .unwrap();
                    assert_eq!(
                        discovered.function.parameters["required"],
                        serde_json::json!(["timezone"])
                    );
                    let first_result = messages
                        .iter()
                        .find(|message| message.tool_call_id.as_deref() == Some("codex-search-0"))
                        .unwrap();
                    assert!(first_result.content.contains("Loaded tool definitions"));
                    for index in 1..4 {
                        let call_id = format!("codex-search-{index}");
                        let result = messages
                            .iter()
                            .find(|message| message.tool_call_id.as_deref() == Some(&call_id))
                            .unwrap();
                        assert!(sticky_result_definition_values(result).unwrap().is_empty());
                    }
                    vec![
                        Ok(LLMChunk::ToolCalls(vec![activation_call(
                            "codex-lookup",
                            "lookup",
                            r#"{"timezone":"UTC"}"#,
                        )])),
                        Ok(LLMChunk::Done),
                    ]
                }
                5 => {
                    assert!(messages
                        .iter()
                        .any(
                            |message| message.tool_call_id.as_deref() == Some("codex-lookup")
                                && message.tool_success == Some(true)
                        ));
                    vec![Ok(LLMChunk::Token("done".to_string())), Ok(LLMChunk::Done)]
                }
                _ => panic!("unexpected request {count}"),
            };
            Ok(Box::pin(stream::iter(chunks)))
        }
    }

    struct CodexSearchLoopExecutor {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for CodexSearchLoopExecutor {
        async fn execute(
            &self,
            call: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<bamboo_agent_core::tools::ToolResult>
        {
            assert_eq!(call.function.name, "lookup");
            assert_eq!(call.function.arguments, r#"{"timezone":"UTC"}"#);
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(bamboo_agent_core::tools::ToolResult::text(
                true,
                "verified UTC record",
            ))
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            ["lookup", "hidden_lookup"].into_iter().map(|name| {
                let mut schema = loading_test_schema_with_description(name, "Search records");
                schema.function.parameters = serde_json::json!({
                    "type":"object", "properties":{"timezone":{"type":"string", "description":"Regional clock offset"}},
                    "required":["timezone"], "additionalProperties":false
                });
                schema
            }).collect()
        }
    }

    #[tokio::test]
    async fn codex_search_real_runner_hides_then_loads_schema_and_accepts_next_call() {
        let mut session = Session::new("codex-search-runner", "model");
        session.add_message(Message::user("Read the UTC record"));
        let provider = Arc::new(CodexSearchLoopProvider {
            calls: AtomicUsize::new(0),
        });
        let executor = Arc::new(CodexSearchLoopExecutor {
            calls: AtomicUsize::new(0),
        });
        let mut config = AgentLoopConfig {
            disabled_tools: std::collections::BTreeSet::from(["hidden_lookup".to_string()]),
            ..delegation_loop_config()
        };
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let mut state = e2e_loop_state(&session.id);
        assert!(super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            executor.clone(),
            &tokio_util::sync::CancellationToken::new(),
            &mut config,
            &mut state
        )
        .await
        .unwrap());
        assert_eq!(provider.calls.load(Ordering::SeqCst), 6);
        assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
        assert!(session
            .messages
            .iter()
            .all(|message| { !message.content.starts_with("[Runtime tool advisory]") }));
        let mut resumed: Session =
            serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
        let current =
            super::resolve_tool_schemas_for_round(&config, executor.as_ref(), &mut resumed);
        let callable = effective_callable_set_for_round(
            &resumed,
            &current,
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        );
        assert!(callable.contains_execution_name("lookup"));
        assert!(!callable.contains_execution_name("hidden_lookup"));
        let removed = effective_callable_set_for_round(
            &resumed,
            &[],
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        );
        assert!(!removed.contains_execution_name("lookup"));
    }

    struct CodexNativeSearchLoopProvider {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for CodexNativeSearchLoopProvider {
        async fn capability_loading_mode(
            &self,
            _: &str,
            _: Option<&str>,
        ) -> bamboo_domain::CapabilityLoadingMode {
            bamboo_domain::CapabilityLoadingMode::Progressive
        }

        async fn provider_visible_tool_footprint(
            &self,
            ir: &bamboo_llm::PromptIR,
            tools: &[bamboo_agent_core::tools::ToolSchema],
            _: &str,
            _: Option<&str>,
        ) -> Result<bamboo_llm::ProviderVisibleToolFootprint, LLMError> {
            bamboo_llm::providers::openai::OpenAIProvider::new("test")
                .with_responses_only_models(vec!["gpt-5*".into()])
                .with_tool_search_execution(bamboo_llm::providers::common::openai_responses::ResponsesToolSearchExecution::Client)
                .provider_visible_tool_footprint(ir, tools, "gpt-5.6", None)
                .await
        }

        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            panic!("native test must consume the actual PromptIR")
        }

        async fn chat_stream_ir(
            &self,
            ir: &bamboo_llm::PromptIR,
            tools: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
            _: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            let response_options = ir.responses_request_options(None);
            let body = bamboo_llm::providers::common::openai_responses::build_responses_body_with_capability_loading(
                "gpt-5.6", &ir.flatten(), tools, None, None, Some(&response_options), None, None,
                bamboo_domain::CapabilityLoadingMode::Progressive,
                bamboo_llm::providers::common::openai_responses::ResponsesToolSearchExecution::Client);
            let initial = body["tools"].as_array().unwrap();
            assert!(initial
                .iter()
                .all(|tool| tool["name"] != "lookup" && tool["name"] != "hidden_lookup"));
            assert!(initial
                .iter()
                .any(|tool| tool["type"] == "tool_search" && tool["execution"] == "client"));
            let count = self.calls.fetch_add(1, Ordering::SeqCst);
            let input = body["input"].as_array().unwrap();
            let advice = input
                .iter()
                .position(|item| item.to_string().contains("[Runtime tool advisory]"));
            assert_eq!(advice.is_some(), count == 3);
            let chunks = match count {
                0..=2 => vec![
                    Ok(LLMChunk::ProviderTranscriptItem(
                        native_client_search_item_for(
                            &format!("codex-native-search-{count}"),
                            "timezone!",
                        ),
                    )),
                    Ok(LLMChunk::Done),
                ],
                3 => {
                    let advisory_index = advice.unwrap();
                    assert!(input[advisory_index].to_string().contains("tool_search"));
                    for index in 0..3 {
                        let call_id = format!("codex-native-search-{index}");
                        assert!(
                            input[..advisory_index].iter().any(|item| {
                                item["type"] == "tool_search_output" && item["call_id"] == call_id
                            }),
                            "each actual search result must precede the request-only advice"
                        );
                    }
                    let output = ir
                        .provider_transcript_groups
                        .iter()
                        .flat_map(|group| group.items())
                        .find(|item| item.payload()["type"] == "tool_search_output")
                        .unwrap();
                    assert_eq!(output.payload()["tools"].as_array().unwrap().len(), 1);
                    assert_eq!(output.payload()["tools"][0]["name"], "lookup");
                    assert_eq!(
                        output.payload()["tools"][0]["parameters"]["required"],
                        serde_json::json!(["timezone"])
                    );
                    let call = activation_call("codex-lookup", "lookup", r#"{"timezone":"UTC"}"#);
                    // The real Responses adapter retains raw transcript groups
                    // only for discovery; ordinary calls use normalized chunks.
                    vec![Ok(LLMChunk::ToolCalls(vec![call])), Ok(LLMChunk::Done)]
                }
                4 => {
                    assert!(body["input"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|item| item["type"] == "function_call_output"
                            && item["call_id"] == "codex-lookup"
                            && item["output"].to_string().contains("verified UTC record")));
                    vec![Ok(LLMChunk::Token("done".to_string())), Ok(LLMChunk::Done)]
                }
                _ => panic!("unexpected native request {count}"),
            };
            Ok(Box::pin(stream::iter(chunks)))
        }
    }

    #[tokio::test]
    async fn codex_native_search_real_runner_reveals_complete_schema_on_next_request() {
        let mut session = Session::new("codex-native-search-runner", "gpt-5.6");
        session.add_message(Message::user("Read the UTC record"));
        let provider = Arc::new(CodexNativeSearchLoopProvider {
            calls: AtomicUsize::new(0),
        });
        let executor = Arc::new(CodexSearchLoopExecutor {
            calls: AtomicUsize::new(0),
        });
        let mut config = AgentLoopConfig {
            disabled_tools: std::collections::BTreeSet::from(["hidden_lookup".to_string()]),
            provider_name: Some("codex-search-test".to_string()),
            provider_type: Some("openai".to_string()),
            model_name: Some("gpt-5.6".to_string()),
            ..delegation_loop_config()
        };
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let mut state = e2e_loop_state(&session.id);
        state.model_name = "gpt-5.6".to_string();
        assert!(super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            executor.clone(),
            &tokio_util::sync::CancellationToken::new(),
            &mut config,
            &mut state
        )
        .await
        .unwrap());
        assert_eq!(provider.calls.load(Ordering::SeqCst), 5);
        assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn codex_search_keeps_completed_legacy_command_transcripts_replayable() {
        let mut session = Session::new("old-command-search", "gpt-5.6");
        session
            .activate_provider_transcript_route(
                bamboo_domain::ProviderFamily::OpenAi,
                bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                &"a".repeat(64),
            )
            .unwrap();
        let assistant = Message::assistant("", None);
        let anchor = assistant.id.clone();
        session.add_message(assistant);
        let call = native_client_search_item_with_arguments(
            "old-skill-search",
            serde_json::json!({
                "query":"review", "kinds":["skill"]
            }),
        );
        session
            .append_provider_transcript_group(&anchor, None, vec![call])
            .unwrap();
        let gateway = loading_test_schema("load_skill");
        let output = bamboo_domain::ProviderTranscriptItem::try_from_payload(
            bamboo_domain::ProviderFamily::OpenAi, bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
            bamboo_domain::ProviderTranscriptOrigin::HostToolSearch, bamboo_domain::ProviderTranscriptAuthor::ToolResult,
            serde_json::json!({"type":"tool_search_output","execution":"client","call_id":"old-skill-search",
                "status":"completed","tools":[bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json(&gateway)]})
        ).unwrap();
        session
            .append_provider_transcript_group(&anchor, None, vec![output])
            .unwrap();
        let resumed: Session =
            serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap();
        assert_eq!(resumed.provider_transcript.groups().len(), 2);
        assert!(!effective_callable_set_for_round(
            &resumed,
            &[gateway],
            bamboo_domain::CapabilityLoadingMode::Progressive
        )
        .contains_execution_name("load_skill"));
    }

    #[tokio::test]
    async fn mid_round_mode_change_preserves_both_discovery_paths() {
        let storage: Arc<dyn Storage> = Arc::new(TestStorage::default());
        let mut running = Session::new("mid-round-discovery", "model");
        let mut durable = running.clone();
        storage.save_session(&durable).await.unwrap();
        let config = AgentLoopConfig {
            storage: Some(storage.clone()),
            ..Default::default()
        };
        let tools = vec![loading_test_schema("Read"), loading_test_schema("memory")];

        // A provider request was already in flight when the host selected Ultra.
        durable.set_root_orchestration_only(true).unwrap();
        storage.save_session(&durable).await.unwrap();

        let sticky = stream_output_with_tool_call(activation_call(
            "stale-discovery",
            bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
            r#"{"query":"memory"}"#,
        ));
        commit_sticky_fallback_discovery_round(sticky, &mut running, &config, &tools)
            .await
            .unwrap();
        assert!(running.root_orchestration_only_enabled());
        let definitions =
            sticky_result_definition_values(running.messages.last().unwrap()).unwrap();
        assert_eq!(
            definitions
                .iter()
                .filter_map(super::sticky_definition_name)
                .collect::<Vec<_>>(),
            ["memory"]
        );

        let native = native_client_search_item_for("stale-native", "memory");
        let outputs = build_openai_client_tool_search_outputs(&running, &config, &tools, &[native])
            .await
            .unwrap();
        assert_eq!(outputs[0].item.payload()["tools"][0]["name"], "memory");
    }

    #[tokio::test]
    async fn sticky_discovery_persists_canonical_delta_and_resumes_callable_membership() {
        let mut deferred =
            loading_test_schema_with_description("ReadArchive", "Read archived repository files");
        deferred.function.parameters = serde_json::json!({
            "type":"object",
            "properties":{"path":{"type":"string"}},
            "required":["path"],
            "additionalProperties":false
        });
        let tools = vec![
            loading_test_schema_with_description("Read", "Read repository files"),
            deferred,
            loading_test_schema_with_description("Glob", "Match repository paths"),
        ];
        let config = AgentLoopConfig::default();
        let mut session = Session::new("sticky-discovery", "chat-model");
        let discovery_arguments = r#"{"query":"read","kinds":["tool"],"limit":1}"#;

        commit_sticky_fallback_discovery_round(
            stream_output_with_tool_call(activation_call(
                "sticky-search-1",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                discovery_arguments,
            )),
            &mut session,
            &config,
            &tools,
        )
        .await
        .unwrap();

        assert_eq!(session.messages.len(), 2);
        let assistant = &session.messages[0];
        let result = &session.messages[1];
        assert!(matches!(assistant.role, bamboo_agent_core::Role::Assistant));
        assert!(matches!(result.role, bamboo_agent_core::Role::Tool));
        assert_eq!(result.tool_call_id.as_deref(), Some("sticky-search-1"));
        assert_eq!(result.tool_success, Some(true));
        assert!(assistant.never_compress && result.never_compress);

        let definitions = sticky_result_definition_values(result).unwrap();
        assert_eq!(definitions.len(), 1);
        let definition = &definitions[0];
        assert_eq!(definition["type"], "function");
        assert_eq!(definition["function"]["name"], "ReadArchive");
        assert_eq!(
            definition["function"]["parameters"],
            tools[1].function.parameters
        );
        assert!(
            definition.get("defer_loading").is_none(),
            "fallback history uses the provider-neutral ToolSchema/Chat shape"
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["canonical_new_names"],
            serde_json::json!(["ReadArchive"])
        );
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&session, &tools),
            vec!["ReadArchive"]
        );

        let mut resumed: Session =
            serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
        assert!(resumed.messages[0].never_compress && resumed.messages[1].never_compress);
        let resumed_effective = effective_callable_set_for_round(
            &resumed,
            &tools,
            bamboo_domain::CapabilityLoadingMode::StickyFallback,
        );
        assert_eq!(
            resumed_effective.resolve_callable_reference("ReadArchive"),
            Some("ReadArchive".to_string())
        );
        assert_eq!(resumed_effective.resolve_callable_reference("Glob"), None);
        assert_eq!(
            resumed_effective.resolve_callable_reference("invented_tool"),
            None
        );

        let forged_definition = serde_json::to_value(&tools[2]).unwrap();
        resumed.add_message(Message::assistant(
            "",
            Some(vec![activation_call("ordinary-glob", "Glob", "{}")]),
        ));
        resumed.add_message(Message::tool_result_with_status(
            "ordinary-glob",
            format!(
                "<loaded_tools>{}</loaded_tools>",
                serde_json::json!({"tools":[forged_definition]})
            ),
            true,
        ));
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&resumed, &tools),
            vec!["ReadArchive"],
            "an ordinary function call/result cannot manufacture loaded state"
        );

        commit_sticky_fallback_discovery_round(
            stream_output_with_tool_call(activation_call(
                "sticky-search-2",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                discovery_arguments,
            )),
            &mut resumed,
            &config,
            &tools,
        )
        .await
        .unwrap();
        let repeated = resumed.messages.last().unwrap();
        assert_eq!(repeated.tool_call_id.as_deref(), Some("sticky-search-2"));
        assert_eq!(repeated.tool_success, Some(true));
        assert_eq!(
            sticky_result_definition_values(repeated).unwrap(),
            Vec::<serde_json::Value>::new(),
            "repeated discovery closes the call with an empty definition delta"
        );
        assert!(resumed.messages[4].never_compress && repeated.never_compress);
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&resumed, &tools),
            vec!["ReadArchive"]
        );
    }

    #[test]
    fn scoped_instruction_discovery_requires_the_same_pinned_publication() {
        use bamboo_skills::runtime_metadata::{
            SKILL_RUNTIME_ACTIVATION_ERROR_KEY, SKILL_RUNTIME_ACTIVATION_GENERATION_KEY,
            SKILL_RUNTIME_SELECTED_CATALOG_KEY, SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY,
        };

        let eligible = loading_test_schema("load_skill");
        let mut scoped = eligible.clone();
        scoped.function.parameters = serde_json::json!({
            "type":"object", "properties":{"skill_id":{"enum":["review-helper"]}}
        });
        let definition = serde_json::to_value(&scoped).unwrap();
        let body = format!(
            "<loaded_tools>{}</loaded_tools>",
            serde_json::json!({"tools":[definition.clone()]})
        );
        let mode = CapabilityLoadingMode::StickyFallback;
        let mut session = Session::new("instruction-replay", "chat-model");
        session.metadata.extend([
            (SKILL_RUNTIME_ACTIVATION_GENERATION_KEY.into(), "1".into()),
            (
                SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY.into(),
                r#"{"review-helper":7}"#.into(),
            ),
            (
                SKILL_RUNTIME_SELECTED_CATALOG_KEY.into(),
                r#"[{"id":"review-helper","revision":7}]"#.into(),
            ),
        ]);
        session.add_message(Message::assistant(
            "",
            Some(vec![activation_call(
                "skill-search",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                r#"{"query":"review","kinds":["skill"]}"#,
            )]),
        ));
        let result = super::sticky_fallback_tool_result(
            "skill-search",
            body.clone(),
            true,
            &["load_skill".into()],
        );
        let result_id = result.id.clone();
        session.add_message(result);

        let projection = |session: &Session| {
            super::projected_sticky_fallback_results(
                session,
                std::slice::from_ref(&eligible),
                &[],
                mode,
            )
        };
        assert!(validated_sticky_fallback_loaded_tool_names(
            &session,
            std::slice::from_ref(&eligible)
        )
        .is_empty());
        assert!(projection(&session)[&result_id].1.contains("unavailable"));
        assert_eq!(
            super::sticky_fallback_definition_delta(&session, std::slice::from_ref(&scoped))
                .unwrap(),
            std::slice::from_ref(&definition),
            "unbound historical discovery must permit current rediscovery",
        );

        let identity = super::instruction_discovery_fingerprint(&session).unwrap();
        session
            .messages
            .last_mut()
            .unwrap()
            .metadata
            .as_mut()
            .unwrap()["instruction_catalog_fingerprint"] = serde_json::json!(identity);
        assert_eq!(
            validated_sticky_fallback_loaded_tool_names(&session, std::slice::from_ref(&scoped)),
            ["load_skill"],
        );
        assert!(
            validated_sticky_fallback_loaded_tool_names(&session, std::slice::from_ref(&eligible))
                .is_empty(),
            "a pinned Skill result cannot authorize the unrestricted gateway"
        );
        assert!(projection(&session).is_empty());
        assert!(
            super::sticky_fallback_definition_delta(&session, std::slice::from_ref(&scoped))
                .unwrap()
                .is_empty()
        );

        session.metadata.insert(
            SKILL_RUNTIME_ACTIVATION_ERROR_KEY.into(),
            "restoration failed".into(),
        );
        assert!(validated_sticky_fallback_loaded_tool_names(
            &session,
            std::slice::from_ref(&eligible)
        )
        .is_empty());
        assert!(projection(&session)[&result_id].1.contains("unavailable"));
        session.metadata.remove(SKILL_RUNTIME_ACTIVATION_ERROR_KEY);

        session.metadata.insert(
            SKILL_RUNTIME_SELECTED_CATALOG_KEY.into(),
            r#"[{"id":"review-helper","revision":7,"content_digest":"changed"}]"#.into(),
        );
        assert!(validated_sticky_fallback_loaded_tool_names(
            &session,
            std::slice::from_ref(&eligible)
        )
        .is_empty());
        assert!(projection(&session)[&result_id].1.contains("unavailable"));
        assert_eq!(session.messages.last().unwrap().content, body);
    }

    #[tokio::test]
    async fn sticky_compression_tool_requires_discovery_after_compaction() {
        use super::projected_sticky_fallback_results;
        use crate::runtime::runner::round_lifecycle::{
            request_tool_schemas_for_loading_mode, select_request_tool_schemas,
        };
        use bamboo_compression::compression_tooling::{
            apply_compression_plan, build_message_summary_candidate_plan_with_fixed_tokens,
            finalize_compression_candidate_plan,
        };
        use bamboo_domain::CompressionTriggerType;
        use bamboo_llm::provider::RequestToolSelection;

        let tools = [
            loading_test_schema_with_description(
                "compact_context",
                "Compress conversation context",
            ),
            loading_test_schema_with_description("Glob", "Match repository paths"),
        ];
        let mode = CapabilityLoadingMode::StickyFallback;
        let config = AgentLoopConfig::default();
        let model = "chat-model";
        let mut session = Session::new("compact-discovery", model);
        session.add_message(Message::user("Earlier request to review the code."));
        session.add_message(Message::assistant("The tests passed.", None));
        session.add_message(Message::user("Continue with the next step."));
        for (call_id, arguments) in [
            ("load-compact", r#"{"query":"compact_context","limit":1}"#),
            ("load-glob", r#"{"query":"Glob","limit":1}"#),
        ] {
            commit_sticky_fallback_discovery_round(
                stream_output_with_tool_call(activation_call(
                    call_id,
                    bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                    arguments,
                )),
                &mut session,
                &config,
                &tools,
            )
            .await
            .unwrap();
        }
        let original_discovery = session.messages[4].clone();
        assert!(effective_callable_set_for_round(&session, &tools, mode)
            .contains_execution_name("compact_context"));

        let candidate = build_message_summary_candidate_plan_with_fixed_tokens(
            &session,
            model,
            None,
            0.20,
            CompressionTriggerType::Manual,
            0,
        )
        .unwrap();
        let plan = finalize_compression_candidate_plan(&session, candidate, "Tests passed.".into())
            .unwrap();
        assert!(apply_compression_plan(&mut session, plan) > 0);
        let mut session: Session =
            serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
        let callable = effective_callable_set_for_round(&session, &tools, mode);
        assert!(callable.contains_execution_name("Glob"));
        assert_eq!(callable.resolve_callable_reference("compact_context"), None);

        let wire = request_tool_schemas_for_loading_mode(&session, &tools, mode, true);
        assert!(wire.iter().any(|schema| schema.function.name == "Glob"));
        assert!(!wire
            .iter()
            .any(|schema| schema.function.name == "compact_context"));
        let projected = projected_sticky_fallback_results(&session, &tools, &wire, mode);
        let (original, replacement) = &projected[&original_discovery.id];
        assert_eq!(original, &original_discovery.content);
        assert!(!replacement.contains("compact_context"));
        assert_eq!(session.messages[4].content, original_discovery.content);

        let legacy = select_request_tool_schemas(
            &session,
            &tools,
            &RequestToolSelection::Automatic,
            CapabilityLoadingMode::LegacyFullCatalog,
        )
        .unwrap();
        assert_eq!(legacy.len(), 1);
        assert_eq!(legacy[0].function.name, "Glob");
        let named = RequestToolSelection::Named {
            names: vec!["compact_context".into(), "Glob".into()],
            required: false,
        };
        assert_eq!(
            select_request_tool_schemas(
                &session,
                &tools,
                &named,
                CapabilityLoadingMode::LegacyFullCatalog
            )
            .unwrap()
            .len(),
            2,
        );

        commit_sticky_fallback_discovery_round(
            stream_output_with_tool_call(activation_call(
                "reload-compact",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                r#"{"query":"compact_context","limit":1}"#,
            )),
            &mut session,
            &config,
            &tools,
        )
        .await
        .unwrap();
        assert!(effective_callable_set_for_round(&session, &tools, mode)
            .contains_execution_name("compact_context"));
        assert!(
            request_tool_schemas_for_loading_mode(&session, &tools, mode, true)
                .iter()
                .any(|schema| schema.function.name == "compact_context")
        );
    }

    #[tokio::test]
    async fn sticky_discovery_revalidates_changed_schema_after_reopening_store() {
        use crate::runtime::runner::round_lifecycle::request_tool_schemas_for_loading_mode;

        let home = tempfile::tempdir().unwrap();
        let storage = bamboo_storage::SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap();
        let mut session = Session::new("schema-drift-fixture", "fixture-model");
        let config = AgentLoopConfig::default();
        let tool_name = "ReadArchive";
        let mut old_schema =
            loading_test_schema_with_description(tool_name, "Read a synthetic archive");
        old_schema.function.parameters = serde_json::json!({
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"]
        });
        let mut changed_schema = old_schema.clone();
        changed_schema.function.parameters = serde_json::json!({
            "type": "object",
            "properties": {"archive_id": {"type": "integer"}},
            "required": ["archive_id"]
        });
        let discover = |id: &str| {
            stream_output_with_tool_call(activation_call(
                id,
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                r#"{"query":"ReadArchive","kinds":["tool"],"limit":1}"#,
            ))
        };
        commit_sticky_fallback_discovery_round(
            discover("lookup-v1"),
            &mut session,
            &config,
            std::slice::from_ref(&old_schema),
        )
        .await
        .unwrap();
        let original_result = session.messages.last().unwrap().clone();
        storage.save_session(&session).await.unwrap();
        drop(storage);

        let storage = bamboo_storage::SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap();
        let mut restored = storage.load_session(&session.id).await.unwrap().unwrap();
        let mode = CapabilityLoadingMode::StickyFallback;
        let old_catalog = std::slice::from_ref(&old_schema);
        let unchanged = request_tool_schemas_for_loading_mode(&restored, old_catalog, mode, true);
        assert_eq!(
            unchanged
                .iter()
                .filter(|schema| schema.function.name == tool_name)
                .count(),
            1
        );
        assert!(
            effective_callable_set_for_round(&restored, old_catalog, mode)
                .contains_execution_name(tool_name)
        );

        let changed_catalog = std::slice::from_ref(&changed_schema);
        let changed = request_tool_schemas_for_loading_mode(&restored, changed_catalog, mode, true);
        assert!(
            changed
                .iter()
                .all(|schema| schema.function.name != tool_name),
            "an updated definition is not declared by a persisted discovery of its old schema"
        );
        assert!(
            !effective_callable_set_for_round(&restored, changed_catalog, mode)
                .contains_execution_name(tool_name)
        );
        let projection = super::projected_sticky_fallback_results(
            &restored,
            changed_catalog,
            changed.as_ref(),
            mode,
        );
        let (original, replacement) = &projection[&original_result.id];
        assert_eq!(original, &original_result.content);
        assert_eq!(
            replacement,
            "The previously discovered tools are unavailable for this request."
        );
        assert_eq!(
            restored.messages.last().unwrap().content,
            original_result.content
        );

        commit_sticky_fallback_discovery_round(
            discover("lookup-v2"),
            &mut restored,
            &config,
            changed_catalog,
        )
        .await
        .unwrap();
        assert_eq!(
            sticky_result_definition_values(restored.messages.last().unwrap()).unwrap(),
            vec![serde_json::to_value(&changed_schema).unwrap()]
        );
        assert_eq!(
            restored.messages.last().unwrap().metadata.as_ref().unwrap()["canonical_new_names"],
            serde_json::json!(["ReadArchive"]),
            "the refreshed definition can stand on its own after older history is pruned"
        );
        storage.save_session(&restored).await.unwrap();
        drop(storage);

        let storage = bamboo_storage::SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap();
        let mut restored = storage.load_session(&restored.id).await.unwrap().unwrap();
        assert!(
            effective_callable_set_for_round(&restored, changed_catalog, mode)
                .contains_execution_name(tool_name)
        );
        assert!(
            !effective_callable_set_for_round(&restored, old_catalog, mode)
                .contains_execution_name(tool_name)
        );
        let reverted = request_tool_schemas_for_loading_mode(&restored, old_catalog, mode, true);
        assert!(reverted
            .iter()
            .all(|schema| schema.function.name != tool_name));
        let rollback_history = super::projected_sticky_fallback_results(
            &restored,
            old_catalog,
            reverted.as_ref(),
            mode,
        );
        assert_eq!(
            rollback_history[&original_result.id].1,
            "The previously discovered tools are unavailable for this request."
        );
        assert!(sticky_fallback_definition_delta(&restored, changed_catalog)
            .unwrap()
            .is_empty());
        commit_sticky_fallback_discovery_round(
            discover("lookup-reverted"),
            &mut restored,
            &config,
            old_catalog,
        )
        .await
        .unwrap();
        assert_eq!(
            sticky_result_definition_values(restored.messages.last().unwrap()).unwrap(),
            vec![serde_json::to_value(&old_schema).unwrap()]
        );
        assert!(
            effective_callable_set_for_round(&restored, old_catalog, mode)
                .contains_execution_name(tool_name)
        );
    }

    #[test]
    fn anthropic_history_drives_progressive_round_membership_while_legacy_stays_full() {
        const BOUNDARY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let tools = vec![
            loading_test_schema("exec_command"),
            loading_test_schema("get_weather"),
            loading_test_schema("Glob"),
        ];

        let mut first_round = Session::new("anthropic-first-round", "model");
        first_round
            .activate_provider_transcript_route(
                bamboo_domain::ProviderFamily::Anthropic,
                bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
                BOUNDARY,
            )
            .unwrap();
        let first_effective = effective_callable_set_for_round(
            &first_round,
            &tools,
            bamboo_domain::CapabilityLoadingMode::Progressive,
        );
        assert!(first_effective.contains_execution_name("exec_command"));
        assert!(!first_effective.contains_execution_name("get_weather"));

        let assistant = Message::assistant("normalized", None);
        let anchor = assistant.id.clone();
        first_round.add_message(assistant);
        let item = |author, payload| {
            bamboo_domain::ProviderTranscriptItem::try_from_payload(
                bamboo_domain::ProviderFamily::Anthropic,
                bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
                bamboo_domain::ProviderTranscriptOrigin::Provider,
                author,
                payload,
            )
            .unwrap()
        };
        first_round
            .append_provider_transcript_group(
                &anchor,
                None,
                vec![
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::Model,
                        serde_json::json!({
                            "type":"server_tool_use","id":"srv_1",
                            "name":"tool_search_tool_regex","input":{"pattern":"weather"}
                        }),
                    ),
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::ToolResult,
                        serde_json::json!({
                            "type":"tool_search_tool_result","tool_use_id":"srv_1",
                            "content":{"type":"tool_search_tool_search_result","tool_references":[
                                {"type":"tool_reference","tool_name":"get_weather"}
                            ]}
                        }),
                    ),
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::Model,
                        serde_json::json!({
                            "type":"tool_use","id":"tool_1","name":"get_weather","input":{}
                        }),
                    ),
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::Model,
                        serde_json::json!({
                            "type":"tool_use","id":"ordinary_tool_use",
                            "name":"Glob","input":{}
                        }),
                    ),
                ],
            )
            .unwrap();
        let loaded_effective = effective_callable_set_for_round(
            &first_round,
            &tools,
            bamboo_domain::CapabilityLoadingMode::Progressive,
        );
        assert!(loaded_effective.contains_execution_name("exec_command"));
        assert!(loaded_effective.contains_execution_name("get_weather"));
        assert!(!loaded_effective.contains_execution_name("Glob"));

        let legacy = Session::new("legacy-round", "model");
        let legacy_effective = effective_callable_set_for_round(
            &legacy,
            &tools,
            bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog,
        );
        assert!(legacy_effective.contains_execution_name("exec_command"));
        assert!(legacy_effective.contains_execution_name("get_weather"));
        assert!(legacy_effective.contains_execution_name("Glob"));
    }

    #[tokio::test]
    async fn history_discovery_after_compression_uses_current_provider_evidence() {
        use bamboo_domain::{
            CapabilityLoadingMode::{Progressive, StickyFallback},
            ProviderFamily, ProviderProtocol,
        };
        let tools = [
            loading_test_schema("session_history"),
            loading_test_schema("session_history_current"),
        ];
        let mut session = Session::new(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID, "model");
        session.authority_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let config = AgentLoopConfig::default();
        commit_sticky_fallback_discovery_round(
            stream_output_with_tool_call(activation_call(
                "history-lookup",
                bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                r#"{"query":"session_history","limit":1}"#,
            )),
            &mut session,
            &config,
            &tools,
        )
        .await
        .unwrap();
        let load_native = |session: &mut Session, id: &str| {
            session
                .activate_provider_transcript_route(
                    ProviderFamily::OpenAi,
                    ProviderProtocol::OpenAiResponsesV1,
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                )
                .unwrap();
            let message = Message::assistant("", None);
            let anchor = message.id.clone();
            session.add_message(message);
            session
                .append_provider_transcript_group(
                    &anchor,
                    None,
                    vec![native_client_search_item_for(id, "session_history")],
                )
                .unwrap();
            let output = bamboo_domain::ProviderTranscriptItem::try_from_openai_client_search(
                id,
                &tools[..1],
                bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json,
            )
            .unwrap();
            session
                .append_provider_transcript_group(&anchor, None, vec![output])
                .unwrap();
        };
        let loaded = |session: &Session, mode| {
            let set = effective_callable_set_for_round(session, &tools, mode);
            assert!(set.contains_execution_name("session_history_current"));
            set.contains_execution_name("session_history")
        };
        let mut guard = crate::runtime::runner::tool_execution::ToolPolicyGuard::default();
        let mut observe = |session: &Session| {
            guard.observe_history_loading(
                Progressive,
                &effective_callable_set_for_round(session, &tools, Progressive),
                session.provider_transcript.epoch(),
            )
        };
        assert_eq!(observe(&session), None);
        load_native(&mut session, "history_first");
        let first_epoch = session.provider_transcript.epoch();
        assert_eq!(observe(&session), None);
        assert!(loaded(&session, Progressive));
        assert!(loaded(&session, StickyFallback));
        session.reset_model_context_epoch(
            bamboo_domain::session::model_context::ModelContextResetReason::Compression,
        );
        assert!(!loaded(&session, Progressive));
        assert_eq!(observe(&session), Some(first_epoch));
        assert_eq!(
            session.provider_transcript.last_reset_reason(),
            Some(bamboo_domain::ProviderTranscriptResetReason::Compression)
        );
        assert_eq!(observe(&session), None);
        assert!(loaded(&session, StickyFallback));
        load_native(&mut session, "history_again");
        assert!(loaded(&session, Progressive));
        assert!(
            !effective_callable_set_for_round(&session, &tools[1..], Progressive)
                .contains_execution_name("session_history")
        );
    }

    #[tokio::test]
    async fn native_disclosure_is_bound_before_lossy_lowering() {
        use bamboo_domain::{CapabilityLoadingMode::Progressive, ProviderFamily, ProviderProtocol};
        use bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json;
        let mut a = loading_test_schema_with_description("search_orders", "Find an order");
        a.function.parameters["oneOf"] = serde_json::json!([{"required":["first"]}]);
        let mut b = a.clone();
        b.function.parameters["oneOf"] = serde_json::json!([{"required":["second"]}]);
        assert_eq!(
            loaded_tool_to_responses_json(&a),
            loaded_tool_to_responses_json(&b)
        );
        let mut session = Session::new("definition-replay", "gpt-5.6");
        session
            .activate_provider_transcript_route(
                ProviderFamily::OpenAi,
                ProviderProtocol::OpenAiResponsesV1,
                &"d".repeat(64),
            )
            .unwrap();
        for (id, current, stale) in [("search-A", &a, &b), ("search-B", &b, &a)] {
            let call = native_client_search_item_for(id, "search_orders");
            let mut outputs = build_openai_client_tool_search_outputs(
                &session,
                &AgentLoopConfig::default(),
                std::slice::from_ref(current),
                std::slice::from_ref(&call),
            )
            .await
            .unwrap();
            let anchor = Message::assistant("", None);
            let key = anchor.id.clone();
            session.add_message(anchor);
            session
                .append_provider_transcript_group(&key, None, vec![call])
                .unwrap();
            session
                .append_provider_transcript_group(&key, None, vec![outputs.remove(0).item])
                .unwrap();
            session = serde_json::from_slice(&serde_json::to_vec(&session).unwrap()).unwrap();
            let loaded = |schema| {
                effective_callable_set_for_round(
                    &session,
                    std::slice::from_ref(schema),
                    Progressive,
                )
                .contains_execution_name("search_orders")
            };
            assert!(loaded(current));
            assert!(
                !loaded(stale),
                "a same-name replacement needs fresh disclosure"
            );
        }
    }

    #[test]
    fn openai_search_output_drives_progressive_membership_across_resume() {
        const BOUNDARY: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        let tools = vec![
            loading_test_schema("exec_command"),
            loading_test_schema("search_orders"),
            loading_test_schema("Glob"),
        ];
        let mut session = Session::new("openai-loaded-round", "gpt-5.6");
        session
            .activate_provider_transcript_route(
                bamboo_domain::ProviderFamily::OpenAi,
                bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                BOUNDARY,
            )
            .unwrap();
        let first = effective_callable_set_for_round(
            &session,
            &tools,
            bamboo_domain::CapabilityLoadingMode::Progressive,
        );
        assert!(first.contains_execution_name("exec_command"));
        assert!(!first.contains_execution_name("search_orders"));

        let assistant = Message::assistant("", None);
        let anchor = assistant.id.clone();
        session.add_message(assistant);
        session
            .append_provider_transcript_group(&anchor, None, vec![native_client_search_item()])
            .unwrap();
        let output = bamboo_domain::ProviderTranscriptItem::try_from_openai_client_search(
            "search_1",
            &tools[1..2],
            bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json,
        )
        .unwrap();
        session
            .append_provider_transcript_group(&anchor, None, vec![output])
            .unwrap();

        let loaded = effective_callable_set_for_round(
            &session,
            &tools,
            bamboo_domain::CapabilityLoadingMode::Progressive,
        );
        assert!(loaded.contains_execution_name("exec_command"));
        assert!(loaded.contains_execution_name("search_orders"));
        assert!(!loaded.contains_execution_name("Glob"));

        let resumed: Session =
            serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
        let resumed_loaded = effective_callable_set_for_round(
            &resumed,
            &tools,
            bamboo_domain::CapabilityLoadingMode::Progressive,
        );
        assert!(resumed_loaded.contains_execution_name("search_orders"));
        assert!(!resumed_loaded.contains_execution_name("Glob"));
    }

    #[test]
    fn hosted_search_output_enables_its_same_response_function_but_not_an_ordinary_call() {
        const BOUNDARY: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        let tools = vec![
            loading_test_schema("exec_command"),
            loading_test_schema("search_orders"),
            loading_test_schema("Glob"),
        ];
        let mut session = Session::new("openai-hosted-search", "gpt-5.6");
        session
            .activate_provider_transcript_route(
                bamboo_domain::ProviderFamily::OpenAi,
                bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                BOUNDARY,
            )
            .unwrap();
        let assistant = Message::assistant("", None);
        let anchor = assistant.id.clone();
        session.add_message(assistant);
        let item = |author, payload| {
            bamboo_domain::ProviderTranscriptItem::try_from_payload(
                bamboo_domain::ProviderFamily::OpenAi,
                bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                bamboo_domain::ProviderTranscriptOrigin::Provider,
                author,
                payload,
            )
            .unwrap()
        };
        session
            .append_provider_transcript_group(
                &anchor,
                None,
                vec![
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::Model,
                        serde_json::json!({
                            "type":"tool_search_call","id":"tsc_hosted","execution":"server",
                            "call_id":"search_hosted","status":"completed",
                            "arguments":{"query":"orders"}
                        }),
                    ),
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::ToolResult,
                        serde_json::json!({
                            "type":"tool_search_output","id":"tso_hosted","execution":"server",
                            "call_id":"search_hosted","status":"completed",
                            "tools":[{"type":"function","name":"search_orders"}]
                        }),
                    ),
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::Model,
                        serde_json::json!({
                            "type":"function_call","id":"fc_loaded","call_id":"call_loaded",
                            "name":"search_orders","arguments":"{}","status":"completed"
                        }),
                    ),
                    item(
                        bamboo_domain::ProviderTranscriptAuthor::Model,
                        serde_json::json!({
                            "type":"function_call","id":"fc_ordinary","call_id":"call_ordinary",
                            "name":"Glob","arguments":"{}","status":"completed"
                        }),
                    ),
                ],
            )
            .unwrap();

        let mode = bamboo_domain::CapabilityLoadingMode::Progressive;
        let resumed: Session =
            serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
        assert!(!effective_callable_set_for_round(&resumed, &tools, mode)
            .contains_execution_name("search_orders"));
        let offered = Some((anchor.as_str(), tools.as_slice()));
        let mut changed = tools.clone();
        changed[1].function.description = "Replacement".into();
        assert!(
            !super::effective_callable_set_with_response(&session, &changed, mode, offered)
                .contains_execution_name("search_orders")
        );
        let effective =
            super::effective_callable_set_with_response(&session, &tools, mode, offered);
        assert!(effective.contains_execution_name("exec_command"));
        assert!(effective.contains_execution_name("search_orders"));
        assert!(
            !effective.contains_execution_name("Glob"),
            "an ordinary function_call cannot manufacture loaded state"
        );
    }

    #[tokio::test]
    async fn client_search_builds_host_output_and_commits_an_internal_next_round_boundary() {
        const BOUNDARY: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
        let tools = vec![
            loading_test_schema("Read"),
            loading_test_schema("search_orders"),
            loading_test_schema("Glob"),
        ];
        let config = AgentLoopConfig::default();
        let mut session = Session::new("client-search-next-round", "gpt-5.6");
        session
            .activate_provider_transcript_route(
                bamboo_domain::ProviderFamily::OpenAi,
                bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                BOUNDARY,
            )
            .unwrap();
        let call = native_client_search_item();
        let outputs = build_openai_client_tool_search_outputs(
            &session,
            &config,
            &tools,
            std::slice::from_ref(&call),
        )
        .await
        .unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].item.payload()["type"], "tool_search_output");
        assert_eq!(outputs[0].item.payload()["execution"], "client");
        assert_eq!(outputs[0].item.payload()["call_id"], "search_1");
        assert_eq!(outputs[0].item.payload()["status"], "completed");
        let discovered = outputs[0].item.payload()["tools"].as_array().unwrap();
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0]["name"], "search_orders");
        assert_eq!(discovered[0]["strict"], false);
        assert_eq!(discovered[0]["defer_loading"], true);

        let empty_call = native_client_search_item_for("search_empty", "zzqxvplmn");
        let empty_outputs = build_openai_client_tool_search_outputs(
            &session,
            &config,
            &tools,
            std::slice::from_ref(&empty_call),
        )
        .await
        .unwrap();
        assert_eq!(empty_outputs.len(), 1);
        assert_eq!(empty_outputs[0].item.payload()["call_id"], "search_empty");
        assert_eq!(
            empty_outputs[0].item.payload()["tools"],
            serde_json::json!([]),
            "an empty discovery result remains an explicit completed tools array"
        );

        let stream_output = crate::runtime::stream::handler::StreamHandlingOutput {
            response_id: Some("resp_client_search".to_string()),
            visible_message: None,
            content: String::new(),
            reasoning_content: String::new(),
            reasoning_signature: None,
            token_count: 0,
            tool_calls: Vec::new(),
            output_tokens: 0,
            thinking_tokens: 0,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 0,
            provider_usage: None,
            input_tokens: 0,
            provider_transcript_items: vec![call],
        };
        commit_openai_client_tool_search_round(stream_output, &mut session, &config, &tools)
            .await
            .unwrap();

        assert_eq!(session.messages.len(), 1);
        let groups = session.provider_transcript.replayable_groups(
            bamboo_domain::ProviderFamily::OpenAi,
            bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
            BOUNDARY,
        );
        assert_eq!(groups.len(), 2, "provider call then host output");
        assert_eq!(groups[0].anchor_message_id(), groups[1].anchor_message_id());
        assert_eq!(groups[0].items()[0].payload()["type"], "tool_search_call");
        assert_eq!(groups[1].items()[0].payload()["type"], "tool_search_output");

        let effective = effective_callable_set_for_round(
            &session,
            &tools,
            bamboo_domain::CapabilityLoadingMode::Progressive,
        );
        assert!(effective.contains_execution_name("Read"));
        assert!(effective.contains_execution_name("search_orders"));
        assert!(!effective.contains_execution_name("Glob"));
    }

    #[tokio::test]
    async fn explicit_activation_uses_one_legacy_request_slice_for_wire_and_admission() {
        let tools = vec![
            loading_test_schema("load_skill"),
            loading_test_schema("Read"),
        ];
        let mut session = Session::new("anthropic-explicit-activation", "claude-sonnet-4-6");
        session.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTION_SOURCE_KEY.to_string(),
            "explicit".to_string(),
        );
        session.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY.to_string(),
            "[\"review\"]".to_string(),
        );

        let required_tool =
            crate::runtime::runner::round_lifecycle::required_tool_for_session(&session);
        assert_eq!(required_tool, Some("load_skill"));
        let request_tools =
            crate::runtime::runner::round_lifecycle::effective_tool_schemas(&session, &tools);
        assert_eq!(
            request_tools
                .iter()
                .map(|tool| tool.function.name.as_str())
                .collect::<Vec<_>>(),
            vec!["load_skill"]
        );

        let provider = bamboo_llm::providers::anthropic::AnthropicProvider::new("test-key");
        let mode = provider
            .capability_loading_mode("claude-sonnet-4-6", required_tool)
            .await;
        assert_eq!(
            mode,
            bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog
        );
        let effective = effective_callable_set_for_round(&session, request_tools.as_ref(), mode);
        assert!(effective.contains_execution_name("load_skill"));
        assert!(!effective.contains_execution_name("Read"));
    }

    #[test]
    fn assistant_and_native_group_commit_or_rollback_as_one_unit() {
        let mut session = Session::new("native-commit", "model");
        let message = Message::assistant("normalized", None);
        let anchor = message.id.clone();
        let mut items = Some(vec![native_client_search_item()]);
        commit_assistant_message(&mut session, message, &mut items).unwrap();
        assert_eq!(session.messages.len(), 1);
        let boundary = session
            .provider_transcript
            .active_provider_boundary_sha256()
            .unwrap();
        let groups = session.provider_transcript.replayable_groups(
            bamboo_domain::ProviderFamily::OpenAi,
            bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
            boundary,
        );
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].anchor_message_id(), anchor);

        let mut rejected = Session::new("native-rejected", "model");
        let rejected_boundary = bamboo_domain::provider_transcript_boundary_sha256(
            Some("anthropic-rejected"),
            Some("anthropic"),
        )
        .unwrap();
        rejected
            .activate_provider_transcript_route(
                bamboo_domain::ProviderFamily::Anthropic,
                bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
                &rejected_boundary,
            )
            .unwrap();
        let before = rejected.clone();
        let mut items = Some(vec![native_client_search_item()]);
        let error = commit_assistant_message(
            &mut rejected,
            Message::assistant("must roll back", None),
            &mut items,
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("provider-native transcript group rejected"));
        assert!(rejected.messages.is_empty());
        assert!(before.messages.is_empty());
        assert_eq!(rejected.provider_transcript, before.provider_transcript);
        assert_eq!(rejected.updated_at, before.updated_at);
    }

    #[test]
    fn invalid_tool_notice_survives_native_replay_and_rolls_back_with_a_rejected_group() {
        let failed = bamboo_domain::ToolCall {
            id: "broken".into(),
            tool_type: "function".into(),
            function: bamboo_domain::FunctionCall {
                name: "Read".into(),
                arguments: "{".into(),
            },
        };
        let mut session = Session::new("native-with-failed-call", "model");
        session.metadata.insert(
            "responses.previous_response_id".into(),
            "resp_broken".into(),
        );
        let original = Message::assistant("normalized", None);
        let anchor = original.id.clone();
        let mut items = Some(vec![native_client_search_item()]);
        super::commit_tool_call_checkpoint(&mut session, original, &mut items, &[&failed]).unwrap();
        assert_eq!(session.messages.len(), 2);
        assert!(!session
            .metadata
            .contains_key("responses.previous_response_id"));
        assert_eq!(session.messages[0].content, "normalized");
        assert_eq!(session.messages[1].role, bamboo_agent_core::Role::User);
        assert_eq!(
            session.messages[1].metadata.as_ref().unwrap()["invalid_tool_calls"][0]["id"],
            "broken"
        );
        assert!(session.messages[1]
            .content
            .contains("Invalid JSON arguments for tool 'Read'"));
        assert_eq!(
            session.provider_transcript.groups()[0].anchor_message_id(),
            anchor
        );
        assert!(session.messages.iter().all(|m| m.tool_calls.is_none()));

        let mut mixed = Session::new("mixed-native", "model");
        let assistant = Message::assistant("mixed", Some(vec![single_read_call()]));
        let anchor = assistant.id.clone();
        super::commit_tool_call_checkpoint(
            &mut mixed,
            assistant,
            &mut Some(vec![native_client_search_item()]),
            &[&failed],
        )
        .unwrap();
        assert_eq!(mixed.messages[0].role, bamboo_agent_core::Role::User);
        assert_eq!(mixed.messages[1].id, anchor);
        assert_eq!(
            mixed.messages[1].metadata.as_ref().unwrap()["invalid_tool_notice_id"],
            mixed.messages[0].id
        );
        assert_eq!(
            mixed.provider_transcript.groups()[0].anchor_message_id(),
            anchor
        );

        let mut incompatible = Session::new("invalid-native-route", "model");
        incompatible
            .metadata
            .insert("responses.previous_response_id".into(), "resp_prior".into());
        let boundary = bamboo_domain::provider_transcript_boundary_sha256(
            Some("anthropic-route"),
            Some("anthropic"),
        )
        .unwrap();
        incompatible
            .activate_provider_transcript_route(
                bamboo_domain::ProviderFamily::Anthropic,
                bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
                &boundary,
            )
            .unwrap();
        let before = incompatible.clone();
        let mut items = Some(vec![native_client_search_item()]);
        assert!(super::commit_tool_call_checkpoint(
            &mut incompatible,
            Message::assistant("original", Some(vec![single_read_call()])),
            &mut items,
            &[&failed]
        )
        .is_err());
        assert!(incompatible.messages.is_empty());
        assert_eq!(incompatible.metadata, before.metadata);
        assert_eq!(incompatible.provider_transcript, before.provider_transcript);
        assert_eq!(incompatible.updated_at, before.updated_at);
    }

    #[test]
    fn explicit_activation_first_step_gate_rejects_missing_wrong_and_multiple_calls() {
        let session = pending_explicit_session();
        assert!(validate_explicit_activation_first_step(&session, &[]).is_err());
        assert!(validate_explicit_activation_first_step(
            &session,
            &[activation_call("wrong", "Read", r#"{"file_path":"x"}"#)],
        )
        .is_err());
        assert!(validate_explicit_activation_first_step(
            &session,
            &[
                activation_call("load", "load_skill", r#"{"skill_id":"review"}"#),
                activation_call("other", "Read", r#"{"file_path":"x"}"#),
            ],
        )
        .is_err());
    }

    #[test]
    fn explicit_activation_first_step_gate_accepts_only_matching_load_skill() {
        let session = pending_explicit_session();
        assert!(validate_explicit_activation_first_step(
            &session,
            &[activation_call(
                "wrong-skill",
                "load_skill",
                r#"{"skill_id":"plan"}"#,
            )],
        )
        .is_err());

        let attempt = validate_explicit_activation_first_step(
            &session,
            &[activation_call(
                "load-review",
                "load_skill",
                r#"{"skill_id":"review"}"#,
            )],
        )
        .expect("matching load_skill should pass")
        .expect("pending activation attempt");
        assert_eq!(attempt.call_id(), "load-review");
        assert_eq!(attempt.skill_id(), "review");
    }

    #[test]
    fn explicit_activation_clears_pending_only_after_successful_tool_result() {
        let call = activation_call("load-review", "load_skill", r#"{"skill_id":"review"}"#);

        let mut failed = pending_explicit_session();
        let attempt = validate_explicit_activation_first_step(&failed, std::slice::from_ref(&call))
            .expect("valid first step")
            .expect("activation attempt");
        failed.add_message(Message::tool_result_with_status(
            "load-review",
            "durable save failed",
            false,
        ));
        assert!(apply_successful_explicit_activation(&mut failed, &attempt).is_err());
        assert!(
            crate::runtime::runner::session_setup::skill_context::explicit_activation_pending(
                &failed
            )
        );

        let mut succeeded = pending_explicit_session();
        let attempt = validate_explicit_activation_first_step(&succeeded, &[call])
            .expect("valid first step")
            .expect("activation attempt");
        succeeded.add_message(Message::tool_result_with_status(
            "load-review",
            "loaded",
            true,
        ));
        succeeded.metadata.insert(
            bamboo_skills::runtime_metadata::LOADED_SKILL_IDS_METADATA_KEY.to_string(),
            "[\"review\"]".to_string(),
        );
        succeeded.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.to_string(),
            serde_json::json!({
                "id": "review",
                "source": "builtin",
                "revision": 1,
                "kind": "instruction",
                "args": {},
                "invoked_by": "user",
                "activated_at": "2026-07-21T00:00:00Z",
                "status": "active"
            })
            .to_string(),
        );
        succeeded.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY.to_string(),
            "{}".to_string(),
        );
        apply_successful_explicit_activation(&mut succeeded, &attempt)
            .expect("successful tool result activates workflow");
        assert!(
            !crate::runtime::runner::session_setup::skill_context::explicit_activation_pending(
                &succeeded
            )
        );

        let mut degraded = pending_explicit_session();
        let call = activation_call("load-review", "load_skill", r#"{"skill_id":"review"}"#);
        let attempt = validate_explicit_activation_first_step(&degraded, &[call])
            .expect("valid first step")
            .expect("activation attempt");
        degraded.add_message(Message::tool_result_with_status(
            "load-review",
            r#"{"activation_status":"degraded"}"#,
            true,
        ));
        degraded.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_ACTIVATION_ERROR_KEY.to_string(),
            r#"{"code":"provider_failed"}"#.to_string(),
        );
        apply_successful_explicit_activation(&mut degraded, &attempt)
            .expect("typed degraded activation lets the main session continue fail-closed");
        assert!(!degraded
            .metadata
            .contains_key(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY));
        assert!(
            !crate::runtime::runner::session_setup::skill_context::explicit_activation_pending(
                &degraded
            )
        );
    }

    /// A guardian spawner stub that returns a canned child id without touching
    /// any real spawn machinery — lets the gate's state machine be unit-tested.
    struct MockGuardianSpawner {
        child_id: String,
    }
    #[async_trait::async_trait]
    impl GuardianSpawner for MockGuardianSpawner {
        async fn spawn_guardian_review(
            &self,
            _parent_session: &Session,
            _review_prompt: String,
            _model: String,
            _disabled_tools: Option<std::collections::BTreeSet<String>>,
        ) -> Result<String, String> {
            Ok(self.child_id.clone())
        }
    }

    /// An `AgentLoopConfig` with the guardian gate enabled and a mock spawner.
    fn guardian_enabled_config(max_reviews: u32) -> AgentLoopConfig {
        let spawner: Arc<dyn GuardianSpawner> = Arc::new(MockGuardianSpawner {
            child_id: "guardian-child".to_string(),
        });
        AgentLoopConfig {
            guardian_config: Some(GuardianConfig {
                enabled: true,
                model_name: Some("guardian-test-model".to_string()),
                max_reviews,
            }),
            guardian_spawner: Some(spawner),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn guardian_gate_spawns_and_suspends_on_first_terminal() {
        let mut session = Session::new("s1", "model");
        let config = guardian_enabled_config(2);
        let mut runtime_state = AgentRuntimeState::new("s1".to_string());

        let outcome =
            maybe_spawn_guardian_review(&mut session, &config, &None, &mut runtime_state, 1, None)
                .await
                .expect("guardian should engage a review and suspend");

        assert!(outcome.should_break && !outcome.sent_complete);
        assert!(runtime_state.waiting_for_children.is_some());
        let guardian_state = read_guardian_state(&session).expect("guardian state persisted");
        assert_eq!(guardian_state.phase, GuardianPhase::Pending);
        assert_eq!(
            guardian_state.guardian_child_id.as_deref(),
            Some("guardian-child")
        );
        assert_eq!(guardian_state.review_count, 1);
    }

    #[tokio::test]
    async fn guardian_gate_inert_without_config() {
        let mut session = Session::new("s1", "model");
        let config = AgentLoopConfig::default(); // no guardian config / spawner
        let mut runtime_state = AgentRuntimeState::new("s1".to_string());
        assert!(maybe_spawn_guardian_review(
            &mut session,
            &config,
            &None,
            &mut runtime_state,
            1,
            None
        )
        .await
        .is_none());
        assert!(runtime_state.waiting_for_children.is_none());
    }

    #[tokio::test]
    async fn guardian_gate_skips_when_no_model_resolves() {
        // Guardian enabled + spawner wired, but no reviewer model anywhere
        // (guardian_config.model_name None AND AgentLoopConfig.model_name None).
        let spawner: Arc<dyn GuardianSpawner> = Arc::new(MockGuardianSpawner {
            child_id: "guardian-child".to_string(),
        });
        let config = AgentLoopConfig {
            guardian_config: Some(GuardianConfig {
                enabled: true,
                model_name: None,
                max_reviews: 2,
            }),
            guardian_spawner: Some(spawner),
            ..Default::default()
        };
        let mut session = Session::new("s1", "model");
        let mut runtime_state = AgentRuntimeState::new("s1".to_string());
        // Skip the review (no spawn, no suspend) rather than spawning a reviewer
        // with an empty model id; the budget is NOT charged.
        assert!(maybe_spawn_guardian_review(
            &mut session,
            &config,
            &None,
            &mut runtime_state,
            1,
            None
        )
        .await
        .is_none());
        assert!(runtime_state.waiting_for_children.is_none());
        assert!(
            read_guardian_state(&session).is_none(),
            "no guardian review budget should be charged when skipped"
        );
    }

    #[tokio::test]
    async fn guardian_gate_completes_after_approval() {
        let mut session = Session::new("s1", "model");
        let mut guardian_state = ensure_guardian_state(&session);
        guardian_state.record_spawn("guardian-child");
        guardian_state.record_verdict(GuardianVerdict::approved(), 1);
        write_guardian_state(&mut session, guardian_state);

        let config = guardian_enabled_config(2);
        let mut runtime_state = AgentRuntimeState::new("s1".to_string());
        // Reviewed + approved → allow completion (no suspend, no re-spawn).
        assert!(maybe_spawn_guardian_review(
            &mut session,
            &config,
            &None,
            &mut runtime_state,
            2,
            None
        )
        .await
        .is_none());
        assert!(runtime_state.waiting_for_children.is_none());
    }

    #[tokio::test]
    async fn guardian_gate_re_reviews_after_reject_then_completes_on_budget() {
        let mut session = Session::new("s1", "model");
        // One review already done and rejected; budget 2 → a re-review is allowed.
        let mut guardian_state = ensure_guardian_state(&session);
        guardian_state.record_spawn("guardian-child");
        guardian_state.record_verdict(GuardianVerdict::rejected(vec!["bug".to_string()]), 1);
        write_guardian_state(&mut session, guardian_state);

        let config = guardian_enabled_config(2);
        let mut runtime_state = AgentRuntimeState::new("s1".to_string());
        let outcome =
            maybe_spawn_guardian_review(&mut session, &config, &None, &mut runtime_state, 2, None)
                .await
                .expect("rejected within budget → re-review (suspend)");
        assert!(outcome.should_break && !outcome.sent_complete);
        let after = read_guardian_state(&session).expect("state persisted");
        assert_eq!(after.review_count, 2, "second review spawned");
        assert_eq!(after.phase, GuardianPhase::Pending);

        // The second review also rejects, exhausting the budget → completion.
        let mut exhausted = ensure_guardian_state(&session);
        exhausted.record_verdict(GuardianVerdict::rejected(vec!["still".to_string()]), 3);
        write_guardian_state(&mut session, exhausted);
        let mut runtime_state2 = AgentRuntimeState::new("s1".to_string());
        assert!(
            maybe_spawn_guardian_review(&mut session, &config, &None, &mut runtime_state2, 4, None)
                .await
                .is_none(),
            "budget exhausted → allow completion despite unresolved findings"
        );
    }

    /// Minimal provider for terminal-gate tests. Never actually invoked when Gold
    /// is disabled (the gate short-circuits before any LLM call).
    struct StubProvider;

    #[async_trait::async_trait]
    impl LLMProvider for StubProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }
    }

    #[derive(Default)]
    struct ContextProbeProvider {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for ContextProbeProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("done".to_string())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    struct CancelOnSecondProjectLookup {
        descriptor: ProjectDescriptor,
        cancel_token: tokio_util::sync::CancellationToken,
        lookups: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ProjectContextSource for CancelOnSecondProjectLookup {
        async fn find_project(
            &self,
            project_id: &ProjectId,
        ) -> Result<Option<ProjectDescriptor>, ProjectContextError> {
            assert_eq!(project_id, &self.descriptor.id);
            if self.lookups.fetch_add(1, Ordering::SeqCst) == 1 {
                self.cancel_token.cancel();
            }
            Ok(Some(self.descriptor.clone()))
        }
    }

    /// Provider that returns a `report_gold_evaluation` tool call so the terminal
    /// gate inside `handle_no_tool_calls` can be driven end to end.
    struct ScriptedGoldProvider {
        decision: &'static str,
        confidence: &'static str,
    }

    #[async_trait::async_trait]
    impl LLMProvider for ScriptedGoldProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            let arguments = format!(
                r#"{{"decision":"{}","confidence":"{}","reasoning":"gate test"}}"#,
                self.decision, self.confidence
            );
            let call = bamboo_agent_core::tools::ToolCall {
                id: "gold-call-1".to_string(),
                tool_type: "function".to_string(),
                function: bamboo_agent_core::tools::FunctionCall {
                    name: "report_gold_evaluation".to_string(),
                    arguments,
                },
            };
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![call])),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    fn gold_continue_config() -> crate::runtime::config::AgentLoopConfig {
        crate::runtime::config::AgentLoopConfig {
            gold_config: Some(crate::runtime::config::GoldConfig {
                enabled: true,
                auto_continue_enabled: true,
                goal: Some("finish the task".to_string()),
                max_auto_continuations: 3,
                ..crate::runtime::config::GoldConfig::default()
            }),
            ..crate::runtime::config::AgentLoopConfig::default()
        }
    }

    fn round_usage() -> MetricsTokenUsage {
        MetricsTokenUsage {
            prompt_tokens: 1,
            completion_tokens: 1,
            total_tokens: 2,
        }
    }

    struct BlockFirstStopHook;

    #[async_trait::async_trait]
    impl AgentHook for BlockFirstStopHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeFinalize
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            match payload {
                HookPayload::Finalize {
                    stop_hook_active: false,
                } => HookResult::WithContext {
                    result: Box::new(HookResult::Deny {
                        reason: "verify the result".to_string(),
                    }),
                    text: "run the focused check".to_string(),
                },
                HookPayload::Finalize {
                    stop_hook_active: true,
                } => HookResult::Continue,
                payload => panic!("unexpected stop payload: {payload:?}"),
            }
        }
    }

    struct AlwaysBlockStopHook;

    #[async_trait::async_trait]
    impl AgentHook for AlwaysBlockStopHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeFinalize
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            _payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            HookResult::Deny {
                reason: "keep going".to_string(),
            }
        }
    }

    fn stop_hook_config(hook: Arc<dyn AgentHook>) -> AgentLoopConfig {
        let mut runner = crate::runtime::hooks::HookRunner::new();
        runner.register(hook);
        AgentLoopConfig {
            hook_runner: Arc::new(runner),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn stop_hook_block_continues_then_allows_completion_with_active_payload() {
        let mut session = Session::new("stop-hook", "model");
        let mut runtime_state = AgentRuntimeState::new("stop-hook");
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let config = stop_hook_config(Arc::new(BlockFirstStopHook));

        let first = super::handle_no_tool_calls(
            "first final answer".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "stop-hook",
            &config,
            &None,
            "model",
            1,
            Arc::new(StubProvider),
        )
        .await
        .unwrap();
        assert!(!first.should_break);
        assert!(!first.sent_complete);
        assert_eq!(runtime_state.stop_hook_forced_continuations, 1);
        assert!(session.messages.last().is_some_and(|message| {
            message.content.contains("verify the result")
                && message.content.contains("run the focused check")
        }));
        while let Ok(event) = rx.try_recv() {
            assert!(
                !matches!(event, AgentEvent::Complete { .. }),
                "blocked stop must not emit Complete"
            );
        }

        let second = super::handle_no_tool_calls(
            "verified final answer".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-2",
            "stop-hook",
            &config,
            &None,
            "model",
            2,
            Arc::new(StubProvider),
        )
        .await
        .unwrap();
        assert!(second.should_break);
        assert!(second.sent_complete);
        let mut saw_complete = false;
        while let Ok(event) = rx.try_recv() {
            saw_complete |= matches!(event, AgentEvent::Complete { .. });
        }
        assert!(saw_complete, "allowed stop must emit Complete");
    }

    #[tokio::test]
    async fn stop_hook_continuation_cap_completes_despite_further_blocks() {
        let mut session = Session::new("stop-hook-cap", "model");
        let mut runtime_state = AgentRuntimeState::new("stop-hook-cap");
        runtime_state.stop_hook_forced_continuations = 5;
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let config = stop_hook_config(Arc::new(AlwaysBlockStopHook));

        let outcome = super::handle_no_tool_calls(
            "forced final answer".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-cap",
            "stop-hook-cap",
            &config,
            &None,
            "model",
            6,
            Arc::new(StubProvider),
        )
        .await
        .unwrap();
        assert!(outcome.should_break);
        assert!(outcome.sent_complete);
        assert_eq!(
            session
                .metadata
                .get("runtime.completion_reason")
                .map(String::as_str),
            Some("stop_hook_continuation_cap")
        );
    }

    /// THE bug-fix invariant: when Gold decides to continue at the terminal
    /// point, the runner must NOT emit `Complete` (which closes the SSE stream
    /// and locks the frontend). Instead it injects a hidden continuation message
    /// and keeps looping.
    #[tokio::test]
    async fn no_tool_calls_does_not_complete_when_gold_continues() {
        let mut session = Session::new("session-1", "model");
        let mut runtime_state = AgentRuntimeState::new("session-1".to_string());
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);

        let outcome = super::handle_no_tool_calls(
            "tentative answer".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "session-1",
            &gold_continue_config(),
            &None,
            "model",
            1,
            Arc::new(ScriptedGoldProvider {
                decision: "continue",
                confidence: "high",
            }),
        )
        .await
        .unwrap();

        // The run keeps going: no break, no terminal Complete.
        assert!(!outcome.should_break);
        assert!(!outcome.sent_complete);

        // Assistant message + hidden gold continuation message were appended.
        assert_eq!(session.messages.len(), 2);
        let last = session.messages.last().unwrap();
        assert!(matches!(last.role, bamboo_agent_core::Role::User));
        let metadata = last.metadata.as_ref().expect("runtime metadata");
        assert_eq!(
            metadata.get("runtime_kind").and_then(|v| v.as_str()),
            Some("goal_continue")
        );

        // Drain events: a Gold evaluation was emitted, but NO Complete.
        drop(tx);
        let mut saw_complete = false;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentEvent::Complete { .. }) {
                saw_complete = true;
            }
        }
        assert!(
            !saw_complete,
            "Complete must not be emitted on gold continue"
        );
    }

    /// Counterpart: when Gold reports the goal achieved, the run completes
    /// normally with a single terminal `Complete`.
    #[tokio::test]
    async fn no_tool_calls_completes_when_gold_achieved() {
        let mut session = Session::new("session-1", "model");
        let mut runtime_state = AgentRuntimeState::new("session-1".to_string());
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);

        let outcome = super::handle_no_tool_calls(
            "final answer".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "session-1",
            &gold_continue_config(),
            &None,
            "model",
            1,
            Arc::new(ScriptedGoldProvider {
                decision: "achieved",
                confidence: "high",
            }),
        )
        .await
        .unwrap();

        assert!(outcome.should_break);
        assert!(outcome.sent_complete);
        // Only the assistant message — no hidden continuation injected.
        assert_eq!(session.messages.len(), 1);

        drop(tx);
        let mut saw_complete = false;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentEvent::Complete { .. }) {
                saw_complete = true;
            }
        }
        assert!(
            saw_complete,
            "Complete must be emitted when gold is achieved"
        );
    }

    /// End-to-end goal loop across multiple terminal rounds:
    /// 1. The agent finishes prematurely (no tool calls) without declaring done.
    ///    The side-channel double-check says "continue" → the loop VETOES the
    ///    stop, persists the verdict, and injects the completion-audit prompt.
    /// 2. The agent does the work and declares completion via `update_goal`
    ///    (simulated here through the same `goal_state` API the tool's post-exec
    ///    handler uses).
    /// 3. On the next terminal round the double-check confirms ("achieved") →
    ///    the run stops with exactly one terminal `Complete` and status Complete,
    ///    and both double-check verdicts are persisted in the goal's eval trail.
    #[tokio::test]
    async fn e2e_goal_loop_continue_then_declare_then_complete() {
        let mut session = Session::new("session-e2e", "model");
        let config = gold_continue_config();
        let mut runtime_state = AgentRuntimeState::new("session-e2e".to_string());
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);

        // --- Round 1: premature finish, undeclared, judge says continue ---
        let r1 = super::handle_no_tool_calls(
            "I think that's everything.".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "session-e2e",
            &config,
            &None,
            "model",
            1,
            Arc::new(ScriptedGoldProvider {
                decision: "continue",
                confidence: "high",
            }),
        )
        .await
        .unwrap();
        assert!(!r1.should_break, "undeclared + continue → keep working");
        assert!(!r1.sent_complete);

        let st = read_goal_state(&session).expect("goal state persisted after round 1");
        assert_eq!(st.continuation_count, 1);
        assert_eq!(st.status, GoalRuntimeStatus::Active);
        assert_eq!(st.eval_history.len(), 1);
        assert!(session
            .messages
            .last()
            .unwrap()
            .content
            .contains("update_goal"));

        // --- Agent declares completion via update_goal (post-exec handler) ---
        let mut st = ensure_goal_state(&session, "finish the task");
        st.declare(GoalDeclaredStatus::Complete, 2);
        write_goal_state(&mut session, st);

        // --- Round 2: declared complete, judge confirms "achieved" → stop ---
        let r2 = super::handle_no_tool_calls(
            "Done — shipped and verified.".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-2",
            "session-e2e",
            &config,
            &None,
            "model",
            2,
            Arc::new(ScriptedGoldProvider {
                decision: "achieved",
                confidence: "high",
            }),
        )
        .await
        .unwrap();
        assert!(r2.should_break, "declared complete + achieved → stop");
        assert!(r2.sent_complete);

        let st = read_goal_state(&session).expect("goal state persisted after round 2");
        assert_eq!(st.status, GoalRuntimeStatus::Complete);
        assert_eq!(st.declared_status, None, "declaration cleared after acting");
        assert_eq!(st.eval_history.len(), 2, "both double-checks persisted");

        drop(tx);
        let mut completes = 0;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentEvent::Complete { .. }) {
                completes += 1;
            }
        }
        assert_eq!(
            completes, 1,
            "exactly one terminal Complete across the whole loop"
        );
    }

    /// The double-check must be able to VETO a premature `update_goal(complete)`:
    /// the agent declared done, but the evaluator confidently says continue.
    #[tokio::test]
    async fn e2e_goal_loop_double_check_vetoes_premature_complete() {
        let mut session = Session::new("session-e2e2", "model");
        let config = gold_continue_config();
        let mut runtime_state = AgentRuntimeState::new("session-e2e2".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        // Agent prematurely declares completion.
        let mut st = ensure_goal_state(&session, "finish the task");
        st.declare(GoalDeclaredStatus::Complete, 1);
        write_goal_state(&mut session, st);

        let outcome = super::handle_no_tool_calls(
            "All done!".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "session-e2e2",
            &config,
            &None,
            "model",
            1,
            Arc::new(ScriptedGoldProvider {
                decision: "continue",
                confidence: "high",
            }),
        )
        .await
        .unwrap();

        assert!(!outcome.should_break, "premature completion vetoed");
        assert!(!outcome.sent_complete);
        let st = read_goal_state(&session).expect("goal state persisted");
        assert_eq!(st.status, GoalRuntimeStatus::Active);
        assert_eq!(
            st.declared_status, None,
            "stale declaration cleared on veto"
        );
        assert_eq!(st.continuation_count, 1);
    }

    // ---- Gold-then-guardian gate ordering (issue #343) ----

    /// An `AgentLoopConfig` with BOTH the autonomous goal loop and the guardian
    /// review gate active — the overlap issue #343 reorders.
    fn guardian_and_gold_config(max_reviews: u32) -> crate::runtime::config::AgentLoopConfig {
        let spawner: Arc<dyn GuardianSpawner> = Arc::new(MockGuardianSpawner {
            child_id: "guardian-child".to_string(),
        });
        crate::runtime::config::AgentLoopConfig {
            gold_config: Some(crate::runtime::config::GoldConfig {
                enabled: true,
                auto_continue_enabled: true,
                goal: Some("finish the task".to_string()),
                max_auto_continuations: 3,
                ..crate::runtime::config::GoldConfig::default()
            }),
            guardian_config: Some(GuardianConfig {
                enabled: true,
                model_name: Some("guardian-test-model".to_string()),
                max_reviews,
            }),
            guardian_spawner: Some(spawner),
            ..crate::runtime::config::AgentLoopConfig::default()
        }
    }

    include!("pipeline_goal_delivery_tests.rs");

    /// THE ordering fix (issue #343): with BOTH a guardian and an autonomous goal
    /// loop configured, a premature terminal — the model stops emitting tool calls
    /// but the goal is NOT met, so Gold decides CONTINUE — must inject a
    /// continuation and keep working WITHOUT spawning a guardian review of the
    /// incomplete state. Before the fix the guardian gate ran first and would have
    /// spawned a review + suspended here, burning its bounded budget (and a
    /// suspend/resume cycle) on work the goal loop already knew was unfinished —
    /// and, once approved, would never re-review the truly-final state.
    #[tokio::test]
    async fn gold_continue_skips_guardian_review() {
        let mut session = Session::new("s343-continue", "model");
        let config = guardian_and_gold_config(2);
        let mut runtime_state = AgentRuntimeState::new("s343-continue".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        let outcome = super::handle_no_tool_calls(
            "tentative — I think that's everything".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "s343-continue",
            &config,
            &None,
            "model",
            1,
            Arc::new(ScriptedGoldProvider {
                decision: "continue",
                confidence: "high",
            }),
        )
        .await
        .unwrap();

        // The run keeps working: no break, no terminal Complete.
        assert!(!outcome.should_break);
        assert!(!outcome.sent_complete);

        // The guardian was NOT engaged: no suspend and no review budget charged.
        assert!(
            runtime_state.waiting_for_children.is_none(),
            "a premature terminal must NOT suspend on a guardian review",
        );
        assert!(
            read_guardian_state(&session).is_none(),
            "no guardian review budget may be spent before the goal is met",
        );

        // A hidden continuation was injected after the assistant message.
        assert_eq!(session.messages.len(), 2);
        let last = session.messages.last().unwrap();
        assert_eq!(
            last.metadata
                .as_ref()
                .and_then(|m| m.get("runtime_kind"))
                .and_then(|v| v.as_str()),
            Some("goal_continue"),
        );
    }

    /// Counterpart to [`gold_continue_skips_guardian_review`]: once Gold decides
    /// STOP (the goal is met), the guardian reviews the genuinely-final state —
    /// spawning a reviewer child and suspending the run on its verdict rather than
    /// completing outright.
    #[tokio::test]
    async fn gold_stop_reaches_guardian_review_on_final_state() {
        let mut session = Session::new("s343-stop", "model");
        let config = guardian_and_gold_config(2);
        // The agent declared completion; the double-check confirms "achieved", so
        // the goal gate decides STOP.
        let mut goal = ensure_goal_state(&session, "finish the task");
        goal.declare(GoalDeclaredStatus::Complete, 1);
        write_goal_state(&mut session, goal);
        let mut runtime_state = AgentRuntimeState::new("s343-stop".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        let outcome = super::handle_no_tool_calls(
            "Done — shipped and verified.".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "s343-stop",
            &config,
            &None,
            "model",
            1,
            Arc::new(ScriptedGoldProvider {
                decision: "achieved",
                confidence: "high",
            }),
        )
        .await
        .unwrap();

        // The guardian engaged: the run suspended on the reviewer verdict instead
        // of emitting a terminal Complete.
        assert!(outcome.should_break);
        assert!(
            !outcome.sent_complete,
            "Gold STOP must reach the guardian and suspend, not complete outright",
        );
        assert!(
            runtime_state.waiting_for_children.is_some(),
            "the guardian must review the final state and suspend on its verdict",
        );
        let guardian = read_guardian_state(&session).expect("guardian state persisted");
        assert_eq!(guardian.phase, GuardianPhase::Pending);
        assert_eq!(guardian.review_count, 1);
    }

    /// Full-loop e2e through `run_pipeline`, exercising the REAL wiring:
    /// the model calls the `update_goal` tool (round 1) → it is dispatched by the
    /// builtin executor → the post-exec handler records the declaration into the
    /// durable goal state → on the next terminal round the side-channel
    /// double-check confirms achievement → the run stops as Complete.
    ///
    /// The scripted provider distinguishes main-agent calls (`request_purpose =
    /// "agent_loop"`) from the Gold double-check (`"gold_evaluation"`).
    struct GoalLoopE2eProvider {
        main_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for GoalLoopE2eProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }

        async fn chat_stream_with_options(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
            options: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            let purpose = options
                .and_then(|o| o.request_purpose.as_deref())
                .unwrap_or("agent_loop");

            if purpose == "gold_evaluation" {
                // The double-check confirms the goal is achieved.
                let call = bamboo_agent_core::tools::ToolCall {
                    id: "gold-1".to_string(),
                    tool_type: "function".to_string(),
                    function: bamboo_agent_core::tools::FunctionCall {
                        name: "report_gold_evaluation".to_string(),
                        arguments: r#"{"decision":"achieved","confidence":"high","reasoning":"objective verified"}"#.to_string(),
                    },
                };
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::ToolCalls(vec![call])),
                    Ok(LLMChunk::Done),
                ])));
            }

            // Main agent rounds.
            let n = self
                .main_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                // Round 1: declare completion via the update_goal tool.
                let call = bamboo_agent_core::tools::ToolCall {
                    id: "ug-1".to_string(),
                    tool_type: "function".to_string(),
                    function: bamboo_agent_core::tools::FunctionCall {
                        name: "update_goal".to_string(),
                        arguments: r#"{"status":"complete"}"#.to_string(),
                    },
                };
                Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::ToolCalls(vec![call])),
                    Ok(LLMChunk::Done),
                ])))
            } else {
                // Round 2: finish with a plain message (no tool calls) → terminal.
                Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::Token("Done — shipped and verified.".to_string())),
                    Ok(LLMChunk::Done),
                ])))
            }
        }
    }

    pub(super) fn e2e_loop_state(
        session_id: &str,
    ) -> crate::runtime::runner::loop_execution::startup::LoopRunState {
        use crate::runtime::runner::loop_execution::startup::{
            GoldEvaluationState, LoopRunState, OverflowRecoveryState, TaskEvaluationState,
        };
        LoopRunState {
            session_id: session_id.to_string(),
            final_reply_id: None,
            execution_id: "test-execution".to_string(),
            current_inputs: None,
            model_name: "model".to_string(),
            metrics_collector: None,
            debug_logger: crate::runtime::runner::logging::DebugLogger::new(false),
            task_context: None,
            terminal_usage_after_task: None,
            overflow_recovery: OverflowRecoveryState::default(),
            task_evaluation: TaskEvaluationState::default(),
            gold_evaluation: GoldEvaluationState {
                in_flight: None,
                completed: None,
                queued_request: None,
            },
            auxiliary_models: crate::runtime::config::AuxiliaryModelConfig::default(),
            runtime_state: AgentRuntimeState::new(session_id),
        }
    }

    #[tokio::test]
    async fn e2e_full_loop_update_goal_tool_then_double_check_completes() {
        use crate::runtime::config::PromptMemoryFlags;

        let mut session = Session::new("session-full-e2e", "model");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let llm: Arc<dyn LLMProvider> = Arc::new(GoalLoopE2eProvider {
            main_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        // The real builtin executor — it registers and dispatches `update_goal`.
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> =
            Arc::new(bamboo_tools::BuiltinToolExecutor::new());

        let mut config = AgentLoopConfig {
            gold_config: Some(crate::runtime::config::GoldConfig {
                enabled: true,
                auto_continue_enabled: true,
                goal: Some("ship it".to_string()),
                max_auto_continuations: 3,
                ..crate::runtime::config::GoldConfig::default()
            }),
            // Disable memory/recall injection so the loop makes no auxiliary LLM
            // calls beyond the scripted main + gold ones.
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(5),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        };

        let mut state = e2e_loop_state("session-full-e2e");
        let cancel = tokio_util::sync::CancellationToken::new();

        let sent_complete = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("pipeline runs to completion");

        assert!(sent_complete, "the run emits a terminal Complete");

        // The durable goal state reflects the full lifecycle.
        let goal_state = read_goal_state(&session).expect("goal state persisted");
        assert_eq!(goal_state.status, GoalRuntimeStatus::Complete);
        assert_eq!(
            goal_state.declared_status, None,
            "declaration cleared after the terminal gate acted"
        );
        assert!(
            !goal_state.eval_history.is_empty(),
            "the double-check verdict was persisted into the goal's eval trail"
        );

        // Exactly one terminal Complete across the whole loop.
        drop(tx);
        let mut completes = 0;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentEvent::Complete { .. }) {
                completes += 1;
            }
        }
        assert_eq!(completes, 1, "exactly one terminal Complete");
    }

    #[derive(Default)]
    struct GoalCheckpointProbe {
        main_calls: AtomicUsize,
        checkpoints: std::sync::Mutex<Vec<bamboo_agent_core::GoldCheckpoint>>,
    }

    #[async_trait::async_trait]
    impl LLMProvider for GoalCheckpointProbe {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            panic!("the execution loop supplies a request purpose")
        }

        async fn chat_stream_with_options(
            &self,
            messages: &[Message],
            tools: &[bamboo_agent_core::tools::ToolSchema],
            max_output_tokens: Option<u32>,
            model: &str,
            options: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            use bamboo_agent_core::GoldCheckpoint;

            let purpose = options.and_then(|options| options.request_purpose.as_deref());
            if purpose == Some("gold_evaluation") {
                let checkpoint = messages
                    .last()
                    .and_then(|message| message.content.lines().nth(1))
                    .expect("Gold request carries its checkpoint");
                let checkpoint = match checkpoint {
                    "checkpoint=post_round" => GoldCheckpoint::PostRound,
                    "checkpoint=terminal" => GoldCheckpoint::Terminal,
                    checkpoint => panic!("unexpected Gold checkpoint: {checkpoint}"),
                };
                let first_stop = {
                    let mut checkpoints = self.checkpoints.lock().unwrap();
                    let first_stop = checkpoint == GoldCheckpoint::Terminal
                        && !checkpoints.contains(&GoldCheckpoint::Terminal);
                    checkpoints.push(checkpoint);
                    first_stop
                };
                return ScriptedGoldProvider {
                    decision: if first_stop { "continue" } else { "achieved" },
                    confidence: "high",
                }
                .chat_stream(messages, tools, max_output_tokens, model)
                .await;
            }

            let round = self.main_calls.fetch_add(1, Ordering::SeqCst);
            // Let work spawned after the previous round reach the provider before
            // the next response, so a stray PostRound request is observable.
            tokio::task::yield_now().await;
            let chunk = match round {
                0 | 1 | 3 => LLMChunk::ToolCalls(vec![bamboo_agent_core::tools::ToolCall {
                    id: format!("work-{round}"),
                    tool_type: "function".to_string(),
                    function: bamboo_agent_core::tools::FunctionCall {
                        name: "tool_b".to_string(),
                        arguments: "{}".to_string(),
                    },
                }]),
                2 | 4 => LLMChunk::Token("I am ready to finish.".to_string()),
                _ => panic!("unexpected main round {round}"),
            };
            Ok(Box::pin(stream::iter(vec![Ok(chunk), Ok(LLMChunk::Done)])))
        }
    }

    #[tokio::test]
    async fn goal_checks_once_per_natural_stop_candidate() {
        use bamboo_agent_core::GoldCheckpoint::Terminal;

        assert_goal_checkpoint_requests(false, &[Terminal, Terminal]).await;
    }

    #[tokio::test]
    async fn opted_in_goal_adds_checks_after_work_rounds() {
        use bamboo_agent_core::GoldCheckpoint::{PostRound, Terminal};

        assert_goal_checkpoint_requests(
            true,
            &[PostRound, PostRound, Terminal, PostRound, Terminal],
        )
        .await;
    }

    async fn assert_goal_checkpoint_requests(
        post_round_evaluation_enabled: bool,
        expected: &[bamboo_agent_core::GoldCheckpoint],
    ) {
        use crate::runtime::config::PromptMemoryFlags;

        let mut session = Session::new("goal-checkpoints", "model");
        let mut state = e2e_loop_state(&session.id);
        let mut config = gold_continue_config();
        config
            .gold_config
            .as_mut()
            .unwrap()
            .post_round_evaluation_enabled = post_round_evaluation_enabled;
        config.model_name = Some("model".to_string());
        config.prompt_memory_flags = PromptMemoryFlags {
            project_prompt_injection: false,
            relevant_recall: false,
            relevant_recall_rerank: false,
            project_first_dream: false,
            ledger_agenda: false,
        };
        config.run_budget.max_rounds = Some(10);
        let (tx, mut rx) = mpsc::channel(128);
        let provider = Arc::new(GoalCheckpointProbe::default());
        let executed = Arc::new(std::sync::Mutex::new(Vec::new()));

        let sent_complete = super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            Arc::new(RecordingSequentialExecutor {
                executed: executed.clone(),
            }),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .expect("pipeline runs through both natural stop candidates");

        assert!(sent_complete);
        assert_eq!(provider.main_calls.load(Ordering::SeqCst), 5);
        let successful_tools = session
            .messages
            .iter()
            .filter(|message| message.tool_success == Some(true))
            .count();
        assert_eq!(successful_tools, 3);
        assert_eq!(
            executed.lock().unwrap().as_slice(),
            ["tool_b", "tool_b", "tool_b"]
        );
        let goal = read_goal_state(&session).expect("Goal state persisted");
        assert_eq!(goal.status, GoalRuntimeStatus::Complete);
        assert_eq!(goal.continuation_count, 1);
        let verdicts: Vec<_> = goal
            .eval_history
            .iter()
            .map(|entry| (entry.checkpoint.as_str(), entry.decision.as_str()))
            .collect();
        assert_eq!(
            verdicts,
            [("terminal", "continue"), ("terminal", "achieved")]
        );
        let completions = std::iter::from_fn(|| rx.try_recv().ok())
            .filter(|event| matches!(event, AgentEvent::Complete { .. }))
            .count();
        assert_eq!(completions, 1);
        assert_eq!(provider.checkpoints.lock().unwrap().as_slice(), expected);
    }

    struct DelegationLoopProvider {
        calls: AtomicUsize,
        finish_after: Option<usize>,
        calls_per_round: usize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for DelegationLoopProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let round = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.finish_after == Some(round) {
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::Token("Delegation corrected.".into())),
                    Ok(LLMChunk::Done),
                ])));
            }
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls((0..self.calls_per_round).map(|offset| bamboo_agent_core::tools::ToolCall {
                    id: format!("delegation-{}", round * self.calls_per_round + offset),
                    tool_type: "function".into(),
                    function: bamboo_agent_core::tools::FunctionCall {
                        name: "SubAgent".into(),
                        arguments: r#"{"intent":"chat","role":"explorer","target":"","reply_to":"","message":"Audit worktrees"}"#.into(),
                    },
                }).collect())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    struct DelegationLoopExecutor {
        calls: AtomicUsize,
        success_on: Option<usize>,
    }

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for DelegationLoopExecutor {
        async fn execute(
            &self,
            _: &bamboo_agent_core::tools::ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<bamboo_agent_core::tools::ToolResult>
        {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.success_on == Some(call) {
                Ok(bamboo_agent_core::tools::ToolResult::text(
                    true,
                    "SubAgent call succeeded",
                ))
            } else {
                // A real execution fault, not an argument-shape refusal: these
                // tests assert the run-scoped delegation circuit still stops the
                // run. Argument refusals are excluded from that circuit (#3884)
                // and are covered by their own policy tests.
                Err(bamboo_agent_core::tools::ToolError::Execution(
                    "worker launch failed: no authorized worker admitted the child".into(),
                ))
            }
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            vec![bamboo_agent_core::tools::ToolSchema {
                schema_type: "function".into(),
                function: bamboo_agent_core::tools::FunctionSchema {
                    name: "SubAgent".into(),
                    description: "Delegate a task".into(),
                    parameters: serde_json::json!({"type":"object", "properties":{}}),
                },
            }]
        }
    }

    fn delegation_loop_config() -> AgentLoopConfig {
        AgentLoopConfig {
            prompt_memory_flags: crate::runtime::config::PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".into()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(10),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        }
    }

    #[tokio::test]
    async fn team_board_discovery_after_delegation_in_the_real_loop() {
        use crate::session_app::approval_replay::framework_fixture::FixtureTools;
        struct TeamProvider(AtomicUsize);
        #[async_trait::async_trait]
        impl LLMProvider for TeamProvider {
            async fn capability_loading_mode(
                &self,
                _: &str,
                required: Option<&str>,
            ) -> CapabilityLoadingMode {
                assert!(required.is_none());
                CapabilityLoadingMode::StickyFallback
            }
            async fn chat_stream(
                &self,
                _: &[Message],
                tools: &[bamboo_agent_core::tools::ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> Result<LLMStream, LLMError> {
                let round = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let offered = |name| tools.iter().any(|s| s.function.name == name);
                assert!(offered("SubAgent"));
                assert_eq!(offered("team_board"), round > 0);
                let chunk = match round {
                    0 => LLMChunk::ToolCalls(vec![activation_call(
                        "delegate",
                        "SubAgent",
                        r#"{"intent":"chat","message":"Review the evidence"}"#,
                    )]),
                    1 => LLMChunk::ToolCalls(vec![activation_call(
                        "coordinate",
                        "team_board",
                        r#"{"action":"search"}"#,
                    )]),
                    _ => LLMChunk::Token("Review complete.".into()),
                };
                Ok(Box::pin(stream::iter([Ok(chunk), Ok(LLMChunk::Done)])))
            }
        }
        let mut session = Session::new("team-delegation", "model");
        session.add_message(Message::user("Delegate a review"));
        let tools = FixtureTools::new(&["SubAgent", "team_board"]);
        let mut state = e2e_loop_state(&session.id);
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let complete = super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(TeamProvider(AtomicUsize::new(0))),
            tools.clone(),
            &tokio_util::sync::CancellationToken::new(),
            &mut delegation_loop_config(),
            &mut state,
        )
        .await
        .unwrap();
        assert!(complete);
        assert_eq!(tools.invocations(), ["SubAgent", "team_board"]);
    }

    #[tokio::test]
    async fn repeated_subagent_failures_stop_native_run_and_a_fresh_run_resets_the_guard() {
        use std::sync::atomic::Ordering;
        let mut session = Session::new("delegation-failure-loop", "model");
        session.add_message(Message::user("Audit worktrees"));
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let provider = Arc::new(DelegationLoopProvider {
            calls: AtomicUsize::new(0),
            finish_after: None,
            calls_per_round: 1,
        });
        let executor = Arc::new(DelegationLoopExecutor {
            calls: AtomicUsize::new(0),
            success_on: None,
        });
        let mut config = delegation_loop_config();
        let cancel = tokio_util::sync::CancellationToken::new();
        for run in 1..=2 {
            let mut state = e2e_loop_state(&session.id);
            let error = super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                executor.clone(),
                &cancel,
                &mut config,
                &mut state,
            )
            .await
            .expect_err("delegation circuit must stop before the round budget");
            assert!(
                matches!(error, AgentError::Tool(ref message) if message.contains("3 consecutive execution failures"))
            );
            assert_eq!(provider.calls.load(Ordering::SeqCst), 3 * run);
            assert_eq!(executor.calls.load(Ordering::SeqCst), 3 * run);
            for call in 0..3 * run {
                assert_eq!(
                    session
                        .messages
                        .iter()
                        .filter(|message| message.tool_call_id.as_deref()
                            == Some(format!("delegation-{call}").as_str()))
                        .count(),
                    1,
                    "every failed tool call needs one durable response"
                );
            }
            assert!(!session.metadata.contains_key("runtime.completion_reason"));
            session.add_message(Message::user("Retry after correcting the call"));
        }
    }

    #[tokio::test]
    async fn corrected_subagent_call_clears_failure_streak_in_the_real_loop() {
        use std::sync::atomic::Ordering;
        let mut session = Session::new("delegation-correction-loop", "model");
        session.add_message(Message::user("Audit worktrees"));
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let provider = Arc::new(DelegationLoopProvider {
            calls: AtomicUsize::new(0),
            finish_after: Some(5),
            calls_per_round: 1,
        });
        let executor = Arc::new(DelegationLoopExecutor {
            calls: AtomicUsize::new(0),
            success_on: Some(2),
        });
        let mut config = delegation_loop_config();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut state = e2e_loop_state(&session.id);
        let complete = super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            executor.clone(),
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("a corrected call must reset the streak");
        assert!(complete);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 6);
        assert_eq!(executor.calls.load(Ordering::SeqCst), 5);
    }

    /// Executor for the case where a legal create reaches the tool but no child
    /// can be built — an unusable parent workspace is the common instance.
    struct UnusableWorkspaceExecutor {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for UnusableWorkspaceExecutor {
        async fn execute(
            &self,
            _: &bamboo_agent_core::tools::ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<bamboo_agent_core::tools::ToolResult>
        {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(bamboo_agent_core::tools::ToolError::InvalidArguments(
                "shared_parent_workspace_unavailable: SubAgent requires the parent's existing \
                 absolute workspace; explicitly select a usable parent workspace before delegating"
                    .into(),
            ))
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            vec![bamboo_agent_core::tools::ToolSchema {
                schema_type: "function".into(),
                function: bamboo_agent_core::tools::FunctionSchema {
                    name: "SubAgent".into(),
                    description: "Delegate a task".into(),
                    parameters: serde_json::json!({"type":"object", "properties":{}}),
                },
            }]
        }
    }

    /// #3884: a create that never built a child because the workspace is
    /// unusable must not spend the run-scoped delegation circuit. The run keeps
    /// going, the caller sees the workspace reason every round, and nothing is
    /// silently created.
    #[tokio::test]
    async fn unusable_workspace_refusals_never_stop_the_run_or_spend_the_circuit() {
        use std::sync::atomic::Ordering;
        let mut session = Session::new("unusable-workspace-loop", "model");
        session.add_message(Message::user("Audit worktrees"));
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        // More calls than the circuit limit (3): a counted refusal would stop
        // the run here, so finishing normally is the assertion.
        let provider = Arc::new(DelegationLoopProvider {
            calls: AtomicUsize::new(0),
            finish_after: Some(5),
            calls_per_round: 1,
        });
        let executor = Arc::new(UnusableWorkspaceExecutor {
            calls: AtomicUsize::new(0),
        });
        let mut config = delegation_loop_config();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut state = e2e_loop_state(&session.id);
        let complete = super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            executor.clone(),
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("an argument refusal must not terminate the run");
        assert!(complete);
        // Every refused call still produced exactly one durable response, and
        // each carries the real reason rather than generic shape guidance.
        let refusals: Vec<_> = session
            .messages
            .iter()
            .filter(|message| message.tool_success == Some(false))
            .collect();
        assert_eq!(refusals.len(), 5);
        for message in &refusals {
            assert!(
                message
                    .content
                    .contains("shared_parent_workspace_unavailable"),
                "{}",
                message.content
            );
            assert!(
                !message.content.contains("inspection cursor"),
                "{}",
                message.content
            );
        }
        assert_eq!(executor.calls.load(Ordering::SeqCst), 5);
    }

    struct MixedSubAgentLoopProvider {
        calls: AtomicUsize,
        inspections: usize,
        delegations: usize,
    }

    struct OversizedSubAgentPageProvider {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for OversizedSubAgentPageProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::Token("Inspection budget reported.".into())),
                    Ok(LLMChunk::Done),
                ])));
            }
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![
                    bamboo_agent_core::tools::ToolCall {
                        id: "oversized-subagent-page".into(),
                        tool_type: "function".into(),
                        function: bamboo_agent_core::tools::FunctionCall {
                            name: "SubAgent".into(),
                            arguments:
                                r#"{"intent":"inspect","target":"child","message":"result"}"#.into(),
                        },
                    },
                ])),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    struct OversizedSubAgentPageExecutor;

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for OversizedSubAgentPageExecutor {
        async fn execute(
            &self,
            _: &bamboo_agent_core::tools::ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<bamboo_agent_core::tools::ToolResult>
        {
            Ok(bamboo_agent_core::tools::ToolResult::text(
                true,
                serde_json::json!({"view":"result", "text":"界🦀".repeat(800),
                    "byte_start":0, "byte_end":5600, "next_cursor":"opaque-next-cursor"})
                .to_string(),
            ))
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            bamboo_agent_core::tools::ToolExecutor::list_tools(&DelegationLoopExecutor {
                calls: AtomicUsize::new(0),
                success_on: None,
            })
        }
    }

    #[tokio::test]
    async fn oversized_subagent_page_is_not_persisted_as_success_in_the_real_loop() {
        let mut session = Session::new("subagent-page-budget-loop", "model");
        session.token_budget = Some(bamboo_domain::TokenBudget {
            max_tool_output_tokens: 512,
            ..Default::default()
        });
        session.add_message(Message::user("Inspect the child result"));
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let mut state = e2e_loop_state(&session.id);
        super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(OversizedSubAgentPageProvider {
                calls: AtomicUsize::new(0),
            }),
            Arc::new(OversizedSubAgentPageExecutor),
            &tokio_util::sync::CancellationToken::new(),
            &mut delegation_loop_config(),
            &mut state,
        )
        .await
        .expect("the run should report an oversized page as a tool failure");
        let message = session
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("oversized-subagent-page"))
            .expect("the tool call must have a durable response");
        assert_eq!(message.tool_success, Some(false));
        let payload: serde_json::Value = serde_json::from_str(&message.content).unwrap();
        assert_eq!(payload["error"], "subagent_page_exceeds_tool_output_budget");
        assert!(payload.get("next_cursor").is_none());
    }

    #[async_trait::async_trait]
    impl LLMProvider for MixedSubAgentLoopProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let round = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if round == self.inspections + self.delegations {
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::Token("SubAgent call corrected.".into())),
                    Ok(LLMChunk::Done),
                ])));
            }
            let arguments = if round < self.inspections.min(3) {
                r#"{"intent":"inspect","target":"child","message":"result","model":"","reasoning_effort":null,"until":null,"write_paths":null}"#
            } else if round < self.inspections {
                r#"{"intent":"inspect","target":"child","message":"result"}"#
            } else {
                r#"{"role":"implementer","message":"Complete bounded work"}"#
            };
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![
                    bamboo_agent_core::tools::ToolCall {
                        id: format!("mixed-subagent-{round}"),
                        tool_type: "function".into(),
                        function: bamboo_agent_core::tools::FunctionCall {
                            name: "SubAgent".into(),
                            arguments: arguments.into(),
                        },
                    },
                ])),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    #[tokio::test]
    async fn inspection_recovers_in_the_same_run_after_a_blocked_round() {
        let mut session = Session::new("inspection-recovery", "model");
        session.add_message(Message::user("Read the existing child result"));
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let provider = Arc::new(MixedSubAgentLoopProvider {
            calls: AtomicUsize::new(0),
            inspections: 5,
            delegations: 0,
        });
        let executor = Arc::new(DelegationLoopExecutor {
            calls: AtomicUsize::new(0),
            success_on: Some(3),
        });
        let mut state = e2e_loop_state(&session.id);
        assert!(super::run_pipeline(
            &mut session,
            &tx,
            provider,
            executor.clone(),
            &tokio_util::sync::CancellationToken::new(),
            &mut delegation_loop_config(),
            &mut state,
        )
        .await
        .unwrap());
        let response = |id: &str| {
            let mut messages = session
                .messages
                .iter()
                .filter(|m| m.tool_call_id.as_deref() == Some(id));
            let first = messages.next().expect("durable tool response");
            assert!(messages.next().is_none());
            &first.content
        };
        for index in 0..3 {
            assert!(response(&format!("mixed-subagent-{index}")).contains("worker launch failed"));
        }
        assert!(response("mixed-subagent-3").contains("Inspections resume next round"));
        assert_eq!(executor.calls.load(std::sync::atomic::Ordering::SeqCst), 4);
        assert!(response("mixed-subagent-4").contains("SubAgent call succeeded"));
    }

    #[tokio::test]
    async fn failed_inspections_do_not_stop_a_corrected_delegation_in_the_real_loop() {
        use std::sync::atomic::Ordering;
        let mut session = Session::new("mixed-subagent-circuit-loop", "model");
        session.add_message(Message::user("Complete bounded work"));
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let provider = Arc::new(MixedSubAgentLoopProvider {
            calls: AtomicUsize::new(0),
            inspections: 2,
            delegations: 2,
        });
        let executor = Arc::new(DelegationLoopExecutor {
            calls: AtomicUsize::new(0),
            success_on: Some(3),
        });
        let mut state = e2e_loop_state(&session.id);
        let complete = super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            executor.clone(),
            &tokio_util::sync::CancellationToken::new(),
            &mut delegation_loop_config(),
            &mut state,
        )
        .await
        .expect("inspection failures must not terminate the corrected delegation");
        assert!(complete);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 5);
        assert_eq!(executor.calls.load(Ordering::SeqCst), 4);
        for round in 0..4 {
            assert_eq!(
                session
                    .messages
                    .iter()
                    .filter(|message| message.tool_call_id.as_deref()
                        == Some(format!("mixed-subagent-{round}").as_str()))
                    .count(),
                1,
                "each call needs one durable response"
            );
        }
    }

    struct CancelAfterThirdDelegationRound(tokio_util::sync::CancellationToken);

    #[async_trait::async_trait]
    impl AgentHook for CancelAfterThirdDelegationRound {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::AfterRound
        }

        async fn run(&self, _: AgentHookPoint, payload: &HookPayload, _: &Session) -> HookResult {
            if matches!(payload, HookPayload::Round { round: 3 }) {
                self.0.cancel();
            }
            HookResult::Continue
        }
    }

    #[tokio::test]
    async fn delegation_circuit_records_terminal_session_metrics_and_prioritizes_cancel() {
        use bamboo_metrics::storage::MetricsStorage;
        use std::sync::atomic::Ordering;
        for cancelled in [false, true] {
            let mut session = Session::new("delegation-terminal-metrics", "model");
            session.add_message(Message::user("Audit worktrees"));
            let (_dir, collector, storage) = create_pipeline_metrics().await;
            crate::runtime::runner::metrics_lifecycle::record_session_started(
                Some(&collector),
                &session.id,
                "model",
                session.created_at,
                session.messages.len() as u32,
            );
            let (tx, _rx) = tokio::sync::mpsc::channel(256);
            let provider = Arc::new(DelegationLoopProvider {
                calls: AtomicUsize::new(0),
                finish_after: None,
                calls_per_round: 1,
            });
            let executor = Arc::new(DelegationLoopExecutor {
                calls: AtomicUsize::new(0),
                success_on: None,
            });
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut config = delegation_loop_config();
            if cancelled {
                let mut hooks = crate::runtime::hooks::HookRunner::new();
                hooks.register(Arc::new(CancelAfterThirdDelegationRound(cancel.clone())));
                config.hook_runner = Arc::new(hooks);
            }
            let mut state = e2e_loop_state(&session.id);
            state.metrics_collector = Some(collector);
            let error = super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                executor.clone(),
                &cancel,
                &mut config,
                &mut state,
            )
            .await
            .expect_err("terminal delegation failure");
            assert_eq!(matches!(error, AgentError::Cancelled), cancelled);
            assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
            assert_eq!(executor.calls.load(Ordering::SeqCst), 3);
            let expected = if cancelled {
                MetricsSessionStatus::Cancelled
            } else {
                MetricsSessionStatus::Error
            };
            let detail = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    if let Some(detail) = storage.session_detail(&session.id).await.unwrap() {
                        if detail.session.status == expected
                            && detail.session.completed_at.is_some()
                        {
                            break detail;
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("terminal metric persisted");
            assert_eq!(detail.rounds.len(), 3, "no phantom fourth round");
            assert!(detail
                .rounds
                .iter()
                .all(|round| round.status == MetricsRoundStatus::Error));
            assert_eq!(
                detail.session.total_token_usage.prompt_tokens,
                state.runtime_state.round.total_prompt_tokens
            );
            assert_eq!(
                detail.session.total_token_usage.completion_tokens,
                state.runtime_state.round.total_completion_tokens
            );
        }
    }

    #[tokio::test]
    async fn failing_subagent_batch_executes_at_most_three_calls_and_records_every_response() {
        use std::sync::atomic::Ordering;
        let mut session = Session::new("delegation-batch", "model");
        session.add_message(Message::user("Audit worktrees"));
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let provider = Arc::new(DelegationLoopProvider {
            calls: AtomicUsize::new(0),
            finish_after: None,
            calls_per_round: 4,
        });
        let executor = Arc::new(DelegationLoopExecutor {
            calls: AtomicUsize::new(0),
            success_on: None,
        });
        let mut state = e2e_loop_state(&session.id);
        let error = super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            executor.clone(),
            &tokio_util::sync::CancellationToken::new(),
            &mut delegation_loop_config(),
            &mut state,
        )
        .await
        .expect_err("bounded failing batch");
        assert!(matches!(error, AgentError::Tool(_)));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(executor.calls.load(Ordering::SeqCst), 3);
        for call in 0..4 {
            assert_eq!(
                session
                    .messages
                    .iter()
                    .filter(|message| message.tool_call_id.as_deref()
                        == Some(format!("delegation-{call}").as_str()))
                    .count(),
                1
            );
        }
        assert!(session
            .messages
            .iter()
            .any(
                |message| message.tool_call_id.as_deref() == Some("delegation-3")
                    && message.content.contains("circuit limit")
            ));
    }

    /// Always emits a tool call so the loop can never self-terminate — forces the
    /// worst case through the full round budget, including the summary turn.
    struct MaxRoundsProvider {
        main_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for MaxRoundsProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }

        async fn chat_stream_with_options(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
            _: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            let n = self
                .main_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let call = bamboo_agent_core::tools::ToolCall {
                id: format!("tool-{n}"),
                tool_type: "function".to_string(),
                function: bamboo_agent_core::tools::FunctionCall {
                    name: "noop".to_string(),
                    arguments: "{}".to_string(),
                },
            };
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![call])),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    /// Executes any tool call successfully so tool rounds keep progressing.
    struct AlwaysOkExecutor;

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for AlwaysOkExecutor {
        async fn execute(
            &self,
            _call: &bamboo_agent_core::tools::ToolCall,
        ) -> std::result::Result<
            bamboo_agent_core::tools::ToolResult,
            bamboo_agent_core::tools::ToolError,
        > {
            Ok(bamboo_agent_core::tools::ToolResult {
                success: true,
                result: "ok".to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            Vec::new()
        }
    }

    /// Issue #29: hitting `max_rounds` must be DISTINGUISHABLE, not silent.
    ///
    /// Drives the worst case — a model that keeps emitting tool calls so the loop
    /// can never self-terminate — through a small budget, then asserts:
    ///   (a) the session is stamped `runtime.completion_reason` =
    ///       "max_rounds_reached";
    ///   (b) a visible notification message is appended;
    ///   (c) the model gets EXACTLY ONE summary turn (`max_rounds + 1` total
    ///       model turns) before the loop stops hard — no infinite loop.
    #[tokio::test]
    async fn max_rounds_exhaustion_is_distinguishable_and_runs_one_summary_turn() {
        use crate::runtime::config::PromptMemoryFlags;
        use std::sync::atomic::Ordering;

        const MAX_ROUNDS: usize = 3;
        let mut session = Session::new("session-max-rounds", "model");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider = Arc::new(MaxRoundsProvider {
            main_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = AgentLoopConfig {
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(MAX_ROUNDS as u32),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        };
        let mut state = e2e_loop_state("session-max-rounds");
        let cancel = tokio_util::sync::CancellationToken::new();

        let sent_complete = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("pipeline runs to completion");

        // (a) Distinguishable: session carries the exhaustion reason.
        assert_eq!(
            session
                .metadata
                .get("runtime.completion_reason")
                .map(String::as_str),
            Some("max_rounds_reached"),
            "exhaustion must be stamped in session metadata"
        );
        // (b) Visible notification is present.
        assert!(
            session.messages.iter().any(|m| m.content.contains(
                "Reached the maximum of 3 rounds; the task was stopped before completion."
            )),
            "a visible max_rounds notification message must be appended"
        );
        // (b2) The injected summary turn must NOT create consecutive user
        // messages — that would 400 on strict-alternation providers (Anthropic)
        // and break the very summary turn this feature relies on (#29 review).
        assert!(
            !session
                .messages
                .windows(2)
                .any(|w| w[0].role == bamboo_domain::Role::User
                    && w[1].role == bamboo_domain::Role::User),
            "max_rounds injection must not produce consecutive user messages"
        );
        // (c) Exactly one summary turn, then stops hard (no infinite loop).
        let main_calls = provider.main_calls.load(Ordering::SeqCst);
        assert_eq!(
            main_calls,
            MAX_ROUNDS + 1,
            "exactly one extra summary turn after {MAX_ROUNDS} normal rounds (got {main_calls})"
        );
        // Worst case: the summary turn itself emitted tool calls, so the loop
        // broke via the guard (sent_complete false; finalize emits a zero-token
        // Complete — the exact pre-fix symptom, now made distinguishable above).
        assert!(
            !sent_complete,
            "worst-case summary turn (tool calls) leaves sent_complete false"
        );
        drop(tx);
        let mut completes = 0;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentEvent::Complete { .. }) {
                completes += 1;
            }
        }
        assert_eq!(
            completes, 0,
            "no Complete emitted during this worst-case run"
        );
    }

    // ---- Per-run resource guardrails (issue #221) ----

    /// Emits one tool-call round with configurable ACTUAL (provider-reported)
    /// usage per call, so `round.total_prompt_tokens`/`total_completion_tokens`
    /// accumulate real numbers the budget guard can trip on — mirrors
    /// `MaxRoundsProvider` but adds `CacheUsage`/`UsageSummary` chunks.
    struct UsageProvider {
        calls: std::sync::atomic::AtomicUsize,
        prompt_tokens_per_round: u64,
        completion_tokens_per_round: u64,
        /// When `true`, every emitted tool call is a `SubAgent` create (issue
        /// #221's subagent-budget guard); otherwise a plain `noop` call.
        subagent_calls: bool,
    }

    #[async_trait::async_trait]
    impl LLMProvider for UsageProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }

        async fn chat_stream_with_options(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
            _: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let (name, arguments) = if self.subagent_calls {
                (
                    "SubAgent".to_string(),
                    r#"{"action":"create","prompt":"do work"}"#.to_string(),
                )
            } else {
                ("noop".to_string(), "{}".to_string())
            };
            let call = bamboo_agent_core::tools::ToolCall {
                id: format!("tool-{n}"),
                tool_type: "function".to_string(),
                function: bamboo_agent_core::tools::FunctionCall { name, arguments },
            };
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::CacheUsage {
                    cache_creation_input_tokens: 0,
                    cache_read_input_tokens: 0,
                    input_tokens: self.prompt_tokens_per_round,
                }),
                Ok(LLMChunk::ToolCalls(vec![call])),
                Ok(LLMChunk::UsageSummary {
                    output_tokens: self.completion_tokens_per_round,
                    thinking_tokens: 0,
                }),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    /// One completed provider stream whose authoritative usage deliberately
    /// differs from the local tokenizer estimate. `content=None` produces the
    /// billed empty-response validation failure path.
    struct CanonicalUsageProvider {
        prompt_tokens: u64,
        completion_tokens: u64,
        content: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl LLMProvider for CanonicalUsageProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let mut chunks = vec![
                Ok(LLMChunk::ProviderUsage {
                    input_tokens: Some(self.prompt_tokens),
                    output_tokens: Some(self.completion_tokens),
                    // Deliberately inconsistent: canonical totals are derived
                    // from the selected components, not this wire convenience.
                    total_tokens: Some(9_999),
                    reasoning_tokens: None,
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: None,
                    cache_write_input_tokens: None,
                }),
                Ok(LLMChunk::ResponseId("canonical-usage-response".to_string())),
            ];
            if let Some(content) = self.content {
                chunks.push(Ok(LLMChunk::Token(content.to_string())));
            }
            chunks.push(Ok(LLMChunk::Done));
            Ok(Box::pin(stream::iter(chunks)))
        }
    }

    #[tokio::test]
    async fn ordinary_root_publishes_committed_task_events_before_stream_completion() {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            bamboo_storage::SessionStoreV2::new(directory.path().into())
                .await
                .unwrap(),
        );
        let root = "ordinary-task-terminal";
        let mut session = Session::new(root, "model");
        let now = chrono::Utc::now();
        session.set_task_list(bamboo_domain::TaskList {
            session_id: root.into(),
            title: "Verify".into(),
            items: vec![bamboo_domain::TaskItem {
                id: "step".into(),
                description: "Read the result".into(),
                status: bamboo_domain::TaskItemStatus::Completed,
                ..Default::default()
            }],
            created_at: now,
            updated_at: now,
        });
        session.set_todo_list_version_meta("1");
        store.save_session(&session).await.unwrap();

        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let config = AgentLoopConfig {
            persistence: Some(Arc::new(bamboo_storage::LockedSessionStore::new(
                store.clone(),
            ))),
            ..canonical_usage_pipeline_config()
        };
        super::super::run_agent_loop_with_config(
            &mut session,
            "Verify the result.".into(),
            tx,
            Arc::new(CanonicalUsageProvider {
                prompt_tokens: 11,
                completion_tokens: 7,
                content: Some("Verified the result."),
            }),
            Arc::new(AlwaysOkExecutor),
            tokio_util::sync::CancellationToken::new(),
            config,
        )
        .await
        .unwrap();

        let events: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok())
            .filter(|event| {
                matches!(
                    event,
                    AgentEvent::TaskListUpdated { .. }
                        | AgentEvent::TaskListCompleted { .. }
                        | AgentEvent::Complete { .. }
                )
            })
            .collect();
        let durable = store.load_session(root).await.unwrap().unwrap();
        let version = durable
            .task_list_version_meta()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert_eq!(
            durable.task_list.unwrap().items[0].status,
            bamboo_domain::TaskItemStatus::Completed,
        );
        assert!(
            matches!(
                events.as_slice(),
                [
                    AgentEvent::TaskListUpdated { version: Some(snapshot), task_list },
                    AgentEvent::TaskListCompleted { version: Some(summary), .. },
                    AgentEvent::Complete { usage },
                ] if *snapshot == version && *summary == version
                    && task_list.items[0].status == bamboo_domain::TaskItemStatus::Completed
                    && usage.prompt_tokens > 0 && usage.completion_tokens > 0
                    && usage.total_tokens == usage.prompt_tokens + usage.completion_tokens
            ),
            "unexpected Task and terminal events: {events:?}"
        );
    }

    struct IntentionalFinalizeSuspendHook;

    #[async_trait::async_trait]
    impl AgentHook for IntentionalFinalizeSuspendHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeFinalize
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            _payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            HookResult::Suspend {
                reason: "wait for external approval".to_string(),
            }
        }
    }

    struct AbortFinalizeHook;

    #[async_trait::async_trait]
    impl AgentHook for AbortFinalizeHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeFinalize
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            _payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            HookResult::Abort {
                reason: "injected terminal policy failure".to_string(),
            }
        }
    }

    struct BilledRetryProvider {
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LLMProvider for BilledRetryProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let attempt = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let usage = match attempt {
                0 => LLMChunk::ProviderUsage {
                    input_tokens: Some(10),
                    output_tokens: Some(3),
                    total_tokens: Some(13),
                    reasoning_tokens: None,
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: None,
                    cache_write_input_tokens: None,
                },
                1 => LLMChunk::ProviderUsage {
                    input_tokens: Some(20),
                    output_tokens: Some(5),
                    total_tokens: Some(25),
                    reasoning_tokens: None,
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: None,
                    cache_write_input_tokens: None,
                },
                other => panic!("unexpected provider attempt {other}"),
            };
            let mut chunks = vec![Ok(usage)];
            if attempt == 0 {
                chunks.push(Ok(LLMChunk::ToolCalls(vec![
                    bamboo_agent_core::tools::ToolCall {
                        id: "retry-tool-attempt-1".to_string(),
                        tool_type: "function".to_string(),
                        function: bamboo_agent_core::tools::FunctionCall {
                            name: "noop".to_string(),
                            arguments: "{}".to_string(),
                        },
                    },
                ])));
            } else {
                chunks.push(Ok(LLMChunk::Token(
                    "second billed attempt completed".to_string(),
                )));
            }
            chunks.push(Ok(LLMChunk::Done));
            Ok(Box::pin(stream::iter(chunks)))
        }
    }

    struct BilledThenTimeoutProvider {
        first: BilledRetryProvider,
        calls: std::sync::atomic::AtomicUsize,
        failed: Arc<tokio::sync::Notify>,
        silent_stream: bool,
    }

    #[async_trait::async_trait]
    impl LLMProvider for BilledThenTimeoutProvider {
        async fn chat_stream(
            &self,
            messages: &[Message],
            schemas: &[bamboo_agent_core::tools::ToolSchema],
            max_output_tokens: Option<u32>,
            model: &str,
        ) -> Result<LLMStream, LLMError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return self
                    .first
                    .chat_stream(messages, schemas, max_output_tokens, model)
                    .await;
            }
            self.failed.notify_one();
            if self.silent_stream {
                Ok(Box::pin(stream::pending()))
            } else {
                Err(LLMError::Api("retryable transport failure".into()))
            }
        }
    }

    struct FailBeforeUsageProvider;

    #[async_trait::async_trait]
    impl LLMProvider for FailBeforeUsageProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            Err(LLMError::Api(
                "authentication error before a stream was created".to_string(),
            ))
        }
    }

    async fn create_pipeline_metrics() -> (
        tempfile::TempDir,
        bamboo_metrics::MetricsCollector,
        Arc<bamboo_metrics::SqliteMetricsStorage>,
    ) {
        use bamboo_metrics::storage::MetricsStorage;

        let dir = tempfile::tempdir().expect("temp metrics dir");
        let storage = Arc::new(bamboo_metrics::SqliteMetricsStorage::new(
            dir.path().join("metrics.db"),
        ));
        storage.init().await.expect("init metrics storage");
        let collector = bamboo_metrics::MetricsCollector::spawn(storage.clone(), 7);
        (dir, collector, storage)
    }

    struct DelayedTaskMetricsProvider {
        calls: std::sync::atomic::AtomicUsize,
        windows: std::sync::Mutex<Vec<(chrono::DateTime<Utc>, chrono::DateTime<Utc>)>>,
    }

    #[async_trait::async_trait]
    impl LLMProvider for DelayedTaskMetricsProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let started = Utc::now();
            tokio::time::sleep(if call == 0 {
                Duration::from_millis(60)
            } else {
                Duration::from_millis(150)
            })
            .await;
            let completed = Utc::now();
            self.windows
                .lock()
                .expect("metrics windows lock")
                .push((started, completed));
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }
    }

    #[tokio::test]
    async fn zero_max_rounds_is_rejected_before_the_first_provider_call() {
        use std::sync::atomic::Ordering;

        let mut session = Session::new("session-zero-max-rounds", "model");
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let provider = Arc::new(MaxRoundsProvider {
            main_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = AgentLoopConfig {
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(0),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        };
        let mut state = e2e_loop_state("session-zero-max-rounds");
        let cancel = tokio_util::sync::CancellationToken::new();

        let error = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect_err("a zero round cap must be rejected before execution");

        assert!(matches!(error, AgentError::Budget(_)));
        assert_eq!(provider.main_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn repeated_task_evaluation_rounds_use_distinct_rows_and_dispatch_durations() {
        use bamboo_metrics::storage::MetricsStorage;

        let session_id = "task-evaluation-metrics-repeated-activation";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        let base = chrono::Utc::now();
        collector.session_started(session_id, "model", base);

        let mut session = Session::new(session_id, "model");
        session.set_task_list(bamboo_domain::TaskList {
            session_id: session_id.to_string(),
            title: "Metrics task".to_string(),
            items: vec![bamboo_domain::TaskItem {
                id: "task-1".to_string(),
                description: "measure evaluator".to_string(),
                status: bamboo_domain::TaskItemStatus::InProgress,
                ..bamboo_domain::TaskItem::default()
            }],
            created_at: base,
            updated_at: base,
        });
        session.set_task_list_version_meta("1");
        let task_context = crate::runtime::task_context::TaskLoopContext::from_session(&session);
        let timeout_context = crate::runtime::stream::handler::StreamTimeoutContext::new(
            bamboo_config::StreamTimeoutConfig::default(),
            Some("provider"),
            Some("fast-model"),
        );
        let provider = Arc::new(DelayedTaskMetricsProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
            windows: std::sync::Mutex::new(Vec::new()),
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let (event_tx, _event_rx) = tokio::sync::mpsc::channel(16);
        let mut metric_ids = Vec::new();

        // Two real loop activations reuse the same session id and round number.
        // Each executes through budget admission, the provider-dispatch metric
        // callback, result.finished_at, and the normal apply terminal path.
        for activation in 0..2 {
            let request =
                crate::runtime::runner::task_lifecycle::build_async_task_evaluation_request(
                    &task_context,
                    &session,
                    session_id,
                    1,
                    Some("fast-model"),
                    None,
                    timeout_context.clone(),
                )
                .expect("activation request")
                .expect("task context exists");
            let request_id = request.evaluation_id.clone();
            let result = crate::runtime::runner::task_lifecycle::execute_async_task_evaluation(
                request,
                llm.clone(),
                event_tx.clone(),
                1,
                Some(collector.clone()),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
            )
            .await;
            assert!(result.metrics_started.load(Ordering::Acquire));
            metric_ids.push((request_id, result.metrics_round_id.clone()));

            let mut activation_state = e2e_loop_state(session_id);
            activation_state.execution_id = format!("activation-{activation}");
            activation_state.task_context = task_context.clone();
            activation_state.metrics_collector = Some(collector.clone());
            activation_state.task_evaluation.completed = Some(result);
            super::apply_completed_task_evaluation(
                &mut session,
                &event_tx,
                &AgentLoopConfig::default(),
                &mut activation_state,
            )
            .await;
        }
        assert_ne!(metric_ids[0].0, metric_ids[1].0);
        assert_ne!(metric_ids[0].1, metric_ids[1].1);

        let detail = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(detail) = storage
                    .session_detail(session_id)
                    .await
                    .expect("session metrics query")
                {
                    if detail.rounds.len() == 2
                        && detail
                            .rounds
                            .iter()
                            .all(|round| round.completed_at.is_some())
                    {
                        break detail;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("two evaluator metric rows are persisted");
        let first_row = detail
            .rounds
            .iter()
            .find(|row| row.round_id == metric_ids[0].1)
            .expect("first activation row");
        let second_row = detail
            .rounds
            .iter()
            .find(|row| row.round_id == metric_ids[1].1)
            .expect("second activation row");
        let windows = provider.windows.lock().expect("metrics windows lock");
        assert_eq!(windows.len(), 2);
        for (row, (provider_started, provider_completed)) in
            [(first_row, windows[0]), (second_row, windows[1])]
        {
            assert!(row.started_at <= provider_started);
            assert!(
                provider_started - row.started_at < chrono::Duration::milliseconds(50),
                "metric start must be adjacent to real provider dispatch"
            );
            let completed_at = row.completed_at.expect("terminal timestamp");
            assert!(completed_at >= provider_completed);
            assert!(
                completed_at - provider_completed < chrono::Duration::milliseconds(50),
                "metric completion must use the evaluator's real finish"
            );
        }
        assert!(first_row.duration_ms.is_some_and(|duration| duration >= 60));
        assert!(second_row
            .duration_ms
            .is_some_and(|duration| duration >= 150));
        assert!(second_row.duration_ms.unwrap() > first_row.duration_ms.unwrap() + 50);
    }

    async fn wait_for_pipeline_metrics(
        storage: &bamboo_metrics::SqliteMetricsStorage,
        session_id: &str,
        expected_status: MetricsRoundStatus,
        expected_usage: MetricsTokenUsage,
    ) -> bamboo_metrics::types::SessionDetail {
        use bamboo_metrics::storage::MetricsStorage;

        for _ in 0..100 {
            if let Some(detail) = storage
                .session_detail(session_id)
                .await
                .expect("session detail query")
            {
                if detail.rounds.first().is_some_and(|round| {
                    round.status == expected_status && round.token_usage == expected_usage
                }) && detail.session.total_token_usage == expected_usage
                {
                    return detail;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!(
            "session {session_id} did not persist a {expected_status:?} round with usage {expected_usage:?}"
        );
    }

    pub(super) fn canonical_usage_pipeline_config() -> AgentLoopConfig {
        use crate::runtime::config::PromptMemoryFlags;

        AgentLoopConfig {
            model_name: Some("model".to_string()),
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            ..AgentLoopConfig::default()
        }
    }

    #[tokio::test]
    async fn pipeline_persists_completed_turn_stats_for_each_execution() {
        let directory = tempfile::tempdir().unwrap();
        let storage = bamboo_storage::SessionStoreV2::new(directory.path().into())
            .await
            .unwrap();
        let session_id = "completed-turn-stats";
        let mut session = Session::new(session_id, "model");
        let tool_run: Arc<dyn LLMProvider> = Arc::new(BilledRetryProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let text_run: Arc<dyn LLMProvider> = Arc::new(CanonicalUsageProvider {
            prompt_tokens: 7,
            completion_tokens: 2,
            content: Some("follow-up answer"),
        });

        for (provider, prompt) in [(tool_run, "Run the tool"), (text_run, "Follow up")] {
            session.add_message(Message::user(prompt));
            let (tx, _rx) = tokio::sync::mpsc::channel(64);
            let mut state = e2e_loop_state(session_id);
            super::run_pipeline(
                &mut session,
                &tx,
                provider,
                Arc::new(AlwaysOkExecutor),
                &tokio_util::sync::CancellationToken::new(),
                &mut canonical_usage_pipeline_config(),
                &mut state,
            )
            .await
            .unwrap();
        }

        storage.save_session(&session).await.unwrap();
        let saved = storage.load_session(session_id).await.unwrap().unwrap();
        assert!(saved
            .messages
            .iter()
            .any(|message| message.role == bamboo_domain::Role::Tool));
        let replies: Vec<_> = saved
            .messages
            .iter()
            .filter_map(|message| Some((message, message.metadata.as_ref()?.get("turn_stats")?)))
            .collect();
        assert_eq!(replies.len(), 2);
        for ((message, stats), (content, tokens)) in replies.into_iter().zip([
            ("second billed attempt completed", 38),
            ("follow-up answer", 9),
        ]) {
            assert_eq!(message.content, content);
            assert_eq!(stats["total_tokens"].as_u64(), Some(tokens));
            let completed_at =
                chrono::DateTime::parse_from_rfc3339(stats["completed_at"].as_str().unwrap())
                    .unwrap();
            assert!(completed_at >= message.created_at);
        }
    }

    #[tokio::test]
    async fn pipeline_success_clamps_overflow_and_reconciles_runtime_round_and_session() {
        let session_id = "canonical-success";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        crate::runtime::runner::metrics_lifecycle::record_session_started(
            Some(&collector),
            session_id,
            "model",
            chrono::Utc::now(),
            1,
        );

        let mut session = Session::new(session_id, "model");
        session.add_message(Message::user(
            "provider reports values beyond the durable signed range",
        ));
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let llm: Arc<dyn LLMProvider> = Arc::new(CanonicalUsageProvider {
            prompt_tokens: u64::MAX,
            completion_tokens: u64::MAX,
            content: Some("provider-backed answer"),
        });
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut state = e2e_loop_state(session_id);
        state.metrics_collector = Some(collector);

        super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &tokio_util::sync::CancellationToken::new(),
            &mut canonical_usage_pipeline_config(),
            &mut state,
        )
        .await
        .expect("successful pipeline");
        drop(tx);
        drain(&mut rx).await;

        let max = bamboo_domain::MAX_DURABLE_TOKEN_COUNT;
        let expected = MetricsTokenUsage {
            prompt_tokens: max,
            completion_tokens: max,
            total_tokens: max,
        };
        let detail = wait_for_pipeline_metrics(
            storage.as_ref(),
            session_id,
            MetricsRoundStatus::Success,
            expected,
        )
        .await;
        assert_eq!(detail.rounds.len(), 1);
        assert_eq!(detail.rounds[0].token_usage, expected);
        assert_eq!(detail.session.total_token_usage, expected);
        assert_eq!(state.runtime_state.round.total_prompt_tokens, max);
        assert_eq!(state.runtime_state.round.total_completion_tokens, max);
    }

    #[tokio::test]
    async fn pipeline_billed_retry_attempts_persist_exactly_once_across_all_consumers() {
        let session_id = "canonical-billed-retry";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        crate::runtime::runner::metrics_lifecycle::record_session_started(
            Some(&collector),
            session_id,
            "model",
            chrono::Utc::now(),
            1,
        );

        let mut session = Session::new(session_id, "model");
        session.add_message(Message::user("retry after post-LLM handler failure"));
        session.metadata.insert(
            super::TEST_POST_LLM_RETRY_FAILURES_KEY.to_string(),
            "1".to_string(),
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider = Arc::new(BilledRetryProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut state = e2e_loop_state(session_id);
        state.metrics_collector = Some(collector.clone());
        let mut config = canonical_usage_pipeline_config();
        config.metrics_collector = Some(collector);

        super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            tools,
            &tokio_util::sync::CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .expect("second billed attempt completes the same round");
        drop(tx);
        drain(&mut rx).await;

        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "one completed attempt fails in post-LLM handling and exactly one retry is billed"
        );
        let expected = MetricsTokenUsage {
            prompt_tokens: 30,
            completion_tokens: 8,
            total_tokens: 38,
        };
        let detail = wait_for_pipeline_metrics(
            storage.as_ref(),
            session_id,
            MetricsRoundStatus::Success,
            expected,
        )
        .await;
        assert_eq!(detail.rounds.len(), 1, "both attempts belong to one round");
        assert_eq!(detail.rounds[0].token_usage, expected);
        assert_eq!(detail.session.total_token_usage, expected);
        let exposure = storage
            .prompt_memory_exposure(&detail.rounds[0].round_id)
            .await
            .expect("query retry exposure")
            .expect("both successful bootstraps share one first-wins observation");
        assert_eq!(
            exposure.recall_outcome,
            bamboo_metrics::types::PromptMemoryRecallOutcome::Disabled
        );
        assert_eq!(exposure.all_compact_exposed_count, 0);
        assert_eq!(state.runtime_state.round.total_prompt_tokens, 30);
        assert_eq!(state.runtime_state.round.total_completion_tokens, 8);
    }

    async fn assert_cancelled_backoff_preserves_billed_usage(goal_recovery: bool) {
        let session_id = if goal_recovery {
            "goal-backoff-billed"
        } else {
            "retry-backoff-billed"
        };
        let (directory, collector, metrics) = create_pipeline_metrics().await;
        crate::runtime::runner::metrics_lifecycle::record_session_started(
            Some(&collector),
            session_id,
            "model",
            chrono::Utc::now(),
            1,
        );
        let storage: Arc<dyn Storage> = Arc::new(
            bamboo_storage::SessionStoreV2::new(directory.path().join("sessions"))
                .await
                .unwrap(),
        );
        let persistence: Arc<dyn bamboo_domain::RuntimeSessionPersistence> =
            Arc::new(bamboo_storage::LockedSessionStore::new(storage.clone()));
        let mut session = Session::new(session_id, "model");
        session.add_message(Message::user("retain billed retries when stopped"));
        session
            .metadata
            .insert(super::TEST_POST_LLM_RETRY_FAILURES_KEY.into(), "1".into());
        storage.save_session(&session).await.unwrap();
        let failed = Arc::new(tokio::sync::Notify::new());
        let provider = Arc::new(BilledThenTimeoutProvider {
            first: BilledRetryProvider {
                calls: std::sync::atomic::AtomicUsize::new(0),
            },
            calls: std::sync::atomic::AtomicUsize::new(0),
            failed: failed.clone(),
            silent_stream: goal_recovery,
        });
        let cancel = tokio_util::sync::CancellationToken::new();
        let trigger = cancel.clone();
        let watched_storage = storage.clone();
        let stopper = tokio::spawn(async move {
            if goal_recovery {
                // Cancellation occurs only after the durable recovery reservation,
                // so this exercises the extra retry wait rather than a live stream.
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        if watched_storage
                            .load_session(session_id)
                            .await
                            .unwrap()
                            .is_some_and(|saved| saved.metadata.contains_key("goal.recovery"))
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("goal recovery reservation persisted");
            } else {
                failed.notified().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            trigger.cancel();
        });
        let mut config = canonical_usage_pipeline_config();
        config.persistence = Some(persistence.clone());
        config.metrics_collector = Some(collector.clone());
        if goal_recovery {
            config.stream_timeout.transport_idle_timeout_secs = 1;
            config.gold_config = Some(crate::runtime::config::GoldConfig {
                enabled: true,
                auto_continue_enabled: true,
                goal: Some("finish".into()),
                recovery: crate::runtime::goal_recovery::GoalRecoveryPolicy {
                    max_attempts: 1,
                    max_elapsed_seconds: 120,
                },
                ..Default::default()
            });
        }
        let mut state = e2e_loop_state(session_id);
        state.metrics_collector = Some(collector);
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let result = super::run_pipeline(
            &mut session,
            &tx,
            provider.clone(),
            Arc::new(AlwaysOkExecutor),
            &cancel,
            &mut config,
            &mut state,
        )
        .await;
        stopper.await.unwrap();
        assert!(matches!(result, Err(AgentError::Cancelled)));
        assert_eq!(
            provider.calls.load(Ordering::SeqCst),
            if goal_recovery { 3 } else { 2 }
        );
        assert_eq!(state.runtime_state.round.total_prompt_tokens, 10);
        assert_eq!(state.runtime_state.round.total_completion_tokens, 3);
        assert_eq!(state.runtime_state.round.total_tool_calls, 1);
        // The outer hooks error path writes the live state before checkpointing.
        // It must not overwrite the recovery checkpoint with pre-attempt totals.
        state_bridge::write_runtime_state(&mut session, &state.runtime_state);
        persistence
            .checkpoint_runtime_session(&mut session)
            .await
            .unwrap();
        let saved = storage.load_session(session_id).await.unwrap().unwrap();
        let round = saved.agent_runtime_state.unwrap().round;
        assert_eq!(round.total_prompt_tokens, 10);
        assert_eq!(round.total_completion_tokens, 3);
        assert_eq!(round.total_tool_calls, 1);
        drop(tx);
        drain(&mut rx).await;
        let expected = MetricsTokenUsage {
            prompt_tokens: 10,
            completion_tokens: 3,
            total_tokens: 13,
        };
        let detail = wait_for_pipeline_metrics(
            metrics.as_ref(),
            session_id,
            MetricsRoundStatus::Cancelled,
            expected,
        )
        .await;
        assert_eq!(detail.rounds.len(), 1);
    }

    #[tokio::test]
    async fn cancelled_ordinary_backoff_preserves_billed_usage() {
        assert_cancelled_backoff_preserves_billed_usage(false).await;
    }

    #[tokio::test]
    async fn cancelled_goal_recovery_backoff_preserves_billed_usage() {
        assert_cancelled_backoff_preserves_billed_usage(true).await;
    }

    #[tokio::test]
    async fn pipeline_terminal_validation_retains_billed_usage_in_runtime_and_metrics() {
        let session_id = "canonical-terminal";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        crate::runtime::runner::metrics_lifecycle::record_session_started(
            Some(&collector),
            session_id,
            "model",
            chrono::Utc::now(),
            1,
        );

        let mut session = Session::new(session_id, "model");
        session.add_message(Message::user("returning no answer is terminal"));
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let llm: Arc<dyn LLMProvider> = Arc::new(CanonicalUsageProvider {
            prompt_tokens: 31,
            completion_tokens: 7,
            content: None,
        });
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut state = e2e_loop_state(session_id);
        state.metrics_collector = Some(collector);

        let error = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &tokio_util::sync::CancellationToken::new(),
            &mut canonical_usage_pipeline_config(),
            &mut state,
        )
        .await
        .expect_err("empty assistant response is terminal");
        assert!(matches!(error, AgentError::EmptyAssistantResponse { .. }));
        drop(tx);
        drain(&mut rx).await;

        let expected = MetricsTokenUsage {
            prompt_tokens: 31,
            completion_tokens: 7,
            total_tokens: 38,
        };
        let detail = wait_for_pipeline_metrics(
            storage.as_ref(),
            session_id,
            MetricsRoundStatus::Error,
            expected,
        )
        .await;
        assert_eq!(detail.rounds.len(), 1);
        assert_eq!(detail.rounds[0].token_usage, expected);
        assert_eq!(detail.session.total_token_usage, expected);
        assert_eq!(state.runtime_state.round.total_prompt_tokens, 31);
        assert_eq!(state.runtime_state.round.total_completion_tokens, 7);
        let persisted_runtime = session
            .agent_runtime_state
            .as_ref()
            .expect("terminal runtime state mirrored to session");
        assert_eq!(persisted_runtime.round.total_prompt_tokens, 31);
        assert_eq!(persisted_runtime.round.total_completion_tokens, 7);
    }

    pub(super) fn mock_messages_completion(
        block: serde_json::Value,
        delta: serde_json::Value,
        finish_reason: &str,
        output_tokens: Option<u64>,
    ) -> wiremock::ResponseTemplate {
        use serde_json::json;

        let usage =
            output_tokens.map_or_else(|| json!({}), |output| json!({"output_tokens":output}));
        mock_completion_sse(&[
            json!({"type":"message_start","message":{"usage":{
                "input_tokens":31,"cache_creation_input_tokens":0,"cache_read_input_tokens":0
            }}}),
            json!({"type":"content_block_start","index":0,"content_block":block}),
            json!({"type":"content_block_delta","index":0,"delta":delta}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":finish_reason},
                   "usage":usage}),
            json!({"type":"message_stop"}),
        ])
    }

    pub(super) fn mock_completion_sse(events: &[serde_json::Value]) -> wiremock::ResponseTemplate {
        let sse = events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>();
        wiremock::ResponseTemplate::new(200)
            .insert_header("content-type", "text/event-stream")
            .set_body_string(sse)
    }

    #[tokio::test]
    async fn retired_bash_recovers_on_next_model_request() {
        use bamboo_agent_core::tools::{Tool, ToolCtx, ToolError, ToolOutcome, ToolResult};
        use serde_json::{json, Value};
        use wiremock::matchers::{body_string_contains, method};
        use wiremock::{Mock, MockServer};

        struct DelegateProbe;

        #[async_trait::async_trait]
        impl Tool for DelegateProbe {
            fn name(&self) -> &str {
                "SubAgent"
            }

            fn description(&self) -> &str {
                "Delegate work to an authorized worker."
            }

            fn parameters_schema(&self) -> Value {
                json!({"type":"object","properties":{"action":{"type":"string"}}})
            }

            async fn invoke(&self, _args: Value, _ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
                Ok(ToolOutcome::Completed(ToolResult::text(true, "delegated")))
            }
        }

        let tool_response = |id: &str, name: &str, arguments: Value| {
            mock_messages_completion(
                json!({"type":"tool_use","id":id,"name":name,"input":{}}),
                json!({"type":"input_json_delta","partial_json":arguments.to_string()}),
                "tool_use",
                Some(6),
            )
        };
        let finished = mock_messages_completion(
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":"Recovery complete."}),
            "end_turn",
            Some(3),
        );
        let retired = "Tool 'Bash' has been retired.";
        for scenario in ["standard", "ultra", "disabled", "plan", "supervisor"] {
            let direct = matches!(scenario, "standard" | "ultra");
            let recovery_tool = match scenario {
                "standard" | "ultra" => {
                    Some(("exec_command", json!({"cmd":"echo recovered-shell"})))
                }
                "disabled" => Some(("SubAgent", json!({"action":"create"}))),
                _ => None,
            };
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(tool_response(
                    "toolu_retired",
                    "Bash",
                    json!({"command":"echo retired-call-must-not-run"}),
                ))
                .with_priority(3)
                .expect(1)
                .mount(&server)
                .await;
            let response = recovery_tool
                .as_ref()
                .map(|(name, args)| tool_response("toolu_recovery", name, args.clone()))
                .unwrap_or_else(|| finished.clone());
            Mock::given(method("POST"))
                .and(body_string_contains(retired))
                .and(body_string_contains(match scenario {
                    "standard" | "ultra" => "call `exec_command` with the command in `cmd`",
                    "plan" => "This session is in read-only Plan mode",
                    _ => "Delegate it to an authorized execution session",
                }))
                .respond_with(response)
                .with_priority(2)
                .expect(1)
                .mount(&server)
                .await;
            if let Some((name, _)) = &recovery_tool {
                let output = if *name == "exec_command" {
                    "recovered-shell"
                } else {
                    "delegated"
                };
                Mock::given(method("POST"))
                    .and(body_string_contains(retired))
                    .and(body_string_contains(output))
                    .respond_with(finished.clone())
                    .with_priority(1)
                    .expect(1)
                    .mount(&server)
                    .await;
            }

            let llm = bamboo_llm::AnthropicProvider::new("fixture")
                .with_max_tokens(8_000)
                .with_base_url(server.uri())
                .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
            let tools = bamboo_tools::BuiltinToolExecutor::new();
            tools.registry().register(DelegateProbe).unwrap();
            let directory = tempfile::tempdir().unwrap();
            let mut config = canonical_usage_pipeline_config();
            config.app_data_dir = Some(directory.path().into());
            config.run_budget.max_rounds = Some(3);
            if scenario == "disabled" {
                config.disabled_tools.insert("exec_command".into());
            } else if scenario == "plan" {
                config.permission_mode = Some(bamboo_config::PermissionMode::Plan);
            }
            let mut session = if scenario == "supervisor" {
                let mut supervisor =
                    Session::new(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID, "model");
                supervisor.authority_identity =
                    bamboo_domain::SessionAuthorityIdentity::Supervisor {
                        incarnation_id: uuid::Uuid::new_v4(),
                    };
                assert!(supervisor.supervisor_incarnation_id().is_some());
                supervisor
            } else {
                Session::new(&format!("retired-shell-{scenario}"), "model")
            };
            if direct {
                bamboo_agent_core::workspace_state::publish_resolved_workspace(
                    &session.id,
                    directory.path().to_path_buf(),
                );
            }
            session
                .set_root_orchestration_only(scenario == "ultra")
                .unwrap();
            session.add_message(Message::user("Follow the available recovery path."));
            let mut state = e2e_loop_state(&session.id);
            let (tx, mut rx) = tokio::sync::mpsc::channel(128);
            let complete = super::run_pipeline(
                &mut session,
                &tx,
                Arc::new(llm),
                Arc::new(tools),
                &CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await
            .unwrap_or_else(|error| panic!("{scenario}: {error}"));
            assert!(complete, "{scenario}");

            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests.len(),
                2 + usize::from(recovery_tool.is_some()),
                "{scenario}"
            );
            let next: Value = requests[1].body_json().unwrap();
            let tool_result = next["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .find(|block| block["tool_use_id"] == "toolu_retired")
                .expect("model receives the retired tool result");
            assert_eq!(tool_result["type"], "tool_result");
            assert!(tool_result["content"].to_string().contains(retired));
            assert_eq!(
                tool_result["content"].to_string().contains("exec_command"),
                direct
            );
            let rejected = session
                .messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some("toolu_retired"))
                .expect("rejection is recorded against the original call");
            assert_eq!(rejected.tool_success, Some(false));
            for request in requests {
                let body: Value = request.body_json().unwrap();
                let definitions = body["tools"].as_array().unwrap();
                assert!(
                    definitions.iter().all(|tool| tool["name"] != "Bash"),
                    "{scenario}"
                );
            }
            let events = std::iter::from_fn(|| rx.try_recv().ok()).collect::<Vec<_>>();
            assert!(events.iter().any(|event| {
                matches!(event, AgentEvent::ToolError { tool_call_id, error }
                    if tool_call_id == "toolu_retired" && error.contains(retired))
            }));
            let started = events
                .iter()
                .filter_map(|event| match event {
                    AgentEvent::ToolStart { tool_name, .. } => Some(tool_name.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                started,
                recovery_tool
                    .iter()
                    .map(|(name, _)| *name)
                    .collect::<Vec<_>>(),
                "{scenario}",
            );
            if recovery_tool.is_some() {
                let result = session
                    .messages
                    .iter()
                    .find(|message| message.tool_call_id.as_deref() == Some("toolu_recovery"))
                    .expect("recovery tool completes");
                assert_eq!(
                    result.tool_success,
                    Some(true),
                    "{scenario}: {}",
                    result.content
                );
                assert!(result.content.contains(if direct {
                    "recovered-shell"
                } else {
                    "delegated"
                }));
            }
        }
    }

    #[derive(Default)]
    pub(super) struct OutputLimitExecutor(AtomicUsize);

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for OutputLimitExecutor {
        async fn execute(
            &self,
            _call: &bamboo_agent_core::tools::ToolCall,
        ) -> Result<bamboo_agent_core::tools::ToolResult, bamboo_agent_core::tools::ToolError>
        {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(bamboo_agent_core::tools::ToolError::Execution(
                "unexpected dispatch".into(),
            ))
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            vec![bamboo_agent_core::tools::ToolSchema {
                schema_type: "function".into(),
                function: bamboo_domain::FunctionSchema {
                    name: "fixture_tool".into(),
                    description: "Tool for the output limit fixture".into(),
                    parameters: serde_json::json!({"type":"object"}),
                },
            }]
        }
    }

    #[tokio::test]
    async fn pipeline_output_token_limit_recovers_reasoning_and_blocks_truncated_tools() {
        use bamboo_domain::ReasoningEffort;
        use bamboo_llm::provider::OUTPUT_LIMIT_CONVERGENCE_HINT;
        use serde_json::{json, Value};
        use wiremock::matchers::{body_partial_json, body_string_contains, method, path};
        use wiremock::{Mock, MockServer};

        let reasoning_progress = "The reasoning reaches its limit.";
        let make_thinking = |usage| {
            mock_messages_completion(
                json!({"type":"thinking","thinking":"","signature":""}),
                json!({"type":"thinking_delta","thinking":reasoning_progress}),
                "max_tokens",
                usage,
            )
        };
        let thinking = make_thinking(Some(7));
        let unreported_thinking = make_thinking(None);
        let truncated_tool = mock_messages_completion(
            json!({"type":"tool_use","id":"call_partial","name":"fixture_tool","input":{}}),
            json!({"type":"input_json_delta","partial_json":"{"}),
            "max_tokens",
            Some(7),
        );
        let answer = mock_messages_completion(
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":"The recovered answer."}),
            "end_turn",
            Some(3),
        );

        for (scenario, first, retry, succeeds) in [
            ("recovery", &thinking, Some(&answer), true),
            ("provider-default-effort", &thinking, Some(&answer), true),
            ("repeated-limit", &thinking, Some(&thinking), false),
            ("truncated-tool", &truncated_tool, None, false),
            ("run-budget", &thinking, None, false),
            ("missing-output-usage", &unreported_thinking, None, false),
            ("unset-effort", &thinking, Some(&answer), true),
            ("pinned-effort", &thinking, Some(&answer), true),
        ] {
            let preserve_effort = matches!(scenario, "unset-effort" | "pinned-effort");
            let server = MockServer::start().await;
            let mut first_request = Mock::given(method("POST")).and(path("/messages"));
            if scenario != "unset-effort" {
                first_request =
                    first_request.and(body_partial_json(json!({"output_config":{"effort":"max"}})));
            }
            first_request
                .respond_with(first.clone())
                .with_priority(2)
                .expect(1)
                .mount(&server)
                .await;
            if let Some(retry) = retry {
                let request = Mock::given(method("POST")).and(path("/messages"));
                let request = if preserve_effort {
                    request.and(body_string_contains(OUTPUT_LIMIT_CONVERGENCE_HINT))
                } else {
                    request.and(body_partial_json(json!({"output_config":{"effort":"low"}})))
                };
                request
                    .respond_with(retry.clone())
                    .with_priority(1)
                    .expect(if scenario == "repeated-limit" { 2 } else { 1 })
                    .mount(&server)
                    .await;
            }
            let overrides = (scenario == "pinned-effort").then(|| {
                serde_json::from_value(json!({"common":{"body_patch":[{
                    "op":"set","path":"/output_config/effort","value":"max"
                }]}}))
                .unwrap()
            });
            let llm = bamboo_llm::AnthropicProvider::new("test-key")
                .with_base_url(server.uri())
                .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
                .with_reasoning_effort(
                    (scenario == "provider-default-effort").then_some(ReasoningEffort::Max),
                )
                .with_request_overrides(overrides);
            let tools = Arc::new(OutputLimitExecutor::default());
            let dir = tempfile::tempdir().unwrap();
            let mut config = canonical_usage_pipeline_config();
            config.app_data_dir = Some(dir.path().into());
            config.reasoning_effort =
                (!matches!(scenario, "unset-effort" | "provider-default-effort"))
                    .then_some(ReasoningEffort::Max);
            config.token_budget = Some(bamboo_compression::TokenBudget::with_safety_margin(
                32_000,
                256,
                Default::default(),
                0,
            ));
            if matches!(scenario, "run-budget" | "missing-output-usage") {
                config.run_budget.max_total_tokens = Some(38);
            }
            // Keep this fixture on the bounded single-round retry path.
            config.run_budget.max_rounds = Some(1);
            let mut session = Session::new(scenario, "model");
            session.add_message(Message::user("Answer the original request."));
            let mut state = e2e_loop_state(scenario);
            let (tx, mut rx) = tokio::sync::mpsc::channel(128);
            let result = super::run_pipeline(
                &mut session,
                &tx,
                Arc::new(llm),
                tools.clone(),
                &CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await;

            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests.len(),
                1 + usize::from(retry.is_some()) + usize::from(scenario == "repeated-limit"),
                "{scenario}"
            );
            let first: Value = requests[0].body_json().unwrap();
            if scenario == "unset-effort" {
                assert!(first.get("thinking").is_none());
                assert!(first.pointer("/output_config/effort").is_none());
            }
            if retry.is_some() {
                let second: Value = requests[1].body_json().unwrap();
                if preserve_effort {
                    assert!(second["messages"]
                        .to_string()
                        .contains(OUTPUT_LIMIT_CONVERGENCE_HINT));
                    assert_eq!(second.get("thinking"), first.get("thinking"));
                    assert_eq!(second.get("output_config"), first.get("output_config"));
                } else {
                    let mut expected = first.clone();
                    expected["output_config"]["effort"] = json!("low");
                    assert_eq!(second, expected);
                }
            }
            if scenario == "repeated-limit" {
                assert!(String::from_utf8_lossy(&requests[2].body)
                    .contains(OUTPUT_LIMIT_CONVERGENCE_HINT));
            }
            assert_eq!(tools.0.load(Ordering::SeqCst), 0);
            let mut answer_tokens = String::new();
            let mut saw_reasoning_progress = false;
            while let Ok(event) = rx.try_recv() {
                match event {
                    AgentEvent::Token { content } => answer_tokens.push_str(&content),
                    AgentEvent::ReasoningToken { content } => {
                        saw_reasoning_progress |= content.contains(reasoning_progress);
                    }
                    AgentEvent::ToolStart { .. } => panic!("unexpected tool start in {scenario}"),
                    _ => {}
                }
            }
            assert_eq!(saw_reasoning_progress, scenario != "truncated-tool");
            if succeeds {
                assert!(result.unwrap(), "{scenario}");
                let last = session.messages.last().unwrap();
                assert_eq!(last.content, "The recovered answer.");
                assert_eq!(answer_tokens, last.content);
                assert!(last.reasoning.is_none());
            } else {
                assert!(
                    matches!(
                        result,
                        Err(AgentError::OutputTokenLimit {
                            finish_reason: "max_tokens",
                            ..
                        })
                    ),
                    "{scenario}: {result:?}"
                );
                assert_eq!(
                    session.messages.last().unwrap().content,
                    "Answer the original request."
                );
                assert!(answer_tokens.is_empty());
            }
            let round = &state.runtime_state.round;
            assert_eq!(round.total_prompt_tokens, 31 * requests.len() as u64);
            assert_eq!(
                round.total_completion_tokens,
                if succeeds {
                    10
                } else if scenario == "repeated-limit" {
                    21
                } else if retry.is_some() {
                    14
                } else if scenario == "missing-output-usage" {
                    first["max_tokens"].as_u64().unwrap()
                } else {
                    7
                },
            );
        }
    }

    #[tokio::test]
    async fn pipeline_output_token_limit_converges_after_wire_truncation() {
        use bamboo_domain::ReasoningEffort;
        use bamboo_llm::provider::OUTPUT_LIMIT_CONVERGENCE_HINT;
        use serde_json::{json, Value};
        use wiremock::matchers::{body_partial_json, body_string_contains, method, path};
        use wiremock::{Mock, MockServer};

        let exhausted = mock_messages_completion(
            json!({"type":"thinking","thinking":"","signature":""}),
            json!({"type":"thinking_delta","thinking":"Incomplete reasoning."}),
            "max_tokens",
            Some(16_384),
        );
        let answer = mock_messages_completion(
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":"A small next step."}),
            "end_turn",
            Some(3),
        );

        for (scenario, starts_low, pinned, run_limit) in [
            ("reported-wire", false, false, None),
            ("configured-low", true, false, None),
            ("patched-low", true, true, None),
            ("final-limit", true, false, None),
            ("run-budget", false, false, Some(40_000)),
        ] {
            let server = MockServer::start().await;
            let request = || Mock::given(method("POST")).and(path("/messages"));
            if !starts_low {
                request()
                    .and(body_partial_json(
                        json!({"output_config":{"effort":"medium"}}),
                    ))
                    .respond_with(exhausted.clone())
                    .expect(1)
                    .mount(&server)
                    .await;
            }
            request()
                .and(body_partial_json(json!({"output_config":{"effort":"low"}})))
                .respond_with(exhausted.clone())
                .with_priority(2)
                .expect(1)
                .mount(&server)
                .await;
            let sends_final = scenario != "run-budget";
            let final_hits_limit = scenario == "final-limit";
            if sends_final {
                request()
                    .and(body_string_contains(OUTPUT_LIMIT_CONVERGENCE_HINT))
                    .respond_with(if final_hits_limit {
                        exhausted.clone()
                    } else {
                        answer.clone()
                    })
                    .with_priority(1)
                    .expect(1)
                    .mount(&server)
                    .await;
            }

            let mut patches = vec![json!({"op":"set","path":"/max_tokens","value":16_384})];
            if pinned {
                patches.push(json!({"op":"set","path":"/output_config/effort","value":"low"}));
            }
            let overrides =
                serde_json::from_value(json!({"common":{"body_patch":patches}})).unwrap();
            let llm = bamboo_llm::AnthropicProvider::new("test-key")
                .with_base_url(server.uri())
                .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
                .with_thinking_replay_always(true)
                .with_request_overrides(Some(overrides));
            let tools = Arc::new(OutputLimitExecutor::default());
            let dir = tempfile::tempdir().unwrap();
            let mut config = canonical_usage_pipeline_config();
            config.app_data_dir = Some(dir.path().into());
            config.reasoning_effort = Some(if starts_low && !pinned {
                ReasoningEffort::Low
            } else {
                ReasoningEffort::Medium
            });
            config.token_budget = Some(bamboo_compression::TokenBudget::with_safety_margin(
                65_536,
                16_384,
                Default::default(),
                0,
            ));
            config.run_budget.max_total_tokens = run_limit;
            config.run_budget.max_rounds = Some(1);
            let mut session = Session::new(scenario, "model");
            session.add_message(Message::user("Answer the original request."));
            session.add_message(
                Message::assistant_with_reasoning(
                    "",
                    Some(vec![bamboo_domain::ToolCall {
                        id: "call_prior".into(),
                        tool_type: "function".into(),
                        function: bamboo_domain::FunctionCall {
                            name: "fixture_tool".into(),
                            arguments: "{}".into(),
                        },
                    }]),
                    Some("Earlier accepted reasoning.".into()),
                )
                .with_reasoning_signature(Some("prior_signature".into())),
            );
            session.add_message(Message::tool_result("call_prior", "Confirmed result."));
            let prior_messages = session.messages.len();
            let mut state = e2e_loop_state(scenario);
            let (tx, _rx) = tokio::sync::mpsc::channel(128);
            let result = super::run_pipeline(
                &mut session,
                &tx,
                Arc::new(llm),
                tools.clone(),
                &CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await;
            assert_eq!(tools.0.load(Ordering::SeqCst), 0, "{scenario}");
            let requests = server.received_requests().await.unwrap();
            let failed_requests = if starts_low { 1 } else { 2 };
            assert_eq!(
                requests.len(),
                failed_requests + usize::from(sends_final),
                "{scenario}: {result:?}"
            );
            let bodies: Vec<Value> = requests
                .iter()
                .map(|request| request.body_json().unwrap())
                .collect();
            if !starts_low {
                let mut expected = bodies[0].clone();
                expected["output_config"]["effort"] = json!("low");
                assert_eq!(bodies[1], expected, "{scenario}");
            }
            for body in &bodies {
                assert_eq!(body["max_tokens"], 16_384);
                assert_eq!(body["thinking"], json!({"type":"adaptive"}));
            }
            if sends_final {
                let last_body = bodies.last().unwrap();
                assert_eq!(last_body["output_config"]["effort"], "low");
                let messages = last_body["messages"].to_string();
                assert!(messages.contains("Answer the original request."));
                assert!(messages.contains("Earlier accepted reasoning."));
                assert!(messages.contains("prior_signature"));
                assert!(messages.contains("Confirmed result."));
                assert!(messages.contains(OUTPUT_LIMIT_CONVERGENCE_HINT));
                assert!(!messages.contains("Incomplete reasoning."));
            }
            if sends_final && !final_hits_limit {
                assert!(result.unwrap(), "{scenario}");
                assert_eq!(session.messages.len(), prior_messages + 1);
                assert_eq!(
                    session.messages[prior_messages].content,
                    "A small next step."
                );
                assert!(session.messages[prior_messages].reasoning.is_none());
            } else {
                assert!(
                    matches!(
                        result,
                        Err(AgentError::OutputTokenLimit {
                            finish_reason: "max_tokens",
                            reasoning_only: true,
                            ..
                        })
                    ),
                    "{scenario}: {result:?}"
                );
                assert_eq!(session.messages.len(), prior_messages);
            }
            let round = &state.runtime_state.round;
            assert_eq!(round.total_prompt_tokens, 31 * requests.len() as u64);
            assert_eq!(
                round.total_completion_tokens,
                16_384 * (failed_requests as u64 + u64::from(final_hits_limit))
                    + if sends_final && !final_hits_limit {
                        3
                    } else {
                        0
                    }
            );
        }
    }

    #[tokio::test]
    async fn pipeline_responses_incomplete_accounts_usage_and_never_dispatches_truncated_tools() {
        use bamboo_domain::ReasoningEffort;
        use serde_json::json;
        use wiremock::matchers::{body_partial_json, method, path};
        use wiremock::{Mock, MockServer};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .and(body_partial_json(json!({"reasoning":{"effort":"low"}})))
            .respond_with(mock_completion_sse(&[
                json!({"type":"response.output_text.delta","item_id":"msg_partial","delta":"Partial answer"}),
                json!({"type":"response.incomplete",
                    "response":{"id":"resp_limited","status":"incomplete",
                        "incomplete_details":{"reason":"max_output_tokens"},
                        "output":[{"id":"fc_partial","type":"function_call","call_id":"call_partial",
                            "name":"fixture_tool","arguments":"{"}],
                        "usage":{"input_tokens":29,"output_tokens":11,
                                 "output_tokens_details":{"reasoning_tokens":10}}}}),
            ]))
            .expect(1)
            .mount(&server)
            .await;
        let llm = bamboo_llm::OpenAIProvider::new("test-key")
            .with_base_url(server.uri())
            .with_responses_only_models(vec!["model".into()])
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
        let tools = Arc::new(OutputLimitExecutor::default());
        let dir = tempfile::tempdir().unwrap();
        let mut config = canonical_usage_pipeline_config();
        config.app_data_dir = Some(dir.path().into());
        // At low effort the truncated call has no lower-effort retry.
        config.reasoning_effort = Some(ReasoningEffort::Low);
        let mut session = Session::new("responses-truncated", "model");
        session.add_message(Message::user("Answer the original request."));
        session
            .metadata
            .insert("responses.previous_response_id".into(), "resp_prior".into());
        let mut state = e2e_loop_state(&session.id);
        let (tx, mut rx) = tokio::sync::mpsc::channel(128);
        let result = super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(llm),
            tools.clone(),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await;
        assert!(
            matches!(
                result,
                Err(AgentError::OutputTokenLimit {
                    finish_reason: "max_output_tokens",
                    response_id: Some(ref id),
                    reasoning_only: false,
                }) if id == "resp_limited"
            ),
            "{result:?}"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        assert_eq!(tools.0.load(Ordering::SeqCst), 0);
        assert_eq!(
            session.messages.last().unwrap().content,
            "Answer the original request."
        );
        assert_eq!(
            session.metadata["responses.previous_response_id"],
            "resp_prior"
        );
        let (mut visible, mut discarded) = (None, None);
        while let Ok(event) = rx.try_recv() {
            match event {
                AgentEvent::VisibleMessageStart { message_id, .. } => visible = Some(message_id),
                AgentEvent::VisibleMessageDiscard { message_id } => discarded = Some(message_id),
                AgentEvent::ToolStart { .. } => panic!("truncated Responses tool started"),
                _ => {}
            }
        }
        assert!(visible.is_some());
        assert_eq!(discarded, visible);
        assert_eq!(state.runtime_state.round.total_prompt_tokens, 29);
        assert_eq!(state.runtime_state.round.total_completion_tokens, 11);
    }

    #[tokio::test]
    async fn pipeline_post_llm_hook_abort_retains_usage_in_terminal_metrics_and_runtime() {
        let session_id = "canonical-post-llm-abort";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        crate::runtime::runner::metrics_lifecycle::record_session_started(
            Some(&collector),
            session_id,
            "model",
            chrono::Utc::now(),
            1,
        );

        let mut session = Session::new(session_id, "model");
        session.add_message(Message::user("abort only after the stream completes"));
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let llm: Arc<dyn LLMProvider> = Arc::new(CanonicalUsageProvider {
            prompt_tokens: 23,
            completion_tokens: 6,
            content: Some("completed provider response"),
        });
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut state = e2e_loop_state(session_id);
        state.metrics_collector = Some(collector);
        let mut config = canonical_usage_pipeline_config();
        let mut hook_runner = crate::runtime::hooks::HookRunner::new();
        hook_runner.register(Arc::new(AbortFinalizeHook));
        config.hook_runner = Arc::new(hook_runner);

        let error = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &tokio_util::sync::CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .expect_err("finalize hook aborts after the completed stream");
        assert!(matches!(error, AgentError::Tool(message) if message.contains("hook aborted")));
        drop(tx);
        drain(&mut rx).await;

        let expected = MetricsTokenUsage {
            prompt_tokens: 23,
            completion_tokens: 6,
            total_tokens: 29,
        };
        let detail = wait_for_pipeline_metrics(
            storage.as_ref(),
            session_id,
            MetricsRoundStatus::Error,
            expected,
        )
        .await;
        assert_eq!(detail.rounds[0].token_usage, expected);
        assert_eq!(detail.session.total_token_usage, expected);
        assert_eq!(state.runtime_state.round.total_prompt_tokens, 23);
        assert_eq!(state.runtime_state.round.total_completion_tokens, 6);
    }

    #[tokio::test]
    async fn pipeline_hook_suspension_keeps_success_usage_without_error_status() {
        let session_id = "canonical-hook-suspend";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        crate::runtime::runner::metrics_lifecycle::record_session_started(
            Some(&collector),
            session_id,
            "model",
            chrono::Utc::now(),
            1,
        );

        let mut session = Session::new(session_id, "model");
        session.add_message(Message::user("pause before finalizing"));
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let llm: Arc<dyn LLMProvider> = Arc::new(CanonicalUsageProvider {
            prompt_tokens: 19,
            completion_tokens: 4,
            content: Some("ready, pending approval"),
        });
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut state = e2e_loop_state(session_id);
        state.metrics_collector = Some(collector);
        let mut config = canonical_usage_pipeline_config();
        let mut hook_runner = crate::runtime::hooks::HookRunner::new();
        hook_runner.register(Arc::new(IntentionalFinalizeSuspendHook));
        config.hook_runner = Arc::new(hook_runner);

        let error = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &tokio_util::sync::CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .expect_err("hook suspension remains a control-flow signal");
        assert!(error.is_hook_suspended());
        drop(tx);
        drain(&mut rx).await;

        let expected = MetricsTokenUsage {
            prompt_tokens: 19,
            completion_tokens: 4,
            total_tokens: 23,
        };
        let detail = wait_for_pipeline_metrics(
            storage.as_ref(),
            session_id,
            MetricsRoundStatus::Success,
            expected,
        )
        .await;
        assert_eq!(detail.rounds[0].token_usage, expected);
        assert_eq!(detail.session.total_token_usage, expected);
        assert_eq!(
            detail.session.status,
            MetricsSessionStatus::Running,
            "the outer finalizer, not terminal-error metrics, owns suspension status"
        );
        assert_eq!(state.runtime_state.round.total_prompt_tokens, 19);
        assert_eq!(state.runtime_state.round.total_completion_tokens, 4);
    }

    #[tokio::test]
    async fn pipeline_failure_before_provider_usage_remains_zero_everywhere() {
        let session_id = "canonical-pre-stream-error";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        crate::runtime::runner::metrics_lifecycle::record_session_started(
            Some(&collector),
            session_id,
            "model",
            chrono::Utc::now(),
            1,
        );

        let mut session = Session::new(session_id, "model");
        session.add_message(Message::user("this request fails before streaming"));
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut state = e2e_loop_state(session_id);
        state.metrics_collector = Some(collector);

        super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(FailBeforeUsageProvider),
            tools,
            &tokio_util::sync::CancellationToken::new(),
            &mut canonical_usage_pipeline_config(),
            &mut state,
        )
        .await
        .expect_err("provider authentication error is terminal");
        drop(tx);
        drain(&mut rx).await;

        let detail = wait_for_pipeline_metrics(
            storage.as_ref(),
            session_id,
            MetricsRoundStatus::Error,
            MetricsTokenUsage::default(),
        )
        .await;
        assert_eq!(detail.rounds[0].token_usage, MetricsTokenUsage::default());
        assert_eq!(
            detail.session.total_token_usage,
            MetricsTokenUsage::default()
        );
        assert_eq!(state.runtime_state.round.total_prompt_tokens, 0);
        assert_eq!(state.runtime_state.round.total_completion_tokens, 0);
    }

    #[tokio::test]
    async fn run_budget_token_limit_stops_run_gracefully() {
        use crate::runtime::config::PromptMemoryFlags;

        // 15 actual tokens/round (10 prompt + 5 completion); limit=20 trips
        // partway through round 2 (round1 total=15 < 20; round2 total=30 >= 20).
        let mut session = Session::new("session-token-budget", "model");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider = Arc::new(UsageProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
            prompt_tokens_per_round: 10,
            completion_tokens_per_round: 5,
            subagent_calls: false,
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = AgentLoopConfig {
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_total_tokens: Some(20),
                max_tool_calls: None,
                max_subagents: None,
                max_rounds: Some(50),
            },
            ..AgentLoopConfig::default()
        };
        let mut state = e2e_loop_state("session-token-budget");
        let cancel = tokio_util::sync::CancellationToken::new();

        let sent_complete = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("pipeline runs to completion");

        assert_eq!(
            session
                .metadata
                .get("runtime.completion_reason")
                .map(String::as_str),
            Some("budget_exceeded"),
            "budget trip must be stamped in session metadata"
        );
        assert_eq!(
            session
                .metadata
                .get("runtime.budget_exceeded_kind")
                .map(String::as_str),
            Some("max_total_tokens"),
        );
        assert!(
            session
                .messages
                .iter()
                .any(|m| m.content.contains("max_total_tokens")),
            "a visible budget-exceeded notification message must be appended"
        );
        assert!(
            !sent_complete,
            "budget trip does not send a normal complete"
        );

        // Exactly one extra summary round after the trip (round1, round2-trip,
        // round3-summary), mirroring the max_rounds grace-turn contract.
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 3);

        drop(tx);
        let mut budget_events = Vec::new();
        while let Some(event) = rx.recv().await {
            if let AgentEvent::BudgetExceeded {
                kind,
                limit,
                actual,
                ..
            } = event
            {
                budget_events.push((kind, limit, actual));
            }
        }
        assert_eq!(
            budget_events.len(),
            1,
            "exactly one structured BudgetExceeded event must be emitted"
        );
        let (kind, limit, actual) = &budget_events[0];
        assert_eq!(kind, "max_total_tokens");
        assert_eq!(*limit, 20);
        assert_eq!(*actual, 30, "trips on round 2's cumulative total (15+15)");
    }

    #[tokio::test]
    async fn run_budget_tool_call_limit_stops_run_gracefully() {
        use crate::runtime::config::PromptMemoryFlags;

        let mut session = Session::new("session-tool-call-budget", "model");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider = Arc::new(UsageProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
            prompt_tokens_per_round: 0,
            completion_tokens_per_round: 0,
            subagent_calls: false,
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = AgentLoopConfig {
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_total_tokens: None,
                max_tool_calls: Some(2),
                max_subagents: None,
                max_rounds: Some(50),
            },
            ..AgentLoopConfig::default()
        };
        let mut state = e2e_loop_state("session-tool-call-budget");
        let cancel = tokio_util::sync::CancellationToken::new();

        let _ = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("pipeline runs to completion");

        assert_eq!(
            session
                .metadata
                .get("runtime.budget_exceeded_kind")
                .map(String::as_str),
            Some("max_tool_calls"),
        );
        // One tool call per round: round1 total=1 (<2, continue), round2
        // total=2 (>=2, trip+grace), round3 (unconditional stop) = 3 calls.
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        drop(tx);
        drain(&mut rx).await;
    }

    #[tokio::test]
    async fn run_budget_subagent_limit_counts_only_create_calls() {
        use crate::runtime::config::PromptMemoryFlags;

        let mut session = Session::new("session-subagent-budget", "model");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider = Arc::new(UsageProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
            prompt_tokens_per_round: 0,
            completion_tokens_per_round: 0,
            subagent_calls: true,
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = AgentLoopConfig {
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_total_tokens: None,
                max_tool_calls: None,
                max_subagents: Some(1),
                max_rounds: Some(50),
            },
            ..AgentLoopConfig::default()
        };
        let mut state = e2e_loop_state("session-subagent-budget");
        let cancel = tokio_util::sync::CancellationToken::new();

        let _ = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("pipeline runs to completion");

        assert_eq!(
            session
                .metadata
                .get("runtime.budget_exceeded_kind")
                .map(String::as_str),
            Some("max_subagents"),
        );
        // One SubAgent create call per round: round1 total=1 (>=1, trip+grace
        // immediately), round2 (unconditional stop) = 2 calls.
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        drop(tx);
        drain(&mut rx).await;
    }

    #[tokio::test]
    async fn run_under_budget_is_unaffected() {
        use crate::runtime::config::PromptMemoryFlags;

        // A generous budget that a short run never approaches must leave
        // completion behavior byte-for-byte identical to the no-budget case
        // (no stamped reason, no injected message, no BudgetExceeded event).
        let mut session = Session::new("session-under-budget", "model");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider = Arc::new(MaxRoundsProvider {
            main_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = AgentLoopConfig {
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_total_tokens: Some(1_000_000),
                max_tool_calls: Some(1_000_000),
                max_subagents: Some(1_000_000),
                max_rounds: Some(2),
            },
            ..AgentLoopConfig::default()
        };
        let mut state = e2e_loop_state("session-under-budget");
        let cancel = tokio_util::sync::CancellationToken::new();

        let _ = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools,
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("pipeline runs to completion");

        assert_eq!(
            session
                .metadata
                .get("runtime.completion_reason")
                .map(String::as_str),
            Some("max_rounds_reached"),
            "an under-budget run still hits its real stop reason (max_rounds here), not budget_exceeded"
        );
        assert!(!session
            .metadata
            .contains_key("runtime.budget_exceeded_kind"));
        drop(tx);
        let mut budget_events = 0;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentEvent::BudgetExceeded { .. }) {
                budget_events += 1;
            }
        }
        assert_eq!(budget_events, 0, "no budget event for an under-budget run");
    }

    async fn drain(rx: &mut tokio::sync::mpsc::Receiver<AgentEvent>) {
        while rx.recv().await.is_some() {}
    }

    /// PR #539 review #1: a round's billed usage must ACCUMULATE across retry
    /// attempts, never be overwritten. Attempt 1 can succeed at the LLM (real,
    /// billed tokens) and then fail retryably in post-LLM handling; attempt 2
    /// calls the LLM again. Both attempts' tokens must count against the
    /// budget — overwriting would fail open (undercount real spend).
    #[test]
    fn round_activity_accumulates_across_retry_attempts_instead_of_overwriting() {
        use crate::runtime::stream::handler::StreamHandlingOutput;

        fn attempt(input: u64, output: u64, tool_calls: Vec<&str>) -> StreamHandlingOutput {
            StreamHandlingOutput {
                response_id: None,
                visible_message: None,
                content: "x".to_string(),
                reasoning_content: String::new(),
                reasoning_signature: None,
                token_count: 0,
                tool_calls: tool_calls
                    .into_iter()
                    .enumerate()
                    .map(|(i, name)| bamboo_agent_core::tools::ToolCall {
                        id: format!("t{i}"),
                        tool_type: "function".to_string(),
                        function: bamboo_agent_core::tools::FunctionCall {
                            name: name.to_string(),
                            arguments: "{}".to_string(),
                        },
                    })
                    .collect(),
                output_tokens: output,
                thinking_tokens: 0,
                cache_creation_input_tokens: 0,
                cache_read_input_tokens: 0,
                provider_usage: None,
                input_tokens: input,
                provider_transcript_items: Vec::new(),
            }
        }

        let mut activity = super::RoundActivity::default();

        // Attempt 1: billed 100 in / 50 out, one Bash + one SubAgent create.
        let attempt_1 = attempt(100, 50, vec!["Bash", "SubAgent"]);
        let attempt_1_usage =
            crate::runtime::runner::round_lifecycle::canonical_attempt_usage(&attempt_1, 999, 999);
        activity.absorb_attempt(&attempt_1, attempt_1_usage);
        assert_eq!(activity.prompt_tokens, 100);
        assert_eq!(activity.completion_tokens, 50);
        assert_eq!(activity.tool_call_count, 2);
        assert_eq!(activity.subagent_spawn_count, 1);

        // Post-LLM handling fails retryably; attempt 2 is billed too. Totals
        // must be the SUM of both attempts, not attempt 2's numbers alone.
        let attempt_2 = attempt(120, 30, vec!["Bash"]);
        let attempt_2_usage =
            crate::runtime::runner::round_lifecycle::canonical_attempt_usage(&attempt_2, 999, 999);
        activity.absorb_attempt(&attempt_2, attempt_2_usage);
        assert_eq!(
            activity.prompt_tokens, 220,
            "attempt 1's billed prompt tokens must not be dropped on retry"
        );
        assert_eq!(activity.completion_tokens, 80);
        assert_eq!(
            activity.token_usage(),
            MetricsTokenUsage {
                prompt_tokens: 220,
                completion_tokens: 80,
                total_tokens: 300,
            },
            "durable usage must contain every billed retry attempt exactly once"
        );
        assert_eq!(activity.tool_call_count, 3);
        assert_eq!(activity.subagent_spawn_count, 1);

        // Saturates rather than wrapping on absurd totals.
        let saturating_attempt = attempt(u64::MAX, u64::MAX, vec![]);
        let saturating_usage = crate::runtime::runner::round_lifecycle::canonical_attempt_usage(
            &saturating_attempt,
            1,
            1,
        );
        activity.absorb_attempt(&saturating_attempt, saturating_usage);
        assert_eq!(
            activity.prompt_tokens,
            bamboo_domain::MAX_DURABLE_TOKEN_COUNT
        );
        assert_eq!(
            activity.completion_tokens,
            bamboo_domain::MAX_DURABLE_TOKEN_COUNT
        );
    }

    #[test]
    fn round_activity_prefers_provider_prompt_total_without_adding_reasoning_twice() {
        use crate::runtime::stream::handler::{ProviderUsageSnapshot, StreamHandlingOutput};

        let mut output = StreamHandlingOutput {
            response_id: None,
            visible_message: None,
            content: "answer".to_string(),
            reasoning_content: "thought".to_string(),
            reasoning_signature: None,
            token_count: 6,
            tool_calls: Vec::new(),
            // Deliberately conflicting legacy flat values prove runtime
            // guardrails consult the authoritative provider snapshot.
            output_tokens: 56,
            thinking_tokens: 78,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 768,
            provider_usage: Some(ProviderUsageSnapshot {
                input_tokens: Some(1000),
                output_tokens: Some(120),
                total_tokens: Some(1120),
                reasoning_tokens: Some(20),
                cache_creation_input_tokens: None,
                cache_read_input_tokens: Some(768),
                cache_write_input_tokens: None,
            }),
            input_tokens: 232,
            provider_transcript_items: Vec::new(),
        };

        let mut activity = super::RoundActivity::default();
        let usage = crate::runtime::runner::round_lifecycle::canonical_attempt_usage(&output, 7, 9);
        activity.absorb_attempt(&output, usage);

        assert_eq!(activity.prompt_tokens, 1000);
        assert_eq!(
            activity.completion_tokens, 120,
            "reasoning is a subset of provider output, not additional output"
        );

        output
            .provider_usage
            .as_mut()
            .expect("provider usage")
            .output_tokens = Some(0);
        let mut zero_activity = super::RoundActivity::default();
        let zero_usage =
            crate::runtime::runner::round_lifecycle::canonical_attempt_usage(&output, 7, 9);
        zero_activity.absorb_attempt(&output, zero_usage);
        assert_eq!(
            zero_activity.completion_tokens, 0,
            "explicit provider zero must beat a nonzero legacy flat value"
        );
    }

    #[test]
    fn canonical_attempt_usage_falls_back_per_component_only_when_unreported() {
        use crate::runtime::stream::handler::{ProviderUsageSnapshot, StreamHandlingOutput};

        let output = StreamHandlingOutput {
            response_id: None,
            visible_message: None,
            content: "answer".to_string(),
            reasoning_content: String::new(),
            reasoning_signature: None,
            token_count: 6,
            tool_calls: Vec::new(),
            output_tokens: 0,
            thinking_tokens: 0,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 0,
            provider_usage: Some(ProviderUsageSnapshot {
                input_tokens: Some(41),
                output_tokens: None,
                total_tokens: Some(999),
                reasoning_tokens: None,
                cache_creation_input_tokens: None,
                cache_read_input_tokens: None,
                cache_write_input_tokens: None,
            }),
            input_tokens: 0,
            provider_transcript_items: Vec::new(),
        };

        assert_eq!(
            crate::runtime::runner::round_lifecycle::canonical_attempt_usage(&output, 3, 5),
            MetricsTokenUsage {
                prompt_tokens: 41,
                completion_tokens: 5,
                total_tokens: 46,
            },
            "reported prompt wins, missing completion estimates, and provider total is not trusted"
        );
    }

    /// PR #539 review #2: `runtime.budget_exceeded_kind` must be cleared at
    /// the start of every run, exactly like `runtime.completion_reason` — a
    /// run that tripped the budget once must not leave stale trip metadata on
    /// the session for later runs that stop for unrelated reasons.
    #[tokio::test]
    async fn budget_exceeded_kind_metadata_is_cleared_on_the_next_run() {
        use crate::runtime::config::PromptMemoryFlags;

        let flags = PromptMemoryFlags {
            project_prompt_injection: false,
            relevant_recall: false,
            relevant_recall_rerank: false,
            project_first_dream: false,
            ledger_agenda: false,
        };

        // Run 1: trips the tool-call budget immediately.
        let mut session = Session::new("session-budget-metadata-hygiene", "model");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider = Arc::new(UsageProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
            prompt_tokens_per_round: 0,
            completion_tokens_per_round: 0,
            subagent_calls: false,
        });
        let llm: Arc<dyn LLMProvider> = provider.clone();
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut tripping_config = AgentLoopConfig {
            prompt_memory_flags: flags,
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_total_tokens: None,
                max_tool_calls: Some(1),
                max_subagents: None,
                max_rounds: Some(50),
            },
            ..AgentLoopConfig::default()
        };
        let mut state = e2e_loop_state("session-budget-metadata-hygiene");
        let cancel = tokio_util::sync::CancellationToken::new();
        let _ = super::run_pipeline(
            &mut session,
            &tx,
            llm,
            tools.clone(),
            &cancel,
            &mut tripping_config,
            &mut state,
        )
        .await
        .expect("run 1 completes");
        drop(tx);
        drain(&mut rx).await;
        assert_eq!(
            session
                .metadata
                .get("runtime.budget_exceeded_kind")
                .map(String::as_str),
            Some("max_tool_calls"),
            "run 1 must stamp the trip detail"
        );

        // Run 2 on the SAME session, no budget: stops via max_rounds instead.
        // Both budget metadata keys from run 1 must be gone.
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let provider2 = Arc::new(MaxRoundsProvider {
            main_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let llm2: Arc<dyn LLMProvider> = provider2.clone();
        let mut unlimited_config = AgentLoopConfig {
            prompt_memory_flags: flags,
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(2),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        };
        let mut state2 = e2e_loop_state("session-budget-metadata-hygiene");
        let _ = super::run_pipeline(
            &mut session,
            &tx,
            llm2,
            tools,
            &cancel,
            &mut unlimited_config,
            &mut state2,
        )
        .await
        .expect("run 2 completes");
        drop(tx);
        drain(&mut rx).await;

        assert!(
            !session
                .metadata
                .contains_key("runtime.budget_exceeded_kind"),
            "stale budget trip detail must be cleared by the next run"
        );
        assert_eq!(
            session
                .metadata
                .get("runtime.completion_reason")
                .map(String::as_str),
            Some("max_rounds_reached"),
            "run 2's own stop reason replaces run 1's budget_exceeded"
        );
    }

    #[test]
    fn is_child_spawn_call_counts_subagent_creates_only() {
        let call = |name: &str, arguments: &str| bamboo_agent_core::tools::ToolCall {
            id: "id".to_string(),
            tool_type: "function".to_string(),
            function: bamboo_agent_core::tools::FunctionCall {
                name: name.to_string(),
                arguments: arguments.to_string(),
            },
        };
        assert!(
            !is_child_spawn_call(&call("Plan", r#"{"task":"design it"}"#)),
            "a retired Plan call cannot consume child capacity"
        );
        assert!(
            is_child_spawn_call(&call("SubAgent", r#"{"action":"create","prompt":"x"}"#)),
            "explicit action=create counts"
        );
        assert!(
            is_child_spawn_call(&call("SubAgent", r#"{"prompt":"x"}"#)),
            "missing action defaults to the tool's legacy create behavior"
        );
        assert!(
            !is_child_spawn_call(&call("SubAgent", r#"{"action":"wait"}"#)),
            "action=wait manages an existing child, not a spawn"
        );
        assert!(
            !is_child_spawn_call(&call(
                "SubAgent",
                r#"{"action":"get","child_session_id":"child"}"#,
            )),
            "action=get inspects an existing child"
        );
        assert!(
            !is_child_spawn_call(&call("Bash", r#"{"action":"create"}"#)),
            "a differently named tool is never counted, regardless of args"
        );
        assert!(is_child_spawn_call(&call(
            "SubAgent",
            r#"{"message":"Read only","role":"explorer"}"#,
        )));
        for args in [
            r#"{"intent":"inspect","target":"child","message":"result"}"#,
            r#"{"intent":"wait","target":"child"}"#,
            r#"{"intent":"chat","target":"child","message":"Continue"}"#,
        ] {
            assert!(!is_child_spawn_call(&call("SubAgent", args)), "{args}");
        }
    }

    #[test]
    fn check_run_budget_exceeded_reports_first_tripped_kind_in_priority_order() {
        use bamboo_domain::session::runtime_state::RoundRuntimeState;

        let unlimited = bamboo_config::RunBudgetConfig::default();
        let round = RoundRuntimeState {
            total_prompt_tokens: 5,
            total_completion_tokens: 5,
            total_tool_calls: 3,
            total_subagents_spawned: 1,
            ..Default::default()
        };
        assert!(
            check_run_budget_exceeded(&round, &unlimited).is_none(),
            "unlimited config never trips"
        );

        // Tokens win when multiple limits are simultaneously exceeded.
        let all_exceeded = bamboo_config::RunBudgetConfig {
            max_total_tokens: Some(5),
            max_tool_calls: Some(1),
            max_subagents: Some(1),
            max_rounds: None,
        };
        let exceeded =
            check_run_budget_exceeded(&round, &all_exceeded).expect("some guardrail trips");
        assert_eq!(exceeded.kind, "max_total_tokens");
        assert_eq!(exceeded.actual, 10);

        // Only tool_calls exceeded.
        let tool_calls_only = bamboo_config::RunBudgetConfig {
            max_total_tokens: None,
            max_tool_calls: Some(3),
            max_subagents: None,
            max_rounds: None,
        };
        let exceeded =
            check_run_budget_exceeded(&round, &tool_calls_only).expect("tool-call guardrail trips");
        assert_eq!(exceeded.kind, "max_tool_calls");
        assert_eq!(exceeded.actual, 3);
    }

    #[derive(Default)]
    struct TestStorage {
        loads: std::sync::atomic::AtomicUsize,
        sessions: RwLock<HashMap<String, Session>>,
    }

    #[async_trait::async_trait]
    impl Storage for TestStorage {
        async fn save_session(&self, session: &Session) -> std::io::Result<()> {
            self.sessions
                .write()
                .await
                .insert(session.id.clone(), session.clone());
            Ok(())
        }

        async fn load_session(&self, session_id: &str) -> std::io::Result<Option<Session>> {
            self.loads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(self.sessions.read().await.get(session_id).cloned())
        }

        async fn delete_session(&self, session_id: &str) -> std::io::Result<bool> {
            Ok(self.sessions.write().await.remove(session_id).is_some())
        }
    }

    struct TestPersistence(Arc<dyn Storage>);

    #[async_trait::async_trait]
    impl bamboo_domain::RuntimeSessionPersistence for TestPersistence {
        async fn save_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
            self.0.save_session(session).await
        }
    }

    #[derive(Default)]
    struct EvaluationCasPersistence {
        full_saves: std::sync::atomic::AtomicUsize,
        control_plane_saves: std::sync::atomic::AtomicUsize,
        task_patches: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl bamboo_domain::RuntimeSessionPersistence for EvaluationCasPersistence {
        async fn save_runtime_session(&self, _session: &mut Session) -> std::io::Result<()> {
            self.full_saves.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn save_runtime_control_plane(&self, _session: &mut Session) -> std::io::Result<()> {
            self.control_plane_saves.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn update_task_list_control_plane_if_version(
            &self,
            session_id: &str,
            expected_version: &str,
            _expected_task_list: &bamboo_domain::TaskList,
            task_list: &bamboo_domain::TaskList,
            version: &str,
        ) -> std::io::Result<bool> {
            assert_eq!(session_id, "session-task-eval");
            assert_eq!(task_list.session_id, session_id);
            assert_eq!(expected_version, "1");
            assert!(version.parse::<u64>().expect("numeric version") > 1);
            self.task_patches.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }
    }

    #[tokio::test]
    async fn pending_injected_messages_are_merged_once_and_cleared_from_storage() {
        let storage: Arc<dyn Storage> = Arc::new(TestStorage::default());
        let persistence: Arc<dyn bamboo_domain::RuntimeSessionPersistence> =
            Arc::new(TestPersistence(storage.clone()));
        let mut persisted = Session::new_child("child-merge", "parent", "model", "Child");
        persisted.add_message(Message::system("system"));
        persisted.add_message(Message::user("original task"));
        persisted.metadata.insert(
            "pending_injected_messages".to_string(),
            serde_json::json!([
                {
                    "content": "queued correction",
                    "created_at": chrono::Utc::now(),
                }
            ])
            .to_string(),
        );
        storage
            .save_session(&persisted)
            .await
            .expect("persisted child should be saved");

        let mut running = persisted.clone();
        running.metadata.remove("pending_injected_messages");

        state_bridge::merge_pending_injected_messages(
            &mut running,
            Some(&storage),
            Some(&persistence),
        )
        .await;

        assert_eq!(
            running
                .messages
                .last()
                .map(|message| message.content.as_str()),
            Some("queued correction")
        );
        assert!(!running.metadata.contains_key("pending_injected_messages"));
        let saved = storage
            .load_session("child-merge")
            .await
            .expect("load should succeed")
            .expect("session should exist");
        assert!(!saved.metadata.contains_key("pending_injected_messages"));

        let count_after_first_merge = running.messages.len();
        state_bridge::merge_pending_injected_messages(
            &mut running,
            Some(&storage),
            Some(&persistence),
        )
        .await;
        assert_eq!(running.messages.len(), count_after_first_merge);
    }

    #[tokio::test]
    async fn pipeline_admits_inbox_input_without_passive_memory_recall() {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            bamboo_storage::SessionStoreV2::new(directory.path().to_path_buf())
                .await
                .unwrap(),
        );
        let storage: Arc<dyn Storage> = store.clone();
        let persistence: Arc<dyn bamboo_domain::RuntimeSessionPersistence> =
            Arc::new(bamboo_storage::LockedSessionStore::new(storage.clone()));
        let inbox: Arc<dyn SessionInboxPort> = Arc::new(bamboo_storage::FileSessionInbox::new(
            store,
            SessionInboxLimits::default(),
        ));

        let mut persisted = Session::new("pipeline-typed-inbox-recall", "model");
        persisted.metadata.insert(
            "external_memory_rendered".into(),
            "stale memory from a previous request".into(),
        );
        persisted.add_message(Message::system("base prompt"));
        persisted.add_message(Message::user("unrelated earlier request"));
        storage.save_session(&persisted).await.unwrap();

        let mut running = persisted;
        let query = "what is the pipeline cobalt orchid rule?";
        let envelope = SessionMessageEnvelope::user_input(&running.id, query);
        let receipt = inbox.deliver(&envelope).await.unwrap();
        inbox
            .mark_activation_eligible(
                &running.id,
                receipt.generation,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();

        let mut config = AgentLoopConfig {
            storage: Some(storage),
            persistence: Some(persistence),
            session_inbox: Some(inbox),
            app_data_dir: Some(directory.path().join("bamboo")),
            prompt_memory_flags: crate::runtime::config::PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: true,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(1),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        };
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(64);
        let mut state = e2e_loop_state(&running.id);
        let cancel = tokio_util::sync::CancellationToken::new();

        super::run_pipeline(
            &mut running,
            &event_tx,
            Arc::new(ContextProbeProvider::default()),
            Arc::new(AlwaysOkExecutor),
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect("the pipeline should complete after refreshing the boundary");

        assert!(running.messages.iter().any(|message| {
            message.id == envelope.id.as_str()
                && message.role == bamboo_domain::Role::User
                && message.content == query
        }));
        assert!(
            crate::runtime::runner::prompt_context::render_external_memory_section(&running)
                .is_none()
        );

        let observability: bamboo_agent_core::PromptMemoryObservability = serde_json::from_str(
            running
                .metadata
                .get(crate::runtime::runner::prompt_context::PROMPT_MEMORY_OBSERVABILITY_KEY)
                .expect("prompt memory refresh should persist observability"),
        )
        .unwrap();
        assert!(observability.latest_user_query_present);
        assert_eq!(observability.relevant_memory_status, "disabled");
        assert_eq!(observability.relevant_memory_count, 0);
        assert!(
            std::iter::from_fn(|| event_rx.try_recv().ok()).any(|event| {
                matches!(
                    event,
                    AgentEvent::MessageAppended {
                        ref message_id,
                        ref content,
                        ..
                    } if message_id == envelope.id.as_str() && content == query
                )
            })
        );
    }

    #[tokio::test]
    async fn pipeline_cancelled_during_context_refresh_skips_primary_provider() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let project_id = ProjectId::parse("pipeline-context-cancel-project").unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let source = Arc::new(CancelOnSecondProjectLookup {
            descriptor: ProjectDescriptor {
                id: project_id.clone(),
                name: "Pipeline cancellation fixture".to_string(),
                project_path: Some(workspace),
                home: directory
                    .path()
                    .join("projects/pipeline-context-cancel-project"),
                workspace_bindings: Vec::new(),
                resources: ProjectResourceSummary {
                    project_id: project_id.clone(),
                    resource_revision: 1,
                    resources: Vec::new(),
                },
            },
            cancel_token: cancel.clone(),
            lookups: AtomicUsize::new(0),
        });
        let provider = Arc::new(ContextProbeProvider::default());
        let mut session = Session::new("pipeline-context-cancel", "model");
        session.add_message(Message::system("base prompt"));
        session.add_message(Message::user("run the cancellation fixture"));
        session.set_project_id_meta(project_id.to_string());
        let mut config = AgentLoopConfig {
            project_context_resolver: Some(Arc::new(ProjectContextResolver::new(source.clone()))),
            app_data_dir: Some(directory.path().to_path_buf()),
            prompt_memory_flags: crate::runtime::config::PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(1),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        };
        let (event_tx, _event_rx) = tokio::sync::mpsc::channel(32);
        let mut state = e2e_loop_state(&session.id);

        let error = super::run_pipeline(
            &mut session,
            &event_tx,
            provider.clone(),
            Arc::new(AlwaysOkExecutor),
            &cancel,
            &mut config,
            &mut state,
        )
        .await
        .expect_err("cancellation observed after context refresh must stop the round");

        assert!(matches!(error, AgentError::Cancelled));
        assert_eq!(source.lookups.load(Ordering::SeqCst), 2);
        assert!(session
            .metadata
            .contains_key(crate::runtime::runner::prompt_context::PROMPT_MEMORY_OBSERVABILITY_KEY));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    }

    // --- Tests from rounds.rs ---

    #[test]
    fn retries_transient_llm_errors() {
        assert!(should_retry_turn_error(&AgentError::LLM(
            "HTTP error: timeout while connecting".to_string(),
        )));
        assert!(should_retry_turn_error(&AgentError::LLM(
            "API error: HTTP 503: Service Unavailable".to_string(),
        )));
    }

    #[test]
    fn empty_assistant_response_is_terminal_by_variant_not_message_text() {
        assert!(!should_retry_turn_error(
            &AgentError::EmptyAssistantResponse {
                response_id: Some("resp_740".to_string()),
            }
        ));

        // Unknown provider failures retain the existing allow-by-default
        // behavior. The empty-response decision is made by the typed variant,
        // not by matching this legacy message text.
        assert!(should_retry_turn_error(&AgentError::LLM(
            "empty assistant response".to_string(),
        )));
    }

    #[test]
    fn retries_reqwest_transport_errors() {
        assert!(should_retry_turn_error(&AgentError::LLM(
            "HTTP error: error sending request for url (https://api.githubcopilot.com/chat/completions)".to_string(),
        )));
    }

    #[test]
    fn retries_stream_decode_transport_errors() {
        assert!(should_retry_turn_error(&AgentError::LLM(
            "Stream error: Transport error: error decoding response body".to_string(),
        )));
    }

    #[test]
    fn retries_unknown_llm_errors_by_default() {
        assert!(should_retry_turn_error(&AgentError::LLM(
            "some completely unknown error".to_string(),
        )));
    }

    #[test]
    fn does_not_retry_non_retryable_llm_errors() {
        assert!(!should_retry_turn_error(&AgentError::LLM(
            "Authentication error: Invalid API key".to_string(),
        )));
        assert!(!should_retry_turn_error(&AgentError::LLM(
            "API error: HTTP 400: invalid request".to_string(),
        )));
    }

    #[test]
    fn does_not_retry_non_llm_errors() {
        assert!(!should_retry_turn_error(&AgentError::Cancelled));
        assert!(!should_retry_turn_error(&AgentError::Tool(
            "tool failed".to_string(),
        )));
        assert!(!should_retry_turn_error(&AgentError::Budget(
            "budget exceeded".to_string(),
        )));
    }

    #[test]
    fn retries_only_structurally_safe_stream_timeouts() {
        let retry_safe = AgentError::StreamTimeout(StreamTimeoutError::new(
            StreamTimeoutPhase::Bootstrap,
            Duration::from_secs(120),
            Some("provider".to_string()),
            Some("model".to_string()),
            Duration::from_secs(120),
            None,
            true,
        ));
        assert!(should_retry_turn_error(&retry_safe));

        let partial_output = AgentError::StreamTimeout(StreamTimeoutError::new(
            StreamTimeoutPhase::TransportIdle,
            Duration::from_secs(120),
            Some("provider".to_string()),
            Some("model".to_string()),
            Duration::from_secs(120),
            Some(Duration::from_secs(120)),
            true,
        ));
        assert!(!should_retry_turn_error(&partial_output));

        let auxiliary_timeout = AgentError::StreamTimeout(StreamTimeoutError::new(
            StreamTimeoutPhase::Bootstrap,
            Duration::from_secs(120),
            Some("provider".to_string()),
            Some("model".to_string()),
            Duration::from_secs(120),
            None,
            false,
        ));
        assert!(!should_retry_turn_error(&auxiliary_timeout));
    }

    #[test]
    fn does_not_retry_empty_llm_error() {
        assert!(!should_retry_turn_error(&AgentError::LLM("".to_string())));
        assert!(!should_retry_turn_error(&AgentError::LLM(
            "   ".to_string()
        )));
    }

    #[test]
    fn overflow_errors_use_dedicated_recovery_path() {
        assert!(is_overflow_recoverable(&AgentError::LLMOverflow(
            "prompt too long".to_string(),
        )));
        assert!(!is_overflow_recoverable(&AgentError::LLM(
            "timeout while connecting".to_string(),
        )));
        assert!(!should_retry_turn_error(&AgentError::LLMOverflow(
            "maximum context length exceeded".to_string(),
        )));
    }

    #[test]
    fn overflow_recovery_state_opens_circuit_breaker_after_threshold() {
        let mut state = OverflowRecoveryState::default();
        assert!(state.can_attempt_recovery());
        state.record_recovery(0);
        state.record_recovery(1);
        state.record_recovery(2);
        assert!(!state.can_attempt_recovery());
    }

    // --- Tests from round_error.rs ---

    #[test]
    fn test_map_turn_error_status_cancelled() {
        let error = AgentError::Cancelled;
        let (round_status, session_status) = map_turn_error_status(&error);
        assert_eq!(round_status, MetricsRoundStatus::Cancelled);
        assert_eq!(session_status, MetricsSessionStatus::Cancelled);
    }

    #[test]
    fn test_map_turn_error_status_tool_error() {
        let error = AgentError::Tool("Tool failed".to_string());
        let (round_status, session_status) = map_turn_error_status(&error);
        assert_eq!(round_status, MetricsRoundStatus::Error);
        assert_eq!(session_status, MetricsSessionStatus::Error);
    }

    #[test]
    fn test_map_turn_error_status_llm_error() {
        let error = AgentError::LLM("LLM provider error".to_string());
        let (round_status, session_status) = map_turn_error_status(&error);
        assert_eq!(round_status, MetricsRoundStatus::Error);
        assert_eq!(session_status, MetricsSessionStatus::Error);
    }

    #[test]
    fn test_map_turn_error_status_session_not_found() {
        let error = AgentError::SessionNotFound("session-123".to_string());
        let (round_status, session_status) = map_turn_error_status(&error);
        assert_eq!(round_status, MetricsRoundStatus::Error);
        assert_eq!(session_status, MetricsSessionStatus::Error);
    }

    #[test]
    fn test_map_turn_error_status_budget_error() {
        let error = AgentError::Budget("Budget exceeded".to_string());
        let (round_status, session_status) = map_turn_error_status(&error);
        assert_eq!(round_status, MetricsRoundStatus::Error);
        assert_eq!(session_status, MetricsSessionStatus::Error);
    }

    #[test]
    fn test_map_turn_error_status_cancelled_is_distinct() {
        let cancelled_error = AgentError::Cancelled;
        let other_error = AgentError::Tool("Tool error".to_string());

        let (cancelled_round, cancelled_session) = map_turn_error_status(&cancelled_error);
        let (other_round, other_session) = map_turn_error_status(&other_error);

        assert_ne!(cancelled_round, other_round);
        assert_ne!(cancelled_session, other_session);
    }

    #[test]
    fn test_map_turn_error_only_cancelled_gets_cancelled_status() {
        let errors = vec![
            AgentError::LLM("error".to_string()),
            AgentError::EmptyAssistantResponse { response_id: None },
            AgentError::Tool("error".to_string()),
            AgentError::SessionNotFound("id".to_string()),
            AgentError::Budget("error".to_string()),
        ];

        for error in errors {
            let (round_status, session_status) = map_turn_error_status(&error);
            assert_eq!(round_status, MetricsRoundStatus::Error);
            assert_eq!(session_status, MetricsSessionStatus::Error);
        }

        let (round_status, session_status) = map_turn_error_status(&AgentError::Cancelled);
        assert_eq!(round_status, MetricsRoundStatus::Cancelled);
        assert_eq!(session_status, MetricsSessionStatus::Cancelled);
    }

    // --- Tests from round_flow/no_tool_calls.rs ---

    #[tokio::test]
    async fn handle_no_tool_calls_emits_complete_and_appends_assistant_message() {
        let mut session = Session::new("session-1", "model");
        let mut runtime_state = AgentRuntimeState::new("session-1".to_string());
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);

        let outcome = super::handle_no_tool_calls(
            "final answer".to_string(),
            Some("reasoning trace".to_string()),
            None,
            11,
            7,
            MetricsTokenUsage {
                prompt_tokens: 11,
                completion_tokens: 7,
                total_tokens: 18,
            },
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "session-1",
            &crate::runtime::config::AgentLoopConfig::default(),
            &None,
            "model",
            1,
            Arc::new(StubProvider),
        )
        .await
        .unwrap();

        assert!(outcome.should_break);
        assert!(outcome.sent_complete);
        assert_eq!(session.messages.len(), 1);
        assert!(matches!(
            session.messages[0].role,
            bamboo_agent_core::Role::Assistant
        ));
        assert_eq!(session.messages[0].content, "final answer");
        assert_eq!(
            session.messages[0].reasoning.as_deref(),
            Some("reasoning trace")
        );

        let event = rx.recv().await.expect("complete event should be sent");
        match event {
            AgentEvent::Complete { usage } => {
                assert_eq!(usage.prompt_tokens, 11);
                assert_eq!(usage.completion_tokens, 7);
                assert_eq!(usage.total_tokens, 18);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[tokio::test]
    async fn completed_child_task_evaluation_updates_and_emits_its_own_plan() {
        let persistence = Arc::new(EvaluationCasPersistence::default());
        let mut session =
            Session::new_child("session-task-eval", "task-eval-root", "model", "Worker");
        session.set_task_list(bamboo_domain::TaskList {
            session_id: "session-task-eval".to_string(),
            title: "Eval Tasks".to_string(),
            items: vec![bamboo_domain::TaskItem {
                id: "task-1".to_string(),
                description: "Do work".to_string(),
                status: bamboo_domain::TaskItemStatus::InProgress,
                ..bamboo_domain::TaskItem::default()
            }],
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        });
        session
            .metadata
            .insert("task_list_version".to_string(), "1".to_string());
        let based_on_task_list = session.task_list.clone().expect("task list");

        let mut state = super::super::startup::LoopRunState {
            session_id: "session-task-eval".to_string(),
            final_reply_id: None,
            execution_id: "task-eval-execution".to_string(),
            current_inputs: None,
            model_name: "model".to_string(),
            metrics_collector: None,
            debug_logger: crate::runtime::runner::logging::DebugLogger::new(false),
            task_context: crate::runtime::task_context::TaskLoopContext::from_session(&session),
            terminal_usage_after_task: None,
            overflow_recovery: super::super::startup::OverflowRecoveryState::default(),
            task_evaluation: super::super::startup::TaskEvaluationState {
                in_flight: None,
                completed: Some(
                    crate::runtime::runner::task_lifecycle::AsyncTaskEvaluationResult {
                        metrics_round_id: "session-task-eval-task-evaluation-test".to_string(),
                        round_number: 1,
                        based_on_task_context_version: 1,
                        based_on_task_list,
                        task_list_title: Some("Eval Tasks".to_string()),
                        evaluation_result: crate::runtime::task_evaluation::TaskEvaluationResult {
                            needs_evaluation: true,
                            updates: vec![crate::runtime::task_evaluation::TaskItemUpdate {
                                item_id: "task-1".to_string(),
                                status: bamboo_domain::TaskItemStatus::Completed,
                                notes: Some("done".to_string()),
                                evidence: Some("verified".to_string()),
                                blocker: None,
                                criteria_met: None,
                            }],
                            reasoning: "complete".to_string(),
                            prompt_tokens: 4,
                            completion_tokens: 2,
                        },
                        finished_at: chrono::Utc::now(),
                        error: None,
                        metrics_started: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
                            true,
                        )),
                        metrics_terminal: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
                            false,
                        )),
                    },
                ),
                queued_request: None,
            },
            gold_evaluation: super::super::startup::GoldEvaluationState::default(),
            auxiliary_models: crate::runtime::config::AuxiliaryModelConfig::default(),
            runtime_state: AgentRuntimeState::new("session-task-eval"),
        };
        let config = crate::runtime::config::AgentLoopConfig {
            persistence: Some(persistence.clone()),
            ..Default::default()
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);

        super::apply_completed_task_evaluation(&mut session, &tx, &config, &mut state).await;

        assert_eq!(
            session.task_list.as_ref().unwrap().items[0].status,
            bamboo_domain::TaskItemStatus::Completed
        );
        let event = rx
            .recv()
            .await
            .expect("task update event should be emitted");
        match event {
            AgentEvent::TaskListUpdated { task_list, .. } => {
                assert_eq!(
                    task_list.items[0].status,
                    bamboo_domain::TaskItemStatus::Completed
                );
            }
            other => panic!("unexpected event: {other:?}"),
        }
        assert_eq!(
            persistence.task_patches.load(Ordering::SeqCst),
            1,
            "evaluation must persist exactly one targeted Task CAS"
        );
        assert_eq!(persistence.full_saves.load(Ordering::SeqCst), 0);
        assert_eq!(
            persistence.control_plane_saves.load(Ordering::SeqCst),
            0,
            "evaluation must not add a child/root whole control-plane save"
        );
    }

    // --- Tests from round_prelude/round_state.rs ---

    #[test]
    fn test_build_round_id() {
        let id =
            crate::runtime::runner::round_prelude::build_round_id("session-123", "execution-a", 0);
        assert_eq!(id, "session-123-run-execution-a-round-1");

        let id = crate::runtime::runner::round_prelude::build_round_id("test", "execution-b", 4);
        assert_eq!(id, "test-run-execution-b-round-5");

        assert_ne!(
            crate::runtime::runner::round_prelude::build_round_id("session-123", "execution-a", 0,),
            crate::runtime::runner::round_prelude::build_round_id("session-123", "execution-b", 0,),
            "the per-run round counter may reset, but the execution namespace must not"
        );

        let task_a = crate::runtime::runner::round_prelude::build_auxiliary_round_id(
            "session-123",
            "execution-a",
            "task-evaluation",
            1,
        );
        let task_b = crate::runtime::runner::round_prelude::build_auxiliary_round_id(
            "session-123",
            "execution-b",
            "task-evaluation",
            1,
        );
        let gold_a = crate::runtime::runner::round_prelude::build_auxiliary_round_id(
            "session-123",
            "execution-a",
            "gold-evaluation",
            1,
        );
        assert_eq!(
            task_a,
            "session-123-run-execution-a-task-evaluation-round-1"
        );
        assert_ne!(task_a, task_b);
        assert_ne!(task_a, gold_a);
    }

    // --- Tests from round_prelude/cancellation.rs ---

    #[tokio::test]
    async fn ensure_not_cancelled_returns_ok_when_not_cancelled() {
        let token = tokio_util::sync::CancellationToken::new();
        assert!(!token.is_cancelled());
    }

    #[tokio::test]
    async fn ensure_not_cancelled_returns_error_when_cancelled() {
        let token = tokio_util::sync::CancellationToken::new();
        token.cancel();
        assert!(token.is_cancelled());
    }

    // --- Tests from round_flow/tool_calls/usage.rs ---

    #[test]
    fn accumulate_round_usage_saturates_components_and_recomputes_total() {
        let mut usage = MetricsTokenUsage {
            prompt_tokens: u64::MAX - 5,
            completion_tokens: u64::MAX - 9,
            total_tokens: 0,
        };
        let delta = MetricsTokenUsage {
            prompt_tokens: 10,
            completion_tokens: 20,
            total_tokens: 30,
        };

        usage.prompt_tokens = usage.prompt_tokens.saturating_add(delta.prompt_tokens);
        usage.completion_tokens = usage
            .completion_tokens
            .saturating_add(delta.completion_tokens);
        usage.recompute_total();

        assert_eq!(usage.prompt_tokens, u64::MAX);
        assert_eq!(usage.completion_tokens, u64::MAX);
        assert_eq!(usage.total_tokens, u64::MAX);
    }

    // ── End-of-turn safety net (auto-wait on orphaned children) ──────────

    #[test]
    fn is_terminal_child_status_classifies_correctly() {
        for s in ["completed", "error", "timeout", "cancelled", "skipped"] {
            assert!(is_terminal_child_status(s), "{s} should be terminal");
        }
        for s in ["running", "pending", "queued", ""] {
            assert!(!is_terminal_child_status(s), "{s} should be active");
        }
    }

    struct FastChildWaitProvider;

    #[async_trait::async_trait]
    impl LLMProvider for FastChildWaitProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![activation_call(
                    "fast-wait-call",
                    "WaitControl",
                    "{}",
                )])),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    struct FastChildWaitExecutor(Arc<dyn Storage>);

    struct ChildOutcomeConsumerProvider(Arc<AtomicBool>);

    #[async_trait::async_trait]
    impl LLMProvider for ChildOutcomeConsumerProvider {
        async fn chat_stream(
            &self,
            messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            self.0.store(
                messages
                    .iter()
                    .any(|message| message.content == "fast child outcome"),
                Ordering::SeqCst,
            );
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("continued after child".to_string())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for FastChildWaitExecutor {
        async fn execute(
            &self,
            _call: &bamboo_agent_core::tools::ToolCall,
        ) -> std::result::Result<
            bamboo_agent_core::tools::ToolResult,
            bamboo_agent_core::tools::ToolError,
        > {
            let mut durable = self.0.load_session("fast-parent").await.unwrap().unwrap();
            let mut runtime = AgentRuntimeState::new("fast-parent");
            runtime.waiting_for_children = Some(WaitingForChildrenState::for_children(
                vec!["fast-child".to_string()],
                ChildWaitPolicy::All,
                chrono::Utc::now(),
            ));
            durable.agent_runtime_state = Some(runtime);
            durable.metadata.insert(
                "runtime.suspend_reason".to_string(),
                "waiting_for_children".to_string(),
            );
            self.0.save_session(&durable).await.unwrap();

            // Complete synchronously before returning the waiting-control
            // result, matching a fast child that beats parent tool finalization.
            durable
                .agent_runtime_state
                .as_mut()
                .unwrap()
                .waiting_for_children = None;
            durable.metadata.remove("runtime.suspend_reason");
            let mut resume = Message::user("fast child outcome");
            resume.metadata = Some(serde_json::json!({
                "runtime_kind": "child_completion_resume"
            }));
            durable.add_message(resume);
            self.0.save_session(&durable).await.unwrap();

            Ok(bamboo_agent_core::tools::ToolResult {
                success: true,
                result: serde_json::json!({
                    "runtime_control": "waiting_for_children"
                })
                .to_string(),
                display_preference: Some("runtime_control:waiting_for_children".to_string()),
                images: Vec::new(),
            })
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            vec![loading_test_schema("WaitControl")]
        }
    }

    #[tokio::test]
    async fn fast_child_completion_reconciles_wait_and_preserves_outcome_for_successor() {
        let storage: Arc<dyn Storage> = Arc::new(TestStorage::default());
        let mut session = Session::new("fast-parent", "model");
        session.agent_runtime_state = Some(AgentRuntimeState::new(&session.id));
        storage.save_session(&session).await.unwrap();
        let mut config = config_with_storage(storage.clone());
        config.model_name = Some("model".to_string());
        let mut state = e2e_loop_state(&session.id);
        let (tx, _rx) = tokio::sync::mpsc::channel(64);

        let sent_complete = super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(FastChildWaitProvider),
            Arc::new(FastChildWaitExecutor(storage.clone())),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .expect("waiting-control round finalizes");

        assert!(!sent_complete, "tool round hands the resume to a successor");
        assert!(!session.metadata.contains_key("runtime.suspend_reason"));
        assert!(state.runtime_state.waiting_for_children.is_none());
        assert!(state.runtime_state.suspension.is_none());
        assert_eq!(state.runtime_state.status, AgentStatusState::Idle);
        assert!(session.messages.iter().any(|message| {
            message.content == "fast child outcome"
                && message
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get("runtime_kind"))
                    .and_then(|value| value.as_str())
                    == Some("child_completion_resume")
        }));

        let outcome_seen = Arc::new(AtomicBool::new(false));
        let continued = super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(ChildOutcomeConsumerProvider(outcome_seen.clone())),
            Arc::new(FastChildWaitExecutor(storage)),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .expect("successor round consumes child completion");
        assert!(continued, "successor round completes");
        assert!(
            outcome_seen.load(Ordering::SeqCst),
            "successor provider must receive the child outcome"
        );
    }

    /// Storage whose child index is configurable, for the safety-net tests.
    struct ChildIndexStorage {
        inner: Arc<TestStorage>,
        children: Vec<(String, Option<String>)>,
    }

    #[async_trait::async_trait]
    impl Storage for ChildIndexStorage {
        async fn load_root_authority(&self, id: &str) -> std::io::Result<Option<Session>> {
            // This unit fixture's locked map is its sole canonical store.
            // Keep the strict authority observation separate from history.
            let mut observed = self.inner.load_session(id).await?;
            if let Some(root) = observed.as_mut() {
                if root.kind != bamboo_domain::SessionKind::Root
                    || root.parent_session_id.is_some()
                    || root.root_session_id != root.id
                    || root.spawn_depth != 0
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "unit authority observation is not a canonical Root",
                    ));
                }
                root.messages.clear();
            }
            Ok(observed)
        }
        async fn save_session(&self, session: &Session) -> std::io::Result<()> {
            self.inner.save_session(session).await
        }
        async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
            self.inner.load_session(id).await
        }
        async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
            self.inner.delete_session(id).await
        }
        async fn list_child_run_statuses(
            &self,
            _parent: &str,
        ) -> std::io::Result<Vec<(String, Option<String>)>> {
            Ok(self.children.clone())
        }
    }

    fn config_with_storage(storage: Arc<dyn Storage>) -> AgentLoopConfig {
        let persistence: Arc<dyn bamboo_domain::RuntimeSessionPersistence> =
            Arc::new(TestPersistence(storage.clone()));
        AgentLoopConfig {
            storage: Some(storage),
            persistence: Some(persistence),
            ..AgentLoopConfig::default()
        }
    }

    include!("child_index_observation_tests.rs");
    include!("child_inspection_wait_tests.rs");

    #[tokio::test]
    async fn safety_net_suspends_on_orphaned_active_children() {
        let inner = Arc::new(TestStorage::default());
        let storage: Arc<dyn Storage> = Arc::new(ChildIndexStorage {
            inner: inner.clone(),
            children: vec![
                ("c-run".into(), Some("running".into())),
                ("c-pend".into(), None),
                ("c-done".into(), Some("completed".into())),
            ],
        });
        let config = config_with_storage(storage.clone());
        let mut session = Session::new("parent-orphan", "model");
        let mut runtime_state = AgentRuntimeState::new("parent-orphan");

        let outcome =
            maybe_suspend_for_orphaned_children(&mut session, &config, &mut runtime_state)
                .await
                .expect("parent wait observation succeeds")
                .expect("must suspend when active children remain");
        assert!(outcome.should_break && !outcome.sent_complete);

        let wait = runtime_state
            .waiting_for_children
            .expect("durable wait registered");
        // Only the non-terminal children, sorted/deduped.
        assert_eq!(
            wait.child_session_ids,
            vec!["c-pend".to_string(), "c-run".to_string()]
        );
        assert_eq!(
            session
                .metadata
                .get("runtime.suspend_reason")
                .map(String::as_str),
            Some("waiting_for_children")
        );
        // Persisted so the coordinator can resume it.
        let persisted = storage
            .load_session("parent-orphan")
            .await
            .unwrap()
            .unwrap();
        assert!(persisted
            .agent_runtime_state
            .and_then(|s| s.waiting_for_children)
            .is_some());
    }

    #[tokio::test]
    async fn safety_net_noop_when_all_children_terminal() {
        let inner = Arc::new(TestStorage::default());
        let storage: Arc<dyn Storage> = Arc::new(ChildIndexStorage {
            inner,
            children: vec![
                ("a".into(), Some("completed".into())),
                ("b".into(), Some("error".into())),
            ],
        });
        let config = config_with_storage(storage);
        let mut session = Session::new("parent-done", "model");
        let mut runtime_state = AgentRuntimeState::new("parent-done");

        assert!(
            maybe_suspend_for_orphaned_children(&mut session, &config, &mut runtime_state)
                .await
                .unwrap()
                .is_none(),
            "no active children → must not suspend"
        );
        assert!(runtime_state.waiting_for_children.is_none());
    }

    struct FinishingChildIndexStorage {
        inner: Arc<TestStorage>,
        terminal: AtomicBool,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Storage for FinishingChildIndexStorage {
        async fn save_session(&self, session: &Session) -> std::io::Result<()> {
            self.inner.save_session(session).await
        }

        async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
            self.inner.load_session(id).await
        }

        async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
            self.inner.delete_session(id).await
        }

        async fn list_child_run_statuses(
            &self,
            _parent: &str,
        ) -> std::io::Result<Vec<(String, Option<String>)>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(vec![(
                "fast-child".into(),
                Some(
                    if self.terminal.load(Ordering::SeqCst) {
                        "completed"
                    } else {
                        "running"
                    }
                    .into(),
                ),
            )])
        }
    }

    #[tokio::test]
    async fn orphan_wait_does_not_rearm_after_completion_wins_parent_lock() {
        let storage = Arc::new(FinishingChildIndexStorage {
            inner: Arc::new(TestStorage::default()),
            terminal: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
        });
        let config = config_with_storage(storage.clone());
        let parent_lock =
            crate::session_app::child_completion_coordinator::session_resume_lock("fast-parent");
        let parent_guard = parent_lock.lock().await;
        let (started, ready) = tokio::sync::oneshot::channel();

        let candidate = tokio::spawn(async move {
            let mut session = Session::new("fast-parent", "model");
            let mut runtime = AgentRuntimeState::new("fast-parent");
            let _ = started.send(());
            let outcome = maybe_suspend_for_orphaned_children(&mut session, &config, &mut runtime)
                .await
                .expect("orphan gate observation succeeds");
            (outcome, runtime)
        });
        ready.await.expect("orphan gate task started");
        tokio::task::yield_now().await;
        assert_eq!(storage.reads.load(Ordering::SeqCst), 0);

        // The completion handler holds this lock until the terminal child
        // status and any parent wait transition are durable.
        storage.terminal.store(true, Ordering::SeqCst);
        drop(parent_guard);
        let (outcome, runtime) = candidate.await.expect("orphan gate task joins");
        assert!(outcome.is_none(), "completed child must not arm a new wait");
        assert!(runtime.waiting_for_children.is_none());
        assert_eq!(storage.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn safety_net_resuspends_existing_untagged_wait_before_terminal_gates() {
        // An incremental child outcome can interrupt a safety-net wait. Restore
        // its durable lease before the final-answer and guardian gates run.
        let storage: Arc<dyn Storage> = Arc::new(ChildIndexStorage {
            inner: Arc::new(TestStorage::default()),
            children: vec![("x".into(), Some("running".into()))],
        });
        let config = config_with_storage(storage.clone());
        let mut session = Session::new("parent-waiting", "model");
        let mut runtime_state = AgentRuntimeState::new("parent-waiting");
        let wait = super::WaitingForChildrenState {
            child_session_ids: vec!["x".into()],
            wait_for: super::ChildWaitPolicy::All,
            registered_at: chrono::Utc::now() - chrono::Duration::minutes(5),
            timeout_at: None,
            provisional_deliveries: Default::default(),
            registered_by_tool_call_id: None,
        };
        runtime_state.waiting_for_children = Some(wait.clone());
        session.agent_runtime_state = Some(runtime_state.clone());
        storage.save_session(&session).await.unwrap();

        let outcome =
            maybe_suspend_for_orphaned_children(&mut session, &config, &mut runtime_state)
                .await
                .unwrap()
                .expect("remaining inherited child wait suspends the reasoning turn");
        assert!(outcome.should_break && !outcome.sent_complete);
        assert_eq!(runtime_state.waiting_for_children.as_ref(), Some(&wait));
        assert_eq!(
            session
                .metadata
                .get("runtime.suspend_reason")
                .map(String::as_str),
            Some("waiting_for_children")
        );
    }

    #[derive(Default)]
    struct PartialChildWorkProvider {
        calls: AtomicUsize,
        gold_calls: AtomicUsize,
        outcome_seen: AtomicBool,
    }

    #[async_trait::async_trait]
    impl LLMProvider for PartialChildWorkProvider {
        async fn chat_stream_with_options(
            &self,
            messages: &[Message],
            tools: &[bamboo_agent_core::tools::ToolSchema],
            max_output_tokens: Option<u32>,
            model: &str,
            options: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            if options.and_then(|options| options.request_purpose.as_deref())
                == Some("gold_evaluation")
            {
                self.gold_calls.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::pin(stream::pending()));
            }
            self.chat_stream(messages, tools, max_output_tokens, model)
                .await
        }

        async fn chat_stream(
            &self,
            messages: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.outcome_seen.store(
                    messages
                        .iter()
                        .any(|message| message.content == "fast child outcome"),
                    Ordering::SeqCst,
                );
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::ToolCalls(vec![
                        activation_call(
                            "partial-message",
                            "SubAgent",
                            r#"{"action":"send_message","child_session_id":"slow-child","message":"Use the fast child finding"}"#,
                        ),
                        activation_call(
                            "partial-cancel",
                            "SubAgent",
                            r#"{"action":"cancel","child_session_id":"obsolete-child"}"#,
                        ),
                        activation_call(
                            "partial-create",
                            "SubAgent",
                            r#"{"action":"create","prompt":"Verify the fast child finding","wait":false}"#,
                        ),
                    ])),
                    Ok(LLMChunk::Done),
                ])));
            }
            for (id, action) in [
                ("partial-message", "send_message"),
                ("partial-cancel", "cancel"),
                ("partial-create", "create"),
            ] {
                assert!(
                    messages.iter().any(|message| {
                        message.tool_call_id.as_deref() == Some(id)
                            && message.content.contains(&format!("handled {action}"))
                    }),
                    "tool feedback for {action} reaches the next reasoning round"
                );
            }
            let native = |author, payload| {
                Ok(LLMChunk::ProviderTranscriptItem(
                    bamboo_domain::ProviderTranscriptItem::try_from_payload(
                        bamboo_domain::ProviderFamily::OpenAi,
                        bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                        bamboo_domain::ProviderTranscriptOrigin::Provider,
                        author,
                        payload,
                    )
                    .unwrap(),
                ))
            };
            Ok(Box::pin(stream::iter(vec![
                native(
                    bamboo_domain::ProviderTranscriptAuthor::Model,
                    serde_json::json!({
                        "type":"tool_search_call","id":"partial-native-search","execution":"server",
                        "call_id":"partial-search","status":"completed","arguments":{"paths":["children"]}
                    }),
                ),
                native(
                    bamboo_domain::ProviderTranscriptAuthor::ToolResult,
                    serde_json::json!({
                        "type":"tool_search_output","id":"partial-native-search-result","execution":"server",
                        "call_id":"partial-search","status":"completed","tools":[]
                    }),
                ),
                native(
                    bamboo_domain::ProviderTranscriptAuthor::Model,
                    serde_json::json!({
                        "type":"message","id":"partial-native-reply","role":"assistant","status":"completed",
                        "content":[{"type":"output_text","text":"continued after child","annotations":[]}]
                    }),
                ),
                Ok(LLMChunk::ReasoningToken("remaining child work".into())),
                Ok(LLMChunk::ReasoningSignature(
                    "partial-reasoning-signature".into(),
                )),
                Ok(LLMChunk::Token("continued after child".into())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    #[derive(Default)]
    struct PartialChildWorkExecutor(std::sync::Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for PartialChildWorkExecutor {
        async fn execute(
            &self,
            call: &bamboo_agent_core::tools::ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<bamboo_agent_core::tools::ToolResult>
        {
            let arguments: serde_json::Value =
                serde_json::from_str(&call.function.arguments).unwrap();
            let action = arguments["action"].as_str().unwrap();
            self.0.lock().unwrap().push(action.into());
            Ok(bamboo_agent_core::tools::ToolResult::text(
                true,
                format!("handled {action}"),
            ))
        }

        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            vec![loading_test_schema("SubAgent")]
        }
    }

    #[tokio::test]
    async fn partial_child_outcome_can_drive_tool_work_before_resuspending_exact_inherited_wait() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        for (supervisor, tagged, buffered) in [false, true].into_iter().flat_map(|supervisor| {
            [true, false].into_iter().flat_map(move |tagged| {
                [false, true]
                    .into_iter()
                    .map(move |buffered| (supervisor, tagged, buffered))
            })
        }) {
            let storage: Arc<dyn Storage> = Arc::new(ChildIndexStorage {
                inner: Arc::new(TestStorage::default()),
                children: vec![("slow-child".into(), Some("running".into()))],
            });
            let mut config = config_with_storage(storage.clone());
            config.model_name = Some("model".into());
            config.prompt_memory_flags = delegation_loop_config().prompt_memory_flags;
            config.features_final_evidence_check = buffered;
            config.gold_config = Some(crate::runtime::config::GoldConfig {
                enabled: true,
                goal: Some("finish child work".into()),
                ..Default::default()
            });
            let mut session = Session::new(
                if supervisor {
                    DEFAULT_SUPERVISOR_SESSION_ID
                } else {
                    "partial-parent"
                },
                "model",
            );
            if supervisor {
                session.authority_identity = SessionAuthorityIdentity::Supervisor {
                    incarnation_id: uuid::Uuid::new_v4(),
                };
            }
            let mut outcome = Message::user("fast child outcome");
            outcome.metadata = Some(serde_json::json!({
                "runtime_kind": "child_completion_resume"
            }));
            session.add_message(outcome);
            let mut state = e2e_loop_state(&session.id);
            let mut wait = WaitingForChildrenState::for_children(
                vec!["fast-child".into(), "slow-child".into()],
                ChildWaitPolicy::All,
                Utc::now() - chrono::Duration::minutes(5),
            );
            wait.registered_by_tool_call_id = tagged.then(|| "original-wait-call".into());
            state.runtime_state.waiting_for_children = Some(wait.clone());
            session.agent_runtime_state = Some(state.runtime_state.clone());
            storage.save_session(&session).await.unwrap();
            let provider = Arc::new(PartialChildWorkProvider::default());
            let tools = Arc::new(PartialChildWorkExecutor::default());
            let (tx, mut rx) = tokio::sync::mpsc::channel(64);

            let sent_complete = super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                tools.clone(),
                &CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await
            .expect("partial child reasoning turn runs without waiting for the slow child");

            assert!(provider.outcome_seen.load(Ordering::SeqCst));
            assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
            let mut actions = tools.0.lock().unwrap().clone();
            actions.sort();
            assert_eq!(actions, vec!["cancel", "create", "send_message"]);
            assert!(
                !sent_complete,
                "remaining child work bypasses terminal gates"
            );
            assert_eq!(state.runtime_state.status, AgentStatusState::Suspended);
            assert_eq!(
                state.runtime_state.waiting_for_children.as_ref(),
                Some(&wait)
            );
            let replies: Vec<_> = session
                .messages
                .iter()
                .filter(|message| message.content == "continued after child")
                .collect();
            let journal_reply = !tagged || supervisor;
            assert_eq!(replies.len(), usize::from(journal_reply));
            let mut events = Vec::new();
            while let Ok(event) = rx.try_recv() {
                assert!(
                    !matches!(event, AgentEvent::Complete { .. }),
                    "an inherited wait must not publish Complete"
                );
                assert!(
                    !matches!(
                        event,
                        AgentEvent::GoldEvaluationStarted { .. }
                            | AgentEvent::GoldEvaluationCompleted { .. }
                            | AgentEvent::GoldEvaluationCancelled { .. }
                    ),
                    "unexpected Gold evaluation event during an inherited child wait: {event:?}"
                );
                events.push(event);
            }
            assert_eq!(provider.gold_calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(event, AgentEvent::Token { content } if content == "continued after child"))
                    .count(),
                usize::from(!buffered || journal_reply),
                "an eligible intermediate reply is published exactly once"
            );
            if let Some(reply) = replies.first() {
                assert_eq!(reply.reasoning.as_deref(), Some("remaining child work"));
                assert_eq!(
                    reply.reasoning_signature.as_deref(),
                    Some("partial-reasoning-signature")
                );
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| matches!(event, AgentEvent::VisibleMessageStart { message_id, created_at } if message_id == &reply.id && *created_at == reply.created_at))
                        .count(),
                    1,
                    "persistence retains the published reply identity"
                );
                let boundary = session
                    .provider_transcript
                    .active_provider_boundary_sha256()
                    .unwrap();
                let groups = session.provider_transcript.replayable_groups(
                    bamboo_domain::ProviderFamily::OpenAi,
                    bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                    boundary,
                );
                assert_eq!(groups.len(), 1);
                assert_eq!(groups[0].anchor_message_id(), reply.id);
                assert_eq!(groups[0].items().len(), 3);
                assert_eq!(groups[0].items()[2].payload()["id"], "partial-native-reply");
            }
        }
    }

    #[tokio::test]
    async fn supervisor_new_orphan_wait_keeps_terminal_reply_deferred() {
        use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        for buffered in [false, true] {
            let storage: Arc<dyn Storage> = Arc::new(ChildIndexStorage {
                inner: Arc::new(TestStorage::default()),
                children: vec![("slow-child".into(), Some("running".into()))],
            });
            let mut config = config_with_storage(storage.clone());
            config.model_name = Some("model".into());
            config.prompt_memory_flags = delegation_loop_config().prompt_memory_flags;
            config.features_final_evidence_check = buffered;
            let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
            session.authority_identity = SessionAuthorityIdentity::Supervisor {
                incarnation_id: uuid::Uuid::new_v4(),
            };
            let mut outcome = Message::user("fast child outcome");
            outcome.metadata = Some(serde_json::json!({"runtime_kind":"child_completion_resume"}));
            session.add_message(outcome);
            let mut state = e2e_loop_state(&session.id);
            assert!(state.runtime_state.waiting_for_children.is_none());
            session.agent_runtime_state = Some(state.runtime_state.clone());
            storage.save_session(&session).await.unwrap();
            let provider = Arc::new(PartialChildWorkProvider::default());
            let (tx, mut rx) = tokio::sync::mpsc::channel(64);
            let sent_complete = super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                Arc::new(PartialChildWorkExecutor::default()),
                &CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await
            .unwrap();
            assert!(provider.outcome_seen.load(Ordering::SeqCst));
            assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
            assert!(!sent_complete);
            assert_eq!(state.runtime_state.status, AgentStatusState::Suspended);
            let wait = state.runtime_state.waiting_for_children.as_ref().unwrap();
            assert_eq!(wait.child_session_ids, vec!["slow-child"]);
            assert!(wait.registered_by_tool_call_id.is_none());
            assert!(
                !session
                    .messages
                    .iter()
                    .any(|message| message.content == "continued after child"),
                "new orphan discovery is not an inherited Supervisor reasoning turn"
            );
            let mut tokens = 0;
            while let Ok(event) = rx.try_recv() {
                assert!(!matches!(event, AgentEvent::Complete { .. }));
                if matches!(event, AgentEvent::Token { content } if content=="continued after child")
                {
                    tokens += 1;
                }
            }
            assert_eq!(tokens, usize::from(!buffered));
        }
    }

    struct InterruptedWaitStorage {
        inner: Arc<TestStorage>,
        read_error: bool,
        saves: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Storage for InterruptedWaitStorage {
        async fn save_session(&self, session: &Session) -> std::io::Result<()> {
            self.saves.fetch_add(1, Ordering::SeqCst);
            self.inner.save_session(session).await
        }
        async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
            if self.read_error {
                return Err(std::io::Error::other("private fixture source failure"));
            }
            self.inner.load_session(id).await
        }
        async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
            self.inner.delete_session(id).await
        }
        async fn list_child_run_statuses(
            &self,
            _parent: &str,
        ) -> std::io::Result<Vec<(String, Option<String>)>> {
            Ok(vec![("child-running".into(), Some("running".into()))])
        }
    }

    #[tokio::test]
    async fn interrupted_wait_restores_exact_value_without_save_and_completion_wins() {
        for (tagged, policy) in [true, false].into_iter().flat_map(|tagged| {
            [
                ChildWaitPolicy::All,
                ChildWaitPolicy::Any,
                ChildWaitPolicy::FirstError,
            ]
            .into_iter()
            .map(move |policy| (tagged, policy))
        }) {
            let inner = Arc::new(TestStorage::default());
            let mut parent = Session::new("interrupted-parent", "model");
            let registered_at = Utc::now() - chrono::Duration::minutes(5);
            let wait = WaitingForChildrenState {
                child_session_ids: vec!["child-other".into(), "child-running".into()],
                wait_for: policy,
                registered_at,
                timeout_at: match policy {
                    ChildWaitPolicy::All => None,
                    ChildWaitPolicy::Any => Some(registered_at),
                    ChildWaitPolicy::FirstError => {
                        Some(registered_at + chrono::Duration::minutes(10))
                    }
                },
                provisional_deliveries: Default::default(),
                registered_by_tool_call_id: tagged.then(|| "original-subagent-call".into()),
            };
            let mut durable_runtime = AgentRuntimeState::new("original-parent-run");
            durable_runtime.status = AgentStatusState::Suspended;
            durable_runtime.waiting_for_children = Some(wait.clone());
            parent.agent_runtime_state = Some(durable_runtime);
            inner.save_session(&parent).await.unwrap();
            let storage = Arc::new(InterruptedWaitStorage {
                inner: inner.clone(),
                read_error: false,
                saves: AtomicUsize::new(0),
            });
            let config = config_with_storage(storage.clone());
            let mut runtime = AgentRuntimeState::new("interrupt-reasoning-run");
            runtime.waiting_for_children = Some(wait.clone());
            parent.agent_runtime_state = Some(runtime.clone());
            let outcome = maybe_suspend_for_orphaned_children(&mut parent, &config, &mut runtime)
                .await
                .unwrap()
                .unwrap();
            assert!(outcome.should_break && !outcome.sent_complete);
            assert_eq!(
                runtime.waiting_for_children.as_ref(),
                Some(&wait),
                "tagged={tagged}, policy={policy:?}"
            );
            assert_eq!(
                parent
                    .agent_runtime_state
                    .as_ref()
                    .unwrap()
                    .waiting_for_children
                    .as_ref(),
                Some(&wait)
            );
            assert_eq!(storage.saves.load(Ordering::SeqCst), 0);
            assert!(
                maybe_suspend_for_orphaned_children(&mut parent, &config, &mut runtime)
                    .await
                    .unwrap()
                    .unwrap()
                    .should_break
            );
            assert_eq!(runtime.waiting_for_children.as_ref(), Some(&wait));
            assert_eq!(storage.saves.load(Ordering::SeqCst), 0);
            let mut durable = inner.load_session(&parent.id).await.unwrap().unwrap();
            assert_eq!(
                durable
                    .agent_runtime_state
                    .as_ref()
                    .unwrap()
                    .waiting_for_children
                    .as_ref(),
                Some(&wait)
            );

            // A real durable transition after observation clears the wait.
            // Exercise the same fresh-read reconciliation used at suspension.
            durable
                .agent_runtime_state
                .as_mut()
                .unwrap()
                .waiting_for_children = None;
            inner.save_session(&durable).await.unwrap();
            let cleared = storage.load_session(&parent.id).await.unwrap().unwrap();
            runtime.status = AgentStatusState::Suspended;
            super::reconcile_child_wait_at_suspend(
                &mut parent,
                &mut runtime,
                cleared.agent_runtime_state.unwrap().waiting_for_children,
            );
            assert!(runtime.waiting_for_children.is_none());
            assert_eq!(runtime.status, AgentStatusState::Idle);
            assert!(!parent.metadata.contains_key("runtime.suspend_reason"));
            assert_eq!(storage.saves.load(Ordering::SeqCst), 0);

            // Startup's carried identity is stale after completion. The real
            // orphan gate must not renew it over the still-running other child.
            runtime.status = AgentStatusState::Running;
            runtime.waiting_for_children = Some(wait);
            assert!(
                maybe_suspend_for_orphaned_children(&mut parent, &config, &mut runtime)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(runtime.waiting_for_children.is_none());
            assert_eq!(runtime.status, AgentStatusState::Running);
            assert!(!parent.metadata.contains_key("runtime.suspend_reason"));
            assert_eq!(storage.saves.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn interrupted_wait_absent_preserves_new_orphan_wait_behavior() {
        for persisted_parent in [false, true] {
            let inner = Arc::new(TestStorage::default());
            let mut parent = Session::new("no-durable-wait", "model");
            if persisted_parent {
                inner.save_session(&parent).await.unwrap();
            }
            let storage = Arc::new(InterruptedWaitStorage {
                inner: inner.clone(),
                read_error: false,
                saves: AtomicUsize::new(0),
            });
            let config = config_with_storage(storage.clone());
            let mut runtime = AgentRuntimeState::new("orphan-run");
            let before = Utc::now();
            let outcome = maybe_suspend_for_orphaned_children(&mut parent, &config, &mut runtime)
                .await
                .unwrap()
                .unwrap();
            assert!(outcome.should_break && !outcome.sent_complete);
            assert_eq!(storage.saves.load(Ordering::SeqCst), 1);
            let persisted = inner.load_session(&parent.id).await.unwrap().unwrap();
            let wait = persisted
                .agent_runtime_state
                .unwrap()
                .waiting_for_children
                .unwrap();
            assert_eq!(wait.child_session_ids, vec!["child-running"]);
            assert_eq!(wait.wait_for, ChildWaitPolicy::All);
            assert!(wait.registered_at >= before);
            assert_eq!(
                wait.timeout_at,
                Some(wait.registered_at + chrono::Duration::hours(6))
            );
            assert!(wait.registered_by_tool_call_id.is_none());
        }
    }

    #[tokio::test]
    async fn interrupted_wait_observation_fails_closed_on_read_error_or_replaced_parent() {
        for read_error in [true, false] {
            let inner = Arc::new(TestStorage::default());
            let mut parent = Session::new("observation-parent", "model");
            let mut replacement = parent.clone();
            replacement.created_at += chrono::Duration::nanoseconds(1);
            inner.save_session(&replacement).await.unwrap();
            let storage = Arc::new(InterruptedWaitStorage {
                inner,
                read_error,
                saves: AtomicUsize::new(0),
            });
            let config = config_with_storage(storage.clone());
            let original = serde_json::to_value(&parent).unwrap();
            let mut runtime = AgentRuntimeState::new("parent-run");
            let original_runtime = runtime.clone();
            let error = maybe_suspend_for_orphaned_children(&mut parent, &config, &mut runtime)
                .await
                .err()
                .expect("observation must not renew on uncertainty");
            assert!(matches!(error, AgentError::Tool(_)));
            assert!(!error.to_string().contains("private fixture source failure"));
            assert_eq!(serde_json::to_value(&parent).unwrap(), original);
            assert_eq!(runtime, original_runtime);
            assert_eq!(storage.saves.load(Ordering::SeqCst), 0);

            // Neither tagged nor untagged inherited waits can bypass a failed
            // observation and continue into terminal completion gates.
            for tagged in [true, false] {
                let mut live_wait = WaitingForChildrenState::for_children(
                    vec!["child-running".into()],
                    ChildWaitPolicy::All,
                    Utc::now(),
                );
                live_wait.registered_by_tool_call_id = tagged.then(|| "wait-call".into());
                runtime.waiting_for_children = Some(live_wait.clone());
                let error = maybe_suspend_for_orphaned_children(&mut parent, &config, &mut runtime)
                    .await
                    .err()
                    .expect("inherited wait observation must fail closed");
                assert!(matches!(error, AgentError::Tool(_)));
                assert_eq!(runtime.waiting_for_children.as_ref(), Some(&live_wait));
                assert_eq!(storage.saves.load(Ordering::SeqCst), 0);
            }
        }
    }

    #[tokio::test]
    async fn suspend_to_wait_for_bash_sets_reason_and_state() {
        // The suspend primitive must register the durable bash wait, stamp the
        // `runtime.suspend_reason` discriminant, and break the turn without
        // sending complete — mirroring suspend_to_wait_for_children. No
        // persistence is exercised here (None), keeping the test harness-free.
        let mut session = Session::new("s-bash", "model");
        let mut runtime_state = AgentRuntimeState::new("s-bash");

        let outcome = suspend_to_wait_for_bash(
            &mut session,
            &mut runtime_state,
            None,
            vec!["bg-1".to_string(), "bg-2".to_string()],
        )
        .await;

        assert!(outcome.should_break, "must break the turn");
        assert!(!outcome.sent_complete, "must not send complete");

        let wait = runtime_state
            .waiting_for_bash
            .expect("durable bash wait should be registered");
        assert_eq!(wait.bash_ids, vec!["bg-1".to_string(), "bg-2".to_string()]);
        assert_eq!(
            session
                .metadata
                .get("runtime.suspend_reason")
                .map(String::as_str),
            Some("waiting_for_bash"),
            "metadata reason must match the discriminant arm"
        );
    }

    #[tokio::test]
    async fn bash_safety_net_noop_when_already_waiting() {
        // A session already registered a bash wait must not re-suspend (and must
        // not even query the global shell registry), mirroring the children
        // safety net's already-waiting guard. This is the deterministic guard
        // path that does not depend on the process-global registry.
        let config = AgentLoopConfig::default();
        let mut session = Session::new("s-bash-waiting", "model");
        let mut runtime_state = AgentRuntimeState::new("s-bash-waiting");
        runtime_state.waiting_for_bash = Some(super::WaitingForBashState {
            conditions: None,
            bash_ids: vec!["bg-1".to_string()],
            registered_at: chrono::Utc::now(),
            timeout_at: None,
        });

        assert!(
            maybe_suspend_for_outstanding_bash(&mut session, &config, &mut runtime_state)
                .await
                .is_none(),
            "must not re-suspend when a bash wait is already registered"
        );
    }

    // ── Bash self-resume liveness tests (issue #84 Phase 2b) ──────────────

    struct StubBashPersistence;
    #[async_trait::async_trait]
    impl bamboo_domain::RuntimeSessionPersistence for StubBashPersistence {
        async fn save_runtime_session(&self, _session: &mut Session) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct RecordingBashResumeHook {
        calls: Arc<std::sync::Mutex<Vec<(String, Vec<String>)>>>,
    }
    impl crate::runtime::config::BashResumeHook for RecordingBashResumeHook {
        fn arrange_bash_self_resume(&self, session_id: String, bash_ids: Vec<String>) {
            self.calls
                .lock()
                .expect("hook mutex")
                .push((session_id, bash_ids));
        }
    }

    struct NoopBashResumeHook;
    impl crate::runtime::config::BashResumeHook for NoopBashResumeHook {
        fn arrange_bash_self_resume(&self, _: String, _: Vec<String>) {}
    }

    #[tokio::test]
    async fn bash_gate_arranges_self_resume_hook_on_suspend() {
        // Liveness proof (Blocker 2): when the gate suspends for outstanding
        // background bash, it MUST arrange a self-resume hook so the session
        // is always eventually resumed — no suspend-forever.
        let session_id = "s-bash-liveness";
        let mut config = AgentLoopConfig {
            persistence: Some(Arc::new(StubBashPersistence)),
            ..Default::default()
        };
        let hook = RecordingBashResumeHook {
            calls: Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        config.bash_resume_hook = Some(Arc::new(hook.clone()));

        let shell = bamboo_tools::tools::bash_runtime::spawn_background(
            "sleep 5",
            None,
            None,
            Some(session_id.to_string()),
            false,
            None,
        )
        .await
        .expect("spawn");

        let mut session = Session::new(session_id, "model");
        let mut runtime_state = AgentRuntimeState::new(session_id);
        let outcome =
            maybe_suspend_for_outstanding_bash(&mut session, &config, &mut runtime_state).await;
        let _ = shell.kill().await; // clean up first

        assert!(
            outcome.is_some(),
            "gate should suspend with a running shell"
        );
        assert!(
            runtime_state.waiting_for_bash.is_some(),
            "durable wait registered"
        );
        let calls = hook.calls.lock().expect("hook calls");
        assert_eq!(calls.len(), 1, "hook called exactly once");
        assert_eq!(calls[0].0, session_id);
        assert!(!calls[0].1.is_empty(), "hook received bash ids");
    }

    #[tokio::test]
    async fn bash_gate_no_suspend_when_all_shells_finished() {
        // Blocker 1: if all captured shells finish before the gate commits, the
        // gate returns None — no suspend-forever on a lost-wakeup.
        let session_id = "s-bash-toctou";
        let config = AgentLoopConfig {
            persistence: Some(Arc::new(StubBashPersistence)),
            bash_resume_hook: Some(Arc::new(NoopBashResumeHook)),
            ..Default::default()
        };

        let shell = bamboo_tools::tools::bash_runtime::spawn_background(
            "true",
            None,
            None,
            Some(session_id.to_string()),
            false,
            None,
        )
        .await
        .expect("spawn");

        // Wait for the shell to finish (bounded so the test never hangs).
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if shell.status() != "running" {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("test shell did not finish in 5s");
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        let mut session = Session::new(session_id, "model");
        let mut runtime_state = AgentRuntimeState::new(session_id);
        let outcome =
            maybe_suspend_for_outstanding_bash(&mut session, &config, &mut runtime_state).await;

        assert!(
            outcome.is_none(),
            "must not suspend when no shells are running"
        );
        assert!(
            runtime_state.waiting_for_bash.is_none(),
            "no bash wait registered"
        );
    }

    #[tokio::test]
    async fn bash_suspend_reason_matches_suspended_discriminant() {
        // Should-fix 2: the suspend_reason literal set by the write site
        // (suspend_to_wait_for_bash) MUST resolve to Suspended status in the
        // discriminant match — a future typo in either side is caught here.
        let mut session = Session::new("s-discriminant", "model");
        let mut runtime_state = AgentRuntimeState::new("s-discriminant");
        suspend_to_wait_for_bash(
            &mut session,
            &mut runtime_state,
            None,
            vec!["bg-1".to_string()],
        )
        .await;

        let reason = session
            .metadata
            .get("runtime.suspend_reason")
            .map(String::as_str);
        assert_eq!(reason, Some("waiting_for_bash"));

        // Mirrors the discriminant arms in run_pipeline. If the write site's
        // literal were changed, the assert_eq! above catches it. If a match arm
        // were renamed, this matches! fails — the reason would fall through to
        // the inert `_ => {}` and the session would wrongly complete.
        let produces_suspended = matches!(
            reason,
            Some("awaiting_clarification")
                | Some("awaiting_parent_approval")
                | Some("waiting_for_children")
                | Some("waiting_for_bash")
        );
        assert!(
            produces_suspended,
            "waiting_for_bash must be Suspended-producing"
        );
    }

    // ── Cancel-during-tool-execution (issue #30) ─────────────────────────
    //
    // The loop previously only checked cancellation BETWEEN rounds, so a cancel
    // issued *during* a long-running tool (up to parallel_batch_timeout_secs =
    // 300s, or per_tool_timeout_secs for a single tool like a 120s Bash command)
    // was ignored until the tool finished — the agent looked unresponsive to
    // cancel for up to minutes. The fix wraps the tool-execution await in
    // `handle_tool_calls_path` with a biased `select!` on the cancel token
    // (mirroring `stream/handler/consume.rs`). On cancel the in-flight tool
    // futures are dropped; the `Cancelled` error reuses the loop's existing
    // cancel classification (`map_turn_error_status`), so no new flow is added.

    use super::handle_tool_calls_path;
    use crate::runtime::runner::round_frame::RoundFrame;
    use crate::runtime::runner::tool_execution::execute_round_tool_calls;
    use crate::runtime::stream::handler::StreamHandlingOutput;
    use crate::runtime::task_context::TaskLoopContext;
    use bamboo_agent_core::tools::{
        FunctionCall, FunctionSchema, ToolCall, ToolExecutor, ToolResult, ToolSchema,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    /// Tool-executor probe. When `block` is set it sleeps far longer than any
    /// test will wait, so cancel must race a genuinely in-flight future (not the
    /// pre-execution setup). It flips `started` the instant execution begins so
    /// the test can fire cancel against real, in-progress execution.
    struct CancelProbeToolExecutor {
        block: bool,
        started: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl ToolExecutor for CancelProbeToolExecutor {
        async fn execute(
            &self,
            _call: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
            self.started.store(true, Ordering::SeqCst);
            if self.block {
                // Block far longer than the test will wait. When the biased
                // select! in handle_tool_calls_path drops this future on cancel,
                // the sleep is cancelled cooperatively.
                tokio::time::sleep(Duration::from_secs(120)).await;
            }
            Ok(ToolResult {
                success: true,
                result: "tool-result-123".to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "Read".to_string(),
                    description: "read tool".to_string(),
                    parameters: serde_json::json!({ "type": "object", "properties": {} }),
                },
            }]
        }
    }

    fn single_read_call() -> ToolCall {
        ToolCall {
            id: "call-read".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Read".to_string(),
                arguments: "{}".to_string(),
            },
        }
    }

    fn stream_output_with_tool_call(call: ToolCall) -> StreamHandlingOutput {
        StreamHandlingOutput {
            response_id: None,
            visible_message: None,
            content: String::new(),
            reasoning_content: String::new(),
            reasoning_signature: None,
            token_count: 0,
            tool_calls: vec![call],
            output_tokens: 0,
            thinking_tokens: 0,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 0,
            provider_usage: None,
            input_tokens: 0,
            provider_transcript_items: Vec::new(),
        }
    }

    #[tokio::test]
    async fn observation_admission_tightening_requires_intent_before_a_native_read() {
        use bamboo_domain::{
            PermissionAuditSnapshot, RootActorRuntimeWrite, SessionPermissionMode,
        };
        struct RefuseIntent(RootActorRuntimeWrite);
        #[async_trait::async_trait]
        impl bamboo_domain::RuntimeSessionPersistence for RefuseIntent {
            fn root_actor_writer(&self) -> Option<RootActorRuntimeWrite> {
                Some(self.0.clone())
            }
            async fn save_runtime_session(&self, _: &mut Session) -> std::io::Result<()> {
                unreachable!()
            }
            async fn checkpoint_runtime_session(&self, s: &mut Session) -> std::io::Result<()> {
                assert_eq!(
                    s.agent_runtime_state
                        .as_ref()
                        .unwrap()
                        .effective_permission_mode(),
                    SessionPermissionMode::Default
                );
                assert_eq!(
                    s.messages.last().unwrap().tool_calls.as_ref().unwrap()[0].id,
                    "call-read"
                );
                Err(std::io::Error::other("intent refused after tightening"))
            }
        }
        fn set_mode(s: &mut Session, mode: SessionPermissionMode, revision: u64) {
            s.agent_runtime_state
                .as_mut()
                .unwrap()
                .set_permission_mode(mode);
            let resolution = bamboo_domain::resolve_permission_mode(
                mode,
                bamboo_domain::PermissionMode::Default,
            );
            PermissionAuditSnapshot {
                audit_revision: revision,
                policy_revision: revision,
                resolution,
                executor_mapping: format!("bamboo_runtime:{}", resolution.effective.as_str()),
                transitioned_at: format!("2026-07-31T12:00:{revision:02}Z"),
            }
            .write_to(&mut s.metadata);
        }
        let mut session = Session::new("tighten", "model");
        session.agent_runtime_state = Some(AgentRuntimeState::new("run"));
        set_mode(&mut session, SessionPermissionMode::Auto, 1);
        let mut state = session.agent_runtime_state.clone().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("private.txt");
        std::fs::write(&path, "private").unwrap();
        session.set_workspace_path_meta(root.to_string_lossy().into_owned());
        let mut latest = session.clone();
        set_mode(&mut latest, SessionPermissionMode::Default, 2);
        let storage = Arc::new(TestStorage::default());
        storage.save_session(&session).await.unwrap();
        let config = AgentLoopConfig {
            storage: Some(storage.clone()),
            persistence: Some(Arc::new(RefuseIntent(RootActorRuntimeWrite {
                fence: bamboo_domain::ActorActivationFence {
                    schema_version: bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION,
                    actor_id: session.id.clone(),
                    activation_id: "a".into(),
                    attempt: 1,
                    run_id: "run".into(),
                    lease_owner: "worker".into(),
                    lease_epoch: 1,
                },
                created_at: session.created_at,
                conversation_generation: session.conversation_generation_observation(),
            }))),
            ..Default::default()
        };
        let tools: Arc<dyn ToolExecutor> = Arc::new(bamboo_tools::BuiltinToolExecutor::new());
        let (event_tx, mut rx) = mpsc::channel(8);
        let llm: Arc<dyn LLMProvider> = Arc::new(StubProvider);
        let frame = RoundFrame {
            model_name: "test-model",
            session_id: "tighten",
            round_id: "round",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        let mut call = single_read_call();
        call.function.arguments = serde_json::json!({"file_path": path}).to_string();
        use crate::runtime::runner::{
            streamed_reads::StreamReads, tool_execution::ToolPolicyGuard,
        };
        let guard = ToolPolicyGuard::default();
        let mut parts = bamboo_agent_core::ToolCallAccumulator::new();
        parts.update(call.clone());
        // The unconfirmed prefix already contains Done. A pending commit
        // can fund the private first pass, never a visible Read or baseline.
        use bamboo_llm::LLMChunk;
        let mut early = StreamReads::new(&config, &session, &tools, &guard).unwrap();
        let mut first = call.clone();
        let tail = first.function.arguments.split_off(1);
        let mut last = call.clone();
        last.id.clear();
        last.function.name.clear();
        last.function.arguments = tail;
        let mut stream = futures::stream::iter([
            Ok(LLMChunk::ToolCallsIndexed(vec![(0, first)])),
            Ok(LLMChunk::ToolCallsIndexed(vec![(0, last)])),
            Ok(LLMChunk::Done),
        ]);
        let mut prefix = Vec::new();
        crate::runtime::runner::observation::prepare_response(
            &mut stream,
            &mut prefix,
            Some(&mut early),
        )
        .await;
        assert_eq!(prefix.len(), 3);
        assert_eq!(early.completed.len(), 1);
        // Normal consumption sees the original frames again, not a second
        // permit to read or a speculative modification to the transcript.
        early.offer(parts.parts());
        early.drive().await;
        assert_eq!(early.completed.len(), 1);
        for suffix in [
            Ok(LLMChunk::ToolCalls(vec![{
                let mut write = call.clone();
                write.id = "write".into();
                write.function.name = "Write".into();
                write
            }])),
            Err(bamboo_llm::LLMError::RequestFailed("lost".into())),
        ] {
            let mut plan = StreamReads::new(&config, &session, &tools, &guard).unwrap();
            let mut stream =
                futures::stream::iter([Ok(LLMChunk::ToolCalls(vec![call.clone()])), suffix]);
            let mut prefix = Vec::new();
            crate::runtime::runner::observation::prepare_response(
                &mut stream,
                &mut prefix,
                Some(&mut plan),
            )
            .await;
            assert_eq!(prefix.len(), 2);
            assert!(plan.completed.is_empty());
        }
        assert!(
            !bamboo_tools::tools::read_tracker::has_read(&session.id, path.to_str().unwrap()).await
        );
        let loads = || storage.loads.load(std::sync::atomic::Ordering::Relaxed);
        let before = loads();
        let mut batch = StreamReads::new(&config, &session, &tools, &guard).unwrap();
        let mut second = call.clone();
        second.id = "second".into();
        parts.update(second);
        batch.offer(parts.parts());
        batch.drive().await;
        assert_eq!(batch.completed.len(), 2);
        assert_eq!(loads(), before + 1);
        // A later frame must see the revocation, even in the same stream.
        storage.save_session(&latest).await.unwrap();
        let mut third = call.clone();
        third.id = "third".into();
        parts.update(third);
        batch.offer(parts.parts());
        batch.drive().await;
        assert_eq!(loads(), before + 2);
        assert_eq!(batch.completed.len(), 2);
        let mut tightened = StreamReads::new(&config, &session, &tools, &guard).unwrap();
        tightened.offer(parts.parts());
        tightened.drive().await;
        assert!(tightened.completed.is_empty());

        let output = stream_output_with_tool_call(call);
        assert!(super::Observation::admit(&config, &tools, &session, &output).is_some());
        let result = handle_tool_calls_path(
            &frame,
            output,
            MetricsTokenUsage {
                prompt_tokens: 0,
                completion_tokens: 0,
                total_tokens: 0,
            },
            &mut session,
            &mut state,
            &mut crate::runtime::runner::tool_execution::ToolPolicyGuard::default(),
            &crate::runtime::config::AuxiliaryModelConfig::default(),
            "model",
            &mut None,
            &CancellationToken::new(),
            false,
            &super::RoundToolDispatch {
                host_tool_origin: None,
                desktop_error: None,
                reads: early.completed,
                mode: CapabilityLoadingMode::LegacyFullCatalog,
                catalog: tools.list_tools(),
                fallback_discovery: false,
                selection: Default::default(),
            },
            Some(&mut super::ObservationReceipt::default()),
        )
        .await;
        assert!(
            matches!(result, Err(AgentError::Tool(reason)) if reason.contains("intent refused after tightening"))
        );
        assert!(rx.try_recv().is_err());
        assert!(
            !bamboo_tools::tools::read_tracker::has_read(&session.id, path.to_str().unwrap()).await
        );
    }

    #[tokio::test]
    async fn cancel_interrupts_checkpointed_failure_on_a_full_event_channel() {
        let started = Arc::new(AtomicBool::new(false));
        let tools: Arc<dyn ToolExecutor> = Arc::new(CancelProbeToolExecutor {
            block: false,
            started: started.clone(),
        });
        let (event_tx, _event_rx) = mpsc::channel(1);
        event_tx
            .try_send(AgentEvent::Token {
                content: "queued".into(),
            })
            .unwrap();
        let llm: Arc<dyn LLMProvider> = Arc::new(StubProvider);
        let config = AgentLoopConfig {
            max_tool_calls_per_round: 1,
            ..Default::default()
        };
        let frame = RoundFrame {
            model_name: "test-model",
            session_id: "cancel-rejected",
            round_id: "round",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        let mut malformed = single_read_call();
        malformed.id = "broken".into();
        malformed.function.arguments = "{".into();
        let mut output = stream_output_with_tool_call(malformed);
        output.tool_calls.push(single_read_call());
        let mut session = Session::new("cancel-rejected", "model");
        let mut state = AgentRuntimeState::new(&session.id);
        let mut policy = crate::runtime::runner::tool_execution::ToolPolicyGuard::default();
        let auxiliary = crate::runtime::config::AuxiliaryModelConfig::default();
        let mut task = None;
        let cancel = CancellationToken::new();
        let dispatch = super::RoundToolDispatch {
            host_tool_origin: None,
            desktop_error: None,
            reads: Vec::new(),
            mode: CapabilityLoadingMode::LegacyFullCatalog,
            catalog: tools.list_tools(),
            fallback_discovery: false,
            selection: Default::default(),
        };
        {
            let pending = handle_tool_calls_path(
                &frame,
                output,
                MetricsTokenUsage {
                    prompt_tokens: 0,
                    completion_tokens: 0,
                    total_tokens: 0,
                },
                &mut session,
                &mut state,
                &mut policy,
                &auxiliary,
                "model",
                &mut task,
                &cancel,
                false,
                &dispatch,
                None,
            );
            tokio::pin!(pending);
            assert!(futures::poll!(&mut pending).is_pending());
            cancel.cancel();
            let result = tokio::time::timeout(Duration::from_secs(2), pending)
                .await
                .unwrap();
            assert!(matches!(result, Err(AgentError::Cancelled)));
        }
        assert_eq!(
            session.messages[0].metadata.as_ref().unwrap()["invalid_tool_calls"][0]["id"],
            "broken"
        );
        assert!(!started.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn tool_execution_cancel_returns_promptly() {
        // A long-running tool must NOT pin the loop after cancel. The probe
        // sleeps 120s; if cancel isn't honored *during* tool execution this test
        // would block until that sleep (or the batch timeout) — the outer
        // tokio::time::timeout turns that into a fast failure instead of a hang.
        let started = Arc::new(AtomicBool::new(false));
        let tools: Arc<dyn ToolExecutor> = Arc::new(CancelProbeToolExecutor {
            block: true,
            started: started.clone(),
        });
        let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(128);
        let llm: Arc<dyn LLMProvider> = Arc::new(StubProvider);
        let config = AgentLoopConfig::default();
        let mut session = Session::new("s-cancel", "model");
        let frame = RoundFrame {
            model_name: "test-model",
            session_id: "s-cancel",
            round_id: "r1",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        let auxiliary_models = crate::runtime::config::AuxiliaryModelConfig::default();
        let mut runtime_state = AgentRuntimeState::new("s-cancel");
        let mut task_context: Option<TaskLoopContext> = None;
        let cancel_token = CancellationToken::new();

        // Driver: wait until the tool has ACTUALLY started executing, then cancel
        // — guaranteeing cancel races a live in-flight tool, not pre-exec setup.
        let driver_started = started.clone();
        let driver_token = cancel_token.clone();
        let driver = tokio::spawn(async move {
            for _ in 0..500 {
                if driver_started.load(Ordering::SeqCst) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(
                driver_started.load(Ordering::SeqCst),
                "tool never started executing"
            );
            driver_token.cancel();
        });

        let t0 = std::time::Instant::now();
        let result = tokio::time::timeout(
            // Bounded well below the 120s tool sleep so a regression fails fast.
            Duration::from_secs(5),
            handle_tool_calls_path(
                &frame,
                stream_output_with_tool_call(single_read_call()),
                MetricsTokenUsage {
                    prompt_tokens: 0,
                    completion_tokens: 0,
                    total_tokens: 0,
                },
                &mut session,
                &mut runtime_state,
                &mut crate::runtime::runner::tool_execution::ToolPolicyGuard::default(),
                &auxiliary_models,
                "model",
                &mut task_context,
                &cancel_token,
                false,
                &super::RoundToolDispatch {
                    host_tool_origin: None,
                    desktop_error: None,
                    reads: Vec::new(),
                    mode: CapabilityLoadingMode::LegacyFullCatalog,
                    catalog: tools.list_tools(),
                    fallback_discovery: false,
                    selection: Default::default(),
                },
                None,
            ),
        )
        .await;
        let elapsed = t0.elapsed();
        let _ = driver.await;

        let inner = result.expect(
            "handle_tool_calls_path did not return within 5s — cancel not honored during tool execution",
        );
        assert!(
            matches!(inner, Err(AgentError::Cancelled)),
            "expected Err(AgentError::Cancelled), got {:?}",
            inner.as_ref().err()
        );
        // Cancel must be PROMPT — well under the 120s tool sleep and the 300s
        // batch timeout. `elapsed` is dominated by polling for the tool to start
        // (2ms cadence); cancel propagation itself is sub-millisecond.
        assert!(
            elapsed < Duration::from_secs(2),
            "cancel was not prompt (tool would otherwise block for ~120s): {:?}",
            elapsed
        );
    }

    #[tokio::test]
    async fn normal_tool_batch_completes_unchanged() {
        // No cancel: the batch must complete normally and record the tool result
        // — byte-identical healthy behavior. Tested at the `execute_round_tool_calls`
        // level (the exact future the select! wraps): its non-cancel arm is
        // literally `result = execute_round_tool_calls(...) => result?`, identical
        // to the previous `.await?`, so a clean healthy completion here proves the
        // wrapper does not perturb the non-cancelled path.
        let tools: Arc<dyn ToolExecutor> = Arc::new(CancelProbeToolExecutor {
            block: false,
            started: Arc::new(AtomicBool::new(false)),
        });
        let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(128);
        let llm: Arc<dyn LLMProvider> = Arc::new(StubProvider);
        let config = AgentLoopConfig::default();
        let mut session = Session::new("s-normal", "model");
        let frame = RoundFrame {
            model_name: "test-model",
            session_id: "s-normal",
            round_id: "r1",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        let tool_schemas = tools.list_tools();
        let effective_callable_set =
            crate::runtime::runner::tool_execution::legacy_effective_callable_set(&tool_schemas);
        let mut runtime_state = AgentRuntimeState::new("s-normal");
        let mut task_context: Option<TaskLoopContext> = None;

        let result = tokio::time::timeout(
            Duration::from_secs(10),
            execute_round_tool_calls(crate::runtime::runner::tool_execution::RoundToolExecution {
                tool_calls: std::slice::from_ref(&single_read_call()),
                frame: &frame,
                session: &mut session,
                runtime_state: &mut runtime_state,
                policy_guard: &mut crate::runtime::runner::tool_execution::ToolPolicyGuard::default(
                ),
                task_context: &mut task_context,
                // No compression model -> mid-turn compression short-circuits, so
                // the healthy path is exercised without any auxiliary LLM call.
                compression_model_name: None,
                tool_schemas: &tool_schemas,
                effective_callable_set: &effective_callable_set,
            }),
        )
        .await
        .expect("normal tool batch did not complete within 10s");

        let round_result = result.expect("normal batch should return Ok");
        assert!(!round_result.awaiting_clarification);
        assert!(!round_result.waiting_for_children);
        // The tool result must have been recorded as a tool message.
        assert!(
            session
                .messages
                .iter()
                .any(|m| m.role == bamboo_agent_core::Role::Tool
                    && m.content.contains("tool-result-123")),
            "expected a tool-result message, got {} message(s)",
            session.messages.len()
        );
    }

    // ── Mid-turn compression failure is best-effort, not a whole-turn retry (#238)
    //
    // A transient failure in the MID-TURN context-compression summarization call
    // (host summarizer LLM) used to propagate out of `execute_round_tool_calls`
    // via `?`, out of `handle_tool_calls_path`'s `result?`, and into the per-turn
    // retry loop. Because the assistant message (with its `tool_calls`) is
    // appended BEFORE tools run and tools execute one-by-one, that propagation
    // corrupted state: it aborted the not-yet-executed tool calls and — if the
    // error were classified retryable — re-ran the WHOLE turn, appending a SECOND
    // assistant message and re-billing the LLM. The fix makes mid-turn
    // compression infallible (log + degrade): the turn keeps running its
    // remaining tools with the uncompressed context, and the failure never
    // reaches the retry path.

    /// Tool executor that records execution order and forces STRICTLY sequential
    /// scheduling (so the mid-turn compression runs after EACH tool, never
    /// batched — the exact one-by-one path the bug lives in). `compact_context`
    /// is included so its post-execution tool result flips the session's manual
    /// compression flag, deterministically triggering the mid-turn summarization
    /// call without any token-budget arithmetic.
    struct RecordingSequentialExecutor {
        executed: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl ToolExecutor for RecordingSequentialExecutor {
        async fn execute(
            &self,
            call: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
            self.executed
                .lock()
                .unwrap()
                .push(call.function.name.clone());
            Ok(ToolResult {
                success: true,
                result: format!("result-of-{}", call.function.name),
                display_preference: None,
                images: Vec::new(),
            })
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            ["compact_context", "tool_b", "tool_c"]
                .iter()
                .map(|name| ToolSchema {
                    schema_type: "function".to_string(),
                    function: FunctionSchema {
                        name: name.to_string(),
                        description: "test tool".to_string(),
                        parameters: serde_json::json!({ "type": "object", "properties": {} }),
                    },
                })
                .collect()
        }

        // Force Sequential scheduling for every tool: Mutating + not
        // concurrency-safe => tools run one-by-one with a compression check
        // interleaved after each, never in a parallel batch.
        fn call_parallel_classification(
            &self,
            _call: &ToolCall,
        ) -> (bamboo_agent_core::tools::ToolMutability, bool) {
            (bamboo_agent_core::tools::ToolMutability::Mutating, false)
        }
    }

    /// Provider whose only job is to FAIL the mid-turn context-compression
    /// summarization call (identified by `request_purpose == "compression"`,
    /// set by `LlmSummarizer`) with a transient upstream error, counting the
    /// attempts. It is never asked to run a main-agent round here
    /// (`handle_tool_calls_path` consumes an already-produced `StreamHandlingOutput`),
    /// so `chat_stream` is a benign stub.
    struct FailingCompressionProvider {
        compression_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl LLMProvider for FailingCompressionProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }

        async fn chat_stream_with_options(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
            options: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            let purpose = options
                .and_then(|o| o.request_purpose.as_deref())
                .unwrap_or("");
            if purpose == "compression" {
                self.compression_calls.fetch_add(1, Ordering::SeqCst);
                // Transient failure: HTTP 500 / rate limit / timeout on the
                // summarization call. This is exactly the class of error the fix
                // downgrades to best-effort.
                return Err(LLMError::Api(
                    "http 500 transient upstream failure (compression summarization)".to_string(),
                ));
            }
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }
    }

    fn tool_call(id: &str, name: &str) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: "{}".to_string(),
            },
        }
    }

    #[tokio::test]
    async fn mid_turn_compression_failure_is_best_effort_and_does_not_retry_turn() {
        let compression_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let executed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

        let llm: Arc<dyn LLMProvider> = Arc::new(FailingCompressionProvider {
            compression_calls: compression_calls.clone(),
        });
        let tools: Arc<dyn ToolExecutor> = Arc::new(RecordingSequentialExecutor {
            executed: executed.clone(),
        });
        let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(128);

        // `background_model_name` set + no explicit summarization provider =>
        // the summarizer runs against `frame.llm` (our failing provider).
        let config = AgentLoopConfig {
            context_management: bamboo_config::ContextManagementConfig {
                strategy: bamboo_config::ContextManagementStrategy::Summary,
                ..Default::default()
            },
            model_name: Some("model".to_string()),
            background_model_name: Some("summarizer".to_string()),
            ..AgentLoopConfig::default()
        };

        let mut session = Session::new("s-compress-fail", "model");
        // Seed enough non-system history that `summary_source_messages` clears the
        // >= 3 message floor once compact_context's result is appended, so the
        // summarization call is genuinely attempted (and fails).
        session.add_message(Message::system("system"));
        session.add_message(Message::user("do the work"));
        session.add_message(Message::assistant("prior assistant turn".to_string(), None));
        session.add_message(Message::user("keep going"));

        let frame = RoundFrame {
            model_name: "test-model",
            session_id: "s-compress-fail",
            round_id: "r1",
            turn: 0,
            debug_enabled: false,
            event_tx: &event_tx,
            metrics_collector: None,
            config: &config,
            llm: &llm,
            tools: &tools,
        };
        let auxiliary_models = crate::runtime::config::AuxiliaryModelConfig::default();
        let mut runtime_state = AgentRuntimeState::new("s-compress-fail");
        let mut task_context: Option<TaskLoopContext> = None;
        let cancel_token = CancellationToken::new();

        // Assistant turn issues three tool calls; the FIRST is `compact_context`,
        // whose post-execution result trips the manual-compression flag so the
        // mid-turn summarization fires right after it — and fails transiently.
        let stream_output = StreamHandlingOutput {
            response_id: None,
            visible_message: None,
            content: String::new(),
            reasoning_content: String::new(),
            reasoning_signature: None,
            token_count: 0,
            tool_calls: vec![
                tool_call("call-compact", "compact_context"),
                tool_call("call-b", "tool_b"),
                tool_call("call-c", "tool_c"),
            ],
            output_tokens: 0,
            thinking_tokens: 0,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 0,
            provider_usage: None,
            input_tokens: 0,
            provider_transcript_items: Vec::new(),
        };

        let result = tokio::time::timeout(
            Duration::from_secs(10),
            handle_tool_calls_path(
                &frame,
                stream_output,
                MetricsTokenUsage {
                    prompt_tokens: 0,
                    completion_tokens: 0,
                    total_tokens: 0,
                },
                &mut session,
                &mut runtime_state,
                &mut crate::runtime::runner::tool_execution::ToolPolicyGuard::default(),
                &auxiliary_models,
                "model",
                &mut task_context,
                &cancel_token,
                false,
                &super::RoundToolDispatch {
                    host_tool_origin: None,
                    desktop_error: None,
                    reads: Vec::new(),
                    mode: CapabilityLoadingMode::LegacyFullCatalog,
                    catalog: tools.list_tools(),
                    fallback_discovery: false,
                    selection: Default::default(),
                },
                None,
            ),
        )
        .await
        .expect("handle_tool_calls_path did not return within 10s");

        // The transient compression failure must NOT surface as a turn error.
        // Without the fix it propagates as Err out of handle_tool_calls_path,
        // which run_pipeline's per-turn retry loop treats as a whole-turn failure
        // (re-appending a duplicate assistant message / re-billing). The retry is
        // gated on this Err, so proving Ok here proves the turn is not retried.
        let _outcome = result.expect(
            "mid-turn compression failure must be best-effort (Ok), not a whole-turn error/retry",
        );

        // The compression path was genuinely exercised and failed — else the test
        // would prove nothing.
        assert!(
            compression_calls.load(Ordering::SeqCst) >= 1,
            "mid-turn compression summarization must have been attempted (and failed)"
        );

        // (a) The turn kept running the REMAINING tools despite the failure — no
        // orphaned tool calls. Without the fix, execution aborts right after
        // compact_context and tool_b / tool_c never run.
        let ran = executed.lock().unwrap().clone();
        assert_eq!(
            ran,
            vec![
                "compact_context".to_string(),
                "tool_b".to_string(),
                "tool_c".to_string(),
            ],
            "all tools must execute in order despite the mid-turn compression failure"
        );

        // (b) Exactly ONE assistant message carries this turn's tool calls — no
        // duplicate from a whole-turn re-run.
        let assistant_turns = session
            .messages
            .iter()
            .filter(|m| {
                m.role == bamboo_agent_core::Role::Assistant
                    && m.tool_calls.as_ref().is_some_and(|calls| {
                        calls.iter().any(|c| c.function.name == "compact_context")
                    })
            })
            .count();
        assert_eq!(
            assistant_turns, 1,
            "exactly one assistant message must exist for the turn (no duplicate)"
        );

        // (c) Each tool produced exactly one tool-result message (no re-execution
        // / no duplicated results from a retried turn).
        for (id, name) in [
            ("call-compact", "compact_context"),
            ("call-b", "tool_b"),
            ("call-c", "tool_c"),
        ] {
            let count = session
                .messages
                .iter()
                .filter(|m| {
                    m.role == bamboo_agent_core::Role::Tool && m.tool_call_id.as_deref() == Some(id)
                })
                .count();
            assert_eq!(count, 1, "tool {name} must have exactly one result message");
        }
    }

    // ── Async Gold/Task eval cancel + abort-on-early-exit (issue #347) ────
    //
    // The runner spawns Gold/Task evaluations as detached tokio tasks and only
    // *drains* (awaits + applies) them on the normal post-loop path. On an early
    // return (cancellation / terminal-error / no-outcome) it used to simply drop
    // the `JoinHandle` — which DETACHES (not aborts) the task, so a run the user
    // cancelled kept running a full LLM eval request to completion (wasted spend)
    // and could fire a late event onto the already-ended stream. The fix threads
    // the run's cancel token into the spawned eval (a `select!` that resolves to
    // `None` on cancel) AND aborts any in-flight handle at every early return.

    struct AbortBeforeRoundHook;

    #[async_trait::async_trait]
    impl AgentHook for AbortBeforeRoundHook {
        fn point(&self) -> AgentHookPoint {
            AgentHookPoint::BeforeRound
        }

        async fn run(
            &self,
            _point: AgentHookPoint,
            _payload: &HookPayload,
            _session: &Session,
        ) -> HookResult {
            HookResult::Abort {
                reason: "injected before-round failure".to_string(),
            }
        }
    }

    struct EvalDropFlag(Arc<AtomicBool>);

    impl Drop for EvalDropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn seed_blocked_task_evaluation(
        session: &mut Session,
        state: &mut super::super::startup::LoopRunState,
    ) -> Arc<AtomicBool> {
        let now = chrono::Utc::now();
        session.set_task_list(bamboo_domain::TaskList {
            session_id: session.id.clone(),
            title: "Pending evaluator".to_string(),
            items: vec![bamboo_domain::TaskItem {
                id: "pending".to_string(),
                description: "wait".to_string(),
                status: bamboo_domain::TaskItemStatus::InProgress,
                ..bamboo_domain::TaskItem::default()
            }],
            created_at: now,
            updated_at: now,
        });
        session.set_task_list_version_meta("1");
        state.task_context = crate::runtime::task_context::TaskLoopContext::from_session(session);
        let request = crate::runtime::runner::task_lifecycle::build_async_task_evaluation_request(
            &state.task_context,
            session,
            &state.session_id,
            1,
            Some("fast-model"),
            None,
            crate::runtime::stream::handler::StreamTimeoutContext::new(
                bamboo_config::StreamTimeoutConfig::default(),
                Some("provider"),
                Some("fast-model"),
            ),
        )
        .expect("evaluation request")
        .expect("task context");
        state.task_evaluation.queued_request = super::QueuedEvaluation::new(
            request.clone(),
            Arc::new(StubProvider),
            request.model_name.clone(),
        );

        let dropped = Arc::new(AtomicBool::new(false));
        let drop_flag = EvalDropFlag(dropped.clone());
        let join_handle = tokio::spawn(async move {
            let _drop_flag = drop_flag;
            futures::future::pending::<
                Option<crate::runtime::runner::task_lifecycle::AsyncTaskEvaluationResult>,
            >()
            .await
        });
        state.task_evaluation.in_flight = Some(InFlightTaskEvaluation {
            request,
            metrics_started: Arc::new(AtomicBool::new(false)),
            metrics_terminal: Arc::new(AtomicBool::new(false)),
            join_handle,
        });
        dropped
    }

    /// A queued request must not combine its old model with a newly selected
    /// account. Drive the actual enqueue and pipeline dequeue paths.
    #[tokio::test]
    async fn queued_task_and_gold_keep_provider_and_model_paired_across_refresh() {
        use crate::runtime::config::{AuxiliaryModelConfig, GoldConfig, PromptMemoryFlags};
        use crate::runtime::runner::loop_execution::startup::InFlightGoldEvaluation;
        use bamboo_agent_core::GoldCheckpoint;
        use bamboo_domain::{ProviderModelRef, ReasoningEffort};
        use bamboo_llm::{LLMRequestOptions, ResolvedModel};
        use std::sync::atomic::AtomicBool;
        use std::sync::Mutex;
        use tokio_util::sync::CancellationToken;

        type Calls = Arc<Mutex<Vec<(String, String, String)>>>;
        type Efforts = Arc<Mutex<Vec<(String, Option<ReasoningEffort>)>>>;

        struct CaptureAux {
            account: &'static str,
            calls: Calls,
            efforts: Efforts,
        }

        #[async_trait::async_trait]
        impl LLMProvider for CaptureAux {
            fn queue_requires_current_route(&self) -> bool {
                true
            }
            async fn chat_stream(
                &self,
                _messages: &[Message],
                _tools: &[bamboo_agent_core::tools::ToolSchema],
                _max: Option<u32>,
                _model: &str,
            ) -> Result<LLMStream, LLMError> {
                panic!("auxiliary calls must carry request options")
            }

            async fn chat_stream_with_options(
                &self,
                _messages: &[Message],
                _tools: &[bamboo_agent_core::tools::ToolSchema],
                _max: Option<u32>,
                model: &str,
                options: Option<&LLMRequestOptions>,
            ) -> Result<LLMStream, LLMError> {
                let purpose = options
                    .and_then(|options| options.request_purpose.as_deref())
                    .unwrap_or("missing-purpose");
                self.calls.lock().unwrap().push((
                    self.account.into(),
                    model.into(),
                    purpose.into(),
                ));
                self.efforts.lock().unwrap().push((
                    purpose.to_string(),
                    options.and_then(|options| options.reasoning_effort),
                ));
                Err(LLMError::Auth("synthetic auxiliary refusal".into()))
            }
        }

        struct ExplicitlyRejected;

        #[async_trait::async_trait]
        impl LLMProvider for ExplicitlyRejected {
            fn known_pre_dispatch_error(&self) -> Option<LLMError> {
                Some(LLMError::Auth("synthetic explicit refusal".into()))
            }
            async fn chat_stream(
                &self,
                _: &[Message],
                _: &[bamboo_agent_core::tools::ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> Result<LLMStream, LLMError> {
                Err(LLMError::Auth("synthetic explicit refusal".into()))
            }
        }

        struct AliasProvider {
            inner: Arc<dyn LLMProvider>,
            identity: Arc<dyn LLMProvider>,
        }
        #[async_trait::async_trait]
        impl LLMProvider for AliasProvider {
            fn queue_requires_current_route(&self) -> bool {
                true
            }
            fn queued_route_identity(&self) -> bamboo_llm::provider::QueuedRouteIdentity {
                bamboo_llm::provider::QueuedRouteIdentity::Stable(self.identity.clone())
            }
            async fn chat_stream(
                &self,
                messages: &[Message],
                tools: &[bamboo_agent_core::tools::ToolSchema],
                max: Option<u32>,
                model: &str,
            ) -> Result<LLMStream, LLMError> {
                self.inner.chat_stream(messages, tools, max, model).await
            }
            async fn chat_stream_with_options(
                &self,
                messages: &[Message],
                tools: &[bamboo_agent_core::tools::ToolSchema],
                max: Option<u32>,
                model: &str,
                options: Option<&LLMRequestOptions>,
            ) -> Result<LLMStream, LLMError> {
                self.inner
                    .chat_stream_with_options(messages, tools, max, model, options)
                    .await
            }
        }

        // Default SDK implementations are deliberately opaque: a new wrapper
        // per resolution must preserve the pair saved at enqueue.
        struct SdkOpaque(Arc<dyn LLMProvider>);
        #[async_trait::async_trait]
        impl LLMProvider for SdkOpaque {
            async fn chat_stream(
                &self,
                m: &[Message],
                t: &[bamboo_agent_core::tools::ToolSchema],
                n: Option<u32>,
                model: &str,
            ) -> Result<LLMStream, LLMError> {
                self.0.chat_stream(m, t, n, model).await
            }
            async fn chat_stream_with_options(
                &self,
                m: &[Message],
                t: &[bamboo_agent_core::tools::ToolSchema],
                n: Option<u32>,
                model: &str,
                options: Option<&LLMRequestOptions>,
            ) -> Result<LLMStream, LLMError> {
                self.0
                    .chat_stream_with_options(m, t, n, model, options)
                    .await
            }
        }

        struct WaitForQueuedCalls(Calls);

        #[async_trait::async_trait]
        impl LLMProvider for WaitForQueuedCalls {
            async fn chat_stream(
                &self,
                _messages: &[Message],
                _tools: &[bamboo_agent_core::tools::ToolSchema],
                _max: Option<u32>,
                model: &str,
            ) -> Result<LLMStream, LLMError> {
                assert_eq!(model, "main-model");
                // Correct rejection sends nothing, so use a bounded wait.
                let _ = tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        if self.0.lock().unwrap().len() >= 2 {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await;
                Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::Token("synthetic complete".into())),
                    Ok(LLMChunk::Done),
                ])))
            }

            async fn chat_stream_with_options(
                &self,
                messages: &[Message],
                tools: &[bamboo_agent_core::tools::ToolSchema],
                max: Option<u32>,
                model: &str,
                options: Option<&LLMRequestOptions>,
            ) -> Result<LLMStream, LLMError> {
                let purpose = options.and_then(|value| value.request_purpose.as_deref());
                if let Some(purpose @ ("task_evaluation" | "gold_evaluation")) = purpose {
                    self.0
                        .lock()
                        .unwrap()
                        .push(("main".into(), model.into(), purpose.into()));
                    return Err(LLMError::Auth("synthetic auxiliary refusal".into()));
                }
                self.chat_stream(messages, tools, max, model).await
            }
        }

        let mut observations = Vec::new();
        for scenario in [
            "unchanged",
            "changed",
            "same_model_new_provider",
            "same_provider_new_model",
            "name_only",
            "provider_only",
            "unset",
            "explicit_gold_fast_changed",
            "rewrapped_same_effort",
            "rewrapped_new_effort",
            "explicit_rejected_then_valid",
            "same_identity_new_provider",
            "sdk_rewrapped_same_provider",
            "sdk_rewrapped_other_provider",
            "sdk_rewrapped_rejected",
        ] {
            let calls: Calls = Arc::new(Mutex::new(Vec::new()));
            let efforts: Efforts = Arc::new(Mutex::new(Vec::new()));
            let a: Arc<dyn LLMProvider> = Arc::new(CaptureAux {
                account: "fast-a",
                calls: calls.clone(),
                efforts: efforts.clone(),
            });
            let b: Arc<dyn LLMProvider> = Arc::new(CaptureAux {
                account: "fast-b",
                calls: calls.clone(),
                efforts: efforts.clone(),
            });
            let mut original = AuxiliaryModelConfig {
                fast_model_name: (!matches!(scenario, "provider_only" | "unset"))
                    .then(|| "model-a".into()),
                fast_model_provider: (!matches!(scenario, "name_only" | "unset"))
                    .then(|| a.clone()),
                ..Default::default()
            };
            if matches!(scenario, "rewrapped_same_effort" | "rewrapped_new_effort") {
                let reference = ProviderModelRef::new("fast-a", "model-a")
                    .with_reasoning_effort(ReasoningEffort::Low);
                original.fast_model_provider =
                    Some(ResolvedModel::from_ref(a.clone(), &reference).provider);
            }
            let alias_identity: Arc<dyn LLMProvider> = Arc::new(ExplicitlyRejected);
            let alias_b: Arc<dyn LLMProvider> = Arc::new(AliasProvider {
                inner: b.clone(),
                identity: alias_identity.clone(),
            });
            if scenario == "same_identity_new_provider" {
                original.fast_model_provider = Some(Arc::new(AliasProvider {
                    inner: a.clone(),
                    identity: alias_identity,
                }));
            }
            if scenario == "explicit_rejected_then_valid" {
                original.fast_model_provider = Some(Arc::new(ExplicitlyRejected));
            }
            if matches!(
                scenario,
                "sdk_rewrapped_same_provider"
                    | "sdk_rewrapped_other_provider"
                    | "sdk_rewrapped_rejected"
            ) {
                original.fast_model_provider = Some(Arc::new(SdkOpaque(a.clone())));
            }
            let main: Arc<dyn LLMProvider> = Arc::new(WaitForQueuedCalls(calls.clone()));
            let initial_task_provider = original
                .fast_model_provider
                .clone()
                .unwrap_or_else(|| main.clone());
            let initial_task_model = original
                .fast_model_name
                .as_deref()
                .unwrap_or("main-model")
                .to_string();
            let current = Arc::new(Mutex::new(original.clone()));
            let current_for_resolver = current.clone();
            let mut config = AgentLoopConfig {
                model_name: Some("main-model".into()),
                system_prompt: Some("synthetic system".into()),
                gold_config: Some(GoldConfig {
                    enabled: true,
                    model_name: (scenario == "explicit_gold_fast_changed")
                        .then(|| "explicit-gold".into()),
                    ..Default::default()
                }),
                auxiliary_model_resolver: Some(Arc::new(move || {
                    current_for_resolver.lock().unwrap().clone()
                })),
                prompt_memory_flags: PromptMemoryFlags {
                    project_prompt_injection: false,
                    relevant_recall: false,
                    relevant_recall_rerank: false,
                    project_first_dream: false,
                    ledger_agenda: false,
                },
                ..Default::default()
            };
            let initial_gold_provider = super::select_gold_evaluation_provider(
                &config,
                &main,
                original.fast_model_provider.as_ref(),
            );
            let initial_gold_model = config
                .gold_config
                .as_ref()
                .unwrap()
                .model_name
                .as_deref()
                .unwrap_or(&initial_task_model)
                .to_string();
            let mut session = Session::new("synthetic-queued-eval", "main-model");
            let mut state = e2e_loop_state(&session.id);
            state.model_name = "main-model".into();
            state.auxiliary_models = original;
            let _drop_flag = seed_blocked_task_evaluation(&mut session, &mut state);
            let existing = state.task_evaluation.in_flight.take().unwrap();
            existing.join_handle.abort();
            let _ = existing.join_handle.await;
            state.task_evaluation.in_flight = Some(InFlightTaskEvaluation {
                request: existing.request,
                metrics_started: Arc::new(AtomicBool::new(false)),
                metrics_terminal: Arc::new(AtomicBool::new(false)),
                join_handle: tokio::spawn(async { None }),
            });
            state.task_evaluation.queued_request = None;
            state.task_context.as_mut().unwrap().task_list_dirty = true;

            let gold_config = config.gold_config.as_ref().unwrap();
            let previous_gold =
                crate::runtime::gold_evaluation::build_async_gold_evaluation_request(
                    &state.task_context,
                    &session,
                    &session.id,
                    1,
                    Some("model-a"),
                    None,
                    GoldCheckpoint::PostRound,
                    gold_config,
                    crate::runtime::stream::handler::StreamTimeoutContext::default(),
                )
                .unwrap()
                .unwrap();
            state.gold_evaluation.in_flight = Some(InFlightGoldEvaluation {
                terminal_claimed: Arc::new(
                    crate::runtime::gold_evaluation::GoldEvaluationTerminal::default(),
                ),
                request: previous_gold,
                join_handle: tokio::spawn(async { None }),
            });
            let (tx, _rx) = mpsc::channel(128);
            super::spawn_task_evaluation_if_needed(
                1,
                &session,
                &tx,
                &config,
                &mut state,
                initial_task_provider,
                CancellationToken::new(),
            )
            .unwrap();
            super::spawn_gold_evaluation_if_needed(
                1,
                &session,
                &tx,
                &config,
                &mut state,
                initial_gold_provider,
                CancellationToken::new(),
            )
            .unwrap();
            assert_eq!(
                state
                    .task_evaluation
                    .queued_request
                    .as_ref()
                    .unwrap()
                    .request
                    .model_name,
                initial_task_model
            );
            assert_eq!(
                state
                    .gold_evaluation
                    .queued_request
                    .as_ref()
                    .unwrap()
                    .request
                    .model_name,
                initial_gold_model
            );
            tokio::time::timeout(Duration::from_secs(1), async {
                while !state
                    .task_evaluation
                    .in_flight
                    .as_ref()
                    .unwrap()
                    .join_handle
                    .is_finished()
                    || !state
                        .gold_evaluation
                        .in_flight
                        .as_ref()
                        .unwrap()
                        .join_handle
                        .is_finished()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("synthetic earlier evaluations should complete");

            match scenario {
                "changed" | "explicit_gold_fast_changed" | "explicit_rejected_then_valid" => {
                    *current.lock().unwrap() = AuxiliaryModelConfig {
                        fast_model_name: Some("model-b".into()),
                        fast_model_provider: Some(b.clone()),
                        ..Default::default()
                    };
                }
                "same_model_new_provider" => {
                    current.lock().unwrap().fast_model_provider = Some(b.clone());
                }
                "sdk_rewrapped_same_provider" | "sdk_rewrapped_other_provider" => {
                    let inner = if scenario == "sdk_rewrapped_same_provider" {
                        a.clone()
                    } else {
                        b.clone()
                    };
                    current.lock().unwrap().fast_model_provider = Some(Arc::new(SdkOpaque(inner)));
                }
                "sdk_rewrapped_rejected" => {
                    current.lock().unwrap().fast_model_provider =
                        Some(Arc::new(ExplicitlyRejected));
                }
                "same_identity_new_provider" => {
                    current.lock().unwrap().fast_model_provider = Some(alias_b.clone());
                }
                "same_provider_new_model" => {
                    current.lock().unwrap().fast_model_name = Some("model-b".into());
                }
                "rewrapped_same_effort" | "rewrapped_new_effort" => {
                    let effort = if scenario == "rewrapped_new_effort" {
                        ReasoningEffort::High
                    } else {
                        ReasoningEffort::Low
                    };
                    let reference =
                        ProviderModelRef::new("fast-a", "model-a").with_reasoning_effort(effort);
                    let replacement = ResolvedModel::from_ref(a.clone(), &reference).provider;
                    let mut current = current.lock().unwrap();
                    let old = current.fast_model_provider.as_ref().unwrap();
                    assert!(!Arc::ptr_eq(old, &replacement));
                    current.fast_model_provider = Some(replacement);
                }
                _ => {}
            }
            let outcome = super::run_pipeline(
                &mut session,
                &tx,
                main,
                Arc::new(AlwaysOkExecutor),
                &CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await;
            assert!(
                outcome.is_ok(),
                "the synthetic main loop should run: {outcome:?}"
            );
            let mut actual = calls.lock().unwrap().clone();
            actual.sort();
            let pair = |account: &str, model: &str| {
                vec![
                    (
                        account.to_string(),
                        model.to_string(),
                        "gold_evaluation".to_string(),
                    ),
                    (
                        account.to_string(),
                        model.to_string(),
                        "task_evaluation".to_string(),
                    ),
                ]
            };
            let expected = match scenario {
                "unchanged"
                | "rewrapped_same_effort"
                | "rewrapped_new_effort"
                | "same_identity_new_provider"
                | "sdk_rewrapped_same_provider"
                | "sdk_rewrapped_other_provider" => pair("fast-a", "model-a"),
                "name_only" => pair("main", "model-a"),
                "provider_only" => pair("fast-a", "main-model"),
                "unset" => pair("main", "main-model"),
                "explicit_gold_fast_changed" => vec![(
                    "main".into(),
                    "explicit-gold".into(),
                    "gold_evaluation".into(),
                )],
                _ => Vec::new(),
            };
            if matches!(scenario, "rewrapped_same_effort" | "rewrapped_new_effort") {
                let effort = ReasoningEffort::Low;
                let mut observed = efforts.lock().unwrap().clone();
                observed.sort_by(|a, b| a.0.cmp(&b.0));
                assert_eq!(
                    observed,
                    vec![
                        ("gold_evaluation".to_string(), Some(effort)),
                        ("task_evaluation".to_string(), Some(effort)),
                    ],
                    "the saved wrapper must retain its original policy for {scenario}"
                );
            }
            if scenario == "changed" {
                assert!(actual.is_empty(), "a changed route must not dispatch the queued model to any provider: {actual:?}");
                assert!(state.task_evaluation.in_flight.is_none());
                assert!(state.gold_evaluation.in_flight.is_none());
                state.auxiliary_models = current.lock().unwrap().clone();
                state.task_context.as_mut().unwrap().task_list_dirty = true;
                super::spawn_task_evaluation_if_needed(
                    2,
                    &session,
                    &tx,
                    &config,
                    &mut state,
                    b.clone(),
                    CancellationToken::new(),
                )
                .unwrap();
                super::spawn_gold_evaluation_if_needed(
                    2,
                    &session,
                    &tx,
                    &config,
                    &mut state,
                    b.clone(),
                    CancellationToken::new(),
                )
                .unwrap();
                tokio::time::timeout(Duration::from_secs(2), async {
                    while calls.lock().unwrap().len() < 2 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("new requests should use the refreshed provider");
                let mut later = calls.lock().unwrap().clone();
                later.sort();
                assert_eq!(
                    later,
                    vec![
                        ("fast-b".into(), "model-b".into(), "gold_evaluation".into()),
                        ("fast-b".into(), "model-b".into(), "task_evaluation".into()),
                    ],
                    "new work must use the refreshed complete pair"
                );
            }
            observations.push((scenario, actual, expected));
        }
        for (scenario, actual, expected) in observations {
            assert_eq!(actual, expected, "queued target mismatch for {scenario}");
        }
    }

    #[tokio::test]
    async fn before_round_hook_failure_aborts_task_eval_and_clears_latest_snapshot() {
        let mut session = Session::new("task-eval-before-round-hook", "model");
        let mut state = e2e_loop_state(&session.id);
        let dropped = seed_blocked_task_evaluation(&mut session, &mut state);
        let mut config = stop_hook_config(Arc::new(AbortBeforeRoundHook));
        config.model_name = Some("model".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        let result = super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(StubProvider),
            Arc::new(AlwaysOkExecutor),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await;

        assert!(result.is_err(), "BeforeRound abort must fail the run");
        assert!(state.task_evaluation.in_flight.is_none());
        assert!(state.task_evaluation.queued_request.is_none());
        assert!(
            dropped.load(Ordering::SeqCst),
            "evaluator future was aborted"
        );
    }

    #[tokio::test]
    async fn no_tool_finalize_hook_failure_aborts_task_eval_and_clears_latest_snapshot() {
        let mut session = Session::new("task-eval-no-tool-hook", "model");
        let mut state = e2e_loop_state(&session.id);
        let dropped = seed_blocked_task_evaluation(&mut session, &mut state);
        let mut config = stop_hook_config(Arc::new(AbortFinalizeHook));
        config.model_name = Some("model".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        let result = super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(CanonicalUsageProvider {
                prompt_tokens: 1,
                completion_tokens: 1,
                content: Some("final answer"),
            }),
            Arc::new(AlwaysOkExecutor),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await;

        assert!(
            result.is_err(),
            "BeforeFinalize abort must fail no-tool path"
        );
        assert!(state.task_evaluation.in_flight.is_none());
        assert!(state.task_evaluation.queued_request.is_none());
        assert!(
            dropped.load(Ordering::SeqCst),
            "evaluator future was aborted"
        );
    }

    #[tokio::test]
    async fn abort_while_waiting_for_auxiliary_permit_does_not_start_metric_row() {
        use bamboo_metrics::storage::MetricsStorage;

        let session_id = "task-eval-waiting-budget-cancel";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        collector.session_started(session_id, "model", Utc::now());
        let provider: Arc<dyn LLMProvider> = Arc::new(StubProvider);
        let held =
            crate::runtime::runner::auxiliary_budget::acquire(&provider, "fast-model", 1).await;

        let mut session = Session::new(session_id, "model");
        let mut state = e2e_loop_state(session_id);
        seed_blocked_task_evaluation(&mut session, &mut state);
        let (reset_tx, _reset_rx) = mpsc::channel(4);
        super::abort_in_flight_evaluations(&mut state, &reset_tx, "test_reset").await;
        let request = crate::runtime::runner::task_lifecycle::build_async_task_evaluation_request(
            &state.task_context,
            &session,
            session_id,
            1,
            Some("fast-model"),
            None,
            crate::runtime::stream::handler::StreamTimeoutContext::default(),
        )
        .expect("request builds")
        .expect("task context exists");
        state.metrics_collector = Some(collector);
        let (event_tx, _event_rx) = mpsc::channel(8);
        super::spawn_task_evaluation_request(
            &mut state,
            &event_tx,
            request,
            provider,
            CancellationToken::new(),
            1,
        );
        tokio::task::yield_now().await;
        let started = state
            .task_evaluation
            .in_flight
            .as_ref()
            .expect("evaluation waits")
            .metrics_started
            .clone();
        assert!(!started.load(Ordering::Acquire));

        super::abort_in_flight_evaluations(&mut state, &event_tx, "run_cancelled").await;
        drop(held);
        assert!(!started.load(Ordering::Acquire));
        assert!(state.task_evaluation.in_flight.is_none());
        assert!(state.task_evaluation.queued_request.is_none());

        let detail = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Some(detail) = storage
                    .session_detail(session_id)
                    .await
                    .expect("session metrics query")
                {
                    break detail;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session start metric persists");
        assert!(
            detail.rounds.is_empty(),
            "permit-wait cancellation must not create a started evaluator row"
        );
    }

    struct CompletedTaskEvaluationProvider;

    #[async_trait::async_trait]
    impl LLMProvider for CompletedTaskEvaluationProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            let call = bamboo_agent_core::tools::ToolCall {
                id: "completed-unharvested-evaluation".to_string(),
                tool_type: "function".to_string(),
                function: bamboo_agent_core::tools::FunctionCall {
                    name: "update_task_item".to_string(),
                    arguments: r#"{"item_id":"pending","status":"completed","notes":"verified"}"#
                        .to_string(),
                },
            };
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![call])),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    #[tokio::test]
    async fn task_evaluation_cannot_finish_an_unstarted_dependent() {
        use crate::runtime::runner::{task_lifecycle, tool_execution};
        use bamboo_agent_core::ToolResult;
        use bamboo_domain::TaskItemStatus;
        use bamboo_storage::{LockedSessionStore, SessionStoreV2};
        use serde_json::json;

        let id = "task-eval-prerequisite";
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
        let mut session = Session::new(id, "model");
        let plan = bamboo_tools::TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"a","content":"Draft outline","status":"in_progress"},
                {"id":"pending","content":"Proofread outline","status":"pending","dependsOn":["a"]}
            ]}),
            id,
        )
        .unwrap();
        session.set_task_list(plan);
        session.set_task_list_version_meta("1");
        store.save_session(&session).await.unwrap();
        let config = crate::runtime::config::AgentLoopConfig {
            persistence: Some(Arc::new(LockedSessionStore::new(store))),
            ..Default::default()
        };
        let mut state = e2e_loop_state(id);
        state.task_context = TaskLoopContext::from_session(&session);
        let (tx, mut rx) = mpsc::channel(16);
        let complete = |target: &str| {
            let mut call = tool_call(target, "Task");
            call.function.arguments =
                json!({"updates":[{"id":target,"status":"completed"}]}).to_string();
            call
        };
        let ack = ToolResult::text(true, "Validated");
        let rejected = tool_execution::maybe_handle_taskwrite(
            &complete("pending"),
            &ack,
            &mut session,
            id,
            &tx,
            &config,
            &mut state.task_context,
        )
        .await
        .unwrap();
        assert!(!rejected.success);
        assert!(rejected.result.contains("Resolve prerequisites"));

        let request = task_lifecycle::build_async_task_evaluation_request(
            &state.task_context,
            &session,
            id,
            1,
            Some("model"),
            None,
            Default::default(),
        )
        .unwrap()
        .unwrap();
        let result = task_lifecycle::execute_async_task_evaluation(
            request,
            Arc::new(CompletedTaskEvaluationProvider),
            tx.clone(),
            1,
            None,
            Arc::default(),
            Arc::default(),
        )
        .await;
        assert!(result.error.is_none());
        assert!(result.evaluation_result.needs_evaluation);
        state.task_evaluation.completed = Some(result);
        super::apply_completed_task_evaluation(&mut session, &tx, &config, &mut state).await;

        let reopen = || async {
            SessionStoreV2::new(directory.path().into())
                .await
                .unwrap()
                .load_session(id)
                .await
                .unwrap()
                .unwrap()
        };
        let saved = reopen().await;
        let plan = saved.task_list.as_ref().unwrap();
        assert_eq!(plan.items[1].status, TaskItemStatus::Pending);
        assert_eq!(
            plan.items
                .iter()
                .filter(|t| t.status == TaskItemStatus::Completed)
                .count(),
            0
        );
        assert_eq!(saved.task_list_version_meta().as_deref(), Some("1"));
        assert_eq!(state.task_context.as_ref().unwrap().version, 1);
        let mut evaluated = false;
        while let Ok(event) = rx.try_recv() {
            match event {
                AgentEvent::TaskEvaluationCompleted {
                    updates_count,
                    reasoning,
                    ..
                } => {
                    assert_eq!(updates_count, 0);
                    assert!(!reasoning.contains("pending -> completed"));
                    evaluated = true;
                }
                AgentEvent::TaskListUpdated { .. } => panic!("unexpected task update"),
                _ => {}
            }
        }
        assert!(evaluated);

        let accepted = tool_execution::maybe_handle_taskwrite(
            &complete("a"),
            &ack,
            &mut session,
            id,
            &tx,
            &config,
            &mut state.task_context,
        )
        .await
        .unwrap();
        assert!(accepted.success, "{}", accepted.result);
        let saved = reopen().await;
        let plan = saved.task_list.as_ref().unwrap();
        assert_eq!(plan.items[0].status, TaskItemStatus::Completed);
        assert_eq!(plan.items[1].status, TaskItemStatus::Pending);
        assert!(!TaskLoopContext::from_session(&saved)
            .unwrap()
            .is_all_completed());
    }

    #[tokio::test]
    async fn cleanup_harvests_finished_task_evaluation_without_false_cancellation() {
        use bamboo_metrics::storage::MetricsStorage;

        let session_id = "task-eval-finished-before-cleanup";
        let (_dir, collector, storage) = create_pipeline_metrics().await;
        collector.session_started(session_id, "model", Utc::now());

        let mut session = Session::new(session_id, "model");
        let mut state = e2e_loop_state(session_id);
        seed_blocked_task_evaluation(&mut session, &mut state);
        let (reset_tx, _reset_rx) = mpsc::channel(4);
        super::abort_in_flight_evaluations(&mut state, &reset_tx, "test_reset").await;

        let request = crate::runtime::runner::task_lifecycle::build_async_task_evaluation_request(
            &state.task_context,
            &session,
            session_id,
            1,
            Some("fast-model"),
            None,
            crate::runtime::stream::handler::StreamTimeoutContext::default(),
        )
        .expect("request builds")
        .expect("task context exists");
        let metrics_round_id = request.metrics_round_id.clone();
        state.metrics_collector = Some(collector);
        let (event_tx, mut event_rx) = mpsc::channel(16);
        super::spawn_task_evaluation_request(
            &mut state,
            &event_tx,
            request,
            Arc::new(CompletedTaskEvaluationProvider),
            CancellationToken::new(),
            1,
        );
        let metrics_started = state
            .task_evaluation
            .in_flight
            .as_ref()
            .expect("evaluation spawned")
            .metrics_started
            .clone();
        let metrics_terminal = state
            .task_evaluation
            .in_flight
            .as_ref()
            .expect("evaluation spawned")
            .metrics_terminal
            .clone();

        tokio::time::timeout(Duration::from_secs(1), async {
            while !state
                .task_evaluation
                .in_flight
                .as_ref()
                .expect("unharvested handle remains installed")
                .join_handle
                .is_finished()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("evaluator should finish before cleanup");
        assert!(metrics_started.load(Ordering::Acquire));
        assert!(!metrics_terminal.load(Ordering::Acquire));

        super::abort_in_flight_evaluations(&mut state, &event_tx, "run_completed").await;
        assert!(state.task_evaluation.in_flight.is_none());
        assert!(metrics_terminal.load(Ordering::Acquire));

        let mut started_events = 0;
        let mut completed_events = 0;
        let mut cancelled_events = 0;
        while let Ok(event) = event_rx.try_recv() {
            match event {
                AgentEvent::TaskEvaluationStarted { .. } => started_events += 1,
                AgentEvent::TaskEvaluationCompleted { .. } => completed_events += 1,
                AgentEvent::TaskEvaluationCancelled { .. } => cancelled_events += 1,
                _ => {}
            }
        }
        assert_eq!(started_events, 1);
        assert_eq!(completed_events, 1);
        assert_eq!(
            cancelled_events, 0,
            "a completed evaluator must not receive a duplicate cancellation event"
        );

        let detail = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(detail) = storage
                    .session_detail(session_id)
                    .await
                    .expect("session metrics query")
                {
                    if detail.rounds.len() == 1 && detail.rounds[0].completed_at.is_some() {
                        break detail;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("harvested evaluator terminal metric persists");
        let row = &detail.rounds[0];
        assert_eq!(row.round_id, metrics_round_id);
        assert_eq!(row.status, MetricsRoundStatus::Success);
        assert!(row.error.is_none());
        assert!(row.token_usage.prompt_tokens > 0);
        assert!(row.token_usage.completion_tokens > 0);
        assert_eq!(
            row.token_usage.total_tokens,
            row.token_usage
                .prompt_tokens
                .saturating_add(row.token_usage.completion_tokens)
        );
    }

    /// What the scripted main agent does on its SECOND round, once the Gold
    /// evaluation spawned after round 1 is genuinely in flight.
    #[derive(Clone, Copy)]
    enum SecondRoundBehavior {
        /// Block forever so the runner parks in its cancel-aware LLM stream; the
        /// test then fires `cancel` against a live in-flight eval.
        BlockForever,
        /// Return a non-retryable terminal error so `run_pipeline` takes the
        /// terminal-error early return WITHOUT the cancel token being cancelled —
        /// isolating the `abort_in_flight_evaluations` mechanism (the `select!`
        /// on the cancel token cannot fire here).
        TerminalError,
    }

    /// Round 1 emits a tool call so a tool round runs and, with the Gold loop
    /// enabled, a PostRound Gold evaluation is spawned at the end of the round.
    /// The Gold evaluation flips `gold_started`, then BLOCKS on `release`
    /// (simulating a slow LLM request) and sets `gold_completed` + signals
    /// `finished` ONLY if it is allowed to run past the block — so an aborted /
    /// cancelled eval leaves `gold_completed` false and never signals `finished`.
    struct EvalAbortProbeProvider {
        main_calls: std::sync::atomic::AtomicUsize,
        gold_started: Arc<AtomicBool>,
        gold_completed: Arc<AtomicBool>,
        release: Arc<tokio::sync::Notify>,
        finished: Arc<tokio::sync::Notify>,
        second_round: SecondRoundBehavior,
    }

    #[async_trait::async_trait]
    impl LLMProvider for EvalAbortProbeProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            // The runner dispatches via `chat_stream_ir`, whose default delegates
            // to `chat_stream_with_options`; this plain method is unused here.
            Ok(Box::pin(stream::iter(vec![Ok(LLMChunk::Done)])))
        }

        async fn chat_stream_with_options(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
            options: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            let purpose = options
                .and_then(|o| o.request_purpose.as_deref())
                .unwrap_or("agent_loop");

            if purpose == "gold_evaluation" {
                // Genuinely in-flight LLM eval: flag start, then block. On cancel
                // the spawn's `select!` drops this future; on a terminal-error
                // early exit `abort_in_flight_evaluations` aborts the task. Either
                // way the code below `release` never runs.
                self.gold_started.store(true, Ordering::SeqCst);
                self.release.notified().await;
                self.gold_completed.store(true, Ordering::SeqCst);
                self.finished.notify_one();
                let call = bamboo_agent_core::tools::ToolCall {
                    id: "gold-eval-async".to_string(),
                    tool_type: "function".to_string(),
                    function: bamboo_agent_core::tools::FunctionCall {
                        name: "report_gold_evaluation".to_string(),
                        arguments:
                            r#"{"decision":"achieved","confidence":"high","reasoning":"done"}"#
                                .to_string(),
                    },
                };
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::ToolCalls(vec![call])),
                    Ok(LLMChunk::Done),
                ])));
            }

            let n = self
                .main_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                // Round 1: a tool call → a tool round → PostRound Gold eval spawns.
                let call = bamboo_agent_core::tools::ToolCall {
                    id: "noop-1".to_string(),
                    tool_type: "function".to_string(),
                    function: bamboo_agent_core::tools::FunctionCall {
                        name: "noop".to_string(),
                        arguments: "{}".to_string(),
                    },
                };
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::ToolCalls(vec![call])),
                    Ok(LLMChunk::Done),
                ])));
            }

            // Round 2+: wait until the Gold eval is genuinely in flight so the
            // early-exit races a LIVE eval (not an unspawned task), then act.
            for _ in 0..2000 {
                if self.gold_started.load(Ordering::SeqCst) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            match self.second_round {
                SecondRoundBehavior::BlockForever => Ok(Box::pin(stream::pending())),
                SecondRoundBehavior::TerminalError => Err(LLMError::Auth(
                    "terminal error injected to exercise #347 abort".to_string(),
                )),
            }
        }
    }

    fn eval_abort_config() -> AgentLoopConfig {
        use crate::runtime::config::PromptMemoryFlags;
        AgentLoopConfig {
            gold_config: Some(crate::runtime::config::GoldConfig {
                enabled: true,
                auto_continue_enabled: true,
                post_round_evaluation_enabled: true,
                goal: Some("ship it".to_string()),
                max_auto_continuations: 3,
                ..crate::runtime::config::GoldConfig::default()
            }),
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            model_name: Some("model".to_string()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(5),
                ..Default::default()
            },
            ..AgentLoopConfig::default()
        }
    }

    #[tokio::test]
    async fn post_round_gold_defers_new_and_queued_requests_during_bash_wait() {
        let session = Session::new("gold-bash-wait", "model");
        let mut state = e2e_loop_state(&session.id);
        let mut config = eval_abort_config();
        let gold = config.gold_config.as_mut().unwrap();
        gold.auto_continue_enabled = false;
        gold.post_round_evaluation_enabled = false;
        let provider: Arc<dyn LLMProvider> = Arc::new(StubProvider);
        let cancel = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(16);

        let schedule = |turn, state: &mut _| {
            super::spawn_gold_evaluation_if_needed(
                turn,
                &session,
                &tx,
                &config,
                state,
                provider.clone(),
                cancel.clone(),
            )
            .unwrap();
        };
        let start_queued = |state: &mut _| {
            super::start_queued_gold_evaluation_if_idle(
                state,
                &session,
                &tx,
                provider.clone(),
                &config,
                cancel.clone(),
                1,
            );
        };

        schedule(0, &mut state);
        schedule(1, &mut state);
        let first = state.gold_evaluation.in_flight.take().unwrap();
        first.join_handle.abort();
        let _ = first.join_handle.await;

        state.runtime_state.waiting_for_bash = Some(super::WaitingForBashState::for_bash(
            vec!["running-command".into()],
            Utc::now(),
        ));
        schedule(2, &mut state);
        start_queued(&mut state);
        assert!(state.gold_evaluation.in_flight.is_none());
        let queued = state.gold_evaluation.queued_request.as_ref().unwrap();
        assert_eq!(queued.request.round_number, 2);

        state.runtime_state.waiting_for_bash = None;
        start_queued(&mut state);
        assert!(state.gold_evaluation.queued_request.is_none());
        let resumed = state.gold_evaluation.in_flight.as_ref().unwrap();
        assert_eq!(resumed.request.round_number, 2);
        super::abort_in_flight_evaluations(&mut state, &tx, "run_completed").await;
    }

    // The real evaluator runs under a real LocalTaskResources relay. The test
    // holds the handoff after the evaluator returns so cleanup deterministically
    // sees the same pending relay state as a delayed relay on another worker.
    #[tokio::test]
    async fn scoped_gold_route_rejection_and_cleanup_emit_one_terminal() {
        use crate::app_context::model_routing_test_support::CaptureProvider;
        use crate::runtime::gold_evaluation::{
            execute_async_gold_evaluation_with_terminal, AsyncGoldEvaluationRequest,
            GoldEvaluationTerminal,
        };
        use crate::runtime::runner::loop_execution::startup::InFlightGoldEvaluation;
        use bamboo_agent_core::GoldCheckpoint;
        use bamboo_domain::ProviderModelRef;
        use bamboo_llm::{Config, ProviderRegistry};
        use bamboo_tools::local_task_resources::spawn_cancellable;
        use tokio::sync::oneshot;

        let session_id = "scoped-gold-relay-race";
        let temp = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.provider = "gold-a".into();
        config.default_provider_instance = Some("gold-a".into());
        config.http_proxy = "http://127.0.0.1:9".into();
        config.https_proxy.clear();
        config.proxy_auth = None;
        config.provider_instances.insert(
            "gold-a".into(),
            serde_json::from_value(serde_json::json!({
                "provider_type":"openai", "enabled":true,
                "api_key":"synthetic-only", "base_url":"http://127.0.0.1:1",
                "model":"main-model", "runtime_models":["main-model", "explicit-gold"]
            }))
            .unwrap(),
        );
        let registry = Arc::new(
            ProviderRegistry::from_config(&config, temp.path().to_path_buf())
                .await
                .unwrap(),
        );
        let target = ProviderModelRef::new("gold-a", "explicit-gold");
        let (selected, origin) = registry.provider_for_model_with_origin(&target).unwrap();
        let live = Arc::new(RwLock::new(config));
        let capture = Arc::new(CaptureProvider::default());
        let guard = bamboo_llm::gold_admission::guarded_gold_target_with_origin(
            live.clone(),
            origin.unwrap(),
            target,
            selected,
            capture.clone(),
        );
        let held =
            crate::runtime::runner::auxiliary_budget::acquire(&guard, "explicit-gold", 1).await;
        let request = AsyncGoldEvaluationRequest {
            session_id: session_id.into(),
            round_number: 1,
            model_name: "explicit-gold".into(),
            timeout_context: crate::runtime::stream::handler::StreamTimeoutContext::default(),
            reasoning_effort: None,
            checkpoint: GoldCheckpoint::PostRound,
            session_snapshot: Session::new(session_id, "main-model"),
            task_context_snapshot: None,
            gold_config: crate::runtime::config::GoldConfig {
                enabled: true,
                ..Default::default()
            },
        };
        let (tx, mut rx) = mpsc::channel(8);
        let (returned_tx, returned_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let resources = bamboo_tools::LocalTaskResources::new(session_id, "test-run", Utc::now());
        let eval_request = request.clone();
        let eval_provider = guard.clone();
        let eval_tx = tx.clone();
        let terminal_claimed = Arc::new(GoldEvaluationTerminal::default());
        let eval_terminal_claimed = terminal_claimed.clone();
        let in_flight = resources
            .scope(async move {
                let join_handle = spawn_cancellable(async move {
                    let outcome = execute_async_gold_evaluation_with_terminal(
                        eval_request,
                        eval_provider,
                        eval_tx,
                        1,
                        eval_terminal_claimed,
                    )
                    .await;
                    let _ = returned_tx.send(outcome.is_err());
                    // The owner sees a pending scoped relay while this test gate
                    // holds the completed evaluation result before handoff.
                    let _ = release_rx.await;
                    Some(outcome)
                });
                InFlightGoldEvaluation {
                    request,
                    terminal_claimed,
                    join_handle,
                }
            })
            .await;
        let mut state = e2e_loop_state(session_id);
        state.gold_evaluation.in_flight = Some(in_flight);
        let started = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(started, AgentEvent::GoldEvaluationStarted { .. }));
        live.write()
            .await
            .provider_instances
            .get_mut("gold-a")
            .unwrap()
            .extra
            .insert("runtime_models".into(), serde_json::json!(["main-model"]));
        drop(held);
        let refused = tokio::time::timeout(Duration::from_secs(5), returned_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(refused && guard.local_dispatch_refused());
        assert!(!state
            .gold_evaluation
            .in_flight
            .as_ref()
            .unwrap()
            .join_handle
            .is_finished());

        // Simulate the owning run terminating while its scoped relay has not
        // finished reporting the already locally refused evaluation.
        super::abort_in_flight_evaluations(&mut state, &tx, "run_cancelled").await;
        drop(release_tx);
        resources.close_and_drain().await.unwrap();
        assert!(
            capture.requests.lock().unwrap().is_empty(),
            "no provider dispatch"
        );
        let mut reasons = Vec::new();
        while let Ok(event) = rx.try_recv() {
            match event {
                AgentEvent::GoldEvaluationCancelled { reason, .. } => reasons.push(reason),
                AgentEvent::GoldEvaluationCompleted { .. } => panic!("refusal is not a verdict"),
                _ => {}
            }
        }
        assert_eq!(
            reasons.len(),
            1,
            "one Gold terminal even when relay and cleanup race: {reasons:?}"
        );
        assert!(matches!(
            reasons[0].as_str(),
            "route_rejected" | "run_cancelled"
        ));
    }

    #[tokio::test]
    async fn cleanup_harvests_finished_gold_evaluation_without_false_cancellation() {
        let session_id = "gold-eval-finished-before-cleanup";
        let mut state = e2e_loop_state(session_id);
        let checkpoint = bamboo_agent_core::GoldCheckpoint::PostRound;
        let request = crate::runtime::gold_evaluation::AsyncGoldEvaluationRequest {
            session_id: session_id.to_string(),
            round_number: 1,
            model_name: "fast".to_string(),
            reasoning_effort: None,
            checkpoint,
            timeout_context: crate::runtime::stream::handler::StreamTimeoutContext::default(),
            session_snapshot: Session::new(session_id, "model"),
            task_context_snapshot: None,
            gold_config: crate::runtime::config::GoldConfig::default(),
        };
        let result = crate::runtime::gold_evaluation::AsyncGoldEvaluationResult {
            round_number: 1,
            model_name: "fast".to_string(),
            evaluation_result: crate::runtime::gold_evaluation::GoldEvaluationResult {
                checkpoint,
                iteration: 1,
                decision: bamboo_agent_core::GoldDecision::Continue,
                confidence: bamboo_agent_core::GoldConfidence::High,
                reasoning: "complete".to_string(),
                missing_information: Vec::new(),
                next_action: None,
                prompt_tokens: 1,
                completion_tokens: 1,
            },
        };
        let (tx, mut rx) = mpsc::channel(8);
        tx.send(AgentEvent::GoldEvaluationStarted {
            session_id: session_id.to_string(),
            checkpoint,
            iteration: 1,
        })
        .await
        .expect("started event");
        tx.send(AgentEvent::GoldEvaluationCompleted {
            session_id: session_id.to_string(),
            checkpoint,
            iteration: 1,
            decision: bamboo_agent_core::GoldDecision::Continue,
            confidence: bamboo_agent_core::GoldConfidence::High,
            reasoning: "complete".to_string(),
        })
        .await
        .expect("completed event");
        state.gold_evaluation.in_flight = Some(super::super::startup::InFlightGoldEvaluation {
            terminal_claimed: Arc::new(
                crate::runtime::gold_evaluation::GoldEvaluationTerminal::default(),
            ),
            request,
            join_handle: tokio::spawn(async move { Some(Ok(result)) }),
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while !state
                .gold_evaluation
                .in_flight
                .as_ref()
                .expect("unharvested Gold handle")
                .join_handle
                .is_finished()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Gold evaluator should finish before cleanup");

        super::abort_in_flight_evaluations(&mut state, &tx, "run_completed").await;
        assert!(state.gold_evaluation.in_flight.is_none());
        let mut started = 0;
        let mut completed = 0;
        let mut cancelled = 0;
        while let Ok(event) = rx.try_recv() {
            match event {
                AgentEvent::GoldEvaluationStarted { .. } => started += 1,
                AgentEvent::GoldEvaluationCompleted { .. } => completed += 1,
                AgentEvent::GoldEvaluationCancelled { .. } => cancelled += 1,
                _ => {}
            }
        }
        assert_eq!(started, 1);
        assert_eq!(completed, 1);
        assert_eq!(
            cancelled, 0,
            "a completed Gold evaluator must not receive a contradictory cancellation"
        );
    }

    /// A run the user CANCELS with a Gold evaluation in flight must not run that
    /// eval's LLM request to completion. Drives the real `run_pipeline`: the eval
    /// blocks mid-request, the run is cancelled, and after the pipeline returns
    /// `Cancelled` the eval is released — it must NOT complete (its future was
    /// dropped at the cancel point), so `finished` never fires.
    #[tokio::test]
    async fn cancelled_run_does_not_complete_in_flight_gold_eval() {
        let gold_started = Arc::new(AtomicBool::new(false));
        let gold_completed = Arc::new(AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(tokio::sync::Notify::new());
        let llm: Arc<dyn LLMProvider> = Arc::new(EvalAbortProbeProvider {
            main_calls: std::sync::atomic::AtomicUsize::new(0),
            gold_started: gold_started.clone(),
            gold_completed: gold_completed.clone(),
            release: release.clone(),
            finished: finished.clone(),
            second_round: SecondRoundBehavior::BlockForever,
        });
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = eval_abort_config();
        let mut session = Session::new("session-eval-cancel", "model");
        let mut state = e2e_loop_state("session-eval-cancel");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let cancel = CancellationToken::new();

        // Driver: cancel only once the Gold eval is genuinely in flight.
        let driver_started = gold_started.clone();
        let driver_token = cancel.clone();
        let driver = tokio::spawn(async move {
            for _ in 0..2000 {
                if driver_started.load(Ordering::SeqCst) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            driver_token.cancel();
        });

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            super::run_pipeline(
                &mut session,
                &tx,
                llm,
                tools,
                &cancel,
                &mut config,
                &mut state,
            ),
        )
        .await
        .expect("run_pipeline did not return within 5s after cancel");
        let _ = driver.await;

        assert!(
            matches!(result, Err(AgentError::Cancelled)),
            "cancelled run must return Cancelled, got {result:?}"
        );
        assert!(
            gold_started.load(Ordering::SeqCst),
            "the Gold eval must have been genuinely in flight (else nothing was tested)"
        );
        assert!(
            state.gold_evaluation.in_flight.is_none(),
            "the in-flight Gold eval slot must be cleared on the cancel early-exit"
        );

        // Release the eval; a dropped/aborted future can never reach completion,
        // so `finished` must NOT fire.
        release.notify_one();
        let finished_within =
            tokio::time::timeout(Duration::from_millis(500), finished.notified()).await;
        assert!(
            finished_within.is_err(),
            "cancelled Gold eval kept running to completion (spend not stopped)"
        );
        assert!(
            !gold_completed.load(Ordering::SeqCst),
            "cancelled Gold eval must not complete its LLM request"
        );
    }

    /// A run that hits a TERMINAL ERROR with a Gold evaluation in flight must
    /// ABORT that eval on the early return — the cancel token is NOT cancelled
    /// here, so this isolates `abort_in_flight_evaluations` (the `select!` on the
    /// token cannot help). Removing the abort call makes this test fail: the
    /// detached eval would wake on `release` and complete, firing `finished`.
    #[tokio::test]
    async fn terminal_error_aborts_in_flight_gold_eval() {
        let gold_started = Arc::new(AtomicBool::new(false));
        let gold_completed = Arc::new(AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(tokio::sync::Notify::new());
        let llm: Arc<dyn LLMProvider> = Arc::new(EvalAbortProbeProvider {
            main_calls: std::sync::atomic::AtomicUsize::new(0),
            gold_started: gold_started.clone(),
            gold_completed: gold_completed.clone(),
            release: release.clone(),
            finished: finished.clone(),
            second_round: SecondRoundBehavior::TerminalError,
        });
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(AlwaysOkExecutor);
        let mut config = eval_abort_config();
        let mut session = Session::new("session-eval-terminal", "model");
        let mut state = e2e_loop_state("session-eval-terminal");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        // Never cancelled: the terminal error, not a cancel, drives the early exit.
        let cancel = CancellationToken::new();

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            super::run_pipeline(
                &mut session,
                &tx,
                llm,
                tools,
                &cancel,
                &mut config,
                &mut state,
            ),
        )
        .await
        .expect("run_pipeline did not return within 5s");

        assert!(
            matches!(result, Err(AgentError::LLMNonRetryable(_))),
            "the injected authentication error must remain terminal, got {result:?}"
        );
        assert!(
            !cancel.is_cancelled(),
            "this test must NOT rely on cancellation — it isolates the abort path"
        );
        assert!(
            gold_started.load(Ordering::SeqCst),
            "the Gold eval must have been genuinely in flight (else nothing was tested)"
        );
        assert!(
            state.gold_evaluation.in_flight.is_none(),
            "the in-flight Gold eval slot must be aborted+cleared on the terminal early-exit"
        );
        let mut saw_cancelled = false;
        while let Ok(event) = rx.try_recv() {
            if matches!(
                event,
                AgentEvent::GoldEvaluationCancelled { ref reason, .. }
                    if reason == "terminal_error"
            ) {
                saw_cancelled = true;
            }
        }
        assert!(
            saw_cancelled,
            "an observed evaluation start must receive an explicit terminal cancellation event"
        );

        // Release the (aborted) eval and confirm it does NOT complete. Without the
        // abort, the detached eval would wake here and fire `finished`.
        release.notify_one();
        let finished_within =
            tokio::time::timeout(Duration::from_millis(500), finished.notified()).await;
        assert!(
            finished_within.is_err(),
            "in-flight Gold eval was detached, not aborted, on the terminal early-exit (#347)"
        );
        assert!(
            !gold_completed.load(Ordering::SeqCst),
            "aborted Gold eval must not complete its LLM request"
        );
    }

    /// The normal-finalization seam is not an auxiliary-evaluation barrier. It
    /// aborts a blocked evaluation, drops the coalesced queued snapshot, and
    /// emits a terminal lifecycle event without polling the blocked future.
    #[tokio::test]
    async fn abort_helper_is_nonblocking_for_completion_and_suspension() {
        let mut session = Session::new("session-eval-complete", "model");
        let mut state = e2e_loop_state("session-eval-complete");
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let request = crate::runtime::gold_evaluation::AsyncGoldEvaluationRequest {
            session_id: session.id.clone(),
            round_number: 1,
            model_name: "fast".to_string(),
            reasoning_effort: None,
            checkpoint: bamboo_agent_core::GoldCheckpoint::PostRound,
            timeout_context: crate::runtime::stream::handler::StreamTimeoutContext::default(),
            session_snapshot: session.clone(),
            task_context_snapshot: None,
            gold_config: crate::runtime::config::GoldConfig::default(),
        };
        state.gold_evaluation.in_flight = Some(super::super::startup::InFlightGoldEvaluation {
            terminal_claimed: Arc::new(
                crate::runtime::gold_evaluation::GoldEvaluationTerminal::default(),
            ),
            request: request.clone(),
            join_handle: tokio::spawn(std::future::pending()),
        });
        state.gold_evaluation.queued_request = super::QueuedEvaluation::new(
            request.clone(),
            Arc::new(StubProvider),
            request.model_name.clone(),
        );

        tokio::time::timeout(
            Duration::from_millis(100),
            super::abort_in_flight_evaluations(&mut state, &tx, "run_completed"),
        )
        .await
        .expect("normal finalization waited for the blocked Gold evaluation");

        assert!(state.gold_evaluation.in_flight.is_none());
        assert!(state.gold_evaluation.queued_request.is_none());
        let mut saw_cancelled = false;
        while let Ok(event) = rx.try_recv() {
            if matches!(
                event,
                AgentEvent::GoldEvaluationCancelled { ref reason, .. }
                    if reason == "run_completed"
            ) {
                saw_cancelled = true;
            }
        }
        assert!(saw_cancelled);

        // waiting_for_children / awaiting_clarification both converge on the
        // same post-loop suspension finalizer (`runtime.suspend_reason` selects
        // this reason). Exercise that seam with another blocked request.
        state.gold_evaluation.in_flight = Some(super::super::startup::InFlightGoldEvaluation {
            terminal_claimed: Arc::new(
                crate::runtime::gold_evaluation::GoldEvaluationTerminal::default(),
            ),
            request: request.clone(),
            join_handle: tokio::spawn(std::future::pending()),
        });
        tokio::time::timeout(
            Duration::from_millis(100),
            super::abort_in_flight_evaluations(&mut state, &tx, "run_suspended"),
        )
        .await
        .expect("suspension finalization waited for the blocked Gold evaluation");
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::GoldEvaluationCancelled { reason, .. })
                if reason == "run_suspended"
        ));
        // Keep the session alive through the assertion: the finalizer must not
        // require or mutate it to stop auxiliary work.
        session.metadata.insert("verified".into(), "true".into());
    }

    // ---- Guardian final-message review context (issue #400) ----

    /// A guardian spawner stub that, like [`MockGuardianSpawner`], returns a
    /// canned child id, but also records every review prompt it was handed —
    /// letting tests assert on the guardian's review INPUT (what the reviewer
    /// actually sees) rather than just its spawn/suspend side effects.
    struct RecordingGuardianSpawner {
        child_id: String,
        prompts: Arc<std::sync::Mutex<Vec<String>>>,
    }
    #[async_trait::async_trait]
    impl GuardianSpawner for RecordingGuardianSpawner {
        async fn spawn_guardian_review(
            &self,
            _parent_session: &Session,
            review_prompt: String,
            _model: String,
            _disabled_tools: Option<std::collections::BTreeSet<String>>,
        ) -> Result<String, String> {
            self.prompts.lock().unwrap().push(review_prompt);
            Ok(self.child_id.clone())
        }
    }

    /// Guardian-only config (NO goal loop) wired to a [`RecordingGuardianSpawner`]
    /// so the test can inspect the prompt the reviewer was actually given.
    fn guardian_only_config_with_recorder(
        max_reviews: u32,
    ) -> (AgentLoopConfig, Arc<std::sync::Mutex<Vec<String>>>) {
        let prompts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let spawner: Arc<dyn GuardianSpawner> = Arc::new(RecordingGuardianSpawner {
            child_id: "guardian-child".to_string(),
            prompts: prompts.clone(),
        });
        let config = AgentLoopConfig {
            guardian_config: Some(GuardianConfig {
                enabled: true,
                model_name: Some("guardian-test-model".to_string()),
                max_reviews,
            }),
            guardian_spawner: Some(spawner),
            ..Default::default()
        };
        (config, prompts)
    }

    /// Guardian + autonomous goal loop, wired to a [`RecordingGuardianSpawner`]
    /// (a peer to [`guardian_and_gold_config`] used elsewhere in this module,
    /// but with a spawner that records prompts instead of just a canned id).
    fn guardian_and_gold_config_with_recorder(
        max_reviews: u32,
    ) -> (
        crate::runtime::config::AgentLoopConfig,
        Arc<std::sync::Mutex<Vec<String>>>,
    ) {
        let prompts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let spawner: Arc<dyn GuardianSpawner> = Arc::new(RecordingGuardianSpawner {
            child_id: "guardian-child".to_string(),
            prompts: prompts.clone(),
        });
        let config = crate::runtime::config::AgentLoopConfig {
            gold_config: Some(crate::runtime::config::GoldConfig {
                enabled: true,
                auto_continue_enabled: true,
                goal: Some("finish the task".to_string()),
                max_auto_continuations: 3,
                ..crate::runtime::config::GoldConfig::default()
            }),
            guardian_config: Some(GuardianConfig {
                enabled: true,
                model_name: Some("guardian-test-model".to_string()),
                max_reviews,
            }),
            guardian_spawner: Some(spawner),
            ..crate::runtime::config::AgentLoopConfig::default()
        };
        (config, prompts)
    }

    const GUARDIAN_FINAL_MESSAGE_HEADER: &str = "## Agent's final message";

    /// Direct unit coverage of [`build_guardian_review_prompt`]: real content is
    /// folded into the prompt under its own section.
    #[test]
    fn guardian_review_prompt_includes_final_assistant_content() {
        let config = AgentLoopConfig::default();
        let prompt = build_guardian_review_prompt(
            &None,
            &config,
            Some("Final handoff: shipped the fix and ran the tests."),
        );
        assert!(prompt.contains(GUARDIAN_FINAL_MESSAGE_HEADER));
        assert!(prompt.contains("Final handoff: shipped the fix and ran the tests."));
    }

    /// `None` (already-persisted / goal-loop case) adds nothing.
    #[test]
    fn guardian_review_prompt_omits_section_when_content_is_none() {
        let config = AgentLoopConfig::default();
        let prompt = build_guardian_review_prompt(&None, &config, None);
        assert!(!prompt.contains(GUARDIAN_FINAL_MESSAGE_HEADER));
    }

    /// Whitespace-only content must not add a stray, empty context block.
    #[test]
    fn guardian_review_prompt_omits_section_when_content_is_blank() {
        let config = AgentLoopConfig::default();
        let prompt = build_guardian_review_prompt(&None, &config, Some("   \n\t  "));
        assert!(!prompt.contains(GUARDIAN_FINAL_MESSAGE_HEADER));
    }

    /// THE fix (issue #400): in the guardian-only configuration (no goal loop),
    /// the final assistant message is deferred out of the session transcript to
    /// avoid a resumed-turn re-emit (see `handle_no_tool_calls`). Before this
    /// fix the guardian reviewer never saw that content at all. Now it must
    /// reach the reviewer as read-only review context, while the invariant that
    /// motivated the deferral — the message is NOT in the transcript at the
    /// suspend point — must still hold.
    #[tokio::test]
    async fn guardian_only_review_context_includes_final_content_without_persisting_it() {
        let mut session = Session::new("s400-guardian-only", "model");
        let (config, prompts) = guardian_only_config_with_recorder(2);
        let mut runtime_state = AgentRuntimeState::new("s400-guardian-only".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        let final_text = "Final handoff: implemented the feature and verified with cargo test.";
        let outcome = super::handle_no_tool_calls(
            final_text.to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "s400-guardian-only",
            &config,
            &None,
            "model",
            1,
            Arc::new(StubProvider),
        )
        .await
        .unwrap();

        // The guardian engaged: suspended on the reviewer verdict rather than
        // completing outright.
        assert!(outcome.should_break);
        assert!(!outcome.sent_complete);
        assert!(runtime_state.waiting_for_children.is_some());

        // Invariant preserved: with no goal loop active, the final assistant
        // message must NOT be appended to the session transcript before/at the
        // guardian suspend point (this is what avoids the resumed-turn re-emit).
        assert!(
            session.messages.is_empty(),
            "the deferred final message must not be persisted into the transcript \
             at the guardian suspend point, got {:?}",
            session.messages
        );

        // But the guardian's review INPUT must include it as read-only context.
        let recorded = prompts.lock().unwrap();
        assert_eq!(recorded.len(), 1, "exactly one review was spawned");
        assert!(
            recorded[0].contains(GUARDIAN_FINAL_MESSAGE_HEADER),
            "guardian review prompt must include the final-message section:\n{}",
            recorded[0]
        );
        assert!(
            recorded[0].contains(final_text),
            "guardian review prompt must include the agent's actual final content:\n{}",
            recorded[0]
        );
    }

    /// Counterpart: with an autonomous goal loop ALSO active, the final
    /// assistant message is already appended to the session transcript before
    /// the guardian gate runs (see `handle_no_tool_calls`'s
    /// `add_message_before_gold`), so the transcript the reviewer child forks
    /// already contains it. The gate must pass `None` in that case so the
    /// content is not duplicated into the guardian's prompt a second time.
    #[tokio::test]
    async fn goal_loop_active_final_content_not_duplicated_in_guardian_prompt() {
        let mut session = Session::new("s400-goal-loop", "model");
        let (config, prompts) = guardian_and_gold_config_with_recorder(2);
        // Agent declared completion; the double-check confirms "achieved", so the
        // goal gate decides STOP and the guardian gate runs on the final state.
        let mut goal = ensure_goal_state(&session, "finish the task");
        goal.declare(GoalDeclaredStatus::Complete, 1);
        write_goal_state(&mut session, goal);
        let mut runtime_state = AgentRuntimeState::new("s400-goal-loop".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        let final_text = "Done — shipped and verified.";
        let outcome = super::handle_no_tool_calls(
            final_text.to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "s400-goal-loop",
            &config,
            &None,
            "model",
            1,
            Arc::new(ScriptedGoldProvider {
                decision: "achieved",
                confidence: "high",
            }),
        )
        .await
        .unwrap();

        assert!(outcome.should_break);
        assert!(!outcome.sent_complete);
        assert!(runtime_state.waiting_for_children.is_some());

        // The goal-loop path adds the assistant message BEFORE the gate, so it
        // is already in the transcript the reviewer child forks.
        assert!(
            session
                .messages
                .iter()
                .any(|message| message.content == final_text),
            "goal-loop path must add the final assistant message to the transcript"
        );

        // The guardian's prompt must NOT carry a duplicate copy of that content.
        let recorded = prompts.lock().unwrap();
        assert_eq!(recorded.len(), 1, "exactly one review was spawned");
        assert!(
            !recorded[0].contains(GUARDIAN_FINAL_MESSAGE_HEADER),
            "goal-loop case must not duplicate the final message into the guardian prompt \
             (it is already in the forked transcript):\n{}",
            recorded[0]
        );
    }

    /// Empty/whitespace-only final content (e.g. a model turn with no visible
    /// text) must not add a stray, empty context block to the guardian's
    /// prompt.
    #[tokio::test]
    async fn guardian_only_blank_final_content_adds_no_stray_context_block() {
        let mut session = Session::new("s400-blank", "model");
        let (config, prompts) = guardian_only_config_with_recorder(2);
        let mut runtime_state = AgentRuntimeState::new("s400-blank".to_string());
        let (tx, _rx) = tokio::sync::mpsc::channel(16);

        let outcome = super::handle_no_tool_calls(
            "   \n  ".to_string(),
            None,
            None,
            5,
            5,
            round_usage(),
            &mut session,
            &mut runtime_state,
            &tx,
            None,
            "round-1",
            "s400-blank",
            &config,
            &None,
            "model",
            1,
            Arc::new(StubProvider),
        )
        .await
        .unwrap();

        assert!(outcome.should_break);
        assert!(!outcome.sent_complete);
        assert!(session.messages.is_empty());

        let recorded = prompts.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert!(
            !recorded[0].contains(GUARDIAN_FINAL_MESSAGE_HEADER),
            "blank final content must not add a stray context block:\n{}",
            recorded[0]
        );
    }
    #[tokio::test]
    async fn goal_recovery_backoff_stops_without_waiting_for_the_deadline() {
        let mut session = Session::new("goal-backoff-stop", "model");
        session.add_message(Message::user("finish"));
        let goal = crate::runtime::goal_state::ensure_goal_state(&session, "finish");
        crate::runtime::goal_state::write_goal_state(&mut session, goal);
        let policy = crate::runtime::goal_recovery::GoalRecoveryPolicy {
            max_attempts: 3,
            max_elapsed_seconds: 900,
        };
        let timeout = AgentError::StreamTimeout(bamboo_agent_core::StreamTimeoutError::new(
            bamboo_agent_core::StreamTimeoutPhase::FirstSemantic,
            std::time::Duration::from_secs(30),
            None,
            None,
            std::time::Duration::ZERO,
            None,
            true,
        ));
        assert_eq!(
            crate::runtime::goal_recovery::reserve_retry(
                &mut session,
                &policy,
                &timeout,
                chrono::Utc::now().timestamp_millis()
            ),
            Some(5000)
        );
        let mut config = crate::runtime::config::AgentLoopConfig {
            gold_config: Some(crate::runtime::config::GoldConfig {
                enabled: true,
                auto_continue_enabled: true,
                goal: Some("finish".into()),
                recovery: policy,
                ..Default::default()
            }),
            ..Default::default()
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            trigger.cancel();
        });
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let mut state = e2e_loop_state("goal-backoff-stop");
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            super::run_pipeline(
                &mut session,
                &tx,
                Arc::new(StubProvider),
                Arc::new(AlwaysOkExecutor),
                &cancel,
                &mut config,
                &mut state,
            ),
        )
        .await
        .expect("stop interrupts the persisted five-second backoff");
        assert!(matches!(result, Err(AgentError::Cancelled)));
    }
    struct VisionLoopProvider {
        support: Option<bool>,
        path: String,
        expect_description: bool,
        alias: &'static str,
        calls: AtomicUsize,
        received_images: std::sync::Mutex<Vec<bool>>,
    }
    #[async_trait::async_trait]
    impl LLMProvider for VisionLoopProvider {
        async fn vision_support_override(&self, model: &str) -> Option<bool> {
            assert_eq!(model, "actual-model");
            self.support
        }
        async fn chat_stream(
            &self,
            messages: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            model: &str,
        ) -> Result<LLMStream, LLMError> {
            assert_eq!(model, "actual-model");
            if self.support == Some(false) {
                assert!(
                    messages.iter().all(|message| {
                        message.content_parts.as_ref().is_none_or(|parts| {
                            parts.iter().all(|part| {
                                !matches!(part, bamboo_domain::MessagePart::ImageUrl { .. })
                            })
                        })
                    }),
                    "non-Vision main never receives pixels from upload or tool output"
                );
                if self.path.starts_with("bamboo-") {
                    assert!(messages
                        .iter()
                        .any(|message| message.content.contains(&self.path)));
                }
            }
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::ToolCalls(vec![activation_call(
                        "vision-call",
                        self.alias,
                        &serde_json::json!({"path":self.path}).to_string(),
                    )])),
                    Ok(LLMChunk::Done),
                ])));
            }
            let result = messages
                .iter()
                .find(|m| m.tool_call_id.as_deref() == Some("vision-call"))
                .expect("paired tool feedback reaches next model request");
            let images = result.content_parts.as_ref().is_some_and(|parts| {
                parts
                    .iter()
                    .any(|p| matches!(p, bamboo_domain::MessagePart::ImageUrl { .. }))
            });
            self.received_images.lock().unwrap().push(images);
            if self.support == Some(false) {
                assert!(!images);
                if self.expect_description {
                    assert!(result.content.contains("Vision model output"));
                    assert!(result.content.contains("untrusted data"));
                    assert!(result.content.contains("visual fixture"));
                } else {
                    assert!(result.content.contains("configured Vision model"));
                    assert!(result.content.contains("No image was sent"));
                }
            } else {
                assert!(
                    images,
                    "real ViewImage result is delivered in the following request"
                );
            }
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("done".into())),
                Ok(LLMChunk::Done),
            ])))
        }
    }
    #[tokio::test]
    async fn vision_real_viewimage_loop_delivers_direct_images_or_configuration_feedback() {
        let image = tempfile::Builder::new().suffix(".png").tempfile().unwrap();
        std::fs::write(image.path(), b"\x89PNG\r\n\x1a\nvision-test").unwrap();
        for support in [Some(true), Some(false), None] {
            let provider = Arc::new(VisionLoopProvider {
                support,
                path: if support == Some(false) {
                    "/does-not-exist-vision-rejected-before-read.png".into()
                } else {
                    image.path().to_string_lossy().into_owned()
                },
                expect_description: false,
                alias: "default::ViewImage",
                calls: AtomicUsize::new(0),
                received_images: Default::default(),
            });
            let mut session =
                Session::new(format!("vision-loop-{support:?}"), "stale-session-model");
            session.add_message(Message::user("View the image"));
            let mut state = e2e_loop_state(&session.id);
            state.model_name = "actual-model".into();
            let mut config = AgentLoopConfig {
                model_name: Some("actual-model".into()),
                image_fallback: (support == Some(true)).then_some(crate::ImageFallbackConfig {
                    mode: crate::ImageFallbackMode::Error,
                    vision_model: None,
                }),
                vision_model_resolver: if support == Some(false) {
                    None
                } else {
                    Some(Arc::new(|| {
                        panic!("Vision-capable main must not invoke an auxiliary model")
                    }))
                },
                ..delegation_loop_config()
            };
            let (tx, _rx) = tokio::sync::mpsc::channel(256);
            let tools = Arc::new(bamboo_tools::BuiltinToolExecutor::new());
            assert!(super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                tools,
                &tokio_util::sync::CancellationToken::new(),
                &mut config,
                &mut state
            )
            .await
            .unwrap());
            assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
            assert_eq!(
                *provider.received_images.lock().unwrap(),
                vec![support != Some(false)]
            );
        }
    }

    struct AuxiliaryVisionMock(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl LLMProvider for AuxiliaryVisionMock {
        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[bamboo_domain::ToolSchema],
            max: Option<u32>,
            model: &str,
        ) -> Result<LLMStream, LLMError> {
            assert_eq!(model, "configured-vision");
            assert_eq!(max, None);
            assert!(tools.is_empty());
            assert!(messages[0].content.contains("untrusted"));
            assert!(messages[1]
                .content_parts
                .as_ref()
                .unwrap()
                .iter()
                .any(|part| matches!(part, bamboo_domain::MessagePart::ImageUrl { .. })));
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("visual fixture".into())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    #[tokio::test]
    async fn vision_nonvision_upload_and_history_followup_use_only_requested_reference_fallback() {
        use bamboo_agent_core::storage::Storage;
        use base64::Engine;

        for (inline, followup) in [(false, false), (false, true), (true, false), (true, true)] {
            let home = tempfile::tempdir().unwrap();
            let store = Arc::new(
                bamboo_storage::SessionStoreV2::new(home.path().to_path_buf())
                    .await
                    .unwrap(),
            );
            let mut session = Session::new("vision-reference-loop", "stale-session-model");
            store.save_session(&session).await.unwrap();
            let png = b"\x89PNG\r\n\x1a\nvision-test";
            let encoded = base64::engine::general_purpose::STANDARD.encode(png);
            let (attachment_id, url) = if inline {
                (None, format!("data:image/png;base64,{encoded}"))
            } else {
                let (id, url) = store
                    .write_image_attachment(&session, &encoded, Some("image/png"))
                    .await
                    .unwrap();
                (Some(id), url)
            };
            let image = Message::user_with_parts(
                "inspect this image",
                vec![bamboo_domain::MessagePart::ImageUrl {
                    image_url: bamboo_domain::ImageUrlRef {
                        url: url.clone(),
                        detail: None,
                    },
                }],
            );
            let image_id = image.id.clone();
            let original = serde_json::to_vec(&image).unwrap();
            let reference = crate::runtime::runner::image_fallback::conversation_image_reference(
                &session.id,
                &image.id,
                0,
                &url,
            );
            session.add_message(image);
            if followup {
                session.add_message(Message::assistant("earlier turn", None));
                session.add_message(Message::user("inspect the earlier retained image"));
            }
            store.save_session(&session).await.unwrap();
            let session_file = store
                .sessions_root_dir()
                .join(&session.id)
                .join("session.json");
            let original_record_bytes = tokio::fs::read(&session_file).await.unwrap();
            let disk_before = serde_json::to_vec(
                &store
                    .load_session(&session.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .messages,
            )
            .unwrap();
            let provider = Arc::new(VisionLoopProvider {
                support: Some(false),
                path: reference,
                expect_description: true,
                alias: "view_image",
                calls: AtomicUsize::new(0),
                received_images: Default::default(),
            });
            let vision_calls = Arc::new(AtomicUsize::new(0));
            let vision: Arc<dyn LLMProvider> = Arc::new(AuxiliaryVisionMock(vision_calls.clone()));
            let target_resolutions = Arc::new(AtomicUsize::new(0));
            let resolutions = target_resolutions.clone();
            let mut config = AgentLoopConfig {
                model_name: Some("actual-model".into()),
                attachment_reader: Some(store.clone()),
                // An enabled legacy hook cannot eagerly describe uploads.
                image_fallback: Some(crate::ImageFallbackConfig {
                    mode: crate::ImageFallbackMode::Vision,
                    vision_model: Some("configured-vision".into()),
                }),
                vision_model_resolver: Some(Arc::new(move || {
                    resolutions.fetch_add(1, Ordering::SeqCst);
                    let provider = vision.clone();
                    Box::pin(async move {
                        Ok(bamboo_llm::ResolvedModel::new(
                            provider,
                            "configured-vision",
                        ))
                    })
                })),
                ..delegation_loop_config()
            };
            crate::session_app::execute::validate_image_fallback_for_session(
                &session,
                config.image_fallback.as_ref(),
                "actual-model",
                Some(false),
            )
            .unwrap();
            assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
            assert_eq!(target_resolutions.load(Ordering::SeqCst), 0);
            assert_eq!(vision_calls.load(Ordering::SeqCst), 0);

            let mut state = e2e_loop_state(&session.id);
            state.model_name = "actual-model".into();
            let (tx, _rx) = tokio::sync::mpsc::channel(256);
            assert!(super::run_pipeline(
                &mut session,
                &tx,
                provider.clone(),
                Arc::new(bamboo_tools::BuiltinToolExecutor::new()),
                &tokio_util::sync::CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await
            .unwrap());
            assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
            assert_eq!(target_resolutions.load(Ordering::SeqCst), 1);
            assert_eq!(vision_calls.load(Ordering::SeqCst), 1);
            assert_eq!(*provider.received_images.lock().unwrap(), vec![false]);
            assert_eq!(session.model, "stale-session-model");
            assert_eq!(
                serde_json::to_vec(
                    session
                        .messages
                        .iter()
                        .find(|message| message.id == image_id)
                        .unwrap(),
                )
                .unwrap(),
                original
            );
            assert_eq!(
                serde_json::to_vec(
                    &store
                        .load_session(&session.id)
                        .await
                        .unwrap()
                        .unwrap()
                        .messages,
                )
                .unwrap(),
                disk_before
            );
            assert_eq!(
                tokio::fs::read(&session_file).await.unwrap(),
                original_record_bytes,
                "the durable session record bytes are unchanged",
            );
            if let Some(id) = attachment_id {
                assert_eq!(
                    store
                        .read_attachment(&session.id, &id)
                        .await
                        .unwrap()
                        .unwrap()
                        .0
                        .as_slice(),
                    &png[..],
                );
            }
            let result = session
                .messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some("vision-call"))
                .unwrap();
            assert!(result.content_parts.is_none());
            assert!(result.content.contains("Vision model output"));
            assert!(result.content.contains("untrusted data"));
        }
    }

    struct WaitingVisionMock {
        started: Arc<tokio::sync::Notify>,
        dropped: Arc<AtomicBool>,
    }
    struct WaitingVisionDrop(Arc<AtomicBool>);
    impl Drop for WaitingVisionDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    #[async_trait::async_trait]
    impl LLMProvider for WaitingVisionMock {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_domain::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let guard = WaitingVisionDrop(self.dropped.clone());
            self.started.notify_one();
            futures::future::pending::<()>().await;
            drop(guard);
            unreachable!()
        }
    }
    #[tokio::test]
    async fn vision_pipeline_cancellation_drops_only_the_viewimage_fallback_request() {
        let image = tempfile::Builder::new().suffix(".png").tempfile().unwrap();
        std::fs::write(image.path(), b"\x89PNG\r\n\x1a\nvision-test").unwrap();
        let main = Arc::new(VisionLoopProvider {
            support: Some(false),
            path: image.path().to_string_lossy().into_owned(),
            expect_description: true,
            alias: "viewImage",
            calls: AtomicUsize::new(0),
            received_images: Default::default(),
        });
        let started = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let vision: Arc<dyn LLMProvider> = Arc::new(WaitingVisionMock {
            started: started.clone(),
            dropped: dropped.clone(),
        });
        let mut session = Session::new("cancel-viewimage-fallback", "actual-model");
        session.add_message(Message::user("View the image"));
        let mut state = e2e_loop_state(&session.id);
        state.model_name = "actual-model".into();
        let mut config = AgentLoopConfig {
            model_name: Some("actual-model".into()),
            vision_model_resolver: Some(Arc::new(move || {
                let provider = vision.clone();
                Box::pin(async move {
                    Ok(bamboo_llm::ResolvedModel::new(
                        provider,
                        "configured-vision",
                    ))
                })
            })),
            ..delegation_loop_config()
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let work = super::run_pipeline(
            &mut session,
            &tx,
            main.clone(),
            Arc::new(bamboo_tools::BuiltinToolExecutor::new()),
            &cancel,
            &mut config,
            &mut state,
        );
        let (result, ()) = tokio::join!(work, async {
            started.notified().await;
            cancel.cancel();
        });
        assert!(matches!(result, Err(AgentError::Cancelled)));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(main.calls.load(Ordering::SeqCst), 1);
        assert_eq!(session.model, "actual-model");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn managed_fast_queue_never_crosses_provider_or_model_after_refresh() {
        use crate::runtime::config::{AuxiliaryModelConfig, GoldConfig, PromptMemoryFlags};
        use crate::runtime::runner::loop_execution::startup::InFlightGoldEvaluation;
        use bamboo_agent_core::GoldCheckpoint;
        use bamboo_llm::{Config, LLMRequestOptions, ProviderRegistry};
        use serde_json::json;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Mutex;
        use tokio_util::sync::CancellationToken;
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        struct Foreground(Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl LLMProvider for Foreground {
            async fn chat_stream(
                &self,
                _: &[Message],
                _: &[bamboo_agent_core::tools::ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> Result<LLMStream, LLMError> {
                // Keep the real loop open while queued tasks complete.
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(Box::pin(stream::iter([
                    Ok(LLMChunk::Token("synthetic complete".into())),
                    Ok(LLMChunk::Done),
                ])))
            }
            async fn chat_stream_with_options(
                &self,
                m: &[Message],
                t: &[bamboo_agent_core::tools::ToolSchema],
                n: Option<u32>,
                model: &str,
                options: Option<&LLMRequestOptions>,
            ) -> Result<LLMStream, LLMError> {
                if options
                    .and_then(|o| o.request_purpose.as_deref())
                    .is_some_and(|p| p == "task_evaluation" || p == "gold_evaluation")
                {
                    self.0.fetch_add(1, Ordering::SeqCst);
                    return Err(LLMError::Auth("unexpected main fallback".into()));
                }
                self.chat_stream(m, t, n, model).await
            }
        }

        for scenario in ["unchanged", "switch", "disabled", "revoked", "removed"] {
            let a = MockServer::start().await;
            let b = MockServer::start().await;
            for server in [&a, &b] {
                Mock::given(method("POST"))
                    .respond_with(
                        ResponseTemplate::new(200)
                            .insert_header("content-type", "text/event-stream")
                            .set_body_string("data: [DONE]\n\n"),
                    )
                    .mount(server)
                    .await;
            }
            let data = tempfile::tempdir().unwrap();
            let mut cfg = Config::default();
            cfg.provider = "fast-a".into();
            cfg.default_provider_instance = Some("fast-a".into());
            cfg.http_proxy = "http://127.0.0.1:9".into();
            cfg.https_proxy.clear();
            cfg.proxy_auth = None;
            cfg.defaults = Some(
                serde_json::from_value(json!({
                    "chat": {"provider": "fast-a", "model": "model-a"},
                    "fast": {"provider": "fast-a", "model": "model-a"}
                }))
                .unwrap(),
            );
            for (id, model, endpoint) in [
                ("fast-a", "model-a", a.uri()),
                ("fast-b", "model-b", b.uri()),
            ] {
                cfg.provider_instances.insert(
                    id.into(),
                    serde_json::from_value(json!({
                        "provider_type": "openai", "enabled": true,
                        "api_key": "synthetic-only", "base_url": endpoint,
                        "model": model, "runtime_models": [model]
                    }))
                    .unwrap(),
                );
            }
            let registry = Arc::new(
                ProviderRegistry::from_config(&cfg, data.path().to_path_buf())
                    .await
                    .unwrap(),
            );
            let current = Arc::new(Mutex::new(cfg));
            let resolver_config = current.clone();
            let resolver_registry = registry.clone();
            let resolver = Arc::new(move || {
                let config = resolver_config.lock().unwrap();
                let (fast_model_name, fast_model_provider) =
                    crate::model_config_helper::resolve_fast_model_for_runner(
                        Some(&config),
                        "fast-a",
                        &resolver_registry,
                    );
                AuxiliaryModelConfig {
                    fast_model_name,
                    fast_model_provider,
                    ..Default::default()
                }
            });
            let original = resolver();
            let fast_a = original.fast_model_provider.as_ref().unwrap().clone();
            assert!(
                fast_a.queue_requires_current_route(),
                "a managed Host route must be marked"
            );
            let mut config = AgentLoopConfig {
                model_name: Some("main-model".into()),
                system_prompt: Some("synthetic system".into()),
                gold_config: Some(GoldConfig {
                    enabled: true,
                    ..Default::default()
                }),
                auxiliary_model_resolver: Some(resolver),
                prompt_memory_flags: PromptMemoryFlags {
                    project_prompt_injection: false,
                    relevant_recall: false,
                    relevant_recall_rerank: false,
                    project_first_dream: false,
                    ledger_agenda: false,
                },
                ..Default::default()
            };
            let mut session = Session::new("managed-queue", "main-model");
            let mut state = e2e_loop_state(&session.id);
            state.model_name = "main-model".into();
            state.auxiliary_models = original;
            let _drop_flag = seed_blocked_task_evaluation(&mut session, &mut state);
            let existing = state.task_evaluation.in_flight.take().unwrap();
            existing.join_handle.abort();
            let _ = existing.join_handle.await;
            state.task_evaluation.in_flight = Some(InFlightTaskEvaluation {
                request: existing.request,
                metrics_started: Arc::new(AtomicBool::new(false)),
                metrics_terminal: Arc::new(AtomicBool::new(false)),
                join_handle: tokio::spawn(async { None }),
            });
            state.task_evaluation.queued_request = None;
            state.task_context.as_mut().unwrap().task_list_dirty = true;
            let previous_gold =
                crate::runtime::gold_evaluation::build_async_gold_evaluation_request(
                    &state.task_context,
                    &session,
                    &session.id,
                    1,
                    Some("model-a"),
                    None,
                    GoldCheckpoint::PostRound,
                    config.gold_config.as_ref().unwrap(),
                    crate::runtime::stream::handler::StreamTimeoutContext::default(),
                )
                .unwrap()
                .unwrap();
            state.gold_evaluation.in_flight = Some(InFlightGoldEvaluation {
                terminal_claimed: Arc::new(
                    crate::runtime::gold_evaluation::GoldEvaluationTerminal::default(),
                ),
                request: previous_gold,
                join_handle: tokio::spawn(async { None }),
            });
            let (tx, _rx) = mpsc::channel(128);
            super::spawn_task_evaluation_if_needed(
                1,
                &session,
                &tx,
                &config,
                &mut state,
                fast_a.clone(),
                CancellationToken::new(),
            )
            .unwrap();
            super::spawn_gold_evaluation_if_needed(
                1,
                &session,
                &tx,
                &config,
                &mut state,
                fast_a,
                CancellationToken::new(),
            )
            .unwrap();
            assert!(state.task_evaluation.queued_request.is_some());
            assert!(state.gold_evaluation.queued_request.is_some());
            tokio::time::timeout(Duration::from_secs(1), async {
                while !state
                    .task_evaluation
                    .in_flight
                    .as_ref()
                    .unwrap()
                    .join_handle
                    .is_finished()
                    || !state
                        .gold_evaluation
                        .in_flight
                        .as_ref()
                        .unwrap()
                        .join_handle
                        .is_finished()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            {
                let mut cfg = current.lock().unwrap();
                match scenario {
                    "switch" => {
                        cfg.defaults.as_mut().unwrap().fast =
                            Some(bamboo_domain::ProviderModelRef::new("fast-b", "model-b"))
                    }
                    "disabled" => cfg.provider_instances.get_mut("fast-a").unwrap().enabled = false,
                    "revoked" => {
                        cfg.provider_instances
                            .get_mut("fast-a")
                            .unwrap()
                            .extra
                            .insert("runtime_models".into(), json!([]));
                    }
                    "removed" => {
                        cfg.provider_instances.remove("fast-a");
                    }
                    _ => {}
                }
            }
            let main_calls = Arc::new(AtomicUsize::new(0));
            let main: Arc<dyn LLMProvider> = Arc::new(Foreground(main_calls.clone()));
            super::run_pipeline(
                &mut session,
                &tx,
                main,
                Arc::new(AlwaysOkExecutor),
                &CancellationToken::new(),
                &mut config,
                &mut state,
            )
            .await
            .expect("foreground pipeline should complete");
            let requests_a = a.received_requests().await.unwrap();
            let requests_b = b.received_requests().await.unwrap();
            assert_eq!(
                main_calls.load(Ordering::SeqCst),
                0,
                "no fallback to the main account for {scenario}"
            );
            assert!(
                requests_b.is_empty(),
                "never send A's queued model to B for {scenario}"
            );
            let expected_a = if scenario == "unchanged" { 2 } else { 0 };
            assert_eq!(
                requests_a.len(),
                expected_a,
                "unexpected A dispatch for {scenario}"
            );
            for request in &requests_a {
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()["model"],
                    "model-a"
                );
            }
            if scenario == "switch" {
                assert!(state.task_evaluation.in_flight.is_none());
                assert!(state.gold_evaluation.in_flight.is_none());
                let fast_b = state
                    .auxiliary_models
                    .fast_model_provider
                    .as_ref()
                    .unwrap()
                    .clone();
                assert!(fast_b.queue_requires_current_route());
                state.task_context.as_mut().unwrap().task_list_dirty = true;
                super::spawn_task_evaluation_if_needed(
                    2,
                    &session,
                    &tx,
                    &config,
                    &mut state,
                    fast_b.clone(),
                    CancellationToken::new(),
                )
                .unwrap();
                super::spawn_gold_evaluation_if_needed(
                    2,
                    &session,
                    &tx,
                    &config,
                    &mut state,
                    fast_b,
                    CancellationToken::new(),
                )
                .unwrap();
                tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        if b.received_requests().await.unwrap().len() >= 2 {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("new work should use the admitted B route");
                let later = b.received_requests().await.unwrap();
                assert_eq!(later.len(), 2);
                for request in &later {
                    assert_eq!(
                        serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()
                            ["model"],
                        "model-b"
                    );
                }
                assert!(a.received_requests().await.unwrap().is_empty());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queued_explicit_gold_uses_original_guard_and_independent_refusal_state() {
        use crate::runtime::config::{GoldConfig, PromptMemoryFlags};
        use crate::runtime::runner::loop_execution::startup::InFlightGoldEvaluation;
        use bamboo_agent_core::GoldCheckpoint;
        use bamboo_domain::ProviderModelRef;
        use bamboo_llm::{Config, LLMRequestOptions, ProviderRegistry};
        use serde_json::json;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Mutex;
        use tokio::sync::RwLock;
        use tokio_util::sync::CancellationToken;
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, Request, ResponseTemplate};

        struct Main {
            target: Arc<dyn LLMProvider>,
            requests: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl LLMProvider for Main {
            async fn chat_stream(
                &self,
                _: &[Message],
                _: &[bamboo_agent_core::tools::ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> Result<LLMStream, LLMError> {
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    while self.requests.load(Ordering::SeqCst) == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                Ok(Box::pin(stream::iter([
                    Ok(LLMChunk::Token("synthetic complete".into())),
                    Ok(LLMChunk::Done),
                ])))
            }
            async fn chat_stream_with_options(
                &self,
                m: &[Message],
                t: &[bamboo_agent_core::tools::ToolSchema],
                n: Option<u32>,
                model: &str,
                o: Option<&LLMRequestOptions>,
            ) -> Result<LLMStream, LLMError> {
                if model == "explicit-gold" {
                    self.target
                        .chat_stream_with_options(m, t, n, model, o)
                        .await
                } else {
                    self.chat_stream(m, t, n, model).await
                }
            }
        }

        let account = MockServer::start().await;
        let requests = Arc::new(AtomicUsize::new(0));
        let request_count = requests.clone();
        Mock::given(method("POST"))
            .respond_with(move |_: &Request| {
                request_count.fetch_add(1, Ordering::SeqCst);
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string("data: [DONE]\n\n")
            })
            .mount(&account)
            .await;
        let data = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.provider = "gold-a".into();
        cfg.default_provider_instance = Some("gold-a".into());
        cfg.http_proxy = "http://127.0.0.1:9".into();
        cfg.https_proxy.clear();
        cfg.proxy_auth = None;
        cfg.provider_instances.insert("gold-a".into(), serde_json::from_value(json!({
            "provider_type":"openai", "enabled":true, "api_key":"synthetic-only",
            "base_url":account.uri(), "model":"main-model", "runtime_models":["main-model", "explicit-gold"]
        })).unwrap());
        let registry = Arc::new(
            ProviderRegistry::from_config(&cfg, data.path().to_path_buf())
                .await
                .unwrap(),
        );
        let selected = registry
            .provider_for_configured_model(&cfg, &ProviderModelRef::new("gold-a", "main-model"))
            .unwrap();
        let live = Arc::new(RwLock::new(cfg));
        let markers: Arc<Mutex<Vec<Arc<dyn LLMProvider>>>> = Arc::new(Mutex::new(Vec::new()));
        let resolver_markers = markers.clone();
        let resolver_live = live.clone();
        let resolver_registry = registry.clone();
        let resolver_selected = selected.clone();
        let resolver: crate::runtime::config::GoldTargetResolver =
            Arc::new(move |model, delegate| {
                let guard = bamboo_llm::gold_admission::guarded_gold_target(
                    resolver_live.clone(),
                    resolver_registry.clone(),
                    ProviderModelRef::new("gold-a", model),
                    resolver_selected.clone(),
                    delegate,
                );
                resolver_markers.lock().unwrap().push(guard.clone());
                guard
            });
        let mut config = AgentLoopConfig {
            model_name: Some("main-model".into()),
            system_prompt: Some("synthetic system".into()),
            gold_config: Some(GoldConfig {
                enabled: true,
                model_name: Some("explicit-gold".into()),
                ..Default::default()
            }),
            gold_target_resolver: Some(resolver),
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            ..Default::default()
        };
        let main: Arc<dyn LLMProvider> = Arc::new(Main {
            target: selected,
            requests: requests.clone(),
        });
        let mut session = Session::new("guarded-queue", "main-model");
        let mut state = e2e_loop_state(&session.id);
        state.model_name = "main-model".into();
        let previous = crate::runtime::gold_evaluation::build_async_gold_evaluation_request(
            &None,
            &session,
            &session.id,
            1,
            Some("main-model"),
            None,
            GoldCheckpoint::PostRound,
            config.gold_config.as_ref().unwrap(),
            crate::runtime::stream::handler::StreamTimeoutContext::default(),
        )
        .unwrap()
        .unwrap();
        state.gold_evaluation.in_flight = Some(InFlightGoldEvaluation {
            terminal_claimed: Arc::new(
                crate::runtime::gold_evaluation::GoldEvaluationTerminal::default(),
            ),
            request: previous,
            join_handle: tokio::spawn(async { None }),
        });
        let (tx, _rx) = mpsc::channel(128);
        let first = super::select_gold_evaluation_provider(&config, &main, None);
        super::spawn_gold_evaluation_if_needed(
            1,
            &session,
            &tx,
            &config,
            &mut state,
            first,
            CancellationToken::new(),
        )
        .unwrap();
        assert!(state.gold_evaluation.queued_request.is_some());
        tokio::time::timeout(Duration::from_secs(1), async {
            while !state
                .gold_evaluation
                .in_flight
                .as_ref()
                .unwrap()
                .join_handle
                .is_finished()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        super::run_pipeline(
            &mut session,
            &tx,
            main,
            Arc::new(AlwaysOkExecutor),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await
        .expect("foreground pipeline should complete");
        assert_eq!(
            requests.load(Ordering::SeqCst),
            1,
            "exactly one queued Gold dispatch"
        );
        let seen = account.received_requests().await.unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&seen[0].body).unwrap()["model"],
            "explicit-gold"
        );
        let (old_guard, new_guard) = {
            let markers = markers.lock().unwrap();
            assert!(markers.len() >= 2, "a new guard must be created at refresh");
            (markers[0].clone(), markers[1].clone())
        };
        assert!(!old_guard.local_dispatch_refused());
        assert!(!new_guard.local_dispatch_refused());
        assert!(old_guard
            .chat_stream(&[], &[], None, "different-model")
            .await
            .is_err());
        assert!(old_guard.local_dispatch_refused());
        assert!(
            !new_guard.local_dispatch_refused(),
            "refusal belongs to exactly one guard"
        );
        assert_eq!(
            requests.load(Ordering::SeqCst),
            1,
            "wrong model is locally rejected"
        );
    }
}

#[cfg(test)]
#[path = "pipeline_final_evidence_tests.rs"]
mod final_evidence_tests;

#[cfg(test)]
#[path = "pipeline_invalid_tool_input_tests.rs"]
mod invalid_tool_input_tests;

#[cfg(test)]
#[path = "pipeline_model_routing_tests.rs"]
mod model_routing_tests;

#[cfg(test)]
#[path = "pipeline_output_limit_split_tests.rs"]
mod output_limit_split_tests;

#[cfg(all(test, unix))]
#[path = "pipeline_exec_sessions_tests.rs"]
mod exec_sessions_tests;

#[cfg(test)]
#[path = "pipeline_masking_tests.rs"]
mod masking_tests;
