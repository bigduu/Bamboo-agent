//! Turn prepared messages and the provider's tool catalog into one request.
//! Projection and dispatch both use this path. The caller owns the session
//! draft and decides when to checkpoint, retry or publish the result.

mod guidance;
mod route;

use super::super::{context_ledger, continuity, uses_sticky_fallback};
use super::{
    build_trimmed_history_reference, derive_system_remainder_message,
    hash_projection_context_blocks, hash_projection_part, headless_receipts,
    session_previous_response_id, team_outcome, PreparedRequestEnvelope, ProjectionContextHashes,
};
use crate::runtime::config::AgentLoopConfig;
use crate::runtime::runner::session_setup::prompt_envelope::{
    build_external_memory_context_block, build_instruction_overlay_context_block,
    build_memory_usage_context_block, build_session_coordination_context_block,
    build_workspace_context_block,
};
use crate::runtime::runner::session_setup::prompt_setup::build_stable_prompt_frame;
use bamboo_agent_core::{
    tools::ToolSchema, ContextBlock, ContextBlockPriority, ContextBlockStability, ContextBlockType,
    Message, MessagePhase, Role, Session,
};
use bamboo_compression::{preparation::is_protected_history_omission_notice, PreparedContext};
use bamboo_domain::{
    CapabilityLoadingMode, CompressionEventKind, ModelContextEventKind, ModelContextResetReason,
    ProviderFamily, ProviderProtocol,
};
use bamboo_llm::{cache::AnthropicHistoryCache, PromptIR, Segment, SegmentRole};
use guidance::HostContext;
use route::TranscriptRoute;
use sha2::{Digest, Sha256};

pub(super) struct Inputs<'a> {
    pub(super) prepared_context: &'a PreparedContext,
    pub(super) config: &'a AgentLoopConfig,
    pub(super) tool_schemas: &'a [ToolSchema],
    pub(super) wire_tool_schemas: &'a [ToolSchema],
    pub(super) model: &'a str,
    pub(super) loading_mode: CapabilityLoadingMode,
    pub(super) native_protocol: Option<ProviderProtocol>,
    pub(super) client_search: bool,
    pub(super) standalone_discovery: bool,
}

// Only existing, intact rows can shrink. Never restore content from an
// envelope into a masked or compressed view, or use a name as authority.
fn project_child_notices(
    history: &mut headless_receipts::TranscriptProjection,
    session: &Session,
    config: &AgentLoopConfig,
    messages: &[Message],
) {
    use crate::session_app::child_completion_coordinator::compact_read_notice;
    use bamboo_domain::session::inbox::SESSION_INBOX_ADMITTED_CAPACITY;
    use bamboo_orchestration::session_capabilities::{SessionCapabilities, SessionRole};
    if session.session_inbox_admission().is_none()
        || session.supervisor_management.is_some()
        || crate::ticket_runtime::is_managed_work_root(session)
        || session.spawn_depth != 0
        || session.parent_session_id.is_some()
        || session.parent_created_at.is_some()
        || session.root_session_id != session.id
        || session.is_project_manager_session()
        || !bamboo_domain::SessionCallerReference::from(session).is_ordinary_root()
    {
        return;
    }
    let mut candidates = std::collections::HashMap::new();
    for row in messages.iter().filter(|m| team_outcome(m)) {
        if candidates.insert(row.id.as_str(), Some(row)).is_some() {
            return;
        }
    }
    if candidates.is_empty() {
        return;
    }
    // A Project or supervised Worker may also have an ordinary Root identity.
    // Only the current role matters here. Native leaf restrictions apply to Children.
    let observed = SessionCapabilities::observe(
        session,
        config.capability_observations,
        config.permission_mode.unwrap_or_default(),
        config.guidance_active_run_id.as_deref(),
        config.ticket_worker_plan.is_some(),
        false,
    );
    if observed.role != SessionRole::Root {
        return;
    }
    // Bound the durable side to the same window as has_team_history.
    for row in session
        .messages
        .iter()
        .rev()
        .take(SESSION_INBOX_ADMITTED_CAPACITY + 1)
    {
        if let Some(prepared) = candidates.get_mut(row.id.as_str()) {
            // A second durable match is ambiguous, even with the same text.
            if prepared.take() != Some(row) {
                history.child_notices.remove(&row.id);
                continue;
            }
            if let Some(compact) = compact_read_notice(session, row) {
                history
                    .child_notices
                    .insert(row.id.clone(), (row.content.clone(), compact));
            }
        }
    }
}

/// Placement only. A retained team turn never grants permission or restores
/// a target. Read the same bounded source window as the roster, including
/// compressed messages that a budget refit can omit from the provider view.
fn has_team_history(session: &Session) -> bool {
    has_recent_team_turn(&session.messages)
}

fn has_recent_team_turn(messages: &[Message]) -> bool {
    messages
        .iter()
        .rev()
        .take(bamboo_domain::session::inbox::SESSION_INBOX_ADMITTED_CAPACITY + 1)
        .any(|msg| match msg.role {
            Role::Assistant => msg
                .tool_calls
                .iter()
                .flatten()
                .any(|call| call.function.name == "SubAgent"),
            Role::User => team_outcome(msg),
            _ => false,
        })
}

fn ordinary_projection_root(session: &Session, config: &AgentLoopConfig) -> bool {
    use bamboo_orchestration::session_capabilities::{SessionCapabilities, SessionRole};
    if session.root_orchestration_only_enabled()
        || session.is_project_manager_session()
        || crate::ticket_runtime::is_managed_work_root(session)
        || !bamboo_domain::SessionCallerReference::from(session).is_ordinary_root()
    {
        return false;
    }
    let policy = SessionCapabilities::observe(
        session,
        config.capability_observations,
        config.permission_mode.unwrap_or_default(),
        config.guidance_active_run_id.as_deref(),
        config.ticket_worker_plan.is_some(),
        false,
    );
    policy.role == SessionRole::Root
}

// Unanchored events lead the reconciled transcript in ledger order. Never
// search real messages for matching text, or project a superseded snapshot.
fn project_initial_root_policy<'a>(
    session: &Session,
    block: &ContextBlock,
    transcript: &'a mut [Message],
) -> Option<&'a str> {
    let state = session.model_context_state.as_ref()?;
    let (index, event) = state
        .events
        .iter()
        .take(bamboo_domain::MAX_MODEL_CONTEXT_EVENTS)
        .take_while(|event| event.anchor_message_id.is_none())
        .enumerate()
        .find(|(_, event)| event.block_type == ContextBlockType::RootOrchestration)?;
    let baseline = state.baselines.get(&event.block_type)?;
    if event.epoch != state.prefix_epoch
        || event.sequence != index as u64
        || baseline.revision != event.revision
        || baseline.content_sha256 != event.content_sha256
    {
        return None;
    }
    let message = transcript.get_mut(index).filter(|message| {
        message.role == Role::User
            && message.id == event.id
            && message.content == event.rendered_text
    })?;
    message.content = event.initial_root_snapshot_text(&session.id, block)?;
    Some(&message.content)
}

fn visible_user(message: &&Message) -> bool {
    message.role == Role::User
        && !crate::session_app::execute::is_hidden_from_ui(message)
        && message
            .metadata
            .as_ref()
            .is_none_or(|metadata| metadata.get("runtime_kind").is_none())
}

// Only the last leading ledger event can follow the old turns. Check the whole
// span against the actual prepared history, including the input at the far end:
// an interleaved anchor (even one on the preceding reply) forbids this move.
// Later events after this input stay in place, including every Task revision.
fn initial_task_span(
    session: &Session,
    history: &[Message],
    transcript: &[Message],
    plain_team: bool,
) -> Option<std::ops::Range<usize>> {
    let state = session.model_context_state.as_ref()?;
    // A scope reset can include tool changes. Use the durable reason for this
    // epoch so an anchored update does not undo the placement mid-turn.
    if plain_team
        && (state.last_reset_reason != Some(ModelContextResetReason::CacheScopeChanged)
            || state
                .baselines
                .contains_key(&ContextBlockType::RootOrchestration)
            || state
                .events
                .iter()
                .any(|e| e.block_type == ContextBlockType::RootOrchestration))
    {
        return None;
    }
    let (start, event) = state
        .events
        .iter()
        .enumerate()
        .find(|(_, event)| event.block_type == ContextBlockType::TaskSnapshot)?;
    if state.events[..=start]
        .iter()
        .any(|e| e.anchor_message_id.is_some())
        || event.kind != ModelContextEventKind::Snapshot
        || event.epoch != state.prefix_epoch
        || event.sequence != start as u64
        || event.revision != 1
        || event.supersedes_revision.is_some()
        || event.id
            != bamboo_domain::deterministic_model_context_event_id(
                &session.id,
                event.epoch,
                event.block_type,
                1,
                &event.content_sha256,
            )
        || transcript.get(start)?.id != event.id
    {
        return None;
    }

    let current = history.iter().rposition(|m| visible_user(&m))?;
    let input = &history[current];
    let previous = history.get(current.checked_sub(1)?)?;
    if !bamboo_domain::is_new_user_request(input)
        || (plain_team && !has_recent_team_turn(&history[..current]))
        || session.messages.iter().rfind(visible_user)?.id != input.id
        || previous.role != Role::Assistant
        || previous.phase == Some(MessagePhase::Commentary)
        || crate::session_app::execute::is_hidden_from_ui(previous)
        || previous
            .tool_calls
            .as_ref()
            .is_some_and(|calls| !calls.is_empty())
        || !history[..current].iter().any(|m| visible_user(&m))
    {
        return None;
    }
    let end = start + 1 + current;
    (transcript.get(start + 1..=end)? == &history[..=current]).then_some(start..end)
}

impl Inputs<'_> {
    fn project_history(
        &self,
        session: &Session,
        context_hashes: Option<&mut ProjectionContextHashes>,
    ) -> headless_receipts::TranscriptProjection {
        let Self {
            prepared_context,
            wire_tool_schemas,
            native_protocol,
            standalone_discovery,
            config,
            ..
        } = *self;
        let mut history = headless_receipts::for_request(
            session,
            &prepared_context.messages,
            wire_tool_schemas,
            native_protocol,
            standalone_discovery,
            config.context_management.strategy,
        );
        if !standalone_discovery
            && native_protocol.is_none()
            && session.provider_transcript.groups().is_empty()
            && session_previous_response_id(session).is_none()
        {
            project_child_notices(&mut history, session, config, &prepared_context.messages);
        }
        if let Some(hashes) = context_hashes {
            for (id, (_, projected)) in &history.child_notices {
                hash_projection_part(&mut hashes.live, b"child-read-notice");
                hash_projection_part(&mut hashes.live, id.as_bytes());
                hash_projection_part(&mut hashes.live, projected.as_bytes());
            }
            for (call, preview) in &history.arguments {
                hash_projection_part(&mut hashes.live, b"archived-arguments");
                hash_projection_part(&mut hashes.live, call.as_bytes());
                hash_projection_part(&mut hashes.live, preview.marker.as_bytes());
            }
            for (id, (_, projected)) in &history.results {
                hash_projection_part(&mut hashes.live, id.as_bytes());
                hash_projection_part(&mut hashes.live, projected.as_bytes());
            }
        }
        history
    }
}

pub(super) fn build<'a>(
    session: &mut Session,
    inputs: Inputs<'_>,
    request_advisories: impl IntoIterator<Item = &'a str>,
    mut context_hashes: Option<&mut ProjectionContextHashes>,
) -> (
    PreparedRequestEnvelope,
    headless_receipts::TranscriptProjection,
) {
    let Inputs {
        prepared_context,
        config,
        tool_schemas,
        wire_tool_schemas,
        model,
        loading_mode,
        native_protocol,
        client_search,
        standalone_discovery,
    } = inputs;
    let mut history = inputs.project_history(session, context_hashes.as_deref_mut());
    let route = TranscriptRoute::resolve(
        config.provider_name.as_deref(),
        config.provider_type.as_deref(),
        native_protocol,
    );
    let requested_family = route.family;
    let provider_changed = route.reconcile(session);
    let activated = crate::runtime::runner::session_setup::tool_schemas::effective_guide_activation(
        config, session,
    );
    // Native client search sends only Core definitions until a validated
    // lookup can be replayed on this route. Keep the complete eligible catalog
    // for provider lowering and dispatch. Hosted search can use it in one turn.
    let callable = client_search.then(|| {
        crate::runtime::runner::loop_execution::effective_callable_set_for_round(
            session,
            wire_tool_schemas,
            loading_mode,
        )
    });
    let env_context = crate::runtime::context::build_env_prompt_context();
    let stable_frame = build_stable_prompt_frame(
        session,
        config,
        tool_schemas,
        wire_tool_schemas.iter().filter(|schema| {
            callable
                .as_ref()
                .is_none_or(|set| set.contains_execution_name(&schema.function.name))
        }),
        &activated,
    );
    let stable_instructions = stable_frame.instructions();

    let HostContext {
        mut context_blocks,
        sticky_root_policy,
        plain_root_task,
        supervisor_policy_digest,
        workflow_is_active,
    } = inputs.host_context(session, requested_family, &activated, &stable_instructions);

    let mut system_remainder_messages = Vec::new();
    let mut conversation_messages = Vec::new();
    let mut protected_history_notice = None;
    for message in &prepared_context.messages {
        if is_protected_history_omission_notice(message) {
            let mut notice = message.clone();
            notice.role = Role::User;
            protected_history_notice = Some(notice);
        } else if matches!(message.role, Role::System) {
            if let Some(remainder_message) =
                derive_system_remainder_message(message, &stable_instructions)
            {
                system_remainder_messages.push(remainder_message);
            }
        } else {
            conversation_messages.push(message.clone());
        }
    }
    // Reuse only the compiled head. The live catalog, workspace, authority,
    // memory and growing transcript still reconcile on every projection.
    let head =
        config
            .frame_manager
            .resolve(session, model, route.boundary.as_deref(), &stable_frame);
    let mut lane_system = head.system_text.clone();
    let mut system_blocks = head.blocks.clone();
    let stable_prefix_messages: Vec<_> = head.guide.iter().cloned().collect();
    let mut cache_plan = head.cache_plan();

    if let Some(skill) = session.metadata.get("skill.context").filter(|skill| {
        let skill = skill.trim();
        !workflow_is_active
            && !skill.is_empty()
            && skill != bamboo_skills::context::DISCOVERY_ONLY_CONTEXT.trim()
    }) {
        context_blocks.push(ContextBlock::new(
            ContextBlockType::SkillContext,
            ContextBlockPriority::High,
            ContextBlockStability::RoundDynamic,
            "Available Skills",
            skill.as_str(),
        ));
    }
    if let Some(env) = env_context {
        context_blocks.push(ContextBlock::new(
            ContextBlockType::EnvSnapshot,
            ContextBlockPriority::High,
            ContextBlockStability::SessionStable,
            "Environment Snapshot",
            env,
        ));
    }
    if let Some(block) = build_workspace_context_block(session) {
        context_blocks.push(block);
    }
    if let Some(block) = build_instruction_overlay_context_block(session) {
        context_blocks.push(block);
    }

    let mut real_transcript = system_remainder_messages;
    real_transcript.extend(conversation_messages);
    bamboo_compression::project_file_change_results(&mut real_transcript);
    let mut cache_scope = serde_json::json!({
        // Retire old generated epochs that preserved withdrawn memory snapshots.
        "external_memory_projection_version": 3,
        "model": model,
        "provider_boundary_sha256": &route.boundary,
        "system": &lane_system,
        "stable_prefix": stable_prefix_messages
            .iter()
            .map(|message| (&message.role, message.content.as_str()))
            .collect::<Vec<_>>(),
        "tools": tool_schemas,
    });
    // A removal event alone would still send the previous summary snapshot.
    // Retire that prefix once when the message archive has no visible body,
    // including after a tool-only pass. Ordinary summary edits stay incremental.
    if !context_blocks
        .iter()
        .any(|block| block.block_type == ContextBlockType::ConversationSummary)
        && session
            .compression_events
            .iter()
            .rev()
            .find(|event| event.kind != CompressionEventKind::RetrievalWindow)
            .is_some_and(|event| event.kind == CompressionEventKind::MessageSummary)
    {
        cache_scope["withheld_message_summary_version"] = 1.into();
    }
    // A superseded quote must leave the append-only context ledger too.
    if let Some(block) = context_blocks
        .iter()
        .find(|b| b.block_type == ContextBlockType::UserConstraints)
    {
        cache_scope["user_sources_sha256"] =
            bamboo_domain::model_context_block_sha256(block).into();
    }
    if let Some(digest) = supervisor_policy_digest {
        // Refresh the generated prefix when the role policy changes. Current
        // route facts stay outside the scope and the durable transcript.
        cache_scope["supervisor_policy_sha256"] = digest.into();
    }
    let scope_digest = |scope: &serde_json::Value| {
        hex::encode(Sha256::digest(
            serde_json::to_vec(scope).expect("cache scope is serializable"),
        ))
    };
    // A client search sends Deferred definitions in chronological results,
    // outside the stable prefix. Keep exact catalog membership in the scope:
    // removing a tool or changing a Core definition still resets the epoch.
    let client_scope = client_search
        && requested_family == Some(ProviderFamily::OpenAi)
        && loading_mode == CapabilityLoadingMode::Progressive;
    if client_scope {
        for (entry, schema) in cache_scope["tools"]
            .as_array_mut()
            .expect("schema list")
            .iter_mut()
            .zip(tool_schemas)
        {
            if bamboo_domain::ClassifiedToolIdentity::from_schema_name(&schema.function.name)
                .is_some_and(|id| {
                    id.loading_class() == bamboo_domain::CapabilityLoadingClass::Deferred
                })
            {
                *entry =
                    serde_json::json!({"deferred":schema.function.name,"type":schema.schema_type});
            }
        }
    }
    let cache_scope_sha256 = scope_digest(&cache_scope);
    // Upgrade an existing prefix only if every field of the previous full
    // catalog scope still matches. Never infer an old definition from a name.
    let legacy_scope = session
        .model_context_state
        .as_ref()
        .and_then(|state| state.cache_scope_sha256.as_deref())
        .filter(|previous| client_scope && *previous != cache_scope_sha256)
        .map(|_| {
            cache_scope["tools"] = serde_json::json!(tool_schemas);
            scope_digest(&cache_scope)
        });
    if let Some(hashes) = context_hashes.as_deref_mut() {
        // The archive plan already identifies the summary and history boundary.
        // Hash the remaining inputs before reconciliation assigns event IDs.
        let archive_block = |block: &&ContextBlock| {
            matches!(
                block.block_type,
                ContextBlockType::ConversationSummary | ContextBlockType::HistoryBoundary
            )
        };
        if let Some(fixed) = hashes.fixed.as_mut() {
            fixed.update(cache_scope_sha256.as_bytes());
            hash_projection_context_blocks(fixed, context_blocks.iter().filter(archive_block));
        }
        hash_projection_context_blocks(
            &mut hashes.live,
            context_blocks.iter().filter(|block| !archive_block(block)),
        );
    }
    let ledger = context_ledger::reconcile_with_digests(
        &config.message_digests,
        session,
        context_blocks,
        &real_transcript,
        cache_scope_sha256,
        legacy_scope.as_deref(),
        prepared_context.truncation_occurred,
    );
    let mut model_transcript = ledger.transcript;
    let projected_policy = if let Some(text) = sticky_root_policy
        .as_ref()
        .and_then(|policy| project_initial_root_policy(session, policy, &mut model_transcript))
    {
        if let Some(hashes) = context_hashes.as_deref_mut() {
            hash_projection_part(&mut hashes.live, text.as_bytes());
        }
        true
    } else {
        false
    };
    let ledger_context = build_external_memory_context_block(session);
    let has_ledger_context = ledger_context.is_some();
    let mut current_context = ledger_context.into_iter().collect::<Vec<_>>();
    let mut lessons_sha256 = None;
    let mut catalog_guidance = Vec::new();
    let mut tool_guidance = Vec::new();
    let mut trimmed_history_reference = None;
    let mut live_routes = None;
    let mut wake_routes = None;
    if !standalone_discovery {
        let permission_mode = config.permission_mode.unwrap_or_default();
        let guidance = crate::runtime::runner::session_setup::capabilities::guidance(
            session,
            config,
            tool_schemas,
            wire_tool_schemas,
            loading_mode,
        );
        // The roster and current Task version share one bounded guide. Keep
        // it after history between roster observations and even when the
        // current plan has no remaining ready steps.
        let live_root = requested_family == Some(ProviderFamily::OpenAi)
            && uses_sticky_fallback(loading_mode)
            && session.authority_identity.is_ordinary()
            && !session.is_project_manager_session()
            && (guidance.root_task_visible
                || (guidance.team_chat_callable && has_team_history(session)));
        if live_root
            || session.supervisor_incarnation_id().is_some()
            || requested_family == Some(ProviderFamily::Anthropic)
        {
            live_routes = guidance.routes;
            // Pending results are the Parent's current input. Keep the guide
            // before the first of them, after any prior reply or tool batch.
            if live_root {
                if let Some(first) = real_transcript
                    .iter()
                    .rev()
                    .take_while(|m| m.role == Role::User && !bamboo_domain::is_new_user_request(m))
                    .filter(|m| team_outcome(m))
                    .last()
                {
                    wake_routes = live_routes.take().map(|guide| (&first.id, guide));
                }
            }
        } else {
            tool_guidance.extend(guidance.routes);
        }
        let plain_team = plain_root_task
            && guidance.team_chat_callable
            && session.allows_model_tool_execution("Task")
            && wire_tool_schemas
                .iter()
                .any(|schema| schema.function.name == "Task");
        if (projected_policy || plain_team)
            && !prepared_context.truncation_occurred
            && prepared_context.compressed_message_ids.is_empty()
            && protected_history_notice.is_none()
            && session.provider_transcript.groups().is_empty()
        {
            if let Some(span) =
                initial_task_span(session, &real_transcript, &model_transcript, plain_team)
            {
                if let Some(hashes) = context_hashes.as_deref_mut() {
                    let task = &model_transcript[span.start];
                    let input = &model_transcript[span.end];
                    hash_projection_part(&mut hashes.live, b"task-before-input");
                    hash_projection_part(&mut hashes.live, task.content.as_bytes());
                    hash_projection_part(&mut hashes.live, input.id.as_bytes());
                }
                model_transcript[span].rotate_left(1);
            }
        }
        trimmed_history_reference =
            build_trimmed_history_reference(session, prepared_context, wire_tool_schemas);
        // Sticky OpenAI requests with the same tool surface can share these instructions
        // across siblings and wakes, before the first Session-specific event ID.
        // Keep them live: a lookup or permission change can alter either guide.
        let share_catalog_guidance = requested_family == Some(ProviderFamily::OpenAi)
            && native_protocol.is_none()
            && uses_sticky_fallback(loading_mode)
            && session.authority_identity.is_ordinary();
        let memory = build_memory_usage_context_block(
            session,
            tool_schemas,
            wire_tool_schemas,
            loading_mode,
            permission_mode,
        );
        let memory = memory.map(|guide| {
            lessons_sha256 = guide.lessons_sha256;
            guide.block
        });
        let coordination = build_session_coordination_context_block(
            session,
            tool_schemas,
            wire_tool_schemas,
            loading_mode,
            permission_mode,
        );
        // Memory can embed Project or Session data. Keep that content with
        // the other Session guidance, after the identity and workspace.
        if share_catalog_guidance
            && session.project_dream_context.is_none()
            && session.lesson_context.is_none()
        {
            catalog_guidance.extend(memory);
        } else {
            tool_guidance.extend(memory);
        }
        if share_catalog_guidance {
            catalog_guidance.extend(coordination);
        } else {
            tool_guidance.extend(coordination);
        }
        tool_guidance.extend(guidance.project);
    }
    if let Some(hashes) = context_hashes.as_deref_mut() {
        if let Some(fixed) = hashes.fixed.as_mut() {
            hash_projection_context_blocks(fixed, &trimmed_history_reference);
        }
        hash_projection_context_blocks(&mut hashes.live, &catalog_guidance);
        if let Some((anchor, guide)) = &wake_routes {
            hash_projection_part(&mut hashes.live, b"team-wake");
            hash_projection_part(&mut hashes.live, anchor.as_bytes());
            hash_projection_context_blocks(&mut hashes.live, [guide]);
        }
        hash_projection_context_blocks(
            &mut hashes.live,
            current_context.iter().chain(&tool_guidance),
        );
    }
    if matches!(
        requested_family,
        Some(ProviderFamily::OpenAi | ProviderFamily::Copilot)
    ) && session.kind == bamboo_domain::SessionKind::Root
        && session.authority_identity.is_ordinary()
        && !tool_guidance.is_empty()
    {
        // Full Responses requests can reuse earlier input when the current tool
        // guidance stays at the first User boundary. Rebuild it on every
        // request so a capability change replaces or removes it immediately.
        let anchor = real_transcript
            .iter()
            .find(visible_user)
            .or_else(|| real_transcript.first());
        let index = anchor
            .and_then(|anchor| {
                model_transcript
                    .iter()
                    .position(|message| message.id == anchor.id)
            })
            .unwrap_or(0);
        model_transcript.splice(
            index..index,
            tool_guidance
                .drain(..)
                .map(|block| block.render_runtime_context_message()),
        );
    }
    if let Some(reference) = trimmed_history_reference {
        current_context.insert(usize::from(has_ledger_context), reference);
    }
    current_context.extend(tool_guidance);
    // Live context and omission notices stay outside the generated ledger.
    // Present them before the current User request.
    let has_current_context = !current_context.is_empty() || protected_history_notice.is_some();
    let external_memory_message_id = if !has_current_context {
        None
    } else {
        // Tool continuations then end with the same call/results as before.
        let anchor = real_transcript
            .iter()
            .rev()
            .find(visible_user)
            .or_else(|| real_transcript.first());
        let index = anchor
            .and_then(|anchor| {
                model_transcript
                    .iter()
                    .rposition(|message| message.id == anchor.id)
            })
            .unwrap_or(0);
        model_transcript.splice(
            index..index,
            current_context
                .into_iter()
                .map(|block| block.render_runtime_context_message())
                .chain(protected_history_notice),
        );
        // Anthropic moves this ID to the live tail and leaves its tool
        // guidance with the context preceding the current User request.
        has_ledger_context.then(|| model_transcript[index].id.clone())
    };
    if !catalog_guidance.is_empty() {
        model_transcript.splice(
            ..0,
            catalog_guidance
                .into_iter()
                .map(|block| block.render_runtime_context_message()),
        );
    }
    cache_plan.anthropic_history = real_transcript.last().map(|newest| {
        let previous_message_id = ledger
            .prior_message_count
            .checked_sub(1)
            .and_then(|index| real_transcript.get(index))
            .filter(|prior| prior.id != newest.id)
            .map(|prior| prior.id.clone());
        AnthropicHistoryCache {
            newest_message_id: newest.id.clone(),
            previous_message_id,
            external_memory_message_id,
        }
    });
    // One-shot advice follows the tool batch on the wire. It is not an item in
    // the durable transcript, where dropping it would reset the cache epoch.
    let live_tail_start = model_transcript.len();
    inputs.append_advisories(
        session,
        &real_transcript,
        &mut model_transcript,
        live_routes,
        request_advisories,
    );
    if let Some(hashes) = context_hashes.as_deref_mut() {
        let tail = &model_transcript[live_tail_start..];
        hashes.live.update((tail.len() as u64).to_be_bytes());
        for message in tail {
            // These are all runtime user messages. Their text includes the
            // typed guidance and excludes synthetic message IDs or timestamps.
            hash_projection_part(&mut hashes.live, message.content.as_bytes());
        }
    }

    // The single canonical request: stable prefix followed by one chronological
    // model transcript. Legacy lanes remain supported by PromptIR for external
    // callers, but the normal engine path no longer rebuilds them per round.
    let provider_transcript_groups = route
        .replay_key()
        .map(|(family, protocol, boundary)| {
            session
                .provider_transcript
                .replayable_groups(family, protocol, boundary)
                .into_iter()
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    inputs.append_loop_guidance(&mut lane_system, &mut system_blocks);
    let mut ir = PromptIR {
        system_text: lane_system,
        system_blocks,
        segments: vec![
            Segment::new(SegmentRole::StablePrefix, stable_prefix_messages),
            Segment::new(SegmentRole::ModelTranscript, model_transcript),
        ],
        provider_transcript_groups,
        cache: cache_plan,
        continuation: None,
    };
    if let Some(hash) = context_hashes
        .as_deref_mut()
        .and_then(|hashes| hashes.fixed.as_mut())
    {
        hash.update([
            loading_mode as u8,
            native_protocol.map_or(u8::MAX, |protocol| protocol as u8),
        ]);
        hash_projection_part(hash, ir.system_text.as_bytes());
        let wire_shape = serde_json::to_vec(&(
            wire_tool_schemas,
            &ir.system_blocks,
            &ir.provider_transcript_groups,
        ))
        .expect("provider request shape is serializable");
        hash_projection_part(hash, &wire_shape);
    }
    // Project history against precisely the definitions used for this request.
    // A discovery-only correction exposes no historical tools. A split may omit
    // the synthetic gateway, which is not an eligible catalog definition.
    let history_catalog = if standalone_discovery {
        &[]
    } else {
        tool_schemas
    };
    let mut results = crate::runtime::runner::loop_execution::projected_sticky_fallback_results(
        session,
        history_catalog,
        wire_tool_schemas,
        loading_mode,
    );
    results.extend(history.results);
    history.results = results;
    if let Some(transcript) = ir
        .segments
        .iter_mut()
        .find(|segment| segment.role == SegmentRole::ModelTranscript)
    {
        // Tail advisories can be user-role rows. They are not new turns and
        // cannot participate in validating or projecting a historical pair.
        history.apply(&mut transcript.messages[..live_tail_start]);
        if let Some((anchor, guide)) = wake_routes {
            let index = transcript
                .messages
                .iter()
                .rposition(|m| &m.id == anchor)
                .unwrap_or(0);
            transcript
                .messages
                .insert(index, guide.render_runtime_context_message());
        }
        // The live turn boundary must not enter the archive or the ledger.
        if let Some((anchor, guide)) =
            continuity::failed_turn::boundary(config, session, &real_transcript)
        {
            if let Some(index) = continuity::failed_turn::unique_index(&transcript.messages, anchor)
            {
                if let Some(hashes) = context_hashes {
                    hash_projection_part(&mut hashes.live, b"failed-turn");
                    hash_projection_part(&mut hashes.live, anchor.id.as_bytes());
                    hash_projection_context_blocks(&mut hashes.live, [&guide]);
                }
                transcript
                    .messages
                    .insert(index, guide.render_runtime_context_message());
            }
        }
    }

    (
        PreparedRequestEnvelope {
            lessons_sha256,
            ir,
            stable_prefix_sections: stable_frame.into_sections(),
            ledger_changed: ledger.changed || provider_changed,
            prefix_epoch: ledger.prefix_epoch,
            prefix_reset_reason: ledger.reset_reason,
        },
        history,
    )
}
