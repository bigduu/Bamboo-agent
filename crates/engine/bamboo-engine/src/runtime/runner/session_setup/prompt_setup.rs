use crate::runtime::context::{
    instruction::{INSTRUCTION_CONTEXT_END_MARKER, INSTRUCTION_CONTEXT_START_MARKER},
    legacy_unwrapped_workspace_context_bounds, prompt_block_range, remove_prompt_range,
    strip_wrapped_sections, ENV_CONTEXT_END_MARKER, ENV_CONTEXT_START_MARKER,
    EXTERNAL_MEMORY_END_MARKER, EXTERNAL_MEMORY_START_MARKER, PROJECT_CONTEXT_END_MARKER,
    PROJECT_CONTEXT_START_MARKER, SKILL_CONTEXT_END_MARKER, SKILL_CONTEXT_START_MARKER,
    TASK_LIST_END_MARKER, TASK_LIST_START_MARKER, TOOL_GUIDE_END_MARKER, TOOL_GUIDE_START_MARKER,
    WORKSPACE_CONTEXT_END_MARKER, WORKSPACE_CONTEXT_PREFIX, WORKSPACE_CONTEXT_START_MARKER,
};
use std::collections::BTreeSet;

use crate::runtime::config::AgentLoopConfig;
use bamboo_agent_core::tools::ToolSchema;
use bamboo_agent_core::{
    parse_prompt_external_memory_sections, Message, PromptMemoryObservability, PromptSnapshot,
    Session,
};
use bamboo_tools::guide::{context::GuideBuildContext, EnhancedPromptBuilder};

use super::super::prompt_context::{
    append_core_agent_directives, merge_system_prompt_with_contexts,
    strip_existing_core_directives, strip_existing_env_context, strip_existing_external_memory,
    strip_existing_goal, strip_existing_plan_mode_instructions,
    strip_existing_plan_runtime_context, strip_existing_skill_context, strip_existing_task_list,
    strip_existing_tool_guide_context,
};

const RUNTIME_PROMPT_COMPOSER_VERSION: &str = "bamboo.runtime-system-prompt.v3";
const RUNTIME_PROMPT_VERSION_KEY: &str = "runtime_prompt_composer_version";
const RUNTIME_PROMPT_FLAGS_KEY: &str = "runtime_prompt_component_flags";
const RUNTIME_PROMPT_LENGTHS_KEY: &str = "runtime_prompt_component_lengths";
const RUNTIME_PROMPT_SECTION_LAYOUT_KEY: &str = "runtime_prompt_section_layout";
pub(crate) const RUNTIME_PROMPT_SNAPSHOT_KEY: &str = "runtime_prompt_snapshot";
const RUNTIME_PROMPT_MEMORY_OBSERVABILITY_KEY: &str =
    crate::runtime::runner::prompt_context::PROMPT_MEMORY_OBSERVABILITY_KEY;

const BASE_PROMPT_SECTION_ID: &str = "base_prompt";
const PROJECT_CONTEXT_SECTION_ID: &str = "project_context";
const WORKSPACE_CONTEXT_SECTION_ID: &str = "workspace_context";
const INSTRUCTION_CONTEXT_SECTION_ID: &str = "instruction_context";
const ENV_CONTEXT_SECTION_ID: &str = "env_context";
const SKILL_CONTEXT_SECTION_ID: &str = "skill_context";
const TOOL_GUIDE_SECTION_ID: &str = "tool_guide_context";
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PromptLayer {
    CoreStatic,
    EnvironmentProject,
    EnvironmentWorkspace,
    EnvironmentInstruction,
    EnvironmentConfiguration,
    SkillMetadata,
    CapabilityTool,
}

impl PromptLayer {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::CoreStatic => "core_static",
            Self::EnvironmentProject => "environment_project",
            Self::EnvironmentWorkspace => "environment_workspace",
            Self::EnvironmentInstruction => "environment_instruction",
            Self::EnvironmentConfiguration => "environment_configuration",
            Self::SkillMetadata => "skill_metadata",
            Self::CapabilityTool => "capability_tool",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromptSection {
    pub id: &'static str,
    pub layer: PromptLayer,
    pub is_dynamic: bool,
    pub enabled: bool,
    pub content: String,
}

impl PromptSection {
    pub(crate) fn new(
        id: &'static str,
        layer: PromptLayer,
        is_dynamic: bool,
        content: impl Into<String>,
    ) -> Self {
        let content = content.into();
        let enabled = !content.trim().is_empty();
        Self {
            id,
            layer,
            is_dynamic,
            enabled,
            content,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.content.len()
    }

    pub(super) fn scope_label(&self) -> &'static str {
        if self.is_dynamic {
            "dynamic"
        } else {
            "static"
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromptAssemblyReport {
    pub version: &'static str,
    pub sections: Vec<PromptSection>,
    pub final_len: usize,
}

impl PromptAssemblyReport {
    pub(crate) fn from_sections(sections: Vec<PromptSection>, final_prompt: &str) -> Self {
        Self {
            version: RUNTIME_PROMPT_COMPOSER_VERSION,
            sections,
            final_len: final_prompt.len(),
        }
    }

    #[cfg(test)]
    pub(crate) fn section(&self, id: &str) -> Option<&PromptSection> {
        self.sections.iter().find(|section| section.id == id)
    }

    fn section_enabled_by_name(&self, id: &str) -> bool {
        self.sections
            .iter()
            .any(|section| section.id == id && section.enabled)
    }

    fn dynamic_len_by_name(&self, id: &str) -> usize {
        self.sections
            .iter()
            .filter(|section| section.id == id && section.enabled && section.is_dynamic)
            .map(PromptSection::len)
            .sum()
    }

    pub(crate) fn component_flags_value(&self) -> String {
        format!(
            "project={};workspace={};instruction={};env={};skill={};tool_guide={};external_memory={};task_list={}",
            self.section_enabled_by_name(PROJECT_CONTEXT_SECTION_ID) as u8,
            self.section_enabled_by_name(WORKSPACE_CONTEXT_SECTION_ID) as u8,
            self.section_enabled_by_name(INSTRUCTION_CONTEXT_SECTION_ID) as u8,
            self.section_enabled_by_name(ENV_CONTEXT_SECTION_ID) as u8,
            self.section_enabled_by_name(SKILL_CONTEXT_SECTION_ID) as u8,
            self.section_enabled_by_name(TOOL_GUIDE_SECTION_ID) as u8,
            self.section_enabled_by_name("external_memory") as u8,
            self.section_enabled_by_name("task_list") as u8,
        )
    }

    pub(crate) fn component_lengths_value(&self) -> String {
        let base_len: usize = self
            .sections
            .iter()
            .filter(|section| section.enabled && !section.is_dynamic)
            .map(PromptSection::len)
            .sum();
        format!(
            "base={};project={};workspace={};instruction={};env={};skill={};tool_guide={};external_memory={};task_list={};final={}",
            base_len,
            self.dynamic_len_by_name(PROJECT_CONTEXT_SECTION_ID),
            self.dynamic_len_by_name(WORKSPACE_CONTEXT_SECTION_ID),
            self.dynamic_len_by_name(INSTRUCTION_CONTEXT_SECTION_ID),
            self.dynamic_len_by_name(ENV_CONTEXT_SECTION_ID),
            self.dynamic_len_by_name(SKILL_CONTEXT_SECTION_ID),
            self.dynamic_len_by_name(TOOL_GUIDE_SECTION_ID),
            self.dynamic_len_by_name("external_memory"),
            self.dynamic_len_by_name("task_list"),
            self.final_len,
        )
    }

    pub(crate) fn section_layout_value(&self) -> String {
        self.sections
            .iter()
            .map(|section| {
                format!(
                    "{}:{}:{}:{}:{}",
                    section.id,
                    section.layer.as_str(),
                    section.scope_label(),
                    section.enabled as u8,
                    section.len(),
                )
            })
            .collect::<Vec<_>>()
            .join(";")
    }

    pub(crate) fn to_prompt_snapshot(&self, effective_system_prompt: &str) -> PromptSnapshot {
        let section_content = |id: &str| {
            self.sections
                .iter()
                .find(|section| section.id == id && section.enabled)
                .and_then(|section| bamboo_domain::trim_nonempty_owned(&section.content))
        };
        let mut snapshot = PromptSnapshot {
            base_system_prompt: section_content(BASE_PROMPT_SECTION_ID).unwrap_or_default(),
            project_context: section_content(PROJECT_CONTEXT_SECTION_ID),
            workspace_context: section_content(WORKSPACE_CONTEXT_SECTION_ID),
            instruction_context: section_content(INSTRUCTION_CONTEXT_SECTION_ID),
            env_context: section_content(ENV_CONTEXT_SECTION_ID),
            skill_context: section_content(SKILL_CONTEXT_SECTION_ID),
            tool_guide_context: section_content(TOOL_GUIDE_SECTION_ID),
            effective_system_prompt: effective_system_prompt.trim().to_string(),
            ..PromptSnapshot::default()
        };
        snapshot.enhancement_prompt = derive_enhancement_prompt(&snapshot);
        snapshot
    }
}

/// Only the first system message is authoritative, even if it is empty.
pub(crate) fn first_system_prompt(session: &Session) -> Option<&str> {
    session
        .messages
        .iter()
        .find(|message| matches!(message.role, bamboo_agent_core::Role::System))
        .map(|message| message.content.as_str())
}

/// Always refresh all six derived fields, including when the memory block disappears.
pub(crate) fn set_snapshot_memory(snapshot: &mut PromptSnapshot, external_memory: Option<String>) {
    let parts = parse_prompt_external_memory_sections(external_memory.as_deref());
    snapshot.dream_notebook = parts.dream_notebook;
    snapshot.session_memory_note = parts.session_memory_note;
    snapshot.project_memory_index = parts.project_memory_index;
    snapshot.relevant_durable_memories = parts.relevant_durable_memories;
    snapshot.project_dream = parts.project_dream;
    snapshot.global_dream_fallback = parts.global_dream_fallback;
    snapshot.external_memory = external_memory;
}

pub(crate) fn resolve_base_prompt_for_language<'a>(
    config: &'a AgentLoopConfig,
    session: &'a Session,
) -> &'a str {
    config
        .system_prompt
        .as_deref()
        .or_else(|| first_system_prompt(session))
        .unwrap_or_default()
}

pub(crate) fn workspace_context_from_session(session: &Session) -> Option<String> {
    let workspace_path = bamboo_domain::trim_optional_string(session.workspace_path_meta())?;
    let source = crate::project_context::WorkspaceSource::from_metadata(
        session.raw_metadata(crate::project_context::WORKSPACE_SOURCE_METADATA_KEY),
    );
    let binding = crate::project_context::WorkspaceBindingStatus::from_metadata(
        session.raw_metadata(crate::project_context::WORKSPACE_BINDING_STATUS_METADATA_KEY),
    );
    crate::runtime::context::build_workspace_prompt_context_with_binding_and_source(
        &workspace_path,
        binding,
        Some(source),
    )
}

fn project_context_from_session(session: &Session) -> Option<String> {
    session
        .raw_metadata(crate::project_context::PROJECT_CONTEXT_RENDERED_KEY)
        .and_then(bamboo_domain::trim_nonempty_owned)
}

fn instruction_context_from_session(session: &Session) -> Option<String> {
    session
        .workspace_path_meta()
        .as_deref()
        .and_then(crate::runtime::context::instruction::build_instruction_prompt_context)
}

#[derive(serde::Serialize)]
pub(crate) struct StablePrefixSection {
    pub name: &'static str,
    pub content: String,
}

pub(crate) struct StablePromptFrame {
    pub base: String,
    pub core_directives: String,
    pub tool_guide: String,
}

impl StablePromptFrame {
    pub fn instructions(&self) -> String {
        append_core_agent_directives(&self.base, &self.core_directives)
    }

    pub fn into_sections(self) -> [StablePrefixSection; 3] {
        [
            ("base", self.base),
            ("core_directives", self.core_directives),
            ("tool_guide", self.tool_guide),
        ]
        .map(|(name, content)| StablePrefixSection { name, content })
    }
}

// Keep the cacheable prefix independent of user text and discovery order.
// Active workflows and specialized roles have their own runtime guidance.
fn operating_directives(
    session: &Session,
    config: &AgentLoopConfig,
    catalog: &[ToolSchema],
) -> String {
    let has = |name: &str| {
        catalog.iter().any(|tool| tool.function.name == name)
            && session.allows_model_tool_execution(name)
    };
    let mut text = crate::runtime::context::CORE_AGENT_DIRECTIVES.to_owned();
    if has("workflow_run") {
        text.push_str("\nStart matching executable Workflows via `workflow_run` at the advertised revision when permitted.");
    }
    if has("skills_list") || has("skills_read") || has("load_skill") {
        text.push_str("\nOutside active Workflows, discover a Skill only when useful, permitted and offered by current tools.");
    }
    if has("Task") {
        text.push_str("\nOutside active Workflows, for dependent stages, joins or cross-turn checkpoints, record or resume a matching plan before implementation. Discover Task as needed and build a DAG from the goal and applicable Skill instructions with stable IDs, real dependencies and testable outcomes.");
    }
    if super::capabilities::can_offer_assignment(session, config, catalog) {
        text.push_str("\nWhen useful, delegate independent work by message. Within capacity, send ready assignments together while advancing your own work. Give the goal and needed context. Authorize scoped nested delegation when needed. Verify the child results that affect acceptance.");
    }
    if has("exec_command") || has("write_stdin") {
        text.push_str("\nStart long jobs once. Reuse handles and results. Wait for meaningful changes. If checks yield nothing new, change checks or advance other work.");
    }
    text
}

pub(crate) fn build_stable_prompt_frame<'a>(
    session: &Session,
    config: &AgentLoopConfig,
    tool_schemas: &[ToolSchema],
    exposed: impl IntoIterator<Item = &'a ToolSchema>,
    activated_discoverable_tools: &BTreeSet<String>,
) -> StablePromptFrame {
    let raw_base = resolve_base_prompt_for_language(config, session);
    StablePromptFrame {
        base: normalize_base_prompt(raw_base),
        core_directives: operating_directives(session, config, tool_schemas),
        tool_guide: build_tool_guide_context(
            config,
            tool_schemas,
            exposed,
            raw_base,
            session,
            activated_discoverable_tools,
        ),
    }
}

pub(crate) fn build_tool_guide_context<'a>(
    config: &AgentLoopConfig,
    tool_schemas: &[ToolSchema],
    exposed: impl IntoIterator<Item = &'a ToolSchema>,
    base_prompt_for_language: &str,
    session: &Session,
    activated_discoverable_tools: &BTreeSet<String>,
) -> String {
    let guide_started = std::time::Instant::now();
    let shared = EnhancedPromptBuilder::shared_rules(&config.tool_registry, tool_schemas);
    let selected = std::time::Instant::now();
    let mut tool_guide_context = if let Some(rules) = shared {
        rules.to_owned()
    } else {
        let normalized_base_prompt = normalize_base_prompt(base_prompt_for_language);
        let guide_context = GuideBuildContext {
            activated_discoverable_tools: activated_discoverable_tools.clone(),
            max_examples_per_tool: 1,
            ..GuideBuildContext::from_system_prompt(&normalized_base_prompt)
        };
        EnhancedPromptBuilder::build(
            Some(config.tool_registry.as_ref()),
            tool_schemas,
            &guide_context,
        )
    };
    // This is a host routing preference, including before deferred discovery.
    // Keep it stable as tools load, and omit it when the chat has no browser.
    if tool_schemas.iter().any(|s| s.function.name == "browser") {
        tool_guide_context.push_str(
            "\n- For web pages, prefer this chat's built-in `browser` in the workbench. \
             If deferred, discover `browser` by name. Use desktop tools for native controls. \
             Only open an external browser on explicit request.",
        );
    }
    // Keep registered rules on the full catalog. Only executor guidance
    // follows the current request surface. Before provider selection the
    // diagnostic setup snapshot describes the full eligible catalog.
    if let Some(guidance) = config.guidance_executor.as_ref().and_then(|tools| {
        let bound = tools.for_session(session);
        let names: Vec<_> = exposed
            .into_iter()
            .map(|schema| schema.function.name.as_str())
            .collect();
        bound
            .as_deref()
            .unwrap_or(tools.as_ref())
            .tool_guidance_for(&names)
    }) {
        let guidance = guidance.trim();
        if !guidance.is_empty() {
            if !tool_guide_context.is_empty() {
                tool_guide_context.push_str("\n\n");
            }
            tool_guide_context.push_str(guidance);
        }
    }
    let finished = std::time::Instant::now();
    // The rule check reads the live registry. Rendering includes any custom
    // notes and the current MCP instructions, even on a shared-rules hit.
    tracing::debug!(
        phase = "tool_guide",
        shared_rules = shared.is_some(),
        guide_us = finished.duration_since(guide_started).as_micros() as u64,
        rule_check_ns = selected.duration_since(guide_started).as_nanos() as u64,
        render_ns = finished.duration_since(selected).as_nanos() as u64,
        "[{}] Tool guide context built, length: {} chars",
        session.id,
        tool_guide_context.len()
    );
    tool_guide_context
}

pub(crate) fn apply_system_prompt_contexts(
    session: &mut Session,
    config: &AgentLoopConfig,
    skill_context: &str,
    tool_guide_context: &str,
) -> PromptAssemblyReport {
    migrate_legacy_workspace_prompt(session);
    let raw_base_prompt = config
        .system_prompt
        .clone()
        .or_else(|| {
            session
                .messages
                .iter()
                .find(|message| matches!(message.role, bamboo_agent_core::Role::System))
                .map(|message| message.content.clone())
        })
        .unwrap_or_default();
    let project_context = project_context_from_session(session);
    let workspace_context = workspace_context_from_session(session);
    let instruction_context = instruction_context_from_session(session);
    let env_context = crate::runtime::context::build_env_prompt_context();
    let base_prompt = normalize_base_prompt(&raw_base_prompt);

    // Workspace, Project identity, and repository instructions are model-context
    // blocks. They are reported in the structured snapshot below but never
    // persisted back into System text.
    // Dynamic assembly inputs live in the typed snapshot/ledger, never in the
    // persisted System message. Preserve the loaded skill body under its
    // existing metadata authority so the round assembler can build a typed
    // SkillContext block after this setup phase.
    if skill_context.trim().is_empty() {
        session.metadata.remove("skill.context");
    } else {
        session.set_raw_metadata("skill.context", skill_context.to_string());
    }
    let merged_prompt = base_prompt.clone();
    if let Some(system_message) = session
        .messages
        .iter_mut()
        .find(|message| matches!(message.role, bamboo_agent_core::Role::System))
    {
        if system_message.content != merged_prompt {
            system_message.content = merged_prompt.clone();
        }
    } else if !merged_prompt.is_empty() {
        session
            .messages
            .insert(0, Message::system(merged_prompt.clone()));
    }

    let sections = build_prompt_sections(
        base_prompt.as_str(),
        project_context.as_deref(),
        workspace_context.as_deref(),
        instruction_context.as_deref(),
        env_context.as_deref(),
        skill_context,
        tool_guide_context,
    );
    let report = PromptAssemblyReport::from_sections(sections, merged_prompt.as_str());

    persist_runtime_prompt_metadata(session, &report);
    persist_prompt_snapshot_metadata(session, report.to_prompt_snapshot(merged_prompt.as_str()));
    log_runtime_prompt_assembly_summary(session, &report, merged_prompt.as_str());

    report
}

pub(crate) fn persist_prompt_snapshot_metadata(session: &mut Session, snapshot: PromptSnapshot) {
    session.prompt_snapshot = Some(snapshot);
}

pub fn read_prompt_snapshot_metadata(session: &Session) -> Option<PromptSnapshot> {
    session
        .prompt_snapshot
        .clone()
        .or_else(|| session.metadata_json::<PromptSnapshot>(RUNTIME_PROMPT_SNAPSHOT_KEY))
}

fn read_prompt_memory_observability(session: &Session) -> Option<PromptMemoryObservability> {
    session
        .prompt_snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.prompt_memory_observability.clone())
        .or_else(|| {
            session
                .metadata_json::<PromptMemoryObservability>(RUNTIME_PROMPT_MEMORY_OBSERVABILITY_KEY)
        })
}

pub fn refresh_prompt_snapshot_from_session(session: &mut Session) {
    migrate_legacy_workspace_prompt(session);
    let effective_system_prompt = first_system_prompt(session)
        .unwrap_or_default()
        .trim()
        .to_owned();
    let project_context = project_context_from_session(session);
    let workspace_context = workspace_context_from_session(session);
    let instruction_context = instruction_context_from_session(session);
    let env_context = crate::runtime::context::build_env_prompt_context();
    let skill_context = session.metadata.get("skill.context").cloned();
    let tool_guide_context = extract_wrapped_section(
        &effective_system_prompt,
        TOOL_GUIDE_START_MARKER,
        TOOL_GUIDE_END_MARKER,
    );
    let external_memory = extract_wrapped_section(
        &effective_system_prompt,
        EXTERNAL_MEMORY_START_MARKER,
        EXTERNAL_MEMORY_END_MARKER,
    );
    let task_list = extract_wrapped_section(
        &effective_system_prompt,
        TASK_LIST_START_MARKER,
        TASK_LIST_END_MARKER,
    );

    let base_system_prompt = session
        .metadata
        .get("base_system_prompt")
        .cloned()
        .unwrap_or_else(|| normalize_base_prompt(&effective_system_prompt));
    let mut snapshot = PromptSnapshot {
        base_system_prompt,
        project_context,
        workspace_context,
        instruction_context,
        env_context,
        skill_context,
        tool_guide_context,
        prompt_memory_observability: read_prompt_memory_observability(session),
        task_list,
        effective_system_prompt,
        ..PromptSnapshot::default()
    };
    set_snapshot_memory(&mut snapshot, external_memory);
    snapshot.enhancement_prompt = session
        .enhance_prompt()
        .or_else(|| derive_enhancement_prompt(&snapshot));
    persist_prompt_snapshot_metadata(session, snapshot);
}

fn build_prompt_sections(
    base_prompt: &str,
    project_context: Option<&str>,
    workspace_context: Option<&str>,
    instruction_context: Option<&str>,
    env_context: Option<&str>,
    skill_context: &str,
    tool_guide_context: &str,
) -> Vec<PromptSection> {
    vec![
        PromptSection::new(
            BASE_PROMPT_SECTION_ID,
            PromptLayer::CoreStatic,
            false,
            base_prompt,
        ),
        PromptSection::new(
            PROJECT_CONTEXT_SECTION_ID,
            PromptLayer::EnvironmentProject,
            false,
            project_context.unwrap_or_default(),
        ),
        PromptSection::new(
            WORKSPACE_CONTEXT_SECTION_ID,
            PromptLayer::EnvironmentWorkspace,
            true,
            workspace_context.unwrap_or_default(),
        ),
        PromptSection::new(
            INSTRUCTION_CONTEXT_SECTION_ID,
            PromptLayer::EnvironmentInstruction,
            true,
            instruction_context.unwrap_or_default(),
        ),
        PromptSection::new(
            ENV_CONTEXT_SECTION_ID,
            PromptLayer::EnvironmentConfiguration,
            true,
            env_context.unwrap_or_default(),
        ),
        PromptSection::new(
            SKILL_CONTEXT_SECTION_ID,
            PromptLayer::SkillMetadata,
            true,
            skill_context,
        ),
        PromptSection::new(
            TOOL_GUIDE_SECTION_ID,
            PromptLayer::CapabilityTool,
            true,
            tool_guide_context,
        ),
    ]
}

/// Recover a legacy persisted workspace marker once, then remove legacy
/// host-owned sections from every persisted System message.
///
/// Existing metadata always wins. Marker parsing exists only at this migration
/// boundary and is never used by normal round assembly.
pub(crate) fn migrate_legacy_workspace_prompt(session: &mut Session) -> bool {
    let authoritative_path = bamboo_domain::trim_optional_string(session.workspace_path_meta());
    let mut recovered_path = None;
    let mut changed = false;

    for message in session
        .messages
        .iter_mut()
        .filter(|message| matches!(message.role, bamboo_agent_core::Role::System))
    {
        // A marker-free System message is already canonical. The stripping
        // helpers trim their input even when they find no generated section;
        // doing that after a Child's running checkpoint changes its transcript
        // bytes and makes the Host's broker terminal receipt unprovable.
        let has_legacy_section = [
            (PROJECT_CONTEXT_START_MARKER, PROJECT_CONTEXT_END_MARKER),
            (WORKSPACE_CONTEXT_START_MARKER, WORKSPACE_CONTEXT_END_MARKER),
            (
                INSTRUCTION_CONTEXT_START_MARKER,
                INSTRUCTION_CONTEXT_END_MARKER,
            ),
            (ENV_CONTEXT_START_MARKER, ENV_CONTEXT_END_MARKER),
            (SKILL_CONTEXT_START_MARKER, SKILL_CONTEXT_END_MARKER),
            (TOOL_GUIDE_START_MARKER, TOOL_GUIDE_END_MARKER),
        ]
        .iter()
        .any(|(start, end)| prompt_block_range(&message.content, start, end).is_some())
            || legacy_unwrapped_workspace_context_bounds(&message.content).is_some();
        if !has_legacy_section {
            continue;
        }
        if authoritative_path.is_none() && recovered_path.is_none() {
            recovered_path = extract_workspace_context(&message.content)
                .as_deref()
                .and_then(workspace_path_from_context)
                .map(ToString::to_string);
        }
        let without_env = strip_contexts(&message.content);
        let without_skill = strip_existing_skill_context(&without_env);
        let cleaned = strip_existing_tool_guide_context(&without_skill);
        if cleaned != message.content {
            message.content = cleaned;
            changed = true;
        }
    }

    if changed {
        session.messages.retain(|message| {
            !matches!(message.role, bamboo_agent_core::Role::System)
                || !message.content.trim().is_empty()
        });
        session.prompt_snapshot = None;
        session.metadata.remove(RUNTIME_PROMPT_SNAPSHOT_KEY);
    }

    if authoritative_path.is_none() {
        if let Some(path) = bamboo_domain::trim_optional_string(recovered_path) {
            session.set_workspace_path_meta(path);
            session.set_raw_metadata(
                crate::project_context::WORKSPACE_SOURCE_METADATA_KEY,
                crate::project_context::WorkspaceSource::Session
                    .as_str()
                    .to_string(),
            );
            session.set_raw_metadata(
                crate::project_context::WORKSPACE_BINDING_STATUS_METADATA_KEY,
                crate::project_context::WorkspaceBindingStatus::Unregistered
                    .as_str()
                    .to_string(),
            );
            changed = true;
        }
    }

    changed
}

pub(crate) fn normalize_base_prompt(prompt: &str) -> String {
    let without_env = strip_contexts(prompt);
    let without_external_memory = strip_existing_external_memory(&without_env);
    let without_task_list = strip_existing_task_list(&without_external_memory);
    let without_plan_mode = strip_existing_plan_mode_instructions(&without_task_list);
    let without_plan_runtime = strip_existing_plan_runtime_context(&without_plan_mode);
    // The session goal now rides a dedicated volatile block, never the system
    // field. Strip any goal left in a legacy persisted System message so it can't
    // re-leak into the cached `base` block (the goal-leak fix).
    let without_goal = strip_existing_goal(&without_plan_runtime);
    let without_skill = strip_existing_skill_context(&without_goal);
    let without_tool_guide = strip_existing_tool_guide_context(&without_skill);
    // Strip framework directives too, so normalize yields a clean base uniformly
    // with every other framework-injected section. They are re-added (idempotent)
    // by `append_core_agent_directives` during assembly; stripping here keeps a
    // clean base even if directives ever leak into a persisted System message.
    let without_directives = strip_existing_core_directives(&without_tool_guide);
    merge_system_prompt_with_contexts(&without_directives, "", "")
}

fn derive_enhancement_prompt(snapshot: &PromptSnapshot) -> Option<String> {
    let base = bamboo_domain::trim_nonempty(&snapshot.base_system_prompt)?;
    let mut stripped = snapshot.effective_system_prompt.trim().to_owned();
    for section in [
        &snapshot.project_context,
        &snapshot.workspace_context,
        &snapshot.instruction_context,
        &snapshot.env_context,
        &snapshot.skill_context,
        &snapshot.tool_guide_context,
        &snapshot.external_memory,
        &snapshot.task_list,
    ]
    .into_iter()
    .filter_map(|value| value.as_deref().and_then(bamboo_domain::trim_nonempty))
    {
        stripped = stripped.replace(section, "");
    }
    bamboo_domain::trim_nonempty_owned(stripped.trim().strip_prefix(base)?)
}

fn extract_workspace_context(prompt: &str) -> Option<String> {
    extract_wrapped_section(
        prompt,
        WORKSPACE_CONTEXT_START_MARKER,
        WORKSPACE_CONTEXT_END_MARKER,
    )
    .or_else(|| extract_legacy_workspace_context(prompt))
}

// Both legacy migration and normalization remove these four sections in
// the same order. Legacy workspace detection observes the original leading
// whitespace when there was no project block.
fn strip_contexts(prompt: &str) -> String {
    let project_free;
    let prompt = if prompt.contains(PROJECT_CONTEXT_START_MARKER) {
        project_free = strip_wrapped_sections(
            prompt.trim(),
            PROJECT_CONTEXT_START_MARKER,
            PROJECT_CONTEXT_END_MARKER,
        );
        &project_free
    } else {
        prompt
    };
    let workspace_free = strip_workspace_context(prompt);
    let instruction_free = strip_wrapped_sections(
        &workspace_free,
        INSTRUCTION_CONTEXT_START_MARKER,
        INSTRUCTION_CONTEXT_END_MARKER,
    );
    strip_existing_env_context(&instruction_free)
}

fn strip_workspace_context(prompt: &str) -> String {
    let generated = prompt.contains(WORKSPACE_CONTEXT_START_MARKER)
        || legacy_unwrapped_workspace_context_bounds(prompt).is_some();
    let mut current = strip_wrapped_sections(
        prompt.trim(),
        WORKSPACE_CONTEXT_START_MARKER,
        WORKSPACE_CONTEXT_END_MARKER,
    );
    while let Some((start, end)) = legacy_unwrapped_workspace_context_bounds(&current) {
        current = remove_prompt_range(&current, start..end);
    }
    if generated {
        let guidance = crate::runtime::context::workspace_prompt_guidance();
        if let Some(section) = bamboo_domain::trim_nonempty(&guidance) {
            while let Some(start) = current.find(section) {
                current = remove_prompt_range(&current, start..start + section.len());
            }
        }
    }
    current
}

fn workspace_path_from_context(context: &str) -> Option<&str> {
    let context = context.trim();
    let start = context.find(WORKSPACE_CONTEXT_PREFIX)?;
    let rest = &context[start + WORKSPACE_CONTEXT_PREFIX.len()..];
    let first_line = rest.lines().next()?.trim();
    (!first_line.is_empty()).then_some(first_line)
}

fn extract_wrapped_section(prompt: &str, start_marker: &str, end_marker: &str) -> Option<String> {
    bamboo_domain::trim_nonempty_owned(
        &prompt[prompt_block_range(prompt, start_marker, end_marker)?],
    )
}

fn extract_legacy_workspace_context(prompt: &str) -> Option<String> {
    let (start_idx, end_idx) = legacy_unwrapped_workspace_context_bounds(prompt)?;
    let section = prompt[start_idx..end_idx].trim();
    (!section.is_empty()).then(|| section.to_string())
}

fn log_runtime_prompt_assembly_summary(
    session: &Session,
    report: &PromptAssemblyReport,
    final_prompt: &str,
) {
    let session_id = session.id.as_str();

    tracing::info!(
        "[{}] Runtime prompt assembly summary: composer_version={}, {}, {}, sections={}",
        session_id,
        report.version,
        report.component_flags_value(),
        report.component_lengths_value(),
        report.section_layout_value(),
    );

    tracing::debug!(
        "[{}] Runtime prompt assembly details: final_len={}, section_count={}",
        session_id,
        report.final_len,
        report.sections.len(),
    );
    tracing::debug!(
        "[{}] ========== EFFECTIVE SYSTEM PROMPT AFTER SESSION SETUP ==========",
        session_id
    );
    tracing::debug!("[{}] {}", session_id, final_prompt);
    tracing::debug!(
        "[{}] ========== END EFFECTIVE SYSTEM PROMPT AFTER SESSION SETUP ==========",
        session_id
    );
}

fn persist_runtime_prompt_metadata(session: &mut Session, report: &PromptAssemblyReport) {
    session.set_raw_metadata(RUNTIME_PROMPT_VERSION_KEY, report.version.to_string());
    session.set_raw_metadata(RUNTIME_PROMPT_FLAGS_KEY, report.component_flags_value());
    session.set_raw_metadata(RUNTIME_PROMPT_LENGTHS_KEY, report.component_lengths_value());
    session.set_raw_metadata(
        RUNTIME_PROMPT_SECTION_LAYOUT_KEY,
        report.section_layout_value(),
    );
}

#[cfg(test)]
mod block_refactor_tests {
    use super::normalize_base_prompt;

    /// Regression guard for the goal-leak fix: a goal block left in a legacy
    /// persisted System message must be stripped by `normalize_base_prompt`, so
    /// it never re-enters the cached `base` system block. The goal now rides a
    /// dedicated volatile tail block instead.
    #[test]
    fn normalize_strips_legacy_goal_block_so_it_cannot_leak_into_base() {
        let with_goal = "You are Bodhi.\n\n\
<!-- BAMBOO_GOAL_START -->\n## Session Goal\nship the feature\n<!-- BAMBOO_GOAL_END -->";
        let base = normalize_base_prompt(with_goal);
        assert!(base.contains("You are Bodhi."));
        assert!(
            !base.contains("BAMBOO_GOAL_START"),
            "goal markers must be stripped from base"
        );
        assert!(
            !base.contains("ship the feature"),
            "goal text must not leak into the cached base block"
        );
    }
}
