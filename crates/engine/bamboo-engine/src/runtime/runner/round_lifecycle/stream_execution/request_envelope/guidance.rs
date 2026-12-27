//! Host state is reconciled into the durable ledger. Per-request advice
//! and loop guidance must stay outside that ledger.
use super::super::{
    build_exec_session_continuation_context_block, comparison_available, completed_mcp_batch,
    history_actions_callable, MCP_RESULT_GUIDANCE,
};
use super::{continuity, ordinary_projection_root, uses_sticky_fallback, Inputs};
use crate::runtime::runner::session_setup::prompt_envelope::{
    build_active_workflow_context_block, build_agent_hook_context_block, build_child_tool_guidance,
    build_conversation_summary_context_block, build_goal_context_block,
    build_history_boundary_context_block, build_plan_mode_context_block,
    build_plan_runtime_context_block, build_project_resources_context_block,
    build_root_orchestration_context_block, build_session_identity_context_block,
    build_task_list_context_block,
};
use bamboo_agent_core::{
    ContextBlock, ContextBlockPriority, ContextBlockStability, ContextBlockType, Message, Session,
};
use bamboo_domain::{PromptBlock, ProviderFamily};
use bamboo_tools::exposure::activated_discoverable_tools;
use std::collections::BTreeSet;

const SESSION_LOOP_CONTROL_GUIDANCE: &str = "Use session_loop when the current user explicitly asks to set a fixed recurring task for this chat or to manage its loop. If the task or interval is unclear, ask the user. Require the current user's own request or confirmation before changing the loop, and confirm a change only after the tool succeeds.";

pub(super) struct HostContext {
    pub(super) context_blocks: Vec<ContextBlock>,
    pub(super) sticky_root_policy: Option<ContextBlock>,
    pub(super) plain_root_task: bool,
    pub(super) supervisor_policy_digest: Option<String>,
    pub(super) workflow_is_active: bool,
}

impl Inputs<'_> {
    pub(super) fn host_context(
        &self,
        session: &Session,
        requested_family: Option<ProviderFamily>,
        activated: &BTreeSet<String>,
        stable_instructions: &str,
    ) -> HostContext {
        let Self {
            prepared_context,
            config,
            tool_schemas,
            wire_tool_schemas,
            loading_mode,
            native_protocol,
            ..
        } = *self;
        // Host-owned context (task list, plan state, summary) is
        // reconciled into durable typed events. Initial snapshots lead the real
        // transcript; later changes append after the prior request boundary.
        // Session identity leads this run so a newly seeded ledger places it
        // immediately after the invariant tool-guide prefix. It deliberately does
        // not participate in `build_compression_context_blocks`: a fork/copy must
        // never inherit a stale Session ID through generated summary text.
        let mut sticky_root_policy = None;
        let mut plain_root_task = false;
        let mut context_blocks = vec![build_session_identity_context_block(session)];
        let mut orchestration = build_root_orchestration_context_block(session);
        let supervisor_policy_digest = orchestration
            .as_ref()
            .filter(|_| session.supervisor_incarnation_id().is_some())
            .map(bamboo_domain::model_context_block_sha256);
        // Work creation receipts cover the first input. Attach review guidance to
        // the model context of the bound Worker without rewriting that input.
        let handoff = if config.ticket_worker_plan.is_some() {
            Some(ContextBlock::new(
                ContextBlockType::RootOrchestration,
                ContextBlockPriority::High,
                ContextBlockStability::RoundDynamic,
                "Work Delivery Evidence",
                bamboo_orchestration::managed_work::WORK_HANDOFF_GUIDANCE,
            ))
        } else {
            bamboo_orchestration::managed_session::worker_handoff_context(
                session,
                config.guidance_active_run_id.as_deref(),
            )
        };
        if let Some(handoff) = handoff {
            if let Some(block) = orchestration.as_mut() {
                block.content.push_str("\n\n");
                block.content.push_str(&handoff.content);
            } else {
                orchestration = Some(handoff);
            }
        } else if requested_family == Some(ProviderFamily::OpenAi)
            && native_protocol.is_none()
            && uses_sticky_fallback(loading_mode)
            && (session.root_orchestration_prompt_enabled()
                || (orchestration.is_none()
                    && session.task_list.as_ref().is_some_and(|list| {
                        list.session_id == session.id && !list.items.is_empty()
                    })))
            && ordinary_projection_root(session, config)
        {
            // OpenAI sticky fallback without an explicit native protocol can use
            // Chat or Responses. Project only the selected Root policy, never a
            // Worker handoff. Native replay is still resolved at its own anchors.
            if session.root_orchestration_prompt_enabled() {
                sticky_root_policy = orchestration.clone();
            } else {
                plain_root_task = true;
            }
        }
        context_blocks.extend(orchestration);
        let newly_activated = activated_discoverable_tools(session)
            .difference(activated)
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        if !newly_activated.is_empty() {
            let schemas = tool_schemas
                .iter()
                .filter(|schema| {
                    newly_activated
                        .contains(&bamboo_domain::canonical_tool_name(&schema.function.name))
                })
                .cloned()
                .collect::<Vec<_>>();
            let guide_context = bamboo_tools::guide::context::GuideBuildContext {
                activated_discoverable_tools: newly_activated,
                include_best_practices: false,
                max_examples_per_tool: 1,
                ..bamboo_tools::guide::context::GuideBuildContext::from_system_prompt(
                    stable_instructions,
                )
            };
            let content = bamboo_tools::guide::EnhancedPromptBuilder::build(
                Some(config.tool_registry.as_ref()),
                &schemas,
                &guide_context,
            );
            if !content.is_empty() {
                context_blocks.push(ContextBlock::new(
                    ContextBlockType::ToolGuide,
                    ContextBlockPriority::High,
                    ContextBlockStability::RoundDynamic,
                    "Activated Tool Guidance",
                    content,
                ));
            }
        }
        let active_workflow = build_active_workflow_context_block(session);
        let workflow_is_active = active_workflow.is_some();
        context_blocks.extend(active_workflow);
        context_blocks.extend(build_project_resources_context_block(session));
        context_blocks.extend(build_task_list_context_block(session));
        // Session goal rides the volatile tail (built directly from the active goal),
        // NOT injected into the system message — so a goal change never invalidates
        // the cached system prefix (goal-leak fix).
        context_blocks.extend(build_goal_context_block(config.active_goal()));
        context_blocks.extend(build_agent_hook_context_block(session));
        // Plan runtime + plan mode blocks are built DIRECTLY from session state (the
        // active PlanModeState + persisted plan artifacts), not reparsed from markers
        // injected into the system message — so the system prefix stays cache-stable
        // across plan transitions.
        context_blocks.extend(build_plan_runtime_context_block(
            session,
            config.app_data_dir.as_deref(),
        ));
        context_blocks.extend(build_plan_mode_context_block(session));
        context_blocks.extend(continuity::user_sources(
            session,
            config.context_management.strategy,
            history_actions_callable(
                session,
                wire_tool_schemas,
                &["read_around", "search_current"],
            ),
            &prepared_context.messages,
        ));
        context_blocks.extend(build_conversation_summary_context_block(session));
        context_blocks.extend(build_history_boundary_context_block(session));

        HostContext {
            context_blocks,
            sticky_root_policy,
            plain_root_task,
            supervisor_policy_digest,
            workflow_is_active,
        }
    }

    pub(super) fn append_advisories<'a>(
        &self,
        session: &Session,
        real_transcript: &[Message],
        model_transcript: &mut Vec<Message>,
        live_routes: Option<ContextBlock>,
        request_advisories: impl IntoIterator<Item = &'a str>,
    ) {
        let Self {
            config,
            tool_schemas,
            wire_tool_schemas,
            standalone_discovery,
            ..
        } = *self;
        model_transcript.extend(request_advisories.into_iter().map(Message::user));
        if let Some(block) = build_child_tool_guidance(session, tool_schemas) {
            model_transcript.push(block.render_runtime_context_message());
        }
        if standalone_discovery {
            model_transcript.push(Message::user(
            "This request is for tool discovery only. Call discover_capabilities once by itself. Continue the task using the returned definition in the next round.",
        ));
        } else if let Some(block) = live_routes {
            model_transcript.push(block.render_runtime_context_message());
        }
        if !standalone_discovery && bamboo_tools::tools::exec_command::evaluation::enabled() {
            model_transcript.push(Message::user(
            "Evaluation workspace\nUse only authorized task inputs and resources. Do not search for \
             hidden answers, grader files, agent logs, credentials or controller metadata. \
             Build independent checks from the request. Use the worker's TMPDIR when available \
             for scratch work, and deliver requested results in their actual destinations.",
        ));
        }
        let mcp_result =
            !standalone_discovery && completed_mcp_batch(real_transcript, tool_schemas);
        if !standalone_discovery
            && !mcp_result
            && comparison_available(session, config, wire_tool_schemas)
        {
            model_transcript.push(Message::user(
            "Host assumption check\nSeparate requirements from examples. Reuse existing evidence. \
             Test the most consequential uncertain premise first. Use exec_command.assumption \
             with distinct predictions for one independent observation. Revisit contradictions. \
             Neither shared_literal nor inconclusive confirms a prediction. \
             Before changing a working result, preserve it and test the proposal separately on \
             the same inputs. Keep the current version on uncertainty, ties or lost correct results. \
             Optional Python 3.8+ checks in exec_command for material gaps only\n\
             import os, runpy\n\
             h = runpy.run_path(os.environ['BAMBOO_COMPARE_PY'])\n\
             print(h['compare_revision'](expected, current, proposed, source='describe control'))\n\
             Use ID-to-scalar dicts with fixed independent expectations. Set proxy=True for \
             partial or substitute references. Only prefer_proposed supports replacement on these checks. \
             For omissions or transformations, map rule names to affected ID lists\n\
             print(h['audit_assumptions'](before, after, rules, source='describe baseline'))\n\
             Test high-impact assumptions first with distinct same-type predictions and a zero-argument \
             independent probe\n\
             proof = h['check_assumption']('A', {'A': x, 'B': y}, probe, source='describe control')\n\
             Pass evidence={'A': proof} to the audit when relevant.\n\
             For performance objectives, compare repeat-safe functions on the same inputs. \
             Check each full result against an independent expectation before comparing medians.\n\
             print(h['compare']({'a': run_a, 'b': run_b}, lambda result: result == expected))\n\
             Verify the selected delivery and disclose remaining gaps.",
        ));
        }
        if bamboo_tools::tools::exec_command::ExecCommandScope::current()
            .and_then(|scope| scope.input_copy(&session.id))
            .is_some()
        {
            model_transcript.push(Message::user(
            "Host input protection\nA private pre-run backup is retained locally. Ordinary exec_command \
             has a separate temporary working copy under the BAMBOO_INPUT_COPY environment variable. \
             Before opening fragile inputs, use this copy, including related files, for probes and repairs. \
             Even inspection can change or discard data. Check the variable and files first: hidden, \
             sensitive and linked entries may be absent. Restore damaged inputs only where authorized. \
             Verify and save requested outputs in the actual workspace before finishing. The copy is \
             temporary. Existing permissions and task constraints still apply.",
        ));
        }
        if let Some(deadline) = config.run_deadline {
            // Sample only the caller's explicit clock. A fresh reading belongs to
            // this request, outside the durable ledger and the cacheable prefix.
            let remaining = deadline.remaining();
            let advice = if remaining <= deadline.delivery_reserve() {
                " Stop optional experiments. Save and verify the best valid result now where authorized. Report any unmet requirements."
            } else {
                " Reserve time to verify delivery. Keep any authorized output in place while refining it."
            };
            model_transcript.push(Message::user(format!(
                "Host execution deadline\nTime remaining: {}s.{advice}",
                remaining.as_secs()
            )));
        }
        if let Some(block) =
            build_exec_session_continuation_context_block(session, wire_tool_schemas, config)
        {
            // This snapshot is current request context, never a second durable
            // handle inventory. Keeping it outside the ledger also removes every
            // stale ID from the next request as soon as its terminal poll consumes it.
            model_transcript.push(block.render_runtime_context_message());
        }
        if mcp_result {
            model_transcript.push(Message::user(MCP_RESULT_GUIDANCE));
        }
    }

    pub(super) fn append_loop_guidance(
        &self,
        lane_system: &mut String,
        system_blocks: &mut Vec<PromptBlock>,
    ) {
        // Loop guidance is specific to this request and leaves the durable prompt
        // and its cache prefix intact when the next turn uses a different surface.
        let loop_guidance = self
            .config
            .paced_loop_turn
            .as_ref()
            .and_then(|turn| turn.system_guidance.as_deref())
            .or_else(|| {
                self.tool_schemas
                    .iter()
                    .any(|schema| {
                        schema.function.name
                            == bamboo_agent_core::tools::context::SESSION_LOOP_TOOL_NAME
                    })
                    .then_some(SESSION_LOOP_CONTROL_GUIDANCE)
            });
        if let Some(guidance) = loop_guidance {
            if !lane_system.is_empty() {
                lane_system.push_str("\n\n");
            }
            lane_system.push_str(guidance);
            if !system_blocks.is_empty() {
                system_blocks.push(
                    PromptBlock::new("paced_loop", ContextBlockType::CoreDirectives, guidance)
                        .with_stability(ContextBlockStability::RoundDynamic),
                );
            }
        }
    }
}
