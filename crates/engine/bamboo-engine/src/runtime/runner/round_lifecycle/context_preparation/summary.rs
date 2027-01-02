//! A pass can adopt previously completed work, finish locally, schedule a job,
//! or run a bounded model request. Only a committed plan publishes a new view.
use super::super::{continuity, stream_execution, token_budget};
use super::*;
use crate::runtime::context_compaction::BackgroundMessageSummaries;
use bamboo_compression::CompressionCandidatePlan;
use bamboo_domain::ResultContext;
use std::ops::ControlFlow::Break;

mod admission;
mod commit;
mod generation;
mod planning;
mod retry;
mod validation;

type Outcome = Result<bool, AgentError>;
type ProjectionAttempt = (AutomaticMessageSummaryAttempt, [u8; 32]);

#[derive(Clone, Copy)]
struct Request<'a> {
    config: &'a AgentLoopConfig,
    model_name: &'a str,
    session_id: &'a str,
    tool_schemas: &'a [ToolSchema],
    llm: &'a Arc<dyn LLMProvider>,
    budget: &'a TokenBudget,
    range: bamboo_domain::budget_types::CompressionThresholds,
    counter: &'a TiktokenTokenCounter,
    event_tx: Option<&'a mpsc::Sender<AgentEvent>>,
    phase_label: &'a str,
    cancel_token: Option<&'a CancellationToken>,
    round_deadline: &'a RoundSummaryDeadline,
    message_summary: bool,
    automatic_summary: bool,
    user_command: bool,
}

impl Request<'_> {
    fn automatic_cancel(&self) -> Option<&CancellationToken> {
        self.cancel_token.filter(|_| self.automatic_summary)
    }

    fn defer_no_progress(&self) {
        if let Some(tx) = self.event_tx {
            let _ = tx.try_send(context_compression_status(
                self.phase_label,
                "deferred_no_progress",
            ));
        }
    }
}

/// Frozen observations made before history is reopened or any model is called.
struct Pass<'a> {
    request: Request<'a>,
    before: u32,
    active_tokens: u32,
    usage_percent: f64,
    auto_threshold: f64,
    trigger_type: CompressionTriggerType,
    switching_summary: bool,
    legacy_vision_images: bool,
    background: Option<&'a BackgroundMessageSummaries>,
    activity: Option<Arc<ContextCompaction>>,
    logical_pass_id: String,
    projection_route: Option<PrimarySummaryProjectionRoute>,
}

impl Pass<'_> {
    fn llm(&self) -> &Arc<dyn LLMProvider> {
        self.projection_route
            .as_ref()
            .map_or(self.request.llm, |route| &route.snapshot)
    }

    fn route_changed(&self) -> bool {
        self.projection_route
            .as_ref()
            .is_some_and(|route| !route.is_current(self.request.llm))
    }

    fn route_confirmed(&self) -> bool {
        self.projection_route
            .as_ref()
            .is_some_and(|route| route.is_current(self.request.llm))
    }

    fn publish_pressure(&self, session: &Session) {
        publish_compaction_pressure(
            session,
            self.request.event_tx,
            self.request.budget,
            self.before,
            self.usage_percent,
        );
    }
}

/// Mutations outside the staged history are held until a successful checkpoint.
struct Output<'session, 'context> {
    destination: Option<&'session mut Session>,
    prepared: Option<&'context mut Option<PreparedContext>>,
}

impl Output<'_, '_> {
    fn publish(self, session: &mut Session, prepared_context: PreparedContext) {
        if let Some(live) = self.destination {
            session
                .compression_events
                .last_mut()
                .expect("summary event")
                .rebuilt_from_history = true;
            *live = session.clone();
        }
        if let Some(output) = self.prepared {
            *output = Some(prepared_context);
        }
    }
}

/// One pass owns at most one reserved terminal event. Waiting for space in the
/// event queue must not extend the automatic deadline.
struct Run<'pass, 'a> {
    pass: &'pass Pass<'a>,
    timing: logging::SummaryTiming,
    terminal: Option<mpsc::Permit<'a, AgentEvent>>,
}

impl Run<'_, '_> {
    fn interrupted(&mut self, interruption: SummaryInterruption) -> Outcome {
        let Request {
            round_deadline,
            phase_label,
            ..
        } = self.pass.request;
        let timing = &self.timing;
        let activity = self.pass.activity.as_deref();
        let (status, result) = match interruption {
            SummaryInterruption::Cancelled => ("cancelled", Err(AgentError::Cancelled)),
            SummaryInterruption::Deadline => ("failed_summary_deadline", Ok(false)),
        };
        if matches!(interruption, SummaryInterruption::Deadline) {
            round_deadline.protect_after_timeout();
        }
        timing.interrupted(phase_label, status);
        if let Some(activity) = activity {
            if matches!(interruption, SummaryInterruption::Deadline) {
                activity.timed_out(
                    &timing.current_stage(),
                    timing.elapsed_ms(),
                    Some(round_deadline),
                );
            }
            activity.record_outcome(match interruption {
                SummaryInterruption::Deadline => "timed_out",
                SummaryInterruption::Cancelled => "cancelled",
            });
        }
        self.send(status);
        result
    }

    fn before_start(&mut self, interruption: SummaryInterruption) -> Outcome {
        // No "started" event was emitted yet. A cancellation stays silent.
        if matches!(interruption, SummaryInterruption::Cancelled) {
            self.timing
                .interrupted(self.pass.request.phase_label, "cancelled");
            return Err(AgentError::Cancelled);
        }
        self.interrupted(interruption)
    }

    fn send(&mut self, status: &str) {
        let request = self.pass.request;
        send_summary_terminal_status(
            request.event_tx,
            request.phase_label,
            self.terminal.take(),
            status,
        );
    }

    async fn status(&mut self, status: &str) {
        let request = self.pass.request;
        emit_summary_terminal_status(
            request.event_tx,
            request.phase_label,
            self.terminal.take(),
            status,
            request.automatic_summary,
        )
        .await;
    }

    async fn exceeded(&mut self, projected_tokens: u32) -> Outcome {
        let request = self.pass.request;
        let target = request.range.target_tokens;
        self.status(&format!("failed_postcondition:provider request exceeds target (projected={projected_tokens}, target={})", target)).await;
        command_target_outcome(request.user_command, projected_tokens, target)
    }
}

/// Values that survive admission only on the synchronous model path.
struct Generation {
    candidate: CompressionCandidatePlan,
    route: SummaryModelRoute,
    existing_summary: Option<String>,
    compression_instructions: Option<String>,
    compression_context_blocks: Vec<ContextBlock>,
    projection_context_hashes: Option<ProjectionContextHashes>,
    pressure: Option<Pressure>,
    diagnostic: Recovery,
}

/// Generated text is still provisional. Carry both identities through the
/// projection so a changed request cannot suppress a later attempt.
struct Generated<'a> {
    candidate: CompressionCandidatePlan,
    summary_report: crate::llm_summarizer::SummarizationReport,
    summarizer: &'a LlmSummarizer,
    summary_model: &'a str,
    attempt: Option<AutomaticMessageSummaryAttempt>,
    projection: Option<ProjectionAttempt>,
    pressure: Option<Pressure>,
    diagnostic: Recovery,
    start: Instant,
    deadline: Option<tokio::time::Instant>,
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_summary_compression(
    session: &mut Session,
    projection: RequestProjection<'_>,
    session_id: &str,
    budget: &TokenBudget,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    phase_label: &str,
    forced_trigger_type: Option<CompressionTriggerType>,
    mut prepared_output: Option<&mut Option<PreparedContext>>,
    cancel_token: Option<&CancellationToken>,
    round_deadline: &RoundSummaryDeadline,
) -> Result<bool, AgentError> {
    let RequestProjection {
        config,
        model_name,
        tool_schemas,
        llm,
        ..
    } = projection;
    if cancel_token.is_some_and(CancellationToken::is_cancelled) {
        return Err(AgentError::Cancelled);
    }
    let budget = config
        .context_management
        .apply_compression_policy(budget.clone());
    let budget = &budget;
    ensure_compression_range(budget)?;
    let range = budget.compression_thresholds();
    let message_summary =
        config.context_management.strategy == ContextManagementStrategy::MessageSummary;
    let manual_requested = session.force_manual_compression.is_some()
        || matches!(forced_trigger_type, Some(CompressionTriggerType::Manual));
    let automatic_summary = !manual_requested
        && matches!(
            forced_trigger_type,
            None | Some(CompressionTriggerType::Auto)
        );
    // Reconciliation may prepare this same round again. Once we have fallen
    // back to intact input or offered a one-turn decision, never start new
    // optional work, even when the raw preflight exceeds the request limit.
    // Manual and explicit overflow recovery retain their own admission.
    if automatic_summary && round_deadline.requires_intact_input() {
        return Ok(false);
    }
    if automatic_summary
        && round_deadline
            .deadline
            .get()
            .is_some_and(|deadline| tokio::time::Instant::now() >= *deadline)
    {
        return Ok(false);
    }
    let counter = TiktokenTokenCounter::default();
    let ledger_usage = enforce_model_context_ledger_retention(session, budget, &counter);
    // All strategies admit maintenance against the same complete request.
    // This pure preflight includes schemas/native content without paid image
    // transforms; reported exposure remains a conservative stale-usage floor.
    let preflight = retrieval_window_preflight(session, projection, budget, &counter).await?;
    let user_command = matches!(forced_trigger_type, Some(CompressionTriggerType::Manual));
    let background_jobs = config
        .background_message_summaries
        .as_ref()
        .filter(|_| config.persistence.is_some());
    let can_schedule_background = background_jobs.is_some()
        && message_summary
        && forced_trigger_type.is_none()
        && prepared_output.is_some()
        && preflight.active_tokens < range.input_limit
        && !bamboo_domain::message_summary_tool_work_pending(session);

    let request = Request {
        config,
        model_name,
        session_id,
        tool_schemas,
        llm,
        budget,
        range,
        counter: &counter,
        event_tx,
        phase_label,
        cancel_token,
        round_deadline,
        message_summary,
        automatic_summary,
        user_command,
    };
    let before = preflight.active_tokens;
    if let Some(jobs) = background_jobs {
        if let Break(applied) = request
            .poll(
                session,
                jobs,
                can_schedule_background,
                before,
                prepared_output.as_deref_mut(),
            )
            .await?
        {
            return Ok(applied);
        }
    }
    let switching_summary = (user_command && config.rebuild_summary_part.is_some())
        || session.compression_events.last().is_some_and(|event| {
            match config.context_management.strategy {
                ContextManagementStrategy::MessageSummary => {
                    event.kind != bamboo_domain::CompressionEventKind::MessageSummary
                }
                ContextManagementStrategy::Summary => {
                    event.kind != bamboo_domain::CompressionEventKind::Summary
                }
                _ => false,
            }
        });
    if user_command && !switching_summary && before <= range.target_tokens {
        tracing::debug!(
            session_id,
            active_tokens = before,
            target_tokens = range.target_tokens,
            "Context already fits the command's target"
        );
        return Ok(false);
    }
    let exposure = estimate_context_compression_exposure_with_fixed_tokens(
        session,
        model_name,
        Some(budget),
        ledger_usage.tokens,
    );
    let pruning = tool_output_pruning::enabled(session, config) && preflight.history_slice_callable;
    let active_tokens = exposure.active_tokens.max(before);
    let compression_window = budget.compression_window_tokens();
    let usage_percent =
        exposure
            .active_usage_percent
            .max(bamboo_compression::context_window_usage_percent(
                before,
                compression_window,
            ));
    let auto_threshold =
        bamboo_compression::context_window_usage_percent(range.trigger_tokens, compression_window);
    let Some(trigger) = admission::Trigger::resolve(
        forced_trigger_type.as_ref(),
        manual_requested,
        usage_percent,
        auto_threshold,
    ) else {
        return Ok(false);
    };
    let legacy_vision_images = config
        .image_fallback
        .as_ref()
        .is_some_and(|fallback| fallback.mode == crate::ImageFallbackMode::Vision)
        && session
            .uncompressed_messages()
            .any(transforms::has_image_parts);
    if prepared_output.is_none()
        && legacy_vision_images
        && llm.supports_vision(model_name).await
        && llm.vision_support_override(model_name).await != Some(true)
    {
        session
            .force_manual_compression
            .get_or_insert_with(String::new);
        emit_context_compression_status(event_tx, phase_label, "deferred_vision_transform").await;
        // Overflow recovery may retry through pre-turn preparation, which now
        // owns the sole paid transform and can reuse it for actual dispatch.
        return Ok(matches!(
            forced_trigger_type.as_ref(),
            Some(CompressionTriggerType::CriticalOverflow)
        ));
    }

    // Running tasks do not postpone maintenance past the shared trigger.
    // Message/tool protocol completeness is still checked by the planner.
    tracing::debug!(
        session_id,
        phase_label,
        input_limit = range.input_limit,
        headroom = range.headroom,
        trigger_tokens = range.trigger_tokens,
        target_tokens = range.target_tokens,
        "Resolved shared dynamic context compression range"
    );

    if pruning
        && !legacy_vision_images
        && trigger.allow_pruning
        && Box::pin(tool_output_pruning::try_apply(
            session,
            config,
            model_name,
            tool_schemas,
            llm,
            budget,
            &counter,
            before,
        ))
        .await?
    {
        return Ok(false);
    }

    // Cheap estimates cannot attest a paid legacy rewrite or provider-native
    // replay. Those paths use the complete staged projection below instead.
    let cheap_shortcuts = !legacy_vision_images && session.provider_transcript.groups().is_empty();
    if !message_summary && !pruning && cheap_shortcuts && trigger.allow_shortcuts() {
        if let Break(applied) = request
            .shortcuts(session, ledger_usage.tokens, exposure.active_tokens)
            .await?
        {
            return Ok(applied);
        }
    }
    let trigger_type = trigger.kind;

    if can_schedule_background {
        // This request is advisory. Consume it at the boundary even when
        // candidate planning finds that there is nothing eligible to archive.
        session.force_manual_compression = None;
    }
    let activity = (!can_schedule_background)
        .then(|| {
            observe_compaction(
                config,
                session,
                user_command,
                if message_summary {
                    ContextManagementStrategy::MessageSummary
                } else {
                    ContextManagementStrategy::Summary
                },
            )
        })
        .flatten();
    let logical_pass_id = activity.as_ref().map_or_else(
        || uuid::Uuid::new_v4().to_string(),
        |attempt| attempt.id.clone(),
    );

    // Full summaries need the original tool exchanges, even if retrieval or
    // prose-only compaction hid them. A manual mode change must also work
    // without a new turn. Keep the original intact until the checkpoint.
    let rebuild = switching_summary && (!message_summary || user_command);
    let mut rebuilt;
    let mut destination = None;
    let session = if rebuild {
        rebuilt = session
            .reopened_compaction_history()
            .map_err_context("Cannot rebuild summary safely", AgentError::Budget)?;
        destination = Some(session);
        &mut *rebuilt
    } else {
        session
    };
    let active_non_system_count = session
        .uncompressed_messages()
        .filter(|message| !matches!(message.role, Role::System))
        .count();
    if !message_summary && active_non_system_count < 3 {
        tracing::warn!(
            "[{}] {} context compression skipped: usage={:.1}%, auto_threshold={:.1}%, critical_threshold={}%, not enough active messages ({})",
            session_id,
            phase_label,
            usage_percent,
            auto_threshold,
            FORCE_CONTEXT_COMPRESSION_PERCENT,
            active_non_system_count
        );
        return Ok(false);
    }

    let fresh;
    let progress = if let Some(snapshot) = projection.task_progress {
        Some(snapshot)
    } else {
        fresh = bamboo_orchestration::managed_session::board::task_progress::TaskProgress::read(
            session,
            config.storage.as_deref(),
        )
        .await;
        fresh.as_ref()
    };
    let compression_context_blocks =
        build_compression_context_blocks(session, progress, config.app_data_dir.as_deref());
    // Only synchronous automatic summary attempts use the bound projection
    // and its no-progress memo. Background adoption keeps its own validation.

    let projection_route = if automatic_summary
        && !can_schedule_background
        && (message_summary || session.supervisor_incarnation_id().is_some())
    {
        PrimarySummaryProjectionRoute::capture(llm)
    } else {
        None
    };

    let pass = Pass {
        request,
        before,
        active_tokens,
        usage_percent,
        auto_threshold,
        trigger_type,
        switching_summary,
        legacy_vision_images,
        background: background_jobs.filter(|_| can_schedule_background),
        activity,
        logical_pass_id,
        projection_route,
    };
    pass.execute(
        session,
        Output {
            destination,
            prepared: prepared_output,
        },
        compression_context_blocks,
    )
    .await
}
