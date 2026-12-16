use bamboo_compression::retrieval_window::{
    build_adaptive_retrieval_window_plan, recover_archived_turn,
};
use bamboo_compression::{
    apply_compression_plan, apply_retrieval_window_plan_with_trigger,
    build_forced_compression_candidate_plan_with_fixed_tokens,
    build_message_summary_candidate_plan_with_fixed_tokens, build_retrieval_window_candidate_plan,
    finalize_compression_candidate_plan, prepare_hybrid_context, PreparedContext,
    RetrievalWindowPlanError, RetrievalWindowPolicy, TiktokenTokenCounter, TokenBudget,
    DEFAULT_SUMMARY_TARGET_RATIO,
};
use bamboo_domain::{
    sha256_hex, validate_message_summary_tool_protocol, CompressionTriggerType, Message, Role,
    Session, ToolCall,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroU16;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Suite {
    strategy: Strategy,
    adaptive_remaining_rounds: Option<NonZeroU16>,
    #[serde(default)]
    semantic_recovery: bool,
    window_tokens: u32,
    target_percent: u8,
    cases: Vec<Case>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Strategy {
    Summary,
    MessageSummary,
    RetrievalWindow,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    messages: Vec<Row>,
    probes: Vec<Probe>,
    summary: Option<String>,
    observations: Option<Observations>,
}

// Explicit text-only input. Do not import private reasoning, attachments,
// compression state or execution metadata from a live session.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    id: String,
    role: Role,
    content: String,
    tool_calls: Option<Vec<ToolCall>>,
    tool_call_id: Option<String>,
    tool_success: Option<bool>,
    #[serde(default)]
    never_compress: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Probe {
    message_id: String,
    line: String,
}

impl Probe {
    fn matches(&self, text: &str) -> bool {
        text.lines().any(|s| s.trim() == self.line)
    }

    fn present(&self, messages: &[Message]) -> bool {
        messages
            .iter()
            .any(|m| m.id == self.message_id && self.matches(&m.content))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Observations {
    before_sha256: String,
    after_sha256: String,
    expected: String,
    pairs: Vec<Pair>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    id: String,
    before: String,
    after: String,
}

#[derive(Default)]
struct Decisions {
    pairs: usize,
    correct_before: usize,
    regressions: usize,
    recoveries: usize,
}

fn rate(n: usize, d: usize) -> Option<f64> {
    (d != 0).then(|| n as f64 / d as f64)
}

impl Decisions {
    fn add(&mut self, observations: &Observations) {
        for pair in &observations.pairs {
            let before = pair.before == observations.expected;
            let after = pair.after == observations.expected;
            self.pairs += 1;
            self.correct_before += usize::from(before);
            self.regressions += usize::from(before && !after);
            self.recoveries += usize::from(!before && after);
        }
    }

    fn report(&self) -> Value {
        let errors = self.pairs - self.correct_before;
        json!({
            "pairs":self.pairs, "correct_before":self.correct_before,
            "regressions":self.regressions, "recoveries":self.recoveries,
            "error_rate_before":rate(errors, self.pairs),
            "error_rate_after":rate(errors - self.recoveries + self.regressions, self.pairs),
            "regression_rate":rate(self.regressions, self.correct_before)
        })
    }
}

fn compact(
    session: &mut Session,
    strategy: Strategy,
    adaptive_remaining_rounds: Option<NonZeroU16>,
    budget: &TokenBudget,
    summary: Option<String>,
) -> Result<Vec<Message>, String> {
    let trigger = if adaptive_remaining_rounds.is_some() {
        CompressionTriggerType::Auto
    } else {
        CompressionTriggerType::Manual
    };
    let build = match strategy {
        Strategy::Summary => build_forced_compression_candidate_plan_with_fixed_tokens,
        Strategy::MessageSummary => build_message_summary_candidate_plan_with_fixed_tokens,
        Strategy::RetrievalWindow => {
            if summary.is_some() {
                return Err("retrieval_window does not consume summaries".into());
            }
            let policy = RetrievalWindowPolicy {
                min_recent_user_turns: 1,
                target_usage_percent: budget.compression_target_percent,
            };
            let plan = if let Some(rounds) = adaptive_remaining_rounds {
                let plan = match build_adaptive_retrieval_window_plan(
                    session,
                    budget,
                    policy,
                    &Default::default(),
                ) {
                    Ok(plan) => plan,
                    Err(RetrievalWindowPlanError::TargetAlreadySatisfied { .. }) => {
                        return Ok(vec![])
                    }
                    Err(RetrievalWindowPlanError::NothingToArchive {
                        active_tokens,
                        incomplete_protocol_group_count: 0,
                        ..
                    }) if active_tokens <= budget.max_request_input_tokens() => return Ok(vec![]),
                    Err(error) => return Err(error.to_string()),
                };
                if plan.should_defer_archive(plan.active_tokens_before, rounds) {
                    return Ok(vec![]);
                }
                plan
            } else {
                build_retrieval_window_candidate_plan(session, budget, policy)
                    .map_err(|e| e.to_string())?
            };
            apply_retrieval_window_plan_with_trigger(
                session,
                &plan,
                policy,
                budget,
                &Default::default(),
                trigger,
            )
            .map_err(|e| e.to_string())?;
            return Ok(vec![]);
        }
    };
    let candidate = build(
        session,
        "offline",
        Some(budget),
        DEFAULT_SUMMARY_TARGET_RATIO,
        trigger,
        0,
    )
    .map_err(|e| e.to_string())?;
    let summary = summary.unwrap_or_default().trim().to_owned();
    if (candidate.target_summary_tokens == 0) != summary.trim().is_empty() {
        return Err("supply a nonempty frozen summary only for a pass with summary input".into());
    }
    let plan = finalize_compression_candidate_plan(session, candidate, summary)
        .map_err(|e| e.to_string())?;
    let sources = plan.messages_to_summarize.clone();
    if apply_compression_plan(session, plan) == 0 {
        return Err("no messages archived".into());
    }
    Ok(sources)
}

// Hash only the exported prompt. Fresh message IDs, timestamps and archive
// event IDs must not invalidate otherwise identical paired observations.
fn view(context: &PreparedContext) -> (String, Vec<Value>) {
    let rows: Vec<_> = context
        .messages
        .iter()
        .map(|m| {
            let mut row = json!({"role":m.role, "content":m.content});
            if let Some(calls) = &m.tool_calls {
                row["tool_calls"] = json!(calls);
            }
            if let Some(id) = &m.tool_call_id {
                row["tool_call_id"] = json!(id);
            }
            row
        })
        .collect();
    let hash = sha256_hex(&serde_json::to_vec(&rows).expect("JSON rows"));
    (hash, rows)
}

fn valid(s: &str) -> bool {
    !s.is_empty() && s == s.trim()
}

#[derive(Default)]
struct Totals {
    before: u64,
    after: u64,
    visible: usize,
    lost: usize,
    decisions: Decisions,
    with_loss: Decisions,
    without_loss: Decisions,
}

fn replay(
    case: Case,
    strategy: Strategy,
    adaptive_remaining_rounds: Option<NonZeroU16>,
    semantic: Option<&tokio::runtime::Runtime>,
    budget: &TokenBudget,
    totals: &mut Totals,
    views: Option<&mut BTreeMap<String, Vec<Value>>>,
) -> Result<Value, String> {
    let mut ids = HashSet::new();
    let mut session = Session::new("offline", "offline");
    for row in case.messages {
        if !valid(&row.id) || !ids.insert(row.id.clone()) {
            return Err("missing or duplicate message ID".into());
        }
        if row.role != Role::Assistant && row.tool_calls.is_some()
            || row.role != Role::Tool && (row.tool_call_id.is_some() || row.tool_success.is_some())
        {
            return Err("tool fields on the wrong message role".into());
        }
        let mut message = match row.role {
            Role::System => Message::system(row.content),
            Role::User => Message::user(row.content),
            Role::Assistant => Message::assistant(row.content, row.tool_calls),
            Role::Tool => Message::tool_result_with_status(
                row.tool_call_id
                    .filter(|id| valid(id))
                    .ok_or("missing tool call ID")?,
                row.content,
                row.tool_success.unwrap_or(true),
            ),
        };
        message.id = row.id;
        message.never_compress = row.never_compress;
        session.messages.push(message);
    }
    validate_message_summary_tool_protocol(&session).map_err(|e| e.to_string())?;
    let counter = TiktokenTokenCounter::default();
    let prepare =
        |s: &Session| prepare_hybrid_context(s, budget, &counter).map_err(|e| e.to_string());
    let before = prepare(&session)?;
    let sources = compact(
        &mut session,
        strategy,
        adaptive_remaining_rounds,
        budget,
        case.summary,
    )?;
    let mut after = prepare(&session)?;
    let archived_view_tokens = after.token_usage.total_tokens;
    let mut recovered_messages = 0;
    if adaptive_remaining_rounds.is_some() {
        let limit = budget.max_request_input_tokens();
        let allowance = (limit / 10).min(
            budget
                .compression_thresholds()
                .trigger_tokens
                .saturating_sub(1)
                .saturating_sub(archived_view_tokens),
        );
        let recovered = match semantic {
            #[cfg(feature = "local-minilm")]
            Some(runtime) => runtime
                .block_on(
                    bamboo_compression::retrieval_window::recover_with_semantics(
                        &session, &after, allowance, &counter,
                    ),
                )
                .map_err(|err| err.to_string())?,
            #[cfg(not(feature = "local-minilm"))]
            Some(_) => return Err("semantic_recovery requires --features local-minilm".into()),
            None => recover_archived_turn(&session, &after, allowance, &counter),
        };
        if let Some(recovered) = recovered {
            recovered_messages = recovered.messages.len() - after.messages.len();
            after = recovered;
        }
    }
    let (before_hash, before_rows) = view(&before);
    let (after_hash, after_rows) = view(&after);
    if let Some(views) = views {
        views.insert(before_hash.clone(), before_rows);
        views.insert(after_hash.clone(), after_rows);
    }
    let mut lines = HashSet::new();
    let mut probes = Vec::new();
    let mut lost = false;
    if case.probes.is_empty() {
        return Err("missing evidence probes".into());
    }
    for probe in &case.probes {
        if !valid(&probe.line)
            || probe.line.contains(['\n', '\r'])
            || !lines.insert(&probe.line)
            || !probe.present(&before.messages)
            || !probe.present(&session.messages)
            || session.messages.iter().any(|m| {
                ids.contains(&m.id) && m.id != probe.message_id && probe.matches(&m.content)
            })
        {
            return Err(
                "probe must name one unique exact line visible at its source before compaction"
                    .into(),
            );
        }
        let location = if probe.present(&after.messages) {
            "original"
        } else if session
            .conversation_summary
            .as_ref()
            .is_some_and(|s| probe.matches(&s.content))
            && after
                .messages
                .iter()
                .any(|m| !ids.contains(&m.id) && probe.matches(&m.content))
        {
            "summary"
        } else if after.messages.iter().any(|m| probe.matches(&m.content)) {
            "other"
        } else {
            "absent"
        };
        let archived = session
            .messages
            .iter()
            .any(|m| m.id == probe.message_id && m.compressed && probe.matches(&m.content));
        probes.push(json!({"after":location, "in_summary_input":probe.present(&sources), "archived_original":archived}));
        totals.visible += 1;
        if location == "absent" {
            lost = true;
            totals.lost += 1;
        }
    }
    let mut decisions = Decisions::default();
    if let Some(obs) = case.observations {
        let mut pairs = HashSet::new();
        if before_hash != obs.before_sha256
            || after_hash != obs.after_sha256
            || !valid(&obs.expected)
            || obs.pairs.is_empty()
            || obs.pairs.iter().any(|p| {
                !valid(&p.id) || !pairs.insert(&p.id) || !valid(&p.before) || !valid(&p.after)
            })
        {
            return Err("stale views or invalid paired observations".into());
        }
        decisions.add(&obs);
        totals.decisions.add(&obs);
        if lost {
            totals.with_loss.add(&obs);
        } else {
            totals.without_loss.add(&obs);
        }
    }
    totals.before += u64::from(before.token_usage.total_tokens);
    totals.after += u64::from(after.token_usage.total_tokens);
    Ok(json!({
        "id":case.id, "before_sha256":before_hash, "after_sha256":after_hash,
        "archived":!session.compression_events.is_empty(),
        "recovered_messages":recovered_messages,
        "recovered_tokens":after.token_usage.total_tokens - archived_view_tokens,
        "before_tokens":before.token_usage.total_tokens, "after_tokens":after.token_usage.total_tokens,
        "before_truncated":before.truncation_occurred, "after_truncated":after.truncation_occurred,
        "probes":probes, "decisions":decisions.report()
    }))
}

pub fn evaluate(input: &str, export_views: bool) -> Result<Value, String> {
    let suite: Suite = serde_json::from_str(input)
        .map_err(|e| format!("invalid suite at line {}, column {}", e.line(), e.column()))?;
    if suite.adaptive_remaining_rounds.is_some()
        && !matches!(suite.strategy, Strategy::RetrievalWindow)
    {
        return Err("adaptive_remaining_rounds requires retrieval_window".into());
    }
    if suite.semantic_recovery && suite.adaptive_remaining_rounds.is_none() {
        return Err("semantic_recovery requires adaptive_remaining_rounds".into());
    }
    let semantic = suite
        .semantic_recovery
        .then(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
        })
        .transpose()
        .map_err(|err| err.to_string())?;
    if suite.cases.is_empty()
        || suite.window_tokens < 512
        || !(1..=99).contains(&suite.target_percent)
    {
        return Err(
            "need cases, a window of at least 512 tokens and a target of 1..99 percent".into(),
        );
    }
    let mut budget = TokenBudget::for_model(suite.window_tokens);
    budget.compression_target_percent = suite.target_percent;
    budget.working_reserve_tokens = 0;
    let mut totals = Totals::default();
    let mut cases = Vec::new();
    let mut ids = HashSet::new();
    let mut views = BTreeMap::new();
    for (i, case) in suite.cases.into_iter().enumerate() {
        if !valid(&case.id) || !ids.insert(case.id.clone()) {
            return Err("missing or duplicate case ID".into());
        }
        cases.push(
            replay(
                case,
                suite.strategy,
                suite.adaptive_remaining_rounds,
                semantic.as_ref(),
                &budget,
                &mut totals,
                export_views.then_some(&mut views),
            )
            .map_err(|e| format!("case {}: {e}", i + 1))?,
        );
    }
    if export_views {
        return Ok(json!(views));
    }
    Ok(json!({
        "strategy":suite.strategy, "window_tokens":suite.window_tokens, "target_percent":suite.target_percent,
        "adaptive_remaining_rounds":suite.adaptive_remaining_rounds, "semantic_recovery":suite.semantic_recovery,
        "estimated_input_tokens":{"before":totals.before,"after":totals.after},
        "evidence":{"visible_before":totals.visible,"lost":totals.lost,"loss_rate":rate(totals.lost,totals.visible)},
        "decisions":totals.decisions.report(), "with_loss":totals.with_loss.report(),
        "without_loss":totals.without_loss.report(), "cases":cases
    }))
}
