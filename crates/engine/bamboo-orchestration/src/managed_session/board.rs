//! Read model for supervised assignments. The transcript, Inbox and Ticket
//! ledger remain authoritative. A board never grants access or accepts work.
use super::{completed_delivery_update, project_worker::watch};
use bamboo_domain::{
    is_matching_session_message, is_new_user_request, session::history::is_hidden_from_ui, Message,
    ObserverSupervisedRootInput, Role, Session, SessionMessageBody, SessionMessageEnvelope,
    SessionMessageSource, SupervisorCurrentUserTarget, ToolCall,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

pub mod task_progress;

pub const DELIVERY_SOURCES: &str = "worker_delivery_sources_v1";
pub const DELIVERY_CHECKS: &str = "worker_delivery_checks_v1";
pub const PATHS_VERIFIED: &str = "The reported paths were verified in the claimed Git revision.";
pub const PATHS_MISSING: &str = "Some reported paths are absent from the claimed Git revision.";
pub const GIT_UNAVAILABLE: &str = "Git verification was unavailable for this delivery.";

const RECENT: usize = 2;
const MAX_RECENT_INSTRUCTION_BYTES: usize = 2048;
pub const DELIVERY_DRAFT: &str = "worker_delivery_draft_v1";
const SAMPLE: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Admitted,
    NeedsInput,
    Reported,
    Failed,
    Cancelled,
    Interrupted,
}

#[derive(Serialize)]
struct Assignment {
    goal_id: String,
    project_id: Option<String>,
    manager: bool,
    title: String,
    session_id: String,
    state: State,
    receipt_message_id: String,
    operation_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    report: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delivery_ack: Option<String>,
    #[serde(skip)]
    report_index: Option<usize>,
    #[serde(skip)]
    birth: Option<DateTime<Utc>>,
    #[serde(skip)]
    generation: u64,
    #[serde(skip)]
    sequence: u64,
    #[serde(skip)]
    input: String,
    #[serde(skip)]
    ready: Option<(bamboo_domain::GoalTaskSource, SupervisorCurrentUserTarget)>,
}

fn clipped(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.into();
    }
    format!("{}…", &text[..text.floor_char_boundary(max)])
}

fn admission(
    session: &Session,
    goal: &str,
    call: &ToolCall,
    result: &Message,
) -> Option<Assignment> {
    if result.role != Role::Tool
        || result.tool_success != Some(true)
        || result.tool_call_id.as_deref()? != call.id
        || call.id.is_empty()
        || result
            .metadata
            .as_ref()
            .and_then(|m| m.get("tool_name"))
            .is_some_and(|name| name != &call.function.name)
    {
        return None;
    }
    let args: Value = serde_json::from_str(&call.function.arguments).ok()?;
    let r: Value = serde_json::from_str(&result.content).ok()?;
    if r["admitted"] != true
        || !matches!(
            r["activation"].as_str()?,
            "active_notified" | "activation_reserved" | "activation_coalesced"
        )
        || !r["observation_limit"].is_null()
        || !r["approval_wait"].is_null()
        || !r["activation_error"].is_null()
    {
        return None;
    }
    let manager = args.get("goal").is_some();
    let pm = session.is_project_manager_session();
    let followup = args["action"] == "followup";
    let request = match (call.function.name.as_str(), args["action"].as_str()) {
        ("project_manager_work", Some("create_session")) if pm && r["success"] == true => &args,
        ("session_control", Some("create")) if !pm => &args["request"],
        ("session_control", Some("followup")) if !pm => &args,
        ("spawn_session", None) if !pm => &args,
        _ => return None,
    };
    let expected = if pm {
        "create_session"
    } else if followup {
        "followup"
    } else {
        "create"
    };
    if r["action"] != expected
        || request["operation_id"] != r["operation_id"]
        || (!followup
            && (r["created_durable"] != true || r["replayed"] != false || r["code"] != "admitted"))
        || (!pm && r["notify_on_material_event"] != true)
    {
        return None;
    }
    let id = r["target_session_id"].as_str()?;
    let mut ready = None;
    let (project_id, birth) = if pm {
        let project = session.project_id_meta()?;
        if r["project_id"] != project {
            return None;
        }
        (Some(project), None)
    } else {
        let reference = if followup {
            &request["target_ref"]
        } else {
            &r["current_user_target"]
        };
        let target: SupervisorCurrentUserTarget = serde_json::from_value(reference.clone()).ok()?;
        target.validate_root_run_target_id(Some(id)).ok()?;
        if followup {
            if request["target_session_id"] != id {
                return None;
            }
        } else if request["project_id"] != r["project_id"]
            || r["project_id"] != reference["project_id"]
            || request["workspace_path"].as_str().is_some() != target.project_id.is_some()
            || manager
                && args["goal"]["scope"]
                    != if target.project_id.is_some() {
                        "project"
                    } else {
                        "standalone"
                    }
        {
            return None;
        }
        if manager && !followup {
            // The display reference contains only the graph selector.
            // Never replay or interpret optional execution/review instructions.
            ready = args["goal"]
                .get("ready_from")
                .and_then(|source| {
                    serde_json::from_value(json!({
                        "task_version": source["task_version"], "targets": source["targets"]
                    }))
                    .ok()
                })
                .map(|source| (source, target.clone()));
        }
        (
            target.project_id.map(|p| p.as_str().to_owned()),
            Some(target.created_at),
        )
    };
    let generation = r["generation"].as_u64()?;
    let input = r["receipt_id"].as_str()?;
    let operation = r["operation_id"].as_str()?;
    if id.is_empty() || input.is_empty() || generation == 0 || operation.is_empty() {
        return None;
    }
    Some(Assignment {
        ready,
        goal_id: if manager { operation } else { goal }.into(),
        manager,
        project_id,
        session_id: id.into(),
        generation,
        input: input.into(),
        birth,
        operation_id: operation.into(),
        receipt_message_id: result.id.clone(),
        title: clipped(
            request["title"]
                .as_str()
                .unwrap_or(request["message"].as_str()?),
            120,
        ),
        state: State::Admitted,
        sequence: 0,
        run_id: None,
        report: None,
        delivery_ack: None,
        report_index: None,
    })
}

struct ReportSource {
    text: String,
    indexed: bool,
    current: bool,
    key: Option<bamboo_domain::SessionMessageId>,
}

// Only call for exact transcript envelopes. The receipt binds the Supervisor
// lifetime and this particular input. Compare the remaining outcome (including
// the Worker birth, terminal sequence and final message) and its rendered text.
fn delivery_key(
    session: &Session,
    row: &Message,
    report: &str,
) -> Option<bamboo_domain::SessionMessageId> {
    use bamboo_domain::{SessionMessageId, SupervisorReference};
    let supervisor = SupervisorReference {
        session_id: session.id.clone(),
        incarnation_id: session.supervisor_incarnation_id()?,
    };
    let marker = row.metadata_value("session_message")?;
    let mut outcome = marker["body"]["data"].clone();
    let [input] = outcome["inputs"].as_array()?.as_slice() else {
        return None;
    };
    let input: ObserverSupervisedRootInput = serde_json::from_value(input.clone()).ok()?;
    let _: DateTime<Utc> = serde_json::from_value(outcome["target_created_at"].clone()).ok()?;
    if input.generation == 0
        || marker["correlation_id"] != input.operation_id.as_str()
        || outcome["sequence"].as_u64()? == 0
        || outcome["run_id"].as_str()?.is_empty()
        || outcome["target_session_id"].as_str()?.is_empty()
    {
        return None;
    }
    let final_message = outcome.as_object_mut()?.remove("final_message");
    if SessionMessageId::supervised_root_outcome(&supervisor, session.created_at, &outcome).as_str()
        != row.id
    {
        return None;
    }
    outcome.as_object_mut()?.remove("inputs");
    Some(SessionMessageId::stable(
        "worker-display",
        &json!([outcome, final_message, report]),
    ))
}

#[derive(Clone)]
pub struct PublishedDelivery {
    pub verification: Option<String>,
}

#[derive(Default)]
pub struct WorkerBoard {
    published: HashMap<String, PublishedDelivery>,
    items: Vec<Assignment>,
    // Only complete batches may disappear from a provider request.
    batches: Vec<std::ops::Range<usize>>,
    notices: Vec<usize>,
    deliveries: Vec<usize>,
}

impl WorkerBoard {
    /// The source was covered by a visible copy, optionally with a Git check.
    pub fn published_delivery(&self, source_id: &str) -> Option<PublishedDelivery> {
        self.published.get(source_id).cloned()
    }

    pub fn available(session: &Session) -> bool {
        session.supervisor_incarnation_id().is_some() || session.is_project_manager_session()
    }

    pub fn read(session: &Session, before: usize) -> Self {
        let mut board = Self::default();
        if !Self::available(session) {
            return board;
        }
        let rows = &session.messages[..before.min(session.messages.len())];
        let mut goal = None;
        let mut by_input = HashMap::new();
        let mut origins = HashMap::new();
        let pm = session.is_project_manager_session();
        let mut reports = HashMap::new();
        let mut acknowledged = HashMap::new();
        for (i, row) in rows.iter().enumerate() {
            if row.role == Role::User {
                if let Some(marker) = row.metadata.as_ref().and_then(|m| m.get("session_message")) {
                    let Ok(envelope) =
                        serde_json::from_value::<SessionMessageEnvelope>(marker.clone())
                    else {
                        continue;
                    };
                    if envelope.target_session_id != session.id
                        || !is_matching_session_message(row, &envelope)
                    {
                        continue;
                    }
                    if envelope.is_human_interactive_input() {
                        goal = Some(row.id.as_str());
                        continue;
                    }
                    let current = session
                        .session_inbox_admission()
                        .is_some_and(|s| s.contains(&envelope.id));
                    if current {
                        // A separate Supervisor instruction is a new objective on
                        // a long-lived Project Manager, even in the same Project.
                        if pm
                            && envelope.kind == bamboo_domain::SessionMessageKind::PeerMessage
                            && matches!(&envelope.source, SessionMessageSource::Session{session_id}
                                if session_id==bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
                        {
                            goal = Some(row.id.as_str());
                        }
                        if let Some(text) = board.observe(&by_input, &envelope, row, i) {
                            reports.insert(
                                row.id.as_str(),
                                ReportSource {
                                    key: delivery_key(session, row, &text),
                                    text,
                                    indexed: true,
                                    current: true,
                                },
                            );
                            continue;
                        }
                    }
                    // The bounded cursor may have evicted an older receipt. Its
                    // fully matched envelope can still prove the exact text of
                    // a visible copy. Never advance assignments from that proof.
                    if let Some(update) = completed_delivery_update(row, &session.id) {
                        let key = delivery_key(session, row, &update.report);
                        if current || key.is_some() {
                            reports.insert(
                                row.id.as_str(),
                                ReportSource {
                                    key,
                                    text: update.report,
                                    indexed: false,
                                    current,
                                },
                            );
                        }
                    }
                } else if is_new_user_request(row) && !is_hidden_from_ui(row) {
                    goal = Some(row.id.as_str());
                }
                continue;
            }
            if row.role != Role::Assistant {
                continue;
            }
            let Some(calls) = row.tool_calls.as_ref().filter(|calls| !calls.is_empty()) else {
                if let Some(sources) = row
                    .metadata
                    .as_ref()
                    .and_then(|m| m[DELIVERY_SOURCES].as_array())
                {
                    // Rebuild receipt acknowledgements from the exact visible copy.
                    // A verification adds evidence. Keep that whole copy in context.
                    let checks = row.metadata.as_ref().and_then(|m| m.get(DELIVERY_CHECKS));
                    if checks.is_some_and(|v| v.as_array().is_none_or(|a| a.len() != sources.len()))
                    {
                        continue;
                    }
                    let mut on_board = true;
                    let originals: Option<Vec<_>> = sources
                        .iter()
                        .enumerate()
                        .map(|(index, id)| {
                            let source = reports.get(id.as_str()?)?;
                            on_board &= source.indexed;
                            let text = &source.text;
                            let suffix = checks.map(|a| &a[index]).filter(|v| !v.is_null());
                            match suffix {
                                None => Some(text.clone()),
                                Some(value) => match value.as_str()? {
                                    check @ (PATHS_VERIFIED | PATHS_MISSING | GIT_UNAVAILABLE) => {
                                        Some(format!("{text}\n\n{check}"))
                                    }
                                    _ => None,
                                },
                            }
                        })
                        .collect();
                    if !is_hidden_from_ui(row)
                        && originals.is_some_and(|parts| {
                            !parts.is_empty() && parts.join("\n\n") == row.content
                        })
                    {
                        for (slot, id) in sources.iter().filter_map(Value::as_str).enumerate() {
                            let check = checks.and_then(|values| values[slot].as_str());
                            acknowledged.insert(id, (i, check));
                        }
                        if checks.is_some() || !on_board {
                            continue;
                        }
                        // Only a Host-private draft immediately followed by its proven
                        // display copy belongs to the same delivery. Never infer this
                        // from hidden_from_ui alone.
                        if let Some(prev) = i.checked_sub(1).and_then(|p| rows.get(p)) {
                            if prev.role == Role::Assistant
                                && prev.tool_calls.is_none()
                                && prev.metadata.as_ref().is_some_and(|m| {
                                    m["runtime_kind"] == DELIVERY_DRAFT
                                        && m["hidden_from_ui"] == true
                                })
                            {
                                board.deliveries.push(i - 1);
                            }
                        }
                        board.deliveries.push(i);
                    }
                }
                continue;
            };
            let end = i + 1 + calls.len();
            if !row.content.is_empty()
                || end > rows.len()
                || rows.get(end).is_some_and(|m| m.role == Role::Tool)
            {
                continue;
            }
            let mut ids = HashSet::new();
            let mut inputs = HashSet::new();
            let batch: Option<Vec<_>> = calls
                .iter()
                .zip(&rows[i + 1..end])
                .map(|(call, result)| {
                    let item = admission(session, goal.unwrap_or(&row.id), call, result)?;
                    (ids.insert(&call.id)
                        && !by_input.contains_key(&item.input)
                        && inputs.insert(item.input.clone()))
                    .then_some(item)
                })
                .collect();
            if let Some(batch) = batch {
                board.batches.push(i..end);
                for mut item in batch {
                    // Follow-ups stay with the same objective across user turns.
                    // A replacement Session or changed Project starts separately.
                    if let Some(birth) = item.birth {
                        let key = (item.session_id.clone(), birth, item.project_id.clone());
                        let (original, manager) = origins
                            .entry(key)
                            .or_insert_with(|| (item.goal_id.clone(), item.manager));
                        item.goal_id.clone_from(original);
                        item.manager = *manager;
                    }
                    by_input.insert(item.input.clone(), board.items.len());
                    board.items.push(item);
                }
            }
        }
        if !acknowledged.is_empty() && session.supervisor_incarnation_id().is_some() {
            let mut copies = HashMap::new();
            for (id, source) in &reports {
                if let (Some(key), Some(&copy)) = (&source.key, acknowledged.get(id)) {
                    let latest = copies.entry(key).or_insert(copy);
                    if copy.0 > latest.0 {
                        *latest = copy;
                    }
                }
            }
            for (id, source) in &reports {
                if !source.current {
                    continue;
                }
                if let Some(&copy) = source.key.as_ref().and_then(|k| copies.get(k)) {
                    acknowledged.entry(*id).or_insert(copy);
                    board.published.insert(
                        (*id).to_owned(),
                        PublishedDelivery {
                            verification: copy.1.map(str::to_owned),
                        },
                    );
                }
            }
        }
        for item in board.items.iter_mut().filter(|a| a.manager) {
            if let Some(i) = item.report_index {
                item.delivery_ack = acknowledged
                    .get(rows[i].id.as_str())
                    .map(|(i, _)| rows[*i].id.clone());
            }
        }
        board
    }

    fn observe(
        &mut self,
        index: &HashMap<String, usize>,
        env: &SessionMessageEnvelope,
        row: &Message,
        i: usize,
    ) -> Option<String> {
        let SessionMessageSource::Runtime { subsystem } = &env.source else {
            return None;
        };
        let SessionMessageBody::RuntimeInstruction(body) = &env.body else {
            return None;
        };
        let data = body.data.as_ref()?;
        if subsystem == "project_worker" && body.instruction == watch::NOTICE {
            let item = self.items.get_mut(*index.get(data["input"].as_str()?)?)?;
            if item.birth.is_none() && data["session_id"] == item.session_id {
                match data["action"].as_str()? {
                    "route_input" => item.state = State::NeedsInput,
                    "review_result" => {
                        item.state = State::Reported;
                        self.notices.push(i);
                    }
                    _ => {}
                }
            }
            return None;
        }
        if subsystem != "supervised_root_outcome" {
            return None;
        }
        let blocker = body.instruction == "managed_root_blocker_v1";
        let (key, target) = if blocker {
            (data["input_receipt_id"].as_str()?, &data["blocker"])
        } else {
            if body.instruction != "supervised_root_outcome_v1" || data["sequence"].as_u64()? == 0 {
                return None;
            }
            (data["inputs"][0]["receipt_id"].as_str()?, data)
        };
        let item = self.items.get_mut(*index.get(key)?)?;
        let run = target["run_id"].as_str()?;
        if target["target_session_id"] != item.session_id
            || run.is_empty()
            || item.birth?
                != serde_json::from_value::<DateTime<Utc>>(target["target_created_at"].clone())
                    .ok()?
            || !matches!(item.state, State::Admitted | State::NeedsInput)
            || (blocker && item.run_id.as_ref().is_some_and(|id| id != run))
        {
            return None;
        }
        if blocker {
            item.state = State::NeedsInput;
            item.run_id = Some(run.into());
            return None;
        }
        let [input] = data["inputs"].as_array()?.as_slice() else {
            return None;
        };
        let input: ObserverSupervisedRootInput = serde_json::from_value(input.clone()).ok()?;
        // On resumption the Actor run changes. Only a later outcome for the
        // same admitted assignment and Root birth can advance this row.
        let sequence = data["sequence"].as_u64()?;
        if input.generation != item.generation
            || input.operation_id.as_str() != item.operation_id
            || sequence <= item.sequence
            || (item.sequence == 0 && item.run_id.as_ref().is_some_and(|id| id != run))
        {
            return None;
        }
        item.state = match data["status"].as_str()? {
            "completed" => State::Reported,
            "failed" => State::Failed,
            "cancelled" => State::Cancelled,
            "suspended" => State::NeedsInput,
            "interrupted_unknown" => State::Interrupted,
            _ => return None,
        };
        item.sequence = sequence;
        item.run_id = Some(run.into());
        let update = completed_delivery_update(row, &env.target_session_id)?;
        self.notices.push(i);
        item.report_index = Some(i);
        item.report = Some(clipped(&update.report, 600));
        Some(update.report)
    }

    /// Reconcile the same admitted report after a mixed Inbox prefix or
    /// restart. Never synthesize an answer from the clipped board text.
    pub fn pending_goal_reports(&self, session: &Session) -> Vec<super::CompletedDeliveryUpdate> {
        self.items
            .iter()
            .filter(|item| item.manager && item.delivery_ack.is_none())
            .filter_map(|item| {
                let row = session.messages.get(item.report_index?)?;
                let update = completed_delivery_update(row, &session.id)?;
                (update.target_session_id == item.session_id
                    && item.run_id.as_deref() == Some(&update.run_id))
                .then_some(update)
            })
            .collect()
    }

    pub fn page(&self, goal: Option<&str>, offset: usize, limit: usize) -> Value {
        let items = self
            .items
            .iter()
            .filter(|a| goal.is_none_or(|id| id == a.goal_id));
        let total = items.clone().count();
        let entries: Vec<_> = items.skip(offset).take(limit.clamp(1, 20)).collect();
        let end = offset.saturating_add(entries.len());
        json!({"action":"worker_board","total":total,"entries":entries,"next_offset":(end<total).then_some(end)})
    }

    /// Fold only verifiably unchanged source rows. A missing tool response,
    /// protected replay anchor or partial fit keeps its entire batch intact.
    pub fn projection(
        &self,
        session: &Session,
        prepared: &[Message],
        paged: bool,
    ) -> Option<BoardProjection> {
        if self.items.len() <= RECENT {
            return None;
        }
        let mut positions = HashMap::new();
        let mut protected = HashSet::new();
        for (i, m) in prepared.iter().enumerate() {
            if positions.insert(m.id.as_str(), i).is_some() {
                return None;
            }
        }
        // Discovery and signed native exchanges must be replayed atomically.
        for group in session.provider_transcript.groups() {
            protected.insert(group.anchor_message_id());
        }
        // A Project Worker notice asks the Manager to review the result.
        // Unlike a Supervisor delivery it carries no report. Preserve the
        // exact outstanding review addresses across restart, bounded by
        // watch::LIMIT. A new assignment retires the previous address.
        let reviews;
        if session.is_project_manager_session() {
            reviews = watch::current(session)
                .iter()
                .map(watch::Watch::terminal_id)
                .collect::<Vec<_>>();
            protected.extend(reviews.iter().map(|id| id.as_str()));
        }
        let mut omit = BTreeSet::new();
        let mut select = |range: std::ops::Range<usize>| {
            let original = &session.messages[range];
            let Some(&start) = positions.get(original[0].id.as_str()) else {
                return;
            };
            if prepared.get(start..start + original.len()) != Some(original)
                || original.iter().any(|m| {
                    protected.contains(m.id.as_str())
                        || m.never_compress
                        || m.compressed
                        || m.compression_level != 0
                        || m.reasoning_signature.is_some()
                        || m.reasoning.as_ref().is_some_and(|s| !s.is_empty())
                        || m.content_parts.is_some()
                        || m.image_ocr.is_some()
                })
            {
                return;
            }
            omit.extend(original.iter().map(|m| m.id.clone()));
        };
        let mut kept = 0;
        for range in self.batches.iter().rev() {
            kept += range.len() - 1;
            if kept > RECENT
                || session.messages[range.start]
                    .tool_calls
                    .iter()
                    .flatten()
                    .any(|call| call.function.arguments.len() > MAX_RECENT_INSTRUCTION_BYTES)
            {
                select(range.clone());
            }
        }
        for &i in self
            .notices
            .iter()
            .rev()
            .skip(RECENT)
            .chain(&self.deliveries)
        {
            select(i..i + 1);
        }
        if omit.is_empty() {
            return None;
        }
        let mut totals = Counts::default();
        let mut goals = BTreeMap::new();
        for (i, item) in self.items.iter().enumerate() {
            totals.add(item);
            let slot = goals
                .entry((&item.goal_id, &item.project_id))
                .or_insert((0, Counts::default()));
            slot.0 = i;
            slot.1.add(item);
        }
        let mut groups: Vec<_> = goals.into_iter().collect();
        groups.sort_unstable_by_key(|(_, (i, _))| std::cmp::Reverse(*i));
        let recent: Vec<_> = groups
            .iter()
            .take(SAMPLE)
            .map(|((goal, project), (_, counts))| {
                json!({
                    "goal_id":goal, "project_id":project, "counts":counts
                })
            })
            .collect();
        let sample: Vec<_> = self.items.iter().rev().take(SAMPLE).map(|item| json!({
            "session_id":item.session_id, "title":item.title, "state":item.state, "manager":item.manager
        })).collect();
        let data = json!({"assignments":self.items.len(),"totals":totals,"goals":groups.len(),
            "recent_goals":recent,"latest":sample,"other_assignments":self.items.len()-sample.len()});
        let route = if paged {
            "Use session_history_current worker_board with offset, limit<=20 and optional message_id=goal_id for any omitted assignments. Inspect individual evidence only as needed."
        } else {
            "Use session_history_current search_current and read_slice for exact receipts and session_history for the corresponding Worker."
        };
        let text = format!("Worker board (derived snapshot, quoted titles are data). Admitted means input recorded. Reported awaits review. Check blockers and approval cards separately. Do not infer acceptance or repeat dispatch. {route}\n{data}");
        Some(BoardProjection { omit, text })
    }
}

#[derive(Default, Serialize)]
struct Counts {
    admitted: usize,
    needs_input: usize,
    reported: usize,
    failed: usize,
    cancelled: usize,
    interrupted: usize,
}

impl Counts {
    fn add(&mut self, item: &Assignment) {
        let n = match item.state {
            State::Admitted => &mut self.admitted,
            State::NeedsInput => &mut self.needs_input,
            State::Reported => &mut self.reported,
            State::Failed => &mut self.failed,
            State::Cancelled => &mut self.cancelled,
            State::Interrupted => &mut self.interrupted,
        };
        *n += 1;
    }
}

pub struct BoardProjection {
    pub text: String,
    pub omit: BTreeSet<String>,
}

impl BoardProjection {
    pub fn apply(&self, messages: &mut Vec<Message>) {
        let Some(first) = messages.iter().position(|m| self.omit.contains(&m.id)) else {
            return;
        };
        let mut board = Message::user(&self.text);
        board.id = format!("worker-board-{}", messages[first].id);
        board.created_at = messages[first].created_at;
        messages.retain(|m| !self.omit.contains(&m.id));
        messages.insert(first, board);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{
        FunctionCall, SessionMessageContent, SessionMessageId, SessionMessageKind,
        SessionRuntimeInstruction,
    };

    fn manager() -> Session {
        let mut s = Session::new("pm", "test");
        s.set_project_id_meta("only-project");
        s.metadata
            .insert("runtime.project_manager_session".into(), s.id.clone());
        s.add_message(Message::user("Two independent workstreams"));
        s
    }

    fn batch(s: &mut Session, start: u32, n: u32) {
        let mut calls = vec![];
        let mut receipts = vec![];
        for i in start..start + n {
            let op = format!("00000000-0000-4000-8000-{i:012}");
            let id = format!("call-{i}");
            calls.push(ToolCall{
                id:id.clone(),tool_type:"function".into(),function:FunctionCall{
                    name:"project_manager_work".into(),
                    arguments:json!({"action":"create_session","operation_id":op,"message":format!("Review step {i}")}).to_string()
                }
            });
            receipts.push(Message::tool_result(id,json!({
                "success":true,"action":"create_session","operation_id":op,"target_session_id":format!("worker-{i}"),
                "project_id":"only-project","code":"admitted","created_durable":true,"replayed":false,
                "receipt_id":format!("input-{i}"),"generation":1,"admitted":true,"activation":"activation_reserved"
            }).to_string()));
        }
        s.add_message(Message::assistant("", Some(calls)));
        for receipt in receipts {
            s.add_message(receipt);
        }
    }

    fn notice(s: &mut Session, n: u32, action: &str) {
        let id = SessionMessageId::parse(format!("notice-{n}")).unwrap();
        notice_with_id(s, n, action, id);
    }

    fn notice_with_id(s: &mut Session, n: u32, action: &str, id: SessionMessageId) {
        let notice = SessionMessageEnvelope {
            id: id.clone(),
            source: SessionMessageSource::Runtime {
                subsystem: "project_worker".into(),
            },
            target_session_id: s.id.clone(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: watch::NOTICE.into(),
                content: Some(SessionMessageContent::text("Worker changed")),
                data: Some(
                    json!({"session_id":format!("worker-{n}"),"action":action,"input":format!("input-{n}")}),
                ),
                provider_message: None,
            }),
            created_at: s.created_at,
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        s.session_inbox_admission_mut().record(id, n as u64);
        s.add_message(notice.to_provider_message().unwrap());
    }

    #[test]
    fn project_manager_handles_one_atomic_batch_and_keeps_attention_events() {
        let mut s = manager();
        batch(&mut s, 1, 10);
        notice(&mut s, 1, "route_input");
        for n in 2..=10 {
            notice(&mut s, n, "review_result");
        }
        let board = WorkerBoard::read(&s, s.messages.len());
        let page = board.page(None, 0, 5);
        assert_eq!(page["total"], 10);
        assert_eq!(page["entries"][0]["state"], "needs_input");
        assert_eq!(page["entries"][1]["state"], "reported");
        let mut wire = s.messages.clone();
        let p = board.projection(&s, &wire, true).unwrap();
        p.apply(&mut wire);
        assert!(wire.contains(&s.messages[12]));
        assert_eq!(wire.len(), 5);
        assert!(wire.iter().all(|m| m.role == Role::User));
        assert_eq!(s.messages.len(), 22);
    }

    #[test]
    fn manager_preserves_only_current_watched_reviews_beyond_the_recent_window() {
        let mut s = manager();
        batch(&mut s, 1, 4);
        for n in 1..=4 {
            let result = s.messages[n + 1].content.clone();
            assert!(watch::enroll(&mut s, &result).is_empty());
        }
        let watches = watch::current(&s);
        assert_eq!(watches.len(), 4);
        for (i, entry) in watches.iter().enumerate() {
            let id = entry.terminal_id();
            notice_with_id(&mut s, i as u32 + 1, "review_result", id.clone());
            watch::acknowledge_admission(&mut s, &id);
        }
        let projected = |s: &Session| {
            let mut wire = s.messages.clone();
            WorkerBoard::read(s, s.messages.len())
                .projection(s, &wire, true)
                .unwrap()
                .apply(&mut wire);
            wire
        };
        let wire = projected(&s);
        assert!(s.messages[6..].iter().all(|row| wire.contains(row)));
        assert_eq!(wire.len(), 6);

        let next = json!({"action":"followup_sessions","results":[{
            "operation_id":"00000000-0000-4000-8000-000000000005",
            "session_id":"worker-1","message_id":"replacement","admitted":true,"inbox_sequence":2
        }]});
        assert!(watch::enroll(&mut s, &next.to_string()).is_empty());
        let wire = projected(&s);
        assert!(!wire.contains(&s.messages[6]));
        assert!(s.messages[7..].iter().all(|row| wire.contains(row)));
        assert_eq!(s.messages.len(), 10);
    }

    #[test]
    fn partial_dispatch_and_observation_limit_keep_the_entire_batch_visible() {
        for field in [
            "observation_limit",
            "approval_wait",
            "activation_error",
            "project_id",
            "replayed",
        ] {
            let mut s = manager();
            batch(&mut s, 1, 5);
            batch(&mut s, 6, 5);
            let mut r: Value = serde_json::from_str(&s.messages[2].content).unwrap();
            r[field] = json!(true);
            s.messages[2].content = r.to_string();
            let mut wire = s.messages.clone();
            let b = WorkerBoard::read(&s, s.messages.len());
            assert_eq!(b.items.len(), 5);
            b.projection(&s, &wire, true).unwrap().apply(&mut wire);
            assert_eq!(&wire[..7], &s.messages[..7]);
            assert_eq!(wire.len(), 8);
        }
    }

    #[test]
    fn native_discovery_anchor_protects_the_whole_batch() {
        use bamboo_domain::{
            ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor, ProviderTranscriptItem,
            ProviderTranscriptOrigin,
        };
        let mut s = manager();
        batch(&mut s, 1, 1);
        batch(&mut s, 2, 1);
        batch(&mut s, 3, 4);
        let family = ProviderFamily::OpenAi;
        let protocol = ProviderProtocol::OpenAiResponsesV1;
        let boundary =
            bamboo_domain::provider_transcript_boundary_sha256(None, Some("openai")).unwrap();
        s.activate_provider_transcript_route(family, protocol, &boundary)
            .unwrap();
        let anchor = s.messages[3].id.clone();
        let discovery=ProviderTranscriptItem::try_from_payload(family,protocol,
            ProviderTranscriptOrigin::Provider,ProviderTranscriptAuthor::Model,json!({
                "type":"tool_search_call","id":"tsc_management","execution":"client","call_id":"management",
                "status":"completed","arguments":{"query":"project_manager_work"}
        })).unwrap();
        s.append_provider_transcript_group(&anchor, None, vec![discovery])
            .unwrap();
        let b = WorkerBoard::read(&s, s.messages.len());
        let p = b.projection(&s, &s.messages, true).unwrap();
        assert!(p.omit.contains(&s.messages[1].id));
        assert!(!p.omit.contains(&s.messages[3].id));
        assert_eq!(s.provider_transcript.groups().len(), 1);
    }
}
