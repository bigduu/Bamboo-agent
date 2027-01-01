//! Fold the committed launch and its admitted ChildOutcomes. A partial
//! wave may rejoin an existing wait. A Manager can repair one failed lane
//! with a fresh, same-child peer message. Neither path fabricates a result.
use super::*;
use bamboo_domain::{SessionMessageId, SessionMessageKind, SupervisedRootOutcomes};

pub(super) enum State<'a> {
    Ready(Wave<'a>),
    Provisional(Wave<'a>, verification::Check),
    Pending(Vec<String>),
    Repairing(String),
}

pub(super) struct Repair {
    id: SessionMessageId,
    text: String,
}

impl Repair {
    // A targeted SubAgent chat is backed by the same Inbox. The Host
    // supplies its exact admitted message ID in the paired tool receipt.
    fn queued(call: &ToolCall, reply: &Message, actor: &str) -> Option<Self> {
        if call.function.name != "SubAgent" || call.id.is_empty() {
            return None;
        }
        let args: Value = serde_json::from_str(&call.function.arguments).ok()?;
        let receipt: Value =
            serde_json::from_str(&paired(std::slice::from_ref(reply), call)?.content).ok()?;
        let text = args["message"].as_str()?;
        if !(args["intent"].is_null() || args["intent"] == "chat")
            || args["target"] != actor
            || receipt["actor_id"] != actor
            || receipt["observed_status"] != "queued"
            || text.trim().is_empty()
            || text.len() > 24 * 1024
        {
            return None;
        }
        Some(Self {
            id: SessionMessageId::parse(receipt["delivery_message_id"].as_str()?).ok()?,
            text: text.to_owned(),
        })
    }

    // Bind the operation to both immutable Session lifetimes. Only a
    // freshly reserved turn on this failed child permits an automatic join.
    fn sent(
        parent: &Session,
        failed: &ChildCompletionSource,
        request: &Message,
        reply: &Message,
    ) -> Option<Self> {
        let [call] = request.tool_calls.as_deref()? else {
            return None;
        };
        if request.role == Role::Assistant && call.function.name == "SubAgent" {
            return Self::queued(call, reply, &failed.child_session_id);
        }
        if request.role != Role::Assistant
            || call.function.name != "session_message"
            || call.id.is_empty()
        {
            return None;
        }
        let args: Value = serde_json::from_str(&call.function.arguments).ok()?;
        let receipt: Value =
            serde_json::from_str(&paired(std::slice::from_ref(reply), call)?.content).ok()?;
        let operation = args["operation_id"].as_str()?;
        let text = args["message"].as_str()?;
        let id = bamboo_domain::session_peer_message_id(
            &parent.id,
            parent.created_at,
            &failed.child_session_id,
            failed.child_created_at,
            operation,
        );
        (args["action"] == "send"
            && args["target_session_id"] == failed.child_session_id
            && args["delivery_intent"] == "trigger_turn"
            && args["target_ref"].is_null()
            && !operation.trim().is_empty()
            && valid_text(text)
            && receipt["accepted"] == true
            && receipt["admitted"] == true
            && receipt["activation"] == "activation_reserved"
            && receipt["activation_error"].is_null()
            && receipt["message_id"] == id.as_str()
            && receipt["terminal"] == "not_observed")
            .then(|| Self {
                id,
                text: text.to_owned(),
            })
    }

    // The final source seal already binds the Worker input history. Require
    // the latest user row to be the exact instruction the Manager sent.
    pub(super) fn consumed(&self, child: &Session, parent: &Session) -> bool {
        let Some(row) = child.messages.iter().rev().find(|m| m.role == Role::User) else {
            return false;
        };
        let Some(peer) = row
            .metadata
            .as_ref()
            .and_then(|m| m.get("session_message"))
            .and_then(|m| serde_json::from_value::<SessionMessageEnvelope>(m.clone()).ok())
        else {
            return false;
        };
        peer.kind == SessionMessageKind::PeerMessage
            && peer.id == self.id
            && peer.target_session_id == child.id
            && matches!(&peer.source,SessionMessageSource::Session{session_id} if session_id == &parent.id)
            && matches!(&peer.body,SessionMessageBody::Content(body) if body.text == self.text)
            && bamboo_domain::is_matching_session_message(row, &peer)
    }
}

enum Event {
    Completed(ResultRow),
    Failed(ChildCompletionSource),
}

struct Admissions<'a> {
    parent: &'a Session,
    ledger: &'a SupervisedRootOutcomes,
    seen: HashSet<&'a str>,
    runs: HashSet<(String, String)>,
}

impl<'a> Admissions<'a> {
    fn read(&mut self, row: &'a Message, actor: &str) -> Option<Event> {
        if !self.seen.insert(&row.id)
            || !self
                .ledger
                .facts
                .iter()
                .any(|f| f.inputs.iter().any(|i| i.receipt_id.as_str() == row.id))
        {
            return None;
        }
        let meta = row.metadata.as_ref()?;
        let envelope: SessionMessageEnvelope =
            serde_json::from_value(meta.get("session_message")?.clone()).ok()?;
        if !bamboo_domain::is_matching_session_message(row, &envelope)
            || envelope.target_session_id != self.parent.id
            || !matches!(&envelope.source,SessionMessageSource::Runtime{subsystem} if subsystem=="child_completion_coordinator")
            || meta["runtime_kind"] != "child_completion_resume"
            || meta["child_session_id"] != actor
        {
            return None;
        }
        let SessionMessageBody::ChildOutcome(body) = envelope.body else {
            return None;
        };
        let source: ChildCompletionSource =
            serde_json::from_value(meta.get("child_completion_source")?.clone()).ok()?;
        if body.child_session_id != actor
            || source.child_session_id != actor
            || source.parent_session_id != self.parent.id
            || source.activation_run_id.is_empty()
            || !self
                .runs
                .insert((actor.to_owned(), source.activation_run_id.clone()))
            || body.status != source.status
            || meta["child_status"] != body.status
        {
            return None;
        }
        match body.status.as_str() {
            "completed"
                if body.error.is_none()
                    && source.result_message_id.is_some()
                    && meta["child_final_response_included"] == true
                    && meta["child_output_truncated"] != true =>
            {
                let text = body.result.filter(|s| valid_text(s))?;
                Some(Event::Completed(ResultRow {
                    actor: actor.to_owned(),
                    source,
                    text,
                    revision: Revision::default(),
                    repair: None,
                }))
            }
            "error"
                if body.result.is_none()
                    && body.error.is_some()
                    && source.error_sha256.is_some()
                    && source.result_message_id.is_none()
                    && source.reconciled_failure_at().is_none() =>
            {
                Some(Event::Failed(source))
            }
            _ => None,
        }
    }
}

// Only a discovery turn is transparent between the failure and the send.
// A separate user turn, approval, manual launch or stale observation hands
// control to the Manager. Repeated sends never authorize another repair.
fn repair<'a>(
    mut history: &'a [Message],
    parent: &Session,
    failed: &ChildCompletionSource,
) -> Option<(Repair, &'a [Message])> {
    while let [request, reply, tail @ ..] = history {
        if let Some(sent) = Repair::sent(parent, failed, request, reply) {
            return Some((sent, tail));
        }
        if !discovery(request, reply) {
            return None;
        }
        history = tail;
    }
    None
}

pub(super) fn fold(session: &Session) -> Option<State<'_>> {
    fold_history(session, None)
}

pub(super) fn fold_history<'a>(
    session: &'a Session,
    review: Option<&ToolCall>,
) -> Option<State<'a>> {
    let plan = session.task_list.as_ref()?;
    if plan.session_id != session.id {
        return None;
    }
    let (ledger, mut history) = plan_history(session)?;
    // A status write is checked before its Tool receipt exists. Exclude
    // only that exact in-flight Assistant call, never an earlier turn.
    if let Some(call) = review {
        let (intent, previous) = history.split_last()?;
        if intent.role != Role::Assistant
            || intent.tool_calls.as_deref() != Some(std::slice::from_ref(call))
        {
            return None;
        }
        history = previous;
    }
    // A new user message, manual call, extra tool, interrupted checkpoint,
    // incomplete batch or duplicate receipt gives control back to the model.
    let [request, receipt, rest @ ..] = history else {
        return None;
    };
    let [call] = request.tool_calls.as_deref()? else {
        return None;
    };
    if request.role != Role::Assistant
        || call.function.name != "Task"
        || !matches_assignment(session, request, call)
        || call.id.is_empty()
        || !paired(std::slice::from_ref(receipt), call)?
            .content
            .ends_with(&stamp(call, plan))
    {
        return None;
    }
    let args: Value = serde_json::from_str(&call.function.arguments).ok()?;
    let mut wave = Wave {
        plan,
        dispatch: Dispatch::saved(&args, plan)?,
        key: hex::encode(&Sha256::digest(request.id.as_bytes())[..10]),
        results: BTreeMap::new(),
    };
    history = rest;
    let mut admitted = Admissions {
        parent: session,
        ledger,
        seen: HashSet::new(),
        runs: HashSet::new(),
    };
    while let Some((intent, tail)) = history.split_first() {
        if intent.role != Role::Assistant {
            return None;
        }
        if !intent
            .metadata
            .as_ref()
            .is_some_and(|m| m["tool_origin"] == ORIGIN)
        {
            // A single targeted continuation of an existing assignment
            // can supersede a successful receipt. Do not treat an arbitrary
            // new user message or manual launch as a graph event.
            let [call] = intent.tool_calls.as_deref()? else {
                return None;
            };
            let (reply, rest) = tail.split_first()?;
            let declined = rejected_task(call, intent, reply, verification::REVIEW_DECLINED);
            if declined || discovery(intent, reply) || wave.review_update(call, reply).is_some() {
                history = rest;
                if history.is_empty() && review.is_none() {
                    return None;
                }
                continue;
            }
            let args: Value = serde_json::from_str(&call.function.arguments).ok()?;
            let actor = match call.function.name.as_str() {
                "SubAgent" => args["target"].as_str()?,
                "session_message" => args["target_session_id"].as_str()?,
                _ => return None,
            };
            let (&index, prior) = wave.results.iter().find(|(_, r)| r.actor == actor)?;
            let sent = Repair::sent(session, &prior.source, intent, reply)?;
            let Some((row, more)) = rest.split_first() else {
                return Some(State::Repairing(actor.to_owned()));
            };
            let Event::Completed(mut result) = admitted.read(row, actor)? else {
                return None;
            };
            result.repair = Some(sent);
            wave.amend(index, result)?;
            history = more;
            continue;
        }
        let calls = intent.tool_calls.as_deref()?;
        // Only the latest write can publish. Earlier partial writes may
        // precede a targeted correction and carry their verified revisions.
        if let ([call], [receipt, more @ ..]) = (calls, tail) {
            if call.function.name == "Task" {
                if more.is_empty() && review.is_none() {
                    let check = verification::check(session, &wave, true)?;
                    return check
                        .confirmed(session, call, receipt)
                        .then_some(State::Provisional(wave, check));
                }
                verification::replay_partial(session, &mut wave, call, receipt)?;
                history = more;
                continue;
            }
        }
        let expected = wave.ready()?;
        let count = calls.len();
        if count == 0 || count > expected.len() || tail.len() < count {
            return None;
        }
        let (tools, tail) = tail.split_at(count);
        let actors = goal::dispatched(&history[..=count])?;
        let mut pending = BTreeMap::new();
        for (c, (index, expected)) in calls.iter().zip(expected) {
            if c.id != expected.id
                || c.function.name != "SubAgent"
                || c.function.arguments != expected.function.arguments
            {
                return None;
            }
            let receipt = paired(tools, c)?;
            let reply: Value = serde_json::from_str(&receipt.content).ok()?;
            let actor = reply["actor_id"].as_str()?;
            let followup = if wave.results.contains_key(&index) {
                Some(Repair::queued(c, receipt, actor)?)
            } else {
                None
            };
            if pending
                .insert(actor.to_owned(), (index, followup))
                .is_some()
            {
                return None;
            }
        }
        if pending.keys().ne(actors.iter()) {
            return None;
        }
        history = tail;
        let mut failure = None;
        // Match by child identity, never arrival order or natural language.
        while !pending.is_empty() {
            let Some((row, tail)) = history.split_first() else {
                return failure
                    .is_none()
                    .then(|| State::Pending(pending.into_keys().collect()));
            };
            let actor = row.metadata.as_ref()?["child_session_id"].as_str()?;
            let (index, followup) = pending.remove(actor)?;
            match admitted.read(row, actor)? {
                Event::Completed(mut result) => {
                    result.repair = followup;
                    wave.accept(index, result)?
                }
                Event::Failed(source) if failure.is_none() => failure = Some((index, source)),
                Event::Failed(_) => return None,
            }
            history = tail;
        }
        if let Some((index, failed)) = failure {
            let (sent, tail) = repair(history, session, &failed)?;
            let actor = &failed.child_session_id;
            let Some((row, rest)) = tail.split_first() else {
                return Some(State::Repairing(actor.clone()));
            };
            let Event::Completed(mut result) = admitted.read(row, actor)? else {
                return None;
            };
            if failed.child_created_at != result.source.child_created_at
                || failed.activation_run_id == result.source.activation_run_id
                || failed.input_sha256 == result.source.input_sha256
            {
                return None;
            }
            result.repair = Some(sent);
            wave.accept(index, result)?;
            history = rest;
        }
    }
    Some(State::Ready(wave))
}

#[cfg(test)]
#[path = "review_tests.rs"]
mod review_tests;

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn send(
        parent: &Session,
        child: &Session,
    ) -> (
        ChildCompletionSource,
        Message,
        Message,
        SessionMessageEnvelope,
    ) {
        let failure = serde_json::from_value(json!({
            "activation_run_id":"failed", "child_session_id":child.id, "parent_session_id":parent.id,
            "child_created_at":child.created_at, "input_sha256":"v1", "status":"error","error_sha256":"rejected"
        })).unwrap();
        let id = bamboo_domain::session_peer_message_id(
            &parent.id,
            parent.created_at,
            &child.id,
            child.created_at,
            "op",
        );
        let call = ToolCall {
            id: "repair".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "session_message".into(),
                arguments: json!({"action":"send","operation_id":"op",
                "delivery_intent":"trigger_turn","target_session_id":child.id,"message":"recount"})
                .to_string(),
            },
        };
        let mut reply = Message::tool_result(
            "repair",
            json!({"accepted":true,"admitted":true,"activation":"activation_reserved",
            "message_id":id,"terminal":"not_observed"})
            .to_string(),
        );
        reply.metadata = Some(json!({"tool_name":"session_message"}));
        let mut peer = SessionMessageEnvelope::user_input(&child.id, "recount");
        peer.kind = SessionMessageKind::PeerMessage;
        peer.id = id;
        peer.source = SessionMessageSource::Session {
            session_id: parent.id.clone(),
        };
        peer.thread_id = Some("thread".into());
        peer.correlation_id = Some("op".into());
        (
            failure,
            Message::assistant("", Some(vec![call])),
            reply,
            peer,
        )
    }

    #[test]
    fn only_an_exact_failed_child_and_fresh_turn_can_join() {
        let parent = Session::new("manager", "m");
        let child = Session::new_child_of("worker", &parent, "m", "Child");
        let (failed, request, reply, _) = send(&parent, &child);
        assert!(Repair::sent(&parent, &failed, &request, &reply).is_some());
        for (a, b) in [
            ("trigger_turn", "queue_only"),
            ("worker", "other"),
            ("send", "steer"),
            ("\"op\"", "\"different\""),
        ] {
            let mut changed = request.clone();
            let args = &mut changed.tool_calls.as_mut().unwrap()[0].function.arguments;
            *args = args.replace(a, b);
            assert!(Repair::sent(&parent, &failed, &changed, &reply).is_none());
        }
        for status in [
            "not_requested",
            "active_notified",
            "activation_pending",
            "activation_coalesced",
        ] {
            let mut pending = reply.clone();
            pending.content = pending.content.replace("activation_reserved", status);
            assert!(Repair::sent(&parent, &failed, &request, &pending).is_none());
        }
        let mut changed = failed.clone();
        changed.child_created_at += chrono::TimeDelta::seconds(1);
        assert!(Repair::sent(&parent, &changed, &request, &reply).is_none());
        let mut unpaired = reply.clone();
        unpaired.tool_call_id = Some("older".into());
        assert!(Repair::sent(&parent, &failed, &request, &unpaired).is_none());
        let history = vec![Message::user("change the goal"), request, reply];
        assert!(repair(&history, &parent, &failed).is_none());
    }

    #[test]
    fn successful_followup_must_be_queued_to_its_original_actor_and_consumed() {
        let parent = Session::new("manager", "m");
        let mut child = Session::new_child_of("worker", &parent, "m", "Child");
        let (mut source, mut request, mut reply, peer) = send(&parent, &child);
        source.status = "completed".into();
        source.result_message_id = Some("first".into());
        source.error_sha256 = None;
        let call = &mut request.tool_calls.as_mut().unwrap()[0];
        call.function.name = "SubAgent".into();
        call.function.arguments =
            json!({"intent":"chat","target":"worker","message":"recount"}).to_string();
        reply.metadata = Some(json!({"tool_name":"SubAgent"}));
        reply.content = json!({
            "actor_id":"worker", "observed_status":"queued", "delivery_message_id":peer.id
        })
        .to_string();
        let sent = Repair::sent(&parent, &source, &request, &reply).unwrap();
        assert!(!sent.consumed(&child, &parent));
        child.add_message(peer.to_provider_message().unwrap());
        assert!(sent.consumed(&child, &parent));
        for (from, to) in [
            ("queued", "running_in_background"),
            ("worker", "other"),
            ("delivery_message_id", "old_id"),
        ] {
            let mut invalid = reply.clone();
            invalid.content = invalid.content.replace(from, to);
            assert!(Repair::sent(&parent, &source, &request, &invalid).is_none());
        }
        let mut changed = request.clone();
        let args = &mut changed.tool_calls.as_mut().unwrap()[0].function.arguments;
        *args = args.replace("recount", "different");
        let altered = Repair::sent(&parent, &source, &changed, &reply).unwrap();
        assert!(!altered.consumed(&child, &parent));
    }

    #[test]
    fn admission_is_not_consumption_and_newer_instructions_win() {
        let parent = Session::new("manager", "m");
        let mut child = Session::new_child_of("worker", &parent, "m", "Child");
        let (failed, request, reply, peer) = send(&parent, &child);
        let sent = Repair::sent(&parent, &failed, &request, &reply).unwrap();
        assert!(!sent.consumed(&child, &parent));
        child.add_message(peer.to_provider_message().unwrap());
        child.add_message(Message::assistant("ok", None));
        assert!(sent.consumed(&child, &parent));
        let mut changed = child.clone();
        changed.messages[0].content.push('!');
        assert!(!sent.consumed(&changed, &parent));
        child.add_message(Message::user("newer"));
        assert!(!sent.consumed(&child, &parent));
    }
}
