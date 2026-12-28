//! Recover a previous team's ordered roles from already admitted notifications.
//! Do not retain a second roster or turn a persisted result into permission.
use super::parent_work::{
    admitted_outcome, followup_route, ordinary_terminal_sibling, MAX_CANDIDATES,
};
use crate::runtime::execution::ChildCompletionSource;
use crate::session_app::child_session::{named_profile, ChildSessionPort};
use bamboo_domain::{Message, Role, Session, SessionCallerReference, SessionMessageBody};
use bamboo_orchestration::parent_work::{TeamReview, TeamSchedule};
use bamboo_orchestration::worker_matching::{assess, Route};
use serde_json::json;
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub(crate) struct TeamMember {
    pub target: String,
    pub role: &'static str,
}

/// Anchor every offer in the immediately preceding human request.
/// No prompt parsing, timers, activation on idle, or waiting for outcomes.
fn request_input<'a>(parent: &Session, messages: &'a [Message]) -> Option<&'a Message> {
    let msg = messages.last()?;
    if !bamboo_domain::is_new_user_request(msg)
        || msg.compressed
        || !SessionCallerReference::from(parent).is_ordinary_root()
        || parent.is_project_manager_session()
        || parent.session_inbox_admission().is_none()
    {
        return None;
    }
    Some(msg)
}

pub(crate) fn starts_request(parent: &Session) -> bool {
    request_input(parent, &parent.messages).is_some_and(|msg| confirmed_input(parent, msg))
}

#[derive(Clone, Copy)]
pub(crate) struct PlanReceipt<'a> {
    pub id: &'a str,
    pub targets_only: bool,
}

/// A planning-only first batch is a new point at which the parent can
/// choose an owner. Never carry a previous alias over a tool call. Issue
/// a fresh offer only for this receipt, with all the usual membership and
/// delivery checks on both preview and dispatch.
fn first_plan<'a>(
    parent: &Session,
    messages: &'a [Message],
) -> Option<(&'a [Message], PlanReceipt<'a>)> {
    let [history @ .., assistant, receipt] = messages else {
        return None;
    };
    if receipt.role != Role::Tool
        || receipt.compressed
        || receipt.id.is_empty()
        || receipt.tool_calls.is_some()
        || receipt.tool_success != Some(true)
        || assistant.role != Role::Assistant
        || assistant.compressed
        || assistant
            .metadata
            .as_ref()
            .is_some_and(|m| m.get("invalid_tool_notice_id").is_some())
    {
        return None;
    }
    let [call] = assistant.tool_calls.as_deref()? else {
        return None;
    };
    if call.function.name != "Task"
        || call.id.is_empty()
        || receipt.tool_call_id.as_deref() != Some(call.id.as_str())
    {
        return None;
    }
    let list = parent
        .task_list
        .as_ref()
        .filter(|list| list.session_id == parent.id)?;
    let selected =
        parent.root_orchestration_prompt_enabled() || parent.root_orchestration_only_enabled();
    let id = receipt.id.as_str();
    let review = TeamSchedule::default().review_plan(&list.items, selected, id)?;
    let targets_only = matches!(review, TeamReview::PriorTargets { .. });
    if targets_only {
        // A status edit to inherited work is not a new plan. Use the
        // successful call's shape, never the rendered receipt or Task text.
        let args: serde_json::Value = serde_json::from_str(&call.function.arguments).ok()?;
        let rows = args["tasks"].as_array()?;
        if crate::ticket_runtime::is_managed_work_root(parent)
            || !args["updates"].is_null()
            || !args["replan"].is_null()
            || rows.len() != list.items.len()
            || rows
                .iter()
                .zip(&list.items)
                .any(|(row, item)| row["status"] != bamboo_domain::task_status_label(&item.status))
        {
            return None;
        }
    }
    Some((history, PlanReceipt { id, targets_only }))
}

/// A new decision-local route is available only at the matching receipt.
pub(crate) fn first_plan_receipt(parent: &Session) -> Option<PlanReceipt<'_>> {
    let (history, receipt) = first_plan(parent, &parent.messages)?;
    confirmed_input(parent, request_input(parent, history)?).then_some(receipt)
}

pub(crate) fn confirmed_input(parent: &Session, msg: &Message) -> bool {
    if msg
        .metadata
        .as_ref()
        .is_some_and(|m| m.get("session_message").is_some())
    {
        return super::child_completion_recovery::inbox_envelope(msg).is_some_and(|envelope| {
            envelope.target_session_id == parent.id
                && envelope.id.as_str() == msg.id
                && envelope.is_human_interactive_input()
                && parent
                    .session_inbox_admission()
                    .is_some_and(|a| a.contains(&envelope.id))
        });
    }
    true
}

/// Compaction marks messages compressed; their typed admission remains valid.
/// Scan at most one batch, never the whole team tree or any archived text.
#[cfg(test)]
pub(super) fn previous_members(parent: &Session) -> Vec<(String, &Message)> {
    members_before_input(parent, &parent.messages)
}

fn members_before_input<'a>(
    parent: &Session,
    messages: &'a [Message],
) -> Vec<(String, &'a Message)> {
    let mut members = Vec::new();
    for msg in messages
        .iter()
        .rev()
        .skip(1)
        .take(bamboo_domain::session::inbox::SESSION_INBOX_ADMITTED_CAPACITY)
    {
        if bamboo_domain::is_new_user_request(msg) {
            break;
        }
        if msg.role != Role::User
            || !msg
                .metadata
                .as_ref()
                .is_some_and(|m| m["runtime_kind"] == "child_completion_resume")
        {
            continue;
        }
        let Some(outcome) = admitted_outcome(parent, msg) else {
            continue;
        };
        let SessionMessageBody::ChildOutcome(body) = outcome.body else {
            continue;
        };
        let id = body.child_session_id;
        if body.status != "completed"
            || id.len() > 128
            || id.is_empty()
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            || members.iter().any(|(seen, _)| seen == &id)
        {
            continue;
        }
        members.push((id, msg));
        if members.len() == MAX_CANDIDATES {
            break;
        }
    }
    members
}

// A follow-up retains the member's existing execution posture. Do not
// suggest a previously privileged worker after the parent switched modes.
fn compatible_posture(parent: &Session, child: &Session) -> bool {
    use bamboo_domain::{PermissionAuditSnapshot, PermissionMode};
    let mode = |session: &Session| {
        session
            .agent_runtime_state
            .as_ref()
            .map(|state| state.effective_permission_mode())
            .unwrap_or_default()
    };
    if mode(parent) != mode(child) {
        return false;
    }
    match (
        PermissionAuditSnapshot::from_metadata(&parent.metadata),
        PermissionAuditSnapshot::from_metadata(&child.metadata),
    ) {
        (Some(a), Some(b)) => {
            a.policy_revision == b.policy_revision
                && (a.resolution.effective == b.resolution.effective
                    || b.resolution.effective == PermissionMode::Plan)
        }
        (None, None) => !bamboo_domain::session::permission::PERMISSION_AUDIT_METADATA_KEYS
            .iter()
            .any(|key| parent.metadata.contains_key(*key) || child.metadata.contains_key(*key)),
        _ => false,
    }
}

fn matching_role(parent: &Session, child: &Session, msg: &Message) -> Option<&'static str> {
    if !ordinary_terminal_sibling(parent, child, "completed")
        || !compatible_posture(parent, child)
        || child.metadata.contains_key("lifecycle")
        || child.last_run_error().is_some()
        || child.is_child_launch_cancelled(child.child_launch_generation())
    {
        return None;
    }
    let role = match child.subagent_type().as_deref()? {
        "worker" => "worker",
        "explorer" => "explorer",
        "reviewer" => "reviewer",
        "implementer" => "implementer",
        _ => return None,
    };
    let source = ChildCompletionSource::from_committed_session(child)?;
    let meta = msg.metadata.as_ref()?;
    if !source.matches_parent(child, parent)
        || (meta["child_completion_source"] != json!(source)
            && meta["child_completion_source_sha256"]
                != hex::encode(Sha256::digest(serde_json::to_vec(&source).ok()?)))
    {
        return None;
    }
    Some(role)
}

/// A short address for an explicit follow-up. It is scoped to this input
/// and this exact completed assignment. Never map a position or a role to
/// whichever member happens to be free at delivery time.
fn route(
    parent: &Session,
    input: &Message,
    plan_receipt: Option<PlanReceipt<'_>>,
    child: &Session,
    outcome: &Message,
    role: &'static str,
) -> Option<TeamMember> {
    let binding = (
        "prior-team-chat-v1",
        SessionCallerReference::from(parent),
        &input.id,
        &outcome.id,
        SessionCallerReference::from(child),
        child.child_launch_generation(),
        child.workspace_path_meta(),
        &child.model_ref,
        role,
    );
    // Keep existing first-decision addresses unchanged, including on resume.
    let bytes = match plan_receipt {
        // A change from active work to a pending opportunity (or vice versa)
        // invalidates the former offer even if the tool receipt is unchanged.
        Some(receipt) => {
            let scope = if receipt.targets_only {
                "active-plan"
            } else {
                "after-plan"
            };
            serde_json::to_vec(&(scope, binding, receipt.id))
        }
        None => serde_json::to_vec(&binding),
    }
    .ok()?;
    let digest = Sha256::digest(bytes);
    Some(TeamMember {
        target: format!("prior/{}", hex::encode(&digest[..8])),
        role,
    })
}

// Hold at most one loaded Session at a time during guidance. A fresh lookup
// at dispatch applies exactly the same filters, including explicit opt-outs.
async fn visit_team(
    port: &dyn ChildSessionPort,
    parent: &Session,
    messages: &[Message],
    mut visit: impl FnMut(TeamMember, Session),
) {
    let (messages, plan_receipt) = match first_plan(parent, messages) {
        Some((through_input, receipt)) => (through_input, Some(receipt)),
        None => (messages, None),
    };
    let Some(input) = request_input(parent, messages) else {
        return;
    };
    let previous = members_before_input(parent, messages);
    if previous.is_empty() || !confirmed_input(parent, input) {
        return;
    }
    let Some(unavailable) = port.unavailable_team_members(parent).await else {
        return;
    };
    for (id, msg) in previous {
        let Ok(child) = port.load_child_for_parent(&parent.id, &id).await else {
            continue;
        };
        if child.id != id {
            continue;
        }
        let Some(role) = matching_role(parent, &child, msg) else {
            continue;
        };
        let Ok(profile) = named_profile::named_profile_tool_names(&child) else {
            continue;
        };
        let access = followup_route(port, parent, &child, Some(&unavailable), true).await;
        if assess(&child, access, None, profile.as_deref()).route == Route::ContinueAssignment {
            if let Some(member) = route(parent, input, plan_receipt, &child, msg, role) {
                visit(member, child);
            }
        }
    }
}

pub(crate) async fn reusable_team(
    port: &dyn ChildSessionPort,
    parent: &Session,
) -> Vec<TeamMember> {
    let mut team = Vec::new();
    visit_team(port, parent, &parent.messages, |member, child| {
        team.push((child.created_at, member));
    })
    .await;
    team.sort_by_key(|(birth, _)| *birth);
    team.into_iter().map(|(_, member)| member).collect()
}

/// Accept the address only in the next Assistant batch after the input
/// or plan receipt on which we offered it. Never redirect a sibling onto the same
/// member, even if one call used the exact ActorId instead of the alias.
fn unique_assignment(
    calls: &[bamboo_domain::ToolCall],
    tool_call_id: &str,
    message: &str,
    alias: &str,
    actor_id: &str,
) -> bool {
    let mut matched = false;
    for call in calls {
        // Sibling calls may use a qualified or legacy spelling even though
        // they execute through the same logical SubAgent tool.
        if call.id != tool_call_id
            && bamboo_domain::canonical_tool_name(&call.function.name) != "SubAgent"
        {
            continue;
        }
        let Ok(args) = serde_json::from_str::<serde_json::Value>(&call.function.arguments) else {
            return false;
        };
        if call.id == tool_call_id {
            if matched
                || call.function.name != "SubAgent"
                || args["target"] != alias
                || args["message"] != message
                || args.get("intent").is_some_and(|v| v != "chat")
            {
                return false;
            }
            matched = true;
        } else if args["target"] == alias
            || args["target"] == actor_id
            || args["child_session_id"] == actor_id
        {
            return false;
        }
    }
    matched
}

/// A mixed checkpoint may put one failed-call notice between the user
/// request and this Assistant. Never scan past a turn or trust a user
/// row on its own, even one carrying the runtime kind.
fn before_checkpoint<'a>(
    prefix: &'a [Message],
    assistant: &Message,
    tool_call_id: &str,
) -> Option<&'a [Message]> {
    let Some(bound) = assistant
        .metadata
        .as_ref()
        .and_then(|m| m.get("invalid_tool_notice_id"))
    else {
        return Some(prefix);
    };
    let (notice, earlier) = prefix.split_last()?;
    let meta = notice.metadata.as_ref()?;
    (notice.role == Role::User
        && !notice.compressed
        && !notice.id.is_empty()
        && notice.tool_calls.is_none()
        && notice.tool_call_id.is_none()
        && bound.as_str() == Some(notice.id.as_str())
        && meta["runtime_kind"] == bamboo_domain::INVALID_TOOL_CALLS_RUNTIME_KIND
        && meta["hidden_from_ui"] == true
        && meta.get("session_message").is_none()
        && meta["invalid_tool_calls"].as_array().is_some_and(|rows| {
            !rows.is_empty()
                && rows.iter().all(|r| {
                    r["reason"] == "invalid_arguments"
                        // A rejected sibling with the same ID makes the
                        // remaining call ambiguous even after filtering.
                        && r["id"].as_str().is_some_and(|id| id != tool_call_id)
                        && r["name"].is_string()
                })
        }))
    .then_some(earlier)
}

pub(crate) async fn resolve_prior_chat(
    port: &dyn ChildSessionPort,
    parent: &Session,
    alias: &str,
    message: &str,
    tool_call_id: &str,
) -> Option<Session> {
    // The facade may have loaded this parent before waiting for the launch
    // lock. Resolve against the latest checkpoint under that lock.
    let current = port.load_parent_session(&parent.id).await.ok()?;
    if !SessionCallerReference::from(parent).matches_session(&current) {
        return None;
    }
    let parent = &current;
    // The tool batch can be wider than the roster preview. Stop at the first
    // non-tool message so we never cross into an earlier assistant turn.
    let end = parent.messages.iter().rposition(|m| m.role != Role::Tool)?;
    let (assistant, prefix) = parent.messages[..=end].split_last()?;
    if assistant.role != Role::Assistant || assistant.compressed {
        return None;
    }
    let calls = assistant.tool_calls.as_deref()?;
    let prefix = before_checkpoint(prefix, assistant, tool_call_id)?;
    let mut selected = None;
    let mut matches = 0;
    visit_team(port, parent, prefix, |member, child| {
        if member.target == alias {
            matches += 1;
            selected = Some(child);
        }
    })
    .await;
    let child = selected?;
    (matches == 1 && unique_assignment(calls, tool_call_id, message, alias, &child.id))
        .then_some(child)
}

#[cfg(test)]
mod tests {
    use super::super::{child_completion_envelope, runtime_resume_message, ChildCompletion};
    use super::*;
    use bamboo_domain::SessionMessageId;

    fn fixture() -> (Session, Session) {
        let mut parent = Session::new("parent", "model");
        parent.add_message(Message::user("old batch"));
        let mut child = Session::new_child_of("west", &parent, "model", "Private work");
        child.set_subagent_type("worker");
        child.advance_child_launch_generation().unwrap();
        child
            .metadata
            .insert("assignment_prompt".into(), "private assignment".into());
        child.add_message(Message::user("private assignment"));
        child.add_message(Message::assistant("private result", None));
        child.set_last_run_status("completed");
        ChildCompletionSource::prepare(&mut child, "run", &Default::default());
        let completion = ChildCompletion {
            parent_session_id: parent.id.clone(),
            child_session_id: child.id.clone(),
            status: "completed".into(),
            error: None,
            completed_at: chrono::Utc::now(),
            source: Some(ChildCompletionSource::from_committed_session(&child).unwrap()),
        };
        let presentation = runtime_resume_message(&completion, 0, Some("private result"));
        let envelope = child_completion_envelope(
            &completion,
            child.created_at,
            Some("private result".into()),
            &presentation,
        );
        let mut msg = envelope.to_provider_message().unwrap();
        msg.compressed = true;
        msg.compressed_by_event_id = Some("summary".to_owned());
        msg.compression_level = 1;
        parent.add_message(msg);
        parent.session_inbox_admission_mut().record(envelope.id, 1);
        parent.add_message(Message::user("next batch"));
        (
            serde_json::from_slice(&serde_json::to_vec(&parent).unwrap()).unwrap(),
            child,
        )
    }

    #[test]
    fn prior_team_rechecks_source_lifetime_and_role_after_reload() {
        let (parent, child) = fixture();
        let candidates = previous_members(&parent);
        assert_eq!(candidates.len(), 1);
        let (id, msg) = &candidates[0];
        assert_eq!(id, "west");
        assert_eq!(matching_role(&parent, &child, msg), Some("worker"));
        let mut other = child.clone();
        other.created_at += chrono::Duration::seconds(1);
        ChildCompletionSource::prepare(&mut other, "replacement", &Default::default());
        assert!(matching_role(&parent, &other, msg).is_none());
        let mut changed = child.clone();
        changed.parent_created_at = None;
        assert!(matching_role(&parent, &changed, msg).is_none());
        let mut changed = child.clone();
        changed.set_last_run_status("error");
        assert!(matching_role(&parent, &changed, msg).is_none());
        let mut changed = child;
        changed.set_subagent_type("untrusted-role");
        assert!(matching_role(&parent, &changed, msg).is_none());
    }

    #[test]
    fn prior_team_never_enters_the_next_unrelated_turn_or_an_internal_wake() {
        let (mut parent, _) = fixture();
        assert!(starts_request(&parent));
        let mut missing = parent.clone();
        *missing.session_inbox_admission_mut() = Default::default();
        missing
            .session_inbox_admission_mut()
            .record(SessionMessageId::new(), 1);
        assert!(previous_members(&missing).is_empty());
        let mut edited = parent.clone();
        edited.messages[1].content.push('!');
        assert!(previous_members(&edited).is_empty());
        let mut wake = parent.clone();
        wake.messages.pop();
        assert!(!starts_request(&wake));
        parent.add_message(Message::assistant("done", None));
        assert!(!starts_request(&parent));
        parent.add_message(Message::user("new topic"));
        assert!(previous_members(&parent).is_empty());
    }
    use crate::session_app::child_session::{
        send_background_chat_to_child, ChildRunnerInfo, ChildSessionEntry, ChildSessionError,
        ChildSessionMessageDelivery, DeleteChildResult,
    };

    struct Port {
        parent: Option<Session>,
        child: Session,
        busy: bool,
        unavailable: bool,
        deliveries: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ChildSessionPort for Port {
        async fn load_root_session(&self, _: &str) -> Result<Session, ChildSessionError> {
            Ok(self.parent.clone().expect("current checkpoint"))
        }
        async fn load_child_for_parent(
            &self,
            _: &str,
            id: &str,
        ) -> Result<Session, ChildSessionError> {
            if self.child.id != id {
                return Err(ChildSessionError::NotFound(id.into()));
            }
            Ok(self.child.clone())
        }
        async fn is_child_idle_for_followup(&self, _: &str) -> bool {
            !self.busy
        }
        async fn unavailable_team_members(
            &self,
            _: &Session,
        ) -> Option<Vec<(String, chrono::DateTime<chrono::Utc>)>> {
            Some(if self.unavailable {
                vec![(self.child.id.clone(), self.child.created_at)]
            } else {
                vec![]
            })
        }
        async fn send_background_child_chat(
            &self,
            source: &str,
            target: &str,
            message: &str,
            key: Option<&str>,
            _gate: Option<&bamboo_domain::AdmissionGate>,
        ) -> Result<(ChildSessionMessageDelivery, bool), ChildSessionError> {
            assert_eq!(
                (source, target, message, key),
                ("parent", "west", "next", Some("chat"))
            );
            self.deliveries
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok((
                ChildSessionMessageDelivery::AlreadyDelivered(bamboo_domain::SessionInboxReceipt {
                    id: SessionMessageId::new(),
                    generation: 1,
                }),
                false,
            ))
        }
        async fn save_child_session(&self, _: &mut Session) -> Result<(), ChildSessionError> {
            unreachable!("must not create a new assignment")
        }
        async fn save_child_session_authoritative_flags(
            &self,
            _: &mut Session,
        ) -> Result<(), ChildSessionError> {
            panic!("no resident reuse")
        }
        async fn is_child_running(&self, _: &str) -> bool {
            false
        }
        async fn list_children(&self, _: &str) -> Vec<ChildSessionEntry> {
            vec![]
        }
        async fn enqueue_child_run(
            &self,
            _: &Session,
            _: &Session,
        ) -> Result<(), ChildSessionError> {
            panic!("creation must not dispatch")
        }
        async fn cancel_child_run_and_wait(&self, _: &str) -> Result<(), ChildSessionError> {
            panic!("no cancel")
        }
        async fn delete_child_session(
            &self,
            _: &str,
            _: &str,
        ) -> Result<DeleteChildResult, ChildSessionError> {
            panic!("no delete")
        }
        async fn get_child_runner_info(&self, _: &str) -> Option<ChildRunnerInfo> {
            None
        }
        async fn register_parent_wait_for_child(
            &self,
            _: &str,
            _: &str,
            _: Option<&str>,
        ) -> Result<(), ChildSessionError> {
            panic!("no parent wait")
        }
        async fn register_parent_wait_for_children(
            &self,
            _: &str,
            _: &[String],
            _: bamboo_domain::ChildWaitPolicy,
        ) -> Result<usize, ChildSessionError> {
            panic!("no parent wait")
        }
        async fn active_child_ids(&self, _: &str) -> Vec<String> {
            vec![]
        }
        async fn find_resident_child(&self, _: &str, _: &str) -> Option<String> {
            None
        }
        async fn ensure_child_indexed(&self, _: &str) {}
    }

    fn call(id: &str, target: &str) -> bamboo_domain::ToolCall {
        bamboo_domain::ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: bamboo_domain::FunctionCall {
                name: "SubAgent".into(),
                arguments: json!({"intent":"chat", "message":"next","target":target}).to_string(),
            },
        }
    }

    fn plan(parent: &mut Session) {
        let mut task = call("plan", "");
        task.function.name = "Task".into();
        task.function.arguments = json!({"tasks":[
            {"content":"part a","status":"pending"},
            {"content":"part b","status":"pending"}
        ]})
        .to_string();
        parent.add_message(Message::assistant("", Some(vec![task])));
        parent.add_message(Message::tool_result("plan", "plan recorded"));
        let now = chrono::Utc::now();
        parent.set_task_list(bamboo_domain::TaskList {
            session_id: parent.id.clone(),
            title: "audit".into(),
            items: ["a", "b"]
                .map(|id| bamboo_domain::TaskItem {
                    id: id.into(),
                    ..Default::default()
                })
                .to_vec(),
            created_at: now,
            updated_at: now,
        });
    }

    #[tokio::test]
    async fn planning_renews_an_exact_prior_target_for_one_batch() {
        let (mut parent, child) = fixture();
        let mut port = Port {
            parent: None,
            child,
            busy: false,
            unavailable: false,
            deliveries: Default::default(),
        };
        let initial = reusable_team(&port, &parent).await.pop().unwrap().target;
        plan(&mut parent);
        let renewed = reusable_team(&port, &parent)
            .await
            .pop()
            .expect("new offer after planning");
        assert_ne!(renewed.target, initial);
        for (target, busy, unavailable, accepted) in [
            (&initial, false, false, false),
            (&renewed.target, true, false, false),
            (&renewed.target, false, true, false),
            (&renewed.target, false, false, true),
        ] {
            let mut checkpoint = parent.clone();
            checkpoint.add_message(Message::assistant("", Some(vec![call("chat", target)])));
            port.parent = Some(checkpoint);
            port.busy = busy;
            port.unavailable = unavailable;
            let selected = resolve_prior_chat(&port, &parent, target, "next", "chat").await;
            assert_eq!(
                selected.as_ref().map(|c| &c.id),
                accepted.then_some(&port.child.id)
            );
        }
        let receipt = parent.messages.last_mut().unwrap();
        receipt.id.push('x');
        assert_ne!(
            reusable_team(&port, &parent).await[0].target,
            renewed.target
        );
        plan(&mut parent);
        assert!(reusable_team(&port, &parent).await.is_empty());
    }

    #[tokio::test]
    async fn active_plan_targets_require_a_fresh_independent_plan_at_dispatch() {
        use bamboo_domain::TaskItemStatus::InProgress;
        let (mut parent, child) = fixture();
        let mut port = Port {
            parent: None,
            child,
            busy: false,
            unavailable: false,
            deliveries: Default::default(),
        };
        parent.set_root_orchestration_prompt_enabled(true);
        let initial = reusable_team(&port, &parent).await.pop().unwrap().target;
        plan(&mut parent);
        let index = parent.messages.len() - 2;
        let task = &mut parent.messages[index].tool_calls.as_mut().unwrap()[0];
        task.function.arguments = task.function.arguments.replace("pending", "in_progress");
        for item in &mut parent.task_list.as_mut().unwrap().items {
            item.status = InProgress;
        }
        let renewed = reusable_team(&port, &parent)
            .await
            .pop()
            .expect("matches only");
        assert_ne!(initial, renewed.target);
        for case in [
            "current",
            "old",
            "disabled",
            "changed",
            "dependent",
            "group",
            "held",
            "invalid",
            "updates",
            "replan",
            "stale",
            "managed",
            "mixed",
            "later",
            "busy",
        ] {
            let mut p = parent.clone();
            let items = &mut p.task_list.as_mut().unwrap().items;
            let calls = p.messages[index].tool_calls.as_mut().unwrap();
            match case {
                "disabled" => p.set_root_orchestration_prompt_enabled(false),
                "changed" => items[0].status = bamboo_domain::TaskItemStatus::Pending,
                "dependent" => items[1].depends_on.push("a".into()),
                "group" => items[1].parent_id = Some("a".into()),
                "held" => items[0].blockers.push(Default::default()),
                "invalid" => items.push(bamboo_domain::TaskItem {
                    id: "cycle".into(),
                    depends_on: vec!["cycle".into()],
                    ..Default::default()
                }),
                "updates" => {
                    calls[0].function.arguments =
                        json!({"updates":[{"id":"b","status":"in_progress"}]}).to_string()
                }
                "replan" => calls[0].function.arguments = json!({"replan":{}}).to_string(),
                "stale" => {
                    calls[0].function.arguments = calls[0]
                        .function
                        .arguments
                        .replace("in_progress", "completed")
                }
                "managed" => {
                    p.metadata.insert(
                        crate::ticket_runtime::TICKET_DISPATCH_KEY.into(),
                        "bound".into(),
                    );
                }
                "mixed" => calls.push(call("other", "worker")),
                "later" => p.add_message(Message::user("another request")),
                _ => {}
            }
            let target = if case == "old" {
                &initial
            } else {
                &renewed.target
            };
            p.add_message(Message::assistant("", Some(vec![call("chat", target)])));
            port.busy = case == "busy";
            port.parent = Some(p);
            assert_eq!(
                resolve_prior_chat(&port, &parent, target, "next", "chat")
                    .await
                    .is_some(),
                case == "current",
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn planning_does_not_cross_reads_errors_or_unbound_receipts() {
        let (mut parent, child) = fixture();
        let port = Port {
            parent: None,
            child,
            busy: false,
            unavailable: false,
            deliveries: Default::default(),
        };
        plan(&mut parent);
        let receipt = parent.messages.len() - 1;
        let batch = receipt - 1;
        for case in [
            "foreign",
            "missing",
            "failed",
            "unknown",
            "compressed",
            "compressed_call",
            "mismatch",
            "read",
            "mixed",
            "wake",
            "no_id",
            "notice",
            "completed",
        ] {
            let mut p = parent.clone();
            match case {
                "foreign" => p.task_list.as_mut().unwrap().session_id = "other".into(),
                "missing" => p.task_list = None,
                "failed" => p.messages[receipt].tool_success = Some(false),
                "unknown" => p.messages[receipt].tool_success = None,
                "compressed" => p.messages[receipt].compressed = true,
                "compressed_call" => p.messages[batch].compressed = true,
                "mismatch" => p.messages[receipt].tool_call_id = Some("another".into()),
                "read" => {
                    p.messages[batch].tool_calls.as_mut().unwrap()[0]
                        .function
                        .name = "Read".into()
                }
                "mixed" => p.messages[batch]
                    .tool_calls
                    .as_mut()
                    .unwrap()
                    .push(call("other", "worker")),
                "wake" => p.messages[batch - 1].compressed = true,
                "no_id" => p.messages[receipt].id.clear(),
                "notice" => {
                    p.messages[batch].metadata = Some(json!({"invalid_tool_notice_id":"rejected"}))
                }
                "completed" => {
                    for task in &mut p.task_list.as_mut().unwrap().items {
                        task.status = bamboo_domain::TaskItemStatus::Completed;
                    }
                }
                _ => unreachable!(),
            }
            assert!(reusable_team(&port, &p).await.is_empty(), "{case}");
        }
    }

    #[tokio::test]
    async fn prior_team_chat_only_routes_a_selected_current_idle_member() {
        let (mut parent, child) = fixture();
        let mut port = Port {
            parent: None,
            child,
            busy: false,
            unavailable: false,
            deliveries: Default::default(),
        };
        let hint = reusable_team(&port, &parent).await.pop().unwrap();
        let target = hint.target.as_str();
        assert!(target.starts_with("prior/"));
        assert!(target.len() < 32);
        let mut changed_input = parent.clone();
        changed_input.messages.pop();
        changed_input.add_message(Message::user("next batch"));
        assert_ne!(reusable_team(&port, &changed_input).await[0].target, target);
        parent.add_message(Message::assistant("", Some(vec![call("chat", target)])));
        async fn send(
            port: &Port,
            parent: &Session,
            target: &str,
        ) -> Result<serde_json::Value, ChildSessionError> {
            send_background_chat_to_child(
                port,
                parent,
                target.to_string(),
                "next".into(),
                "chat",
                None,
            )
            .await
        }
        port.parent = Some(changed_input);
        assert!(send(&port, &parent, target).await.is_err());
        port.parent = Some(parent.clone());
        let receipt = send(&port, &parent, target).await.unwrap();
        assert_eq!(receipt["child_session_id"], "west");
        assert!(send(&port, &parent, "prior/not-a-code").await.is_err());
        port.busy = true;
        assert!(send(&port, &parent, target).await.is_err());
        port.busy = false;
        port.unavailable = true;
        assert!(send(&port, &parent, target).await.is_err());
        port.unavailable = false;
        port.child.workspace = Some("/different".into());
        assert!(send(&port, &parent, target).await.is_err());
        port.child.workspace = None;
        port.child.advance_child_launch_generation().unwrap();
        assert!(send(&port, &parent, target).await.is_err());
        // Explicit actor IDs retain the existing correction semantics.
        assert!(send(&port, &parent, "west").await.is_ok());
        assert_eq!(port.deliveries.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn prior_chat_after_a_wide_result_suffix_stays_in_the_same_batch() {
        let (mut parent, child) = fixture();
        let mut port = Port {
            parent: None,
            child,
            busy: false,
            unavailable: false,
            deliveries: Default::default(),
        };
        let hint = reusable_team(&port, &parent).await.pop().unwrap();
        let mut reads = Vec::new();
        let mut results = Vec::new();
        for index in 0..6 {
            let id = format!("read-{index}");
            let mut read = call(&id, "");
            read.function.name = "Read".into();
            read.function.arguments = json!({"file_path": format!("part-{index}")}).to_string();
            reads.push(read);
            let mut result = Message::user("ok");
            result.role = Role::Tool;
            result.tool_call_id = Some(id);
            results.push(result);
        }
        reads.push(call("chat", &hint.target));
        parent.add_message(Message::assistant("", Some(reads)));
        for result in results {
            parent.add_message(result);
        }
        for valid in [true, false] {
            port.parent = Some(parent.clone());
            let resolved = resolve_prior_chat(&port, &parent, &hint.target, "next", "chat").await;
            assert_eq!(resolved.is_some(), valid);
            parent.add_message(Message::user("new request"));
        }
    }

    #[tokio::test]
    async fn prior_team_skips_only_the_bound_mixed_checkpoint_notice() {
        let (mut parent, child) = fixture();
        let mut port = Port {
            parent: None,
            child,
            busy: false,
            unavailable: false,
            deliveries: Default::default(),
        };
        let alias = reusable_team(&port, &parent).await.pop().unwrap().target;
        let mut notice = Message::user("Invalid JSON arguments for tool 'Read'");
        notice.metadata = Some(json!({
            "runtime_kind": bamboo_domain::INVALID_TOOL_CALLS_RUNTIME_KIND,
            "hidden_from_ui": true,
            "invalid_tool_calls": [{"id":"broken","name":"Read","reason":"invalid_arguments"}]
        }));
        let mut assistant = Message::assistant("", Some(vec![call("chat", &alias)]));
        assistant.metadata = Some(json!({"invalid_tool_notice_id":notice.id}));
        parent.add_message(notice.clone());
        parent.add_message(assistant);
        let index = parent.messages.len() - 2;
        port.parent = Some(parent.clone());
        assert!(resolve_prior_chat(&port, &parent, &alias, "next", "chat")
            .await
            .is_some());
        for case in [
            "unbound",
            "other",
            "visible",
            "envelope",
            "compressed",
            "collision",
            "tool",
            "empty",
            "kind",
            "human",
            "retry",
            "second",
        ] {
            let mut changed = parent.clone();
            match case {
                "unbound" => changed.messages[index + 1].metadata = None,
                "other" => changed.messages[index].id = "unrelated".into(),
                "visible" => {
                    changed.messages[index].metadata.as_mut().unwrap()["hidden_from_ui"] =
                        json!(false)
                }
                "envelope" => {
                    changed.messages[index].metadata.as_mut().unwrap()["session_message"] =
                        json!({})
                }
                "compressed" => changed.messages[index].compressed = true,
                "collision" => {
                    changed.messages[index].metadata.as_mut().unwrap()["invalid_tool_calls"][0]
                        ["id"] = json!("chat")
                }
                "tool" => changed.messages[index].tool_call_id = Some("broken".into()),
                "empty" => {
                    changed.messages[index].metadata.as_mut().unwrap()["invalid_tool_calls"] =
                        json!([])
                }
                "kind" => {
                    changed.messages[index].metadata.as_mut().unwrap()["runtime_kind"] =
                        json!("retry_resume")
                }
                "human" => changed.messages.insert(index, Message::user("new input")),
                "retry" => changed
                    .messages
                    .insert(index, Message::assistant("previous round", None)),
                "second" => changed.messages.insert(index, notice.clone()),
                _ => unreachable!(),
            };
            port.parent = Some(changed);
            assert!(
                resolve_prior_chat(&port, &parent, &alias, "next", "chat")
                    .await
                    .is_none(),
                "{case}"
            );
        }
    }

    #[test]
    fn prior_team_requires_a_unique_explicit_chat_in_the_current_batch() {
        let alias = "prior/abcd";
        let permitted = |calls: &[bamboo_domain::ToolCall]| {
            unique_assignment(calls, "chat", "next", alias, "west")
        };
        assert!(permitted(&[
            call("chat", alias),
            call("sibling", "prior/other")
        ]));
        for other in [alias, "west"] {
            assert!(!permitted(&[call("chat", alias), call("sibling", other)]));
        }
        for name in ["sub_agent", "teamAgent", "default::SubAgent"] {
            let mut sibling = call("sibling", "west");
            sibling.function.name = name.into();
            assert!(!permitted(&[call("chat", alias), sibling.clone()]));
            sibling.function.arguments =
                json!({"action":"send_message", "child_session_id":"west", "message":"next"})
                    .to_string();
            assert!(!permitted(&[sibling, call("chat", alias)]));
        }
        assert!(!permitted(&[call("different", alias)]));
        assert!(!permitted(&[call("chat", "west")]));
        let (parent, mut child) = fixture();
        child
            .agent_runtime_state
            .get_or_insert_default()
            .set_permission_mode(bamboo_domain::SessionPermissionMode::Bypass);
        assert!(!compatible_posture(&parent, &child));
    }
}
