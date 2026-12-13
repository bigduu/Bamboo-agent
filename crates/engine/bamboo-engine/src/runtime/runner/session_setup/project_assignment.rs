//! Project Workers are independent Roots. Reconstruct their current assignment
//! only from admitted input identities and the verified Manager of this Project.
use super::{
    AgentLoopConfig, ProjectContextResolver, Session, SessionCallerReference,
    SessionProjectIdentity,
};
use bamboo_agent_core::Message;
use bamboo_orchestration::managed_session::project_worker;

/// Only an admitted peer assignment or a new Human instruction changes the
/// role. Child outcomes and internal messages can also render as User text.
#[derive(serde::Deserialize)]
struct AssignmentInput<'a> {
    id: &'a str,
    target_session_id: &'a str,
    source: bamboo_domain::SessionMessageSource,
    kind: bamboo_domain::SessionMessageKind,
    correlation_id: Option<&'a str>,
}

fn assignment_input(message: &bamboo_agent_core::Message) -> Option<AssignmentInput<'_>> {
    use bamboo_domain::{SessionMessageKind as Kind, SessionMessageSource as Source};
    use serde::Deserialize;

    let envelope = message.metadata.as_ref()?.get("session_message")?;
    let input = AssignmentInput::deserialize(envelope).ok()?;
    if input.id != message.id {
        return None;
    }
    match (&input.source, input.kind) {
        (Source::Session { .. }, Kind::PeerMessage) | (Source::User, Kind::UserInput) => {
            Some(input)
        }
        (Source::Runtime { subsystem }, Kind::RuntimeInstruction)
            if subsystem == "chat" && envelope["body"]["instruction"] == "root_chat_turn_v1" =>
        {
            Some(input)
        }
        _ => None,
    }
}

pub(crate) async fn project_assignment(
    worker: &Session,
    config: &AgentLoopConfig,
    inputs: &[Message],
) -> bool {
    if worker.metadata.get("session.origin.v1").map(String::as_str)
        != Some(project_worker::WORKER_ORIGIN)
    {
        return false;
    }
    let previous = config.capability_observations.project_worker;
    let (Some(resolver), SessionProjectIdentity::Assigned(project)) = (
        config.project_context_resolver.as_ref(),
        ProjectContextResolver::session_project_identity(worker),
    ) else {
        return select_assignment(worker, inputs, None, previous);
    };
    // Resolve exactly one sender, never enumerate peers or trust an ID from
    // an arbitrary message to select the Session to load.
    let caller = resolver
        .worker_manager(&project, worker)
        .await
        .filter(|caller| project_worker::followup_reference(caller, &project, worker).is_ok());
    select_assignment(worker, inputs, caller.as_ref(), previous)
}

fn select_assignment(
    worker: &Session,
    inputs: &[Message],
    manager: Option<&SessionCallerReference>,
    previous: bool,
) -> bool {
    // On activation this is the existing checkpoint, including a Child wait
    // resumption. Later rounds pass only their newly acknowledged messages.
    for input in inputs
        .iter()
        .rev()
        .filter_map(assignment_input)
        .take(bamboo_domain::session::inbox::SESSION_INBOX_ADMITTED_CAPACITY)
    {
        if input.target_session_id != worker.id {
            continue;
        }
        let bamboo_domain::SessionMessageSource::Session { session_id } = input.source else {
            return false; // a Human instruction supersedes the assignment
        };
        let (Some(caller), Some(operation)) = (manager, input.correlation_id) else {
            continue;
        };
        if session_id != caller.session_id
            || !worker
                .session_inbox_admission()
                .is_some_and(|state| state.receipt_for(input.id).is_some())
        {
            continue;
        }
        let first = worker.metadata.get(project_worker::FIRST_INPUT_KEY);
        if first.is_none_or(|id| id == input.id)
            && uuid::Uuid::parse_str(operation)
                .ok()
                .and_then(|op| {
                    bamboo_domain::host_root_first_input_identity(caller, op, worker).ok()
                })
                .is_some_and(|(expected, _)| expected.as_str() == input.id)
        {
            return true;
        }
        let expected = bamboo_domain::HostSessionPeerIdentity::for_running_peer(
            caller,
            &worker.id,
            worker.created_at,
            operation,
        );
        if expected.message_id.as_str() == input.id {
            return true;
        }
    }
    previous
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn recovered_assignment_ignores_other_peers_and_stops_at_human_takeover() {
        let manager = Session::new("manager", "model");
        let caller = SessionCallerReference::from(&manager);
        let operation = uuid::Uuid::new_v4();
        let (_, id) = bamboo_domain::host_session_create_identity(&caller, operation).unwrap();
        let mut worker = Session::new(id, "model");
        let (receipt, _) =
            bamboo_domain::host_root_first_input_identity(&caller, operation, &worker).unwrap();
        worker
            .metadata
            .insert(project_worker::FIRST_INPUT_KEY.into(), receipt.to_string());
        let mut first = Message::user("assignment");
        first.id = receipt.to_string();
        first.metadata = Some(json!({"session_message":{
            "id":first.id, "target_session_id":worker.id, "kind":"peer_message",
            "source":{"type":"session","session_id":manager.id}, "correlation_id":operation
        }}));
        let mut peer = Message::user("unrelated peer");
        peer.metadata = Some(json!({"session_message":{
            "id":peer.id, "target_session_id":worker.id, "kind":"peer_message",
            "source":{"type":"session","session_id":"other"}, "correlation_id":operation
        }}));
        let mut outcome = Message::user("child finished");
        outcome.metadata = Some(json!({"session_message":{
            "id":outcome.id, "target_session_id":worker.id, "kind":"child_outcome",
            "source":{"type":"session","session_id":"child"}
        }}));
        let mut history = vec![first, peer];
        // Tool and model turns do not evict an admitted input.
        history.extend(
            (0..bamboo_domain::session::inbox::SESSION_INBOX_ADMITTED_CAPACITY)
                .map(|_| Message::assistant("progress", None)),
        );
        history.push(outcome);
        assert!(!select_assignment(&worker, &history, Some(&caller), false));
        worker.session_inbox_admission_mut().record(receipt, 1);
        assert!(select_assignment(&worker, &history, Some(&caller), false));
        assert!(!select_assignment(&worker, &history, None, false));
        assert!(select_assignment(
            &worker,
            &history[1..],
            Some(&caller),
            true
        ));
        let mut human = Message::user("new task");
        human.metadata = Some(json!({"session_message":{
            "id":human.id, "target_session_id":worker.id, "kind":"user_input",
            "source":{"type":"user"}
        }}));
        history.insert(1, human);
        assert!(!select_assignment(&worker, &history, Some(&caller), true));
    }
}
