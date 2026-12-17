//! A bounded request-local replay. The durable archive is never rewritten.
use super::{group_rows, CompressionEventKind, CompressionTriggerType, LogicalGroup};
use crate::history_terms::{contains, terms};
use crate::{PreparedContext, TokenCounter};
use bamboo_domain::{
    is_system_resume_message, session::history::is_hidden_from_ui, Message, MessagePart, Role,
    Session,
};

fn visible_text(message: &Message) -> bool {
    !is_system_resume_message(message)
        && !is_hidden_from_ui(message)
        && !message
            .metadata
            .as_ref()
            .is_some_and(|m| m["interrupted"] == true || m.get("runtime_kind").is_some())
        && message.id.chars().count() <= 512
        && message.compression_level == 0
        && message.image_ocr.is_none()
        && match message.content_parts.as_deref() {
            None | Some([]) => true,
            Some([MessagePart::Text { text }]) => text == &message.content,
            _ => false,
        }
}

fn replayable(message: &Message) -> bool {
    visible_text(message)
        && message.tool_calls.iter().flatten().all(|call| {
            let name = bamboo_domain::canonical_tool_name(&call.function.name);
            ![
                "session_history_current",
                "session_history",
                "session_inspector",
                "sessionInspector",
                "recall",
                "archive_context",
                "compact_context",
                "load_skill",
            ]
            .iter()
            .any(|tool| name.eq_ignore_ascii_case(tool))
        })
}

/// Recover at most one complete archived turn into an otherwise intact request.
/// Callers must establish read_slice authority and check the final provider
/// projection. A miss or an invalid source leaves the base request untouched.
pub fn recover_archived_turn(
    session: &Session,
    prepared: &PreparedContext,
    allowance: u32,
    counter: &dyn TokenCounter,
) -> Option<PreparedContext> {
    let plan = plan(session, prepared, allowance)?;
    replay(
        &plan.groups[plan.lexical?],
        session,
        prepared,
        allowance,
        counter,
    )
}

const MAX_SEMANTIC_SOURCES: usize = 12;

struct Plan<'a> {
    groups: Vec<LogicalGroup<'a>>,
    lexical: Option<usize>,
}

fn plan<'a>(session: &'a Session, prepared: &PreparedContext, allowance: u32) -> Option<Plan<'a>> {
    let event = session.compression_events.last()?;
    if allowance == 0
        || prepared.truncation_occurred
        || !prepared.compressed_message_ids.is_empty()
        || event.kind != CompressionEventKind::RetrievalWindow
        || event.trigger_type != CompressionTriggerType::Auto
        || event.rebuilt_from_history
        || event.id.is_empty()
        || event.messages_compressed == 0
    {
        return None;
    }
    let request = session
        .messages
        .iter()
        .rev()
        .find(|m| m.role == Role::User)?;
    if request.compressed || !visible_text(request) || request.content.len() > 16 * 1024 {
        return None;
    }
    // Only fill gaps. Words already present outside the question cannot
    // independently justify reinstating an old, possibly superseded answer.
    let query = request.content.to_lowercase();
    let mut missing = terms(&query);
    missing.retain(|key| !key.is_ascii() || key.len() >= 4);
    if missing.len() < 2 {
        return None;
    }
    let mut active = session
        .messages
        .iter()
        .filter(|m| !m.compressed && m.role != Role::System);
    for row in prepared.messages.iter().filter(|m| m.role != Role::System) {
        let original = active.next()?;
        if row.id != original.id || row.role != original.role {
            return None;
        }
        if row.id != request.id {
            let body = row.content.to_lowercase();
            missing.retain(|key| !contains(&body, key));
            if missing.len() < 2 {
                return None;
            }
        } else if row.content != request.content {
            return None;
        }
    }
    if active.next().is_some() {
        return None;
    }

    // Validate event counts, unique IDs and the whole source tool protocol
    // before using any archived bytes. Only the most recent automatic
    // boundary may supply rows. A turn split across events is ineligible.
    if session.conversation_summary.is_some() {
        // Only a legacy summary may have a gap. All retrieval events must
        // still be complete, and the filter below excludes summary rows.
        if !session.can_retain_summary_for_retrieval() {
            return None;
        }
    } else {
        session.validate_compaction_correlations().ok()?;
        bamboo_domain::validate_message_summary_tool_protocol(session).ok()?;
    }
    let (_, groups, _) = group_rows(session.messages.iter().enumerate());
    // A correction can be much shorter than the rule it supersedes. Select
    // the latest eligible match before checking cost, so an oversized update
    // cannot bring back the older rule.
    let mut eligible = Vec::new();
    for group in groups.into_iter().rev() {
        if !group.protocol_safe
            || group.user_message_id.is_none()
            || !group.messages.iter().all(|row| {
                row.message.compressed_by_event_id.as_deref() == Some(event.id.as_str())
                    && replayable(row.message)
            })
        {
            continue;
        }
        if group.messages.iter().any(|row| {
            if !matches!(row.message.role, Role::User | Role::Tool) {
                return false;
            }
            let text = row.message.content.to_lowercase();
            missing
                .iter()
                .filter(|key| contains(&text, key))
                .nth(1)
                .is_some()
        }) {
            return Some(Plan {
                groups: vec![group],
                lexical: Some(0),
            });
        }
        if eligible.len() < MAX_SEMANTIC_SOURCES {
            eligible.push(group);
        }
    }
    if eligible.is_empty() {
        return None;
    }
    Some(Plan {
        groups: eligible,
        lexical: None,
    })
}

fn replay(
    group: &LogicalGroup<'_>,
    session: &Session,
    prepared: &PreparedContext,
    allowance: u32,
    counter: &dyn TokenCounter,
) -> Option<PreparedContext> {
    let last = group.messages.last()?.session_index;
    let anchor = session.messages[last + 1..]
        .iter()
        .find(|m| !m.compressed && m.role != Role::System)?;
    let position = prepared.messages.iter().position(|m| m.id == anchor.id)?;
    let mut rows = Vec::new();
    let mut tokens = 0u32;
    for indexed in &group.messages {
        let mut message = indexed.message.clone();
        // History recovery never exports hidden reasoning or private metadata.
        message.compressed = false;
        message.compressed_by_event_id = None;
        message.reasoning = None;
        message.reasoning_signature = None;
        message.metadata = None;
        tokens = tokens.checked_add(counter.count_message(&message))?;
        if tokens > allowance.min(512) {
            return None;
        }
        rows.push(message);
    }
    let mut candidate = prepared.clone();
    candidate.messages.splice(position..position, rows);
    candidate.token_usage.window_tokens =
        candidate.token_usage.window_tokens.checked_add(tokens)?;
    candidate.token_usage.total_tokens = candidate.token_usage.total_tokens.checked_add(tokens)?;
    Some(candidate)
}

#[cfg(any(test, feature = "local-minilm"))]
mod semantic;

#[cfg(any(test, feature = "local-minilm"))]
pub use semantic::{SemanticRecovery, Unavailable};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{prepare_hybrid_context, TiktokenTokenCounter, TokenBudget};
    use bamboo_domain::{CompressionEvent, FunctionCall, ToolCall};

    fn fixture() -> (Session, PreparedContext) {
        let mut session = Session::new("recovery", "offline");
        let mut event =
            CompressionEvent::new(4, 1, 75., 32., 0, CompressionTriggerType::Auto, 0., None, 0);
        event.kind = CompressionEventKind::RetrievalWindow;
        session.messages = vec![
            Message::user("Initial request"),
            Message::user("Inspect the record"),
            Message::assistant(
                "Checking",
                Some(vec![ToolCall {
                    id: "r1".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Read".into(),
                        arguments: "{}".into(),
                    },
                }]),
            ),
            Message::tool_result("r1", "部署验收标准要求同步两次"),
            Message::assistant("Done", None),
            Message::user("请复核部署验收标准"),
        ];
        session.messages[2].reasoning = Some("private".into());
        for row in &mut session.messages[1..5] {
            row.compressed = true;
            row.compressed_by_event_id = Some(event.id.clone());
        }
        session.compression_events.push(event);
        let prepared = prepare_hybrid_context(
            &session,
            &TokenBudget::for_model(4096),
            &TiktokenTokenCounter::default(),
        )
        .unwrap();
        (session, prepared)
    }

    #[test]
    fn replay_is_atomic_budgeted_and_request_local() {
        let (session, prepared) = fixture();
        let counter = TiktokenTokenCounter::default();
        let before = serde_json::to_value(&session).unwrap();
        let recovered = recover_archived_turn(&session, &prepared, 512, &counter).unwrap();
        let extra = recovered.token_usage.total_tokens - prepared.token_usage.total_tokens;
        assert_eq!(extra, counter.count_messages(&recovered.messages[1..5]));
        assert_eq!(
            recovered.token_usage.window_tokens,
            prepared.token_usage.window_tokens + extra
        );
        assert!(recover_archived_turn(&session, &prepared, extra - 1, &counter).is_none());
        assert!(recover_archived_turn(&session, &prepared, extra, &counter).is_some());
        assert!(recover_archived_turn(&session, &recovered, 512, &counter).is_none());
        assert!(recovered.messages[2].reasoning.is_none());
        assert_eq!(recovered.messages.len(), session.messages.len());
        for (row, original) in recovered.messages.iter().zip(&session.messages) {
            assert_eq!(
                (&row.id, &row.role, &row.content),
                (&original.id, &original.role, &original.content)
            );
            assert!(!row.compressed && row.compressed_by_event_id.is_none());
        }
        assert_eq!(serde_json::to_value(&session).unwrap(), before);
    }

    #[test]
    fn retrieval_window_replays_only_new_complete_turns_after_an_incomplete_summary() {
        let (mut session, _) = fixture();
        let legacy =
            CompressionEvent::new(2, 1, 75., 32., 5, CompressionTriggerType::Auto, 0., None, 0);
        session.messages[0].compressed = true;
        session.messages[0].compressed_by_event_id = Some(legacy.id.clone());
        session.compression_events.insert(0, legacy);
        session.conversation_summary = Some(bamboo_domain::ConversationSummary::new(
            "prior decision",
            2,
            5,
        ));
        let counter = TiktokenTokenCounter::default();
        let prepared =
            prepare_hybrid_context(&session, &TokenBudget::for_model(4096), &counter).unwrap();
        let recovered = recover_archived_turn(&session, &prepared, 512, &counter).unwrap();
        assert!(recovered
            .messages
            .iter()
            .any(|m| m.id == session.messages[3].id));
        assert!(!recovered
            .messages
            .iter()
            .any(|m| m.id == session.messages[0].id));
        session.compression_events[1].messages_compressed += 1;
        assert!(recover_archived_turn(&session, &prepared, 512, &counter).is_none());
    }

    #[test]
    fn shorter_correction_supersedes_a_more_verbose_match_even_when_it_cannot_fit() {
        let (mut session, prepared) = fixture();
        let counter = TiktokenTokenCounter::default();
        let mut correction = Message::user("部署验收改为同步三次。旧规则作废。");
        correction.compressed = true;
        correction.compressed_by_event_id = Some(session.compression_events[0].id.clone());
        session.compression_events[0].messages_compressed += 1;
        session.messages.insert(5, correction);
        let recovered = recover_archived_turn(&session, &prepared, 512, &counter).unwrap();
        assert_eq!(recovered.messages.len(), prepared.messages.len() + 1);
        assert_eq!(recovered.messages[1].id, session.messages[5].id);
        session.messages[5].content.push_str(&" detail".repeat(600));
        assert!(recover_archived_turn(&session, &prepared, 512, &counter).is_none());
    }

    #[test]
    fn stale_hidden_incomplete_and_nonautomatic_sources_are_rejected() {
        let (session, mut prepared) = fixture();
        let reject = |s: &Session| {
            assert!(
                recover_archived_turn(s, &prepared, 512, &TiktokenTokenCounter::default())
                    .is_none()
            )
        };
        for change in [
            (|s: &mut Session| {
                s.messages[3].metadata = Some(serde_json::json!({"hidden_from_ui":true}))
            }) as fn(&mut Session),
            |s| s.messages[3].tool_call_id = Some("orphan".into()),
            |s| s.messages[2].id = s.messages[3].id.clone(),
            |s| s.messages[1].compressed_by_event_id = Some("unrelated".into()),
            |s| s.compression_events[0].messages_compressed -= 1,
            |s| s.compression_events[0].rebuilt_from_history = true,
            |s| s.compression_events[0].trigger_type = CompressionTriggerType::Manual,
            |s| s.compression_events[0].kind = CompressionEventKind::MessageSummary,
            |s| {
                s.messages[2].tool_calls.as_mut().unwrap()[0].function.name =
                    "session_history_current".into()
            },
            |s| {
                s.messages[1].content_parts = Some(vec![MessagePart::Text {
                    text: "other".into(),
                }])
            },
        ] {
            let mut changed = session.clone();
            change(&mut changed);
            reject(&changed);
        }
        prepared.messages[0].content = "部署验收标准".into();
        assert!(
            recover_archived_turn(&session, &prepared, 512, &TiktokenTokenCounter::default())
                .is_none()
        );
    }
}
