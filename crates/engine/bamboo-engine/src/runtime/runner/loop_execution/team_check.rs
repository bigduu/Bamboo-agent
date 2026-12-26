//! Provisional replies use the existing acceptance buffer. Check only public
//! compact team turns, leaving the normal output-limit recovery path first.
use crate::runtime::config::AgentLoopConfig;
use crate::session_app::child_session::delivery::{self, Delivery, Report, INVALID_REPORT};
use bamboo_agent_core::tools::ToolSchema;
use bamboo_domain::{Role, Session};
use serde_json::{json, Value};

/// One provisional retry. Keep only a Host-generated correction scoped
/// to the same receipt. No part of the rejected draft enters the session.
pub(super) enum Retry {
    Requested,
    Answer(delivery::Recheck),
    Member { receipt: String, correction: String },
}

pub(super) enum TeamCheck {
    NeedRead { repeat: bool },
    Member { report: Report, local: bool },
    Parent(Delivery),
    // Only the immediate response to a successful result query. The frames
    // rode on an existing tool round. No draft has been rejected yet.
    WithQuery(Delivery),
}

impl TeamCheck {
    pub(super) async fn prepare(
        session: &mut Session,
        config: &AgentLoopConfig,
        root: bool,
    ) -> Option<Self> {
        if root {
            let check = Delivery::current(session)?;
            if check.queried(session)
                && config.run_budget.max_total_tokens.is_none()
                && reissue(&check, session, config, "").await.is_some()
            {
                return Delivery::current(session).map(Self::WithQuery);
            }
            return Some(Self::Parent(check));
        }
        // A compact member has just received a task or completed a Read.
        // A range result must never be promoted to a complete activation.
        let last = session.messages.last()?;
        let read = last.role == Role::Tool
            && last.tool_success == Some(true)
            && last
                .metadata
                .as_ref()
                .is_some_and(|m| m["tool_name"] == "Read");
        if (!read && last.role != Role::User)
            || session.metadata.get("assignment_prompt")?.len() > 64 * 1024
            || !matches!(
                session.subagent_type().as_deref(),
                Some("worker" | "explorer" | "reviewer" | "independent-reviewer")
            )
            || config.loop_control.is_some()
            || config.effective_counted_loop().is_some()
            || config.guardian_active()
            || config.goal_loop_active()
            || config.host_gold_run.is_some()
        {
            return None;
        }
        let id = session.parent_session_id.as_deref()?;
        let storage = config.storage.as_ref()?;
        let parent = storage.load_session(id).await.ok()??;
        if read {
            if let Some(report) = Report::prepare(&parent, session) {
                return Some(Self::Member {
                    report,
                    local: delivery::requires_full_read(&parent),
                });
            }
        }
        delivery::assigned_local_read(&parent, session, || async {
            storage.load_session(id).await.ok().flatten()
        })
        .await
        .then_some(Self::NeedRead { repeat: read })
    }

    /// The opening inference, or the first report after a verified full Read.
    /// A preceding range may have required one corrective Read. Neither that
    /// tool request nor a partial receipt is eligible for report recovery.
    pub(super) fn may_resume_read(
        &self,
        session: &Session,
        config: &AgentLoopConfig,
        turn: u32,
    ) -> bool {
        let eligible = match (turn, self) {
            (0, Self::NeedRead { repeat: false }) | (1, Self::Member { local: true, .. }) => true,
            (2, Self::Member { local: true, .. }) => {
                crate::session_app::child_session::result_projection::full_read_follows_range(
                    session,
                )
            }
            _ => false,
        };
        eligible
            && config.compact_read_context
            && config.run_budget.max_total_tokens.is_none()
            && session.kind == bamboo_domain::SessionKind::Child
            && session.parent_session_id.as_deref() == Some(session.root_session_id.as_str())
            && bamboo_tools::tools::exec_command::ExecCommandScope::current()
                .is_none_or(|scope| scope.owns_live_root(&session.root_session_id))
    }

    /// A provider may ignore parallel_tool_calls=false. Recheck the
    /// dispatch only on an unexpected batch in a fresh, admitted follow-up.
    pub(super) async fn redundant_reads(
        &self,
        session: &Session,
        config: &AgentLoopConfig,
        calls: &[bamboo_domain::ToolCall],
    ) -> bool {
        if !matches!(self, Self::NeedRead { repeat: false })
            || !config.compact_read_context
            || calls.len() < 2
            || !session
                .session_inbox_admission()
                .and_then(|a| a.latest_admitted_id())
                .is_some_and(|id| {
                    session
                        .messages
                        .last()
                        .is_some_and(|m| m.role == Role::User && m.id == id.as_str())
                })
        {
            return false;
        }
        let (Some(store), Some(id)) = (config.storage.as_ref(), session.parent_session_id.as_ref())
        else {
            return false;
        };
        let Ok(Some(parent)) = store.load_session(id).await else {
            return false;
        };
        delivery::redundant_update_reads(&parent, session, calls)
    }

    /// One corrective full Read per assignment. A second successful tool
    /// result without proof (e.g. another range or a clipped file) cannot
    /// be repaired by polling, nor by accepting a plausible-looking draft.
    pub(super) fn exhausted(&self, session: &Session) -> bool {
        matches!(self, Self::NeedRead { repeat: true })
            && matches!(session.messages.as_slice(), [.., previous, request, _]
                if previous.role == Role::Tool
                    && previous.tool_success == Some(true)
                    && previous.metadata.as_ref().is_some_and(|m| m["tool_name"] == "Read")
                    && request.role == Role::Assistant)
    }

    pub(super) fn hint(&self, session: &Session, retry: Option<&Retry>) -> String {
        if let (Self::Parent(check) | Self::WithQuery(check), Some(Retry::Answer(recheck))) =
            (self, retry)
        {
            if let Some(hint) = check.correction(recheck) {
                return hint;
            }
        }
        match self {
            Self::NeedRead { repeat: true } => "No complete receipt. Call Read once on the assigned file from the start, with file_path only. Omit limit and offset. Do not answer from fragments.".into(),
            Self::NeedRead { repeat: false } if matches!(retry,Some(Retry::Requested)) =>
                "Use exactly one Read for the current assignment. Use the new file's absolute file_path only. Earlier values are in your previous report. No batch, limit, offset, other files or directory listing.".into(),
            Self::NeedRead { repeat: false } => "Call Read once for the assigned file with file_path only. Use its absolute path. Omit limit, offset, other files and directory listings.".into(),
            Self::Member { report, .. } => match retry {
                Some(Retry::Member { receipt, correction }) if session.messages.last().is_some_and(|m| m.id == *receipt) => {
                    format!("Report rejected. {correction} {}", report.hint())
                }
                _ => report.hint(),
            },
            Self::Parent(check) => check.hint(),
            Self::WithQuery(check) => format!(
                "Your tool query is complete. Copy each distinct code from the Host redeliveries into the private ACK line before the answer. {}", check.hint()
            ),
        }
    }

    pub(super) fn validate(
        &self,
        draft: &str,
        truncated: bool,
        retried: bool,
    ) -> Option<(String, Value)> {
        if truncated {
            return None;
        }
        match self {
            Self::NeedRead { .. } => None,
            Self::Member { report, .. } => {
                let (text, proof) = report.validate(draft, retried)?;
                Some((text, json!({"team_report":proof})))
            }
            Self::Parent(check) | Self::WithQuery(check) => {
                let (text, mut proof) = check.validate(draft)?;
                proof["draft_retried"] = json!(retried);
                Some((text, json!({"team_delivery":proof})))
            }
        }
    }

    pub(super) fn rejection(&self, draft: &str) -> &'static str {
        match self {
            Self::Member { .. } | Self::NeedRead { .. } => INVALID_REPORT,
            Self::Parent(check) | Self::WithQuery(check) if check.recheck(draft).is_some() => {
                "team_delivery: receipts confirmed but final answer failed validation"
            }
            Self::Parent(_) | Self::WithQuery(_) => {
                "team_delivery: missing or invalid result receipts"
            }
        }
    }

    pub(super) async fn retry(
        &self,
        session: &mut Session,
        config: &AgentLoopConfig,
        draft: &str,
        retry: &mut Option<Retry>,
        parent_can_extend: bool,
    ) -> Option<()> {
        if retry.is_some() || config.run_budget.max_total_tokens.is_some() {
            return None;
        }
        match self {
            Self::Member { report, .. } => {
                *retry = Some(Retry::Member {
                    receipt: session.messages.last()?.id.clone(),
                    correction: report.correction(draft),
                });
                return Some(());
            }
            Self::NeedRead { .. } => {}
            Self::Parent(_) | Self::WithQuery(_) if !parent_can_extend => return None,
            Self::Parent(check) | Self::WithQuery(check) => {
                if let Some(recheck) = check.recheck(draft) {
                    *retry = Some(Retry::Answer(recheck));
                    return Some(());
                }
                // A query already carried the complete frames.
                if matches!(self, Self::Parent(_)) {
                    reissue(check, session, config, draft).await?;
                }
            }
        }
        *retry = Some(Retry::Requested);
        Some(())
    }
}

/// Shrink only the provider-facing catalog for this turn. Honor disabled
/// tools, explicit skill selections, and the executor's original schemas.
/// Return true only for the built-in dispatch definition. This lets the
/// prompt host omit automatic suggestions after all eligibility checks.
pub(super) fn narrow_catalog(
    session: &Session,
    config: &mut AgentLoopConfig,
    check: Option<&TeamCheck>,
    dispatch: bool,
    schemas: &mut Vec<ToolSchema>,
) -> bool {
    config.compact_read_context = false;
    let name = match check {
        Some(TeamCheck::NeedRead { .. } | TeamCheck::Member { local: true, .. }) => "Read",
        _ if dispatch && delivery::dispatch_only(session) => "SubAgent",
        _ => return false,
    };
    if config.capability_observations.project_worker
        || config.ticket_worker_plan.is_some()
        || config
            .selected_skill_ids
            .as_ref()
            .is_some_and(|ids| !ids.is_empty())
        || session.metadata.contains_key("selected_skill_ids")
        || session
            .metadata
            .contains_key(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
        || super::super::round_lifecycle::required_tool_for_session(session).is_some()
        || !session.allows_model_tool_execution(name)
        || !schemas.iter().any(|s| s.function.name == name)
    {
        return false;
    }
    schemas.retain(|s| s.function.name == name);
    // round_schemas recomputes this flag from scratch on the next round.
    config.native_exec_guidance = false;
    config.compact_read_context = schemas.len() == 1;
    name == "SubAgent"
        && config.compact_read_context
        && crate::session_app::child_session::dispatch_schema::compact_read(&mut schemas[0])
}

async fn reissue(
    check: &Delivery,
    session: &mut Session,
    config: &AgentLoopConfig,
    draft: &str,
) -> Option<()> {
    let saved = config
        .storage
        .as_ref()?
        .load_session(&session.id)
        .await
        .ok()??;
    if saved.id != session.id || saved.created_at != session.created_at {
        return None;
    }
    let messages = check.replay(&saved, draft)?;
    for m in messages {
        session.add_message(m);
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::FunctionSchema;

    fn schema(name: &str) -> ToolSchema {
        ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: name.into(),
                description: "custom, preserved".into(),
                parameters: json!({"type":"object","required":["file_path"]}),
            },
        }
    }

    #[test]
    fn scoped_catalog_never_adds_a_tool_or_edits_its_rules() {
        let child = Session::new_child("member", "parent", "model", "Member");
        let check = TeamCheck::NeedRead { repeat: false };
        let mut config = AgentLoopConfig {
            native_exec_guidance: true,
            ..AgentLoopConfig::default()
        };
        let mut available = vec![schema("Task"), schema("Read"), schema("Write")];
        let original = serde_json::to_value(&available[1]).unwrap();
        narrow_catalog(&child, &mut config, Some(&check), false, &mut available);
        assert!(!config.native_exec_guidance);
        assert!(config.compact_read_context);
        assert_eq!(available.len(), 1);
        assert_eq!(serde_json::to_value(&available[0]).unwrap(), original);

        let mut missing = vec![schema("Task")];
        config.native_exec_guidance = true;
        narrow_catalog(&child, &mut config, Some(&check), false, &mut missing);
        assert!(config.native_exec_guidance);
        assert!(!config.compact_read_context);
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].function.name, "Task");
        assert!(check.validate("unverified", false, false).is_none());
    }

    #[tokio::test]
    async fn private_replacement_is_scoped_to_a_direct_members_first_read() {
        use bamboo_tools::tools::exec_command::ExecCommandScope;
        use std::sync::Arc;
        let child = Session::new_child("member", "parent", "model", "Member");
        let nested = Session::new_child_of("other", &child, "model", "Nested");
        let initial = TeamCheck::NeedRead { repeat: false };
        let corrective = TeamCheck::NeedRead { repeat: true };
        let mut config = AgentLoopConfig::default();
        assert!(!initial.may_resume_read(&child, &config, 0));
        narrow_catalog(
            &child,
            &mut config,
            Some(&initial),
            false,
            &mut vec![schema("Read")],
        );
        assert!(initial.may_resume_read(&child, &config, 0));
        assert!(!initial.may_resume_read(&child, &config, 1));
        assert!(!initial.may_resume_read(&nested, &config, 0));
        assert!(!corrective.may_resume_read(&child, &config, 0));
        assert!(!corrective.may_resume_read(&child, &config, 1));
        for (owner, allowed) in [("parent", true), ("member", false), ("another", false)] {
            let scope = Arc::new(ExecCommandScope::headless(owner));
            assert_eq!(
                scope
                    .scope(async { initial.may_resume_read(&child, &config, 0) })
                    .await,
                allowed
            );
        }
        config.run_budget.max_total_tokens = Some(50_000);
        assert!(!initial.may_resume_read(&child, &config, 0));
    }

    #[test]
    fn report_replacement_needs_the_first_complete_read_of_a_live_direct_member() {
        use bamboo_domain::{FunctionCall, Message, ToolCall};
        let call = |id: &str, name: &str, args: Value| {
            Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: id.into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: name.into(),
                        arguments: args.to_string(),
                    },
                }]),
            )
        };
        let mut parent = Session::new("parent", "model");
        parent.add_message(Message::user(
            "Use two agents in parallel via SubAgent, use only Read on local files, then wait. Do not read files yourself. Reply in one line DATA=<filename>.log:<result> with one integer.",
        ));
        let task = "Total the values in a.log";
        parent.add_message(call("dispatch", "SubAgent", json!({"message":task})));
        let mut child = Session::new_child_of("member", &parent, "model", "Member");
        child.set_subagent_type("worker");
        child.parent_created_at = Some(parent.created_at);
        child.advance_child_launch_generation().unwrap();
        child.set_host_run_id("launch");
        child
            .metadata
            .insert("assignment_prompt".into(), task.into());
        let mut started = Message::tool_result(
            "dispatch",
            json!({"actor_id":"member","observed_status":"running_in_background"}).to_string(),
        );
        started.metadata = Some(json!({"tool_name":"SubAgent"}));
        parent.add_message(started);
        child.add_message(Message::user(task));
        child.add_message(call("read", "Read", json!({"file_path":"/work/a.log"})));
        let mut receipt = Message::tool_result("read", "3");
        receipt.metadata =
            Some(json!({"tool_name":"Read","success":true,"direct_read_activation":"launch"}));
        child.add_message(receipt);
        let report = Report::prepare(&parent, &child).unwrap();
        let check = TeamCheck::Member {
            report,
            local: delivery::requires_full_read(&parent),
        };
        let mut config = AgentLoopConfig::default();
        narrow_catalog(
            &child,
            &mut config,
            Some(&check),
            false,
            &mut vec![schema("Read")],
        );
        for round in [0, 1, 2, 3] {
            assert_eq!(check.may_resume_read(&child, &config, round), round == 1);
        }
        let other = TeamCheck::Member {
            report: Report::prepare(&parent, &child).unwrap(),
            local: false,
        };
        assert!(!other.may_resume_read(&child, &config, 1));
        for (prior, expected) in [
            (json!({"file_path":"/work/a.log","limit":1}), true),
            (json!({"file_path":"/work/a.log","offset":3}), true),
            (json!({"file_path":"/work/b.log","limit":1}), false),
            (json!({"file_path":"/work/a.log"}), false),
        ] {
            let mut repaired = child.clone();
            let start = repaired.messages.len() - 2;
            let mut partial = Message::tool_result("range", "1");
            partial.metadata = Some(json!({"tool_name":"Read","success":true}));
            repaired
                .messages
                .insert(start, call("range", "Read", prior));
            repaired.messages.insert(start + 1, partial);
            let check = TeamCheck::Member {
                report: Report::prepare(&parent, &repaired).unwrap(),
                local: true,
            };
            assert_eq!(check.may_resume_read(&repaired, &config, 2), expected);
            assert!(!check.may_resume_read(&repaired, &config, 3));
            repaired.messages[start + 1].tool_success = Some(false);
            assert!(!check.may_resume_read(&repaired, &config, 2));
        }
        config.run_budget.max_total_tokens = Some(5_000);
        assert!(!check.may_resume_read(&child, &config, 1));
        child.set_host_run_id("later");
        assert!(Report::prepare(&parent, &child).is_none());
    }

    #[tokio::test]
    async fn retry_is_single_use_and_respects_an_explicit_token_budget() {
        let mut child = Session::new_child("member", "parent", "model", "Member");
        let check = TeamCheck::NeedRead { repeat: false };
        let mut config = AgentLoopConfig::default();
        let mut retry = None;
        config.run_budget.max_total_tokens = Some(1000);
        assert!(check
            .retry(&mut child, &config, "", &mut retry, true)
            .await
            .is_none());
        assert!(retry.is_none());
        config.run_budget.max_total_tokens = None;
        assert!(check
            .retry(&mut child, &config, "", &mut retry, true)
            .await
            .is_some());
        assert!(check
            .retry(&mut child, &config, "", &mut retry, true)
            .await
            .is_none());
    }

    #[test]
    fn only_one_repair_read_belongs_to_this_assignment() {
        use bamboo_domain::Message;
        let mut child = Session::new_child("member", "parent", "model", "Member");
        let mut receipt = Message::tool_result("call", "fragment");
        receipt.metadata = Some(json!({"tool_name":"Read", "success":true}));
        let check = TeamCheck::NeedRead { repeat: true };
        child.add_message(Message::user("first task"));
        child.add_message(Message::assistant("", None));
        child.add_message(receipt.clone());
        assert!(!check.exhausted(&child));
        let mut repeated = child.clone();
        repeated.add_message(Message::assistant("", None));
        repeated.add_message(receipt.clone());
        assert!(check.exhausted(&repeated));
        child.add_message(Message::user("new task"));
        child.add_message(Message::assistant("", None));
        child.add_message(receipt);
        assert!(!check.exhausted(&child));
    }

    #[test]
    fn only_the_unmodified_dispatch_can_skip_automatic_suggestions() {
        use crate::session_app::child_session::dispatch_schema;
        let mut parent = Session::new("parent", "model");
        parent.add_message(bamboo_domain::Message::user(
            "Use two agents in parallel via SubAgent, use only Read on local files, then wait. Do not read files yourself. Reply in one line DATA=<filename>.log:<result> with one integer.",
        ));
        let mut config = AgentLoopConfig::default();
        let mut tool = schema("SubAgent");
        tool.function.description = dispatch_schema::description().into();
        tool.function.parameters = dispatch_schema::parameters();
        let mut custom = vec![schema("SubAgent")];
        let custom_text = custom[0].function.description.clone();
        assert!(!narrow_catalog(
            &parent,
            &mut config,
            None,
            true,
            &mut custom
        ));
        assert_eq!(custom[0].function.description, custom_text);
        let mut actual = vec![tool.clone()];
        assert!(!narrow_catalog(
            &parent,
            &mut config,
            None,
            false,
            &mut actual
        ));
        assert!(narrow_catalog(
            &parent,
            &mut config,
            None,
            true,
            &mut actual
        ));
        assert!(actual[0].function.description.len() < tool.function.description.len());
        let mut selected = vec![tool.clone()];
        config.selected_skill_ids = Some(vec!["required".into()]);
        assert!(!narrow_catalog(
            &parent,
            &mut config,
            None,
            true,
            &mut selected
        ));
        assert_eq!(selected[0].function.description, tool.function.description);
        config.selected_skill_ids = None;
        parent.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.into(),
            "workflow".into(),
        );
        assert!(!narrow_catalog(
            &parent,
            &mut config,
            None,
            true,
            &mut selected
        ));
        assert_eq!(selected[0].function.description, tool.function.description);
    }

    #[test]
    fn separate_task_or_active_skill_recovers_ordinary_catalog() {
        let mut parent = Session::new("parent", "model");
        parent.add_message(bamboo_domain::Message::user(
            "Use two agents in parallel via SubAgent, use only Read on local files, then wait. Do not read files yourself. Reply in one line DATA=<filename>.log:<result> with one integer.",
        ));
        let mut config = AgentLoopConfig::default();
        let mut surface = |s: &Session| {
            let mut available = vec![schema("Read"), schema("SubAgent")];
            narrow_catalog(s, &mut config, None, true, &mut available);
            available
                .into_iter()
                .map(|s| s.function.name)
                .collect::<Vec<_>>()
        };
        assert_eq!(surface(&parent), ["SubAgent"]);
        let mut selected = parent.clone();
        selected
            .metadata
            .insert("selected_skill_ids".into(), "explicit".into());
        assert_eq!(surface(&selected), ["Read", "SubAgent"]);
        parent.add_message(bamboo_domain::Message::user("Read another file yourself"));
        assert_eq!(surface(&parent), ["Read", "SubAgent"]);
    }
}
