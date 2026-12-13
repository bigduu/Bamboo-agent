use super::*;
use crate::app_state::ticket_application::project_manager::{
    ManagerRequest, SupervisorProjectRequest,
};

const MANAGE: &str = "project_manager_work";
const CONTACT: &str = "work_project_manager";

pub(super) fn overlay(
    mut tools: Arc<dyn ToolExecutor>,
    app: &Arc<TicketApplication>,
) -> Arc<dyn ToolExecutor> {
    for name in [MANAGE, CONTACT] {
        tools = Arc::new(crate::tools::OverlayToolExecutor::new(
            tools,
            Arc::new(ProjectWorkTool {
                app: Arc::downgrade(app),
                name,
            }),
        ));
    }
    tools
}

struct ProjectWorkTool {
    app: Weak<TicketApplication>,
    name: &'static str,
}

impl ProjectWorkTool {
    async fn call(&self, args: Value, ctx: &ToolCtx) -> Result<Value> {
        let caller = ctx
            .session_id()
            .and_then(|id| ctx.executing_caller_for(id))
            .ok_or_else(|| Error::ScopeDenied("Verified Project Session required".into()))?;
        let app = self
            .app
            .upgrade()
            .ok_or_else(|| Error::AuthorityUnavailable("Ticket Host unavailable".into()))?;
        // Serde can decode a tagged enum from a positional sequence. The
        // permission gate selects the operation only by its named action.
        if args.get("action").and_then(Value::as_str).is_none() {
            return Err(Error::InvalidTransition(
                "Expected an object with a named action".into(),
            ));
        }
        if ctx.plan_read_only
            && matches!(
                args["action"].as_str(),
                Some(
                    "start" | "send" | "prepare_worktree" | "create_session" | "followup_sessions"
                )
            )
        {
            return Err(Error::ScopeDenied("Plan mode is read-only".into()));
        }
        if self.name == CONTACT {
            app.supervisor_project_manager(caller, decode::<SupervisorProjectRequest>(args)?)
                .await
        } else {
            app.project_manager_work(caller, decode::<ManagerRequest>(args)?)
                .await
        }
    }
}

#[async_trait]
impl Tool for ProjectWorkTool {
    fn name(&self) -> &str {
        self.name
    }

    fn execution_contract(&self) -> Option<&'static str> {
        (self.name == MANAGE)
            .then_some(bamboo_tools::scoped_session_send_permission::PROJECT_WORKER_SEND_CONTRACT)
    }

    fn description(&self) -> &str {
        if self.name == CONTACT {
            "Supervisor only. Find Projects by name or ID, or continue a list with next_offset. Inspect a Project's Work or send a durable instruction to its Project Manager. To link unexecuted top-level Work, use prepare_worktree with project_id, work_id, repo and worktree. This binds the existing isolated checkout under the configured root to the Project. Use the returned workspace for work_dispatch."
        } else {
            "Project Manager only. List or inspect this Project's Work and Sections. Pass board.next_cursor for the next Work page. Use list_sessions to find existing Project chats, including completed chats without Work. Use inspect_sessions for progress and the latest visible message across selected chats, or read_session for saved visible dialogue. Reuse existing independent Workers with followup_sessions. Copy each session_id and followup_ref into session_id and target_ref. Include expected_run_id from running_run_id for a live correction. Retry uncertainty with identical instructions and UUIDs. Check each outcome separately. When asked to start an independent Session, call create_session with operation_id and the first instruction in message; no Ticket or Work ID is needed. Reuse the complete call on uncertain outcomes. A Worker runs in the new Session; dispatching a tracked Ticket is a separate start action. Check sessions separately when asked about chats or past activity. Use list_worktrees to find eligible isolated Git checkouts. Start Work only on explicit user instruction with a matching Section and the selected worktree path."
        }
    }

    fn parameters_schema(&self) -> Value {
        let cursor = json!({"anyOf":[{"type":"null"},schema::object(json!({
            "commit":{"type":"string","minLength":1},
            "query_hash":{"type":"string","minLength":1},
            "offset":{"type":"integer","minimum":0}
        }), &["commit","query_hash","offset"])]});
        if self.name == CONTACT {
            json!({
                "type": "object", "additionalProperties": false,
                "properties": {
                    "action": {"type":"string","enum":["projects","inspect","send","prepare_worktree"]},
                    "query": {"type":["string","null"],"description":"Filter active Projects by name or ID"},
                    "offset": {"type":["integer","null"],"minimum":0,"description":"Pass next_offset to continue the same Project search"},
                    "cursor":cursor,
                    "fixed_commit":{"type":["string","null"],"description":"Optional fixed Work board snapshot for inspect"},
                    "project_id": {"type":"string","description":"Exact Project ID for inspect, send or prepare_worktree"},
                    "work_id":{"type":"string","description":"Unexecuted top-level Work for prepare_worktree"},
                    "repo":{"type":"string","description":"Canonical source repository in this Project for prepare_worktree"},
                    "worktree":{"type":"string","description":"Canonical path of an existing linked Git checkout for prepare_worktree"},
                    "message": {"type":"string","description":"Instruction for send"},
                    "operation_id": {"type":"string","format":"uuid","description":"Required for send; reuse on retries"}
                },
                "required":["action"]
            })
        } else {
            json!({
                "type": "object", "additionalProperties": false,
                "properties": {
                    "action":{"type":"string","enum":["list","inspect","list_worktrees","list_sessions","inspect_sessions","read_session","create_session","followup_sessions","start"]},
                    "cursor":cursor,
                    "fixed_commit":{"type":["string","null"],"description":"Optional fixed board snapshot for list"},
                    "query":{"type":["string","null"],"maxLength":128,"description":"Filter list_sessions by title or session ID"},
                    "session_cursor":{"anyOf":[{"type":"null"},schema::object(json!({
                        "updated_at":{"type":"string","format":"date-time"},
                        "session_id":{"type":"string","minLength":1}
                    }), &["updated_at","session_id"])],"description":"Pass next_session_cursor to continue list_sessions with the same query"},
                    "limit":{"type":["integer","null"],"minimum":1,"maximum":20,"description":"Maximum entries for list_worktrees, list_sessions or read_session"},
                    "session_ids":{"type":"array","minItems":1,"maxItems":bamboo_orchestration::managed_session::project_worker::MAX_FOLLOWUPS,"items":{"type":"string","minLength":1},"description":"For inspect_sessions, return observations in this order"},
                    "session_id":{"type":"string","minLength":1,"description":"Exact Project session ID from list_sessions for read_session"},
                    "offset":{"type":["integer","null"],"minimum":0,"maximum":50000,"description":"For list_worktrees, pass next_offset. For read_session, skip this many visible messages from the end"},
                    "work_id":{"type":"string","description":"Exact Work ID for inspect or start"},
                    "section_id":{"type":["string","null"],"description":"Existing Section ID for start, required when this Project has sections"},
                    "worktree":{"type":["string","null"],"description":"Exact path from list_worktrees for start. May be omitted when the Project has one eligible worktree"},
                    "instructions":{
                        "type":"array","minItems":1,"maxItems":bamboo_orchestration::managed_session::project_worker::MAX_FOLLOWUPS,
                        "description":"For followup_sessions only. One instruction per distinct Worker. Omit expected_run_id to continue its conversation. A run-bound correction cannot start a successor.",
                        "items":schema::object(json!({
                            "session_id":{"type":"string","minLength":1},
                            "target_ref":{"type":"string","description":"Copy followup_ref from list_sessions or read_session"},
                            "operation_id":{"type":"string","format":"uuid","description":"Stable UUID for this instruction to this Worker"},
                            "message":{"type":"string","minLength":1,"maxLength":bamboo_domain::MAX_SESSION_PEER_MESSAGE_BYTES},
                            "expected_run_id":{"type":["string","null"],"description":"For a live correction, copy running_run_id"}
                        }), &["session_id","target_ref","operation_id","message"])
                    },
                    "title":{"type":"string","maxLength":256,"description":"Optional title for create_session"},
                    "message":{"type":"string","maxLength":16384,"description":"First instruction for create_session. No Ticket is created"},
                    "operation_id":{"type":"string","format":"uuid","description":"Required for create_session and start; reuse after an uncertain result"}
                },
                "required":["action"]
            })
        }
    }

    fn classify(&self, args: &Value) -> ToolClass {
        if matches!(
            args["action"].as_str(),
            Some(
                "projects"
                    | "list"
                    | "inspect"
                    | "list_worktrees"
                    | "list_sessions"
                    | "inspect_sessions"
                    | "read_session"
            )
        ) {
            ToolClass::READONLY_PARALLEL
        } else {
            ToolClass::MUTATING_SERIAL
        }
    }

    async fn invoke(
        &self,
        args: Value,
        ctx: ToolCtx,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        let (success, result) = match self.call(args, &ctx).await {
            Ok(result) => (result["success"].as_bool().unwrap_or(true), result),
            Err(error) => (
                false,
                json!({"error":error.to_string(), "status_code":error.status_code()}),
            ),
        };
        Ok(ToolOutcome::Completed(ToolResult::text(
            success,
            result.to_string(),
        )))
    }
}
