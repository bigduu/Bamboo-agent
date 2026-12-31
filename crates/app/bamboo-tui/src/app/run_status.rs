//! Run generations, sticky terminal phases and live tool, plan and budget state.
use super::*;

/// Durable execution phase for one session view. Terminal phases are sticky:
/// replayed or out-of-order progress cannot turn a completed/failed run back
/// into running. Only a distinct `ExecutionStarted` run id or an explicit
/// local send begins a successor generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum RunPhase {
    #[default]
    Idle,
    Starting,
    Running,
    WaitingForInput,
    WaitingForPermission,
    Stopping,
    Completed,
    Cancelled,
    Failed,
    BudgetExceeded,
}

impl RunPhase {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::WaitingForInput => "waiting for input",
            Self::WaitingForPermission => "waiting for permission",
            Self::Stopping => "stopping",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::BudgetExceeded => "budget exceeded",
        }
    }

    pub(crate) fn glyph(self) -> &'static str {
        match self {
            Self::Idle => "·",
            Self::Starting => "…",
            Self::Running => "▶",
            Self::WaitingForInput => "?",
            Self::WaitingForPermission => "!",
            Self::Stopping => "■",
            Self::Completed => "✓",
            Self::Cancelled => "■",
            Self::Failed => "✗",
            Self::BudgetExceeded => "!",
        }
    }

    pub(crate) fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Cancelled | Self::Failed | Self::BudgetExceeded
        )
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ConnectionStatus {
    #[default]
    Unknown,
    Connecting,
    Online,
    Reconnecting,
    Offline,
}

impl ConnectionStatus {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Connecting => "connecting",
            Self::Online => "online",
            Self::Reconnecting => "reconnecting",
            Self::Offline => "offline",
        }
    }

    pub(crate) fn glyph(self) -> &'static str {
        match self {
            Self::Unknown => "○",
            Self::Connecting => "…",
            Self::Online => "●",
            Self::Reconnecting => "↻",
            Self::Offline => "○",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolRunPhase {
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl ToolRunPhase {
    pub(super) fn from_lifecycle(phase: &str, error: bool) -> Self {
        if error {
            return Self::Failed;
        }
        match phase.to_ascii_lowercase().as_str() {
            "complete" | "completed" | "finish" | "finished" | "success" => Self::Completed,
            "error" | "failed" | "failure" => Self::Failed,
            "cancelled" | "canceled" | "stopped" => Self::Cancelled,
            _ => Self::Running,
        }
    }

    fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunToolStatus {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) phase: ToolRunPhase,
    pub(crate) elapsed_ms: Option<u64>,
    pub(crate) is_mutating: bool,
    pub(crate) auto_approved: bool,
    pub(crate) summary: Option<String>,
    pub(crate) error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompressionRunStatus {
    pub(crate) phase: String,
    pub(crate) status: String,
    pub(crate) active: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PlanRunStatus {
    pub(crate) active: bool,
    pub(crate) reason: Option<String>,
    pub(crate) file_path: Option<String>,
    pub(crate) status: Option<PlanModeStatus>,
    pub(crate) entered_at: Option<String>,
    pub(crate) pre_permission_mode: Option<String>,
    pub(crate) content_summary: Option<String>,
    pub(crate) plan: Option<String>,
    pub(crate) last_outcome: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BudgetRunStatus {
    pub(crate) kind: String,
    pub(crate) limit: u64,
    pub(crate) actual: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubAgentRunPhase {
    Running,
    Suspended,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SubAgentRunStatus {
    pub(super) id: String,
    phase: SubAgentRunPhase,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SubAgentCounts {
    pub(crate) running: usize,
    pub(crate) suspended: usize,
    pub(crate) completed: usize,
    pub(crate) failed: usize,
}

impl SubAgentCounts {
    pub(crate) fn total(&self) -> usize {
        self.running + self.suspended + self.completed + self.failed
    }
}

pub(super) const MAX_RUN_TOOLS: usize = 32;
pub(super) const MAX_RUN_SUBAGENTS: usize = 64;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RunStatusState {
    pub(crate) generation: u64,
    pub(crate) run_id: Option<String>,
    pub(crate) phase: RunPhase,
    pub(crate) started_at: Option<String>,
    pub(crate) terminal_reason: Option<String>,
    pub(crate) connection: ConnectionStatus,
    pub(crate) tools: VecDeque<RunToolStatus>,
    pub(crate) compression: Option<CompressionRunStatus>,
    pub(crate) plan: PlanRunStatus,
    /// Increments for every live plan lifecycle event observed by this exact
    /// session view, guarding it from late HTTP refresh responses.
    pub(crate) plan_revision: u64,
    pub(crate) budget: Option<BudgetRunStatus>,
    pub(super) sub_agents: VecDeque<SubAgentRunStatus>,
    /// Recently observed server run ids for this session. A delayed
    /// `ExecutionStarted` from an older generation must not reopen it after a
    /// successor has become current or terminal.
    seen_run_ids: VecDeque<String>,
}

impl RunStatusState {
    pub(crate) fn has_typed_run(&self) -> bool {
        self.generation > 0 || self.phase != RunPhase::Idle || self.run_id.is_some()
    }

    fn reset_for_successor(&mut self, phase: RunPhase) {
        let plan = self.plan.clone();
        let connection = self.connection;
        self.generation = self.generation.wrapping_add(1).max(1);
        self.run_id = None;
        self.phase = phase;
        self.started_at = None;
        self.terminal_reason = None;
        self.connection = connection;
        self.tools.clear();
        self.compression = None;
        self.plan = plan;
        self.budget = None;
        self.sub_agents.clear();
    }

    pub(super) fn begin_local(&mut self) {
        self.reset_for_successor(RunPhase::Starting);
    }

    pub(super) fn resume_after_answer(&mut self) {
        self.reset_for_successor(RunPhase::Running);
    }

    /// Returns true only when this event establishes a new current run id.
    /// Duplicate and recently superseded ids are rejected, keeping both the
    /// reducer state and Activity history replay-idempotent.
    pub(super) fn begin_server(&mut self, run_id: String, started_at: String) -> bool {
        if self.run_id.as_deref() == Some(run_id.as_str()) {
            return false;
        }

        if self.seen_run_ids.iter().any(|seen| seen == &run_id) {
            return false;
        }

        if self.run_id.is_none()
            && matches!(
                self.phase,
                RunPhase::Starting
                    | RunPhase::Running
                    | RunPhase::WaitingForInput
                    | RunPhase::WaitingForPermission
                    | RunPhase::Stopping
            )
        {
            self.run_id = Some(run_id);
            self.remember_run_id();
            self.started_at = Some(started_at);
            if !matches!(
                self.phase,
                RunPhase::WaitingForInput | RunPhase::WaitingForPermission | RunPhase::Stopping
            ) {
                self.phase = RunPhase::Running;
            }
            return true;
        }

        self.reset_for_successor(RunPhase::Running);
        self.run_id = Some(run_id);
        self.remember_run_id();
        self.started_at = Some(started_at);
        true
    }

    fn remember_run_id(&mut self) {
        const MAX_SEEN_RUN_IDS: usize = 16;
        let Some(run_id) = self.run_id.clone() else {
            return;
        };
        self.seen_run_ids.push_back(run_id);
        if self.seen_run_ids.len() > MAX_SEEN_RUN_IDS {
            self.seen_run_ids.pop_front();
        }
    }

    pub(super) fn mark_running(&mut self) {
        if self.phase.is_terminal() {
            return;
        }
        if self.phase == RunPhase::Idle {
            self.generation = self.generation.wrapping_add(1).max(1);
        }
        if !matches!(
            self.phase,
            RunPhase::WaitingForInput | RunPhase::WaitingForPermission | RunPhase::Stopping
        ) {
            self.phase = RunPhase::Running;
        }
    }

    pub(super) fn resolve_wait(&mut self) {
        if matches!(
            self.phase,
            RunPhase::WaitingForInput | RunPhase::WaitingForPermission
        ) {
            self.phase = RunPhase::Running;
        }
    }

    pub(super) fn wait_for(&mut self, phase: RunPhase) {
        if !self.phase.is_terminal() {
            self.phase = phase;
        }
    }

    pub(super) fn mark_stopping(&mut self) {
        if !self.phase.is_terminal() {
            self.phase = RunPhase::Stopping;
        }
    }

    pub(super) fn finish(&mut self, phase: RunPhase, reason: impl Into<String>) {
        debug_assert!(phase.is_terminal());
        let reason = reason.into();
        if self.phase.is_terminal() {
            return;
        }
        self.phase = phase;
        self.terminal_reason = Some(reason);
        for tool in &mut self.tools {
            if !tool.phase.is_terminal() {
                tool.phase = if matches!(self.phase, RunPhase::Failed) {
                    ToolRunPhase::Failed
                } else {
                    ToolRunPhase::Cancelled
                };
            }
        }
        if let Some(compression) = self.compression.as_mut() {
            compression.active = false;
        }
    }

    pub(super) fn restore_summary(
        &mut self,
        is_running: bool,
        has_pending_question: bool,
        last_run_status: Option<&str>,
    ) {
        if has_pending_question {
            if self.phase.is_terminal() || self.phase == RunPhase::Idle {
                self.reset_for_successor(RunPhase::WaitingForInput);
            } else {
                self.phase = RunPhase::WaitingForInput;
            }
            return;
        }
        if is_running {
            if self.phase.is_terminal() || self.phase == RunPhase::Idle {
                self.reset_for_successor(RunPhase::Running);
            } else {
                self.phase = RunPhase::Running;
            }
            return;
        }
        let Some(status) = last_run_status else {
            if !self.phase.is_terminal() {
                self.phase = RunPhase::Idle;
            }
            return;
        };
        let normalized = status.to_ascii_lowercase();
        let phase = if normalized.contains("budget") {
            RunPhase::BudgetExceeded
        } else if normalized.contains("error") || normalized.contains("fail") {
            RunPhase::Failed
        } else if normalized.contains("cancel") || normalized.contains("stop") {
            RunPhase::Cancelled
        } else if normalized.contains("wait") || normalized.contains("pause") {
            RunPhase::WaitingForInput
        } else {
            RunPhase::Completed
        };
        if phase.is_terminal() {
            if self.phase == RunPhase::BudgetExceeded
                && matches!(phase, RunPhase::Completed | RunPhase::Cancelled)
            {
                return;
            }
            if self.phase.is_terminal() && self.phase != phase {
                self.reset_for_successor(RunPhase::Idle);
            }
            self.finish(phase, status);
        } else if !self.phase.is_terminal() {
            self.phase = phase;
            self.terminal_reason = Some(status.to_string());
        }
    }

    pub(super) fn tool_started(&mut self, id: String, name: String) {
        if self.phase.is_terminal() {
            return;
        }
        self.mark_running();
        if let Some(tool) = self.tools.iter_mut().find(|tool| tool.id == id) {
            if !tool.phase.is_terminal() {
                tool.name = name;
                tool.phase = ToolRunPhase::Running;
            }
            return;
        }
        if self.tools.len() >= MAX_RUN_TOOLS {
            self.tools.pop_front();
        }
        self.tools.push_back(RunToolStatus {
            id,
            name,
            phase: ToolRunPhase::Running,
            elapsed_ms: None,
            is_mutating: false,
            auto_approved: false,
            summary: None,
            error: None,
        });
    }

    fn tool_for_update(&mut self, id: &str, name: &str) -> Option<&mut RunToolStatus> {
        let tool = match self.tools.iter().position(|tool| tool.id == id) {
            Some(index) => self.tools.get_mut(index),
            None if self.phase.is_terminal() => return None,
            None => {
                self.tool_started(id.to_owned(), name.to_owned());
                self.tools.back_mut()
            }
        };
        tool.filter(|tool| !tool.phase.is_terminal())
    }

    pub(super) fn tool_finished(
        &mut self,
        id: String,
        succeeded: bool,
        detail: Option<String>,
    ) -> bool {
        let Some(tool) = self.tool_for_update(&id, "unknown") else {
            return false;
        };
        if succeeded {
            tool.phase = ToolRunPhase::Completed;
            tool.summary = detail;
        } else {
            tool.phase = ToolRunPhase::Failed;
            tool.error = detail;
        }
        true
    }

    pub(super) fn tool_lifecycle(&mut self, update: &RunToolStatus) -> bool {
        if self.phase.is_terminal() && !update.phase.is_terminal() {
            return false;
        }
        let Some(tool) = self.tool_for_update(&update.id, &update.name) else {
            return false;
        };
        tool.name.clone_from(&update.name);
        tool.phase = update.phase;
        tool.elapsed_ms = update.elapsed_ms.or(tool.elapsed_ms);
        tool.is_mutating = update.is_mutating;
        tool.auto_approved = update.auto_approved;
        if update.summary.is_some() {
            tool.summary.clone_from(&update.summary);
        }
        if update.error.is_some() {
            tool.error.clone_from(&update.error);
        }
        true
    }

    pub(super) fn tool_token(&mut self, id: String) {
        if self.phase.is_terminal() {
            return;
        }
        if !self.tools.iter().any(|tool| tool.id == id) {
            self.tool_started(id, "unknown".to_string());
        }
    }

    pub(crate) fn current_tool(&self) -> Option<&RunToolStatus> {
        self.tools
            .iter()
            .rev()
            .find(|tool| !tool.phase.is_terminal())
    }

    pub(super) fn set_compression(&mut self, phase: String, status: String) {
        if self.phase.is_terminal() {
            return;
        }
        let normalized = format!("{phase} {status}").to_ascii_lowercase();
        let active = ![
            "complete",
            "completed",
            "done",
            "failed",
            "error",
            "cancelled",
            "canceled",
            "idle",
        ]
        .iter()
        .any(|terminal| normalized.contains(terminal));
        self.compression = Some(CompressionRunStatus {
            phase,
            status,
            active,
        });
    }

    pub(super) fn enter_plan(
        &mut self,
        reason: Option<String>,
        file_path: Option<String>,
        status: Option<PlanModeStatus>,
        entered_at: Option<String>,
        pre_permission_mode: Option<String>,
    ) {
        self.plan_revision = self.plan_revision.wrapping_add(1).max(1);
        self.plan.active = true;
        self.plan.reason = reason;
        self.plan.file_path = file_path;
        self.plan.status = status;
        self.plan.entered_at = entered_at;
        self.plan.pre_permission_mode = pre_permission_mode;
        self.plan.content_summary = None;
        self.plan.plan = None;
        self.plan.last_outcome = None;
    }

    pub(super) fn restore_plan(&mut self, plan: Option<PlanModeState>) {
        match plan {
            Some(plan) => {
                self.plan = PlanRunStatus {
                    active: true,
                    file_path: plan.plan_file_path,
                    status: Some(plan.status),
                    entered_at: Some(plan.entered_at),
                    pre_permission_mode: Some(plan.pre_permission_mode),
                    ..PlanRunStatus::default()
                };
            }
            None => self.plan = PlanRunStatus::default(),
        }
    }

    pub(super) fn exit_plan(&mut self, approved: bool, plan: Option<String>) {
        self.plan_revision = self.plan_revision.wrapping_add(1).max(1);
        self.plan.active = false;
        self.plan.status = None;
        if plan.is_some() {
            self.plan.plan = plan;
        }
        self.plan.last_outcome = Some(if approved {
            "approved".to_string()
        } else {
            "rejected or exited".to_string()
        });
    }

    pub(super) fn update_plan_file(
        &mut self,
        file_path: String,
        content_summary: Option<String>,
        status: Option<PlanModeStatus>,
    ) {
        self.plan_revision = self.plan_revision.wrapping_add(1).max(1);
        self.plan.file_path = Some(file_path);
        self.plan.content_summary = content_summary;
        if status.is_some() {
            self.plan.active = true;
            self.plan.status = status;
        }
    }

    pub(super) fn exceed_budget(&mut self, kind: String, limit: u64, actual: u64) -> bool {
        if self.phase.is_terminal() {
            return false;
        }
        self.budget = Some(BudgetRunStatus {
            kind: kind.clone(),
            limit,
            actual,
        });
        self.phase = RunPhase::BudgetExceeded;
        self.terminal_reason = Some(format!("{kind}: {actual}/{limit}"));
        true
    }

    pub(super) fn subagent_started(&mut self, id: String, authoritative_successor: bool) {
        if let Some(child) = self.sub_agents.iter_mut().find(|child| child.id == id) {
            if matches!(
                child.phase,
                SubAgentRunPhase::Running | SubAgentRunPhase::Suspended
            ) || authoritative_successor
            {
                child.phase = SubAgentRunPhase::Running;
            }
            return;
        }
        if self.sub_agents.len() >= MAX_RUN_SUBAGENTS {
            self.sub_agents.pop_front();
        }
        self.sub_agents.push_back(SubAgentRunStatus {
            id,
            phase: SubAgentRunPhase::Running,
        });
    }

    pub(super) fn subagent_heartbeat(&mut self, id: String) {
        if self.sub_agents.iter().any(|child| child.id == id) {
            // A heartbeat cannot prove a suspended or terminal child resumed.
            return;
        }
        if self.sub_agents.len() >= MAX_RUN_SUBAGENTS {
            self.sub_agents.pop_front();
        }
        self.sub_agents.push_back(SubAgentRunStatus {
            id,
            phase: SubAgentRunPhase::Running,
        });
    }

    pub(super) fn subagent_finished(&mut self, id: String, status: &str) {
        let normalized = status.to_ascii_lowercase();
        let phase = if normalized == "suspended" {
            SubAgentRunPhase::Suspended
        } else if normalized.contains("error") || normalized.contains("fail") {
            SubAgentRunPhase::Failed
        } else if normalized.contains("cancel") || normalized.contains("stop") {
            SubAgentRunPhase::Cancelled
        } else {
            SubAgentRunPhase::Completed
        };
        if let Some(child) = self.sub_agents.iter_mut().find(|child| child.id == id) {
            child.phase = phase;
            return;
        }
        if self.sub_agents.len() >= MAX_RUN_SUBAGENTS {
            self.sub_agents.pop_front();
        }
        self.sub_agents.push_back(SubAgentRunStatus { id, phase });
    }

    pub(crate) fn subagent_counts(&self) -> SubAgentCounts {
        let mut counts = SubAgentCounts::default();
        for child in &self.sub_agents {
            match child.phase {
                SubAgentRunPhase::Running => counts.running += 1,
                SubAgentRunPhase::Suspended => counts.suspended += 1,
                SubAgentRunPhase::Completed => counts.completed += 1,
                SubAgentRunPhase::Failed | SubAgentRunPhase::Cancelled => counts.failed += 1,
            }
        }
        counts
    }
}
