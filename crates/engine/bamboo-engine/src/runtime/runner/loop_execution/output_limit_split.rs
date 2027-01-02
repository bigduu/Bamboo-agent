use std::collections::VecDeque;

use bamboo_agent_core::{AgentError, Message, Role};
use bamboo_domain::capability_loading::resolve_tool_reference_name;
use bamboo_llm::provider::OutputLimitRecovery;

const MAX_STEPS: usize = 3;
const MAX_REQUESTS: usize = MAX_STEPS + 2;
const MAX_STEP_BYTES: usize = 320;

pub(super) fn forbidden_tool(reference: &str) -> bool {
    resolve_tool_reference_name(reference, |name| {
        matches!(
            name,
            "SubAgent"
                | "sub_task"
                | "spawn_session"
                | "session_control"
                | "session_message"
                | "ask_agent"
                | "deploy_agent"
                | "cluster"
        ) || name == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME
    })
    .is_some()
}

pub(super) fn confirms_tool_result(reference: &str, id: &str, message: &Message) -> bool {
    if message.role != Role::Tool
        || message.tool_call_id.as_deref() != Some(id)
        || message.tool_success != Some(true)
    {
        return false;
    }
    // The shell API reports transport success for running commands and
    // nonzero exits. Those receipts do not complete a recovery dependency.
    let Some(shell) = resolve_tool_reference_name(reference, |name| {
        matches!(
            name,
            "Bash" | "BashOutput" | "bash_output" | "exec_command" | "write_stdin"
        )
    }) else {
        return true;
    };
    serde_json::from_str::<serde_json::Value>(&message.content).is_ok_and(|body| {
        let terminal = matches!(body["status"].as_str(), Some("completed" | "exited"))
            || (shell == "Bash" && body.get("status").is_none());
        terminal && body["error"].is_null() && body["exit_code"].as_i64() == Some(0)
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Stage {
    Plan,
    Work,
    Report,
}

// Keep private model output out of diagnostics and subsequent requests.
// Measure the complete response before decoding and each trimmed step in UTF-8.
fn parse_plan(text: &str, step_limit: usize) -> Result<VecDeque<String>, String> {
    const MAX_PLAN_BYTES: usize = MAX_STEPS * (MAX_STEP_BYTES + 8) + 32;
    if text.len() > MAX_PLAN_BYTES {
        return Err(format!(
            "plan is {} bytes, limit {MAX_PLAN_BYTES}",
            text.len()
        ));
    }
    let value: serde_json::Value = serde_json::from_str(text).map_err(|error| {
        format!(
            "invalid JSON at line {}, column {}",
            error.line(),
            error.column()
        )
    })?;
    let items = value.as_array().ok_or("expected a JSON array of strings")?;
    if items.len() > step_limit {
        return Err(format!(
            "plan has {} steps, limit {step_limit}",
            items.len()
        ));
    }
    let mut steps = VecDeque::new();
    for (index, item) in items.iter().enumerate() {
        let number = index + 1;
        let step = item
            .as_str()
            .ok_or_else(|| format!("step {number} must be a string"))?
            .trim();
        if step.is_empty() {
            return Err(format!("step {number} is empty"));
        }
        if step.len() > MAX_STEP_BYTES {
            return Err(format!(
                "step {number} is {} bytes, limit {MAX_STEP_BYTES}",
                step.len()
            ));
        }
        if steps.iter().any(|prior| prior == step) {
            return Err(format!("step {number} duplicates an earlier step"));
        }
        steps.push_back(step.to_owned());
    }
    Ok(steps)
}

enum Phase {
    Plan { correction: Option<String> },
    Work(VecDeque<String>),
    Report,
    Finished,
    FailedStep,
}

pub(super) struct SplitRecovery {
    pub logical_request_id: uuid::Uuid,
    pub repeated_reasoning: bool,
    pub retry: OutputLimitRecovery,
    pub prompt_floor: u64,
    phase: Phase,
    requests: usize,
}

// Both the first plan and a correction need room for a reply afterwards.
pub(super) fn has_plan_budget(
    retry: OutputLimitRecovery,
    prompt: u64,
    remaining: Option<u64>,
) -> bool {
    remaining.is_none_or(|tokens| {
        retry
            .output_limit()
            .is_some_and(|output| prompt.saturating_add(output).saturating_mul(2) <= tokens)
    })
}

impl SplitRecovery {
    pub fn new(
        retry: OutputLimitRecovery,
        prompt_floor: u64,
        logical_request_id: uuid::Uuid,
        repeated_reasoning: bool,
    ) -> Self {
        Self {
            logical_request_id,
            repeated_reasoning,
            retry,
            prompt_floor,
            phase: Phase::Plan { correction: None },
            requests: 0,
        }
    }

    pub fn correcting_plan(&self) -> bool {
        matches!(
            self.phase,
            Phase::Plan {
                correction: Some(_)
            }
        )
    }

    // The current plan request is already charged. Reserve the final report
    // before offering a step count, including on the single correction turn.
    fn step_limit(&self) -> usize {
        MAX_STEPS.min(MAX_REQUESTS.saturating_sub(self.requests + 1))
    }

    pub fn next_request(&mut self) -> Result<(Stage, String), AgentError> {
        if matches!(self.phase, Phase::FailedStep) {
            return Err(AgentError::Tool(
                "output-limit recovery stopped at an unconfirmed step; progress is in the session"
                    .into(),
            ));
        }
        if self.requests == MAX_REQUESTS || matches!(self.phase, Phase::Finished) {
            return Err(AgentError::Budget(
                "output-limit task recovery request limit reached".into(),
            ));
        }
        self.requests += 1;
        let request = match &self.phase {
            Phase::Plan { correction } => {
                let limit = self.step_limit();
                let mut prompt = format!(
                    "Bamboo runtime recovery plan. Use the original request, current task list, \
                     and confirmed tool results above. Split the unfinished work into at most \
                     {limit} distinct steps in dependency order. Each step must fit one \
                     tool call or a short answer, and be at most {MAX_STEP_BYTES} UTF-8 bytes. \
                     Return only a JSON array of strings. Return [] if there is no \
                     useful step left to perform. This request is for planning only.",
                );
                if let Some(reason) = correction {
                    prompt.push_str(&format!(" Correct the previous format error: {reason}."));
                }
                (Stage::Plan, prompt)
            }
            Phase::Work(steps) => (
                Stage::Work,
                format!(
                    "Bamboo runtime recovery step. Reuse the confirmed results above. Complete \
                     only this step with one tool call or a short answer. Start a text answer \
                     with CHECKPOINT: and cite the evidence, or with BLOCKED: and explain what \
                     remains. Step description: {}",
                    steps.front().expect("work phase has a pending step"),
                ),
            ),
            Phase::Report => (
                Stage::Report,
                "Bamboo runtime recovery report. Answer the original request concisely from \
                 the confirmed results above. Identify any work that remains incomplete. \
                 This request is for reporting only."
                    .into(),
            ),
            Phase::Finished | Phase::FailedStep => unreachable!("checked before dispatch"),
        };
        if request.0 == Stage::Report {
            self.phase = Phase::Finished;
        }
        Ok(request)
    }

    pub fn accept_plan(&mut self, text: &str, can_correct: bool) -> Result<(), AgentError> {
        self.phase = match parse_plan(text, self.step_limit()) {
            Ok(steps) if steps.is_empty() => Phase::Report,
            Ok(steps) => Phase::Work(steps),
            Err(reason)
                if can_correct && matches!(self.phase, Phase::Plan { correction: None }) =>
            {
                // Return through the normal round, cancellation and token gates.
                tracing::warn!(%reason, "Requesting one output-limit plan correction");
                Phase::Plan {
                    correction: Some(reason),
                }
            }
            Err(reason) => {
                return Err(AgentError::LLMNonRetryable(format!(
                    "output-limit recovery plan was invalid: {reason}"
                )))
            }
        };
        Ok(())
    }

    pub fn continue_after_truncated_plan(&mut self) {
        debug_assert!(matches!(self.phase, Phase::Plan { .. }));
        self.phase = Phase::Work(VecDeque::from([
            "Complete the next useful unfinished action. If all work is done, confirm it from the evidence."
                .into(),
        ]));
    }

    pub fn finish_step(&mut self, successful: bool) {
        let Phase::Work(steps) = &mut self.phase else {
            return;
        };
        if !successful {
            self.phase = Phase::FailedStep;
        } else {
            steps.pop_front();
            if steps.is_empty() {
                self.phase = Phase::Report;
            }
        }
    }
}
