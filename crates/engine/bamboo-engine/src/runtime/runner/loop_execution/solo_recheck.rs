//! One opportunity per execution. No transcript scan, persisted counters or
//! reconstruction of the model's private reasoning.
use super::{
    can_extend_ordinary_run, check_run_budget_exceeded, AgentLoopConfig, AgentRuntimeState,
    Message, Role, RoundRuntimeState, Session,
};

#[derive(Default)]
pub(super) struct SoloReview {
    first_round: u32,
    initial_output: u64,
    pub(super) pressure: bool,
    spent: bool,
}

impl SoloReview {
    pub(super) fn observe_batch(&mut self, batch: &[Message]) {
        // Targeted contact and team collaboration need not consume a spawn.
        self.spent = self.spent
            || batch.iter().any(|m| {
                m.role == Role::Tool
                    && m.metadata_value("tool_name")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|name| {
                            matches!(name, "SubAgent" | "session_message" | "team_board")
                        })
            });
    }

    pub(super) fn reset_evidence(&mut self, round: &RoundRuntimeState) {
        self.first_round = round.current_round;
        self.initial_output = round.total_completion_tokens;
        self.pressure = false;
    }

    pub(super) fn take(
        &mut self,
        session: &Session,
        config: &AgentLoopConfig,
        runtime: &AgentRuntimeState,
    ) -> bool {
        let round = &runtime.round;
        let elapsed = round.current_round.saturating_sub(self.first_round);
        // Completion usage is a cost signal, not a claim that reasoning is
        // stuck. Even a verified repeat yields to earlier scheduling advice.
        let costly = elapsed >= 8
            && round
                .total_completion_tokens
                .saturating_sub(self.initial_output)
                >= 4096;
        if self.spent
            || elapsed < 4
            || !(self.pressure || costly)
            || round.total_subagents_spawned != 0
            || config.max_tool_calls_per_round == 0
            || config.paced_loop_turn.is_some()
            || config.team_recheck.is_some()
            || !can_extend_ordinary_run(session, config, runtime, round.current_round, 2)
        {
            return false;
        }
        // Hitting a cumulative cap immediately forces a summary. Reserve
        // a chat and a follow-up without charging or extending the run.
        let mut projected = round.clone();
        projected.total_subagents_spawned = 1;
        projected.total_tool_calls = projected.total_tool_calls.saturating_add(2);
        if check_run_budget_exceeded(&projected, &config.run_budget).is_some() {
            return false;
        }
        // Spend the opportunity even if the final request omits the hint.
        self.spent = true;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn solo_recheck_ignores_spent_or_superseded_evidence_and_exhausted_budgets() {
        let mut root = Session::new("solo", "model");
        root.set_root_orchestration_prompt_enabled(true);
        let mut runtime = AgentRuntimeState::new("solo");
        let mut cfg = AgentLoopConfig::default();
        let mut review = SoloReview::default();
        runtime.round.current_round = 8;
        runtime.round.total_completion_tokens = 8192;
        review.pressure = true;
        review.reset_evidence(&runtime.round);
        runtime.round.current_round += 8;
        assert!(!review.take(&root, &cfg, &runtime));
        runtime.round.total_completion_tokens += 4096;
        runtime.round.total_subagents_spawned = 1;
        assert!(!review.take(&root, &cfg, &runtime));
        runtime.round.total_subagents_spawned = 0;
        cfg.run_budget.max_total_tokens = Some(runtime.round.total_completion_tokens);
        assert!(!review.take(&root, &cfg, &runtime));
        cfg.run_budget.max_total_tokens = None;
        runtime.round.total_tool_calls = 5;
        for limit in [5, 6, 7] {
            cfg.run_budget.max_tool_calls = Some(limit);
            assert!(!review.take(&root, &cfg, &runtime));
        }
        cfg.run_budget.max_tool_calls = Some(8);
        cfg.run_budget.max_subagents = Some(1);
        assert!(!review.take(&root, &cfg, &runtime));
        cfg.run_budget.max_subagents = Some(2);
        assert!(review.take(&root, &cfg, &runtime));
        assert!(!review.take(&root, &cfg, &runtime));
        let mut receipt = Message::tool_result("message", "contacted");
        receipt.metadata = Some(serde_json::json!({"tool_name":"session_message"}));
        let mut contacted = SoloReview::default();
        contacted.observe_batch(&[receipt]);
        assert!(!contacted.take(&root, &cfg, &runtime));
    }
}
