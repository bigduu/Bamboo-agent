// Run the native terminal gates with a scripted Gold verdict and a local checkout.
#[tokio::test]
async fn gold_terminal_checks_current_forge_proof_after_guardian_budget_exhaustion() {
    use bamboo_domain::{ConditionWait, Observation, TaskItem, TaskList};
    use bamboo_orchestration::{conditions, delivery_targets as targets};
    use serde_json::json;

    async fn assert_terminal(
        session: &mut Session,
        objective: &str,
        round: u32,
        expected: GoalRuntimeStatus,
    ) {
        let mut config = guardian_and_gold_config(1);
        config.gold_config.as_mut().unwrap().goal = Some(objective.into());
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let mut runtime = AgentRuntimeState::new("reviewed-goal");
        let outcome = super::handle_no_tool_calls(
            "PR #12 was opened, passed CI and review, and merged.".into(),
            None,
            None,
            1,
            1,
            round_usage(),
            session,
            &mut runtime,
            &tx,
            None,
            &format!("round-{round}"),
            "reviewed-goal",
            &config,
            &None,
            "model",
            round,
            Arc::new(ScriptedGoldProvider {
                decision: "achieved",
                confidence: "high",
            }),
        )
        .await
        .unwrap();

        let complete = expected == GoalRuntimeStatus::Complete;
        assert_eq!(outcome.should_break, complete);
        assert_eq!(outcome.sent_complete, complete);
        assert!(runtime.waiting_for_children.is_none());
        let goal = read_goal_state(session).unwrap();
        assert_eq!(goal.objective, objective);
        assert_eq!(goal.status, expected);
        let verdict = goal.eval_history.last().unwrap();
        assert_eq!(verdict.iteration, round);
        assert_eq!(
            verdict.decision,
            if complete { "achieved" } else { "continue" }
        );
        if !complete {
            assert!(verdict.reasoning.contains("open delivery conditions"));
        }
        let mut decisions = Vec::new();
        let mut published = Vec::new();
        let mut completions = 0;
        while let Ok(event) = rx.try_recv() {
            match event {
                AgentEvent::GoldEvaluationCompleted { decision, .. } => {
                    decisions.push(decision.as_str())
                }
                AgentEvent::GoalStatusChanged { goal_state, .. } => {
                    published.push(goal_state["status"].clone())
                }
                AgentEvent::Complete { .. } => completions += 1,
                _ => {}
            }
        }
        assert_eq!(decisions, [verdict.decision.as_str()]);
        assert_eq!(published, [json!(expected)]);
        assert_eq!(completions, usize::from(complete));
        let guardian = read_guardian_state(session).unwrap();
        assert_eq!(guardian.review_count, 1);
        assert!(!guardian.last_verdict.unwrap().approve);
    }

    let root = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let result = std::process::Command::new("git")
            .current_dir(root.path())
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .env_remove("GIT_INDEX_FILE")
            .args(["-c", "user.name=Test", "-c", "user.email=test@example.test"])
            .args([
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        String::from_utf8(result.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-q"]);
    git(&[
        "remote",
        "add",
        "origin",
        "https://github.com/example/app.git",
    ]);
    git(&["commit", "-q", "--allow-empty", "-m", "first"]);
    let head = git(&["rev-parse", "HEAD"]);
    let mut session = Session::new("reviewed-goal", "model");
    session.set_workspace_path_meta(root.path().to_string_lossy().into_owned());
    let now = Utc::now();
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        created_at: now,
        updated_at: now,
        title: "Delivery".into(),
        items: vec![TaskItem {
            id: "ship".into(),
            description: "Deliver PR #12".into(),
            ..Default::default()
        }],
    });
    let mut guardian = ensure_guardian_state(&session);
    guardian.record_spawn("reviewer");
    guardian.record_verdict(
        GuardianVerdict::rejected(vec!["Unresolved finding".into()]),
        1,
    );
    write_guardian_state(&mut session, guardian);

    let mut plan: ConditionWait = serde_json::from_value(json!({
        "delivery":true, "delivery_task":"ship", "deadline_ms":5000,
        "delivery_v3":{"id":"pull","revision":1,"source":{"provider":"github"}},
        "repository":"example/app", "head":head, "base":"dev",
        "conditions":[{"kind":"pr_created","target":"12"}]
    }))
    .unwrap();
    let proof = |plan: &ConditionWait| {
        let mut receipt = conditions::decision(
            plan,
            vec![Observation::Satisfied; plan.conditions.len()],
            Utc::now(),
            false,
        )
        .unwrap();
        for (index, condition) in plan.conditions.iter().enumerate() {
            let mut evidence = json!({"url":"https://github.com/example/app/pull/12"});
            if condition.kind == bamboo_domain::ConditionKind::PrMerged {
                evidence["mergedAt"] = json!(receipt.observed_at);
                evidence["mergeCommit"] = json!("a".repeat(40));
            }
            receipt
                .evidence
                .insert(index, serde_json::from_value(evidence).unwrap());
        }
        receipt
    };
    targets::register(&mut session, &plan, now).unwrap();
    targets::record(&mut session, proof(&plan)).unwrap();
    assert_terminal(&mut session, "Open the PR", 2, GoalRuntimeStatus::Complete).await;

    // Strengthening the commitment invalidates the previous receipt. Even an
    // all-success summary with only the creation proof cannot verify a merge.
    let objective = "Verify CI, review and merge the PR";
    plan.delivery_v3.as_mut().unwrap().revision += 1;
    for kind in ["ci_passed", "review_passed", "pr_merged"] {
        plan.conditions
            .push(serde_json::from_value(json!({"kind":kind,"target":"12"})).unwrap());
    }
    targets::register(&mut session, &plan, Utc::now()).unwrap();
    let mut opening = proof(&plan);
    opening.evidence.retain(|index, _| *index == 0);
    let mut pending = opening.clone();
    pending.observations[1..].fill(Observation::Pending);
    pending.satisfied = false;
    targets::record(&mut session, pending).unwrap();
    assert_terminal(&mut session, objective, 3, GoalRuntimeStatus::Active).await;
    targets::record(&mut session, opening).unwrap();
    assert_terminal(&mut session, objective, 4, GoalRuntimeStatus::Active).await;

    targets::record(&mut session, proof(&plan)).unwrap();
    assert_terminal(&mut session, objective, 5, GoalRuntimeStatus::Complete).await;
    git(&[
        "commit",
        "-q",
        "--allow-empty",
        "-m",
        "changed after verification",
    ]);
    assert_terminal(&mut session, objective, 6, GoalRuntimeStatus::Active).await;
}
