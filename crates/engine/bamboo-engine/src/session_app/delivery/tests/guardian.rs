//! A Guardian reviews a run. The owner and the forge determine delivery.
use super::*;
use crate::runtime::{
    guardian_state::{
        ensure_guardian_state, read_guardian_state, write_guardian_config, write_guardian_state,
        GuardianVerdict,
    },
    GuardianConfig,
};
use bamboo_domain::{ConditionWait, Message, Storage, TaskItem, TaskList};
use bamboo_orchestration::delivery_targets as targets;
use bamboo_storage::{
    v2::{SessionArchiveOperation, SessionArchiveOutcome},
    SessionStoreV2,
};
use chrono::Utc;

fn rejected_session(root: &Path) -> Session {
    let now = Utc::now();
    let mut session = Session::new("reviewed", "local");
    session.set_workspace_path_meta(root.to_string_lossy().into_owned());
    session.add_message(Message::user("archivable history\n".repeat(65_536)));
    session.set_last_run_status("completed");
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        created_at: now,
        updated_at: now,
        title: "Delivery".into(),
        items: vec![TaskItem {
            id: "ship".into(),
            description: "Open PR".into(),
            ..Default::default()
        }],
    });
    let mut review = ensure_guardian_state(&session);
    review.record_spawn("private-reviewer");
    review.record_verdict(GuardianVerdict::rejected(vec!["private finding".into()]), 2);
    write_guardian_state(&mut session, review);
    write_guardian_config(
        &mut session,
        &GuardianConfig {
            enabled: true,
            max_reviews: 1,
            ..Default::default()
        },
    );
    session
}

async fn archive_and_reopen(session: &Session) -> Session {
    let dir = tempfile::tempdir().unwrap();
    let store = SessionStoreV2::new(dir.path().into()).await.unwrap();
    store.save_session(session).await.unwrap();
    let outcome = store
        .maintain_session_archive(
            &session.id,
            Utc::now() + chrono::Duration::minutes(1),
            SessionArchiveOperation::Archive,
        )
        .await
        .unwrap();
    assert!(
        matches!(outcome, Some(SessionArchiveOutcome::Archived { .. })),
        "{outcome:?}"
    );
    drop(store);
    let reopened = SessionStoreV2::new(dir.path().into()).await.unwrap();
    reopened
        .load_runtime_control_plane(&session.id)
        .await
        .unwrap()
        .unwrap()
}

fn record_open(session: &mut Session, request: &ConditionWait) {
    let mut receipt = targets::read(session).unwrap().pop().unwrap().receipt;
    assert_eq!(&receipt.request, request);
    receipt.observed_at = Utc::now();
    receipt.satisfied = receipt.request.conditions.len() == 1;
    receipt.observations.fill(Observation::Pending);
    receipt.observations[0] = Observation::Satisfied;
    receipt.evidence.insert(
        0,
        serde_json::from_value(json!({
            "url":"https://github.com/example/app/pull/12"
        }))
        .unwrap(),
    );
    targets::record(session, receipt).unwrap();
}

#[tokio::test]
async fn rejected_review_survives_archive_independently_of_delivery() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    run(dir, &["init", "-q"]);
    run(
        dir,
        &[
            "remote",
            "add",
            "origin",
            "https://github.com/example/app.git",
        ],
    );
    run(dir, &["commit", "-q", "--allow-empty", "-m", "first"]);
    let head = git(dir, &["rev-parse", "HEAD"]).await.unwrap();
    let mut session = rejected_session(dir);
    use crate::model_config_helper::GOLD_CONFIG_METADATA_KEY;
    use crate::runtime::goal_state::{ensure_goal_state, write_goal_state, GoalRuntimeStatus};
    let mut goal = ensure_goal_state(&session, "Deliver the reviewed PR");
    goal.status = GoalRuntimeStatus::Complete;
    session.metadata.insert(
        GOLD_CONFIG_METADATA_KEY.into(),
        json!({"enabled":true,"auto_continue_enabled":true,"goal":goal.objective}).to_string(),
    );
    write_goal_state(&mut session, goal);
    let mut plan: ConditionWait = serde_json::from_value(json!({
        "delivery":true, "delivery_task":"ship", "deadline_ms":5000,
        "repository":"example/app", "head":head, "base":"dev",
        "conditions":[{"kind":"pr_created","target":"12"}]
    }))
    .unwrap();
    targets::register(&mut session, &plan, Utc::now()).unwrap();
    record_open(&mut session, &plan);
    let mut current = archive_and_reopen(&session).await;
    assert!(!read_guardian_state(&current).unwrap().last_approved());
    let view = snapshot(&current).await;
    assert_eq!(view["delivery_status"], "verified");
    assert_eq!(
        view["goal_delivery_v1"],
        json!({
            "checkpoint_status":"complete","needs_reverification":false
        })
    );
    assert!(!delivery_open(&current, None).await);
    assert_eq!(
        view["guardian_review_v1"],
        json!({
            "phase":"reviewed", "review_count":1, "max_reviews":1,
            "budget_exhausted":true, "last_verdict":"rejected", "last_finding_count":1
        })
    );
    assert!(!view.to_string().contains("private"));

    // The same creation evidence no longer suffices when the owner also
    // requires CI, review and merge. Re-reading status must not resume work.
    for kind in ["ci_passed", "review_passed", "pr_merged"] {
        plan.conditions
            .push(serde_json::from_value(json!({"kind":kind,"target":"12"})).unwrap());
    }
    targets::register(&mut current, &plan, Utc::now()).unwrap();
    record_open(&mut current, &plan);
    let pending = snapshot(&current).await;
    assert_eq!(pending["delivery_status"], "completed_with_open_loops");
    assert_eq!(pending["goal_delivery_v1"]["needs_reverification"], true);
    assert_eq!(pending["guardian_review_v1"], view["guardian_review_v1"]);
    assert!(delivery_open(&current, None).await);
    assert!(targets::pending(&current).is_empty());

    // Supply independent proof for every requirement on this exact head.
    let mut proof = targets::read(&current).unwrap().pop().unwrap().receipt;
    proof.observed_at = Utc::now();
    proof.satisfied = true;
    proof.observations.fill(Observation::Satisfied);
    for index in 1..plan.conditions.len() {
        proof.evidence.insert(index, proof.evidence[&0].clone());
    }
    targets::record(&mut current, proof).unwrap();
    assert!(!delivery_open(&current, None).await);
    let mut revised = current.clone();
    revised.task_list.as_mut().unwrap().items[0].description = "Withdraw merge request".into();
    assert!(delivery_open(&revised, None).await);
    run(dir, &["commit", "-q", "--allow-empty", "-m", "changed"]);
    let stale = snapshot(&current).await;
    assert_eq!(stale["delivery_status"], "completed_with_open_loops");
    assert_eq!(
        stale["delivery_targets"][0]["observations"][0],
        "revision_changed"
    );
    assert!(stale["delivery_targets"][0].get("evidence").is_none());
    assert_eq!(stale["guardian_review_v1"], view["guardian_review_v1"]);
    assert_eq!(stale["goal_delivery_v1"]["needs_reverification"], true);
    for replacement in [
        json!({"enabled":false,"goal":"Deliver the reviewed PR"}),
        json!({"enabled":true,"goal":"Prepare release notes"}),
    ] {
        current
            .metadata
            .insert(GOLD_CONFIG_METADATA_KEY.into(), replacement.to_string());
        assert!(snapshot(&current).await.get("goal_delivery_v1").is_none());
    }
}

#[tokio::test]
async fn guardian_approval_cannot_replace_withdrawn_ticket_acceptance() {
    struct Owner(Observation);
    #[async_trait::async_trait]
    impl HostConditions for Owner {
        async fn observe(
            &self,
            _: &Session,
            plan: &ConditionWait,
            values: &mut [Observation],
            _: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
        ) {
            assert_eq!(plan.conditions[0].target, "t-1");
            values.fill(self.0);
        }
    }
    let mut session = Session::new("ticket", "local");
    assert!(snapshot(&session).await.get("guardian_review_v1").is_none());
    let now = Utc::now();
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        created_at: now,
        updated_at: now,
        title: "Acceptance".into(),
        items: vec![TaskItem {
            id: "submit".into(),
            ..Default::default()
        }],
    });
    session.set_last_run_status("completed");
    let mut state = ensure_guardian_state(&session);
    state.record_spawn("private-child");
    write_guardian_state(&mut session, state.clone());
    let pending = snapshot(&session).await;
    assert_eq!(
        pending["guardian_review_v1"],
        json!({
            "phase":"pending","review_count":1,"max_reviews":null,
            "budget_exhausted":null,"last_verdict":null,"last_finding_count":null
        })
    );
    state.record_verdict(GuardianVerdict::approved(), 1);
    write_guardian_state(&mut session, state);
    let plan = serde_json::from_value(json!({
        "delivery":true, "delivery_task":"submit", "deadline_ms":5000,
        "delivery_v3":{"id":"acceptance","revision":1,
            "source":{"provider":"ticket","submission":"submit-1"}},
        "conditions":[{"kind":"ticket_accepted","target":"t-1"}]
    }))
    .unwrap();
    targets::register(&mut session, &plan, now).unwrap();
    let mut receipt = targets::read(&session).unwrap().pop().unwrap().receipt;
    receipt.satisfied = true;
    receipt.observations.fill(Observation::Satisfied);
    targets::record(&mut session, receipt).unwrap();

    let accepted = snapshot_with_host(&session, Some(&Owner(Observation::Satisfied))).await;
    assert_eq!(accepted["delivery_status"], "verified");
    let withdrawn = snapshot_with_host(&session, Some(&Owner(Observation::RevisionChanged))).await;
    assert_eq!(withdrawn["delivery_status"], "completed_with_open_loops");
    assert_eq!(withdrawn["guardian_review_v1"]["last_verdict"], "approved");
    assert_eq!(
        withdrawn["delivery_targets"][0]["observations"][0],
        "revision_changed"
    );
    assert!(delivery_open(&session, None).await);
}
