//! Isolated retrieval and delivery probes. Run paired_correction_shadow with
//! --nocapture for the JSON table. The loopback reply carries no task signal.

use super::*;
use bamboo_domain::ProjectId;
use serde::Serialize;

const ADVICE: &str = "缺少耗时字段时拒绝该记录。";
const ALIAS: &str = "性能记录读取器";

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Arm {
    Baseline,
    Lesson,
    Alias,
    Scope,
    Check,
}

impl Arm {
    fn candidate(self) -> Option<Experience> {
        let mut triggers = vec!["基准解析器".into()];
        let suffix = match self {
            Self::Baseline => return None,
            Self::Lesson => "",
            Self::Alias => {
                triggers.push(ALIAS.into());
                ""
            }
            Self::Scope => "仅适用于导入校验，不适用于界面展示。",
            Self::Check => "分别用缺失字段和耗时为零的样例确认一拒一收。",
        };
        Some(Experience {
            kind: LearningKind::Procedure,
            title: "记录校验".into(),
            content: format!("{ADVICE}{suffix}"),
            triggers,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Task {
    Alternate,
    Paraphrase,
    SameWord,
    OtherProject,
    Direct,
    Once,
    Resumed,
    AfterInvalidTarget,
    AfterWithdrawalAttempt,
}

impl Task {
    fn query(self) -> &'static str {
        match self {
            Self::Alternate => "性能记录读取器误收了坏数据，怎么修？",
            Self::Paraphrase => "导入时漏填时间也能通过，怎么改？",
            Self::SameWord => "基准解析器的界面展示要用什么字号？",
            _ => QUERY,
        }
    }
}

#[derive(Debug, Serialize)]
struct Row {
    arm: Arm,
    task: Task,
    guarded_feedback: bool,
    project_recall: bool,
    selected: bool,
    on_wire: bool,
    accepted: bool,
    adopted: Option<bool>,
    success: Option<bool>,
}

async fn compare(arm: Arm) -> Vec<Row> {
    let server = loopback().await;
    let provider = fixture_provider(&server);
    let f = configured_fixture(None);
    let project = f.store.for_project(&f.project);
    let guarded_feedback = project.supports_guarded_feedback().await.unwrap();
    let seeded = if let Some(candidate) = arm.candidate() {
        let content = candidate.content.clone();
        let id = seed_lesson(
            &project,
            MemoryScope::Project,
            candidate,
            Feedback::Confirmed,
        )
        .await;
        Some((id, content))
    } else {
        None
    };

    let mut rows = vec![];
    let mut session = f.root().await;
    for task in [
        Task::Alternate,
        Task::Paraphrase,
        Task::SameWord,
        Task::OtherProject,
        Task::Direct,
        Task::Once,
        Task::Resumed,
        Task::AfterInvalidTarget,
        Task::AfterWithdrawalAttempt,
    ] {
        // Only the correction sequence shares conversation history. In each
        // arm a fresh session checks the result of the withdrawal attempt.
        if !rows.is_empty()
            && !matches!(task, Task::Once | Task::Resumed | Task::AfterInvalidTarget)
        {
            session = f.root().await;
        }
        let project_id = if task == Task::OtherProject {
            let other = ProjectId::parse("indigo").unwrap();
            session.set_project_id_meta(other.to_string());
            f.config
                .storage
                .as_ref()
                .unwrap()
                .save_session(&session)
                .await
                .unwrap();
            other
        } else {
            f.project.clone()
        };
        let query = task.query();
        session.add_message(Message::user(query));
        // A separate read before the engine's own bounded lookup measures
        // project recall before per-input filtering. This warms the plugin.
        let recalled = f
            .store
            .for_project(&project_id)
            .prompt_lessons(MemoryScope::Project, query)
            .await
            .unwrap();
        let round = format!("{arm:?}-{task:?}");
        let (reply, _) = Box::pin(submit(&f, &provider, &mut session, &round)).await;
        let receipt = f.store.lesson_exposure_for_reply(&session, &reply.id);
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), rows.len() + 1);
        let body: Value = requests.last().unwrap().body_json().unwrap();
        let shown = wire_lessons(&body);
        let serialized = body.to_string();
        assert!(serialized.contains(query), "{arm:?} {task:?}");
        let row = Row {
            arm,
            task,
            guarded_feedback,
            project_recall: !recalled.is_empty(),
            selected: session.lesson_context.is_some(),
            on_wire: !shown.is_empty(),
            accepted: receipt.is_some(),
            adopted: None,
            success: None,
        };
        assert_eq!(row.selected, row.on_wire, "{row:?}");
        assert_eq!(row.on_wire, row.accepted, "{row:?}");
        assert_eq!(serialized.contains(ADVICE), row.on_wire, "{row:?}");
        assert_eq!(
            row.selected,
            row.project_recall && task != Task::Once,
            "{row:?}"
        );
        if arm == Arm::Baseline
            || task == Task::OtherProject
            || (task == Task::AfterWithdrawalAttempt && guarded_feedback)
        {
            assert!(!row.project_recall, "{row:?}");
        } else if (arm == Arm::Alias && task == Task::Alternate)
            || !matches!(task, Task::Alternate | Task::Paraphrase | Task::SameWord)
        {
            // Exact trigger controls only. Variants without a configured
            // trigger are observations, including every missed retrieval.
            assert!(row.project_recall, "{row:?}");
        }
        if row.project_recall {
            let (id, content) = seeded.as_ref().unwrap();
            assert_eq!(recalled.len(), 1);
            assert_eq!(&recalled[0].id, id);
            assert_eq!(&recalled[0].content, content);
        }
        if let Some(receipt) = receipt {
            let (id, content) = seeded.as_ref().unwrap();
            assert_eq!(
                shown,
                [json!({"scope": MemoryScope::Project, "id": id, "lesson": content})]
            );
            assert_eq!(receipt.round_id, round);
            assert_eq!(receipt.project_id.as_deref(), Some(project_id.as_str()));
            assert_eq!(receipt.items.len(), 1);
            assert_eq!(&receipt.items[0].lesson_id, id);
            assert_eq!(receipt.items[0].generation.is_some(), guarded_feedback);
            act_on_reply(&row, &project, &session, &reply.id).await;
        }
        rows.push(row);
    }
    rows
}

async fn act_on_reply(row: &Row, project: &MemoryStore, session: &Session, reply: &str) {
    match row.task {
        Task::Direct | Task::AfterInvalidTarget => {
            let preview = project.corrections_for_reply(session, reply).await.unwrap();
            assert_eq!(preview.len(), 1);
            let target = &preview[0].target;
            assert_eq!(preview[0].can_withdraw, row.guarded_feedback);
            if row.task == Task::Direct {
                let status = project
                    .apply_correction(session, reply, target, CorrectionAction::Once)
                    .await
                    .unwrap();
                assert_eq!(status, CorrectionStatus::Once);
            } else if row.guarded_feedback {
                withdraw(project, session, reply, target).await;
            } else {
                // A legacy receipt can only skip one input. A permanent
                // decision must fail and leave the lesson active.
                let error = project
                    .apply_correction(session, reply, target, CorrectionAction::Withdraw)
                    .await
                    .unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
            }
        }
        Task::Resumed => {
            let err = project
                .apply_correction(session, reply, "unknown", CorrectionAction::Withdraw)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        }
        _ => {}
    }
}

#[tokio::test]
async fn paired_correction_shadow() {
    let _env_lock = isolate_prompt_safe_env_cache().await;
    let mut rows = vec![];
    for arm in [
        Arm::Baseline,
        Arm::Lesson,
        Arm::Alias,
        Arm::Scope,
        Arm::Check,
    ] {
        rows.extend(Box::pin(compare(arm)).await);
    }
    println!(
        "BAMBOO_CORRECTION_SHADOW_V1 {}",
        serde_json::to_string(&rows).unwrap()
    );
}
