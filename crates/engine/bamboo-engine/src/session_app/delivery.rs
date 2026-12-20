//! Recheck the local binding at use time. No GitHub calls, credential
//! operations or process execution for non-forge receipts.
use super::child_completion_coordinator::HostConditions;
use bamboo_domain::{DeliverySource, Observation, Session, WaitReceipt};
use bamboo_orchestration::{
    conditions::{validate, DELIVERY},
    status::{self, Binding},
};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command};

async fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let mut process = Command::new("git")
        .args(["--no-optional-locks", "--no-pager", "-C"])
        .arg(dir)
        .args(args)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_COMMON_DIR")
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut out = Vec::new();
    process
        .stdout
        .take()?
        .take(4097)
        .read_to_end(&mut out)
        .await
        .ok()?;
    if out.len() > 4096 || !process.wait().await.ok()?.success() {
        return None;
    }
    Some(String::from_utf8(out).ok()?.trim().to_string())
}

pub(crate) async fn binding(session: &Session) -> Binding {
    let Some(receipt) = session
        .metadata
        .get(DELIVERY)
        .and_then(|raw| serde_json::from_str::<WaitReceipt>(raw).ok())
        .filter(|r| r.satisfied && r.request.delivery && validate(&r.request).is_ok())
    else {
        return Binding::Unavailable;
    };
    plan_binding(session, &receipt.request).await
}

async fn plan_binding(session: &Session, plan: &bamboo_domain::ConditionWait) -> Binding {
    let Some(_) = plan.repository.as_deref() else {
        return Binding::Unavailable;
    };
    let Some(root) = session
        .workspace_path_meta()
        .or_else(|| session.workspace.clone())
    else {
        return Binding::Unavailable;
    };
    let request = plan.clone();
    let Ok(Some(path)) = tokio::task::spawn_blocking(move || {
        bamboo_orchestration::delivery_targets::checkout(Path::new(&root), &request)
    })
    .await
    else {
        return Binding::Unavailable;
    };
    let dir = path.as_path();
    if !dir.is_absolute() {
        return Binding::Unavailable;
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        let Some(origin) = git(dir, &["remote", "get-url", "origin"]).await else {
            return Binding::Unavailable;
        };
        if !bamboo_orchestration::delivery::origin_matches(&origin, plan) {
            return Binding::Changed;
        }
        if let Some(expected) = plan.head.as_deref() {
            let Some(head) = git(dir, &["rev-parse", "--verify", "HEAD"]).await else {
                return Binding::Unavailable;
            };
            if head != expected {
                return Binding::Changed;
            }
        }
        Binding::Current
    })
    .await
    .unwrap_or(Binding::Unavailable)
}

/// This port observes a process already authorized by the Host. It accepts
/// no command, caller-supplied result, or arbitrary external address.
pub async fn process_observation(owner: &str, handle: &str, require_success: bool) -> Observation {
    process_result(
        bamboo_tools::tools::exec_command::condition_status(owner, handle).await,
        require_success,
    )
}

pub(super) fn process_result(
    status: Option<(bool, Option<i32>)>,
    require_success: bool,
) -> Observation {
    match status {
        Some((false, _)) => Observation::Pending,
        Some((true, code)) if !require_success || code == Some(0) => Observation::Satisfied,
        Some((true, _)) => Observation::Failed,
        _ => Observation::Unavailable,
    }
}

pub async fn snapshot(session: &Session) -> serde_json::Value {
    snapshot_with_host(session, None).await
}

async fn checked_binding(
    session: &Session,
    receipt: &WaitReceipt,
    host: Option<&dyn HostConditions>,
) -> Binding {
    let plan = &receipt.request;
    match plan.source() {
        // A successful exit is an immutable historical observation. Reading
        // the output later may retire the handle. Task ownership and the
        // bounded receipt lifetime are checked in delivery_targets::checked.
        Some(DeliverySource::Host {}) => Binding::Current,
        Some(DeliverySource::Ticket { .. }) => {
            let Some(host) = host else {
                return Binding::Unavailable;
            };
            let mut values = vec![Observation::Unavailable; plan.conditions.len()];
            host.observe(session, plan, &mut values, &mut Default::default())
                .await;
            // Keep a still-valid report visible while owner acceptance is
            // pending. A formerly satisfied condition must still be satisfied.
            if values.len() == receipt.observations.len()
                && values.iter().zip(&receipt.observations).all(|(v, prior)| {
                    *v == Observation::Satisfied
                        || (*v == Observation::Pending && *prior == Observation::Pending)
                })
            {
                Binding::Current
            } else if values.contains(&Observation::RevisionChanged) {
                Binding::Changed
            } else {
                Binding::Unavailable
            }
        }
        Some(DeliverySource::Gitlab { .. }) => {
            let Some(host) = host else {
                return Binding::Unavailable;
            };
            if !host.delivery_access(plan).await {
                return Binding::Unavailable;
            }
            plan_binding(session, plan).await
        }
        _ => plan_binding(session, plan).await,
    }
}

async fn assess(
    session: &Session,
    host: Option<&dyn HostConditions>,
) -> status::DeliveryAssessment {
    let entries = bamboo_orchestration::delivery_targets::read(session).unwrap_or_default();
    let legacy = binding(session).await;
    let mut bindings = Vec::with_capacity(entries.len());
    for group in entries.chunks(4) {
        let mut checks = vec![];
        for entry in group {
            checks.push(checked_binding(session, &entry.receipt, host));
        }
        bindings.extend(futures::future::join_all(checks).await);
    }
    status::assess_targets(session, chrono::Utc::now(), legacy, &bindings)
}

pub async fn snapshot_with_host(
    session: &Session,
    host: Option<&dyn HostConditions>,
) -> serde_json::Value {
    use crate::model_config_helper::{parse_session_gold_config, GOLD_CONFIG_METADATA_KEY};
    use crate::runtime::goal_state::{read_goal_state, GoalRuntimeStatus};

    let status::DeliveryAssessment { mut snapshot, open } = assess(session, host).await;
    // A saved evaluation is historical. Never rewrite it, or attach it to
    // another objective, while inspecting the current evidence.
    if let Some(goal) = read_goal_state(session).filter(|goal| {
        session
            .metadata
            .get(GOLD_CONFIG_METADATA_KEY)
            .is_none_or(|raw| {
                parse_session_gold_config(Some(raw)).is_some_and(|config| {
                    config.enabled && config.effective_goal() == Some(goal.objective.as_str())
                })
            })
    }) {
        snapshot["goal_delivery_v1"] = serde_json::json!({
            "checkpoint_status": goal.status,
            "needs_reverification": goal.status == GoalRuntimeStatus::Complete && open,
        });
    }
    if let Some(review) = crate::runtime::guardian_state::review_snapshot(session) {
        snapshot["guardian_review_v1"] = review;
    }
    snapshot
}

/// Check current delivery facts without waking the owner or changing its commitments.
pub async fn delivery_open(session: &Session, host: Option<&dyn HostConditions>) -> bool {
    if !session
        .metadata
        .contains_key(bamboo_orchestration::delivery_targets::KEY)
    {
        return status::delivery_open(session, binding(session).await);
    }
    assess(session, host).await.open
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    mod guardian;

    fn run(dir: &Path, args: &[&str]) {
        assert!(std::process::Command::new("git")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .env_remove("GIT_INDEX_FILE")
            .current_dir(dir)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.test",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null"
            ])
            .args(args)
            .status()
            .unwrap()
            .success());
    }

    #[tokio::test]
    async fn checkout_change_reopens_the_goal_and_rejects_a_weaker_receipt() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path();
        let run = |args: &[&str]| run(dir, args);
        run(&["init", "-q"]);
        run(&["remote", "add", "origin", "git@github.com:owner/repo.git"]);
        run(&["commit", "-q", "--allow-empty", "-m", "first"]);
        let head = git(dir, &["rev-parse", "HEAD"]).await.unwrap();
        let mut session = Session::new("caller", "model");
        session.set_workspace_path_meta(dir.to_string_lossy().into_owned());
        session.set_last_run_status("completed");
        let mut w:bamboo_domain::ConditionWait=serde_json::from_value(json!({"delivery":true,"base":"dev","repository":"owner/repo","head":head,"deadline_ms":5000,
            "conditions":[{"kind":"ci_passed","target":"17"},{"kind":"pr_merged","target":"17"}]})).unwrap();
        let receipt = json!({"request":w,"observations":["satisfied","satisfied"],"observed_at":chrono::Utc::now(),"satisfied":true,"timed_out":false});
        session
            .metadata
            .insert(DELIVERY.into(), receipt.to_string());
        assert!(!delivery_open(&session, None).await);
        assert_eq!(snapshot(&session).await["delivery_status"], "verified");
        run(&["commit", "-q", "--allow-empty", "-m", "second"]);
        assert!(delivery_open(&session, None).await);
        let view = snapshot(&session).await;
        assert_eq!(view["delivery_status"], "completed_with_open_loops");
        assert_eq!(view["delivery"]["observations"][0], "revision_changed");
        w.conditions.pop();
        assert!(!status::retains_requirements(
            &session,
            &w,
            binding(&session).await
        ));
        run(&["checkout", "--quiet", "--detach", &head]);
        run(&[
            "remote",
            "set-url",
            "origin",
            "https://github.com/owner/different.git",
        ]);
        assert!(delivery_open(&session, None).await);
        run(&["remote", "remove", "origin"]);
        assert_eq!(binding(&session).await, Binding::Unavailable);
    }

    #[tokio::test]
    async fn restored_task_prs_revalidate_each_real_checkout_independently() {
        use bamboo_domain::{TaskItem, TaskList};
        use bamboo_orchestration::delivery_targets;
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let now = chrono::Utc::now();
        let mut owner = Session::new("owner", "local");
        owner.set_workspace_path_meta(root.to_string_lossy().into_owned());
        owner.set_last_run_status("completed");
        owner.task_list = Some(TaskList {
            session_id: owner.id.clone(),
            created_at: now,
            updated_at: now,
            title: "Ship".into(),
            items: vec![TaskItem {
                id: "ship".into(),
                ..Default::default()
            }],
        });
        for number in 1..=5 {
            let folder = format!("pr-{number}");
            let repo = if number <= 3 {
                "example/app"
            } else {
                "example/core"
            };
            let dir = root.join(&folder);
            std::fs::create_dir(&dir).unwrap();
            run(&dir, &["init", "-q"]);
            run(
                &dir,
                &[
                    "remote",
                    "add",
                    "origin",
                    &format!("https://github.com/{repo}.git"),
                ],
            );
            run(&dir, &["commit", "-q", "--allow-empty", "-m", &folder]);
            let head = git(&dir, &["rev-parse", "HEAD"]).await.unwrap();
            let plan = serde_json::from_value(json!({
                "delivery":true, "delivery_task":"ship", "deadline_ms":5000,
                "repository":repo, "checkout":folder, "head":head, "base":"dev",
                "conditions":[{"kind":"ci_passed","target":number.to_string()}]
            }))
            .unwrap();
            delivery_targets::register(&mut owner, &plan, now).unwrap();
            let proof = serde_json::from_value(json!({
                "request": plan, "observations":["satisfied"], "observed_at":now,
                "satisfied":true, "timed_out":false,
                "evidence":{"0":{"url":format!("https://github.com/{repo}/pull/{number}")}}
            }))
            .unwrap();
            delivery_targets::record(&mut owner, proof).unwrap();
        }
        let restored = serde_json::from_value(json!(owner)).unwrap();
        assert_eq!(snapshot(&restored).await["delivery_status"], "verified");
        run(
            &root.join("pr-2"),
            &["commit", "-q", "--allow-empty", "-m", "new revision"],
        );
        let changed = snapshot(&restored).await;
        assert_eq!(changed["delivery_status"], "completed_with_open_loops");
        let rows = changed["delivery_targets"].as_array().unwrap();
        assert_eq!(rows.len(), 5);
        assert_eq!(rows.iter().filter(|v| v["satisfied"] == true).count(), 4);
        assert_eq!(rows[1]["observations"][0], "revision_changed");
        assert!(rows[1].get("evidence").is_none());
        run(
            &root.join("pr-5"),
            &[
                "remote",
                "set-url",
                "origin",
                "https://github.com/example/other.git",
            ],
        );
        assert_eq!(
            snapshot(&restored).await["delivery_targets"][4]["observations"][0],
            "revision_changed"
        );
    }
}
