//! Recheck the local binding at use time. No GitHub calls, credential
//! operations or process execution for non-forge receipts.
use bamboo_domain::{Session, WaitReceipt};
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
    let Some(repo) = plan.repository.as_deref() else {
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
        if !status::repository_matches(&origin, repo) {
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

pub async fn snapshot(session: &Session) -> serde_json::Value {
    let entries = bamboo_orchestration::delivery_targets::read(session).unwrap_or_default();
    let legacy = binding(session).await;
    let mut bindings = Vec::with_capacity(entries.len());
    for group in entries.chunks(4) {
        let mut checks = vec![];
        for entry in group {
            checks.push(plan_binding(session, &entry.receipt.request));
        }
        bindings.extend(futures::future::join_all(checks).await);
    }
    status::checked_targets(session, chrono::Utc::now(), legacy, &bindings)
}

pub(crate) async fn delivery_open(session: &Session) -> bool {
    if !session
        .metadata
        .contains_key(bamboo_orchestration::delivery_targets::KEY)
    {
        return status::delivery_open(session, binding(session).await);
    }
    matches!(
        snapshot(session).await["delivery_status"].as_str(),
        Some("awaiting_evidence" | "completed_with_open_loops")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[tokio::test]
    async fn checkout_change_reopens_the_goal_and_rejects_a_weaker_receipt() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path();
        let run = |args: &[&str]| {
            assert!(std::process::Command::new("git")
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
                .success())
        };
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
        assert!(!delivery_open(&session).await);
        assert_eq!(snapshot(&session).await["delivery_status"], "verified");
        run(&["commit", "-q", "--allow-empty", "-m", "second"]);
        assert!(delivery_open(&session).await);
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
        assert!(delivery_open(&session).await);
        run(&["remote", "remove", "origin"]);
        assert_eq!(binding(&session).await, Binding::Unavailable);
    }
}
