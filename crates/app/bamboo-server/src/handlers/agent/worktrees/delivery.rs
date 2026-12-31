//! Resolve the same trusted workspace origin as the worktree inspector. The
//! model supplies only target numbers, never an API endpoint or a GraphQL query.
mod gitlab;
use super::{forge, git};
use bamboo_domain::{ConditionKind as Kind, ConditionWait, Observation as Obs, Session};
use serde_json::{json, Value};
use std::{
    path::Path,
    time::{Duration, Instant},
};

fn workspace(path: &str, plan: &ConditionWait) -> Option<std::path::PathBuf> {
    let dir = bamboo_orchestration::delivery_targets::checkout(Path::new(path), plan)?;
    if !dir.is_absolute() {
        return None;
    }
    let end = Instant::now() + Duration::from_secs(3);
    let matches = |args: &[&str]| {
        let output = git::command_by(&dir, args, end).ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8(output.stdout).ok())
            .flatten()
            .map(|s| s.trim().to_string())
    };
    let origin = matches(&["remote", "get-url", "origin"])?;
    if !bamboo_orchestration::delivery::origin_matches(&origin, plan) {
        return None;
    }
    if let Some(expected) = &plan.head {
        if matches(&["rev-parse", "--verify", "HEAD"])?.as_str() != expected {
            return None;
        }
    }
    Some(dir)
}

/// Require a descendant in the assigned linked checkout and verify origin
/// against the owner selection before any authenticated forge request.
pub(crate) async fn correction_head(
    checkout: &bamboo_tickets::ExecutionWorkspace,
    plan: &ConditionWait,
) -> Option<String> {
    let path = checkout.worktree.clone();
    let mut bound = plan.clone();
    let head = tokio::task::spawn_blocking(move || {
        let output = git::command_by(
            Path::new(&path),
            &["rev-parse", "--verify", "HEAD"],
            Instant::now() + Duration::from_secs(3),
        )
        .ok()?;
        if !output.status.success() {
            return None;
        }
        let head = String::from_utf8(output.stdout).ok()?.trim().to_owned();
        bound.head = Some(head.clone());
        bamboo_orchestration::conditions::validate(&bound).ok()?;
        workspace(&path, &bound)?;
        Some(head)
    })
    .await
    .ok()??;
    bamboo_engine::ticket_worker_plan::files::verify_continuation_workspace(checkout.clone())
        .await
        .ok()?;
    Some(head)
}

fn current_review(node: &Value, plan: &ConditionWait, state: &str) -> bool {
    node["latestReviews"]["nodes"]
        .as_array()
        .is_some_and(|reviews| {
            reviews.iter().any(|review| {
                review["state"] == state && review["commit"]["oid"].as_str() == plan.head.as_deref()
            })
        })
}

fn verdict(plan: &ConditionWait, kind: Kind, node: &Value) -> Obs {
    if !node.is_object() {
        return Obs::Unavailable;
    }
    if kind == Kind::IssueClosed {
        return match node["closed"].as_bool() {
            Some(true) if node["closedAt"].is_string() => Obs::Satisfied,
            Some(false) => Obs::Pending,
            _ => Obs::Unavailable,
        };
    }
    if node["headRefOid"].as_str() != plan.head.as_deref()
        || node["baseRefName"].as_str() != plan.base.as_deref()
    {
        return Obs::RevisionChanged;
    }
    match kind {
        Kind::PrCreated if node["createdAt"].is_string() => Obs::Satisfied,
        Kind::PrMerged
            if node["merged"] == true
                && node["mergedAt"].is_string()
                && node["mergeCommit"]["oid"].is_string() =>
        {
            Obs::Satisfied
        }
        Kind::PrMerged if node["state"] == "CLOSED" => Obs::Failed,
        Kind::PrMerged => Obs::Pending,
        Kind::ReviewPassed => match node["reviewDecision"].as_str() {
            // The repository decision can survive a later push. An old
            // approval cannot be reused as evidence for the requested head.
            Some("APPROVED") if current_review(node, plan, "APPROVED") => Obs::Satisfied,
            Some("CHANGES_REQUESTED") => Obs::Failed,
            _ => Obs::Pending,
        },
        Kind::CiPassed => {
            let commit = &node["commits"]["nodes"][0]["commit"];
            if commit["oid"].as_str() != plan.head.as_deref() {
                return Obs::RevisionChanged;
            }
            match commit["statusCheckRollup"]["state"].as_str() {
                Some("SUCCESS") => Obs::Satisfied,
                Some("FAILURE" | "ERROR") => Obs::Failed,
                _ => Obs::Pending,
            }
        }
        _ => Obs::Unavailable,
    }
}

fn proof(repository: &str, target: &str, kind: Kind, node: &Value) -> bamboo_domain::ForgeProof {
    let segment = if kind == Kind::IssueClosed {
        "issues"
    } else {
        "pull"
    };
    bamboo_domain::ForgeProof {
        deployment: None,
        detail: None,
        url: format!("https://github.com/{repository}/{segment}/{target}"),
        merged_at: serde_json::from_value(node["mergedAt"].clone()).ok(),
        merge_commit: node["mergeCommit"]["oid"]
            .as_str()
            .filter(|v| v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(str::to_owned),
        closed_at: serde_json::from_value(node["closedAt"].clone()).ok(),
    }
}

pub(crate) async fn configured(plan: &ConditionWait) -> bool {
    let owned = plan.clone();
    tokio::task::spawn_blocking(move || gitlab::permitted(&owned))
        .await
        .unwrap_or(false)
}

pub(crate) async fn observe(
    session: &Session,
    plan: &ConditionWait,
    values: &mut [Obs],
    evidence: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
) {
    let Some(path) = session
        .workspace_path_meta()
        .or_else(|| session.workspace.clone())
    else {
        return;
    };
    if plan.unbound()
        || (plan.delivery_v3.is_some() && bamboo_orchestration::conditions::validate(plan).is_err())
    {
        return;
    }
    let owned = plan.clone();
    let Ok(Some(_dir)) = tokio::task::spawn_blocking(move || workspace(&path, &owned)).await else {
        return;
    };
    if matches!(
        plan.source(),
        Some(bamboo_domain::DeliverySource::Gitlab { .. })
    ) {
        gitlab::observe(plan, values, evidence).await;
        return;
    }
    let reply = match github(plan).await {
        Ok(reply) => reply,
        Err(status) => {
            for (condition, value) in plan.conditions.iter().zip(values) {
                if condition.kind.forge() {
                    *value = status;
                }
            }
            return;
        }
    };
    let repo = &reply["data"]["repository"];
    for (i, c) in plan
        .conditions
        .iter()
        .enumerate()
        .filter(|(_, c)| c.kind.forge())
    {
        let node = if c.kind == Kind::IssueClosed {
            &repo[format!("i{i}")]
        } else {
            &repo["pr"]
        };
        values[i] = verdict(plan, c.kind, node);
        let Some(repo) = plan.repository.as_deref() else {
            continue;
        };
        let item = proof(repo, &c.target, c.kind, node);
        if values[i] == Obs::Satisfied
            && ((c.kind == Kind::PrMerged
                && (item.merged_at.is_none() || item.merge_commit.is_none()))
                || (c.kind == Kind::IssueClosed && item.closed_at.is_none()))
        {
            values[i] = Obs::Unavailable;
        }
        evidence.insert(i, item);
    }
}

/// Read a single GitHub snapshot. The same bounded query feeds waits and
/// coding handoffs. Neither path requests arbitrary review or check text.
async fn github(plan: &ConditionWait) -> Result<Value, Obs> {
    let Some((owner, repo)) = plan.repository.as_deref().and_then(|r| r.split_once('/')) else {
        return Err(Obs::Unavailable);
    };
    let Ok(Some(token)) = tokio::task::spawn_blocking(forge::credential_token).await else {
        return Err(Obs::Unavailable);
    };
    let mut query = String::from(
        "query($owner:String!, $repo:String!){repository(owner:$owner,name:$repo){nameWithOwner ",
    );
    let mut pr = false;
    for (i, c) in plan
        .conditions
        .iter()
        .enumerate()
        .filter(|(_, c)| c.kind.forge())
    {
        let Ok(number) = c.target.parse::<i32>() else {
            return Err(Obs::Unavailable);
        };
        if c.kind == Kind::IssueClosed {
            query.push_str(&format!("i{i}:issue(number:{number}){{closed closedAt}} "));
        } else if !pr {
            query.push_str(&format!("pr:pullRequest(number:{number})"));
            query.push_str("{number state isDraft headRefName headRepository{nameWithOwner} createdAt headRefOid baseRefName merged mergedAt mergeCommit{oid} reviewDecision latestReviews(first:50){nodes{state commit{oid}}} commits(last:1){nodes{commit{oid statusCheckRollup{state}}}}} ");
            pr = true;
        }
    }
    query.push_str("}}");
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .redirect(reqwest::redirect::Policy::none())
        .build()
    else {
        return Err(Obs::Unavailable);
    };
    let result = client
        .post("https://api.github.com/graphql")
        .bearer_auth(token)
        .header("User-Agent", "bamboo-delivery")
        .json(&json!({"query":query,"variables":{"owner":owner,"repo":repo}}))
        .send()
        .await;
    let mut response = result.map_err(|_| Obs::Pending)?;
    if response.status().is_server_error()
        || response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS
    {
        return Err(Obs::Pending);
    }
    if !response.status().is_success() {
        return Err(Obs::Unavailable);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Obs::Unavailable)? {
        if bytes.len() + chunk.len() > 64 * 1024 {
            return Err(Obs::Unavailable);
        }
        bytes.extend_from_slice(&chunk);
    }
    let Ok(reply) = serde_json::from_slice::<Value>(&bytes) else {
        return Err(Obs::Unavailable);
    };
    if reply.get("errors").is_some() {
        return Err(Obs::Unavailable);
    }
    Ok(reply)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChangeChecks {
    pub ci: Obs,
    pub review: Obs,
    pub approval_required: bool,
}

/// A correction can only follow the original branch of an open, non-draft
/// PR. A carried-over request for changes is no more current than an old vote.
pub(crate) fn change_checks(
    plan: &ConditionWait,
    branch: &str,
    reply: &Value,
) -> Result<ChangeChecks, Obs> {
    let repo = &reply["data"]["repository"];
    let node = &repo["pr"];
    let same_repo = |value: &Value| {
        value
            .as_str()
            .zip(plan.repository.as_deref())
            .is_some_and(|(actual, expected)| actual.eq_ignore_ascii_case(expected))
    };
    if !node.is_object() || node["state"] != "OPEN" || node["isDraft"] != false {
        return Err(Obs::Unavailable);
    }
    if !same_repo(&repo["nameWithOwner"])
        || !same_repo(&node["headRepository"]["nameWithOwner"])
        || node["number"].as_u64().map(|v| v.to_string()).as_ref()
            != plan.conditions.first().map(|c| &c.target)
        || node["headRefName"] != branch
    {
        return Err(Obs::RevisionChanged);
    }
    let ci = verdict(plan, Kind::CiPassed, node);
    if ci == Obs::RevisionChanged {
        return Err(ci);
    }
    let mut review = verdict(plan, Kind::ReviewPassed, node);
    if review == Obs::Failed && !current_review(node, plan, "CHANGES_REQUESTED") {
        review = Obs::Pending;
    }
    Ok(ChangeChecks {
        ci,
        review,
        approval_required: review == Obs::Pending && !node["reviewDecision"].is_null(),
    })
}

pub(crate) async fn observe_change(
    plan: &ConditionWait,
    branch: &str,
) -> Result<ChangeChecks, Obs> {
    change_checks(plan, branch, &github(plan).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn evidence_carries_exact_merge_and_issue_times_without_arbitrary_response_text() {
        let now = "2026-12-12T09:00:00Z";
        let node = json!({"mergedAt":now,"mergeCommit":{"oid":"a".repeat(40)},"body":"secret"});
        let merged = proof("owner/repo", "15", Kind::PrMerged, &node);
        let value = json!(merged);
        assert_eq!(value["url"], "https://github.com/owner/repo/pull/15");
        assert_eq!(value["mergedAt"], now);
        assert!(!value.to_string().contains("secret"));
        let issue = proof(
            "owner/repo",
            "27",
            Kind::IssueClosed,
            &json!({"closedAt":now}),
        );
        assert_eq!(json!(issue)["closedAt"], now);
    }
    #[test]
    fn the_current_pr_head_and_the_checks_commit_must_both_match() {
        let sha = "a".repeat(40);
        let plan=serde_json::from_value(json!({"deadline_ms":5000,"conditions":[{"kind":"ci_passed","target":"42"}],"head":sha,"base":"dev","repository":"example/repo"})).unwrap();
        let mut node = json!({"headRefOid":sha,"baseRefName":"dev","createdAt":"now","merged":false,"commits":{"nodes":[{"commit":{"oid":sha,"statusCheckRollup":{"state":"SUCCESS"}}}]}});
        assert_eq!(verdict(&plan, Kind::PrCreated, &node), Obs::Satisfied);
        assert_eq!(verdict(&plan, Kind::PrMerged, &node), Obs::Pending);
        assert_eq!(verdict(&plan, Kind::CiPassed, &node), Obs::Satisfied);
        node["reviewDecision"] = json!("APPROVED");
        node["latestReviews"] =
            json!({"nodes":[{"state":"APPROVED","commit":{"oid":"b".repeat(40)}}]});
        assert_eq!(verdict(&plan, Kind::ReviewPassed, &node), Obs::Pending);
        node["latestReviews"]["nodes"][0]["commit"]["oid"] = json!(sha);
        assert_eq!(verdict(&plan, Kind::ReviewPassed, &node), Obs::Satisfied);
        node["commits"]["nodes"][0]["commit"]["oid"] = json!("b".repeat(40));
        assert_eq!(verdict(&plan, Kind::CiPassed, &node), Obs::RevisionChanged);
        node["headRefOid"] = json!("b".repeat(40));
        assert_eq!(verdict(&plan, Kind::PrMerged, &node), Obs::RevisionChanged);
    }
}
