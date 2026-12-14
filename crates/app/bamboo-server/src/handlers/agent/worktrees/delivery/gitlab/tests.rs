use super::*;

fn plan() -> ConditionWait {
    serde_json::from_value(json!({"delivery":true,"delivery_task":"ship","deadline_ms":60000,
        "delivery_v3":{"id":"mr","revision":1,"source":{"provider":"gitlab","instance":"git.example:8443/lab","project_id":73,
            "fork":{"project_id":74,"repository":"team/fork"}}},
        "repository":"org/nested/api","base":"dev","head":"a".repeat(40),
        "conditions":[{"kind":"change_merged","target":"38"}]})).unwrap()
}

#[test]
fn explicit_access_requires_every_project_and_its_namespace() {
    let w = plan();
    let config = |instance: &str, fork: &str| {
        serde_json::from_value(
            json!({instance:{"projects":{"73":"org/nested/api","74":fork},"token":"sensitive"}}),
        )
        .unwrap()
    };
    assert!(authorize(config("git.example:8443/lab", "team/fork"), &w).is_some());
    assert!(authorize(config("git.example", "team/fork"), &w).is_none());
    assert!(authorize(config("git.example:8443/lab", "team/wrong"), &w).is_none());
    assert!(bamboo_orchestration::delivery::origin_matches(
        "https://git.example:8443/lab/team/fork.git",
        &w
    ));
    assert!(!bamboo_orchestration::delivery::origin_matches(
        "https://git.example:8443/lab/org/nested/api.git",
        &w
    ));
}

#[test]
fn only_an_exact_project_iid_revision_and_merge_receipt_can_pass() {
    let w = plan();
    let at = "2026-12-13T00:00:00Z";
    let mut node = json!({"project_id":73,"target_project_id":73,"source_project_id":74,"iid":38,"sha":"a".repeat(40),
        "target_branch":"dev","created_at":at,"approved":true,"state":"opened","body":"sensitive"});
    let check = |n: &Value, k| verdict(&w, k, n, &proof(&w, k, n).unwrap());
    assert_eq!(check(&node, Kind::PrCreated), Ok(Obs::Satisfied));
    assert_eq!(
        check(&node, Kind::ReviewPassed),
        Err(Detail::ApprovalRevisionUnproven)
    );
    assert_eq!(check(&node, Kind::PrMerged), Ok(Obs::Pending));
    node["state"] = json!("closed");
    assert_eq!(check(&node, Kind::PrMerged), Ok(Obs::Failed));
    node["state"] = json!("merged");
    node["merged_at"] = json!(at);
    assert_eq!(check(&node, Kind::PrMerged), Err(Detail::MergeUnproven));
    node["squash_commit_sha"] = json!("b".repeat(40));
    assert_eq!(check(&node, Kind::PrMerged), Ok(Obs::Satisfied));
    let item = proof(&w, Kind::PrMerged, &node).unwrap();
    assert_eq!(
        item.url,
        "https://git.example:8443/lab/org/nested/api/-/merge_requests/38"
    );
    assert!(!json!(item).to_string().contains("sensitive"));
    for field in [
        "source_project_id",
        "project_id",
        "target_project_id",
        "iid",
        "sha",
        "target_branch",
    ] {
        let mut shifted = node.clone();
        shifted[field] = Value::Null;
        assert_eq!(check(&shifted, Kind::PrMerged), Ok(Obs::RevisionChanged));
    }
    assert_ne!(check(&node, Kind::IssueClosed), Ok(Obs::Satisfied));
}

#[test]
fn pipeline_and_deployment_require_exact_evidence() {
    let job = json!({"commit":{"id":"abc"},"pipeline":{"id":10},"status":"success"});
    assert_eq!(check_jobs(&json!([job]), 10, "abc"), Obs::Satisfied);
    assert_eq!(check_jobs(&json!([job]), 10, "other"), Obs::RevisionChanged);
    assert_eq!(check_jobs(&json!([]), 10, "abc"), Obs::Unavailable);
    for status in ["running", "manual", "skipped", "failed", "unknown"] {
        let mut other = job.clone();
        other["status"] = json!(status);
        assert_ne!(check_jobs(&json!([job, other]), 10, "abc"), Obs::Satisfied);
    }
    let mut w = plan();
    w.base = None;
    let k = Kind::DeploymentSucceeded;
    w.conditions[0].kind = k;
    if let DeliverySource::Gitlab {
        fork,
        environment_id,
        ..
    } = &mut w.delivery_v3.as_mut().unwrap().source
    {
        *fork = None;
        *environment_id = Some(3);
    }
    assert!(bamboo_orchestration::conditions::validate(&w).is_ok());
    let mut node = json!({"id":38,"environment":{"id":3},"status":"success","sha":"a".repeat(40)});
    let item = proof(&w, k, &node).unwrap();
    assert_eq!(verdict(&w, k, &node, &item), Ok(Obs::Satisfied));
    node["environment"]["id"] = json!(4);
    assert_eq!(
        verdict(&w, k, &node, &item),
        Err(Detail::EnvironmentMismatch)
    );
}
