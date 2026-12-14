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
    node["deployable"] = json!({"id":25,"finished_at":"2026-12-12T10:00:00Z"});
    let evidence = json!(proof(&w, k, &node).unwrap());
    assert_eq!(evidence["deployment"]["jobId"], 25);
    assert_eq!(evidence["deployment"]["finishedAt"], "2026-12-12T10:00:00Z");
    node["project_id"] = json!(999);
    assert_eq!(verdict(&w, k, &node, &item), Ok(Obs::RevisionChanged));
    node["project_id"] = json!(73);
    if let DeliverySource::Gitlab {
        artifact_sha256, ..
    } = &mut w.delivery_v3.as_mut().unwrap().source
    {
        *artifact_sha256 = Some("b".repeat(64));
    }
    assert!(bamboo_orchestration::conditions::validate(&w).is_ok());
    assert_eq!(
        verdict(&w, k, &node, &item),
        Err(Detail::ArtifactDigestUnproven)
    );
    node["environment"]["id"] = json!(4);
    assert_eq!(
        verdict(&w, k, &node, &item),
        Err(Detail::EnvironmentMismatch)
    );
}

// Only the test can replace the Host's HTTPS origin. Keep the actual client,
// headers, path prefix, redirect policy, limits and response decoding.
async fn loopback() -> (wiremock::MockServer, Api) {
    let server = wiremock::MockServer::start().await;
    let access = Access {
        projects: [(73, "org/nested/api".into()), (74, "team/fork".into())].into(),
        token: Some("fixture-only".into()),
    };
    let mut api = Api::new("git.example:8443/lab", access).unwrap();
    assert_eq!(api.endpoint, "https://git.example:8443/lab");
    api.endpoint = format!("{}/lab", server.uri());
    (server, api)
}

#[tokio::test]
async fn fork_jobs_use_source_project_but_approvals_use_target_and_cannot_attest_a_sha() {
    use wiremock::{
        matchers::{header, method, path, query_param},
        Mock, ResponseTemplate,
    };
    let (server, api) = loopback().await;
    let mut w = plan();
    let mut review = w.conditions[0].clone();
    review.kind = Kind::ReviewPassed;
    w.conditions[0].kind = Kind::CiPassed;
    w.conditions.push(review);
    assert!(bamboo_orchestration::conditions::validate(&w).is_ok());
    let head = "a".repeat(40);
    for (route, body) in [
        (
            "73",
            json!({"id":73,"path_with_namespace":"org/nested/api"}),
        ),
        ("74", json!({"id":74,"path_with_namespace":"team/fork"})),
        (
            "73/merge_requests/38",
            json!({"iid":38,"project_id":73,"target_project_id":73,
            "source_project_id":74,"state":"opened","sha":head,"target_branch":"dev",
            "head_pipeline":{"project_id":74,"id":13,"sha":head,"status":"success"}}),
        ),
        (
            "74/pipelines/13/jobs",
            json!([{"pipeline":{"id":13},"commit":{"id":head},"status":"success"}]),
        ),
        (
            "73/merge_requests/38/approval_state",
            json!({"rules":[{"approvals_required":1,"approved":true}]}),
        ),
    ] {
        let mut request = Mock::given(method("GET"))
            .and(path(format!("/lab/api/v4/projects/{route}")))
            .and(header("PRIVATE-TOKEN", "fixture-only"));
        if route.ends_with("/jobs") {
            request = request.and(query_param("per_page", "100"));
        }
        request
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
    }
    let mut values = [Obs::Pending; 2];
    let mut proof = BTreeMap::new();
    fetch(&api, &w, &mut values, &mut proof).await.unwrap();
    assert_eq!(values, [Obs::Satisfied, Obs::Unavailable]);
    assert_eq!(proof[&1].detail, Some(Detail::ApprovalRevisionUnproven));
    assert!(!json!(proof).to_string().contains("fixture-only"));
    assert_eq!(server.received_requests().await.unwrap().len(), 5);
}

#[tokio::test]
async fn redirects_never_forward_a_token_and_rate_limits_are_instance_local() {
    use wiremock::{matchers::path, Mock, ResponseTemplate};
    let (server, api) = loopback().await;
    let (other, independent) = loopback().await;
    Mock::given(path("/lab/api/v4/projects/73"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", other.uri()))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/lab/api/v4/projects/74"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "300"))
        .expect(1)
        .mount(&server)
        .await;
    assert_eq!(api.get(99, "").await, Err(Detail::AccessUnavailable));
    assert_eq!(api.get(73, "").await, Err(Detail::AccessUnavailable));
    assert!(other.received_requests().await.unwrap().is_empty());
    assert_eq!(api.get(74, "").await, Err(Detail::RateLimited));
    assert_eq!(api.get(73, "").await, Err(Detail::RateLimited));
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    Mock::given(path("/lab/api/v4/projects/73"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id":73,"path_with_namespace":"org/nested/api"})),
        )
        .expect(1)
        .mount(&other)
        .await;
    independent.check_project(73).await.unwrap();
    limits().lock().unwrap().remove(&api.endpoint);
}
