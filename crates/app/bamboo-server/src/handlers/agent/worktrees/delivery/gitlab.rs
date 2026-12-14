//! Read-only GitLab REST adapter. The Host chooses the instance and admitted
//! projects independently of both the local remote and the model request.
use super::*;
use bamboo_domain::{DeliveryDetail as Detail, DeliverySource, ForgeProof};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Access {
    projects: BTreeMap<u64, String>,
    token: Option<String>,
}
type Config = BTreeMap<String, Access>;

fn authorize(mut config: Config, plan: &ConditionWait) -> Option<Access> {
    let DeliverySource::Gitlab {
        instance,
        project_id,
        fork,
        ..
    } = plan.source()?
    else {
        return None;
    };
    let access = config.remove(instance)?;
    if access.projects.get(project_id) != plan.repository.as_ref()
        || fork
            .as_ref()
            .is_some_and(|f| access.projects.get(&f.project_id) != Some(&f.repository))
    {
        return None;
    }
    Some(access)
}

pub(super) fn permitted(plan: &ConditionWait) -> bool {
    configured(plan).is_some()
}

fn configured(plan: &ConditionWait) -> Option<Access> {
    let path = std::path::PathBuf::from(std::env::var_os("BAMBOO_GITLAB_DELIVERY_CONFIG")?);
    if !path.is_absolute() {
        return None;
    }
    let meta = path.symlink_metadata().ok()?;
    if !meta.is_file() || meta.len() > 256 * 1024 {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return None;
        }
    }
    authorize(
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()?,
        plan,
    )
}

struct Api {
    client: reqwest::Client,
    endpoint: String,
    access: Access,
}

fn limits() -> &'static Mutex<BTreeMap<String, Instant>> {
    static LIMITS: OnceLock<Mutex<BTreeMap<String, Instant>>> = OnceLock::new();
    LIMITS.get_or_init(Default::default)
}

impl Api {
    fn new(instance: &str, access: Access) -> reqwest::Result<Self> {
        let builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .redirect(reqwest::redirect::Policy::none());
        #[cfg(test)]
        let builder = builder.no_proxy();
        Ok(Self {
            client: builder.build()?,
            endpoint: format!("https://{instance}"),
            access,
        })
    }

    async fn get(&self, project: u64, suffix: &str) -> Result<Value, Detail> {
        if !self.access.projects.contains_key(&project) {
            return Err(Detail::AccessUnavailable);
        }
        if limits()
            .lock()
            .unwrap()
            .get(&self.endpoint)
            .is_some_and(|t| *t > Instant::now())
        {
            return Err(Detail::RateLimited);
        }
        let mut request = self.client.get(format!(
            "{}/api/v4/projects/{project}{suffix}",
            self.endpoint
        ));
        if let Some(token) = self.access.token.as_deref() {
            request = request.header("PRIVATE-TOKEN", token);
        }
        let mut response = request
            .send()
            .await
            .map_err(|_| Detail::AccessUnavailable)?;
        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let seconds = response
                .headers()
                .get("retry-after")
                .and_then(|h| h.to_str().ok()?.parse::<u64>().ok())
                .unwrap_or(60)
                .clamp(1, 86400);
            let mut gates = limits().lock().unwrap();
            gates.retain(|_, t| *t > Instant::now());
            let until = Instant::now() + Duration::from_secs(seconds);
            gates
                .entry(self.endpoint.clone())
                .and_modify(|t| *t = (*t).max(until))
                .or_insert(until);
            return Err(Detail::RateLimited);
        }
        if !response.status().is_success()
            || response
                .headers()
                .get("x-next-page")
                .is_some_and(|h| !h.is_empty())
        {
            return Err(Detail::AccessUnavailable);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| Detail::AccessUnavailable)?
        {
            if bytes.len() + chunk.len() > 512 * 1024 {
                return Err(Detail::AccessUnavailable);
            }
            bytes.extend_from_slice(&chunk)
        }
        serde_json::from_slice(&bytes).map_err(|_| Detail::AccessUnavailable)
    }

    async fn check_project(&self, id: u64) -> Result<(), Detail> {
        let node = self.get(id, "").await?;
        if node["id"] != id
            || node["path_with_namespace"].as_str()
                != self.access.projects.get(&id).map(String::as_str)
        {
            return Err(Detail::AccessUnavailable);
        }
        Ok(())
    }
}

fn stamp(v: &Value) -> Option<chrono::DateTime<chrono::Utc>> {
    serde_json::from_value(v.clone()).ok()
}
fn commit(v: &Value) -> Option<String> {
    v.as_str()
        .filter(|s| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_owned)
}
fn state(status: &Value) -> Obs {
    match status.as_str() {
        Some("success") => Obs::Satisfied,
        Some("failed" | "canceled" | "skipped") => Obs::Failed,
        Some(
            "created"
            | "pending"
            | "running"
            | "blocked"
            | "manual"
            | "preparing"
            | "scheduled"
            | "waiting_for_resource",
        ) => Obs::Pending,
        _ => Obs::Unavailable,
    }
}

fn check_jobs(jobs: &Value, pipeline: u64, head: &str) -> Obs {
    let Some(jobs) = jobs.as_array().filter(|v| !v.is_empty() && v.len() < 100) else {
        return Obs::Unavailable;
    };
    let mut status = Obs::Satisfied;
    for job in jobs {
        if job["pipeline"]["id"] != pipeline || job["commit"]["id"] != head {
            return Obs::RevisionChanged;
        }
        match state(&job["status"]) {
            Obs::Satisfied => {}
            Obs::Pending => status = Obs::Pending,
            result => return result,
        }
    }
    status
}

async fn checks(
    api: &Api,
    mr: &Value,
    head: &str,
    source: u64,
    target: u64,
) -> Result<Obs, Detail> {
    let row = &mr["head_pipeline"];
    let id = row["id"]
        .as_u64()
        .filter(|v| *v > 0)
        .ok_or(Detail::PipelineMissing)?;
    let project = row["project_id"]
        .as_u64()
        .filter(|p| *p == source || *p == target)
        .ok_or(Detail::PipelineRevisionUnproven)?;
    // Merged results and merge trains may refer to a synthetic commit.
    if row["sha"] != head {
        return Err(Detail::PipelineRevisionUnproven);
    }
    let result = state(&row["status"]);
    if result != Obs::Satisfied {
        return Ok(result);
    }
    let jobs = api
        .get(project, &format!("/pipelines/{id}/jobs?per_page=100"))
        .await?;
    Ok(check_jobs(&jobs, id, head))
}

fn proof(plan: &ConditionWait, kind: Kind, node: &Value) -> Option<ForgeProof> {
    let DeliverySource::Gitlab { instance, .. } = plan.source()? else {
        return None;
    };
    let object = match kind {
        Kind::DeploymentSucceeded => "deployments",
        Kind::IssueClosed => "issues",
        _ => "merge_requests",
    };
    let url = format!(
        "https://{instance}/{}/-/{object}/{}",
        plan.repository.as_ref()?,
        plan.conditions.first()?.target
    );
    Some(ForgeProof {
        url,
        detail: None,
        deployment: (kind == Kind::DeploymentSucceeded).then(|| bamboo_domain::DeploymentProof {
            job_id: node["deployable"]["id"].as_u64().filter(|id| *id > 0),
            finished_at: stamp(&node["finished_at"])
                .or_else(|| stamp(&node["deployable"]["finished_at"])),
        }),
        merged_at: stamp(&node["merged_at"]),
        closed_at: stamp(&node["closed_at"]),
        merge_commit: commit(&node["merge_commit_sha"])
            .or_else(|| commit(&node["squash_commit_sha"])),
    })
}

fn verdict(
    plan: &ConditionWait,
    kind: Kind,
    node: &Value,
    proof: &ForgeProof,
) -> Result<Obs, Detail> {
    let Some(DeliverySource::Gitlab {
        project_id,
        fork,
        environment_id,
        artifact_sha256,
        ..
    }) = plan.source()
    else {
        return Err(Detail::AccessUnavailable);
    };
    let n = plan.conditions[0]
        .target
        .parse::<u64>()
        .map_err(|_| Detail::AccessUnavailable)?;
    if kind == Kind::DeploymentSucceeded {
        if node["id"] != n
            || node["sha"].as_str() != plan.head.as_deref()
            || node.get("project_id").is_some_and(|id| id != project_id)
            || node["deployable"]["commit"]
                .get("id")
                .is_some_and(|sha| sha.as_str() != plan.head.as_deref())
        {
            return Ok(Obs::RevisionChanged);
        }
        if node["environment"]["id"].as_u64() != *environment_id || environment_id.is_none() {
            return Err(Detail::EnvironmentMismatch);
        }
        let status = state(&node["status"]);
        // GitLab can identify a deployment and its job. A commit or job ID
        // cannot attest which binary the job actually deployed.
        if artifact_sha256.is_some() && status == Obs::Satisfied {
            return Err(Detail::ArtifactDigestUnproven);
        }
        return Ok(status);
    }
    if node["iid"] != n || node["project_id"] != *project_id {
        return Ok(Obs::RevisionChanged);
    }
    if kind == Kind::IssueClosed {
        return Ok(match node["state"].as_str() {
            Some("closed") if proof.closed_at.is_some() => Obs::Satisfied,
            Some("opened") => Obs::Pending,
            _ => Obs::Unavailable,
        });
    }
    if node["target_project_id"] != *project_id
        || node["source_project_id"] != fork.as_ref().map_or(*project_id, |f| f.project_id)
        || node["sha"].as_str() != plan.head.as_deref()
        || node["target_branch"].as_str() != plan.base.as_deref()
    {
        return Ok(Obs::RevisionChanged);
    }
    match kind {
        Kind::PrCreated if stamp(&node["created_at"]).is_some() => Ok(Obs::Satisfied),
        Kind::PrMerged => match node["state"].as_str() {
            Some("merged") if proof.merged_at.is_some() && proof.merge_commit.is_some() => {
                Ok(Obs::Satisfied)
            }
            Some("closed") => Ok(Obs::Failed),
            Some("opened" | "locked") => Ok(Obs::Pending),
            _ => Err(Detail::MergeUnproven),
        },
        // Neither approval_state nor approved_by attests to a particular commit.
        Kind::ReviewPassed => Err(Detail::ApprovalRevisionUnproven),
        Kind::CiPassed => Ok(Obs::Pending),
        _ => Ok(Obs::Unavailable),
    }
}

async fn fetch(
    api: &Api,
    plan: &ConditionWait,
    values: &mut [Obs],
    evidence: &mut BTreeMap<usize, ForgeProof>,
) -> Result<(), Detail> {
    let Some(DeliverySource::Gitlab {
        project_id, fork, ..
    }) = plan.source()
    else {
        return Err(Detail::AccessUnavailable);
    };
    api.check_project(*project_id).await?;
    if let Some(f) = fork {
        api.check_project(f.project_id).await?
    }
    let first = &plan.conditions[0];
    let object = match first.kind {
        Kind::IssueClosed => "issues",
        Kind::DeploymentSucceeded => "deployments",
        _ => "merge_requests",
    };
    let path = format!("/{object}/{}", first.target);
    let node = api.get(*project_id, &path).await?;
    for (i, (c, value)) in plan.conditions.iter().zip(values.iter_mut()).enumerate() {
        let mut item = proof(plan, c.kind, &node).ok_or(Detail::AccessUnavailable)?;
        let mut result = verdict(plan, c.kind, &node, &item);
        if c.kind == Kind::CiPassed && result == Ok(Obs::Pending) {
            result = checks(
                api,
                &node,
                plan.head.as_deref().unwrap_or_default(),
                fork.as_ref().map_or(*project_id, |f| f.project_id),
                *project_id,
            )
            .await;
        }
        if result == Err(Detail::ApprovalRevisionUnproven) {
            result = match api
                .get(*project_id, &format!("{path}/approval_state"))
                .await
            {
                Ok(info)
                    if info["rules"].as_array().is_some_and(|rules| {
                        rules.iter().any(|r| {
                            r["approvals_required"].as_u64().is_some_and(|v| v > 0)
                                && r["approved"] == false
                        })
                    }) =>
                {
                    Ok(Obs::Pending)
                }
                Ok(_) => Err(Detail::ApprovalRevisionUnproven),
                Err(e) => Err(e),
            }
        }
        *value = resolve(result, &mut item);
        evidence.insert(i, item);
    }
    Ok(())
}

fn resolve(result: Result<Obs, Detail>, item: &mut ForgeProof) -> Obs {
    match result {
        Ok(v) => v,
        Err(e) => {
            item.detail = Some(e);
            if e == Detail::RateLimited {
                Obs::Pending
            } else {
                Obs::Unavailable
            }
        }
    }
}

pub(super) async fn observe(
    plan: &ConditionWait,
    values: &mut [Obs],
    evidence: &mut BTreeMap<usize, ForgeProof>,
) {
    let Some(DeliverySource::Gitlab { instance, .. }) = plan.source() else {
        return;
    };
    let request = plan.clone();
    let Ok(Some(access)) = tokio::task::spawn_blocking(move || configured(&request)).await else {
        return;
    };
    let Ok(api) = Api::new(instance, access) else {
        return;
    };
    if let Err(error) = fetch(&api, plan, values, evidence).await {
        for (i, (c, v)) in plan.conditions.iter().zip(values).enumerate() {
            if let Some(mut item) = proof(plan, c.kind, &Value::Null) {
                *v = resolve(Err(error), &mut item);
                evidence.insert(i, item);
            }
        }
    }
}

#[cfg(test)]
mod tests;
