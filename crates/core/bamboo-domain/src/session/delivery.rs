//! Inputs identify requirements. Only the Host can attach observations.
use serde::{Deserialize, Serialize};

pub const DELIVERY_WATCH_HINT: &str = "runtime.delivery_watch_v3";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryRequirement {
    /// Unique inside the owning task, including before a change has a number.
    pub id: String,
    pub revision: u32,
    pub source: DeliverySource,
    #[serde(default)]
    pub background: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case", deny_unknown_fields)]
pub enum DeliverySource {
    /// An observation of a resource already owned by the invoking session.
    Host {},
    Github {},
    Gitlab {
        /// Host and optional port / path prefix. Never a request URL.
        instance: String,
        project_id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fork: Option<DeliveryFork>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        environment_id: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        artifact_sha256: Option<String>,
    },
    Ticket {
        submission: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sha256: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        report: Option<ReportRequirement>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryFork {
    pub project_id: u64,
    pub repository: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportRequirement {
    pub head: String,
    pub tests: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryDetail {
    PipelineMissing,
    PipelineRevisionUnproven,
    ApprovalRevisionUnproven,
    AccessUnavailable,
    RateLimited,
    MergeUnproven,
    EnvironmentMismatch,
    ArtifactDigestUnproven,
}

impl super::ConditionWait {
    pub fn source(&self) -> Option<&DeliverySource> {
        self.delivery_v3.as_deref().map(|v| &v.source)
    }

    pub fn unbound(&self) -> bool {
        self.delivery_v3.is_some() && self.conditions.iter().any(|c| c.target == "unbound")
    }
}
