//! A persisted observation request contains identifiers and predicates only.
//! It cannot contain a command, URL, credential or caller-supplied result.
use super::{DeliveryDetail, DeliveryRequirement};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitMode {
    Any,
    #[default]
    All,
    Quorum,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionKind {
    TaskReady,
    TaskCompleted,
    ChildCompleted,
    /// Stored waits from the removed board may be decoded, never admitted.
    #[serde(
        alias = "worker_changed",
        alias = "ticket_accepted",
        alias = "ticket_changed",
        alias = "approval_resolved",
        alias = "question_answered",
        alias = "artifact_verified",
        alias = "report_passed"
    )]
    Retired,
    ProcessExited,
    ProcessSucceeded,

    #[serde(alias = "change_created")]
    PrCreated,
    #[serde(alias = "checks_passed")]
    CiPassed,
    ReviewPassed,
    #[serde(alias = "change_merged")]
    PrMerged,
    IssueClosed,
    DeploymentSucceeded,
}

impl ConditionKind {
    pub fn forge(self) -> bool {
        matches!(
            self,
            Self::PrCreated
                | Self::CiPassed
                | Self::ReviewPassed
                | Self::PrMerged
                | Self::IssueClosed
                | Self::DeploymentSucceeded
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WaitCondition {
    pub kind: ConditionKind,
    pub target: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionWait {
    #[serde(default)]
    pub mode: WaitMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quorum: Option<usize>,
    pub deadline_ms: u64,
    pub conditions: Vec<WaitCondition>,
    #[serde(default)]
    pub delivery: bool,
    /// Optional task-scoped PR commitment. Legacy single plans omit both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_task: Option<String>,
    /// Strict version discriminator. Older hosts reject the whole target set
    /// on an unknown requirement rather than accepting its GitHub subset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_v3: Option<Box<DeliveryRequirement>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Observation {
    Satisfied,
    Pending,
    Failed,
    Unavailable,
    RevisionChanged,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeploymentProof {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForgeProof {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment: Option<DeploymentProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<DeliveryDetail>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merged_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merge_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitReceipt {
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub evidence: std::collections::BTreeMap<usize, ForgeProof>,
    pub request: ConditionWait,
    pub observations: Vec<Observation>,
    pub observed_at: chrono::DateTime<chrono::Utc>,
    pub timed_out: bool,
    pub satisfied: bool,
}
