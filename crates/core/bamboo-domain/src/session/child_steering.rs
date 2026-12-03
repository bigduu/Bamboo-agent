//! Durable identity and phases of a direct parent's interrupt-then-deliver call.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ActorActivationFence, Session, SessionKind, MAX_SESSION_PEER_MESSAGE_BYTES};

// The existing SubAgent tool argument ceiling also covers draft-only messages.
const MAX_DRAFT_MESSAGE_BYTES: usize = 256 * 1024;
const MAX_CALL_BYTES: usize = 4096;
pub const CHILD_STEERING_PREDECESSOR_CHANGED: &str =
    "Child steering predecessor changed before Inbox publication";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildSteeringKey {
    pub parent_id: String,
    pub parent_created_at: DateTime<Utc>,
    pub child_id: String,
    pub child_created_at: DateTime<Utc>,
    pub tool_call_id: String,
}

impl ChildSteeringKey {
    pub fn capture(parent: &Session, child: &Session, tool_call_id: &str) -> Option<Self> {
        (child.kind == SessionKind::Child
            && parent.id != child.id
            && parent.root_session_id == child.root_session_id
            && child.parent_session_id.as_deref() == Some(parent.id.as_str())
            && child
                .parent_created_at
                .map_or(parent.created_at <= child.created_at, |birth| {
                    birth == parent.created_at
                })
            && !tool_call_id.trim().is_empty()
            && tool_call_id.len() <= MAX_CALL_BYTES)
            .then(|| Self {
                parent_id: parent.id.clone(),
                parent_created_at: parent.created_at,
                child_id: child.id.clone(),
                child_created_at: child.created_at,
                tool_call_id: tool_call_id.to_owned(),
            })
    }

    pub fn matches_sessions(&self, parent: &Session, child: &Session) -> bool {
        Self::capture(parent, child, &self.tool_call_id).as_ref() == Some(self)
    }

    pub fn operation_id(&self) -> String {
        steering_digest(&("child-steering/v1", self))
    }

    pub fn draft_message_id(&self) -> String {
        format!("child-steering-{}", self.operation_id())
    }
}

/// An application-layer request using the caller's original tool occurrence.
#[derive(Clone, Copy)]
pub struct ChildSteeringInput<'a> {
    pub tool_call_id: &'a str,
    pub message: &'a str,
    pub auto_run: bool,
    pub wait_if_queued: bool,
}

impl ChildSteeringInput<'_> {
    pub fn validate(self) -> Result<(), &'static str> {
        let limit = if self.auto_run {
            MAX_SESSION_PEER_MESSAGE_BYTES
        } else {
            MAX_DRAFT_MESSAGE_BYTES
        };
        if self.message.trim().is_empty() || self.message.len() > limit {
            return Err("Child steering message is empty or exceeds the delivery limit");
        }
        if self.tool_call_id.trim().is_empty() || self.tool_call_id.len() > MAX_CALL_BYTES {
            return Err("Child steering call identity is invalid");
        }
        Ok(())
    }

    fn fingerprint(self) -> String {
        steering_digest(&(self.message, self.auto_run, self.wait_if_queued))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildSteeringFailure {
    TargetChanged,
    StopUnconfirmed,
    DeliveryUnconfirmed,
}

impl ChildSteeringFailure {
    pub fn guidance(self) -> &'static str {
        match self {
            Self::TargetChanged => {
                "Inspect the current Child and submit a fresh follow-up if it is still needed."
            }
            Self::StopUnconfirmed => {
                "Inspect the original Child run before requesting another interruption."
            }
            Self::DeliveryUnconfirmed => {
                "Inspect the Child transcript and Inbox before resubmitting the follow-up."
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildSteeringPhase {
    Accepted { message: String },
    Stopped { message: String },
    Delivered { receipt: serde_json::Value },
    Failed { reason: ChildSteeringFailure },
}

impl ChildSteeringPhase {
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Accepted { .. } | Self::Stopped { .. })
    }

    pub fn message(&self) -> Option<&str> {
        match self {
            Self::Accepted { message } | Self::Stopped { message } => Some(message),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildSteeringRecord {
    schema_version: u32,
    request_sha256: String,
    pub key: ChildSteeringKey,
    pub predecessor_run_id: String,
    pub predecessor_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predecessor_actor: Option<ActorActivationFence>,
    pub auto_run: bool,
    pub wait_if_queued: bool,
    pub phase: ChildSteeringPhase,
}

impl ChildSteeringRecord {
    pub fn accept(
        key: ChildSteeringKey,
        predecessor_run_id: String,
        predecessor_generation: u64,
        predecessor_actor: Option<ActorActivationFence>,
        input: ChildSteeringInput<'_>,
    ) -> Result<Self, &'static str> {
        input.validate()?;
        let record = Self {
            schema_version: 1,
            request_sha256: input.fingerprint(),
            key,
            predecessor_run_id,
            predecessor_generation,
            predecessor_actor,
            auto_run: input.auto_run,
            wait_if_queued: input.wait_if_queued,
            phase: ChildSteeringPhase::Accepted {
                message: input.message.to_owned(),
            },
        };
        record.validate()?;
        Ok(record)
    }

    pub fn matches_input(&self, input: ChildSteeringInput<'_>) -> bool {
        self.key.tool_call_id == input.tool_call_id && self.request_sha256 == input.fingerprint()
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.schema_version != 1
            || self.key.parent_id.is_empty()
            || self.key.parent_id == self.key.child_id
            || self.key.child_id.is_empty()
            || self.key.tool_call_id.trim().is_empty()
            || self.key.tool_call_id.len() > MAX_CALL_BYTES
            || self.predecessor_run_id.trim().is_empty()
            || self.predecessor_run_id.len() > MAX_CALL_BYTES
            || self.predecessor_actor.as_ref().is_some_and(|fence| {
                fence.actor_id != self.key.child_id || fence.run_id != self.predecessor_run_id
            })
            || self.request_sha256.len() != 64
            || !self
                .request_sha256
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err("Invalid Child steering record");
        }
        if let ChildSteeringPhase::Delivered { receipt } = &self.phase {
            if receipt["child_session_id"].as_str() != Some(self.key.child_id.as_str())
                || !receipt["status"].is_string()
                || receipt.get("message").is_some()
            {
                return Err("Invalid Child steering receipt");
            }
        }
        if let Some(message) = self.phase.message() {
            let input = ChildSteeringInput {
                tool_call_id: &self.key.tool_call_id,
                message,
                auto_run: self.auto_run,
                wait_if_queued: self.wait_if_queued,
            };
            input.validate()?;
            if !self.matches_input(input) {
                return Err("Child steering record input no longer matches its digest");
            }
        }
        Ok(())
    }

    pub fn same_operation(&self, replacement: &Self) -> bool {
        self.key == replacement.key
            && self.request_sha256 == replacement.request_sha256
            && self.predecessor_run_id == replacement.predecessor_run_id
            && self.predecessor_generation == replacement.predecessor_generation
            && self.predecessor_actor == replacement.predecessor_actor
            && self.auto_run == replacement.auto_run
            && self.wait_if_queued == replacement.wait_if_queued
    }
}

fn steering_digest(value: &impl Serialize) -> String {
    let bytes = serde_json::to_vec(value).expect("Child steering identity is serializable");
    hex::encode(Sha256::digest(bytes))
}
