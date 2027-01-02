//! Process-local observations of one Ready policy installation. These are
//! neither a dispatch receipt nor a means to read or change the retry store.
use super::{ReadyBlockKind, ReadyReconcile, ReadyWorkPolicy, ReadyWorkScheduler};
use std::sync::{Arc, Weak};
use tokio::time::Instant;

/// Opaque identity for a single installation, including across identical reinstalls.
pub struct ReadyPolicyObserver(pub(super) Weak<ReadyWorkPolicy>);

/// Nonblocking policy view. An empty list means the last completed pass saw
/// no per-Work issues. A pass can stop at a pending intent before visiting all
/// grants. No observation establishes execution, progress, or permission.
pub struct ReadyPolicyStatus {
    pub active: bool,
    pub admission_issues: Option<Vec<ReadyAdmissionIssue>>,
}

impl ReadyWorkScheduler {
    /// Read activity and admission together. Never wait for a full native queue.
    /// Only the installing caller can correlate a report to its policy revision.
    pub fn policy_status(
        &self,
        observer: Option<&ReadyPolicyObserver>,
    ) -> Option<ReadyPolicyStatus> {
        let state = self.state.try_lock().ok()?;
        let active = state
            .as_ref()
            .filter(|p| !p.revoked.is_cancelled() && Instant::now() < p.expires);
        let admission_issues = active.zip(observer).and_then(|(installed, observer)| {
            if observer.0.ptr_eq(&Arc::downgrade(&installed.policy)) {
                installed.admission_issues.clone()
            } else {
                None
            }
        });
        Some(ReadyPolicyStatus {
            active: active.is_some(),
            admission_issues,
        })
    }
}

/// Allowlisted projection. In particular, a Host error may contain sensitive
/// paths or arbitrary provider text and must never be serialized here.
#[derive(Clone, serde::Serialize)]
pub struct ReadyAdmissionIssue {
    work_id: String,
    #[serde(flatten)]
    detail: Detail,
}

#[derive(Clone, serde::Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Detail {
    Blocked {
        kind: ReadyBlockKind,
        next_action: &'static str,
    },
    Deferred {
        attempts: u8,
        next_check_at_ms: u64,
        next_action: &'static str,
    },
}

/// The public reconcile result still selects a single report. Keep the other
/// observed failures even when a different Work wins dispatch in this pass.
#[derive(Default)]
pub(super) struct AdmissionPass {
    pub(super) first: Option<ReadyReconcile>,
    issues: Vec<ReadyAdmissionIssue>,
}

impl AdmissionPass {
    pub(super) fn record(&mut self, report: ReadyReconcile) {
        self.observe(&report);
        self.first.get_or_insert(report);
    }

    pub(super) fn finish(mut self, result: &ReadyReconcile) -> Vec<ReadyAdmissionIssue> {
        // Immediate dispatch failures can bypass record(). An aggregate result
        // may instead repeat a previously recorded block or pending wait.
        if let ReadyReconcile::Blocked { work_id, .. } | ReadyReconcile::Deferred { work_id, .. } =
            result
        {
            if !self.issues.iter().any(|issue| &issue.work_id == work_id) {
                self.observe(result);
            }
        }
        self.issues
    }

    fn observe(&mut self, report: &ReadyReconcile) {
        let (work_id, detail) = match report {
            ReadyReconcile::Blocked { work_id, kind, .. } => (
                work_id,
                Detail::Blocked {
                    kind: *kind,
                    next_action: match kind {
                        ReadyBlockKind::Configuration => "review_configuration",
                        ReadyBlockKind::Permission => "review_authorization",
                        ReadyBlockKind::Resource => "review_resources",
                        ReadyBlockKind::Transient => "review_retry_budget",
                        ReadyBlockKind::OutcomeUnknown => "reconcile_original_receipt",
                    },
                },
            ),
            ReadyReconcile::Deferred {
                work_id,
                attempts,
                next_check_at_ms,
                ..
            } => (
                work_id,
                Detail::Deferred {
                    attempts: *attempts,
                    next_check_at_ms: *next_check_at_ms,
                    next_action: "wait_for_scheduled_check",
                },
            ),
            _ => return,
        };
        self.issues.push(ReadyAdmissionIssue {
            work_id: work_id.clone(),
            detail,
        });
    }
}
