//! Review a mechanical change. Only the owner can decide whether the second
//! request was a correction. No tool result text or model label proves a fix.
use super::{Experience, GuardedReflection, LearningKind, MemoryScope, MemoryStore};
use crate::{
    memory_store::shadow::{exchanges, Turn},
    response_format::repaired_payload,
};
use bamboo_domain::{
    storage::{RepairCase, RepairRunner},
    Session,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::io;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceKind {
    RawJson,
    GoRepair,
    RustRepair,
    TypescriptRepair,
}

/// Bound to the store and saved transcript that produced the preview.
/// The request texts stay private until a separate opt-in classification.
pub struct EvidenceReview<'a> {
    store: &'a MemoryStore,
    session: &'a Session,
    scope: MemoryScope,
    procedure: Experience,
    kind: EvidenceKind,
    revision: String,
    preview: Value,
    inputs: (&'a str, &'a str),
}

impl EvidenceReview<'_> {
    pub fn preview(&self) -> Value {
        json!({"revision":self.revision, "candidate":self.preview})
    }

    pub fn matches(&self, revision: &str) -> bool {
        self.revision == revision
    }

    pub fn kind(&self) -> EvidenceKind {
        self.kind
    }

    pub fn inputs(&self) -> (&str, &str) {
        self.inputs
    }

    /// The trusted caller must obtain explicit owner approval on the current
    /// snapshot. A nomination is never an approval or an observation.
    pub async fn propose(
        self,
        revision: &str,
        confirm: EvidenceKind,
    ) -> io::Result<GuardedReflection> {
        if !self.matches(revision) || confirm != self.kind {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.store
            .submit_pending(
                self.scope,
                self.session.root_mode_birth_token(),
                self.procedure,
            )
            .await
    }
}

fn hash(input: &str) -> [u8; 32] {
    Sha256::digest(input).into()
}

fn test_call(turn: &Turn<'_>, runner: RepairRunner, digest: [u8; 32]) -> Option<usize> {
    let (index, call) = turn
        .steps
        .iter()
        .enumerate()
        .flat_map(|(i, m)| m.tool_calls.iter().flatten().map(move |c| (i, c)))
        .find(|(_, c)| hash(&c.id) == digest)?;
    let args: Value = serde_json::from_str(&call.function.arguments).ok()?;
    (call.function.name == "exec_command" && RepairRunner::from_input(&args) == Some(runner))
        .then_some(index)
}

// A native receipt binds the running tests and source snapshots. A matched
// pair of saved turns alone cannot prove that a command really ran.
fn matches_repair(turn: &Turn<'_>, case: &RepairCase, section: Option<[u8; 32]>) -> bool {
    case.section == section
        && case.task == hash(&turn.request.id)
        && case.before != case.after
        && matches!(case.changed_files, Some(1..=RepairCase::MAX_CHANGED_FILES))
        && (case.runner == RepairRunner::Go || case.changed_files == Some(1))
        && matches!((test_call(turn, case.runner, case.failed_call), test_call(turn, case.runner, case.passed_call)),
            (Some(red), Some(green)) if red < green)
}

fn procedure(runner: RepairRunner) -> (EvidenceKind, Experience) {
    let (kind, language, trigger) = match runner {
        RepairRunner::Go => (EvidenceKind::GoRepair, "Go", "go test"),
        RepairRunner::Rust => (EvidenceKind::RustRepair, "Rust", "cargo test"),
        RepairRunner::Typescript => (EvidenceKind::TypescriptRepair, "TypeScript", "node --test"),
    };
    (kind, Experience {
        kind: LearningKind::Procedure,
        title: format!("Verify {language} regression fixes against unchanged tests"),
        content: format!(
            "When correcting a {language} package regression, reproduce the failing test before editing source. Rerun the unchanged suite and verify that the regression and passing controls all pass."
        ),
        triggers: vec![trigger.into(), format!("{} regression", language.to_ascii_lowercase())],
    })
}

impl MemoryStore {
    /// Pass only host-read receipts for this project and session generation.
    /// Never accept receipts, procedures or transcript fragments over the wire.
    pub fn review_evidence<'a>(
        &'a self,
        session: &'a Session,
        cases: &[RepairCase],
    ) -> Option<EvidenceReview<'a>> {
        let section = self.store.section.as_ref();
        let scope = if section.is_some() {
            MemoryScope::Section
        } else {
            MemoryScope::Project
        };
        if !self.allows_preview_scope(session, scope) {
            return None;
        }
        let snapshot = exchanges(session)?;
        for pair in snapshot.turns.windows(2).rev() {
            let (first, second) = (&pair[0], &pair[1]);
            if first.end != second.start {
                continue;
            }
            let mut receipts = cases
                .iter()
                .filter(|c| matches_repair(second, c, section.map(|s| hash(s.as_str()))));
            let receipt = receipts.next();
            let json_change = repaired_payload(&first.reply.content, &second.reply.content);
            let (kind, procedure) = match (receipt, json_change) {
                (Some(case), None) if receipts.next().is_none() => procedure(case.runner),
                (None, Some(rule)) => (
                    EvidenceKind::RawJson,
                    Experience {
                        kind: LearningKind::Procedure,
                        title: rule.title.into(),
                        content: rule.instruction.into(),
                        triggers: rule.triggers,
                    },
                ),
                _ => continue,
            };
            let preview = json!({
                "project":session.project_id_meta(),"section":section,"scope":scope.as_str(),
                "kind":kind,"request_index":first.start,"correction_index":second.start,
                "changed_files":receipt.and_then(|r|r.changed_files),
                "title":procedure.title,"instruction":procedure.content,"triggers":procedure.triggers,
            });
            let binding = json!([
                "correction-evidence-v1",
                snapshot.revision,
                preview,
                receipt
            ]);
            let revision = format!("{:x}", Sha256::digest(binding.to_string()));
            return Some(EvidenceReview {
                store: self,
                session,
                scope,
                procedure,
                kind,
                revision,
                preview,
                inputs: (&first.request.content, &second.request.content),
            });
        }
        None
    }
}
