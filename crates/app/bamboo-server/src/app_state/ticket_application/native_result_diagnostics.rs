//! Advisory startup diagnostics for completed native Ticket results.
//! Publication always rechecks the current ledger and Child.
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;

use bamboo_config::config_store::AtomicFileStore;
use bamboo_domain::{Session, SessionKind};
use bamboo_engine::external_agents::config::LOCAL_ACTOR_AGENT_ID;
use bamboo_engine::ticket_runtime::TicketDispatchBinding;
use bamboo_engine::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY;
use bamboo_tickets::{canonical_bytes, content_hash, Assignment, Result, RuntimeReceipt};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DifferenceKind {
    Missing,
    Changed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct BlockedIdentity {
    fingerprint: String,
    fields: BTreeMap<String, DifferenceKind>,
}

#[derive(Default)]
struct Differences(BTreeMap<&'static str, (Value, Value)>);

impl Differences {
    fn compare<T: PartialEq + Serialize + ?Sized>(
        &mut self,
        name: &'static str,
        expected: &T,
        observed: &T,
    ) -> Result<()> {
        if expected != observed {
            self.0.insert(
                name,
                (
                    serde_json::to_value(expected)?,
                    serde_json::to_value(observed)?,
                ),
            );
        }
        Ok(())
    }
}

pub(super) fn identity_conflict(
    child: &Session,
    child_id: &str,
    assignment: &Assignment,
    expected: &TicketDispatchBinding,
    receipt: &RuntimeReceipt,
    actual: Option<&TicketDispatchBinding>,
) -> Result<Option<BlockedIdentity>> {
    let mut diff = Differences::default();
    let supervisor = expected.binding.supervisor_session_id.as_str();
    let field = |key: &str| child.metadata.get(key).map(String::as_str);
    diff.compare("session.kind", &SessionKind::Child, &child.kind)?;
    diff.compare("session.id", child_id, child.id.as_str())?;
    diff.compare(
        "session.parent_session_id",
        &Some(supervisor),
        &child.parent_session_id.as_deref(),
    )?;
    diff.compare(
        "session.root_session_id",
        supervisor,
        child.root_session_id.as_str(),
    )?;
    diff.compare(
        TICKET_LOCAL_PLAN_KEY,
        &Some(assignment.id.as_str()),
        &field(TICKET_LOCAL_PLAN_KEY),
    )?;
    diff.compare(
        "receipt.session_id",
        child.id.as_str(),
        receipt.session_id.as_str(),
    )?;
    diff.compare(
        "receipt.run_id",
        &Some(true),
        &(!receipt.run_id.is_empty()).then_some(true),
    )?;
    diff.compare(
        "runtime.local_task.run_id",
        &Some(receipt.run_id.as_str()),
        &field("runtime.local_task.run_id"),
    )?;
    let birth = child.created_at.to_rfc3339();
    diff.compare(
        "runtime.local_task.child_birth",
        &Some(birth.as_str()),
        &field("runtime.local_task.child_birth"),
    )?;
    diff.compare(
        "external.agent_id",
        LOCAL_ACTOR_AGENT_ID,
        field("external.agent_id").unwrap_or(LOCAL_ACTOR_AGENT_ID),
    )?;
    if let Some(actual) = actual {
        if !actual.matches_dispatch_intent(expected) {
            let before = diff.0.len();
            diff.compare("dispatch.key", &expected.dispatch_key, &actual.dispatch_key)?;
            diff.compare("dispatch.spec_hash", &expected.spec_hash, &actual.spec_hash)?;
            diff.compare(
                "dispatch.assignment_id",
                &expected.assignment_id,
                &actual.assignment_id,
            )?;
            diff.compare("dispatch.binding", &expected.binding, &actual.binding)?;
            if diff.0.len() == before {
                diff.compare("dispatch.intent", &true, &false)?;
            }
        }
        diff.compare("dispatch.receipt", &Some(receipt), &actual.receipt.as_ref())?;
        diff.compare(
            "dispatch.receipt_created_at",
            &Some(child.created_at),
            &actual.receipt_created_at,
        )?;
    } else {
        diff.compare("dispatch", &Some(true), &None)?;
    }
    if diff.0.is_empty() {
        return Ok(None);
    }
    // Keep the differing values in the digest. Operators see the field names
    // and whether evidence is missing or changed.
    let fingerprint = content_hash(&canonical_bytes(&(
        &expected.binding,
        receipt,
        child.created_at,
        &diff.0,
    ))?);
    let fields = diff
        .0
        .into_iter()
        .map(|(field, (_, observed))| {
            let kind = if observed.is_null() {
                DifferenceKind::Missing
            } else {
                DifferenceKind::Changed
            };
            (field.to_owned(), kind)
        })
        .collect();
    Ok(Some(BlockedIdentity {
        fingerprint,
        fields,
    }))
}

type Blocked = BTreeMap<String, BlockedIdentity>;

fn record(
    path: &Path,
    blocked: &Blocked,
    unconfirmed: &BTreeSet<String>,
) -> io::Result<Vec<String>> {
    let previous_bytes = match std::fs::read(path) {
        Ok(raw) => Some(raw),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    let (previous, rebuild) = match previous_bytes.as_deref() {
        None => (Blocked::new(), false),
        Some(raw) => match serde_json::from_slice::<Blocked>(raw) {
            Ok(saved) => (saved, false),
            Err(_) => {
                tracing::warn!("rebuilding unreadable native Ticket identity diagnostics");
                (Blocked::new(), true)
            }
        },
    };
    let mut current = blocked.clone();
    for id in unconfirmed {
        if let Some(value) = previous.get(id) {
            current.insert(id.clone(), value.clone());
        }
    }
    if current == previous && !rebuild {
        return Ok(Vec::new());
    }
    let changed: Vec<String> = blocked
        .iter()
        .filter(|(id, value)| previous.get(*id) != Some(*value))
        .map(|(id, _)| id.clone())
        .collect();
    let bytes = serde_json::to_vec(&current)?;
    let replaced = AtomicFileStore::new(path)
        .write_bytes_if_hash(
            &content_hash(previous_bytes.as_deref().unwrap_or_default()),
            &bytes,
        )
        .map_err(io::Error::other)?;
    if replaced {
        Ok(changed)
    } else {
        // A concurrent startup owns notifications for the same evidence.
        // Preserve its newer snapshot. Report any distinct observation.
        let latest: Blocked = serde_json::from_slice(&std::fs::read(path)?)?;
        Ok(changed
            .into_iter()
            .filter(|id| latest.get(id) != blocked.get(id))
            .collect())
    }
}

pub(super) async fn report(
    root: &Path,
    scope_id: &str,
    blocked: Blocked,
    unconfirmed: BTreeSet<String>,
) {
    let path = root
        .join("diagnostics")
        .join("native-ticket-results-v1")
        .join(format!("{}.json", content_hash(scope_id.as_bytes())));
    let write = tokio::task::spawn_blocking(move || {
        let changed = match record(&path, &blocked, &unconfirmed) {
            Ok(changed) => changed,
            Err(error) => {
                tracing::warn!(%error, "could not record native Ticket identity diagnostics");
                blocked.keys().cloned().collect()
            }
        };
        for id in changed {
            tracing::error!(
                assignment_id = %id,
                fields = ?blocked[&id].fields,
                "completed native Ticket result blocked until identity evidence changes"
            );
        }
    })
    .await;
    if let Err(error) = write {
        tracing::warn!(%error, "native Ticket identity diagnostics interrupted");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finding() -> Blocked {
        BTreeMap::from([(
            "assignment".into(),
            BlockedIdentity {
                fingerprint: content_hash(b"first"),
                fields: BTreeMap::from([(
                    "runtime.local_task.child_birth".into(),
                    DifferenceKind::Missing,
                )]),
            },
        )])
    }

    #[test]
    fn diagnostics_keep_unconfirmed_evidence_and_rearm_after_repair() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("diagnostics").join("report.json");
        let empty = BTreeSet::new();
        assert!(record(&path, &Blocked::new(), &empty).unwrap().is_empty());
        assert!(!path.exists());
        assert_eq!(record(&path, &finding(), &empty).unwrap(), ["assignment"]);
        let saved = std::fs::read(&path).unwrap();
        let transient = BTreeSet::from(["assignment".into()]);
        assert!(record(&path, &Blocked::new(), &transient)
            .unwrap()
            .is_empty());
        assert_eq!(std::fs::read(&path).unwrap(), saved);
        assert!(record(&path, &finding(), &empty).unwrap().is_empty());
        assert!(record(&path, &Blocked::new(), &empty).unwrap().is_empty());
        assert_eq!(record(&path, &finding(), &empty).unwrap(), ["assignment"]);
        std::fs::write(&path, b"partial").unwrap();
        assert_eq!(record(&path, &finding(), &empty).unwrap(), ["assignment"]);
        assert_eq!(
            serde_json::from_slice::<Blocked>(&std::fs::read(&path).unwrap()).unwrap(),
            finding()
        );
    }

    #[test]
    fn simultaneous_startup_observations_publish_one_notification() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("diagnostics").join("report.json");
        let start = std::sync::Barrier::new(4);
        let notifications = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        record(&path, &finding(), &BTreeSet::new()).unwrap()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(notifications, ["assignment"]);
    }
}
