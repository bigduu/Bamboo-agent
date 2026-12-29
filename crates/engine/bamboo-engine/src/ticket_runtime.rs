//! Host-only Ticket dispatch over canonical SessionInbox activation. Runtime
//! evidence lives in the existing Child control plane, never in Worker JSON.
use std::sync::Arc;

use bamboo_domain::{Session, SessionAuthorityIdentity, SessionKind, Storage};
use bamboo_tickets::{
    canonical_bytes, content_hash, AssignmentState, Authority, DispatchSpec, Error, Operation,
    Principal, Result, RuntimeReceipt, ScopeBinding, SubmissionFacts, TicketService, WorkState,
};
use serde::{Deserialize, Serialize};

use crate::execution::spawn::SessionInboxRuntimeBinding;

pub use bamboo_domain::session::inbox::TICKET_DISPATCH_KEY;

pub(crate) fn is_managed_work_root(session: &Session) -> bool {
    session.kind == SessionKind::Root && session.metadata.contains_key(TICKET_DISPATCH_KEY)
}
pub mod links;
pub mod managed;
mod result;
pub use result::{
    checkpoint_owned_task_stop, checkpoint_owned_ticket_stop, checkpoint_ticket_result,
    question_terminal_call_id,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TicketDispatchBinding {
    pub dispatch_key: String,
    pub spec_hash: String,
    pub assignment_id: String,
    pub binding: ScopeBinding,
    /// Immutable Host request ceiling, retained in canonical Child metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<u32>,
    /// Host reasoning selection frozen when a Work Child is created.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub highest_reasoning: bool,
    pub receipt: Option<RuntimeReceipt>,
    pub receipt_created_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl TicketDispatchBinding {
    /// The Ticket ledger fixes these fields at dispatch. The Host freezes the
    /// execution policy at Child creation and records the receipt at admission.
    pub fn matches_dispatch_intent(&self, expected: &Self) -> bool {
        self.dispatch_key == expected.dispatch_key
            && self.spec_hash == expected.spec_hash
            && self.assignment_id == expected.assignment_id
            && self.binding == expected.binding
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DispatchObservation {
    Missing,
    Pending {
        session_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        first_input: Option<bamboo_domain::ObserverSupervisedRootInput>,
    },
    Admitted {
        receipt: RuntimeReceipt,
    },
    Terminal {
        receipt: RuntimeReceipt,
        terminal_status: String,
    },
    OutcomeUnknown {
        receipt: Option<RuntimeReceipt>,
        reason: String,
    },
}

pub fn ticket_child_id(dispatch_key: &str) -> String {
    format!("ticket-{}", &content_hash(dispatch_key.as_bytes())[..32])
}

/// Storage's strict Root reader validates its Supervisor proof/runtime sidecar.
/// No model/client scope token is accepted as authority.
pub async fn verified_scope_binding(
    storage: &dyn Storage,
    supervisor_id: &str,
) -> Result<(ScopeBinding, Session)> {
    let supervisor = storage
        .load_root_authority(supervisor_id)
        .await?
        .ok_or_else(|| Error::ScopeDenied("Supervisor missing".into()))?;
    let SessionAuthorityIdentity::Supervisor { incarnation_id } = supervisor.authority_identity
    else {
        return Err(Error::ScopeDenied("canonical Supervisor required".into()));
    };
    let Some(orchestration_revision) = supervisor.supervisor_orchestration_revision() else {
        return Err(Error::ScopeDenied(
            "Supervisor orchestration authority required".into(),
        ));
    };
    let binding = ScopeBinding {
        scope_id: format!("supervisor/{incarnation_id}"),
        supervisor_session_id: supervisor.id.clone(),
        binding_revision: orchestration_revision,
    };
    Ok((binding, supervisor))
}

/// Existing Work keeps its sealed binding revision across thinking-mode changes.
/// Only the strict canonical Supervisor reader can authorize that same namespace;
/// a different incarnation, Supervisor id or a zero revision remains denied.
pub async fn verified_scope_binding_for_service(
    storage: &dyn Storage,
    service: &TicketService,
    supervisor_id: &str,
) -> Result<(ScopeBinding, Session)> {
    let (expected, supervisor) = verified_scope_binding(storage, supervisor_id).await?;
    let actual = service.published_binding()?;
    if actual.scope_id != expected.scope_id
        || actual.supervisor_session_id != expected.supervisor_session_id
        || actual.binding_revision == 0
    {
        return Err(Error::ScopeDenied(
            "Supervisor scope binding changed".into(),
        ));
    }
    Ok((actual, supervisor))
}

pub fn dispatch_binding(
    service: &TicketService,
    key: &str,
    spec: &DispatchSpec,
) -> Result<TicketDispatchBinding> {
    let (_, snapshot) = service.published()?;
    let intent = snapshot
        .intents
        .get(key)
        .ok_or_else(|| Error::InvalidTransition("dispatch intent missing".into()))?;
    let spec_hash = content_hash(&canonical_bytes(spec)?);
    if snapshot.binding != spec.binding || intent.spec_hash != spec_hash {
        return Err(Error::IdempotencyConflict);
    }
    Ok(TicketDispatchBinding {
        dispatch_key: key.into(),
        spec_hash,
        assignment_id: spec.assignment_id.clone(),
        binding: snapshot.binding,
        max_rounds: None,
        highest_reasoning: false,
        receipt: None,
        receipt_created_at: None,
    })
}

pub fn require_dispatch_permission(
    service: &TicketService,
    dispatch: &TicketDispatchBinding,
) -> Result<()> {
    if service.health() != bamboo_tickets::Health::Writable {
        return Err(Error::AuthorityUnavailable(
            "dispatch requires writable authority".into(),
        ));
    }
    let (_, snapshot) = service.published()?;
    let assignment = snapshot
        .assignments
        .get(&dispatch.assignment_id)
        .ok_or_else(|| Error::ScopeDenied("Assignment missing".into()))?;
    let work = &snapshot.tickets[&assignment.work_id];
    if assignment.process_stopped
        || snapshot.binding != dispatch.binding
        || snapshot
            .intents
            .get(&dispatch.dispatch_key)
            .is_none_or(|i| i.spec_hash != dispatch.spec_hash)
        || assignment.dispatch_key != dispatch.dispatch_key
        || assignment.authority_epoch != snapshot.authority_epoch
        || work.generation != assignment.generation
        || work.contract_revision != assignment.contract_revision
        || work.active_assignment.as_deref() != Some(&assignment.id)
        || work.state != WorkState::Active
        || !matches!(
            assignment.state,
            AssignmentState::DispatchPending | AssignmentState::Admitted | AssignmentState::Running
        )
    {
        return Err(Error::ScopeDenied(
            "dispatch permission is stale or inactive".into(),
        ));
    }
    Ok(())
}

pub fn read_dispatch(session: &Session) -> Result<Option<TicketDispatchBinding>> {
    session
        .metadata
        .get(TICKET_DISPATCH_KEY)
        .map(|raw| {
            if raw.len() > 4096 {
                return Err(Error::ScopeDenied("dispatch binding exceeds limit".into()));
            }
            Ok(serde_json::from_str(raw)?)
        })
        .transpose()
}

/// Read the retained execution named by a ledger submission. The model never
/// supplies a Session identity or a file path to this storage boundary.
pub async fn load_handoff_session(
    storage: &dyn Storage,
    facts: &SubmissionFacts,
) -> Result<Option<Session>> {
    let receipt = &facts.submission.runtime;
    if facts.managed_intent.is_none()
        && receipt.session_id != ticket_child_id(&receipt.dispatch_key)
    {
        return Ok(None);
    }
    let Some(session) = storage
        .load_execution_admission_snapshot(&receipt.session_id)
        .await?
    else {
        return Ok(None);
    };
    let Some(dispatch) = read_dispatch(&session)? else {
        return Ok(None);
    };
    if let Some(intent) = &facts.managed_intent {
        let exact = dispatch.binding == facts.binding
            && dispatch.assignment_id == facts.assignment.id
            && dispatch.dispatch_key == receipt.dispatch_key
            && dispatch.spec_hash == receipt.spec_hash
            && dispatch.receipt.is_none()
            && bamboo_orchestration::managed_work::terminal_reply(intent, receipt, &session)?
                .is_some();
        return Ok(exact.then_some(session));
    }
    let exact = session.kind == SessionKind::Child
        && session.id == receipt.session_id
        && session.parent_session_id.as_deref() == Some(&facts.binding.supervisor_session_id)
        && session.root_session_id == facts.binding.supervisor_session_id
        && dispatch.binding == facts.binding
        && dispatch.assignment_id == facts.assignment.id
        && dispatch.dispatch_key == receipt.dispatch_key
        && dispatch.spec_hash == receipt.spec_hash
        && dispatch.receipt.as_ref() == Some(receipt)
        && dispatch.receipt_created_at == Some(session.created_at);
    Ok(exact.then_some(session))
}

/// Ticket owns this child's result/recovery lifecycle. A short Supervisor turn
/// must not acquire the ordinary SubAgent orphan wait on its behalf. Inspect
/// the canonical Host control plane; a model label or a cached replica cannot
/// confer this exemption. Explicit SubAgent waits keep their existing policy.
/// This classifies the durable owner, not a model action: parent thinking-mode
/// changes must not transfer an independent Work child into orphan cleanup.
/// Final model operations still validate their complete original generation.
pub(crate) async fn is_independent_ticket_child(
    storage: &dyn Storage,
    parent: &Session,
    child_id: &str,
) -> bool {
    // The exemption requires both identities to be the same Supervisor.
    // An ordinary parent cannot qualify. Avoid reacquiring the parent
    // maintenance lock for each of its children under the resume lock.
    if !matches!(
        parent.authority_identity,
        SessionAuthorityIdentity::Supervisor { .. }
    ) || parent.kind != SessionKind::Root
        || parent.parent_session_id.is_some()
        || parent.root_session_id != parent.id
    {
        return false;
    }
    let Ok((binding, canonical_parent)) = verified_scope_binding(storage, &parent.id).await else {
        return false;
    };
    if canonical_parent.created_at != parent.created_at
        || canonical_parent.authority_identity != parent.authority_identity
    {
        return false;
    }
    let Ok(Some(child)) = storage.load_runtime_control_plane(child_id).await else {
        return false;
    };
    let Ok(Some(dispatch)) = read_dispatch(&child) else {
        return false;
    };
    child.kind == SessionKind::Child
        && child.parent_session_id.as_deref() == Some(parent.id.as_str())
        && child.parent_created_at == Some(parent.created_at)
        && child.root_session_id == parent.id
        && child.id == ticket_child_id(&dispatch.dispatch_key)
        && !dispatch.dispatch_key.is_empty()
        && !dispatch.assignment_id.is_empty()
        && dispatch.binding.scope_id == binding.scope_id
        && dispatch.binding.supervisor_session_id == binding.supervisor_session_id
        && dispatch.binding.binding_revision > 0
        && child
            .metadata
            .get(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            == Some(&dispatch.assignment_id)
}

pub async fn query_dispatch(
    storage: &dyn Storage,
    service: &TicketService,
    key: &str,
    spec: &DispatchSpec,
) -> Result<DispatchObservation> {
    let expected = dispatch_binding(service, key, spec)?;
    let (binding, _) = verified_scope_binding_for_service(
        storage,
        service,
        &expected.binding.supervisor_session_id,
    )
    .await?;
    if binding != expected.binding {
        return Err(Error::ScopeDenied("Supervisor binding changed".into()));
    }
    if let Some(target) = &spec.managed_root {
        let session_id = target
            .session_id()
            .map_err(|error| Error::ScopeDenied(error.into()))?;
        let (_, snapshot) = service.published()?;
        let assignment = &snapshot.assignments[&spec.assignment_id];
        let intent = &snapshot.intents[key];
        let unknown = |reason: &str| DispatchObservation::OutcomeUnknown {
            receipt: assignment.runtime.clone(),
            reason: reason.into(),
        };
        let Some(root) = storage.load_runtime_control_plane(&session_id).await? else {
            return Ok(
                if assignment.runtime.is_none()
                    && require_dispatch_permission(service, &expected).is_ok()
                {
                    DispatchObservation::Missing
                } else {
                    unknown("canonical managed Root unavailable")
                },
            );
        };
        if !bamboo_orchestration::managed_work::matches_root(target, spec, &root) {
            return Ok(unknown("canonical managed Root identity changed"));
        }
        let current_dispatch = read_dispatch(&root)?;
        if current_dispatch.as_ref() != Some(&expected) {
            return Ok(
                if current_dispatch.is_none()
                    && assignment.runtime.is_none()
                    && target
                        .existing
                        .as_ref()
                        .is_some_and(|target| target.matches_checkpoint(&root))
                    && require_dispatch_permission(service, &expected).is_ok()
                {
                    DispatchObservation::Missing
                } else {
                    unknown("canonical managed Root dispatch changed")
                },
            );
        }
        return Ok(match (&intent.managed_admission, &assignment.runtime) {
            (None, None) if require_dispatch_permission(service, &expected).is_ok() => {
                if matches!(
                    root.last_run_status().as_deref(),
                    Some("completed" | "error" | "cancelled" | "timeout" | "skipped")
                ) && target
                    .existing
                    .as_ref()
                    .is_none_or(|target| target.has_new_execution(&root))
                {
                    unknown("managed Root finished without a confirmed Work admission")
                } else {
                    DispatchObservation::Pending {
                        session_id,
                        first_input: None,
                    }
                }
            }
            (Some(admission), Some(receipt)) if admission.target_created_at == root.created_at => {
                if assignment.process_stopped {
                    DispatchObservation::Terminal {
                        receipt: receipt.clone(),
                        terminal_status: match assignment.state {
                            AssignmentState::Submitted => "completed",
                            AssignmentState::Cancelled => "cancelled",
                            AssignmentState::Failed => "error",
                            _ => "stopped",
                        }
                        .into(),
                    }
                } else if assignment.state == AssignmentState::OutcomeUnknown {
                    unknown("managed Work outcome is unconfirmed")
                } else {
                    DispatchObservation::Admitted {
                        receipt: receipt.clone(),
                    }
                }
            }
            _ => unknown("managed Root lifetime or admission is unconfirmed"),
        });
    }
    let child = storage
        .load_runtime_control_plane(&ticket_child_id(key))
        .await?;
    let Some(child) = child else {
        return Ok(
            if require_dispatch_permission(service, &expected).is_ok()
                && service.published()?.1.assignments[&spec.assignment_id]
                    .runtime
                    .is_none()
            {
                DispatchObservation::Missing
            } else {
                DispatchObservation::OutcomeUnknown {
                    receipt: None,
                    reason: "canonical dispatch evidence unavailable".into(),
                }
            },
        );
    };
    let actual = read_dispatch(&child)?
        .ok_or_else(|| Error::ScopeDenied("Child lacks dispatch binding".into()))?;
    if !actual.matches_dispatch_intent(&expected)
        || child.kind != SessionKind::Child
        || child.parent_session_id.as_deref() != Some(&binding.supervisor_session_id)
        || child
            .metadata
            .get(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            != Some(&expected.assignment_id)
    {
        return Err(Error::ScopeDenied(
            "canonical Child dispatch changed".into(),
        ));
    }
    if let Some(receipt) = actual.receipt {
        if receipt.dispatch_key != key
            || receipt.spec_hash != actual.spec_hash
            || receipt.session_id != child.id
            || receipt.run_id.is_empty()
            || actual.receipt_created_at != Some(child.created_at)
        {
            return Err(Error::ScopeDenied(
                "canonical receipt identity changed".into(),
            ));
        }
        let snapshot = service.published()?.1;
        if snapshot.assignments[&spec.assignment_id].runtime.as_ref() != Some(&receipt) {
            return Ok(DispatchObservation::OutcomeUnknown {
                receipt: Some(receipt),
                reason: "Runtime receipt prepared but Ticket admission not confirmed".into(),
            });
        }
        if snapshot.assignments[&spec.assignment_id].state == AssignmentState::OutcomeUnknown {
            // Startup may mark the Session's abandoned runner as an error.
            // That display status cannot prove the old OS process stopped or
            // reconcile its effects, so preserve the authoritative quarantine.
            return Ok(DispatchObservation::OutcomeUnknown {
                receipt: Some(receipt),
                reason: "Ticket attempt requires Runtime stop/result reconciliation".into(),
            });
        }
        let status = child.last_run_status();
        if let Some(status @ ("completed" | "error" | "timeout" | "cancelled" | "skipped")) =
            status.as_deref()
        {
            return Ok(DispatchObservation::Terminal {
                receipt,
                terminal_status: status.into(),
            });
        }
        if require_dispatch_permission(service, &expected).is_err() {
            return Ok(DispatchObservation::OutcomeUnknown {
                receipt: Some(receipt),
                reason: "old writer or revoked execution; reconciliation required".into(),
            });
        }
        Ok(DispatchObservation::Admitted { receipt })
    } else if require_dispatch_permission(service, &expected).is_ok()
        && child.last_run_status().as_deref() == Some("pending")
    {
        Ok(DispatchObservation::Pending {
            session_id: child.id,
            first_input: None,
        })
    } else {
        Ok(DispatchObservation::OutcomeUnknown {
            receipt: None,
            reason: "dispatch has no confirmed run receipt".into(),
        })
    }
}

fn actual_with_receipt(
    expected: &TicketDispatchBinding,
    receipt: &RuntimeReceipt,
    created_at: chrono::DateTime<chrono::Utc>,
) -> TicketDispatchBinding {
    TicketDispatchBinding {
        receipt: Some(receipt.clone()),
        receipt_created_at: Some(created_at),
        ..expected.clone()
    }
}

/// Called after canonical activation registration, before sending any RunSpec.
/// The Host receipt is committed first; an uncertain Ticket publication blocks
/// execution. No lease or Worker event can supply the Run identity.
pub async fn admit_ticket_run(
    service: &Arc<TicketService>,
    runtime: &SessionInboxRuntimeBinding,
    session: &mut Session,
    run_id: &str,
) -> Result<()> {
    let dispatch = read_dispatch(session)?
        .ok_or_else(|| Error::ScopeDenied("dispatch binding missing".into()))?;
    require_dispatch_permission(service, &dispatch)?;
    let (binding, _) = verified_scope_binding_for_service(
        runtime.storage.as_ref(),
        service,
        &dispatch.binding.supervisor_session_id,
    )
    .await?;
    if binding != dispatch.binding || !runtime.router.owns_run(&session.id, run_id).await {
        return Err(Error::ScopeDenied(
            "canonical activation ownership changed".into(),
        ));
    }
    let store = runtime.parent_question_lock.as_ref().ok_or_else(|| {
        Error::AuthorityUnavailable("canonical write coordinator unavailable".into())
    })?;
    let receipt = RuntimeReceipt {
        dispatch_key: dispatch.dispatch_key.clone(),
        spec_hash: dispatch.spec_hash.clone(),
        session_id: session.id.clone(),
        run_id: run_id.into(),
    };
    let saved = store
        .mutate_runtime_session_and_publish(
            &session.id,
            || None,
            |latest| {
                let current = read_dispatch(latest)?
                    .ok_or_else(|| Error::ScopeDenied("canonical dispatch missing".into()))?;
                let mut comparable = current.clone();
                comparable.receipt = None;
                comparable.receipt_created_at = None;
                let mut expected = dispatch.clone();
                expected.receipt = None;
                expected.receipt_created_at = None;
                if latest.created_at != session.created_at
                    || latest.parent_session_id != session.parent_session_id
                    || latest.kind != SessionKind::Child
                    || comparable != expected
                    || current.receipt.as_ref().is_some_and(|r| r != &receipt)
                    || current.receipt.is_some()
                        && current.receipt_created_at != Some(latest.created_at)
                {
                    return Err(Error::ScopeDenied(
                        "dispatch birth or receipt changed".into(),
                    ));
                }
                if current.receipt.is_none() {
                    latest.metadata.insert(
                        TICKET_DISPATCH_KEY.into(),
                        serde_json::to_string(&actual_with_receipt(
                            &dispatch,
                            &receipt,
                            latest.created_at,
                        ))?,
                    );
                    latest.metadata_version =
                        latest.metadata_version.checked_add(1).ok_or_else(|| {
                            Error::AuthorityUnavailable("metadata revision overflow".into())
                        })?;
                }
                Ok::<_, Error>(())
            },
            |_| {},
        )
        .await??
        .ok_or_else(|| Error::ScopeDenied("canonical Child missing".into()))?;
    // Preserve the same Host-owned receipt in the eventual final checkpoint.
    session.metadata.insert(
        TICKET_DISPATCH_KEY.into(),
        saved.metadata[TICKET_DISPATCH_KEY].clone(),
    );
    session.metadata_version = saved.metadata_version;
    let authority = Authority::from_verified_host(dispatch.binding, Principal::Runtime);
    execute_runtime_command(
        service,
        &authority,
        &format!("runtime-admit/{}", dispatch.dispatch_key),
        vec![
            Operation::Admitted {
                assignment_id: dispatch.assignment_id.clone(),
                receipt,
            },
            Operation::Running {
                assignment_id: dispatch.assignment_id.clone(),
            },
        ],
    )?;
    // A restarted writer may only replay a historical receipt. It must not
    // inherit the old Worker's run permission from that receipt.
    crate::ticket_worker_plan::TicketWorkerPlan::from_runtime_receipt(
        service.clone(),
        &dispatch.assignment_id,
    )?;
    Ok(())
}

pub(crate) use bamboo_orchestration::managed_work::execute_runtime_command;

#[cfg(test)]
mod tests;
