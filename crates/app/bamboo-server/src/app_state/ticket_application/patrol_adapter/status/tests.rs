use super::*;
use bamboo_orchestration::patrol::{
    Advice, Checkpoint, Diagnosis, DiagnosticRecord, Incident, IncidentId, OperationId,
    OperationKind, Reason,
};

fn stored() -> StoredCheckpoint {
    let scope = Scope {
        project_id: "project".into(),
        work_id: "work".into(),
        assignment_id: "assignment".into(),
        generation: 1,
        authority_epoch: 1,
    };
    let id = IncidentId {
        scope: scope.clone(),
        progress_sequence: 0,
    };
    StoredCheckpoint {
        version: 1,
        checkpoint: Checkpoint {
            scope,
            cursor: 4,
            source_revision: 4,
            last_check_ms: 100,
            next_check_ms: 200,
            incident: Some(Incident {
                id: id.clone(),
                reason: Reason::EvidenceUnknown,
                opened_at_ms: 98,
                opened_cursor: 4,
                source_revision: 4,
                attempts: 1,
                last_diagnostic_cursor: 4,
                last_diagnostic_evidence_revision: Some(4),
                pending_settlement: None,
                pending_settlement_usage: None,
                phase: Phase::Open,
                escalation: None,
                last_diagnosis: Some(DiagnosticRecord {
                    operation: OperationId {
                        incident: id,
                        kind: OperationKind::Diagnostic(1),
                    },
                    source_revision: 4,
                    through_cursor: 4,
                    at_ms: 99,
                    diagnosis: Diagnosis {
                        advice: Advice::Observe,
                        evidence: vec!["PRIVATE_EVIDENCE_BODY".into()],
                        uncertain: true,
                        note: "PRIVATE_MODEL_NOTE".into(),
                    },
                }),
            }),
        },
    }
}

#[test]
fn saved_decision_keeps_the_original_observation_boundaries_after_later_checks() {
    use bamboo_orchestration::patrol::SupervisorReason;

    for (facts, state) in [(8, "available"), (9, "stale")] {
        let mut sample = stored();
        let cp = &mut sample.checkpoint;
        cp.last_check_ms = 150;
        cp.cursor = 12;
        cp.source_revision = 8;
        let incident = cp.incident.as_mut().unwrap();
        incident.opened_at_ms = 60;
        incident.opened_cursor = 2;
        incident.source_revision = 1;
        incident.phase = Phase::Resolved {
            at_ms: 110,
            cursor: 6,
        };
        let diagnostic = incident.last_diagnosis.as_mut().unwrap();
        diagnostic.diagnosis.advice = Advice::Escalate(SupervisorReason::Replan);
        diagnostic.diagnosis.uncertain = false;
        let (actual, value) = summary(sample, 12, facts).unwrap();
        assert_eq!(actual, state);
        let saved = &value["incident"];
        assert_eq!(
            saved["opened"],
            json!({"at_ms":60,"cursor":2,"source_revision":1})
        );
        assert_eq!(saved["last_diagnosis_at_ms"], 99);
        assert_eq!(
            saved["last_diagnosis"],
            json!({
                "source_revision":4,"through_cursor":4,
                "advice":{"escalate":"replan"},"uncertain":false
            })
        );
        assert_eq!(saved["resolution"], json!({"at_ms":110,"cursor":6}));
        assert!(!value.to_string().contains("PRIVATE_"));
    }
}

#[test]
fn queued_escalation_retains_uncertainty_without_claiming_resolution() {
    use bamboo_orchestration::patrol::{Escalation, SupervisorReason};

    let mut sample = stored();
    let incident = sample.checkpoint.incident.as_mut().unwrap();
    incident.escalation = Some(Escalation {
        operation: OperationId {
            incident: incident.id.clone(),
            kind: OperationKind::Escalation,
        },
        reason: SupervisorReason::Uncertain,
        source_revision: 4,
        cursor: 4,
        deliveries: 1,
        queued: true,
        next_delivery_ms: 170,
    });
    let (_, value) = summary(sample, 4, 4).unwrap();
    let saved = &value["incident"];
    assert_eq!(saved["opened"]["at_ms"], 98);
    assert_eq!(saved["last_diagnosis_at_ms"], 99);
    assert_eq!(saved["last_diagnosis"]["advice"], "observe");
    assert_eq!(saved["last_diagnosis"]["uncertain"], true);
    assert_eq!(saved["escalation"]["queued"], true);
    assert!(saved.get("resolution").is_none());
    assert!(!value.to_string().contains("PRIVATE_"));
}

#[test]
fn saved_cooldown_deadline_is_distinct_from_the_next_program_check() {
    for (revision, state) in [(4, "available"), (5, "stale")] {
        let mut sample = stored();
        sample.checkpoint.incident.as_mut().unwrap().phase = Phase::Cooldown { until_ms: 750 };
        let (actual, checkpoint) = summary(sample, 5, revision).unwrap();
        assert_eq!(actual, state);
        assert_eq!(checkpoint["next_check_ms"], 200);
        assert_eq!(checkpoint["incident"]["phase"], "cooldown");
        assert_eq!(checkpoint["incident"]["cooldown_until_ms"], 750);
    }
}

#[test]
fn only_a_cooldown_incident_reports_a_deadline() {
    for phase in [
        Phase::Open,
        Phase::Resolved {
            at_ms: 100,
            cursor: 4,
        },
        Phase::Blocked(bamboo_orchestration::patrol::Block::AttemptLimit),
    ] {
        let mut sample = stored();
        sample.checkpoint.incident.as_mut().unwrap().phase = phase;
        let (_, checkpoint) = summary(sample, 4, 4).unwrap();
        assert!(checkpoint["incident"].get("cooldown_until_ms").is_none());
    }
    let mut empty = stored();
    empty.checkpoint.incident = None;
    assert!(summary(empty, 4, 4).unwrap().1["incident"].is_null());
}

#[test]
fn saved_summary_uses_execution_facts_and_never_serializes_diagnosis_bodies() {
    let (state, value) = summary(stored(), 5, 4).unwrap();
    assert_eq!(state, "available");
    assert_eq!(value["execution_facts_match"], true);
    assert_eq!(value["incident"]["last_diagnosis_at_ms"], 99);
    let encoded = value.to_string();
    assert!(!encoded.contains("PRIVATE_"));
    assert_eq!(summary(stored(), 5, 5).unwrap().0, "stale");
    let mut blocked = stored();
    blocked.checkpoint.incident.as_mut().unwrap().phase =
        Phase::Blocked(bamboo_orchestration::patrol::Block::Budget(
            bamboo_orchestration::patrol::BudgetBlock::Unavailable,
        ));
    let (_, blocked) = summary(blocked, 4, 4).unwrap();
    assert_eq!(
        blocked["incident"]["blocked_reason"],
        serde_json::json!({"budget":"unavailable"})
    );
    assert!(matches!(
        summary(stored(), 3, 4),
        Err(Error::RevisionConflict)
    ));
    assert!(matches!(
        summary(stored(), 5, 3),
        Err(Error::RevisionConflict)
    ));
    let mut empty = stored();
    empty.checkpoint.incident = None;
    assert_eq!(
        summary(empty, 4, 4).unwrap().0,
        "available",
        "no incident is not a runtime Healthy claim"
    );
}

fn diagnosing() -> StoredCheckpoint {
    use bamboo_orchestration::patrol::{DiagnosticInput, DiagnosticRequest, Model, Reservation};
    let mut stored = stored();
    let incident = stored.checkpoint.incident.as_mut().unwrap();
    let operation = OperationId {
        incident: incident.id.clone(),
        kind: OperationKind::Diagnostic(1),
    };
    let request = DiagnosticRequest {
        operation: operation.clone(),
        model: Model {
            provider: "PRIVATE_PROVIDER".into(),
            model: "PRIVATE_MODEL".into(),
            max_input_tokens: 10,
            max_output_tokens: 10,
            max_evidence_bytes: 100,
            max_evidence_refs: 1,
        },
        input: DiagnosticInput {
            scope: stored.checkpoint.scope.clone(),
            source_revision: 4,
            since_cursor: 4,
            through_cursor: 4,
            summary: "PRIVATE_REQUEST".into(),
            references: vec![],
            input_tokens: 1,
            input_token_basis: Default::default(),
        },
        deadline_ms: 150,
    };
    let reservation = Reservation {
        operation,
        request: Box::new(request.clone()),
        receipt: "PRIVATE_RECEIPT".into(),
    };
    incident.pending_settlement = Some(reservation.clone());
    incident.phase = Phase::Diagnosing {
        request: Box::new(request),
        reservation,
    };
    stored
}

#[test]
fn diagnosing_phase_is_a_label_without_request_or_reservation_serialization() {
    let (_, value) = summary(diagnosing(), 4, 4).unwrap();
    assert_eq!(value["incident"]["pending_diagnostic_usage"], "diagnosing");
    assert_eq!(value["incident"]["phase"], "diagnosing");
    assert!(value["incident"].get("cooldown_until_ms").is_none());
    assert_eq!(value["incident"]["accounting_pending"], true);
    assert!(!value.to_string().contains("PRIVATE_"));
}

#[test]
fn saved_diagnosis_deadline_is_independent_of_program_checks_and_pending_usage() {
    for (facts, state) in [(4, "available"), (5, "stale")] {
        let mut stored = diagnosing();
        let (actual, value) = summary(stored.clone(), 5, facts).unwrap();
        assert_eq!(actual, state);
        assert_eq!(value["next_check_ms"], 200);
        assert_eq!(value["incident"]["diagnostic_deadline_ms"], 150);

        let incident = stored.checkpoint.incident.as_mut().unwrap();
        incident.phase = Phase::Cooldown { until_ms: 300 };
        let (_, value) = summary(stored, 5, facts).unwrap();
        let saved = &value["incident"];
        assert_eq!(saved["cooldown_until_ms"], 300);
        assert!(saved.get("diagnostic_deadline_ms").is_none());
    }
}

#[test]
fn saved_incident_distinguishes_pending_diagnostic_usage_until_cleared() {
    use bamboo_orchestration::patrol::Usage;

    let (_, baseline) = summary(stored(), 4, 4).unwrap();
    assert!(baseline["incident"]
        .get("pending_diagnostic_usage")
        .is_none());
    let mut pending = baseline["incident"].clone();
    pending["accounting_pending"] = json!(true);
    for (usage, expected) in [
        (None, "unknown"),
        (Some(Usage::Unknown), "unknown"),
        (Some(Usage::AwaitingProvider), "awaiting_provider"),
        (
            Some(Usage::Known {
                input_tokens: 0,
                output_tokens: 0,
            }),
            "known",
        ),
        (
            Some(Usage::OverCap {
                input_tokens: Some(11),
                output_tokens: None,
                total_tokens: None,
            }),
            "over_cap",
        ),
    ] {
        let mut sample = diagnosing();
        let incident = sample.checkpoint.incident.as_mut().unwrap();
        incident.phase = Phase::Open;
        incident.pending_settlement_usage = usage;
        for (facts, state) in [(4, "available"), (5, "stale")] {
            let (actual, mut value) = summary(sample.clone(), 5, facts).unwrap();
            assert_eq!(actual, state);
            let saved = value["incident"].as_object_mut().unwrap();
            assert_eq!(
                saved.remove("pending_diagnostic_usage"),
                Some(json!(expected))
            );
            assert_eq!(value["incident"], pending);
        }
        let incident = sample.checkpoint.incident.as_mut().unwrap();
        incident.pending_settlement = None;
        incident.pending_settlement_usage = None;
        assert_eq!(summary(sample, 4, 4).unwrap().1, baseline);
    }
}

#[test]
fn earlier_escalation_keeps_its_source_after_later_checks() {
    use bamboo_orchestration::patrol::{Escalation, SupervisorReason};

    let limit = Policy::default().max_escalation_deliveries;
    for (facts, state, deliveries, queued) in [
        (8, "available", limit - 1, false),
        (8, "available", limit, false),
        (9, "stale", limit, false),
        (9, "stale", limit, true),
    ] {
        let mut sample = stored();
        let cp = &mut sample.checkpoint;
        cp.last_check_ms = 150;
        cp.cursor = 12;
        cp.source_revision = 8;
        let incident = cp.incident.as_mut().unwrap();
        incident.escalation = Some(Escalation {
            operation: OperationId {
                incident: incident.id.clone(),
                kind: OperationKind::Escalation,
            },
            reason: SupervisorReason::PersistentAnomaly,
            source_revision: 5,
            cursor: 7,
            deliveries,
            queued,
            next_delivery_ms: 170,
        });

        let (actual, value) = summary(sample, 12, facts).unwrap();
        assert_eq!(actual, state);
        let saved = &value["incident"];
        assert_eq!(saved["escalation"]["cursor"], 7);
        assert_eq!(saved["escalation"]["source_revision"], 5);
        assert_eq!(saved["escalation"]["delivery_limit"], limit);
        assert_eq!(saved["escalation"]["deliveries"], deliveries);
        assert_eq!(saved["escalation"]["next_delivery_ms"], 170);
        assert_eq!(saved["escalation"]["queued"], queued);
        assert!(saved.get("resolution").is_none());
    }
}

#[test]
fn current_diagnostic_limit_does_not_rewrite_recorded_attempts() {
    let limit = Policy::default().max_diagnostic_attempts;
    for (facts, state) in [(4, "available"), (5, "stale")] {
        for attempts in [1, limit, 8] {
            let mut sample = stored();
            sample.checkpoint.incident.as_mut().unwrap().attempts = attempts;
            let (actual, saved) = summary(sample, 4, facts).unwrap();
            assert_eq!(actual, state);
            let incident = &saved["incident"];
            assert_eq!(incident["diagnostic_attempt_limit"], limit);
            assert_eq!(incident["attempts"], attempts);
            assert!(incident["escalation"].is_null());
            assert!(!saved.to_string().contains("PRIVATE_"));
        }
    }

    let mut empty = stored();
    empty.checkpoint.incident = None;
    let (_, saved) = summary(empty, 4, 4).unwrap();
    assert!(saved["incident"].is_null());
    assert!(saved.get("diagnostic_attempt_limit").is_none());
}
