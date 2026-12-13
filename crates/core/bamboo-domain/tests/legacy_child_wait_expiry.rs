//! A deterministic synthetic fixture produced by the unmodified Bamboo
//! 2026.12.7 Domain at 2332bc596f571a30c3d788f1ec0af4ef67528d14.
//! Reopening a real store and replaying activation is covered separately by
//! Engine's owned_child_wait_expiry_survives_commit_before_activation.

use bamboo_domain::{
    AgentRuntimeState, CommittedChildWaitExpiry, Session, SessionMessageEnvelope,
    CHILD_WAIT_EXPIRY_RECEIPT_KEY,
};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Deserialize;

#[derive(Deserialize)]
struct Golden {
    envelope: serde_json::Value,
    committed: serde_json::Value,
}

#[test]
fn reads_2026_12_7_receipt_and_validates_exact_input_after_expiry() {
    let fixture: Golden =
        serde_json::from_str(include_str!("fixtures/child-wait-expiry-2026.12.7.json")).unwrap();
    let envelope: SessionMessageEnvelope =
        serde_json::from_value(fixture.envelope.clone()).unwrap();
    let committed: CommittedChildWaitExpiry =
        serde_json::from_value(fixture.committed.clone()).unwrap();
    let birth: DateTime<Utc> = DateTime::from_timestamp(1_760_000_000, 0).unwrap();

    let mut root = Session::new("legacy-expiry-root", "fixture-model");
    root.created_at = birth;
    root.set_last_run_status("suspended");
    root.agent_runtime_state = Some(AgentRuntimeState::new("legacy-expiry-run"));
    root.metadata.insert(
        CHILD_WAIT_EXPIRY_RECEIPT_KEY.into(),
        fixture.committed.to_string(),
    );

    let receipt = committed.receipt();
    assert_eq!(receipt.generation, 4);
    let restored = CommittedChildWaitExpiry::from_session(&root).unwrap();
    assert_eq!(serde_json::to_value(&restored).unwrap(), fixture.committed);
    assert_eq!(
        serde_json::to_value(restored.expiry.envelope(&root.id).unwrap()).unwrap(),
        fixture.envelope,
    );
    assert!(CommittedChildWaitExpiry::matches_input(
        &root,
        &envelope,
        receipt.generation,
    ));
    assert!(!CommittedChildWaitExpiry::matches_input(
        &root,
        &envelope,
        receipt.generation + 1,
    ));
    root.created_at += TimeDelta::seconds(1);
    assert!(!CommittedChildWaitExpiry::matches_input(
        &root,
        &envelope,
        receipt.generation,
    ));
}
