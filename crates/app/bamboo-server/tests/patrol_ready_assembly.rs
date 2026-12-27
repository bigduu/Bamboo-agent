//! Real Ready admission and Patrol policy journals survive a Host process restart.
//! The parent owns the disposable root and waits for the seed process to exit
//! successfully before reopening that exact root. No lock is deleted or bypassed.
//! Normal shutdown is requested, but OS process exit supplies final ownership
//! release: AppState's existing strong reference cycle is a separate lifecycle
//! limitation, not something this fixture claims shutdown/drop has repaired.
//! The shared test support follows ready_work_scheduler.rs without importing its
//! tests or changing its native assertions. Worker calls use an in-process gate.
#![cfg(unix)]

use bamboo_orchestration::{
    patrol::{
        Checkpoint, CheckpointPort, Incident, IncidentId, Observation, ObservationPort, Phase,
        PortError, Reason, Scope, StoredCheckpoint,
    },
    ready_recovery::{
        ReadyRetryKey, ReadyRetryPhase, ReadyRetryRequest, ReadyRetryStore, VersionedReadyRetry,
    },
};
use bamboo_server::app_state::ticket_application::{
    FileReadyRetryStore, PatrolCheckpointStore, ReadyReconcile,
};
use bamboo_tickets::{RuntimeReceipt, ScopeBinding, WorkState};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

#[path = "support/ticket_host.rs"]
mod support;

fn assert_unknown(observation: &Observation) {
    assert_eq!(observation.started_at_ms, None);
    assert_eq!(observation.heartbeat_at_ms, None);
    assert_eq!(observation.progress, None);
    assert_eq!(observation.expected_wait, None);
    assert!(!observation.terminal, "Submitted is not human acceptance");
}

async fn observe(
    app: &bamboo_server::app_state::ticket_application::TicketApplication,
    scope: &Scope,
    cursor: u64,
) -> Observation {
    let mut port = app.patrol_observation(scope).await.unwrap();
    let observation = port.observation(scope, cursor).unwrap();
    assert_unknown(&observation);
    assert_eq!(port.observation(scope, cursor), Err(PortError::Unavailable));
    observation
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

async fn ready_admission(
    store: &FileReadyRetryStore,
    key: &ReadyRetryKey,
    runtime: &RuntimeReceipt,
) -> VersionedReadyRetry {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            match store.load(key).await {
                Ok(Some(value))
                    if value.record.phase == ReadyRetryPhase::Deferred
                        && matches!(&value.record.request,
                        Some(ReadyRetryRequest::Intent { dispatch_key, spec_hash })
                            if dispatch_key == &runtime.dispatch_key
                                && spec_hash == &runtime.spec_hash) =>
                {
                    return value
                }
                Ok(_) | Err(bamboo_tickets::Error::ResourceBlocked(_)) => {}
                Err(error) => panic!("Ready admission journal unavailable: {error}"),
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the Ready admission's canonical receipt is durable")
}

const CHILD_TOKEN_ENV: &str = "BAMBOO_PATROL_READY_ASSEMBLY_CHILD_TOKEN";
const CHILD_ROOT_ENV: &str = "BAMBOO_PATROL_READY_ASSEMBLY_CHILD_ROOT";
const PARENT_MARKER: &str = "assembly-parent.json";
const SEED_RECEIPT: &str = "assembly-seed.json";
const TEST_NAME: &str =
    "ready_submission_and_patrol_checkpoint_reopen_under_the_same_canonical_host";

#[derive(Serialize, Deserialize)]
struct ParentMarker {
    token: String,
    parent_pid: u32,
}

/// Test-process observations, not a replacement authority for Ticket facts.
#[derive(Serialize, Deserialize)]
struct SeedReceipt {
    token: String,
    child_pid: u32,
    provider_calls: usize,
    binding: ScopeBinding,
    writer_epoch: u64,
    scope: Scope,
    runtime: RuntimeReceipt,
    ready: VersionedReadyRetry,
    checkpoint: StoredCheckpoint,
}

async fn seed(root: &Path, token: String) -> SeedReceipt {
    let mut host = support::Host::new(root).await.unwrap();
    let (project, grant) = host.seed_work(root).await;
    let work_id = grant.work_id.clone();
    assert!(matches!(
        host.state().tickets.reconcile_ready_work().await.unwrap(),
        ReadyReconcile::Disabled
    ));
    assert!(host.snapshot().assignments.is_empty());
    host.assert_quiet(0).await;
    // Own the real binding-level namespace before enabling the managed writer.
    // Its nonblocking observer lease must fail closed while native dispatch
    // remains available; the fixture will seed this same journal after drain.
    let patrol_binding = bamboo_tickets::content_hash(
        &bamboo_tickets::canonical_bytes(&host.snapshot().binding).unwrap(),
    );
    let patrol_root = root
        .canonicalize()
        .unwrap()
        .join("orchestration")
        .join("patrol")
        .join(patrol_binding);
    let mut journal = PatrolCheckpointStore::open(&patrol_root).unwrap();
    host.state()
        .tickets
        .install_ready_work_policy(support::Host::policy(project, grant))
        .await
        .unwrap();
    host.state().tickets.wake_ready_work();
    host.next_request().await.finish_task();
    host.next_request().await.finish_result();
    let before = host.wait_submitted_and_stopped(&work_id).await;
    assert_eq!(before.assignments.len(), 1);
    assert_eq!(before.intents.len(), 1);
    assert_eq!(before.submissions.len(), 1);
    let assignment = before.assignments.values().next().unwrap();
    let runtime = assignment.runtime.clone().unwrap();
    let spec = &before.intents[&assignment.dispatch_key].immutable_spec;
    assert!(before.tickets[&work_id].accepted_submission.is_none());
    assert!(assignment.process_stopped);
    host.assert_quiet(2).await;

    let key = ReadyRetryKey {
        scope_id: before.binding.scope_id.clone(),
        work_id: work_id.clone(),
    };
    let ready_store = FileReadyRetryStore::new(root);
    let ready = ready_admission(&ready_store, &key, &runtime).await;
    assert_eq!(ready.record.attempts, 1);
    assert!(ready.record.expires_at_ms > ready.record.created_at_ms);
    let scope = host
        .state()
        .tickets
        .patrol_scope(project_id(&before, &work_id), &work_id, &assignment.id)
        .await
        .unwrap();
    assert_eq!(scope.authority_epoch, spec.authority_epoch);
    let observation = observe(host.state().tickets.as_ref(), &scope, 0).await;
    // Force the managed-before-manual schedule from the negative control.
    // The held namespace lease protects absence; Child stop alone does not
    // quiesce this independent writer. Revoke/drain it before manual writes.
    assert!(matches!(
        host.state().tickets.reconcile_ready_work().await.unwrap(),
        ReadyReconcile::Idle
    ));
    host.state().tickets.revoke_ready_work_policy().await;
    let checked_at = now_ms(); // Host check time, never start or effective progress.
    let cp = Checkpoint {
        scope: scope.clone(),
        cursor: observation.cursor,
        source_revision: observation.source_revision,
        last_check_ms: checked_at,
        next_check_ms: checked_at + 1000,
        incident: Some(Incident {
            id: IncidentId {
                scope: scope.clone(),
                progress_sequence: 0,
            },
            reason: Reason::EvidenceUnknown,
            opened_at_ms: checked_at,
            opened_cursor: observation.cursor,
            source_revision: observation.source_revision,
            attempts: 0,
            last_diagnostic_cursor: observation.cursor,
            last_diagnostic_evidence_revision: None,
            last_diagnosis: None,
            pending_settlement: None,
            pending_settlement_usage: None,
            phase: Phase::Open,
            escalation: None,
        }),
    };
    assert_eq!(journal.load(&scope).unwrap(), None);
    assert_eq!(journal.save(None, &cp), Ok(1));
    assert_eq!(journal.save(None, &cp), Err(PortError::Conflict));
    let checkpoint = journal.load(&scope).unwrap().unwrap();
    assert_eq!(checkpoint.checkpoint, cp);
    drop(journal);
    host.assert_quiet(2).await;
    assert_eq!(
        ready_store.load(&key).await.unwrap().unwrap(),
        ready,
        "Patrol cannot overwrite Ready's admission journal"
    );
    let receipt = SeedReceipt {
        token,
        child_pid: std::process::id(),
        provider_calls: host.calls(),
        binding: before.binding,
        writer_epoch: before.authority_epoch,
        scope,
        runtime,
        ready,
        checkpoint,
    };
    host.shutdown_and_drop().await;
    assert_eq!(
        ready_store.load(&key).await.unwrap().unwrap(),
        receipt.ready
    );
    receipt
}

fn project_id<'a>(snapshot: &'a bamboo_tickets::Snapshot, work_id: &str) -> &'a str {
    snapshot.project.links[work_id].as_str()
}

fn child_log(path: &Path) -> String {
    let bytes = std::fs::read(path).unwrap_or_default();
    String::from_utf8_lossy(&bytes[bytes.len().saturating_sub(65_536)..]).into_owned()
}

async fn run_seed_process(root: &Path, token: &str) -> SeedReceipt {
    let stdout = root.join("seed.stdout.log");
    let stderr = root.join("seed.stderr.log");
    std::fs::create_dir(root.join("tmp")).unwrap();
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .arg("--exact")
        .arg(TEST_NAME)
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env_clear()
        .env(CHILD_TOKEN_ENV, token)
        .env(CHILD_ROOT_ENV, root)
        .env(
            "PATH",
            std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
        )
        .env("TMPDIR", root.join("tmp"))
        .env("BAMBOO_DATA_DIR", root)
        .env("BAMBOO_JIANDU_DATA_DIR", root.join("jiandu"))
        .env("RUST_MIN_STACK", "8388608")
        .env("RUST_BACKTRACE", "1")
        .env("LANG", "C")
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap())
        .kill_on_drop(true);
    // Preserve only executable/loader paths required by Cargo's test binary;
    // provider keys, Host configuration and parent phase markers are not inherited.
    for name in [
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        "DYLD_FALLBACK_LIBRARY_PATH",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let mut child = command.spawn().unwrap();
    let child_pid = child.id().unwrap();
    let status = match tokio::time::timeout(Duration::from_secs(120), child.wait()).await {
        Ok(status) => status.unwrap(),
        Err(_) => {
            // Only this owned Child handle is killed; no process scan or shared
            // cache cleanup. kill_on_drop remains a final cancellation guard.
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            panic!(
                "seed process timed out\nstdout:{}\nstderr:{}",
                child_log(&stdout),
                child_log(&stderr)
            );
        }
    };
    assert!(
        status.success(),
        "seed process {status}\nstdout:{}\nstderr:{}",
        child_log(&stdout),
        child_log(&stderr)
    );
    let receipt: SeedReceipt =
        serde_json::from_slice(&std::fs::read(root.join(SEED_RECEIPT)).unwrap()).unwrap();
    assert_eq!(receipt.token, token);
    assert_eq!(receipt.child_pid, child_pid);
    assert_ne!(receipt.child_pid, std::process::id());
    assert_eq!(receipt.provider_calls, 2);
    receipt
}

#[tokio::test]
async fn ready_submission_and_patrol_checkpoint_reopen_under_the_same_canonical_host() {
    if let Some(token) = std::env::var_os(CHILD_TOKEN_ENV) {
        let root = PathBuf::from(std::env::var_os(CHILD_ROOT_ENV).expect("parent-owned root"));
        assert!(root.is_absolute());
        assert_eq!(root.canonicalize().unwrap(), root);
        let metadata = std::fs::symlink_metadata(root.join(PARENT_MARKER)).unwrap();
        assert!(metadata.is_file() && !metadata.file_type().is_symlink());
        let marker: ParentMarker =
            serde_json::from_slice(&std::fs::read(root.join(PARENT_MARKER)).unwrap()).unwrap();
        let token = token.into_string().unwrap();
        assert_eq!(marker.token, token);
        assert_ne!(marker.parent_pid, std::process::id());
        let receipt = seed(&root, token).await;
        std::fs::write(
            root.join(SEED_RECEIPT),
            serde_json::to_vec(&receipt).unwrap(),
        )
        .unwrap();
        // No TempDir owner exists in this branch. Return through libtest and
        // exit normally; only the parent owns and eventually removes the root.
        return;
    }

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let token = uuid::Uuid::new_v4().to_string();
    let marker = ParentMarker {
        token: token.clone(),
        parent_pid: std::process::id(),
    };
    std::fs::write(
        root.join(PARENT_MARKER),
        serde_json::to_vec(&marker).unwrap(),
    )
    .unwrap();
    let seed = run_seed_process(&root, &token).await;
    // Successful wait above is the real OS ownership boundary. Never reopen
    // before it, delete a writer lock or substitute another root/epoch.
    let mut host = support::Host::new(&root).await.unwrap();
    let after = host.snapshot();
    assert_eq!(after.binding, seed.binding);
    assert!(after.authority_epoch > seed.writer_epoch);
    assert_eq!(after.assignments.len(), 1);
    assert_eq!(after.intents.len(), 1);
    assert_eq!(after.submissions.len(), 1);
    let work_id = &seed.scope.work_id;
    let assignment_id = &seed.scope.assignment_id;
    assert_eq!(
        after.assignments[assignment_id].runtime.as_ref(),
        Some(&seed.runtime)
    );
    assert!(after.assignments[assignment_id].process_stopped);
    assert_eq!(after.tickets[work_id].state, WorkState::Submitted);
    assert!(after.tickets[work_id].accepted_submission.is_none());
    assert_eq!(
        after.intents[&seed.runtime.dispatch_key]
            .immutable_spec
            .authority_epoch,
        seed.scope.authority_epoch
    );
    for _ in 0..3 {
        host.state().tickets.wake_ready_work();
        assert!(matches!(
            host.state().tickets.reconcile_ready_work().await.unwrap(),
            ReadyReconcile::Disabled
        ));
    }
    host.assert_quiet(0).await;
    let key = ReadyRetryKey {
        scope_id: seed.binding.scope_id.clone(),
        work_id: work_id.clone(),
    };
    let ready_store = FileReadyRetryStore::new(&root);
    assert_eq!(
        ready_store.load(&key).await.unwrap().unwrap(),
        seed.ready,
        "restart retains the consumed attempt, original request, deadline and revision"
    );
    let recovered_scope = host
        .state()
        .tickets
        .patrol_scope(&seed.scope.project_id, work_id, assignment_id)
        .await
        .unwrap();
    assert_eq!(recovered_scope, seed.scope);
    assert!(recovered_scope.authority_epoch < after.authority_epoch);
    let fresh = observe(
        host.state().tickets.as_ref(),
        &seed.scope,
        seed.checkpoint.checkpoint.cursor,
    )
    .await;
    let mut journal = host
        .state()
        .tickets
        .open_patrol_checkpoints(&seed.scope)
        .await
        .unwrap();
    let recovered = journal.load(&seed.scope).unwrap().unwrap();
    assert_eq!(recovered, seed.checkpoint);
    assert_eq!(
        journal.save(None, &recovered.checkpoint),
        Err(PortError::Conflict)
    );
    let mut next = recovered.checkpoint.clone();
    next.cursor = fresh.cursor;
    next.source_revision = fresh.source_revision;
    next.last_check_ms = now_ms().max(next.last_check_ms);
    next.next_check_ms = next.last_check_ms + 1000;
    assert_eq!(journal.save(Some(recovered.version), &next), Ok(2));
    assert_eq!(
        journal.save(Some(recovered.version), &next),
        Err(PortError::Conflict)
    );
    assert_eq!(
        journal
            .load(&seed.scope)
            .unwrap()
            .unwrap()
            .checkpoint
            .incident,
        seed.checkpoint.checkpoint.incident,
        "reopen/CAS retain the original incident"
    );
    drop(journal);
    host.assert_quiet(0).await;
    let final_snapshot = host.snapshot();
    assert_eq!(final_snapshot.assignments.len(), 1);
    assert_eq!(final_snapshot.submissions.len(), 1);
    assert_eq!(final_snapshot.tickets[work_id].state, WorkState::Submitted);
    assert!(final_snapshot.tickets[work_id]
        .accepted_submission
        .is_none());
    host.shutdown_and_drop().await;
}

#[tokio::test]
async fn reopened_ready_host_stages_one_patrol_decision_without_a_model_activation() {
    use bamboo_orchestration::patrol::{Escalation, OperationId, OperationKind, SupervisorReason};
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let token = uuid::Uuid::new_v4().to_string();
    std::fs::write(
        root.join(PARENT_MARKER),
        serde_json::to_vec(&ParentMarker {
            token: token.clone(),
            parent_pid: std::process::id(),
        })
        .unwrap(),
    )
    .unwrap();
    // Reuse the existing real native Worker fixture in its own process. The
    // parent waits for OS exit before opening the same canonical data root.
    let seed = run_seed_process(&root, &token).await;
    let mut host = support::Host::new(&root).await.unwrap();
    let before = host.snapshot();
    let scope = &seed.scope;
    let assignment = &before.assignments[&scope.assignment_id];
    let spec = &before.intents[&assignment.dispatch_key].immutable_spec;
    let project = before.project.links[&scope.work_id].clone();
    let grant = bamboo_server::app_state::ticket_application::ReadyWorkGrant {
        work_id: scope.work_id.clone(),
        contract_revision: before.tickets[&scope.work_id].contract_revision,
        context_hash: before.project.work_contexts[&scope.work_id].clone(),
        workspace: spec.workspace.clone().unwrap(),
    };
    let mut journal = host
        .state()
        .tickets
        .open_patrol_checkpoints(scope)
        .await
        .unwrap();
    let stored = journal.load(scope).unwrap().unwrap();
    let mut cp = stored.checkpoint;
    let fresh = observe(host.state().tickets.as_ref(), scope, cp.cursor).await;
    cp.cursor = fresh.cursor;
    cp.source_revision = fresh.source_revision;
    cp.last_check_ms = now_ms();
    cp.next_check_ms = cp.last_check_ms + 30_000;
    let incident = cp.incident.as_mut().unwrap();
    incident.escalation = Some(Escalation {
        operation: OperationId {
            incident: incident.id.clone(),
            kind: OperationKind::Escalation,
        },
        reason: SupervisorReason::DeterministicAnomaly,
        source_revision: fresh.source_revision,
        cursor: fresh.cursor,
        deliveries: 0,
        queued: false,
        next_delivery_ms: 0,
    });
    journal.save(Some(stored.version), &cp).unwrap();
    drop(journal);
    let target = &before.binding.supervisor_session_id;
    let initial = host.state().session_inbox.inspect(target).await.unwrap();
    host.state()
        .tickets
        .install_ready_work_policy(support::Host::policy(project, grant))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            host.state().tickets.wake_ready_work();
            if let Ok(mut journal) = host.state().tickets.open_patrol_checkpoints(scope).await {
                let checkpoint = journal.load(scope).unwrap().unwrap();
                let escalation = checkpoint
                    .checkpoint
                    .incident
                    .as_ref()
                    .unwrap()
                    .escalation
                    .as_ref()
                    .unwrap();
                if escalation.queued {
                    assert_eq!(escalation.deliveries, 1);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("real Ready assembly durably stages and acknowledges the decision");
    let delivered = host.state().session_inbox.inspect(target).await.unwrap();
    assert_eq!(delivered.pending, initial.pending + 1);
    assert_eq!(
        delivered.activation_generation,
        initial.activation_generation
    );
    assert_eq!(delivered.interrupt_generation, initial.interrupt_generation);
    for _ in 0..3 {
        host.state().tickets.reconcile_ready_work().await.unwrap();
    }
    assert_eq!(
        host.state().session_inbox.inspect(target).await.unwrap(),
        delivered
    );
    // The staged notice is deliberately ineligible for a reasoning claim.
    // Inspect this disposable fixture's actual canonical Maildir transport,
    // then verify its exact receipt through the production Inbox API.
    let mut notices = Vec::new();
    for entry in std::fs::read_dir(root.join("sessions").join(target).join("inbox/new")).unwrap() {
        let transport: bamboo_subagent::InboxMessage =
            serde_json::from_slice(&std::fs::read(entry.unwrap().path()).unwrap()).unwrap();
        let notice: bamboo_domain::SessionMessageEnvelope =
            serde_json::from_value(transport.body).unwrap();
        if matches!(&notice.source, bamboo_domain::SessionMessageSource::Runtime { subsystem }
            if subsystem == "ticket_patrol")
        {
            notices.push(notice);
        }
    }
    assert_eq!(notices.len(), 1);
    assert!(host
        .state()
        .session_inbox
        .existing_staged_delivery(&notices[0])
        .await
        .unwrap()
        .is_some());
    assert!(notices[0]
        .to_provider_message()
        .unwrap()
        .content
        .contains(&scope.work_id));
    assert_eq!(
        serde_json::to_value(host.snapshot()).unwrap(),
        serde_json::to_value(before).unwrap(),
        "Patrol delivery changes no Ticket, Assignment, Submission or acceptance fact"
    );
    host.state().tickets.revoke_ready_work_policy().await;
    host.assert_quiet(0).await;
    host.shutdown_and_drop().await;
}
