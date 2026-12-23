use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

use bamboo_domain::{ProjectId, WorkspaceBinding};
use bamboo_orchestration::patrol::{checkpoint, host, *};
use bamboo_tickets::{
    Authority, Command, Contract, Operation, Principal, RuntimeReceipt, ScopeBinding, TicketKind,
    TicketService, WorkState,
};

#[path = "patrol/benchmark.rs"]
mod benchmark;
#[path = "patrol/evidence.rs"]
mod evidence;
#[path = "patrol/verification.rs"]
mod verification;

struct Root(PathBuf);
impl Root {
    fn new() -> Self {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "bamboo-patrol-restart-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&root).unwrap();
        Self(root.canonicalize().unwrap())
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn binding() -> ScopeBinding {
    ScopeBinding {
        scope_id: "patrol-fixture".into(),
        supervisor_session_id: "supervisor".into(),
        binding_revision: 1,
    }
}

struct Fixture {
    service: Option<TicketService>,
    root: Root,
    scope: Scope,
    receipt: RuntimeReceipt,
    serial: u64,
}

#[test]
fn live_runtime_facts_require_current_scope_receipt_and_preserve_wait_api() {
    let fixture = Fixture::new();
    let mut facts = host::RuntimeFacts {
        scope: fixture.scope.clone(),
        source_commit: fixture.service().published().unwrap().0,
        receipt: fixture.receipt.clone(),
        started_at_ms: Some(5),
        wait: None,
    };
    let read = |facts: &host::RuntimeFacts| {
        host::read_observation_with_runtime_facts(
            fixture.service(),
            &fixture.runtime(),
            &fixture.scope,
            facts,
            &Policy::default(),
        )
    };
    let observed = read(&facts)
        .unwrap()
        .observation(&fixture.scope, 0)
        .unwrap();
    assert_eq!(observed.started_at_ms, Some(5));
    assert_eq!(observed.heartbeat_at_ms, None);
    assert_eq!(observed.progress, None);
    let read_heartbeat = |facts: &host::RuntimeFacts, at| {
        host::read_observation_with_runtime_heartbeat(
            fixture.service(),
            &fixture.runtime(),
            &fixture.scope,
            facts,
            Some(at),
            &Policy::default(),
        )
    };
    let heartbeat = read_heartbeat(&facts, 6)
        .unwrap()
        .observation(&fixture.scope, 0)
        .unwrap();
    assert_eq!(heartbeat.heartbeat_at_ms, Some(6));
    assert_eq!(heartbeat.progress, None);
    assert!(matches!(read_heartbeat(&facts, 4), Err(PortError::Denied)));
    facts.started_at_ms = None;
    assert!(matches!(read_heartbeat(&facts, 6), Err(PortError::Denied)));
    facts.started_at_ms = Some(0);
    assert!(matches!(read(&facts), Err(PortError::Denied)));
    facts.started_at_ms = Some(5);
    facts.receipt.run_id = "foreign-run".into();
    assert!(matches!(read(&facts), Err(PortError::Denied)));
    facts.receipt = fixture.receipt.clone();
    facts.scope.generation += 1;
    assert!(matches!(read(&facts), Err(PortError::Conflict)));
    facts.scope = fixture.scope.clone();
    facts.source_commit = "0".repeat(64);
    assert!(matches!(read(&facts), Err(PortError::Conflict)));
    let original = host::RuntimeObservation {
        scope: fixture.scope.clone(),
        source_commit: fixture.service().published().unwrap().0,
        receipt: fixture.receipt.clone(),
        wait: host::RuntimeWait {
            kind: WaitKind::Dependency,
            registered_at_ms: 5,
            timeout_at_ms: None,
            request_id: None,
            evidence_ref: "original-wait".into(),
        },
    };
    let observed = host::read_observation_with_runtime(
        fixture.service(),
        &fixture.runtime(),
        &fixture.scope,
        &original,
        &Policy::default(),
    )
    .unwrap()
    .observation(&fixture.scope, 0)
    .unwrap();
    assert_eq!(observed.started_at_ms, None);
    assert_eq!(observed.expected_wait.unwrap().kind, WaitKind::Dependency);
}

impl Fixture {
    fn service(&self) -> &TicketService {
        self.service.as_ref().unwrap()
    }
    fn authority(&self, principal: Principal) -> Authority {
        Authority::from_verified_host(self.service().published().unwrap().1.binding, principal)
    }
    fn runtime(&self) -> Authority {
        self.authority(Principal::Runtime)
    }
    fn apply(
        &mut self,
        principal: Principal,
        operations: Vec<Operation>,
    ) -> bamboo_tickets::OperationReceipt {
        self.serial += 1;
        let snapshot = self.service().published().unwrap().1;
        self.service()
            .execute(
                &self.authority(principal),
                &Command {
                    operation_id: format!("patrol-fixture-{}", self.serial),
                    binding: snapshot.binding,
                    expected_seq: snapshot.seq,
                    expected_epoch: snapshot.authority_epoch,
                    source: None,
                    operations,
                },
            )
            .unwrap()
    }
    fn new() -> Self {
        Self::with_digest(None)
    }
    fn with_digest(expected: Option<&[u8]>) -> Self {
        Self::with_binding(expected, binding())
    }
    fn with_binding(expected: Option<&[u8]>, binding: ScopeBinding) -> Self {
        let root = Root::new();
        let supervisor = Principal::Supervisor {
            session_id: binding.supervisor_session_id.clone(),
        };
        let service = TicketService::open(root.0.join("tickets"), binding).unwrap();
        let contract = Contract {
            title: "Patrol fixture".into(),
            objective: "Read canonical facts".into(),
            constraints: vec!["No real provider".into()],
            acceptance: vec!["User checks evidence".into()],
            user_acceptance_required: true,
            allowed_tools: BTreeSet::from(["Task".into()]),
        };
        let project = ProjectId::parse("patrol-project").unwrap();
        let mut fixture = Self {
            root,
            service: Some(service),
            serial: 0,
            scope: Scope {
                project_id: project.to_string(),
                work_id: String::new(),
                assignment_id: String::new(),
                generation: 1,
                authority_epoch: 1,
            },
            receipt: RuntimeReceipt {
                dispatch_key: String::new(),
                spec_hash: String::new(),
                run_id: "controlled-run".into(),
                session_id: "controlled-session".into(),
            },
        };
        let created = fixture.apply(
            supervisor.clone(),
            vec![
                Operation::Create {
                    temp_id: "work".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: contract.clone(),
                    depends_on: BTreeSet::new(),
                },
                Operation::AssociateProject {
                    ticket_id: "work".into(),
                    project_id: project.clone(),
                },
            ],
        );
        let work_id = created.ids["work"].clone();
        if let Some(bytes) = expected {
            fixture.apply(
                Principal::User {
                    user_id: "owner".into(),
                },
                vec![Operation::SetArtifactVerification {
                    work_id: work_id.clone(),
                    expected_sha256: Some(bamboo_tickets::content_hash(bytes)),
                    required_new_files: BTreeSet::new(),
                }],
            );
        }
        let repo = fixture.root.0.join("repo");
        let tree = fixture.root.0.join("worktree");
        std::fs::create_dir(&repo).unwrap();
        std::fs::create_dir(&tree).unwrap();
        let workspace = bamboo_tickets::ExecutionWorkspace {
            repo: repo.to_string_lossy().into_owned(),
            base_commit: "a".repeat(40),
            branch: "fixture".into(),
            worktree: tree.to_string_lossy().into_owned(),
            write_roots: vec![tree.to_string_lossy().into_owned()],
            claims: BTreeSet::from([format!("worktree:{}", tree.to_string_lossy())]),
        };
        let started = fixture.apply(
            supervisor,
            vec![
                Operation::SetProjectContext {
                    work_id: work_id.clone(),
                    context: bamboo_tickets::ProjectContextSnapshot {
                        project_id: project.clone(),
                        project_revision: 1,
                        resource_revision: 1,
                        workspace_binding: WorkspaceBinding {
                            path: workspace.repo.clone(),
                            label: None,
                            git_common_dir: None,
                        },
                        contract_revision: 1,
                        contract,
                        sources: BTreeMap::from([("spec".into(), "v1".into())]),
                    },
                },
                Operation::Ready {
                    work_id: work_id.clone(),
                },
                Operation::Start {
                    work_id: work_id.clone(),
                    temp_id: "assignment".into(),
                    workspace: Some(workspace),
                },
            ],
        );
        let assignment_id = started.ids["assignment"].clone();
        let snapshot = fixture.service().published().unwrap().1;
        let assignment = &snapshot.assignments[&assignment_id];
        let intent = &snapshot.intents[&assignment.dispatch_key];
        fixture.receipt.dispatch_key = intent.dispatch_key.clone();
        fixture.receipt.spec_hash = intent.spec_hash.clone();
        fixture.apply(
            Principal::Runtime,
            vec![
                Operation::Admitted {
                    assignment_id: assignment_id.clone(),
                    receipt: fixture.receipt.clone(),
                },
                Operation::Running {
                    assignment_id: assignment_id.clone(),
                },
            ],
        );
        fixture.scope = host::scope_for_assignment(
            fixture.service(),
            &fixture.runtime(),
            project.as_str(),
            &work_id,
            &assignment_id,
        )
        .unwrap();
        fixture
    }
    fn observation(&self) -> host::TicketObservation {
        host::read_observation(self.service(), &self.runtime(), &self.scope).unwrap()
    }
    fn reopen(&mut self) {
        drop(self.service.take());
        self.service = Some(TicketService::open(self.root.0.join("tickets"), binding()).unwrap());
    }
}

struct ClockAt(u64);
impl Clock for ClockAt {
    fn now_ms(&self) -> u64 {
        self.0
    }
}

/// Codec recovery fixture, not a claim of production filesystem acceptance.
/// Actual fs2/rename/fsync fault tests live with the outer Host file adapter.
#[derive(Default)]
struct EncodedJournal {
    bytes: Option<Vec<u8>>,
}
impl CheckpointPort for EncodedJournal {
    fn load(&mut self, scope: &Scope) -> Result<Option<StoredCheckpoint>, PortError> {
        self.bytes
            .as_ref()
            .map(|b| checkpoint::decode(scope, b))
            .transpose()
    }
    fn save(&mut self, expected: Option<u64>, next: &Checkpoint) -> Result<u64, PortError> {
        let old = self.load(&next.scope)?;
        if old.as_ref().map(|r| r.version) != expected {
            return Err(PortError::Conflict);
        }
        if let Some(old) = old {
            checkpoint::validate_update(&old.checkpoint, next)?;
        }
        let version = expected.unwrap_or(0) + 1;
        self.bytes = Some(checkpoint::encode(version, next)?);
        Ok(version)
    }
}

#[test]
fn program_entry_reads_canonical_ticket_facts_without_an_execution_or_delivery() {
    let fixture = Fixture::new();
    let before = fixture.service().published().unwrap();
    let before_bytes = bamboo_tickets::canonical_bytes(&before.1).unwrap();
    let program = program::ProgramPatrol::new(Policy::default()).unwrap();
    let project = ProjectId::parse(fixture.scope.project_id.clone()).unwrap();
    let work_ids = [fixture.scope.work_id.clone()];
    let selection = program::ProgramSelection {
        project_id: &project,
        work_ids: &work_ids,
    };
    let mut journal = EncodedJournal::default();
    assert_eq!(
        program
            .tick_project(
                fixture.service(),
                &fixture.runtime(),
                &selection,
                &ClockAt(100),
                &mut journal
            )
            .unwrap(),
        1
    );
    let original_bytes = journal.bytes.clone();
    assert_eq!(
        program
            .tick_project(
                fixture.service(),
                &fixture.runtime(),
                &selection,
                &ClockAt(101),
                &mut journal
            )
            .unwrap(),
        0,
        "unchanged facts wait for the existing next check"
    );
    assert_eq!(journal.bytes, original_bytes);
    assert_eq!(
        program
            .tick_project(
                fixture.service(),
                &fixture.runtime(),
                &selection,
                &ClockAt(30_100),
                &mut journal
            )
            .unwrap(),
        1
    );
    let saved = journal.load(&fixture.scope).unwrap().unwrap();
    let incident = saved.checkpoint.incident.unwrap();
    assert_eq!(incident.reason, Reason::EvidenceUnknown);
    assert_eq!(incident.attempts, 0);
    let escalation = incident.escalation.unwrap();
    assert_eq!(escalation.deliveries, 0);
    assert!(!escalation.queued);
    let after = fixture.service().published().unwrap();
    assert_eq!(after.0, before.0);
    assert_eq!(
        bamboo_tickets::canonical_bytes(&after.1).unwrap(),
        before_bytes
    );
}

#[test]
fn program_entry_reopen_preserves_original_incident_scope_and_checks_fresh_authority() {
    let mut fixture = Fixture::new();
    let program = program::ProgramPatrol::new(Policy::default()).unwrap();
    let project = ProjectId::parse(fixture.scope.project_id.clone()).unwrap();
    let work_ids = [fixture.scope.work_id.clone()];
    let selection = program::ProgramSelection {
        project_id: &project,
        work_ids: &work_ids,
    };
    let mut journal = EncodedJournal::default();
    program
        .tick_project(
            fixture.service(),
            &fixture.runtime(),
            &selection,
            &ClockAt(100),
            &mut journal,
        )
        .unwrap();
    let original = journal
        .load(&fixture.scope)
        .unwrap()
        .unwrap()
        .checkpoint
        .incident
        .unwrap()
        .id;
    fixture.reopen();
    assert!(
        fixture.service().published().unwrap().1.authority_epoch > fixture.scope.authority_epoch
    );
    let before = fixture.service().published().unwrap().0;
    program
        .tick_project(
            fixture.service(),
            &fixture.runtime(),
            &selection,
            &ClockAt(30_100),
            &mut journal,
        )
        .unwrap();
    let incident = journal
        .load(&fixture.scope)
        .unwrap()
        .unwrap()
        .checkpoint
        .incident
        .unwrap();
    assert_eq!(incident.id, original);
    let escalation = incident.escalation.unwrap();
    assert_eq!(escalation.deliveries, 0);
    assert!(!escalation.queued);
    assert_eq!(fixture.service().published().unwrap().0, before);

    let denied = fixture.authority(Principal::User {
        user_id: "owner".into(),
    });
    assert!(matches!(
        program.tick_project(
            fixture.service(),
            &denied,
            &selection,
            &ClockAt(30_101),
            &mut journal
        ),
        Err(Error::Port(PortError::Denied))
    ));
}

#[test]
fn program_entry_observes_cancelled_attempt_after_runtime_stop_clears_the_active_pointer() {
    let mut fixture = Fixture::new();
    let project = ProjectId::parse(fixture.scope.project_id.clone()).unwrap();
    let ids = [fixture.scope.work_id.clone()];
    let selection = program::ProgramSelection {
        project_id: &project,
        work_ids: &ids,
    };
    let program = program::ProgramPatrol::new(Policy::default()).unwrap();
    let mut journal = EncodedJournal::default();
    for now in [100, 30_100] {
        assert_eq!(
            program
                .tick_project(
                    fixture.service(),
                    &fixture.runtime(),
                    &selection,
                    &ClockAt(now),
                    &mut journal,
                )
                .unwrap(),
            1
        );
    }
    let original = journal.load(&fixture.scope).unwrap().unwrap();
    let incident = original.checkpoint.incident.unwrap();
    assert!(!matches!(incident.phase, Phase::Resolved { .. }));
    let escalation = incident.escalation.unwrap();
    assert_eq!(escalation.deliveries, 0);
    assert!(!escalation.queued);

    fixture.apply(
        Principal::Supervisor {
            session_id: "supervisor".into(),
        },
        vec![Operation::Cancel {
            work_id: fixture.scope.work_id.clone(),
        }],
    );
    assert_eq!(
        program
            .tick_project(
                fixture.service(),
                &fixture.runtime(),
                &selection,
                &ClockAt(30_101),
                &mut journal,
            )
            .unwrap(),
        1
    );
    assert!(!matches!(
        journal
            .load(&fixture.scope)
            .unwrap()
            .unwrap()
            .checkpoint
            .incident
            .unwrap()
            .phase,
        Phase::Resolved { .. }
    ));

    fixture.apply(
        Principal::Runtime,
        vec![Operation::RuntimeStopped {
            assignment_id: fixture.scope.assignment_id.clone(),
            receipt: fixture.receipt.clone(),
            completed: false,
        }],
    );
    let (before, snapshot) = fixture.service().published().unwrap();
    let work = &snapshot.tickets[&fixture.scope.work_id];
    assert_eq!(work.state, WorkState::Cancelled);
    assert!(work.active_assignment.is_none());
    assert!(work.current_submission.is_none());
    assert!(snapshot.assignments[&fixture.scope.assignment_id].process_stopped);
    assert_eq!(
        program
            .tick_project(
                fixture.service(),
                &fixture.runtime(),
                &selection,
                &ClockAt(30_102),
                &mut journal,
            )
            .unwrap(),
        1
    );
    let resolved = journal.load(&fixture.scope).unwrap().unwrap();
    assert!(resolved.version > original.version);
    let resolved = resolved.checkpoint.incident.unwrap();
    assert_eq!(resolved.id, incident.id);
    assert!(matches!(resolved.phase, Phase::Resolved { .. }));
    let escalation = resolved.escalation.unwrap();
    assert_eq!(escalation.deliveries, 0);
    assert!(!escalation.queued);
    assert_eq!(fixture.service().published().unwrap().0, before);
}

#[test]
fn program_entry_selection_cannot_cross_project_or_duplicate_a_work() {
    let fixture = Fixture::new();
    let program = program::ProgramPatrol::new(Policy::default()).unwrap();
    let project = ProjectId::parse(fixture.scope.project_id.clone()).unwrap();
    let other = ProjectId::parse("other-project").unwrap();
    let ids = [fixture.scope.work_id.clone()];
    let duplicate = [fixture.scope.work_id.clone(), fixture.scope.work_id.clone()];
    let mut journal = EncodedJournal::default();
    assert!(matches!(
        program.tick_project(
            fixture.service(),
            &fixture.runtime(),
            &program::ProgramSelection {
                project_id: &other,
                work_ids: &ids
            },
            &ClockAt(100),
            &mut journal
        ),
        Err(Error::Port(PortError::Denied))
    ));
    assert!(journal.bytes.is_none());
    assert!(matches!(
        program.tick_project(
            fixture.service(),
            &fixture.runtime(),
            &program::ProgramSelection {
                project_id: &project,
                work_ids: &duplicate
            },
            &ClockAt(100),
            &mut journal
        ),
        Err(Error::InvalidConfiguration)
    ));
    assert!(journal.bytes.is_none());
}

#[test]
fn program_entry_authorizes_all_valid_ready_selections_above_the_inspect_batch_limit() {
    for count in [33, 64] {
        let mut fixture = Fixture::new();
        let project = ProjectId::parse(fixture.scope.project_id.clone()).unwrap();
        let contract = fixture.service().published().unwrap().1.tickets[&fixture.scope.work_id]
            .contract
            .clone();
        let mut work_ids = vec![fixture.scope.work_id.clone()];
        for first in (1..count).step_by(16) {
            let mut operations = Vec::new();
            for index in first..(first + 16).min(count) {
                let id = format!("batch-work-{index}");
                operations.push(Operation::Create {
                    temp_id: id.clone(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: contract.clone(),
                    depends_on: BTreeSet::new(),
                });
                operations.push(Operation::AssociateProject {
                    ticket_id: id,
                    project_id: project.clone(),
                });
            }
            let receipt = fixture.apply(
                Principal::Supervisor {
                    session_id: "supervisor".into(),
                },
                operations,
            );
            work_ids.extend(receipt.ids.into_values());
        }
        assert_eq!(work_ids.len(), count);
        let before = fixture.service().published().unwrap().0;
        let mut journal = EncodedJournal::default();
        let program = program::ProgramPatrol::new(Policy::default()).unwrap();
        assert_eq!(
            program
                .tick_project(
                    fixture.service(),
                    &fixture.runtime(),
                    &program::ProgramSelection {
                        project_id: &project,
                        work_ids: &work_ids
                    },
                    &ClockAt(100),
                    &mut journal
                )
                .unwrap(),
            1
        );
        assert_eq!(fixture.service().published().unwrap().0, before);
        assert!(journal.load(&fixture.scope).unwrap().is_some());
    }
}

#[test]
fn staged_settlement_does_not_interrupt_the_next_work_in_the_same_pass() {
    let mut fixture = Fixture::new();
    let first = fixture.scope.work_id.clone();
    let project = ProjectId::parse(&fixture.scope.project_id).unwrap();
    let supervisor = Principal::Supervisor {
        session_id: "supervisor".into(),
    };
    let initial = fixture.service().published().unwrap().1;
    let contract = initial.tickets[&first].contract.clone();
    let second = fixture
        .apply(
            supervisor.clone(),
            vec![
                Operation::Create {
                    temp_id: "other".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: contract.clone(),
                    depends_on: BTreeSet::new(),
                },
                Operation::AssociateProject {
                    ticket_id: "other".into(),
                    project_id: project.clone(),
                },
            ],
        )
        .ids["other"]
        .clone();
    let tree = fixture.root.0.join("worktree-two");
    std::fs::create_dir(&tree).unwrap();
    let tree = tree.to_string_lossy().into_owned();
    let mut workspace = initial.assignments[&fixture.scope.assignment_id]
        .workspace
        .clone()
        .unwrap();
    workspace.branch = "second".into();
    workspace.worktree = tree.clone();
    workspace.write_roots = vec![tree.clone()];
    workspace.claims = BTreeSet::from([format!("worktree:{tree}")]);
    fixture.apply(
        supervisor,
        vec![
            Operation::SetProjectContext {
                work_id: second.clone(),
                context: bamboo_tickets::ProjectContextSnapshot {
                    project_id: project.clone(),
                    project_revision: 1,
                    resource_revision: 1,
                    workspace_binding: WorkspaceBinding {
                        path: workspace.repo.clone(),
                        label: None,
                        git_common_dir: None,
                    },
                    contract_revision: 1,
                    contract,
                    sources: BTreeMap::new(),
                },
            },
            Operation::Ready {
                work_id: second.clone(),
            },
            Operation::Start {
                work_id: second.clone(),
                temp_id: "attempt".into(),
                workspace: Some(workspace),
            },
        ],
    );

    let request = configured_budget_request(&fixture, 240);
    let service = fixture.service();
    let authority = fixture.runtime();
    let clock = ClockAt(100);
    let mut budget = budget::TicketBudget {
        service,
        authority: &authority,
        clock: &clock,
    };
    let reservation = budget.reserve(&request).unwrap();
    let before = service.published().unwrap().1;
    let work_ids = [first.clone(), second];
    let mut visited = Vec::new();
    let checked = program::ProgramPatrol::new(Policy::default())
        .unwrap()
        .visit_project_with_observations(
            service,
            &authority,
            &program::ProgramSelection {
                project_id: &project,
                work_ids: &work_ids,
            },
            &clock,
            &mut EncodedJournal::default(),
            &mut |scope| host::read_observation(service, &authority, scope),
            &mut |scope, _, _, _| {
                if scope.work_id == first {
                    budget.settle(&reservation, Usage::Unknown)?;
                }
                visited.push(scope.work_id.clone());
                Ok(())
            },
        )
        .unwrap();
    let after = service.published().unwrap().1;
    assert_eq!(checked, 2);
    assert_eq!(visited, work_ids);
    assert!(after.seq > before.seq);
    assert_eq!(
        after.execution_facts_revision(),
        before.execution_facts_revision()
    );
}

struct Probe {
    observed: host::TicketObservation,
    journal: EncodedJournal,
    queues: usize,
    reserve_calls: usize,
}
impl CheckpointPort for Probe {
    fn load(&mut self, scope: &Scope) -> Result<Option<StoredCheckpoint>, PortError> {
        self.journal.load(scope)
    }
    fn save(&mut self, expected: Option<u64>, cp: &Checkpoint) -> Result<u64, PortError> {
        self.journal.save(expected, cp)
    }
}
impl ObservationPort for Probe {
    fn observation(&mut self, scope: &Scope, cursor: u64) -> Result<Observation, PortError> {
        self.observed.observation(scope, cursor)
    }
    fn diagnostic_input(
        &mut self,
        scope: &Scope,
        since: u64,
        through: &Observation,
    ) -> Result<DiagnosticInput, PortError> {
        self.observed.diagnostic_input(scope, since, through)
    }
}
impl BudgetPort for Probe {
    fn reserve(&mut self, _request: &DiagnosticRequest) -> Result<Reservation, BudgetBlock> {
        self.reserve_calls += 1;
        Err(BudgetBlock::Unavailable)
    }
    fn settle(&mut self, _reservation: &Reservation, _usage: Usage) -> Result<(), PortError> {
        Err(PortError::Unavailable)
    }
}
impl EscalationPort for Probe {
    fn queue_escalation(&mut self, _record: &Escalation) -> Result<(), PortError> {
        self.queues += 1;
        Ok(())
    }
}
#[derive(Default)]
struct NoProvider {
    calls: usize,
}
impl ReadOnlyDiagnosticProvider for NoProvider {
    fn identity(&self) -> (&str, &str) {
        ("disabled", "disabled")
    }
    fn submit(&mut self, _: &DiagnosticRequest) -> Result<(), PortError> {
        self.calls += 1;
        Err(PortError::Denied)
    }
    fn status(&mut self, _: &OperationId) -> Result<DiagnosticStatus, PortError> {
        self.calls += 1;
        Err(PortError::Denied)
    }
}

fn pass(fixture: &Fixture, journal: EncodedJournal, now: u64) -> (Report, Probe, NoProvider) {
    let mut probe = Probe {
        observed: fixture.observation(),
        journal,
        queues: 0,
        reserve_calls: 0,
    };
    let mut provider = NoProvider::default();
    let report = Patrol::new(Policy::default(), None)
        .unwrap()
        .tick(&fixture.scope, &ClockAt(now), &mut probe, &mut provider)
        .unwrap();
    (report, probe, provider)
}

#[test]
fn production_projection_keeps_unsupported_measurements_unknown_and_is_single_use() {
    let fixture = Fixture::new();
    let mut observed = fixture.observation();
    let value = observed.observation(&fixture.scope, 0).unwrap();
    assert_eq!(value.started_at_ms, None);
    assert_eq!(value.heartbeat_at_ms, None);
    assert_eq!(value.progress, None);
    assert_eq!(value.expected_wait, None);
    assert!(!value.terminal);
    assert_eq!(value.kind, ObservationKind::Snapshot);
    assert_eq!(
        observed.observation(&fixture.scope, value.cursor),
        Err(PortError::Unavailable)
    );
    assert!(observed
        .diagnostic_input(&fixture.scope, 0, &value)
        .is_err());
}

#[test]
fn encoded_restart_and_repeated_canonical_snapshots_keep_one_incident_and_escalation() {
    let fixture = Fixture::new();
    let (report, probe, provider) = pass(&fixture, EncodedJournal::default(), 100);
    assert_eq!(report.status, Status::Incident);
    assert_eq!(provider.calls, 0);
    let id = report.incident.clone();
    let (report, probe, provider) = pass(&fixture, probe.journal, 101);
    assert_eq!(report.status, Status::NeedsSupervisor);
    assert_eq!(probe.queues, 1);
    assert_eq!(probe.reserve_calls, 0);
    assert_eq!(provider.calls, 0);
    let recovered = EncodedJournal {
        bytes: probe.journal.bytes.clone(),
    };
    let (report, mut probe, provider) = pass(&fixture, recovered, 102);
    assert_eq!(report.incident, id);
    assert_eq!(probe.queues, 0);
    assert_eq!(provider.calls, 0);
    let checkpoint = probe.load(&fixture.scope).unwrap().unwrap().checkpoint;
    assert_eq!(checkpoint.incident.unwrap().reason, Reason::EvidenceUnknown);
}

#[test]
fn actual_ticket_writer_restart_retains_original_dispatch_epoch_and_incident_identity() {
    let mut fixture = Fixture::new();
    let (first, probe, _) = pass(&fixture, EncodedJournal::default(), 100);
    let original_scope = fixture.scope.clone();
    fixture.reopen();
    assert!(
        fixture.service().published().unwrap().1.authority_epoch > original_scope.authority_epoch
    );
    let recovered_scope = host::scope_for_assignment(
        fixture.service(),
        &fixture.runtime(),
        &original_scope.project_id,
        &original_scope.work_id,
        &original_scope.assignment_id,
    )
    .unwrap();
    assert_eq!(recovered_scope, original_scope);
    let (second, mut probe, provider) = pass(&fixture, probe.journal, 101);
    assert_eq!(first.incident, second.incident);
    assert_eq!(provider.calls, 0);
    assert_eq!(probe.queues, 1);
    let incident = probe
        .load(&fixture.scope)
        .unwrap()
        .unwrap()
        .checkpoint
        .incident
        .unwrap();
    assert_eq!(
        incident.escalation.unwrap().reason,
        SupervisorReason::ReconcileReceipt
    );
    assert_eq!(incident.attempts, 0);
}

#[test]
fn completed_receipt_reconciliation_changes_no_effective_progress_or_patrol_identity() {
    let mut fixture = Fixture::new();
    let (first, probe, _) = pass(&fixture, EncodedJournal::default(), 100);
    fixture.reopen();
    fixture.apply(
        Principal::Runtime,
        vec![Operation::RuntimeStopped {
            assignment_id: fixture.scope.assignment_id.clone(),
            receipt: fixture.receipt.clone(),
            completed: true,
        }],
    );
    fixture.apply(
        Principal::Runtime,
        vec![Operation::ReconcileCompleted {
            assignment_id: fixture.scope.assignment_id.clone(),
            receipt: fixture.receipt.clone(),
        }],
    );
    let snapshot = fixture.service().published().unwrap().1;
    assert_ne!(
        snapshot.assignments[&fixture.scope.assignment_id].authority_epoch,
        fixture.scope.authority_epoch
    );
    let actual = host::scope_for_assignment(
        fixture.service(),
        &fixture.runtime(),
        &fixture.scope.project_id,
        &fixture.scope.work_id,
        &fixture.scope.assignment_id,
    )
    .unwrap();
    assert_eq!(actual, fixture.scope);
    let owner = fixture.authority(Principal::User {
        user_id: "owner".into(),
    });
    let commit = fixture.service().published().unwrap().0;
    let inspect = |sections| {
        fixture
            .service()
            .work_inspect_sections(
                &owner,
                std::slice::from_ref(&actual.work_id),
                &bamboo_tickets::InspectOptions {
                    sections,
                    depth: 0,
                    budget_bytes: 65536,
                    fixed_commit: Some(commit.clone()),
                },
            )
            .unwrap()
            .data
            .remove(0)
    };
    let row = inspect(BTreeSet::from([
        bamboo_tickets::InspectSection::Assignments,
    ]));
    assert_eq!(
        row.dispatch_authority_epochs,
        BTreeMap::from([(actual.assignment_id.clone(), actual.authority_epoch)])
    );
    assert!(inspect(BTreeSet::new())
        .dispatch_authority_epochs
        .is_empty());
    let (report, mut probe, provider) = pass(&fixture, probe.journal, 101);
    assert_eq!(report.incident, first.incident);
    assert_ne!(report.status, Status::Resolved);
    assert_eq!(provider.calls, 0);
    assert!(!matches!(
        probe
            .load(&fixture.scope)
            .unwrap()
            .unwrap()
            .checkpoint
            .incident
            .unwrap()
            .phase,
        Phase::Resolved { .. }
    ));
}

#[test]
fn cancellation_is_not_terminal_evidence_until_the_exact_runtime_stop_is_confirmed() {
    let mut fixture = Fixture::new();
    let (_, probe, _) = pass(&fixture, EncodedJournal::default(), 100);
    fixture.apply(
        Principal::Supervisor {
            session_id: "supervisor".into(),
        },
        vec![Operation::Cancel {
            work_id: fixture.scope.work_id.clone(),
        }],
    );
    let (report, probe, _) = pass(&fixture, probe.journal, 101);
    assert_ne!(report.status, Status::Resolved);
    fixture.apply(
        Principal::Runtime,
        vec![Operation::RuntimeStopped {
            assignment_id: fixture.scope.assignment_id.clone(),
            receipt: fixture.receipt.clone(),
            completed: false,
        }],
    );
    let (report, _, provider) = pass(&fixture, probe.journal, 102);
    assert_eq!(report.status, Status::Resolved);
    assert_eq!(provider.calls, 0);
    assert_eq!(
        fixture.service().published().unwrap().1.tickets[&fixture.scope.work_id].state,
        WorkState::Cancelled
    );
}

#[test]
fn foreign_project_generation_epoch_binding_and_worker_readers_are_denied() {
    let fixture = Fixture::new();
    for change in 0..4 {
        let mut scope = fixture.scope.clone();
        match change {
            0 => scope.project_id = "other-project".into(),
            1 => scope.generation += 1,
            2 => scope.authority_epoch += 1,
            _ => scope.assignment_id = "other-assignment".into(),
        }
        assert!(matches!(
            host::read_observation(fixture.service(), &fixture.runtime(), &scope),
            Err(PortError::Denied)
        ));
    }
    let mut wrong = binding();
    wrong.binding_revision += 1;
    let wrong = Authority::from_verified_host(wrong, Principal::Runtime);
    assert!(matches!(
        host::read_observation(fixture.service(), &wrong, &fixture.scope),
        Err(PortError::Denied)
    ));
    let worker = fixture.authority(Principal::Worker {
        assignment_id: fixture.scope.assignment_id.clone(),
        generation: fixture.scope.generation,
        run_id: fixture.receipt.run_id.clone(),
        session_id: fixture.receipt.session_id.clone(),
    });
    assert!(matches!(
        host::read_observation(fixture.service(), &worker, &fixture.scope),
        Err(PortError::Denied)
    ));
}

#[test]
fn codec_rejects_corruption_unknown_schema_and_cross_scope_without_empty_fallback() {
    let fixture = Fixture::new();
    let (_, probe, _) = pass(&fixture, EncodedJournal::default(), 100);
    let bytes = probe.journal.bytes.unwrap();
    let mut corrupt: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    corrupt["record"]["checkpoint"]["last_check_ms"] = 9.into();
    assert!(checkpoint::decode(&fixture.scope, &serde_json::to_vec(&corrupt).unwrap()).is_err());
    let mut future: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    future["schema"] = 2.into();
    assert!(checkpoint::decode(&fixture.scope, &serde_json::to_vec(&future).unwrap()).is_err());
    let mut foreign = fixture.scope.clone();
    foreign.project_id = "other".into();
    assert!(checkpoint::decode(&foreign, &bytes).is_err());
    assert!(checkpoint::decode(
        &fixture.scope,
        &vec![b' '; checkpoint::MAX_CHECKPOINT_BYTES + 1]
    )
    .is_err());
    assert_ne!(
        checkpoint::scope_key(&fixture.scope).unwrap(),
        checkpoint::scope_key(&foreign).unwrap()
    );
}

#[test]
fn codec_cas_cannot_reset_attempts_erase_incident_or_redeliver_an_acked_escalation() {
    let fixture = Fixture::new();
    let (_, probe, _) = pass(&fixture, EncodedJournal::default(), 100);
    let (_, mut probe, _) = pass(&fixture, probe.journal, 101);
    let old = probe.load(&fixture.scope).unwrap().unwrap();
    let mut erased = old.checkpoint.clone();
    erased.incident = None;
    assert_eq!(
        probe.save(Some(old.version), &erased),
        Err(PortError::Conflict)
    );
    let mut replay = old.checkpoint.clone();
    replay
        .incident
        .as_mut()
        .unwrap()
        .escalation
        .as_mut()
        .unwrap()
        .queued = false;
    assert_eq!(
        probe.save(Some(old.version), &replay),
        Err(PortError::Conflict)
    );
    assert_eq!(
        probe.save(Some(old.version - 1), &old.checkpoint),
        Err(PortError::Conflict)
    );
    let mut previous = old.checkpoint;
    previous.incident.as_mut().unwrap().attempts = 2;
    let mut reset = previous.clone();
    reset.incident.as_mut().unwrap().attempts = 0;
    assert_eq!(
        checkpoint::validate_update(&previous, &reset),
        Err(PortError::Conflict)
    );
}

#[test]
fn checkpoint_keeps_original_pending_diagnostic_request_and_budget_receipt_on_redecode() {
    let fixture = Fixture::new();
    let (_, mut probe, _) = pass(&fixture, EncodedJournal::default(), 100);
    let mut cp = probe.load(&fixture.scope).unwrap().unwrap().checkpoint;
    let incident = cp.incident.as_mut().unwrap();
    incident.attempts = 1;
    let request = DiagnosticRequest {
        operation: OperationId {
            incident: incident.id.clone(),
            kind: OperationKind::Diagnostic(1),
        },
        model: Model {
            provider: "controlled".into(),
            model: "small".into(),
            max_input_tokens: 100,
            max_output_tokens: 20,
            max_evidence_bytes: 1024,
            max_evidence_refs: 2,
        },
        deadline_ms: 150,
        input: DiagnosticInput {
            scope: fixture.scope.clone(),
            source_revision: cp.source_revision,
            since_cursor: cp.cursor,
            through_cursor: cp.cursor,
            summary: "last tool/wait evidence".into(),
            references: vec![EvidenceRef {
                id: "authorized-ref".into(),
                revision: 1,
            }],
            input_tokens: 50,
            input_token_basis: Default::default(),
        },
    };
    let reservation = Reservation {
        operation: request.operation.clone(),
        request: Box::new(request.clone()),
        receipt: "canonical-budget-receipt".into(),
    };
    incident.pending_settlement = Some(reservation.clone());
    incident.phase = Phase::Diagnosing {
        request: Box::new(request),
        reservation,
    };
    let recovered =
        checkpoint::decode(&fixture.scope, &checkpoint::encode(7, &cp).unwrap()).unwrap();
    assert_eq!(recovered.version, 7);
    assert_eq!(recovered.checkpoint, cp);
    assert_eq!(recovered.checkpoint.incident.unwrap().attempts, 1);
}

fn configured_budget_request(fixture: &Fixture, limit: u64) -> DiagnosticRequest {
    use bamboo_tickets::WorkTokenLimits;
    let owner = fixture.authority(Principal::User {
        user_id: "budget-owner".into(),
    });
    fixture
        .service()
        .configure_work_token_budget(
            &owner,
            0,
            WorkTokenLimits {
                work_tokens: BTreeMap::from([(fixture.scope.work_id.clone(), limit)]),
                utc_day_tokens: limit,
                total_tokens: limit,
            },
        )
        .unwrap();
    let observation = fixture
        .observation()
        .observation(&fixture.scope, 0)
        .unwrap();
    DiagnosticRequest {
        operation: OperationId {
            incident: IncidentId {
                scope: fixture.scope.clone(),
                progress_sequence: 0,
            },
            kind: OperationKind::Diagnostic(1),
        },
        model: Model {
            provider: "unexecuted-provider".into(),
            model: "unexecuted-model".into(),
            max_input_tokens: 100,
            max_output_tokens: 20,
            max_evidence_bytes: 1024,
            max_evidence_refs: 2,
        },
        deadline_ms: 1000,
        input: DiagnosticInput {
            scope: fixture.scope.clone(),
            source_revision: observation.source_revision,
            since_cursor: observation.cursor,
            through_cursor: observation.cursor,
            summary: "Authoritative scoped facts".into(),
            references: vec![],
            input_tokens: 10,
            input_token_basis: Default::default(),
        },
    }
}

#[test]
fn real_ticket_budget_port_reopens_unknown_charge_and_settles_after_cancellation() {
    let mut fixture = Fixture::new();
    let request = configured_budget_request(&fixture, 120);
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(100),
    };
    let receipt = budget.reserve(&request).unwrap();
    assert_eq!(budget.reserve(&request).unwrap(), receipt);
    budget.settle(&receipt, Usage::Unknown).unwrap();
    drop(budget);
    fixture.reopen();
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(101),
    };
    assert_eq!(budget.reserve(&request), Err(BudgetBlock::Unavailable));
    assert_eq!(
        fixture
            .service()
            .work_token_budget(&authority)
            .unwrap()
            .unwrap()
            .total_charged,
        120
    );
    let mut changed = request.clone();
    changed.model.max_output_tokens += 1;
    assert_eq!(budget.reserve(&changed), Err(BudgetBlock::Unavailable));
    drop(budget);
    let work_id = fixture.scope.work_id.clone();
    fixture.apply(
        Principal::Supervisor {
            session_id: "supervisor".into(),
        },
        vec![Operation::Cancel { work_id }],
    );
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(102),
    };
    budget
        .settle(
            &receipt,
            Usage::Known {
                input_tokens: 10,
                output_tokens: 5,
            },
        )
        .unwrap();
    drop(budget);
    fixture.reopen();
    let known_commit = fixture.service().published().unwrap().0;
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(103),
    };
    budget.settle(&receipt, Usage::Unknown).unwrap();
    assert_eq!(fixture.service().published().unwrap().0, known_commit);
    let mut wrong = receipt.clone();
    wrong.receipt.push_str("-mismatch");
    assert!(budget.settle(&wrong, Usage::Unknown).is_err());
    assert_eq!(
        fixture
            .service()
            .work_token_budget(&authority)
            .unwrap()
            .unwrap()
            .total_charged,
        15
    );
    assert_eq!(
        fixture.service().published().unwrap().1.tickets[&fixture.scope.work_id].state,
        WorkState::Cancelled
    );
}

#[test]
fn real_ticket_budget_port_preserves_over_cap_finding_across_restart() {
    let mut fixture = Fixture::new();
    let request = configured_budget_request(&fixture, 240);
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(100),
    };
    let receipt = budget.reserve(&request).unwrap();
    let over_cap = Usage::Known {
        input_tokens: 10,
        output_tokens: 21,
    };
    budget.settle(&receipt, over_cap).unwrap();
    assert_eq!(budget.reserve(&request), Err(BudgetBlock::Unavailable));
    let mut next = request;
    next.operation.kind = OperationKind::Diagnostic(2);
    assert_eq!(budget.reserve(&next), Err(BudgetBlock::Unavailable));
    drop(budget);
    fixture.reopen();
    let over_cap_commit = fixture.service().published().unwrap().0;
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(101),
    };
    budget.settle(&receipt, over_cap).unwrap();
    budget.settle(&receipt, Usage::Unknown).unwrap();
    assert_eq!(fixture.service().published().unwrap().0, over_cap_commit);
    let ledger = fixture
        .service()
        .work_token_budget(&authority)
        .unwrap()
        .unwrap();
    let reservation = ledger.reservations.values().next().unwrap();
    assert_eq!(reservation.receipt, receipt.receipt);
    assert_eq!(reservation.over_cap_usage.unwrap().output_tokens, Some(21));
    assert_eq!(ledger.reservations.len(), 1);
    assert_eq!(ledger.total_charged, 120);
    assert_eq!(ledger.daily_charged, 120);
    assert_eq!(ledger.work_charged[&fixture.scope.work_id], 120);
}

#[test]
fn replay_receipt_that_expires_during_admission_keeps_the_original_charge() {
    struct AdvancingClock(std::cell::Cell<u64>);
    impl Clock for AdvancingClock {
        fn now_ms(&self) -> u64 {
            self.0.replace(1000)
        }
    }
    let fixture = Fixture::new();
    let request = configured_budget_request(&fixture, 120);
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(100),
    };
    let receipt = budget.reserve(&request).unwrap();
    let commit = fixture.service().published().unwrap().0;
    let clock = AdvancingClock(std::cell::Cell::new(101));
    budget.clock = &clock;
    assert_eq!(budget.reserve(&request), Err(BudgetBlock::Unavailable));
    assert_eq!(fixture.service().published().unwrap().0, commit);
    let ledger = fixture
        .service()
        .work_token_budget(&authority)
        .unwrap()
        .unwrap();
    assert_eq!(ledger.total_charged, 120);
    assert_eq!(ledger.reservations.len(), 1);
    assert_eq!(
        ledger.reservations.values().next().unwrap().receipt,
        receipt.receipt
    );
}

#[test]
fn a_concurrent_accounting_halt_fences_an_unsettled_receipt_replay() {
    struct ClockWithHook<F>(std::cell::Cell<Option<F>>);
    impl<F: FnOnce()> Clock for ClockWithHook<F> {
        fn now_ms(&self) -> u64 {
            if let Some(publish) = self.0.take() {
                publish();
            }
            101
        }
    }
    let fixture = Fixture::new();
    let request = configured_budget_request(&fixture, 360);
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(100),
    };
    let original = budget.reserve(&request).unwrap();
    let mut other = request.clone();
    other.operation.kind = OperationKind::Diagnostic(2);
    let exceeded = budget.reserve(&other).unwrap();
    let clock = ClockWithHook(std::cell::Cell::new(Some(|| {
        budget
            .settle(
                &exceeded,
                Usage::Known {
                    input_tokens: 10,
                    output_tokens: 21,
                },
            )
            .unwrap();
    })));
    let mut replay = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &clock,
    };
    assert_eq!(replay.reserve(&request), Err(BudgetBlock::Unavailable));
    let ledger = fixture
        .service()
        .work_token_budget(&authority)
        .unwrap()
        .unwrap();
    assert_eq!(ledger.total_charged, 240);
    assert_eq!(ledger.reservations.len(), 2);
    assert!(ledger.reservations.values().any(|record| {
        record.receipt == original.receipt
            && record.usage.is_none()
            && record.over_cap_usage.is_none()
    }));
    assert!(ledger
        .reservations
        .values()
        .any(|record| { record.receipt == exceeded.receipt && record.over_cap_usage.is_some() }));
}

#[test]
fn partial_provider_overrun_halts_the_exact_real_receipt() {
    let mut fixture = Fixture::new();
    let request = configured_budget_request(&fixture, 240);
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(100),
    };
    let receipt = budget.reserve(&request).unwrap();
    let admission_commit = fixture.service().published().unwrap().0;
    assert_eq!(budget.confirm_submission(&receipt), Ok(()));
    let supervisor = fixture.authority(Principal::Supervisor {
        session_id: "supervisor".into(),
    });
    let supervisor_budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &supervisor,
        clock: &ClockAt(100),
    };
    assert_eq!(
        supervisor_budget.confirm_submission(&receipt),
        Err(PortError::Denied)
    );
    let mut wrong = receipt.clone();
    wrong.receipt.push_str("-mismatch");
    assert_eq!(budget.confirm_submission(&wrong), Err(PortError::Denied));
    assert_eq!(fixture.service().published().unwrap().0, admission_commit);
    let usage = Usage::OverCap {
        input_tokens: None,
        output_tokens: Some(21),
        total_tokens: None,
    };
    budget.settle(&receipt, usage).unwrap();
    assert_eq!(budget.confirm_submission(&receipt), Err(PortError::Denied));
    drop(budget);
    fixture.reopen();
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(101),
    };
    budget.settle(&receipt, usage).unwrap();
    let ledger = fixture
        .service()
        .work_token_budget(&authority)
        .unwrap()
        .unwrap();
    let entry = ledger.reservations.values().next().unwrap();
    assert_eq!(entry.receipt, receipt.receipt);
    assert_eq!(entry.over_cap_usage.unwrap().input_tokens, None);
    assert_eq!(entry.over_cap_usage.unwrap().output_tokens, Some(21));
    assert_eq!(ledger.total_charged, 120);
}

#[test]
fn total_only_provider_overrun_halts_the_original_work_receipt() {
    let fixture = Fixture::new();
    let request = configured_budget_request(&fixture, 240);
    let authority = fixture.runtime();
    let mut budget = budget::TicketBudget {
        service: fixture.service(),
        authority: &authority,
        clock: &ClockAt(100),
    };
    let receipt = budget.reserve(&request).unwrap();
    budget
        .settle(
            &receipt,
            Usage::OverCap {
                input_tokens: None,
                output_tokens: None,
                total_tokens: Some(121),
            },
        )
        .unwrap();
    assert_eq!(budget.confirm_submission(&receipt), Err(PortError::Denied));
    let ledger = fixture
        .service()
        .work_token_budget(&authority)
        .unwrap()
        .unwrap();
    let entry = ledger.reservations.values().next().unwrap();
    assert_eq!(entry.receipt, receipt.receipt);
    assert_eq!(entry.over_cap_usage.unwrap().total_tokens, Some(121));
    assert_eq!(ledger.total_charged, 120);
}

#[test]
fn ticket_watch_rechecks_submitted_stop_and_dependency_release_without_card_edits() {
    use bamboo_domain::{Observation, Session, SessionCallerReference};
    use bamboo_orchestration::ticket_progress::{condition, observe, review};
    let mut fixture = Fixture::new();
    let caller = SessionCallerReference::from(&Session::new("observer", "test"));
    let owner = Principal::User {
        user_id: "owner".into(),
    };
    let work_id = fixture.scope.work_id.clone();
    let assignment_id = fixture.scope.assignment_id.clone();
    let active = fixture.service().published().unwrap().1;
    let watch = condition(&caller, &active, &active.tickets[&work_id]).unwrap();
    let dependent = fixture
        .apply(
            owner.clone(),
            vec![
                Operation::Create {
                    temp_id: "dependent".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: active.tickets[&work_id].contract.clone(),
                    depends_on: BTreeSet::from([work_id.clone()]),
                },
                Operation::AssociateProject {
                    ticket_id: "dependent".into(),
                    project_id: active.project.links[&work_id].clone(),
                },
                Operation::Ready {
                    work_id: "dependent".into(),
                },
            ],
        )
        .ids["dependent"]
        .clone();
    let waiting = fixture.service().published().unwrap().1;
    // Merely publishing a different card cannot wake the running Worker.
    assert_eq!(
        observe(&caller, &waiting, &waiting.tickets[&work_id], &watch.target),
        Observation::Pending
    );
    let release = condition(&caller, &waiting, &waiting.tickets[&dependent]).unwrap();
    let dependency =
        |s: &bamboo_tickets::Snapshot| observe(&caller, s, &s.tickets[&dependent], &release.target);
    let artifact = fixture
        .service()
        .store_artifact(&fixture.runtime(), b"Verified checklist")
        .unwrap();
    let submission = fixture
        .apply(
            Principal::Worker {
                assignment_id: assignment_id.clone(),
                generation: fixture.scope.generation,
                run_id: fixture.receipt.run_id.clone(),
                session_id: fixture.receipt.session_id.clone(),
            },
            vec![Operation::Submit {
                assignment_id: assignment_id.clone(),
                temp_id: "submitted".into(),
                artifacts: vec![artifact],
                evidence: vec!["Checklist checked".into()],
            }],
        )
        .ids["submitted"]
        .clone();
    let submitted = fixture.service().published().unwrap().1;
    let ticket = &submitted.tickets[&work_id];
    assert!(ticket.active_assignment.is_none());
    assert_eq!(
        review(&submitted, ticket).unwrap()["process_stopped"],
        false
    );
    let stop = condition(&caller, &submitted, ticket).unwrap();
    assert_eq!(dependency(&submitted), Observation::Pending);
    assert_eq!(
        observe(&caller, &submitted, ticket, &stop.target),
        Observation::Pending
    );
    fixture.apply(
        Principal::Runtime,
        vec![Operation::RuntimeStopped {
            assignment_id,
            receipt: fixture.receipt.clone(),
            completed: true,
        }],
    );
    let stopped = fixture.service().published().unwrap().1;
    let current = &stopped.tickets[&work_id];
    assert_eq!(ticket.record_revision, current.record_revision);
    assert_eq!(review(&stopped, current).unwrap()["process_stopped"], true);
    assert_eq!(
        observe(&caller, &stopped, current, &stop.target),
        Observation::Satisfied
    );
    assert_eq!(dependency(&stopped), Observation::Pending);
    fixture.apply(
        owner,
        vec![Operation::Accept {
            work_id,
            submission_id: submission,
            evidence: vec!["Owner verified".into()],
        }],
    );
    let accepted = fixture.service().published().unwrap().1;
    assert_eq!(
        waiting.tickets[&dependent].record_revision,
        accepted.tickets[&dependent].record_revision
    );
    assert_eq!(dependency(&accepted), Observation::Satisfied);
}

#[test]
fn auto_work_review_uses_the_full_current_submission_and_never_overrides_verification() {
    use bamboo_orchestration::work_review::{ReviewRouting, WorkReviewEvidence, WorkReviewMode};
    for case in ["pinned", "extra", "unfinished", "failed"] {
        let mut fixture = Fixture::with_digest(Some(b"expected"));
        let assignment_id = fixture.scope.assignment_id.clone();
        let capture = |f: &Fixture| {
            WorkReviewEvidence::capture_for(
                f.service(),
                &f.runtime(),
                &f.scope.project_id,
                &f.scope.work_id,
                &f.scope.assignment_id,
                WorkReviewMode::Auto,
            )
        };
        let mut artifacts = vec![fixture
            .service()
            .store_artifact(&fixture.runtime(), b"expected")
            .unwrap()];
        if case == "extra" || case == "failed" {
            if case == "failed" {
                artifacts.clear();
            }
            artifacts.push(
                fixture
                    .service()
                    .store_artifact(&fixture.runtime(), b"other")
                    .unwrap(),
            );
        }
        let worker = Principal::Worker {
            assignment_id: assignment_id.clone(),
            generation: fixture.scope.generation,
            run_id: fixture.receipt.run_id.clone(),
            session_id: fixture.receipt.session_id.clone(),
        };
        if case == "unfinished" {
            fixture.apply(
                worker.clone(),
                vec![Operation::ReplacePlan {
                    assignment_id: assignment_id.clone(),
                    expected_plan_revision: 0,
                    steps: (0..9)
                        .map(|i| bamboo_tickets::LocalStep {
                            id: format!("step-{i}"),
                            parent: None,
                            title: "Check".into(),
                            completed: i < 8,
                            status: None,
                        })
                        .collect(),
                }],
            );
        }
        fixture.apply(
            worker,
            vec![Operation::Submit {
                assignment_id: assignment_id.clone(),
                temp_id: "delivery".into(),
                artifacts,
                evidence: vec!["verified".into(); 5],
            }],
        );
        let pending = capture(&fixture).unwrap();
        assert!(matches!(
            pending.routing(),
            Some(ReviewRouting::Defer("awaiting_stop"))
        ));
        assert!(pending.operation_id("ignored").is_err());
        fixture.apply(
            Principal::Runtime,
            vec![Operation::RuntimeStopped {
                assignment_id,
                receipt: fixture.receipt.clone(),
                completed: true,
            }],
        );
        let board = fixture.service().published().unwrap().1;
        let check = bamboo_orchestration::verification::assess(
            &board,
            &board.tickets[&fixture.scope.work_id],
        )
        .unwrap();
        use bamboo_orchestration::verification::Action;
        assert_eq!(
            check.action,
            match case {
                "failed" => Action::Correct,
                "pinned" => Action::AwaitOwner,
                _ => Action::Verify,
            }
        );
        if case == "failed" {
            assert!(
                capture(&fixture).is_err(),
                "the failed delivery left the current slot"
            );
            continue;
        }
        let evidence = capture(&fixture).unwrap();
        assert_eq!(
            serde_json::to_value(&evidence).unwrap()["text_truncated"],
            true
        );
        match (case, evidence.routing().unwrap()) {
            ("pinned", ReviewRouting::Skip("verified_single_artifact")) => {
                assert!(evidence.operation_id("ignored").is_err());
            }
            ("extra", ReviewRouting::Review("partial_content_check"))
            | ("unfinished", ReviewRouting::Review("unfinished_plan")) => {
                let id = evidence.operation_id("first").unwrap();
                assert!(id.starts_with("auto/"));
                let prepared = bamboo_orchestration::work_review::PreparedWorkReview::new(
                    evidence,
                    bamboo_domain::ProviderModelRef::new("fixture", "review"),
                    &id,
                    None,
                )
                .unwrap();
                fixture.reopen();
                assert_eq!(
                    capture(&fixture).unwrap().operation_id("retry").unwrap(),
                    id
                );
                fixture.apply(
                    Principal::User {
                        user_id: "owner".into(),
                    },
                    vec![Operation::Accept {
                        work_id: fixture.scope.work_id.clone(),
                        submission_id: prepared.evidence.submission_id.clone().unwrap(),
                        evidence: vec!["Owner checked".into()],
                    }],
                );
                assert!(matches!(
                    prepared.reserve(fixture.service(), &fixture.runtime(), 42),
                    Err(bamboo_tickets::Error::RevisionConflict)
                ));
            }
            other => panic!("unexpected routing {other:?}"),
        }
    }
}
