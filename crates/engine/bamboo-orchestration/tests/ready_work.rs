use async_trait::async_trait;
use bamboo_domain::{ProjectId, WorkspaceBinding};
use bamboo_orchestration::{
    ReadyBlockKind, ReadyDispatch, ReadyReconcile, ReadyWorkGrant, ReadyWorkHost, ReadyWorkPolicy,
    ReadyWorkScheduler,
};
use bamboo_tickets::*;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;

const ROUNDS: u32 = 4;

struct TestRoot(PathBuf);
impl TestRoot {
    fn new() -> Self {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "bamboo-orchestration-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            SERIAL.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }
}
impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn binding() -> ScopeBinding {
    ScopeBinding {
        scope_id: "ready-work-scope".into(),
        supervisor_session_id: "fixture-supervisor".into(),
        binding_revision: 1,
    }
}

fn contract(title: &str) -> Contract {
    Contract {
        title: title.into(),
        objective: format!("Deliver {title}"),
        constraints: vec!["Stay within the Host grant".into()],
        acceptance: vec!["Human checks the evidence".into()],
        user_acceptance_required: true,
        allowed_tools: BTreeSet::from(["Task".into()]),
    }
}

#[derive(Clone, Copy)]
enum PortError {
    Unavailable,
    Io,
}

impl PortError {
    fn error(self) -> Error {
        match self {
            Self::Unavailable => Error::AuthorityUnavailable("controlled Host outage".into()),
            Self::Io => std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "controlled transient I/O error",
            )
            .into(),
        }
    }
}

struct Host {
    service: Mutex<Option<Arc<TicketService>>>,
    authority_calls: AtomicUsize,
    budget_calls: AtomicUsize,
    budget_enabled: AtomicBool,
    preflight_delay_ms: AtomicU64,
    preflights: Mutex<Vec<String>>,
    dispatches: Mutex<Vec<Command>>,
    ensures: Mutex<Vec<String>>,
    ceilings: Mutex<Vec<u32>>,
    outcomes: Mutex<VecDeque<ReadyBlockKind>>,
    dispatch_errors: Mutex<VecDeque<PortError>>,
    ensure_errors: Mutex<VecDeque<PortError>>,
    error_after_commit: AtomicBool,
    conflict_once: AtomicBool,
    conflict_in_preflight: AtomicBool,
    program_passes: Mutex<Vec<(ProjectId, Vec<String>)>>,
    program_unavailable: AtomicBool,
    program_delay_ms: AtomicU64,
}

impl Host {
    fn service(&self) -> Arc<TicketService> {
        self.service.lock().unwrap().as_ref().unwrap().clone()
    }
    fn verified_authority(&self) -> Authority {
        Authority::from_verified_host(
            self.service().published().unwrap().1.binding,
            Principal::Supervisor {
                session_id: binding().supervisor_session_id,
            },
        )
    }
    fn next_outcome(&self, key: &str, max_rounds: u32) -> ReadyDispatch {
        self.ceilings.lock().unwrap().push(max_rounds);
        match self.outcomes.lock().unwrap().pop_front() {
            Some(kind) => ReadyDispatch::Blocked {
                kind,
                reason: format!("controlled {kind:?} outcome"),
            },
            None => ReadyDispatch::Observed {
                dispatch_key: key.into(),
            },
        }
    }
    fn advance_scope(&self) -> Result<()> {
        let service = self.service();
        let authority = self.verified_authority();
        let change = service.prepare_command(
            &authority,
            "controlled-intervening-scope-write",
            vec![Operation::Create {
                temp_id: "unrelated".into(),
                kind: TicketKind::Goal,
                parent: None,
                contract: contract("Scope changed"),
                depends_on: BTreeSet::new(),
            }],
        )?;
        service.execute(&authority, &change)?;
        Ok(())
    }
    fn restart_writer(&self, root: &Path) {
        let old = self.service.lock().unwrap().take().unwrap();
        drop(old);
        *self.service.lock().unwrap() =
            Some(Arc::new(TicketService::open(root, binding()).unwrap()));
    }
}

#[async_trait]
impl ReadyWorkHost for Host {
    async fn authority(&self) -> Result<(Arc<TicketService>, Authority)> {
        self.authority_calls.fetch_add(1, Ordering::SeqCst);
        Ok((self.service(), self.verified_authority()))
    }

    async fn check_budget(&self, max_rounds: u32) -> Result<()> {
        self.budget_calls.fetch_add(1, Ordering::SeqCst);
        if !self.budget_enabled.load(Ordering::SeqCst) || max_rounds != ROUNDS {
            return Err(Error::ResourceBlocked(
                "finite Host budget unavailable".into(),
            ));
        }
        Ok(())
    }

    async fn reconcile_program_patrol(
        &self,
        selection: &bamboo_orchestration::patrol::program::ProgramSelection<'_>,
        fence: &bamboo_orchestration::ReadyAdmissionFence,
    ) -> Result<()> {
        fence.check()?;
        self.program_passes
            .lock()
            .unwrap()
            .push((selection.project_id.clone(), selection.work_ids.to_vec()));
        let delay = self.program_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        fence.check()?;
        if self.program_unavailable.load(Ordering::SeqCst) {
            return Err(Error::AuthorityUnavailable(
                "controlled program observer outage".into(),
            ));
        }
        Ok(())
    }

    async fn preflight(&self, command: &Command) -> Result<()> {
        let Operation::Start {
            work_id,
            workspace: Some(workspace),
            ..
        } = &command.operations[0]
        else {
            return Err(Error::InvalidTransition(
                "explicit workspace required".into(),
            ));
        };
        self.preflights.lock().unwrap().push(work_id.clone());
        if self.conflict_in_preflight.swap(false, Ordering::SeqCst) {
            self.advance_scope()?;
        }
        bamboo_orchestration::dispatch::decide(&self.service().published()?.1, command)?;
        let delay = self.preflight_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if !Path::new(&workspace.worktree).is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "controlled missing workspace",
            )
            .into());
        }
        Ok(())
    }

    async fn ensure(
        &self,
        key: &str,
        spec: &DispatchSpec,
        max_rounds: u32,
    ) -> Result<ReadyDispatch> {
        self.ensures.lock().unwrap().push(key.into());
        assert_eq!(
            self.service().published()?.1.intents[key].immutable_spec,
            *spec
        );
        if let Some(error) = self.ensure_errors.lock().unwrap().pop_front() {
            return Err(error.error());
        }
        Ok(self.next_outcome(key, max_rounds))
    }

    async fn dispatch(&self, command: &Command, max_rounds: u32) -> Result<ReadyDispatch> {
        self.dispatches.lock().unwrap().push(command.clone());
        let after_commit = self.error_after_commit.load(Ordering::SeqCst);
        if !after_commit {
            if let Some(error) = self.dispatch_errors.lock().unwrap().pop_front() {
                return Err(error.error());
            }
        }
        let service = self.service();
        let authority = self.verified_authority();
        if self.conflict_once.swap(false, Ordering::SeqCst) {
            self.advance_scope()?;
        }
        let receipt = service.execute(&authority, command)?;
        if after_commit {
            if let Some(error) = self.dispatch_errors.lock().unwrap().pop_front() {
                return Err(error.error());
            }
        }
        let snapshot = service.published()?.1;
        let key = &snapshot.assignments[&receipt.ids["assignment"]].dispatch_key;
        Ok(self.next_outcome(key, max_rounds))
    }
}

struct Fixture {
    host: Arc<Host>,
    grants: Vec<ReadyWorkGrant>,
    project: ProjectId,
    root: TestRoot,
}

impl Fixture {
    fn new(count: usize, ready: bool) -> Self {
        let root = TestRoot::new();
        let service = Arc::new(TicketService::open(root.0.join("ledger"), binding()).unwrap());
        let host = Arc::new(Host {
            service: Mutex::new(Some(service)),
            authority_calls: AtomicUsize::new(0),
            budget_calls: AtomicUsize::new(0),
            budget_enabled: AtomicBool::new(true),
            preflight_delay_ms: AtomicU64::new(0),
            preflights: Mutex::new(Vec::new()),
            dispatches: Mutex::new(Vec::new()),
            ensures: Mutex::new(Vec::new()),
            ceilings: Mutex::new(Vec::new()),
            outcomes: Mutex::new(VecDeque::new()),
            dispatch_errors: Mutex::new(VecDeque::new()),
            ensure_errors: Mutex::new(VecDeque::new()),
            error_after_commit: AtomicBool::new(false),
            conflict_once: AtomicBool::new(false),
            conflict_in_preflight: AtomicBool::new(false),
            program_passes: Mutex::default(),
            program_unavailable: AtomicBool::new(false),
            program_delay_ms: AtomicU64::new(0),
        });
        let project = ProjectId::parse("ready-work-project").unwrap();
        let mut fixture = Self {
            host,
            grants: Vec::new(),
            project,
            root,
        };
        for index in 0..count {
            fixture.add_work(index, ready);
        }
        fixture
    }

    fn add_work(&mut self, index: usize, ready: bool) {
        self.add_under(index, ready, None);
    }

    fn add_under(&mut self, index: usize, ready: bool, parent: Option<String>) {
        let repo = self.root.0.join(format!("repo-{index}"));
        let tree = self.root.0.join(format!("tree-{index}"));
        std::fs::create_dir(&repo).unwrap();
        std::fs::create_dir(&tree).unwrap();
        let repo = repo.to_string_lossy().into_owned();
        let tree = tree.to_string_lossy().into_owned();
        let workspace = ExecutionWorkspace {
            repo: repo.clone(),
            base_commit: "a".repeat(40),
            branch: format!("work-{index}"),
            worktree: tree.clone(),
            write_roots: vec![tree.clone()],
            claims: BTreeSet::from([format!("worktree:{tree}")]),
        };
        let service = self.host.service();
        let authority = self.host.verified_authority();
        let create = service
            .prepare_command(
                &authority,
                &format!("create-{index}"),
                vec![
                    Operation::Create {
                        temp_id: "work".into(),
                        kind: TicketKind::Work,
                        parent,
                        contract: contract(&format!("Work {index}")),
                        depends_on: BTreeSet::new(),
                    },
                    Operation::AssociateProject {
                        ticket_id: "work".into(),
                        project_id: self.project.clone(),
                    },
                ],
            )
            .unwrap();
        let id = service.execute(&authority, &create).unwrap().ids["work"].clone();
        let work = service.published().unwrap().1.tickets[&id].clone();
        let mut operations = vec![Operation::SetProjectContext {
            work_id: id.clone(),
            context: ProjectContextSnapshot {
                project_id: self.project.clone(),
                project_revision: 1,
                resource_revision: 1,
                workspace_binding: WorkspaceBinding::path_only(repo),
                contract_revision: work.contract_revision,
                contract: work.contract,
                sources: BTreeMap::from([("spec".into(), "v1".into())]),
            },
        }];
        if ready {
            operations.push(Operation::Ready {
                work_id: id.clone(),
            });
        }
        let adopt = service
            .prepare_command(&authority, &format!("adopt-{index}"), operations)
            .unwrap();
        service.execute(&authority, &adopt).unwrap();
        let snapshot = service.published().unwrap().1;
        self.grants.push(ReadyWorkGrant {
            work_id: id.clone(),
            contract_revision: snapshot.tickets[&id].contract_revision,
            context_hash: snapshot.project.work_contexts[&id].clone(),
            workspace,
        });
    }

    fn policy(&self, capacity: usize) -> ReadyWorkPolicy {
        ReadyWorkPolicy {
            project_id: self.project.clone(),
            grants: self.grants.clone(),
            capacity,
            max_rounds: ROUNDS,
            lifetime: Duration::from_secs(7),
        }
    }
}

#[tokio::test]
async fn program_observation_runs_only_for_the_explicit_ready_selection() {
    let fixture = Fixture::new(2, true);
    let scheduler = ReadyWorkScheduler::default();
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    ));
    assert!(fixture.host.program_passes.lock().unwrap().is_empty());
    let mut policy = fixture.policy(1);
    policy.grants.truncate(1);
    scheduler
        .install(fixture.host.as_ref(), policy)
        .await
        .unwrap();
    scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    assert_eq!(
        *fixture.host.program_passes.lock().unwrap(),
        vec![(
            fixture.project.clone(),
            vec![fixture.grants[0].work_id.clone()]
        )]
    );
    scheduler.revoke().await;
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    ));
    assert_eq!(fixture.host.program_passes.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn unavailable_program_observation_never_becomes_a_work_failure_or_extra_dispatch() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    fixture
        .host
        .program_unavailable
        .store(true, Ordering::SeqCst);
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Dispatched { .. }
    ));
    scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert_eq!(
        fixture
            .host
            .service()
            .published()
            .unwrap()
            .1
            .assignments
            .len(),
        1
    );
    assert_eq!(fixture.host.program_passes.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn expiry_during_program_observation_cannot_authorize_a_later_start() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    let mut policy = fixture.policy(1);
    policy.lifetime = Duration::from_secs(1);
    fixture.host.program_delay_ms.store(2_000, Ordering::SeqCst);
    scheduler
        .install(fixture.host.as_ref(), policy)
        .await
        .unwrap();
    assert!(scheduler.reconcile(fixture.host.as_ref()).await.is_err());
    assert!(fixture.host.dispatches.lock().unwrap().is_empty());
    assert!(fixture
        .host
        .service()
        .published()
        .unwrap()
        .1
        .assignments
        .is_empty());
}

#[tokio::test]
async fn absent_policy_and_non_ready_work_never_preflight_or_dispatch() {
    let empty = Fixture::new(0, false);
    let scheduler = ReadyWorkScheduler::default();
    assert_eq!(
        scheduler.reconcile(empty.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    );
    assert_eq!(empty.host.authority_calls.load(Ordering::SeqCst), 0);
    assert_eq!(empty.host.budget_calls.load(Ordering::SeqCst), 0);
    assert!(empty.host.preflights.lock().unwrap().is_empty());
    assert!(empty.host.dispatches.lock().unwrap().is_empty());
    let fixture = Fixture::new(1, false);
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Idle
    );
    assert!(fixture.host.preflights.lock().unwrap().is_empty());
    assert!(fixture.host.dispatches.lock().unwrap().is_empty());
    assert!(fixture.host.ensures.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn virtual_expiry_revocation_and_budget_failure_publish_nothing() {
    let fixture = Fixture::new(1, false);
    let scheduler = ReadyWorkScheduler::default();
    fixture.host.budget_enabled.store(false, Ordering::SeqCst);
    assert!(scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .is_err());
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    );
    fixture.host.budget_enabled.store(true, Ordering::SeqCst);
    let before = fixture.host.service().published().unwrap().0;
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(6)).await;
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Idle
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    );
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    scheduler.revoke().await;
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    );
    assert_eq!(fixture.host.service().published().unwrap().0, before);
}

#[tokio::test(start_paused = true)]
async fn expiry_during_host_preflight_does_not_publish_start() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    fixture
        .host
        .preflight_delay_ms
        .store(8000, Ordering::SeqCst);
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    );
    assert!(fixture.host.dispatches.lock().unwrap().is_empty());
    assert!(fixture
        .host
        .service()
        .published()
        .unwrap()
        .1
        .assignments
        .is_empty());
}

#[tokio::test]
async fn missing_workspace_is_quarantined_while_valid_work_still_dispatches() {
    let fixture = Fixture::new(2, true);
    let scheduler = ReadyWorkScheduler::default();
    let bad = &fixture.grants[0].work_id;
    let good = &fixture.grants[1].work_id;
    std::fs::remove_dir(&fixture.grants[0].workspace.worktree).unwrap();
    let observer = scheduler
        .install_observed(fixture.host.as_ref(), fixture.policy(2))
        .await
        .unwrap();
    let first = scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    let ReadyReconcile::Dispatched {
        work_id,
        dispatch_key,
    } = first
    else {
        panic!("valid grant must survive the bad workspace: {first:?}");
    };
    assert_eq!(&work_id, good);
    let status = scheduler.policy_status(Some(&observer)).unwrap();
    assert_eq!(
        serde_json::to_value(status.admission_issues).unwrap(),
        serde_json::json!([{
            "work_id":bad, "status":"blocked", "kind":"configuration", "next_action":"review_configuration",
        }])
    );
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Dispatched {
            work_id,
            dispatch_key: dispatch_key.clone()
        }
    );
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert_eq!(
        fixture.host.ensures.lock().unwrap().as_slice(),
        &[dispatch_key]
    );
    assert_eq!(
        fixture
            .host
            .preflights
            .lock()
            .unwrap()
            .iter()
            .filter(|id| *id == bad)
            .count(),
        1
    );
    let snapshot = fixture.host.service().published().unwrap().1;
    assert_eq!(snapshot.assignments.len(), 1);
    assert_eq!(snapshot.tickets[bad].state, WorkState::Ready);
    assert!(snapshot.tickets[bad].active_assignment.is_none());
}

#[tokio::test]
async fn typed_transient_attempts_include_initial_dispatch_and_stop_after_three() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    fixture
        .host
        .outcomes
        .lock()
        .unwrap()
        .extend([ReadyBlockKind::Transient; 3]);
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(matches!(
            scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
            ReadyReconcile::Blocked {
                kind: ReadyBlockKind::Transient,
                ..
            }
        ));
    }
    let snapshot = fixture.host.service().published().unwrap().1;
    let key = snapshot
        .assignments
        .values()
        .next()
        .unwrap()
        .dispatch_key
        .clone();
    for _ in 0..3 {
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    }
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert_eq!(
        fixture.host.ensures.lock().unwrap().as_slice(),
        &[key.clone(), key]
    );
    assert_eq!(
        fixture.host.ceilings.lock().unwrap().as_slice(),
        &[ROUNDS; 3]
    );
    assert_eq!(fixture.host.preflights.lock().unwrap().len(), 1);
    assert_eq!(snapshot.assignments.len(), 1);
    assert_eq!(snapshot.intents.len(), 1);
}

#[tokio::test]
async fn direct_dispatch_errors_stop_after_three_without_publishing_start() {
    for error in [PortError::Unavailable, PortError::Io] {
        let fixture = Fixture::new(1, true);
        let scheduler = ReadyWorkScheduler::default();
        fixture
            .host
            .dispatch_errors
            .lock()
            .unwrap()
            .extend([error; 3]);
        scheduler
            .install(fixture.host.as_ref(), fixture.policy(1))
            .await
            .unwrap();
        let before = fixture.host.service().published().unwrap().0;
        for _ in 0..3 {
            assert!(matches!(
                scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
                ReadyReconcile::Blocked {
                    kind: ReadyBlockKind::Transient,
                    ..
                }
            ));
        }
        for _ in 0..4 {
            scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
        }
        assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 3);
        assert!(fixture.host.ensures.lock().unwrap().is_empty());
        assert_eq!(fixture.host.preflights.lock().unwrap().len(), 3);
        assert_eq!(fixture.host.service().published().unwrap().0, before);
        assert!(fixture
            .host
            .service()
            .published()
            .unwrap()
            .1
            .assignments
            .is_empty());
    }
}

#[tokio::test]
async fn dispatch_error_after_commit_and_ensure_errors_share_one_three_attempt_budget() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    fixture
        .host
        .error_after_commit
        .store(true, Ordering::SeqCst);
    fixture
        .host
        .dispatch_errors
        .lock()
        .unwrap()
        .push_back(PortError::Unavailable);
    fixture
        .host
        .ensure_errors
        .lock()
        .unwrap()
        .extend([PortError::Io, PortError::Unavailable]);
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(matches!(
            scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
            ReadyReconcile::Blocked {
                kind: ReadyBlockKind::Transient,
                ..
            }
        ));
    }
    let snapshot = fixture.host.service().published().unwrap().1;
    let key = snapshot
        .assignments
        .values()
        .next()
        .unwrap()
        .dispatch_key
        .clone();
    for _ in 0..4 {
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    }
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert_eq!(
        fixture.host.ensures.lock().unwrap().as_slice(),
        &[key.clone(), key]
    );
    assert_eq!(snapshot.assignments.len(), 1);
    assert_eq!(snapshot.intents.len(), 1);
}

#[tokio::test]
async fn permanent_and_unknown_dispatch_outcomes_never_ensure_or_create_another_attempt() {
    for kind in [
        ReadyBlockKind::Configuration,
        ReadyBlockKind::Permission,
        ReadyBlockKind::OutcomeUnknown,
    ] {
        let fixture = Fixture::new(1, true);
        let scheduler = ReadyWorkScheduler::default();
        fixture.host.outcomes.lock().unwrap().push_back(kind);
        let observer = scheduler
            .install_observed(fixture.host.as_ref(), fixture.policy(1))
            .await
            .unwrap();
        assert!(
            matches!(scheduler.reconcile(fixture.host.as_ref()).await.unwrap(), ReadyReconcile::Blocked {kind:seen,..} if seen==kind)
        );
        if kind == ReadyBlockKind::OutcomeUnknown {
            let status = scheduler.policy_status(Some(&observer)).unwrap();
            assert_eq!(
                serde_json::to_value(status.admission_issues).unwrap(),
                serde_json::json!([{
                    "work_id":fixture.grants[0].work_id, "status":"blocked", "kind":"outcome_unknown",
                    "next_action":"reconcile_original_receipt",
                }])
            );
        }
        let before = fixture.host.service().published().unwrap().0;
        for _ in 0..4 {
            scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
        }
        assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
        assert!(fixture.host.ensures.lock().unwrap().is_empty());
        assert_eq!(fixture.host.preflights.lock().unwrap().len(), 1);
        assert_eq!(fixture.host.service().published().unwrap().0, before);
    }
}

#[tokio::test]
async fn resource_block_is_rechecked_using_the_same_pending_key() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    fixture
        .host
        .outcomes
        .lock()
        .unwrap()
        .push_back(ReadyBlockKind::Resource);
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Blocked {
            kind: ReadyBlockKind::Resource,
            ..
        }
    ));
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Dispatched { .. }
    ));
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert_eq!(fixture.host.ensures.lock().unwrap().len(), 1);
    assert_eq!(
        fixture
            .host
            .service()
            .published()
            .unwrap()
            .1
            .assignments
            .len(),
        1
    );
}

#[tokio::test]
async fn pending_intent_owns_one_pass_before_other_ready_work_is_selected() {
    let fixture = Fixture::new(2, true);
    let scheduler = ReadyWorkScheduler::default();
    fixture
        .host
        .outcomes
        .lock()
        .unwrap()
        .extend([ReadyBlockKind::Transient; 3]);
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(2))
        .await
        .unwrap();
    for _ in 0..3 {
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    }
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert_eq!(fixture.host.ensures.lock().unwrap().len(), 2);
    assert_eq!(
        fixture.host.service().published().unwrap().1.tickets[&fixture.grants[1].work_id].state,
        WorkState::Ready
    );
    assert!(
        matches!(scheduler.reconcile(fixture.host.as_ref()).await.unwrap(), ReadyReconcile::Dispatched {work_id,..} if work_id==fixture.grants[1].work_id)
    );
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn preflight_scope_conflict_does_not_quarantine_ready_siblings() {
    let fixture = Fixture::new(3, true);
    let scheduler = ReadyWorkScheduler::default();
    let host = fixture.host.as_ref();
    scheduler.install(host, fixture.policy(3)).await.unwrap();
    host.conflict_in_preflight.store(true, Ordering::SeqCst);
    let stale = scheduler.reconcile(host).await;
    assert!(matches!(stale, Err(Error::RevisionConflict)), "{stale:?}");
    assert!(host.dispatches.lock().unwrap().is_empty());
    let service = host.service();
    let runtime = Authority::from_verified_host(binding(), Principal::Runtime);
    for index in 0..3 {
        let report = scheduler.reconcile(host).await.unwrap();
        let ReadyReconcile::Dispatched { dispatch_key, .. } = report else {
            panic!("fresh selection failed: {report:?}");
        };
        // Acknowledge each real intent. Without a receipt the scheduler
        // must reconcile the existing attempt before picking a sibling.
        let board = service.published().unwrap().1;
        let intent = &board.intents[&dispatch_key];
        let assignment_id = intent.assignment_id.clone();
        let running = service
            .prepare_command(
                &runtime,
                &format!("admit-{index}"),
                vec![
                    Operation::Admitted {
                        assignment_id: assignment_id.clone(),
                        receipt: RuntimeReceipt {
                            dispatch_key,
                            spec_hash: intent.spec_hash.clone(),
                            run_id: format!("run-{index}"),
                            session_id: format!("child-{index}"),
                        },
                    },
                    Operation::Running { assignment_id },
                ],
            )
            .unwrap();
        service.execute(&runtime, &running).unwrap();
    }
    assert_eq!(host.dispatches.lock().unwrap().len(), 3);
    assert_eq!(host.service().published().unwrap().1.assignments.len(), 3);
}

#[tokio::test]
async fn scope_cas_conflict_requires_a_new_selection_and_restart_fences_old_policy() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    fixture.host.conflict_once.store(true, Ordering::SeqCst);
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await,
        Err(Error::RevisionConflict)
    ));
    assert!(fixture
        .host
        .service()
        .published()
        .unwrap()
        .1
        .assignments
        .is_empty());
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Dispatched { .. }
    ));
    {
        let commands = fixture.host.dispatches.lock().unwrap();
        assert_eq!(commands.len(), 2);
        assert!(commands[1].expected_seq > commands[0].expected_seq);
        assert_ne!(commands[1].operation_id, commands[0].operation_id);
    }
    let epoch = fixture
        .host
        .service()
        .published()
        .unwrap()
        .1
        .authority_epoch;
    fixture.host.restart_writer(&fixture.root.0.join("ledger"));
    assert!(
        fixture
            .host
            .service()
            .published()
            .unwrap()
            .1
            .authority_epoch
            > epoch
    );
    assert_eq!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Disabled
    );
    assert_eq!(
        ReadyWorkScheduler::default()
            .reconcile(fixture.host.as_ref())
            .await
            .unwrap(),
        ReadyReconcile::Disabled
    );
}

#[tokio::test(start_paused = true)]
async fn one_woken_worker_can_shutdown_without_cancelling_its_host() {
    let fixture = Fixture::new(1, true);
    let scheduler = Arc::new(ReadyWorkScheduler::default());
    let host: Arc<dyn ReadyWorkHost> = fixture.host.clone();
    let parent_shutdown = CancellationToken::new();
    scheduler.spawn(Arc::downgrade(&host), parent_shutdown.clone());
    scheduler.spawn(Arc::downgrade(&host), parent_shutdown.clone());
    scheduler
        .install(host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    scheduler.shutdown().await;
    assert!(!parent_shutdown.is_cancelled());
    let calls = fixture.host.authority_calls.load(Ordering::SeqCst);
    scheduler.wake();
    tokio::time::advance(Duration::from_secs(20)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(fixture.host.authority_calls.load(Ordering::SeqCst), calls);
}

// Publish a real candidate while preserving every execution input. This uses
// User authority and the normal Ticket CAS; no snapshot is modified in place.
fn publish_metadata_candidate(fixture: &Fixture) -> String {
    let service = fixture.host.service();
    let before = service.published().unwrap().1;
    let grant = &fixture.grants[0];
    let mut context =
        before.project.contexts[&before.project.work_contexts[&grant.work_id]].clone();
    context.project_revision += 1;
    let owner = Authority::from_verified_host(
        before.binding,
        Principal::User {
            user_id: "context-metadata-owner".into(),
        },
    );
    let command = service
        .prepare_command(
            &owner,
            "publish-metadata-candidate",
            vec![Operation::SetProjectContext {
                work_id: grant.work_id.clone(),
                context,
            }],
        )
        .unwrap();
    service.execute(&owner, &command).unwrap();
    let after = service.published().unwrap().1;
    let candidate_hash = after.project.work_contexts[&grant.work_id].clone();
    assert_ne!(candidate_hash, grant.context_hash);
    candidate_hash
}

#[tokio::test]
async fn pending_metadata_candidate_keeps_original_grant_and_ensures_original_intent() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Dispatched { .. }
    ));
    let started = fixture.host.service().published().unwrap().1;
    let assignment = started.assignments.values().next().unwrap().clone();
    let key = assignment.dispatch_key.clone();
    let spec = started.intents[&key].immutable_spec.clone();
    assert_eq!(assignment.state, AssignmentState::DispatchPending);
    assert!(assignment.runtime.is_none());
    let candidate_hash = publish_metadata_candidate(&fixture);
    let pending = fixture.host.service().published().unwrap().1;
    assert_eq!(pending.authority_epoch, started.authority_epoch);
    assert_eq!(
        pending.project.assignment_contexts[&assignment.id],
        fixture.grants[0].context_hash
    );
    assert_eq!(
        pending.project.work_contexts[&assignment.work_id],
        candidate_hash
    );
    let result = scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    assert!(
        matches!(&result, ReadyReconcile::Dispatched { work_id, dispatch_key }
        if work_id == &assignment.work_id && dispatch_key == &key),
        "{result:?}"
    );
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert_eq!(
        fixture.host.ensures.lock().unwrap().as_slice(),
        std::slice::from_ref(&key)
    );
    assert_eq!(
        fixture.host.preflights.lock().unwrap().len(),
        1,
        "pending reconciliation cannot run a synthetic fresh Start preflight"
    );
    assert_eq!(
        fixture.host.ceilings.lock().unwrap().as_slice(),
        &[ROUNDS; 2]
    );
    let after = fixture.host.service().published().unwrap().1;
    assert_eq!(after.assignments.len(), 1);
    assert_eq!(after.intents.len(), 1);
    assert_eq!(after.intents[&key].immutable_spec, spec);
    assert_eq!(
        canonical_bytes(&after).unwrap(),
        canonical_bytes(&pending).unwrap(),
        "ensure must preserve the original Start receipt, Assignment and candidate/adopted split"
    );
}

#[tokio::test]
async fn candidate_grant_cannot_replace_the_adopted_grant_for_a_pending_assignment() {
    let fixture = Fixture::new(1, true);
    let scheduler = ReadyWorkScheduler::default();
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    assert!(matches!(
        scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
        ReadyReconcile::Dispatched { .. }
    ));
    let candidate_hash = publish_metadata_candidate(&fixture);
    let pending = fixture.host.service().published().unwrap().1;
    let assignment = pending.assignments.values().next().unwrap();
    assert_eq!(
        pending.project.assignment_contexts[&assignment.id],
        fixture.grants[0].context_hash
    );
    assert_ne!(
        pending.project.assignment_contexts[&assignment.id],
        candidate_hash
    );
    let mut candidate_policy = fixture.policy(1);
    candidate_policy.grants[0].context_hash = candidate_hash;
    // Reinstall explicitly so each pass tests the new grant itself, rather
    // than the presentation of a previous latched failure at a full slot.
    for _ in 0..2 {
        scheduler.revoke().await;
        scheduler
            .install(fixture.host.as_ref(), candidate_policy.clone())
            .await
            .unwrap();
        let result = scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
        assert!(
            matches!(
                &result,
                ReadyReconcile::Blocked {
                    kind: ReadyBlockKind::Permission,
                    ..
                }
            ),
            "{result:?}"
        );
    }
    assert_eq!(fixture.host.dispatches.lock().unwrap().len(), 1);
    assert!(fixture.host.ensures.lock().unwrap().is_empty());
    assert_eq!(fixture.host.preflights.lock().unwrap().len(), 1);
    assert_eq!(fixture.host.ceilings.lock().unwrap().as_slice(), &[ROUNDS]);
    let after = fixture.host.service().published().unwrap().1;
    assert_eq!(after.assignments.len(), 1);
    assert_eq!(after.intents.len(), 1);
    assert_eq!(
        canonical_bytes(&after).unwrap(),
        canonical_bytes(&pending).unwrap()
    );
}

#[tokio::test]
async fn fresh_generation_zero_still_requires_a_grant_for_the_current_candidate() {
    let fixture = Fixture::new(1, true);
    let candidate_hash = publish_metadata_candidate(&fixture);
    let before = fixture.host.service().published().unwrap().1;
    assert_eq!(before.tickets[&fixture.grants[0].work_id].generation, 0);
    assert_eq!(
        before.project.work_contexts[&fixture.grants[0].work_id],
        candidate_hash
    );
    let scheduler = ReadyWorkScheduler::default();
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            scheduler.reconcile(fixture.host.as_ref()).await.unwrap(),
            ReadyReconcile::Blocked {
                kind: ReadyBlockKind::Permission,
                ..
            }
        ));
    }
    assert!(fixture.host.preflights.lock().unwrap().is_empty());
    assert!(fixture.host.dispatches.lock().unwrap().is_empty());
    assert!(fixture.host.ensures.lock().unwrap().is_empty());
    assert!(fixture.host.ceilings.lock().unwrap().is_empty());
    let after = fixture.host.service().published().unwrap().1;
    assert!(after.assignments.is_empty());
    assert_eq!(
        canonical_bytes(&after).unwrap(),
        canonical_bytes(&before).unwrap()
    );
}

#[test]
fn common_start_policy_matches_project_and_scan_before_any_writes() {
    use bamboo_orchestration::{
        dispatch::{eligible, Route},
        project_scan,
        ticket_actions::{Action, Context},
    };
    let fixture = Fixture::new(1, true);
    let board = fixture.host.service().published().unwrap().1;
    let id = &fixture.grants[0].work_id;
    for mask in 0..32 {
        let mut t = board.tickets[id].clone();
        t.archived = mask & 1 != 0;
        t.paused = mask & 2 != 0;
        if mask & 4 != 0 {
            t.state = WorkState::Draft
        }
        if mask & 8 != 0 {
            t.depends_on.insert("missing".into());
        }
        if mask & 16 != 0 {
            t.active_assignment = Some("busy".into());
        }
        let old = Context {
            board: &board,
            ticket: &t,
            manager: true,
            mutation: true,
            dispatch: true,
        }
        .decision(Action::Start)
        .blocker
        .is_none();
        assert_eq!(eligible(&board, &fixture.project, &t, Route::Project), old);
        assert_eq!(
            eligible(&board, &fixture.project, &t, Route::Scan),
            project_scan::ready_card(&board, &fixture.project, &t)
                && project_scan::blocker(&board, &t).is_none()
        );
        assert_eq!(
            eligible(&board, &fixture.project, &t, Route::Ready),
            old && t.state == WorkState::Ready
        );
        assert!(!eligible(&board, &ProjectId::new(), &t, Route::Project));
    }
    assert!(fixture
        .host
        .service()
        .published()
        .unwrap()
        .1
        .assignments
        .is_empty());
}

#[test]
fn ready_grants_and_managed_file_declarations_are_distinct_permissions() {
    use bamboo_orchestration::dispatch::{eligible, Route};
    let fixture = Fixture::new(1, true);
    let board = fixture.host.service().published().unwrap().1;
    let grant = &fixture.grants[0];
    let mut ticket = board.tickets[&grant.work_id].clone();
    ticket
        .contract
        .allowed_tools
        .extend(["Write".into(), "Read".into()]);
    assert!(ticket.required_new_files.is_empty());
    assert!(!grant.workspace.write_roots.is_empty());
    let admits =
        |route, ticket: &bamboo_tickets::Ticket| eligible(&board, &fixture.project, ticket, route);
    assert!(admits(Route::Ready, &ticket));
    assert!(!admits(Route::Scan, &ticket));
    assert!(!admits(Route::Project, &ticket));
    ticket.depends_on.insert("missing".into());
    assert!(!admits(Route::Ready, &ticket));
}

#[test]
fn concurrent_scoped_attempts_publish_once_and_reconcile_the_original_after_restart() {
    use bamboo_orchestration::dispatch::{self, Admission};
    let f = Fixture::new(1, true);
    let service = f.host.service();
    let board = service.published().unwrap().1;
    let g = &f.grants[0];
    let work = &board.tickets[&g.work_id];
    let context = &board.project.contexts[&g.context_hash];
    let prepare = |key: &str| {
        dispatch::project_command(
            &board,
            work,
            context.clone(),
            g.workspace.clone(),
            key.into(),
        )
    };
    let commands = [prepare("a"), prepare("b")];
    for command in &commands {
        assert!(matches!(
            dispatch::decide(&board, command).unwrap(),
            Admission::Prepare(_)
        ));
    }
    let authority = f.host.verified_authority();
    std::thread::scope(|scope| {
        let results = commands
            .iter()
            .map(|command| scope.spawn(|| service.work_dispatch(&authority, command)))
            .collect::<Vec<_>>();
        assert_eq!(
            results
                .into_iter()
                .map(|h| h.join().unwrap())
                .filter(Result::is_ok)
                .count(),
            1
        );
    });
    let saved = service.published().unwrap().1;
    assert_eq!(saved.assignments.len(), 1);
    let winner = commands
        .iter()
        .find(|cmd| saved.receipts.contains_key(&cmd.operation_id))
        .unwrap();
    let original = dispatch::published(&saved, &winner.operation_id, &work.id)
        .unwrap()
        .unwrap()
        .id
        .clone();
    drop(service);
    f.host.restart_writer(&f.root.0.join("ledger"));
    let recovered = f.host.service().published().unwrap().1;
    assert!(matches!(
        dispatch::decide(&recovered, winner),
        Ok(Admission::Replay(_))
    ));
    assert_eq!(
        dispatch::published(&recovered, &winner.operation_id, &work.id)
            .unwrap()
            .unwrap()
            .id,
        original
    );
    assert!(dispatch::published(&recovered, &winner.operation_id, "foreign").is_err());
}

#[tokio::test]
async fn ready_claim_and_manager_preview_share_priority_and_unlock_order() {
    use bamboo_domain::TaskPriority;
    for explicit in [false, true] {
        let fixture = Fixture::new(3, true);
        let service = fixture.host.service();
        let owner = Authority::from_verified_host(
            binding(),
            Principal::User {
                user_id: "owner".into(),
            },
        );
        let [older, newer, downstream] = [0, 1, 2].map(|i| fixture.grants[i].work_id.clone());
        let mut operations = vec![Operation::SetDependencies {
            work_id: downstream,
            depends_on: BTreeSet::from([if explicit {
                older.clone()
            } else {
                newer.clone()
            }]),
        }];
        if explicit {
            let board = service.published().unwrap().1;
            for (id, priority) in [
                (&older, TaskPriority::Low),
                (&newer, TaskPriority::Critical),
            ] {
                operations.push(Operation::SetPlanningMetadata {
                    ticket_id: id.clone(),
                    expected_record_revision: board.tickets[id].record_revision,
                    priority,
                    expected_completion_at: None,
                });
            }
        }
        let command = service
            .prepare_command(&owner, "plan-queue", operations)
            .unwrap();
        service.execute(&owner, &command).unwrap();
        let board = service.published().unwrap().1;
        let preview = bamboo_orchestration::batch::project_candidates(&board, &fixture.project);
        assert_eq!(preview.len(), 2);
        assert_eq!(preview[0].id, newer);
        let scheduler = ReadyWorkScheduler::default();
        let mut policy = fixture.policy(1);
        policy.grants.truncate(2);
        scheduler
            .install(fixture.host.as_ref(), policy)
            .await
            .unwrap();
        let picked = scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
        assert!(matches!(picked, ReadyReconcile::Dispatched {work_id,..} if work_id == newer));
        let after = service.published().unwrap().1;
        assert_eq!(after.occupied_dispatch_slots(), 1);
        assert_eq!(after.tickets[&older].state, WorkState::Ready);
    }
}

#[test]
fn competing_projects_only_rank_due_permits_and_accounting_cannot_age_cards() {
    use bamboo_domain::TaskPriority;
    use bamboo_orchestration::project_scan::ScanReadiness;
    let fixture = Fixture::new(2, true);
    let mut board = fixture.host.service().published().unwrap().1;
    let other = ProjectId::parse("other-project").unwrap();
    let old = &fixture.grants[0].work_id;
    let new = &fixture.grants[1].work_id;
    board.project.links.insert(new.clone(), other.clone());
    board.tickets.get_mut(old).unwrap().priority = TaskPriority::Low;
    board.tickets.get_mut(new).unwrap().priority = TaskPriority::Critical;
    let mut due = BTreeSet::from([fixture.project.clone()]);
    let allowed = BTreeSet::from([fixture.project.clone(), other.clone()]);
    board.execution_facts_seq = Some(board.seq);
    board.seq += 200;
    let observed = ScanReadiness::observe(&board, &allowed);
    assert_eq!(
        observed.preferred_project(&due),
        Some(fixture.project.clone())
    );
    due.insert(other.clone());
    assert_eq!(observed.preferred_project(&due), Some(other));
    board.tickets.get_mut(new).unwrap().paused = true;
    assert_eq!(
        ScanReadiness::observe(&board, &allowed).preferred_project(&due),
        Some(fixture.project)
    );
}

#[test]
fn fifo_uses_unique_committed_starts_across_replay_and_restart() {
    use bamboo_domain::TaskPriority;
    use bamboo_orchestration::scheduling::Schedule;
    let mut fixture = Fixture::new(9, true);
    let authority = fixture.host.verified_authority();
    let service = fixture.host.service();
    for grant in &fixture.grants[1..] {
        let board = service.published().unwrap().1;
        let command = bamboo_orchestration::dispatch::project_command(
            &board,
            &board.tickets[&grant.work_id],
            board.project.contexts[&grant.context_hash].clone(),
            grant.workspace.clone(),
            format!("dispatch-{}", grant.work_id),
        );
        service.work_dispatch(&authority, &command).unwrap();
        service.work_dispatch(&authority, &command).unwrap();
    }
    drop(service);
    fixture.host.restart_writer(&fixture.root.0.join("ledger"));
    fixture.add_work(9, true);
    let mut board = fixture.host.service().published().unwrap().1;
    let old = &fixture.grants[0].work_id;
    let new = &fixture.grants[9].work_id;
    board.tickets.get_mut(old).unwrap().priority = TaskPriority::Low;
    board.tickets.get_mut(new).unwrap().priority = TaskPriority::Critical;
    assert_eq!(board.assignments.len(), 8);
    let schedule = Schedule::new(&board);
    assert!(schedule.rank(&board.tickets[old]) < schedule.rank(&board.tickets[new]));
}

#[tokio::test]
async fn both_routes_exclude_overlapping_write_roots_until_effects_settle() {
    use bamboo_orchestration::scheduling::workspace_available;
    let fixture = Fixture::new(2, true);
    let scheduler = ReadyWorkScheduler::default();
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    let mut board = fixture.host.service().published().unwrap().1;
    let own = board.assignments.keys().next().unwrap().clone();
    let primary = &fixture.grants[0].workspace;
    let mut other = fixture.grants[1].workspace.clone();
    assert!(workspace_available(&board, &other, None));
    assert!(!workspace_available(&board, primary, None));
    assert!(workspace_available(&board, primary, Some(&own)));
    other.write_roots = vec![format!("{}/nested", primary.worktree)];
    assert!(!workspace_available(&board, &other, None));
    assert!(primary.overlaps(&other) && other.overlaps(primary));
    let active = board.assignments.get_mut(&own).unwrap();
    active.process_stopped = true;
    active.effects.insert(
        "pending".into(),
        Effect {
            action_fingerprint: "edit".into(),
            state: EffectState::OutcomeUnknown,
            provider_receipt: None,
            artifact: None,
            file_intent: None,
        },
    );
    assert!(!workspace_available(&board, &other, None));
    board.assignments.get_mut(&own).unwrap().effects.clear();
    assert!(workspace_available(&board, &other, None));
}

#[test]
fn objective_controller_reconciles_exact_receipts_before_idle_and_after_restart() {
    use bamboo_domain::{
        AgentRuntimeState, HumanInputMark, Session, SessionAuthorityIdentity,
        DEFAULT_SUPERVISOR_SESSION_ID,
    };
    use bamboo_orchestration::autonomy::{enroll, reconcile, tracking, Decision};
    let root = TestRoot::new();
    let mut caller = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    caller.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: "ca18a5a5-6400-48d1-bf43-d8de5ad96c36".parse().unwrap(),
    };
    let mut runtime = AgentRuntimeState::new("test");
    runtime.set_last_human_input(HumanInputMark::user(chrono::Utc::now()));
    caller.agent_runtime_state = Some(runtime);
    let binding = ScopeBinding {
        supervisor_session_id: caller.id.clone(),
        scope_id: format!("supervisor/{}", caller.supervisor_incarnation_id().unwrap()),
        binding_revision: 1,
    };
    let service = TicketService::open(&root.0, binding.clone()).unwrap();
    let who = Authority::from_verified_host(
        binding,
        Principal::Supervisor {
            session_id: caller.id.clone(),
        },
    );
    let mut ops = Vec::new();
    for id in ["a", "b"] {
        ops.push(Operation::create_work(id.into(), contract(id)));
        ops.push(Operation::Ready { work_id: id.into() });
    }
    let command = service.prepare_command(&who, "initial", ops).unwrap();
    let receipt = service.execute(&who, &command).unwrap();
    let reply = serde_json::json!({"status":"committed","receipt":receipt}).to_string();
    let mut semantic = caller.clone();
    let resolved = serde_json::json!({"status":"resolved","resolution":{"groups":[
        {"status":"needs_clarification","receipt":null},
        {"status":"committed","receipt":receipt}
    ]}});
    enroll(&mut semantic, &resolved.to_string());
    assert!(tracking(&semantic));
    enroll(&mut caller, &reply);
    assert!(tracking(&caller));
    let mut board = service.published().unwrap().1;
    let a = &receipt.ids["a"];
    let b = &receipt.ids["b"];
    board.tickets.get_mut(a).unwrap().state = WorkState::Blocked;
    let mut saturated = caller.clone();
    let Decision::Await(capacity) = reconcile(&mut saturated, &board, 0) else {
        panic!("need a capacity wake")
    };
    assert!(capacity.conditions[0].target.contains(":slots-"));
    assert!(matches!(
        reconcile(&mut saturated, &board, 1),
        Decision::Reconsider(_)
    ));
    let mut changed = board.clone();
    changed.tickets.get_mut(b).unwrap().updated_seq += 1;
    assert!(matches!(
        reconcile(&mut caller.clone(), &changed, 1),
        Decision::Stop
    ));
    assert!(
        matches!(reconcile(&mut caller,&board,1),Decision::Reconsider(reason) if reason.contains(b) && !reason.contains(a))
    );
    let mut restored: Session =
        serde_json::from_value(serde_json::to_value(&caller).unwrap()).unwrap();
    enroll(&mut restored, &reply);
    assert!(matches!(
        reconcile(&mut restored, &board, 1),
        Decision::Stop
    ));
    board.tickets.get_mut(b).unwrap().state = WorkState::Active;
    let Decision::Await(wait) = reconcile(&mut restored, &board, 1) else {
        panic!("missing wake condition")
    };
    assert!(bamboo_orchestration::conditions::validate(&wait).is_ok());
    assert_eq!(wait.conditions.len(), 1);
    assert!(matches!(
        reconcile(&mut restored, &board, 1),
        Decision::Stop
    ));
    board.authority_epoch += 1;
    board.tickets.get_mut(a).unwrap().state = WorkState::Ready;
    assert!(matches!(
        reconcile(&mut restored, &board, 1),
        Decision::Stop
    ));
    restored
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .set_last_human_input(HumanInputMark::user(
            chrono::Utc::now() + chrono::Duration::seconds(1),
        ));
    assert!(!tracking(&restored));
}

#[path = "ready_work/replan.rs"]
mod replan;

#[tokio::test]
async fn cancelled_ancestor_prevents_nested_start_and_preserves_manual_control() {
    let mut fixture = Fixture::new(0, true);
    let service = fixture.host.service();
    let authority = fixture.host.verified_authority();
    let apply = |key: &str, ops| {
        let command = service.prepare_command(&authority, key, ops).unwrap();
        service.execute(&authority, &command).unwrap()
    };
    let goal = |id: &str, parent| Operation::Create {
        temp_id: id.into(),
        kind: TicketKind::Goal,
        parent,
        contract: contract(id),
        depends_on: BTreeSet::new(),
    };
    let parents = apply(
        "goals",
        vec![
            goal("root", None),
            Operation::AssociateProject {
                ticket_id: "root".into(),
                project_id: fixture.project.clone(),
            },
            goal("mid", Some("root".into())),
        ],
    );
    fixture.add_under(0, true, Some(parents.ids["mid"].clone()));
    fixture.add_work(1, true);
    let scheduler = ReadyWorkScheduler::default();
    scheduler
        .install(fixture.host.as_ref(), fixture.policy(1))
        .await
        .unwrap();
    let grant = &fixture.grants[0];
    let id = &grant.work_id;
    let board = service.published().unwrap().1;
    assert!(board.objective_open(&board.tickets[id]));
    apply(
        "withdraw",
        vec![Operation::Cancel {
            work_id: parents.ids["root"].clone(),
        }],
    );
    let (head, board) = service.published().unwrap();
    assert_eq!(board.tickets[id].state, WorkState::Ready);
    assert!(!board.objective_open(&board.tickets[id]));
    assert!(!bamboo_orchestration::project_scan::eligible(
        &board,
        &fixture.project,
        &board.tickets[id]
    ));
    assert!(
        bamboo_orchestration::managed_work::routing::select(&board, id, true, None, 0).is_err()
    );
    let preview = bamboo_orchestration::batch::project_candidates(&board, &fixture.project);
    assert_eq!(preview.len(), 1);
    assert_eq!(preview[0].id, fixture.grants[1].work_id);
    let start = service
        .prepare_command(
            &authority,
            "withdrawn-start",
            vec![Operation::Start {
                work_id: id.clone(),
                temp_id: "assignment".into(),
                workspace: Some(grant.workspace.clone()),
            }],
        )
        .unwrap();
    assert!(matches!(
        service.preview_start(
            &authority,
            &start,
            Some((
                &|_| panic!("inactive Goal cannot select a root"),
                &|_| panic!("inactive Goal cannot prepare inputs")
            ))
        ),
        Err(Error::ResourceBlocked(_))
    ));
    assert!(matches!(
        service.work_dispatch(&authority, &start),
        Err(Error::ResourceBlocked(_))
    ));
    assert_eq!(head, service.published().unwrap().0);
    let picked = scheduler.reconcile(fixture.host.as_ref()).await.unwrap();
    assert!(
        matches!(picked,ReadyReconcile::Dispatched{work_id,..} if work_id==fixture.grants[1].work_id)
    );
    apply(
        "manual-stop",
        vec![Operation::Cancel {
            work_id: id.clone(),
        }],
    );
    assert_eq!(
        service.published().unwrap().1.tickets[id].state,
        WorkState::Cancelled
    );
}
