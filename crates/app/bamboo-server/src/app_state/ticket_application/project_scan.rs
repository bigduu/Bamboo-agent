//! Project-local scheduling, durable Inbox delivery and optional scan summaries.

use super::*;
use crate::handlers::agent::worktrees::dispatch_worktrees;
use actix_web::{web, HttpRequest, HttpResponse};
use bamboo_domain::{
    ProjectId, ProjectManagerBinding, ProjectManifest, ProviderModelRef, Role, Session,
    SessionActivationPolicy, SessionActivationPort, SessionInboxPort, SessionMessageBody,
    SessionMessageContent, SessionMessageEnvelope, SessionMessageId, SessionMessageKind,
    SessionMessageSource, SessionRuntimeInstruction, TokenUsage,
};
use bamboo_llm::work_text::{self, WorkTextClient, WorkTextReply};
use bamboo_orchestration::{project_scan as policy, scheduling};
use chrono::{DateTime, Duration, Utc};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::Write,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SUBSYSTEM: &str = "project_scan";
const INSTRUCTION: &str = "project_scan_candidate_v1";
const REPORT_INSTRUCTION: &str = "project_scan_dispatched_v1";
const INTERVAL: Duration = Duration::seconds(60);
const NOTICE_RETRY_DELAY: Duration = Duration::seconds(5);
const SCHEDULED_SCAN_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
const SCHEDULED_SCAN_LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(100);
const START_WINDOW: Duration = Duration::minutes(5);
const CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(40);
const MAX_SCANS_PER_PASS: usize = 4;
const MAX_PENDING_REPORTS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ProjectActivity {
    pub(crate) paused: bool,
    pub(crate) needs_resume: bool,
    /// The durable standalone scan switch, independent of Goal dispatch.
    pub(crate) scan_enabled: bool,
}

/// A durable switch is never a grant to a new Host. Keep the two grants
/// separate so that resuming a scan cannot release a Manager's old Inbox.
pub(super) struct ProjectAdmission {
    started_at: DateTime<Utc>,
    state: parking_lot::Mutex<AdmissionState>,
    shutdown: OnceLock<CancellationToken>,
}

impl Default for ProjectAdmission {
    fn default() -> Self {
        Self {
            started_at: Utc::now(),
            state: Default::default(),
            shutdown: OnceLock::new(),
        }
    }
}

#[derive(Default)]
struct AdmissionState {
    inventoried: bool,
    managers: BTreeMap<ProjectId, ManagerGate>,
    held: BTreeMap<ProjectId, tokio::sync::watch::Sender<()>>,
    scans: BTreeMap<ProjectId, Uuid>,
}

enum ManagerGate {
    Inspect(ProjectManagerBinding),
    Cold,
    Paused,
    Active(Option<ProjectManagerBinding>),
}

impl AdmissionState {
    fn release_waits(&mut self, project: &ProjectId) {
        if let Some(signal) = self.held.remove(project) {
            signal.send_replace(());
        }
    }

    fn manager_allowed(&self, project: &ProjectId) -> bool {
        match self.managers.get(project) {
            Some(ManagerGate::Active(_)) => true,
            None => self.inventoried,
            _ => false,
        }
    }

    fn scan_allowed(&self, project: &ProjectId, entry: &Entry) -> bool {
        entry.mode == Mode::Enabled
            && !entry.activity_paused
            && self.scans.get(project) == Some(&entry.epoch)
    }

    fn set_scan(&mut self, project: &ProjectId, entry: &Entry) {
        if entry.mode == Mode::Enabled && !entry.activity_paused {
            self.scans.insert(project.clone(), entry.epoch);
        } else {
            self.scans.remove(project);
        }
    }
}

impl ProjectAdmission {
    fn stopping(&self) -> bool {
        self.shutdown
            .get()
            .is_some_and(CancellationToken::is_cancelled)
    }

    fn scan_allowed(&self, project: &ProjectId, entry: &Entry) -> bool {
        !self.stopping() && self.state.lock().scan_allowed(project, entry)
    }

    pub(super) fn manager_allowed(&self, session: &Session) -> bool {
        self.hold(session).is_none()
    }

    pub(super) fn hold(&self, session: &Session) -> Option<tokio::sync::watch::Receiver<()>> {
        if !session.is_project_manager_session() {
            return None;
        }
        let Some(project) = session
            .project_id_meta()
            .and_then(|id| ProjectId::parse(id).ok())
        else {
            return Some(tokio::sync::watch::channel(()).1);
        };
        let mut state = self.state.lock();
        if self.stopping() {
            return Some(tokio::sync::watch::channel(()).1);
        }
        if !state.manager_allowed(&project) {
            // Subscribe under the decision lock. Unrelated Projects must not
            // wake this saved wait or make it scan its control plane again.
            return Some(
                state
                    .held
                    .entry(project)
                    .or_insert_with(|| tokio::sync::watch::channel(()).0)
                    .subscribe(),
            );
        }
        // A missing or repaired manifest can omit a previous Root from the
        // index. Never release an orphan just because its Project ID is new.
        if session.created_at < self.started_at
            && !matches!(state.managers.get(&project), Some(ManagerGate::Active(Some(binding)))
                if binding.created_at == session.created_at && binding.session_id.to_string() == session.id)
        {
            return Some(tokio::sync::watch::channel(()).1);
        }
        None
    }
}

// The control plane omits messages. A suspended Root may already have
// cleared its typed wait and persisted only a hidden resume message. An
// accepted permission can similarly leave a pending execution handoff.
fn has_unfinished_manager_turn(manager: &Session) -> bool {
    use bamboo_engine::session_app::respond::{
        PERMISSION_REEXECUTE_GENERATION_METADATA_KEY, PERMISSION_REEXECUTE_METADATA_KEY,
    };
    use bamboo_orchestration::managed_session::project_worker::progress::pending_input;

    manager.has_runtime_wait()
        || manager.is_parked_for_planned_update()
        || matches!(
            manager.last_run_status().as_deref(),
            Some("running" | "pending" | "suspended" | "awaiting_response")
        )
        || pending_input(manager).is_some()
        || [
            bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY,
            PERMISSION_REEXECUTE_METADATA_KEY,
            PERMISSION_REEXECUTE_GENERATION_METADATA_KEY,
        ]
        .iter()
        .any(|key| manager.metadata.contains_key(*key))
}

impl TicketApplication {
    /// Install closed gates before attaching any activation spawner. Read
    /// saved scan and goal grants once. Inspect Manager control planes only
    /// on demand for projects that have no previous grant to renew.
    pub(in crate::app_state) async fn initialize_project_activity(&self) {
        let Ok(host) = self.project_work_host() else {
            return;
        };
        let projects = host.creator.projects.clone();
        let root = self.root.clone();
        let held_for_goal = self.project_goals.startup_holds().await.ok();
        if held_for_goal.is_none() {
            tracing::warn!("Could not verify prior Project goals; existing Managers remain paused");
        }
        let inventory = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut managers = BTreeMap::new();
            // ProjectStore::list skips unavailable manifests. A missing proof
            // must not make a previous Manager look like a new Project.
            let index = projects
                .index()
                .map_err(|e| Error::AuthorityUnavailable(e.to_string()))?;
            for id in index.projects.into_keys() {
                let gate = match projects.get_read_only(&id) {
                    Ok(project)
                        if project.status != bamboo_domain::ProjectStatus::Active
                            || held_for_goal.as_ref().is_none_or(|held| held(&project)) =>
                    {
                        ManagerGate::Cold
                    }
                    Ok(project) => match project.project_manager {
                        Some(binding) => ManagerGate::Inspect(binding),
                        None => continue,
                    },
                    Err(_) => ManagerGate::Cold,
                };
                managers.insert(id, gate);
            }
            for (project, entry) in Saved::load(&ScanFile::path(&root))?.projects {
                if entry.activity_paused {
                    managers.insert(project, ManagerGate::Paused);
                } else if entry.mode == Mode::Enabled {
                    // A stand-alone scan resume updates only the scan grant.
                    // An idle Manager still needs a separate activity resume.
                    managers.insert(project, ManagerGate::Cold);
                }
            }
            Ok(managers)
        })
        .await;
        match inventory {
            Ok(Ok(managers)) => {
                let mut state = self.project_admission.state.lock();
                state.managers = managers;
                state.inventoried = true;
            }
            _ => tracing::warn!(
                "Could not inventory Project activity; automatic Managers remain paused"
            ),
        }
    }

    /// No previous Manager is allowed to trigger a turn until its original
    /// lifetime is proved idle. Any missing proof requires an owner resume.
    pub(super) async fn inspect_project_manager(
        &self,
        project: &ProjectId,
        known: Option<&Session>,
    ) {
        let binding = {
            let state = self.project_admission.state.lock();
            let Some(ManagerGate::Inspect(binding)) = state.managers.get(project) else {
                return;
            };
            binding.clone()
        };
        let id = binding.session_id.to_string();
        let loaded;
        let manager = if let Some(manager) = known {
            Some(manager)
        } else {
            loaded = self
                .storage
                .load_runtime_control_plane(&id)
                .await
                .ok()
                .flatten();
            loaded.as_ref()
        };
        let idle = manager.is_some_and(|manager| {
            manager.id == id
                && manager.created_at == binding.created_at
                && manager.project_id_meta().as_deref() == Some(project.as_str())
                && !has_unfinished_manager_turn(manager)
                && bamboo_orchestration::delivery_targets::pending(manager).is_empty()
                && bamboo_orchestration::managed_session::project_worker::watch::current(manager)
                    .iter()
                    .all(|w| w.finished(manager))
        }) && match self.project_work_host() {
            Ok(host) => host
                .inbox
                .inspect(&id)
                .await
                .is_ok_and(|b| b.oldest_generation.is_none()),
            Err(_) => false,
        };
        let mut state = self.project_admission.state.lock();
        if matches!(state.managers.get(project), Some(ManagerGate::Inspect(old)) if old == &binding)
        {
            state.managers.insert(
                project.clone(),
                if idle {
                    ManagerGate::Active(Some(binding))
                } else {
                    ManagerGate::Cold
                },
            );
            if idle {
                state.release_waits(project);
            }
        }
    }

    pub(crate) async fn project_activity(&self, project: &ProjectId) -> Result<ProjectActivity> {
        let host = self.project_work_host()?;
        project_manager::active_project(&host.creator.projects, project)?;
        self.inspect_project_manager(project, None).await;
        let _guard = self.project_scan_lock.lock().await;
        let saved = Saved::load(&ScanFile::path(&self.root))?;
        let absent = Entry::default();
        let entry = saved.projects.get(project).unwrap_or(&absent);
        let state = self.project_admission.state.lock();
        let scan_enabled = entry.mode == Mode::Enabled;
        let paused = entry.activity_paused
            || !state.manager_allowed(project)
            || (scan_enabled && !state.scan_allowed(project, entry));
        Ok(ProjectActivity {
            paused,
            needs_resume: paused && !entry.activity_paused,
            scan_enabled,
        })
    }

    pub(crate) async fn pause_project_activity(&self, project: &ProjectManifest) -> Result<()> {
        self.set_project_activity(project, true).await
    }

    pub(crate) async fn resume_project_activity(&self, project: &ProjectManifest) -> Result<()> {
        self.set_project_activity(project, false).await
    }

    async fn set_project_activity(&self, expected: &ProjectManifest, paused: bool) -> Result<()> {
        let host = self.project_work_host()?;
        let project = &expected.id;
        {
            let _guard = self.project_scan_lock.lock().await;
            // The owner approved a particular Project and Manager lifetime.
            // Retain the existing nonblocking admission fence from this
            // post-lock comparison through publication of both permissions.
            let lease = host
                .creator
                .projects
                .retain_for_manager_admission(project)
                .map_err(|_| Error::RevisionConflict)?;
            if lease.manifest.status != bamboo_domain::ProjectStatus::Active
                || &lease.manifest != expected
            {
                return Err(Error::RevisionConflict);
            }
            let mut file = ScanFile::open(&self.root)?;
            let entry = file.saved.projects.entry(project.clone()).or_default();
            entry.activity_paused = paused;
            file.save()?;
            let mut state = self.project_admission.state.lock();
            state.set_scan(project, &file.saved.projects[project]);
            state.managers.insert(
                project.clone(),
                if paused {
                    ManagerGate::Paused
                } else {
                    ManagerGate::Active(expected.project_manager.clone())
                },
            );
            if !paused {
                state.release_waits(project);
            }
        }
        if !paused {
            self.project_scan_wake.notify_one();
            if let Some(binding) = &expected.project_manager {
                let id = binding.session_id.to_string();
                let _ = self.worker_events.send(id.clone());
                if let (Some(runs), Ok(backlog)) = (host.runs.get(), host.inbox.inspect(&id).await)
                {
                    if backlog.activation_pending() {
                        if let Err(error) = runs
                            .router
                            .request_activation(&id, backlog.activation_generation)
                            .await
                        {
                            tracing::warn!(%error, "Manager activation will be reconciled by the Inbox");
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    #[default]
    Off,
    Enabled,
    Paused,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Enable,
    Pause,
    Resume,
    Disable,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Control {
    action: Action,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    #[default]
    Idle,
    Waiting,
    Capacity,
    ModelUnavailable,
    InputTooLarge,
    Scanning,
    Declined,
    Unconfirmed,
    Pending,
    Notified,
    Starting,
    Blocked,
    Dispatched,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Permit {
    project_id: ProjectId,
    work_id: String,
    record_revision: u64,
    epoch: Uuid,
    call_id: Uuid,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
struct Notice {
    permit: Permit,
    manager_id: String,
    manager_created_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct ScanTarget {
    pub(super) workspace: ExecutionWorkspace,
    pub(super) section_id: Option<String>,
    pub(super) project_revision: u64,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Selection {
    notice: Notice,
    pub(super) target: ScanTarget,
    expires_at: DateTime<Utc>,
}

impl Selection {
    pub(super) fn permit(&self) -> &Permit {
        &self.notice.permit
    }
}

#[derive(Clone, Copy)]
pub(super) enum ScanStart<'a> {
    Notice(&'a Permit),
    Host(&'a Selection),
}

impl<'a> ScanStart<'a> {
    pub(super) fn permit(self) -> &'a Permit {
        match self {
            Self::Notice(permit) => permit,
            Self::Host(selection) => selection.permit(),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum Handoff {
    Pending {
        notice: Notice,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_at: Option<DateTime<Utc>>,
    },
    Notified {
        notice: Notice,
        expires_at: DateTime<Utc>,
    },
    Selected(Selection),
}

impl Handoff {
    fn notice(&self) -> &Notice {
        match self {
            Self::Pending { notice, .. } | Self::Notified { notice, .. } => notice,
            Self::Selected(selection) => &selection.notice,
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Check {
    work_id: String,
    title: String,
    blocker: Option<policy::Blocker>,
    summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    record_revision: Option<u64>,
}

impl Check {
    fn new(work: &Ticket, blocker: Option<policy::Blocker>) -> Self {
        Self {
            work_id: work.id.clone(),
            title: work.contract.title.chars().take(120).collect(),
            blocker,
            summary: None,
            record_revision: Some(work.record_revision),
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
struct Usage {
    model_requests: u64,
    unknown_requests: u64,
    tokens: TokenUsage,
}

#[derive(Deserialize, Serialize)]
struct Claim {
    call_id: Uuid,
    expires_at: DateTime<Utc>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Dispatch {
    work_id: String,
    assignment_id: String,
    worker_session_id: String,
}

#[derive(Clone, Deserialize, Serialize)]
struct Report {
    notice: Notice,
    dispatch: Dispatch,
    created_at: DateTime<Utc>,
    retry_at: DateTime<Utc>,
}

#[derive(Default, Deserialize, Serialize)]
struct Entry {
    mode: Mode,
    #[serde(default)]
    activity_paused: bool,
    epoch: Uuid,
    next_at: Option<DateTime<Utc>>,
    call: Option<Claim>,
    // The previous scanner cached model rejections here. Older readers still
    // require the field, but those results cannot suppress a Ready Work.
    #[serde(default, skip_deserializing, rename = "checked")]
    legacy_checked: BTreeMap<String, u64>,
    handoff: Option<Handoff>,
    last_check: Option<Check>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_dispatch: Option<Dispatch>,
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    reports: VecDeque<Report>,
    outcome: Outcome,
    usage: Usage,
}

impl Entry {
    fn controls(&mut self, action: Action) -> Result<()> {
        let mode = match (self.mode, action) {
            (_, Action::Enable) | (Mode::Enabled | Mode::Paused, Action::Resume) => Mode::Enabled,
            (Mode::Enabled | Mode::Paused, Action::Pause) => Mode::Paused,
            (_, Action::Disable) => Mode::Off,
            _ => {
                return Err(Error::InvalidTransition(
                    "Project scan is not in that state".into(),
                ))
            }
        };
        if self.mode != mode {
            self.mode = mode;
            self.epoch = Uuid::new_v4();
            self.next_at = (mode == Mode::Enabled).then(Utc::now);
            self.handoff = None;
            self.last_check = None;
            self.reports.clear();
            self.outcome = Outcome::Idle;
        }
        Ok(())
    }

    fn same_epoch(&self, permit: &Permit) -> bool {
        self.mode == Mode::Enabled && self.epoch == permit.epoch
    }

    fn next_due(&self) -> Option<DateTime<Utc>> {
        let retry_at = match &self.handoff {
            Some(Handoff::Pending { retry_at, .. }) => *retry_at,
            _ => None,
        };
        self.next_at.into_iter().chain(retry_at).min()
    }

    fn set_notice_retry(&mut self, deadline: Option<DateTime<Utc>>) -> bool {
        let Some(Handoff::Pending { retry_at, .. }) = self.handoff.as_mut() else {
            return false;
        };
        let changed = *retry_at != deadline;
        *retry_at = deadline;
        changed
    }

    fn allows_start(&self, start: ScanStart<'_>, now: DateTime<Utc>) -> bool {
        self.same_epoch(start.permit())
            && match (start, &self.handoff) {
                (ScanStart::Notice(permit), Some(Handoff::Notified { notice, expires_at })) => {
                    &notice.permit == permit && *expires_at > now
                }
                (ScanStart::Host(selection), Some(Handoff::Selected(saved))) => {
                    saved == selection && saved.expires_at > now
                }
                _ => false,
            }
    }

    fn reconcile_dispatch(&mut self, snapshot: &Snapshot, now: DateTime<Utc>) -> bool {
        let Some(handoff) = self.handoff.as_ref() else {
            return false;
        };
        let notice = handoff.notice();
        let Some(assignment) = notice.permit.assignment(snapshot) else {
            return false;
        };
        use bamboo_tickets::AssignmentState;
        if let Some(runtime) = assignment.runtime.as_ref().filter(|_| {
            matches!(
                assignment.state,
                AssignmentState::Running | AssignmentState::Submitted
            )
        }) {
            let dispatch = Dispatch {
                work_id: assignment.work_id.clone(),
                assignment_id: assignment.id.clone(),
                worker_session_id: runtime.session_id.clone(),
            };
            if matches!(handoff, Handoff::Selected(_)) {
                if self.reports.len() == MAX_PENDING_REPORTS {
                    self.reports.pop_front();
                    tracing::warn!("Oldest Project dispatch report dropped from the retry queue");
                }
                self.reports.push_back(Report {
                    notice: notice.clone(),
                    dispatch: dispatch.clone(),
                    created_at: now,
                    retry_at: now,
                });
            }
            self.last_dispatch = Some(dispatch);
            self.outcome = Outcome::Dispatched;
            self.handoff = None;
            return true;
        }
        if assignment.process_stopped
            || matches!(
                assignment.state,
                AssignmentState::Blocked
                    | AssignmentState::Failed
                    | AssignmentState::Cancelled
                    | AssignmentState::OutcomeUnknown
            )
        {
            self.outcome = Outcome::Blocked;
            if let Some(check) = &mut self.last_check {
                check.blocker = Some(policy::Blocker::DispatchUnavailable {
                    reason: "The Work assignment ended or became blocked before a confirmed Worker start."
                        .into(),
                });
            }
            self.handoff = None;
            return true;
        }
        let changed = self.outcome != Outcome::Starting;
        self.outcome = Outcome::Starting;
        changed
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    version: u32,
    projects: BTreeMap<ProjectId, Entry>,
}

impl Saved {
    fn write_to(&self, writer: impl Write) -> Result<()> {
        // Keep the scheduler from issuing a syscall per JSON fragment while
        // holding the scan lock. Propagate the final write before sync_all.
        let mut buffered = io::BufWriter::new(writer);
        serde_json::to_writer(&mut buffered, self)?;
        buffered.flush()?;
        Ok(())
    }

    fn load(path: &Path) -> Result<Self> {
        let saved = match fs::read(path) {
            Ok(bytes) => serde_json::from_slice::<Self>(&bytes)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Self {
                version: 1,
                projects: BTreeMap::new(),
            },
            Err(error) => return Err(error.into()),
        };
        if saved.version != 1 {
            return Err(Error::AuthorityUnavailable(
                "Unknown Project scan state version".into(),
            ));
        }
        Ok(saved)
    }
}

// A concurrent fork may retain this open file description. Closing the
// writer's descriptor alone can leave the next local control seeing a
// conflict even after it acquires the Host mutex.
struct ScanLock(File);

impl Drop for ScanLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

pub(super) struct ScanFile {
    target: PathBuf,
    _lock: ScanLock,
    saved: Saved,
}

impl ScanFile {
    fn path(root: &Path) -> PathBuf {
        root.join("orchestration").join("project-scan-v1.json")
    }

    fn open(root: &Path) -> Result<Self> {
        let target = Self::path(root);
        let path = target.parent().expect("Project scan directory");
        fs::create_dir_all(path)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join("project-scan-v1.lock"))?;
        FileExt::try_lock_exclusive(&lock).map_err(|error| {
            if error.kind() == io::ErrorKind::WouldBlock {
                Error::RevisionConflict
            } else {
                error.into()
            }
        })?;
        let lock = ScanLock(lock);
        let saved = Saved::load(&target)?;
        Ok(Self {
            target,
            _lock: lock,
            saved,
        })
    }

    fn save(&self) -> Result<()> {
        let directory = self.target.parent().expect("Project scan directory");
        let mut next = tempfile::NamedTempFile::new_in(directory)?;
        self.saved.write_to(&mut next)?;
        next.as_file().sync_all()?;
        next.persist(&self.target).map_err(|error| error.error)?;
        #[cfg(unix)]
        File::open(directory)?.sync_all()?;
        Ok(())
    }
}

pub async fn status(
    state: web::Data<super::super::AppState>,
    request: HttpRequest,
    project: web::Path<ProjectId>,
) -> std::result::Result<HttpResponse, crate::handlers::agent::tickets::TicketHttpError> {
    crate::handlers::agent::tickets::user(&state, &request).await?;
    Ok(HttpResponse::Ok()
        .insert_header((actix_web::http::header::CACHE_CONTROL, "no-store"))
        .json(state.tickets.project_scan_control(&project, None).await?))
}

pub async fn control(
    state: web::Data<super::super::AppState>,
    request: HttpRequest,
    project: web::Path<ProjectId>,
    control: web::Json<Control>,
) -> std::result::Result<HttpResponse, crate::handlers::agent::tickets::TicketHttpError> {
    crate::handlers::agent::tickets::user(&state, &request).await?;
    Ok(HttpResponse::Ok().json(
        state
            .tickets
            .project_scan_control(&project, Some(control.action))
            .await?,
    ))
}

fn fast_model(config: &Config) -> Option<&ProviderModelRef> {
    config.defaults.as_ref()?.fast.as_ref()
}

fn feature_enabled(config: &Config) -> bool {
    config.features.ticket_mutation && config.features.ticket_dispatch
}

type SelectedCard<'a> = (&'a Ticket, ScanTarget);

async fn select_work<'a>(
    service: &Arc<TicketService>,
    snapshot: &'a Snapshot,
    projects: &Arc<bamboo_projects::ProjectStore>,
    project: &ProjectManifest,
) -> Result<(Option<SelectedCard<'a>>, Option<Check>)> {
    let mut ready = snapshot
        .tickets
        .values()
        .filter(|work| policy::ready_card(snapshot, &project.id, work))
        .collect::<Vec<_>>();
    let schedule = scheduling::Schedule::new(snapshot);
    ready.sort_unstable_by_key(|work| schedule.rank(work));
    let mut first_blocked = None;
    let mut workspaces = None;
    for work in ready {
        if let Some(blocker) = policy::blocker(snapshot, work) {
            first_blocked.get_or_insert_with(|| Check::new(work, Some(blocker)));
            continue;
        }
        let Some(section_id) = scan_section(snapshot, project, work) else {
            first_blocked.get_or_insert_with(|| {
                Check::new(work, Some(policy::Blocker::SectionChoiceRequired))
            });
            continue;
        };
        let inventory = match &workspaces {
            Some(inventory) => inventory,
            None => {
                workspaces.insert(scan_workspaces(Arc::clone(projects), project.clone()).await?)
            }
        };
        match scan_workspace(
            service,
            snapshot,
            work,
            project.project_path.as_deref(),
            inventory,
        )
        .await?
        {
            Ok(workspace) => {
                let target = ScanTarget {
                    workspace,
                    project_revision: project.revision,
                    section_id,
                };
                return Ok((Some((work, target)), Some(Check::new(work, None))));
            }
            Err(blocker) => {
                first_blocked.get_or_insert_with(|| Check::new(work, Some(blocker)));
            }
        }
    }
    Ok((None, first_blocked))
}

pub(super) fn scan_section(
    snapshot: &Snapshot,
    project: &ProjectManifest,
    work: &Ticket,
) -> Option<Option<String>> {
    let sections = project
        .sidebar
        .as_ref()
        .map_or(&[][..], |sidebar| sidebar.sections.as_slice());
    match sections {
        [] => Some(None),
        [only] => Some(Some(only.id.clone())),
        _ => {
            let previous = snapshot
                .assignments
                .values()
                .filter(|assignment| assignment.work_id == work.id)
                .max_by_key(|assignment| assignment.generation)?;
            let target = snapshot
                .intents
                .get(&previous.dispatch_key)?
                .immutable_spec
                .managed_root
                .as_ref()
                .filter(|target| target.project_id == project.id)?;
            let id = target.section_id.as_ref()?;
            sections
                .iter()
                .any(|section| section.id == *id)
                .then(|| Some(id.clone()))
        }
    }
}

pub(super) struct Workspaces {
    checkouts: Vec<ExecutionWorkspace>,
    incomplete: bool,
}

pub(super) async fn scan_workspaces(
    projects: Arc<bamboo_projects::ProjectStore>,
    project: ProjectManifest,
) -> Result<Workspaces> {
    tokio::task::spawn_blocking(move || {
        let candidates = dispatch_worktrees(&projects, &project, None)
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        Ok(Workspaces {
            incomplete: candidates.incomplete,
            checkouts: candidates
                .worktrees
                .into_iter()
                .filter_map(|tree| project_manager::execution_workspace(&project, tree))
                .map(|(_, workspace)| workspace)
                .collect(),
        })
    })
    .await
    .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?
}

pub(super) async fn scan_workspace(
    service: &Arc<TicketService>,
    snapshot: &Snapshot,
    work: &Ticket,
    project_path: Option<&str>,
    workspaces: &Workspaces,
) -> Result<std::result::Result<ExecutionWorkspace, policy::Blocker>> {
    let binding = snapshot
        .project
        .work_contexts
        .get(&work.id)
        .and_then(|hash| snapshot.project.contexts.get(hash))
        .map(|context| context.workspace_binding.path.as_str());
    let selected = workspaces
        .checkouts
        .iter()
        .find(|workspace| binding == Some(workspace.worktree.as_str()));
    let bound_checkout = binding.is_some() && binding != project_path;
    if selected.is_none()
        && (bound_checkout || workspaces.incomplete || workspaces.checkouts.is_empty())
    {
        return Ok(Err(policy::Blocker::WorkspaceUnavailable));
    }
    let candidates = selected.map_or(workspaces.checkouts.as_slice(), std::slice::from_ref);
    let available = candidates
        .iter()
        .filter(|workspace| {
            scheduling::workspace_available(snapshot, workspace, None)
                && snapshot
                    .verify_handoff_checkout_released(None, Path::new(&workspace.worktree))
                    .is_ok()
        })
        .cloned()
        .collect::<Vec<_>>();
    if available.is_empty() {
        return Ok(Err(policy::Blocker::WorktreeBusy));
    }
    let files = required_files(work);
    let service = service.clone();
    tokio::task::spawn_blocking(move || {
        let mut match_found = None;
        let mut unavailable = None;
        for workspace in available {
            if let Some(path) = first_missing_file(&service, &workspace, &files) {
                unavailable.get_or_insert(path);
            } else if match_found.replace(workspace).is_some() {
                return Err(policy::Blocker::WorktreeChoiceRequired);
            }
        }
        match_found.ok_or_else(|| {
            unavailable.map_or(policy::Blocker::WorkspaceUnavailable, |path| {
                policy::Blocker::RequiredFileUnavailable { path }
            })
        })
    })
    .await
    .map_err(|error| Error::AuthorityUnavailable(error.to_string()))
}

fn required_files(work: &Ticket) -> BTreeSet<String> {
    work.draft_brief
        .as_ref()
        .map(|brief| brief.required_files.clone())
        .unwrap_or_default()
}

fn first_missing_file(
    service: &TicketService,
    workspace: &ExecutionWorkspace,
    files: &BTreeSet<String>,
) -> Option<String> {
    files
        .iter()
        .find(|path| service.verify_work_input(workspace, path).is_err())
        .cloned()
}

pub(super) async fn verify_required_inputs(
    service: &Arc<TicketService>,
    work: &Ticket,
    workspace: &ExecutionWorkspace,
) -> Result<()> {
    let files = required_files(work);
    if files.is_empty() {
        return Ok(());
    }
    if !work.contract.allowed_tools.contains("Read") {
        return Err(Error::ScopeDenied(
            "Required inputs need a Read contract".into(),
        ));
    }
    let service = service.clone();
    let workspace = workspace.clone();
    let missing =
        tokio::task::spawn_blocking(move || first_missing_file(&service, &workspace, &files))
            .await
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
    if let Some(path) = missing {
        return Err(Error::ResourceBlocked(format!(
            "Required worktree file is unavailable: {path}"
        )));
    }
    Ok(())
}

pub(super) fn latest_permit(session: &Session) -> Result<Option<Permit>> {
    let Some(metadata) = session
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .and_then(|message| message.metadata.as_ref())
        .and_then(|metadata| metadata.get("session_message"))
    else {
        return Ok(None);
    };
    let instruction = metadata
        .pointer("/body/instruction")
        .and_then(Value::as_str);
    if instruction == Some(REPORT_INSTRUCTION) {
        return Err(Error::ScopeDenied(
            "A Project dispatch report does not authorize another Start".into(),
        ));
    }
    if instruction != Some(INSTRUCTION) {
        return Ok(None);
    }
    let source = serde_json::from_value::<SessionMessageSource>(metadata["source"].clone())?;
    if !matches!(source, SessionMessageSource::Runtime { subsystem } if subsystem == SUBSYSTEM) {
        return Err(Error::ScopeDenied(
            "Project scan requires a Host notice".into(),
        ));
    }
    Ok(Some(serde_json::from_value(
        metadata["body"]["data"].clone(),
    )?))
}

impl Permit {
    pub(super) fn record_revision(&self) -> u64 {
        self.record_revision
    }

    pub(super) fn work_id(&self) -> &str {
        &self.work_id
    }

    pub(super) fn validate_work(
        &self,
        project: &ProjectId,
        snapshot: &Snapshot,
        work: &Ticket,
    ) -> Result<()> {
        if &self.project_id != project
            || self.work_id != work.id
            || self.record_revision != work.record_revision
            || !policy::eligible(snapshot, project, work)
        {
            return Err(Error::ScopeDenied(
                "Project scan Work or card revision changed".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn start_key(&self) -> String {
        SessionMessageId::stable("project-scan-start-v1", &json!(self)).to_string()
    }

    fn assignment<'a>(&self, snapshot: &'a Snapshot) -> Option<&'a bamboo_tickets::Assignment> {
        bamboo_orchestration::dispatch::published(snapshot, &self.start_key(), &self.work_id)
            .ok()
            .flatten()
    }
}

// The scan and reporter run independently. Report one deferral per
// contention episode, and never call a successful no-op a commit.
#[derive(Default)]
struct ScheduledWrites {
    deferred: bool,
}

impl ScheduledWrites {
    fn record(&mut self, operation: &'static str, result: Result<bool>) -> Result<()> {
        match result {
            Err(Error::RevisionConflict) => {
                if !self.deferred {
                    tracing::warn!(
                        operation,
                        outcome = "deferred",
                        reason = "revision_conflict",
                        "Project scheduler deferred work after a revision conflict"
                    );
                }
                self.deferred = true;
            }
            Err(error) => return Err(error),
            Ok(committed) => {
                if self.deferred {
                    let outcome = if committed { "committed" } else { "idle" };
                    tracing::info!(operation, outcome, "Project scheduler resumed");
                } else if committed {
                    tracing::debug!(
                        operation,
                        outcome = "committed",
                        "Project scheduler wrote a checkpoint"
                    );
                }
                self.deferred = false;
            }
        }
        Ok(())
    }
}

impl TicketApplication {
    async fn project_scan_control(
        &self,
        project_id: &ProjectId,
        action: Option<Action>,
    ) -> Result<Value> {
        let host = self.project_work_host()?;
        let config = self.config.read().await;
        let model = fast_model(&config).map(|target| target.model.clone());
        let enabled = feature_enabled(&config);
        drop(config);
        if action.is_some_and(|action| matches!(action, Action::Enable | Action::Resume)) {
            if !enabled {
                return Err(Error::ResourceBlocked("Enable Work dispatch".into()));
            }
            if Saved::load(&ScanFile::path(&self.root))?
                .projects
                .get(project_id)
                .is_some_and(|entry| entry.activity_paused)
            {
                return Err(Error::ResourceBlocked(
                    "Resume Project activity first".into(),
                ));
            }
            self.inspect_project_manager(project_id, None).await;
            project_manager::ensure_manager(
                &host.creator.projects,
                &host.persistence,
                &self.config,
                &host.creator.account,
                project_id,
            )
            .await?;
        }
        let _writer = if action.is_some() {
            Some(self.project_scan_lock.lock().await)
        } else {
            None
        };
        project_manager::active_project(&host.creator.projects, project_id)?;
        let saved = if let Some(action) = action {
            let mut file = ScanFile::open(&self.root)?;
            let entry = file.saved.projects.entry(project_id.clone()).or_default();
            if entry.activity_paused && matches!(action, Action::Enable | Action::Resume) {
                return Err(Error::ResourceBlocked(
                    "Resume Project activity first".into(),
                ));
            }
            entry.controls(action)?;
            file.save()?;
            self.project_admission
                .state
                .lock()
                .set_scan(project_id, &file.saved.projects[project_id]);
            file.saved
        } else {
            // Writers publish a complete file with an atomic rename.
            Saved::load(&ScanFile::path(&self.root))?
        };
        let absent = Entry::default();
        let entry = saved.projects.get(project_id).unwrap_or(&absent);
        let running = self.project_admission.scan_allowed(project_id, entry);
        let mode = if entry.mode == Mode::Enabled && !running {
            Mode::Paused
        } else {
            entry.mode
        };
        if action.is_some() && running {
            self.project_scan_wake.notify_one();
        }
        Ok(json!({
            "project_id": project_id, "model": model, "model_required": false, "available": enabled,
            "mode": mode, "activity_paused": entry.activity_paused, "last_result": entry.outcome,
            "next_at": if running { entry.next_at } else { None },
            "last_check": entry.last_check, "last_dispatch": entry.last_dispatch,
            "in_flight": running && entry.call.as_ref().is_some_and(|call| call.expires_at > Utc::now()),
            "usage": entry.usage,
        }))
    }

    /// Hold this decision fence until the Ticket start is durably admitted.
    pub(super) async fn scan_start_guard(
        &self,
        start: ScanStart<'_>,
    ) -> Result<(ScanFile, tokio::sync::MutexGuard<'_, ()>)> {
        let guard = self.project_scan_lock.lock().await;
        let file = ScanFile::open(&self.root)?;
        if !file
            .saved
            .projects
            .get(&start.permit().project_id)
            .is_some_and(|entry| {
                self.project_admission
                    .scan_allowed(&start.permit().project_id, entry)
                    && entry.allows_start(start, Utc::now())
            })
        {
            return Err(Error::ScopeDenied(
                "Project scan is paused, off, expired, or superseded".into(),
            ));
        }
        // The caller holds the tuple intact. Drop the file lock before
        // waking another local writer through the mutex.
        Ok((file, guard))
    }

    pub(in crate::app_state) fn spawn_project_scans(self: &Arc<Self>, shutdown: CancellationToken) {
        let _ = self.project_admission.shutdown.set(shutdown.clone());
        let reporter = self.clone();
        let report_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let mut writes = ScheduledWrites::default();
            let mut timer = tokio::time::interval(std::time::Duration::from_secs(2));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = report_shutdown.cancelled() => break,
                    _ = timer.tick() => {}
                }
                tokio::select! {
                    _ = report_shutdown.cancelled() => break,
                    result = reporter.deliver_dispatch_report() => {
                        if let Err(error) = writes.record("dispatch_report", result) {
                            tracing::warn!(%error, "Project dispatch report retained for retry");
                        }
                    }
                }
            }
            reporter.project_admission.state.lock().held.clear();
        });
        let tickets = self.clone();
        tokio::spawn(async move {
            let mut writes = ScheduledWrites::default();
            let mut timer = tokio::time::interval(std::time::Duration::from_secs(2));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut observed = policy::ScanReadiness::default();
            let mut refresh = true;
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = timer.tick() => {}
                    _ = tickets.project_scan_wake.notified() => refresh = true,
                }
                let scan = async {
                    let mut committed = false;
                    if refresh {
                        committed = tickets
                            .refresh_project_scan_schedule(&mut observed, Utc::now())
                            .await?;
                        refresh = false;
                    }
                    committed |= tickets.project_scan_pass(&shutdown, &observed).await?;
                    Ok(committed)
                };
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    result = scan => {
                        if let Err(error) = writes.record("scan", result) {
                            tracing::warn!(%error, "Project scan tick could not complete");
                        }
                    }
                }
            }
        });
    }

    async fn refresh_project_scan_schedule(
        &self,
        observed: &mut policy::ScanReadiness,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        if !ScanFile::path(&self.root).try_exists()? {
            return Ok(false);
        }
        let Ok(service) = self.service() else {
            return Ok(false);
        };
        let limit = self
            .config
            .read()
            .await
            .features
            .work_execution
            .max_parallel;
        let (_guard, mut file) = self.open_scheduled_scan_file().await?;
        let enabled: BTreeSet<_> = file
            .saved
            .projects
            .iter()
            .filter(|(id, entry)| self.project_admission.scan_allowed(id, entry))
            .map(|(id, _)| id.clone())
            .collect();
        if enabled.is_empty() {
            *observed = policy::ScanReadiness::default();
            return Ok(false);
        }

        let (_, snapshot) = service.published()?;
        let current = policy::ScanReadiness::observe(&snapshot, &enabled);
        let capacity = bamboo_orchestration::check_work_dispatch_capacity(&snapshot, limit).is_ok();
        let mut changed = false;
        for project in enabled {
            let entry = file
                .saved
                .projects
                .get_mut(&project)
                .expect("enabled Project entry");
            let pending = entry.handoff.is_some();
            changed |= entry.reconcile_dispatch(&snapshot, now);
            let released = pending && entry.handoff.is_none();
            if capacity
                && current.should_rescan(observed, &project, released)
                && entry.next_at.is_none_or(|next| next > now)
            {
                entry.next_at = Some(now);
                changed = true;
            }
        }
        if changed {
            file.save()?;
        }
        *observed = current;
        Ok(changed)
    }

    async fn take_scan_project(
        &self,
        now: DateTime<Utc>,
        observed: &policy::ScanReadiness,
    ) -> Result<Option<(ProjectId, Uuid)>> {
        if !ScanFile::path(&self.root).try_exists()? {
            return Ok(None);
        }
        let (_guard, mut file) = self.open_scheduled_scan_file().await?;
        let due = file
            .saved
            .projects
            .iter()
            .filter(|(id, entry)| self.project_admission.scan_allowed(id, entry))
            .filter_map(|(project, entry)| {
                let at = entry.next_due()?;
                (at <= now).then_some((at, project, entry.handoff.is_some()))
            })
            .collect::<Vec<_>>();
        // Reconcile committed handoffs before new scans. Preserve FIFO when
        // scans fall a full interval behind or the ledger is unavailable.
        let Some(&(at, oldest, restoring)) =
            due.iter().min_by_key(|(at, _, pending)| (!pending, *at))
        else {
            return Ok(None);
        };
        let preferred = if due.len() > 1 && !restoring && now - at < INTERVAL {
            let permitted = due.iter().map(|(_, id, _)| (*id).clone()).collect();
            observed.preferred_project(&permitted)
        } else {
            None
        };
        let project = preferred.unwrap_or_else(|| oldest.clone());
        let entry = file.saved.projects.get_mut(&project).expect("due Project");
        let selected = (project, entry.epoch);
        if entry
            .call
            .as_ref()
            .is_some_and(|call| call.expires_at <= now)
        {
            entry.call = None;
        }
        if entry.next_at.is_none_or(|next| next <= now) {
            entry.next_at = Some(now + INTERVAL);
            entry.set_notice_retry(Some(now + NOTICE_RETRY_DELAY));
        } else {
            // Consume the extra attempt before delivery. A persistent Inbox
            // failure falls back to the normal Project scan cadence.
            entry.set_notice_retry(None);
        }
        file.save()?;
        Ok(Some(selected))
    }

    async fn project_scan_pass(
        self: &Arc<Self>,
        shutdown: &CancellationToken,
        observed: &policy::ScanReadiness,
    ) -> Result<bool> {
        let mut committed = false;
        for _ in 0..MAX_SCANS_PER_PASS {
            let Some((project_id, epoch)) = self.take_scan_project(Utc::now(), observed).await?
            else {
                break;
            };
            self.scan_project(project_id, epoch, shutdown).await?;
            committed = true;
        }
        Ok(committed)
    }

    async fn open_scheduled_scan_file(
        &self,
    ) -> Result<(tokio::sync::MutexGuard<'_, ()>, ScanFile)> {
        // Retry only acquisition. Every attempt loads the winning writer's
        // checkpoint before making a decision or delivering a report.
        use tokio::time::{sleep_until, timeout_at, Instant};

        let deadline = Instant::now() + SCHEDULED_SCAN_LOCK_WAIT;
        let mut delay = SCHEDULED_SCAN_LOCK_POLL;
        loop {
            let guard = timeout_at(deadline, self.project_scan_lock.lock())
                .await
                .map_err(|_| Error::RevisionConflict)?;
            match ScanFile::open(&self.root) {
                Err(Error::RevisionConflict) => {
                    drop(guard);
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(Error::RevisionConflict);
                    }
                    sleep_until((now + delay).min(deadline)).await;
                    delay = (delay * 2).min(std::time::Duration::from_secs(1));
                }
                result => return Ok((guard, result?)),
            }
        }
    }

    async fn scan_project(
        self: &Arc<Self>,
        project_id: ProjectId,
        epoch: Uuid,
        shutdown: &CancellationToken,
    ) -> Result<()> {
        let pending = {
            let (_guard, file) = self.open_scheduled_scan_file().await?;
            let Some(entry) = file.saved.projects.get(&project_id).filter(|entry| {
                self.project_admission.scan_allowed(&project_id, entry) && entry.epoch == epoch
            }) else {
                return Ok(());
            };
            match &entry.handoff {
                Some(Handoff::Selected(selection)) => Some(selection.clone()),
                _ => None,
            }
        };
        if let Some(selection) = pending {
            self.start_selection(&selection).await?;
            return Ok(());
        }
        if self.deliver_scan_notice(&project_id).await? {
            return Ok(());
        }
        let host = self.project_work_host()?;
        let project = project_manager::active_project(&host.creator.projects, &project_id)?;
        let (service, _) = self.authority(Principal::Runtime).await?;
        let snapshot = service.published()?.1;
        let config = self.config.read().await.clone();
        if !feature_enabled(&config) {
            return Ok(());
        }
        let (mut selected, mut check) =
            select_work(&service, &snapshot, &host.creator.projects, &project).await?;
        let capacity = bamboo_orchestration::check_work_dispatch_capacity(
            &snapshot,
            config.features.work_execution.max_parallel,
        )
        .is_ok();
        let manager = if capacity && selected.is_some() {
            match project_manager::ensure_manager(
                &host.creator.projects,
                &host.persistence,
                &self.config,
                &host.creator.account,
                &project_id,
            )
            .await
            {
                Ok(manager) => {
                    // Provisioning the Manager can update the Project revision.
                    if !project_manager::manager_matches(&project, &manager) {
                        let current =
                            project_manager::active_project(&host.creator.projects, &project_id)?;
                        (selected, check) =
                            select_work(&service, &snapshot, &host.creator.projects, &current)
                                .await?;
                    }
                    Some(manager)
                }
                Err(error) => {
                    if let Some(check) = &mut check {
                        check.blocker = Some(dispatch_blocker(&error));
                    }
                    None
                }
            }
        } else {
            None
        };
        let (work, selection) = {
            let (_guard, mut file) = self.open_scheduled_scan_file().await?;
            let Some(entry) = file.saved.projects.get_mut(&project_id).filter(|entry| {
                self.project_admission.scan_allowed(&project_id, entry)
                    && entry.epoch == epoch
                    && entry.handoff.is_none()
            }) else {
                return Ok(());
            };
            entry.last_check = check;
            let Some(((work, target), manager)) = selected.zip(manager) else {
                entry.outcome = match &entry.last_check {
                    Some(check) if check.blocker.is_some() => Outcome::Blocked,
                    Some(_) => Outcome::Capacity,
                    None => Outcome::Waiting,
                };
                return file.save();
            };
            let now = Utc::now();
            let selection = Selection {
                notice: Notice {
                    permit: Permit {
                        project_id: project_id.clone(),
                        work_id: work.id.clone(),
                        record_revision: work.record_revision,
                        epoch,
                        call_id: Uuid::new_v4(),
                    },
                    manager_id: manager.id,
                    manager_created_at: manager.created_at,
                    created_at: now,
                },
                target,
                expires_at: now + START_WINDOW,
            };
            entry.handoff = Some(Handoff::Selected(selection.clone()));
            entry.outcome = Outcome::Starting;
            file.save()?;
            (work, selection)
        };
        if self.start_selection(&selection).await? {
            self.start_summary(selection.permit(), work, config, shutdown)
                .await?;
        }
        Ok(())
    }

    async fn start_selection(&self, selection: &Selection) -> Result<bool> {
        let permit = selection.permit();
        let (service, _) = self.authority(Principal::Runtime).await?;
        if permit.assignment(&service.published()?.1).is_some() {
            return Ok(false);
        }
        let start = async {
            let manager = self
                .storage
                .load_root_authority(&selection.notice.manager_id)
                .await?
                .filter(|manager| manager.created_at == selection.notice.manager_created_at)
                .ok_or_else(|| Error::ResourceBlocked("Project Manager lifetime changed".into()))?;
            self.start_scanned_project_work(
                &bamboo_domain::SessionCallerReference::from(&manager),
                selection,
            )
            .await
        }
        .await;
        // Runtime activation may fail after the ledger has published Start.
        // A published intent belongs to the regular Worker recovery loop.
        if permit.assignment(&service.published()?.1).is_some() {
            self.project_scan_wake.notify_one();
            return Ok(true);
        }
        let error = start.err().unwrap_or(Error::RevisionConflict);
        let (_guard, mut file) = self.open_scheduled_scan_file().await?;
        if let Some(entry) = file.saved.projects.get_mut(&permit.project_id).filter(
            |entry| matches!(&entry.handoff, Some(Handoff::Selected(saved)) if saved == selection),
        ) {
            entry.handoff = None;
            entry.outcome = Outcome::Blocked;
            if let Some(check) = &mut entry.last_check {
                check.blocker = Some(dispatch_blocker(&error));
            }
            if matches!(error, Error::RevisionConflict) {
                entry.next_at = Some(Utc::now() + NOTICE_RETRY_DELAY);
            }
            file.save()?;
        }
        Ok(false)
    }

    async fn start_summary(
        self: &Arc<Self>,
        permit: &Permit,
        work: &Ticket,
        config: Config,
        shutdown: &CancellationToken,
    ) -> Result<()> {
        let Some((messages, target)) =
            policy::summary_messages(work).zip(fast_model(&config).cloned())
        else {
            return Ok(());
        };
        let host = self.project_work_host()?;
        let Ok((provider, true)) = host
            .providers
            .provider_for_configured_model_with_origin(&config, &target)
        else {
            return Ok(());
        };
        if provider.known_pre_dispatch_error().is_some() {
            return Ok(());
        }
        let Ok(client) = WorkTextClient::from_config(&config) else {
            return Ok(());
        };
        {
            let (_guard, mut file) = self.open_scheduled_scan_file().await?;
            let Some(entry) = file
                .saved
                .projects
                .get_mut(&permit.project_id)
                .filter(|entry| {
                    self.project_admission
                        .scan_allowed(&permit.project_id, entry)
                        && entry.same_epoch(permit)
                        && entry
                            .call
                            .as_ref()
                            .is_none_or(|call| call.expires_at <= Utc::now())
                })
            else {
                return Ok(());
            };
            entry.call = Some(Claim {
                call_id: permit.call_id,
                expires_at: Utc::now() + INTERVAL,
            });
            entry.usage.model_requests = entry.usage.model_requests.saturating_add(1);
            entry.usage.unknown_requests = entry.usage.unknown_requests.saturating_add(1);
            file.save()?;
        }
        let tickets = self.clone();
        let proof = permit.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            let confirm: work_text::Admission = {
                let tickets = tickets.clone();
                let proof = proof.clone();
                let route = target.clone();
                let expected_provider = provider.clone();
                Arc::new(move || {
                    let tickets = tickets.clone();
                    let proof = proof.clone();
                    let route = route.clone();
                    let expected_provider = expected_provider.clone();
                    Box::pin(async move {
                        tickets
                            .confirm_scan_call(&proof, &route, &expected_provider)
                            .await
                            .map_err(|_| {
                                bamboo_llm::LLMError::RequestFailed(
                                    "Project scan summary admission changed".into(),
                                )
                            })
                    })
                })
            };
            let reply = tokio::select! {
                _ = shutdown.cancelled() => return,
                reply = work_text::project_scan(
                    &client,
                    provider.as_ref(),
                    work_text::Request {
                        model: &target.model,
                        messages: &messages,
                        input_cap: policy::INPUT_TOKENS,
                        output_cap: policy::OUTPUT_TOKENS,
                        remaining: CALL_TIMEOUT,
                    },
                    confirm,
                    target.reasoning_effort.or(Some(bamboo_domain::ReasoningEffort::Low)),
                ) => reply,
            };
            if let Err(error) = tickets.settle_summary(&proof, reply).await {
                tracing::warn!(%error, "Project scan summary could not be recorded");
            }
        });
        Ok(())
    }

    async fn confirm_scan_call(
        &self,
        permit: &Permit,
        target: &ProviderModelRef,
        expected_provider: &Arc<dyn bamboo_llm::LLMProvider>,
    ) -> Result<()> {
        let (service, _) = self.authority(Principal::Runtime).await?;
        let _guard = self.project_scan_lock.lock().await;
        let file = ScanFile::open(&self.root)?;
        if !file
            .saved
            .projects
            .get(&permit.project_id)
            .is_some_and(|entry| {
                self.project_admission
                    .scan_allowed(&permit.project_id, entry)
                    && entry.same_epoch(permit)
                    && entry.call.as_ref().is_some_and(|call| {
                        call.call_id == permit.call_id && call.expires_at > Utc::now()
                    })
            })
        {
            return Err(Error::RevisionConflict);
        }
        let host = self.project_work_host()?;
        project_manager::active_project(&host.creator.projects, &permit.project_id)?;
        let current = self.config.read().await;
        let (provider, managed) = host
            .providers
            .provider_for_configured_model_with_origin(&current, target)
            .map_err(|_| Error::RevisionConflict)?;
        if !managed
            || !feature_enabled(&current)
            || fast_model(&current) != Some(target)
            || !Arc::ptr_eq(expected_provider, &provider)
        {
            return Err(Error::RevisionConflict);
        }
        let snapshot = service.published()?.1;
        let assignment = permit
            .assignment(&snapshot)
            .ok_or(Error::RevisionConflict)?;
        if snapshot.project.links.get(&permit.work_id) != Some(&permit.project_id)
            || !snapshot
                .tickets
                .get(&permit.work_id)
                .is_some_and(|work| work.contract_revision == assignment.contract_revision)
        {
            return Err(Error::RevisionConflict);
        }
        Ok(())
    }

    async fn settle_summary(&self, permit: &Permit, reply: WorkTextReply) -> Result<()> {
        let _guard = self.project_scan_lock.lock().await;
        let mut file = ScanFile::open(&self.root)?;
        let entry = file
            .saved
            .projects
            .get_mut(&permit.project_id)
            .ok_or(Error::RevisionConflict)?;
        if !entry
            .call
            .as_ref()
            .is_some_and(|call| call.call_id == permit.call_id)
        {
            return Ok(());
        }
        entry.call = None;
        let summary = match reply {
            WorkTextReply::Complete { text, exact_usage } => {
                if let Some(usage) = exact_usage {
                    entry.usage.tokens.add_assign(usage);
                    entry.usage.unknown_requests = entry.usage.unknown_requests.saturating_sub(1);
                }
                text.as_deref().and_then(policy::parse_summary)
            }
            WorkTextReply::NotSent => {
                entry.usage.model_requests = entry.usage.model_requests.saturating_sub(1);
                entry.usage.unknown_requests = entry.usage.unknown_requests.saturating_sub(1);
                None
            }
            _ => None,
        };
        if entry.same_epoch(permit) {
            if let Some(check) = entry.last_check.as_mut().filter(|check| {
                check.work_id == permit.work_id
                    && check.record_revision == Some(permit.record_revision)
            }) {
                check.summary = summary;
            }
        }
        file.save()
    }

    async fn deliver_dispatch_report(&self) -> Result<bool> {
        if !ScanFile::path(&self.root).try_exists()? {
            return Ok(false);
        }
        let report = {
            let (_guard, mut file) = self.open_scheduled_scan_file().await?;
            let now = Utc::now();
            let Some(report) = file
                .saved
                .projects
                .iter_mut()
                .filter(|(id, entry)| self.project_admission.scan_allowed(id, entry))
                .flat_map(|(_, entry)| &mut entry.reports)
                .filter(|report| report.retry_at <= now)
                .min_by_key(|report| report.retry_at)
            else {
                return Ok(false);
            };
            report.retry_at = now + NOTICE_RETRY_DELAY;
            let report = report.clone();
            file.save()?;
            report
        };
        let notice = &report.notice;
        let host = self.project_work_host()?;
        let project =
            project_manager::active_project(&host.creator.projects, &notice.permit.project_id)?;
        let manager = self.storage.load_root_authority(&notice.manager_id).await?;
        if !manager.as_ref().is_some_and(|manager| {
            manager.created_at == notice.manager_created_at
                && project_manager::manager_matches(&project, manager)
        }) {
            self.forget_dispatch_report(notice).await?;
            return Ok(true);
        }
        let dispatch = report.dispatch;
        let content = format!(
            "Project scan dispatched Work {} to Worker Session {} (Assignment {}).",
            dispatch.work_id, dispatch.worker_session_id, dispatch.assignment_id,
        );
        let envelope = SessionMessageEnvelope {
            id: SessionMessageId::stable(
                REPORT_INSTRUCTION,
                &json!([notice.permit, notice.manager_id, notice.manager_created_at]),
            ),
            source: SessionMessageSource::Runtime {
                subsystem: SUBSYSTEM.into(),
            },
            target_session_id: notice.manager_id.clone(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: REPORT_INSTRUCTION.into(),
                content: Some(SessionMessageContent::text(content)),
                data: Some(serde_json::to_value(dispatch)?),
                provider_message: None,
            }),
            created_at: report.created_at,
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        let messenger = &host.creator.messenger;
        let admission = messenger
            .admit_runtime_for_target(envelope, notice.manager_created_at)
            .await
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        messenger
            .prepare_message_activation(&admission, SessionActivationPolicy::RespectSpecificWait)
            .await
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        self.forget_dispatch_report(notice).await?;
        if let Err(error) = messenger.activate_prepared(&admission).await {
            tracing::warn!(%error, "Project dispatch report committed; activation will be reconciled");
        }
        Ok(true)
    }

    async fn forget_dispatch_report(&self, notice: &Notice) -> Result<()> {
        let (_guard, mut file) = self.open_scheduled_scan_file().await?;
        if let Some(entry) = file.saved.projects.get_mut(&notice.permit.project_id) {
            entry
                .reports
                .retain(|report| report.notice.permit != notice.permit);
            file.save()?;
        }
        Ok(())
    }

    async fn deliver_scan_notice(&self, project_id: &ProjectId) -> Result<bool> {
        let (_guard, mut file) = self.open_scheduled_scan_file().await?;
        let Some(entry) = file
            .saved
            .projects
            .get_mut(project_id)
            .filter(|entry| self.project_admission.scan_allowed(project_id, entry))
        else {
            return Ok(false);
        };
        let Some(handoff) = entry.handoff.as_ref() else {
            return Ok(false);
        };
        if matches!(handoff, Handoff::Selected(_)) {
            return Ok(true);
        }
        let config = self.config.read().await;
        if !feature_enabled(&config) {
            if entry.set_notice_retry(None) {
                file.save()?;
            }
            return Ok(true);
        }
        let max_parallel = config.features.work_execution.max_parallel;
        drop(config);
        let host = self.project_work_host()?;
        let project = project_manager::active_project(&host.creator.projects, project_id)?;
        let (service, _) = self.authority(Principal::Runtime).await?;
        let snapshot = service.published()?.1;
        let notice = handoff.notice();
        if notice.permit.assignment(&snapshot).is_some() {
            return Ok(true);
        }
        let fresh = entry.same_epoch(&notice.permit)
            && snapshot
                .tickets
                .get(&notice.permit.work_id)
                .is_some_and(|work| {
                    notice
                        .permit
                        .validate_work(project_id, &snapshot, work)
                        .is_ok()
                })
            && project.project_manager.as_ref().is_some_and(|binding| {
                binding.session_id.to_string() == notice.manager_id
                    && binding.created_at == notice.manager_created_at
            });
        let expired =
            matches!(handoff, Handoff::Notified { expires_at, .. } if *expires_at <= Utc::now());
        if !fresh || expired {
            entry.handoff = None;
            entry.last_check = None;
            entry.outcome = Outcome::Unconfirmed;
            file.save()?;
            return Ok(false);
        }
        if matches!(handoff, Handoff::Notified { .. }) {
            return Ok(true);
        }
        if bamboo_orchestration::check_work_dispatch_capacity(&snapshot, max_parallel).is_err() {
            entry.set_notice_retry(None);
            entry.outcome = Outcome::Capacity;
            file.save()?;
            return Ok(true);
        }
        let notice = notice.clone();
        let manager = self.storage.load_root_authority(&notice.manager_id).await?;
        if !manager
            .as_ref()
            .is_some_and(|manager| project_manager::manager_matches(&project, manager))
        {
            entry.handoff = None;
            entry.last_check = None;
            entry.outcome = Outcome::Unconfirmed;
            file.save()?;
            return Ok(false);
        }
        let content = format!(
            "Project scan selected Work {}. Ready with accepted dependencies, an allowed tool contract, and a prepared worktree. Inspect the Work, choose its Section by content, and call project_manager_work to start it.",
            notice.permit.work_id,
        );
        let envelope = SessionMessageEnvelope {
            id: SessionMessageId::stable(
                INSTRUCTION,
                &json!({
                    "permit": notice.permit, "manager_id": notice.manager_id,
                    "manager_created_at": notice.manager_created_at,
                }),
            ),
            source: SessionMessageSource::Runtime {
                subsystem: SUBSYSTEM.into(),
            },
            target_session_id: notice.manager_id.clone(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: INSTRUCTION.into(),
                content: Some(SessionMessageContent::text(content)),
                data: Some(serde_json::to_value(&notice.permit)?),
                provider_message: None,
            }),
            created_at: notice.created_at,
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        let messenger = &host.creator.messenger;
        let admission = messenger
            .admit_runtime_for_target(envelope, notice.manager_created_at)
            .await
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        messenger
            .prepare_message_activation(&admission, SessionActivationPolicy::RespectSpecificWait)
            .await
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        entry.handoff = Some(Handoff::Notified {
            notice,
            expires_at: Utc::now() + START_WINDOW,
        });
        entry.outcome = Outcome::Notified;
        file.save()?;
        drop(file);
        drop(_guard);
        if let Err(error) = messenger.activate_prepared(&admission).await {
            tracing::warn!(%error, "Project scan notice committed; activation will be reconciled");
        }
        Ok(true)
    }
}

fn dispatch_blocker(error: &Error) -> policy::Blocker {
    policy::Blocker::DispatchUnavailable {
        reason: error.to_string().chars().take(240).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_checkpoint_batches_json_writes_and_reports_flush_errors() {
        #[derive(Default)]
        struct Sink {
            bytes: Vec<u8>,
            writes: usize,
        }

        impl Write for Sink {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.writes += 1;
                self.bytes.extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let project = ProjectId::parse(Uuid::new_v4().to_string()).unwrap();
        let mut entry = Entry::default();
        entry.controls(Action::Enable).unwrap();
        let saved = Saved {
            version: 1,
            projects: BTreeMap::from([(project, entry)]),
        };
        let mut sink = Sink::default();
        saved.write_to(&mut sink).unwrap();
        assert_eq!(sink.bytes, serde_json::to_vec(&saved).unwrap());
        assert_eq!(sink.writes, 1);

        // A short checkpoint fits in the buffer. A full destination must
        // still fail before the caller syncs or publishes the temporary file.
        assert!(saved.write_to(&mut [][..]).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pause_after_enable_outlives_an_inherited_scan_descriptor() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        let mut config = Config::default();
        config.features.ticket_mutation = true;
        config.features.ticket_dispatch = true;
        let state = Box::pin(crate::AppState::new_with_provider_and_memory_store(
            root.clone(),
            config,
            Arc::new(crate::app_state::UnconfiguredProvider {
                message: "no model needed for scan controls".into(),
            }),
            bamboo_memory::memory_store::MemoryStore::new(root.join("jiandu")),
        ))
        .await
        .unwrap();
        let project = state.project_store.create("Scan handoff", None).unwrap();
        let app = &state.tickets;
        let enabled = app
            .project_scan_control(&project.id, Some(Action::Enable))
            .await
            .unwrap();
        assert_eq!(enabled["mode"], "enabled");

        // A concurrent fork can retain the scheduled writer's open file
        // description across the handoff to the waiting pause request.
        let (guard, writer) = app.open_scheduled_scan_file().await.unwrap();
        let inherited = writer._lock.0.try_clone().unwrap();
        let pause = app.project_scan_control(&project.id, Some(Action::Pause));
        tokio::pin!(pause);
        assert!(futures::poll!(&mut pause).is_pending());
        drop(writer);
        drop(guard);
        let paused = pause.await.unwrap();
        assert_eq!(paused["mode"], "paused");
        assert_eq!(
            app.project_scan_control(&project.id, None).await.unwrap(),
            paused
        );
        drop(inherited);
        state.shutdown().await;
    }

    async fn activity_host(root: &Path) -> crate::AppState {
        let mut config = Config::default();
        config.features.ticket_mutation = true;
        config.features.ticket_dispatch = true;
        Box::pin(crate::AppState::new_with_provider_and_memory_store(
            root.to_path_buf(),
            config,
            Arc::new(crate::app_state::UnconfiguredProvider {
                message: "no model needed for activity controls".into(),
            }),
            bamboo_memory::memory_store::MemoryStore::new(root.join("jiandu")),
        ))
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn project_pause_survives_restart_and_does_not_reenable_individually_paused_scans() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        let state = Box::pin(activity_host(&root)).await;
        let project = state
            .project_store
            .create("Project controls", None)
            .unwrap()
            .id;
        let other = state.project_store.create("No scanner", None).unwrap().id;
        let app = &state.tickets;
        assert_eq!(
            app.project_activity(&project).await.unwrap(),
            ProjectActivity {
                paused: false,
                needs_resume: false,
                scan_enabled: false,
            }
        );
        app.project_scan_control(&project, Some(Action::Enable))
            .await
            .unwrap();
        app.pause_project_activity(&state.project_store.get(&project).unwrap())
            .await
            .unwrap();
        assert!(!app.project_activity(&other).await.unwrap().paused);
        app.project_scan_control(&other, Some(Action::Enable))
            .await
            .unwrap();
        app.project_scan_control(&other, Some(Action::Pause))
            .await
            .unwrap();
        state.shutdown().await;
        drop(state);

        let state = Box::pin(activity_host(&root)).await;
        let app = &state.tickets;
        // A previous binding alone does not imply outstanding automation.
        assert!(!app.project_activity(&other).await.unwrap().paused);
        assert_eq!(
            app.project_scan_control(&other, None).await.unwrap()["mode"],
            "paused"
        );
        assert_eq!(
            app.project_activity(&project).await.unwrap(),
            ProjectActivity {
                paused: true,
                needs_resume: false,
                scan_enabled: true,
            }
        );
        let paused = app.project_scan_control(&project, None).await.unwrap();
        assert_eq!(paused["mode"], "paused");
        assert_eq!(paused["activity_paused"], true);
        assert!(paused["next_at"].is_null());
        for action in [Action::Enable, Action::Resume] {
            assert!(matches!(
                app.project_scan_control(&project, Some(action)).await,
                Err(Error::ResourceBlocked(_))
            ));
        }
        let approved = state.project_store.get(&project).unwrap();
        app.resume_project_activity(&approved).await.unwrap();
        assert_eq!(
            app.project_scan_control(&project, None).await.unwrap()["mode"],
            "enabled"
        );
        for (action, mode) in [(Action::Pause, "paused"), (Action::Disable, "off")] {
            app.pause_project_activity(&approved).await.unwrap();
            app.project_scan_control(&project, Some(action))
                .await
                .unwrap();
            app.resume_project_activity(&approved).await.unwrap();
            assert_eq!(
                app.project_scan_control(&project, None).await.unwrap()["mode"],
                mode
            );
            assert!(!app.project_activity(&project).await.unwrap().scan_enabled);
        }
        state.shutdown().await;
    }

    #[test]
    fn unfinished_manager_status_and_permission_handoffs_never_prove_idle() {
        let mut manager = Session::new("manager-turn", "test");
        for status in ["running", "pending", "suspended", "awaiting_response"] {
            manager.set_last_run_status(status);
            assert!(has_unfinished_manager_turn(&manager), "{status}");
        }
        manager.set_last_run_status("completed");
        assert!(!has_unfinished_manager_turn(&manager));
        for key in [
            bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY,
            bamboo_engine::session_app::respond::PERMISSION_REEXECUTE_METADATA_KEY,
            bamboo_engine::session_app::respond::PERMISSION_REEXECUTE_GENERATION_METADATA_KEY,
        ] {
            manager.metadata.insert(key.into(), "pending".into());
            assert!(has_unfinished_manager_turn(&manager), "{key}");
            manager.metadata.remove(key);
        }
    }

    #[tokio::test]
    async fn activity_resume_waiting_for_scan_lock_cannot_grant_a_replacement_manager() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        let state = Box::pin(activity_host(&root)).await;
        let app = &state.tickets;
        let id = state.project_store.create("Owner grant", None).unwrap().id;
        app.project_scan_control(&id, Some(Action::Enable))
            .await
            .unwrap();
        let approved = state.project_store.get(&id).unwrap();
        app.pause_project_activity(&approved).await.unwrap();
        let previous = approved
            .project_manager
            .as_ref()
            .unwrap()
            .session_id
            .to_string();
        let manager = state
            .storage
            .load_session(&previous)
            .await
            .unwrap()
            .unwrap();
        let held = app.project_admission.hold(&manager).unwrap();

        // An owner action has already validated the displayed revision, but
        // an in-progress scan is ahead of it in the publication queue.
        let writer = app.project_scan_lock.lock().await;
        let resume = app.resume_project_activity(&approved);
        tokio::pin!(resume);
        assert!(futures::poll!(&mut resume).is_pending());
        let replacement = state
            .project_store
            .update(&id, approved.revision, |project| {
                project.project_manager = Some(ProjectManagerBinding {
                    session_id: Uuid::new_v4(),
                    created_at: Utc::now(),
                });
                Ok(())
            })
            .unwrap();
        drop(writer);
        assert!(matches!(resume.await, Err(Error::RevisionConflict)));
        // Even at the new revision, the old Manager lifetime is not the
        // binding for which this Host may publish a grant.
        let mut stale_binding = replacement.clone();
        stale_binding.project_manager = approved.project_manager.clone();
        assert!(matches!(
            app.resume_project_activity(&stale_binding).await,
            Err(Error::RevisionConflict)
        ));
        let mut stale_birth = replacement;
        stale_birth.created_at -= Duration::seconds(1);
        assert!(matches!(
            app.resume_project_activity(&stale_birth).await,
            Err(Error::RevisionConflict)
        ));
        assert!(matches!(held.has_changed(), Ok(false)));
        assert_eq!(
            app.project_activity(&id).await.unwrap(),
            ProjectActivity {
                paused: true,
                needs_resume: false,
                scan_enabled: true
            }
        );
        let scan = app.project_scan_control(&id, None).await.unwrap();
        assert_eq!(scan["activity_paused"], true);
        assert_eq!(scan["mode"], "paused");
        state.shutdown().await;
    }

    #[tokio::test]
    async fn a_suspended_manager_with_no_typed_wait_stays_cold_after_restart() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        let state = Box::pin(activity_host(&root)).await;
        let project = state
            .project_store
            .create("Deferred resume", None)
            .unwrap()
            .id;
        state
            .tickets
            .project_scan_control(&project, Some(Action::Enable))
            .await
            .unwrap();
        state
            .tickets
            .project_scan_control(&project, Some(Action::Disable))
            .await
            .unwrap();
        let id = state
            .project_store
            .get(&project)
            .unwrap()
            .project_manager
            .unwrap()
            .session_id
            .to_string();
        state.shutdown().await;
        let mut manager = state.storage.load_session(&id).await.unwrap().unwrap();
        let mut resume = bamboo_agent_core::Message::user("Child result ready");
        resume.metadata = Some(serde_json::json!({
            "hidden_from_ui": true,
            "runtime_kind": "child_completion_resume"
        }));
        manager.add_message(resume);
        manager.set_last_run_status("suspended");
        assert!(!manager.has_runtime_wait());
        state.storage.save_session(&manager).await.unwrap();
        drop(state);

        let state = Box::pin(activity_host(&root)).await;
        assert_eq!(
            state.tickets.project_activity(&project).await.unwrap(),
            ProjectActivity {
                paused: true,
                needs_resume: true,
                scan_enabled: false,
            }
        );
        assert!(!state.tickets.project_admission.manager_allowed(&manager));
        state
            .tickets
            .resume_project_activity(&state.project_store.get(&project).unwrap())
            .await
            .unwrap();
        assert!(state.tickets.project_admission.manager_allowed(&manager));
        state.shutdown().await;
    }

    #[tokio::test]
    async fn a_new_host_never_inherits_the_previous_scan_grant() {
        let (root, app, project) = scheduled_project().await;
        let cold =
            TicketApplication::open(root.path(), app.storage.clone(), app.config.clone()).await;
        let observed = policy::ScanReadiness::default();
        assert!(cold
            .take_scan_project(Utc::now(), &observed)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            app.take_scan_project(Utc::now(), &observed)
                .await
                .unwrap()
                .unwrap()
                .0,
            project
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dispatch_acknowledgement_reloads_the_queue_after_contention() {
        let (root, app, project) = scheduled_project().await;
        let mut writer = ScanFile::open(root.path()).unwrap();
        let entry = writer.saved.projects.get_mut(&project).unwrap();
        let now = Utc::now();
        let report = Report {
            notice: Notice {
                permit: Permit {
                    project_id: project.clone(),
                    work_id: "first".into(),
                    record_revision: 1,
                    epoch: entry.epoch,
                    call_id: Uuid::new_v4(),
                },
                manager_id: "manager".into(),
                manager_created_at: now,
                created_at: now,
            },
            dispatch: Dispatch {
                work_id: "first".into(),
                assignment_id: "assignment".into(),
                worker_session_id: "worker".into(),
            },
            created_at: now,
            retry_at: now,
        };
        entry.reports.push_back(report.clone());
        let ack = app.forget_dispatch_report(&report.notice);
        tokio::pin!(ack);
        assert!(futures::poll!(&mut ack).is_pending());
        assert!(app.project_scan_lock.try_lock().is_ok());

        // Keep the first retry busy, then release the file. The second
        // interval must grow even when the file becomes available.
        tokio::time::advance(SCHEDULED_SCAN_LOCK_POLL).await;
        assert!(futures::poll!(&mut ack).is_pending());
        let mut next = report.clone();
        next.notice.permit.call_id = Uuid::new_v4();
        entry.reports.push_back(next.clone());
        writer.save().unwrap();
        drop(writer);
        tokio::time::advance(SCHEDULED_SCAN_LOCK_POLL).await;
        assert!(futures::poll!(&mut ack).is_pending());
        ack.await.unwrap();
        let file = ScanFile::open(root.path()).unwrap();
        let reports = &file.saved.projects[&project].reports;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].notice.permit, next.notice.permit);
    }

    async fn scheduled_project() -> (tempfile::TempDir, TicketApplication, ProjectId) {
        let root = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            bamboo_storage::SessionStoreV2::new(root.path().join("host"))
                .await
                .unwrap(),
        );
        let app = TicketApplication::open(root.path(), storage, Arc::default()).await;
        let project = ProjectId::parse(Uuid::new_v4().to_string()).unwrap();
        let mut file = ScanFile::open(root.path()).unwrap();
        let entry = file.saved.projects.entry(project.clone()).or_default();
        entry.controls(Action::Enable).unwrap();
        app.project_admission.state.lock().set_scan(&project, entry);
        file.save().unwrap();
        (root, app, project)
    }

    #[tokio::test(start_paused = true)]
    async fn scheduled_writers_wait_without_blocking_controls_and_reload_after_a_pause() {
        let (root, app, project) = scheduled_project().await;
        let mut writer = ScanFile::open(root.path()).unwrap();
        let observed = policy::ScanReadiness::default();
        let scan = app.take_scan_project(Utc::now(), &observed);
        let report = app.deliver_dispatch_report();
        tokio::pin!(scan, report);
        let scan_waiting = futures::poll!(&mut scan).is_pending();
        let report_waiting = futures::poll!(&mut report).is_pending();
        assert!(
            scan_waiting && report_waiting,
            "scan={scan_waiting} report={report_waiting}"
        );
        assert!(app.project_scan_lock.try_lock().is_ok());

        let entry = writer.saved.projects.get_mut(&project).unwrap();
        entry.controls(Action::Pause).unwrap();
        writer.save().unwrap();
        drop(writer);
        assert_eq!(scan.await.unwrap(), None);
        assert!(!report.await.unwrap());
        let file = ScanFile::open(root.path()).unwrap();
        assert!(file.saved.projects[&project].mode == Mode::Paused);
    }

    #[tokio::test(start_paused = true)]
    async fn scheduled_writers_stop_at_the_deadline_and_preserve_due_work() {
        let (root, app, project) = scheduled_project().await;
        let writer = ScanFile::open(root.path()).unwrap();
        let epoch = writer.saved.projects[&project].epoch;
        let now = Utc::now();
        let start = tokio::time::Instant::now();
        let observed = policy::ScanReadiness::default();
        let (scan, report) = tokio::join!(
            app.take_scan_project(now, &observed),
            app.deliver_dispatch_report()
        );
        assert!(matches!(scan, Err(Error::RevisionConflict)));
        assert!(matches!(report, Err(Error::RevisionConflict)));
        assert_eq!(start.elapsed(), SCHEDULED_SCAN_LOCK_WAIT);

        let mut writes = ScheduledWrites::default();
        writes
            .record("scan", scan.map(|claim| claim.is_some()))
            .unwrap();
        assert!(writes.deferred);
        drop(writer);

        // Waiting for a local writer also shares the same bounded budget.
        let local = app.project_scan_lock.lock().await;
        let start = tokio::time::Instant::now();
        let blocked = app.take_scan_project(now, &observed).await;
        drop(local);
        assert!(matches!(blocked, Err(Error::RevisionConflict)));
        assert_eq!(start.elapsed(), SCHEDULED_SCAN_LOCK_WAIT);
        writes
            .record("scan", blocked.map(|claim| claim.is_some()))
            .unwrap();
        assert!(writes.deferred);

        let recovered = app.take_scan_project(now, &observed).await.unwrap();
        assert_eq!(recovered, Some((project, epoch)));
        writes.record("scan", Ok(recovered.is_some())).unwrap();
        assert!(!writes.deferred);
        assert_eq!(app.take_scan_project(now, &observed).await.unwrap(), None);
    }

    #[tokio::test]
    async fn scheduled_scan_checkpoint_survives_a_writer_conflict() {
        let (root, app, project) = scheduled_project().await;
        let epoch = ScanFile::open(root.path()).unwrap().saved.projects[&project].epoch;
        let now = Utc::now();
        assert_eq!(
            app.take_scan_project(now, &policy::ScanReadiness::default())
                .await
                .unwrap(),
            Some((project.clone(), epoch))
        );

        let writer = ScanFile::open(root.path()).unwrap();
        let open = app.open_scheduled_scan_file();
        tokio::pin!(open);
        assert!(futures::poll!(&mut open).is_pending());
        assert!(app.project_scan_lock.try_lock().is_ok());
        drop(writer);

        let (_guard, file) = open.await.unwrap();
        let entry = &file.saved.projects[&project];
        assert_eq!(entry.epoch, epoch);
        assert_eq!(entry.next_at, Some(now + INTERVAL));
    }

    #[test]
    fn host_selection_requires_the_exact_current_decision() {
        let now = Utc::now();
        let permit = Permit {
            project_id: ProjectId::parse(&Uuid::new_v4().to_string()).unwrap(),
            work_id: "ready-work".into(),
            record_revision: 3,
            epoch: Uuid::new_v4(),
            call_id: Uuid::new_v4(),
        };
        let selection = Selection {
            notice: Notice {
                permit: permit.clone(),
                manager_id: "manager".into(),
                manager_created_at: now,
                created_at: now,
            },
            target: ScanTarget {
                workspace: ExecutionWorkspace {
                    repo: "/fixture/checkout".into(),
                    base_commit: "base".into(),
                    branch: "fixture".into(),
                    worktree: "/fixture/checkout".into(),
                    write_roots: vec!["/fixture/checkout".into()],
                    claims: BTreeSet::from(["worktree:/fixture/checkout".into()]),
                },
                section_id: Some("documentation".into()),
                project_revision: 10,
            },
            expires_at: now + START_WINDOW,
        };
        let entry = Entry {
            mode: Mode::Enabled,
            epoch: permit.epoch,
            handoff: Some(Handoff::Selected(selection.clone())),
            ..Entry::default()
        };
        let mut restored: Entry =
            serde_json::from_value(serde_json::to_value(entry).unwrap()).unwrap();
        assert!(restored.allows_start(ScanStart::Host(&selection), now));
        assert!(!restored.allows_start(ScanStart::Notice(&permit), now));
        assert!(!restored.allows_start(ScanStart::Host(&selection), selection.expires_at));

        let mut changed = selection.clone();
        changed.target.section_id = Some("testing".into());
        assert!(!restored.allows_start(ScanStart::Host(&changed), now));
        restored.controls(Action::Pause).unwrap();
        restored.controls(Action::Resume).unwrap();
        assert!(!restored.allows_start(ScanStart::Host(&selection), now));
    }
}
