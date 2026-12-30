use super::*;
use bamboo_engine::auto_dream::extraction_sources_are_secret_safe;
use std::collections::BTreeSet;

pub(super) const MAX_PROJECTS: usize = 128;
pub(super) const MAX_REPORTS: usize = 128;
pub(super) const MIN_INTERVAL: Duration = Duration::minutes(5);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Mode {
    #[default]
    Observe,
    Manage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Proposed,
    Active,
    Paused,
    Blocked,
    Review,
    Completed,
    Stopped,
    Expired,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reason {
    Busy,
    Budget,
    Model,
    Source,
    Permission,
    Stale,
    Capacity,
    Cooldown,
    Changes,
    Owner,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Objective {
    pub(crate) objective: String,
    pub(crate) acceptance: String,
    #[serde(default)]
    pub(crate) ticket_ids: Vec<String>,
}

pub(super) fn safe(value: &str, max: usize) -> bool {
    !value.trim().is_empty()
        && value.chars().count() <= max
        && !value
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\t'))
        && extraction_sources_are_secret_safe(&[value])
}

impl Objective {
    pub fn validate(&self) -> Result<(), Error> {
        let mut unique = BTreeSet::new();
        if !safe(&self.objective, 500)
            || !safe(&self.acceptance, 1000)
            || self.ticket_ids.len() > 12
            || self.ticket_ids.iter().any(|id| {
                id.len() > 256
                    || id != id.trim()
                    || !unique.insert(id)
                    || id.chars().any(char::is_control)
                    || !safe(id, 256)
            })
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

pub(super) fn valid_language(language: &str) -> bool {
    !language.is_empty()
        && language.len() <= 35
        && language.split('-').all(|part| {
            !part.is_empty() && part.len() <= 8 && part.bytes().all(|c| c.is_ascii_alphanumeric())
        })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Step {
    pub text: String,
    pub status: StepStatus,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum StepStatus {
    Todo,
    Doing,
    Done,
}

/// Factual counts from the bound Host snapshot, independent of model text.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Counts {
    pub ticket_count: usize,
    pub accepted_count: usize,
    pub worker_count: usize,
    pub pending: bool,
    pub needs_attention: bool,
    pub observed_at: DateTime<Utc>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CheckResult {
    Checking,
    Checked,
    Deferred,
    Blocked,
    Interrupted,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Goal {
    pub id: Uuid,
    #[serde(flatten)]
    pub target: Objective,
    pub mode: Mode,
    pub language: String,
    pub status: Status,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub last_check_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_result: Option<CheckResult>,
    pub next_check_at: Option<DateTime<Utc>>,
    pub steps: Vec<Step>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proposed_plan: Vec<plan::Item>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub planned_tickets: Vec<String>,
    pub evidence: Option<Counts>,
    pub progress: Option<String>,
    pub blocker: Option<String>,
    pub next_reason: Option<String>,
    pub reason: Option<Reason>,
}

impl Goal {
    pub fn proposed(target: Objective, now: DateTime<Utc>) -> Self {
        Self {
            id: Uuid::new_v4(),
            target,
            mode: Mode::Observe,
            language: "en".into(),
            status: Status::Proposed,
            created_at: now,
            expires_at: None,
            last_check_at: None,
            last_check_result: None,
            next_check_at: None,
            steps: vec![],
            proposed_plan: vec![],
            planned_tickets: vec![],
            evidence: None,
            progress: None,
            blocker: None,
            next_reason: None,
            reason: None,
        }
    }

    pub fn terminal(&self) -> bool {
        matches!(self.status, Status::Stopped | Status::Completed)
    }

    pub fn expired(&self, now: DateTime<Utc>) -> bool {
        !self.terminal() && self.expires_at.is_some_and(|t| t <= now)
    }

    pub fn hold(&mut self, status: Status, reason: Option<Reason>) {
        self.status = status;
        self.reason = reason;
        self.next_check_at = None;
        self.next_reason = None;
    }

    pub fn schedule(&mut self, at: DateTime<Utc>, reason: Option<Reason>) {
        self.status = Status::Active;
        self.next_check_at = Some(at);
        self.reason = reason;
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Identity {
    pub scope: String,
    pub manager: String,
    pub conversation: SessionConversationFence,
    pub supervisor: bamboo_domain::SupervisorReference,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Entry {
    pub scope: String,
    pub revision: Uuid,
    pub goal: Goal,
    pub identity: Option<Identity>,
    pub marker: Option<String>,
    pub unchanged_since: DateTime<Utc>,
    pub last_report: Option<String>,
    pub last_attention: Option<String>,
    pub failures: u8,
    // Scoped to this goal and its immutable identity. A persisted preference
    // is never itself a live lease or a grant to start work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_until: Option<DateTime<Utc>>,
    // Invalidate old owner dialogs without invalidating a manual check
    // already in flight. The Host instance fences dialogs across restarts.
    #[serde(skip)]
    pub policy_revision: Uuid,
    #[serde(skip)]
    pub monitor_only: bool,
    #[serde(skip)]
    pub lease: Option<CancellationToken>,
}

impl Entry {
    pub fn new(project: &ProjectManifest, target: Objective, now: DateTime<Utc>) -> Self {
        Self {
            revision: Uuid::new_v4(),
            scope: scope(project),
            goal: Goal::proposed(target, now),
            identity: None,
            marker: None,
            unchanged_since: now,
            last_report: None,
            last_attention: None,
            failures: 0,
            resume_until: None,
            policy_revision: Uuid::nil(),
            monitor_only: false,
            lease: None,
        }
    }

    pub fn running(&self) -> bool {
        self.goal.status == Status::Active
            && self.lease.as_ref().is_some_and(|v| !v.is_cancelled())
            && (!self.monitor_only || self.can_recover(Utc::now()))
    }

    pub fn revoke(&mut self) {
        self.monitor_only = false;
        self.interrupt_check();
        if let Some(old) = self.lease.take() {
            old.cancel();
        }
    }

    pub fn arm(&mut self, identity: Identity, shutdown: &CancellationToken, now: DateTime<Utc>) {
        self.revoke();
        self.resume_until = None;
        self.lease = Some(shutdown.child_token());
        self.identity = Some(identity);
        self.failures = 0;
        self.unchanged_since = now;
        self.goal.blocker = None;
        if self.goal.expires_at.is_none_or(|t| t <= now) {
            self.goal.expires_at = Some(now + Duration::days(30));
        }
        if !self.goal.proposed_plan.is_empty() {
            self.goal.hold(Status::Active, Some(Reason::Owner));
            return;
        }
        self.schedule_check(now);
    }

    // Neither approving a plan nor resuming bypasses a model reservation.
    pub fn schedule_check(&mut self, now: DateTime<Utc>) {
        let at = self
            .goal
            .last_check_at
            .map_or(now, |t| now.max(t + MIN_INTERVAL));
        self.goal
            .schedule(at, (at > now).then_some(Reason::Cooldown));
    }

    pub fn snapshot(&self, now: DateTime<Utc>) -> Goal {
        let mut goal = self.goal.clone();
        if (!self.running() || goal.expired(now))
            && matches!(goal.last_check_result, Some(CheckResult::Checking))
        {
            goal.last_check_result = Some(CheckResult::Interrupted);
        }
        if goal.expired(now) {
            goal.hold(Status::Expired, None);
        } else if goal.status == Status::Active && !self.running() {
            goal.next_check_at = None;
        }
        goal
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Progress,
    Blocked,
    Review,
    Completed,
    Dispatched,
    Stopped,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Author {
    Host,
    Manager,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Report {
    pub id: Uuid,
    pub origin: Author,
    pub evidence: Option<Counts>,
    pub project_id: ProjectId,
    pub goal_id: Uuid,
    pub kind: Kind,
    pub text: String,
    pub created_at: DateTime<Utc>,
    pub read: bool,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct Portfolio {
    pub projects: BTreeMap<ProjectId, Entry>,
    pub reports: Vec<(String, Report)>,
    pub attempts: Vec<(ProjectId, DateTime<Utc>)>,
    pub proposals: Vec<(String, String, Uuid)>,
}

impl Portfolio {
    pub fn report(
        &mut self,
        project: &ProjectId,
        kind: Kind,
        origin: Author,
        text: String,
        now: DateTime<Utc>,
    ) {
        let Some(entry) = self.projects.get_mut(project) else {
            return;
        };
        let key = digest((kind, &entry.marker));
        if kind == Kind::Progress && entry.last_report.as_ref() == Some(&key) {
            return;
        }
        entry.last_report = Some(key);
        let report = Report {
            id: Uuid::new_v4(),
            project_id: project.clone(),
            goal_id: entry.goal.id,
            kind,
            origin,
            evidence: entry.goal.evidence.clone(),
            text,
            created_at: now,
            read: false,
        };
        self.reports.insert(0, (entry.scope.clone(), report));
        let mut count = 0;
        self.reports.retain(|(_, report)| {
            if &report.project_id != project {
                return true;
            }
            count += 1;
            count <= 32
        });
        self.reports.truncate(MAX_REPORTS);
    }

    pub fn ack(&mut self, ids: &[Uuid], visible: &[&Report]) -> Result<(), Error> {
        if ids.is_empty()
            || ids.len() > MAX_REPORTS
            || ids.iter().any(|id| !visible.iter().any(|r| r.id == *id))
        {
            return Err(Error::Invalid);
        }
        for (_, report) in &mut self.reports {
            if ids.contains(&report.id) {
                report.read = true;
            }
        }
        Ok(())
    }

    pub fn entry(&self, project: &ProjectManifest) -> Option<&Entry> {
        self.projects
            .get(&project.id)
            .filter(|e| e.scope == scope(project))
    }

    pub fn activity(
        &self,
        project: &ProjectManifest,
        mut base: ProjectActivity,
        now: DateTime<Utc>,
    ) -> ProjectActivity {
        if !base.paused
            && self.entry(project).is_some_and(|e| {
                e.goal.status == Status::Active && !e.running() && !e.goal.expired(now)
            })
        {
            base.paused = true;
            base.needs_resume = true;
        }
        base
    }
}
