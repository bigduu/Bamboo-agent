//! The owner's saved choices and reports, separate from session history,
//! one-shot reminders and the agent's durable execution queue.
use super::timing::{Brief, Settings};
use super::{Error, Owner, Source};
use bamboo_engine::auto_dream::extraction_sources_are_secret_safe;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

pub(super) const MAX_WATCHES: usize = 8;
pub(super) const LIFETIME: Duration = Duration::days(7);
pub(super) const MAX_HISTORY: usize = 16;
const MAX_REPORTS: usize = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Proposed,
    Active,
    Paused,
    Completed,
    Failed,
    Expired,
}

impl Status {
    fn ongoing(self) -> bool {
        matches!(self, Self::Active | Self::Paused | Self::Failed)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reason {
    Source,
    Model,
    Budget,
    Quiet,
    Waiting,
    Busy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ReportKind {
    Morning,
    Evening,
    Update,
    Completed,
    Blocked,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Report {
    pub id: Uuid,
    pub watch_id: Option<Uuid>,
    pub kind: ReportKind,
    pub text: String,
    pub created_at: DateTime<Utc>,
    pub read: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Watch {
    pub id: Uuid,
    pub goal: String,
    pub source: Source,
    pub status: Status,
    pub next_check_at: Option<DateTime<Utc>>,
    pub last_check_at: Option<DateTime<Utc>>,
    // Reservations survive interruption. Only completed checks are shown
    // to the owner as observations.
    pub last_attempt_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub reason: Option<Reason>,
    pub failures: u8,
    pub last_observation: Option<String>,
    pub last_notified: Option<String>,
    pub event_ids: Vec<String>,
    // Raw updates belong to this Host lifetime only. Never expose these in a
    // snapshot, tool result or saved file, even while analysis is in flight.
    #[serde(skip)]
    pub signals: Vec<String>,
}

impl Watch {
    fn new(goal: String, source: Source) -> Result<Self, Error> {
        let goal = goal.trim().to_string();
        source.validate()?;
        if goal.is_empty()
            || goal.chars().count() > 500
            || !extraction_sources_are_secret_safe(&[&goal])
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            id: Uuid::new_v4(),
            goal,
            source,
            status: Status::Proposed,
            next_check_at: None,
            last_check_at: None,
            last_attempt_at: None,
            expires_at: None,
            reason: None,
            failures: 0,
            last_observation: None,
            last_notified: None,
            signals: Vec::new(),
            event_ids: Vec::new(),
        })
    }

    fn start(&mut self, now: DateTime<Utc>) {
        if self.expires_at.is_none_or(|end| end <= now) {
            self.expires_at = Some(now + LIFETIME);
        }
        self.status = Status::Active;
        self.failures = 0;
        self.rearm(now);
    }

    fn rearm(&mut self, now: DateTime<Utc>) {
        if self.source == Source::Inbox && self.signals.is_empty() {
            self.next_check_at = None;
            self.reason = Some(Reason::Waiting);
        } else {
            self.next_check_at = Some(now);
            self.reason = None;
        }
    }

    pub fn stop(&mut self, status: Status) {
        self.status = status;
        self.next_check_at = None;
        self.reason = None;
        if matches!(status, Status::Completed | Status::Expired) {
            self.signals.clear();
        }
    }

    pub fn summary(&self) -> Value {
        json!({"id":self.id, "goal":self.goal, "source":self.source, "status":self.status})
    }

    fn view(&self, globally_paused: bool) -> Value {
        let mut output = self.summary();
        output["next_check_at"] = json!(self.next_check_at.filter(|_| !globally_paused));
        output["expires_at"] = json!(self.expires_at);
        output["last_check_at"] = json!(self.last_check_at);
        output["reason"] = json!(self.reason);
        output
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Book {
    pub owner: Owner,
    pub revision: Uuid,
    pub paused: bool,
    pub settings: Option<Settings>,
    pub next_brief: Option<Brief>,
    #[serde(skip)]
    pub brief_retry_at: Option<DateTime<Utc>>,
    pub watches: Vec<Watch>,
    pub reports: Vec<Report>,
    pub attempts: Vec<DateTime<Utc>>,
    pub proposal_keys: Vec<(String, Uuid)>,
}

#[derive(Deserialize)]
pub(crate) struct Edit {
    pub(super) expected_revision: Uuid,
    #[serde(flatten)]
    pub(super) command: Command,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Command {
    Configure {
        settings: Settings,
    },
    Start {
        goal: String,
        source: Source,
        timezone: Option<String>,
        language: Option<String>,
    },
    Pause {
        id: Uuid,
    },
    Resume {
        id: Uuid,
        timezone: Option<String>,
        language: Option<String>,
    },
    Remove {
        id: Uuid,
    },
    PauseAll {},
    ResumeAll {},
    Ack {
        ids: Vec<Uuid>,
    },
    Signal {
        id: Uuid,
        event_id: String,
        text: String,
    },
}

impl Book {
    pub fn empty(owner: Owner) -> Self {
        Self {
            owner,
            revision: Uuid::new_v4(),
            paused: false,
            settings: None,
            next_brief: None,
            brief_retry_at: None,
            watches: vec![],
            reports: vec![],
            attempts: vec![],
            proposal_keys: vec![],
        }
    }

    pub fn running(&self) -> bool {
        !self.paused
            && (self.next_brief.is_some()
                || self.watches.iter().any(|w| w.status == Status::Active))
    }

    /// A failed write cannot be relied on to persist a pause. Disarm the
    /// current Host in memory. Reopening a previous snapshot also disarms it.
    pub fn suspend(&mut self) {
        if self.running() {
            self.paused = true;
            self.revision = Uuid::new_v4();
        }
    }

    // No shutdown callback is required. A hard kill is equivalent to quit.
    pub fn reopen(&mut self, now: DateTime<Utc>) {
        self.expire(now);
        self.paused |= self.running();
        self.next_brief = None;
        self.brief_retry_at = None;
        self.revision = Uuid::new_v4();
        for w in &mut self.watches {
            if w.status == Status::Active {
                w.rearm(now);
            }
        }
    }

    pub fn expire(&mut self, now: DateTime<Utc>) -> bool {
        let mut changed = false;
        for w in &mut self.watches {
            if w.status.ongoing() && w.expires_at.is_some_and(|end| end <= now) {
                w.stop(Status::Expired);
                changed = true;
            }
        }
        if changed {
            self.trim();
        }
        changed
    }

    pub fn trim(&mut self) {
        // Open goals retain their display order. Keep history by when
        // monitoring ended, even if a long-running goal was created first.
        self.watches.sort_by_key(|watch| {
            match watch.status {
                Status::Completed => watch.last_check_at,
                Status::Expired => watch.expires_at,
                _ => None,
            }
            .map(std::cmp::Reverse)
        });
        let mut history = 0;
        self.watches.retain(|w| {
            if w.status.ongoing() || w.status == Status::Proposed {
                return true;
            }
            history += 1;
            history <= MAX_HISTORY
        });
        self.reports.retain(|r| {
            r.watch_id
                .is_none_or(|id| self.watches.iter().any(|w| w.id == id))
        });
        self.reports.truncate(MAX_REPORTS);
    }

    pub fn status(&self) -> Value {
        json!({
            "paused":self.paused,
            "active":self.watches.iter().filter(|w| w.status == Status::Active).count(),
            "proposed":self.watches.iter().filter(|w| w.status == Status::Proposed).count(),
            "unread":self.reports.iter().filter(|r| !r.read).count(),
        })
    }

    pub fn snapshot(&self) -> Value {
        json!({
            "revision":self.revision,
            "paused":self.paused,
            "settings":self.settings,
            "next_brief_at":self.next_brief.filter(|_| !self.paused).map(|b| self.brief_retry_at.unwrap_or(b.at)),
            "watches":self.watches.iter().map(|w| w.view(self.paused)).collect::<Vec<_>>(),
            "reports":self.reports,
        })
    }

    pub fn propose(&mut self, goal: String, source: Source, key: String) -> Result<Value, Error> {
        let watch = Watch::new(goal, source)?;
        if let Some((_, id)) = self.proposal_keys.iter().find(|(k, _)| *k == key) {
            return self
                .watches
                .iter()
                .find(|w| w.id == *id)
                .filter(|w| w.goal == watch.goal && w.source == watch.source)
                .map(Watch::summary)
                .ok_or(Error::Conflict);
        }
        let existing = self.watches.iter().find(|w| {
            w.goal == watch.goal
                && w.source == watch.source
                && (w.status.ongoing() || w.status == Status::Proposed)
        });
        let (id, receipt) = if let Some(existing) = existing {
            (existing.id, existing.summary())
        } else {
            if self
                .watches
                .iter()
                .filter(|w| w.status == Status::Proposed)
                .count()
                >= MAX_WATCHES
            {
                return Err(Error::Invalid);
            }
            let result = (watch.id, watch.summary());
            self.watches.insert(0, watch);
            result
        };
        self.proposal_keys.insert(0, (key, id));
        self.proposal_keys.truncate(256);
        Ok(receipt)
    }

    fn initial_preferences(
        &mut self,
        timezone: Option<String>,
        language: Option<String>,
    ) -> Result<(), Error> {
        if self.settings.is_none() {
            let settings = Settings::local(timezone, language);
            settings.validate()?;
            self.settings = Some(settings);
        }
        Ok(())
    }

    pub fn watch_mut(&mut self, id: Uuid) -> Result<&mut Watch, Error> {
        self.watches
            .iter_mut()
            .find(|w| w.id == id)
            .ok_or(Error::Conflict)
    }

    /// False means the request is an idempotent replay. Leave the revision
    /// and any in-flight decision alone.
    pub fn apply(&mut self, edit: Edit, now: DateTime<Utc>) -> Result<bool, Error> {
        if self.revision != edit.expected_revision || self.expire(now) {
            return Err(Error::Conflict);
        }
        let full = self.watches.iter().filter(|w| w.status.ongoing()).count() >= MAX_WATCHES;
        match edit.command {
            Command::Configure { settings } => {
                settings.validate()?;
                self.settings = Some(settings);
                self.advance_brief(now);
                for watch in &mut self.watches {
                    if watch.status == Status::Active && watch.reason == Some(Reason::Quiet) {
                        watch.rearm(now);
                    }
                }
            }
            Command::Start {
                goal,
                source,
                timezone,
                language,
            } => {
                self.initial_preferences(timezone, language)?;
                let mut watch = Watch::new(goal, source)?;
                if full
                    || self.watches.iter().any(|w| {
                        w.status.ongoing() && w.goal == watch.goal && w.source == watch.source
                    })
                {
                    return Err(Error::Invalid);
                }
                watch.start(now);
                self.watches.insert(0, watch);
            }
            Command::Pause { id } => {
                let watch = self.watch_mut(id)?;
                if watch.status != Status::Active {
                    return Err(Error::Conflict);
                }
                watch.stop(Status::Paused);
            }
            Command::Resume {
                id,
                timezone,
                language,
            } => {
                self.initial_preferences(timezone, language)?;
                let watch = self.watch_mut(id)?;
                if matches!(watch.status, Status::Completed | Status::Active) {
                    return Err(Error::Conflict);
                }
                if full && !watch.status.ongoing() {
                    return Err(Error::Invalid);
                }
                let candidate = (watch.goal.clone(), watch.source.clone());
                if self.watches.iter().any(|w| {
                    w.id != id
                        && w.status.ongoing()
                        && w.goal == candidate.0
                        && w.source == candidate.1
                }) {
                    return Err(Error::Invalid);
                }
                self.watch_mut(id)?.start(now);
            }
            Command::Remove { id } => {
                self.watch_mut(id)?;
                self.watches.retain(|w| w.id != id);
                self.reports.retain(|r| r.watch_id != Some(id));
            }
            Command::PauseAll {} => self.paused = true,
            Command::ResumeAll {} => {
                if !self.paused {
                    return Err(Error::Conflict);
                }
                self.paused = false;
                self.advance_brief(now);
                for watch in &mut self.watches {
                    if watch.status == Status::Active {
                        watch.rearm(now);
                    }
                }
            }
            Command::Ack { ids } => {
                if ids.is_empty() || ids.len() > MAX_REPORTS {
                    return Err(Error::Invalid);
                }
                for report in &mut self.reports {
                    report.read |= ids.contains(&report.id);
                }
            }
            Command::Signal { id, event_id, text } => {
                if self.paused
                    || event_id.trim().is_empty()
                    || event_id.chars().count() > 128
                    || text.trim().is_empty()
                    || text.chars().count() > 2000
                {
                    return Err(Error::Invalid);
                }
                let watch = self.watch_mut(id)?;
                if watch.status != Status::Active || watch.source != Source::Inbox {
                    return Err(Error::Conflict);
                }
                let event = super::digest(event_id.as_bytes());
                if watch.event_ids.contains(&event) {
                    return Ok(false);
                }
                let mut fields = vec![watch.goal.as_str(), text.as_str()];
                fields.extend(watch.signals.iter().map(String::as_str));
                if !extraction_sources_are_secret_safe(&fields) {
                    return Err(Error::Invalid);
                }
                watch.event_ids.insert(0, event);
                watch.event_ids.truncate(128);
                watch.signals.insert(0, text.trim().to_string());
                watch.signals.truncate(4);
                watch.rearm(now);
            }
        }
        Ok(true)
    }
}
