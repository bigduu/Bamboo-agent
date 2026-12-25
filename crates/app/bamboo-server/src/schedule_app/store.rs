use std::cmp::Reverse;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Duration, NaiveTime, Offset, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::fs;
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use super::log_monitor::LogMonitor;
use super::trigger_engine::{
    default_trigger_engine, interval_duration, next_edited_cron_occurrence, TriggerEngine,
};
use bamboo_domain::{
    MisFirePolicy, OverlapPolicy, ProjectId, ScheduleRunConfig, ScheduleRunRecord,
    ScheduleRunStatus, ScheduleSpec, ScheduleState, ScheduleTrigger, ScheduleWindow,
};

fn other_io_error(message: impl Into<String>) -> io::Error {
    io::Error::other(message.into())
}

async fn atomic_write_json(path: &Path, bytes: Vec<u8>) -> io::Result<()> {
    let tmp = path.with_extension(format!("json.tmp.{}", Uuid::new_v4()));

    // Write + fsync to ensure data is on disk before rename.
    {
        let mut file = fs::File::create(&tmp).await?;
        tokio::io::AsyncWriteExt::write_all(&mut file, &bytes).await?;
        file.sync_all().await?;
    }

    fs::rename(&tmp, path).await?;

    // fsync parent directory to persist the rename metadata.
    if let Some(parent) = path.parent() {
        if let Ok(dir) = fs::File::open(parent).await {
            let _ = dir.sync_all().await;
        }
    }

    Ok(())
}

/// Remove leftover `.tmp.*` files from a previous interrupted atomic write.
async fn cleanup_stale_tmp_files(dir: &Path, prefix: &str) {
    let mut entries = match fs::read_dir(dir).await {
        Ok(e) => e,
        Err(_) => return,
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        if let Some(name) = entry.file_name().to_str() {
            if name.starts_with(prefix) {
                tracing::info!("Removing stale temp file: {}", entry.path().display());
                let _ = fs::remove_file(entry.path()).await;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ScheduleEntry {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub trigger: ScheduleTrigger,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub misfire_policy: MisFirePolicy,
    #[serde(default)]
    pub overlap_policy: OverlapPolicy,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub state: ScheduleState,
    #[serde(default)]
    pub run_config: ScheduleRunConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) log_monitor: Option<LogMonitor>,
}

#[derive(Debug, Clone, Deserialize)]
struct ScheduleEntryCompat {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub interval_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<ScheduleTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub misfire_policy: MisFirePolicy,
    #[serde(default)]
    pub overlap_policy: OverlapPolicy,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub state: Option<ScheduleState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub queued_run_count: u32,
    #[serde(default)]
    pub running_run_count: u32,
    #[serde(default)]
    pub run_config: ScheduleRunConfig,
    #[serde(default)]
    log_monitor: Option<LogMonitor>,
}

impl ScheduleEntry {
    fn from_compat(raw: ScheduleEntryCompat) -> Result<Self, String> {
        let trigger = match raw.trigger.clone() {
            Some(ScheduleTrigger::Interval {
                every_seconds,
                anchor_at,
            }) => {
                let every_seconds = raw.interval_seconds.unwrap_or(every_seconds);
                ScheduleTrigger::Interval {
                    every_seconds,
                    anchor_at: anchor_at
                        .or_else(|| derive_legacy_anchor_at(&raw, every_seconds))
                        .or(Some(raw.created_at)),
                }
            }
            Some(other) => other,
            None => {
                let every_seconds = raw.interval_seconds.ok_or_else(|| {
                    format!("schedule entry {} missing trigger definition", raw.id)
                })?;
                ScheduleTrigger::legacy_interval(
                    every_seconds,
                    derive_legacy_anchor_at(&raw, every_seconds).or(Some(raw.created_at)),
                )
            }
        };

        let mut state = raw.state.unwrap_or_else(|| ScheduleState {
            next_fire_at: raw.next_run_at,
            last_scheduled_at: raw.last_run_at,
            queued_run_count: raw.queued_run_count,
            running_run_count: raw.running_run_count,
            ..Default::default()
        });
        if state.next_fire_at.is_none() {
            state.next_fire_at = raw.next_run_at;
        }
        if state.last_scheduled_at.is_none() {
            state.last_scheduled_at = raw.last_run_at;
        }

        Ok(Self {
            id: raw.id,
            name: raw.name,
            enabled: raw.enabled,
            trigger,
            timezone: raw.timezone,
            start_at: raw.start_at,
            end_at: raw.end_at,
            misfire_policy: raw.misfire_policy,
            overlap_policy: raw.overlap_policy,
            created_at: raw.created_at,
            updated_at: raw.updated_at,
            state,
            run_config: raw.run_config,
            log_monitor: raw.log_monitor,
        })
    }

    fn shares_chat(&self) -> bool {
        self.log_monitor.is_none()
            && !matches!(self.trigger, ScheduleTrigger::Once { .. })
            && self.run_config.workflow_target.is_none()
            && !self.run_config.isolated_context
            && self
                .run_config
                .task_message
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
    }

    fn dispatch_enabled(&self) -> bool {
        self.log_monitor
            .as_ref()
            .map_or(self.enabled, |monitor| monitor.active)
    }

    pub fn derived_anchor_at(&self) -> Option<DateTime<Utc>> {
        let every_seconds = interval_seconds_from_trigger(&self.trigger)?;
        if let ScheduleTrigger::Interval {
            anchor_at: Some(anchor_at),
            ..
        } = &self.trigger
        {
            return Some(*anchor_at);
        }
        self.state
            .last_scheduled_at
            .or_else(|| {
                self.state
                    .next_fire_at
                    .and_then(|next| next.checked_sub_signed(interval_duration(every_seconds)?))
            })
            .or(Some(self.created_at))
    }

    pub fn to_schedule_spec(&self) -> ScheduleSpec {
        ScheduleSpec {
            id: self.id.clone(),
            name: self.name.clone(),
            enabled: self.enabled,
            trigger: self.trigger.clone(),
            timezone: self.timezone.clone(),
            start_at: self.start_at,
            end_at: self.end_at,
            misfire_policy: self.misfire_policy,
            overlap_policy: self.overlap_policy,
            run_config: self.run_config.clone(),
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }

    pub fn to_schedule_state(&self) -> ScheduleState {
        self.state.clone()
    }
}

impl<'de> Deserialize<'de> for ScheduleEntry {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = ScheduleEntryCompat::deserialize(deserializer)?;
        ScheduleEntry::from_compat(raw).map_err(serde::de::Error::custom)
    }
}

fn derive_legacy_anchor_at(raw: &ScheduleEntryCompat, every_seconds: u64) -> Option<DateTime<Utc>> {
    if let Some(ScheduleTrigger::Interval {
        anchor_at: Some(anchor_at),
        ..
    }) = raw.trigger.as_ref()
    {
        return Some(*anchor_at);
    }

    raw.state
        .as_ref()
        .and_then(|state| state.last_scheduled_at)
        .or(raw.last_run_at)
        .or_else(|| {
            raw.state
                .as_ref()
                .and_then(|state| state.next_fire_at)
                .or(raw.next_run_at)
                .and_then(|next| next.checked_sub_signed(interval_duration(every_seconds)?))
        })
}

fn interval_seconds_from_trigger(trigger: &ScheduleTrigger) -> Option<u64> {
    match trigger {
        ScheduleTrigger::Interval { every_seconds, .. } => Some(*every_seconds),
        _ => None,
    }
}

/// Kept outside the bounded run history. Only a shared run may advance this
/// pointer. In particular, never infer an owner from a title or legacy run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct SharedChat {
    pub session_id: String,
    pub created_at: DateTime<Utc>,
    pub run_id: String,
}

pub(super) enum ChatTarget {
    Fresh,
    Shared(Option<SharedChat>),
    Busy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SchedulesIndex {
    version: u32,
    updated_at: DateTime<Utc>,
    schedules: HashMap<String, ScheduleEntry>,
    #[serde(default)]
    run_records: HashMap<String, ScheduleRunRecord>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    shared_chats: HashMap<String, SharedChat>,
}

impl SchedulesIndex {
    fn empty() -> Self {
        Self {
            version: 4,
            updated_at: Utc::now(),
            schedules: HashMap::new(),
            run_records: HashMap::new(),
            shared_chats: HashMap::new(),
        }
    }
}

/// Per-schedule cap on retained *terminal* run records. In-flight runs
/// (Queued/Running) are always kept; only completed history is bounded. Chosen
/// so a 60s schedule retains ~3.3h of history while keeping the persisted
/// `schedules.json` (and every rewrite of it) bounded rather than O(total
/// history) — see issue #233.
const MAX_TERMINAL_RUN_RECORDS_PER_SCHEDULE: usize = 200;

/// Drop the oldest terminal run records once a schedule exceeds
/// [`MAX_TERMINAL_RUN_RECORDS_PER_SCHEDULE`], keeping the most recent by
/// completion time. Non-terminal runs are never pruned. O(n) in the current
/// record count; called only at run-insert points, where the count is already
/// bounded by this same cap.
fn prune_run_records(run_records: &mut HashMap<String, ScheduleRunRecord>) {
    // Collect the run_ids to evict without holding a borrow across the removal.
    let mut evict: Vec<String> = Vec::new();
    {
        let mut terminal_by_schedule: HashMap<&str, Vec<&ScheduleRunRecord>> = HashMap::new();
        for record in run_records.values() {
            if record.status.is_terminal() {
                terminal_by_schedule
                    .entry(record.schedule_id.as_str())
                    .or_default()
                    .push(record);
            }
        }
        for records in terminal_by_schedule.values_mut() {
            if records.len() <= MAX_TERMINAL_RUN_RECORDS_PER_SCHEDULE {
                continue;
            }
            // Newest first by completion time (falling back to the scheduled
            // time for records without a completed_at).
            records.sort_by_key(|r| std::cmp::Reverse(r.completed_at.unwrap_or(r.scheduled_for)));
            for stale in records.iter().skip(MAX_TERMINAL_RUN_RECORDS_PER_SCHEDULE) {
                evict.push(stale.run_id.clone());
            }
        }
    }
    for run_id in evict {
        run_records.remove(&run_id);
    }
}

#[derive(Debug, Clone, Default)]
pub struct ScheduleDefinitionChanges {
    pub trigger: Option<ScheduleTrigger>,
    pub timezone: Option<String>,
    pub start_at: Option<DateTime<Utc>>,
    pub end_at: Option<DateTime<Utc>>,
    pub misfire_policy: Option<MisFirePolicy>,
    pub overlap_policy: Option<OverlapPolicy>,
}

impl ScheduleDefinitionChanges {
    fn is_empty(&self) -> bool {
        self.trigger.is_none()
            && self.timezone.is_none()
            && self.start_at.is_none()
            && self.end_at.is_none()
            && self.misfire_policy.is_none()
            && self.overlap_policy.is_none()
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SchedulePatchRejection {
    #[error("schedule has no next run within configured window")]
    NoFutureOccurrence,
    #[error("one-time occurrence is no longer pending")]
    OnceNotPending,
    #[error("start_at must be earlier than end_at")]
    InvalidWindow,
    #[error("interval must be a positive, representable number of seconds")]
    InvalidInterval,
    #[error("schedule cron expression is invalid")]
    InvalidCronExpression,
    #[error("schedule time must be a valid hour, minute and second")]
    InvalidClockTime,
    #[error("schedule no longer uses the requested trigger")]
    TriggerChanged,
    #[error("task message is required")]
    InvalidPrompt,
    #[error("schedule no longer has an editable task prompt")]
    PromptChanged,
}

#[derive(Clone, Copy)]
pub(crate) enum ScheduleClockKind {
    Daily,
    Weekly,
    Monthly,
}

fn normalize_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn definition_window(definition: &ScheduleDefinitionChanges) -> ScheduleWindow {
    ScheduleWindow {
        start_at: definition.start_at,
        end_at: definition.end_at,
    }
}

pub(crate) struct InitialScheduleTiming {
    trigger: ScheduleTrigger,
    timezone: Option<String>,
    pub(crate) next_fire_at: Option<DateTime<Utc>>,
}

impl InitialScheduleTiming {
    pub(crate) fn effective_timezone(&self) -> &str {
        trigger_timezone(&self.trigger, self.timezone.as_deref()).unwrap_or("UTC")
    }
}

pub(crate) fn resolve_initial_schedule_timing(
    trigger: ScheduleTrigger,
    timezone: Option<String>,
    window: &ScheduleWindow,
    now: DateTime<Utc>,
) -> io::Result<InitialScheduleTiming> {
    let trigger = normalize_trigger_for_storage(trigger, now);
    let timezone = normalize_optional_string(timezone);
    let next_fire_at = compute_definition_next_run_at(&trigger, timezone.as_deref(), window, now)?;
    Ok(InitialScheduleTiming {
        trigger,
        timezone,
        next_fire_at,
    })
}

fn trigger_timezone<'a>(trigger: &ScheduleTrigger, timezone: Option<&'a str>) -> Option<&'a str> {
    match trigger {
        // Interval and Once are defined on absolute UTC instants; the engine
        // rejects a timezone for them, so never pass one through.
        ScheduleTrigger::Interval { .. } | ScheduleTrigger::Once { .. } => None,
        _ => timezone,
    }
}

fn compute_definition_next_run_at(
    trigger: &ScheduleTrigger,
    timezone: Option<&str>,
    window: &ScheduleWindow,
    now: DateTime<Utc>,
) -> io::Result<Option<DateTime<Utc>>> {
    let engine = default_trigger_engine();
    engine
        .next_after(trigger, trigger_timezone(trigger, timezone), now, window)
        .map_err(|error| other_io_error(format!("failed to compute initial next run: {error}")))
}

fn compute_patch_next_run_at(
    candidate: &ScheduleEntry,
    existing: &ScheduleEntry,
    updates_window: bool,
    now: DateTime<Utc>,
) -> io::Result<DateTime<Utc>> {
    let window = ScheduleWindow {
        start_at: candidate.start_at,
        end_at: candidate.end_at,
    };
    if window
        .start_at
        .zip(window.end_at)
        .is_some_and(|(start, end)| start > end || (updates_window && start == end))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            SchedulePatchRejection::InvalidWindow,
        ));
    }

    let consumed_once = matches!(existing.trigger, ScheduleTrigger::Once { .. })
        && existing.state.next_fire_at.is_none()
        && existing.trigger == candidate.trigger;
    let next = if consumed_once {
        None
    } else {
        compute_definition_next_run_at(
            &candidate.trigger,
            candidate.timezone.as_deref(),
            &window,
            now,
        )?
    };
    next.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            SchedulePatchRejection::NoFutureOccurrence,
        )
    })
}

pub(super) fn normalize_trigger_for_storage(
    trigger: ScheduleTrigger,
    anchor_at: DateTime<Utc>,
) -> ScheduleTrigger {
    match trigger {
        ScheduleTrigger::Interval {
            every_seconds,
            anchor_at: existing_anchor,
        } => ScheduleTrigger::Interval {
            every_seconds,
            anchor_at: existing_anchor.or(Some(anchor_at)),
        },
        other => other,
    }
}

fn normalize_loaded_index(mut index: SchedulesIndex) -> (SchedulesIndex, bool) {
    let has_canonical_exhaustion_state = index.version >= 4;
    let mut changed = false;
    if !has_canonical_exhaustion_state {
        index.version = 4;
        changed = true;
    }
    for entry in index.schedules.values_mut() {
        changed |= normalize_loaded_schedule_entry(entry, has_canonical_exhaustion_state);
        if entry.log_monitor.is_some()
            && (entry.state.queued_run_count != 0 || entry.state.running_run_count != 0)
        {
            entry.state.queued_run_count = 0;
            entry.state.running_run_count = 0;
            changed = true;
        }
    }
    for record in index.run_records.values_mut() {
        if !record.status.is_terminal()
            && index
                .schedules
                .get(&record.schedule_id)
                .is_some_and(|entry| entry.log_monitor.is_some())
        {
            record.status = ScheduleRunStatus::Cancelled;
            record.completed_at = Some(Utc::now());
            record.outcome_reason = Some("Log monitor Host restarted during this check".into());
            changed = true;
        }
    }
    if changed {
        index.updated_at = Utc::now();
    }
    (index, changed)
}

fn normalize_loaded_schedule_entry(
    entry: &mut ScheduleEntry,
    has_canonical_exhaustion_state: bool,
) -> bool {
    let mut changed = false;

    let normalized_timezone = normalize_optional_string(entry.timezone.clone());
    if entry.timezone != normalized_timezone {
        entry.timezone = normalized_timezone;
        changed = true;
    }

    let derived_anchor_at = entry.derived_anchor_at();
    if let ScheduleTrigger::Interval {
        every_seconds,
        anchor_at,
    } = &mut entry.trigger
    {
        if anchor_at.is_none() {
            if let Some(derived_anchor_at) = derived_anchor_at {
                *anchor_at = Some(derived_anchor_at);
                changed = true;
            }
        }
        if *every_seconds == 0 {
            *every_seconds = 1;
            changed = true;
        }
    }

    // Once stores consumption as a missing next fire. Current ordinary
    // schedules also store exhaustion after their last claimed or missed fire.
    let terminal_next_fire = matches!(entry.trigger, ScheduleTrigger::Once { .. })
        || (has_canonical_exhaustion_state
            && entry.log_monitor.is_none()
            && !entry.enabled
            && (entry.state.last_scheduled_at.is_some()
                || entry.run_config.terminal_marker.is_some()));
    if entry.state.next_fire_at.is_none() && !terminal_next_fire {
        entry.state.next_fire_at = Some(entry.created_at);
        changed = true;
    }

    changed
}

fn current_due_at(entry: &ScheduleEntry) -> Option<DateTime<Utc>> {
    let mut due_at = entry.state.next_fire_at?;
    if let Some(start_at) = entry.start_at {
        if due_at < start_at {
            due_at = start_at;
        }
    }
    if let Some(end_at) = entry.end_at {
        if due_at > end_at {
            return None;
        }
    }
    Some(due_at)
}

fn overlap_blocks_dispatch(entry: &ScheduleEntry) -> bool {
    match entry.overlap_policy {
        OverlapPolicy::Allow => false,
        OverlapPolicy::Skip => entry.state.running_run_count > 0,
        OverlapPolicy::QueueOne => entry.state.queued_run_count > 0,
    }
}

fn apply_overlap_dispatch_limit(entry: &ScheduleEntry, dispatch_count: u32) -> u32 {
    match entry.overlap_policy {
        OverlapPolicy::Allow | OverlapPolicy::Skip => dispatch_count,
        OverlapPolicy::QueueOne => dispatch_count.min(1),
    }
}

fn compute_misfire_dispatch_count(entry: &ScheduleEntry, now: DateTime<Utc>) -> u32 {
    let Some(next_fire_at) = entry.state.next_fire_at else {
        return 0;
    };
    let lateness_seconds = now.signed_duration_since(next_fire_at).num_seconds().max(0) as u64;
    let interval_seconds = interval_seconds_from_trigger(&entry.trigger).unwrap_or(0);

    match entry.misfire_policy {
        MisFirePolicy::RunOnce => 1,
        MisFirePolicy::Skip => 0,
        MisFirePolicy::CatchUpAll => lateness_seconds
            .checked_div(interval_seconds)
            .map(|q| q.saturating_add(1) as u32)
            .unwrap_or(1),
        MisFirePolicy::CatchUpWindow {
            max_catch_up_runs,
            max_lateness_seconds,
        } => {
            if lateness_seconds > max_lateness_seconds {
                0
            } else {
                lateness_seconds
                    .checked_div(interval_seconds)
                    .map(|q| (q.saturating_add(1) as u32).min(max_catch_up_runs.max(1)))
                    .unwrap_or(1)
            }
        }
    }
}

fn runtime_trigger(entry: &ScheduleEntry) -> ScheduleTrigger {
    match &entry.trigger {
        ScheduleTrigger::Interval { every_seconds, .. } => {
            ScheduleTrigger::legacy_interval(*every_seconds, None)
        }
        other => other.clone(),
    }
}

fn runtime_timezone<'a>(entry: &'a ScheduleEntry, trigger: &ScheduleTrigger) -> Option<&'a str> {
    match trigger {
        // Interval and Once are defined on absolute UTC instants; the engine
        // rejects a timezone for them, so never pass one through.
        ScheduleTrigger::Interval { .. } | ScheduleTrigger::Once { .. } => None,
        _ => entry.timezone.as_deref(),
    }
}

fn compute_next_run_at_with_engine(
    entry: &ScheduleEntry,
    now: DateTime<Utc>,
    engine: &dyn TriggerEngine,
) -> io::Result<Option<DateTime<Utc>>> {
    let trigger = runtime_trigger(entry);
    let window = ScheduleWindow {
        start_at: entry.start_at,
        end_at: entry.end_at,
    };
    engine
        .next_after(&trigger, runtime_timezone(entry, &trigger), now, &window)
        .map_err(|error| {
            other_io_error(format!(
                "failed to compute next fire for schedule {}: {}",
                entry.id, error
            ))
        })
}

fn record_missed_occurrence(entry: &mut ScheduleEntry) {
    entry.state.total_missed_count = entry.state.total_missed_count.saturating_add(1);
}

fn non_negative_duration_ms(from: DateTime<Utc>, to: DateTime<Utc>) -> u64 {
    to.signed_duration_since(from).num_milliseconds().max(0) as u64
}

fn make_queued_run_record(
    entry: &ScheduleEntry,
    scheduled_for: DateTime<Utc>,
    claimed_at: DateTime<Utc>,
    was_catch_up: bool,
) -> ScheduleRunRecord {
    ScheduleRunRecord {
        run_id: Uuid::new_v4().to_string(),
        schedule_id: entry.id.clone(),
        terminal_marker: entry.run_config.terminal_marker.clone(),
        scheduled_for,
        claimed_at,
        started_at: None,
        completed_at: None,
        status: ScheduleRunStatus::Queued,
        outcome_reason: None,
        session_id: None,
        session_created_at: None,
        task_message_id: None,
        workflow_run_id: None,
        dispatch_lag_ms: None,
        execution_duration_ms: None,
        was_catch_up,
    }
}

fn make_fallback_run_record(
    run_id: &str,
    schedule_id: &str,
    now: DateTime<Utc>,
    status: ScheduleRunStatus,
) -> ScheduleRunRecord {
    ScheduleRunRecord {
        run_id: run_id.to_string(),
        schedule_id: schedule_id.to_string(),
        scheduled_for: now,
        claimed_at: now,
        started_at: matches!(status, ScheduleRunStatus::Running).then_some(now),
        completed_at: matches!(
            status,
            ScheduleRunStatus::Success
                | ScheduleRunStatus::Failed
                | ScheduleRunStatus::Skipped
                | ScheduleRunStatus::Missed
                | ScheduleRunStatus::Cancelled
        )
        .then_some(now),
        status,
        terminal_marker: None,
        outcome_reason: None,
        session_id: None,
        session_created_at: None,
        task_message_id: None,
        workflow_run_id: None,
        dispatch_lag_ms: None,
        execution_duration_ms: None,
        was_catch_up: false,
    }
}

fn scheduled_for_dispatch(
    entry: &ScheduleEntry,
    due_at: DateTime<Utc>,
    dispatch_index: u32,
) -> DateTime<Utc> {
    match interval_seconds_from_trigger(&entry.trigger) {
        Some(interval_seconds) if dispatch_index > 0 => {
            due_at + Duration::seconds(interval_seconds as i64 * dispatch_index as i64)
        }
        _ => due_at,
    }
}

fn update_run_record_started(
    record: &mut ScheduleRunRecord,
    started_at: DateTime<Utc>,
    session_id: Option<&str>,
) {
    record.status = ScheduleRunStatus::Running;
    record.started_at = Some(started_at);
    record.dispatch_lag_ms = Some(non_negative_duration_ms(record.scheduled_for, started_at));
    if let Some(session_id) = session_id {
        record.session_id = Some(session_id.to_string());
    }
}

fn update_run_record_terminal(
    record: &mut ScheduleRunRecord,
    status: ScheduleRunStatus,
    completed_at: DateTime<Utc>,
    outcome_reason: Option<String>,
    session_id: Option<&str>,
) {
    record.status = status;
    record.terminal_marker = None;
    record.completed_at = Some(completed_at);
    if record.dispatch_lag_ms.is_none() {
        record.dispatch_lag_ms = Some(non_negative_duration_ms(record.scheduled_for, completed_at));
    }
    if let Some(started_at) = record.started_at {
        record.execution_duration_ms = Some(non_negative_duration_ms(started_at, completed_at));
    }
    if let Some(outcome_reason) = normalize_optional_string(outcome_reason) {
        record.outcome_reason = Some(outcome_reason);
    }
    if let Some(session_id) = session_id {
        record.session_id = Some(session_id.to_string());
    }
}

pub(super) const TERMINAL_MARKER_MATCHED: &str = "terminal_marker_matched";

impl SchedulesIndex {
    fn replace_definition(&mut self, existing: &ScheduleEntry, candidate: &ScheduleEntry) {
        if !candidate.shares_chat()
            || existing.run_config.project_id != candidate.run_config.project_id
            || existing.run_config.workspace_path != candidate.run_config.workspace_path
        {
            self.shared_chats.remove(&candidate.id);
        }
        // Never let a result from the previous definition stop newly configured work.
        if existing.run_config.terminal_marker.is_some()
            && (!candidate.enabled
                || existing.run_config != candidate.run_config
                || existing.trigger != candidate.trigger
                || existing.start_at != candidate.start_at
                || existing.end_at != candidate.end_at
                || existing.timezone != candidate.timezone
                || existing.misfire_policy != candidate.misfire_policy
                || existing.overlap_policy != candidate.overlap_policy)
        {
            for record in self
                .run_records
                .values_mut()
                .filter(|r| r.schedule_id == candidate.id)
            {
                record.terminal_marker = None;
            }
        }
        self.schedules
            .insert(candidate.id.clone(), candidate.clone());
    }

    fn finish_chat(
        &mut self,
        schedule_id: &str,
        run_id: &str,
        status: ScheduleRunStatus,
        mut reason: Option<String>,
        marker_matched: bool,
    ) -> io::Result<bool> {
        let now = Utc::now();
        let stopped = marker_matched
            && status == ScheduleRunStatus::Success
            && self.stop_on_marker(schedule_id, run_id, now);
        if stopped {
            reason = Some(TERMINAL_MARKER_MATCHED.into());
        }
        if let Some(entry) = self.schedules.get_mut(schedule_id) {
            apply_terminal_run_status(entry, status, now)?;
            entry.updated_at = now;
        }
        let record = self
            .run_records
            .entry(run_id.to_string())
            .or_insert_with(|| make_fallback_run_record(run_id, schedule_id, now, status));
        update_run_record_terminal(record, status, now, reason, None);
        Ok(stopped)
    }

    fn stop_on_marker(&mut self, schedule_id: &str, run_id: &str, now: DateTime<Utc>) -> bool {
        let Some(marker) = self
            .run_records
            .get(run_id)
            .filter(|r| r.schedule_id == schedule_id && r.status == ScheduleRunStatus::Running)
            .and_then(|r| r.terminal_marker.as_ref())
        else {
            return false;
        };
        let Some(entry) = self.schedules.get_mut(schedule_id) else {
            return false;
        };
        // The final catch-up batch can already have exhausted its time window.
        // Manual disable and definition edits clear the captured markers instead.
        if entry.run_config.validate_terminal_marker().is_err()
            || entry.run_config.terminal_marker.as_ref() != Some(marker)
            || matches!(entry.trigger, ScheduleTrigger::Once { .. })
            || entry.log_monitor.is_some()
        {
            return false;
        }
        entry.enabled = false;
        entry.state.next_fire_at = None;
        for run in self
            .run_records
            .values_mut()
            .filter(|r| r.schedule_id == schedule_id)
        {
            run.terminal_marker = None;
            if run.status == ScheduleRunStatus::Queued {
                update_run_record_terminal(
                    run,
                    ScheduleRunStatus::Skipped,
                    now,
                    Some("schedule_completed".into()),
                    None,
                );
            }
        }
        entry.state.queued_run_count = 0;
        true
    }
}

fn apply_terminal_run_status(
    entry: &mut ScheduleEntry,
    status: ScheduleRunStatus,
    finished_at: DateTime<Utc>,
) -> io::Result<()> {
    entry.state.running_run_count = entry.state.running_run_count.saturating_sub(1);
    entry.state.last_finished_at = Some(finished_at);

    match status {
        ScheduleRunStatus::Success => {
            entry.state.last_success_at = Some(finished_at);
            entry.state.total_run_count = entry.state.total_run_count.saturating_add(1);
            entry.state.total_success_count = entry.state.total_success_count.saturating_add(1);
            entry.state.consecutive_failures = 0;
            Ok(())
        }
        ScheduleRunStatus::Failed | ScheduleRunStatus::Cancelled => {
            entry.state.last_failure_at = Some(finished_at);
            entry.state.total_run_count = entry.state.total_run_count.saturating_add(1);
            entry.state.total_failure_count = entry.state.total_failure_count.saturating_add(1);
            entry.state.consecutive_failures = entry.state.consecutive_failures.saturating_add(1);
            Ok(())
        }
        ScheduleRunStatus::Skipped => Ok(()),
        ScheduleRunStatus::Missed | ScheduleRunStatus::Queued | ScheduleRunStatus::Running => {
            Err(other_io_error(format!(
                "non-terminal or unsupported run status for lifecycle accounting: {:?}",
                status
            )))
        }
    }
}

fn workflow_occurrence<'a>(
    records: &'a mut HashMap<String, ScheduleRunRecord>,
    schedule_id: &str,
    run_id: &str,
    expected: ScheduleRunStatus,
) -> io::Result<&'a mut ScheduleRunRecord> {
    records
        .get_mut(run_id)
        .filter(|record| {
            record.schedule_id == schedule_id
                && record.run_id == run_id
                && record.status == expected
        })
        .ok_or_else(|| other_io_error("expected Workflow schedule record is unavailable"))
}

#[derive(Debug, Clone)]
pub struct ClaimedScheduleRun {
    pub run_id: String,
    pub schedule_id: String,
    pub schedule_name: String,
    pub run_config: ScheduleRunConfig,
    pub scheduled_for: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    pub was_catch_up: bool,
}

#[derive(Debug)]
pub struct ScheduleStore {
    index_path: PathBuf,
    index: RwLock<SchedulesIndex>,
    write_lock: Mutex<()>,
    pub(super) log_monitor_gate: Mutex<()>,
}

impl ScheduleStore {
    pub async fn new(bamboo_home_dir: PathBuf) -> io::Result<Self> {
        let index_path = bamboo_home_dir.join("schedules.json");

        let (index, needs_backfill_write) = if index_path.exists() {
            let raw = fs::read_to_string(&index_path).await?;
            match serde_json::from_str::<SchedulesIndex>(&raw) {
                Ok(parsed) => normalize_loaded_index(parsed),
                Err(e) => {
                    // Corrupted file (e.g. partial write before crash).
                    // Back up the broken file and start fresh so the app can boot.
                    let backup_path =
                        index_path.with_extension(format!("json.corrupted.{}", Uuid::new_v4()));
                    tracing::error!(
                        "schedules.json is corrupted ({}). Backing up to {} and resetting.",
                        e,
                        backup_path.display()
                    );
                    if let Err(rename_err) = fs::rename(&index_path, &backup_path).await {
                        tracing::warn!(
                            "Failed to back up corrupted schedules.json: {}",
                            rename_err
                        );
                    }
                    let fresh = SchedulesIndex::empty();
                    atomic_write_json(
                        &index_path,
                        serde_json::to_vec_pretty(&fresh)
                            .map_err(|e| other_io_error(e.to_string()))?,
                    )
                    .await?;
                    (fresh, false)
                }
            }
        } else {
            let index = SchedulesIndex::empty();
            atomic_write_json(
                &index_path,
                serde_json::to_vec_pretty(&index).map_err(|e| other_io_error(e.to_string()))?,
            )
            .await?;
            (index, false)
        };

        if needs_backfill_write {
            atomic_write_json(
                &index_path,
                serde_json::to_vec_pretty(&index).map_err(|e| other_io_error(e.to_string()))?,
            )
            .await?;
        }

        // Clean up stale temp files left behind by interrupted atomic writes.
        cleanup_stale_tmp_files(&bamboo_home_dir, "schedules.json.tmp.").await;

        Ok(Self {
            index_path,
            index: RwLock::new(index),
            write_lock: Mutex::new(()),
            log_monitor_gate: Mutex::new(()),
        })
    }

    pub fn index_path(&self) -> &Path {
        &self.index_path
    }

    async fn update_index<F, T>(&self, f: F) -> io::Result<T>
    where
        F: FnOnce(&mut SchedulesIndex) -> io::Result<T>,
    {
        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let out = f(&mut index)?;
        self.persist_updated_index(&mut index).await?;
        Ok(out)
    }

    async fn update_index_after_persistence<T>(
        &self,
        update: impl FnOnce(&mut SchedulesIndex) -> io::Result<T>,
    ) -> io::Result<T> {
        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let mut updated = index.clone();
        let result = update(&mut updated)?;
        self.persist_updated_index(&mut updated).await?;
        *index = updated;
        Ok(result)
    }

    async fn persist_updated_index(&self, index: &mut SchedulesIndex) -> io::Result<()> {
        index.updated_at = Utc::now();
        atomic_write_json(
            &self.index_path,
            serde_json::to_vec_pretty(index).map_err(|e| other_io_error(e.to_string()))?,
        )
        .await
    }

    pub async fn list_schedules(&self) -> Vec<ScheduleEntry> {
        let index = self.index.read().await;
        let mut items: Vec<_> = index
            .schedules
            .values()
            .filter(|entry| entry.log_monitor.is_none())
            .cloned()
            .collect();
        items.sort_by_key(|e| Reverse(e.updated_at));
        items
    }

    pub async fn get_schedule(&self, id: &str) -> Option<ScheduleEntry> {
        let index = self.index.read().await;
        index
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_none())
            .cloned()
    }

    pub(super) async fn log_monitor(&self, id: &str) -> Option<ScheduleEntry> {
        self.index
            .read()
            .await
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_some())
            .cloned()
    }

    pub(super) async fn log_monitors(&self) -> Vec<ScheduleEntry> {
        self.index
            .read()
            .await
            .schedules
            .values()
            .filter(|entry| entry.log_monitor.is_some())
            .cloned()
            .collect()
    }

    // Cursor and pending delivery become visible to the scheduler only after
    // the existing schedule index has been written successfully.
    async fn update_monitor_index<T>(
        &self,
        update: impl FnOnce(&mut SchedulesIndex) -> io::Result<T>,
    ) -> io::Result<T> {
        let _writer = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let mut next = index.clone();
        let result = update(&mut next)?;
        next.updated_at = Utc::now();
        atomic_write_json(&self.index_path, serde_json::to_vec_pretty(&next)?).await?;
        *index = next;
        Ok(result)
    }

    pub(super) async fn insert_log_monitor(
        &self,
        id: String,
        monitor: LogMonitor,
        every_seconds: u64,
    ) -> io::Result<ScheduleEntry> {
        let now = Utc::now();
        self.update_monitor_index(|index| {
            if index.schedules.contains_key(&id) {
                return Err(other_io_error("log monitor operation ID is already in use"));
            }
            let entry = ScheduleEntry {
                id: id.clone(),
                name: format!("Log monitor for {}", monitor.spec.relative_path),
                // Older Hosts treat this schedule as disabled. Only the typed
                // monitor configuration enables checks on the current Host.
                enabled: false,
                trigger: ScheduleTrigger::legacy_interval(every_seconds, Some(now)),
                timezone: None,
                start_at: None,
                end_at: None,
                misfire_policy: MisFirePolicy::RunOnce,
                overlap_policy: OverlapPolicy::QueueOne,
                created_at: now,
                updated_at: now,
                state: ScheduleState {
                    next_fire_at: Some(now + Duration::seconds(every_seconds as i64)),
                    ..Default::default()
                },
                run_config: ScheduleRunConfig {
                    project_id: Some(monitor.spec.project_id.clone()),
                    ..Default::default()
                },
                log_monitor: Some(monitor),
            };
            index.schedules.insert(id, entry.clone());
            Ok(entry)
        })
        .await
    }

    pub(super) async fn save_log_monitor(
        &self,
        id: &str,
        monitor: LogMonitor,
    ) -> io::Result<ScheduleEntry> {
        self.update_monitor_index(|index| {
            let entry = index
                .schedules
                .get_mut(id)
                .filter(|entry| entry.log_monitor.is_some())
                .ok_or_else(|| other_io_error("log monitor is unavailable"))?;
            if monitor.active && entry.log_monitor.as_ref().is_some_and(|old| !old.active) {
                let every = interval_seconds_from_trigger(&entry.trigger)
                    .ok_or_else(|| other_io_error("log monitor trigger changed"))?;
                entry.state.next_fire_at = Some(Utc::now() + Duration::seconds(every as i64));
            }
            entry.log_monitor = Some(monitor);
            entry.updated_at = Utc::now();
            Ok(entry.clone())
        })
        .await
    }

    pub async fn get_run_record(&self, run_id: &str) -> Option<ScheduleRunRecord> {
        let index = self.index.read().await;
        index.run_records.get(run_id).cloned()
    }

    pub(crate) async fn get_public_schedule_run_record(
        &self,
        schedule_id: &str,
        run_id: &str,
    ) -> Option<ScheduleRunRecord> {
        let index = self.index.read().await;
        index
            .schedules
            .get(schedule_id)
            .filter(|entry| entry.id == schedule_id && entry.log_monitor.is_none())?;
        index
            .run_records
            .get(run_id)
            .filter(|record| record.schedule_id == schedule_id && record.run_id == run_id)
            .cloned()
    }

    pub async fn list_run_records_for_schedule(&self, schedule_id: &str) -> Vec<ScheduleRunRecord> {
        let index = self.index.read().await;
        let mut items = index
            .run_records
            .values()
            .filter(|record| record.schedule_id == schedule_id)
            .cloned()
            .collect::<Vec<_>>();
        items.sort_by_key(|r| Reverse(r.claimed_at));
        items
    }

    pub async fn create_schedule(
        &self,
        name: String,
        trigger: ScheduleTrigger,
        enabled: bool,
        run_config: ScheduleRunConfig,
    ) -> io::Result<ScheduleEntry> {
        self.create_schedule_with_definition(
            name,
            enabled,
            run_config,
            ScheduleDefinitionChanges {
                trigger: Some(trigger),
                ..Default::default()
            },
        )
        .await
    }

    pub async fn create_schedule_with_definition(
        &self,
        name: String,
        enabled: bool,
        run_config: ScheduleRunConfig,
        definition: ScheduleDefinitionChanges,
    ) -> io::Result<ScheduleEntry> {
        let now = Utc::now();
        let id = Uuid::new_v4().to_string();
        let window = definition_window(&definition);
        let InitialScheduleTiming {
            trigger,
            timezone,
            next_fire_at,
        } = resolve_initial_schedule_timing(
            definition
                .trigger
                .ok_or_else(|| other_io_error("schedule trigger is required"))?,
            definition.timezone,
            &window,
            now,
        )?;
        let next_fire_at = next_fire_at
            .ok_or_else(|| other_io_error("schedule has no next run within configured window"))?;
        let entry = ScheduleEntry {
            id: id.clone(),
            name,
            enabled,
            trigger,
            timezone,
            start_at: definition.start_at,
            end_at: definition.end_at,
            misfire_policy: definition.misfire_policy.unwrap_or_default(),
            overlap_policy: definition.overlap_policy.unwrap_or_default(),
            created_at: now,
            updated_at: now,
            state: ScheduleState {
                next_fire_at: Some(next_fire_at),
                ..Default::default()
            },
            run_config,
            log_monitor: None,
        };

        self.update_index(|index| {
            index.schedules.insert(id.clone(), entry.clone());
            Ok(entry.clone())
        })
        .await
    }

    pub async fn patch_schedule(
        &self,
        id: &str,
        name: Option<String>,
        enabled: Option<bool>,
        trigger: Option<ScheduleTrigger>,
        run_config: Option<ScheduleRunConfig>,
    ) -> io::Result<Option<ScheduleEntry>> {
        self.patch_schedule_with_definition(
            id,
            name,
            enabled,
            run_config,
            ScheduleDefinitionChanges {
                trigger,
                ..Default::default()
            },
        )
        .await
    }

    pub async fn patch_schedule_with_definition(
        &self,
        id: &str,
        name: Option<String>,
        enabled: Option<bool>,
        run_config: Option<ScheduleRunConfig>,
        definition: ScheduleDefinitionChanges,
    ) -> io::Result<Option<ScheduleEntry>> {
        self.patch_schedule_with_definition_inner(id, name, enabled, run_config, definition, None)
            .await
    }

    /// Patch only when the schedule still belongs to `expected_project_id` at
    /// the instant the write lock is held. A scope mismatch is intentionally
    /// indistinguishable from a missing schedule.
    pub async fn patch_schedule_with_definition_in_project(
        &self,
        id: &str,
        name: Option<String>,
        enabled: Option<bool>,
        run_config: Option<ScheduleRunConfig>,
        definition: ScheduleDefinitionChanges,
        expected_project_id: Option<&ProjectId>,
    ) -> io::Result<Option<ScheduleEntry>> {
        self.patch_schedule_with_definition_inner(
            id,
            name,
            enabled,
            run_config,
            definition,
            Some(expected_project_id.cloned()),
        )
        .await
    }

    async fn patch_schedule_with_definition_inner(
        &self,
        id: &str,
        name: Option<String>,
        enabled: Option<bool>,
        run_config: Option<ScheduleRunConfig>,
        definition: ScheduleDefinitionChanges,
        expected_project_id: Option<Option<ProjectId>>,
    ) -> io::Result<Option<ScheduleEntry>> {
        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let Some(existing) = index
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_none())
        else {
            return Ok(None);
        };
        if expected_project_id
            .as_ref()
            .is_some_and(|expected| existing.run_config.project_id.as_ref() != expected.as_ref())
        {
            return Ok(None);
        }

        let changes_run_definition = run_config.is_some() || !definition.is_empty();
        let name_only = name.as_deref().is_some_and(|name| !name.trim().is_empty())
            && enabled.is_none()
            && !changes_run_definition;
        let enabled_only = enabled.is_some() && name.is_none() && !changes_run_definition;
        if (name_only && name.as_deref() == Some(existing.name.as_str()))
            || (enabled_only && enabled == Some(existing.enabled))
        {
            return Ok(Some(existing.clone()));
        }

        let now = Utc::now();
        let updates_window = definition.start_at.is_some() || definition.end_at.is_some();
        let mut candidate = existing.clone();
        if let Some(enabled) = enabled {
            candidate.enabled = enabled;
        }
        if let Some(name) = name {
            candidate.name = name;
        }
        if !name_only && !enabled_only {
            candidate.trigger = normalize_trigger_for_storage(
                definition
                    .trigger
                    .unwrap_or_else(|| existing.trigger.clone()),
                existing.derived_anchor_at().unwrap_or(now),
            );

            if let Some(timezone) = definition.timezone {
                candidate.timezone = normalize_optional_string(Some(timezone));
            }
            if let Some(start_at) = definition.start_at {
                candidate.start_at = Some(start_at);
            }
            if let Some(end_at) = definition.end_at {
                candidate.end_at = Some(end_at);
            }
            if let Some(misfire_policy) = definition.misfire_policy {
                candidate.misfire_policy = misfire_policy;
            }
            if let Some(overlap_policy) = definition.overlap_policy {
                candidate.overlap_policy = overlap_policy;
            }
            if let Some(run_config) = run_config {
                candidate.run_config = run_config;
            }
        }
        if !name_only && (!enabled_only || candidate.enabled) {
            candidate.state.next_fire_at = Some(compute_patch_next_run_at(
                &candidate,
                existing,
                updates_window,
                now,
            )?);
        }
        candidate.updated_at = now;
        let mut next = index.clone();
        next.replace_definition(existing, &candidate);
        self.persist_updated_index(&mut next).await?;
        *index = next;
        Ok(Some(candidate))
    }

    pub(crate) async fn patch_interval_period(
        &self,
        id: &str,
        every_seconds: u64,
    ) -> io::Result<Option<ScheduleEntry>> {
        if interval_duration(every_seconds).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::InvalidInterval,
            ));
        }
        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let Some(existing) = index
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_none())
        else {
            return Ok(None);
        };
        let ScheduleTrigger::Interval {
            every_seconds: previous,
            ..
        } = &existing.trigger
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::TriggerChanged,
            ));
        };
        if every_seconds == *previous {
            return Ok(Some(existing.clone()));
        }

        let now = Utc::now();
        let mut candidate = existing.clone();
        candidate.trigger =
            ScheduleTrigger::legacy_interval(every_seconds, existing.derived_anchor_at());
        // A clock change must not put the edited cadence back before a claimed fire.
        let after = existing
            .state
            .last_scheduled_at
            .map_or(now, |last| now.max(last));
        candidate.state.next_fire_at = Some(compute_patch_next_run_at(
            &candidate, existing, false, after,
        )?);
        candidate.updated_at = now;

        let mut next = index.clone();
        next.replace_definition(existing, &candidate);
        self.persist_updated_index(&mut next).await?;
        *index = next;
        Ok(Some(candidate))
    }

    pub(crate) async fn patch_once_at(
        &self,
        id: &str,
        at: DateTime<Utc>,
    ) -> io::Result<Option<ScheduleEntry>> {
        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let Some(existing) = index
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_none())
        else {
            return Ok(None);
        };
        if !matches!(existing.trigger, ScheduleTrigger::Once { .. })
            || existing.run_config.workflow_target.is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::TriggerChanged,
            ));
        }

        let now = Utc::now();
        if existing.state.next_fire_at.is_none_or(|due| due <= now)
            || current_due_at(existing).is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::OnceNotPending,
            ));
        }
        let after = existing
            .state
            .last_scheduled_at
            .map_or(now, |last| now.max(last));
        if at <= after
            || existing.start_at.is_some_and(|start| at < start)
            || existing.end_at.is_some_and(|end| at > end)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::NoFutureOccurrence,
            ));
        }

        let trigger = ScheduleTrigger::Once { at };
        if existing.trigger == trigger && existing.state.next_fire_at == Some(at) {
            return Ok(Some(existing.clone()));
        }

        let mut candidate = existing.clone();
        candidate.trigger = trigger;
        candidate.state.next_fire_at = Some(at);
        candidate.updated_at = now;
        let mut next = index.clone();
        next.replace_definition(existing, &candidate);
        self.persist_updated_index(&mut next).await?;
        *index = next;
        Ok(Some(candidate))
    }

    pub(crate) async fn patch_cron_expression(
        &self,
        id: &str,
        expression: String,
    ) -> io::Result<Option<ScheduleEntry>> {
        let expression = expression.trim();
        let invalid_expression = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::InvalidCronExpression,
            )
        };
        if expression.is_empty() {
            return Err(invalid_expression());
        }

        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let Some(existing) = index
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_none())
        else {
            return Ok(None);
        };
        let old_expression = match &existing.trigger {
            ScheduleTrigger::Cron { expr } if existing.run_config.workflow_target.is_none() => expr,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    SchedulePatchRejection::TriggerChanged,
                ));
            }
        };
        let cron = expression.parse().map_err(|_| invalid_expression())?;
        if expression == old_expression.trim() {
            return Ok(Some(existing.clone()));
        }

        let now = Utc::now();
        let after = existing
            .state
            .last_scheduled_at
            .map_or(now, |last| now.max(last));
        let window = ScheduleWindow {
            start_at: existing.start_at,
            end_at: existing.end_at,
        };
        let next_fire_at =
            next_edited_cron_occurrence(&cron, existing.timezone.as_deref(), after, &window)
                .ok()
                .flatten()
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        SchedulePatchRejection::NoFutureOccurrence,
                    )
                })?;
        let mut candidate = existing.clone();
        candidate.trigger = ScheduleTrigger::Cron {
            expr: expression.to_owned(),
        };
        candidate.state.next_fire_at = Some(next_fire_at);
        candidate.updated_at = now;

        let mut next = index.clone();
        next.replace_definition(existing, &candidate);
        self.persist_updated_index(&mut next).await?;
        *index = next;
        Ok(Some(candidate))
    }

    pub(crate) async fn patch_calendar_time(
        &self,
        id: &str,
        kind: ScheduleClockKind,
        hour: u8,
        minute: u8,
        second: u8,
    ) -> io::Result<Option<ScheduleEntry>> {
        if NaiveTime::from_hms_opt(hour.into(), minute.into(), second.into()).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::InvalidClockTime,
            ));
        }
        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let Some(existing) = index
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_none())
        else {
            return Ok(None);
        };
        let trigger_changed = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::TriggerChanged,
            )
        };
        if existing.run_config.workflow_target.is_some() {
            return Err(trigger_changed());
        }
        let trigger = match (&existing.trigger, kind) {
            (ScheduleTrigger::Daily { .. }, ScheduleClockKind::Daily) => ScheduleTrigger::Daily {
                hour,
                minute,
                second,
            },
            (ScheduleTrigger::Weekly { weekdays, .. }, ScheduleClockKind::Weekly)
                if !weekdays.is_empty() =>
            {
                ScheduleTrigger::Weekly {
                    weekdays: weekdays.clone(),
                    hour,
                    minute,
                    second,
                }
            }
            (ScheduleTrigger::Monthly { days, .. }, ScheduleClockKind::Monthly)
                if !days.is_empty() && days.iter().all(|day| (1..=31).contains(day)) =>
            {
                ScheduleTrigger::Monthly {
                    days: days.clone(),
                    hour,
                    minute,
                    second,
                }
            }
            _ => return Err(trigger_changed()),
        };
        if existing.trigger == trigger {
            return Ok(Some(existing.clone()));
        }

        let now = Utc::now();
        let after = existing
            .state
            .last_scheduled_at
            .map_or(now, |last| now.max(last));
        // Searching immediately before the inclusive opening lets the engine
        // return a real clock occurrence instead of clipping to the opening.
        let after = existing
            .start_at
            .and_then(|start| start.checked_sub_signed(Duration::nanoseconds(1)))
            .map_or(after, |start| after.max(start));
        let window = ScheduleWindow {
            start_at: None,
            end_at: existing.end_at,
        };
        let no_future_occurrence = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::NoFutureOccurrence,
            )
        };
        let timezone = existing.timezone.as_deref();
        if let Some(timezone) = timezone {
            // Calendar recurrence assumes the lower bound has a representable
            // date in the chosen zone.
            let zone = timezone
                .parse::<chrono_tz::Tz>()
                .map_err(|_| no_future_occurrence())?;
            let offset = after.with_timezone(&zone).offset().fix();
            after
                .naive_utc()
                .checked_add_offset(offset)
                .ok_or_else(no_future_occurrence)?;
        }
        let next_fire_at = default_trigger_engine()
            .next_after(&trigger, timezone, after, &window)
            .ok()
            .flatten()
            .ok_or_else(no_future_occurrence)?;
        let mut candidate = existing.clone();
        candidate.trigger = trigger;
        candidate.state.next_fire_at = Some(next_fire_at);
        candidate.updated_at = now;

        let mut next = index.clone();
        next.replace_definition(existing, &candidate);
        self.persist_updated_index(&mut next).await?;
        *index = next;
        Ok(Some(candidate))
    }

    pub(crate) async fn patch_task_prompt(
        &self,
        id: &str,
        task_message: String,
    ) -> io::Result<Option<ScheduleEntry>> {
        if task_message.trim().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::InvalidPrompt,
            ));
        }
        let _guard = self.write_lock.lock().await;
        let mut index = self.index.write().await;
        let Some(existing) = index
            .schedules
            .get(id)
            .filter(|entry| entry.log_monitor.is_none())
        else {
            return Ok(None);
        };
        let Some(previous) = existing
            .run_config
            .task_message
            .as_deref()
            .filter(|prompt| {
                !prompt.trim().is_empty() && existing.run_config.workflow_target.is_none()
            })
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SchedulePatchRejection::PromptChanged,
            ));
        };
        if previous == task_message {
            return Ok(Some(existing.clone()));
        }

        let mut candidate = existing.clone();
        candidate.run_config.task_message = Some(task_message);
        candidate.updated_at = Utc::now();
        let mut next = index.clone();
        next.replace_definition(existing, &candidate);
        self.persist_updated_index(&mut next).await?;
        *index = next;
        Ok(Some(candidate))
    }

    pub async fn delete_schedule(&self, id: &str) -> io::Result<bool> {
        self.delete_schedule_inner(id, None).await
    }

    /// Delete only when the schedule still belongs to `expected_project_id`
    /// while the write lock is held.
    pub async fn delete_schedule_in_project(
        &self,
        id: &str,
        expected_project_id: Option<&ProjectId>,
    ) -> io::Result<bool> {
        self.delete_schedule_inner(id, Some(expected_project_id.cloned()))
            .await
    }

    async fn delete_schedule_inner(
        &self,
        id: &str,
        expected_project_id: Option<Option<ProjectId>>,
    ) -> io::Result<bool> {
        self.update_index(|index| {
            if index
                .schedules
                .get(id)
                .is_some_and(|entry| entry.log_monitor.is_some())
            {
                return Ok(false);
            }
            if expected_project_id.as_ref().is_some_and(|expected| {
                index
                    .schedules
                    .get(id)
                    .is_none_or(|entry| entry.run_config.project_id.as_ref() != expected.as_ref())
            }) {
                return Ok(false);
            }
            let deleted = index.schedules.remove(id).is_some();
            if deleted {
                index.shared_chats.remove(id);
                index
                    .run_records
                    .retain(|_, record| record.schedule_id != id);
            }
            Ok(deleted)
        })
        .await
    }

    /// Claim all due schedules and advance their `next_run_at`.
    ///
    /// Returns a list of run descriptors to execute out-of-band.
    ///
    /// **Important**: only writes to disk when at least one schedule is actually
    /// due.  The ticker calls this every few seconds, so avoiding unnecessary
    /// writes is critical for disk health and crash-safety.
    pub async fn claim_due_runs(&self, now: DateTime<Utc>) -> io::Result<Vec<ClaimedScheduleRun>> {
        let engine = default_trigger_engine();
        self.claim_due_runs_with_engine(now, engine.as_ref()).await
    }

    pub async fn claim_due_runs_with_engine(
        &self,
        now: DateTime<Utc>,
        engine: &dyn TriggerEngine,
    ) -> io::Result<Vec<ClaimedScheduleRun>> {
        {
            let index = self.index.read().await;
            let any_due = index.schedules.values().any(|entry| {
                entry.dispatch_enabled()
                    && current_due_at(entry).is_some_and(|due_at| due_at <= now)
            });
            if !any_due {
                return Ok(Vec::new());
            }
        }

        self.update_index(|index| {
            let mut out = Vec::new();
            let (schedules, run_records) = (&mut index.schedules, &mut index.run_records);
            for entry in schedules.values_mut() {
                if !entry.dispatch_enabled() {
                    continue;
                }
                let Some(due_at) = current_due_at(entry) else {
                    continue;
                };
                if due_at > now {
                    continue;
                }

                let dispatch_count = compute_misfire_dispatch_count(entry, now);
                if dispatch_count == 0 {
                    entry.state.last_scheduled_at = Some(now);
                    record_missed_occurrence(entry);
                    match compute_next_run_at_with_engine(entry, now, engine) {
                        Ok(Some(next_fire_at)) => entry.state.next_fire_at = Some(next_fire_at),
                        Ok(None) => {
                            entry.state.next_fire_at = None;
                            entry.enabled = false;
                        }
                        Err(error) => {
                            tracing::warn!(
                                "failed to compute next scheduled fire for {} after misfire skip: {}. falling back to legacy interval semantics",
                                entry.id,
                                error
                            );
                            let fallback = interval_seconds_from_trigger(&entry.trigger).unwrap_or(60);
                            entry.state.next_fire_at = Some(now + Duration::seconds(fallback as i64));
                        }
                    }
                    entry.updated_at = now;
                    continue;
                }

                let blocked = overlap_blocks_dispatch(entry);
                match entry.overlap_policy {
                    OverlapPolicy::Skip if blocked => {
                        entry.state.last_scheduled_at = Some(now);
                        record_missed_occurrence(entry);
                        match compute_next_run_at_with_engine(entry, now, engine) {
                            Ok(Some(next_fire_at)) => entry.state.next_fire_at = Some(next_fire_at),
                            Ok(None) => {
                                entry.state.next_fire_at = None;
                                entry.enabled = false;
                            }
                            Err(error) => {
                                tracing::warn!(
                                    "failed to compute next scheduled fire for {} after overlap skip: {}. falling back to legacy interval semantics",
                                    entry.id,
                                    error
                                );
                                let fallback = interval_seconds_from_trigger(&entry.trigger).unwrap_or(60);
                                entry.state.next_fire_at = Some(now + Duration::seconds(fallback as i64));
                            }
                        }
                        entry.updated_at = now;
                        continue;
                    }
                    OverlapPolicy::QueueOne if blocked => {
                        continue;
                    }
                    _ => {}
                }

                let dispatch_count = apply_overlap_dispatch_limit(entry, dispatch_count);
                entry.state.last_scheduled_at = Some(now);
                match compute_next_run_at_with_engine(entry, now, engine) {
                    Ok(Some(next_fire_at)) => {
                        entry.state.next_fire_at = Some(next_fire_at);
                    }
                    Ok(None) => {
                        entry.state.next_fire_at = None;
                        entry.enabled = false;
                    }
                    Err(error) => {
                        tracing::warn!(
                            "failed to compute next scheduled fire for {}: {}. falling back to legacy interval semantics",
                            entry.id,
                            error
                        );
                        let fallback = interval_seconds_from_trigger(&entry.trigger).unwrap_or(60);
                        entry.state.next_fire_at = Some(now + Duration::seconds(fallback as i64));
                    }
                }
                entry.state.queued_run_count = entry.state.queued_run_count.saturating_add(dispatch_count);
                entry.updated_at = now;
                for dispatch_index in 0..dispatch_count {
                    let scheduled_for = scheduled_for_dispatch(entry, due_at, dispatch_index);
                    let was_catch_up = scheduled_for < now;
                    let record = make_queued_run_record(entry, scheduled_for, now, was_catch_up);
                    let run_id = record.run_id.clone();
                    run_records.insert(run_id.clone(), record);
                    out.push(ClaimedScheduleRun {
                        run_id,
                        schedule_id: entry.id.clone(),
                        schedule_name: entry.name.clone(),
                        run_config: entry.run_config.clone(),
                        scheduled_for,
                        claimed_at: now,
                        was_catch_up,
                    });
                }
            }
            prune_run_records(run_records);
            Ok(out)
        })
        .await
    }

    pub async fn mark_run_started(&self, schedule_id: &str, run_id: &str) -> io::Result<()> {
        self.start_chat_occurrence(schedule_id, run_id, false)
            .await
            .map(drop)
    }

    pub(super) async fn start_chat_occurrence(
        &self,
        schedule_id: &str,
        run_id: &str,
        require_queued: bool,
    ) -> io::Result<bool> {
        self.update_index_after_persistence(|index| {
            // A job can still be in the worker channel after the stopping run
            // committed. Never recreate a skipped (possibly pruned) occurrence.
            if require_queued
                && !index.run_records.get(run_id).is_some_and(|record| {
                    record.schedule_id == schedule_id && record.status == ScheduleRunStatus::Queued
                })
            {
                return Ok(false);
            }
            let now = Utc::now();
            if let Some(entry) = index.schedules.get_mut(schedule_id) {
                entry.state.queued_run_count = entry.state.queued_run_count.saturating_sub(1);
                entry.state.running_run_count = entry.state.running_run_count.saturating_add(1);
                entry.state.last_started_at = Some(now);
                entry.updated_at = now;
            }
            let record = index
                .run_records
                .entry(run_id.to_string())
                .or_insert_with(|| {
                    make_fallback_run_record(run_id, schedule_id, now, ScheduleRunStatus::Queued)
                });
            update_run_record_started(record, now, None);
            Ok(true)
        })
        .await
    }

    /// Admit a claimed Workflow occurrence once in this running process.
    /// A storage failure leaves it undispatched; it is never retried by this queue.
    pub(crate) async fn start_workflow_occurrence(
        &self,
        schedule_id: &str,
        run_id: &str,
    ) -> io::Result<bool> {
        self.update_index(|index| {
            let Some(record) = index.run_records.get_mut(run_id) else {
                return Err(other_io_error("claimed schedule run is unavailable"));
            };
            if record.schedule_id != schedule_id || record.status != ScheduleRunStatus::Queued {
                return Ok(false);
            }
            let now = Utc::now();
            update_run_record_started(record, now, None);
            if let Some(entry) = index.schedules.get_mut(schedule_id) {
                entry.state.queued_run_count = entry.state.queued_run_count.saturating_sub(1);
                entry.state.running_run_count = entry.state.running_run_count.saturating_add(1);
                entry.state.last_started_at = Some(now);
                entry.updated_at = now;
            }
            Ok(true)
        })
        .await
    }

    /// Persist correlation before reporting that the scheduled Workflow was bound.
    /// This deliberately does not change the write behavior of other schedule actions.
    pub(crate) async fn bind_run_workflow(
        &self,
        schedule_id: &str,
        run_id: &str,
        workflow_run_id: &str,
    ) -> io::Result<()> {
        self.update_index_after_persistence(|index| {
            let record = workflow_occurrence(
                &mut index.run_records,
                schedule_id,
                run_id,
                ScheduleRunStatus::Running,
            )?;
            record.workflow_run_id = Some(workflow_run_id.to_string());
            Ok(())
        })
        .await
    }

    pub(super) async fn bind_workflow_occurrence_session(
        &self,
        schedule_id: &str,
        run_id: &str,
        session_id: &str,
    ) -> io::Result<()> {
        self.update_index_after_persistence(|index| {
            let record = workflow_occurrence(
                &mut index.run_records,
                schedule_id,
                run_id,
                ScheduleRunStatus::Running,
            )?;
            record.session_id = Some(session_id.to_owned());
            Ok(())
        })
        .await
    }

    /// Commit the exact occurrence. Missed is only for a rejected queue
    /// handoff. A job without a correlation can settle only before binding.
    pub(super) async fn finish_workflow_occurrence(
        &self,
        schedule_id: &str,
        run_id: &str,
        correlation: Option<(&str, &str)>,
        status: ScheduleRunStatus,
        outcome_reason: Option<String>,
    ) -> io::Result<()> {
        self.update_index_after_persistence(|index| {
            let missed = status == ScheduleRunStatus::Missed;
            let expected = if missed {
                ScheduleRunStatus::Queued
            } else {
                ScheduleRunStatus::Running
            };
            let record =
                workflow_occurrence(&mut index.run_records, schedule_id, run_id, expected)?;
            let correlated = match correlation {
                Some((session_id, workflow_id)) => {
                    record.session_id.as_deref() == Some(session_id)
                        && record.workflow_run_id.as_deref() == Some(workflow_id)
                }
                None => record.workflow_run_id.is_none(),
            };
            if !correlated {
                return Err(other_io_error("running Workflow correlation changed"));
            }
            let now = Utc::now();
            if let Some(entry) = index
                .schedules
                .get_mut(schedule_id)
                .filter(|entry| entry.id == schedule_id)
            {
                if missed {
                    entry.state.queued_run_count = entry.state.queued_run_count.saturating_sub(1);
                    record_missed_occurrence(entry);
                } else {
                    apply_terminal_run_status(entry, status, now)?;
                }
                entry.updated_at = now;
            } else if !index
                .schedules
                .values()
                .any(|entry| entry.id == schedule_id)
            {
                return Err(other_io_error("Workflow schedule is unavailable"));
            }
            update_run_record_terminal(record, status, now, outcome_reason, None);
            Ok(())
        })
        .await
    }

    pub(crate) async fn note_workflow_unknown(
        &self,
        schedule_id: &str,
        run_id: &str,
        reason: String,
    ) -> io::Result<()> {
        self.update_index(|index| {
            let record = index
                .run_records
                .get_mut(run_id)
                .filter(|record| {
                    record.schedule_id == schedule_id && record.status == ScheduleRunStatus::Running
                })
                .ok_or_else(|| other_io_error("running schedule record is unavailable"))?;
            record.outcome_reason = Some(reason);
            Ok(())
        })
        .await
    }

    pub async fn bind_run_session(
        &self,
        schedule_id: &str,
        run_id: &str,
        session_id: &str,
    ) -> io::Result<()> {
        self.update_index(|index| {
            let now = Utc::now();
            let record = index
                .run_records
                .entry(run_id.to_string())
                .or_insert_with(|| {
                    make_fallback_run_record(run_id, schedule_id, now, ScheduleRunStatus::Running)
                });
            record.session_id = Some(session_id.to_string());
            Ok(())
        })
        .await
    }

    pub(super) async fn running_shared_chats(&self) -> Vec<(String, SharedChat)> {
        let index = self.index.read().await;
        index
            .shared_chats
            .iter()
            .filter(|(_, chat)| {
                index
                    .run_records
                    .get(&chat.run_id)
                    .is_some_and(|r| r.status == ScheduleRunStatus::Running)
            })
            .map(|(id, chat)| (id.clone(), chat.clone()))
            .collect()
    }

    /// Fail only this interrupted occurrence. The native completion publisher
    /// can race recovery and must win if it already settled the record.
    pub(super) async fn abandon_interrupted_chat(
        &self,
        id: &str,
        chat: &SharedChat,
    ) -> io::Result<()> {
        self.update_index_after_persistence(|index| {
            if index
                .shared_chats
                .get(id)
                .is_some_and(|current| current.run_id == chat.run_id)
                && index.run_records.get(&chat.run_id).is_some_and(|r| {
                    r.status == ScheduleRunStatus::Running
                        && r.schedule_id == id
                        && r.session_id.as_ref() == Some(&chat.session_id)
                })
            {
                index.finish_chat(
                    id,
                    &chat.run_id,
                    ScheduleRunStatus::Failed,
                    Some("schedule_host_interrupted".into()),
                    false,
                )?;
                // An incomplete transcript can contain unmatched tool calls.
                // Preserve it in history and start clean on the next trigger.
                index.shared_chats.remove(id);
            }
            Ok(())
        })
        .await
    }

    /// The single dispatch worker serializes preparation through binding.
    /// The previous occurrence may still be executing in the background or
    /// suspended without a live runner, so check its durable status as well.
    pub(super) async fn chat_target(
        &self,
        schedule_id: &str,
        config: &ScheduleRunConfig,
    ) -> ChatTarget {
        let index = self.index.read().await;
        if !index
            .schedules
            .get(schedule_id)
            .is_some_and(|entry| entry.shares_chat() && entry.run_config == *config)
        {
            return ChatTarget::Fresh;
        }
        let previous = index.shared_chats.get(schedule_id);
        if previous
            .and_then(|chat| index.run_records.get(&chat.run_id))
            .is_some_and(|record| !record.status.is_terminal())
        {
            return ChatTarget::Busy;
        }
        ChatTarget::Shared(previous.cloned())
    }

    pub(super) async fn bind_chat_run_session(
        &self,
        job: &super::manager::ScheduleRunJob,
        session: &bamboo_domain::Session,
        native: bool,
        shared: bool,
        task_message_id: Option<String>,
    ) -> io::Result<()> {
        self.update_index_after_persistence(|index| {
            let record = index
                .run_records
                .get_mut(&job.run_id)
                .filter(|record| {
                    record.schedule_id == job.schedule_id
                        && record.status == ScheduleRunStatus::Running
                        && record.session_id.is_none()
                        && record.workflow_run_id.is_none()
                })
                .ok_or_else(|| other_io_error("unbound Schedule occurrence is unavailable"))?;
            record.session_id = Some(session.id.clone());
            record.session_created_at = native.then_some(session.created_at);
            record.task_message_id = task_message_id;
            if shared
                && index
                    .schedules
                    .get(&job.schedule_id)
                    .is_some_and(|entry| entry.shares_chat() && entry.run_config == job.run_config)
            {
                index.shared_chats.insert(
                    job.schedule_id.clone(),
                    SharedChat {
                        session_id: session.id.clone(),
                        created_at: session.created_at,
                        run_id: job.run_id.clone(),
                    },
                );
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn list_running_native_occurrences(&self) -> Vec<ScheduleRunRecord> {
        self.index
            .read()
            .await
            .run_records
            .values()
            .filter(|record| {
                record.status == ScheduleRunStatus::Running
                    && record.session_created_at.is_some()
                    && record.workflow_run_id.is_none()
            })
            .cloned()
            .collect()
    }

    pub(super) async fn finish_native_occurrence(
        &self,
        schedule_id: &str,
        run_id: &str,
        session: &bamboo_domain::Session,
        status: ScheduleRunStatus,
        outcome_reason: Option<String>,
        marker_matched: bool,
    ) -> io::Result<Option<bool>> {
        self.update_index_after_persistence(|index| {
            if !index.run_records.get(run_id).is_some_and(|record| {
                record.schedule_id == schedule_id
                    && record.status == ScheduleRunStatus::Running
                    && record.session_id.as_deref() == Some(session.id.as_str())
                    && record.session_created_at == Some(session.created_at)
                    && record.workflow_run_id.is_none()
            }) {
                return Ok(None);
            }
            index
                .finish_chat(schedule_id, run_id, status, outcome_reason, marker_matched)
                .map(Some)
        })
        .await
    }

    pub async fn mark_run_terminal(
        &self,
        schedule_id: &str,
        run_id: &str,
        status: ScheduleRunStatus,
        outcome_reason: Option<String>,
    ) -> io::Result<()> {
        self.update_index(|index| {
            index
                .finish_chat(schedule_id, run_id, status, outcome_reason, false)
                .map(drop)
        })
        .await
    }

    pub(super) async fn finish_chat_occurrence(
        &self,
        schedule_id: &str,
        run_id: &str,
        status: ScheduleRunStatus,
        marker_matched: bool,
    ) -> io::Result<bool> {
        self.update_index_after_persistence(|index| {
            index.finish_chat(schedule_id, run_id, status, None, marker_matched)
        })
        .await
    }

    pub async fn mark_run_dequeued_without_start(
        &self,
        schedule_id: &str,
        run_id: &str,
        outcome_reason: Option<String>,
    ) -> io::Result<()> {
        self.update_index(|index| {
            if index
                .run_records
                .get(run_id)
                .is_some_and(|record| record.status.is_terminal())
            {
                return Ok(());
            }
            let now = Utc::now();
            if let Some(entry) = index.schedules.get_mut(schedule_id) {
                entry.state.queued_run_count = entry.state.queued_run_count.saturating_sub(1);
                record_missed_occurrence(entry);
                entry.updated_at = now;
            }
            let record = index
                .run_records
                .entry(run_id.to_string())
                .or_insert_with(|| {
                    make_fallback_run_record(run_id, schedule_id, now, ScheduleRunStatus::Queued)
                });
            update_run_record_terminal(
                record,
                ScheduleRunStatus::Missed,
                now,
                outcome_reason,
                None,
            );
            Ok(())
        })
        .await
    }

    /// Create a run descriptor immediately (does not change the schedule cadence).
    pub async fn create_run_now(&self, id: &str) -> io::Result<Option<ClaimedScheduleRun>> {
        self.create_run_now_inner(id, None, None).await
    }

    /// Claim a run only when the schedule still belongs to
    /// `expected_project_id` while the write lock is held.
    pub async fn create_run_now_in_project(
        &self,
        id: &str,
        expected_project_id: Option<&ProjectId>,
    ) -> io::Result<Option<ClaimedScheduleRun>> {
        self.create_run_now_inner(id, Some(expected_project_id.cloned()), None)
            .await
    }

    /// Claim a run only when the complete run configuration that was validated
    /// by the caller is still current while the write lock is held. This keeps
    /// a concurrent schedule PATCH from swapping in an unvalidated workspace,
    /// Project, model, or auto-execute configuration between validation and
    /// run creation.
    pub async fn create_run_now_if_config(
        &self,
        id: &str,
        expected_run_config: &ScheduleRunConfig,
    ) -> io::Result<Option<ClaimedScheduleRun>> {
        self.create_run_now_inner(id, None, Some(expected_run_config.clone()))
            .await
    }

    /// Remove a manual claim after the worker queue rejects that exact job.
    pub(super) async fn discard_unsubmitted_manual_run(
        &self,
        schedule_id: &str,
        run_id: &str,
    ) -> io::Result<()> {
        self.update_index(|index| {
            if index.run_records.get(run_id).is_some_and(|record| {
                record.schedule_id == schedule_id && record.status == ScheduleRunStatus::Queued
            }) {
                index.run_records.remove(run_id);
            }
            Ok(())
        })
        .await
    }

    async fn create_run_now_inner(
        &self,
        id: &str,
        expected_project_id: Option<Option<ProjectId>>,
        expected_run_config: Option<ScheduleRunConfig>,
    ) -> io::Result<Option<ClaimedScheduleRun>> {
        self.update_index(|index| {
            let Some(entry) = index
                .schedules
                .get(id)
                .filter(|entry| entry.log_monitor.is_none())
                .cloned()
            else {
                return Ok(None);
            };
            if expected_project_id
                .as_ref()
                .is_some_and(|expected| entry.run_config.project_id.as_ref() != expected.as_ref())
                || expected_run_config
                    .as_ref()
                    .is_some_and(|expected| &entry.run_config != expected)
            {
                return Ok(None);
            }
            let now = Utc::now();
            let mut record = make_queued_run_record(&entry, now, now, false);
            if !entry.enabled {
                record.terminal_marker = None;
            }
            let run_id = record.run_id.clone();
            index.run_records.insert(run_id.clone(), record);
            prune_run_records(&mut index.run_records);
            Ok(Some(ClaimedScheduleRun {
                run_id,
                schedule_id: entry.id,
                schedule_name: entry.name,
                run_config: entry.run_config,
                scheduled_for: now,
                claimed_at: now,
                was_catch_up: false,
            }))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn run_record(
        run_id: &str,
        schedule_id: &str,
        status: ScheduleRunStatus,
        completed_at: Option<DateTime<Utc>>,
    ) -> ScheduleRunRecord {
        let base = Utc::now();
        ScheduleRunRecord {
            run_id: run_id.to_string(),
            schedule_id: schedule_id.to_string(),
            scheduled_for: base,
            claimed_at: base,
            started_at: None,
            completed_at,
            status,
            terminal_marker: None,
            outcome_reason: None,
            session_id: None,
            session_created_at: None,
            task_message_id: None,
            workflow_run_id: None,
            dispatch_lag_ms: None,
            execution_duration_ms: None,
            was_catch_up: false,
        }
    }

    #[test]
    fn prune_caps_terminal_records_keeps_newest_and_all_in_flight() {
        let mut records: HashMap<String, ScheduleRunRecord> = HashMap::new();
        let base = Utc::now();

        // MAX + 50 terminal records for schedule "s1", completion times ordered.
        let total_terminal = MAX_TERMINAL_RUN_RECORDS_PER_SCHEDULE + 50;
        for i in 0..total_terminal {
            let id = format!("s1-term-{i}");
            let completed = base + Duration::seconds(i as i64);
            records.insert(
                id.clone(),
                run_record(&id, "s1", ScheduleRunStatus::Success, Some(completed)),
            );
        }
        // In-flight runs must survive regardless of count.
        records.insert(
            "s1-queued".into(),
            run_record("s1-queued", "s1", ScheduleRunStatus::Queued, None),
        );
        records.insert(
            "s1-running".into(),
            run_record("s1-running", "s1", ScheduleRunStatus::Running, None),
        );
        // A different schedule under the cap is untouched.
        records.insert(
            "s2-term-0".into(),
            run_record("s2-term-0", "s2", ScheduleRunStatus::Failed, Some(base)),
        );

        prune_run_records(&mut records);

        let s1_terminal = records
            .values()
            .filter(|r| r.schedule_id == "s1" && r.status.is_terminal())
            .count();
        assert_eq!(s1_terminal, MAX_TERMINAL_RUN_RECORDS_PER_SCHEDULE);
        // Non-terminal runs kept.
        assert!(records.contains_key("s1-queued"));
        assert!(records.contains_key("s1-running"));
        // The newest terminal record is retained; the oldest is evicted.
        assert!(records.contains_key(&format!("s1-term-{}", total_terminal - 1)));
        assert!(!records.contains_key("s1-term-0"));
        // Other schedules untouched.
        assert!(records.contains_key("s2-term-0"));
    }

    #[tokio::test]
    async fn store_backfills_legacy_interval_trigger_on_load() {
        let dir = tempdir().unwrap();
        let now = DateTime::parse_from_rfc3339("2026-04-04T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let next_run_at = DateTime::parse_from_rfc3339("2026-04-04T11:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let raw = serde_json::json!({
            "version": 1,
            "updated_at": now,
            "schedules": {
                "legacy-1": {
                    "id": "legacy-1",
                    "name": "legacy",
                    "enabled": true,
                    "interval_seconds": 3600,
                    "created_at": now,
                    "updated_at": now,
                    "last_run_at": null,
                    "next_run_at": next_run_at,
                    "run_config": { "auto_execute": false }
                },
                "legacy-2": {
                    "id": "legacy-2",
                    "name": "disabled legacy with no saved next run",
                    "enabled": false,
                    "interval_seconds": 3600,
                    "created_at": now,
                    "updated_at": now,
                    "last_run_at": next_run_at
                },
                "legacy-3": {
                    "id": "legacy-3",
                    "name": "legacy with an unrepresentable period",
                    "enabled": false,
                    "interval_seconds": i64::MAX as u64,
                    "created_at": now,
                    "updated_at": now,
                    "next_run_at": next_run_at
                }
            }
        });
        tokio::fs::write(
            dir.path().join("schedules.json"),
            serde_json::to_vec_pretty(&raw).unwrap(),
        )
        .await
        .unwrap();

        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let schedule = store.get_schedule("legacy-1").await.unwrap();
        assert!(matches!(
            schedule.trigger,
            ScheduleTrigger::Interval {
                every_seconds: 3600,
                ..
            }
        ));
        assert_eq!(schedule.state.next_fire_at, Some(next_run_at));
        let legacy_without_next = store.get_schedule("legacy-2").await.unwrap();
        assert!(!legacy_without_next.enabled);
        assert_eq!(
            legacy_without_next.state.last_scheduled_at,
            Some(next_run_at)
        );
        assert_eq!(legacy_without_next.state.next_fire_at, Some(now));
        let legacy_out_of_range = store.get_schedule("legacy-3").await.unwrap();
        assert_eq!(legacy_out_of_range.derived_anchor_at(), Some(now));

        let path = store.index_path();
        let original = fs::read(path).await.unwrap();
        let backup = dir.path().join("saved-schedules.json");
        // Force the atomic replacement to fail after the candidate is prepared.
        fs::rename(path, &backup).await.unwrap();
        fs::create_dir(path).await.unwrap();
        let error = store
            .patch_interval_period("legacy-1", 2700)
            .await
            .unwrap_err();
        assert!(error.raw_os_error().is_some(), "{error}");
        assert_eq!(store.get_schedule("legacy-1").await, Some(schedule.clone()));
        assert_eq!(fs::read(&backup).await.unwrap(), original);
        fs::remove_dir(path).await.unwrap();
        fs::rename(&backup, path).await.unwrap();

        let edited = store
            .patch_interval_period("legacy-1", 2700)
            .await
            .unwrap()
            .unwrap();
        let anchor = next_run_at - Duration::hours(1);
        assert_eq!(
            edited.trigger,
            ScheduleTrigger::legacy_interval(2700, Some(anchor))
        );
        let next = edited.state.next_fire_at.unwrap();
        assert!(next > edited.updated_at);
        assert_eq!(next.signed_duration_since(anchor).num_seconds() % 2700, 0);
        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        assert_eq!(reopened.get_schedule("legacy-1").await, Some(edited));
        assert_eq!(
            reopened.get_schedule("legacy-2").await,
            Some(legacy_without_next)
        );
    }

    #[tokio::test]
    async fn create_schedule_with_definition_persists_interval_trigger_metadata() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule_with_definition(
                "interval".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Interval {
                        every_seconds: 300,
                        anchor_at: None,
                    }),
                    timezone: Some("Asia/Shanghai".to_string()),
                    misfire_policy: Some(MisFirePolicy::RunOnce),
                    overlap_policy: Some(OverlapPolicy::QueueOne),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert!(matches!(
            created.trigger,
            ScheduleTrigger::Interval {
                every_seconds: 300,
                ..
            }
        ));
        assert_eq!(created.timezone.as_deref(), Some("Asia/Shanghai"));
        assert_eq!(created.misfire_policy, MisFirePolicy::RunOnce);
        assert_eq!(created.overlap_policy, OverlapPolicy::QueueOne);
    }

    #[tokio::test]
    async fn schedule_project_identity_survives_store_restart() {
        let dir = tempdir().unwrap();
        let project_id: bamboo_domain::ProjectId = "project-scheduled".parse().unwrap();
        let schedule_id = {
            let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
            store
                .create_schedule(
                    "project schedule".to_string(),
                    ScheduleTrigger::Interval {
                        every_seconds: 300,
                        anchor_at: None,
                    },
                    true,
                    ScheduleRunConfig {
                        project_id: Some(project_id.clone()),
                        ..ScheduleRunConfig::default()
                    },
                )
                .await
                .unwrap()
                .id
        };

        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let persisted = reopened.get_schedule(&schedule_id).await.unwrap();
        assert_eq!(persisted.run_config.project_id, Some(project_id));
    }

    #[tokio::test]
    async fn mixed_patch_updates_schedule_name_and_interval_trigger_metadata() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule(
                "interval".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 300,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();

        let patched = store
            .patch_schedule_with_definition(
                &created.id,
                Some("renamed interval".into()),
                None,
                None,
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Interval {
                        every_seconds: 600,
                        anchor_at: None,
                    }),
                    timezone: Some("UTC".to_string()),
                    misfire_policy: Some(MisFirePolicy::CatchUpAll),
                    overlap_policy: Some(OverlapPolicy::Skip),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(patched.name, "renamed interval");
        assert!(matches!(
            patched.trigger,
            ScheduleTrigger::Interval {
                every_seconds: 600,
                ..
            }
        ));
        assert_eq!(patched.timezone.as_deref(), Some("UTC"));
        assert_eq!(patched.misfire_policy, MisFirePolicy::CatchUpAll);
        assert_eq!(patched.overlap_policy, OverlapPolicy::Skip);
    }

    #[tokio::test]
    async fn rename_preserves_due_schedule_and_can_retry_after_failed_save() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let due_at = Utc::now() - Duration::minutes(30);
        let id = store
            .create_schedule(
                "recurring task".into(),
                ScheduleTrigger::legacy_interval(3600, Some(due_at)),
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap()
            .id;
        let due = store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&id).unwrap();
                entry.created_at = due_at;
                entry.updated_at = due_at;
                entry.state.next_fire_at = Some(due_at);
                Ok(entry.clone())
            })
            .await
            .unwrap();
        let index_path = store.index_path();
        let saved = fs::read(index_path).await.unwrap();
        let index_updated_at = store.index.read().await.updated_at;
        let backup = dir.path().join("saved-schedules.json");
        let new_name = "renamed recurring task";
        let rename = || store.patch_schedule(&id, Some(new_name.into()), None, None, None);

        // The staged publication cannot replace an existing directory.
        fs::rename(index_path, &backup).await.unwrap();
        fs::create_dir(index_path).await.unwrap();
        let error = rename().await.unwrap_err();
        assert!(error.raw_os_error().is_some(), "{error}");
        assert_eq!(store.get_schedule(&id).await, Some(due.clone()));
        assert_eq!(store.index.read().await.updated_at, index_updated_at);
        assert_eq!(fs::read(&backup).await.unwrap(), saved);

        fs::remove_dir(index_path).await.unwrap();
        fs::rename(&backup, index_path).await.unwrap();
        let renamed = rename().await.unwrap().unwrap();
        assert_ne!(renamed.updated_at, due.updated_at);
        let expected = ScheduleEntry {
            name: new_name.into(),
            updated_at: renamed.updated_at,
            ..due
        };
        assert_eq!(renamed, expected);

        let published = fs::read(index_path).await.unwrap();
        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        assert_eq!(reopened.get_schedule(&id).await, Some(expected.clone()));
        assert_eq!(rename().await.unwrap(), Some(expected));
        assert_eq!(fs::read(index_path).await.unwrap(), published);
    }

    fn assert_patch_rejection(error: io::Error, expected: SchedulePatchRejection) {
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error
                .get_ref()
                .and_then(|cause| cause.downcast_ref::<SchedulePatchRejection>()),
            Some(&expected)
        );
    }

    #[tokio::test]
    async fn failed_schedule_toggle_save_leaves_live_state_for_the_same_request_to_retry() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let created = store
            .create_schedule(
                "scheduled task".into(),
                ScheduleTrigger::Once {
                    at: Utc::now() + Duration::hours(1),
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();
        let id = &created.id;
        let index_path = store.index_path();
        let saved = fs::read(index_path).await.unwrap();
        let index_updated_at = store.index.read().await.updated_at;
        let backup = dir.path().join("saved-schedules.json");

        // A file cannot replace this directory, although the staged file can be written.
        fs::rename(index_path, &backup).await.unwrap();
        fs::create_dir(index_path).await.unwrap();
        let error = store
            .patch_schedule(id, None, Some(false), None, None)
            .await
            .unwrap_err();
        assert!(error.raw_os_error().is_some(), "{error}");
        assert_eq!(store.get_schedule(id).await, Some(created.clone()));
        assert_eq!(store.index.read().await.updated_at, index_updated_at);
        assert_eq!(fs::read(&backup).await.unwrap(), saved);

        fs::remove_dir(index_path).await.unwrap();
        fs::rename(&backup, index_path).await.unwrap();
        let disabled = store
            .patch_schedule(id, None, Some(false), None, None)
            .await
            .unwrap()
            .unwrap();
        assert!(!disabled.enabled);
        assert_eq!(disabled.state, created.state);
        let published = fs::read(index_path).await.unwrap();
        assert_ne!(published, saved);

        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        assert_eq!(reopened.get_schedule(id).await, Some(disabled.clone()));
        assert_eq!(
            reopened.index.read().await.updated_at,
            store.index.read().await.updated_at
        );
        assert_eq!(
            reopened
                .patch_schedule(id, None, Some(false), None, None)
                .await
                .unwrap(),
            Some(disabled)
        );
        assert_eq!(fs::read(index_path).await.unwrap(), published);
    }

    #[tokio::test]
    async fn enabled_only_patch_preserves_expired_once_and_ended_interval() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let now = Utc::now();
        let future = now + Duration::hours(1);
        let past = now - Duration::hours(1);
        let once = store
            .create_schedule(
                "once".into(),
                ScheduleTrigger::Once { at: future },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();
        let interval = store
            .create_schedule_with_definition(
                "interval".into(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::legacy_interval(300, Some(future))),
                    end_at: Some(future + Duration::minutes(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // Put both saved schedules past their window without running a tick.
        store
            .update_index(|index| {
                let once_entry = index.schedules.get_mut(&once.id).unwrap();
                once_entry.trigger = ScheduleTrigger::Once { at: past };
                let interval_entry = index.schedules.get_mut(&interval.id).unwrap();
                interval_entry.trigger = ScheduleTrigger::legacy_interval(300, Some(past));
                interval_entry.end_at = Some(past + Duration::minutes(10));
                for id in [&once.id, &interval.id] {
                    let entry = index.schedules.get_mut(id).unwrap();
                    entry.created_at = past - Duration::minutes(10);
                    entry.updated_at = entry.created_at;
                    entry.state.next_fire_at = Some(past);
                }
                Ok(())
            })
            .await
            .unwrap();

        for id in [&once.id, &interval.id] {
            let mut expected = store.get_schedule(id).await.unwrap();
            let disabled = store
                .patch_schedule(id, None, Some(false), None, None)
                .await
                .unwrap()
                .unwrap();
            expected.enabled = false;
            expected.updated_at = disabled.updated_at;
            assert_eq!(disabled, expected);

            let saved = fs::read(store.index_path()).await.unwrap();
            assert_eq!(
                store
                    .patch_schedule(id, None, Some(false), None, None)
                    .await
                    .unwrap(),
                Some(disabled.clone())
            );
            assert_patch_rejection(
                store
                    .patch_schedule(id, None, Some(true), None, None)
                    .await
                    .unwrap_err(),
                SchedulePatchRejection::NoFutureOccurrence,
            );
            assert_eq!(store.get_schedule(id).await, Some(disabled.clone()));
            let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
            assert_eq!(reopened.get_schedule(id).await, Some(disabled));
            assert_eq!(fs::read(store.index_path()).await.unwrap(), saved);
        }
    }

    #[tokio::test]
    async fn enabling_recurring_schedule_advances_saved_due_time_only_on_transition() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let anchor = Utc::now() - Duration::minutes(30);
        let trigger = ScheduleTrigger::legacy_interval(3600, Some(anchor));
        let created = store
            .create_schedule(
                "recurring".into(),
                trigger,
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();
        let due = store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.next_fire_at = Some(anchor);
                Ok(entry.clone())
            })
            .await
            .unwrap();
        let saved = fs::read(store.index_path()).await.unwrap();
        let id = &created.id;
        assert_eq!(
            store
                .patch_schedule(id, None, Some(true), None, None)
                .await
                .unwrap(),
            Some(due)
        );
        assert_eq!(fs::read(store.index_path()).await.unwrap(), saved);
        let mut disabled = store
            .patch_schedule(id, None, Some(false), None, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(disabled.state.next_fire_at, Some(anchor));

        let reenabled = store
            .patch_schedule(id, None, Some(true), None, None)
            .await
            .unwrap()
            .unwrap();
        disabled.enabled = true;
        disabled.state.next_fire_at = Some(anchor + Duration::hours(1));
        disabled.updated_at = reenabled.updated_at;
        assert_eq!(reenabled, disabled);
        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        assert_eq!(reopened.get_schedule(id).await, Some(reenabled));
    }

    #[tokio::test]
    async fn enabled_only_patch_preserves_an_existing_inclusive_point_window() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let at = Utc::now() + Duration::hours(1);
        let created = store
            .create_schedule_with_definition(
                "point window".into(),
                false,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::legacy_interval(300, Some(at))),
                    start_at: Some(at),
                    end_at: Some(at),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let resumed = store
            .patch_schedule(&created.id, None, Some(true), None, None)
            .await
            .unwrap()
            .unwrap();
        assert!(resumed.enabled);
        assert_eq!(resumed.start_at, Some(at));
        assert_eq!(resumed.end_at, Some(at));
        assert_eq!(resumed.state.next_fire_at, Some(at));
    }

    #[tokio::test]
    async fn exhausted_recurring_schedule_keeps_no_next_fire_on_toggle_and_reload() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let first_at = Utc::now() + Duration::hours(1);
        let created = store
            .create_schedule_with_definition(
                "finite interval".into(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::legacy_interval(300, Some(first_at))),
                    end_at: Some(first_at + Duration::seconds(30)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(first_at, engine.as_ref())
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].scheduled_for, first_at);
        let id = &created.id;
        let exhausted = store.get_schedule(id).await.unwrap();
        assert!(!exhausted.enabled);
        assert_eq!(exhausted.state.next_fire_at, None);
        assert_eq!(exhausted.state.last_scheduled_at, Some(first_at));
        let records = store.list_run_records_for_schedule(id).await;
        let saved = fs::read(store.index_path()).await.unwrap();

        assert_eq!(
            store
                .patch_schedule(id, None, Some(false), None, None)
                .await
                .unwrap(),
            Some(exhausted.clone())
        );
        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        assert_eq!(reopened.get_schedule(id).await, Some(exhausted));
        assert_eq!(reopened.list_run_records_for_schedule(id).await, records);
        assert_eq!(fs::read(store.index_path()).await.unwrap(), saved);
    }

    #[tokio::test]
    async fn rejected_merged_definition_preserves_live_entry_and_index_bytes() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let start = Utc::now() + Duration::hours(1);
        let created = store
            .create_schedule_with_definition(
                "interval".into(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::legacy_interval(300, Some(start))),
                    start_at: Some(start),
                    end_at: Some(start + Duration::hours(1)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let saved = fs::read(store.index_path()).await.unwrap();
        for (definition, rejection) in [
            (
                ScheduleDefinitionChanges {
                    end_at: Some(start),
                    ..Default::default()
                },
                SchedulePatchRejection::InvalidWindow,
            ),
            (
                ScheduleDefinitionChanges {
                    end_at: Some(start - Duration::seconds(1)),
                    ..Default::default()
                },
                SchedulePatchRejection::InvalidWindow,
            ),
            (
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Once {
                        at: start + Duration::hours(2),
                    }),
                    ..Default::default()
                },
                SchedulePatchRejection::NoFutureOccurrence,
            ),
        ] {
            assert_patch_rejection(
                store
                    .patch_schedule_with_definition(
                        &created.id,
                        Some("unapplied name".into()),
                        Some(false),
                        Some(ScheduleRunConfig {
                            task_message: Some("unapplied task".into()),
                            ..Default::default()
                        }),
                        definition,
                    )
                    .await
                    .unwrap_err(),
                rejection,
            );
            assert_eq!(store.get_schedule(&created.id).await, Some(created.clone()));
            assert_eq!(fs::read(store.index_path()).await.unwrap(), saved);
        }
    }

    #[tokio::test]
    async fn claim_due_runs_with_engine_uses_runtime_adapter_for_interval_trigger() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let now = DateTime::parse_from_rfc3339("2026-04-04T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let created = store
            .create_schedule_with_definition(
                "interval".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Interval {
                        every_seconds: 300,
                        anchor_at: Some(now - Duration::seconds(300)),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.next_fire_at = Some(now);
                Ok(())
            })
            .await
            .unwrap();

        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(now, engine.as_ref())
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.last_scheduled_at, Some(now));
        assert_eq!(
            updated.state.next_fire_at,
            Some(now + Duration::seconds(300))
        );
    }

    #[tokio::test]
    async fn create_schedule_with_definition_initializes_monthly_next_run() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule_with_definition(
                "monthly".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Monthly {
                        days: vec![1, 15],
                        hour: 9,
                        minute: 0,
                        second: 0,
                    }),
                    timezone: Some("UTC".to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert!(matches!(
            created.trigger,
            ScheduleTrigger::Monthly {
                days,
                hour: 9,
                minute: 0,
                second: 0
            } if days == vec![1, 15]
        ));
        assert!(created
            .state
            .next_fire_at
            .is_some_and(|next| next > created.created_at));
    }

    #[tokio::test]
    async fn create_schedule_with_definition_initializes_once_next_run_at_trigger_instant() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let at = Utc::now() + Duration::seconds(600);
        let created = store
            .create_schedule_with_definition(
                "once".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Once { at }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert!(matches!(created.trigger, ScheduleTrigger::Once { at: t } if t == at));
        assert_eq!(created.state.next_fire_at, Some(at));
    }

    #[tokio::test]
    async fn claimed_once_run_does_not_produce_a_second_due_run() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let at = Utc::now() + Duration::seconds(600);
        let created = store
            .create_schedule_with_definition(
                "once".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Once { at }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(created.state.next_fire_at, Some(at));

        let engine = default_trigger_engine();

        // Not due yet: nothing is claimed before `at`.
        let claimed = store
            .claim_due_runs_with_engine(at - Duration::seconds(1), engine.as_ref())
            .await
            .unwrap();
        assert!(claimed.is_empty());

        // Due: the single occurrence is claimed exactly once, and the
        // schedule terminates (no next fire, disabled).
        let claimed = store
            .claim_due_runs_with_engine(at, engine.as_ref())
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].scheduled_for, at);

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.next_fire_at, None);
        assert!(!updated.enabled);

        // Subsequent ticks never claim the fired one-shot again.
        let claimed = store
            .claim_due_runs_with_engine(at + Duration::seconds(60), engine.as_ref())
            .await
            .unwrap();
        assert!(claimed.is_empty());
        let claimed = store
            .claim_due_runs_with_engine(at + Duration::seconds(3600), engine.as_ref())
            .await
            .unwrap();
        assert!(claimed.is_empty());
    }

    #[tokio::test]
    async fn fired_once_schedule_is_not_rearmed_on_reload() {
        let dir = tempdir().unwrap();
        let at = Utc::now() + Duration::seconds(600);
        let created_id;
        {
            let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
            let created = store
                .create_schedule_with_definition(
                    "once".to_string(),
                    true,
                    ScheduleRunConfig::default(),
                    ScheduleDefinitionChanges {
                        trigger: Some(ScheduleTrigger::Once { at }),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            created_id = created.id.clone();

            let engine = default_trigger_engine();
            let claimed = store
                .claim_due_runs_with_engine(at, engine.as_ref())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
        }

        // Reload from disk: the load-time backfill must not re-arm the fired
        // one-shot (`next_fire_at: None` is its terminal state).
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let reloaded = store.get_schedule(&created_id).await.unwrap();
        assert_eq!(reloaded.state.next_fire_at, None);
        assert!(!reloaded.enabled);

        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(at + Duration::seconds(60), engine.as_ref())
            .await
            .unwrap();
        assert!(claimed.is_empty());
    }

    #[tokio::test]
    async fn consumed_once_cannot_be_enabled_with_the_same_future_definition() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let at = Utc::now() + Duration::hours(1);
        let trigger = ScheduleTrigger::Once { at };
        let created = store
            .create_schedule(
                "once".into(),
                trigger.clone(),
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();
        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(at, engine.as_ref())
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].scheduled_for, at);
        let id = &created.id;
        let consumed = store.get_schedule(id).await.unwrap();
        assert!(!consumed.enabled);
        assert_eq!(consumed.state.next_fire_at, None);
        let saved = fs::read(store.index_path()).await.unwrap();
        assert!(Utc::now() < at);

        for same_trigger in [None, Some(trigger)] {
            assert_patch_rejection(
                store
                    .patch_schedule(id, None, Some(true), same_trigger, None)
                    .await
                    .unwrap_err(),
                SchedulePatchRejection::NoFutureOccurrence,
            );
            assert_eq!(store.get_schedule(id).await, Some(consumed.clone()));
            assert_eq!(fs::read(store.index_path()).await.unwrap(), saved);
        }

        let new_at = at + Duration::hours(1);
        let rescheduled = store
            .patch_schedule(
                id,
                None,
                Some(true),
                Some(ScheduleTrigger::Once { at: new_at }),
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(rescheduled.enabled);
        assert_eq!(rescheduled.state.next_fire_at, Some(new_at));
        assert_eq!(
            rescheduled.state.last_scheduled_at,
            consumed.state.last_scheduled_at
        );
        assert_eq!(store.list_run_records_for_schedule(id).await.len(), 1);
    }

    #[tokio::test]
    async fn misfire_skip_does_not_dispatch_run() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let now = DateTime::parse_from_rfc3339("2026-04-04T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let created = store
            .create_schedule_with_definition(
                "skip".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Interval {
                        every_seconds: 300,
                        anchor_at: None,
                    }),
                    misfire_policy: Some(MisFirePolicy::Skip),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.next_fire_at = Some(now - Duration::seconds(900));
                Ok(())
            })
            .await
            .unwrap();

        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(now, engine.as_ref())
            .await
            .unwrap();
        assert!(claimed.is_empty());

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.last_scheduled_at, Some(now));
        assert!(updated.state.next_fire_at.is_some_and(|next| next > now));
        assert_eq!(updated.state.queued_run_count, 0);
    }

    #[tokio::test]
    async fn overlap_skip_does_not_dispatch_when_running() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let now = DateTime::parse_from_rfc3339("2026-04-04T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let created = store
            .create_schedule_with_definition(
                "skip-overlap".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Interval {
                        every_seconds: 300,
                        anchor_at: None,
                    }),
                    overlap_policy: Some(OverlapPolicy::Skip),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.next_fire_at = Some(now);
                entry.state.running_run_count = 1;
                Ok(())
            })
            .await
            .unwrap();

        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(now, engine.as_ref())
            .await
            .unwrap();
        assert!(claimed.is_empty());

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.running_run_count, 1);
        assert!(updated.state.next_fire_at.is_some_and(|next| next > now));
        assert_eq!(updated.state.queued_run_count, 0);
    }

    #[tokio::test]
    async fn overlap_queue_one_does_not_add_more_than_one_pending_run() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let now = DateTime::parse_from_rfc3339("2026-04-04T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let created = store
            .create_schedule_with_definition(
                "queue-one".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Interval {
                        every_seconds: 300,
                        anchor_at: None,
                    }),
                    overlap_policy: Some(OverlapPolicy::QueueOne),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.next_fire_at = Some(now);
                entry.state.queued_run_count = 1;
                Ok(())
            })
            .await
            .unwrap();

        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(now, engine.as_ref())
            .await
            .unwrap();
        assert!(claimed.is_empty());

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.queued_run_count, 1);
    }

    #[tokio::test]
    async fn overlap_queue_one_limits_catch_up_to_single_pending_run() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let now = DateTime::parse_from_rfc3339("2026-04-04T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let created = store
            .create_schedule_with_definition(
                "queue-one-catchup".to_string(),
                true,
                ScheduleRunConfig::default(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::Interval {
                        every_seconds: 300,
                        anchor_at: None,
                    }),
                    misfire_policy: Some(MisFirePolicy::CatchUpAll),
                    overlap_policy: Some(OverlapPolicy::QueueOne),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.next_fire_at = Some(now - Duration::seconds(900));
                Ok(())
            })
            .await
            .unwrap();

        let engine = default_trigger_engine();
        let claimed = store
            .claim_due_runs_with_engine(now, engine.as_ref())
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.queued_run_count, 1);
        assert!(updated.state.next_fire_at.is_some_and(|next| next > now));
    }

    #[tokio::test]
    async fn terminal_marker_retires_the_remaining_final_catch_up_batch() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let schedule = store
            .create_schedule_with_definition(
                "watch".into(),
                true,
                stop_config(),
                ScheduleDefinitionChanges {
                    trigger: Some(ScheduleTrigger::legacy_interval(60, None)),
                    misfire_policy: Some(MisFirePolicy::CatchUpAll),
                    overlap_policy: Some(OverlapPolicy::Allow),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let id = &schedule.id;
        let due = schedule.state.next_fire_at.unwrap();
        let now = due + Duration::seconds(125);
        store
            .update_index(|index| {
                index.schedules.get_mut(id).unwrap().end_at = Some(now + Duration::seconds(5));
                Ok(())
            })
            .await
            .unwrap();
        let runs = store.claim_due_runs(now).await.unwrap();
        assert_eq!(runs.len(), 3);
        assert!(!store.get_schedule(id).await.unwrap().enabled);
        assert!(store
            .start_chat_occurrence(id, &runs[0].run_id, true)
            .await
            .unwrap());
        assert!(store
            .finish_chat_occurrence(id, &runs[0].run_id, ScheduleRunStatus::Success, true)
            .await
            .unwrap());
        for run in &runs[1..] {
            assert!(!store
                .start_chat_occurrence(id, &run.run_id, true)
                .await
                .unwrap());
            assert_eq!(
                store.get_run_record(&run.run_id).await.unwrap().status,
                ScheduleRunStatus::Skipped
            );
        }
        assert_eq!(
            store.get_schedule(id).await.unwrap().state.queued_run_count,
            0
        );
    }

    #[tokio::test]
    async fn failed_start_does_not_leave_a_running_occurrence() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let entry = store
            .create_schedule(
                "watch".into(),
                ScheduleTrigger::legacy_interval(60, None),
                true,
                stop_config(),
            )
            .await
            .unwrap();
        let id = &entry.id;
        let run = store
            .claim_due_runs(entry.state.next_fire_at.unwrap())
            .await
            .unwrap()
            .pop()
            .unwrap();
        let backup = dir.path().join("original");
        std::fs::rename(&store.index_path, &backup).unwrap();
        std::fs::create_dir(&store.index_path).unwrap();
        assert!(store
            .start_chat_occurrence(id, &run.run_id, true)
            .await
            .is_err());
        assert_eq!(
            store
                .get_schedule(id)
                .await
                .unwrap()
                .state
                .running_run_count,
            0
        );
        assert_eq!(
            store.get_run_record(&run.run_id).await.unwrap().status,
            ScheduleRunStatus::Queued
        );
        std::fs::remove_dir(&store.index_path).unwrap();
        std::fs::rename(backup, &store.index_path).unwrap();
        store
            .mark_run_dequeued_without_start(id, &run.run_id, Some("schedule_start_failed".into()))
            .await
            .unwrap();
        assert_eq!(
            store.get_run_record(&run.run_id).await.unwrap().status,
            ScheduleRunStatus::Missed
        );
        assert_eq!(
            store.get_schedule(id).await.unwrap().state.queued_run_count,
            0
        );
    }

    fn stop_config() -> ScheduleRunConfig {
        ScheduleRunConfig {
            task_message: Some("Watch until done".into()),
            auto_execute: true,
            terminal_marker: Some("ALL_DONE: yes".into()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn terminal_marker_stops_recurrence_and_skips_queued_runs_across_reload() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let schedule = store
            .create_schedule(
                "watch".into(),
                ScheduleTrigger::legacy_interval(60, None),
                true,
                stop_config(),
            )
            .await
            .unwrap();
        let id = &schedule.id;
        let due = schedule.state.next_fire_at.unwrap();
        let run = store.claim_due_runs(due).await.unwrap().pop().unwrap();
        assert!(store
            .start_chat_occurrence(id, &run.run_id, true)
            .await
            .unwrap());
        let queued = store.create_run_now(id).await.unwrap().unwrap();
        assert!(store
            .finish_chat_occurrence(id, &run.run_id, ScheduleRunStatus::Success, true)
            .await
            .unwrap());
        assert!(!store
            .start_chat_occurrence(id, &queued.run_id, true)
            .await
            .unwrap());
        let stopped = store.get_run_record(&run.run_id).await.unwrap();
        assert_eq!(stopped.status, ScheduleRunStatus::Success);
        assert_eq!(
            stopped.outcome_reason.as_deref(),
            Some(TERMINAL_MARKER_MATCHED)
        );
        assert!(stopped.terminal_marker.is_none());
        assert_eq!(
            store.get_run_record(&queued.run_id).await.unwrap().status,
            ScheduleRunStatus::Skipped
        );
        drop(store);
        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let entry = reopened.get_schedule(id).await.unwrap();
        assert!(!entry.enabled);
        assert!(entry.state.next_fire_at.is_none());
        assert_eq!(entry.state.total_success_count, 1);
        assert_eq!(entry.state.queued_run_count, 0);
        assert_eq!(entry.state.running_run_count, 0);
        assert!(reopened
            .claim_due_runs(due + Duration::hours(1))
            .await
            .unwrap()
            .is_empty());
        let enabled = reopened
            .patch_schedule(id, None, Some(true), None, None)
            .await
            .unwrap()
            .unwrap();
        assert!(enabled.enabled && enabled.state.next_fire_at.is_some());
    }

    #[tokio::test]
    async fn terminal_marker_requires_success_and_an_unchanged_opt_in() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let entry = store
            .create_schedule(
                "watch".into(),
                ScheduleTrigger::legacy_interval(60, None),
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();
        let id = &entry.id;
        let old = store.create_run_now(id).await.unwrap().unwrap();
        store.mark_run_started(id, &old.run_id).await.unwrap();
        store
            .patch_schedule(id, None, None, None, Some(stop_config()))
            .await
            .unwrap()
            .unwrap();
        assert!(!store
            .finish_chat_occurrence(id, &old.run_id, ScheduleRunStatus::Success, true)
            .await
            .unwrap());
        for (status, matched) in [
            (ScheduleRunStatus::Failed, true),
            (ScheduleRunStatus::Cancelled, true),
            (ScheduleRunStatus::Success, false),
        ] {
            let claim = store.create_run_now(id).await.unwrap().unwrap();
            store.mark_run_started(id, &claim.run_id).await.unwrap();
            assert!(!store
                .finish_chat_occurrence(id, &claim.run_id, status, matched)
                .await
                .unwrap());
            assert!(store.get_schedule(id).await.unwrap().enabled);
        }
        let stale = store.create_run_now(id).await.unwrap().unwrap();
        store.mark_run_started(id, &stale.run_id).await.unwrap();
        store
            .patch_task_prompt(id, "Updated work".into())
            .await
            .unwrap()
            .unwrap();
        assert!(!store
            .finish_chat_occurrence(id, &stale.run_id, ScheduleRunStatus::Success, true)
            .await
            .unwrap());
        let entry = store.get_schedule(id).await.unwrap();
        assert!(entry.enabled && entry.state.next_fire_at.is_some());
    }

    #[tokio::test]
    async fn mark_run_terminal_records_success_accounting() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule(
                "success".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.running_run_count = 1;
                entry.state.consecutive_failures = 2;
                Ok(())
            })
            .await
            .unwrap();

        store
            .mark_run_terminal(&created.id, "run-success", ScheduleRunStatus::Success, None)
            .await
            .unwrap();

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.running_run_count, 0);
        assert!(updated.state.last_finished_at.is_some());
        assert!(updated.state.last_success_at.is_some());
        assert_eq!(updated.state.total_run_count, 1);
        assert_eq!(updated.state.total_success_count, 1);
        assert_eq!(updated.state.total_failure_count, 0);
        assert_eq!(updated.state.consecutive_failures, 0);
    }

    #[tokio::test]
    async fn mark_run_terminal_records_failure_accounting() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule(
                "failure".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.running_run_count = 1;
                Ok(())
            })
            .await
            .unwrap();

        store
            .mark_run_terminal(&created.id, "run-failed", ScheduleRunStatus::Failed, None)
            .await
            .unwrap();
        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.running_run_count = 1;
                Ok(())
            })
            .await
            .unwrap();
        store
            .mark_run_terminal(
                &created.id,
                "run-cancelled",
                ScheduleRunStatus::Cancelled,
                None,
            )
            .await
            .unwrap();

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.running_run_count, 0);
        assert!(updated.state.last_finished_at.is_some());
        assert!(updated.state.last_failure_at.is_some());
        assert_eq!(updated.state.total_run_count, 2);
        assert_eq!(updated.state.total_success_count, 0);
        assert_eq!(updated.state.total_failure_count, 2);
        assert_eq!(updated.state.consecutive_failures, 2);
    }

    #[tokio::test]
    async fn mark_run_dequeued_without_start_counts_missed_occurrence() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule(
                "missed".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();

        store
            .update_index(|index| {
                let entry = index.schedules.get_mut(&created.id).unwrap();
                entry.state.queued_run_count = 1;
                Ok(())
            })
            .await
            .unwrap();

        store
            .mark_run_dequeued_without_start(&created.id, "run-missed", None)
            .await
            .unwrap();

        let updated = store.get_schedule(&created.id).await.unwrap();
        assert_eq!(updated.state.queued_run_count, 0);
        assert_eq!(updated.state.total_missed_count, 1);
        let record = store
            .get_run_record("run-missed")
            .await
            .expect("run record should be created for missed dequeue");
        assert_eq!(record.status, ScheduleRunStatus::Missed);
        assert!(record.completed_at.is_some());
    }

    #[tokio::test]
    async fn create_run_now_persists_queued_run_record() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule(
                "run-now".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();

        let claimed = store
            .create_run_now(&created.id)
            .await
            .unwrap()
            .expect("run descriptor should be created");

        let record = store
            .get_run_record(&claimed.run_id)
            .await
            .expect("queued run record should exist");
        assert_eq!(record.schedule_id, created.id);
        assert_eq!(record.status, ScheduleRunStatus::Queued);
        assert_eq!(record.claimed_at, claimed.claimed_at);
        assert_eq!(record.scheduled_for, claimed.scheduled_for);
        assert!(!claimed.was_catch_up);
    }

    #[tokio::test]
    async fn validated_run_now_rechecks_the_complete_config_under_the_write_lock() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let created = store
            .create_schedule(
                "run-now-config-cas".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig {
                    workspace_path: Some("/validated/workspace".to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let validated = created.run_config.clone();

        store
            .patch_schedule_with_definition(
                &created.id,
                None,
                None,
                Some(ScheduleRunConfig {
                    workspace_path: Some("/concurrently/replaced".to_string()),
                    ..Default::default()
                }),
                ScheduleDefinitionChanges::default(),
            )
            .await
            .unwrap()
            .expect("schedule remains");

        assert!(store
            .create_run_now_if_config(&created.id, &validated)
            .await
            .unwrap()
            .is_none());
        assert!(store
            .list_run_records_for_schedule(&created.id)
            .await
            .is_empty());
    }

    #[tokio::test]
    async fn project_scoped_mutations_recheck_scope_under_the_write_lock() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let owner = ProjectId::parse("project-owner").unwrap();
        let foreign = ProjectId::parse("project-foreign").unwrap();
        let schedule = store
            .create_schedule(
                "owned".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig {
                    project_id: Some(owner.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let patched = store
            .patch_schedule_with_definition_in_project(
                &schedule.id,
                Some("foreign mutation".to_string()),
                Some(false),
                None,
                ScheduleDefinitionChanges::default(),
                Some(&foreign),
            )
            .await
            .unwrap();
        assert!(patched.is_none());
        assert!(store
            .create_run_now_in_project(&schedule.id, Some(&foreign))
            .await
            .unwrap()
            .is_none());
        assert!(!store
            .delete_schedule_in_project(&schedule.id, Some(&foreign))
            .await
            .unwrap());

        let unchanged = store.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(unchanged.name, "owned");
        assert!(unchanged.enabled);
        assert_eq!(unchanged.run_config.project_id.as_ref(), Some(&owner));
        assert!(store
            .list_run_records_for_schedule(&schedule.id)
            .await
            .is_empty());
    }

    #[tokio::test]
    async fn mark_run_started_and_terminal_updates_run_record_fields() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule(
                "run-record-lifecycle".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();

        let claimed = store
            .create_run_now(&created.id)
            .await
            .unwrap()
            .expect("run descriptor should be created");

        store
            .mark_run_started(&created.id, &claimed.run_id)
            .await
            .unwrap();
        store
            .bind_run_session(&created.id, &claimed.run_id, "session-1")
            .await
            .unwrap();
        store
            .mark_run_terminal(
                &created.id,
                &claimed.run_id,
                ScheduleRunStatus::Success,
                Some("ok".to_string()),
            )
            .await
            .unwrap();

        let record = store
            .get_run_record(&claimed.run_id)
            .await
            .expect("run record should exist");
        assert_eq!(record.status, ScheduleRunStatus::Success);
        assert!(record.started_at.is_some());
        assert!(record.completed_at.is_some());
        assert_eq!(record.session_id.as_deref(), Some("session-1"));
        assert!(record.dispatch_lag_ms.is_some());
        assert!(record.execution_duration_ms.is_some());
        assert_eq!(record.outcome_reason.as_deref(), Some("ok"));
    }

    #[tokio::test]
    async fn delete_schedule_removes_associated_run_records() {
        let dir = tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();

        let created = store
            .create_schedule(
                "cleanup-history".to_string(),
                ScheduleTrigger::Interval {
                    every_seconds: 60,
                    anchor_at: None,
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();

        let other = store
            .create_schedule(
                "other-schedule".to_string(),
                created.trigger.clone(),
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();
        let claimed = store
            .create_run_now(&created.id)
            .await
            .unwrap()
            .expect("run descriptor should be created");
        let record = store.get_run_record(&claimed.run_id).await.unwrap();
        assert_eq!(
            store
                .get_public_schedule_run_record(&created.id, &claimed.run_id)
                .await,
            Some(record)
        );
        for wrong_schedule_id in [other.id.as_str(), "missing-schedule"] {
            assert!(store
                .get_public_schedule_run_record(wrong_schedule_id, &claimed.run_id)
                .await
                .is_none());
        }
        assert!(store
            .get_public_schedule_run_record(&created.id, "missing-run")
            .await
            .is_none());

        let deleted = store.delete_schedule(&created.id).await.unwrap();
        assert!(deleted);
        assert!(store.get_run_record(&claimed.run_id).await.is_none());
        assert!(store
            .get_public_schedule_run_record(&created.id, &claimed.run_id)
            .await
            .is_none());
    }
}

#[cfg(test)]
mod workflow_correlation_tests {
    use super::*;

    #[tokio::test]
    async fn workflow_occurrence_dispatches_once_and_failed_correlation_preserves_record() {
        let dir = tempfile::tempdir().unwrap();
        let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        let schedule = store
            .create_schedule(
                "workflow".into(),
                ScheduleTrigger::Once {
                    at: Utc::now() + Duration::hours(1),
                },
                true,
                ScheduleRunConfig::default(),
            )
            .await
            .unwrap();
        let claimed = store.create_run_now(&schedule.id).await.unwrap().unwrap();
        assert!(store
            .start_workflow_occurrence(&schedule.id, &claimed.run_id)
            .await
            .unwrap());
        assert!(!store
            .start_workflow_occurrence(&schedule.id, &claimed.run_id)
            .await
            .unwrap());
        assert_eq!(
            store
                .get_schedule(&schedule.id)
                .await
                .unwrap()
                .state
                .running_run_count,
            1
        );
        let before = store.get_run_record(&claimed.run_id).await.unwrap();
        let index = tokio::fs::read(store.index_path()).await.unwrap();
        tokio::fs::remove_file(store.index_path()).await.unwrap();
        tokio::fs::create_dir(store.index_path()).await.unwrap();
        assert!(store
            .bind_run_workflow(&schedule.id, &claimed.run_id, "workflow-run")
            .await
            .is_err());
        assert_eq!(store.get_run_record(&claimed.run_id).await.unwrap(), before);
        tokio::fs::remove_dir(store.index_path()).await.unwrap();
        tokio::fs::write(store.index_path(), index).await.unwrap();
        store
            .bind_run_workflow(&schedule.id, &claimed.run_id, "workflow-run")
            .await
            .unwrap();
        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        assert_eq!(
            reopened
                .get_run_record(&claimed.run_id)
                .await
                .unwrap()
                .workflow_run_id
                .as_deref(),
            Some("workflow-run")
        );
        store
            .mark_run_terminal(
                &schedule.id,
                &claimed.run_id,
                ScheduleRunStatus::Success,
                None,
            )
            .await
            .unwrap();
        assert!(!store
            .start_workflow_occurrence(&schedule.id, &claimed.run_id)
            .await
            .unwrap());
    }
}
