//! Schedule list and editor state, including independent save generations.
use super::*;

pub struct SchedulesState {
    pub schedules: Vec<Schedule>,
    pub selected: usize,
    pub loading: bool,
    pub error: Option<String>,
    pub(super) catalog_generation: u64,
    pub(super) toggle: ScheduleUpdate<bool>,
    pub(super) toggle_error: Option<(String, String)>,
}

// Each editor owns its own sequence. A late reply for the same row (or
// a reply for a different row at the same generation) must not consume it.
pub(super) struct ScheduleUpdate<T> {
    pub(super) generation: u64,
    pub(super) pending: Option<(String, T)>,
}

impl<T> ScheduleUpdate<T> {
    pub(super) fn new() -> Self {
        Self {
            generation: 0,
            pending: None,
        }
    }

    pub(super) fn start(&mut self, id: &str, expected: T) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        self.pending = Some((id.to_owned(), expected));
        self.generation
    }

    pub(super) fn pending_for(&self, id: &str) -> bool {
        self.pending.as_ref().is_some_and(|(row, _)| row == id)
    }

    pub(super) fn finish(&mut self, generation: u64, id: &str) -> Option<T> {
        if generation != self.generation {
            return None;
        }
        self.pending
            .take_if(|(row, _)| row == id)
            .map(|(_, value)| value)
    }
}

impl ScheduleUpdate<String> {
    /// Ignore an unrelated response before comparing the server echo.
    pub(super) fn finish_text(
        &mut self,
        generation: u64,
        id: &str,
        result: Result<String, String>,
        invalid: &'static str,
    ) -> Option<Result<String, String>> {
        let expected = self.finish(generation, id)?;
        Some(match result {
            Ok(value) if value != expected => Err(invalid.into()),
            other => other,
        })
    }
}

pub(crate) struct ScheduleRename {
    pub(super) schedule_id: String,
    pub(crate) draft: String,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Copy)]
pub(crate) enum ScheduleCadenceKind {
    Interval,
    Clock(ScheduleClockKind),
    OnceAt,
    CronExpression,
}

#[derive(Clone)]
pub(super) enum ScheduleCadenceValue {
    Interval(u64),
    Clock(ScheduleClockKind, ScheduleClockTime),
    OnceAt(DateTime<Utc>),
    CronExpression(String),
}

impl ScheduleCadenceValue {
    // A refresh may have removed this row or changed its trigger. Validate
    // the response even then, and patch only fields owned by this edit.
    pub(super) fn apply_reply(
        self,
        id: &str,
        mut reply: Schedule,
        rows: &mut [Schedule],
    ) -> Result<String, String> {
        let same_id = reply.id == id;
        let mut matching = rows.iter_mut().filter(|row| row.id == id);
        let details = reply.cadence_detail.take();
        let update_details = |row: &mut Schedule| {
            row.cadence_detail = details;
            row.next_run = reply.next_run;
        };
        match self {
            Self::Interval(seconds) => {
                if !same_id || reply.interval_seconds != Some(seconds) {
                    return Err("Invalid schedule interval response".into());
                }
                if let Some(row) = matching.find(|row| row.interval_seconds.is_some()) {
                    row.interval_seconds = Some(seconds);
                    update_details(row);
                }
                Ok("Schedule interval saved".into())
            }
            Self::Clock(kind, time) => {
                let label = kind.label();
                if !same_id || reply.clock_time(kind) != Some(time) {
                    return Err(format!("Invalid {label} time response"));
                }
                if let Some(row) = matching.find(|row| row.clock_time(kind).is_some()) {
                    row.daily_time = reply.daily_time;
                    row.weekly_time = reply.weekly_time;
                    row.monthly_time = reply.monthly_time;
                    row.timezone = reply.timezone;
                    update_details(row);
                }
                Ok(format!("{label} schedule time saved"))
            }
            Self::OnceAt(at) => {
                if !same_id || reply.once_at != Some(at) || reply.next_run != Some(at) {
                    return Err("Invalid Once time response".into());
                }
                if let Some(row) = matching.find(|row| row.once_at.is_some()) {
                    row.once_at = Some(at);
                    row.timezone = reply.timezone;
                    update_details(row);
                }
                Ok("Once schedule time saved".into())
            }
            Self::CronExpression(expression) => {
                if !same_id
                    || reply.cron_expression.as_deref().map(str::trim) != Some(expression.as_str())
                {
                    return Err("Invalid Cron expression response".into());
                }
                if let Some(row) = matching.find(|row| row.cron_expression.is_some()) {
                    row.cron = reply.cron;
                    row.cron_expression = reply.cron_expression;
                    row.timezone = reply.timezone;
                    update_details(row);
                }
                Ok("Cron schedule expression saved".into())
            }
        }
    }
}

const INTERVAL_INPUT_ERROR: &str = "Enter a positive whole number of seconds";
const INTERVAL_TOO_LARGE: &str = "Interval is too large";
pub(super) const SCHEDULE_CLOCK_INPUT_ERROR: &str = "Enter a time in HH:MM or HH:MM:SS format";
pub(super) const SCHEDULE_CRON_INPUT_ERROR: &str = "Enter a Cron expression";

pub(crate) struct ScheduleCadenceEdit {
    pub(super) schedule_id: String,
    pub(crate) kind: ScheduleCadenceKind,
    pub(crate) timezone: Option<String>,
    pub(crate) calendar_days: Option<String>,
    pub(crate) draft: String,
    pub(crate) error: Option<String>,
}

impl ScheduleCadenceEdit {
    pub(super) fn value(&self) -> Result<ScheduleCadenceValue, &'static str> {
        match self.kind {
            ScheduleCadenceKind::Interval if self.draft.bytes().all(|byte| byte == b'0') => {
                Err(INTERVAL_INPUT_ERROR)
            }
            ScheduleCadenceKind::Interval => self
                .draft
                .parse::<u64>()
                .ok()
                .filter(|seconds| is_valid_schedule_interval(*seconds))
                .map(ScheduleCadenceValue::Interval)
                .ok_or(INTERVAL_TOO_LARGE),
            ScheduleCadenceKind::Clock(kind) => parse_schedule_clock(&self.draft)
                .map(|time| ScheduleCadenceValue::Clock(kind, time))
                .ok_or(SCHEDULE_CLOCK_INPUT_ERROR),
            ScheduleCadenceKind::OnceAt => {
                parse_schedule_once_at(&self.draft, Utc::now()).map(ScheduleCadenceValue::OnceAt)
            }
            ScheduleCadenceKind::CronExpression => {
                let expression = self.draft.trim();
                if expression.is_empty() {
                    Err(SCHEDULE_CRON_INPUT_ERROR)
                } else {
                    Ok(ScheduleCadenceValue::CronExpression(expression.to_owned()))
                }
            }
        }
    }

    pub(super) fn push_character(&mut self, character: char) {
        let (allowed, limit, invalid, overflow) = match self.kind {
            ScheduleCadenceKind::Interval => (
                character.is_ascii_digit(),
                Some(20),
                INTERVAL_INPUT_ERROR,
                INTERVAL_TOO_LARGE,
            ),
            ScheduleCadenceKind::Clock(_) => (
                character.is_ascii_digit() || character == ':',
                Some(8),
                SCHEDULE_CLOCK_INPUT_ERROR,
                SCHEDULE_CLOCK_INPUT_ERROR,
            ),
            ScheduleCadenceKind::OnceAt => (
                character.is_ascii_digit() || "-+:TtZz. ".contains(character),
                Some(64),
                SCHEDULE_ONCE_AT_INPUT_ERROR,
                "Once timestamp is too long",
            ),
            ScheduleCadenceKind::CronExpression => (
                valid_cron_editor_character(character),
                None,
                SCHEDULE_CRON_INPUT_ERROR,
                SCHEDULE_CRON_INPUT_ERROR,
            ),
        };
        if !allowed {
            self.error = Some(invalid.into());
        } else if limit.is_some_and(|limit| self.draft.len() >= limit) {
            self.error = Some(overflow.into());
        } else {
            self.draft.push(character);
            self.error = None;
        }
    }
}

pub(super) fn valid_cron_editor_character(character: char) -> bool {
    !character.is_control() || matches!(character, '\t' | '\r' | '\n')
}

pub(crate) struct SchedulePromptEdit {
    pub(super) schedule_id: String,
    pub(crate) textarea: TextArea<'static>,
    pub(crate) error: Option<String>,
}

impl SchedulesState {
    pub fn new() -> Self {
        Self {
            schedules: Vec::new(),
            selected: 0,
            loading: false,
            error: None,
            catalog_generation: 0,
            toggle: ScheduleUpdate::new(),
            toggle_error: None,
        }
    }

    pub(crate) fn has_pending_toggle(&self) -> bool {
        self.toggle.pending.is_some()
    }

    pub(crate) fn toggle_pending_for(&self, id: &str) -> bool {
        self.toggle.pending_for(id)
    }

    pub(crate) fn toggle_error_for(&self, id: &str) -> Option<&str> {
        self.toggle_error
            .as_ref()
            .filter(|(schedule_id, _)| schedule_id == id)
            .map(|(_, error)| error.as_str())
    }

    pub(super) fn install_catalog(&mut self, schedules: Vec<Schedule>) {
        self.selected = self
            .schedules
            .get(self.selected)
            .and_then(|selected| schedules.iter().position(|row| row.id == selected.id))
            .unwrap_or_else(|| self.selected.min(schedules.len().saturating_sub(1)));
        if self
            .toggle_error
            .as_ref()
            .is_some_and(|(id, _)| !schedules.iter().any(|row| row.id == *id))
        {
            self.toggle_error = None;
        }
        self.schedules = schedules;
        self.error = None;
    }
}
