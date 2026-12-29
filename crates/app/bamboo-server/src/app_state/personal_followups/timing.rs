//! Wall clock preferences. Compute the next *future* local slot at every
//! enable/resume. No overdue Schedule entries or startup catch-up runs.
use super::{Error, ReportKind};
use bamboo_domain::{ScheduleTrigger, ScheduleWindow};
use chrono::{DateTime, NaiveTime, Timelike, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    pub(super) timezone: String,
    pub(super) language: String,
    pub(super) morning: Option<String>,
    pub(super) evening: Option<String>,
    pub(super) quiet_from: Option<String>,
    pub(super) quiet_until: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Brief {
    pub(super) at: DateTime<Utc>,
    pub(super) kind: ReportKind,
}

fn parse(value: &str) -> Result<NaiveTime, Error> {
    if value.len() != 5 || !value.is_ascii() || value.as_bytes()[2] != b':' {
        return Err(Error::Invalid);
    }
    NaiveTime::parse_from_str(value, "%H:%M").map_err(|_| Error::Invalid)
}

impl Settings {
    pub(super) fn local(timezone: Option<String>, language: Option<String>) -> Self {
        Self {
            timezone: timezone.unwrap_or_else(|| "UTC".into()),
            language: language.unwrap_or_else(|| "auto".into()),
            morning: None,
            evening: None,
            quiet_from: None,
            quiet_until: None,
        }
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        if self.timezone.parse::<Tz>().is_err()
            || self.language.is_empty()
            || self.language.len() > 35
            || !self
                .language
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || self.quiet_from.is_some() != self.quiet_until.is_some()
            || (self.quiet_from.is_some() && self.quiet_from == self.quiet_until)
            || (self.morning.is_some() && self.morning == self.evening)
        {
            return Err(Error::Invalid);
        }
        for value in [&self.quiet_from, &self.quiet_until].into_iter().flatten() {
            parse(value)?;
        }
        for value in [&self.morning, &self.evening].into_iter().flatten() {
            if self.quiet(parse(value)?) {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }

    fn quiet(&self, time: NaiveTime) -> bool {
        let (Some(start), Some(end)) = (&self.quiet_from, &self.quiet_until) else {
            return false;
        };
        let (Ok(start), Ok(end)) = (parse(start), parse(end)) else {
            return true;
        };
        if start < end {
            start <= time && time < end
        } else {
            time >= start || time < end
        }
    }

    pub(super) fn quiet_end(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let tz = self.timezone.parse::<Tz>().ok()?;
        if !self.quiet(now.with_timezone(&tz).time()) {
            return None;
        }
        // Walk actual minutes so a skipped or repeated local clock time
        // cannot extend quiet hours to tomorrow. This runs only on deferral.
        let minute = now.with_second(0)?.with_nanosecond(0)?;
        (1..=1500)
            .map(|n| minute + chrono::Duration::minutes(n))
            .find(|at| !self.quiet(at.with_timezone(&tz).time()))
            .or(Some(now + chrono::Duration::hours(25)))
    }

    pub(super) fn next_brief(&self, now: DateTime<Utc>) -> Option<Brief> {
        [
            (&self.morning, ReportKind::Morning),
            (&self.evening, ReportKind::Evening),
        ]
        .into_iter()
        .filter_map(|(value, kind)| {
            Some(Brief {
                at: self.next(value.as_deref()?, now)?,
                kind,
            })
        })
        .min_by_key(|entry| entry.at)
    }

    fn next(&self, value: &str, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let t = parse(value).ok()?;
        let trigger = ScheduleTrigger::Daily {
            hour: t.hour() as u8,
            minute: t.minute() as u8,
            second: 0,
        };
        let engine = crate::schedule_app::default_trigger_engine();
        let next = |after| {
            engine
                .next_after(
                    &trigger,
                    Some(&self.timezone),
                    after,
                    &ScheduleWindow::default(),
                )
                .ok()
                .flatten()
        };
        if let Some(slot) = next(after) {
            return Some(slot);
        }
        // The scheduler rejects nonexistent local times. Skip that date.
        let tz = self.timezone.parse::<Tz>().ok()?;
        let local = after.with_timezone(&tz);
        let mut date = local.date_naive();
        for _ in 0..=3 {
            let candidate = date.and_time(t).and_local_timezone(tz).earliest();
            if let Some(at) = candidate.filter(|at| *at > local) {
                return Some(at.with_timezone(&Utc));
            }
            date = date.succ_opt()?;
        }
        None
    }
}
